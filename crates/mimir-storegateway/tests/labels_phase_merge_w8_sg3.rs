//! W8-SG3: the linear k-way chunk-ref merge must keep Go's streaming order.
//!
//! Per series the merged chunks are non-decreasing by (min,max), and equal (min,max) chunks
//! come out in strictly descending block order (Go nextUniqueEntry takes the later block
//! first). StructSeriesSink and RawSeriesSink frames must stay byte-identical.

mod common;

use std::collections::HashMap;

use common::{series_request, stage_block, store_from_staged, SeriesSpec, StagedBlock, TENANT};
use mimir_storegateway::bucket::BucketStore;
use mimir_tsdb::compact::{DecodedSample, SampleValue};
use mimir_tsdb::labels::Labels;
use prost::Message as _;

const SAMPLES_PER_CHUNK: usize = 12;
const STEP: i64 = 15_000;

fn labels_for(id: usize) -> Labels {
    Labels::from_pairs([
        ("__name__", "http_requests_total"),
        ("job", "kubernetes-pods"),
        (
            "instance",
            format!("10.0.{}.{}:9100", id / 250, id % 250).as_str(),
        ),
        ("pod", format!("app-{id:05}-abcde").as_str()),
        ("node", format!("node-{}", id % 97).as_str()),
    ])
}

fn label_key(labels: &Labels) -> Vec<(String, String)> {
    labels
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect()
}

/// Every sample carries the block index and series id, so a decoded chunk's first sample
/// identifies the block that produced it.
fn samples_for(block: usize, id: usize, mint: i64, maxt: i64) -> Vec<DecodedSample> {
    (mint..maxt)
        .step_by(STEP as usize)
        .map(|t| DecodedSample {
            st: 0,
            t,
            value: SampleValue::Float(block as f64 * 1_000_000.0 + id as f64),
        })
        .collect()
}

fn specs_for(block: usize, ids: &[usize], mint: i64, maxt: i64) -> Vec<SeriesSpec> {
    ids.iter()
        .map(|&id| SeriesSpec {
            labels: labels_for(id),
            samples: samples_for(block, id, mint, maxt),
        })
        .collect()
}

struct Fixture {
    name: &'static str,
    mint: i64,
    maxt: i64,
    blocks: Vec<Vec<usize>>,
    ranges: Vec<(i64, i64)>,
    membership: HashMap<Vec<(String, String)>, usize>,
}

impl Fixture {
    fn new(
        name: &'static str,
        mint: i64,
        maxt: i64,
        ranges: Vec<(i64, i64)>,
        blocks: Vec<Vec<usize>>,
    ) -> Self {
        let mut membership: HashMap<Vec<(String, String)>, usize> = HashMap::new();
        for ids in &blocks {
            for &id in ids {
                *membership.entry(label_key(&labels_for(id))).or_insert(0) += 1;
            }
        }
        Self {
            name,
            mint,
            maxt,
            blocks,
            ranges,
            membership,
        }
    }

    fn identical_13() -> Self {
        let ranges = vec![(0, 180_000); 13];
        let blocks = (0..13)
            .map(|block| (0..400).map(|j| (block * 70 + j) % 912).collect())
            .collect();
        Self::new("identical_13", 0, 180_000, ranges, blocks)
    }

    fn staggered_6() -> Self {
        let ranges: Vec<(i64, i64)> = (0..6)
            .map(|b| (b as i64 * 20_000, b as i64 * 20_000 + 60_000))
            .collect();
        let blocks = (0..6).map(|_| (0..200).collect()).collect();
        Self::new("staggered_6", 0, 160_000, ranges, blocks)
    }

    fn disjoint_4() -> Self {
        let ranges: Vec<(i64, i64)> = (0..4)
            .map(|b| (b as i64 * 200_000, b as i64 * 200_000 + 60_000))
            .collect();
        let blocks = (0..4).map(|_| (0..200).collect()).collect();
        Self::new("disjoint_4", 0, 660_000, ranges, blocks)
    }

    fn identical_2() -> Self {
        let ranges = vec![(0, 180_000); 2];
        let blocks = (0..2).map(|_| (0..100).collect()).collect();
        Self::new("identical_2", 0, 180_000, ranges, blocks)
    }

    fn stage(&self) -> (tempfile::TempDir, Vec<StagedBlock>) {
        let dir = tempfile::tempdir().unwrap();
        let staged = self
            .ranges
            .iter()
            .zip(&self.blocks)
            .enumerate()
            .map(|(block, (&(mint, maxt), ids))| {
                stage_block(
                    dir.path(),
                    mint,
                    maxt,
                    specs_for(block, ids, mint, maxt),
                    SAMPLES_PER_CHUNK,
                    0,
                )
            })
            .collect();
        (dir, staged)
    }

    fn expected_chunks(&self, labels: &[(String, String)]) -> usize {
        *self
            .membership
            .get(labels)
            .unwrap_or_else(|| panic!("{}: unknown series {labels:?}", self.name))
    }
}

fn frames_raw(store: &BucketStore, req: &mimir_proto::storepb::SeriesRequest) -> Vec<Vec<u8>> {
    let mut frames = Vec::new();
    store
        .series_with_raw_sink_cancelable(
            req,
            &mut |frame| {
                frames.push(frame.to_vec());
                Ok(())
            },
            &|| false,
        )
        .expect("raw series");
    frames
}

fn block_of_chunk(chunk: &common::ChunkOut) -> usize {
    match chunk.samples.first().expect("chunk has samples").value {
        SampleValue::Float(value) => (value / 1_000_000.0) as usize,
        ref other => panic!("expected float sample, got {other:?}"),
    }
}

fn check_series(
    fixture: &Fixture,
    series: &[common::SeriesOut],
    skip_chunks: bool,
    limit: i64,
) -> usize {
    let mut total_chunks = 0usize;
    assert!(
        series.windows(2).all(|w| w[0].labels < w[1].labels),
        "{}: series labels are not strictly ascending",
        fixture.name
    );
    if limit > 0 {
        assert!(
            series.len() <= limit as usize,
            "{}: limit {limit} returned {} series",
            fixture.name,
            series.len()
        );
    }
    for entry in series {
        let expected = fixture.expected_chunks(&entry.labels);
        if skip_chunks {
            assert!(entry.chunks.is_empty(), "{}: skip_chunks", fixture.name);
            continue;
        }
        assert_eq!(
            entry.chunks.len(),
            expected,
            "{}: wrong chunk count for {:?}",
            fixture.name,
            entry.labels
        );
        total_chunks += entry.chunks.len();
        let mut prev: Option<(i64, i64, usize)> = None;
        for chunk in &entry.chunks {
            let block = block_of_chunk(chunk);
            assert!(
                block < fixture.blocks.len(),
                "{}: chunk from unknown block {block}",
                fixture.name
            );
            if let Some((min_time, max_time, prev_block)) = prev {
                assert!(
                    (min_time, max_time) <= (chunk.min_time, chunk.max_time),
                    "{}: chunks of {:?} are not time ordered",
                    fixture.name,
                    entry.labels
                );
                if (min_time, max_time) == (chunk.min_time, chunk.max_time) {
                    assert!(
                        block < prev_block,
                        "{}: equal-time chunks of {:?} are not in descending block order",
                        fixture.name,
                        entry.labels
                    );
                }
            }
            prev = Some((chunk.min_time, chunk.max_time, block));
        }
    }
    total_chunks
}

fn run_fixture(fixture: &Fixture) {
    let (_dir, staged) = fixture.stage();
    let refs: Vec<&StagedBlock> = staged.iter().collect();
    let struct_store = store_from_staged(TENANT, &refs);
    let raw_store = store_from_staged(TENANT, &refs);

    for skip_chunks in [false, true] {
        for shard in [false, true] {
            for limit in [0i64, 5] {
                for batch in [1u64, 256] {
                    let mut req = series_request(
                        "http_requests_total",
                        fixture.mint,
                        fixture.maxt,
                        skip_chunks,
                        batch,
                    );
                    req.limit = limit;
                    if shard {
                        req.matchers.push(common::eq_matcher(
                            mimir_storage::sharding::SHARD_LABEL,
                            "1_of_3",
                        ));
                    }
                    let responses = struct_store.series(&req).expect("struct series");
                    let struct_frames: Vec<Vec<u8>> =
                        responses.iter().map(|r| r.encode_to_vec()).collect();
                    let raw_frames = frames_raw(&raw_store, &req);
                    assert_eq!(
                        struct_frames, raw_frames,
                        "{}: skip_chunks={skip_chunks} shard={shard} limit={limit} batch={batch}",
                        fixture.name
                    );
                    assert!(struct_frames.len() >= 3);

                    let decoded = common::decode_series(&responses);
                    let total = check_series(fixture, &decoded, skip_chunks, limit);
                    if !skip_chunks && limit == 0 && !shard {
                        let expected: usize = fixture.blocks.iter().map(|ids| ids.len()).sum();
                        assert_eq!(total, expected, "{}: total chunks", fixture.name);
                    }
                }
            }
        }
    }
}

#[test]
fn labels_phase_merge_identical_ranges_13_blocks() {
    run_fixture(&Fixture::identical_13());
}

#[test]
fn labels_phase_merge_staggered_ranges_6_blocks() {
    run_fixture(&Fixture::staggered_6());
}

#[test]
fn labels_phase_merge_disjoint_ranges_4_blocks() {
    run_fixture(&Fixture::disjoint_4());
}

#[test]
fn labels_phase_merge_identical_ranges_2_blocks() {
    run_fixture(&Fixture::identical_2());
}
