//! Release-only store-gateway hot-path benchmarks from the bench30-r4 profile.
//!
//! Upstream references:
//!   pkg/storage/tsdb/indexcache/remote.go
//!   vendor/github.com/prometheus/prometheus/tsdb/hashcache/series_hash_cache.go
//!   pkg/storegateway/bucket.go
//!
//! Run on the VM with:
//!   CARGO_TARGET_DIR=/workspace/mimir-rs/target cargo bench --locked --release --bench sg_hotpaths

#[path = "../tests/common/mod.rs"]
mod common;

use std::collections::HashMap;
use std::hint::black_box;
use std::sync::Arc;
use std::time::Instant;

use common::{series_request, stage_block, store_from_staged, SeriesSpec, StagedBlock, TENANT};
use mimir_storage::tsdb_blocks::indexcache::remote::series_for_ref_cache_key;
use mimir_storegateway::hashcache::{SeriesHashCache, APPROX_BYTES_PER_ENTRY, NUM_GENERATIONS};
use mimir_tsdb::compact::{DecodedSample, SampleValue};
use mimir_tsdb::labels::Labels;
use ulid::Ulid;

const KEYS: usize = 50_000;
const POSTINGS: usize = 50_000;
const SHARDS: u64 = 16;
const BLOCKS: usize = 4;
const SERIES_PER_BLOCK: usize = 10_000;
const SAMPLES_PER_CHUNK: usize = 12;
const SERIES_HASH_MULTIPLIER: u64 = 0x9E37_79B9_7F4A_7C15;

fn measure(name: &str, items: usize, mut one: impl FnMut() -> u64) {
    for _ in 0..2 {
        black_box(one());
    }
    let mut runs = [0.0f64; 7];
    for run in &mut runs {
        let start = Instant::now();
        black_box(one());
        *run = start.elapsed().as_secs_f64() * 1000.0;
    }
    runs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median_ms = runs[runs.len() / 2];
    let ns_per_item = median_ms * 1e6 / items as f64;
    let throughput = items as f64 / (median_ms / 1000.0);
    println!(
        "BENCH {name} median_ms={median_ms:.6} ns_per_item={ns_per_item:.3} throughput={throughput:.3}"
    );
}

fn bench_series_for_ref_keys() {
    let block = Ulid::from_parts(7, 7).to_string();
    for user in [
        TENANT,
        "tenant-0",
        "tenant-7",
        "tenant-12345678901234567890",
        "tenant:with:colons",
    ] {
        for id in [0u64, 1, 9, 10, 99, 100, 999, 1_000, 9_999_999_999, u64::MAX] {
            assert_eq!(
                series_for_ref_cache_key(user, &block, id),
                format!("S:{user}:{block}:{id}"),
                "user {user:?} id {id}"
            );
        }
    }
    let rounds = 25usize;
    measure("sg_series_for_ref_key_format", KEYS * rounds, || {
        let mut checksum = 0usize;
        for round in 0..rounds {
            let user = format!("tenant-{}", round % 8);
            for id in 0..KEYS as u64 {
                let key = series_for_ref_cache_key(&user, &block, id);
                checksum = checksum.wrapping_add(key.len());
                black_box(key);
            }
        }
        checksum as u64
    });
}

fn single_generation_fixture() -> Vec<Vec<(u64, u64)>> {
    vec![(0..POSTINGS as u64)
        .map(|id| (id, id.wrapping_mul(SERIES_HASH_MULTIPLIER) ^ 0x55AA))
        .collect()]
}

fn three_generation_fixture() -> Vec<Vec<(u64, u64)>> {
    let targets = [
        (0..16_667u64).collect::<Vec<_>>(),
        (16_667..33_334u64).collect::<Vec<_>>(),
        (33_334..POSTINGS as u64).collect::<Vec<_>>(),
    ];
    targets
        .iter()
        .enumerate()
        .map(|(generation, target)| {
            let mut entries = Vec::with_capacity(POSTINGS);
            entries.extend(target.iter().map(|&id| {
                (
                    id,
                    id.wrapping_mul(SERIES_HASH_MULTIPLIER) ^ (generation as u64 + 1),
                )
            }));
            entries.extend((target.len()..POSTINGS).map(|offset| {
                let id = 1_000_000 + generation as u64 * POSTINGS as u64 + offset as u64;
                (id, id.wrapping_mul(SERIES_HASH_MULTIPLIER))
            }));
            entries
        })
        .collect()
}

fn warm_hashcache_single(
    entries: &[(u64, u64)],
) -> (
    SeriesHashCache,
    mimir_storegateway::hashcache::BlockSeriesHashCache,
) {
    let cache = SeriesHashCache::new(
        APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * (POSTINGS as u64 + 1),
    );
    let block = cache.get_block_cache(TENANT, "block-0");
    block.store_many(entries);
    assert_eq!(cache.entry_count(), POSTINGS as u64);
    (cache, block)
}

fn warm_hashcache_three_generations(
    fixture: &[Vec<(u64, u64)>],
) -> (
    SeriesHashCache,
    mimir_storegateway::hashcache::BlockSeriesHashCache,
) {
    assert_eq!(fixture.len(), 3);
    let cache =
        SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * POSTINGS as u64);
    let mut block = cache.get_block_cache(TENANT, "block-0");
    block.store_many(&fixture[0]);
    assert_eq!(block.fetch(fixture[0][0].0), Some(fixture[0][0].1));
    block = cache.get_block_cache(TENANT, "block-0");
    block.store_many(&fixture[1]);
    assert_eq!(block.fetch(fixture[1][0].0), Some(fixture[1][0].1));
    block = cache.get_block_cache(TENANT, "block-0");
    block.store_many(&fixture[2]);
    assert_eq!(block.fetch(fixture[2][0].0), Some(fixture[2][0].1));
    assert_eq!(cache.entry_count(), fixture.len() as u64 * POSTINGS as u64);
    (cache, block)
}

fn validate_hashcache_filter(
    block: &mimir_storegateway::hashcache::BlockSeriesHashCache,
    fixture: &[Vec<(u64, u64)>],
) {
    // The fixture is oldest generation first, so newer generations overwrite older hashes
    // exactly like a lookup walking the active generations newest first.
    let mut expected_hashes = HashMap::new();
    for entries in fixture {
        for &(id, hash) in entries {
            expected_hashes.insert(id, hash);
        }
    }
    let mut probe: Vec<u64> = expected_hashes.keys().copied().collect();
    probe.sort_unstable();
    probe.extend([u64::MAX - 1, u64::MAX]);
    assert!(probe
        .iter()
        .all(|id| !expected_hashes.contains_key(id) || *id < 2_000_000));

    for shard in 0..SHARDS {
        let mut expected_postings = Vec::new();
        let mut expected_known_owned = Vec::new();
        let mut expected_hits = 0usize;
        for &id in &probe {
            match expected_hashes.get(&id) {
                Some(&hash) => {
                    expected_hits += 1;
                    if hash % SHARDS == shard {
                        expected_postings.push(id);
                        expected_known_owned.push(true);
                    }
                }
                None => {
                    expected_postings.push(id);
                    expected_known_owned.push(false);
                }
            }
        }

        let mut postings = probe.clone();
        let mut known_owned = vec![true; 7];
        let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
            &mut postings,
            shard,
            SHARDS,
            Some(&mut known_owned),
        );
        assert_eq!(requests, probe.len(), "shard {shard}");
        assert_eq!(hits, expected_hits, "shard {shard}");
        assert_eq!(postings, expected_postings, "shard {shard}");
        assert_eq!(known_owned, expected_known_owned, "shard {shard}");
    }
}

fn bench_hashcache(
    block: &mimir_storegateway::hashcache::BlockSeriesHashCache,
    fixture: &[Vec<(u64, u64)>],
    name: &str,
) {
    validate_hashcache_filter(block, fixture);
    let base: Vec<u64> = (0..POSTINGS as u64).collect();
    let mut postings = Vec::with_capacity(POSTINGS);
    let mut known_owned = Vec::with_capacity(POSTINGS);
    let rounds = 16usize;
    measure(name, POSTINGS * SHARDS as usize * rounds, || {
        let mut checksum = 0usize;
        for round in 0..rounds {
            for shard in 0..SHARDS {
                postings.clear();
                postings.extend_from_slice(&base);
                let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
                    &mut postings,
                    shard,
                    SHARDS,
                    Some(&mut known_owned),
                );
                assert_eq!(requests, POSTINGS);
                assert_eq!(hits, POSTINGS);
                checksum = checksum
                    .wrapping_add(postings.len())
                    .wrapping_add(known_owned.iter().filter(|&&owned| owned).count());
                black_box(&postings);
            }
            black_box(round);
        }
        checksum as u64
    });
}

fn wide_series(block: usize, count: usize) -> Vec<SeriesSpec> {
    (0..count)
        .map(|i| {
            let instance = format!("10.{block}.{}.{}:9100", i / 250, i % 250);
            let pod = format!("app-{block}-{i:05}-abcde");
            let node = format!("node-{}", i % 97);
            let labels = Labels::from_pairs([
                ("__name__", "http_requests_total"),
                ("job", "kubernetes-pods"),
                ("namespace", "mimir-prod"),
                ("cluster", "prod-eu-west-1"),
                ("zone", ["a", "b", "c"][i % 3]),
                ("container", "app"),
                ("instance", instance.as_str()),
                ("pod", pod.as_str()),
                ("node", node.as_str()),
                ("version", "v1.2.3"),
            ]);
            SeriesSpec {
                labels,
                samples: common::float_samples(
                    block as i64 * 165_000..(block as i64 + 1) * 165_000,
                    15_000,
                    i as f64 + block as f64,
                ),
            }
        })
        .collect()
}

fn build_store() -> (
    tempfile::TempDir,
    Vec<StagedBlock>,
    mimir_storegateway::bucket::BucketStore,
) {
    let dirs: Vec<_> = (0..BLOCKS).map(|_| tempfile::tempdir().unwrap()).collect();
    let staged: Vec<_> = dirs
        .iter()
        .enumerate()
        .map(|(block, dir)| {
            stage_block(
                dir.path(),
                block as i64 * 165_000,
                (block as i64 + 1) * 165_000,
                wide_series(block, SERIES_PER_BLOCK),
                SAMPLES_PER_CHUNK,
                0,
            )
        })
        .collect();
    let refs: Vec<&StagedBlock> = staged.iter().collect();
    let store = store_from_staged(TENANT, &refs);
    let dir = tempfile::tempdir().unwrap();
    drop(dirs);
    (dir, staged, store)
}

fn stream_checksum(
    store: &mimir_storegateway::bucket::BucketStore,
    req: &mimir_proto::storepb::SeriesRequest,
) -> u64 {
    let mut checksum = 0u64;
    let mut frames = 0u64;
    store
        .series_with_raw_sink_cancelable(
            req,
            &mut |frame| {
                frames += 1;
                checksum = checksum
                    .wrapping_add(frame.len() as u64)
                    .wrapping_add(frame.first().copied().unwrap_or(0) as u64);
                black_box(frame);
                Ok(())
            },
            &|| false,
        )
        .expect("series stream");
    assert!(frames > 0);
    checksum.wrapping_add(frames)
}

fn assert_series_fixture(store: &mimir_storegateway::bucket::BucketStore) -> usize {
    use prost::Message as _;

    let req = series_request("http_requests_total", 0, BLOCKS as i64 * 165_000, false, 0);
    let expected = store.series(&req).expect("series");
    let mut raw = Vec::new();
    store
        .series_with_raw_sink_cancelable(
            &req,
            &mut |frame| {
                raw.push(frame);
                Ok(())
            },
            &|| false,
        )
        .expect("raw series");
    assert_eq!(raw.len(), expected.len());
    let mut label_sets = Vec::new();
    for (want, got) in expected.iter().zip(&raw) {
        assert_eq!(&want.encode_to_vec(), got);
        if let Some(mimir_proto::storepb::series_response::Result::StreamingSeries(batch)) =
            &want.result
        {
            for series in &batch.series {
                let mut pairs: Vec<(String, String)> = series
                    .labels
                    .iter()
                    .map(|l| (l.name.clone(), l.value.clone()))
                    .collect();
                pairs.sort();
                label_sets.push(pairs);
            }
        }
    }
    assert_eq!(label_sets.len(), BLOCKS * SERIES_PER_BLOCK);
    label_sets.sort();
    label_sets.dedup();
    assert_eq!(label_sets.len(), BLOCKS * SERIES_PER_BLOCK);
    label_sets.len()
}

fn decoded_float_sample(sample: &DecodedSample) -> (i64, u64) {
    match &sample.value {
        SampleValue::Float(value) => (sample.t, value.to_bits()),
        other => panic!("expected float sample, got {other:?}"),
    }
}

fn assert_sharded_response(
    store: &mimir_storegateway::bucket::BucketStore,
    req: &mimir_proto::storepb::SeriesRequest,
) -> usize {
    use prost::Message as _;

    let (shard_index, shard_count) = req
        .matchers
        .iter()
        .find(|matcher| matcher.name == mimir_storage::sharding::SHARD_LABEL)
        .map(|matcher| {
            mimir_storage::sharding::parse_shard_id_label_value(&matcher.value)
                .expect("valid shard matcher")
        })
        .expect("sharded request must carry a shard matcher");
    assert_eq!(shard_count, SHARDS);

    // Validate the exact raw path that is timed: collect every frame from
    // RawSeriesSink, protobuf-decode it, then compare its series and chunks
    // with the fixture's independently hash-filtered shard membership.
    let mut raw_frames = Vec::new();
    store
        .series_with_raw_sink_cancelable(
            req,
            &mut |frame| {
                raw_frames.push(frame);
                Ok(())
            },
            &|| false,
        )
        .expect("sharded raw series");
    let mut responses = Vec::with_capacity(raw_frames.len());
    for (frame_idx, frame) in raw_frames.iter().enumerate() {
        responses.push(
            mimir_proto::storepb::SeriesResponse::decode(frame.as_ref())
                .unwrap_or_else(|err| panic!("decode raw shard frame {frame_idx}: {err}")),
        );
    }
    let decoded = common::decode_series(&responses);
    type SeriesSamples = (Vec<(String, String)>, Vec<(i64, i64, Vec<(i64, u64)>)>);
    let mut got: Vec<SeriesSamples> = decoded
        .iter()
        .map(|series| {
            let mut labels = series.labels.clone();
            labels.sort();
            let chunks = series
                .chunks
                .iter()
                .map(|c| {
                    (
                        c.min_time,
                        c.max_time,
                        c.samples
                            .iter()
                            .map(decoded_float_sample)
                            .collect::<Vec<_>>(),
                    )
                })
                .collect();
            (labels, chunks)
        })
        .collect();
    got.sort_by(|a, b| a.0.cmp(&b.0));

    let mut expected: Vec<SeriesSamples> = Vec::new();
    for block in 0..BLOCKS {
        for series in wide_series(block, SERIES_PER_BLOCK) {
            if series.labels.stable_hash() % shard_count != shard_index {
                continue;
            }
            let mut labels: Vec<(String, String)> = series
                .labels
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect();
            labels.sort();
            let chunks = series
                .samples
                .chunks(SAMPLES_PER_CHUNK)
                .map(|chunk_samples| {
                    let min_t = chunk_samples.first().expect("non-empty chunk").t;
                    let max_t = chunk_samples.last().expect("non-empty chunk").t;
                    let pts = chunk_samples
                        .iter()
                        .map(decoded_float_sample)
                        .collect::<Vec<_>>();
                    (min_t, max_t, pts)
                })
                .collect();
            expected.push((labels, chunks));
        }
    }
    expected.sort_by(|a, b| a.0.cmp(&b.0));
    assert!(!expected.is_empty());
    assert_eq!(got, expected);
    decoded.len()
}

fn bench_multi_block_stream() {
    let (_tmp, _staged, store) = build_store();
    let full_count = assert_series_fixture(&store);
    let full = series_request("http_requests_total", 0, BLOCKS as i64 * 165_000, false, 0);
    let mut sharded = full.clone();
    sharded.matchers.push(common::eq_matcher(
        mimir_storage::sharding::SHARD_LABEL,
        "1_of_16",
    ));
    let shard_count = assert_sharded_response(&store, &sharded);
    assert!(shard_count < full_count);
    let warm_shard = stream_checksum(&store, &sharded);
    assert!(warm_shard != 0);

    let rounds = 2usize;
    measure(
        "sg_series_streaming_multi_block",
        (full_count + shard_count) * rounds,
        || {
            let mut checksum = 0u64;
            for _ in 0..rounds {
                checksum = checksum.wrapping_add(stream_checksum(&store, &full));
                checksum = checksum.wrapping_add(stream_checksum(&store, &sharded));
            }
            checksum
        },
    );
}

fn bench_chunks_phase_subranges() {
    use std::io;

    use prost::Message as _;

    use mimir_proto::storepb::series_response::Result as SeriesResult;
    use mimir_storegateway::bucket::{
        BucketBlock, BucketRangeData, BucketReader, BucketStore, ObjectBucketReader,
    };
    use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;

    const BLOCKS_IN_FIXTURE: usize = 13;
    const SERIES_PER_BLOCK_IN_FIXTURE: usize = 400;
    const UNIQUE_SERIES: usize = 912;
    const SUBRANGE_BYTES: u64 = 16_000;

    struct SubrangeBucket {
        inner: ObjectBucketReader,
    }

    impl BucketReader for SubrangeBucket {
        fn read_range(&self, name: &str, offset: u64, length: u64) -> io::Result<Vec<u8>> {
            self.inner.read_range(name, offset, length)
        }

        fn read_range_data(
            &self,
            name: &str,
            offset: u64,
            length: u64,
        ) -> io::Result<BucketRangeData> {
            if !name.contains("/chunks/") {
                return self
                    .inner
                    .read_range(name, offset, length)
                    .map(|v| BucketRangeData::Contiguous(v.into()));
            }
            let ss = SUBRANGE_BYTES;
            let object = self
                .inner
                .objects
                .get(name)
                .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "object not found"))?;
            let len = object.len() as u64;
            let end = offset.saturating_add(length).min(len);
            let start = offset.min(end);
            let base = (start / ss) * ss;
            let mut slices = Vec::new();
            let mut off = base;
            while off < end {
                let e = (off + ss).min(len);
                slices.push(object[off as usize..e as usize].to_vec());
                off += ss;
            }
            Ok(BucketRangeData::Subranges {
                start_offset: start,
                length: end - start,
                base_offset: base,
                subrange_size: ss,
                slices,
            })
        }

        fn object_size(&self, name: &str) -> io::Result<Option<u64>> {
            self.inner.object_size(name)
        }

        fn list(&self, prefix: &str) -> io::Result<Vec<String>> {
            self.inner.list(prefix)
        }
    }

    fn series_for_id(id: usize) -> Vec<SeriesSpec> {
        vec![SeriesSpec {
            labels: Labels::from_pairs([
                ("__name__", "http_requests_total"),
                ("job", "kubernetes-pods"),
                (
                    "instance",
                    format!("10.0.{}.{}:9100", id / 250, id % 250).as_str(),
                ),
                ("pod", format!("app-{id:05}-abcde").as_str()),
                ("node", format!("node-{}", id % 97).as_str()),
            ]),
            samples: common::float_samples(0..180_000, 15_000, id as f64),
        }]
    }

    let dirs: Vec<_> = (0..BLOCKS_IN_FIXTURE)
        .map(|_| tempfile::tempdir().unwrap())
        .collect();
    let mut staged = Vec::new();
    let mut objects = HashMap::new();
    for (block_idx, dir) in dirs.iter().enumerate() {
        let specs: Vec<SeriesSpec> = (0..SERIES_PER_BLOCK_IN_FIXTURE)
            .flat_map(|j| series_for_id((block_idx * 70 + j) % UNIQUE_SERIES))
            .collect();
        let block = stage_block(dir.path(), 0, 180_000, specs, 12, 0);
        let index = std::fs::read(block.dir.join("index")).unwrap();
        let mut segments = Vec::new();
        for entry in std::fs::read_dir(block.dir.join("chunks")).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            objects.insert(
                format!("{}/chunks/{name}", block.id),
                std::fs::read(entry.path()).unwrap(),
            );
            segments.push(name);
        }
        segments.sort();
        objects.insert(format!("{}/index", block.id), index.clone());
        let mut meta = mimir_storage::shipper::BlockMeta::read_from_dir(&block.dir).unwrap();
        meta.thanos.segment_files = segments;
        meta.thanos.source = mimir_storage::shipper::SourceType::Test;
        staged.push((meta, index));
    }
    let bucket = Arc::new(SubrangeBucket {
        inner: ObjectBucketReader::new(objects),
    });
    let store = BucketStore::new(
        TENANT,
        bucket.clone(),
        "unused",
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
        Default::default(),
    );
    for (meta, index) in staged {
        let block = BucketBlock::new(
            TENANT.to_string(),
            meta,
            bucket.clone(),
            "unused".to_string(),
            mimir_storegateway::bucket::new_noop_index_cache(),
            Arc::new(IndexBytesHeaderReader::new(index).unwrap()),
            mimir_storegateway::partitioner::new_gap_based_partitioners(
                SUBRANGE_BYTES,
                SUBRANGE_BYTES,
                SUBRANGE_BYTES,
                None,
            ),
        );
        store.block_set.add(Arc::new(block)).unwrap();
    }
    drop(dirs);

    let req = series_request("http_requests_total", 0, 180_000, false, 0);
    let mut chunk_count = 0usize;
    store
        .series_with_raw_sink_cancelable(
            &req,
            &mut |frame| {
                if let Some(SeriesResult::StreamingChunks(batch)) =
                    mimir_proto::storepb::SeriesResponse::decode(frame.as_ref())
                        .expect("decode chunks frame")
                        .result
                {
                    chunk_count += batch
                        .series
                        .iter()
                        .map(|series| series.chunks.len())
                        .sum::<usize>();
                }
                Ok(())
            },
            &|| false,
        )
        .expect("chunks stream");
    assert!(chunk_count > 0);

    measure("sg_chunks_phase_subranges", chunk_count, || {
        stream_checksum(&store, &req)
    });
}

fn bench_series_overlap_merge() {
    use std::hash::{Hash, Hasher};

    use prost::Message as _;

    use mimir_proto::storepb::series_response::Result as SeriesResult;
    use mimir_storegateway::bucket::{BucketBlock, BucketStore, ObjectBucketReader};
    use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;

    const BLOCKS_IN_FIXTURE: usize = 13;
    const SERIES_PER_BLOCK_IN_FIXTURE: usize = 400;
    const UNIQUE_SERIES: usize = 912;

    fn series_for_id(id: usize) -> Vec<SeriesSpec> {
        vec![SeriesSpec {
            labels: Labels::from_pairs([
                ("__name__", "http_requests_total"),
                ("job", "kubernetes-pods"),
                (
                    "instance",
                    format!("10.0.{}.{}:9100", id / 250, id % 250).as_str(),
                ),
                ("pod", format!("app-{id:05}-abcde").as_str()),
                ("node", format!("node-{}", id % 97).as_str()),
            ]),
            samples: common::float_samples(0..180_000, 15_000, id as f64),
        }]
    }

    let dirs: Vec<_> = (0..BLOCKS_IN_FIXTURE)
        .map(|_| tempfile::tempdir().unwrap())
        .collect();
    let mut staged = Vec::new();
    let mut objects = HashMap::new();
    for (block_idx, dir) in dirs.iter().enumerate() {
        let specs: Vec<SeriesSpec> = (0..SERIES_PER_BLOCK_IN_FIXTURE)
            .flat_map(|j| series_for_id((block_idx * 70 + j) % UNIQUE_SERIES))
            .collect();
        let block = stage_block(dir.path(), 0, 180_000, specs, 12, 0);
        let index = std::fs::read(block.dir.join("index")).unwrap();
        let mut segments = Vec::new();
        for entry in std::fs::read_dir(block.dir.join("chunks")).unwrap() {
            let entry = entry.unwrap();
            let name = entry.file_name().to_string_lossy().into_owned();
            objects.insert(
                format!("{}/chunks/{name}", block.id),
                std::fs::read(entry.path()).unwrap(),
            );
            segments.push(name);
        }
        segments.sort();
        objects.insert(format!("{}/index", block.id), index.clone());
        let mut meta = mimir_storage::shipper::BlockMeta::read_from_dir(&block.dir).unwrap();
        meta.thanos.segment_files = segments;
        meta.thanos.source = mimir_storage::shipper::SourceType::Test;
        staged.push((meta, index));
    }
    let bucket = Arc::new(ObjectBucketReader::new(objects));
    let store = BucketStore::new(
        TENANT,
        bucket.clone(),
        "unused",
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
        Default::default(),
    );
    for (meta, index) in staged {
        let block = BucketBlock::new(
            TENANT.to_string(),
            meta,
            bucket.clone(),
            "unused".to_string(),
            mimir_storegateway::bucket::new_noop_index_cache(),
            Arc::new(IndexBytesHeaderReader::new(index).unwrap()),
            mimir_storegateway::partitioner::new_gap_based_partitioners(1, 1, 1, None),
        );
        store.block_set.add(Arc::new(block)).unwrap();
    }
    drop(dirs);

    let req = series_request("http_requests_total", 0, 180_000, false, 0);
    let order_checksum = |store: &mimir_storegateway::bucket::BucketStore| -> (u64, usize) {
        let mut hasher = std::hash::DefaultHasher::new();
        let mut series_count = 0usize;
        store
            .series_with_raw_sink_cancelable(
                &req,
                &mut |frame| {
                    if let Some(result) =
                        mimir_proto::storepb::SeriesResponse::decode(frame.as_ref())
                            .expect("decode series frame")
                            .result
                    {
                        match result {
                            SeriesResult::StreamingSeries(batch) => {
                                for series in &batch.series {
                                    for label in &series.labels {
                                        label.name.as_bytes().hash(&mut hasher);
                                        label.value.as_bytes().hash(&mut hasher);
                                    }
                                    series_count += 1;
                                }
                            }
                            SeriesResult::StreamingChunks(batch) => {
                                for series in &batch.series {
                                    for chunk in &series.chunks {
                                        chunk.min_time.hash(&mut hasher);
                                        chunk.max_time.hash(&mut hasher);
                                        chunk.raw.r#type.hash(&mut hasher);
                                        chunk.raw.data.hash(&mut hasher);
                                    }
                                }
                            }
                            _ => {}
                        }
                    }
                    Ok(())
                },
                &|| false,
            )
            .expect("series stream");
        (hasher.finish(), series_count)
    };
    let (checksum, series_count) = order_checksum(&store);
    assert!(series_count > 0);
    measure("sg_series_overlap_merge", series_count, || {
        let (got, count) = order_checksum(&store);
        assert_eq!(count, series_count);
        assert_eq!(got, checksum);
        got
    });
}

const ENTRIES_PER_BLOCK: usize = 2_000_000;
const WRITE_BATCH: usize = 4096;
const SMALL_WRITE_BATCHES: usize = 2_000;
const SMALL_WRITE_BATCH: usize = 16;
const SMALL_WRITE_BASE: u64 = 1 << 62;

fn entries() -> Vec<(u64, u64)> {
    let mut entries = Vec::with_capacity(ENTRIES_PER_BLOCK);
    let mut id = 0u64;
    let mut state = 0x4D59_5DF4_D0F3_3173u64;
    for index in 0..ENTRIES_PER_BLOCK as u64 {
        entries.push((id, id.wrapping_mul(SERIES_HASH_MULTIPLIER) ^ index));
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        id = id.wrapping_add(10 + ((state >> 32) % 31));
    }
    entries
}

fn warm_cache(
    block_count: usize,
    entries: &[(u64, u64)],
) -> (
    SeriesHashCache,
    Vec<mimir_storegateway::hashcache::BlockSeriesHashCache>,
) {
    // Leave headroom so the read benchmark measures the mutable generation, not a frozen
    // copy produced by the next get_block_cache() call.
    let cache = SeriesHashCache::new(
        APPROX_BYTES_PER_ENTRY
            * NUM_GENERATIONS as u64
            * (block_count as u64 * ENTRIES_PER_BLOCK as u64 + WRITE_BATCH as u64),
    );
    let mut blocks = Vec::with_capacity(block_count);
    for block in 0..block_count {
        let block_cache = cache.get_block_cache("bench-tenant", &format!("block-{block}"));
        for chunk in entries.chunks(WRITE_BATCH) {
            block_cache.store_many(chunk);
        }
        blocks.push(block_cache);
    }
    assert_eq!(
        cache.entry_count(),
        (block_count * ENTRIES_PER_BLOCK) as u64
    );
    (cache, blocks)
}

fn validate(block: &mimir_storegateway::hashcache::BlockSeriesHashCache, entries: &[(u64, u64)]) {
    let oracle: HashMap<u64, u64> = entries.iter().copied().collect();
    let mut postings: Vec<u64> = entries.iter().step_by(7).map(|&(id, _)| id).collect();
    postings.extend([0, 7, u64::MAX, 11]);
    let mut expected_postings = Vec::new();
    let mut expected_known = Vec::new();
    let mut expected_hits = 0usize;
    for &id in &postings {
        match oracle.get(&id) {
            Some(&hash) => {
                expected_hits += 1;
                if hash % SHARDS == 0 {
                    expected_postings.push(id);
                    expected_known.push(true);
                }
            }
            None => {
                expected_postings.push(id);
                expected_known.push(false);
            }
        }
    }
    let mut known = Vec::new();
    let total_postings = postings.len();
    let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
        &mut postings,
        0,
        SHARDS,
        Some(&mut known),
    );
    assert_eq!(requests, total_postings);
    assert_eq!(hits, expected_hits);
    assert_eq!(postings, expected_postings);
    assert_eq!(known, expected_known);
}

fn bench_single_block(entries: &[(u64, u64)]) {
    let (_cache, blocks) = warm_cache(1, entries);
    let block = &blocks[0];
    validate(block, entries);
    let ids: Vec<u64> = entries.iter().map(|&(id, _)| id).collect();
    let mut postings = Vec::with_capacity(ids.len());
    let mut known = Vec::with_capacity(ids.len());
    measure(
        "sg_hashcache_filter_mutable_2m",
        ENTRIES_PER_BLOCK * SHARDS as usize,
        || {
            let mut checksum = 0usize;
            for shard in 0..SHARDS {
                postings.clear();
                postings.extend_from_slice(&ids);
                let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
                    &mut postings,
                    shard,
                    SHARDS,
                    Some(&mut known),
                );
                assert_eq!(requests, ENTRIES_PER_BLOCK);
                assert_eq!(hits, ENTRIES_PER_BLOCK);
                checksum = checksum
                    .wrapping_add(postings.len())
                    .wrapping_add(known.iter().filter(|&&owned| owned).count());
                black_box(&postings);
            }
            checksum as u64
        },
    );
}

fn bench_multi_block(entries: &[(u64, u64)]) {
    let (_cache, blocks) = warm_cache(BLOCKS, entries);
    for block in &blocks {
        validate(block, entries);
    }
    let ids: Vec<u64> = entries.iter().map(|&(id, _)| id).collect();
    let mut postings = Vec::with_capacity(ids.len());
    let mut known = Vec::with_capacity(ids.len());
    measure(
        "sg_hashcache_filter_mutable_2m_multiblock",
        ENTRIES_PER_BLOCK * SHARDS as usize * BLOCKS,
        || {
            let mut checksum = 0usize;
            for shard in 0..SHARDS {
                for block in &blocks {
                    postings.clear();
                    postings.extend_from_slice(&ids);
                    let (requests, hits) = block
                        .filter_postings_by_shard_in_place_with_known_owned(
                            &mut postings,
                            shard,
                            SHARDS,
                            Some(&mut known),
                        );
                    assert_eq!(requests, ENTRIES_PER_BLOCK);
                    assert_eq!(hits, ENTRIES_PER_BLOCK);
                    checksum = checksum
                        .wrapping_add(postings.len())
                        .wrapping_add(known.iter().filter(|&&owned| owned).count());
                    black_box(&postings);
                }
            }
            checksum as u64
        },
    );
}

fn bench_warm_small_writes() {
    let entries = entries();
    let mut runs = [0.0f64; 7];
    for (run, slot) in runs.iter_mut().enumerate() {
        // Warm the 2M-entry base outside the timed region, then issue exactly the tiny,
        // miss-only store_many batches that hash_many produces on a warm cache. Leave budget
        // headroom so every miss is admitted instead of measuring the full-cache early return.
        let cache = SeriesHashCache::new(
            APPROX_BYTES_PER_ENTRY
                * NUM_GENERATIONS as u64
                * (ENTRIES_PER_BLOCK + SMALL_WRITE_BATCHES * SMALL_WRITE_BATCH) as u64,
        );
        let block = {
            let warm_block = cache.get_block_cache("bench-tenant", "block-0");
            for chunk in entries.chunks(WRITE_BATCH) {
                warm_block.store_many(chunk);
            }
            warm_block
        };
        let batches: Vec<Vec<(u64, u64)>> = (0..SMALL_WRITE_BATCHES)
            .map(|batch| {
                (0..SMALL_WRITE_BATCH as u64)
                    .map(|offset| {
                        let id = SMALL_WRITE_BASE
                            + (run * SMALL_WRITE_BATCHES * SMALL_WRITE_BATCH) as u64
                            + (batch * SMALL_WRITE_BATCH) as u64
                            + offset;
                        (id, id.wrapping_mul(SERIES_HASH_MULTIPLIER) ^ 0x55AA)
                    })
                    .collect()
            })
            .collect();
        let start = Instant::now();
        for batch in &batches {
            block.store_many(black_box(batch));
        }
        *slot = start.elapsed().as_secs_f64() * 1000.0;
        black_box(&cache);
    }
    runs.sort_by(|a, b| a.partial_cmp(b).unwrap());
    let median_ms = runs[runs.len() / 2];
    let items = SMALL_WRITE_BATCHES * SMALL_WRITE_BATCH;
    let ns_per_item = median_ms * 1e6 / items as f64;
    let throughput = items as f64 / (median_ms / 1000.0);
    println!(
        "BENCH sg_hashcache_store_many_small_warm_2m median_ms={median_ms:.6} ns_per_item={ns_per_item:.3} throughput={throughput:.3}"
    );
}

fn bench_hashcache_large_if_requested() {
    if std::env::var_os("SG_HASHCACHE_LARGE_BENCH").is_none() {
        return;
    }
    let entries = entries();
    bench_single_block(&entries);
    bench_multi_block(&entries);
    bench_warm_small_writes();
}

fn bench_decode_series_batch_10k() {
    use mimir_storage::indexheader::{
        Config as IndexHeaderConfig, StreamBinaryReader, StreamBinaryReaderMetrics,
        BINARY_FORMAT_V2,
    };
    use mimir_storage::shipper::{upload_block, BlockMeta as ShipperBlockMeta, SourceType};
    use mimir_storage::BucketClient;
    use mimir_storegateway::bucket::{BucketBlock, BucketStore, ObjectBucketReader};
    use mimir_storegateway::bucket_index_postings::WorstCaseFetchedDataStrategy;
    use mimir_tsdb::matcher::{LabelMatcher, MatchType};

    const SERIES_COUNT: usize = 10_000;
    let specs: Vec<SeriesSpec> = (0..SERIES_COUNT)
        .map(|i| {
            let instance = format!(
                "10.{}.{}.{}:9100",
                (i / 250) / 250,
                (i / 250) % 250,
                i % 250
            );
            let pod = format!("app-{i:05}-abcde");
            let node = format!("node-{:04}", i % 500);
            let zone = ["a", "b", "c"][i % 3];
            let labels = Labels::from_pairs([
                ("__name__", "http_requests_total"),
                ("app", "web"),
                ("cluster", "prod-eu-west-1"),
                ("container", "app"),
                ("env", "prod"),
                ("instance", instance.as_str()),
                ("job", "kubernetes-pods"),
                ("namespace", "mimir-prod"),
                ("node", node.as_str()),
                ("pod", pod.as_str()),
                ("region", "eu-west-1"),
                ("team", "observability"),
                ("version", "v1.2.3"),
                ("zone", zone),
            ]);
            SeriesSpec {
                labels,
                samples: common::float_samples(0..165_000, 15_000, i as f64),
            }
        })
        .collect();

    let stage_dir = tempfile::tempdir().unwrap();
    let hdr_dir = tempfile::tempdir().unwrap();
    let staged = stage_block(stage_dir.path(), 0, 165_000, specs, SAMPLES_PER_CHUNK, 0);

    let bucket_client = BucketClient::new_in_memory("bench").for_user(TENANT);
    let mut shipped = ShipperBlockMeta::read_from_dir(&staged.dir).unwrap();
    shipped.compaction.sources = vec![staged.id];
    shipped.thanos.source = SourceType::Receive;

    let mut objects = HashMap::new();
    let index_bytes = std::fs::read(staged.dir.join("index")).unwrap();
    objects.insert(format!("{}/index", staged.id), index_bytes);
    let mut segments = Vec::new();
    for entry in std::fs::read_dir(staged.dir.join("chunks")).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name().to_string_lossy().into_owned();
        objects.insert(
            format!("{}/chunks/{name}", staged.id),
            std::fs::read(entry.path()).unwrap(),
        );
        segments.push(name);
    }
    segments.sort();
    shipped.thanos.segment_files = segments;

    let sbr = common::run(async {
        upload_block(&bucket_client, &staged.dir, Some(shipped.clone()))
            .await
            .unwrap();
        StreamBinaryReader::new(
            staged.id,
            Arc::new(bucket_client.clone()),
            hdr_dir.path(),
            IndexHeaderConfig {
                version: BINARY_FORMAT_V2,
                max_idle_file_handles: 4,
                ..Default::default()
            },
            16,
            Arc::new(StreamBinaryReaderMetrics::new(None)),
        )
        .await
        .unwrap()
    });
    let sbr = Arc::new(sbr);

    let obj_bucket = Arc::new(ObjectBucketReader::new(objects));
    let block = BucketBlock::new(
        TENANT.to_string(),
        shipped,
        obj_bucket.clone(),
        "unused".to_string(),
        mimir_storegateway::bucket::new_noop_index_cache(),
        sbr.clone(),
        mimir_storegateway::partitioner::new_gap_based_partitioners(1, 1, 1, None),
    );
    let index_reader = block.index_reader(Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    }));
    let matcher = LabelMatcher::new(MatchType::Equal, "__name__", "http_requests_total").unwrap();
    let ids = index_reader.expanded_postings(&[matcher]).unwrap();
    assert_eq!(ids.len(), SERIES_COUNT);
    let entries = index_reader
        .preload_series_entries_arena_with_cancel(&ids, &|| false)
        .unwrap();

    // Verify skip_chunks=true path via BucketStore on the same StreamBinaryReader-backed block.
    {
        let store = BucketStore::new(
            TENANT,
            obj_bucket,
            "unused",
            Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
            Default::default(),
        );
        store.block_set.add(Arc::new(block)).unwrap();
        let req = series_request("http_requests_total", 0, 165_000, true, 0);
        let resp = store.series(&req).expect("skip_chunks series");
        let decoded = common::decode_series(&resp);
        assert_eq!(decoded.len(), SERIES_COUNT);
        assert_eq!(decoded[0].labels.len(), 14);
    }

    measure("sg_decode_series_batch_10k", ids.len(), || {
        let count = index_reader
            .decode_series_batch_for_bench(black_box(&ids), black_box(&entries), 0, 165_000)
            .unwrap();
        assert_eq!(count, SERIES_COUNT);
        count as u64
    });

    let _ = sbr.close_sync();
}

fn bench_symbols_read_batch_v2() {
    use mimir_storage::indexheader::{
        Config as IndexHeaderConfig, StreamBinaryReader, StreamBinaryReaderMetrics,
        BINARY_FORMAT_V2,
    };
    use mimir_storage::shipper::{upload_block, BlockMeta as ShipperBlockMeta, SourceType};
    use mimir_storage::BucketClient;

    const SERIES_COUNT: usize = 5_000;
    const OFFSET_COUNT: usize = 5_000;
    let label_names: Vec<String> = (0..30)
        .map(|i| {
            if i == 0 {
                "__name__".to_string()
            } else {
                format!("label_{i:02}")
            }
        })
        .collect();

    let specs: Vec<SeriesSpec> = (0..SERIES_COUNT)
        .map(|i| {
            let v28 = format!("pod_{i:05}_abcde");
            let v29 = format!("instance_10_0_{}_{}_9100", i / 250, i % 250);
            let mut pairs: Vec<(&str, &str)> = Vec::with_capacity(30);
            for (li, name) in label_names.iter().enumerate() {
                let val = match li {
                    0 => "http_requests_total",
                    28 => v28.as_str(),
                    29 => v29.as_str(),
                    _ => "constant_val",
                };
                pairs.push((name.as_str(), val));
            }
            SeriesSpec {
                labels: Labels::from_pairs(pairs),
                samples: common::float_samples(0..30_000, 15_000, i as f64),
            }
        })
        .collect();

    let stage_dir = tempfile::tempdir().unwrap();
    let hdr_dir = tempfile::tempdir().unwrap();
    let staged = stage_block(stage_dir.path(), 0, 30_000, specs, SAMPLES_PER_CHUNK, 0);
    let bucket_client = BucketClient::new_in_memory("bench").for_user(TENANT);
    let mut shipped = ShipperBlockMeta::read_from_dir(&staged.dir).unwrap();
    shipped.compaction.sources = vec![staged.id];
    shipped.thanos.source = SourceType::Receive;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let sbr = rt.block_on(async {
        upload_block(&bucket_client, &staged.dir, Some(shipped))
            .await
            .unwrap();
        StreamBinaryReader::new(
            staged.id,
            Arc::new(bucket_client),
            hdr_dir.path(),
            IndexHeaderConfig {
                version: BINARY_FORMAT_V2,
                max_idle_file_handles: 4,
                ..Default::default()
            },
            16,
            Arc::new(StreamBinaryReaderMetrics::new(None)),
        )
        .await
        .unwrap()
    });
    assert_eq!(sbr.label_names_sync().unwrap().len(), 30);

    let offsets: Vec<u32> = (0..OFFSET_COUNT as u32).map(|i| i * 2).collect();
    let mut out_data = String::with_capacity(OFFSET_COUNT * 24);
    let mut out_bounds = Vec::with_capacity(OFFSET_COUNT + 1);
    {
        let r_batch = rt.block_on(sbr.symbols_reader()).unwrap();
        r_batch
            .read_batch(&offsets, &mut out_data, &mut out_bounds)
            .unwrap();
        r_batch.close().unwrap();
        let r_scalar = rt.block_on(sbr.symbols_reader()).unwrap();
        for (idx, &off) in offsets.iter().enumerate() {
            assert_eq!(
                &out_data[out_bounds[idx]..out_bounds[idx + 1]],
                r_scalar.read(off).unwrap()
            );
        }
        r_scalar.close().unwrap();
    }

    measure("sg_symbols_read_batch_v2", offsets.len(), || {
        let reader = rt.block_on(sbr.symbols_reader()).unwrap();
        reader
            .read_batch(black_box(&offsets), &mut out_data, &mut out_bounds)
            .unwrap();
        reader.close().unwrap();
        out_data.len() as u64
    });

    let _ = sbr.close_sync();
}

fn bench_decbuf_uvarint_3_4b() {
    use mimir_tsdb::encoding::{Decbuf, Encbuf};

    const COUNT: usize = 100_000;
    let mut enc = Encbuf::with_capacity(COUNT * 4);
    let mut expected_sum = 0u64;
    for i in 0..COUNT as u64 {
        let v = match i % 20 {
            0..=1 => i % 128,                                           // 10% 1-byte
            2..=6 => 128 + (i * 131) % (16_384 - 128),                  // 25% 2-byte
            7..=15 => 16_384 + (i * 4_099) % (2_097_152 - 16_384),      // 45% 3-byte
            _ => 2_097_152 + (i * 131_071) % (268_435_456 - 2_097_152), // 20% 4-byte
        };
        enc.put_uvarint64(v);
        expected_sum = expected_sum.wrapping_add(v);
    }
    let raw = enc.into_vec();
    {
        let mut dec = Decbuf::new(&raw);
        let mut sum = 0u64;
        for _ in 0..COUNT {
            sum = sum.wrapping_add(dec.uvarint64().unwrap());
        }
        assert!(dec.is_empty());
        assert_eq!(sum, expected_sum);
    }

    measure("tsdb_decbuf_uvarint_3_4b", COUNT, || {
        let mut dec = Decbuf::new(black_box(raw.as_slice()));
        let mut sum = 0u64;
        for _ in 0..COUNT {
            sum = sum.wrapping_add(dec.uvarint64().unwrap());
        }
        assert_eq!(sum, expected_sum);
        sum
    });
}

fn main() {
    bench_series_for_ref_keys();
    let single_fixture = single_generation_fixture();
    let (_single, single_block) = warm_hashcache_single(&single_fixture[0]);
    bench_hashcache(
        &single_block,
        &single_fixture,
        "sg_hashcache_filter_single_gen_50k",
    );
    let multi_fixture = three_generation_fixture();
    let (_multi, multi_block) = warm_hashcache_three_generations(&multi_fixture);
    bench_hashcache(
        &multi_block,
        &multi_fixture,
        "sg_hashcache_filter_multi_gen_50k",
    );
    bench_multi_block_stream();
    bench_chunks_phase_subranges();
    bench_series_overlap_merge();
    bench_decode_series_batch_10k();
    bench_symbols_read_batch_v2();
    bench_decbuf_uvarint_3_4b();
    bench_hashcache_large_if_requested();
}
