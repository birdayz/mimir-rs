//! Regression tests for streaming (one series at a time) block merge and split compaction.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use mimir_tsdb::block::{read_meta_file, Block, BlockMetaCompaction};
use mimir_tsdb::chunkenc::{HistogramSpan, CounterResetHint, EncodedChunk, Encoding, FloatHistogram, FloatHistogramChunk, Histogram, HistogramChunk, XorChunk};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::compact::{
    compact_blocks, compact_blocks_with_float_encoding, compact_blocks_with_splitting,
    compact_blocks_with_splitting_and_float_encoding, decode_chunk_samples, write_block_from_series, CompactionSeries, SampleValue,
};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::tombstones::{write_tombstones_file, Interval, MemTombstones};

type Model = BTreeMap<Labels, Vec<(i64, f64)>>;

fn labels_for(i: usize) -> Labels {
    let name = format!("m_{i:05}");
    let idx = i.to_string();
    Labels::from_pairs([("__name__", name.as_str()), ("idx", idx.as_str())])
}

fn xor_chunk(samples: &[(i64, f64)]) -> EncodedChunk {
    let mut xc = XorChunk::new();
    {
        let mut app = xc.appender().unwrap();
        for &(t, v) in samples {
            app.append(0, t, v).unwrap();
        }
    }
    EncodedChunk::Xor(xc)
}

/// Writes a block holding series `ids` with samples `(t0 + j * step, id + j + salt)`, applying
/// `tombs` (keyed by series id) as block tombstones; mirrors them into `model`.
#[allow(clippy::too_many_arguments)]
fn make_block(
    dir: &Path,
    ids: std::ops::Range<usize>,
    mint: i64,
    maxt: i64,
    t0: i64,
    step: i64,
    n: usize,
    salt: f64,
    tombs: &[(usize, Interval)],
    model: &mut Model,
) -> PathBuf {
    let mut series = Vec::new();
    for i in ids.clone() {
        let samples: Vec<(i64, f64)> = (0..n)
            .map(|j| (t0 + j as i64 * step, (i + j) as f64 + salt))
            .collect();
        series.push(CompactionSeries {
            labels: labels_for(i),
            chunks: vec![ChunkMeta {
                ref_id: 0,
                min_time: samples[0].0,
                max_time: samples.last().unwrap().0,
                chunk: Some(xor_chunk(&samples)),
            }],
            tombstones: Vec::new(),
        });
        let entry = model.entry(labels_for(i)).or_default();
        for (t, v) in samples {
            let dead = tombs
                .iter()
                .any(|(id, iv)| *id == i && iv.in_bounds(t));
            if !dead {
                entry.push((t, v));
            }
        }
    }
    let meta = write_block_from_series(
        dir,
        mint,
        maxt,
        series,
        BlockMetaCompaction::default(),
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let bdir = dir.join(meta.ulid.to_string());
    if !tombs.is_empty() {
        let b = Block::open(&bdir).unwrap();
        let all_refs = b.index().postings("", &[""]).unwrap();
        let mut by_label = BTreeMap::new();
        for ref_id in all_refs {
            let lbls = b.index().series_labels(ref_id).unwrap();
            by_label.insert(lbls, ref_id);
        }
        drop(b);
        let ts = MemTombstones::new();
        for (id, iv) in tombs {
            let ref_id = by_label[&labels_for(*id)];
            ts.add_interval(ref_id, *iv);
        }
        write_tombstones_file(&bdir, &ts).unwrap();
    }
    bdir
}

fn finish(model: Model) -> Model {
    model
        .into_iter()
        .filter_map(|(l, mut s)| {
            s.sort_by_key(|&(t, _)| t);
            (!s.is_empty()).then_some((l, s))
        })
        .collect()
}

fn read_block(b: &Block, out: &mut Model) -> u64 {
    let idx = b.index();
    let mut num_samples = 0;
    for id in idx.postings("", &[""]).unwrap() {
        let (labels, chks) = idx.series(id).unwrap();
        let entry = out.entry(labels).or_default();
        for c in chks {
            let chunk = b.chunks().chunk(c.ref_id).unwrap();
            for s in decode_chunk_samples(&chunk).unwrap() {
                let SampleValue::Float(v) = s.value else {
                    panic!("unexpected non-float sample");
                };
                entry.push((s.t, v));
                num_samples += 1;
            }
        }
    }
    num_samples
}

fn assert_no_leftovers(dir: &Path) {
    for e in fs::read_dir(dir).unwrap() {
        let p = e.unwrap().path();
        let name = p.file_name().unwrap().to_string_lossy().into_owned();
        assert!(!name.contains(".tmp"), "leftover tmp dir: {name}");
        if p.is_dir() {
            for f in fs::read_dir(&p).unwrap() {
                let fname = f.unwrap().file_name().to_string_lossy().into_owned();
                assert!(!fname.starts_with("symbols_"), "leftover symbols file in {name}");
            }
        }
    }
}

fn open_all(dir: &Path, bdirs: &[PathBuf]) -> Vec<Block> {
    let _ = dir;
    bdirs.iter().map(|d| Block::open(d).unwrap()).collect()
}

fn overlapping_fixture(dir: &Path) -> (Vec<PathBuf>, Model) {
    let mut model = Model::new();
    let a = make_block(
        dir,
        0..50,
        0,
        100,
        0,
        10,
        10,
        0.0,
        &[(3, Interval::new(0, 100)), (4, Interval::new(20, 40))],
        &mut model,
    );
    let b = make_block(
        dir,
        25..75,
        100,
        200,
        100,
        10,
        10,
        1000.0,
        &[(30, Interval::new(150, 1000))],
        &mut model,
    );
    let c = make_block(dir, 0..10, 0, 200, 5, 20, 10, 5000.0, &[], &mut model);
    (vec![a, b, c], finish(model))
}

#[test]
fn streaming_merge_overlapping_blocks_with_tombstones() {
    for enc in [Encoding::Xor, Encoding::Xor2] {
        let dir = tempfile::tempdir().unwrap();
        let (bdirs, model) = overlapping_fixture(dir.path());
        let blocks = open_all(dir.path(), &bdirs);
        let brefs: Vec<&Block> = blocks.iter().collect();
        let meta = compact_blocks_with_float_encoding(dir.path(), &brefs, enc)
            .unwrap()
            .unwrap();
        assert_no_leftovers(dir.path());

        let out = Block::open(dir.path().join(meta.ulid.to_string())).unwrap();
        let mut got = Model::new();
        let n = read_block(&out, &mut got);
        assert_eq!(got, model, "{enc:?}");
        assert_eq!(meta.stats.num_series as usize, model.len());
        assert_eq!(meta.stats.num_samples, n);
        assert_eq!(meta.stats.num_float_samples, n);
        assert_eq!(meta.stats.num_histogram_samples, 0);
        assert_eq!(
            n as usize,
            model.values().map(Vec::len).sum::<usize>()
        );
        assert_eq!(meta.compaction.level, 2);
        assert_eq!(meta.compaction.parents.len(), 3);
        for b in &blocks {
            assert!(!read_meta_file(b.dir()).unwrap().compaction.deletable);
        }
    }
}

#[test]
fn streaming_split_overlapping_blocks_with_tombstones() {
    for shard_count in [4u64, 64] {
        let dir = tempfile::tempdir().unwrap();
        let (bdirs, model) = overlapping_fixture(dir.path());
        let blocks = open_all(dir.path(), &bdirs);
        let brefs: Vec<&Block> = blocks.iter().collect();
        let ids = compact_blocks_with_splitting(dir.path(), &brefs, shard_count).unwrap();
        assert_eq!(ids.len() as u64, shard_count);
        assert_no_leftovers(dir.path());

        let mut got = Model::new();
        let mut total_series = 0;
        let mut written = 0;
        for (shard, id) in ids.iter().enumerate() {
            let Some(id) = id else { continue };
            written += 1;
            let b = Block::open(dir.path().join(id.to_string())).unwrap();
            for l in {
                let mut m = Model::new();
                read_block(&b, &mut m);
                m.into_keys().collect::<Vec<_>>()
            } {
                assert_eq!(l.stable_hash() % shard_count, shard as u64);
            }
            total_series += b.meta().stats.num_series;
            read_block(&b, &mut got);
        }
        assert!(written >= 1);
        if shard_count == 64 {
            assert!(written < 64, "expected empty shards");
        }
        assert_eq!(got, model);
        assert_eq!(total_series as usize, model.len());
    }
}

#[test]
fn streaming_all_deleted_blocks_are_marked_deletable() {
    let dir = tempfile::tempdir().unwrap();
    let mut model = Model::new();
    let a = make_block(
        dir.path(),
        0..5,
        0,
        100,
        0,
        10,
        10,
        0.0,
        &(0..5).map(|i| (i, Interval::new(0, 1000))).collect::<Vec<_>>(),
        &mut model,
    );
    let b = make_block(
        dir.path(),
        2..7,
        100,
        200,
        100,
        10,
        10,
        0.0,
        &(2..7).map(|i| (i, Interval::new(0, 1000))).collect::<Vec<_>>(),
        &mut model,
    );
    assert!(finish(model).is_empty());
    let blocks = open_all(dir.path(), &[a, b]);
    let brefs: Vec<&Block> = blocks.iter().collect();

    let ids = compact_blocks_with_splitting(dir.path(), &brefs, 4).unwrap();
    assert!(ids.iter().all(Option::is_none));
    assert_no_leftovers(dir.path());
    for b in &blocks {
        assert!(read_meta_file(b.dir()).unwrap().compaction.deletable);
    }

    assert!(compact_blocks(dir.path(), &brefs).unwrap().is_none());
    assert_no_leftovers(dir.path());
    for b in &blocks {
        assert!(read_meta_file(b.dir()).unwrap().compaction.deletable);
    }
}

#[test]
fn streaming_large_scale_merge_and_split_round_trip() {
    const SERIES: usize = 2500;
    let dir = tempfile::tempdir().unwrap();
    let mut model = Model::new();
    let mut bdirs = Vec::new();
    for k in 0..3i64 {
        bdirs.push(make_block(
            dir.path(),
            0..SERIES,
            k * 100,
            (k + 1) * 100,
            k * 100,
            10,
            10,
            (k * 100_000) as f64,
            &[],
            &mut model,
        ));
    }
    let model = finish(model);
    let blocks = open_all(dir.path(), &bdirs);
    let brefs: Vec<&Block> = blocks.iter().collect();

    let meta = compact_blocks(dir.path(), &brefs).unwrap().unwrap();
    let out = Block::open(dir.path().join(meta.ulid.to_string())).unwrap();
    let mut got = Model::new();
    read_block(&out, &mut got);
    assert_eq!(got, model);
    assert_eq!(meta.stats.num_series as usize, SERIES);
    assert_eq!(meta.stats.num_samples as usize, SERIES * 30);
    assert_no_leftovers(dir.path());

    let ids = compact_blocks_with_splitting(dir.path(), &brefs, 8).unwrap();
    let mut got = Model::new();
    for id in ids.iter().flatten() {
        let b = Block::open(dir.path().join(id.to_string())).unwrap();
        read_block(&b, &mut got);
    }
    assert_eq!(got, model);
    assert_no_leftovers(dir.path());
}

#[test]
fn streaming_merge_and_split_histograms_and_ooo_hints() {
    let dir = tempfile::tempdir().unwrap();
    let make_hist = |count: u64, sum: f64| Histogram {
        counter_reset_hint: CounterResetHint::GaugeType,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 1,
        count,
        sum,
        positive_spans: vec![HistogramSpan { offset: 0, length: 1 }],
        positive_buckets: vec![count as i64],
        ..Histogram::default()
    };
    let make_fhist = |count: f64, sum: f64| FloatHistogram {
        counter_reset_hint: CounterResetHint::GaugeType,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 1.0,
        count,
        sum,
        positive_spans: vec![HistogramSpan { offset: 0, length: 1 }],
        positive_buckets: vec![count],
        ..FloatHistogram::default()
    };
    let encode_h = |samples: &[(i64, u64, f64)]| {
        let mut hc = HistogramChunk::new();
        let mut app = hc.appender().unwrap();
        for &(t, c, s) in samples {
            app.append_histogram(None, 0, t, &make_hist(c, s), false).unwrap();
        }
        drop(app);
        EncodedChunk::Histogram(hc)
    };
    let encode_fh = |samples: &[(i64, f64, f64)]| {
        let mut fhc = FloatHistogramChunk::new();
        let mut app = fhc.appender().unwrap();
        for &(t, c, s) in samples {
            app.append_float_histogram(None, 0, t, &make_fhist(c, s), false).unwrap();
        }
        drop(app);
        EncodedChunk::FloatHistogram(fhc)
    };

    let mut comp_ooo = BlockMetaCompaction::default();
    comp_ooo.set_out_of_order();

    let lh = Labels::from_pairs([("__name__", "hist_int")]);
    let lfh = Labels::from_pairs([("__name__", "hist_flt")]);
    let m1 = write_block_from_series(
        dir.path(),
        0,
        100,
        vec![
            CompactionSeries {
                labels: lh.clone(),
                chunks: vec![ChunkMeta {
                    ref_id: 0,
                    min_time: 10,
                    max_time: 30,
                    chunk: Some(encode_h(&[(10, 2, 1.5), (30, 4, 3.0)])),
                }],
                tombstones: Vec::new(),
            },
            CompactionSeries {
                labels: lfh.clone(),
                chunks: vec![ChunkMeta {
                    ref_id: 0,
                    min_time: 10,
                    max_time: 30,
                    chunk: Some(encode_fh(&[(10, 2.5, 1.25), (30, 5.0, 2.5)])),
                }],
                tombstones: Vec::new(),
            },
        ],
        comp_ooo.clone(),
        true,
        0,
    )
    .unwrap()
    .unwrap();
    let m2 = write_block_from_series(
        dir.path(),
        0,
        100,
        vec![
            CompactionSeries {
                labels: lh.clone(),
                chunks: vec![ChunkMeta {
                    ref_id: 0,
                    min_time: 20,
                    max_time: 40,
                    chunk: Some(encode_h(&[(20, 3, 2.0), (40, 6, 4.5)])),
                }],
                tombstones: Vec::new(),
            },
            CompactionSeries {
                labels: lfh.clone(),
                chunks: vec![ChunkMeta {
                    ref_id: 0,
                    min_time: 20,
                    max_time: 40,
                    chunk: Some(encode_fh(&[(20, 3.5, 1.75), (40, 7.0, 3.5)])),
                }],
                tombstones: Vec::new(),
            },
        ],
        comp_ooo,
        true,
        0,
    )
    .unwrap()
    .unwrap();

    let b1 = Block::open(dir.path().join(m1.ulid.to_string())).unwrap();
    let b2 = Block::open(dir.path().join(m2.ulid.to_string())).unwrap();
    let meta = compact_blocks(dir.path(), &[&b1, &b2]).unwrap().unwrap();
    assert!(meta.compaction.from_out_of_order());
    assert_eq!(meta.stats.num_series, 2);
    assert_eq!(meta.stats.num_samples, 8);
    assert_eq!(meta.stats.num_histogram_samples, 8);
    assert_eq!(meta.stats.num_float_samples, 0);

    let out = Block::open(dir.path().join(meta.ulid.to_string())).unwrap();
    for id in out.index().postings("", &[""]).unwrap() {
        let (lbls, chks) = out.index().series(id).unwrap();
        let mut ts = Vec::new();
        for c in chks {
            let chunk = out.chunks().chunk(c.ref_id).unwrap();
            for s in decode_chunk_samples(&chunk).unwrap() {
                ts.push(s.t);
                if lbls == lh {
                    assert!(matches!(s.value, SampleValue::Histogram(_)));
                } else {
                    assert!(matches!(s.value, SampleValue::FloatHistogram(_)));
                }
            }
        }
        assert_eq!(ts, vec![10, 20, 30, 40]);
    }

    let split_ids = compact_blocks_with_splitting(dir.path(), &[&b1, &b2], 2).unwrap();
    let mut split_samples = 0u64;
    for id in split_ids.iter().flatten() {
        let sb = Block::open(dir.path().join(id.to_string())).unwrap();
        split_samples += sb.meta().stats.num_histogram_samples;
    }
    assert_eq!(split_samples, 8);
    assert_no_leftovers(dir.path());
}

#[test]
fn streaming_split_reencodes_overlapping_floats_with_selected_encoding() {
    for enc in [Encoding::Xor, Encoding::Xor2] {
        let dir = tempfile::tempdir().unwrap();
        let mut model = Model::new();
        let a = make_block(dir.path(), 0..20, 0, 100, 0, 10, 10, 0.0, &[], &mut model);
        let b = make_block(dir.path(), 0..20, 0, 100, 5, 10, 10, 1000.0, &[], &mut model);
        let model = finish(model);
        let blocks = open_all(dir.path(), &[a, b]);
        let brefs: Vec<&Block> = blocks.iter().collect();

        let ids = compact_blocks_with_splitting_and_float_encoding(dir.path(), &brefs, 4, enc).unwrap();
        let mut got = Model::new();
        let mut chunks = 0;
        for id in ids.iter().flatten() {
            let out = Block::open(dir.path().join(id.to_string())).unwrap();
            read_block(&out, &mut got);
            for ref_id in out.index().postings("", &[""]).unwrap() {
                let (_, chks) = out.index().series(ref_id).unwrap();
                for c in chks {
                    assert_eq!(out.chunks().chunk(c.ref_id).unwrap().encoding(), enc);
                    chunks += 1;
                }
            }
        }
        assert!(chunks > 0);
        assert_eq!(got, model, "{enc:?}");
        assert_no_leftovers(dir.path());
    }
}
