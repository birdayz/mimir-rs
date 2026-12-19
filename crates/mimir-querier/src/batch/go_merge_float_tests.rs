//! Differential tests for the float-only overlapping merge against GoMergeAdapter.

use super::*;
use crate::batch::go_merge::GoMergeAdapter;
use crate::batch::go_merge_float::FloatGoMergeAdapter;
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair};
use mimir_tsdb::chunkenc::stale_nan;

fn xor_chunk(samples: &[(i64, f64)]) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).expect("xor chunk");
    for &(timestamp, value) in samples {
        data.add(SamplePair { timestamp, value }).expect("add");
    }
    ChunkSlice::new(samples[0].0, samples[samples.len() - 1].0, data)
}

fn raw_chunk(bytes: Vec<u8>, from: i64, through: i64) -> ChunkSlice {
    let data = new_from_encoding_id_and_bytes(Encoding::PrometheusXorChunk as u8, &bytes)
        .expect("xor chunk bytes");
    ChunkSlice::new(from, through, data)
}

fn adapters(chunks: Vec<ChunkSlice>) -> (GoMergeAdapter, FloatGoMergeAdapter) {
    (
        GoMergeAdapter::new(partition_chunks_owned(chunks.clone())),
        FloatGoMergeAdapter::new(partition_chunks_owned(chunks)),
    )
}

#[derive(Debug, Clone, PartialEq)]
enum Observation {
    Scalar(ValueType),
    Batch(usize, ValueType, Vec<(i64, u64)>),
}

fn assert_same(
    want: &GoMergeAdapter,
    got: &FloatGoMergeAdapter,
    want_obs: Observation,
    got_obs: Observation,
    case: usize,
    op_idx: usize,
) {
    let context = format!("case {case} op {op_idx}");
    assert_eq!(got_obs, want_obs, "{context}: op result");
    assert_eq!(got.timestamp(), want.timestamp(), "{context}: timestamp");
    let (wt, wv) = want.float();
    let (gt, gv) = got.float();
    assert_eq!((gt, gv.to_bits()), (wt, wv.to_bits()), "{context}: float");
    assert_eq!(got.err(), want.err(), "{context}: err");
    assert_eq!(got.ramp_state(), want.ramp_state(), "{context}: ramp");
}

fn observe_next(it_vt: ValueType) -> Observation {
    Observation::Scalar(it_vt)
}

fn bits(dst: &[(i64, f64)], n: usize) -> Vec<(i64, u64)> {
    dst[..n].iter().map(|&(t, v)| (t, v.to_bits())).collect()
}

fn run_ops(chunks: Vec<ChunkSlice>, ops: &[TestOp], case: usize) {
    let (mut want, mut got) = adapters(chunks);
    for (op_idx, op) in ops.iter().enumerate() {
        match *op {
            TestOp::Next => {
                let w = want.next();
                let g = got.next();
                assert_same(&want, &got, observe_next(w), observe_next(g), case, op_idx);
            }
            TestOp::Seek(t) => {
                let w = want.seek(t);
                let g = got.seek(t);
                assert_same(
                    &want,
                    &got,
                    Observation::Scalar(w),
                    Observation::Scalar(g),
                    case,
                    op_idx,
                );
            }
            TestOp::Batch(cap, stop) => {
                let mut wd = vec![(0_i64, 0.0_f64); cap];
                let mut gd = vec![(0_i64, 0.0_f64); cap];
                let (wn, wv) = want.next_float_batch(&mut wd, stop);
                let (gn, gv) = got.next_float_batch(&mut gd, stop);
                assert_same(
                    &want,
                    &got,
                    Observation::Batch(wn, wv, bits(&wd, wn)),
                    Observation::Batch(gn, gv, bits(&gd, gn)),
                    case,
                    op_idx,
                );
            }
            TestOp::BatchSt(cap, stop) => {
                let mut wd = vec![(0_i64, 0.0_f64); cap];
                let mut gd = vec![(0_i64, 0.0_f64); cap];
                let mut st = vec![99_i64; cap];
                let (wn, wv) = want.next_float_batch(&mut wd, stop);
                let (gn, gv) = {
                    // Dispatch-equivalent ST lane: generic merged path zeroes STs.
                    let (n, vt) = got.next_float_batch(&mut gd, stop);
                    st[..n].fill(0);
                    (n, vt)
                };
                assert_eq!(st[..gn], vec![0; gn], "case {case} op {op_idx}: st");
                assert_same(
                    &want,
                    &got,
                    Observation::Batch(wn, wv, bits(&wd, wn)),
                    Observation::Batch(gn, gv, bits(&gd, gn)),
                    case,
                    op_idx,
                );
            }
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum TestOp {
    Next,
    Seek(i64),
    Batch(usize, i64),
    BatchSt(usize, i64),
}

struct XorShift64(u64);

impl XorShift64 {
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn value_palette(rng: &mut XorShift64, tie: f64) -> f64 {
    match rng.below(12) {
        0 => tie,
        1 => f64::NAN,
        2 => f64::from_bits(0x7ff8_0000_0000_0001),
        3 => stale_nan(),
        4 => 0.0,
        5 => -0.0,
        6 => f64::INFINITY,
        7 => f64::NEG_INFINITY,
        _ => (rng.below(2_000) as f64 - 1_000.0) / 8.0,
    }
}

fn make_samples(rng: &mut XorShift64, count: usize, start: i64, tie: f64) -> Vec<(i64, f64)> {
    let mut t = start;
    (0..count)
        .map(|i| {
            if i > 0 {
                t += 1_000 + rng.below(4) as i64 * 1_000;
                t += rng.below(999) as i64;
            }
            (t, value_palette(rng, tie))
        })
        .collect()
}

fn random_ops(rng: &mut XorShift64, all_ts: &[i64], count: usize) -> Vec<TestOp> {
    let mut ops = Vec::with_capacity(count);
    for _ in 0..count {
        match rng.below(10) {
            0..=2 => ops.push(TestOp::Next),
            3..=5 => {
                let sample_t = all_ts[rng.below(all_ts.len())];
                let t = match rng.below(10) {
                    0 => sample_t,
                    1 => sample_t.saturating_add(1),
                    2 => sample_t.saturating_sub(1),
                    3 => i64::MIN,
                    4 => i64::MAX,
                    5 => sample_t.saturating_sub(1),
                    _ => sample_t,
                };
                ops.push(TestOp::Seek(t));
            }
            6..=8 => {
                let cap = [0, 1, 2, 3, 5, 7, 12, 13, 64][rng.below(9)];
                let sample_t = all_ts[rng.below(all_ts.len())];
                let stop = match rng.below(4) {
                    0 => i64::MAX,
                    1 => sample_t,
                    2 => sample_t.saturating_add(1),
                    _ => i64::MAX,
                };
                ops.push(TestOp::Batch(cap, stop));
            }
            _ => {
                let cap = [1, 3, 12][rng.below(3)];
                let sample_t = all_ts[rng.below(all_ts.len())];
                ops.push(TestOp::BatchSt(cap, sample_t));
            }
        }
    }
    ops
}

struct Generated {
    chunks: Vec<ChunkSlice>,
    all_ts: Vec<i64>,
    truncated: Option<usize>,
}

fn generate(rng: &mut XorShift64, allow_truncation: bool) -> Generated {
    let chunk_count = 2 + rng.below(4);
    let mut chunks: Vec<Option<ChunkSlice>> = Vec::new();
    let mut all_ts = Vec::new();
    let split_case = rng.below(10) == 0;
    for chunk_idx in 0..chunk_count {
        let count = 1 + rng.below(40);
        let start = if chunk_idx == 0 {
            0
        } else if rng.below(20) == 0 {
            chunks[rng.below(chunks.len())]
                .as_ref()
                .map(|c: &ChunkSlice| c.from)
                .unwrap_or(0)
        } else {
            rng.below(30) as i64 * 1_000 - 10_000
        };
        let tie = (chunk_idx as f64) * 10.0 + 1.0;
        let samples = make_samples(rng, count, start, tie);
        all_ts.extend(samples.iter().map(|s| s.0));
        chunks.push(Some(xor_chunk(&samples)));
    }

    // Replica duplicates: copy another chunk's sorted timestamps and re-value them.
    for _ in 0..chunk_count {
        if rng.below(5) == 0 && chunks.len() >= 2 {
            let dst = rng.below(chunks.len());
            let src = rng.below(chunks.len());
            if dst != src {
                if let Some(src_chunk) = &chunks[src] {
                    let mut ts = Vec::new();
                    let mut it = src_chunk.data.new_iterator(None);
                    while it.scan() == ValueType::Float {
                        ts.push(it.timestamp());
                    }
                    let mut tie_rng = XorShift64(rng.next());
                    let samples: Vec<(i64, f64)> = ts
                        .into_iter()
                        .map(|t| (t, value_palette(&mut tie_rng, dst as f64)))
                        .collect();
                    if !samples.is_empty() {
                        all_ts.extend(samples.iter().map(|s| s.0));
                        chunks[dst] = Some(xor_chunk(&samples));
                    }
                }
            }
        }
    }

    let mut chunks: Vec<ChunkSlice> = chunks.into_iter().flatten().collect();

    if split_case && !chunks.is_empty() {
        let source = chunks[rng.below(chunks.len())].clone();
        let mut samples = Vec::new();
        let mut it = source.data.new_iterator(None);
        while it.scan() == ValueType::Float {
            let sp = it.value();
            samples.push((sp.timestamp, sp.value));
        }
        if samples.len() >= 3 {
            let parts = 2 + rng.below(2.min(samples.len() - 1));
            let mut splits = Vec::new();
            let mut at = 0;
            for part in 0..parts {
                let remaining = samples.len() - at;
                let take = if part + 1 == parts {
                    remaining
                } else {
                    1 + rng.below(remaining - (parts - part - 1))
                };
                splits.push(xor_chunk(&samples[at..at + take]));
                at += take;
            }
            chunks.extend(splits);
        }
    }

    if rng.below(20) == 0 && chunks.len() >= 3 {
        let from = chunks[0].from;
        for chunk in chunks.iter_mut().take(3) {
            chunk.from = from;
        }
    }

    for chunk in &mut chunks {
        match rng.below(20) {
            0 => chunk.through = chunk.through.saturating_add(500),
            1 => chunk.through = chunk.through.saturating_sub(1),
            _ => {}
        }
    }

    let mut truncated = None;
    if allow_truncation && rng.below(5) == 0 && !chunks.is_empty() {
        let idx = rng.below(chunks.len());
        let mut samples = Vec::new();
        let mut it = chunks[idx].data.new_iterator(None);
        while it.scan() == ValueType::Float {
            let sp = it.value();
            samples.push((sp.timestamp, sp.value));
        }
        if samples.len() >= 2 {
            let full = xor_chunk(&samples);
            let bytes = full.data.marshal().expect("marshal");
            let cut = 1 + rng.below((bytes.len() - 1).min(10));
            chunks[idx] = raw_chunk(
                bytes[..bytes.len() - cut].to_vec(),
                chunks[idx].from,
                chunks[idx].through,
            );
            truncated = Some(idx);
        }
    }

    all_ts.sort_unstable();
    all_ts.dedup();
    Generated {
        chunks,
        all_ts,
        truncated,
    }
}

#[test]
fn float_merge_matches_generic_random() {
    let mut rng = XorShift64(0x9e37_79b9_7f4a_7c15);
    for case in 0..2_000 {
        let generated = generate(&mut rng, false);
        assert!(generated.truncated.is_none());
        let op_count = 8 + rng.below(23);
        let ops = random_ops(&mut rng, &generated.all_ts, op_count);
        run_ops(generated.chunks, &ops, case);
    }
}

#[test]
fn float_merge_matches_generic_truncated() {
    let a: Vec<(i64, f64)> = (0..40)
        .map(|i| (i * 1_000, i as f64 * 1.37 + 0.5))
        .collect();
    let b: Vec<(i64, f64)> = (0..30)
        .map(|i| (10_000 + i * 1_000, i as f64 * 0.75 - 3.0))
        .collect();
    let full = xor_chunk(&a);
    let bytes = full.data.marshal().expect("marshal");
    let mid = a[20].0;
    for cut in 2..bytes.len() {
        let cut_chunk = raw_chunk(bytes[..bytes.len() - cut].to_vec(), a[0].0, a[39].0);
        let chunks = vec![cut_chunk, xor_chunk(&b)];
        let scripts: Vec<Vec<TestOp>> = vec![
            (0..50).map(|_| TestOp::Next).collect(),
            vec![TestOp::Batch(1, i64::MAX); 50],
            vec![TestOp::Batch(3, i64::MAX); 50],
            vec![TestOp::Batch(12, i64::MAX); 50],
            vec![
                TestOp::Next,
                TestOp::Next,
                TestOp::Next,
                TestOp::Next,
                TestOp::Next,
                TestOp::Seek(mid),
                TestOp::Batch(4, i64::MAX),
            ],
            vec![
                TestOp::Next,
                TestOp::Next,
                TestOp::Next,
                TestOp::Next,
                TestOp::Next,
                TestOp::Seek(i64::MAX),
            ],
        ];
        for (script_idx, ops) in scripts.iter().enumerate() {
            run_ops(chunks.clone(), ops, cut * 10 + script_idx);
        }
    }

    let corrupt = raw_chunk(vec![0, 1], 0, 1_000);
    let chunks = vec![corrupt, xor_chunk(&b)];
    let (want, got) = adapters(chunks);
    assert!(want.err().is_some());
    assert_eq!(got.err(), want.err());
}

#[test]
fn float_merge_tie_break_table() {
    let cases = [
        (1.0, 2.0),
        (2.0, 1.0),
        (f64::NAN, 1.0),
        (1.0, f64::NAN),
        (stale_nan(), f64::NAN),
        (f64::NAN, stale_nan()),
        (0.0, -0.0),
        (-0.0, 0.0),
        (f64::INFINITY, f64::INFINITY),
        (1.0, 1.0),
    ];
    for (case, &(l, r)) in cases.iter().enumerate() {
        let chunks = vec![
            xor_chunk(&[(0, l), (1, 5.0)]),
            xor_chunk(&[(0, r), (2, 6.0)]),
        ];
        let (mut want, mut got) = adapters(chunks);
        assert_eq!(want.next(), ValueType::Float);
        assert_eq!(got.next(), ValueType::Float);
        let (_, wv) = want.float();
        let (_, gv) = got.float();
        let expected = if l > r { l } else { r };
        assert_eq!(wv.to_bits(), expected.to_bits(), "case {case} generic");
        assert_eq!(gv.to_bits(), expected.to_bits(), "case {case} float");
        assert_eq!(gv.to_bits(), wv.to_bits(), "case {case} parity");
    }
}

#[test]
fn float_merge_ramp_and_in_batch_seek() {
    let chunks = vec![
        xor_chunk(&[
            (0, 0.5),
            (1, 1.5),
            (2, 2.5),
            (3, 3.5),
            (4, 4.5),
            (5, 5.5),
            (6, 6.5),
        ]),
        xor_chunk(&[
            (1, 10.5),
            (2, 20.5),
            (3, 30.5),
            (4, 40.5),
            (5, 50.5),
            (6, 60.5),
        ]),
    ];
    let (mut want, mut got) = adapters(chunks);
    let mut wd = [(0_i64, 0.0_f64); 1];
    let mut gd = [(0_i64, 0.0_f64); 1];
    for _ in 0..3 {
        let (wn, wv) = want.next_float_batch(&mut wd, i64::MAX);
        let (gn, gv) = got.next_float_batch(&mut gd, i64::MAX);
        assert_eq!((gn, gv), (wn, wv));
        assert_eq!(bits(&gd, gn), bits(&wd, wn));
    }
    assert_eq!(got.ramp_state(), want.ramp_state());
    let target_t = want.curr_batch().timestamps[want.curr_batch().length - 1];
    let ramp_before = want.ramp_state().0;
    assert_eq!(want.seek(target_t), ValueType::Float);
    assert_eq!(got.seek(target_t), ValueType::Float);
    assert_eq!(got.timestamp(), target_t);
    assert_eq!(got.ramp_state().0, ramp_before);
    assert_eq!(got.ramp_state(), want.ramp_state());
    assert_eq!(got.next(), want.next());
    assert_eq!(got.timestamp(), target_t + 1);
    assert_eq!(got.ramp_state(), want.ramp_state());
}

#[test]
fn float_merge_cursor_seek_shortcut_uses_first_timestamp() {
    let chunks = vec![
        xor_chunk(&(0..12).map(|i| (i * 100, i as f64)).collect::<Vec<_>>()),
        xor_chunk(
            &(0..12)
                .map(|i| (i * 100 + 10, i as f64 + 20.0))
                .collect::<Vec<_>>(),
        ),
        xor_chunk(
            &(0..12)
                .map(|i| (i * 100 + 20, i as f64 + 40.0))
                .collect::<Vec<_>>(),
        ),
    ];
    let (mut want, mut got) = adapters(chunks);
    while want.ramp_state().0 < 8 {
        assert_eq!(want.next(), ValueType::Float);
        assert_eq!(got.next(), ValueType::Float);
        assert_eq!(got.ramp_state(), want.ramp_state());
    }
    // Past the adapter's current batch but inside a cursor's retained batch.
    let target = want.timestamp() + 150;
    let w = want.seek(target);
    let g = got.seek(target);
    assert_eq!(g, w);
    assert_eq!(got.timestamp(), want.timestamp());
    assert_eq!(got.ramp_state(), want.ramp_state());
    let (wt, wv) = want.float();
    let (gt, gv) = got.float();
    assert_eq!((gt, gv.to_bits()), (wt, wv.to_bits()));
}

#[test]
fn float_merge_fill_less_iterator_matches() {
    let mut rng = XorShift64(0x1234_5678_9abc_def0);
    let generated = generate(&mut rng, false);
    let wrapped = generated
        .chunks
        .iter()
        .map(super::batch_float_tests::without_float_fill)
        .collect::<Vec<_>>();
    let (mut want, _) = adapters(generated.chunks);
    let mut got = FloatGoMergeAdapter::new(partition_chunks_owned(wrapped));
    let ops = random_ops(&mut rng, &generated.all_ts, 30);
    for (op_idx, op) in ops.iter().enumerate() {
        match *op {
            TestOp::Next => {
                let w = want.next();
                let g = got.next();
                assert_same(
                    &want,
                    &got,
                    Observation::Scalar(w),
                    Observation::Scalar(g),
                    0,
                    op_idx,
                );
            }
            TestOp::Seek(t) => {
                let w = want.seek(t);
                let g = got.seek(t);
                assert_same(
                    &want,
                    &got,
                    Observation::Scalar(w),
                    Observation::Scalar(g),
                    0,
                    op_idx,
                );
            }
            TestOp::Batch(cap, stop) | TestOp::BatchSt(cap, stop) => {
                let mut wd = vec![(0_i64, 0.0_f64); cap];
                let mut gd = vec![(0_i64, 0.0_f64); cap];
                let (wn, wv) = want.next_float_batch(&mut wd, stop);
                let (gn, gv) = got.next_float_batch(&mut gd, stop);
                assert_same(
                    &want,
                    &got,
                    Observation::Batch(wn, wv, bits(&wd, wn)),
                    Observation::Batch(gn, gv, bits(&gd, gn)),
                    0,
                    op_idx,
                );
            }
        }
    }
}

#[test]
fn float_merge_t_max_sample() {
    let chunks = vec![
        xor_chunk(&[
            (i64::MAX - 2_000, 1.0),
            (i64::MAX - 1_000, 2.0),
            (i64::MAX, 3.0),
        ]),
        xor_chunk(&[(i64::MAX - 2_500, 4.0), (i64::MAX - 1_500, 5.0)]),
    ];
    let (mut want, mut got) = adapters(chunks);
    let mut wd = [(0_i64, 0.0_f64); 12];
    let mut gd = [(0_i64, 0.0_f64); 12];
    let (wn, wv) = want.next_float_batch(&mut wd, i64::MAX);
    let (gn, gv) = got.next_float_batch(&mut gd, i64::MAX);
    assert_eq!((gn, gv), (wn, wv));
    assert_eq!(bits(&gd, gn), bits(&wd, wn));
    assert_eq!(gd[gn - 1].0, i64::MAX);
}

#[test]
fn dispatch_selects_float_merge_only_for_all_xor_overlap() {
    let xor_a = xor_chunk(&[(0, 1.0), (2, 2.0)]);
    let xor_b = xor_chunk(&[(1, 3.0), (3, 4.0)]);
    let non_overlap_a = xor_chunk(&[(0, 1.0), (1, 2.0)]);
    let non_overlap_b = xor_chunk(&[(2, 3.0), (3, 4.0)]);
    let xor2 = {
        let mut chunk = mimir_tsdb::chunkenc::Xor2Chunk::new();
        {
            let mut app = chunk.appender().expect("xor2 appender");
            app.append(0, 1, 1.0).expect("append");
            app.append(0, 2, 2.0).expect("append");
        }
        let mut wrapped = mimir_storage::chunk::PrometheusXor2Chunk::new();
        wrapped
            .unmarshal_from_buf(chunk.as_bytes())
            .expect("xor2 wrapper");
        ChunkSlice::new(1, 2, Arc::new(wrapped) as Arc<dyn EncodedChunk>)
    };
    let histogram = {
        let mut data =
            new_for_encoding(Encoding::PrometheusHistogramChunk).expect("histogram chunk");
        let h = mimir_tsdb::chunkenc::Histogram {
            count: 1,
            sum: 1.0,
            positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1],
            ..Default::default()
        };
        data.add_histogram(1, &h).expect("add histogram");
        ChunkSlice::new(1, 2, data)
    };
    let float_histogram = {
        let mut data = new_for_encoding(Encoding::PrometheusFloatHistogramChunk)
            .expect("float histogram chunk");
        let h = mimir_tsdb::chunkenc::FloatHistogram {
            count: 1.0,
            sum: 1.0,
            positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1.0],
            ..Default::default()
        };
        data.add_float_histogram(1, &h)
            .expect("add float histogram");
        ChunkSlice::new(1, 2, data)
    };

    assert!(matches!(
        BatchIterator::from_chunks(Labels::default(), vec![xor_a.clone(), xor_b.clone()]).inner,
        BatchInner::MergedFloat(_)
    ));
    assert!(matches!(
        BatchIterator::from_chunks(Labels::default(), vec![xor_a.clone(), xor2]).inner,
        BatchInner::Merged(_)
    ));
    assert!(matches!(
        BatchIterator::from_chunks(Labels::default(), vec![xor_a.clone(), histogram]).inner,
        BatchInner::Merged(_)
    ));
    assert!(matches!(
        BatchIterator::from_chunks(Labels::default(), vec![xor_a.clone(), float_histogram]).inner,
        BatchInner::Merged(_)
    ));
    assert!(matches!(
        BatchIterator::from_chunks(Labels::default(), vec![non_overlap_a, non_overlap_b]).inner,
        BatchInner::NonOverlapping(_)
    ));
    let wrapped = [
        super::batch_float_tests::without_float_fill(&xor_a),
        super::batch_float_tests::without_float_fill(&xor_b),
    ];
    assert!(matches!(
        BatchIterator::from_chunks(Labels::default(), wrapped.to_vec()).inner,
        BatchInner::MergedFloat(_)
    ));
}

#[test]
fn float_stream_buffers_reach_steady_state() {
    let chunks = (0..3)
        .map(|c| {
            let samples: Vec<(i64, f64)> = (0..1_000)
                .map(|i| (i as i64 * 1_000 + c * 100, (i as i64 + c) as f64))
                .collect();
            xor_chunk(&samples)
        })
        .collect();
    let mut it = FloatGoMergeAdapter::new(partition_chunks_owned(chunks));
    let mut dst = [(0_i64, 0.0_f64); 12];
    let mut count = 0;
    let mut first = None;
    while count < 1_000 {
        let (n, vt) = it.next_float_batch(&mut dst, i64::MAX);
        count += n;
        if count >= 100 && first.is_none() {
            first = Some((it.stream_capacities().0, it.stream_capacities().1));
        }
        if vt != ValueType::Float {
            break;
        }
    }
    let (buf_cap, scratch_cap) = first.expect("100 samples");
    assert_eq!(
        (it.stream_capacities().0, it.stream_capacities().1),
        (buf_cap, scratch_cap)
    );
    assert!(buf_cap <= BATCH_SIZE * 8, "buf capacity {buf_cap}");
    assert!(
        scratch_cap <= BATCH_SIZE * 8,
        "scratch capacity {scratch_cap}"
    );
}
