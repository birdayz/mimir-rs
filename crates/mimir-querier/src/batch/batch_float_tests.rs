//! Rust-only regression coverage for the merged batch iterator's bulk float path
//! (upstream Go reference: pkg/querier/batch/{batch,chunk,merge,non_overlapping,stream}.go).
//!
//! These tests pin the scalar cursor as the oracle for batch fills, seeks and
//! deferred errors, and cover histogram payload lifetimes through type switches.

use super::*;
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::{new_for_encoding, ChunkError, Encoding};
use mimir_tsdb::chunkenc::{stale_nan, CounterResetHint, FloatHistogram};

fn xor_chunk(samples: &[(i64, f64)]) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusXorChunk).expect("xor chunk");
    for &(timestamp, value) in samples {
        data.add(SamplePair { timestamp, value }).expect("add");
    }
    ChunkSlice::new(samples[0].0, samples[samples.len() - 1].0, data)
}

fn histogram_chunk(points: &[(i64, u64)]) -> ChunkSlice {
    let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).expect("histogram chunk");
    for &(timestamp, count) in points {
        let h = mimir_tsdb::chunkenc::Histogram {
            counter_reset_hint: CounterResetHint::UnknownCounterReset,
            count,
            sum: count as f64,
            zero_threshold: 0.001,
            positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1],
            ..Default::default()
        };
        data.add_histogram(timestamp, &h).expect("add histogram");
    }
    ChunkSlice::new(points[0].0, points[points.len() - 1].0, data)
}

fn float_histogram_chunk(points: &[(i64, u64)]) -> ChunkSlice {
    let mut data =
        new_for_encoding(Encoding::PrometheusFloatHistogramChunk).expect("float histogram chunk");
    for &(timestamp, count) in points {
        let h = FloatHistogram {
            counter_reset_hint: CounterResetHint::UnknownCounterReset,
            count: count as f64,
            sum: count as f64,
            zero_threshold: 0.001,
            positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1.0],
            ..Default::default()
        };
        data.add_float_histogram(timestamp, &h)
            .expect("add float histogram");
    }
    ChunkSlice::new(points[0].0, points[points.len() - 1].0, data)
}

fn truncated_xor_chunk(from: i64, count: usize, step: i64, cut: usize) -> (ChunkSlice, Vec<i64>) {
    let samples: Vec<(i64, f64)> = (0..count)
        .map(|i| (from + i as i64 * step, (i * i) as f64 * 1.37 + 0.5))
        .collect();
    let full = xor_chunk(&samples);
    let bytes = full.data.marshal().expect("marshal");
    let data = new_from_encoding_id_and_bytes(
        Encoding::PrometheusXorChunk as u8,
        &bytes[..bytes.len() - cut],
    )
    .expect("truncated chunk still loads");
    let mut it = data.new_iterator(None);
    let mut valid = Vec::new();
    let mut terminated = false;
    for _ in 0..=count {
        match it.scan() {
            ValueType::Float => valid.push(it.timestamp()),
            ValueType::None => {
                terminated = true;
                break;
            }
            other => panic!("unexpected value type in XOR chunk: {other:?}"),
        }
    }
    assert!(terminated, "truncated XOR chunk scan stalled");
    assert!(it.err().is_some(), "chunk must be truncated");
    assert!(!valid.is_empty() && valid.len() < count);
    (ChunkSlice::new(from, samples[count - 1].0, data), valid)
}

fn next_float_reference(
    it: &mut BatchIterator,
    dst: &mut [(i64, f64)],
    stop_after_t: i64,
) -> (usize, ValueType) {
    let mut n = 0;
    while n < dst.len() {
        let vt = it.next();
        if vt != ValueType::Float {
            return (n, vt);
        }
        let sample = it.at();
        dst[n] = sample;
        n += 1;
        if sample.0 >= stop_after_t {
            return (n, ValueType::Float);
        }
    }
    (n, ValueType::Float)
}

fn assert_same_position(want: &BatchIterator, got: &BatchIterator, vt: ValueType) {
    assert_eq!(got.at_t(), want.at_t());
    assert_eq!(got.at_st(), want.at_st());
    assert_eq!(got.err(), want.err());
    match vt {
        ValueType::Float => {
            let (got_t, got_v) = got.at();
            let (want_t, want_v) = want.at();
            assert_eq!((got_t, got_v.to_bits()), (want_t, want_v.to_bits()));
        }
        ValueType::Histogram => assert_eq!(
            format!("{:?}", got.at_histogram()),
            format!("{:?}", want.at_histogram())
        ),
        ValueType::FloatHistogram => assert_eq!(
            format!("{:?}", got.at_float_histogram()),
            format!("{:?}", want.at_float_histogram())
        ),
        ValueType::None => {}
    }
}

fn compare_batch_step(
    want: &mut BatchIterator,
    got: &mut BatchIterator,
    want_dst: &mut [(i64, f64)],
    got_dst: &mut [(i64, f64)],
    stop: i64,
) -> (usize, ValueType) {
    let (want_n, want_vt) = next_float_reference(want, want_dst, stop);
    let (got_n, got_vt) = got.next_float_batch(got_dst, stop);
    assert_eq!(got_vt, want_vt, "stop={stop}");
    assert_eq!(got_n, want_n, "stop={stop}");
    for idx in 0..want_n {
        assert_eq!(
            (got_dst[idx].0, got_dst[idx].1.to_bits()),
            (want_dst[idx].0, want_dst[idx].1.to_bits()),
            "stop={stop}"
        );
    }
    assert_same_position(want, got, want_vt);
    (want_n, want_vt)
}

#[test]
fn merged_batch_interleaves_batch_seek_and_next_through_both_histogram_types() {
    let chunks = || {
        vec![
            xor_chunk(&[
                (0, 0.5),
                (1, 1.5),
                (2, 2.5),
                (3, 3.5),
                (4, 4.5),
                (5, 5.5),
                (6, 6.5),
                (7, 7.5),
            ]),
            xor_chunk(&[
                (1, 10.5),
                (2, 20.5),
                (3, 30.5),
                (4, 40.5),
                (5, 50.5),
                (6, 60.5),
                (8, 80.5),
            ]),
            histogram_chunk(&[(10, 1), (11, 2), (12, 3)]),
            histogram_chunk(&[(11, 4), (12, 5), (13, 6)]),
            xor_chunk(&[(20, 1.0), (21, 2.0), (22, 3.0)]),
            xor_chunk(&[(21, -1.0), (22, -2.0), (23, -3.0)]),
            float_histogram_chunk(&[(30, 1), (31, 2), (32, 3)]),
            float_histogram_chunk(&[(31, 4), (32, 5), (33, 6)]),
            xor_chunk(&[(40, 4.0), (41, 5.0), (42, 6.0)]),
            xor_chunk(&[(41, -4.0), (42, -5.0), (43, -6.0)]),
        ]
    };
    let sample_budget = chunks().iter().map(|chunk| chunk.data.len()).sum::<usize>() + 1;
    let mut want = BatchIterator::from_chunks(Labels::default(), chunks());
    let mut got = BatchIterator::from_chunks(Labels::default(), chunks());
    assert!(matches!(got.inner, BatchInner::Merged(_)));

    // Advance past the initial size-1 and size-2 refills so the merged
    // batch currently holds [2, 3] with t=3 still unread.
    let mut small = [(0_i64, 0.0_f64); 1];
    let mut want_small = [(0_i64, 0.0_f64); 1];
    for expected_t in [0_i64, 1, 2] {
        assert_eq!(
            compare_batch_step(&mut want, &mut got, &mut want_small, &mut small, i64::MAX),
            (1, ValueType::Float)
        );
        assert_eq!(got.at_t(), expected_t);
    }

    // Empty destination on a positioned merged iterator must leave cursor untouched.
    assert_eq!(
        got.next_float_batch(&mut [], i64::MAX),
        (0, ValueType::Float)
    );
    assert_same_position(&want, &got, ValueType::Float);

    // seek(current) must not move, seek(3) stays inside the buffered [2, 3]
    // batch, and next() advances to t=4 normally.
    let current = got.at_t();
    assert_eq!(got.seek(current), want.seek(current));
    assert_same_position(&want, &got, ValueType::Float);
    assert_eq!(got.seek(3), want.seek(3));
    assert_same_position(&want, &got, ValueType::Float);
    assert_eq!(got.at_t(), 3);
    assert_eq!(got.next(), want.next());
    assert_same_position(&want, &got, ValueType::Float);
    assert_eq!(got.at_t(), 4);

    // Seek beyond the currently buffered batch, then read through both
    // histogram encodings and every float tail to final EOF.
    assert_eq!(got.seek(8), want.seek(8));
    assert_same_position(&want, &got, ValueType::Float);

    let mut want_dst = [(0_i64, 0.0_f64); 3];
    let mut got_dst = [(0_i64, 0.0_f64); 3];
    let mut saw_histogram = false;
    let mut saw_float_histogram = false;
    let mut terminal = false;
    for _ in 0..=sample_budget {
        let (n, vt) = compare_batch_step(&mut want, &mut got, &mut want_dst, &mut got_dst, 21);
        match vt {
            ValueType::Histogram => {
                saw_histogram = true;
                assert_eq!(n, 0);
            }
            ValueType::FloatHistogram => {
                saw_float_histogram = true;
                assert_eq!(n, 0);
            }
            ValueType::None => {
                terminal = true;
                break;
            }
            ValueType::Float => {
                assert!(n > 0, "a non-terminal batch must consume a sample");
            }
        }
    }
    assert!(terminal, "merged batch never reached EOF");
    assert!(saw_histogram, "integer histogram arm was not exercised");
    assert!(saw_float_histogram, "float histogram arm was not exercised");
    assert!(got.err().is_none());
}

#[test]
fn merged_batch_adaptive_ramp_matches_scalar_duplicate_tie_breaks() {
    let adaptive = || {
        vec![
            xor_chunk(&[(0, 0.0), (1, 0.0), (2, 0.0), (4, 2.0)]),
            xor_chunk(&[(0, 0.0), (1, 0.0), (3, 0.0), (4, stale_nan())]),
        ]
    };
    let distinct = || {
        vec![
            xor_chunk(&[(0, 1.0), (1, 2.0), (2, 3.0), (4, 4.0)]),
            xor_chunk(&[(0, -1.0), (1, -2.0), (3, -3.0), (4, -4.0)]),
        ]
    };
    for chunks in [adaptive(), distinct()] {
        let sample_budget = chunks.iter().map(|chunk| chunk.data.len()).sum::<usize>() + 1;
        let mut scalar = BatchIterator::from_chunks(Labels::default(), chunks.clone());
        let mut expected = Vec::new();
        let mut scalar_terminal = false;
        for _ in 0..=sample_budget {
            match scalar.next() {
                ValueType::Float => {
                    let (t, v) = scalar.at();
                    expected.push((t, v.to_bits()));
                }
                ValueType::None => {
                    scalar_terminal = true;
                    break;
                }
                other => panic!("unexpected scalar type {other:?}"),
            }
        }
        assert!(scalar_terminal, "scalar drain never reached EOF");
        assert!(scalar.err().is_none());

        for cap in [1usize, 2, 3, 4, 12, 64] {
            let mut bulk = BatchIterator::from_chunks(Labels::default(), chunks.clone());
            let mut got = Vec::new();
            let mut dst = vec![(0_i64, 0.0); cap];
            let mut terminal = false;
            for _ in 0..=sample_budget {
                let (n, vt) = bulk.next_float_batch(&mut dst, i64::MAX);
                got.extend(dst[..n].iter().map(|&(t, v)| (t, v.to_bits())));
                if vt != ValueType::Float {
                    assert_eq!(vt, ValueType::None);
                    terminal = true;
                    break;
                }
                assert!(n > 0, "non-terminal batch must consume a sample");
            }
            assert!(terminal, "cap={cap} never reached EOF");
            assert_eq!(got, expected, "cap={cap}");
            assert!(bulk.err().is_none());
        }
    }
}

#[test]
fn merged_float_batch_matches_next_at_through_deferred_error_barrier() {
    let (cut, valid) = truncated_xor_chunk(0, 40, 1_000, 8);
    let healthy = xor_chunk(
        &(0..40)
            .map(|i| (500 + i * 1_000, i as f64))
            .collect::<Vec<_>>(),
    );
    let last_valid = *valid.last().expect("valid prefix");
    let healthy_histogram = histogram_chunk(&[(last_valid + 1_000, 1), (last_valid + 2_000, 2)]);
    let layouts = vec![
        vec![cut.clone()],
        vec![cut.clone(), healthy.clone()],
        vec![cut, healthy_histogram],
    ];
    for chunks in layouts {
        let sample_budget = chunks.iter().map(|chunk| chunk.data.len()).sum::<usize>() + 1;
        for cap in [1usize, 3, 12, 64, 256] {
            for stop in [i64::MIN, valid[valid.len() / 2], last_valid, i64::MAX] {
                let mut want = BatchIterator::from_chunks(Labels::default(), chunks.clone());
                let mut got = BatchIterator::from_chunks(Labels::default(), chunks.clone());
                let mut want_dst = vec![(0i64, 0f64); cap];
                let mut got_dst = vec![(0i64, 0f64); cap];
                let mut terminal = false;
                for _ in 0..=sample_budget {
                    let (want_n, want_vt) = want.next_float_batch(&mut want_dst, stop);
                    let (got_n, got_vt) = got.next_float_batch(&mut got_dst, stop);
                    assert_eq!(got_vt, want_vt, "cap={cap} stop={stop}");
                    assert_eq!(got_n, want_n, "cap={cap} stop={stop}");
                    assert_eq!(
                        got_dst[..got_n],
                        want_dst[..want_n],
                        "cap={cap} stop={stop}"
                    );
                    assert_same_position(&want, &got, want_vt);
                    assert!(
                        got_n > 0 || want_vt != ValueType::Float,
                        "non-terminal batch made no progress"
                    );
                    if want_vt != ValueType::Float {
                        terminal = true;
                        break;
                    }
                }
                assert!(
                    terminal,
                    "cap={cap} stop={stop} never reached the deferred-error barrier"
                );
            }
        }
    }
}

#[test]
fn histogram_past_corrupt_xor_last_valid_timestamp_follows_go_truncation_semantics() {
    let (cut, valid) = truncated_xor_chunk(0, 40, 1_000, 8);
    let last_valid = *valid.last().expect("valid prefix");
    let healthy_histogram = histogram_chunk(&[(last_valid + 1_000, 1), (last_valid + 2_000, 2)]);
    let sample_budget = cut.data.len() + healthy_histogram.data.len() + 1;

    let mut scalar = BatchIterator::from_chunks(
        Labels::default(),
        vec![cut.clone(), healthy_histogram.clone()],
    );
    let mut scalar_prefix = Vec::new();
    let mut scalar_types = Vec::new();
    for _ in 0..=sample_budget {
        match scalar.next() {
            ValueType::Float => {
                let (t, v) = scalar.at();
                scalar_prefix.push((t, v.to_bits()));
                scalar_types.push(ValueType::Float);
            }
            ValueType::Histogram => {
                let (t, _) = scalar.at_histogram();
                scalar_prefix.push((t, 0));
                scalar_types.push(ValueType::Histogram);
            }
            ValueType::None => break,
            other => panic!("unexpected value type after corrupt chunk: {other:?}"),
        }
    }
    // The failed partition is silently dropped; the healthy later histogram still merges.
    assert!(scalar.err().is_none());
    assert_eq!(
        scalar_prefix.iter().map(|&(t, _)| t).collect::<Vec<_>>(),
        valid
            .iter()
            .copied()
            .chain([last_valid + 1_000, last_valid + 2_000])
            .collect::<Vec<_>>()
    );

    for cap in [1usize, 3, 12, 64, 256] {
        let mut bulk = BatchIterator::from_chunks(
            Labels::default(),
            vec![cut.clone(), healthy_histogram.clone()],
        );
        let mut dst = vec![(0_i64, 0.0); cap];
        let mut prefix = Vec::new();
        let mut types = Vec::new();
        for _ in 0..=sample_budget {
            let (n, vt) = bulk.next_float_batch(&mut dst, i64::MAX);
            prefix.extend(dst[..n].iter().map(|&(t, v)| (t, v.to_bits())));
            for _ in 0..n {
                types.push(ValueType::Float);
            }
            match vt {
                ValueType::None => break,
                ValueType::Float => assert!(n > 0, "non-terminal batch must consume a sample"),
                ValueType::Histogram | ValueType::FloatHistogram => {
                    types.push(vt);
                    let t = if vt == ValueType::Histogram {
                        bulk.at_histogram().0
                    } else {
                        bulk.at_float_histogram().0
                    };
                    prefix.push((t, 0));
                }
            }
        }
        assert_eq!(types, scalar_types, "cap={cap}");
        assert_eq!(prefix, scalar_prefix, "cap={cap}");
        assert!(bulk.err().is_none(), "cap={cap} must silently truncate");
        assert_eq!(bulk.seek(i64::MAX), ValueType::None);
        assert!(bulk.err().is_some(), "seek must surface the failed chunk");
    }
}

#[test]
fn merge_adapter_drops_inactive_histogram_payloads_on_type_switch() {
    let integer_histogram = histogram_chunk(&[(0, 1)]);
    let float_histogram = float_histogram_chunk(&[(10, 4)]);
    let float = xor_chunk(&[(20, 1.0)]);
    let trailing_histogram = histogram_chunk(&[(30, 7)]);
    for (chunks, want_types) in [
        (
            vec![integer_histogram.clone(), float.clone()],
            vec![ValueType::Histogram, ValueType::Float],
        ),
        (
            vec![float_histogram.clone(), float],
            vec![ValueType::FloatHistogram, ValueType::Float],
        ),
        (
            vec![integer_histogram, float_histogram.clone()],
            vec![ValueType::Histogram, ValueType::FloatHistogram],
        ),
        (
            vec![float_histogram, trailing_histogram],
            vec![ValueType::FloatHistogram, ValueType::Histogram],
        ),
    ] {
        let mut it = GoMergeAdapter::new(partition_chunks_owned(chunks));
        for want in want_types {
            let vt = it.next();
            assert_eq!(vt, want);
            match vt {
                ValueType::Histogram => {
                    assert!(!it.curr_batch().histogram_values.is_empty());
                    assert!(it.curr_batch().float_histogram_values.is_empty());
                }
                ValueType::FloatHistogram => {
                    assert!(!it.curr_batch().float_histogram_values.is_empty());
                    assert!(it.curr_batch().histogram_values.is_empty());
                }
                ValueType::Float => {
                    assert!(it.curr_batch().histogram_values.is_empty());
                    assert!(it.curr_batch().float_histogram_values.is_empty());
                }
                ValueType::None => panic!("unexpected EOF"),
            }
        }
        assert_eq!(it.next(), ValueType::None);
    }
}

fn xor2_chunk(samples: &[(i64, i64, f64)]) -> ChunkSlice {
    let mut chunk = mimir_tsdb::chunkenc::Xor2Chunk::new();
    {
        let mut app = chunk.appender().expect("xor2 appender");
        for &(st, t, v) in samples {
            app.append(st, t, v).expect("append xor2 sample");
        }
    }
    let mut wrapped = mimir_storage::chunk::PrometheusXor2Chunk::new();
    wrapped
        .unmarshal_from_buf(chunk.as_bytes())
        .expect("xor2 wrapper");
    ChunkSlice::new(
        samples[0].1,
        samples[samples.len() - 1].1,
        Arc::new(wrapped) as Arc<dyn EncodedChunk>,
    )
}

#[test]
fn xor2_chunks_report_zero_start_timestamps_on_every_batch_iterator_path() {
    // One BatchIterator, two time-overlapping Xor2 chunks with distinct nonzero STs.
    // Go's merged iteratorAdapter.AtST is unimplemented and returns zero (batch.go:175-179).
    let chunks = vec![
        xor2_chunk(&[(11, 100, 1.0), (12, 200, 2.0), (13, 400, 4.0)]),
        xor2_chunk(&[(21, 100, 10.0), (22, 300, 3.0), (23, 500, 5.0)]),
    ];
    let mut merged = BatchIterator::from_chunks(Labels::default(), chunks.clone());
    let mut dst = [(0, 0.0); 8];
    let mut st = [99; 8];
    let (n, vt) = merged.next_float_batch_with_st(&mut dst, &mut st, i64::MAX);
    assert_eq!(vt, ValueType::None);
    assert_eq!(n, 5);
    assert_eq!(
        dst[..n]
            .iter()
            .map(|&(t, v)| (t, v.to_bits()))
            .collect::<Vec<_>>(),
        vec![
            (100, 10.0f64.to_bits()),
            (200, 2.0f64.to_bits()),
            (300, 3.0f64.to_bits()),
            (400, 4.0f64.to_bits()),
            (500, 5.0f64.to_bits()),
        ]
    );
    assert_eq!(&st[..n], &[0, 0, 0, 0, 0]);

    let mut scalar = BatchIterator::from_chunks(Labels::default(), chunks.clone());
    let mut scalar_sts = Vec::new();
    for _ in 0..5 {
        let vt = scalar.next();
        if vt == ValueType::None {
            break;
        }
        assert_eq!(vt, ValueType::Float);
        scalar_sts.push((scalar.at_t(), scalar.at_st()));
    }
    assert_eq!(
        scalar_sts,
        vec![(100, 0), (200, 0), (300, 0), (400, 0), (500, 0)]
    );

    // Go iteratorAdapter.AtST is unimplemented on the non-overlapping path too.
    let chunks = vec![
        xor2_chunk(&[(101, 100, 1.0), (102, 200, 2.0)]),
        xor2_chunk(&[(201, 300, 3.0), (202, 400, 4.0)]),
    ];
    let mut it = BatchIterator::from_chunks(Labels::default(), chunks);
    let mut st = [0; 4];
    let mut got = Vec::new();
    let mut sts = Vec::new();
    let mut eof = false;
    for _ in 0..4 {
        let (n, vt) = it.next_float_batch_with_st(&mut dst, &mut st, i64::MAX);
        got.extend_from_slice(&dst[..n]);
        sts.extend_from_slice(&st[..n]);
        if vt == ValueType::None {
            eof = true;
            break;
        }
        assert!(n > 0 || vt != ValueType::Float);
    }
    assert!(eof);
    assert_eq!(got, vec![(100, 1.0), (200, 2.0), (300, 3.0), (400, 4.0)]);
    assert_eq!(sts, vec![0, 0, 0, 0]);
    let mut scalar = BatchIterator::from_chunks(
        Labels::default(),
        vec![
            xor2_chunk(&[(101, 100, 1.0), (102, 200, 2.0)]),
            xor2_chunk(&[(201, 300, 3.0), (202, 400, 4.0)]),
        ],
    );
    let mut scalar_sts = Vec::new();
    for _ in 0..5 {
        let vt = scalar.next();
        if vt == ValueType::None {
            break;
        }
        scalar_sts.push((scalar.at_t(), scalar.at_st()));
    }
    assert_eq!(scalar_sts, vec![(100, 0), (200, 0), (300, 0), (400, 0)]);
}

#[test]
fn wrapped_xor2_iterator_opts_into_st_batch_and_short_buffers_do_not_advance() {
    use mimir_storage::chunk::prometheus_chunk::PrometheusXor2Chunk;

    let mut raw = mimir_tsdb::chunkenc::Xor2Chunk::new();
    {
        let mut app = raw.appender().expect("xor2 appender");
        for &(st, t, v) in &[(700, 1_000, 1.5), (800, 2_000, 2.5)] {
            app.append(st, t, v).expect("append");
        }
    }
    let mut chunk = PrometheusXor2Chunk::new();
    chunk.unmarshal_from_buf(raw.as_bytes()).expect("unmarshal");

    // An in-tree-style tracking wrapper forwards at_st and the old bulk method but not the
    // ST-aware method. It must decline the optional ST bulk read rather than emit zero STs.
    #[derive(Debug)]
    struct ForwardingIterator {
        inner: Box<dyn mimir_storage::chunk::Iterator>,
    }
    impl mimir_storage::chunk::Iterator for ForwardingIterator {
        fn scan(&mut self) -> ValueType {
            self.inner.scan()
        }
        fn find_at_or_after(&mut self, time: i64) -> ValueType {
            self.inner.find_at_or_after(time)
        }
        fn value(&self) -> SamplePair {
            self.inner.value()
        }
        fn at_histogram(&mut self) -> (i64, mimir_tsdb::chunkenc::Histogram) {
            self.inner.at_histogram()
        }
        fn at_float_histogram(&mut self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
            self.inner.at_float_histogram()
        }
        fn at_histogram_ref(&self) -> Option<(i64, &mimir_tsdb::chunkenc::Histogram)> {
            self.inner.at_histogram_ref()
        }
        fn at_float_histogram_ref(&self) -> Option<(i64, &mimir_tsdb::chunkenc::FloatHistogram)> {
            self.inner.at_float_histogram_ref()
        }
        fn timestamp(&self) -> i64 {
            self.inner.timestamp()
        }
        fn at_st(&self) -> i64 {
            self.inner.at_st()
        }
        fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
            self.inner.batch(size, value_type)
        }
        fn err(&self) -> Option<ChunkError> {
            self.inner.err()
        }
        fn fill_float_samples(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> usize {
            self.inner.fill_float_samples(dst, stop_after_t)
        }
    }

    #[derive(Debug)]
    struct ForwardingChunk {
        inner: Box<dyn EncodedChunk>,
    }
    impl EncodedChunk for ForwardingChunk {
        fn add(&mut self, sample: SamplePair) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
            self.inner.add(sample)
        }
        fn add_histogram(
            &mut self,
            timestamp: i64,
            histogram: &mimir_tsdb::chunkenc::Histogram,
        ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
            self.inner.add_histogram(timestamp, histogram)
        }
        fn add_float_histogram(
            &mut self,
            timestamp: i64,
            histogram: &mimir_tsdb::chunkenc::FloatHistogram,
        ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
            self.inner.add_float_histogram(timestamp, histogram)
        }
        fn new_iterator(
            &self,
            reuse: Option<Box<dyn mimir_storage::chunk::Iterator>>,
        ) -> Box<dyn mimir_storage::chunk::Iterator> {
            Box::new(ForwardingIterator {
                inner: self.inner.new_iterator(reuse),
            })
        }
        fn marshal(&self) -> Result<Vec<u8>, ChunkError> {
            self.inner.marshal()
        }
        fn unmarshal_from_buf(&mut self, buf: &[u8]) -> Result<(), ChunkError> {
            self.inner.unmarshal_from_buf(buf)
        }
        fn encoding(&self) -> Encoding {
            self.inner.encoding()
        }
        fn len(&self) -> usize {
            self.inner.len()
        }
        fn as_bytes(&self) -> &[u8] {
            self.inner.as_bytes()
        }
        fn clone_box(&self) -> Box<dyn EncodedChunk> {
            Box::new(Self {
                inner: self.inner.clone_box(),
            })
        }
    }

    let wrapped = ForwardingChunk {
        inner: Box::new(chunk.clone()),
    };
    let mut iter = BatchIterator::from_chunks(
        Labels::default(),
        vec![ChunkSlice::new(
            1_000,
            2_000,
            Arc::new(wrapped) as Arc<dyn EncodedChunk>,
        )],
    );
    let mut dst = [(0, 0.0); 2];
    let mut st = [0; 2];
    let (n, vt) = iter.next_float_batch_with_st(&mut dst, &mut st, i64::MAX);
    assert_eq!((n, vt), (2, ValueType::Float));
    assert_eq!(
        dst[..n].iter().map(|&(t, _)| t).collect::<Vec<_>>(),
        vec![1_000, 2_000]
    );
    assert_eq!(&st[..n], &[0, 0]);

    // Public constructor + non-overlapping path: a short ST buffer means zero progress.
    let mut iter = BatchIterator::from_chunks(
        Labels::default(),
        vec![xor2_chunk(&[(700, 1_000, 1.5), (800, 2_000, 2.5)])],
    );
    let mut short = [999; 1];
    let (n, vt) = iter.next_float_batch_with_st(&mut dst, &mut short, i64::MAX);
    assert_eq!((n, vt), (1, ValueType::Float));
    assert_eq!(dst[0], (1_000, 1.5));
    assert_eq!(short, [0]);
    assert_eq!(iter.at_t(), 1_000);
    let mut empty: [i64; 0] = [];
    assert_eq!(
        iter.next_float_batch_with_st(&mut dst, &mut empty, i64::MAX),
        (0, ValueType::Float)
    );
    assert_eq!(iter.at_t(), 1_000);

    // The raw chunk iterator's short-buffer path itself must also be a no-op.
    let mut raw_iter = chunk.new_iterator(None);
    let mut dst = [(0, 0.0); 2];
    let mut st = [];
    assert_eq!(
        raw_iter.fill_float_samples_with_st(&mut dst, &mut st, i64::MAX),
        0
    );
    assert_eq!(raw_iter.timestamp(), 0);
    assert_eq!(raw_iter.scan(), ValueType::Float);
    assert_eq!(raw_iter.timestamp(), 1_000);
}

/// XOR chunk whose first sample decode fails immediately: one sample is announced in the
/// header, but the payload has no bytes for the first timestamp/value.
fn corrupt_first_decode_xor_chunk(from: i64, through: i64) -> ChunkSlice {
    let data = new_from_encoding_id_and_bytes(Encoding::PrometheusXorChunk as u8, &[0, 1]).unwrap();
    ChunkSlice::new(from, through, data)
}

#[test]
fn batch_read_ahead_one_sample_then_corrupt_chunk_seek_surfaces_error() {
    let chunk_a = xor_chunk(&[(1_000, 1.0)]);
    let chunk_b = corrupt_first_decode_xor_chunk(2_000, 3_000);
    let chunk_c = xor_chunk(&[(10_000, 10.0)]);

    // The corrupt chunk must fail on its very first decode, before any valid sample.
    let mut probe = chunk_b.data.new_iterator(None);
    assert_eq!(probe.scan(), ValueType::None);
    assert!(probe.err().is_some());

    let mut it = BatchIterator::from_chunks(Labels::default(), vec![chunk_a, chunk_b, chunk_c]);
    let mut dst = [(0_i64, 0.0_f64); 4];
    let (n, vt) = it.next_float_batch(&mut dst, i64::MAX);
    assert_eq!((n, vt), (1, ValueType::Float));
    assert_eq!(dst[0], (1_000, 1.0));
    assert!(it.err().is_none());

    // Go's merge read-ahead reaches chunk B while serving chunk A. Seeking past A therefore
    // re-seeks the failed partition and returns ValNone with the chunk error.
    assert_eq!(it.seek(10_000), ValueType::None);
    assert!(it.err().is_some());
}

#[test]
fn batch_read_ahead_stops_at_chunk_boundary_and_seek_surfaces_corrupt_chunk() {
    let chunk_a = xor_chunk(&[(1_000, 1.0)]);
    let chunk_b = corrupt_first_decode_xor_chunk(2_000, 3_000);
    let chunk_c = xor_chunk(&[(10_000, 10.0)]);

    let mut probe = chunk_b.data.new_iterator(None);
    assert_eq!(probe.scan(), ValueType::None);
    assert!(probe.err().is_some());

    use mimir_storage::series::Series;

    struct ChunkSeries(Vec<ChunkSlice>);

    impl Series for ChunkSeries {
        fn labels(&self) -> Labels {
            Labels::default()
        }

        fn iterator(&self) -> Box<dyn SeriesIterator> {
            Box::new(BatchIterator::from_chunks(
                Labels::default(),
                self.0.clone(),
            ))
        }
    }

    let source1_samples = (1..=63)
        .map(|t| mimir_storage::series::SamplePair::new(t, t as f64))
        .chain([
            mimir_storage::series::SamplePair::new(1_500, 1.5),
            mimir_storage::series::SamplePair::new(12_000, 12.0),
        ])
        .collect();
    let source0 = ChunkSeries(vec![chunk_a, chunk_b, chunk_c]);
    let source1 =
        mimir_storage::series::ConcreteSeries::new(Labels::default(), source1_samples, Vec::new());
    let chained = crate::blocks_store_queryable::ChainedSeries::new(
        Labels::default(),
        vec![Arc::new(source0), Arc::new(source1)],
    );
    let mut it = chained.iterator();

    let mut dst = [(0_i64, 0.0_f64); 64];
    let (n, vt) = it.next_float_batch(&mut dst, i64::MAX);
    assert_eq!((n, vt), (64, ValueType::Float));
    assert_eq!(
        dst[..63].iter().map(|&(t, _)| t).collect::<Vec<_>>(),
        (1..=63).collect::<Vec<_>>()
    );
    assert_eq!(dst[63], (1_000, 1.0));
    assert!(it.err().is_none());

    // Go's iteratorAdapter.Seek re-seeks the failed source, so the chain stops with the
    // chunk error instead of reaching chunk C.
    assert_eq!(it.seek(10_000), ValueType::None);
    assert!(it.err().is_some());
}

#[derive(Debug)]
struct NoFillIterator {
    inner: Box<dyn ChunkIterator>,
}

impl ChunkIterator for NoFillIterator {
    fn scan(&mut self) -> ValueType {
        self.inner.scan()
    }
    fn find_at_or_after(&mut self, time: i64) -> ValueType {
        self.inner.find_at_or_after(time)
    }
    fn value(&self) -> SamplePair {
        self.inner.value()
    }
    fn at_histogram(&mut self) -> (i64, mimir_tsdb::chunkenc::Histogram) {
        self.inner.at_histogram()
    }
    fn at_float_histogram(&mut self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        self.inner.at_float_histogram()
    }
    fn at_histogram_ref(&self) -> Option<(i64, &mimir_tsdb::chunkenc::Histogram)> {
        self.inner.at_histogram_ref()
    }
    fn at_float_histogram_ref(&self) -> Option<(i64, &mimir_tsdb::chunkenc::FloatHistogram)> {
        self.inner.at_float_histogram_ref()
    }
    fn timestamp(&self) -> i64 {
        self.inner.timestamp()
    }
    fn at_st(&self) -> i64 {
        self.inner.at_st()
    }
    fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
        self.inner.batch(size, value_type)
    }
    fn err(&self) -> Option<ChunkError> {
        self.inner.err()
    }
}

#[derive(Debug)]
struct NoFillChunk {
    inner: Box<dyn EncodedChunk>,
}

impl EncodedChunk for NoFillChunk {
    fn add(&mut self, sample: SamplePair) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
        self.inner.add(sample)
    }
    fn add_histogram(
        &mut self,
        timestamp: i64,
        histogram: &mimir_tsdb::chunkenc::Histogram,
    ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
        self.inner.add_histogram(timestamp, histogram)
    }
    fn add_float_histogram(
        &mut self,
        timestamp: i64,
        histogram: &mimir_tsdb::chunkenc::FloatHistogram,
    ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
        self.inner.add_float_histogram(timestamp, histogram)
    }
    fn new_iterator(&self, _reuse: Option<Box<dyn ChunkIterator>>) -> Box<dyn ChunkIterator> {
        Box::new(NoFillIterator {
            inner: self.inner.new_iterator(None),
        })
    }
    fn marshal(&self) -> Result<Vec<u8>, ChunkError> {
        self.inner.marshal()
    }
    fn unmarshal_from_buf(&mut self, buf: &[u8]) -> Result<(), ChunkError> {
        self.inner.unmarshal_from_buf(buf)
    }
    fn encoding(&self) -> Encoding {
        self.inner.encoding()
    }
    fn len(&self) -> usize {
        self.inner.len()
    }
    fn as_bytes(&self) -> &[u8] {
        self.inner.as_bytes()
    }
    fn clone_box(&self) -> Box<dyn EncodedChunk> {
        Box::new(Self {
            inner: self.inner.clone_box(),
        })
    }
}

pub(super) fn without_float_fill(chunk: &ChunkSlice) -> ChunkSlice {
    ChunkSlice::new(
        chunk.from,
        chunk.through,
        Arc::new(NoFillChunk {
            inner: chunk.data.clone_box(),
        }) as Arc<dyn EncodedChunk>,
    )
}

#[test]
fn float_lane_matches_scan_for_fill_less_iterator() {
    let samples = (0..120)
        .map(|i| {
            (
                1_000 + i * 1_000 + if i % 9 == 0 { 10_000 } else { 0 },
                match i % 11 {
                    0 => f64::NAN,
                    1 => stale_nan(),
                    2 => -0.0,
                    3 => f64::INFINITY,
                    _ => (i as f64 * 0.75).sin(),
                },
            )
        })
        .collect::<Vec<_>>();
    let full = xor_chunk(&samples);
    let (truncated, _) = truncated_xor_chunk(1_000, 120, 1_000, 8);
    let layouts = [
        vec![full.clone()],
        vec![full.clone(), truncated.clone()],
        vec![truncated, full],
        vec![xor_chunk(&samples[..30]), xor_chunk(&samples[30..])],
    ];

    for (layout_idx, chunks) in layouts.iter().enumerate() {
        let wrapped = chunks.iter().map(without_float_fill).collect::<Vec<_>>();

        // Scalar next/at and seek trace. The wrapper declines fill_float_samples,
        // so this exercises the scan fallback lane for every sample.
        let mut want = BatchIterator::from_chunks(Labels::default(), chunks.clone());
        let mut got = BatchIterator::from_chunks(Labels::default(), wrapped.clone());
        for step in 0..400 {
            let (want_vt, got_vt) = if step % 13 == 6 {
                let target = match step % 39 {
                    6 => 0,
                    19 => 30_000,
                    _ => 90_000,
                };
                (want.seek(target), got.seek(target))
            } else {
                (want.next(), got.next())
            };
            assert_eq!(got_vt, want_vt, "layout={layout_idx} step={step}");
            assert_eq!(got.err(), want.err(), "layout={layout_idx} step={step}");
            if want_vt == ValueType::None {
                break;
            }
            if want_vt == ValueType::Float {
                let (wt, wv) = want.at();
                let (gt, gv) = got.at();
                assert_eq!(
                    (gt, gv.to_bits()),
                    (wt, wv.to_bits()),
                    "layout={layout_idx} step={step}"
                );
            }
            assert_eq!(got.at_t(), want.at_t(), "layout={layout_idx} step={step}");
            assert_eq!(got.at_st(), want.at_st(), "layout={layout_idx} step={step}");
        }

        for cap in [1usize, 3, 12, 64] {
            for stop in [i64::MIN, 15_000, 60_000, i64::MAX] {
                let mut want = BatchIterator::from_chunks(Labels::default(), chunks.clone());
                let mut got = BatchIterator::from_chunks(Labels::default(), wrapped.clone());
                for call in 0..400 {
                    let mut want_dst = vec![(0i64, 0f64); cap];
                    let mut got_dst = vec![(0i64, 0f64); cap];
                    let (want_n, want_vt) = want.next_float_batch(&mut want_dst, stop);
                    let (got_n, got_vt) = got.next_float_batch(&mut got_dst, stop);
                    assert_eq!(
                        (got_n, got_vt),
                        (want_n, want_vt),
                        "layout={layout_idx} cap={cap} stop={stop} call={call}"
                    );
                    for idx in 0..want_n {
                        assert_eq!(
                            (got_dst[idx].0, got_dst[idx].1.to_bits()),
                            (want_dst[idx].0, want_dst[idx].1.to_bits()),
                            "layout={layout_idx} cap={cap} stop={stop} call={call} idx={idx}"
                        );
                    }
                    assert_eq!(got.err(), want.err(), "layout={layout_idx} call={call}");
                    if want_n == 0 {
                        break;
                    }
                }
            }
        }
    }
}

#[test]
fn mixed_xor_histogram_xor_matches_next_and_at_accessors() {
    let chunks = vec![
        xor_chunk(&[(1_000, 1.5), (2_000, 2.5)]),
        histogram_chunk(&[(3_000, 3), (4_000, 7)]),
        xor_chunk(&[(5_000, 5.5), (6_000, 6.5)]),
    ];
    let mut it = BatchIterator::from_chunks(Labels::default(), chunks);
    let expected = [
        (ValueType::Float, 1_000),
        (ValueType::Float, 2_000),
        (ValueType::Histogram, 3_000),
        (ValueType::Histogram, 4_000),
        (ValueType::Float, 5_000),
        (ValueType::Float, 6_000),
    ];
    for (vt, timestamp) in expected {
        assert_eq!(it.next(), vt);
        assert_eq!(it.at_t(), timestamp);
        match vt {
            ValueType::Float => {
                let (at_t, value) = it.at();
                assert_eq!(at_t, timestamp);
                assert_eq!(it.at_st(), 0);
                let expected_value: f64 = if timestamp == 1_000 {
                    1.5
                } else if timestamp == 2_000 {
                    2.5
                } else if timestamp == 5_000 {
                    5.5
                } else {
                    6.5
                };
                assert_eq!(value.to_bits(), expected_value.to_bits());
            }
            ValueType::Histogram => {
                let (at_t, histogram) = it.at_histogram();
                assert_eq!(at_t, timestamp);
                assert_eq!(histogram.count, if timestamp == 3_000 { 3 } else { 7 });
                let (float_t, float_histogram) = it.at_float_histogram();
                assert_eq!(float_t, timestamp);
                assert_eq!(
                    float_histogram.count,
                    if timestamp == 3_000 { 3.0 } else { 7.0 }
                );
            }
            other => panic!("unexpected mixed value type {other:?}"),
        }
    }
    assert_eq!(it.next(), ValueType::None);
    assert!(it.err().is_none());
}

#[test]
fn pending_batch_split_preserves_chunk_through_for_boxed_samples() {
    let mut batch = PendingBatch::new();
    batch.other.push_back(PendingSample {
        vt: ValueType::Histogram,
        t: 1_000,
        value: PendingValue::Histogram(Box::default()),
        chunk_through: 9_000,
    });
    batch.other.push_back(PendingSample {
        vt: ValueType::Float,
        t: 2_000,
        value: PendingValue::Float(2.5),
        chunk_through: 9_000,
    });
    batch.other.push_back(PendingSample {
        vt: ValueType::Float,
        t: 3_000,
        value: PendingValue::Float(3.5),
        chunk_through: 9_000,
    });
    batch.chunk_through = 9_000;

    let tail = batch.split_off(1);
    assert_eq!(tail.chunk_through, 9_000);
    assert_eq!(tail.other.len(), 2);
    assert_eq!(tail.other[0].t, 2_000);
    assert_eq!(tail.other[1].t, 3_000);
    assert_eq!(batch.other.len(), 1);
}
