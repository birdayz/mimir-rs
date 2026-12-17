//! Rust-only regression coverage for the merged batch iterator's bulk float path
//! (upstream Go reference: pkg/querier/batch/{batch,chunk,merge,non_overlapping,stream}.go).
//!
//! These tests pin the scalar cursor as the oracle for batch fills, seeks and
//! deferred errors, and cover histogram payload lifetimes through type switches.

use super::*;
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::{new_for_encoding, Encoding};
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
    let (cut, valid) = truncated_xor_chunk(0, 40, 1_000, 3);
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
                    let (_, want_vt) =
                        compare_batch_step(&mut want, &mut got, &mut want_dst, &mut got_dst, stop);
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
fn histogram_past_corrupt_xor_last_valid_timestamp_is_hidden_by_deferred_error() {
    let (cut, valid) = truncated_xor_chunk(0, 40, 1_000, 3);
    let last_valid = *valid.last().expect("valid prefix");
    let healthy_histogram = histogram_chunk(&[(last_valid + 1_000, 1), (last_valid + 2_000, 2)]);
    let sample_budget = cut.data.len() + healthy_histogram.data.len() + 1;

    let mut scalar = BatchIterator::from_chunks(
        Labels::default(),
        vec![cut.clone(), healthy_histogram.clone()],
    );
    let mut scalar_prefix = Vec::new();
    let mut scalar_terminal = false;
    for _ in 0..=sample_budget {
        match scalar.next() {
            ValueType::Float => {
                let (t, v) = scalar.at();
                scalar_prefix.push((t, v.to_bits()));
            }
            ValueType::None => {
                scalar_terminal = true;
                break;
            }
            other => panic!("histogram leaked past deferred error: {other:?}"),
        }
    }
    assert!(scalar_terminal);
    assert!(scalar.err().is_some());
    assert_eq!(
        scalar_prefix.iter().map(|&(t, _)| t).collect::<Vec<_>>(),
        valid
    );

    for cap in [1usize, 3, 12, 64, 256] {
        let mut bulk = BatchIterator::from_chunks(
            Labels::default(),
            vec![cut.clone(), healthy_histogram.clone()],
        );
        let mut dst = vec![(0_i64, 0.0); cap];
        let mut prefix = Vec::new();
        let mut terminal = false;
        for _ in 0..=sample_budget {
            let (n, vt) = bulk.next_float_batch(&mut dst, i64::MAX);
            prefix.extend(dst[..n].iter().map(|&(t, v)| (t, v.to_bits())));
            if vt != ValueType::Float {
                assert_eq!(vt, ValueType::None, "cap={cap}");
                terminal = true;
                break;
            }
            assert!(n > 0, "non-terminal batch must consume a sample");
        }
        assert!(terminal, "cap={cap} never reached the deferred error");
        assert_eq!(prefix, scalar_prefix, "cap={cap}");
        assert!(bulk.err().is_some(), "cap={cap} did not surface the error");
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
