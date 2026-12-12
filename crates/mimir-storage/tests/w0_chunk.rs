//! Upstream tests for pkg/storage/chunk.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/chunk_test.go.

use mimir_storage::chunk::{
    new_for_encoding, CounterResetHint, EncodedChunk, Encoding, FloatHistogram, Histogram,
    HistogramSpan, SamplePair, ValueType, BATCH_SIZE,
};

const STEP: i64 = 15_000;
const ALL_ENCODINGS: [Encoding; 6] = [
    Encoding::PrometheusXorChunk,
    Encoding::PrometheusXor2Chunk,
    Encoding::PrometheusHistogramChunk,
    Encoding::PrometheusFloatHistogramChunk,
    Encoding::PrometheusHistogramSTChunk,
    Encoding::PrometheusFloatHistogramSTChunk,
];

fn generate_test_histogram(i: i64) -> Histogram {
    Histogram {
        count: (12 + i * 9) as u64,
        zero_count: (2 + i) as u64,
        zero_threshold: 0.001,
        sum: 18.4 * (i + 1) as f64,
        schema: 1,
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 2,
            },
            HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        positive_buckets: vec![i + 1, 1, -1, 0],
        negative_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 2,
            },
            HistogramSpan {
                offset: 1,
                length: 2,
            },
        ],
        negative_buckets: vec![i + 1, 1, -1, 0],
        ..Default::default()
    }
}

fn generate_test_float_histogram(i: i64) -> FloatHistogram {
    generate_test_histogram(i).to_float()
}

fn expected_histogram(i: i64) -> Histogram {
    let mut h = generate_test_histogram(i);
    if i > 0 {
        h.counter_reset_hint = CounterResetHint::NotCounterReset;
    }
    h
}

fn expected_float_histogram(i: i64) -> FloatHistogram {
    let mut h = generate_test_float_histogram(i);
    if i > 0 {
        h.counter_reset_hint = CounterResetHint::NotCounterReset;
    }
    h
}

fn mk_chunk(encoding: Encoding, samples: i64) -> Box<dyn EncodedChunk> {
    let mut chunk = new_for_encoding(encoding).expect("NewForEncoding");
    for i in 0..samples {
        let overflow = match encoding {
            Encoding::PrometheusXorChunk | Encoding::PrometheusXor2Chunk => chunk.add(SamplePair {
                timestamp: i * STEP,
                value: i as f64,
            }),
            Encoding::PrometheusHistogramChunk | Encoding::PrometheusHistogramSTChunk => {
                chunk.add_histogram(i * STEP, &generate_test_histogram(i))
            }
            Encoding::PrometheusFloatHistogramChunk | Encoding::PrometheusFloatHistogramSTChunk => {
                chunk.add_float_histogram(i * STEP, &generate_test_float_histogram(i))
            }
        }
        .expect("add sample");
        assert!(overflow.is_none(), "unexpected overflow chunk");
    }
    chunk
}

fn check_sample(encoding: Encoding, i: i64, iter: &mut dyn mimir_storage::chunk::Iterator) {
    match encoding {
        Encoding::PrometheusXorChunk | Encoding::PrometheusXor2Chunk => {
            assert_eq!(ValueType::Float, iter.scan());
            let sample = iter.value();
            assert_eq!(i * STEP, sample.timestamp);
            assert_eq!(i as f64, sample.value);
        }
        Encoding::PrometheusHistogramChunk | Encoding::PrometheusHistogramSTChunk => {
            assert_eq!(ValueType::Histogram, iter.scan());
            let (ts, h) = iter.at_histogram();
            assert_eq!(i * STEP, ts);
            assert_eq!(expected_histogram(i), h);
        }
        Encoding::PrometheusFloatHistogramChunk | Encoding::PrometheusFloatHistogramSTChunk => {
            assert_eq!(ValueType::FloatHistogram, iter.scan());
            let (ts, h) = iter.at_float_histogram();
            assert_eq!(i * STEP, ts);
            assert_eq!(expected_float_histogram(i), h);
        }
    }
}

fn test_chunk_encoding(encoding: Encoding, samples: i64) {
    let chunk = mk_chunk(encoding, samples);
    let bs1 = chunk.marshal().expect("Marshal");

    let mut decoded = new_for_encoding(encoding).expect("NewForEncoding");
    decoded.unmarshal_from_buf(&bs1).expect("UnmarshalFromBuf");

    let mut iter = decoded.new_iterator(None);
    for i in 0..samples {
        check_sample(encoding, i, iter.as_mut());
    }
    assert_eq!(ValueType::None, iter.scan());
    assert!(
        iter.err().is_none(),
        "encoding {encoding}: {:?}",
        iter.err()
    );

    let mut iter = decoded.new_iterator(None);
    for i in (0..samples).step_by((samples / 10).max(1) as usize) {
        assert_ne!(
            ValueType::None,
            iter.find_at_or_after(i * STEP),
            "encoding {encoding}"
        );
    }

    let bs2 = decoded.marshal().expect("Marshal after Unmarshal");
    assert_eq!(bs1, bs2, "encoding {encoding}");
}

fn check_sample_at(encoding: Encoding, i: i64, iter: &mut dyn mimir_storage::chunk::Iterator) {
    match encoding {
        Encoding::PrometheusXorChunk | Encoding::PrometheusXor2Chunk => {
            let sample = iter.value();
            assert_eq!(i * STEP, sample.timestamp);
            assert_eq!(i as f64, sample.value);
        }
        Encoding::PrometheusHistogramChunk | Encoding::PrometheusHistogramSTChunk => {
            let (ts, h) = iter.at_histogram();
            assert_eq!(i * STEP, ts);
            assert_eq!(expected_histogram(i), h);
        }
        Encoding::PrometheusFloatHistogramChunk | Encoding::PrometheusFloatHistogramSTChunk => {
            let (ts, h) = iter.at_float_histogram();
            assert_eq!(i * STEP, ts);
            assert_eq!(expected_float_histogram(i), h);
        }
    }
}

fn test_chunk_seek(encoding: Encoding, samples: i64) {
    let chunk = mk_chunk(encoding, samples);
    let mut iter = chunk.new_iterator(None);
    for i in (0..samples).step_by((samples / 10).max(1) as usize) {
        if i > 0 {
            assert_ne!(
                ValueType::None,
                iter.find_at_or_after(i * STEP - 1),
                "1ms before step {i} not found, encoding {encoding}"
            );
            check_sample_at(encoding, i, iter.as_mut());
        }
        assert_ne!(
            ValueType::None,
            iter.find_at_or_after(i * STEP),
            "encoding {encoding}"
        );
        check_sample_at(encoding, i, iter.as_mut());

        for j in (i + 1)..samples {
            assert_ne!(ValueType::None, iter.scan(), "encoding {encoding}");
            check_sample_at(encoding, j, iter.as_mut());
        }
        assert_eq!(ValueType::None, iter.scan(), "encoding {encoding}");
        assert!(
            iter.err().is_none(),
            "encoding {encoding}: {:?}",
            iter.err()
        );
    }
    assert_eq!(
        ValueType::None,
        iter.find_at_or_after(samples * STEP + 1),
        "encoding {encoding}"
    );
}

fn test_chunk_seek_forward(encoding: Encoding, samples: i64) {
    let chunk = mk_chunk(encoding, samples);
    let mut iter = chunk.new_iterator(None);
    for i in (0..samples).step_by((samples / 10).max(1) as usize) {
        assert_ne!(
            ValueType::None,
            iter.find_at_or_after(i * STEP),
            "encoding {encoding}"
        );
        check_sample_at(encoding, i, iter.as_mut());

        let mut j = i + 1;
        while j < (i + samples / 10) && j < samples {
            assert_ne!(ValueType::None, iter.scan(), "encoding {encoding}");
            check_sample_at(encoding, j, iter.as_mut());
            j += 1;
        }
    }
    assert_eq!(ValueType::None, iter.scan(), "encoding {encoding}");
    assert!(
        iter.err().is_none(),
        "encoding {encoding}: {:?}",
        iter.err()
    );
}

fn test_chunk_batch(encoding: Encoding, samples: i64) {
    let chunk = mk_chunk(encoding, samples);
    let mut iter = chunk.new_iterator(None);
    let mut i = 0;
    while i < samples {
        let chunk_type = iter.scan();
        let batch = match encoding {
            Encoding::PrometheusXorChunk | Encoding::PrometheusXor2Chunk => {
                assert_eq!(ValueType::Float, chunk_type, "encoding {encoding}");
                let batch = iter.batch(BATCH_SIZE, ValueType::Float);
                assert_eq!(ValueType::Float, batch.value_type, "Batch contains floats");
                for j in 0..batch.length {
                    assert_eq!((i + j as i64) * STEP, batch.timestamps[j]);
                    assert_eq!((i + j as i64) as f64, batch.values[j]);
                }
                batch
            }
            Encoding::PrometheusHistogramChunk | Encoding::PrometheusHistogramSTChunk => {
                assert_eq!(ValueType::Histogram, chunk_type, "encoding {encoding}");
                let batch = iter.batch(BATCH_SIZE, ValueType::Histogram);
                assert_eq!(
                    ValueType::Histogram,
                    batch.value_type,
                    "Batch contains histograms"
                );
                for j in 0..batch.length {
                    assert_eq!((i + j as i64) * STEP, batch.timestamps[j]);
                    assert_eq!(expected_histogram(i + j as i64), batch.histogram_values[j]);
                }
                batch
            }
            Encoding::PrometheusFloatHistogramChunk | Encoding::PrometheusFloatHistogramSTChunk => {
                assert_eq!(ValueType::FloatHistogram, chunk_type, "encoding {encoding}");
                let batch = iter.batch(BATCH_SIZE, ValueType::FloatHistogram);
                assert_eq!(
                    ValueType::FloatHistogram,
                    batch.value_type,
                    "Batch contains float histograms"
                );
                for j in 0..batch.length {
                    assert_eq!((i + j as i64) * STEP, batch.timestamps[j]);
                    assert_eq!(
                        expected_float_histogram(i + j as i64),
                        batch.float_histogram_values[j]
                    );
                }
                batch
            }
        };
        i += batch.length as i64;
    }
    assert_eq!(ValueType::None, iter.scan(), "encoding {encoding}");
    assert!(
        iter.err().is_none(),
        "encoding {encoding}: {:?}",
        iter.err()
    );
}

#[test]
// Upstream: pkg/storage/chunk/chunk_test.go::TestLen
fn upstream_test_len() {
    let mut c = new_for_encoding(Encoding::PrometheusXorChunk).expect("NewForEncoding");
    for i in 0..=10i64 {
        assert_eq!(
            i as usize,
            c.len(),
            "chunk type {} should have {i} samples",
            c.encoding()
        );
        let cs = c
            .add(SamplePair {
                timestamp: i,
                value: i as f64,
            })
            .expect("Add");
        assert!(cs.is_none());
    }
}

#[test]
// Upstream: pkg/storage/chunk/chunk_test.go::TestChunk
fn upstream_test_chunk() {
    const MAX_SAMPLES: i64 = 240;
    for encoding in ALL_ENCODINGS {
        let mut samples = MAX_SAMPLES / 10;
        while samples < MAX_SAMPLES {
            test_chunk_encoding(encoding, samples);
            test_chunk_seek(encoding, samples);
            test_chunk_seek_forward(encoding, samples);
            test_chunk_batch(encoding, samples);
            samples += MAX_SAMPLES / 10;
        }
    }
}

#[test]
// Upstream: pkg/storage/chunk/chunk_test.go::TestPrometheusHistogramSTChunksPreserveStartTimestamps
fn upstream_test_prometheus_histogram_st_chunks_preserve_start_timestamps() {
    use mimir_tsdb::chunkenc::{FloatHistogramStChunk, HistogramStChunk};

    // integer histogram
    let mut raw = HistogramStChunk::new();
    {
        let mut app = raw.appender().expect("appender");
        for (i, st) in [100i64, 1500].into_iter().enumerate() {
            app.append_histogram(
                None,
                st,
                (i as i64 + 1) * 1000,
                &generate_test_histogram(i as i64),
                false,
            )
            .expect("AppendHistogram");
        }
    }

    let mut wrapped =
        new_for_encoding(Encoding::PrometheusHistogramSTChunk).expect("NewForEncoding");
    wrapped
        .unmarshal_from_buf(raw.as_bytes())
        .expect("UnmarshalFromBuf");
    let mut iter = wrapped.new_iterator(None);
    for (i, expected_st) in [100i64, 1500].into_iter().enumerate() {
        assert_eq!(ValueType::Histogram, iter.scan());
        let (actual_t, actual_h) = iter.at_histogram();
        assert_eq!((i as i64 + 1) * 1000, actual_t);
        assert_eq!(expected_histogram(i as i64), actual_h);
        assert_eq!(expected_st, iter.at_st());
    }
    assert_eq!(ValueType::None, iter.scan());
    assert!(iter.err().is_none());

    // float histogram
    let mut raw = FloatHistogramStChunk::new();
    {
        let mut app = raw.appender().expect("appender");
        for (i, st) in [100i64, 1500].into_iter().enumerate() {
            app.append_float_histogram(
                None,
                st,
                (i as i64 + 1) * 1000,
                &generate_test_float_histogram(i as i64),
                true,
            )
            .expect("AppendFloatHistogram");
        }
    }

    let mut wrapped =
        new_for_encoding(Encoding::PrometheusFloatHistogramSTChunk).expect("NewForEncoding");
    wrapped
        .unmarshal_from_buf(raw.as_bytes())
        .expect("UnmarshalFromBuf");
    let mut iter = wrapped.new_iterator(None);
    for (i, expected_st) in [100i64, 1500].into_iter().enumerate() {
        assert_eq!(ValueType::FloatHistogram, iter.scan());
        let (actual_t, actual_h) = iter.at_float_histogram();
        assert_eq!((i as i64 + 1) * 1000, actual_t);
        assert_eq!(expected_float_histogram(i as i64), actual_h);
        assert_eq!(expected_st, iter.at_st());
    }
    assert_eq!(ValueType::None, iter.scan());
    assert!(iter.err().is_none());
}
