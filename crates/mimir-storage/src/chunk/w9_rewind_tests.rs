//! W9-C1 unit tests for `find_at_or_after` rewind after latched errors.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/prometheus_chunk.go

use super::*;
use crate::chunk::prometheus_chunk::{
    new_arc_from_encoding_id_and_bytes, PrometheusFloatHistogramChunk,
    PrometheusFloatHistogramSTChunk, PrometheusHistogramChunk, PrometheusHistogramSTChunk,
    PrometheusXor2Chunk, PrometheusXorChunk,
};
use bytes::Bytes;
use mimir_tsdb::chunkenc::{
    CounterResetHeader, CounterResetHint, FloatHistogram, FloatHistogramChunk,
    FloatHistogramStChunk, Histogram, HistogramChunk, HistogramSpan, HistogramStChunk, Xor2Chunk,
    XorChunk,
};

fn int_hist(base: i64) -> Histogram {
    Histogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 1 + base as u64,
        count: 10 + 3 * base as u64,
        sum: 25.5 + base as f64,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![base + 2, 1],
        ..Default::default()
    }
}

fn float_hist(base: f64) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 1.0 + base,
        count: 10.0 + 3.0 * base,
        sum: 25.5 + base,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![base + 2.0, base + 3.0],
        ..Default::default()
    }
}

fn build_xor(samples: &[(i64, f64)]) -> Vec<u8> {
    let mut c = XorChunk::new();
    let mut app = c.appender().unwrap();
    for &(t, v) in samples {
        app.append(0, t, v).unwrap();
    }
    c.as_bytes().to_vec()
}

fn build_xor2(samples: &[(i64, i64, f64)]) -> Vec<u8> {
    let mut c = Xor2Chunk::new();
    let mut app = c.appender().unwrap();
    for &(st, t, v) in samples {
        app.append(st, t, v).unwrap();
    }
    c.as_bytes().to_vec()
}

fn build_hist(samples: &[(i64, Histogram)]) -> Vec<u8> {
    let mut c = HistogramChunk::new();
    {
        let mut app = c.appender().unwrap();
        for (t, h) in samples {
            app.append_histogram(None, 0, *t, h, true).unwrap();
        }
        app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
    }
    c.as_bytes().to_vec()
}

fn build_hist_st(samples: &[(i64, i64, Histogram)]) -> Vec<u8> {
    let mut c = HistogramStChunk::new();
    {
        let mut app = c.appender().unwrap();
        for (st, t, h) in samples {
            app.append_histogram(None, *st, *t, h, true).unwrap();
        }
        app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
    }
    c.as_bytes().to_vec()
}

fn build_fhist(samples: &[(i64, FloatHistogram)]) -> Vec<u8> {
    let mut c = FloatHistogramChunk::new();
    {
        let mut app = c.appender().unwrap();
        for (t, h) in samples {
            app.append_float_histogram(None, 0, *t, h, true).unwrap();
        }
        app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
    }
    c.as_bytes().to_vec()
}

fn build_fhist_st(samples: &[(i64, i64, FloatHistogram)]) -> Vec<u8> {
    let mut c = FloatHistogramStChunk::new();
    {
        let mut app = c.appender().unwrap();
        for (st, t, h) in samples {
            app.append_float_histogram(None, *st, *t, h, true).unwrap();
        }
        app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
    }
    c.as_bytes().to_vec()
}

fn wrap_owned(enc: crate::chunk::Encoding, raw: &[u8]) -> Box<dyn EncodedChunk> {
    let mut chunk: Box<dyn EncodedChunk> = match enc {
        crate::chunk::Encoding::PrometheusXorChunk => Box::new(PrometheusXorChunk::new()),
        crate::chunk::Encoding::PrometheusXor2Chunk => Box::new(PrometheusXor2Chunk::new()),
        crate::chunk::Encoding::PrometheusHistogramChunk => {
            Box::new(PrometheusHistogramChunk::new())
        }
        crate::chunk::Encoding::PrometheusHistogramSTChunk => {
            Box::new(PrometheusHistogramSTChunk::new())
        }
        crate::chunk::Encoding::PrometheusFloatHistogramChunk => {
            Box::new(PrometheusFloatHistogramChunk::new())
        }
        crate::chunk::Encoding::PrometheusFloatHistogramSTChunk => {
            Box::new(PrometheusFloatHistogramSTChunk::new())
        }
    };
    chunk.unmarshal_from_buf(raw).unwrap();
    chunk
}

fn expected_vt(enc: crate::chunk::Encoding) -> ValueType {
    match enc {
        crate::chunk::Encoding::PrometheusXorChunk
        | crate::chunk::Encoding::PrometheusXor2Chunk => ValueType::Float,
        crate::chunk::Encoding::PrometheusHistogramChunk
        | crate::chunk::Encoding::PrometheusHistogramSTChunk => ValueType::Histogram,
        crate::chunk::Encoding::PrometheusFloatHistogramChunk
        | crate::chunk::Encoding::PrometheusFloatHistogramSTChunk => ValueType::FloatHistogram,
    }
}

fn observe_t(it: &mut dyn Iterator, vt: ValueType) -> i64 {
    match vt {
        ValueType::Float => it.value().timestamp,
        ValueType::Histogram => it.at_histogram().0,
        ValueType::FloatHistogram => it.at_float_histogram().0,
        ValueType::None => panic!("expected non-None value type"),
    }
}

fn int_hist_tail() -> Histogram {
    Histogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 99,
        count: 1500,
        sum: 12345.6789012345,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![500, 900],
        ..Default::default()
    }
}

fn float_hist_tail() -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 99.25,
        count: 1500.75,
        sum: 12345.6789012345,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        positive_buckets: vec![500.123, 900.456],
        ..Default::default()
    }
}

fn six_chunks_4_samples(base_t: i64) -> Vec<(crate::chunk::Encoding, Vec<u8>, Vec<u8>)> {
    let ts = [base_t, base_t + 1_000, base_t + 2_000, base_t + 500_000];
    let full_3 = vec![
        (
            crate::chunk::Encoding::PrometheusXorChunk,
            build_xor(&[(ts[0], 10.0), (ts[1], 20.5), (ts[2], 31.25)]),
        ),
        (
            crate::chunk::Encoding::PrometheusXor2Chunk,
            build_xor2(&[
                (ts[0] - 100, ts[0], 10.0),
                (ts[1] - 110, ts[1], 20.5),
                (ts[2] - 120, ts[2], 31.25),
            ]),
        ),
        (
            crate::chunk::Encoding::PrometheusHistogramChunk,
            build_hist(&[
                (ts[0], int_hist(1)),
                (ts[1], int_hist(2)),
                (ts[2], int_hist(3)),
            ]),
        ),
        (
            crate::chunk::Encoding::PrometheusHistogramSTChunk,
            build_hist_st(&[
                (ts[0] - 100, ts[0], int_hist(1)),
                (ts[1] - 110, ts[1], int_hist(2)),
                (ts[2] - 120, ts[2], int_hist(3)),
            ]),
        ),
        (
            crate::chunk::Encoding::PrometheusFloatHistogramChunk,
            build_fhist(&[
                (ts[0], float_hist(1.0)),
                (ts[1], float_hist(2.0)),
                (ts[2], float_hist(3.0)),
            ]),
        ),
        (
            crate::chunk::Encoding::PrometheusFloatHistogramSTChunk,
            build_fhist_st(&[
                (ts[0] - 100, ts[0], float_hist(1.0)),
                (ts[1] - 110, ts[1], float_hist(2.0)),
                (ts[2] - 120, ts[2], float_hist(3.0)),
            ]),
        ),
    ];
    let full_4 = vec![
        build_xor(&[
            (ts[0], 10.0),
            (ts[1], 20.5),
            (ts[2], 31.25),
            (ts[3], 12345.6789012345),
        ]),
        build_xor2(&[
            (ts[0] - 100, ts[0], 10.0),
            (ts[1] - 110, ts[1], 20.5),
            (ts[2] - 120, ts[2], 31.25),
            (ts[3] - 130, ts[3], 12345.6789012345),
        ]),
        build_hist(&[
            (ts[0], int_hist(1)),
            (ts[1], int_hist(2)),
            (ts[2], int_hist(3)),
            (ts[3], int_hist_tail()),
        ]),
        build_hist_st(&[
            (ts[0] - 100, ts[0], int_hist(1)),
            (ts[1] - 110, ts[1], int_hist(2)),
            (ts[2] - 120, ts[2], int_hist(3)),
            (ts[3] - 130, ts[3], int_hist_tail()),
        ]),
        build_fhist(&[
            (ts[0], float_hist(1.0)),
            (ts[1], float_hist(2.0)),
            (ts[2], float_hist(3.0)),
            (ts[3], float_hist_tail()),
        ]),
        build_fhist_st(&[
            (ts[0] - 100, ts[0], float_hist(1.0)),
            (ts[1] - 110, ts[1], float_hist(2.0)),
            (ts[2] - 120, ts[2], float_hist(3.0)),
            (ts[3] - 130, ts[3], float_hist_tail()),
        ]),
    ];
    full_3
        .into_iter()
        .zip(full_4)
        .map(|((enc, b3), b4)| (enc, b3, b4))
        .collect()
}

#[test]
fn corrupt_tail_before_ts_rewinds_and_clears_error_across_all_six_encodings() {
    for base_t in [1_000_i64, -4_000_i64] {
        let ts = [base_t, base_t + 1_000, base_t + 2_000, base_t + 500_000];
        for (enc, b3, b4) in six_chunks_4_samples(base_t) {
            // Truncate 4-sample chunk at b3.len(): sample 3's large t_dod (24-31 bits) hits EOF
            // before advancing st.t, so st.t == ts[2] and err is latched.
            let trunc = b4[..b3.len()].to_vec();
            let want_vt = expected_vt(enc);

            let owned = wrap_owned(enc, &trunc);
            let shared = new_arc_from_encoding_id_and_bytes(enc as u8, Bytes::from(trunc)).unwrap();

            for chunk in [owned.as_ref(), shared.as_ref()] {
                let mut it = chunk.new_iterator(None);
                for expected_t in &ts[..3] {
                    assert_eq!(it.scan(), want_vt, "{enc:?}");
                    assert_eq!(observe_t(it.as_mut(), want_vt), *expected_t);
                    assert!(it.err().is_none());
                }
                assert_eq!(it.scan(), ValueType::None, "{enc:?}");
                assert!(it.err().is_some(), "{enc:?}: tail must latch err");

                // time == last_t while err is latched: must NOT rewind, returns None + err.
                assert_eq!(it.find_at_or_after(ts[2]), ValueType::None, "{enc:?}");
                assert!(it.err().is_some(), "{enc:?}");

                // time > last_t while err is latched: must NOT rewind, returns None + err.
                assert_eq!(it.find_at_or_after(ts[3]), ValueType::None, "{enc:?}");
                assert!(it.err().is_some(), "{enc:?}");

                // time < last_t: rewinds, clears err, seeks to ts[1].
                assert_eq!(it.find_at_or_after(ts[1]), want_vt, "{enc:?}");
                assert_eq!(observe_t(it.as_mut(), want_vt), ts[1]);
                assert!(it.err().is_none(), "{enc:?}: rewind must clear err");

                // Re-scan into corrupt tail -> re-latches err -> rewind to ts[0].
                assert_eq!(it.scan(), want_vt);
                assert_eq!(observe_t(it.as_mut(), want_vt), ts[2]);
                assert_eq!(it.scan(), ValueType::None);
                assert!(it.err().is_some());

                assert_eq!(it.find_at_or_after(ts[0]), want_vt, "{enc:?}");
                assert_eq!(observe_t(it.as_mut(), want_vt), ts[0]);
                assert!(it.err().is_none(), "{enc:?}");
                if matches!(
                    enc,
                    crate::chunk::Encoding::PrometheusXor2Chunk
                        | crate::chunk::Encoding::PrometheusHistogramSTChunk
                        | crate::chunk::Encoding::PrometheusFloatHistogramSTChunk
                ) {
                    assert_eq!(it.at_st(), ts[0] - 100, "{enc:?}");
                }
            }
        }
    }
}

#[test]
fn corrupt_tail_after_ts_rewinds_past_failed_sample_timestamp() {
    let base_t = 1_000_i64;
    let ts = [1_000_i64, 2_000, 3_000, 501_000];
    for (enc, b3, b4) in six_chunks_4_samples(base_t) {
        // Truncate right after sample 3's timestamp (t_dod <= 31 bits) so sample 3's
        // timestamp (501_000) is decoded before value/bucket decoding hits EOF -> st.t == 501_000.
        let cut = b3.len() + 4;
        let want_vt = expected_vt(enc);
        let chunk = wrap_owned(enc, &b4[..cut]);
        let mut it = chunk.new_iterator(None);

        assert_eq!(it.find_at_or_after(ts[3]), ValueType::None, "{enc:?}");
        assert!(it.err().is_some(), "{enc:?}");

        // time == ts[3]: st.t == 501_000 is not > 501_000, does not rewind.
        assert_eq!(it.find_at_or_after(ts[3]), ValueType::None, "{enc:?}");
        assert!(it.err().is_some(), "{enc:?}");

        // time == ts[2] (3_000 < 501_000): rewinds and returns valid sample 2!
        assert_eq!(it.find_at_or_after(ts[2]), want_vt, "{enc:?}");
        assert_eq!(observe_t(it.as_mut(), want_vt), ts[2]);
        assert!(it.err().is_none(), "{enc:?}");
    }
}

#[test]
fn corrupt_sample_zero_rewinds_safely_and_stays_failed() {
    let base_t = 1_000_i64;
    for (enc, _, b4) in six_chunks_4_samples(base_t) {
        let header_len = if enc == crate::chunk::Encoding::PrometheusXorChunk {
            2
        } else {
            3
        };
        for cut in [header_len, (header_len + 2).min(b4.len() - 1)] {
            let chunk = wrap_owned(enc, &b4[..cut]);
            let mut it = chunk.new_iterator(None);
            assert_eq!(it.scan(), ValueType::None, "{enc:?} cut={cut}");
            assert!(it.err().is_some(), "{enc:?} cut={cut}");

            for probe in [-100_i64, 0, 500, 1_000, 5_000] {
                assert_eq!(
                    it.find_at_or_after(probe),
                    ValueType::None,
                    "{enc:?} cut={cut} probe={probe}"
                );
                assert!(it.err().is_some(), "{enc:?} cut={cut} probe={probe}");
            }
        }
    }
}
