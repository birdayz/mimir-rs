//! W9-C1 Go-oracle differential tests for `prometheusChunkIterator.FindAtOrAfter`.
//!
//! Upstream references:
//! - pkg/storage/chunk/prometheus_chunk.go
//! - vendor/github.com/prometheus/prometheus/tsdb/chunkenc/{xor,xor2,histogram,float_histogram}.go

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use mimir_conformance::oracle::{ensure_go_oracle_built, invoke_oracle};
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::{Encoding, ValueType};
use mimir_tsdb::chunkenc::{
    CounterResetHeader, CounterResetHint, FloatHistogram, FloatHistogramChunk,
    FloatHistogramStChunk, Histogram, HistogramChunk, HistogramSpan, HistogramStChunk, Xor2Chunk,
    XorChunk,
};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Clone, Serialize)]
struct OracleOp {
    op: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    t: Option<i64>,
}

#[derive(Debug, Clone, Deserialize)]
struct OracleOpResult {
    vt: i32,
    has_err: bool,
    #[serde(default)]
    sample_t: i64,
    #[serde(default)]
    v_bits: u64,
    #[serde(default)]
    hist_count: u64,
    #[serde(default)]
    hist_sum_bits: u64,
    #[serde(default)]
    fhist_count_bits: u64,
    #[serde(default)]
    fhist_sum_bits: u64,
    #[serde(default)]
    positive_buckets: Vec<i64>,
}

#[derive(Debug, Deserialize)]
struct OracleCaseResult {
    ops: Vec<OracleOpResult>,
}

#[derive(Debug, Deserialize)]
struct OracleResponse {
    results: Vec<OracleCaseResult>,
}

fn scan() -> OracleOp {
    OracleOp {
        op: "scan",
        t: None,
    }
}

fn find(t: i64) -> OracleOp {
    OracleOp {
        op: "find_at_or_after",
        t: Some(t),
    }
}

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

fn build_four_sample_chunk(enc: Encoding, base_t: i64) -> (Vec<u8>, Vec<u8>) {
    let ts = [base_t, base_t + 1_000, base_t + 2_000, base_t + 500_000];
    match enc {
        Encoding::PrometheusXorChunk => {
            let mut c3 = XorChunk::new();
            let mut a3 = c3.appender().unwrap();
            for (i, &t) in ts[..3].iter().enumerate() {
                a3.append(0, t, (i + 1) as f64 * 1.5).unwrap();
            }
            let mut c4 = XorChunk::new();
            let mut a4 = c4.appender().unwrap();
            for (i, &t) in ts.iter().enumerate() {
                let v = if i == 3 {
                    12345.6789012345
                } else {
                    (i + 1) as f64 * 1.5
                };
                a4.append(0, t, v).unwrap();
            }
            (c3.as_bytes().to_vec(), c4.as_bytes().to_vec())
        }
        Encoding::PrometheusXor2Chunk => {
            let mut c3 = Xor2Chunk::new();
            let mut a3 = c3.appender().unwrap();
            for (i, &t) in ts[..3].iter().enumerate() {
                a3.append(t - 50, t, (i + 1) as f64 * 1.5).unwrap();
            }
            let mut c4 = Xor2Chunk::new();
            let mut a4 = c4.appender().unwrap();
            for (i, &t) in ts.iter().enumerate() {
                let v = if i == 3 {
                    12345.6789012345
                } else {
                    (i + 1) as f64 * 1.5
                };
                a4.append(t - 50, t, v).unwrap();
            }
            (c3.as_bytes().to_vec(), c4.as_bytes().to_vec())
        }
        Encoding::PrometheusHistogramChunk => {
            let mut c3 = HistogramChunk::new();
            {
                let mut a3 = c3.appender().unwrap();
                for (i, &t) in ts[..3].iter().enumerate() {
                    a3.append_histogram(None, 0, t, &int_hist(i as i64 + 1), true)
                        .unwrap();
                }
                a3.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            let mut c4 = HistogramChunk::new();
            {
                let mut a4 = c4.appender().unwrap();
                for (i, &t) in ts.iter().enumerate() {
                    let h = if i == 3 {
                        int_hist_tail()
                    } else {
                        int_hist(i as i64 + 1)
                    };
                    a4.append_histogram(None, 0, t, &h, true).unwrap();
                }
                a4.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            (c3.as_bytes().to_vec(), c4.as_bytes().to_vec())
        }
        Encoding::PrometheusHistogramSTChunk => {
            let mut c3 = HistogramStChunk::new();
            {
                let mut a3 = c3.appender().unwrap();
                for (i, &t) in ts[..3].iter().enumerate() {
                    a3.append_histogram(None, t - 50, t, &int_hist(i as i64 + 1), true)
                        .unwrap();
                }
                a3.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            let mut c4 = HistogramStChunk::new();
            {
                let mut a4 = c4.appender().unwrap();
                for (i, &t) in ts.iter().enumerate() {
                    let h = if i == 3 {
                        int_hist_tail()
                    } else {
                        int_hist(i as i64 + 1)
                    };
                    a4.append_histogram(None, t - 50, t, &h, true).unwrap();
                }
                a4.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            (c3.as_bytes().to_vec(), c4.as_bytes().to_vec())
        }
        Encoding::PrometheusFloatHistogramChunk => {
            let mut c3 = FloatHistogramChunk::new();
            {
                let mut a3 = c3.appender().unwrap();
                for (i, &t) in ts[..3].iter().enumerate() {
                    a3.append_float_histogram(None, 0, t, &float_hist(i as f64 + 1.0), true)
                        .unwrap();
                }
                a3.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            let mut c4 = FloatHistogramChunk::new();
            {
                let mut a4 = c4.appender().unwrap();
                for (i, &t) in ts.iter().enumerate() {
                    let h = if i == 3 {
                        float_hist_tail()
                    } else {
                        float_hist(i as f64 + 1.0)
                    };
                    a4.append_float_histogram(None, 0, t, &h, true).unwrap();
                }
                a4.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            (c3.as_bytes().to_vec(), c4.as_bytes().to_vec())
        }
        Encoding::PrometheusFloatHistogramSTChunk => {
            let mut c3 = FloatHistogramStChunk::new();
            {
                let mut a3 = c3.appender().unwrap();
                for (i, &t) in ts[..3].iter().enumerate() {
                    a3.append_float_histogram(None, t - 50, t, &float_hist(i as f64 + 1.0), true)
                        .unwrap();
                }
                a3.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            let mut c4 = FloatHistogramStChunk::new();
            {
                let mut a4 = c4.appender().unwrap();
                for (i, &t) in ts.iter().enumerate() {
                    let h = if i == 3 {
                        float_hist_tail()
                    } else {
                        float_hist(i as f64 + 1.0)
                    };
                    a4.append_float_histogram(None, t - 50, t, &h, true)
                        .unwrap();
                }
                a4.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            (c3.as_bytes().to_vec(), c4.as_bytes().to_vec())
        }
    }
}

fn oracle_encoding_name(enc: Encoding) -> &'static str {
    match enc {
        Encoding::PrometheusXorChunk => "xor",
        Encoding::PrometheusXor2Chunk => "xor2",
        Encoding::PrometheusHistogramChunk => "histogram",
        Encoding::PrometheusHistogramSTChunk => "histogramst",
        Encoding::PrometheusFloatHistogramChunk => "floathistogram",
        Encoding::PrometheusFloatHistogramSTChunk => "floathistogramst",
    }
}

fn vt_to_i32(vt: ValueType) -> i32 {
    match vt {
        ValueType::None => 0,
        ValueType::Float => 1,
        ValueType::Histogram => 2,
        ValueType::FloatHistogram => 3,
    }
}

const ALL_ENCODINGS: [Encoding; 6] = [
    Encoding::PrometheusXorChunk,
    Encoding::PrometheusXor2Chunk,
    Encoding::PrometheusHistogramChunk,
    Encoding::PrometheusHistogramSTChunk,
    Encoding::PrometheusFloatHistogramChunk,
    Encoding::PrometheusFloatHistogramSTChunk,
];

#[test]
fn w9_find_at_or_after_rewind_matches_go_oracle_across_all_six_encodings() {
    ensure_go_oracle_built().expect("go-oracle");

    let mut cases_meta = Vec::new();
    let mut oracle_cases = Vec::new();

    for enc in ALL_ENCODINGS {
        for base_t in [1_000_i64, -4_000_i64] {
            let ts = [base_t, base_t + 1_000, base_t + 2_000, base_t + 500_000];
            let (b3, b4) = build_four_sample_chunk(enc, base_t);

            // 1. Corrupt tail where sample 3 fails before updating timestamp (st.t == ts[2]).
            let trunc_before_ts = b4[..b3.len()].to_vec();
            let ops_tail_before_ts = vec![
                scan(),
                scan(),
                scan(),
                scan(),
                find(ts[2]),
                find(ts[3]),
                find(ts[1]),
                scan(),
                scan(),
                find(ts[0]),
            ];
            oracle_cases.push(json!({
                "encoding": oracle_encoding_name(enc),
                "raw_b64": STANDARD.encode(&trunc_before_ts),
                "ops": ops_tail_before_ts,
            }));
            cases_meta.push((
                format!("{enc:?} tail-before-ts base={base_t}"),
                enc,
                trunc_before_ts,
                ops_tail_before_ts,
            ));

            // 2. Corrupt tail where sample 3 fails after updating timestamp (st.t == ts[3]).
            let trunc = b4[..b3.len() + 4].to_vec();
            let ops_tail_after_ts = vec![
                find(ts[3]),
                find(ts[3] + 500),
                find(ts[2]),
                find(ts[3]),
                find(ts[0]),
            ];
            oracle_cases.push(json!({
                "encoding": oracle_encoding_name(enc),
                "raw_b64": STANDARD.encode(&trunc),
                "ops": ops_tail_after_ts,
            }));
            cases_meta.push((
                format!("{enc:?} tail-after-ts base={base_t}"),
                enc,
                trunc,
                ops_tail_after_ts,
            ));
        }

        // 3. Corrupt sample 0 (header-only and truncated sample 0).
        let (_, b4) = build_four_sample_chunk(enc, 1_000);
        let header_len = if enc == Encoding::PrometheusXorChunk {
            2
        } else {
            3
        };
        let header_only = b4[..header_len].to_vec();
        let ops_s0 = vec![scan(), find(-100), find(0), find(1_000), find(5_000)];
        oracle_cases.push(json!({
            "encoding": oracle_encoding_name(enc),
            "raw_b64": STANDARD.encode(&header_only),
            "ops": ops_s0,
        }));
        cases_meta.push((
            format!("{enc:?} corrupt-sample-0-header"),
            enc,
            header_only,
            ops_s0.clone(),
        ));

        let partial_s0 = b4[..(header_len + 2).min(b4.len() - 1)].to_vec();
        oracle_cases.push(json!({
            "encoding": oracle_encoding_name(enc),
            "raw_b64": STANDARD.encode(&partial_s0),
            "ops": ops_s0,
        }));
        cases_meta.push((
            format!("{enc:?} corrupt-sample-0-partial"),
            enc,
            partial_s0,
            ops_s0,
        ));
    }

    let resp: OracleResponse = invoke_oracle("prom-chunk-find", &json!({ "cases": oracle_cases }))
        .expect("prom-chunk-find oracle");
    assert_eq!(resp.results.len(), cases_meta.len());

    for ((label, enc, raw, ops), go_case) in cases_meta.into_iter().zip(resp.results) {
        let chunk = new_from_encoding_id_and_bytes(enc as u8, &raw).expect("rust chunk");
        let mut it = chunk.new_iterator(None);
        assert_eq!(go_case.ops.len(), ops.len(), "{label}");

        for (step, (op, go_op)) in ops.iter().zip(go_case.ops.iter()).enumerate() {
            let rust_vt = match op.op {
                "scan" => it.scan(),
                "find_at_or_after" => it.find_at_or_after(op.t.unwrap()),
                other => panic!("unexpected op {other}"),
            };
            let rust_err = it.err();
            assert_eq!(
                vt_to_i32(rust_vt),
                go_op.vt,
                "{label} step={step} ({op:?}) vt mismatch: rust_err={rust_err:?} go_op={go_op:?}"
            );
            assert_eq!(
                rust_err.is_some(),
                go_op.has_err,
                "{label} step={step} ({op:?}) has_err mismatch: rust_err={rust_err:?} go_op={go_op:?}"
            );

            match rust_vt {
                ValueType::Float => {
                    let sp = it.value();
                    assert_eq!(sp.timestamp, go_op.sample_t, "{label} step={step} float t");
                    assert_eq!(
                        sp.value.to_bits(),
                        go_op.v_bits,
                        "{label} step={step} float v"
                    );
                }
                ValueType::Histogram => {
                    let (t, h) = it.at_histogram();
                    assert_eq!(t, go_op.sample_t, "{label} step={step} hist t");
                    assert_eq!(h.count, go_op.hist_count, "{label} step={step} hist count");
                    assert_eq!(
                        h.sum.to_bits(),
                        go_op.hist_sum_bits,
                        "{label} step={step} hist sum"
                    );
                    assert_eq!(
                        h.positive_buckets, go_op.positive_buckets,
                        "{label} step={step} hist buckets"
                    );
                }
                ValueType::FloatHistogram => {
                    let (t, fh) = it.at_float_histogram();
                    assert_eq!(t, go_op.sample_t, "{label} step={step} fhist t");
                    assert_eq!(
                        fh.count.to_bits(),
                        go_op.fhist_count_bits,
                        "{label} step={step} fhist count"
                    );
                    assert_eq!(
                        fh.sum.to_bits(),
                        go_op.fhist_sum_bits,
                        "{label} step={step} fhist sum"
                    );
                }
                ValueType::None => {}
            }
        }
    }
}
