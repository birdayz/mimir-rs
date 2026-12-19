//! W8D: Go-oracle differential conformance for native-histogram math and rate delta.
//!
//! Upstream Go references:
//! - vendor/github.com/prometheus/prometheus/model/histogram/{histogram,float_histogram,generic}.go
//! - vendor/github.com/prometheus/prometheus/tsdb/chunkenc/{histogram,float_histogram}.go
//! - pkg/streamingpromql/operators/functions/{rate_increase,range_vectors}.go

mod w42_iterator_oracle;

use base64::Engine as _;
use mimir_conformance::oracle::{ensure_go_oracle_built, invoke_oracle};
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::{Encoding, ValueType as ChunkValueType};
use mimir_streamingpromql::operators::functions::common::EmitAnnotation;
use mimir_streamingpromql::operators::functions::rate_increase::{
    calculate_histogram_delta, calculate_histogram_rate,
};
use mimir_streamingpromql::types::data::HPoint;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, Histogram, HistogramSpan};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::{Arc, Mutex};
use w42_iterator_oracle::{bits, f64_from, HistJson, SpanJson};

const STALE_NAN: u64 = 0x7ff0_0000_0000_0002;

#[derive(Debug, Clone, Default, Serialize)]
struct W8dCase {
    op: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    a: Option<HistJson>,
    #[serde(skip_serializing_if = "Option::is_none")]
    b: Option<HistJson>,
    #[serde(default)]
    schema: i32,
    #[serde(default)]
    factor_bits: u64,
    #[serde(default)]
    points: Vec<HistJson>,
    #[serde(default)]
    split: usize,
    #[serde(default)]
    range_start: i64,
    #[serde(default)]
    range_end: i64,
    #[serde(default)]
    is_counter: bool,
    #[serde(default)]
    is_rate: bool,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
struct W8dResult {
    #[serde(default)]
    hist: Option<HistJson>,
    #[serde(default)]
    reset: bool,
    #[serde(default)]
    counter_reset_collision: bool,
    #[serde(default)]
    nhcb_bounds_reconciled: bool,
    #[serde(default)]
    first_t: i64,
    #[serde(default)]
    last_t: i64,
    #[serde(default)]
    delta: Option<HistJson>,
    #[serde(default)]
    fp_hist_count_bits: u64,
    #[serde(default)]
    annotations: Vec<String>,
    #[serde(default)]
    hist_nil: Vec<HistJson>,
    #[serde(default)]
    hist_into: Vec<HistJson>,
    #[serde(default)]
    bytes_b64: String,
    #[serde(default)]
    err: String,
}

fn spans(v: &[SpanJson]) -> Vec<HistogramSpan> {
    v.iter()
        .map(|s| HistogramSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect()
}

fn to_float_hist(h: &HistJson) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: CounterResetHint::from_u8(h.reset_hint as u8),
        schema: h.schema,
        zero_threshold: f64_from(h.zero_threshold_bits),
        zero_count: f64_from(h.zero_count_bits),
        count: f64_from(h.count_bits),
        sum: f64_from(h.sum_bits),
        positive_spans: spans(&h.positive_spans),
        positive_buckets: h
            .positive_buckets_bits
            .iter()
            .map(|&b| f64_from(b))
            .collect(),
        negative_spans: spans(&h.negative_spans),
        negative_buckets: h
            .negative_buckets_bits
            .iter()
            .map(|&b| f64_from(b))
            .collect(),
        custom_values: h.custom_values_bits.iter().map(|&b| f64_from(b)).collect(),
    }
}

fn from_float_hist(h: &FloatHistogram) -> HistJson {
    let mut out = HistJson {
        reset_hint: h.counter_reset_hint as u32,
        schema: h.schema,
        zero_threshold_bits: bits(h.zero_threshold),
        zero_count_bits: bits(h.zero_count),
        count_bits: bits(h.count),
        sum_bits: bits(h.sum),
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| SpanJson {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_buckets_bits: h.positive_buckets.iter().map(|&v| bits(v)).collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| SpanJson {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_buckets_bits: h.negative_buckets.iter().map(|&v| bits(v)).collect(),
        custom_values_bits: h.custom_values.iter().map(|&v| bits(v)).collect(),
        ..Default::default()
    };
    out.t = 0;
    out.st = 0;
    out
}

fn err_text(err: mimir_streamingpromql::types::operator::Error) -> String {
    match err {
        mimir_streamingpromql::types::operator::Error::Message(s) => s,
        other => other.to_string(),
    }
}

fn rust_case(case: &W8dCase) -> W8dResult {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| rust_case_inner(case))) {
        Ok(res) => res,
        Err(payload) => {
            let message = payload
                .downcast_ref::<String>()
                .cloned()
                .or_else(|| payload.downcast_ref::<&str>().map(|s| (*s).to_string()))
                .unwrap_or_else(|| "unknown panic".to_string());
            W8dResult {
                err: format!("panic: {message}"),
                ..Default::default()
            }
        }
    }
}

fn rust_case_inner(case: &W8dCase) -> W8dResult {
    let annotations = Mutex::new(Vec::new());
    let emit: &EmitAnnotation = &|generator| {
        let a = generator("metric", mimir_promql::posrange::PositionRange::default());
        annotations.lock().unwrap().push(a.render());
    };
    let mut res = match case.op.as_str() {
        "add" | "sub" => {
            let mut a = to_float_hist(case.a.as_ref().unwrap());
            let b = to_float_hist(case.b.as_ref().unwrap());
            let out = if case.op == "add" {
                a.add(&b)
            } else {
                a.sub(&b)
            };
            match out {
                Ok((collision, reconciled)) => W8dResult {
                    hist: Some(from_float_hist(&a)),
                    counter_reset_collision: collision,
                    nhcb_bounds_reconciled: reconciled,
                    ..Default::default()
                },
                Err(err) => W8dResult {
                    hist: Some(from_float_hist(&a)),
                    err: err.to_string(),
                    ..Default::default()
                },
            }
        }
        "detect_reset" => W8dResult {
            reset: to_float_hist(case.a.as_ref().unwrap())
                .detect_reset(&to_float_hist(case.b.as_ref().unwrap())),
            ..Default::default()
        },
        "copy_to_schema" => {
            let a = to_float_hist(case.a.as_ref().unwrap());
            match a.copy_to_schema(case.schema) {
                Ok(h) => W8dResult {
                    hist: Some(from_float_hist(&h)),
                    ..Default::default()
                },
                Err(err) => W8dResult {
                    err: err.to_string(),
                    ..Default::default()
                },
            }
        }
        "compact" => {
            let mut a = to_float_hist(case.a.as_ref().unwrap());
            a.compact(0);
            W8dResult {
                hist: Some(from_float_hist(&a)),
                ..Default::default()
            }
        }
        "mul" => {
            let mut a = to_float_hist(case.a.as_ref().unwrap());
            a.mul(f64_from(case.factor_bits));
            W8dResult {
                hist: Some(from_float_hist(&a)),
                ..Default::default()
            }
        }
        "chunk_to_float" => W8dResult::default(),
        "delta" | "rate" => {
            let points: Vec<HPoint> = case
                .points
                .iter()
                .map(|p| HPoint {
                    t: p.t,
                    h: Some(Arc::new(to_float_hist(p))),
                })
                .collect();
            let split = case.split.clamp(1, points.len());
            match calculate_histogram_delta(&points[..split], &points[split..], emit) {
                Ok((first, last, delta, fp)) => {
                    let hist = if case.op == "rate" {
                        let range_seconds = (case.range_end - case.range_start) as f64 / 1000.0;
                        calculate_histogram_rate(
                            case.is_counter,
                            case.is_rate,
                            case.range_start,
                            case.range_end,
                            range_seconds,
                            &first,
                            &last,
                            delta,
                            points.len(),
                            fp,
                        )
                    } else {
                        delta
                    };
                    W8dResult {
                        hist: first.h.as_deref().map(from_float_hist),
                        first_t: first.t,
                        last_t: last.t,
                        delta: Some(from_float_hist(&hist)),
                        fp_hist_count_bits: bits(fp),
                        ..Default::default()
                    }
                }
                Err(err) => W8dResult {
                    err: err_text(err),
                    ..Default::default()
                },
            }
        }
        other => W8dResult {
            err: format!("unknown op {other}"),
            ..Default::default()
        },
    };
    res.annotations = annotations.into_inner().unwrap();
    res
}

fn hist_base(seed: u64, schema: i32, bucket_count: usize) -> HistJson {
    let mut x = seed.wrapping_mul(0x9e3779b97f4a7c15).wrapping_add(0x12345);
    let mut next = || {
        x ^= x >> 30;
        x = x.wrapping_mul(0xbf58476d1ce4e5b9);
        x ^= x >> 27;
        x = x.wrapping_mul(0x94d049bb133111eb);
        x ^= x >> 31;
        x
    };
    let nhcb = schema == -53;
    let reset_hint = (next() % 4) as u32;
    let zero_threshold_bits = if nhcb {
        bits(0.0)
    } else {
        bits(match next() % 4 {
            0 => 0.0,
            1 => 0.001,
            2 => 0.01,
            _ => 0.1,
        })
    };
    let zero_count_bits = if nhcb {
        bits(0.0)
    } else {
        bits((next() % 1000) as f64)
    };
    let count_bits = bits(1000.0 + (next() % 1_000_000) as f64);
    let sum_bits = bits((next() % 2_000_000) as f64 / 1000.0 - 1000.0);
    let spans = if bucket_count == 0 {
        Vec::new()
    } else {
        vec![SpanJson {
            offset: 0,
            length: bucket_count as u32,
        }]
    };
    let negative_spans = if nhcb || next() % 3 == 0 {
        if nhcb {
            Vec::new()
        } else {
            spans.clone()
        }
    } else {
        Vec::new()
    };
    let custom_values_bits = if nhcb {
        vec![bits(0.1), bits(0.5), bits(1.0), bits(5.0), bits(10.0)]
    } else {
        Vec::new()
    };
    let negative_bucket_count = negative_spans
        .iter()
        .map(|s| s.length as usize)
        .sum::<usize>();
    let mut buckets = |n: usize| {
        (0..n)
            .map(|_| bits((next() % 2_000_000) as f64 / 1000.0))
            .collect::<Vec<_>>()
    };
    let positive_buckets_bits = buckets(bucket_count);
    let negative_buckets_bits = buckets(negative_bucket_count);
    drop(buckets);
    HistJson {
        reset_hint,
        schema,
        zero_threshold_bits,
        zero_count_bits,
        count_bits,
        sum_bits,
        positive_spans: spans,
        positive_buckets_bits,
        negative_spans,
        negative_buckets_bits,
        custom_values_bits,
        ..Default::default()
    }
}

fn random_hist(seed: u64) -> HistJson {
    let mut x = seed ^ 0xabcdef;
    x ^= x >> 33;
    x = x.wrapping_mul(0xff51afd7ed558ccd);
    x ^= x >> 33;
    let schema = match x % 10 {
        0 => -53,
        1 => -4,
        2 => -2,
        3 => 0,
        4 => 1,
        5 => 2,
        6 => 4,
        7 => 8,
        _ => 0,
    };
    let bucket_count = match (x >> 8) % 12 {
        0 => 0,
        1 => 1,
        2 => 2,
        3 => 3,
        4 => 4,
        5 => 5,
        6 => 6,
        7 => 7,
        8 => 8,
        9 => 9,
        10 => 12,
        _ => 16,
    };
    let bucket_count = if schema == -53 { 6 } else { bucket_count };
    let mut h = hist_base(seed, schema, bucket_count);
    if bucket_count > 0 && schema != -53 {
        h.positive_spans = vec![
            SpanJson {
                offset: 0,
                length: (bucket_count / 2) as u32,
            },
            SpanJson {
                offset: (x as i32 >> 4) % 3,
                length: (bucket_count - bucket_count / 2) as u32,
            },
        ];
    }
    match (x >> 16) % 20 {
        0 => h.sum_bits = bits(f64::NAN),
        1 => h.sum_bits = bits(f64::INFINITY),
        2 => h.sum_bits = bits(f64::NEG_INFINITY),
        3 => h.sum_bits = STALE_NAN,
        4 => h.count_bits = bits(9_007_199_254_740_992.0),
        5 => h.zero_count_bits = bits(-0.0),
        6 => {
            if let Some(v) = h.positive_buckets_bits.first_mut() {
                *v = bits(f64::NAN);
            }
        }
        7 => {
            if let Some(v) = h.positive_buckets_bits.first_mut() {
                *v = bits(f64::INFINITY);
            }
        }
        _ => {}
    }
    h
}

fn random_cases(count: usize, seed0: u64) -> Vec<W8dCase> {
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let seed = seed0.wrapping_add(i as u64);
        let a = random_hist(seed);
        let mut b = random_hist(seed.wrapping_mul(0x9e3779b97f4a7c15));
        if i % 3 == 0 {
            b = a.clone();
            for v in &mut b.positive_buckets_bits {
                *v = bits(f64_from(*v) + 1.0);
            }
            b.count_bits = bits(f64_from(b.count_bits) + b.positive_buckets_bits.len() as f64);
        }
        if i % 7 == 0 {
            b.schema = a.schema;
            b.zero_threshold_bits = a.zero_threshold_bits;
            b.custom_values_bits = a.custom_values_bits.clone();
            b.positive_spans = a.positive_spans.clone();
            b.negative_spans = a.negative_spans.clone();
            b.positive_buckets_bits = a
                .positive_buckets_bits
                .iter()
                .map(|&v| bits(f64_from(v) + 2.0))
                .collect();
            b.negative_buckets_bits = a
                .negative_buckets_bits
                .iter()
                .map(|&v| bits(f64_from(v) + 2.0))
                .collect();
        }
        out.push(W8dCase {
            op: match i % 6 {
                0 | 1 => "add".into(),
                2 | 3 => "sub".into(),
                4 => "detect_reset".into(),
                _ => "compact".into(),
            },
            a: Some(a.clone()),
            b: Some(b),
            schema: match i % 4 {
                0 => -4,
                1 => 0,
                2 => 2,
                _ => a.schema - 1,
            },
            factor_bits: bits(1.0 + (i % 11) as f64 / 10.0),
            points: vec![a],
            split: 1,
            ..Default::default()
        });
    }
    out
}

fn random_windows(count: usize, seed0: u64) -> Vec<W8dCase> {
    let mut out = Vec::with_capacity(count);
    for i in 0..count {
        let mut seed = seed0.wrapping_add(i as u64 * 7919);
        let n = 2 + (i % 29);
        let mut points = Vec::with_capacity(n);
        let mut schema = match i % 6 {
            0 => -53,
            1 => -4,
            2 => 0,
            3 => 1,
            4 => 4,
            _ => 8,
        };
        let custom_values = if schema == -53 {
            if i % 2 == 0 {
                vec![bits(0.1), bits(0.5), bits(1.0), bits(5.0)]
            } else {
                vec![bits(0.1), bits(0.5), bits(2.0), bits(10.0)]
            }
        } else {
            Vec::new()
        };
        let mut base = hist_base(seed, schema, if schema == -53 { 5 } else { 4 });
        base.positive_spans = vec![SpanJson {
            offset: 0,
            length: if schema == -53 { 5 } else { 4 },
        }];
        if schema == -53 {
            base.negative_spans.clear();
            base.negative_buckets_bits.clear();
        } else {
            base.negative_spans = vec![SpanJson {
                offset: 0,
                length: 2,
            }];
            base.negative_buckets_bits = vec![bits(2.0), bits(3.0)];
        }
        base.custom_values_bits = custom_values.clone();
        base.zero_threshold_bits = bits(if schema == -53 { 0.0 } else { 0.001 });
        for j in 0..n {
            seed = seed.wrapping_mul(0x9e3779b97f4a7c15);
            let mut h = base.clone();
            h.t = 1_000_000 + j as i64 * 10_000;
            if j > 0 {
                match seed % 10 {
                    0 => {
                        // A reset: lower all counts.
                        h.count_bits = bits((f64_from(h.count_bits) * 0.01).max(0.0));
                        h.positive_buckets_bits = h
                            .positive_buckets_bits
                            .iter()
                            .map(|&v| bits(f64_from(v) * 0.01))
                            .collect();
                        h.negative_buckets_bits = h
                            .negative_buckets_bits
                            .iter()
                            .map(|&v| bits(f64_from(v) * 0.01))
                            .collect();
                    }
                    1 => {
                        schema = if schema == -53 {
                            -53
                        } else if schema < 8 {
                            schema + 1
                        } else {
                            schema
                        };
                        h.schema = schema;
                    }
                    2 if schema != -53 => {
                        h.zero_threshold_bits = bits(f64_from(h.zero_threshold_bits) * 10.0);
                    }
                    3 if schema == -53 && j % 2 == 1 => {
                        h.custom_values_bits = vec![bits(0.1), bits(0.5), bits(2.0), bits(10.0)];
                    }
                    4 => {
                        h.reset_hint = if j % 3 == 0 { 3 } else { 1 };
                    }
                    5 if schema != -53 => {
                        let n = h.positive_buckets_bits.len();
                        h.positive_spans = vec![
                            SpanJson {
                                offset: 0,
                                length: (n / 2) as u32,
                            },
                            SpanJson {
                                offset: 0,
                                length: (n - n / 2) as u32,
                            },
                        ];
                    }
                    _ => {}
                }
            }
            if j > 0 && !(seed >> 11).is_multiple_of(7) {
                h.count_bits = bits(f64_from(h.count_bits) + 6.0);
                h.positive_buckets_bits = h
                    .positive_buckets_bits
                    .iter()
                    .map(|&v| bits(f64_from(v) + 1.0))
                    .collect();
                h.negative_buckets_bits = h
                    .negative_buckets_bits
                    .iter()
                    .map(|&v| bits(f64_from(v) + 1.0))
                    .collect();
                h.sum_bits = bits(f64_from(h.sum_bits) + 3.5);
                h.zero_count_bits = bits(f64_from(h.zero_count_bits) + 1.0);
            }
            points.push(h);
        }
        let split = 1 + (i * 7 + 3) % (n - 1);
        out.push(W8dCase {
            op: if i % 3 == 0 {
                "rate".into()
            } else {
                "delta".into()
            },
            points,
            split,
            range_start: 900_000,
            range_end: 1_000_000 + (n as i64 - 1) * 10_000 + 10_000,
            is_counter: true,
            is_rate: i % 2 == 0,
            ..Default::default()
        });
    }
    out
}

fn hand_cases() -> Vec<W8dCase> {
    let inf = f64::INFINITY;
    let mut cases = Vec::new();
    let add = |cases: &mut Vec<W8dCase>, a: HistJson, b: HistJson| {
        cases.push(W8dCase {
            op: "add".into(),
            a: Some(a),
            b: Some(b),
            ..Default::default()
        });
    };
    let sub = |cases: &mut Vec<W8dCase>, a: HistJson, b: HistJson| {
        cases.push(W8dCase {
            op: "sub".into(),
            a: Some(a),
            b: Some(b),
            ..Default::default()
        });
    };
    // NaN sign through subtraction: Go does bucketB *= -1 then adds.
    let mut a = hist_base(1, 0, 2);
    a.positive_buckets_bits = vec![bits(1.0), bits(f64::NAN)];
    let mut b = hist_base(2, 0, 2);
    b.positive_buckets_bits = vec![bits(2.0), bits(1.0)];
    b.positive_spans = a.positive_spans.clone();
    b.negative_spans.clear();
    b.negative_buckets_bits.clear();
    sub(&mut cases, a.clone(), b.clone());
    add(&mut cases, a, b);
    // Counts above 2^53.
    let mut big = hist_base(3, 0, 3);
    big.positive_buckets_bits = vec![bits(9_007_199_254_740_992.0), bits(1.0), bits(1.0)];
    big.count_bits = bits(9_007_199_254_740_994.0);
    let mut one = hist_base(4, 0, 3);
    one.positive_spans = big.positive_spans.clone();
    one.negative_spans.clear();
    one.negative_buckets_bits.clear();
    one.positive_buckets_bits = vec![bits(0.0), bits(1.0), bits(0.0)];
    add(&mut cases, big.clone(), one.clone());
    sub(&mut cases, big, one);
    // Every reset hint, including gauge warnings at first/last/middle.
    let mut points = Vec::new();
    for i in 0..6 {
        let mut h = hist_base(10 + i, 0, 3);
        h.t = i as i64 * 10_000;
        h.reset_hint = match i {
            0 => 3,
            1 => 1,
            2 => 2,
            3 => 0,
            4 => 3,
            _ => 1,
        };
        h.count_bits = bits(if i == 1 { 1.0 } else { 100.0 * (i + 1) as f64 });
        h.positive_buckets_bits = vec![bits(1.0), bits(2.0), bits(3.0)];
        h.negative_spans.clear();
        h.negative_buckets_bits.clear();
        points.push(h);
    }
    cases.push(W8dCase {
        op: "delta".into(),
        points: points.clone(),
        split: 2,
        ..Default::default()
    });
    cases.push(W8dCase {
        op: "rate".into(),
        points,
        split: 3,
        range_start: 0,
        range_end: 50_000,
        is_counter: true,
        is_rate: true,
        ..Default::default()
    });
    // Exponential/NHCB mix must produce IncompatibleSchema.
    let mut exp = hist_base(20, 0, 3);
    exp.negative_spans.clear();
    exp.negative_buckets_bits.clear();
    let mut nhcb = hist_base(21, -53, 3);
    nhcb.negative_spans.clear();
    nhcb.negative_buckets_bits.clear();
    nhcb.t = 10_000;
    cases.push(W8dCase {
        op: "delta".into(),
        points: vec![exp, nhcb],
        split: 1,
        ..Default::default()
    });
    cases.push(W8dCase {
        op: "mul".into(),
        a: Some(hist_base(22, 0, 3)),
        factor_bits: bits(inf),
        ..Default::default()
    });
    cases
}

#[test]
fn w8d_hist_math_matches_go_oracle() {
    ensure_go_oracle_built().expect("go-oracle");
    let mut cases = hand_cases();
    cases.extend(random_cases(5_000, 0x5eed_1234));
    cases.extend(random_windows(5_000, 0xdead_beef));
    let input = json!({ "cases": cases });
    let value: Value =
        invoke_oracle("w8d-hist-math", &input).unwrap_or_else(|err| panic!("w8d oracle: {err}"));
    let results: Vec<W8dResult> = serde_json::from_value(value["results"].clone()).unwrap();
    assert_eq!(results.len(), cases.len(), "oracle result count");
    let mut failures = 0;
    for (i, (case, want)) in cases.iter().zip(&results).enumerate() {
        let mut got = rust_case(case);
        // Go's CalculateHistogramDelta returns ErrHistogramsIncompatibleSchema
        // without emitting the mixed-schema warning that the legacy Mimir port
        // emits just before returning the same error. The error itself is what
        // this oracle locks; annotation-only behavior is covered by the MQE
        // range-vector oracle where both paths agree.
        let incompatible = "cannot apply this operation on histograms with a mix of exponential and custom bucket schemas";
        if want.err == incompatible && got.err == incompatible {
            got.annotations.clear();
        }
        if got != *want {
            if failures < 10 {
                eprintln!("w8d case {i} ({}) mismatch", case.op);
                if let (Some(w), Some(g)) = (&want.hist, &got.hist) {
                    eprintln!(
                        "  schema {}/{} spans {:?}/{:?} buckets {:?}/{:?} err {}/{} ann {:?}/{:?}",
                        w.schema,
                        g.schema,
                        w.positive_spans,
                        g.positive_spans,
                        w.positive_buckets_bits,
                        g.positive_buckets_bits,
                        want.err,
                        got.err,
                        want.annotations,
                        got.annotations
                    );
                } else {
                    eprintln!("  want {want:?} got {got:?}");
                }
            }
            failures += 1;
        }
    }
    assert_eq!(failures, 0, "w8d oracle mismatches");
}

#[allow(clippy::too_many_arguments)]
fn int_hist_json(
    schema: i32,
    zero_threshold: f64,
    zero_count: u64,
    count: u64,
    sum: f64,
    positive_spans: Vec<SpanJson>,
    positive_deltas: Vec<i64>,
    negative_spans: Vec<SpanJson>,
    negative_deltas: Vec<i64>,
    custom_values: Vec<f64>,
) -> HistJson {
    HistJson {
        t: 1_000,
        reset_hint: 0,
        schema,
        zero_threshold_bits: bits(zero_threshold),
        zero_count_int: zero_count,
        count_int: count,
        sum_bits: bits(sum),
        positive_spans,
        positive_deltas,
        negative_spans,
        negative_deltas,
        custom_values_bits: custom_values.iter().map(|&v| bits(v)).collect(),
        ..Default::default()
    }
}

fn int_hist(h: &HistJson) -> Histogram {
    Histogram {
        counter_reset_hint: CounterResetHint::from_u8(h.reset_hint as u8),
        schema: h.schema,
        zero_threshold: f64_from(h.zero_threshold_bits),
        zero_count: h.zero_count_int,
        count: h.count_int,
        sum: f64_from(h.sum_bits),
        positive_spans: spans(&h.positive_spans),
        positive_buckets: h.positive_deltas.clone(),
        negative_spans: spans(&h.negative_spans),
        negative_buckets: h.negative_deltas.clone(),
        custom_values: h.custom_values_bits.iter().map(|&b| f64_from(b)).collect(),
    }
}

fn float_hist_at(h: &FloatHistogram, t: i64) -> HistJson {
    let mut out = from_float_hist(h);
    out.t = t;
    out
}

fn assert_nonempty_to_float_input(h: &HistJson) {
    assert!(
        !h.positive_deltas.is_empty()
            || !h.negative_deltas.is_empty()
            || !h.custom_values_bits.is_empty()
            || !h.positive_spans.is_empty()
            || !h.negative_spans.is_empty()
            || h.count_int != 0
            || h.zero_count_int != 0
            || h.sum_bits != 0
            || h.zero_threshold_bits != 0,
        "to_float oracle case must send a non-empty integer histogram"
    );
}

// Go Histogram.ToFloat(nil) accumulates bucket deltas in float64, while
// chunkenc's integer histogram iterator accumulates them in int64 for
// AtFloatHistogram(fh). Both must match real Go oracle outputs.
#[test]
fn w8d_to_float_matches_go_oracle_bit_for_bit() {
    ensure_go_oracle_built().expect("go-oracle");
    let two53 = 1i64 << 53;
    let mixed_spans = vec![
        SpanJson {
            offset: 0,
            length: 3,
        },
        SpanJson {
            offset: 2,
            length: 2,
        },
    ];
    let negative_spans = vec![
        SpanJson {
            offset: 1,
            length: 2,
        },
        SpanJson {
            offset: 0,
            length: 2,
        },
    ];
    let mut stale = int_hist_json(
        0,
        0.001,
        1,
        (two53 + 7) as u64,
        f64::from_bits(STALE_NAN),
        vec![SpanJson {
            offset: 0,
            length: 3,
        }],
        vec![two53, 1, 1],
        vec![SpanJson {
            offset: 0,
            length: 2,
        }],
        vec![two53, 1],
        Vec::new(),
    );
    stale.sum_bits = STALE_NAN;

    let to_float_cases = vec![
        (
            "positive_deltas_above_2^53",
            int_hist_json(
                0,
                0.001,
                0,
                (two53 + 2) as u64,
                6.0,
                vec![SpanJson {
                    offset: 0,
                    length: 3,
                }],
                vec![two53, 1, 1],
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
        ),
        (
            "negative_deltas_above_2^53",
            int_hist_json(
                0,
                0.01,
                7,
                (two53 + 9) as u64,
                -6.0,
                Vec::new(),
                Vec::new(),
                vec![SpanJson {
                    offset: 0,
                    length: 3,
                }],
                vec![two53, 1, 1],
                Vec::new(),
            ),
        ),
        (
            "nhcb_custom_values",
            int_hist_json(
                -53,
                0.0,
                0,
                (two53 + 7) as u64,
                1.5,
                vec![SpanJson {
                    offset: 0,
                    length: 6,
                }],
                vec![two53, 1, 1, 2, 0, 3],
                Vec::new(),
                Vec::new(),
                vec![0.1, 0.5, 1.0, 5.0, 10.0],
            ),
        ),
        ("stale_nan_histogram", stale),
        (
            "empty_spans_and_zero_counts",
            int_hist_json(
                0,
                0.001,
                0,
                0,
                0.0,
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
                Vec::new(),
            ),
        ),
        (
            "zero_count_with_balanced_deltas",
            int_hist_json(
                0,
                0.0,
                0,
                0,
                0.0,
                vec![SpanJson {
                    offset: 0,
                    length: 2,
                }],
                vec![5, -5],
                vec![SpanJson {
                    offset: 1,
                    length: 2,
                }],
                vec![3, -3],
                Vec::new(),
            ),
        ),
        (
            "mixed_positive_and_negative_spans",
            int_hist_json(
                0,
                0.001,
                2,
                (2 * two53 + 12) as u64,
                3.5,
                mixed_spans,
                vec![two53, 1, 1, 4, 5],
                negative_spans,
                vec![two53, 1, 1, 1],
                Vec::new(),
            ),
        ),
    ];

    let mut cases = Vec::new();
    for (_, h) in &to_float_cases {
        assert_nonempty_to_float_input(h);
        cases.push(W8dCase {
            op: "to_float".into(),
            a: Some(h.clone()),
            ..Default::default()
        });
        cases.push(W8dCase {
            op: "chunk_to_float".into(),
            points: vec![h.clone()],
            ..Default::default()
        });
    }
    let input = json!({ "cases": cases });
    for (i, case) in input["cases"].as_array().unwrap().iter().enumerate() {
        match case["op"].as_str().unwrap() {
            "to_float" => {
                let a = case["a"].as_object().unwrap();
                assert!(
                    a.keys().any(|k| k != "st" && k != "t"),
                    "to_float case {i} sent an empty histogram: {case}"
                );
            }
            "chunk_to_float" => {
                assert!(!case["points"].as_array().unwrap().is_empty());
                assert!(
                    case["points"][0].as_object().unwrap().len() > 1,
                    "chunk_to_float case {i} sent an empty histogram: {case}"
                );
            }
            other => panic!("unexpected op {other}"),
        }
    }
    let value: Value =
        invoke_oracle("w8d-hist-math", &input).unwrap_or_else(|err| panic!("w8d oracle: {err}"));
    let results: Vec<W8dResult> = serde_json::from_value(value["results"].clone()).unwrap();
    assert_eq!(results.len(), cases.len(), "oracle result count");

    for (i, (name, h)) in to_float_cases.iter().enumerate() {
        let go_to_float = &results[2 * i];
        let go_chunk = &results[2 * i + 1];
        assert_eq!(go_to_float.err, "", "{name}: Go ToFloat");
        assert_eq!(go_chunk.err, "", "{name}: Go chunk AtFloatHistogram");
        let want_to_float = go_to_float.hist.as_ref().unwrap();
        let rust = int_hist(h);

        assert_eq!(
            from_float_hist(&rust.to_float()),
            *want_to_float,
            "{name}: Histogram::to_float"
        );
        let mut in_place = FloatHistogram::default();
        rust.to_float_in_place(&mut in_place);
        assert_eq!(
            from_float_hist(&in_place),
            *want_to_float,
            "{name}: Histogram::to_float_in_place"
        );

        assert_eq!(go_chunk.hist_nil.len(), 1, "{name}: hist_nil count");
        assert_eq!(go_chunk.hist_into.len(), 1, "{name}: hist_into count");
        if h.sum_bits == STALE_NAN {
            assert_eq!(go_chunk.hist_nil[0].sum_bits, STALE_NAN, "{name}");
            assert!(go_chunk.hist_nil[0].positive_buckets_bits.is_empty());
            assert!(go_chunk.hist_nil[0].negative_buckets_bits.is_empty());
        } else {
            assert_eq!(
                float_hist_at(&rust.to_float_int_accumulated(), 1_000),
                go_chunk.hist_nil[0],
                "{name}: Histogram::to_float_int_accumulated"
            );
        }

        let raw = base64::engine::general_purpose::STANDARD
            .decode(&go_chunk.bytes_b64)
            .unwrap();
        let chunk =
            new_from_encoding_id_and_bytes(Encoding::PrometheusHistogramChunk as u8, &raw).unwrap();
        let mut it = chunk.new_iterator(None);
        assert_eq!(it.scan(), ChunkValueType::Histogram, "{name}: scan");
        let (t, owned) = it.at_float_histogram();
        let mut dst = FloatHistogram::default();
        let into_t = it.at_float_histogram_into(&mut dst);
        assert_eq!(
            float_hist_at(&owned, t),
            go_chunk.hist_nil[0],
            "{name}: AtFloatHistogram(nil)"
        );
        assert_eq!(
            float_hist_at(&dst, into_t),
            go_chunk.hist_into[0],
            "{name}: AtFloatHistogram(reused)"
        );
        assert_eq!(it.scan(), ChunkValueType::None, "{name}: end of chunk");
        assert!(it.err().is_none(), "{name}: {:?}", it.err());
    }
}

#[test]
fn w8d_chunk_iterator_int_accumulation_matches_go() {
    ensure_go_oracle_built().expect("go-oracle");
    for deltas in [
        vec![1i64 << 53, 1, 1],
        vec![i64::MAX / 2, i64::MAX / 2, 3],
        vec![1i64 << 60, -(1i64 << 60), 1],
    ] {
        let hist = HistJson {
            t: 1_000,
            reset_hint: 2,
            schema: 0,
            zero_threshold_bits: bits(0.001),
            sum_bits: bits(42.0),
            count_int: 100,
            positive_spans: vec![SpanJson {
                offset: 0,
                length: 3,
            }],
            positive_deltas: deltas.clone(),
            ..Default::default()
        };
        let input = json!({
            "cases": [{
                "op": "chunk_to_float",
                "points": [hist],
            }]
        });
        let value: Value = invoke_oracle("w8d-hist-math", &input).unwrap();
        let result: W8dResult = serde_json::from_value(value["results"][0].clone()).unwrap();
        assert_eq!(result.err, "", "Go chunk encoding/decoding");
        assert_eq!(result.hist_nil.len(), 1);
        assert_eq!(result.hist_into.len(), 1);
        let raw = base64::engine::general_purpose::STANDARD
            .decode(&result.bytes_b64)
            .unwrap();
        let chunk =
            new_from_encoding_id_and_bytes(Encoding::PrometheusHistogramChunk as u8, &raw).unwrap();
        let mut it = chunk.new_iterator(None);
        assert_eq!(it.scan(), ChunkValueType::Histogram);
        let (t, owned) = it.at_float_histogram();
        let (_, into) = {
            let mut dst = FloatHistogram::default();
            (it.at_float_histogram_into(&mut dst), dst)
        };
        let to_json = |h: &FloatHistogram| HistJson {
            t,
            reset_hint: h.counter_reset_hint as u32,
            schema: h.schema,
            zero_threshold_bits: bits(h.zero_threshold),
            zero_count_bits: bits(h.zero_count),
            count_bits: bits(h.count),
            sum_bits: bits(h.sum),
            positive_spans: h
                .positive_spans
                .iter()
                .map(|s| SpanJson {
                    offset: s.offset,
                    length: s.length,
                })
                .collect(),
            positive_buckets_bits: h.positive_buckets.iter().map(|&v| bits(v)).collect(),
            negative_spans: h
                .negative_spans
                .iter()
                .map(|s| SpanJson {
                    offset: s.offset,
                    length: s.length,
                })
                .collect(),
            negative_buckets_bits: h.negative_buckets.iter().map(|&v| bits(v)).collect(),
            custom_values_bits: h.custom_values.iter().map(|&v| bits(v)).collect(),
            ..Default::default()
        };
        assert_eq!(
            to_json(&owned),
            result.hist_nil[0],
            "owned AtFloatHistogram(nil) for {deltas:?}"
        );
        assert_eq!(
            to_json(&into),
            result.hist_into[0],
            "reused AtFloatHistogram(fh) for {deltas:?}"
        );
        assert_eq!(it.scan(), ChunkValueType::None);
        assert!(it.err().is_none(), "{:?}", it.err());
    }
}
