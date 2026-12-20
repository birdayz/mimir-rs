//! W8C chained native-histogram handoff conformance against real Go Mimir.
//!
//! Upstream references:
//! - vendor/github.com/prometheus/prometheus/storage/merge.go
//! - pkg/querier/batch/{batch,chunk,merge}.go

use super::*;
use mimir_conformance::oracle::ensure_go_oracle_built;
use mimir_proto::compat::{from_float_histogram_to_histogram_proto, PromFloatHistogram, PromSpan};
use mimir_querier::batch::{new_chunk_merge_iterator_owned, ChunkSlice};
use mimir_querier::blocks_store_queryable::ChainedSeries;
use mimir_storage::series::{new_err_iterator, ConcreteSeries, SamplePair, Series};

fn op_fh(kind: &str) -> OpJson {
    op(&format!("{kind}_fh"))
}

fn seek_fh(t: i64) -> OpJson {
    OpJson {
        op: "seek_fh".into(),
        t,
        count: 0,
    }
}

fn batch_fh(count: usize) -> OpJson {
    OpJson {
        op: "batch_fh".into(),
        t: 0,
        count,
    }
}

fn next_fh() -> OpJson {
    op_fh("next")
}

fn hist_from_float(t: i64, st: i64, h: &FloatHistogram) -> HistJson {
    HistJson {
        st,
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
    }
}

fn observe_fh(
    iterator: &dyn SeriesIterator,
    vt: ValueType,
    reuse: &mut FloatHistogram,
) -> ValueJson {
    let st = iterator.at_st();
    match vt {
        ValueType::None => ValueJson {
            vt: 0,
            t: 0,
            st,
            v_bits: 0,
            hist: None,
        },
        ValueType::Float => observe(iterator, vt),
        ValueType::Histogram | ValueType::FloatHistogram => {
            let t = iterator.at_tsdb_float_histogram_into(reuse);
            ValueJson {
                vt: vt as i32,
                t,
                st,
                v_bits: 0,
                hist: Some(hist_from_float(t, st, reuse)),
            }
        }
    }
}

fn run_ops_fh(iterator: &mut dyn SeriesIterator, ops: &[OpJson]) -> Vec<OpResultJson> {
    let mut reuse = FloatHistogram::default();
    ops.iter()
        .map(|op| {
            let mut result = OpResultJson {
                vt: 0,
                samples: Vec::new(),
                err: String::new(),
            };
            match op.op.as_str() {
                "next" | "next_fh" => {
                    let vt = iterator.next();
                    result.vt = vt as i32;
                    if vt != ValueType::None {
                        result.samples.push(observe_fh(iterator, vt, &mut reuse));
                    }
                }
                "seek" | "seek_fh" => {
                    let vt = iterator.seek(op.t);
                    result.vt = vt as i32;
                    if vt != ValueType::None {
                        result.samples.push(observe_fh(iterator, vt, &mut reuse));
                    }
                }
                "batch" | "batch_st" | "batch_fh" => {
                    let with_st = op.op == "batch_st";
                    let mut remaining = op.count;
                    let mut last_vt = ValueType::None;
                    while remaining > 0 {
                        let mut dst = vec![(0_i64, 0.0); remaining];
                        let mut st = vec![0_i64; remaining];
                        let (n, vt) = if with_st {
                            iterator.next_float_batch_with_st(&mut dst, &mut st, i64::MAX)
                        } else {
                            iterator.next_float_batch(&mut dst, i64::MAX)
                        };
                        for i in 0..n {
                            result.samples.push(ValueJson {
                                vt: ValueType::Float as i32,
                                t: dst[i].0,
                                st: if with_st { st[i] } else { 0 },
                                v_bits: bits(dst[i].1),
                                hist: None,
                            });
                        }
                        remaining -= n;
                        last_vt = vt;
                        if vt != ValueType::Float {
                            if vt != ValueType::None {
                                result.samples.push(observe_fh(iterator, vt, &mut reuse));
                                remaining -= 1;
                                while remaining > 0 {
                                    let vt = iterator.next();
                                    last_vt = vt;
                                    if vt == ValueType::None {
                                        break;
                                    }
                                    result.samples.push(observe_fh(iterator, vt, &mut reuse));
                                    remaining -= 1;
                                }
                            }
                            break;
                        }
                        if n == 0 {
                            break;
                        }
                    }
                    result.vt = last_vt as i32;
                }
                other => panic!("unknown op {other}"),
            }
            if let Some(err) = iterator.err() {
                result.err = err.to_string();
            }
            result
        })
        .collect()
}

fn float_histogram_json(h: &HistJson) -> PromFloatHistogram {
    PromFloatHistogram {
        counter_reset_hint: h.reset_hint as i32,
        schema: h.schema,
        zero_threshold: f64_from(h.zero_threshold_bits),
        zero_count: f64_from(h.zero_count_bits),
        count: f64_from(h.count_bits),
        sum: f64_from(h.sum_bits),
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| PromSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_buckets: h
            .positive_buckets_bits
            .iter()
            .map(|&b| f64_from(b))
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| PromSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_buckets: h
            .negative_buckets_bits
            .iter()
            .map(|&b| f64_from(b))
            .collect(),
        custom_values: h.custom_values_bits.iter().map(|&b| f64_from(b)).collect(),
    }
}

fn concrete_child_hist(samples: Vec<SampleJson>, histograms: Vec<HistJson>) -> ChainChild {
    ChainChild {
        kind: "concrete".into(),
        labels: metric_labels(),
        samples,
        histograms,
        err: String::new(),
        chunk: None,
    }
}

fn chunk_child(chunk: ChunkJson) -> ChainChild {
    ChainChild {
        kind: "chunk".into(),
        labels: metric_labels(),
        samples: Vec::new(),
        histograms: Vec::new(),
        err: String::new(),
        chunk: Some(chunk),
    }
}

fn err_child(message: &str) -> ChainChild {
    ChainChild {
        kind: "err".into(),
        labels: Vec::new(),
        samples: Vec::new(),
        histograms: Vec::new(),
        err: message.into(),
        chunk: None,
    }
}

fn concrete_rust(child: &ChainChild) -> Arc<dyn Series> {
    let samples = child
        .samples
        .iter()
        .map(|sample| SamplePair::new(sample.t, f64_from(sample.v_bits)))
        .collect();
    let histograms = child
        .histograms
        .iter()
        .map(|h| from_float_histogram_to_histogram_proto(h.t, &float_histogram_json(h)))
        .collect();
    Arc::new(ConcreteSeries::new(
        labels_from_json(&child.labels),
        samples,
        histograms,
    ))
}

fn rust_chain(case: &ChainCase) -> Box<dyn SeriesIterator> {
    let sources = case
        .children
        .iter()
        .map(|child| -> Arc<dyn Series> {
            match child.kind.as_str() {
                "concrete" => concrete_rust(child),
                "chunk" => {
                    let chunk = build_chunk(child.chunk.as_ref().expect("chunk child"));
                    let labels = labels_from_json(&child.labels);
                    struct ChunkSeries(Labels, Vec<ChunkSlice>);
                    impl Series for ChunkSeries {
                        fn labels(&self) -> Labels {
                            self.0.clone()
                        }
                        fn iterator(&self) -> Box<dyn SeriesIterator> {
                            new_chunk_merge_iterator_owned(self.0.clone(), self.1.clone())
                        }
                    }
                    Arc::new(ChunkSeries(labels, vec![chunk]))
                }
                "err" => {
                    struct ErrSeries(String);
                    impl Series for ErrSeries {
                        fn labels(&self) -> Labels {
                            Labels::empty()
                        }
                        fn iterator(&self) -> Box<dyn SeriesIterator> {
                            new_err_iterator(self.0.clone())
                        }
                    }
                    Arc::new(ErrSeries(child.err.clone()))
                }
                other => panic!("unknown child kind {other}"),
            }
        })
        .collect();
    ChainedSeries::new(Labels::empty(), sources).iterator()
}

fn check_cases(cases: &[ChainCase]) {
    check_cases_inner(cases, false);
}

/// Go's batch.nonOverlappingIterator keeps its chunkIterator batch after the chain is exhausted,
/// so a later backward Seek returns samples from that stale batch (upstream quirk, see
/// PORT_STATUS.md W8A). Random op streams therefore compare only up to the first exhaustion.
fn check_cases_until_exhaustion(cases: &[ChainCase]) {
    check_cases_inner(cases, true);
}

fn check_cases_inner(cases: &[ChainCase], stop_at_exhaustion: bool) {
    let expected = oracle_chain_results(cases);
    let mut actual = Vec::new();
    let mut expected_compared = Vec::new();
    for (case_idx, case) in cases.iter().enumerate() {
        let mut iterator = rust_chain(case);
        let mut got = run_ops_fh(iterator.as_mut(), &case.ops);
        let mut want = expected[case_idx].ops.clone();
        if stop_at_exhaustion {
            if let Some(first_none) = want.iter().position(|op| op.vt == 0) {
                got.truncate(first_none + 1);
                want.truncate(first_none + 1);
            }
        }
        for (op_idx, (g, e)) in got.iter().zip(&want).enumerate() {
            assert_eq!(g, e, "case {case_idx} op {op_idx} ({:?})", case.ops[op_idx]);
        }
        actual.push(BatchResultJson { ops: got });
        expected_compared.push(BatchResultJson { ops: want });
    }
    assert_eq!(actual, expected_compared);
}

fn int_hist_json(t: i64, st: i64, hint: u32, schema: i32, base: i64) -> HistJson {
    let counts = [base, base + 1, base + 3, base + 6];
    let deltas = [
        counts[0],
        counts[1] - counts[0],
        counts[2] - counts[1],
        counts[3] - counts[2],
    ];
    HistJson {
        st,
        t,
        reset_hint: hint,
        schema,
        zero_threshold_bits: bits(0.001),
        zero_count_int: 2,
        count_int: (counts[3] as u64) + 2,
        sum_bits: bits(base as f64 + 0.5),
        positive_spans: vec![SpanJson {
            offset: 0,
            length: 4,
        }],
        positive_deltas: deltas.to_vec(),
        negative_spans: vec![SpanJson {
            offset: 0,
            length: 1,
        }],
        negative_deltas: vec![base],
        ..Default::default()
    }
}

fn float_hist_json(t: i64, st: i64, hint: u32, schema: i32, base: f64) -> HistJson {
    let buckets = [base, base + 1.0, base + 3.0, base + 6.0];
    HistJson {
        st,
        t,
        reset_hint: hint,
        schema,
        zero_threshold_bits: bits(0.01),
        zero_count_bits: bits(base / 10.0),
        count_bits: bits(buckets.iter().sum::<f64>() + base / 10.0),
        sum_bits: bits(base + 0.5),
        positive_spans: vec![SpanJson {
            offset: 0,
            length: 4,
        }],
        positive_buckets_bits: buckets.iter().map(|&b| bits(b)).collect(),
        negative_spans: vec![SpanJson {
            offset: 0,
            length: 1,
        }],
        negative_buckets_bits: vec![bits(base + 2.0)],
        ..Default::default()
    }
}

fn nhcb_int_json(t: i64, st: i64, hint: u32, base: i64) -> HistJson {
    let counts = [base + 1, base + 2, base + 4, base + 7];
    let deltas = [
        counts[0],
        counts[1] - counts[0],
        counts[2] - counts[1],
        counts[3] - counts[2],
    ];
    HistJson {
        st,
        t,
        reset_hint: hint,
        schema: -53,
        count_int: counts.iter().sum::<i64>() as u64,
        sum_bits: bits(base as f64 + 20.0),
        positive_spans: vec![SpanJson {
            offset: 0,
            length: 4,
        }],
        positive_deltas: deltas.to_vec(),
        custom_values_bits: vec![bits(0.1), bits(0.5), bits(1.0), bits(5.0)],
        ..Default::default()
    }
}

fn nhcb_float_json(t: i64, st: i64, hint: u32, base: f64) -> HistJson {
    let buckets = [base + 1.0, base + 2.0, base + 4.0, base + 7.0];
    HistJson {
        st,
        t,
        reset_hint: hint,
        schema: -53,
        count_bits: bits(buckets.iter().sum::<f64>()),
        sum_bits: bits(base + 20.0),
        positive_spans: vec![SpanJson {
            offset: 0,
            length: 4,
        }],
        positive_buckets_bits: buckets.iter().map(|&b| bits(b)).collect(),
        custom_values_bits: vec![bits(0.1), bits(0.5), bits(1.0), bits(5.0)],
        ..Default::default()
    }
}

fn stale_hist_json(t: i64, st: i64) -> HistJson {
    HistJson {
        st,
        t,
        sum_bits: bits(f64::from_bits(0x7ff0000000000002)),
        ..Default::default()
    }
}

fn chunk_hist_child(encoding: &str, from: i64, histograms: Vec<HistJson>) -> ChainChild {
    let through = histograms.last().map_or(from, |h| h.t);
    chunk_child(hist_chunk(encoding, from, through, histograms))
}

fn hint_cases() -> Vec<ChainCase> {
    let hist = |t: i64, hint: u32| {
        let mut h = int_hist_json(t, t * 2, hint, 0, t / 10 + 1);
        h.positive_deltas = vec![1, 1, 1, 1];
        h.negative_deltas = vec![1];
        h.count_int = 6;
        h.zero_count_int = 1;
        h
    };
    let concrete = |h: HistJson| concrete_child_hist(Vec::new(), vec![h]);
    vec![
        // E1: source switch downgrades hints; gauge and unknown survive.
        ChainCase {
            children: vec![
                concrete(hist(10, 2)),
                concrete(hist(20, 1)),
                concrete(hist(30, 2)),
                concrete(hist(40, 3)),
                concrete(hist(50, 0)),
            ],
            ops: vec![next_fh(), next_fh(), next_fh(), next_fh(), next_fh()],
        },
        // E1b: consecutive source keeps hints.
        ChainCase {
            children: vec![concrete_child_hist(
                Vec::new(),
                vec![hist(10, 2), hist(20, 2), hist(30, 3)],
            )],
            ops: vec![next_fh(), next_fh(), next_fh()],
        },
        // E2: RF duplicates; only the surviving sample's hint follows the winner.
        ChainCase {
            children: vec![
                concrete(hist(10, 2)),
                concrete(hist(10, 3)),
                concrete(hist(20, 2)),
                concrete(hist(20, 1)),
            ],
            ops: vec![next_fh(), next_fh(), next_fh()],
        },
        // E3: advancing seek drops consecutiveness; no-op seek keeps it.
        ChainCase {
            children: vec![concrete_child_hist(
                Vec::new(),
                vec![hist(10, 2), hist(20, 2), hist(30, 2)],
            )],
            ops: vec![
                seek_fh(10),
                seek_fh(20),
                seek_fh(20),
                next_fh(),
                seek_fh(20),
                next_fh(),
            ],
        },
        // E4: reused destination must not leak NHCB/exponential layout.
        ChainCase {
            children: vec![
                chunk_hist_child("histogram", 10_000, vec![int_hist_json(10_000, 0, 2, 0, 5)]),
                chunk_hist_child("histogram", 20_000, vec![nhcb_int_json(20_000, 0, 2, 5)]),
                chunk_hist_child("histogram", 30_000, vec![int_hist_json(30_000, 0, 2, 0, 7)]),
            ],
            ops: vec![next_fh(), next_fh(), next_fh()],
        },
        // E5: integer + float children, with floats interleaved.
        ChainCase {
            children: vec![
                chunk_hist_child("histogram", 10_000, vec![int_hist_json(10_000, 0, 2, 0, 1)]),
                concrete_child_hist(
                    vec![sample(11_000, 1.5), sample(12_000, 2.5)],
                    vec![float_hist_json(13_000, 0, 2, 1, 3.0)],
                ),
                chunk_hist_child(
                    "floathistogram",
                    14_000,
                    vec![float_hist_json(14_000, 0, 1, 1, 4.0)],
                ),
            ],
            ops: vec![batch_fh(1), next_fh(), next_fh(), next_fh(), next_fh()],
        },
        // E6: stale NaN sum survives bit-exactly.
        ChainCase {
            children: vec![chunk_hist_child(
                "histogram",
                1_000,
                vec![stale_hist_json(1_000, 0)],
            )],
            ops: vec![next_fh()],
        },
        // E9: histogram tail after a float-prefetch run.
        ChainCase {
            children: vec![
                chunk_hist_child("histogram", 0, vec![int_hist_json(4_000, 0, 2, 0, 1)]),
                chunk_child(chunk(
                    "xor",
                    0,
                    2_000,
                    vec![sample(1_000, 1.0), sample(2_000, 2.0)],
                )),
                chunk_child(chunk(
                    "xor",
                    0,
                    3_000,
                    vec![sample(1_000, 1.0), sample(3_000, 3.0)],
                )),
            ],
            ops: vec![batch_fh(2), next_fh(), next_fh()],
        },
        // E10: an error child aborts like Go.
        ChainCase {
            children: vec![
                err_child("boom"),
                chunk_hist_child("histogram", 1_000, vec![int_hist_json(1_000, 0, 2, 0, 1)]),
            ],
            ops: vec![next_fh(), seek_fh(1_000), next_fh()],
        },
        // All four chunk encodings through seek and batching.
        ChainCase {
            children: vec![
                chunk_hist_child(
                    "histogram",
                    10_000,
                    (0..5)
                        .map(|i| int_hist_json(10_000 + i * 1_000, 10 + i, 2, 0, i + 1))
                        .collect(),
                ),
                chunk_hist_child(
                    "histogramst",
                    20_000,
                    (0..5)
                        .map(|i| int_hist_json(20_000 + i * 1_000, 10 + i, 2, 0, i + 5))
                        .collect(),
                ),
                chunk_hist_child(
                    "floathistogram",
                    30_000,
                    (0..5)
                        .map(|i| float_hist_json(30_000 + i * 1_000, 10 + i, 2, 1, i as f64))
                        .collect(),
                ),
                chunk_hist_child(
                    "floathistogramst",
                    40_000,
                    (0..5)
                        .map(|i| float_hist_json(40_000 + i * 1_000, 10 + i, 2, 1, i as f64 + 10.0))
                        .collect(),
                ),
            ],
            ops: vec![
                batch_fh(2),
                seek_fh(25_000),
                batch_fh(3),
                seek_fh(40_500),
                next_fh(),
                seek_fh(i64::MAX),
            ],
        },
        // NHCB float child mixed with exponential integer.
        ChainCase {
            children: vec![
                chunk_hist_child(
                    "floathistogram",
                    1_000,
                    vec![nhcb_float_json(1_000, 0, 2, 2.0)],
                ),
                chunk_hist_child("histogram", 2_000, vec![int_hist_json(2_000, 0, 2, 2, 3)]),
            ],
            ops: vec![next_fh(), next_fh()],
        },
    ]
}

fn existing_cases_through_fh_ops() -> Vec<ChainCase> {
    let concrete = |samples: Vec<SampleJson>| concrete_child_hist(samples, Vec::new());
    let mut eight = Vec::new();
    for i in 0..8 {
        eight.push(concrete(vec![
            sample(i, i as f64),
            sample(10 + i, 10.0 + i as f64),
        ]));
    }
    vec![
        ChainCase {
            children: vec![
                concrete(vec![sample(1, 1.0), sample(2, 2.0), sample(3, 3.0)]),
                concrete(vec![sample(2, 20.0), sample(3, 30.0), sample(4, 4.0)]),
            ],
            ops: vec![
                next_fh(),
                next_fh(),
                next_fh(),
                next_fh(),
                seek_fh(2),
                next_fh(),
                seek_fh(i64::MAX),
            ],
        },
        ChainCase {
            children: vec![
                concrete(vec![sample(i64::MIN, -1.0), sample(0, 0.0)]),
                concrete(vec![sample(i64::MIN, -2.0), sample(1, 1.0)]),
            ],
            ops: vec![batch_fh(4), next_fh()],
        },
        ChainCase {
            children: vec![
                concrete(vec![
                    sample(1, f64::from_bits(0x7ff0000000000002)),
                    sample(2, -0.0),
                    sample(3, f64::NAN),
                ]),
                concrete(vec![sample(2, 9.0), sample(4, f64::INFINITY)]),
            ],
            ops: vec![batch_fh(5), next_fh()],
        },
        ChainCase {
            children: vec![err_child("first"), err_child("second"), err_child("third")],
            ops: vec![next_fh(), next_fh()],
        },
        ChainCase {
            children: vec![
                chunk_child(ChunkJson {
                    encoding: "xor2".into(),
                    from: 0,
                    through: 2_000,
                    samples: vec![
                        st_sample(10, 0, 1.0),
                        st_sample(11, 1_000, 2.0),
                        st_sample(12, 2_000, 3.0),
                    ],
                    histograms: Vec::new(),
                    raw_b64: String::new(),
                }),
                chunk_child(chunk(
                    "xor",
                    1_000,
                    3_000,
                    vec![sample(1_000, 20.0), sample(3_000, 4.0)],
                )),
            ],
            ops: vec![batch_fh(6), seek_fh(1_000), batch_fh(3)],
        },
        ChainCase {
            children: eight,
            ops: vec![batch_fh(20), next_fh()],
        },
    ]
}

#[test]
fn w8c_chain_histogram_matches_go_oracle() {
    ensure_go_oracle_built().expect("go-oracle");
    check_cases(&hint_cases());
}

#[test]
fn w8c_chain_existing_iterator_cases_match_go_oracle_through_fh_ops() {
    ensure_go_oracle_built().expect("go-oracle");
    check_cases(&existing_cases_through_fh_ops());
}

#[test]
fn w8c_chain_large_counts_match_go() {
    ensure_go_oracle_built().expect("go-oracle");
    let cases = [
        vec![1i64 << 53, 1, 1],
        vec![i64::MAX / 2, i64::MAX / 2, 3],
        vec![1i64 << 53, -(1i64 << 53) + 1, 1],
    ]
    .into_iter()
    .enumerate()
    .map(|(idx, deltas)| {
        let mut sum = 0i128;
        for &d in &deltas {
            sum += d as i128;
        }
        let h = HistJson {
            t: 1_000 + idx as i64,
            st: 0,
            reset_hint: 2,
            schema: 0,
            count_int: sum as u64,
            sum_bits: bits(sum as f64),
            positive_spans: vec![SpanJson {
                offset: 0,
                length: deltas.len() as u32,
            }],
            positive_deltas: deltas,
            ..Default::default()
        };
        ChainCase {
            children: vec![chunk_hist_child("histogram", 1_000, vec![h])],
            ops: vec![next_fh()],
        }
    })
    .collect::<Vec<_>>();
    check_cases(&cases);
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn random_int_chunk(rng: &mut Rng, from: i64, schema: i32, count: usize) -> Vec<HistJson> {
    let mut out = Vec::with_capacity(count);
    let mut previous = [0i64; 4];
    let mut last_t = from;
    let mut zero = 0;
    for i in 0..count {
        if i > 0 {
            last_t += 500 + rng.below(1_500) as i64;
        }
        let hint = if i == 0 { 0 } else { 2 };
        let mut counts = [0i64; 4];
        for (bucket, value) in counts.iter_mut().enumerate() {
            previous[bucket] += rng.below(5) as i64;
            *value = previous[bucket];
        }
        let deltas = [
            counts[0],
            counts[1] - counts[0],
            counts[2] - counts[1],
            counts[3] - counts[2],
        ];
        zero += rng.below(4);
        out.push(HistJson {
            t: last_t,
            st: 0,
            reset_hint: hint,
            schema,
            zero_threshold_bits: bits(0.001),
            zero_count_int: zero,
            count_int: counts.iter().sum::<i64>() as u64 + zero,
            sum_bits: bits(counts.iter().sum::<i64>() as f64 + 0.25),
            positive_spans: vec![SpanJson {
                offset: 0,
                length: 4,
            }],
            positive_deltas: deltas.to_vec(),
            ..Default::default()
        });
    }
    out
}

fn random_float_chunk(rng: &mut Rng, from: i64, schema: i32, count: usize) -> Vec<HistJson> {
    let mut out = Vec::with_capacity(count);
    let mut last_t = from;
    let mut zero = 0.0;
    let mut previous = [0.0; 4];
    for i in 0..count {
        if i > 0 {
            last_t += 500 + rng.below(1_500) as i64;
        }
        let hint = if i == 0 { 0 } else { 2 };
        let mut counts = [0.0; 4];
        for (bucket, value) in counts.iter_mut().enumerate() {
            previous[bucket] += rng.below(5) as f64;
            *value = previous[bucket];
        }
        zero += rng.below(4) as f64;
        out.push(HistJson {
            t: last_t,
            st: 0,
            reset_hint: hint,
            schema,
            zero_threshold_bits: bits(0.001),
            zero_count_bits: bits(zero),
            count_bits: bits(counts.iter().sum::<f64>() + zero),
            sum_bits: bits(counts.iter().sum::<f64>() + 0.25),
            positive_spans: vec![SpanJson {
                offset: 0,
                length: 4,
            }],
            positive_buckets_bits: counts.iter().map(|&b| bits(b)).collect(),
            ..Default::default()
        });
    }
    out
}

fn random_cases(seed: u64, count: usize) -> Vec<ChainCase> {
    let mut rng = Rng(seed);
    let mut cases = Vec::with_capacity(count);
    for case_idx in 0..count {
        let child_count = 1 + rng.below(4) as usize;
        let mut children = Vec::with_capacity(child_count);
        let mut all_times = Vec::new();
        let base = case_idx as i64 * 100_000;
        for child_idx in 0..child_count {
            let count = 1 + rng.below(10) as usize;
            let stride = if case_idx % 2 == 0 { 20_000 } else { 1_500 };
            let from = base + child_idx as i64 * stride;
            let kind = rng.below(7);
            let child = match kind {
                0 => {
                    let histograms = random_int_chunk(&mut rng, from, 0, count);
                    all_times.extend(histograms.iter().map(|h| h.t));
                    chunk_hist_child("histogram", from, histograms)
                }
                1 => {
                    let histograms = random_int_chunk(&mut rng, from, -2, count);
                    all_times.extend(histograms.iter().map(|h| h.t));
                    chunk_hist_child("histogramst", from, histograms)
                }
                2 => {
                    let histograms = random_float_chunk(&mut rng, from, 1, count);
                    all_times.extend(histograms.iter().map(|h| h.t));
                    chunk_hist_child("floathistogram", from, histograms)
                }
                3 => {
                    let histograms = random_float_chunk(&mut rng, from, 0, count);
                    all_times.extend(histograms.iter().map(|h| h.t));
                    chunk_hist_child("floathistogramst", from, histograms)
                }
                4 => {
                    let histograms = random_int_chunk(&mut rng, from, 2, count);
                    all_times.extend(histograms.iter().map(|h| h.t));
                    chunk_hist_child("histogram", from, histograms)
                }
                5 => {
                    let histograms = (0..count)
                        .map(|i| {
                            let hint = rng.below(4) as u32;
                            float_hist_json(from + i as i64 * 1_000, 0, hint, 1, i as f64)
                        })
                        .collect::<Vec<_>>();
                    all_times.extend(histograms.iter().map(|h| h.t));
                    concrete_child_hist(Vec::new(), histograms)
                }
                _ => {
                    let floats = (0..count)
                        .map(|i| {
                            let t = from + i as i64 * 1_000;
                            all_times.push(t);
                            sample(t, i as f64)
                        })
                        .collect();
                    concrete_child_hist(floats, Vec::new())
                }
            };
            children.push(child);
        }
        let op_count = 10 + rng.below(30) as usize;
        let mut ops = Vec::with_capacity(op_count);
        for _ in 0..op_count {
            match rng.below(8) {
                0..=2 => ops.push(next_fh()),
                3..=4 => {
                    let t = match rng.below(6) {
                        0 => all_times[rng.below(all_times.len() as u64) as usize],
                        1 => all_times[rng.below(all_times.len() as u64) as usize] + 1,
                        2 => all_times[rng.below(all_times.len() as u64) as usize] - 1,
                        3 => i64::MAX,
                        4 => i64::MIN,
                        _ => base + rng.below(100_000) as i64,
                    };
                    ops.push(seek_fh(t));
                }
                _ => ops.push(batch_fh(1 + rng.below(9) as usize)),
            }
        }
        cases.push(ChainCase { children, ops });
    }
    cases
}

#[test]
fn w8c_chain_seeded_random_cases_match_go_oracle() {
    ensure_go_oracle_built().expect("go-oracle");
    check_cases_until_exhaustion(&random_cases(0x5eed_8c00, 500));
}
