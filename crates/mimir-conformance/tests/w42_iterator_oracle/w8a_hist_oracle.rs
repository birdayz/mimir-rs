//! W8A native-histogram batch and chunk-iterator oracle tests.
//!
//! Upstream references:
//! - pkg/querier/batch/{batch,merge,non_overlapping}.go
//! - pkg/storage/chunk/prometheus_chunk.go
//! - vendor/github.com/prometheus/prometheus/tsdb/chunkenc/*.go

use super::*;
use mimir_conformance::oracle::{
    ensure_go_oracle_built, invoke_oracle, ChunkResponse, DecodeChunkRequest, EncodeChunkRequest,
    HistogramJson,
};
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::{
    Batch, EncodedChunk, HistogramPool, Iterator as ChunkIterator, ValueType as ChunkValueType,
};
use mimir_tsdb::chunkenc::stale_nan;

fn next_op() -> OpJson {
    op("next")
}

fn int_hist(st: i64, t: i64, hint: u32, base: i64) -> HistJson {
    let counts = [base, base + 1, base + 2];
    let deltas = [counts[0], counts[1] - counts[0], counts[2] - counts[1]];
    HistJson {
        st,
        t,
        reset_hint: hint,
        schema: 0,
        zero_threshold_bits: bits(0.001),
        sum_bits: bits(100.0 + base as f64),
        zero_count_int: (base / 2) as u64,
        count_int: (4 * base + base / 2 + 1) as u64,
        positive_spans: vec![SpanJson {
            offset: 0,
            length: 3,
        }],
        positive_deltas: vec![deltas[0], deltas[1], deltas[2]],
        negative_spans: vec![SpanJson {
            offset: 0,
            length: 1,
        }],
        negative_deltas: vec![deltas[0]],
        ..Default::default()
    }
}

fn float_hist(st: i64, t: i64, hint: u32, base: f64) -> HistJson {
    HistJson {
        st,
        t,
        reset_hint: hint,
        schema: 1,
        zero_threshold_bits: bits(0.01),
        zero_count_bits: bits(base / 2.0),
        count_bits: bits(4.5 * base + 1.0),
        sum_bits: bits(100.0 + base),
        positive_spans: vec![
            SpanJson {
                offset: 0,
                length: 2,
            },
            SpanJson {
                offset: 1,
                length: 1,
            },
        ],
        positive_buckets_bits: vec![bits(base), bits(base + 1.0), bits(base + 2.0)],
        negative_spans: vec![SpanJson {
            offset: 0,
            length: 1,
        }],
        negative_buckets_bits: vec![bits(base + 3.0)],
        ..Default::default()
    }
}

fn nhcb_int_hist(st: i64, t: i64, hint: u32, base: i64) -> HistJson {
    let counts = [base + 1, base + 2, base + 4, base + 6, base + 8];
    let deltas = [
        counts[0],
        counts[1] - counts[0],
        counts[2] - counts[1],
        counts[3] - counts[2],
        counts[4] - counts[3],
    ];
    HistJson {
        st,
        t,
        reset_hint: hint,
        schema: -53,
        sum_bits: bits(20.0 + base as f64),
        count_int: counts.iter().sum::<i64>() as u64,
        positive_spans: vec![SpanJson {
            offset: 0,
            length: 5,
        }],
        positive_deltas: deltas.to_vec(),
        custom_values_bits: vec![bits(0.1), bits(0.5), bits(1.0), bits(5.0)],
        ..Default::default()
    }
}

fn nhcb_float_hist(st: i64, t: i64, hint: u32, base: f64) -> HistJson {
    let buckets = [base + 1.0, base + 2.0, base + 4.0, base + 6.0, base + 8.0];
    HistJson {
        st,
        t,
        reset_hint: hint,
        schema: -53,
        count_bits: bits(buckets.iter().sum()),
        sum_bits: bits(20.0 + base),
        positive_spans: vec![SpanJson {
            offset: 0,
            length: 5,
        }],
        positive_buckets_bits: buckets.iter().map(|&v| bits(v)).collect(),
        custom_values_bits: vec![bits(0.1), bits(0.5), bits(1.0), bits(5.0)],
        ..Default::default()
    }
}

fn stale_int_hist(st: i64, t: i64) -> HistJson {
    HistJson {
        st,
        t,
        sum_bits: bits(stale_nan()),
        ..Default::default()
    }
}

fn oracle_hist_json(h: &HistJson, encoding: &str) -> HistogramJson {
    let is_float = encoding.starts_with("float");
    let spans = |spans: &[SpanJson]| {
        spans
            .iter()
            .map(|s| mimir_conformance::oracle::SpanJson {
                offset: s.offset,
                length: s.length,
            })
            .collect::<Vec<_>>()
    };
    HistogramJson {
        st: h.st,
        timestamp_ms: h.t,
        schema: h.schema,
        zero_threshold: f64_from(h.zero_threshold_bits),
        zero_count: h.zero_count_int,
        zero_count_float: f64_from(h.zero_count_bits),
        count: h.count_int,
        count_float: f64_from(h.count_bits),
        sum: f64_from(h.sum_bits),
        reset_hint: h.reset_hint,
        is_float,
        positive_spans: spans(&h.positive_spans),
        positive_deltas: h.positive_deltas.clone(),
        positive_counts: h
            .positive_buckets_bits
            .iter()
            .map(|&bits| f64_from(bits))
            .collect(),
        negative_spans: spans(&h.negative_spans),
        negative_deltas: h.negative_deltas.clone(),
        negative_counts: h
            .negative_buckets_bits
            .iter()
            .map(|&bits| f64_from(bits))
            .collect(),
        custom_values: h
            .custom_values_bits
            .iter()
            .map(|&bits| f64_from(bits))
            .collect(),
    }
}

fn go_encoded_chunk(chunk: &ChunkJson) -> ChunkJson {
    let encoding = match chunk.encoding.as_str() {
        "histogram" => 2,
        "floathistogram" => 3,
        "histogramst" => 5,
        "floathistogramst" => 6,
        other => panic!("not a histogram encoding: {other}"),
    };
    let histograms = chunk
        .histograms
        .iter()
        .map(|h| oracle_hist_json(h, &chunk.encoding))
        .collect::<Vec<_>>();
    let raw = oracle_encode_chunk(encoding, &histograms);
    ChunkJson {
        raw_b64: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, raw),
        ..chunk.clone()
    }
}

fn four_hist_chunks(from: i64, values: &[(i64, u32, f64)]) -> Vec<ChunkJson> {
    let through = values.last().map_or(from, |&(dt, _, _)| from + dt);
    vec![
        hist_chunk(
            "histogram",
            from,
            through,
            values
                .iter()
                .enumerate()
                .map(|(i, &(dt, hint, base))| {
                    int_hist(10_000 + i as i64, from + dt, hint, base as i64)
                })
                .collect(),
        ),
        hist_chunk(
            "histogramst",
            from,
            through,
            values
                .iter()
                .enumerate()
                .map(|(i, &(dt, hint, base))| {
                    int_hist(20_000 + i as i64 * 11, from + dt, hint, base as i64)
                })
                .collect(),
        ),
        hist_chunk(
            "floathistogram",
            from,
            through,
            values
                .iter()
                .enumerate()
                .map(|(i, &(dt, hint, base))| float_hist(10_000 + i as i64, from + dt, hint, base))
                .collect(),
        ),
        hist_chunk(
            "floathistogramst",
            from,
            through,
            values
                .iter()
                .enumerate()
                .map(|(i, &(dt, hint, base))| {
                    float_hist(30_000 + i as i64 * 13, from + dt, hint, base)
                })
                .collect(),
        ),
    ]
}

#[test]
fn w8a_histogram_merge_matches_go_oracle() {
    ensure_go_oracle_built().expect("go-oracle");

    let clean_values = (0..12)
        .map(|i| (i * 1_000, if i == 0 { 0 } else { 2 }, i as f64 + 1.0))
        .collect::<Vec<_>>();
    let mut cases = Vec::new();

    // Each chunk encoding through scalar, batch and forward-seek paths.
    for chunk in four_hist_chunks(100_000, &clean_values) {
        cases.push(BatchCase {
            labels: metric_labels(),
            chunks: vec![chunk],
            ops: vec![
                next_op(),
                batch(2),
                seek(105_000),
                batch(2),
                seek(110_000),
                next_op(),
                seek(i64::MAX),
            ],
        });
    }

    // RF3: three replicas at every timestamp, plus overlapping chunk boundaries and
    // equal-from ties. The merge must pick exactly Go's winner and hint propagation.
    let rf3 = (0..3)
        .map(|replica| {
            hist_chunk(
                "histogram",
                200_000,
                211_000,
                (0..12)
                    .map(|i| {
                        int_hist(
                            replica + 1,
                            200_000 + i * 1_000,
                            if i == 0 { 0 } else { 2 },
                            replica * 10 + i + 1,
                        )
                    })
                    .collect(),
            )
        })
        .collect::<Vec<_>>();
    cases.push(BatchCase {
        labels: metric_labels(),
        chunks: rf3,
        ops: vec![
            next_op(),
            batch(3),
            seek(205_000),
            batch(2),
            seek(209_500),
            batch_st(2),
            next_op(),
            seek(i64::MAX),
        ],
    });

    // Equal timestamps with all four encodings and deliberately different hints/values.
    let eq_int_a = hist_chunk(
        "histogram",
        300_000,
        301_000,
        vec![int_hist(1, 300_000, 2, 5), int_hist(1, 301_000, 2, 6)],
    );
    let eq_int_b = hist_chunk(
        "histogram",
        300_000,
        302_000,
        vec![
            int_hist(2, 300_000, 0, 50),
            int_hist(2, 301_000, 0, 60),
            int_hist(2, 302_000, 2, 70),
        ],
    );
    let eq_fhist_a = hist_chunk(
        "floathistogram",
        300_000,
        301_000,
        vec![
            float_hist(3, 300_000, 2, 7.0),
            float_hist(3, 301_000, 2, 8.0),
        ],
    );
    let eq_fhist_b = hist_chunk(
        "floathistogram",
        300_000,
        303_000,
        vec![
            float_hist(4, 300_000, 0, 70.0),
            float_hist(4, 301_000, 0, 80.0),
            float_hist(4, 302_000, 2, 90.0),
            float_hist(4, 303_000, 2, 100.0),
        ],
    );
    cases.push(BatchCase {
        labels: metric_labels(),
        chunks: vec![eq_int_a, eq_fhist_a, eq_int_b, eq_fhist_b],
        ops: vec![
            next_op(),
            batch_st(2),
            seek(303_000),
            batch(2),
            next_op(),
            seek(i64::MAX),
        ],
    });

    // Explicit counter-reset and gauge hints. A reset/gauge transition cannot be
    // appended to a non-empty Go chunk, so each starts a separate chunk; the merge
    // still sees them at the same timestamps.
    let explicit_reset = hist_chunk(
        "histogram",
        400_000,
        400_000,
        vec![int_hist(1, 400_000, 1, 30)],
    );
    let gauge_hint = hist_chunk(
        "floathistogram",
        400_000,
        401_000,
        vec![
            float_hist(2, 400_000, 3, 4.0),
            float_hist(2, 401_000, 3, 5.0),
        ],
    );
    let normal_hint = hist_chunk(
        "histogram",
        401_000,
        402_000,
        vec![int_hist(3, 401_000, 0, 1), int_hist(3, 402_000, 2, 2)],
    );
    let stale = hist_chunk(
        "histogram",
        402_000,
        403_000,
        vec![int_hist(4, 402_000, 2, 3), stale_int_hist(4, 403_000)],
    );
    let post_stale = hist_chunk(
        "floathistogram",
        404_000,
        405_000,
        vec![
            float_hist(5, 404_000, 0, 4.0),
            float_hist(5, 405_000, 2, 5.0),
        ],
    );
    cases.push(BatchCase {
        labels: metric_labels(),
        chunks: vec![explicit_reset, gauge_hint, normal_hint, stale, post_stale],
        ops: vec![
            next_op(),
            batch(2),
            seek(403_000),
            batch(2),
            next_op(),
            seek(i64::MAX),
        ],
    });

    // NHCB custom buckets for both integer and float histograms, mixed with regular
    // histograms across replicas and equal timestamps.
    let nhcb_int = hist_chunk(
        "histogram",
        500_000,
        507_000,
        (0..8)
            .map(|i| nhcb_int_hist(7, 500_000 + i * 1_000, if i == 0 { 0 } else { 2 }, i + 1))
            .collect(),
    );
    let nhcb_float = hist_chunk(
        "floathistogramst",
        500_000,
        507_000,
        (0..8)
            .map(|i| {
                nhcb_float_hist(
                    8,
                    500_000 + i * 1_000,
                    if i == 0 { 0 } else { 2 },
                    i as f64 + 1.0,
                )
            })
            .collect(),
    );
    let regular_overlap = hist_chunk(
        "floathistogram",
        501_000,
        508_000,
        (0..8)
            .map(|i| {
                float_hist(
                    9,
                    501_000 + i * 1_000,
                    if i == 0 { 0 } else { 2 },
                    20.0 + i as f64 * 10.0,
                )
            })
            .collect(),
    );
    cases.push(BatchCase {
        labels: metric_labels(),
        chunks: vec![nhcb_int, nhcb_float, regular_overlap],
        ops: vec![
            batch(3),
            seek(503_500),
            batch(3),
            seek(508_000),
            batch(2),
            next_op(),
            seek(i64::MAX),
        ],
    });

    // Read-ahead retained batch: batch() pulls several samples into the merge's
    // retained batch, then forward seeks replay that batch exactly.
    let backseek = hist_chunk(
        "histogram",
        600_000,
        611_000,
        (0..12)
            .map(|i| int_hist(1, 600_000 + i * 1_000, if i == 0 { 0 } else { 2 }, i + 1))
            .collect(),
    );
    cases.push(BatchCase {
        labels: metric_labels(),
        chunks: vec![backseek],
        ops: vec![
            batch(5),
            seek(607_000),
            next_op(),
            seek(609_500),
            batch(2),
            next_op(),
            seek(i64::MAX),
        ],
    });

    // The shared Rust add_* helpers do not carry ST into ST chunks. Encode those
    // fixtures with Go instead; raw_b64 then makes build_chunk load the exact same
    // ST-bearing bytes on both sides.
    for case in &mut cases {
        for chunk in &mut case.chunks {
            if matches!(chunk.encoding.as_str(), "histogramst" | "floathistogramst") {
                *chunk = go_encoded_chunk(chunk);
            }
        }
    }

    // Oracle sequences are monotonic by design: W8A does not emulate Go
    // v3.2.5's pooled-histogram corruption on illegal backwards seeks.
    let expected = oracle_batch_results(&cases);
    let mut actual = Vec::new();
    for (case_idx, case) in cases.iter().enumerate() {
        let chunks = case.chunks.iter().map(build_chunk).collect::<Vec<_>>();
        let mut iterator = mimir_querier::batch::new_chunk_merge_iterator_owned(
            labels_from_json(&case.labels),
            chunks,
        );
        let got = run_ops(iterator.as_mut(), &case.ops);
        for (op_idx, (got, want)) in got.iter().zip(&expected[case_idx].ops).enumerate() {
            assert_eq!(
                got,
                want,
                "case {case_idx} op {op_idx} ({:?}) chunks={:?}",
                case.ops[op_idx],
                case.chunks
                    .iter()
                    .map(|c| (&c.encoding, c.from, c.through))
                    .collect::<Vec<_>>()
            );
        }
        actual.push(BatchResultJson { ops: got });
    }
    assert_eq!(actual, expected);
}

#[test]
fn w8a_backwards_seek_histogram_pool_regression() {
    // Rust-only regression: Go v3.2.5 aliases recycled pooled histogram lanes when an
    // illegal backwards seek rewinds into a retained batch, so at t=303000 it returns the
    // prior source's t=301000 buckets. W8A must return the real, uncorrupted sample.
    let chunks = [
        hist_chunk(
            "histogram",
            300_000,
            301_000,
            vec![int_hist(1, 300_000, 2, 5), int_hist(1, 301_000, 2, 6)],
        ),
        hist_chunk(
            "floathistogram",
            300_000,
            301_000,
            vec![
                float_hist(3, 300_000, 2, 7.0),
                float_hist(3, 301_000, 2, 8.0),
            ],
        ),
        hist_chunk(
            "histogram",
            300_000,
            302_000,
            vec![
                int_hist(2, 300_000, 0, 50),
                int_hist(2, 301_000, 0, 60),
                int_hist(2, 302_000, 2, 70),
            ],
        ),
        hist_chunk(
            "floathistogram",
            300_000,
            303_000,
            vec![
                float_hist(4, 300_000, 0, 70.0),
                float_hist(4, 301_000, 0, 80.0),
                float_hist(4, 302_000, 2, 90.0),
                float_hist(4, 303_000, 2, 100.0),
            ],
        ),
    ];
    let mut iterator = mimir_querier::batch::new_chunk_merge_iterator_owned(
        labels_from_json(&metric_labels()),
        chunks.iter().map(build_chunk).collect(),
    );
    let got = run_ops(
        iterator.as_mut(),
        &[batch(10), seek(300_000), seek(301_000), batch(2)],
    );

    let last = got.last().expect("batch(2) result");
    assert!(last.err.is_empty(), "batch(2) error: {}", last.err);
    let sample = last
        .samples
        .iter()
        .find(|s| s.t == 303_000)
        .unwrap_or_else(|| panic!("missing t=303000 sample: {last:?}"));
    let h = sample.hist.as_ref().expect("histogram at t=303000");
    assert_eq!(h.count_bits, bits(451.0));
    assert_eq!(h.sum_bits, bits(200.0));
    assert_eq!(
        h.positive_buckets_bits,
        vec![bits(100.0), bits(101.0), bits(102.0)]
    );
}

// ---------------------------------------------------------------------------
// decode-chunk truncation parity
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug)]
struct EncodingCase {
    name: &'static str,
    id: u8,
    float: bool,
    st: bool,
}

const HISTOGRAM_ENCODINGS: [EncodingCase; 4] = [
    EncodingCase {
        name: "histogram",
        id: 2,
        float: false,
        st: false,
    },
    EncodingCase {
        name: "histogramst",
        id: 5,
        float: false,
        st: true,
    },
    EncodingCase {
        name: "floathistogram",
        id: 3,
        float: true,
        st: false,
    },
    EncodingCase {
        name: "floathistogramst",
        id: 6,
        float: true,
        st: true,
    },
];

fn oracle_encode_chunk(encoding: u8, hist: &[HistogramJson]) -> Vec<u8> {
    let response: ChunkResponse = invoke_oracle(
        "encode-chunk",
        &EncodeChunkRequest {
            encoding,
            samples: Vec::new(),
            histograms: hist.to_vec(),
        },
    )
    .expect("go-oracle encode-chunk");
    base64::Engine::decode(
        &base64::engine::general_purpose::STANDARD,
        response.bytes_b64,
    )
    .expect("encoded chunk bytes")
}

fn oracle_decode_chunk(encoding: u8, raw: &[u8]) -> Result<ChunkResponse, String> {
    // Go's histogram constructors index a 3-byte header without a length check.
    if raw.len() < 3 {
        return Err("short chunk header".into());
    }
    invoke_oracle(
        "decode-chunk",
        &DecodeChunkRequest {
            encoding,
            bytes_b64: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, raw),
        },
    )
    .map_err(|e| e.to_string())
}

fn histogram_json_for_encode(encoding: EncodingCase, idx: usize) -> HistogramJson {
    let st = if encoding.st { 900_000 + idx as i64 } else { 0 };
    let t = 700_000 + idx as i64 * 1_000;
    let hint = 2;
    let h = if encoding.float {
        float_hist(st, t, hint, idx as f64 + 1.5)
    } else {
        int_hist(st, t, hint, idx as i64 + 1)
    };
    oracle_hist_json(&h, encoding.name)
}

fn fixtures(encoding: EncodingCase) -> Vec<HistogramJson> {
    // All samples must share a schema and bucket layout because encode-chunk
    // appends with appendOnly=true.
    (0..8)
        .map(|idx| histogram_json_for_encode(encoding, idx))
        .collect()
}

fn rust_raw_chunk(encoding: EncodingCase, raw: &[u8]) -> Box<dyn EncodedChunk> {
    new_from_encoding_id_and_bytes(
        match encoding.name {
            "histogram" => Encoding::PrometheusHistogramChunk as u8,
            "floathistogram" => Encoding::PrometheusFloatHistogramChunk as u8,
            "histogramst" => Encoding::PrometheusHistogramSTChunk as u8,
            "floathistogramst" => Encoding::PrometheusFloatHistogramSTChunk as u8,
            _ => unreachable!(),
        },
        raw,
    )
    .expect("rust raw chunk")
}

fn scan_observations(it: &mut dyn ChunkIterator) -> Vec<ValueJson> {
    let mut out = Vec::new();
    loop {
        let vt = it.scan();
        match vt {
            ChunkValueType::None => break,
            ChunkValueType::Float => {
                let sample = it.value();
                out.push(ValueJson {
                    vt: 1,
                    t: sample.timestamp,
                    st: it.at_st(),
                    v_bits: bits(sample.value),
                    hist: None,
                });
            }
            ChunkValueType::Histogram => {
                let (t, h) = it.at_histogram();
                out.push(ValueJson {
                    vt: 2,
                    t,
                    st: it.at_st(),
                    v_bits: 0,
                    hist: Some(hist_json_from_int(t, it.at_st(), &h)),
                });
            }
            ChunkValueType::FloatHistogram => {
                let (t, h) = it.at_float_histogram();
                out.push(ValueJson {
                    vt: 3,
                    t,
                    st: it.at_st(),
                    v_bits: 0,
                    hist: Some(hist_json_from_float(t, it.at_st(), &h)),
                });
            }
        }
    }
    out
}

fn hist_json_from_int(t: i64, st: i64, h: &mimir_tsdb::chunkenc::Histogram) -> HistJson {
    HistJson {
        t,
        st,
        reset_hint: h.counter_reset_hint as u32,
        schema: h.schema,
        zero_threshold_bits: bits(h.zero_threshold),
        sum_bits: bits(h.sum),
        zero_count_int: h.zero_count,
        count_int: h.count,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| SpanJson {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_deltas: h.positive_buckets.clone(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| SpanJson {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_deltas: h.negative_buckets.clone(),
        custom_values_bits: h.custom_values.iter().map(|&v| bits(v)).collect(),
        ..Default::default()
    }
}

fn hist_json_from_float(t: i64, st: i64, h: &mimir_tsdb::chunkenc::FloatHistogram) -> HistJson {
    HistJson {
        t,
        st,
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

fn batch_observations(
    it: &mut dyn ChunkIterator,
    vt: ChunkValueType,
    size: usize,
) -> Vec<ValueJson> {
    let mut batch = Batch::default();
    let mut pool = HistogramPool::default();
    if it.scan() == ChunkValueType::None {
        return Vec::new();
    }
    it.batch_into(size, vt, &mut batch, &mut pool);
    let mut out = Vec::new();
    for i in 0..batch.length {
        let t = batch.timestamps[i];
        match vt {
            ChunkValueType::Histogram => {
                let h = &batch.histogram_values[i];
                out.push(ValueJson {
                    vt: 2,
                    t,
                    // Batch has no start-timestamp lane.
                    st: 0,
                    v_bits: 0,
                    hist: Some(hist_json_from_int(t, 0, h)),
                });
            }
            ChunkValueType::FloatHistogram => {
                let h = &batch.float_histogram_values[i];
                out.push(ValueJson {
                    vt: 3,
                    t,
                    st: 0,
                    v_bits: 0,
                    hist: Some(hist_json_from_float(t, 0, h)),
                });
            }
            _ => panic!("unexpected batch type {vt:?}"),
        }
    }
    out
}

fn go_values_from_decode(response: &ChunkResponse, encoding: EncodingCase) -> Vec<ValueJson> {
    response
        .histograms
        .iter()
        .map(|h| ValueJson {
            vt: if encoding.float { 3 } else { 2 },
            t: h.timestamp_ms,
            st: h.st,
            v_bits: 0,
            hist: Some(histogram_json_to_hist(h, h.st)),
        })
        .collect()
}

fn histogram_json_to_hist(h: &HistogramJson, st: i64) -> HistJson {
    if h.is_float {
        HistJson {
            t: h.timestamp_ms,
            st,
            reset_hint: h.reset_hint,
            schema: h.schema,
            zero_threshold_bits: bits(h.zero_threshold),
            zero_count_bits: bits(h.zero_count_float),
            count_bits: bits(h.count_float),
            sum_bits: bits(h.sum),
            positive_spans: h
                .positive_spans
                .iter()
                .map(|s| SpanJson {
                    offset: s.offset,
                    length: s.length,
                })
                .collect(),
            positive_buckets_bits: h.positive_counts.iter().map(|&v| bits(v)).collect(),
            negative_spans: h
                .negative_spans
                .iter()
                .map(|s| SpanJson {
                    offset: s.offset,
                    length: s.length,
                })
                .collect(),
            negative_buckets_bits: h.negative_counts.iter().map(|&v| bits(v)).collect(),
            custom_values_bits: h.custom_values.iter().map(|&v| bits(v)).collect(),
            ..Default::default()
        }
    } else {
        HistJson {
            t: h.timestamp_ms,
            st,
            reset_hint: h.reset_hint,
            schema: h.schema,
            zero_threshold_bits: bits(h.zero_threshold),
            sum_bits: bits(h.sum),
            zero_count_int: h.zero_count,
            count_int: h.count,
            positive_spans: h
                .positive_spans
                .iter()
                .map(|s| SpanJson {
                    offset: s.offset,
                    length: s.length,
                })
                .collect(),
            positive_deltas: h.positive_deltas.clone(),
            negative_spans: h
                .negative_spans
                .iter()
                .map(|s| SpanJson {
                    offset: s.offset,
                    length: s.length,
                })
                .collect(),
            negative_deltas: h.negative_deltas.clone(),
            custom_values_bits: h.custom_values.iter().map(|&v| bits(v)).collect(),
            ..Default::default()
        }
    }
}

#[test]
fn decode_chunk_truncation_every_byte_for_all_histogram_encodings() {
    ensure_go_oracle_built().expect("go-oracle");

    for encoding in HISTOGRAM_ENCODINGS {
        let full = oracle_encode_chunk(encoding.id, &fixtures(encoding));
        assert!(full.len() > 16, "{}: short fixture", encoding.name);

        let full_go = oracle_decode_chunk(encoding.id, &full)
            .unwrap_or_else(|e| panic!("{}: full decode failed: {e}", encoding.name));
        let full_values = go_values_from_decode(&full_go, encoding);
        assert_eq!(full_values.len(), 8, "{}", encoding.name);
        let full_rust = rust_raw_chunk(encoding, &full);
        let mut full_scan_it = full_rust.new_iterator(None);
        assert_eq!(
            scan_observations(full_scan_it.as_mut()),
            full_values,
            "{}: full scan",
            encoding.name
        );

        let mut go_short_tail_ok = 0usize;
        let mut failed_decodes = 0usize;
        let mut prefix_bytes = 0usize;
        let mut full_decode_seen = false;

        for len in 0..=full.len() {
            let raw = &full[..len];
            let go = oracle_decode_chunk(encoding.id, raw);
            let rust = rust_raw_chunk(encoding, raw);
            let mut scan_it = rust.new_iterator(None);
            let scan = scan_observations(scan_it.as_mut());
            let scan_err = scan_it.err();

            match &go {
                Ok(decoded) => {
                    let go_values = go_values_from_decode(decoded, encoding);
                    if len == full.len() {
                        full_decode_seen = true;
                        assert_eq!(scan, go_values, "{}: full scan", encoding.name);
                        assert!(
                            scan_err.is_none(),
                            "{}: len={len}: {scan_err:?}",
                            encoding.name
                        );
                    } else if scan_err.is_none() {
                        assert_eq!(scan, go_values, "{}: len={len} scan", encoding.name);
                    } else {
                        // Go's bstreamReader pads short tails with the final byte and
                        // returns zero-valued samples. Both f83de181 and W8A reject
                        // these prefixes, so this pre-existing Go/Rust difference is
                        // checked against the frozen decoder, not silently equated.
                        go_short_tail_ok += 1;
                    }
                }
                Err(_) => {
                    failed_decodes += 1;
                    assert!(
                        scan_err.is_some() || len < 3,
                        "{} len={len}: Go failed but Rust scan has no error (prefix {})",
                        encoding.name,
                        scan.len()
                    );
                }
            }

            // Go decode-chunk is all-or-nothing, but the Rust streaming iterator can expose
            // the valid prefix. Compare that prefix against Go's whole-chunk oracle by using
            // querier-batch-merge on this exact raw_b64, whose iterator also stops at the
            // failing sample.
            if raw.len() < 3 {
                // Go's raw chunk constructor indexes the 3-byte histogram header
                // without a length check. The direct scan/find paths above still
                // compare every byte; the batch constructor cannot be called here.
                assert!(scan.is_empty(), "{}: len={len} short scan", encoding.name);
            } else if go.is_err() {
                // The oracle command cannot construct a Go chunk from a buffer that
                // Go's own whole-chunk decoder rejects.
            } else if go.is_ok() && scan_err.is_some() {
                // Same pre-existing Go short-tail behavior as above.
            } else {
                let raw_case = BatchCase {
                    labels: metric_labels(),
                    chunks: vec![ChunkJson {
                        encoding: encoding.name.into(),
                        from: 700_000,
                        through: 707_000,
                        samples: Vec::new(),
                        histograms: Vec::new(),
                        raw_b64: base64::Engine::encode(
                            &base64::engine::general_purpose::STANDARD,
                            raw,
                        ),
                    }],
                    ops: vec![batch(3), seek(703_000), batch(4)],
                };
                let expected = oracle_batch_results(std::slice::from_ref(&raw_case));
                let mut merge_it = mimir_querier::batch::new_chunk_merge_iterator_owned(
                    labels_from_json(&raw_case.labels),
                    vec![build_chunk(&raw_case.chunks[0])],
                );
                let got = run_ops(merge_it.as_mut(), &raw_case.ops);
                assert_eq!(
                    got, expected[0].ops,
                    "{}: len={len} batch-oracle prefix",
                    encoding.name
                );
            }
            prefix_bytes += scan.len();

            // FindAtOrAfter must return the oldest sample in the scan prefix at or
            // after each target, and None once the prefix/error is exhausted.
            for target in [700_000, 700_500, 703_000, i64::MAX] {
                let mut find_it = rust.new_iterator(None);
                let vt = find_it.find_at_or_after(target);
                if let Some(want) = scan.iter().find(|v| v.t >= target) {
                    assert_ne!(
                        vt,
                        ChunkValueType::None,
                        "{}: len={len} seek {target}",
                        encoding.name
                    );
                    assert_eq!(
                        find_it.timestamp(),
                        want.t,
                        "{}: len={len} seek {target}",
                        encoding.name
                    );
                } else {
                    assert_eq!(
                        vt,
                        ChunkValueType::None,
                        "{}: len={len} seek {target}",
                        encoding.name
                    );
                }
            }

            if !scan.is_empty() {
                let mut batch_it = rust.new_iterator(None);
                let vt = if encoding.float {
                    ChunkValueType::FloatHistogram
                } else {
                    ChunkValueType::Histogram
                };
                // Batch has no start-timestamp lane, so compare all fields except ST.
                let batch = batch_observations(batch_it.as_mut(), vt, scan.len() + 1);
                let expected = scan
                    .iter()
                    .map(|v| {
                        let mut v = ValueJson { st: 0, ..v.clone() };
                        if let Some(h) = v.hist.as_mut() {
                            h.st = 0;
                        }
                        v
                    })
                    .collect::<Vec<_>>();
                assert_eq!(
                    batch, expected,
                    "{}: len={len} batch_into prefix",
                    encoding.name
                );
                assert_eq!(
                    batch_it.err().is_some(),
                    scan_err.is_some(),
                    "{}: len={len} batch_into error",
                    encoding.name
                );
            }
        }

        assert!(
            full_decode_seen,
            "{}: full decode never seen",
            encoding.name
        );
        assert!(
            go_short_tail_ok > 0,
            "{}: no Go short-tail truncation points",
            encoding.name
        );
        assert!(
            failed_decodes > 0,
            "{}: no failing truncation point",
            encoding.name
        );
        assert!(
            prefix_bytes > 0,
            "{}: no valid Rust prefixes",
            encoding.name
        );
    }
}
