//! Batch merge + chain sample iterator cases.

use super::*;
use mimir_conformance::oracle::ensure_go_oracle_built;
use mimir_querier::batch::{new_chunk_merge_iterator_owned, ChunkSlice};
use mimir_querier::blocks_store_queryable::ChainedSeries;
use mimir_storage::series::{new_err_iterator, Series};
use mimir_tsdb::chunkenc::stale_nan;

#[test]
fn w42_querier_batch_merge_matches_go_oracle() {
    ensure_go_oracle_built().expect("go-oracle");
    let clean = chunk(
        "xor",
        0,
        3_000,
        vec![sample(0, 0.5), sample(1_000, 1.5), sample(2_000, 2.5)],
    );
    let xor2 = ChunkJson {
        encoding: "xor2".into(),
        from: 1_000,
        through: 4_000,
        samples: vec![
            st_sample(11, 1_000, 10.5),
            st_sample(12, 3_000, 3.5),
            st_sample(13, 4_000, 4.5),
        ],
        histograms: Vec::new(),
        raw_b64: String::new(),
    };
    let overlapping = chunk(
        "xor",
        500,
        4_000,
        vec![sample(500, 7.5), sample(1_000, 99.0), sample(4_000, 8.5)],
    );
    let equal_from = chunk(
        "xor",
        1_000,
        3_000,
        vec![
            sample(1_000, 1.25),
            sample(2_000, 2.25),
            sample(3_000, 3.25),
        ],
    );
    let int_hist = hist_chunk(
        "histogram",
        10_000,
        12_000,
        vec![
            HistJson {
                t: 10_000,
                reset_hint: 0,
                schema: 0,
                count_int: 1,
                sum_bits: bits(1.0),
                positive_spans: vec![SpanJson {
                    offset: 0,
                    length: 1,
                }],
                positive_deltas: vec![1],
                ..Default::default()
            },
            HistJson {
                t: 11_000,
                reset_hint: 0,
                schema: 0,
                count_int: 2,
                sum_bits: bits(3.0),
                positive_spans: vec![SpanJson {
                    offset: 0,
                    length: 1,
                }],
                positive_deltas: vec![2],
                ..Default::default()
            },
        ],
    );
    let float_hist = hist_chunk(
        "floathistogram",
        20_000,
        21_000,
        vec![hist(20_000, 0, 1.0, 1.0), hist(21_000, 0, 2.0, 3.0)],
    );
    let corrupt_first = ChunkJson {
        encoding: "xor".into(),
        from: 30_000,
        through: 31_000,
        samples: Vec::new(),
        histograms: Vec::new(),
        raw_b64: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [0, 1]),
    };
    // Three declared samples, but the last byte is cut so decoding fails exactly on
    // the third sample. Go's batch read-ahead hits that failure while prefetching the next
    // batch, before the caller has consumed the second sample.
    let fails_on_third = ChunkJson {
        encoding: "xor".into(),
        from: 50_000,
        through: 52_000,
        samples: Vec::new(),
        histograms: Vec::new(),
        raw_b64: {
            let full = chunk(
                "xor",
                50_000,
                52_000,
                vec![
                    sample(50_000, 0.5),
                    sample(51_000, 1.5),
                    sample(52_000, 2.5),
                ],
            );
            let mut bytes = build_chunk(&full).data.marshal().expect("marshal");
            bytes.truncate(bytes.len() - 1);
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &bytes)
        },
    };
    let after_failure = chunk(
        "xor",
        53_000,
        54_000,
        vec![sample(53_000, 5.5), sample(54_000, 6.5)],
    );
    let read_ahead_failure_a = chunk(
        "xor",
        1_000,
        8_000,
        (1..=8).map(|i| sample(i * 1_000, i as f64)).collect(),
    );
    let read_ahead_failure_b = ChunkJson {
        encoding: "xor".into(),
        from: 9_000,
        through: 9_500,
        samples: Vec::new(),
        histograms: Vec::new(),
        raw_b64: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [0, 1]),
    };
    let read_ahead_failure_c = chunk("xor", 10_000, 10_000, vec![sample(10_000, 10.5)]);
    let fails_on_seventh = {
        let full = chunk(
            "xor",
            1_000,
            7_000,
            (1..=7)
                .map(|i| sample(i * 1_000, i as f64 + (i as f64) * 0.137_913_579))
                .collect(),
        );
        let full_bytes = build_chunk(&full).data.marshal().expect("marshal");
        let mut chosen = None;
        for len in (2..full_bytes.len()).rev() {
            let candidate = ChunkJson {
                encoding: "xor".into(),
                from: 1_000,
                through: 7_000,
                samples: Vec::new(),
                histograms: Vec::new(),
                raw_b64: base64::Engine::encode(
                    &base64::engine::general_purpose::STANDARD,
                    &full_bytes[..len],
                ),
            };
            let mut probe = build_chunk(&candidate).data.new_iterator(None);
            let mut decoded = 0;
            while probe.scan() == ValueType::Float {
                decoded += 1;
            }
            if decoded == 6 && probe.err().is_some() {
                chosen = Some(candidate);
                break;
            }
        }
        chosen.expect("truncate 7-sample xor chunk to fail on 7th sample")
    };
    {
        let mut probe = build_chunk(&fails_on_seventh).data.new_iterator(None);
        let mut decoded = 0;
        while probe.scan() == ValueType::Float {
            decoded += 1;
        }
        assert_eq!(decoded, 6);
        assert!(probe.err().is_some());
    }
    let truncated = ChunkJson {
        encoding: "xor".into(),
        from: 40_000,
        through: 45_000,
        samples: Vec::new(),
        histograms: Vec::new(),
        raw_b64: {
            let full = chunk(
                "xor",
                40_000,
                45_000,
                (0..20)
                    .map(|i| sample(40_000 + i * 250, i as f64 * 1.25))
                    .collect(),
            );
            let mut bytes = build_chunk(&full).data.marshal().expect("marshal");
            bytes.truncate(bytes.len() - 3);
            base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &bytes)
        },
    };
    let utf8_labels = vec![
        LabelJson {
            name: "__name__".into(),
            value: "métric \"quoted\"\nline".into(),
        },
        LabelJson {
            name: "weird.label/name".into(),
            value: "välue\n\"x\"".into(),
        },
    ];
    let cases = vec![
        BatchCase {
            labels: metric_labels(),
            chunks: vec![clean.clone()],
            ops: vec![op("next"), op("next"), batch(4), seek(1_000), batch_st(3)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![clean.clone(), xor2.clone()],
            ops: vec![batch_st(8), seek(1_000), batch_st(4)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![clean.clone(), overlapping.clone()],
            ops: vec![batch(10), seek(500), batch(2), op("next")],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![clean.clone(), equal_from.clone()],
            ops: vec![batch(10), seek(1_000), batch(3)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![int_hist.clone()],
            ops: vec![op("next"), batch(2), seek(10_500), op("next")],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![float_hist.clone()],
            ops: vec![op("next"), batch(2), seek(20_500), op("next")],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![corrupt_first.clone()],
            ops: vec![op("next"), seek(30_500)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![truncated.clone()],
            ops: vec![batch(20), op("next"), seek(i64::MAX)],
        },
        BatchCase {
            labels: utf8_labels.clone(),
            chunks: vec![corrupt_first.clone()],
            ops: vec![op("next"), op("next")],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![clean.clone(), xor2.clone(), overlapping.clone()],
            ops: vec![op("next"), batch_st(4), op("next"), seek(2_000), batch(4)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![fails_on_third.clone(), after_failure.clone()],
            ops: vec![op("next"), seek(53_000)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![fails_on_third.clone(), after_failure.clone()],
            ops: vec![op("next"), op("next"), seek(53_000)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![fails_on_third.clone(), after_failure.clone()],
            ops: vec![op("next"), op("next"), op("next"), seek(53_000)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![fails_on_third.clone(), after_failure.clone()],
            ops: vec![op("next"), op("next"), op("next"), op("next"), seek(53_000)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![fails_on_third.clone()],
            ops: vec![op("next"), op("next"), seek(i64::MAX)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![fails_on_third, overlapping.clone()],
            ops: vec![op("next"), op("next"), seek(i64::MAX)],
        },
        // Repro 1: the read-ahead shortcut keeps B's error latent until the next seek.
        BatchCase {
            labels: metric_labels(),
            chunks: vec![
                read_ahead_failure_a,
                read_ahead_failure_b,
                read_ahead_failure_c,
            ],
            ops: vec![
                op("next"),
                op("next"),
                op("next"),
                seek(6_000),
                seek(10_000),
            ],
        },
        // Repro 2: seek into the read-ahead batch before promoting the latent error.
        BatchCase {
            labels: metric_labels(),
            chunks: vec![fails_on_seventh.clone()],
            ops: vec![op("next"), op("next"), op("next"), seek(5_000)],
        },
        // Repro 3: the seek lands on the last read-ahead sample, so Go's size=1 batch
        // shortcut misses. FindAtOrAfter then resets the failed chunk iterator because its
        // AtT (7_000 from the partially decoded 7th sample) is past the target.
        BatchCase {
            labels: metric_labels(),
            chunks: vec![fails_on_seventh.clone()],
            ops: vec![op("next"), op("next"), op("next"), seek(5_500)],
        },
        // Repro 4: seek(6_000) distinguishes Go's live AtT (7_000 > 6_000, resets) from
        // tracking only the last fully decoded sample (6_000 > 6_000 is false).
        BatchCase {
            labels: metric_labels(),
            chunks: vec![fails_on_seventh],
            ops: vec![op("next"), op("next"), op("next"), seek(6_000)],
        },
    ];
    let expected = oracle_batch_results(&cases);
    let mut actual = Vec::new();
    for (case_idx, case) in cases.iter().enumerate() {
        let chunks = case.chunks.iter().map(build_chunk).collect::<Vec<_>>();
        let mut iterator = new_chunk_merge_iterator_owned(labels_from_json(&case.labels), chunks);
        let got = run_ops(iterator.as_mut(), &case.ops);
        for (op_idx, (g, e)) in got.iter().zip(&expected[case_idx].ops).enumerate() {
            assert_eq!(
                g,
                e,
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

fn concrete_child(samples: Vec<SampleJson>) -> ChainChild {
    ChainChild {
        kind: "concrete".into(),
        labels: metric_labels(),
        samples,
        histograms: Vec::new(),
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
    let mut samples = Vec::new();
    let histograms = Vec::new();
    for sample in &child.samples {
        samples.push(mimir_storage::series::SamplePair::new(
            sample.t,
            f64_from(sample.v_bits),
        ));
    }
    assert!(
        child.histograms.is_empty(),
        "use chunk children for histograms"
    );
    Arc::new(ConcreteSeries::new(
        labels_from_json(&child.labels),
        samples,
        histograms,
    ))
}

#[test]
fn w42_chain_sample_iterator_matches_go_oracle() {
    ensure_go_oracle_built().expect("go-oracle");
    let tie = vec![
        concrete_child(vec![sample(1, 1.0), sample(2, 2.0), sample(3, 3.0)]),
        concrete_child(vec![sample(2, 20.0), sample(3, 30.0), sample(4, 4.0)]),
    ];
    let min_t = vec![
        concrete_child(vec![sample(i64::MIN, -1.0), sample(0, 0.0)]),
        concrete_child(vec![sample(i64::MIN, -2.0), sample(1, 1.0)]),
    ];
    let nans = vec![
        concrete_child(vec![
            sample(1, f64::from_bits(0x7ff0000000000002)),
            sample(2, -0.0),
            sample(3, f64::NAN),
        ]),
        concrete_child(vec![sample(2, 9.0), sample(4, f64::INFINITY)]),
    ];
    let multi_err = vec![err_child("first"), err_child("second"), err_child("third")];
    let chunks = vec![
        chunk_child(chunk(
            "xor2",
            0,
            2_000,
            vec![
                st_sample(10, 0, 1.0),
                st_sample(11, 1_000, 2.0),
                st_sample(12, 2_000, 3.0),
            ],
        )),
        chunk_child(chunk(
            "xor",
            1_000,
            3_000,
            vec![sample(1_000, 20.0), sample(3_000, 4.0)],
        )),
    ];
    let mut eight = Vec::new();
    for i in 0..8 {
        eight.push(concrete_child(vec![
            sample(i, i as f64),
            sample(10 + i, 10.0 + i as f64),
        ]));
    }
    let cases = vec![
        ChainCase {
            children: tie,
            ops: vec![
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                seek(2),
                op("next"),
                seek(i64::MAX),
            ],
        },
        ChainCase {
            children: min_t,
            ops: vec![batch(4), op("next")],
        },
        ChainCase {
            children: nans,
            ops: vec![batch_st(5), op("next")],
        },
        ChainCase {
            children: multi_err,
            ops: vec![op("next"), op("next")],
        },
        ChainCase {
            children: chunks,
            ops: vec![batch_st(6), seek(1_000), batch(3)],
        },
        ChainCase {
            children: eight,
            ops: vec![batch(20), op("next")],
        },
    ];
    let expected = oracle_chain_results(&cases);
    let mut actual = Vec::new();
    for (case_idx, case) in cases.iter().enumerate() {
        let mut sources: Vec<Arc<dyn Series>> = Vec::new();
        for child in &case.children {
            sources.push(match child.kind.as_str() {
                "concrete" => concrete_rust(child),
                "chunk" => {
                    let chunk = build_chunk(child.chunk.as_ref().expect("chunk"));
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
                other => panic!("child kind {other}"),
            });
        }
        let chained = ChainedSeries::new(Labels::empty(), sources);
        let mut iterator = chained.iterator();
        let got = run_ops(iterator.as_mut(), &case.ops);
        for (op_idx, (g, e)) in got.iter().zip(&expected[case_idx].ops).enumerate() {
            assert_eq!(
                g, e,
                "chain case {case_idx} op {op_idx} ({:?})",
                case.ops[op_idx]
            );
        }
        actual.push(BatchResultJson { ops: got });
    }
    assert_eq!(actual, expected);
}

fn w6fb_xor(samples: &[(i64, f64)]) -> ChunkJson {
    chunk(
        "xor",
        samples[0].0,
        samples[samples.len() - 1].0,
        samples.iter().map(|&(t, v)| sample(t, v)).collect(),
    )
}

fn w6fb_raw(samples: &[(i64, f64)], cut: usize) -> ChunkJson {
    let mut raw = mimir_tsdb::chunkenc::XorChunk::new();
    {
        let mut app = raw.appender().expect("xor appender");
        for &(t, v) in samples {
            app.append(0, t, v).expect("append");
        }
    }
    let bytes = raw.as_bytes();
    ChunkJson {
        encoding: "xor".into(),
        from: samples[0].0,
        through: samples[samples.len() - 1].0,
        samples: Vec::new(),
        histograms: Vec::new(),
        raw_b64: base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            &bytes[..bytes.len() - cut],
        ),
    }
}

struct W6fbRng(u64);

impl W6fbRng {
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

fn w6fb_generated_cases() -> Vec<BatchCase> {
    let mut rng = W6fbRng(0x5eed_6fb0);
    let mut cases = Vec::new();
    for _ in 0..48 {
        let chunk_count = 2 + rng.below(3);
        let mut chunks = Vec::new();
        let mut all_ts = Vec::new();
        for chunk_idx in 0..chunk_count {
            let count = 1 + rng.below(40);
            let mut t = if chunk_idx == 0 {
                0
            } else {
                rng.below(20) as i64 * 1_000 - 8_000
            };
            let mut samples = Vec::with_capacity(count);
            for i in 0..count {
                if i > 0 {
                    t += 500 + rng.below(1_500) as i64;
                }
                let value = (rng.below(2_000) as i64 - 1_000) as f64;
                samples.push((t, value));
                all_ts.push(t);
            }
            // Replica duplicates: reuse another chunk's timestamps with new values.
            if chunk_idx > 0 && rng.below(5) == 0 {
                let source: &ChunkJson = &chunks[rng.below(chunks.len())];
                let mut copied = Vec::new();
                for s in &source.samples {
                    let value = (rng.below(2_000) as i64 - 1_000) as f64;
                    copied.push((s.t, value));
                    all_ts.push(s.t);
                }
                if !copied.is_empty() {
                    chunks.push(w6fb_xor(&copied));
                    continue;
                }
            }
            chunks.push(w6fb_xor(&samples));
        }
        if rng.below(5) == 0 {
            let idx = rng.below(chunks.len());
            let source = chunks[idx].clone();
            let samples: Vec<(i64, f64)> = source
                .samples
                .iter()
                .map(|s| (s.t, f64_from(s.v_bits)))
                .collect();
            if samples.len() >= 2 {
                let full = w6fb_xor(&samples);
                let raw = build_chunk(&full).data.marshal().expect("marshal");
                let cut = 1 + rng.below(raw.len() - 1);
                chunks[idx] = ChunkJson {
                    encoding: "xor".into(),
                    from: source.from,
                    through: source.through,
                    samples: Vec::new(),
                    histograms: Vec::new(),
                    raw_b64: base64::Engine::encode(
                        &base64::engine::general_purpose::STANDARD,
                        &raw[..raw.len() - cut],
                    ),
                };
            }
        }
        all_ts.sort_unstable();
        all_ts.dedup();
        let op_count = 1 + rng.below(20);
        let mut ops = Vec::with_capacity(op_count);
        for _ in 0..op_count {
            match rng.below(4) {
                0 => ops.push(op("next")),
                1 => {
                    let t = match rng.below(7) {
                        0 => all_ts[rng.below(all_ts.len())],
                        1 => all_ts[rng.below(all_ts.len())] + 1,
                        2 => all_ts[rng.below(all_ts.len())] - 1,
                        3 => i64::MIN,
                        4 => i64::MAX,
                        _ => all_ts[rng.below(all_ts.len())],
                    };
                    ops.push(seek(t));
                }
                2 => {
                    let count = [1, 2, 3, 5, 7, 12, 13, 64][rng.below(8)];
                    ops.push(batch(count));
                }
                _ => {
                    let count = [1, 3, 12][rng.below(3)];
                    ops.push(batch_st(count));
                }
            }
        }
        cases.push(BatchCase {
            labels: metric_labels(),
            chunks,
            ops,
        });
    }
    cases
}

#[test]
fn w6fb_float_merge_matches_go_oracle() {
    ensure_go_oracle_built().expect("go-oracle");

    let replica_samples: Vec<(i64, f64)> = (0..40)
        .map(|i| (i * 1_000, i as f64 * 1.25 + 0.5))
        .collect();
    let replicas = vec![
        w6fb_xor(&replica_samples),
        w6fb_xor(&replica_samples),
        w6fb_xor(&replica_samples),
    ];

    let mut tie_a = Vec::new();
    let mut tie_b = Vec::new();
    let tie_values = [
        (1.0, 2.0),
        (f64::NAN, 1.0),
        (1.0, f64::NAN),
        (stale_nan(), 1.0),
        (0.0, -0.0),
        (-0.0, 0.0),
        (f64::INFINITY, f64::INFINITY),
    ];
    for (i, &(a, b)) in tie_values.iter().enumerate() {
        tie_a.push((i as i64 * 1_000, a));
        tie_b.push((i as i64 * 1_000, b));
    }
    for i in tie_values.len()..40 {
        tie_a.push((i as i64 * 1_000, i as f64));
        tie_b.push((i as i64 * 1_000, i as f64 + 0.5));
    }

    let back_to_back = vec![
        w6fb_xor(&(0..10).map(|i| (i * 1_000, i as f64)).collect::<Vec<_>>()),
        w6fb_xor(
            &(0..10)
                .map(|i| (10_000 + i * 1_000, i as f64 + 10.0))
                .collect::<Vec<_>>(),
        ),
        w6fb_xor(
            &(0..10)
                .map(|i| (20_000 + i * 1_000, i as f64 + 20.0))
                .collect::<Vec<_>>(),
        ),
        w6fb_xor(
            &(0..21)
                .map(|i| (5_000 + i * 1_000, i as f64 * 0.5))
                .collect::<Vec<_>>(),
        ),
    ];

    let equal_from = vec![
        w6fb_xor(
            &(0..5)
                .map(|i| (1_000 + i * 1_000, i as f64))
                .collect::<Vec<_>>(),
        ),
        w6fb_xor(
            &(0..8)
                .map(|i| (1_000 + i * 1_000, i as f64 + 10.0))
                .collect::<Vec<_>>(),
        ),
        w6fb_xor(
            &(0..3)
                .map(|i| (1_000 + i * 1_000, i as f64 + 20.0))
                .collect::<Vec<_>>(),
        ),
    ];

    let truncated_samples: Vec<(i64, f64)> = (0..20)
        .map(|i| (40_000 + i * 250, i as f64 * 1.25))
        .collect();
    let truncated = w6fb_raw(&truncated_samples, 3);
    let after_cut = {
        let mut probe = build_chunk(&truncated).data.new_iterator(None);
        let mut last_valid = truncated_samples[0].0;
        while probe.scan() == ValueType::Float {
            last_valid = probe.timestamp();
        }
        assert!(probe.err().is_some());
        assert!(last_valid < truncated_samples[19].0);
        last_valid + 250
    };
    let clean_overlap = w6fb_xor(
        &(0..10)
            .map(|i| (40_500 + i * 150, i as f64 - 2.0))
            .collect::<Vec<_>>(),
    );
    let corrupt_first = ChunkJson {
        encoding: "xor".into(),
        from: 30_000,
        through: 31_000,
        samples: Vec::new(),
        histograms: Vec::new(),
        raw_b64: base64::Engine::encode(&base64::engine::general_purpose::STANDARD, [0, 1]),
    };
    let corrupt_clean = w6fb_xor(&[(30_000, 1.0), (30_500, 2.0), (31_000, 3.0)]);

    let cursor_chunks = vec![
        w6fb_xor(&(0..12).map(|i| (i * 100, i as f64)).collect::<Vec<_>>()),
        w6fb_xor(
            &(0..12)
                .map(|i| (i * 100 + 10, i as f64 + 20.0))
                .collect::<Vec<_>>(),
        ),
        w6fb_xor(
            &(0..12)
                .map(|i| (i * 100 + 20, i as f64 + 40.0))
                .collect::<Vec<_>>(),
        ),
    ];

    let t_max = vec![
        w6fb_xor(&[
            (i64::MAX - 2_000, 1.0),
            (i64::MAX - 1_000, 2.0),
            (i64::MAX, 3.0),
        ]),
        w6fb_xor(&[(i64::MAX - 2_500, 4.0), (i64::MAX - 1_500, 5.0)]),
    ];

    let mut cases = vec![
        BatchCase {
            labels: metric_labels(),
            chunks: replicas.clone(),
            ops: vec![batch(200)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: replicas,
            ops: vec![
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                seek(12_500),
                seek(13_000),
                seek(12_999),
                batch(5),
                seek(i64::MAX),
            ],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![w6fb_xor(&tie_a), w6fb_xor(&tie_b)],
            ops: vec![batch(50)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![w6fb_xor(&tie_a), w6fb_xor(&tie_b)],
            ops: (0..45).map(|_| op("next")).collect(),
        },
        BatchCase {
            labels: metric_labels(),
            chunks: back_to_back,
            ops: vec![batch(100), seek(15_000), batch(4)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: equal_from,
            ops: vec![
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                seek(2_500),
                batch_st(10),
            ],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![truncated, clean_overlap],
            ops: vec![batch(40), seek(after_cut), op("next")],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: vec![corrupt_first, corrupt_clean],
            ops: vec![op("next"), seek(30_500)],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: cursor_chunks,
            ops: vec![
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                op("next"),
                seek(500),
                batch(4),
            ],
        },
        BatchCase {
            labels: metric_labels(),
            chunks: t_max,
            ops: vec![batch(10), seek(i64::MAX)],
        },
    ];
    cases.extend(w6fb_generated_cases());

    let expected = oracle_batch_results(&cases);
    let mut actual = Vec::new();
    for (case_idx, case) in cases.iter().enumerate() {
        let chunks = case.chunks.iter().map(build_chunk).collect::<Vec<_>>();
        let mut iterator = new_chunk_merge_iterator_owned(labels_from_json(&case.labels), chunks);
        let got = run_ops(iterator.as_mut(), &case.ops);
        for (op_idx, (g, e)) in got.iter().zip(&expected[case_idx].ops).enumerate() {
            assert_eq!(
                g,
                e,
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
