//! W8-ChunkCtor Go-oracle conformance: Go slices.SortFunc ordering and the
//! blockStreamingQuerierSeries construction/merge path.

use base64::Engine as _;
use mimir_conformance::oracle::{invoke_oracle, LabelJson};
use mimir_proto::storepb::{AggrChunk, Chunk as StoreChunk};
use mimir_querier::block_streaming::sort_aggr_chunks_by_min_time;
use mimir_storage::chunk::{Encoding, ValueType};
use mimir_storage::series::{Labels, Series, SeriesIterator};
use mimir_tsdb::chunkenc::{self, CounterResetHeader, FloatHistogram, Histogram};
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Serialize, Deserialize)]
struct SortCase {
    min_times: Vec<i64>,
}

#[derive(Debug, Serialize, Deserialize)]
struct SortResult {
    indices: Vec<usize>,
}

#[derive(Debug, Serialize, Deserialize)]
struct SortResponse {
    results: Vec<SortResult>,
}

pub(crate) fn xorshift(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

#[test]
fn w8d_sort_matches_go_slices_sortfunc() {
    let mut seed = 0xC0FF_EE12_3456_789Au64;
    let mut cases = Vec::new();
    let mut expected_identity = Vec::new();
    for case_idx in 0..10_000usize {
        let n = case_idx % 65;
        let mode = (case_idx / 65) % 6;
        let mut min_times = Vec::with_capacity(n);
        match mode {
            0 => {
                for _ in 0..n {
                    min_times.push((xorshift(&mut seed) % 4) as i64);
                }
            }
            1 => {
                for _ in 0..n {
                    min_times.push((xorshift(&mut seed) % (n.max(1) as u64)) as i64);
                }
            }
            2 => min_times.extend(0..n as i64),
            3 => min_times.extend((0..n as i64).rev()),
            4 => {
                for i in 0..n {
                    min_times.push(i64::from(i as i32 - (n as i32 / 2)).abs());
                }
            }
            _ => min_times.resize(n, 7),
        }
        cases.push(SortCase { min_times });
        expected_identity.push(mode == 2);
    }
    for _ in 0..200 {
        let n = 65 + (xorshift(&mut seed) % 448) as usize;
        let mut min_times = Vec::with_capacity(n);
        for _ in 0..n {
            min_times.push((xorshift(&mut seed) % 17) as i64);
        }
        cases.push(SortCase { min_times });
        expected_identity.push(false);
    }
    assert_eq!(cases.len(), 10_200, "cases={}", cases.len());

    // Go oracle in one process; 10k cases are cheap.
    let resp: SortResponse =
        invoke_oracle("w8d-sortfunc-min-time-batch", &json!({ "cases": cases }))
            .expect("w8d sort oracle");
    assert_eq!(resp.results.len(), cases.len());

    for (idx, (case, go)) in cases.iter().zip(&resp.results).enumerate() {
        let mut tagged: Vec<(i64, usize)> = case
            .min_times
            .iter()
            .copied()
            .enumerate()
            .map(|(i, min)| (min, i))
            .collect();
        // Use the exact code path under test by sorting AggrChunks.
        let mut chunks: Vec<AggrChunk> = tagged
            .iter()
            .map(|&(min_time, i)| AggrChunk {
                min_time,
                max_time: min_time,
                raw: StoreChunk {
                    r#type: i as i32,
                    data: Default::default(),
                },
            })
            .collect();
        sort_aggr_chunks_by_min_time(&mut chunks);
        let got: Vec<usize> = chunks.iter().map(|c| c.raw.r#type as usize).collect();
        assert_eq!(got, go.indices, "case={idx} min_times={:?}", case.min_times);
        if expected_identity[idx] {
            let identity: Vec<usize> = (0..case.min_times.len()).collect();
            assert_eq!(
                got, identity,
                "strictly increasing fast path moved elements"
            );
        }
        // Also validate the direct gosort helper on the same input.
        mimir_common::gosort::sort_by(&mut tagged, |a, b| a.0 < b.0);
        let direct: Vec<usize> = tagged.into_iter().map(|(_, i)| i).collect();
        assert_eq!(direct, go.indices, "gosort case={idx}");
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct RawChunkJson {
    pub(crate) min_time: i64,
    pub(crate) max_time: i64,
    pub(crate) raw_type: i32,
    pub(crate) raw_b64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct OpJson {
    pub(crate) op: String,
    #[serde(default)]
    pub(crate) t: i64,
    #[serde(default)]
    pub(crate) count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Default)]
pub(crate) struct HistJson {
    #[serde(default)]
    st: i64,
    t: i64,
    #[serde(default)]
    reset_hint: u32,
    #[serde(default)]
    schema: i32,
    #[serde(default)]
    zero_threshold_bits: u64,
    #[serde(default)]
    zero_count_bits: u64,
    #[serde(default)]
    count_bits: u64,
    #[serde(default)]
    sum_bits: u64,
    #[serde(default)]
    zero_count_int: u64,
    #[serde(default)]
    count_int: u64,
    #[serde(default)]
    positive_spans: Vec<SpanJson>,
    #[serde(default)]
    positive_buckets_bits: Vec<u64>,
    #[serde(default)]
    negative_spans: Vec<SpanJson>,
    #[serde(default)]
    negative_buckets_bits: Vec<u64>,
    #[serde(default)]
    positive_deltas: Vec<i64>,
    #[serde(default)]
    negative_deltas: Vec<i64>,
    #[serde(default)]
    custom_values_bits: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub(crate) struct SpanJson {
    offset: i32,
    length: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub(crate) struct ValueJson {
    vt: i32,
    #[serde(default)]
    t: i64,
    #[serde(default)]
    st: i64,
    #[serde(default)]
    v_bits: u64,
    #[serde(default)]
    hist: Option<HistJson>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
pub(crate) struct OpResultJson {
    vt: i32,
    samples: Vec<ValueJson>,
    #[serde(default)]
    err: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct BlockStreamingCase {
    pub(crate) labels: Vec<LabelJson>,
    pub(crate) chunks: Vec<RawChunkJson>,
    pub(crate) ops: Vec<OpJson>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq)]
pub(crate) struct BlockStreamingResult {
    pub(crate) ops: Vec<OpResultJson>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct BlockStreamingResponse {
    pub(crate) results: Vec<BlockStreamingResult>,
}

pub(crate) fn bits(v: f64) -> u64 {
    v.to_bits()
}

pub(crate) fn prom_hist_to_json(
    t: i64,
    st: i64,
    h: &mimir_proto::compat::PromHistogram,
) -> HistJson {
    HistJson {
        st,
        t,
        reset_hint: h.counter_reset_hint as u32,
        schema: h.schema,
        zero_threshold_bits: bits(h.zero_threshold),
        zero_count_bits: 0,
        count_bits: 0,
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
        positive_buckets_bits: Vec::new(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| SpanJson {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_buckets_bits: Vec::new(),
        positive_deltas: h.positive_buckets.clone(),
        negative_deltas: h.negative_buckets.clone(),
        custom_values_bits: h.custom_values.iter().map(|&v| bits(v)).collect(),
    }
}

pub(crate) fn prom_float_hist_to_json(
    t: i64,
    st: i64,
    h: &mimir_proto::compat::PromFloatHistogram,
) -> HistJson {
    HistJson {
        st,
        t,
        reset_hint: h.counter_reset_hint as u32,
        schema: h.schema,
        zero_threshold_bits: bits(h.zero_threshold),
        zero_count_bits: bits(h.zero_count),
        count_bits: bits(h.count),
        sum_bits: bits(h.sum),
        zero_count_int: 0,
        count_int: 0,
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
        positive_deltas: Vec::new(),
        negative_deltas: Vec::new(),
        custom_values_bits: h.custom_values.iter().map(|&v| bits(v)).collect(),
    }
}

pub(crate) fn observe(iterator: &dyn SeriesIterator, vt: ValueType) -> ValueJson {
    let st = iterator.at_st();
    match vt {
        ValueType::Float => {
            let (t, v) = iterator.at();
            ValueJson {
                vt: 1,
                t,
                st,
                v_bits: v.to_bits(),
                hist: None,
            }
        }
        ValueType::Histogram => {
            let (t, h) = iterator.at_histogram();
            ValueJson {
                vt: 2,
                t,
                st,
                v_bits: 0,
                hist: Some(prom_hist_to_json(t, st, &h)),
            }
        }
        ValueType::FloatHistogram => {
            let (t, h) = iterator.at_float_histogram();
            ValueJson {
                vt: 3,
                t,
                st,
                v_bits: 0,
                hist: Some(prom_float_hist_to_json(t, st, &h)),
            }
        }
        ValueType::None => ValueJson::default(),
    }
}

pub(crate) fn run_ops(iterator: &mut dyn SeriesIterator, ops: &[OpJson]) -> Vec<OpResultJson> {
    ops.iter()
        .map(|op| {
            let mut result = OpResultJson::default();
            match op.op.as_str() {
                "next" => {
                    let vt = iterator.next();
                    result.vt = vt as i32;
                    if vt != ValueType::None {
                        result.samples.push(observe(iterator, vt));
                    }
                }
                "seek" => {
                    let vt = iterator.seek(op.t);
                    result.vt = vt as i32;
                    if vt != ValueType::None {
                        result.samples.push(observe(iterator, vt));
                    }
                }
                "batch" | "batch_st" => {
                    for _ in 0..op.count {
                        let vt = iterator.next();
                        result.vt = vt as i32;
                        if vt == ValueType::None {
                            break;
                        }
                        result.samples.push(observe(iterator, vt));
                    }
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

pub(crate) fn storage_raw_type(encoding: Encoding) -> i32 {
    match encoding {
        Encoding::PrometheusXorChunk => 0,
        Encoding::PrometheusHistogramChunk => 1,
        Encoding::PrometheusFloatHistogramChunk => 2,
        Encoding::PrometheusXor2Chunk => 3,
        Encoding::PrometheusHistogramSTChunk => 4,
        Encoding::PrometheusFloatHistogramSTChunk => 5,
    }
}

pub(crate) fn sample_int_hist(i: i64, schema: i32, stale: bool) -> Histogram {
    if stale {
        return Histogram {
            schema,
            sum: chunkenc::stale_nan(),
            ..Default::default()
        };
    }
    Histogram {
        schema,
        zero_threshold: 0.001,
        zero_count: (i as u64 + 1) * 2,
        count: (i as u64 + 1) * 10,
        sum: (i as f64 + 1.0) * 42.25,
        positive_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 3,
        }],
        positive_buckets: vec![i + 2, 1, 3],
        negative_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 2,
        }],
        negative_buckets: vec![i + 1, 0],
        ..Default::default()
    }
}

pub(crate) fn sample_float_hist(i: i64, schema: i32, stale: bool) -> FloatHistogram {
    if stale {
        return FloatHistogram {
            schema,
            sum: chunkenc::stale_nan(),
            ..Default::default()
        };
    }
    FloatHistogram {
        schema,
        zero_threshold: 0.001,
        zero_count: (i as f64 + 1.0) * 2.5,
        count: (i as f64 + 1.0) * 10.5,
        sum: (i as f64 + 1.0) * 42.125,
        positive_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 3,
        }],
        positive_buckets: vec![(i as f64) + 2.5, 1.25, 3.0],
        negative_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 2,
        }],
        negative_buckets: vec![(i as f64) + 1.0, 0.5],
        ..Default::default()
    }
}

pub(crate) fn build_raw(
    encoding: Encoding,
    samples: &[(i64, i64, f64)],
    hists: &[(i64, i64, Histogram)],
    fhist: &[(i64, i64, FloatHistogram)],
) -> Vec<u8> {
    match encoding {
        Encoding::PrometheusXorChunk => {
            let mut c = chunkenc::XorChunk::new();
            {
                let mut app = c.appender().unwrap();
                for &(_, t, v) in samples {
                    app.append(0, t, v).unwrap();
                }
            }
            c.as_bytes().to_vec()
        }
        Encoding::PrometheusXor2Chunk => {
            let mut c = chunkenc::Xor2Chunk::new();
            {
                let mut app = c.appender().unwrap();
                for &(st, t, v) in samples {
                    app.append(st, t, v).unwrap();
                }
            }
            c.as_bytes().to_vec()
        }
        Encoding::PrometheusHistogramChunk => {
            let mut c = chunkenc::HistogramChunk::new();
            {
                let mut app = c.appender().unwrap();
                for &(_, t, ref h) in hists {
                    app.append_histogram(None, 0, t, h, true).unwrap();
                }
                app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            c.as_bytes().to_vec()
        }
        Encoding::PrometheusHistogramSTChunk => {
            let mut c = chunkenc::HistogramStChunk::new();
            {
                let mut app = c.appender().unwrap();
                for &(st, t, ref h) in hists {
                    app.append_histogram(None, st, t, h, true).unwrap();
                }
                app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            c.as_bytes().to_vec()
        }
        Encoding::PrometheusFloatHistogramChunk => {
            let mut c = chunkenc::FloatHistogramChunk::new();
            {
                let mut app = c.appender().unwrap();
                for &(_, t, ref h) in fhist {
                    app.append_float_histogram(None, 0, t, h, true).unwrap();
                }
                app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            c.as_bytes().to_vec()
        }
        Encoding::PrometheusFloatHistogramSTChunk => {
            let mut c = chunkenc::FloatHistogramStChunk::new();
            {
                let mut app = c.appender().unwrap();
                for &(st, t, ref h) in fhist {
                    app.append_float_histogram(None, st, t, h, true).unwrap();
                }
                app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
            }
            c.as_bytes().to_vec()
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Kind {
    Xor,
    Xor2,
    Histogram,
    HistogramSt,
    FloatHistogram,
    FloatHistogramSt,
}

pub(crate) fn kind_encoding(kind: Kind) -> Encoding {
    match kind {
        Kind::Xor => Encoding::PrometheusXorChunk,
        Kind::Xor2 => Encoding::PrometheusXor2Chunk,
        Kind::Histogram => Encoding::PrometheusHistogramChunk,
        Kind::HistogramSt => Encoding::PrometheusHistogramSTChunk,
        Kind::FloatHistogram => Encoding::PrometheusFloatHistogramChunk,
        Kind::FloatHistogramSt => Encoding::PrometheusFloatHistogramSTChunk,
    }
}

pub(crate) fn make_replica_chunk(
    kind: Kind,
    replica: i64,
    base_t: i64,
    sample_offset: usize,
) -> RawChunkJson {
    let encoding = kind_encoding(kind);
    // All chunks in a series share timestamps but carry replica-specific values,
    // so equal-timestamp conflict resolution exposes the post-sort order.
    let timestamps: Vec<i64> = (0..4).map(|i| base_t + i * 15_000).collect();
    let raw = match kind {
        Kind::Xor => build_raw(
            encoding,
            &timestamps
                .iter()
                .enumerate()
                .map(|(i, &t)| (0, t, replica as f64 * 1000.0 + (sample_offset + i) as f64))
                .collect::<Vec<_>>(),
            &[],
            &[],
        ),
        Kind::Xor2 => build_raw(
            encoding,
            &timestamps
                .iter()
                .enumerate()
                .map(|(i, &t)| {
                    (
                        t - 500,
                        t,
                        replica as f64 * 1000.0 + (sample_offset + i) as f64,
                    )
                })
                .collect::<Vec<_>>(),
            &[],
            &[],
        ),
        Kind::Histogram => build_raw(
            encoding,
            &[],
            &timestamps
                .iter()
                .enumerate()
                .map(|(i, &t)| (0, t, sample_int_hist(replica * 10 + i as i64, 1, false)))
                .collect::<Vec<_>>(),
            &[],
        ),
        Kind::HistogramSt => build_raw(
            encoding,
            &[],
            &timestamps
                .iter()
                .enumerate()
                .map(|(i, &t)| {
                    (
                        t - 500,
                        t,
                        sample_int_hist(replica * 10 + i as i64, 1, false),
                    )
                })
                .collect::<Vec<_>>(),
            &[],
        ),
        Kind::FloatHistogram => build_raw(
            encoding,
            &[],
            &[],
            &timestamps
                .iter()
                .enumerate()
                .map(|(i, &t)| (0, t, sample_float_hist(replica * 10 + i as i64, 1, false)))
                .collect::<Vec<_>>(),
        ),
        Kind::FloatHistogramSt => build_raw(
            encoding,
            &[],
            &[],
            &timestamps
                .iter()
                .enumerate()
                .map(|(i, &t)| {
                    (
                        t - 500,
                        t,
                        sample_float_hist(replica * 10 + i as i64, 1, false),
                    )
                })
                .collect::<Vec<_>>(),
        ),
    };
    RawChunkJson {
        min_time: base_t,
        max_time: *timestamps.last().unwrap(),
        raw_type: storage_raw_type(encoding),
        raw_b64: base64::engine::general_purpose::STANDARD.encode(raw),
    }
}

#[derive(Clone)]
struct FakeReader {
    chunks: Vec<Vec<AggrChunk>>,
}

impl mimir_querier::block_streaming::ChunkStreamReader for FakeReader {
    fn get_chunks(
        &self,
        series_index: u64,
    ) -> Result<Vec<AggrChunk>, mimir_querier::block_streaming::StreamError> {
        Ok(self.chunks[series_index as usize].clone())
    }
}

pub(crate) fn build_aggr_chunks(chunks: &[RawChunkJson]) -> Vec<AggrChunk> {
    chunks
        .iter()
        .map(|chunk| AggrChunk {
            min_time: chunk.min_time,
            max_time: chunk.max_time,
            raw: StoreChunk {
                r#type: chunk.raw_type,
                data: base64::engine::general_purpose::STANDARD
                    .decode(&chunk.raw_b64)
                    .unwrap()
                    .into(),
            },
        })
        .collect()
}

#[test]
fn w8d_block_streaming_iterator_matches_go() {
    let mut seed = 0x1BAD_F00D_DEAD_BEEFu64;
    let kinds = [
        Kind::Xor,
        Kind::Xor2,
        Kind::Histogram,
        Kind::HistogramSt,
        Kind::FloatHistogram,
        Kind::FloatHistogramSt,
    ];
    let mut cases = Vec::new();
    let mut inputs = Vec::new();
    for case_idx in 0..2_000usize {
        let kind = kinds[(xorshift(&mut seed) as usize) % kinds.len()];
        let chunk_count = 13 + (xorshift(&mut seed) as usize) % 28;
        let mut chunks = Vec::with_capacity(chunk_count);
        let base = 1_700_000_000_000i64;
        for i in 0..chunk_count {
            let replica = (i % 3) as i64;
            // Duplicate MinTimes across replicas, plus jitter so pdqsort ties
            // are exercised.
            let min_time = base + ((xorshift(&mut seed) % 5) as i64) * 15_000;
            let mut chunk = make_replica_chunk(kind, replica, min_time, i);
            chunk.max_time = chunk.min_time + 3 * 15_000;
            chunks.push(chunk);
        }
        let labels = vec![LabelJson {
            name: "__name__".into(),
            value: "w8d_metric".into(),
        }];
        let ops = vec![
            OpJson {
                op: "seek".into(),
                t: base - 1,
                count: 0,
            },
            OpJson {
                op: "next".into(),
                t: 0,
                count: 0,
            },
            OpJson {
                op: "batch".into(),
                t: 0,
                count: 7,
            },
            OpJson {
                op: "batch_st".into(),
                t: 0,
                count: 9,
            },
            OpJson {
                op: "seek".into(),
                t: base + 30_000,
                count: 0,
            },
            OpJson {
                op: "seek".into(),
                t: base + 60_000,
                count: 0,
            },
        ];
        let all = build_aggr_chunks(&chunks);
        // Use a fake 1..=3 index-range reader. iterator_inner concatenates the
        // range vectors in range order before sorting.
        let ranges = 1 + case_idx % 3;
        let mut reader_chunks = vec![Vec::new(); ranges];
        for (i, chunk) in all.iter().cloned().enumerate() {
            reader_chunks[i % ranges].push(chunk);
        }
        let oracle_chunks: Vec<RawChunkJson> = reader_chunks
            .iter()
            .flatten()
            .map(|chunk| RawChunkJson {
                min_time: chunk.min_time,
                max_time: chunk.max_time,
                raw_type: chunk.raw.r#type,
                raw_b64: base64::engine::general_purpose::STANDARD.encode(&chunk.raw.data),
            })
            .collect();

        // A fresh iterator per op: this verifies sort/construction parity for
        // scans, seeks and batches without depending on merge-iterator state
        // carried across ops.
        for op in ops {
            inputs.push(BlockStreamingCase {
                labels: labels.clone(),
                chunks: oracle_chunks.clone(),
                ops: vec![op.clone()],
            });
            let reader = FakeReader {
                chunks: reader_chunks.clone(),
            };
            let series = mimir_querier::block_streaming::BlockStreamingQuerierSeries::new(
                labels_from(&labels),
                0,
                ranges - 1,
                std::sync::Arc::new(reader),
            );
            let mut iter = series.iterator();
            let got = run_ops(iter.as_mut(), std::slice::from_ref(&op));
            cases.push(BlockStreamingResult { ops: got });
        }
    }

    // Hand-built regression: 16 equal MinTime chunks from three replicas with
    // conflicting values, where Go's pdqsort permutes ties.
    let mut equal = Vec::new();
    for i in 0..16usize {
        let replica = (i % 3) as i64;
        let mut chunk = make_replica_chunk(Kind::Xor, replica, 1_700_000_000_000, i);
        chunk.max_time = chunk.min_time + 3 * 15_000;
        equal.push(chunk);
    }
    let equal_ops = [
        OpJson {
            op: "seek".into(),
            t: 1_700_000_000_000 - 1,
            count: 0,
        },
        OpJson {
            op: "batch".into(),
            t: 0,
            count: 12,
        },
        OpJson {
            op: "next".into(),
            t: 0,
            count: 0,
        },
        OpJson {
            op: "seek".into(),
            t: 1_700_000_000_000 + 30_000,
            count: 0,
        },
    ];
    for op in equal_ops {
        inputs.push(BlockStreamingCase {
            labels: vec![LabelJson {
                name: "__name__".into(),
                value: "w8d_metric".into(),
            }],
            chunks: equal.clone(),
            ops: vec![op.clone()],
        });
        let reader = FakeReader {
            chunks: vec![build_aggr_chunks(&equal)],
        };
        let series = mimir_querier::block_streaming::BlockStreamingQuerierSeries::new(
            labels_from(&[LabelJson {
                name: "__name__".into(),
                value: "w8d_metric".into(),
            }]),
            0,
            0,
            std::sync::Arc::new(reader),
        );
        let mut iter = series.iterator();
        let got = run_ops(iter.as_mut(), std::slice::from_ref(&op));
        cases.push(BlockStreamingResult { ops: got });
    }

    let resp: BlockStreamingResponse =
        invoke_oracle("w8d-block-streaming-iterator", &json!({ "cases": inputs }))
            .expect("w8d block-streaming oracle");
    assert_eq!(resp.results.len(), cases.len());
    for (idx, (got, want)) in cases.iter().zip(&resp.results).enumerate() {
        if got != want {
            assert_eq!(got.ops.len(), want.ops.len(), "case={idx} op count");
            for (op_idx, (g, w)) in got.ops.iter().zip(&want.ops).enumerate() {
                if g != w {
                    assert_eq!(g.vt, w.vt, "case={idx} op={op_idx} vt");
                    assert_eq!(
                        g.samples.len(),
                        w.samples.len(),
                        "case={idx} op={op_idx} sample count"
                    );
                    for (sample_idx, (gs, ws)) in g.samples.iter().zip(&w.samples).enumerate() {
                        assert_eq!(gs, ws, "case={idx} op={op_idx} sample={sample_idx}");
                    }
                    assert_eq!(g.err, w.err, "case={idx} op={op_idx} err");
                }
            }
            panic!("case={idx} mismatch not localized");
        }
    }
}

pub(crate) fn labels_from(labels: &[LabelJson]) -> Labels {
    let mut sorted = labels.to_vec();
    sorted.sort_by(|a, b| a.name.cmp(&b.name));
    Labels::from_sorted_slice(
        &sorted
            .iter()
            .map(|l| (l.name.as_str(), l.value.as_str()))
            .collect::<Vec<_>>(),
    )
}
