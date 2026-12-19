//! W42 conformance helpers: JSON contracts and Rust drivers for the Go oracle.
//!
//! Upstream Go references:
//! - pkg/querier/batch/{batch,merge,non_overlapping}.go
//! - vendor/github.com/prometheus/prometheus/storage/merge.go
//! - pkg/streamingpromql/operators/selectors/{instant,range}_vector_selector.go
//! - pkg/streamingpromql/operators/functions/{function_over_range_vector,rate_increase,range_vectors}.go

use std::sync::Arc;

use mimir_conformance::oracle::{invoke_oracle, LabelJson};
use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_querier::batch::ChunkSlice;
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair, ValueType};
use mimir_storage::series::{ConcreteSeries, SeriesIterator};
use mimir_streamingpromql::operators::functions::{
    range_vectors, rate_increase, FunctionOverRangeVector,
};
use mimir_streamingpromql::operators::selectors::{
    InstantVectorSelector, MemorySeries, MemoryStorage, RangeVectorSelector, Selector, Storage,
    StorageSample, StorageSeries,
};
use mimir_streamingpromql::types::{
    Annotations, InstantVectorOperator, Matcher, Operator, QueryTimeRange, SeriesOperator,
};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::MatchType;
use serde::{Deserialize, Serialize};
use serde_json::json;

pub(crate) mod batch_chain;
pub(crate) mod selectors;
pub(crate) mod w8a_hist_oracle;
pub(crate) mod w8b_mqe_hist;
pub(crate) mod w8c_chain_hist;

pub(crate) const SOURCE_COUNT: usize = 26;

pub(crate) fn bits(value: f64) -> u64 {
    value.to_bits()
}

pub(crate) fn f64_from(bits: u64) -> f64 {
    f64::from_bits(bits)
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct SpanJson {
    pub(crate) offset: i32,
    pub(crate) length: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, Default)]
pub(crate) struct HistJson {
    #[serde(default)]
    pub(crate) st: i64,
    #[serde(default)]
    pub(crate) t: i64,
    #[serde(default)]
    pub(crate) reset_hint: u32,
    #[serde(default)]
    pub(crate) schema: i32,
    #[serde(default)]
    pub(crate) zero_threshold_bits: u64,
    #[serde(default)]
    pub(crate) zero_count_bits: u64,
    #[serde(default)]
    pub(crate) count_bits: u64,
    #[serde(default)]
    pub(crate) sum_bits: u64,
    #[serde(default)]
    pub(crate) zero_count_int: u64,
    #[serde(default)]
    pub(crate) count_int: u64,
    #[serde(default)]
    pub(crate) positive_spans: Vec<SpanJson>,
    #[serde(default)]
    pub(crate) positive_buckets_bits: Vec<u64>,
    #[serde(default)]
    pub(crate) negative_spans: Vec<SpanJson>,
    #[serde(default)]
    pub(crate) negative_buckets_bits: Vec<u64>,
    #[serde(default)]
    pub(crate) positive_deltas: Vec<i64>,
    #[serde(default)]
    pub(crate) negative_deltas: Vec<i64>,
    #[serde(default)]
    pub(crate) custom_values_bits: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct SampleJson {
    #[serde(default)]
    pub(crate) st: i64,
    pub(crate) t: i64,
    pub(crate) v_bits: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct ChunkJson {
    pub(crate) encoding: String,
    pub(crate) from: i64,
    pub(crate) through: i64,
    #[serde(default)]
    pub(crate) samples: Vec<SampleJson>,
    #[serde(default)]
    pub(crate) histograms: Vec<HistJson>,
    #[serde(default)]
    pub(crate) raw_b64: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct OpJson {
    pub(crate) op: String,
    #[serde(default)]
    pub(crate) t: i64,
    #[serde(default)]
    pub(crate) count: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct ValueJson {
    pub(crate) vt: i32,
    #[serde(default)]
    pub(crate) t: i64,
    #[serde(default)]
    pub(crate) st: i64,
    #[serde(default)]
    pub(crate) v_bits: u64,
    #[serde(default)]
    pub(crate) hist: Option<HistJson>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct OpResultJson {
    pub(crate) vt: i32,
    pub(crate) samples: Vec<ValueJson>,
    #[serde(default)]
    pub(crate) err: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct BatchResultJson {
    pub(crate) ops: Vec<OpResultJson>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct BatchCase {
    #[serde(default)]
    pub(crate) labels: Vec<LabelJson>,
    pub(crate) chunks: Vec<ChunkJson>,
    pub(crate) ops: Vec<OpJson>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct ChainChild {
    pub(crate) kind: String,
    #[serde(default)]
    pub(crate) labels: Vec<LabelJson>,
    #[serde(default)]
    pub(crate) samples: Vec<SampleJson>,
    #[serde(default)]
    pub(crate) histograms: Vec<HistJson>,
    #[serde(default)]
    pub(crate) err: String,
    #[serde(default)]
    pub(crate) chunk: Option<ChunkJson>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct ChainCase {
    pub(crate) children: Vec<ChainChild>,
    pub(crate) ops: Vec<OpJson>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct SeriesJson {
    pub(crate) labels: Vec<LabelJson>,
    #[serde(default)]
    pub(crate) samples: Vec<SampleJson>,
    #[serde(default)]
    pub(crate) histograms: Vec<HistJson>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct InstantCase {
    pub(crate) name: String,
    pub(crate) series: Vec<SeriesJson>,
    pub(crate) start_t: i64,
    pub(crate) end_t: i64,
    pub(crate) interval: i64,
    #[serde(default)]
    pub(crate) instant: bool,
    #[serde(default)]
    pub(crate) lookback: i64,
    #[serde(default)]
    pub(crate) offset: i64,
    #[serde(default)]
    pub(crate) timestamp: Option<i64>,
    #[serde(default)]
    pub(crate) return_sample_timestamps: bool,
    #[serde(default)]
    pub(crate) return_sample_timestamps_preserve_histograms: bool,
    #[serde(default)]
    pub(crate) smoothed: bool,
    #[serde(default)]
    pub(crate) memory_limit: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct SeriesDataJson {
    pub(crate) floats: Vec<ValueJson>,
    pub(crate) histograms: Vec<ValueJson>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct InstantResult {
    pub(crate) series: Vec<SeriesDataJson>,
    #[serde(default)]
    pub(crate) err: String,
    pub(crate) peak: u64,
    pub(crate) current: u64,
    pub(crate) by_source: Vec<u64>,
    #[serde(default)]
    pub(crate) warnings: Vec<String>,
    #[serde(default)]
    pub(crate) infos: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct RangeCase {
    pub(crate) name: String,
    pub(crate) series: Vec<SeriesJson>,
    pub(crate) start_t: i64,
    pub(crate) end_t: i64,
    pub(crate) interval: i64,
    #[serde(default)]
    pub(crate) instant: bool,
    pub(crate) range: i64,
    #[serde(default)]
    pub(crate) lookback: i64,
    #[serde(default)]
    pub(crate) offset: i64,
    #[serde(default)]
    pub(crate) timestamp: Option<i64>,
    pub(crate) func: String,
    #[serde(default)]
    pub(crate) smoothed: bool,
    #[serde(default)]
    pub(crate) anchored: bool,
    #[serde(default)]
    pub(crate) counter_aware: bool,
    #[serde(default)]
    pub(crate) bisect: bool,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct LimitRun {
    pub(crate) limit: u64,
    pub(crate) ok: bool,
    #[serde(default)]
    pub(crate) err: String,
    #[serde(default)]
    pub(crate) rejected: f64,
    pub(crate) peak: u64,
    pub(crate) current: u64,
    pub(crate) by_source: Vec<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub(crate) struct RangeResult {
    pub(crate) series: Vec<SeriesDataJson>,
    #[serde(default)]
    pub(crate) err: String,
    #[serde(default)]
    pub(crate) rejected: f64,
    pub(crate) peak: u64,
    pub(crate) current: u64,
    pub(crate) by_source: Vec<u64>,
    #[serde(default)]
    pub(crate) warnings: Vec<String>,
    #[serde(default)]
    pub(crate) infos: Vec<String>,
    #[serde(default)]
    pub(crate) limits: Vec<LimitRun>,
}

pub(crate) fn labels_from_json(input: &[LabelJson]) -> Labels {
    Labels::from_pairs(input.iter().map(|l| (l.name.as_str(), l.value.as_str())))
}

fn spans(spans: &[SpanJson]) -> Vec<HistogramSpan> {
    spans
        .iter()
        .map(|s| HistogramSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect()
}

pub(crate) fn float_histogram(h: &HistJson) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: reset_hint(h.reset_hint),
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

fn reset_hint(hint: u32) -> CounterResetHint {
    match hint {
        0 => CounterResetHint::UnknownCounterReset,
        1 => CounterResetHint::CounterReset,
        2 => CounterResetHint::NotCounterReset,
        3 => CounterResetHint::GaugeType,
        _ => CounterResetHint::UnknownCounterReset,
    }
}

fn int_histogram(h: &HistJson) -> mimir_tsdb::chunkenc::Histogram {
    mimir_tsdb::chunkenc::Histogram {
        counter_reset_hint: reset_hint(h.reset_hint),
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

fn encoding(name: &str) -> Encoding {
    match name {
        "xor" => Encoding::PrometheusXorChunk,
        "xor2" => Encoding::PrometheusXor2Chunk,
        "histogram" => Encoding::PrometheusHistogramChunk,
        "floathistogram" => Encoding::PrometheusFloatHistogramChunk,
        "histogramst" => Encoding::PrometheusHistogramSTChunk,
        "floathistogramst" => Encoding::PrometheusFloatHistogramSTChunk,
        other => panic!("unknown encoding {other}"),
    }
}

pub(crate) fn build_chunk(chunk: &ChunkJson) -> ChunkSlice {
    if !chunk.raw_b64.is_empty() {
        use base64::Engine as _;
        let raw = base64::engine::general_purpose::STANDARD
            .decode(&chunk.raw_b64)
            .expect("raw chunk");
        let data = new_from_encoding_id_and_bytes(encoding(&chunk.encoding) as u8, &raw)
            .expect("raw chunk decodes");
        return ChunkSlice::new(chunk.from, chunk.through, data);
    }
    if chunk.encoding == "xor2" {
        let mut raw = mimir_tsdb::chunkenc::Xor2Chunk::new();
        {
            let mut app = raw.appender().expect("xor2 appender");
            for s in &chunk.samples {
                app.append(s.st, s.t, f64_from(s.v_bits))
                    .expect("xor2 append");
            }
        }
        let data =
            new_from_encoding_id_and_bytes(Encoding::PrometheusXor2Chunk as u8, raw.as_bytes())
                .expect("xor2 bytes");
        return ChunkSlice::new(chunk.from, chunk.through, data);
    }

    let mut data = new_for_encoding(encoding(&chunk.encoding)).expect("chunk encoding");
    for sample in &chunk.samples {
        data.add(SamplePair {
            timestamp: sample.t,
            value: f64_from(sample.v_bits),
        })
        .expect("add sample");
    }
    for h in &chunk.histograms {
        if chunk.encoding == "histogram" || chunk.encoding == "histogramst" {
            data.add_histogram(h.t, &int_histogram(h))
                .expect("add histogram");
        } else {
            data.add_float_histogram(h.t, &float_histogram(h))
                .expect("add float histogram");
        }
    }
    ChunkSlice::new(chunk.from, chunk.through, data)
}

pub(crate) fn observe(iterator: &dyn SeriesIterator, vt: ValueType) -> ValueJson {
    let st = iterator.at_st();
    match vt {
        ValueType::None => ValueJson {
            vt: 0,
            t: 0,
            st,
            v_bits: 0,
            hist: None,
        },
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
                hist: Some(HistJson {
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
                }),
            }
        }
        ValueType::FloatHistogram => {
            let (t, h) = iterator.at_float_histogram();
            ValueJson {
                vt: 3,
                t,
                st,
                v_bits: 0,
                hist: Some(HistJson {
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
                }),
            }
        }
    }
}

pub(crate) fn run_ops(iterator: &mut dyn SeriesIterator, ops: &[OpJson]) -> Vec<OpResultJson> {
    ops.iter()
        .map(|op| {
            let mut result = OpResultJson {
                vt: 0,
                samples: Vec::new(),
                err: String::new(),
            };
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
                                // The batch API leaves the iterator positioned on a non-float
                                // sample. Observe it, then replay the rest with Next().
                                result.samples.push(observe(iterator, vt));
                                remaining -= 1;
                                while remaining > 0 {
                                    let vt = iterator.next();
                                    last_vt = vt;
                                    if vt == ValueType::None {
                                        break;
                                    }
                                    result.samples.push(observe(iterator, vt));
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

pub(crate) fn oracle_batch_results(cases: &[BatchCase]) -> Vec<BatchResultJson> {
    #[derive(Deserialize)]
    struct Response {
        results: Vec<BatchResultJson>,
    }
    let resp: Response = invoke_oracle("querier-batch-merge", &json!({ "cases": cases }))
        .expect("go-oracle querier-batch-merge");
    resp.results
}

pub(crate) fn oracle_chain_results(cases: &[ChainCase]) -> Vec<BatchResultJson> {
    #[derive(Deserialize)]
    struct Response {
        results: Vec<BatchResultJson>,
    }
    let resp: Response = invoke_oracle("chain-sample-iterator", &json!({ "cases": cases }))
        .expect("go-oracle chain-sample-iterator");
    resp.results
}

pub(crate) fn memory_series(series: &SeriesJson) -> Arc<MemorySeries> {
    let mut samples = Vec::new();
    for sample in &series.samples {
        samples.push(StorageSample::Float(
            mimir_streamingpromql::types::FPoint::new(sample.t, f64_from(sample.v_bits)),
        ));
    }
    for h in &series.histograms {
        samples.push(StorageSample::Histogram(
            mimir_streamingpromql::types::HPoint::new(h.t, Some(Arc::new(float_histogram(h)))),
        ));
    }
    Arc::new(MemorySeries {
        labels: labels_from_json(&series.labels),
        samples,
    })
}

pub(crate) fn storage_for(series: &[SeriesJson]) -> Arc<MemoryStorage> {
    Arc::new(MemoryStorage::new(
        series
            .iter()
            .map(|s| memory_series(s) as Arc<dyn StorageSeries>)
            .collect(),
    ))
}

fn time_range(start: i64, end: i64, interval: i64, instant: bool) -> QueryTimeRange {
    if instant {
        QueryTimeRange::new_instant(start)
    } else {
        QueryTimeRange::new_range(start, end, interval)
    }
}

pub(crate) fn tracker_snapshot(tracker: &MemoryConsumptionTracker) -> (u64, u64, Vec<u64>) {
    let by_source = MemoryConsumptionSource::ALL
        .iter()
        .map(|&source| tracker.current_estimated_memory_consumption_bytes_by_source(source))
        .collect();
    (
        tracker.peak_estimated_memory_consumption_bytes(),
        tracker.current_estimated_memory_consumption_bytes(),
        by_source,
    )
}

pub(crate) fn annotation_strings(annotations: &Annotations) -> (Vec<String>, Vec<String>) {
    let (mut warnings, mut infos) = annotations.as_strings("", 0, 0);
    warnings.sort();
    infos.sort();
    (warnings, infos)
}

pub(crate) fn instant_rust(case: &InstantCase, limit: u64) -> InstantResult {
    instant_rust_with_storage(case, limit, storage_for(&case.series))
}

pub(crate) fn instant_rust_with_storage(
    case: &InstantCase,
    limit: u64,
    storage: Arc<dyn Storage>,
) -> InstantResult {
    let tracker = Arc::new(MemoryConsumptionTracker::new(limit, None));
    let range = time_range(case.start_t, case.end_t, case.interval, case.instant);
    let mut selector = Selector::new(
        storage,
        range,
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
        Arc::clone(&tracker),
    );
    selector.lookback_delta_ms = case.lookback;
    selector.offset_ms = case.offset;
    selector.timestamp = case.timestamp;
    selector.smoothed = case.smoothed;
    let mut op = InstantVectorSelector::new(
        selector,
        Arc::clone(&tracker),
        case.return_sample_timestamps,
        case.return_sample_timestamps_preserve_histograms,
        0,
    );
    let mut result = InstantResult {
        series: Vec::new(),
        err: String::new(),
        peak: 0,
        current: 0,
        by_source: vec![0; SOURCE_COUNT],
        warnings: Vec::new(),
        infos: Vec::new(),
    };
    let run = (|| -> Result<(), String> {
        op.prepare(&Default::default(), Arc::clone(&tracker))
            .map_err(|e| e.to_string())?;
        let metadata = op
            .series_metadata(&Vec::new(), Arc::clone(&tracker))
            .map_err(|e| e.to_string())?;
        for _ in 0..metadata.len() {
            let data = op.next_series().map_err(|e| e.to_string())?;
            result.series.push(series_data_json(data));
        }
        Ok(())
    })();
    if let Err(err) = run {
        result.err = err;
    }
    let (peak, current, by_source) = tracker_snapshot(&tracker);
    result.peak = peak;
    result.current = current;
    result.by_source = by_source;
    if result.err.is_empty() {
        if let Ok((_stats, annotations)) = op.finalize() {
            let (warnings, infos) = annotation_strings(&annotations);
            result.warnings = warnings;
            result.infos = infos;
        }
    }
    op.close();
    result
}

fn series_data_json(data: mimir_streamingpromql::types::InstantVectorSeriesData) -> SeriesDataJson {
    let mut sd = SeriesDataJson {
        floats: Vec::new(),
        histograms: Vec::new(),
    };
    for p in &data.floats {
        sd.floats.push(ValueJson {
            vt: 1,
            t: p.t,
            st: 0,
            v_bits: p.f.to_bits(),
            hist: None,
        });
    }
    for p in &data.histograms {
        let h = p.h.as_ref().expect("histogram");
        sd.histograms.push(ValueJson {
            vt: 3,
            t: p.t,
            st: 0,
            v_bits: 0,
            hist: Some(HistJson {
                t: p.t,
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
            }),
        });
    }
    sd
}

fn range_definition(
    name: &str,
) -> mimir_streamingpromql::operators::functions::FunctionOverRangeVectorDefinition {
    match name {
        "rate" => rate_increase::rate_definition(true),
        "increase" => rate_increase::rate_definition(false),
        "delta" => rate_increase::delta_definition(),
        "count_over_time" => range_vectors::count_over_time_definition(),
        "sum_over_time" => range_vectors::sum_over_time_definition(),
        "avg_over_time" => range_vectors::avg_over_time_definition(),
        "min_over_time" => range_vectors::min_over_time_definition(),
        "max_over_time" => range_vectors::max_over_time_definition(),
        other => panic!("unknown function {other}"),
    }
}

pub(crate) fn range_rust(case: &RangeCase, limit: u64, keep_data: bool) -> RangeResult {
    range_rust_with_storage(case, limit, keep_data, storage_for(&case.series))
}

pub(crate) fn range_rust_with_storage(
    case: &RangeCase,
    limit: u64,
    keep_data: bool,
    storage: Arc<dyn Storage>,
) -> RangeResult {
    let rejections =
        prometheus::Counter::new("w42_oracle_rejections_total", "w42 oracle rejected queries")
            .expect("static counter");
    let tracker = Arc::new(MemoryConsumptionTracker::new(
        limit,
        Some(rejections.clone()),
    ));
    let range = time_range(case.start_t, case.end_t, case.interval, case.instant);
    let mut selector = Selector::new(
        storage,
        range,
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
        Arc::clone(&tracker),
    );
    selector.lookback_delta_ms = case.lookback;
    selector.range_ms = case.range;
    selector.offset_ms = case.offset;
    selector.timestamp = case.timestamp;
    selector.smoothed = case.smoothed;
    selector.anchored = case.anchored;
    selector.counter_aware = case.counter_aware;
    let inner = Box::new(RangeVectorSelector::new(selector, Arc::clone(&tracker), 0));
    let def = range_definition(&case.func);
    let mut op = FunctionOverRangeVector::new(
        inner,
        Vec::new(),
        Arc::clone(&tracker),
        def,
        Default::default(),
        range,
        false,
    );
    let mut result = RangeResult {
        series: Vec::new(),
        err: String::new(),
        rejected: 0.0,
        peak: 0,
        current: 0,
        by_source: vec![0; SOURCE_COUNT],
        warnings: Vec::new(),
        infos: Vec::new(),
        limits: Vec::new(),
    };
    let run = (|| -> Result<(), String> {
        op.prepare(&Default::default(), Arc::clone(&tracker))
            .map_err(|e| e.to_string())?;
        let metadata = op
            .series_metadata(&Vec::new(), Arc::clone(&tracker))
            .map_err(|e| e.to_string())?;
        for _ in 0..metadata.len() {
            let data = op.next_series().map_err(|e| e.to_string())?;
            if keep_data {
                result.series.push(series_data_json(data));
            }
        }
        Ok(())
    })();
    if let Err(err) = run {
        result.err = err;
    }
    let (peak, current, by_source) = tracker_snapshot(&tracker);
    result.peak = peak;
    result.current = current;
    result.by_source = by_source;
    if result.err.is_empty() {
        if let Ok((_stats, annotations)) = op.finalize() {
            let (warnings, infos) = annotation_strings(&annotations);
            result.warnings = warnings;
            result.infos = infos;
        }
    }
    op.close();
    result.rejected = rejections.get();
    result
}

pub(crate) fn oracle_instant(cases: &[InstantCase]) -> Vec<InstantResult> {
    #[derive(Deserialize)]
    struct Response {
        results: Vec<InstantResult>,
    }
    let resp: Response = invoke_oracle("instant-vector-selector", &json!({ "cases": cases }))
        .expect("go-oracle instant-vector-selector");
    resp.results
}

pub(crate) fn oracle_range(cases: &[RangeCase]) -> Vec<RangeResult> {
    #[derive(Deserialize)]
    struct Response {
        results: Vec<RangeResult>,
    }
    let resp: Response = invoke_oracle("range-vector-function", &json!({ "cases": cases }))
        .expect("go-oracle range-vector-function");
    resp.results
}

pub(crate) fn metric_labels() -> Vec<LabelJson> {
    vec![
        LabelJson {
            name: "__name__".into(),
            value: "metric".into(),
        },
        LabelJson {
            name: "instance".into(),
            value: "a".into(),
        },
    ]
}

pub(crate) fn labels(name: &str, instance: &str) -> Vec<LabelJson> {
    vec![
        LabelJson {
            name: "__name__".into(),
            value: name.into(),
        },
        LabelJson {
            name: "instance".into(),
            value: instance.into(),
        },
    ]
}

pub(crate) fn sample(t: i64, value: f64) -> SampleJson {
    SampleJson {
        st: 0,
        t,
        v_bits: bits(value),
    }
}

pub(crate) fn st_sample(st: i64, t: i64, value: f64) -> SampleJson {
    SampleJson {
        st,
        t,
        v_bits: bits(value),
    }
}

pub(crate) fn hist(t: i64, schema: i32, count: f64, sum: f64) -> HistJson {
    HistJson {
        t,
        schema,
        count_bits: bits(count),
        sum_bits: bits(sum),
        positive_spans: vec![SpanJson {
            offset: 0,
            length: 1,
        }],
        positive_buckets_bits: vec![bits(count)],
        ..Default::default()
    }
}

pub(crate) fn chunk(
    encoding: &str,
    from: i64,
    through: i64,
    samples: Vec<SampleJson>,
) -> ChunkJson {
    ChunkJson {
        encoding: encoding.into(),
        from,
        through,
        samples,
        histograms: Vec::new(),
        raw_b64: String::new(),
    }
}

pub(crate) fn hist_chunk(
    encoding: &str,
    from: i64,
    through: i64,
    histograms: Vec<HistJson>,
) -> ChunkJson {
    ChunkJson {
        encoding: encoding.into(),
        from,
        through,
        samples: Vec::new(),
        histograms,
        raw_b64: String::new(),
    }
}

pub(crate) fn op(op: &str) -> OpJson {
    OpJson {
        op: op.into(),
        t: 0,
        count: 0,
    }
}

pub(crate) fn seek(t: i64) -> OpJson {
    OpJson {
        op: "seek".into(),
        t,
        count: 0,
    }
}

pub(crate) fn batch(count: usize) -> OpJson {
    OpJson {
        op: "batch".into(),
        t: 0,
        count,
    }
}

pub(crate) fn batch_st(count: usize) -> OpJson {
    OpJson {
        op: "batch_st".into(),
        t: 0,
        count,
    }
}
