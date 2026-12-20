//! W8 varbit/histogram differential against the upstream Go chunk codec.
//!
//! Go references:
//! - vendor/github.com/prometheus/prometheus/tsdb/chunkenc/{varbit,bstream,histogram,float_histogram,histogram_meta}.go

use base64::Engine as _;
use mimir_conformance::oracle::{
    ensure_go_oracle_built, invoke_oracle, ChunkSampleJson, DecodeChunkRequest, EncodeChunkRequest,
    HistogramJson, SpanJson,
};
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::{
    Batch, Encoding as StorageEncoding, HistogramPool, ValueType as ChunkValueType,
};
use mimir_tsdb::chunkenc::{FloatHistogram, Histogram, CUSTOM_BUCKETS_SCHEMA};
use serde::{Deserialize, Serialize};

const B64: base64::engine::general_purpose::GeneralPurpose =
    base64::engine::general_purpose::STANDARD;

#[derive(Clone)]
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Enc {
    Histogram,
    FloatHistogram,
    HistogramSt,
    FloatHistogramSt,
    Xor2,
}

impl Enc {
    const ALL: [Enc; 5] = [
        Enc::Histogram,
        Enc::FloatHistogram,
        Enc::HistogramSt,
        Enc::FloatHistogramSt,
        Enc::Xor2,
    ];

    fn name(self) -> &'static str {
        match self {
            Enc::Histogram => "histogram",
            Enc::FloatHistogram => "floathistogram",
            Enc::HistogramSt => "histogramst",
            Enc::FloatHistogramSt => "floathistogramst",
            Enc::Xor2 => "xor2",
        }
    }

    fn oracle_id(self) -> u8 {
        match self {
            Enc::Histogram => 2,
            Enc::FloatHistogram => 3,
            Enc::Xor2 => 4,
            Enc::HistogramSt => 5,
            Enc::FloatHistogramSt => 6,
        }
    }

    fn storage_id(self) -> u8 {
        match self {
            Enc::Histogram => StorageEncoding::PrometheusHistogramChunk as u8,
            Enc::FloatHistogram => StorageEncoding::PrometheusFloatHistogramChunk as u8,
            Enc::Xor2 => StorageEncoding::PrometheusXor2Chunk as u8,
            Enc::HistogramSt => StorageEncoding::PrometheusHistogramSTChunk as u8,
            Enc::FloatHistogramSt => StorageEncoding::PrometheusFloatHistogramSTChunk as u8,
        }
    }

    fn is_float(self) -> bool {
        matches!(self, Enc::FloatHistogram | Enc::FloatHistogramSt)
    }

    fn has_st(self) -> bool {
        matches!(self, Enc::HistogramSt | Enc::FloatHistogramSt)
    }
}

#[derive(Clone, Debug, PartialEq)]
struct Out {
    t: i64,
    st: i64,
    schema: i32,
    zero_threshold_bits: u64,
    zero_count_bits: u64,
    count_bits: u64,
    sum_bits: u64,
    reset_hint: u32,
    positive_spans: Vec<(i32, u32)>,
    negative_spans: Vec<(i32, u32)>,
    positive_buckets: Vec<i64>,
    negative_buckets: Vec<i64>,
    positive_counts: Vec<u64>,
    negative_counts: Vec<u64>,
    custom_values: Vec<u64>,
}

fn make_spans(rng: &mut Rng) -> Vec<(i32, u32)> {
    let mut spans = Vec::new();
    let mut offset = if rng.below(2) == 0 { -3 } else { 0 };
    for _ in 0..1 + rng.below(4) {
        let length = 1 + rng.below(3) as u32;
        spans.push((offset, length));
        offset += length as i32 + 1;
    }
    spans
}

fn span_json(spans: &[(i32, u32)]) -> Vec<SpanJson> {
    spans
        .iter()
        .map(|&(offset, length)| SpanJson { offset, length })
        .collect()
}

fn next_ts_dod(rng: &mut Rng, i: usize) -> i64 {
    match i {
        0 => 0,
        1 => 1,
        2 => -1,
        3 => 4,
        4 => -3,
        5 => 32,
        6 => -31,
        7 => (1 << 25) + 1,
        8 => -(1 << 25),
        9 => (1i64 << 55) + 123,
        10 => -(1i64 << 55),
        11 => i64::MAX / 4,
        12 => i64::MIN / 4,
        _ => match rng.below(10) {
            0 => 0,
            1 => 1,
            2 => -1,
            3 => 4,
            4 => -3,
            5 => 32,
            6 => -31,
            7 => rng.next() as i64,
            _ => (rng.below(2_000_000) as i64) - 1_000_000,
        },
    }
}

fn next_count_step(rng: &mut Rng, i: usize) -> i64 {
    match i {
        0 => 0,
        1 => 1,
        2 => -1,
        3 => 4,
        4 => -3,
        5 => 32,
        6 => -31,
        7 => (1 << 25) + 1,
        8 => -(1 << 25),
        9 => (1i64 << 55) + 1,
        10 => -(1i64 << 55),
        11 => i64::MAX / 8,
        12 => i64::MIN / 8,
        _ => match rng.below(9) {
            0 => 0,
            1 => 1,
            2 => -1,
            3 => 4,
            4 => -3,
            5 => 32,
            6 => -31,
            _ => (rng.below(2_000_000) as i64) - 1_000_000,
        },
    }
}

fn choose_schema(rng: &mut Rng, case_idx: usize) -> i32 {
    if case_idx.is_multiple_of(11) {
        CUSTOM_BUCKETS_SCHEMA
    } else {
        match rng.below(13) {
            0 => -4,
            1 => -3,
            2 => -2,
            3 => -1,
            4 => 0,
            5 => 1,
            6 => 2,
            7 => 3,
            8 => 4,
            9 => 5,
            10 => 6,
            11 => 7,
            _ => 8,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn int_hist_json(
    rng: &mut Rng,
    case_idx: usize,
    sample_idx: usize,
    st: i64,
    t: i64,
    schema: i32,
    spans: &[(i32, u32)],
    counts: &mut [i64],
    zero_count: &mut u64,
    prev_t: &mut i64,
    t_delta: &mut i64,
) -> HistogramJson {
    *t_delta = t_delta.wrapping_add(next_ts_dod(rng, sample_idx));
    let t_value = if sample_idx == 0 {
        *prev_t = t;
        t
    } else {
        *prev_t = prev_t.wrapping_add(*t_delta);
        *prev_t
    };
    let custom = schema == CUSTOM_BUCKETS_SCHEMA;
    let gauge = case_idx % 5 == 3;
    let mut positive_deltas = Vec::with_capacity(counts.len());
    let mut previous_bucket = 0i64;
    for (bucket_idx, count) in counts.iter_mut().enumerate() {
        if gauge {
            let step = next_count_step(rng, sample_idx + bucket_idx);
            *count = (*count).wrapping_add(step).max(0);
            positive_deltas.push(count.wrapping_sub(previous_bucket));
        } else {
            let increment = next_count_step(rng, sample_idx + bucket_idx).max(0);
            *count = (*count).wrapping_add(increment);
            positive_deltas.push(count.wrapping_sub(previous_bucket));
        }
        previous_bucket = *count;
    }
    if !gauge {
        *zero_count = zero_count.wrapping_add(next_count_step(rng, sample_idx).max(0) as u64);
    }
    let positive_sum = counts
        .iter()
        .fold(0u64, |acc, &v| acc.wrapping_add(v as u64));
    HistogramJson {
        st,
        timestamp_ms: t_value,
        schema,
        zero_threshold: if custom { 0.0 } else { 0.001 },
        zero_count: if custom { 0 } else { *zero_count },
        zero_count_float: 0.0,
        count: positive_sum.wrapping_add(*zero_count).wrapping_add(7),
        count_float: 0.0,
        sum: if case_idx % 17 == 3 {
            f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS)
        } else {
            rng.next() as f64
        },
        reset_hint: if gauge { 3 } else { 2 },
        is_float: false,
        positive_spans: span_json(spans),
        positive_deltas,
        negative_spans: Vec::new(),
        negative_deltas: Vec::new(),
        positive_counts: Vec::new(),
        negative_counts: Vec::new(),
        custom_values: if custom {
            custom_values_for(counts.len())
        } else {
            Vec::new()
        },
    }
}

fn custom_values_for(buckets: usize) -> Vec<f64> {
    (0..buckets).map(|i| (i as f64 + 1.0) / 10.0).collect()
}

#[allow(clippy::too_many_arguments)]
fn float_hist_json(
    rng: &mut Rng,
    case_idx: usize,
    sample_idx: usize,
    st: i64,
    t: i64,
    schema: i32,
    spans: &[(i32, u32)],
    counts: &mut [f64],
    zero_count: &mut f64,
    prev_t: &mut i64,
    t_delta: &mut i64,
) -> HistogramJson {
    *t_delta = t_delta.wrapping_add(next_ts_dod(rng, sample_idx));
    let t_value = if sample_idx == 0 {
        *prev_t = t;
        t
    } else {
        *prev_t = prev_t.wrapping_add(*t_delta);
        *prev_t
    };
    let custom = schema == CUSTOM_BUCKETS_SCHEMA;
    let gauge = case_idx % 5 == 3;
    let mut positive_counts = Vec::with_capacity(counts.len());
    for (bucket_idx, count) in counts.iter_mut().enumerate() {
        if gauge {
            let step = next_count_step(rng, sample_idx + bucket_idx);
            *count = (*count + step as f64).max(0.0);
        } else {
            let increment = next_count_step(rng, sample_idx + bucket_idx).max(0);
            *count += increment as f64;
        }
        positive_counts.push(*count);
    }
    if !gauge {
        *zero_count += next_count_step(rng, sample_idx).max(0) as f64;
    }
    HistogramJson {
        st,
        timestamp_ms: t_value,
        schema,
        zero_threshold: if custom { 0.0 } else { 0.001 },
        zero_count: 0,
        zero_count_float: if custom { 0.0 } else { *zero_count },
        count: 0,
        count_float: counts.iter().sum::<f64>() + *zero_count + 7.0,
        sum: if case_idx % 17 == 3 {
            f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS)
        } else {
            rng.next() as f64
        },
        reset_hint: if gauge { 3 } else { 2 },
        is_float: true,
        positive_spans: span_json(spans),
        positive_deltas: Vec::new(),
        negative_spans: Vec::new(),
        negative_deltas: Vec::new(),
        positive_counts,
        negative_counts: Vec::new(),
        custom_values: if custom {
            custom_values_for(counts.len())
        } else {
            Vec::new()
        },
    }
}

#[derive(Deserialize)]
struct BatchEncodeOut {
    #[serde(default)]
    chunk_b64: String,
    #[serde(default)]
    err: String,
}

#[derive(Deserialize)]
struct BatchDecodeOut {
    #[serde(default)]
    err: String,
    #[serde(default)]
    samples: Vec<ChunkSampleJson>,
    #[serde(default)]
    histograms: Vec<HistogramJson>,
}

#[derive(Serialize)]
struct PrefixChunkIn {
    encoding: u8,
    chunk_b64: String,
}

const ORACLE_BATCH: usize = 500;
const PREFIX_ORACLE_BATCH: usize = 250;

fn encode_request(chunk: &GenChunk) -> EncodeChunkRequest {
    if chunk.encoding == Enc::Xor2 {
        return EncodeChunkRequest {
            encoding: Enc::Xor2.oracle_id(),
            samples: chunk
                .xor2_samples
                .iter()
                .map(|&(t, v)| ChunkSampleJson {
                    st: t.saturating_sub(101),
                    t,
                    v,
                })
                .collect(),
            histograms: Vec::new(),
        };
    }
    EncodeChunkRequest {
        encoding: chunk.encoding.oracle_id(),
        samples: Vec::new(),
        histograms: chunk.histograms.clone(),
    }
}

fn encode_batch(chunks: &[GenChunk]) -> Vec<Result<Vec<u8>, String>> {
    let requests: Vec<EncodeChunkRequest> = chunks.iter().map(encode_request).collect();
    let responses: Vec<BatchEncodeOut> =
        invoke_oracle("encode-chunks-batch", &requests).expect("encode-chunks-batch");
    assert_eq!(responses.len(), chunks.len());
    responses
        .into_iter()
        .map(|r| {
            if r.err.is_empty() {
                B64.decode(r.chunk_b64).map_err(|err| err.to_string())
            } else {
                Err(r.err)
            }
        })
        .collect()
}

fn out_from_go(h: &HistogramJson) -> Out {
    let positive_buckets = h.positive_deltas.clone();
    let negative_buckets = h.negative_deltas.clone();
    Out {
        t: h.timestamp_ms,
        st: h.st,
        schema: h.schema,
        zero_threshold_bits: h.zero_threshold.to_bits(),
        zero_count_bits: if h.is_float {
            h.zero_count_float.to_bits()
        } else {
            h.zero_count
        },
        count_bits: if h.is_float {
            h.count_float.to_bits()
        } else {
            h.count
        },
        sum_bits: h.sum.to_bits(),
        reset_hint: h.reset_hint,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        positive_buckets: if h.is_float {
            Vec::new()
        } else {
            positive_buckets
        },
        negative_buckets: if h.is_float {
            Vec::new()
        } else {
            negative_buckets
        },
        positive_counts: if h.is_float {
            h.positive_counts.iter().map(|v| v.to_bits()).collect()
        } else {
            Vec::new()
        },
        negative_counts: if h.is_float {
            h.negative_counts.iter().map(|v| v.to_bits()).collect()
        } else {
            Vec::new()
        },
        custom_values: h.custom_values.iter().map(|v| v.to_bits()).collect(),
    }
}

fn out_from_rust_int(t: i64, st: i64, h: &Histogram) -> Out {
    Out {
        t,
        st,
        schema: h.schema,
        zero_threshold_bits: h.zero_threshold.to_bits(),
        zero_count_bits: h.zero_count,
        count_bits: h.count,
        sum_bits: h.sum.to_bits(),
        reset_hint: h.counter_reset_hint as u32,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        positive_counts: Vec::new(),
        negative_counts: Vec::new(),
        custom_values: h.custom_values.iter().map(|v| v.to_bits()).collect(),
    }
}

fn out_from_rust_float(t: i64, st: i64, h: &FloatHistogram) -> Out {
    Out {
        t,
        st,
        schema: h.schema,
        zero_threshold_bits: h.zero_threshold.to_bits(),
        zero_count_bits: h.zero_count.to_bits(),
        count_bits: h.count.to_bits(),
        sum_bits: h.sum.to_bits(),
        reset_hint: h.counter_reset_hint as u32,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| (s.offset, s.length))
            .collect(),
        positive_buckets: Vec::new(),
        negative_buckets: Vec::new(),
        positive_counts: h.positive_buckets.iter().map(|v| v.to_bits()).collect(),
        negative_counts: h.negative_buckets.iter().map(|v| v.to_bits()).collect(),
        custom_values: h.custom_values.iter().map(|v| v.to_bits()).collect(),
    }
}

fn rust_scan(encoding: Enc, raw: &[u8]) -> Result<Vec<Out>, String> {
    let chunk = new_from_encoding_id_and_bytes(encoding.storage_id(), raw)
        .map_err(|err| format!("{err:?}"))?;
    let mut it = chunk.new_iterator(None);
    let mut out = Vec::new();
    loop {
        match it.scan() {
            ChunkValueType::None => break,
            ChunkValueType::Histogram => {
                let (t, h) = it.at_histogram();
                out.push(out_from_rust_int(t, it.at_st(), &h));
            }
            ChunkValueType::FloatHistogram => {
                let (t, h) = it.at_float_histogram();
                out.push(out_from_rust_float(t, it.at_st(), &h));
            }
            ChunkValueType::Float => {
                let sample = it.value();
                out.push(Out {
                    t: sample.timestamp,
                    st: it.at_st(),
                    schema: 0,
                    zero_threshold_bits: 0,
                    zero_count_bits: 0,
                    count_bits: sample.value.to_bits(),
                    sum_bits: 0,
                    reset_hint: 0,
                    positive_spans: Vec::new(),
                    negative_spans: Vec::new(),
                    positive_buckets: Vec::new(),
                    negative_buckets: Vec::new(),
                    positive_counts: Vec::new(),
                    negative_counts: Vec::new(),
                    custom_values: Vec::new(),
                });
            }
        }
    }
    if let Some(err) = it.err() {
        return Err(format!("{err}"));
    }
    Ok(out)
}

fn rust_xor2_scan(raw: &[u8]) -> Result<Vec<Out>, String> {
    let chunk = mimir_tsdb::chunkenc::Xor2Chunk::from_bytes(raw.to_vec());
    let mut it = chunk.iter();
    let mut out = Vec::new();
    while let Some((t, v)) = it.next_sample().map_err(|err| format!("{err}"))? {
        out.push(Out {
            t,
            st: it.at_st(),
            schema: 0,
            zero_threshold_bits: 0,
            zero_count_bits: 0,
            count_bits: v.to_bits(),
            sum_bits: 0,
            reset_hint: 0,
            positive_spans: Vec::new(),
            negative_spans: Vec::new(),
            positive_buckets: Vec::new(),
            negative_buckets: Vec::new(),
            positive_counts: Vec::new(),
            negative_counts: Vec::new(),
            custom_values: Vec::new(),
        });
    }
    Ok(out)
}

fn rust_storage_scan(encoding: Enc, raw: &[u8]) -> Result<Vec<Out>, String> {
    if encoding == Enc::Xor2 {
        return rust_xor2_scan(raw);
    }
    rust_scan(encoding, raw)
}

fn go_values(encoding: Enc, response: &BatchDecodeOut) -> Result<Vec<Out>, String> {
    if !response.err.is_empty() {
        return Err(response.err.clone());
    }
    Ok(match encoding {
        Enc::Xor2 => response
            .samples
            .iter()
            .map(|s| Out {
                t: s.t,
                st: s.st,
                schema: 0,
                zero_threshold_bits: 0,
                zero_count_bits: 0,
                count_bits: s.v.to_bits(),
                sum_bits: 0,
                reset_hint: 0,
                positive_spans: Vec::new(),
                negative_spans: Vec::new(),
                positive_buckets: Vec::new(),
                negative_buckets: Vec::new(),
                positive_counts: Vec::new(),
                negative_counts: Vec::new(),
                custom_values: Vec::new(),
            })
            .collect(),
        _ => response.histograms.iter().map(out_from_go).collect(),
    })
}

fn verify_storage_seek_batch(encoding: Enc, raw: &[u8], expected: &[Out], context: &str) {
    if encoding == Enc::Xor2 {
        return;
    }
    let chunk = new_from_encoding_id_and_bytes(encoding.storage_id(), raw)
        .unwrap_or_else(|err| panic!("{context}: {err:?}"));
    let vt = if encoding.is_float() {
        ChunkValueType::FloatHistogram
    } else {
        ChunkValueType::Histogram
    };
    for target in [
        expected.first().map_or(0, |v| v.t),
        expected.get(expected.len() / 2).map_or(0, |v| v.t),
        expected.last().map_or(0, |v| v.t.saturating_add(1)),
        i64::MAX,
    ] {
        let mut it = chunk.new_iterator(None);
        let got_vt = it.find_at_or_after(target);
        let want = expected.iter().find(|v| v.t >= target);
        match want {
            Some(want) => {
                assert_ne!(got_vt, ChunkValueType::None, "{context} seek {target}");
                assert_eq!(it.timestamp(), want.t, "{context} seek {target}");
            }
            None => assert_eq!(got_vt, ChunkValueType::None, "{context} seek {target}"),
        }
    }

    let mut it = chunk.new_iterator(None);
    let mut batch = Batch::default();
    let mut pool = HistogramPool::default();
    let mut got = Vec::new();
    assert_ne!(it.scan(), ChunkValueType::None, "{context} batch scan");
    while got.len() < expected.len() {
        it.batch_into(
            mimir_storage::chunk::iterator::BATCH_SIZE,
            vt,
            &mut batch,
            &mut pool,
        );
        if batch.length == 0 {
            break;
        }
        for i in 0..batch.length {
            let t = batch.timestamps[i];
            match vt {
                ChunkValueType::Histogram => {
                    got.push(out_from_rust_int(t, 0, &batch.histogram_values[i]));
                }
                ChunkValueType::FloatHistogram => {
                    got.push(out_from_rust_float(t, 0, &batch.float_histogram_values[i]));
                }
                _ => unreachable!(),
            }
        }
        if got.len() < expected.len() {
            assert_ne!(
                it.scan(),
                ChunkValueType::None,
                "{context} batch scan continued"
            );
        }
    }
    let want = expected
        .iter()
        .cloned()
        .map(|mut v| {
            v.st = 0;
            v
        })
        .collect::<Vec<_>>();
    if got != want {
        assert_eq!(got.len(), want.len(), "{context} batch length");
        for (i, (g, w)) in got.iter().zip(want.iter()).enumerate() {
            macro_rules! diff {
                ($($field:ident),* $(,)?) => {$(
                    if g.$field != w.$field {
                        panic!(
                            "{context} batch[{i}] field {}: got={:?} want={:?}",
                            stringify!($field),
                            g.$field,
                            w.$field
                        );
                    }
                )*};
            }
            diff!(
                t,
                st,
                schema,
                zero_threshold_bits,
                zero_count_bits,
                count_bits,
                sum_bits,
                reset_hint,
                positive_spans,
                negative_spans,
                positive_buckets,
                negative_buckets,
                positive_counts,
                negative_counts,
                custom_values,
            );
        }
        panic!("{context} batch differs in an unknown field");
    }
}

#[derive(Clone)]
struct GenChunk {
    encoding: Enc,
    histograms: Vec<HistogramJson>,
    xor2_samples: Vec<(i64, f64)>,
    schema: i32,
}

fn generate_chunk(rng: &mut Rng, encoding: Enc, case_idx: usize, samples: usize) -> GenChunk {
    let schema = choose_schema(rng, case_idx);
    let spans = make_spans(rng);
    let bucket_count = spans.iter().map(|s| s.1 as usize).sum();
    let mut int_counts = vec![0i64; bucket_count];
    let mut float_counts = vec![0f64; bucket_count];
    let mut zero_int = 0u64;
    let mut zero_float = 0f64;
    let st0 = 9_000_000 + case_idx as i64;
    let t0 = 1_700_000_000_000 + case_idx as i64 * 1_000_000;
    let mut histograms = Vec::with_capacity(samples);
    let mut xor2_samples = Vec::with_capacity(samples);
    let mut prev_t = t0;
    let mut t_delta = 0i64;
    for sample_idx in 0..samples {
        let st = if encoding.has_st() {
            st0 + sample_idx as i64 * 7
        } else {
            0
        };
        let t = if sample_idx == 0 {
            t0
        } else {
            prev_t.wrapping_add(t_delta)
        };
        if encoding == Enc::Xor2 {
            let value = if sample_idx % 9 == 4 {
                f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS)
            } else {
                (sample_idx as f64) * 1.25 + (rng.below(1000) as f64) / 16.0
            };
            xor2_samples.push((t, value));
            prev_t = t;
            t_delta = t_delta.wrapping_add(next_ts_dod(rng, sample_idx));
        } else if encoding.is_float() {
            histograms.push(float_hist_json(
                rng,
                case_idx,
                sample_idx,
                st,
                t,
                schema,
                &spans,
                &mut float_counts,
                &mut zero_float,
                &mut prev_t,
                &mut t_delta,
            ));
        } else {
            histograms.push(int_hist_json(
                rng,
                case_idx,
                sample_idx,
                st,
                t,
                schema,
                &spans,
                &mut int_counts,
                &mut zero_int,
                &mut prev_t,
                &mut t_delta,
            ));
        }
    }
    GenChunk {
        encoding,
        histograms,
        xor2_samples,
        schema,
    }
}

fn flush_decode_batch(pending: &mut Vec<(GenChunk, String)>) {
    if pending.is_empty() {
        return;
    }
    let chunks: Vec<GenChunk> = pending.iter().map(|(c, _)| c.clone()).collect();
    let raws = encode_batch(&chunks);
    let mut requests = Vec::with_capacity(pending.len());
    let mut raw_bytes = Vec::with_capacity(pending.len());
    for ((chunk, context), raw) in pending.iter().zip(raws) {
        let raw = raw.unwrap_or_else(|err| panic!("{context} encode: {err}"));
        assert!(raw.len() >= 3, "{context} go decode: short chunk header");
        requests.push(DecodeChunkRequest {
            encoding: chunk.encoding.oracle_id(),
            bytes_b64: B64.encode(&raw),
        });
        raw_bytes.push(raw);
    }
    let responses: Vec<BatchDecodeOut> =
        invoke_oracle("decode-chunks-batch", &requests).expect("decode-chunks-batch");
    assert_eq!(responses.len(), pending.len());
    for (((chunk, context), raw), response) in pending.iter().zip(&raw_bytes).zip(&responses) {
        let go = go_values(chunk.encoding, response)
            .unwrap_or_else(|err| panic!("{context} go decode: {err}"));
        let rust = rust_storage_scan(chunk.encoding, raw)
            .unwrap_or_else(|err| panic!("{context} rust decode: {err}"));
        assert_eq!(rust, go, "{context} values");
        verify_storage_seek_batch(chunk.encoding, raw, &go, context);
    }
    pending.clear();
}

#[test]
fn w8_varbit_go_decode_10k() {
    ensure_go_oracle_built().expect("go-oracle");
    let mut rng = Rng(0x77a8_b17e_5eed_1234);
    let mut per_encoding = [0usize; 5];
    let mut case_idx = 0usize;
    let mut pending: Vec<(GenChunk, String)> = Vec::new();
    for encoding in [
        Enc::Histogram,
        Enc::FloatHistogram,
        Enc::HistogramSt,
        Enc::FloatHistogramSt,
    ] {
        for per in 0..2_500usize {
            let samples = if per < 1_000 {
                1 + per % 3
            } else {
                8 + per % 17
            };
            let chunk = generate_chunk(&mut rng, encoding, case_idx, samples);
            let context = format!(
                "{} case={case_idx} samples={samples} schema={}",
                encoding.name(),
                chunk.schema
            );
            pending.push((chunk, context));
            if pending.len() >= ORACLE_BATCH {
                flush_decode_batch(&mut pending);
            }
            per_encoding[Enc::ALL.iter().position(|e| *e == encoding).unwrap()] += 1;
            case_idx += 1;
        }
    }
    for per in 0..1_000usize {
        let samples = if per < 100 { 1 + per % 3 } else { 8 + per % 17 };
        let chunk = generate_chunk(&mut rng, Enc::Xor2, case_idx, samples);
        let context = format!(
            "{} case={case_idx} samples={samples} schema={}",
            Enc::Xor2.name(),
            chunk.schema
        );
        pending.push((chunk, context));
        if pending.len() >= ORACLE_BATCH {
            flush_decode_batch(&mut pending);
        }
        per_encoding[4] += 1;
        case_idx += 1;
    }
    flush_decode_batch(&mut pending);
    assert_eq!(per_encoding, [2_500, 2_500, 2_500, 2_500, 1_000]);
}

fn rust_prefix_result(encoding: Enc, raw: &[u8]) -> Result<Vec<Out>, String> {
    if raw.len() < 3 {
        return Err("short chunk header".into());
    }
    rust_storage_scan(encoding, raw)
}

#[derive(Default)]
struct TruncationStats {
    both_ok: usize,
    go_err_rust_err: usize,
    go_ok_rust_err: usize,
    cases: usize,
}

fn check_prefix_batch(pending: &mut Vec<(GenChunk, usize)>, stats: &mut TruncationStats) {
    if pending.is_empty() {
        return;
    }
    let chunks: Vec<GenChunk> = pending.iter().map(|(c, _)| c.clone()).collect();
    let raws = encode_batch(&chunks);
    let mut raw_bytes = Vec::with_capacity(raws.len());
    let mut requests = Vec::with_capacity(raws.len());
    for ((chunk, _), raw) in pending.iter().zip(raws) {
        let raw = raw.unwrap_or_else(|err| panic!("{} encode: {err}", chunk.encoding.name()));
        requests.push(PrefixChunkIn {
            encoding: chunk.encoding.oracle_id(),
            chunk_b64: B64.encode(&raw),
        });
        raw_bytes.push(raw);
    }
    let responses: Vec<Vec<BatchDecodeOut>> =
        invoke_oracle("decode-chunk-prefixes-batch", &requests)
            .expect("decode-chunk-prefixes-batch");
    assert_eq!(responses.len(), raw_bytes.len());
    for (((chunk, case_idx), raw), per_len) in pending.iter().zip(&raw_bytes).zip(&responses) {
        let encoding = chunk.encoding;
        assert_eq!(per_len.len(), raw.len() + 1);
        for len in 0..=raw.len() {
            let prefix = &raw[..len];
            let go = if len < 3 {
                Err("short chunk header".to_string())
            } else {
                go_values(encoding, &per_len[len])
            };
            let rust = rust_prefix_result(encoding, prefix);
            let context = format!(
                "{} case={case_idx} len={len}/{}",
                encoding.name(),
                raw.len()
            );
            match (go, rust) {
                (Ok(want), Ok(got)) => {
                    assert_eq!(got, want, "{context} prefix values");
                    stats.both_ok += 1;
                }
                (Err(_), Err(_)) => stats.go_err_rust_err += 1,
                (Ok(_), Err(err)) => {
                    stats.go_ok_rust_err += 1;
                    // This is the documented strict-vs-Go short-tail class.
                    // The Rust prefix must be an UnexpectedEof and the output
                    // already produced must match the frozen bit-serial decoder
                    // asserted in w8_varbit_chunk_tests.
                    assert!(
                        err.contains("unexpected end") || err.contains("UnexpectedEof"),
                        "{context} unexpected Go-Ok/Rust-Err class: {err}"
                    );
                }
                (Err(go_err), Ok(got)) => {
                    panic!(
                        "{context} Go err but Rust ok ({} samples): {go_err}",
                        got.len()
                    );
                }
            }
        }
        stats.cases += 1;
    }
    pending.clear();
}

#[test]
fn w8_varbit_go_truncation_1k() {
    ensure_go_oracle_built().expect("go-oracle");
    let mut rng = Rng(0x1234_9876_abcd_ef01);
    let mut stats = TruncationStats::default();
    let mut pending: Vec<(GenChunk, usize)> = Vec::new();
    for encoding in [
        Enc::Histogram,
        Enc::FloatHistogram,
        Enc::HistogramSt,
        Enc::FloatHistogramSt,
    ] {
        for case_idx in 0..250usize {
            let samples = 1 + case_idx % 3;
            pending.push((
                generate_chunk(&mut rng, encoding, case_idx, samples),
                case_idx,
            ));
            if pending.len() >= PREFIX_ORACLE_BATCH {
                check_prefix_batch(&mut pending, &mut stats);
            }
        }
    }
    check_prefix_batch(&mut pending, &mut stats);
    assert_eq!(stats.cases, 1_000);
    assert!(stats.both_ok > 0, "no Go-Ok/Rust-Ok prefixes");
    assert!(stats.go_err_rust_err > 0, "no Go-Err/Rust-Err prefixes");
    assert!(
        stats.go_ok_rust_err > 0,
        "no short-tail Go-Ok/Rust-Err prefixes"
    );
    eprintln!(
        "truncation classes: both_ok={} go_err_rust_err={} go_ok_rust_err={}",
        stats.both_ok, stats.go_err_rust_err, stats.go_ok_rust_err
    );
}
