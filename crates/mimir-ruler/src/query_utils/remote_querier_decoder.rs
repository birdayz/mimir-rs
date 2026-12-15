//! Decoders for query-frontend instant query responses.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/remotequerier_decoder.go.

use mimir_proto::cortexpb::{
    self, query_response::Data, FloatHistogram as ProtoFloatHistogram, QueryResponse, ScalarData,
    VectorData, QUERY_RESPONSE_MIME_TYPE,
};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::Labels;
use prost::Message;

use crate::query::RuleSample;

pub const JSON_CONTENT_TYPE: &str = "application/json";

pub trait QueryDecoder: Send + Sync {
    fn content_type(&self) -> &'static str;
    fn decode(&self, body: &[u8]) -> Result<Vec<RuleSample>, String>;
}

fn deserialize_present_raw<'de, D>(
    deserializer: D,
) -> Result<Option<&'de serde_json::value::RawValue>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    <&'de serde_json::value::RawValue as serde::Deserialize>::deserialize(deserializer).map(Some)
}

#[derive(serde::Deserialize)]
struct RawQueryApiResponse<'a> {
    #[serde(default)]
    status: Option<serde_json::Value>,
    #[serde(default)]
    error: Option<serde_json::Value>,
    #[serde(borrow, default, deserialize_with = "deserialize_present_raw")]
    data: Option<&'a serde_json::value::RawValue>,
}

#[derive(serde::Deserialize)]
struct RawQueryApiData<'a> {
    #[serde(rename = "resultType", default)]
    result_type: Option<serde_json::Value>,
    #[serde(borrow, default, deserialize_with = "deserialize_present_raw")]
    result: Option<&'a serde_json::value::RawValue>,
}

#[derive(serde::Deserialize)]
struct RawVectorSample<'a> {
    #[serde(borrow, default, deserialize_with = "deserialize_present_raw")]
    metric: Option<&'a serde_json::value::RawValue>,
    #[serde(borrow, default, deserialize_with = "deserialize_present_raw")]
    value: Option<&'a serde_json::value::RawValue>,
    #[serde(borrow, default, deserialize_with = "deserialize_present_raw")]
    histogram: Option<&'a serde_json::value::RawValue>,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct JsonDecoder;

impl QueryDecoder for JsonDecoder {
    fn content_type(&self) -> &'static str {
        JSON_CONTENT_TYPE
    }

    fn decode(&self, body: &[u8]) -> Result<Vec<RuleSample>, String> {
        let response: RawQueryApiResponse<'_> =
            serde_json::from_slice(body).map_err(|err| err.to_string())?;
        if response.status.as_ref().and_then(|v| v.as_str()) == Some("error") {
            let message = response
                .error
                .as_ref()
                .and_then(|v| v.as_str())
                .unwrap_or_default();
            return Err(format!("query execution failed with error: {message}"));
        }

        let data_raw = response
            .data
            .ok_or_else(|| "missing data field".to_string())?
            .get();
        if data_raw == "null" {
            return decode_json_result("", "null");
        }
        let data: RawQueryApiData<'_> =
            serde_json::from_str(data_raw).map_err(|err| err.to_string())?;
        let result_type = data
            .result_type
            .as_ref()
            .and_then(|v| v.as_str())
            .unwrap_or_default();
        let result_raw = data.result.map(|t| t.get()).unwrap_or("null");
        decode_json_result(result_type, result_raw)
    }
}

fn decode_json_result(result_type: &str, result_raw: &str) -> Result<Vec<RuleSample>, String> {
    match result_type {
        "scalar" => {
            let (timestamp, value) = parse_json_scalar(result_raw)?;
            Ok(vec![RuleSample::float(Labels::empty(), value, timestamp)])
        }
        "vector" => {
            let values: Vec<&serde_json::value::RawValue> = serde_json::from_str(result_raw)
                .map_err(|_| "vector result is not an array".to_string())?;
            let mut samples = Vec::with_capacity(values.len());
            for elem in values {
                let sample: RawVectorSample<'_> = serde_json::from_str(elem.get())
                    .map_err(|_| "vector element must be a JSON object".to_string())?;
                let metric = match sample.metric.map(|t| t.get()) {
                    None | Some("null") => Labels::empty(),
                    Some(raw_metric) => {
                        let metric_val: serde_json::Value =
                            serde_json::from_str(raw_metric).map_err(|e| e.to_string())?;
                        let Some(map) = metric_val.as_object() else {
                            return Err("metric field must be a JSON object".to_string());
                        };
                        let mut pairs: Vec<(&str, &str)> = Vec::with_capacity(map.len());
                        for (name, v) in map {
                            let s = v
                                .as_str()
                                .ok_or_else(|| format!("metric label {name:?} must be a string"))?;
                            pairs.push((name.as_str(), s));
                        }
                        pairs.sort_by(|a, b| a.0.cmp(b.0));
                        Labels::from_sorted_slice(&pairs)
                    }
                };
                // Match Go model.Sample.UnmarshalJSON: unmarshal BOTH "value" (SamplePair) and
                // "histogram" (SampleHistogramPair) whenever present. Explicit "histogram": null
                // dispatches to SampleHistogramPair.UnmarshalJSON and is rejected, whereas
                // explicit "value": null into fixed-size array [2]json.Unmarshaler is a no-op.
                let decoded_value = match sample.value.map(|t| t.get()) {
                    None | Some("null") => None,
                    Some(pair_raw) => Some(parse_json_sample_pair(pair_raw)?),
                };
                let decoded_histogram_ts = match sample.histogram.map(|t| t.get()) {
                    None => None,
                    Some(pair_raw) => Some(parse_json_histogram_pair(pair_raw)?),
                };
                // Match Go jsonDecoder.vectorToPromQLVector: for a validly decoded histogram
                // sample, Go uses the histogram timestamp and leaves Sample.Value as 0.
                let (timestamp, sample_value) = if let Some(hist_ts) = decoded_histogram_ts {
                    (hist_ts, 0.0)
                } else if let Some((ts, val)) = decoded_value {
                    (ts, val)
                } else {
                    (0, 0.0)
                };
                samples.push(RuleSample {
                    labels: metric,
                    value: sample_value,
                    histogram: None,
                    int_histogram: None,
                    timestamp_ms: timestamp,
                });
            }
            Ok(samples)
        }
        other => Err(format!(
            "rule result is not a vector or scalar: \"{other}\""
        )),
    }
}

fn parse_json_float_string(value: &serde_json::Value) -> Result<f64, String> {
    let text = value
        .as_str()
        .ok_or_else(|| "float value must be a quoted string".to_string())?;
    match text {
        "NaN" => Ok(f64::NAN),
        "+Inf" | "Inf" => Ok(f64::INFINITY),
        "-Inf" => Ok(f64::NEG_INFINITY),
        _ => text
            .parse::<f64>()
            .map_err(|_| format!("invalid float string: {text}")),
    }
}

/// Ported from github.com/prometheus/common/model/value_histogram.go (SampleHistogramPair.UnmarshalJSON).
fn parse_json_histogram_pair(raw: &str) -> Result<i64, String> {
    if raw == "null" {
        return Err("wrong number of fields: 0 != 2".to_string());
    }
    let arr: Vec<&serde_json::value::RawValue> = serde_json::from_str(raw)
        .map_err(|_| "histogram sample pair is not an array".to_string())?;
    if arr.len() != 2 {
        return Err(format!("wrong number of fields: {} != 2", arr.len()));
    }
    let timestamp = parse_json_timestamp_raw(arr[0].get())?;
    let hist_val: serde_json::Value =
        serde_json::from_str(arr[1].get()).map_err(|e| e.to_string())?;
    if hist_val.is_null() {
        return Err("histogram is null".to_string());
    }
    let hist = hist_val
        .as_object()
        .ok_or_else(|| "histogram sample value must be an object".to_string())?;
    // Count and Sum are value-typed FloatString fields: present null dispatches to
    // FloatString.UnmarshalJSON and is rejected as an unquoted token.
    if let Some(count) = hist.get("count") {
        let _ = parse_json_float_string(count)?;
    }
    if let Some(sum) = hist.get("sum") {
        let _ = parse_json_float_string(sum)?;
    }
    if let Some(buckets) = hist.get("buckets").filter(|v| !v.is_null()) {
        let buckets = buckets
            .as_array()
            .ok_or_else(|| "histogram buckets must be an array".to_string())?;
        for bucket in buckets {
            if bucket.is_null() {
                continue;
            }
            let fields = bucket
                .as_array()
                .ok_or_else(|| "histogram bucket must be an array".to_string())?;
            if fields.len() != 4 {
                return Err(format!("wrong number of fields: {} != 4", fields.len()));
            }
            if !fields[0].is_null() {
                let boundary = fields[0]
                    .as_i64()
                    .ok_or_else(|| "histogram bucket boundary must be an integer".to_string())?;
                if i32::try_from(boundary).is_err() {
                    return Err("histogram bucket boundary out of i32 range".to_string());
                }
            }
            let _ = parse_json_float_string(&fields[1])?;
            let _ = parse_json_float_string(&fields[2])?;
            let _ = parse_json_float_string(&fields[3])?;
        }
    }
    Ok(timestamp)
}

/// Ported from github.com/prometheus/common/model/value.go (Scalar.UnmarshalJSON).
/// Decodes into fixed-size [2]any{&Timestamp, &f} (excess items discarded), then
/// requires f to parse as float64 (so short arrays and null fail).
fn parse_json_scalar(raw: &str) -> Result<(i64, f64), String> {
    let values: Vec<&serde_json::value::RawValue> =
        serde_json::from_str(raw).map_err(|_| "scalar value is not an array".to_string())?;
    if values.len() < 2 {
        return Err("error parsing sample value: empty string".to_string());
    }
    let timestamp = parse_json_timestamp_raw(values[0].get())?;
    let val_json: serde_json::Value =
        serde_json::from_str(values[1].get()).map_err(|e| e.to_string())?;
    let sample_value = parse_json_sample_value(&val_json)?;
    Ok((timestamp, sample_value))
}

/// Ported from github.com/prometheus/common/model/value_float.go (SamplePair.UnmarshalJSON).
/// Decodes into fixed-size [2]json.Unmarshaler{&Timestamp, &Value}: short arrays leave
/// remaining fields at zero and excess elements beyond index 1 are ignored.
fn parse_json_sample_pair(raw: &str) -> Result<(i64, f64), String> {
    let values: Vec<&serde_json::value::RawValue> =
        serde_json::from_str(raw).map_err(|_| "sample pair is not an array".to_string())?;
    let timestamp = match values.first() {
        Some(ts) => parse_json_timestamp_raw(ts.get())?,
        None => 0,
    };
    let sample_value = match values.get(1) {
        Some(val) => {
            let val_json: serde_json::Value =
                serde_json::from_str(val.get()).map_err(|e| e.to_string())?;
            parse_json_sample_value(&val_json)?
        }
        None => 0.0,
    };
    Ok((timestamp, sample_value))
}

/// Ported from github.com/prometheus/common/model/time.go (Time.UnmarshalJSON).
/// Parses raw numeric JSON tokens directly without f64 reformatting: rejects quoted strings,
/// null, and exponent forms like 1e3 / 1.5e2, and truncates original fractional digits to ms.
fn parse_json_timestamp_raw(raw: &str) -> Result<i64, String> {
    let trimmed = raw.trim();
    if !(trimmed.starts_with('-')
        || trimmed.as_bytes().first().is_some_and(u8::is_ascii_digit))
    {
        return Err("invalid sample timestamp".to_string());
    }
    parse_timestamp_seconds(trimmed)
}

pub fn parse_timestamp_seconds(value: &str) -> Result<i64, String> {
    if value.starts_with('+') {
        return Err(format!("invalid timestamp: {value}"));
    }
    match value.split_once('.') {
        None => {
            let seconds: i64 = value
                .parse()
                .map_err(|err: std::num::ParseIntError| err.to_string())?;
            seconds
                .checked_mul(1000)
                .ok_or_else(|| format!("timestamp out of range: {value}"))
        }
        Some((_, "")) => Err(format!("invalid timestamp: {value}")),
        Some((base, frac)) => {
            let seconds: i64 = base
                .parse()
                .map_err(|err: std::num::ParseIntError| err.to_string())?;
            let prec = 3isize - (frac.len() as isize);
            let frac_slice = if prec < 0 { &frac[..3] } else { frac };
            if !frac_slice.bytes().all(|b| b.is_ascii_digit()) {
                return Err(format!("invalid timestamp: {value}"));
            }
            let mut millis: i64 = frac_slice
                .parse()
                .map_err(|err: std::num::ParseIntError| err.to_string())?;
            match prec {
                1 => millis *= 10,
                2 => millis *= 100,
                _ => {}
            }
            if base.starts_with('-') {
                millis = -millis;
            }
            seconds
                .checked_mul(1000)
                .and_then(|s| s.checked_add(millis))
                .ok_or_else(|| format!("timestamp out of range: {value}"))
        }
    }
}

/// Ported from github.com/prometheus/common/model/value_float.go (SampleValue.UnmarshalJSON).
fn parse_json_sample_value(value: &serde_json::Value) -> Result<f64, String> {
    let text = value
        .as_str()
        .ok_or_else(|| "sample value must be a quoted string".to_string())?;
    match text {
        "NaN" => Ok(f64::NAN),
        "+Inf" | "Inf" => Ok(f64::INFINITY),
        "-Inf" => Ok(f64::NEG_INFINITY),
        _ => text
            .parse()
            .map_err(|_| format!("invalid sample value: {text}")),
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ProtobufDecoder;

impl QueryDecoder for ProtobufDecoder {
    fn content_type(&self) -> &'static str {
        QUERY_RESPONSE_MIME_TYPE
    }

    fn decode(&self, body: &[u8]) -> Result<Vec<RuleSample>, String> {
        let response = QueryResponse::decode(body).map_err(|err| err.to_string())?;
        if response.status == cortexpb::QueryStatus::Error as i32 {
            return Err(format!(
                "query execution failed with error: {}",
                response.error
            ));
        }
        match response.data {
            Some(Data::Scalar(scalar)) => Ok(decode_scalar(&scalar)),
            Some(Data::Vector(vector)) => decode_vector(&vector),
            Some(Data::String(_)) => {
                Err("rule result is not a vector or scalar: \"string\"".to_string())
            }
            Some(Data::Matrix(_)) => {
                Err("rule result is not a vector or scalar: \"matrix\"".to_string())
            }
            None => Err("rule result is not a vector or scalar: \"<nil>\"".to_string()),
        }
    }
}

fn decode_scalar(scalar: &ScalarData) -> Vec<RuleSample> {
    vec![RuleSample {
        labels: Labels::empty(),
        value: scalar.value,
        histogram: None,
        int_histogram: None,
        timestamp_ms: scalar.timestamp_ms,
    }]
}

pub fn decode_vector(vector: &VectorData) -> Result<Vec<RuleSample>, String> {
    let mut samples = Vec::with_capacity(vector.samples.len() + vector.histograms.len());
    for sample in &vector.samples {
        samples.push(RuleSample {
            labels: metric_to_labels(&sample.metric)?,
            value: sample.value,
            histogram: None,
            int_histogram: None,
            timestamp_ms: sample.timestamp_ms,
        });
    }
    for vector_histogram in &vector.histograms {
        let histogram = vector_histogram
            .histogram
            .as_ref()
            .ok_or_else(|| "vector histogram is missing histogram value".to_string())?;
        samples.push(RuleSample {
            labels: metric_to_labels(&vector_histogram.metric)?,
            value: 0.0,
            histogram: Some(prometheus_histogram(histogram)),
            int_histogram: None,
            timestamp_ms: vector_histogram.timestamp_ms,
        });
    }
    Ok(samples)
}

pub fn metric_to_labels(metric: &[String]) -> Result<Labels, String> {
    if !metric.len().is_multiple_of(2) {
        return Err(format!(
            "metric is malformed, it contains an odd number of symbols: {}",
            metric.len()
        ));
    }
    let (pairs, _) = metric.as_chunks::<2>();
    let pairs: Vec<(&str, &str)> = pairs
        .iter()
        .map(|pair| (pair[0].as_str(), pair[1].as_str()))
        .collect();
    Ok(Labels::from_pairs(pairs))
}

fn prometheus_histogram(histogram: &ProtoFloatHistogram) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: CounterResetHint::from_u8(histogram.counter_reset_hint as u8),
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count: histogram.zero_count,
        count: histogram.count,
        sum: histogram.sum,
        positive_spans: histogram
            .positive_spans
            .iter()
            .map(|span| HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: histogram
            .negative_spans
            .iter()
            .map(|span| HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets: histogram.positive_buckets.clone(),
        negative_buckets: histogram.negative_buckets.clone(),
        custom_values: histogram.custom_values.clone(),
    }
}

pub fn decode_vector_histogram_for_tests(histogram: &ProtoFloatHistogram) -> FloatHistogram {
    prometheus_histogram(histogram)
}

pub fn decoder_for_content_type(content_type: &str) -> Option<&'static dyn QueryDecoder> {
    match content_type {
        JSON_CONTENT_TYPE => Some(&JsonDecoder),
        QUERY_RESPONSE_MIME_TYPE => Some(&ProtobufDecoder),
        _ => None,
    }
}
