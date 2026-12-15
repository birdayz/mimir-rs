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

fn decode_go_string<'de, A: serde::de::MapAccess<'de>>(
    map: &mut A,
    target: &mut String,
) -> Result<(), A::Error> {
    if let Some(s) = map.next_value::<Option<String>>()? {
        *target = s;
    }
    Ok(())
}

struct RawQueryApiResponse<'a> {
    status: String,
    error: String,
    data: Option<&'a serde_json::value::RawValue>,
}

impl<'de: 'a, 'a> serde::Deserialize<'de> for RawQueryApiResponse<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct ResponseVisitor<'a>(std::marker::PhantomData<&'a ()>);

        impl<'de: 'a, 'a> serde::de::Visitor<'de> for ResponseVisitor<'a> {
            type Value = RawQueryApiResponse<'a>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut status = String::new();
                let mut error = String::new();
                let mut error_type = String::new();
                let mut data = None;
                while let Some(key) = map.next_key::<String>()? {
                    if key.eq_ignore_ascii_case("status") {
                        decode_go_string(&mut map, &mut status)?;
                    } else if key.eq_ignore_ascii_case("error") {
                        decode_go_string(&mut map, &mut error)?;
                    } else if key.eq_ignore_ascii_case("errorType") {
                        decode_go_string(&mut map, &mut error_type)?;
                    } else if key.eq_ignore_ascii_case("data") {
                        data = Some(map.next_value::<&'de serde_json::value::RawValue>()?);
                    } else {
                        let _ = map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                let _ = error_type;
                Ok(RawQueryApiResponse {
                    status,
                    error,
                    data,
                })
            }
        }

        deserializer.deserialize_map(ResponseVisitor(std::marker::PhantomData))
    }
}

struct RawQueryApiData<'a> {
    result_type: String,
    result: Option<&'a serde_json::value::RawValue>,
}

impl<'de: 'a, 'a> serde::Deserialize<'de> for RawQueryApiData<'a> {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct DataVisitor<'a>(std::marker::PhantomData<&'a ()>);

        impl<'de: 'a, 'a> serde::de::Visitor<'de> for DataVisitor<'a> {
            type Value = RawQueryApiData<'a>;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut result_type = String::new();
                let mut result = None;
                while let Some(key) = map.next_key::<String>()? {
                    if key.eq_ignore_ascii_case("resultType") {
                        decode_go_string(&mut map, &mut result_type)?;
                    } else if key.eq_ignore_ascii_case("result") {
                        result = Some(map.next_value::<&'de serde_json::value::RawValue>()?);
                    } else {
                        let _ = map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(RawQueryApiData {
                    result_type,
                    result,
                })
            }
        }

        deserializer.deserialize_map(DataVisitor(std::marker::PhantomData))
    }
}

struct DecodedVectorSample {
    labels: Labels,
    decoded_value: Option<(i64, f64)>,
    decoded_histogram_ts: Option<i64>,
}

impl<'de> serde::Deserialize<'de> for DecodedVectorSample {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct SampleVisitor;

        impl<'de> serde::de::Visitor<'de> for SampleVisitor {
            type Value = DecodedVectorSample;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                let mut metric_labels: std::collections::BTreeMap<String, String> =
                    std::collections::BTreeMap::new();
                let mut decoded_value: Option<(i64, f64)> = None;
                let mut decoded_histogram_ts: Option<i64> = None;

                // Match Go encoding/json + model.Sample.UnmarshalJSON:
                // case-insensitive struct member matching, duplicate keys processed in wire
                // order, and exact-case preservation for metric label names.
                while let Some(key) = map.next_key::<String>()? {
                    if key.eq_ignore_ascii_case("metric") {
                        let raw = map.next_value::<&'de serde_json::value::RawValue>()?.get();
                        if raw == "null" {
                            metric_labels.clear();
                        } else {
                            let metric_val: serde_json::Value =
                                serde_json::from_str(raw).map_err(serde::de::Error::custom)?;
                            let Some(obj) = metric_val.as_object() else {
                                return Err(serde::de::Error::custom(
                                    "metric field must be a JSON object",
                                ));
                            };
                            for (name, v) in obj {
                                let s = v.as_str().ok_or_else(|| {
                                    serde::de::Error::custom(format!(
                                        "metric label {name:?} must be a string"
                                    ))
                                })?;
                                metric_labels.insert(name.clone(), s.to_string());
                            }
                        }
                    } else if key.eq_ignore_ascii_case("value") {
                        let raw = map.next_value::<&'de serde_json::value::RawValue>()?.get();
                        if raw != "null" {
                            decoded_value =
                                Some(parse_json_sample_pair(raw).map_err(serde::de::Error::custom)?);
                        }
                    } else if key.eq_ignore_ascii_case("histogram") {
                        let raw = map.next_value::<&'de serde_json::value::RawValue>()?.get();
                        decoded_histogram_ts = Some(
                            parse_json_histogram_pair(raw).map_err(serde::de::Error::custom)?,
                        );
                    } else {
                        let _ = map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }

                let labels = if metric_labels.is_empty() {
                    Labels::empty()
                } else {
                    let pairs: Vec<(&str, &str)> = metric_labels
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_str()))
                        .collect();
                    Labels::from_sorted_slice(&pairs)
                };

                Ok(DecodedVectorSample {
                    labels,
                    decoded_value,
                    decoded_histogram_ts,
                })
            }
        }

        deserializer.deserialize_map(SampleVisitor)
    }
}

struct ValidatedSampleHistogram;

impl<'de> serde::Deserialize<'de> for ValidatedSampleHistogram {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct HistogramVisitor;

        impl<'de> serde::de::Visitor<'de> for HistogramVisitor {
            type Value = ValidatedSampleHistogram;

            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a JSON object")
            }

            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> Result<Self::Value, A::Error> {
                while let Some(key) = map.next_key::<String>()? {
                    if key.eq_ignore_ascii_case("count") || key.eq_ignore_ascii_case("sum") {
                        let val: serde_json::Value = map.next_value()?;
                        let _ = parse_json_float_string(&val).map_err(serde::de::Error::custom)?;
                    } else if key.eq_ignore_ascii_case("buckets") {
                        let val: serde_json::Value = map.next_value()?;
                        if !val.is_null() {
                            validate_histogram_buckets(&val).map_err(serde::de::Error::custom)?;
                        }
                    } else {
                        let _ = map.next_value::<serde::de::IgnoredAny>()?;
                    }
                }
                Ok(ValidatedSampleHistogram)
            }
        }

        deserializer.deserialize_map(HistogramVisitor)
    }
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
        if response.status == "error" {
            return Err(format!(
                "query execution failed with error: {}",
                response.error
            ));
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
        let result_raw = data.result.map(|t| t.get()).unwrap_or("null");
        decode_json_result(&data.result_type, result_raw)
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
                let sample: DecodedVectorSample =
                    serde_json::from_str(elem.get()).map_err(|err| err.to_string())?;
                // Match Go jsonDecoder.vectorToPromQLVector: for a validly decoded histogram
                // sample, Go uses the histogram timestamp and leaves Sample.Value as 0.
                let (timestamp, sample_value) = if let Some(hist_ts) = sample.decoded_histogram_ts {
                    (hist_ts, 0.0)
                } else if let Some((ts, val)) = sample.decoded_value {
                    (ts, val)
                } else {
                    (0, 0.0)
                };
                samples.push(RuleSample {
                    labels: sample.labels,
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

fn validate_histogram_buckets(val: &serde_json::Value) -> Result<(), String> {
    let buckets = val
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
    Ok(())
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
    if arr[1].get() == "null" {
        return Err("histogram is null".to_string());
    }
    let _: ValidatedSampleHistogram =
        serde_json::from_str(arr[1].get()).map_err(|err| err.to_string())?;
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
