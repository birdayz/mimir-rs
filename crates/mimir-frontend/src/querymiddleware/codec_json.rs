//! JSON response codec.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/codec_json.go
//! and the jsoniter hooks in model_extra.go.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::hash::Hasher;

use hashbrown::HashTable;
use mimir_common::go_float;
use mimir_proto::compat::{compare_label_adapters, LabelAdapter};
use mimir_proto::cortexpb::{FloatHistogram, FloatSample};
use mimir_proto::queryrangepb::{
    NodeQueryCost, PrometheusData, PrometheusHeader, PrometheusResponse, SampleStream,
};
use serde::de::{
    self, DeserializeSeed, Deserializer as _, IgnoredAny, MapAccess, SeqAccess, Visitor,
};
use serde_json::{json, Value};
use xxhash_rust::xxh3::Xxh3;

use super::roundtrip::{PrometheusLabelsResponse, PrometheusSeriesResponse};

pub const JSON_MIME_TYPE: &str = "application/json";
pub const PROTOBUF_MIME_TYPE: &str =
    "application/vnd.google.protobuf; proto=io.prometheus.client.MetricFamily; encoding=delimited";

// ---------------------------------------------------------------------------------------------
// Encoding: direct streaming writers, no intermediate DOM. Field order follows the Go structs.
// ---------------------------------------------------------------------------------------------

pub fn encode_query_response(resp: &PrometheusResponse) -> Result<Vec<u8>, String> {
    let mut out = Vec::with_capacity(estimate_query_response_size(resp));
    out.extend_from_slice(b"{\"status\":");
    write_json_string(&mut out, &resp.status);
    if let Some(data) = &resp.data {
        out.extend_from_slice(b",\"data\":");
        write_prometheus_data(&mut out, data)?;
    }
    write_optional_string(&mut out, b"errorType", &resp.error_type);
    write_optional_string(&mut out, b"error", &resp.error);
    write_optional_string_vec(&mut out, b"warnings", &resp.warnings);
    write_optional_string_vec(&mut out, b"infos", &resp.infos);
    if !resp.node_cost.is_empty() {
        out.extend_from_slice(b",\"nodeCost\":[");
        for (i, cost) in resp.node_cost.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            out.extend_from_slice(b"{\"nodeId\":");
            write_i64(&mut out, cost.node_id);
            out.extend_from_slice(b",\"samplesRead\":");
            write_i64(&mut out, cost.samples_read);
            out.push(b'}');
        }
        out.push(b']');
    }
    out.extend_from_slice(b"}\n");
    Ok(out)
}

pub fn encode_labels_response(resp: &PrometheusLabelsResponse) -> Result<Vec<u8>, String> {
    let data_size: usize = resp.data.iter().map(|value| value.len() + 3).sum();
    let mut out = Vec::with_capacity(96 + data_size);
    out.extend_from_slice(b"{\"status\":");
    write_json_string(&mut out, &resp.status);
    out.extend_from_slice(b",\"data\":[");
    for (i, value) in resp.data.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write_json_string(&mut out, value);
    }
    out.push(b']');
    write_optional_string(&mut out, b"errorType", &resp.error_type);
    write_optional_string(&mut out, b"error", &resp.error);
    write_optional_string_vec(&mut out, b"warnings", &resp.warnings);
    write_optional_string_vec(&mut out, b"infos", &resp.infos);
    out.extend_from_slice(b"}\n");
    Ok(out)
}

pub fn encode_series_response(resp: &PrometheusSeriesResponse) -> Result<Vec<u8>, String> {
    let data_size: usize = resp
        .data
        .iter()
        .map(|series| {
            series
                .iter()
                .map(|(name, value)| name.len() + value.len() + 8)
                .sum::<usize>()
                + 2
        })
        .sum();
    let mut out = Vec::with_capacity(96 + data_size);
    out.extend_from_slice(b"{\"status\":");
    write_json_string(&mut out, &resp.status);
    out.extend_from_slice(b",\"data\":[");
    let mut scratch: Vec<(&String, &String)> = Vec::new();
    for (i, series) in resp.data.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        scratch.clear();
        scratch.extend(series.iter());
        scratch.sort_unstable_by(|a, b| a.0.cmp(b.0));
        out.push(b'{');
        for (j, (name, value)) in scratch.iter().enumerate() {
            if j > 0 {
                out.push(b',');
            }
            write_json_string(&mut out, name);
            out.push(b':');
            write_json_string(&mut out, value);
        }
        out.push(b'}');
    }
    out.push(b']');
    write_optional_string(&mut out, b"errorType", &resp.error_type);
    write_optional_string(&mut out, b"error", &resp.error);
    write_optional_string_vec(&mut out, b"warnings", &resp.warnings);
    write_optional_string_vec(&mut out, b"infos", &resp.infos);
    out.extend_from_slice(b"}\n");
    Ok(out)
}

fn estimate_query_response_size(resp: &PrometheusResponse) -> usize {
    let mut size = 160
        + resp.status.len()
        + resp.error.len()
        + resp.error_type.len()
        + resp.warnings.iter().map(|w| w.len() + 3).sum::<usize>()
        + resp.infos.iter().map(|w| w.len() + 3).sum::<usize>()
        + resp.node_cost.len() * 48;
    if let Some(data) = &resp.data {
        for stream in &data.result {
            size += 64;
            size += stream
                .labels
                .iter()
                .map(|label| label.name.len() + label.value.len() + 8)
                .sum::<usize>();
            size += stream.samples.len() * 32;
            size += stream.histograms.len() * 256;
        }
    }
    size
}

fn write_optional_string(out: &mut Vec<u8>, key: &[u8], value: &str) {
    if value.is_empty() {
        return;
    }
    out.extend_from_slice(b",\"");
    out.extend_from_slice(key);
    out.extend_from_slice(b"\":");
    write_json_string(out, value);
}

fn write_optional_string_vec(out: &mut Vec<u8>, key: &[u8], values: &[String]) {
    if values.is_empty() {
        return;
    }
    out.extend_from_slice(b",\"");
    out.extend_from_slice(key);
    out.extend_from_slice(b"\":[");
    for (i, value) in values.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write_json_string(out, value);
    }
    out.push(b']');
}

const HEX: &[u8; 16] = b"0123456789abcdef";

/// Writes a quoted JSON string with jsoniter's EscapeHTML:false escaping:
/// control bytes use \\u00XX (including backspace and form feed), and
/// U+2028/U+2029 stay as literal UTF-8, matching stream.WriteString.
fn write_json_string(out: &mut Vec<u8>, value: &str) {
    out.push(b'"');
    let bytes = value.as_bytes();
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        let escape: &[u8] = match bytes[i] {
            b'"' => b"\\\"",
            b'\\' => b"\\\\",
            b'\n' => b"\\n",
            b'\r' => b"\\r",
            b'\t' => b"\\t",
            0x00..=0x1f => {
                out.extend_from_slice(&bytes[start..i]);
                out.extend_from_slice(&[
                    b'\\',
                    b'u',
                    b'0',
                    b'0',
                    HEX[(bytes[i] >> 4) as usize],
                    HEX[(bytes[i] & 0xf) as usize],
                ]);
                i += 1;
                start = i;
                continue;
            }
            0x20..=0x7f => {
                i += 1;
                continue;
            }
            _ => {
                let ch = value[i..].chars().next().unwrap_or('\u{fffd}');
                i += ch.len_utf8();
                continue;
            }
        };
        out.extend_from_slice(&bytes[start..i]);
        out.extend_from_slice(escape);
        i += 1;
        start = i;
    }
    out.extend_from_slice(&bytes[start..]);
    out.push(b'"');
}

const DIGIT_PAIRS: &[u8; 200] = b"0001020304050607080910111213141516171819\
2021222324252627282930313233343536373839\
4041424344454647484950515253545556575859\
6061626364656667686970717273747576777879\
8081828384858687888990919293949596979899";

fn write_u64(out: &mut Vec<u8>, mut value: u64) {
    let mut buf = [0u8; 20];
    let mut pos = buf.len();
    while value >= 100 {
        let pair = (value % 100) as usize * 2;
        value /= 100;
        pos -= 2;
        buf[pos] = DIGIT_PAIRS[pair];
        buf[pos + 1] = DIGIT_PAIRS[pair + 1];
    }
    if value >= 10 {
        let pair = value as usize * 2;
        pos -= 2;
        buf[pos] = DIGIT_PAIRS[pair];
        buf[pos + 1] = DIGIT_PAIRS[pair + 1];
    } else {
        pos -= 1;
        buf[pos] = b'0' + value as u8;
    }
    out.extend_from_slice(&buf[pos..]);
}

fn write_i64(out: &mut Vec<u8>, value: i64) {
    if value < 0 {
        out.push(b'-');
    }
    write_u64(out, value.unsigned_abs());
}

/// Writes a Prometheus timestamp (seconds with up to millisecond precision) as a JSON number.
pub(crate) fn write_timestamp_ms(out: &mut Vec<u8>, timestamp_ms: i64) {
    let negative = timestamp_ms < 0;
    let absolute = timestamp_ms.unsigned_abs();
    let seconds = absolute / 1000;
    let fraction = (absolute % 1000) as u32;
    // Beyond 15 significant digits the decimal text no longer round-trips through f64.
    if fraction != 0 && absolute >= 1_000_000_000_000_000 {
        if negative {
            out.push(b'-');
        }
        write_u64(out, seconds);
        out.push(b'.');
        out.extend_from_slice(format!("{fraction:03}").as_bytes());
        return;
    }
    if negative {
        out.push(b'-');
    }
    write_u64(out, seconds);
    if fraction != 0 {
        out.push(b'.');
        // jsonutil.MarshalTimestamp always writes exactly three fractional digits.
        out.extend_from_slice(format!("{fraction:03}").as_bytes());
    }
}

/// Writes a quoted Prometheus float string, byte-identical to `format_float`.
pub(crate) fn write_float_quoted(out: &mut Vec<u8>, value: f64) {
    if value.is_nan() {
        out.extend_from_slice(b"\"NaN\"");
        return;
    }
    if value == f64::INFINITY {
        out.extend_from_slice(b"\"+Inf\"");
        return;
    }
    if value == f64::NEG_INFINITY {
        out.extend_from_slice(b"\"-Inf\"");
        return;
    }
    out.push(b'"');
    let magnitude = value.abs();
    if value == 0.0 {
        if value.is_sign_negative() {
            out.push(b'-');
        }
        out.push(b'0');
    } else if magnitude < 9_007_199_254_740_992.0 && value.fract() == 0.0 {
        write_i64(out, value as i64);
    } else if (1e-4..1e16).contains(&magnitude) {
        let _ = serde_json::to_writer(&mut *out, &value);
        if out.ends_with(b".0") {
            out.truncate(out.len() - 2);
        }
    } else {
        out.extend_from_slice(format_float(value).as_bytes());
    }
    out.push(b'"');
}

fn write_sample(out: &mut Vec<u8>, timestamp_ms: i64, value: f64) {
    out.push(b'[');
    write_timestamp_ms(out, timestamp_ms);
    out.push(b',');
    write_float_quoted(out, value);
    out.push(b']');
}

fn write_labels(out: &mut Vec<u8>, labels: &[LabelAdapter]) {
    out.push(b'{');
    if labels.windows(2).all(|w| w[0].name < w[1].name) {
        for (i, label) in labels.iter().enumerate() {
            if i > 0 {
                out.push(b',');
            }
            write_json_string(out, &label.name);
            out.push(b':');
            write_json_string(out, &label.value);
        }
    } else {
        let mut order: Vec<usize> = (0..labels.len()).collect();
        order.sort_by(|a, b| labels[*a].name.cmp(&labels[*b].name));
        let mut first = true;
        for (pos, &index) in order.iter().enumerate() {
            let label = &labels[index];
            // A JSON object holds each name once; the last duplicate wins.
            if order
                .get(pos + 1)
                .is_some_and(|next| labels[*next].name == label.name)
            {
                continue;
            }
            if !first {
                out.push(b',');
            }
            first = false;
            write_json_string(out, &label.name);
            out.push(b':');
            write_json_string(out, &label.value);
        }
    }
    out.push(b'}');
}

fn write_prometheus_data(out: &mut Vec<u8>, data: &PrometheusData) -> Result<(), String> {
    out.extend_from_slice(b"{\"resultType\":");
    write_json_string(out, &data.result_type);
    out.extend_from_slice(b",\"result\":");
    match data.result_type.as_str() {
        "string" => {
            let stream = data.result.first().ok_or("string response has no stream")?;
            let sample = stream
                .samples
                .first()
                .ok_or("string response has no sample")?;
            let label = stream
                .labels
                .iter()
                .find(|label| label.name == "value")
                .ok_or("string response has no value label")?;
            out.push(b'[');
            write_timestamp_ms(out, sample.timestamp_ms);
            out.push(b',');
            write_json_string(out, &label.value);
            out.push(b']');
        }
        "scalar" => {
            let stream = data.result.first().ok_or("scalar response has no stream")?;
            let sample = stream
                .samples
                .first()
                .ok_or("scalar response has no sample")?;
            write_sample(out, sample.timestamp_ms, sample.value);
        }
        "vector" => {
            out.push(b'[');
            for (i, stream) in data.result.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(b"{\"metric\":");
                write_labels(out, &stream.labels);
                if let Some(sample) = stream.samples.first() {
                    out.extend_from_slice(b",\"value\":");
                    write_sample(out, sample.timestamp_ms, sample.value);
                } else if let Some(pair) = stream.histograms.first() {
                    out.extend_from_slice(b",\"histogram\":[");
                    write_timestamp_ms(out, pair.timestamp_ms);
                    out.push(b',');
                    write_histogram(out, pair.histogram.as_ref())?;
                    out.push(b']');
                }
                out.push(b'}');
            }
            out.push(b']');
        }
        "matrix" => {
            out.push(b'[');
            for (i, stream) in data.result.iter().enumerate() {
                if i > 0 {
                    out.push(b',');
                }
                out.extend_from_slice(b"{\"metric\":");
                write_labels(out, &stream.labels);
                if !stream.samples.is_empty() {
                    out.extend_from_slice(b",\"values\":[");
                    for (j, sample) in stream.samples.iter().enumerate() {
                        if j > 0 {
                            out.push(b',');
                        }
                        write_sample(out, sample.timestamp_ms, sample.value);
                    }
                    out.push(b']');
                }
                if !stream.histograms.is_empty() {
                    out.extend_from_slice(b",\"histograms\":[");
                    for (j, pair) in stream.histograms.iter().enumerate() {
                        if j > 0 {
                            out.push(b',');
                        }
                        out.push(b'[');
                        write_timestamp_ms(out, pair.timestamp_ms);
                        out.push(b',');
                        write_histogram(out, pair.histogram.as_ref())?;
                        out.push(b']');
                    }
                    out.push(b']');
                }
                out.push(b'}');
            }
            out.push(b']');
        }
        other => return Err(format!("can't marshal prometheus result type '{other}'")),
    }
    out.push(b'}');
    Ok(())
}

fn write_histogram(out: &mut Vec<u8>, histogram: Option<&FloatHistogram>) -> Result<(), String> {
    use mimir_tsdb::chunkenc::{histogram_model, HistogramSpan};

    let h = histogram.ok_or("missing native histogram")?;
    if !histogram_model::is_valid_schema(h.schema) {
        return Err(format!("invalid native histogram schema {}", h.schema));
    }
    let custom = histogram_model::is_custom_buckets_schema(h.schema);
    if custom && (!h.negative_spans.is_empty() || h.zero_count > 0.0) {
        return Err("unexpected negative or zero bucket in custom histogram".to_string());
    }
    let spans = |source: &[mimir_proto::cortexpb::BucketSpan], count: usize| {
        let mut index = 0_i64;
        let mut remaining = count;
        let mut spans = Vec::with_capacity(source.len());
        for (i, span) in source.iter().enumerate() {
            remaining = remaining
                .checked_sub(span.length as usize)
                .ok_or("histogram span exceeds bucket count")?;
            index += i64::from(span.offset);
            // Leave room for the iterator's adjacent-boundary and end-sentinel indices.
            if index <= i64::from(i32::MIN) || ((custom || i != 0) && span.offset < 0) {
                return Err("invalid histogram span offset");
            }
            index += i64::from(span.length);
            if index >= i64::from(i32::MAX) || (custom && index > h.custom_values.len() as i64 + 1)
            {
                return Err("histogram span index out of range");
            }
            spans.push(HistogramSpan {
                offset: span.offset,
                length: span.length,
            });
        }
        if remaining != 0 {
            return Err("histogram bucket count exceeds spans");
        }
        Ok(spans)
    };
    let model = histogram_model::FloatHistogram {
        schema: h.schema,
        zero_count: h.zero_count,
        zero_threshold: h.zero_threshold,
        positive_spans: spans(&h.positive_spans, h.positive_buckets.len())?,
        negative_spans: spans(&h.negative_spans, h.negative_buckets.len())?,
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
        ..Default::default()
    };
    out.extend_from_slice(b"{\"count\":");
    write_float_quoted(out, h.count);
    out.extend_from_slice(b",\"sum\":");
    write_float_quoted(out, h.sum);
    let mut first = true;
    for bucket in model.all_bucket_iter().filter(|b| b.count != 0.0) {
        out.extend_from_slice(if first { b",\"buckets\":[[" } else { b",[" });
        first = false;
        let bounds = match (bucket.lower_inclusive, bucket.upper_inclusive) {
            (false, true) => b'0',
            (true, false) => b'1',
            (false, false) => b'2',
            (true, true) => b'3',
        };
        out.push(bounds);
        out.push(b',');
        write_float_quoted(out, bucket.lower);
        out.push(b',');
        write_float_quoted(out, bucket.upper);
        out.push(b',');
        write_float_quoted(out, bucket.count);
        out.push(b']');
    }
    if !first {
        out.push(b']');
    }
    out.push(b'}');
    Ok(())
}

fn format_float(value: f64) -> String {
    if value == f64::INFINITY {
        return "+Inf".to_string();
    }
    if value == f64::NEG_INFINITY {
        return "-Inf".to_string();
    }
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value != 0.0 && !(1e-6..1e21).contains(&value.abs()) {
        let scientific = go_float::shortest_exp(value);
        if let Some((mantissa, exponent)) = scientific.split_once('e') {
            if let Ok(exponent) = exponent.parse::<i32>() {
                return format!("{mantissa}e{exponent:+03}");
            }
        }
    }
    go_float::shortest(value)
}

// ---------------------------------------------------------------------------------------------
// Decoding: serde visitors streaming straight into the response structs.
// ---------------------------------------------------------------------------------------------

const ERROR_MARK: &str = "\u{1}mimir-codec\u{1}";

fn codec_error<E: de::Error>(message: impl fmt::Display) -> E {
    E::custom(format!("{ERROR_MARK}{message}"))
}

/// serde_json appends " at line L column C" to custom errors; callers expect the bare message.
fn finish_error(err: serde_json::Error) -> String {
    let text = err.to_string();
    match text.strip_prefix(ERROR_MARK) {
        Some(rest) => match rest.rsplit_once(" at line ") {
            Some((message, _)) => message.to_string(),
            None => rest.to_string(),
        },
        None => text,
    }
}

fn parse_document<'de, V: Visitor<'de>>(bytes: &'de [u8], visitor: V) -> Result<V::Value, String> {
    let mut de = serde_json::Deserializer::from_slice(bytes);
    let value = (&mut de).deserialize_any(visitor).map_err(finish_error)?;
    de.end().map_err(finish_error)?;
    Ok(value)
}

fn drain_seq<'de, A: SeqAccess<'de>>(seq: &mut A) -> Result<(), A::Error> {
    while seq.next_element::<IgnoredAny>()?.is_some() {}
    Ok(())
}

fn drain_map<'de, A: MapAccess<'de>>(map: &mut A) -> Result<(), A::Error> {
    while map.next_entry::<IgnoredAny, IgnoredAny>()?.is_some() {}
    Ok(())
}

macro_rules! visit_scalars {
    ($result:expr) => {
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            $result
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
            $result
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
            $result
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            $result
        }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
            $result
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            $result
        }
    };
}

macro_rules! visit_seq_map_ignored {
    ($result:expr) => {
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            drain_seq(&mut seq)?;
            $result
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            drain_map(&mut map)?;
            $result
        }
    };
}

/// A map key borrowed from the input when it contains no escapes.
struct Key<'de>(Cow<'de, str>);

impl<'de> de::Deserialize<'de> for Key<'de> {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct KeyVisitor;
        impl<'de> Visitor<'de> for KeyVisitor {
            type Value = Key<'de>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a string key")
            }
            fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(Key(Cow::Borrowed(v)))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(Key(Cow::Owned(v.to_owned())))
            }
        }
        deserializer.deserialize_str(KeyVisitor)
    }
}

/// A string if the JSON value is one, otherwise nothing; any other value is skipped.
struct LenientStr<'de>(Option<Cow<'de, str>>);

impl<'de> de::Deserialize<'de> for LenientStr<'de> {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = LenientStr<'de>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            fn visit_borrowed_str<E: de::Error>(self, v: &'de str) -> Result<Self::Value, E> {
                Ok(LenientStr(Some(Cow::Borrowed(v))))
            }
            fn visit_str<E: de::Error>(self, v: &str) -> Result<Self::Value, E> {
                Ok(LenientStr(Some(Cow::Owned(v.to_owned()))))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(LenientStr(None))
            }
            fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Ok(LenientStr(None))
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Ok(LenientStr(None))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Ok(LenientStr(None))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(LenientStr(None))
            }
            visit_seq_map_ignored!(Ok(LenientStr(None)));
        }
        deserializer.deserialize_any(V)
    }
}

impl LenientStr<'_> {
    fn into_string(self) -> String {
        self.0.map(Cow::into_owned).unwrap_or_default()
    }
}

/// Array elements that are strings; anything that is not an array yields nothing.
struct LenientStrVec(Vec<String>);

impl<'de> de::Deserialize<'de> for LenientStrVec {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = LenientStrVec;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            visit_scalars!(Ok(LenientStrVec(Vec::new())));
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut values = Vec::new();
                while let Some(value) = seq.next_element::<LenientStr>()? {
                    if let Some(value) = value.0 {
                        values.push(value.into_owned());
                    }
                }
                Ok(LenientStrVec(values))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                drain_map(&mut map)?;
                Ok(LenientStrVec(Vec::new()))
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// An integer if the JSON value is an integer representable as i64.
struct LenientI64(Option<i64>);

impl<'de> de::Deserialize<'de> for LenientI64 {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = LenientI64;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(LenientI64(Some(v)))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(LenientI64(i64::try_from(v).ok()))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(LenientI64(None))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Ok(LenientI64(None))
            }
            fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                Ok(LenientI64(None))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(LenientI64(None))
            }
            visit_seq_map_ignored!(Ok(LenientI64(None)));
        }
        deserializer.deserialize_any(V)
    }
}

/// A number if the JSON value is one (any numeric kind), as f64.
struct LenientNumber(Option<f64>);

impl<'de> de::Deserialize<'de> for LenientNumber {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = LenientNumber;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            fn visit_i64<E: de::Error>(self, v: i64) -> Result<Self::Value, E> {
                Ok(LenientNumber(Some(v as f64)))
            }
            fn visit_u64<E: de::Error>(self, v: u64) -> Result<Self::Value, E> {
                Ok(LenientNumber(Some(v as f64)))
            }
            fn visit_f64<E: de::Error>(self, v: f64) -> Result<Self::Value, E> {
                Ok(LenientNumber(Some(v)))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(LenientNumber(None))
            }
            fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                Ok(LenientNumber(None))
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(LenientNumber(None))
            }
            visit_seq_map_ignored!(Ok(LenientNumber(None)));
        }
        deserializer.deserialize_any(V)
    }
}

/// True for any JSON value other than null.
struct NotNull(bool);

impl<'de> de::Deserialize<'de> for NotNull {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = NotNull;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(NotNull(false))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(NotNull(true))
            }
            fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Ok(NotNull(true))
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Ok(NotNull(true))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Ok(NotNull(true))
            }
            fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                Ok(NotNull(true))
            }
            visit_seq_map_ignored!(Ok(NotNull(true)));
        }
        deserializer.deserialize_any(V)
    }
}

/// True for any JSON value other than null or an empty array.
struct NotNullOrEmptyArray(bool);

impl<'de> de::Deserialize<'de> for NotNullOrEmptyArray {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = NotNullOrEmptyArray;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(NotNullOrEmptyArray(false))
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Ok(NotNullOrEmptyArray(true))
            }
            fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Ok(NotNullOrEmptyArray(true))
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Ok(NotNullOrEmptyArray(true))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Ok(NotNullOrEmptyArray(true))
            }
            fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                Ok(NotNullOrEmptyArray(true))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let non_empty = seq.next_element::<IgnoredAny>()?.is_some();
                if non_empty {
                    drain_seq(&mut seq)?;
                }
                Ok(NotNullOrEmptyArray(non_empty))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                drain_map(&mut map)?;
                Ok(NotNullOrEmptyArray(true))
            }
        }
        deserializer.deserialize_any(V)
    }
}

#[derive(Default)]
struct Header {
    status: String,
    error_type: String,
    error: String,
    warnings: Vec<String>,
    infos: Vec<String>,
}

impl Header {
    /// Reads the value of `key` if it is one of the fields shared by every response.
    fn read_field<'de, A: MapAccess<'de>>(
        &mut self,
        key: &str,
        map: &mut A,
    ) -> Result<bool, A::Error> {
        match key {
            "status" => self.status = map.next_value::<LenientStr>()?.into_string(),
            "errorType" => self.error_type = map.next_value::<LenientStr>()?.into_string(),
            "error" => self.error = map.next_value::<LenientStr>()?.into_string(),
            "warnings" => self.warnings = map.next_value::<LenientStrVec>()?.0,
            "infos" => self.infos = map.next_value::<LenientStrVec>()?.0,
            _ => return Ok(false),
        }
        Ok(true)
    }
}

pub fn decode_query_response(bytes: &[u8]) -> Result<PrometheusResponse, String> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = PrometheusResponse;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a JSON object")
        }
        visit_scalars!(Err(codec_error("expected JSON object")));
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            drain_seq(&mut seq)?;
            Err(codec_error("expected JSON object"))
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut header = Header::default();
            let mut data = None;
            let mut node_cost = Vec::new();
            while let Some(key) = map.next_key::<Key>()? {
                if header.read_field(&key.0, &mut map)? {
                    continue;
                }
                match &*key.0 {
                    "data" => data = map.next_value_seed(DataSeed)?,
                    "nodeCost" => node_cost = map.next_value::<NodeCosts>()?.0,
                    _ => {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
            }
            Ok(PrometheusResponse {
                status: header.status,
                data,
                error_type: header.error_type,
                error: header.error,
                headers: Vec::new(),
                warnings: header.warnings,
                infos: header.infos,
                node_cost,
            })
        }
    }
    parse_document(bytes, V)
}

pub fn decode_labels_response(bytes: &[u8]) -> Result<PrometheusLabelsResponse, String> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = PrometheusLabelsResponse;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a JSON object")
        }
        visit_scalars!(Err(codec_error("expected JSON object")));
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            drain_seq(&mut seq)?;
            Err(codec_error("expected JSON object"))
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut header = Header::default();
            let mut data = Vec::new();
            while let Some(key) = map.next_key::<Key>()? {
                if header.read_field(&key.0, &mut map)? {
                    continue;
                }
                match &*key.0 {
                    "data" => data = map.next_value::<LenientStrVec>()?.0,
                    _ => {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
            }
            Ok(PrometheusLabelsResponse {
                status: header.status,
                data,
                error_type: header.error_type,
                error: header.error,
                headers: Vec::new(),
                warnings: header.warnings,
                infos: header.infos,
            })
        }
    }
    parse_document(bytes, V)
}

pub fn decode_series_response(bytes: &[u8]) -> Result<PrometheusSeriesResponse, String> {
    struct V;
    impl<'de> Visitor<'de> for V {
        type Value = PrometheusSeriesResponse;
        fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
            f.write_str("a JSON object")
        }
        visit_scalars!(Err(codec_error("expected JSON object")));
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            drain_seq(&mut seq)?;
            Err(codec_error("expected JSON object"))
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut header = Header::default();
            let mut data = Vec::new();
            while let Some(key) = map.next_key::<Key>()? {
                if header.read_field(&key.0, &mut map)? {
                    continue;
                }
                match &*key.0 {
                    "data" => data = map.next_value::<SeriesList>()?.0,
                    _ => {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
            }
            Ok(PrometheusSeriesResponse {
                status: header.status,
                data,
                error_type: header.error_type,
                error: header.error,
                headers: Vec::new(),
                warnings: header.warnings,
                infos: header.infos,
            })
        }
    }
    parse_document(bytes, V)
}

/// Array of objects, each reduced to its string-valued entries.
struct SeriesList(Vec<HashMap<String, String>>);

impl<'de> de::Deserialize<'de> for SeriesList {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Item(Option<HashMap<String, String>>);
        impl<'de> de::Deserialize<'de> for Item {
            fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct V;
                impl<'de> Visitor<'de> for V {
                    type Value = Item;
                    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                        f.write_str("any value")
                    }
                    visit_scalars!(Ok(Item(None)));
                    fn visit_seq<A: SeqAccess<'de>>(
                        self,
                        mut seq: A,
                    ) -> Result<Self::Value, A::Error> {
                        drain_seq(&mut seq)?;
                        Ok(Item(None))
                    }
                    fn visit_map<A: MapAccess<'de>>(
                        self,
                        mut map: A,
                    ) -> Result<Self::Value, A::Error> {
                        let mut entries = HashMap::new();
                        while let Some(key) = map.next_key::<Key>()? {
                            if let Some(value) = map.next_value::<LenientStr>()?.0 {
                                entries.insert(key.0.into_owned(), value.into_owned());
                            }
                        }
                        Ok(Item(Some(entries)))
                    }
                }
                deserializer.deserialize_any(V)
            }
        }
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = SeriesList;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            visit_scalars!(Ok(SeriesList(Vec::new())));
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut series = Vec::new();
                while let Some(item) = seq.next_element::<Item>()? {
                    if let Some(item) = item.0 {
                        series.push(item);
                    }
                }
                Ok(SeriesList(series))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                drain_map(&mut map)?;
                Ok(SeriesList(Vec::new()))
            }
        }
        deserializer.deserialize_any(V)
    }
}

struct NodeCosts(Vec<NodeQueryCost>);

impl<'de> de::Deserialize<'de> for NodeCosts {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Item(Option<NodeQueryCost>);
        impl<'de> de::Deserialize<'de> for Item {
            fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct V;
                impl<'de> Visitor<'de> for V {
                    type Value = Item;
                    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                        f.write_str("any value")
                    }
                    visit_scalars!(Ok(Item(None)));
                    fn visit_seq<A: SeqAccess<'de>>(
                        self,
                        mut seq: A,
                    ) -> Result<Self::Value, A::Error> {
                        drain_seq(&mut seq)?;
                        Ok(Item(None))
                    }
                    fn visit_map<A: MapAccess<'de>>(
                        self,
                        mut map: A,
                    ) -> Result<Self::Value, A::Error> {
                        let mut cost = NodeQueryCost {
                            node_id: 0,
                            samples_read: 0,
                        };
                        while let Some(key) = map.next_key::<Key>()? {
                            match &*key.0 {
                                "nodeId" => {
                                    cost.node_id = map.next_value::<LenientI64>()?.0.unwrap_or(0)
                                }
                                "samplesRead" => {
                                    cost.samples_read =
                                        map.next_value::<LenientI64>()?.0.unwrap_or(0)
                                }
                                _ => {
                                    map.next_value::<IgnoredAny>()?;
                                }
                            }
                        }
                        Ok(Item(Some(cost)))
                    }
                }
                deserializer.deserialize_any(V)
            }
        }
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = NodeCosts;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            visit_scalars!(Ok(NodeCosts(Vec::new())));
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut costs = Vec::new();
                while let Some(item) = seq.next_element::<Item>()? {
                    if let Some(item) = item.0 {
                        costs.push(item);
                    }
                }
                Ok(NodeCosts(costs))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                drain_map(&mut map)?;
                Ok(NodeCosts(Vec::new()))
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// The `data` object: null yields no data, anything but an object is an error.
struct DataSeed;

impl<'de> DeserializeSeed<'de> for DataSeed {
    type Value = Option<PrometheusData>;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Option<PrometheusData>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a JSON object")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(None)
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Err(codec_error("expected data object"))
            }
            fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Err(codec_error("expected data object"))
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Err(codec_error("expected data object"))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Err(codec_error("expected data object"))
            }
            fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                Err(codec_error("expected data object"))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                drain_seq(&mut seq)?;
                Err(codec_error("expected data object"))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut result_type = String::new();
                let mut result_type_seen = false;
                let mut result = Vec::new();
                // "result" arriving before "resultType" cannot be decoded in one pass.
                let mut deferred: Option<Value> = None;
                while let Some(key) = map.next_key::<Key>()? {
                    match &*key.0 {
                        "resultType" => {
                            result_type = map.next_value::<LenientStr>()?.into_string();
                            result_type_seen = true;
                        }
                        "result" if result_type_seen => {
                            result = map.next_value_seed(ResultSeed {
                                result_type: &result_type,
                            })?;
                        }
                        "result" => deferred = Some(map.next_value::<Value>()?),
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                if let Some(value) = deferred {
                    result = result_from_value(&result_type, Some(&value)).map_err(codec_error)?;
                }
                Ok(Some(PrometheusData {
                    result_type,
                    result,
                }))
            }
        }
        deserializer.deserialize_any(V)
    }
}

fn timestamp_from_seconds(seconds: Option<Option<f64>>) -> Result<i64, String> {
    let seconds = seconds
        .flatten()
        .ok_or_else(|| "expected numeric timestamp".to_string())?;
    Ok((seconds * 1000.0).round() as i64)
}

/// A sample value is a string holding a float; anything else reads as zero.
fn parse_sample_value(value: &Option<Cow<'_, str>>) -> f64 {
    value
        .as_deref()
        .and_then(|value| value.parse::<f64>().ok())
        .unwrap_or(0.0)
}

type RawPair<'de> = (Option<Option<f64>>, Option<Cow<'de, str>>);

/// Reads a `[timestamp, "value"]` pair from a sequence.
fn read_pair<'de, A: SeqAccess<'de>>(seq: &mut A) -> Result<RawPair<'de>, A::Error> {
    let timestamp = seq.next_element::<LenientNumber>()?.map(|n| n.0);
    let value = seq.next_element::<LenientStr>()?.and_then(|v| v.0);
    drain_seq(seq)?;
    Ok((timestamp, value))
}

fn read_sample<'de, A: SeqAccess<'de>>(seq: &mut A) -> Result<FloatSample, A::Error> {
    let (timestamp, value) = read_pair(seq)?;
    Ok(FloatSample {
        value: parse_sample_value(&value),
        timestamp_ms: timestamp_from_seconds(timestamp).map_err(codec_error)?,
    })
}

struct ResultSeed<'a> {
    result_type: &'a str,
}

impl<'de> DeserializeSeed<'de> for ResultSeed<'_> {
    type Value = Vec<SampleStream>;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        struct V<'a>(&'a str);
        impl<'de> Visitor<'de> for V<'_> {
            type Value = Vec<SampleStream>;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("an array")
            }
            fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
                Ok(Vec::new())
            }
            fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
                Err(codec_error("expected result to contain an array"))
            }
            fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
                Err(codec_error("expected result to contain an array"))
            }
            fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
                Err(codec_error("expected result to contain an array"))
            }
            fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
                Err(codec_error("expected result to contain an array"))
            }
            fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
                Err(codec_error("expected result to contain an array"))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                drain_map(&mut map)?;
                Err(codec_error("expected result to contain an array"))
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                match self.0 {
                    "string" => {
                        let (timestamp, value) = read_pair(&mut seq)?;
                        Ok(vec![SampleStream {
                            labels: vec![LabelAdapter {
                                name: "value".to_string(),
                                value: value.map(Cow::into_owned).unwrap_or_default(),
                            }],
                            samples: vec![FloatSample {
                                value: 0.0,
                                timestamp_ms: timestamp_from_seconds(timestamp)
                                    .map_err(codec_error)?,
                            }],
                            histograms: Vec::new(),
                        }])
                    }
                    "scalar" => Ok(vec![SampleStream {
                        labels: Vec::new(),
                        samples: vec![read_sample(&mut seq)?],
                        histograms: Vec::new(),
                    }]),
                    "vector" => {
                        let mut streams = Vec::new();
                        while let Some(stream) = seq.next_element::<VectorItem>()? {
                            streams.push(stream.0);
                        }
                        Ok(streams)
                    }
                    "matrix" => {
                        let mut streams = Vec::new();
                        while let Some(stream) = seq.next_element::<MatrixItem>()? {
                            streams.push(stream.0);
                        }
                        Ok(streams)
                    }
                    other => Err(codec_error(format!("unsupported value type {other:?}"))),
                }
            }
        }
        deserializer.deserialize_any(V(self.result_type))
    }
}

/// Metric labels sorted by name; JSON objects hold each name once, so the last duplicate wins.
struct Labels(Vec<LabelAdapter>);

impl<'de> de::Deserialize<'de> for Labels {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Labels;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            visit_scalars!(Ok(Labels(Vec::new())));
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                drain_seq(&mut seq)?;
                Ok(Labels(Vec::new()))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut labels = Vec::new();
                while let Some(key) = map.next_key::<Key>()? {
                    labels.push(LabelAdapter {
                        name: key.0.into_owned(),
                        value: map.next_value::<LenientStr>()?.into_string(),
                    });
                }
                if !labels.windows(2).all(|w| w[0].name < w[1].name) {
                    labels.sort_by(|a, b| a.name.cmp(&b.name));
                    let mut deduped: Vec<LabelAdapter> = Vec::with_capacity(labels.len());
                    for label in labels {
                        match deduped.last_mut() {
                            Some(last) if last.name == label.name => *last = label,
                            _ => deduped.push(label),
                        }
                    }
                    labels = deduped;
                }
                Ok(Labels(labels))
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// `[timestamp, "value"]` pair of a vector sample's `value` field; non-arrays are ignored.
struct OptionalSample(Option<FloatSample>);

impl<'de> de::Deserialize<'de> for OptionalSample {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = OptionalSample;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            visit_scalars!(Ok(OptionalSample(None)));
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                Ok(OptionalSample(Some(read_sample(&mut seq)?)))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                drain_map(&mut map)?;
                Ok(OptionalSample(None))
            }
        }
        deserializer.deserialize_any(V)
    }
}

struct VectorItem(SampleStream);

impl<'de> de::Deserialize<'de> for VectorItem {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = VectorItem;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a vector sample object")
            }
            visit_scalars!(Err(codec_error("expected vector sample object")));
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                drain_seq(&mut seq)?;
                Err(codec_error("expected vector sample object"))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut labels = Vec::new();
                let mut sample = None;
                while let Some(key) = map.next_key::<Key>()? {
                    match &*key.0 {
                        "histogram" => {
                            if map.next_value::<NotNull>()?.0 {
                                return Err(codec_error(
                                    "cannot unmarshal native histogram from JSON",
                                ));
                            }
                        }
                        "metric" => labels = map.next_value::<Labels>()?.0,
                        "value" => sample = map.next_value::<OptionalSample>()?.0,
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(VectorItem(SampleStream {
                    labels,
                    samples: sample.into_iter().collect(),
                    histograms: Vec::new(),
                }))
            }
        }
        deserializer.deserialize_any(V)
    }
}

/// `values` of a matrix series: an array of pairs; non-arrays are ignored.
struct Values(Vec<FloatSample>);

impl<'de> de::Deserialize<'de> for Values {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct Pair(FloatSample);
        impl<'de> de::Deserialize<'de> for Pair {
            fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
                struct V;
                impl<'de> Visitor<'de> for V {
                    type Value = Pair;
                    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                        f.write_str("a sample pair")
                    }
                    visit_scalars!(Err(codec_error("expected sample pair")));
                    fn visit_map<A: MapAccess<'de>>(
                        self,
                        mut map: A,
                    ) -> Result<Self::Value, A::Error> {
                        drain_map(&mut map)?;
                        Err(codec_error("expected sample pair"))
                    }
                    fn visit_seq<A: SeqAccess<'de>>(
                        self,
                        mut seq: A,
                    ) -> Result<Self::Value, A::Error> {
                        Ok(Pair(read_sample(&mut seq)?))
                    }
                }
                deserializer.deserialize_any(V)
            }
        }
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Values;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("any value")
            }
            visit_scalars!(Ok(Values(Vec::new())));
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                let mut samples = Vec::new();
                while let Some(pair) = seq.next_element::<Pair>()? {
                    samples.push(pair.0);
                }
                Ok(Values(samples))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                drain_map(&mut map)?;
                Ok(Values(Vec::new()))
            }
        }
        deserializer.deserialize_any(V)
    }
}

struct MatrixItem(SampleStream);

impl<'de> de::Deserialize<'de> for MatrixItem {
    fn deserialize<D: de::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = MatrixItem;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("a matrix series object")
            }
            visit_scalars!(Err(codec_error("expected matrix series object")));
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
                drain_seq(&mut seq)?;
                Err(codec_error("expected matrix series object"))
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
                let mut labels = Vec::new();
                let mut samples = Vec::new();
                while let Some(key) = map.next_key::<Key>()? {
                    match &*key.0 {
                        "histograms" => {
                            if map.next_value::<NotNullOrEmptyArray>()?.0 {
                                return Err(codec_error(
                                    "cannot unmarshal native histogram from JSON",
                                ));
                            }
                        }
                        "metric" => labels = map.next_value::<Labels>()?.0,
                        "values" => samples = map.next_value::<Values>()?.0,
                        _ => {
                            map.next_value::<IgnoredAny>()?;
                        }
                    }
                }
                Ok(MatrixItem(SampleStream {
                    labels,
                    samples,
                    histograms: Vec::new(),
                }))
            }
        }
        deserializer.deserialize_any(V)
    }
}

// DOM fallback for the rare document that sends "result" before "resultType".

fn value_timestamp(value: Option<&Value>) -> Result<i64, String> {
    let seconds = value
        .and_then(Value::as_f64)
        .ok_or("expected numeric timestamp")?;
    Ok((seconds * 1000.0).round() as i64)
}

fn value_sample(pair: &[Value]) -> Result<FloatSample, String> {
    Ok(FloatSample {
        value: pair
            .get(1)
            .and_then(Value::as_str)
            .and_then(|value| value.parse::<f64>().ok())
            .unwrap_or(0.0),
        timestamp_ms: value_timestamp(pair.first())?,
    })
}

fn value_labels(value: Option<&Value>) -> Vec<LabelAdapter> {
    let mut labels = value
        .and_then(Value::as_object)
        .map(|labels| {
            labels
                .iter()
                .map(|(name, value)| LabelAdapter {
                    name: name.clone(),
                    value: value.as_str().unwrap_or_default().to_string(),
                })
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    labels.sort_by(|a, b| a.name.cmp(&b.name));
    labels
}

fn result_from_value(
    result_type: &str,
    result: Option<&Value>,
) -> Result<Vec<SampleStream>, String> {
    let items = match result {
        None | Some(Value::Null) => return Ok(Vec::new()),
        Some(Value::Array(items)) => items,
        Some(_) => return Err("expected result to contain an array".to_string()),
    };
    match result_type {
        "string" => Ok(vec![SampleStream {
            labels: vec![LabelAdapter {
                name: "value".to_string(),
                value: items
                    .get(1)
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string(),
            }],
            samples: vec![FloatSample {
                value: 0.0,
                timestamp_ms: value_timestamp(items.first())?,
            }],
            histograms: Vec::new(),
        }]),
        "scalar" => Ok(vec![SampleStream {
            labels: Vec::new(),
            samples: vec![value_sample(items)?],
            histograms: Vec::new(),
        }]),
        "vector" => items
            .iter()
            .map(|item| {
                let item = item.as_object().ok_or("expected vector sample object")?;
                if item.get("histogram").is_some_and(|v| !v.is_null()) {
                    return Err("cannot unmarshal native histogram from JSON".to_string());
                }
                let samples = match item.get("value").and_then(Value::as_array) {
                    Some(pair) => vec![value_sample(pair)?],
                    None => Vec::new(),
                };
                Ok(SampleStream {
                    labels: value_labels(item.get("metric")),
                    samples,
                    histograms: Vec::new(),
                })
            })
            .collect(),
        "matrix" => items
            .iter()
            .map(|item| {
                let item = item.as_object().ok_or("expected matrix series object")?;
                if item
                    .get("histograms")
                    .is_some_and(|v| !v.is_null() && !v.as_array().is_some_and(Vec::is_empty))
                {
                    return Err("cannot unmarshal native histogram from JSON".to_string());
                }
                let samples = match item.get("values").and_then(Value::as_array) {
                    Some(values) => values
                        .iter()
                        .map(|pair| value_sample(pair.as_array().ok_or("expected sample pair")?))
                        .collect::<Result<Vec<_>, String>>()?,
                    None => Vec::new(),
                };
                Ok(SampleStream {
                    labels: value_labels(item.get("metric")),
                    samples,
                    histograms: Vec::new(),
                })
            })
            .collect(),
        other => Err(format!("unsupported value type {other:?}")),
    }
}

// ---------------------------------------------------------------------------------------------
// Merging
// ---------------------------------------------------------------------------------------------

fn hash_labels(labels: &[LabelAdapter]) -> u64 {
    let mut hasher = Xxh3::new();
    for label in labels {
        hasher.write(label.name.as_bytes());
        hasher.write(&[0xff]);
        hasher.write(label.value.as_bytes());
        hasher.write(&[0xfe]);
    }
    hasher.finish()
}

pub fn merge_series_by_labels(streams: Vec<SampleStream>) -> Vec<SampleStream> {
    if streams.len() <= 1 {
        return streams;
    }
    let mut result: Vec<SampleStream> = Vec::with_capacity(streams.len());
    let mut table: HashTable<usize> = HashTable::with_capacity(streams.len());
    for mut stream in streams {
        let hash = hash_labels(&stream.labels);
        let found = table
            .find(hash, |&index| result[index].labels == stream.labels)
            .copied();
        let Some(index) = found else {
            let index = result.len();
            result.push(stream);
            table.insert_unique(hash, index, |&index| hash_labels(&result[index].labels));
            continue;
        };
        let entry = &mut result[index];
        let mut skip_samples = 0;
        if let (Some(existing), Some(incoming)) = (entry.samples.last(), stream.samples.first()) {
            if existing.timestamp_ms == incoming.timestamp_ms {
                skip_samples = 1;
            } else if existing.timestamp_ms > incoming.timestamp_ms {
                let newest = existing.timestamp_ms;
                stream.samples.retain(|sample| sample.timestamp_ms > newest);
            }
        }
        let mut skip_histograms = 0;
        if let (Some(existing), Some(incoming)) =
            (entry.histograms.last(), stream.histograms.first())
        {
            if existing.timestamp_ms == incoming.timestamp_ms {
                skip_histograms = 1;
            } else if existing.timestamp_ms > incoming.timestamp_ms {
                let newest = existing.timestamp_ms;
                stream
                    .histograms
                    .retain(|histogram| histogram.timestamp_ms > newest);
            }
        }
        entry.samples.extend(stream.samples.drain(skip_samples..));
        entry
            .histograms
            .extend(stream.histograms.drain(skip_histograms..));
    }
    let sorted = result
        .windows(2)
        .all(|w| compare_label_adapters(&w[0].labels, &w[1].labels) <= 0);
    if !sorted {
        result.sort_by(|a, b| compare_label_adapters(&a.labels, &b.labels).cmp(&0));
    }
    result
}

pub fn header_json(headers: &[PrometheusHeader]) -> Value {
    json!(headers
        .iter()
        .map(|header| (header.name.clone(), header.values.clone()))
        .collect::<BTreeMap<_, _>>())
}

#[cfg(test)]
#[allow(dead_code)]
mod legacy {
    use std::collections::HashMap;

    use mimir_proto::compat::{
        compare_label_adapters, from_label_adapters_to_key_string, LabelAdapter,
    };
    use mimir_proto::cortexpb::{FloatHistogram, FloatSample};
    use mimir_proto::queryrangepb::{
        NodeQueryCost, PrometheusData, PrometheusResponse, SampleStream,
    };
    use serde_json::{json, Map, Value};

    use super::super::roundtrip::{PrometheusLabelsResponse, PrometheusSeriesResponse};

    pub fn encode_query_response(resp: &PrometheusResponse) -> Result<Vec<u8>, String> {
        encode_value(query_response_to_json(resp)?)
    }

    pub fn decode_query_response(bytes: &[u8]) -> Result<PrometheusResponse, String> {
        let value: Value = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
        query_response_from_json(&value)
    }

    pub fn encode_labels_response(resp: &PrometheusLabelsResponse) -> Result<Vec<u8>, String> {
        let mut value = Map::new();
        value.insert("status".to_string(), json!(resp.status));
        value.insert("data".to_string(), json!(resp.data));
        insert_optional_string(&mut value, "errorType", &resp.error_type);
        insert_optional_string(&mut value, "error", &resp.error);
        insert_optional_vec(&mut value, "warnings", &resp.warnings);
        insert_optional_vec(&mut value, "infos", &resp.infos);
        encode_value(Value::Object(value))
    }

    pub fn decode_labels_response(bytes: &[u8]) -> Result<PrometheusLabelsResponse, String> {
        let value: Value = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
        let obj = value.as_object().ok_or("expected JSON object")?;
        Ok(PrometheusLabelsResponse {
            status: string_field(obj, "status"),
            data: obj
                .get("data")
                .and_then(Value::as_array)
                .map(|values| {
                    values
                        .iter()
                        .filter_map(|value| value.as_str().map(str::to_string))
                        .collect()
                })
                .unwrap_or_default(),
            error_type: string_field(obj, "errorType"),
            error: string_field(obj, "error"),
            headers: Vec::new(),
            warnings: string_vec(obj, "warnings"),
            infos: string_vec(obj, "infos"),
        })
    }

    pub fn encode_series_response(resp: &PrometheusSeriesResponse) -> Result<Vec<u8>, String> {
        let mut value = Map::new();
        value.insert("status".to_string(), json!(resp.status));
        value.insert(
            "data".to_string(),
            Value::Array(
                resp.data
                    .iter()
                    .map(|series| {
                        Value::Object(
                            series
                                .iter()
                                .map(|(name, value)| (name.clone(), json!(value)))
                                .collect(),
                        )
                    })
                    .collect(),
            ),
        );
        insert_optional_string(&mut value, "errorType", &resp.error_type);
        insert_optional_string(&mut value, "error", &resp.error);
        insert_optional_vec(&mut value, "warnings", &resp.warnings);
        insert_optional_vec(&mut value, "infos", &resp.infos);
        encode_value(Value::Object(value))
    }

    pub fn decode_series_response(bytes: &[u8]) -> Result<PrometheusSeriesResponse, String> {
        let value: Value = serde_json::from_slice(bytes).map_err(|err| err.to_string())?;
        let obj = value.as_object().ok_or("expected JSON object")?;
        let data = obj
            .get("data")
            .and_then(Value::as_array)
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_object)
                    .map(|item| {
                        item.iter()
                            .filter_map(|(key, value)| {
                                value.as_str().map(|value| (key.clone(), value.to_string()))
                            })
                            .collect::<HashMap<_, _>>()
                    })
                    .collect()
            })
            .unwrap_or_default();
        Ok(PrometheusSeriesResponse {
            status: string_field(obj, "status"),
            data,
            error_type: string_field(obj, "errorType"),
            error: string_field(obj, "error"),
            headers: Vec::new(),
            warnings: string_vec(obj, "warnings"),
            infos: string_vec(obj, "infos"),
        })
    }

    fn encode_value(value: Value) -> Result<Vec<u8>, String> {
        let mut out = Vec::new();
        write_go_ordered(&mut out, &value, JsonObjectKind::Struct)?;
        out.push(b'\n');
        Ok(out)
    }

    /// Go encodes the response models as structs (fields in declaration order) and label sets as
    /// sorted maps; serde_json's `Map` is always sorted, so struct objects are reordered here.
    #[derive(Clone, Copy, PartialEq, Eq)]
    enum JsonObjectKind {
        Struct,
        Map,
    }

    const GO_FIELD_ORDER: &[&str] = &[
        "status",
        "data",
        "errorType",
        "error",
        "warnings",
        "infos",
        "nodeCost",
        "nodeId",
        "samplesRead",
        "resultType",
        "result",
        "metric",
        "value",
        "values",
        "histogram",
        "histograms",
        "count",
        "sum",
        "buckets",
    ];

    fn write_go_ordered(
        out: &mut Vec<u8>,
        value: &Value,
        kind: JsonObjectKind,
    ) -> Result<(), String> {
        match value {
            Value::Object(map) => {
                let mut fields: Vec<(&String, &Value)> = map.iter().collect();
                if kind == JsonObjectKind::Struct {
                    fields.sort_by_key(|(key, _)| {
                        GO_FIELD_ORDER
                            .iter()
                            .position(|field| field == key)
                            .unwrap_or(GO_FIELD_ORDER.len())
                    });
                }
                out.push(b'{');
                for (i, (key, child)) in fields.into_iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    serde_json::to_writer(&mut *out, key).map_err(|err| err.to_string())?;
                    out.push(b':');
                    let child_kind = match (kind, key.as_str(), child) {
                        (JsonObjectKind::Map, _, _) | (_, "metric", _) => JsonObjectKind::Map,
                        (_, "data", Value::Array(_)) => JsonObjectKind::Map,
                        _ => JsonObjectKind::Struct,
                    };
                    write_go_ordered(out, child, child_kind)?;
                }
                out.push(b'}');
            }
            Value::Array(items) => {
                out.push(b'[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(b',');
                    }
                    write_go_ordered(out, item, kind)?;
                }
                out.push(b']');
            }
            other => serde_json::to_writer(&mut *out, other).map_err(|err| err.to_string())?,
        }
        Ok(())
    }

    fn query_response_to_json(resp: &PrometheusResponse) -> Result<Value, String> {
        let mut value = Map::new();
        value.insert("status".to_string(), json!(resp.status));
        if let Some(data) = &resp.data {
            value.insert("data".to_string(), prometheus_data_to_json(data)?);
        }
        insert_optional_string(&mut value, "errorType", &resp.error_type);
        insert_optional_string(&mut value, "error", &resp.error);
        insert_optional_vec(&mut value, "warnings", &resp.warnings);
        insert_optional_vec(&mut value, "infos", &resp.infos);
        if !resp.node_cost.is_empty() {
            value.insert(
            "nodeCost".to_string(),
            Value::Array(
                resp.node_cost
                    .iter()
                    .map(|cost| json!({"nodeId": cost.node_id, "samplesRead": cost.samples_read}))
                    .collect(),
            ),
        );
        }
        Ok(Value::Object(value))
    }

    fn query_response_from_json(value: &Value) -> Result<PrometheusResponse, String> {
        let obj = value.as_object().ok_or("expected JSON object")?;
        let data = match obj.get("data") {
            None | Some(Value::Null) => None,
            Some(data) => Some(prometheus_data_from_json(data)?),
        };
        Ok(PrometheusResponse {
            status: string_field(obj, "status"),
            data,
            error_type: string_field(obj, "errorType"),
            error: string_field(obj, "error"),
            headers: Vec::new(),
            warnings: string_vec(obj, "warnings"),
            infos: string_vec(obj, "infos"),
            node_cost: obj
                .get("nodeCost")
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(Value::as_object)
                        .map(|item| NodeQueryCost {
                            node_id: item.get("nodeId").and_then(Value::as_i64).unwrap_or(0),
                            samples_read: item
                                .get("samplesRead")
                                .and_then(Value::as_i64)
                                .unwrap_or(0),
                        })
                        .collect()
                })
                .unwrap_or_default(),
        })
    }

    fn prometheus_data_to_json(data: &PrometheusData) -> Result<Value, String> {
        let result = match data.result_type.as_str() {
            "string" => {
                let stream = data.result.first().ok_or("string response has no stream")?;
                let sample = stream
                    .samples
                    .first()
                    .ok_or("string response has no sample")?;
                let label = stream
                    .labels
                    .iter()
                    .find(|label| label.name == "value")
                    .ok_or("string response has no value label")?;
                json!([timestamp_json(sample.timestamp_ms), label.value])
            }
            "scalar" => {
                let stream = data.result.first().ok_or("scalar response has no stream")?;
                let sample = stream
                    .samples
                    .first()
                    .ok_or("scalar response has no sample")?;
                json!([
                    timestamp_json(sample.timestamp_ms),
                    format_float(sample.value)
                ])
            }
            "vector" => Value::Array(
                data.result
                    .iter()
                    .map(|stream| {
                        let mut item = Map::new();
                        item.insert("metric".to_string(), labels_to_json(&stream.labels));
                        if let Some(sample) = stream.samples.first() {
                            item.insert(
                                "value".to_string(),
                                json!([
                                    timestamp_json(sample.timestamp_ms),
                                    format_float(sample.value)
                                ]),
                            );
                        } else if let Some(pair) = stream.histograms.first() {
                            item.insert(
                                "histogram".to_string(),
                                json!([
                                    timestamp_json(pair.timestamp_ms),
                                    histogram_to_json(pair.histogram.as_ref())?
                                ]),
                            );
                        }
                        Ok::<_, String>(Value::Object(item))
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            "matrix" => Value::Array(
                data.result
                    .iter()
                    .map(|stream| {
                        let mut item = Map::new();
                        item.insert("metric".to_string(), labels_to_json(&stream.labels));
                        if !stream.samples.is_empty() {
                            item.insert(
                                "values".to_string(),
                                Value::Array(
                                    stream
                                        .samples
                                        .iter()
                                        .map(|sample| {
                                            json!([
                                                timestamp_json(sample.timestamp_ms),
                                                format_float(sample.value)
                                            ])
                                        })
                                        .collect(),
                                ),
                            );
                        }
                        if !stream.histograms.is_empty() {
                            item.insert(
                                "histograms".to_string(),
                                Value::Array(
                                    stream
                                        .histograms
                                        .iter()
                                        .map(|pair| {
                                            Ok::<_, String>(json!([
                                                timestamp_json(pair.timestamp_ms),
                                                histogram_to_json(pair.histogram.as_ref())?
                                            ]))
                                        })
                                        .collect::<Result<Vec<_>, _>>()?,
                                ),
                            );
                        }
                        Ok::<_, String>(Value::Object(item))
                    })
                    .collect::<Result<Vec<_>, _>>()?,
            ),
            other => return Err(format!("can't marshal prometheus result type '{other}'")),
        };
        Ok(json!({"resultType": data.result_type, "result": result}))
    }

    fn prometheus_data_from_json(value: &Value) -> Result<PrometheusData, String> {
        let obj = value.as_object().ok_or("expected data object")?;
        let result_type = string_field(obj, "resultType");
        let result = match obj.get("result") {
            None | Some(Value::Null) => Vec::new(),
            Some(Value::Array(items)) => match result_type.as_str() {
                "string" => vec![SampleStream {
                    labels: vec![LabelAdapter {
                        name: "value".to_string(),
                        value: items
                            .get(1)
                            .and_then(Value::as_str)
                            .unwrap_or_default()
                            .to_string(),
                    }],
                    samples: vec![FloatSample {
                        value: 0.0,
                        timestamp_ms: parse_timestamp(items.first())?,
                    }],
                    histograms: Vec::new(),
                }],
                "scalar" => vec![SampleStream {
                    labels: Vec::new(),
                    samples: vec![FloatSample {
                        value: items
                            .get(1)
                            .and_then(Value::as_str)
                            .and_then(|value| value.parse::<f64>().ok())
                            .unwrap_or(0.0),
                        timestamp_ms: parse_timestamp(items.first())?,
                    }],
                    histograms: Vec::new(),
                }],
                "vector" => items
                    .iter()
                    .map(|item| {
                        let item = item.as_object().ok_or("expected vector sample object")?;
                        if item.get("histogram").is_some_and(|v| !v.is_null()) {
                            return Err("cannot unmarshal native histogram from JSON".to_string());
                        }
                        let labels = json_labels(item.get("metric"));
                        let samples = item
                            .get("value")
                            .and_then(Value::as_array)
                            .map(|pair| {
                                Ok::<Vec<FloatSample>, String>(vec![FloatSample {
                                    value: pair
                                        .get(1)
                                        .and_then(Value::as_str)
                                        .and_then(|value| value.parse::<f64>().ok())
                                        .unwrap_or(0.0),
                                    timestamp_ms: parse_timestamp(pair.first())?,
                                }])
                            })
                            .transpose()?
                            .unwrap_or_default();
                        Ok(SampleStream {
                            labels,
                            samples,
                            histograms: Vec::new(),
                        })
                    })
                    .collect::<Result<Vec<_>, String>>()?,
                "matrix" => items
                    .iter()
                    .map(|item| {
                        let item = item.as_object().ok_or("expected matrix series object")?;
                        if item.get("histograms").is_some_and(|v| {
                            !v.is_null() && !v.as_array().is_some_and(Vec::is_empty)
                        }) {
                            return Err("cannot unmarshal native histogram from JSON".to_string());
                        }
                        let samples = item
                            .get("values")
                            .and_then(Value::as_array)
                            .map(|values| {
                                values
                                    .iter()
                                    .map(|pair| {
                                        let pair = pair.as_array().ok_or("expected sample pair")?;
                                        Ok(FloatSample {
                                            value: pair
                                                .get(1)
                                                .and_then(Value::as_str)
                                                .and_then(|value| value.parse::<f64>().ok())
                                                .unwrap_or(0.0),
                                            timestamp_ms: parse_timestamp(pair.first())?,
                                        })
                                    })
                                    .collect::<Result<Vec<_>, String>>()
                            })
                            .transpose()?
                            .unwrap_or_default();
                        Ok(SampleStream {
                            labels: json_labels(item.get("metric")),
                            samples,
                            histograms: Vec::new(),
                        })
                    })
                    .collect::<Result<Vec<_>, String>>()?,
                other => return Err(format!("unsupported value type {other:?}")),
            },
            Some(_) => return Err("expected result to contain an array".to_string()),
        };
        Ok(PrometheusData {
            result_type,
            result,
        })
    }

    fn labels_to_json(labels: &[LabelAdapter]) -> Value {
        Value::Object(
            labels
                .iter()
                .map(|label| (label.name.clone(), json!(label.value)))
                .collect(),
        )
    }

    fn json_labels(value: Option<&Value>) -> Vec<LabelAdapter> {
        let mut labels = value
            .and_then(Value::as_object)
            .map(|labels| {
                labels
                    .iter()
                    .map(|(name, value)| LabelAdapter {
                        name: name.clone(),
                        value: value.as_str().unwrap_or_default().to_string(),
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        labels.sort_by(|a, b| a.name.cmp(&b.name));
        labels
    }

    fn histogram_to_json(histogram: Option<&FloatHistogram>) -> Result<Value, String> {
        use mimir_tsdb::chunkenc::{histogram_model, HistogramSpan};

        let h = histogram.ok_or("missing native histogram")?;
        if !histogram_model::is_valid_schema(h.schema) {
            return Err(format!("invalid native histogram schema {}", h.schema));
        }
        let custom = histogram_model::is_custom_buckets_schema(h.schema);
        if custom && (!h.negative_spans.is_empty() || h.zero_count > 0.0) {
            return Err("unexpected negative or zero bucket in custom histogram".to_string());
        }
        let spans = |source: &[mimir_proto::cortexpb::BucketSpan], count: usize| {
            let mut index = 0_i64;
            let mut remaining = count;
            let mut spans = Vec::with_capacity(source.len());
            for (i, span) in source.iter().enumerate() {
                remaining = remaining
                    .checked_sub(span.length as usize)
                    .ok_or("histogram span exceeds bucket count")?;
                index += i64::from(span.offset);
                // Leave room for the iterator's adjacent-boundary and end-sentinel indices.
                if index <= i64::from(i32::MIN) || ((custom || i != 0) && span.offset < 0) {
                    return Err("invalid histogram span offset");
                }
                index += i64::from(span.length);
                if index >= i64::from(i32::MAX)
                    || (custom && index > h.custom_values.len() as i64 + 1)
                {
                    return Err("histogram span index out of range");
                }
                spans.push(HistogramSpan {
                    offset: span.offset,
                    length: span.length,
                });
            }
            if remaining != 0 {
                return Err("histogram bucket count exceeds spans");
            }
            Ok(spans)
        };
        let model = histogram_model::FloatHistogram {
            schema: h.schema,
            zero_count: h.zero_count,
            zero_threshold: h.zero_threshold,
            positive_spans: spans(&h.positive_spans, h.positive_buckets.len())?,
            negative_spans: spans(&h.negative_spans, h.negative_buckets.len())?,
            positive_buckets: h.positive_buckets.clone(),
            negative_buckets: h.negative_buckets.clone(),
            custom_values: h.custom_values.clone(),
            ..Default::default()
        };
        let buckets: Vec<_> = model
            .all_bucket_iter()
            .filter(|b| b.count != 0.0)
            .map(|b| {
                let bounds = match (b.lower_inclusive, b.upper_inclusive) {
                    (false, true) => 0,
                    (true, false) => 1,
                    (false, false) => 2,
                    (true, true) => 3,
                };
                json!([
                    bounds,
                    format_float(b.lower),
                    format_float(b.upper),
                    format_float(b.count)
                ])
            })
            .collect();
        let mut value = json!({"count": format_float(h.count), "sum": format_float(h.sum)});
        if !buckets.is_empty() {
            value["buckets"] = Value::Array(buckets);
        }
        Ok(value)
    }

    pub fn timestamp_json(timestamp_ms: i64) -> Value {
        let negative = timestamp_ms < 0;
        let absolute = timestamp_ms.unsigned_abs();
        let seconds = absolute / 1000;
        let fraction = absolute % 1000;
        let mut formatted = String::new();
        if negative {
            formatted.push('-');
        }
        formatted.push_str(&seconds.to_string());
        if fraction != 0 {
            formatted.push('.');
            // jsonutil.MarshalTimestamp always writes exactly three digits.
            formatted.push_str(&format!("{fraction:03}"));
        }
        match serde_json::from_str(&formatted) {
            Ok(value) => value,
            Err(_) => Value::from(timestamp_ms as f64 / 1000.0),
        }
    }

    fn parse_timestamp(value: Option<&Value>) -> Result<i64, String> {
        let seconds = value
            .and_then(Value::as_f64)
            .ok_or("expected numeric timestamp")?;
        Ok((seconds * 1000.0).round() as i64)
    }

    pub fn format_float(value: f64) -> String {
        if value == f64::INFINITY {
            return "+Inf".to_string();
        }
        if value == f64::NEG_INFINITY {
            return "-Inf".to_string();
        }
        if value.is_nan() {
            return "NaN".to_string();
        }
        if value != 0.0 && !(1e-6..1e21).contains(&value.abs()) {
            let scientific = mimir_common::go_float::shortest_exp(value);
            if let Some((mantissa, exponent)) = scientific.split_once('e') {
                if let Ok(exponent) = exponent.parse::<i32>() {
                    return format!("{mantissa}e{exponent:+03}");
                }
            }
        }
        mimir_common::go_float::shortest(value)
    }

    fn string_field(value: &Map<String, Value>, name: &str) -> String {
        value
            .get(name)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string()
    }

    fn string_vec(value: &Map<String, Value>, name: &str) -> Vec<String> {
        value
            .get(name)
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(|value| value.as_str().map(str::to_string))
                    .collect()
            })
            .unwrap_or_default()
    }

    fn insert_optional_string(value: &mut Map<String, Value>, name: &str, input: &str) {
        if !input.is_empty() {
            value.insert(name.to_string(), json!(input));
        }
    }

    fn insert_optional_vec(value: &mut Map<String, Value>, name: &str, input: &[String]) {
        if !input.is_empty() {
            value.insert(name.to_string(), json!(input));
        }
    }

    pub fn merge_series_by_labels(streams: Vec<SampleStream>) -> Vec<SampleStream> {
        let mut merged: HashMap<Vec<u8>, SampleStream> = HashMap::new();
        for mut stream in streams {
            let key = from_label_adapters_to_key_string(&stream.labels);
            let entry = merged.entry(key).or_insert_with(|| SampleStream {
                labels: stream.labels.clone(),
                samples: Vec::new(),
                histograms: Vec::new(),
            });
            if let (Some(existing), Some(incoming)) = (entry.samples.last(), stream.samples.first())
            {
                if existing.timestamp_ms == incoming.timestamp_ms {
                    stream.samples.remove(0);
                } else if existing.timestamp_ms > incoming.timestamp_ms {
                    stream
                        .samples
                        .retain(|sample| sample.timestamp_ms > existing.timestamp_ms);
                }
            }
            if let (Some(existing), Some(incoming)) =
                (entry.histograms.last(), stream.histograms.first())
            {
                if existing.timestamp_ms == incoming.timestamp_ms {
                    stream.histograms.remove(0);
                } else if existing.timestamp_ms > incoming.timestamp_ms {
                    stream
                        .histograms
                        .retain(|histogram| histogram.timestamp_ms > existing.timestamp_ms);
                }
            }
            entry.samples.extend(stream.samples);
            entry.histograms.extend(stream.histograms);
        }
        let mut result = merged.into_values().collect::<Vec<_>>();
        result.sort_by(|a, b| compare_label_adapters(&a.labels, &b.labels).cmp(&0));
        result
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mimir_proto::cortexpb::{BucketSpan, FloatHistogramPair};

    fn next(seed: &mut u64) -> u64 {
        *seed = seed
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        *seed >> 11
    }

    fn quoted(value: f64) -> Vec<u8> {
        let mut out = Vec::new();
        write_float_quoted(&mut out, value);
        out
    }

    fn timestamp(value: i64) -> Vec<u8> {
        let mut out = Vec::new();
        write_timestamp_ms(&mut out, value);
        out
    }

    fn labels(pairs: &[(&str, &str)]) -> Vec<LabelAdapter> {
        pairs
            .iter()
            .map(|(name, value)| LabelAdapter {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect()
    }

    fn stream(
        label_pairs: &[(&str, &str)],
        samples: &[(i64, f64)],
        histograms: Vec<FloatHistogramPair>,
    ) -> SampleStream {
        SampleStream {
            labels: labels(label_pairs),
            samples: samples
                .iter()
                .map(|(timestamp_ms, value)| FloatSample {
                    value: *value,
                    timestamp_ms: *timestamp_ms,
                })
                .collect(),
            histograms,
        }
    }

    fn response(result_type: &str, result: Vec<SampleStream>) -> PrometheusResponse {
        PrometheusResponse {
            status: "success".to_string(),
            data: Some(PrometheusData {
                result_type: result_type.to_string(),
                result,
            }),
            ..Default::default()
        }
    }

    fn histogram() -> FloatHistogram {
        FloatHistogram {
            count: 12.5,
            sum: 33.25,
            schema: 0,
            zero_threshold: 0.001,
            zero_count: 2.0,
            positive_spans: vec![
                BucketSpan {
                    offset: 0,
                    length: 2,
                },
                BucketSpan {
                    offset: 1,
                    length: 1,
                },
            ],
            positive_buckets: vec![1.0, 3.5, 2.0],
            negative_spans: vec![BucketSpan {
                offset: 0,
                length: 1,
            }],
            negative_buckets: vec![4.0],
            ..Default::default()
        }
    }

    fn histogram_pair(timestamp_ms: i64, histogram: Option<FloatHistogram>) -> FloatHistogramPair {
        FloatHistogramPair {
            histogram,
            timestamp_ms,
        }
    }

    /// Output must be the shortest round-tripping decimal; it may differ from `legacy` (Rust
    /// Display) only on exact halfway ties, where Go (Ryu) rounds to even.
    fn assert_go_float(value: f64, label: &str) {
        let got = String::from_utf8(quoted(value)).unwrap();
        let expected = format!("\"{}\"", legacy::format_float(value));
        if got == expected {
            return;
        }
        let (g, e) = (got.trim_matches('"'), expected.trim_matches('"'));
        assert_eq!(g.len(), e.len(), "{label}: {got} vs {expected}");
        assert!(!g.contains('e') && !g.ends_with(".0"), "{label}: {got}");
        assert_eq!(
            g.parse::<f64>().unwrap().to_bits(),
            value.to_bits(),
            "{label}: {got}"
        );
        let (gl, el) = (g.as_bytes()[g.len() - 1], e.as_bytes()[e.len() - 1]);
        assert_eq!(
            g.as_bytes()[..g.len() - 1],
            e.as_bytes()[..e.len() - 1],
            "{label}: {got} vs {expected}"
        );
        assert!(
            gl.abs_diff(el) == 1 && (gl - b'0').is_multiple_of(2),
            "{label}: tie not round-to-even: {got} vs {expected}"
        );
    }

    #[test]
    fn tie_rounds_to_even_like_go() {
        assert_eq!(
            quoted(-f64::from_bits(0x4304_019c_c79b_3d7a)),
            b"\"-703909051197359.2\""
        );
        assert_eq!(quoted(0.125), b"\"0.125\"");
        assert_eq!(quoted(3.25), b"\"3.25\"");
    }

    #[test]
    fn float_formatting_matches_format_float() {
        let fixed = [
            0.0,
            -0.0,
            1.0,
            -1.0,
            42.0,
            100.0,
            0.5,
            -0.5,
            1.5,
            123456.789,
            0.1 + 0.2,
            1e-7,
            1e-6,
            1e-5,
            9.99e-5,
            1e-4,
            1.5e-4,
            1e15,
            1e16,
            1.2345e16,
            9007199254740991.0,
            9007199254740992.0,
            9007199254740994.0,
            1234567890123456.0,
            1e21,
            1e22,
            -1e22,
            f64::MAX,
            f64::MIN,
            f64::MIN_POSITIVE,
            5e-324,
            f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        for value in fixed {
            assert_go_float(value, &format!("{value:?}"));
        }
        assert_eq!(quoted(-0.0), b"\"-0\"");
        assert_eq!(quoted(f64::NAN), b"\"NaN\"");
        assert_eq!(quoted(f64::INFINITY), b"\"+Inf\"");
        assert_eq!(quoted(f64::NEG_INFINITY), b"\"-Inf\"");
    }

    #[test]
    fn float_formatting_matches_format_float_randomized() {
        let mut seed = 42;
        for _ in 0..300_000 {
            let bits = next(&mut seed) << 11 ^ next(&mut seed);
            let value = f64::from_bits(bits);
            assert_go_float(value, &format!("bits {bits:#x}"));
        }
        for _ in 0..300_000 {
            let mantissa = (next(&mut seed) % 100_000_000) as f64;
            let scale = 10f64.powi((next(&mut seed) % 24) as i32 - 12);
            let value = mantissa * scale;
            for value in [value, -value] {
                assert_go_float(value, &format!("{value:?}"));
            }
        }
    }

    #[test]
    fn float_formatting_matches_format_float_in_fast_range() {
        let mut seed = 1234;
        for _ in 0..1_500_000 {
            let width = 1 + next(&mut seed) % 53;
            let bits = next(&mut seed) & ((1u64 << width) - 1);
            let shift = (next(&mut seed) % 70) as i32 - 10;
            let value = bits as f64 * 2f64.powi(-shift);
            for value in [value, -value] {
                assert_go_float(value, &format!("{value:?}"));
            }
        }
        for _ in 0..1_000_000 {
            let exponent = 1023 - 14 + next(&mut seed) % 64;
            let bits = exponent << 52 | (next(&mut seed) & ((1 << 52) - 1));
            let value = f64::from_bits(bits);
            assert_go_float(value, &format!("{value:?}"));
        }
    }

    #[test]
    fn timestamp_formatting() {
        let expected = [
            (0, "0"),
            (1000, "1"),
            (100, "0.100"),
            (50, "0.050"),
            (5, "0.005"),
            (120, "0.120"),
            (1500, "1.500"),
            (-100, "-0.100"),
            (-5, "-0.005"),
            (-1500, "-1.500"),
            (-2000, "-2"),
            (1_700_000_000_123, "1700000000.123"),
        ];
        for (value, text) in expected {
            assert_eq!(
                String::from_utf8(timestamp(value)).unwrap(),
                text,
                "{value}"
            );
        }
    }

    #[test]
    fn timestamp_formatting_matches_exact_decimal() {
        fn expected(value: i64) -> Vec<u8> {
            let mut out = Vec::new();
            let absolute = value.unsigned_abs();
            if value < 0 {
                out.push(b'-');
            }
            out.extend_from_slice((absolute / 1000).to_string().as_bytes());
            let fraction = absolute % 1000;
            if fraction != 0 {
                out.push(b'.');
                out.extend_from_slice(format!("{fraction:03}").as_bytes());
            }
            out
        }

        let mut seed = 7;
        let mut values = vec![
            i64::MIN,
            i64::MAX,
            i64::MIN + 1,
            999_999_999_999_999,
            1_000_000_000_000_000,
            1_000_000_000_000_001,
            -1_000_000_000_000_123,
            9_007_199_254_740_993,
        ];
        for _ in 0..200_000 {
            let magnitude = 10i64.pow((next(&mut seed) % 19) as u32);
            values.push((next(&mut seed) as i64) % magnitude);
            values.push(-((next(&mut seed) as i64) % magnitude));
        }
        for value in values {
            assert_eq!(timestamp(value), expected(value), "{value}");
        }
    }

    #[test]
    fn json_string_escaping_matches_jsoniter() {
        let cases: Vec<(&str, &[u8])> = vec![
            ("", b"\"\""),
            ("plain", b"\"plain\""),
            ("quo\"te back\\slash", b"\"quo\\\"te back\\\\slash\""),
            (
                "ctl \u{0}\u{1}\u{8}\u{9}\u{a}\u{c}\u{d}\u{1f}\u{7f} end",
                "\"ctl \\u0000\\u0001\\u0008\\t\\n\\u000c\\r\\u001f\u{7f} end\"".as_bytes(),
            ),
            (
                "héllo wörld ✓ \u{1F600}",
                "\"héllo wörld ✓ \u{1F600}\"".as_bytes(),
            ),
            ("<tag> & <b>", b"\"<tag> & <b>\""),
            ("a\u{2028}b\u{2029}c", "\"a\u{2028}b\u{2029}c\"".as_bytes()),
        ];
        for (text, expected) in cases {
            let mut out = Vec::new();
            write_json_string(&mut out, text);
            assert_eq!(out, expected, "{text:?}");
        }
    }

    fn query_fixtures() -> Vec<PrometheusResponse> {
        let mut with_extras = response(
            "matrix",
            vec![stream(
                &[("b", "2"), ("a", "1")],
                &[(1000, 1.0)],
                Vec::new(),
            )],
        );
        with_extras.error_type = "execution".to_string();
        with_extras.error = "boom \"quoted\"\n".to_string();
        with_extras.warnings = vec!["w1".to_string(), "w\u{1}2".to_string()];
        with_extras.infos = vec!["i1".to_string()];
        with_extras.node_cost = vec![
            NodeQueryCost {
                node_id: 1,
                samples_read: 42,
            },
            NodeQueryCost {
                node_id: -2,
                samples_read: 0,
            },
        ];
        let mut errored = PrometheusResponse {
            status: "error".to_string(),
            error_type: "bad_data".to_string(),
            error: "nope".to_string(),
            ..Default::default()
        };
        errored.warnings = vec!["x".to_string()];
        vec![
            response(
                "scalar",
                vec![stream(&[], &[(1_700_000_000_123, 2.5)], Vec::new())],
            ),
            response(
                "string",
                vec![stream(
                    &[("value", "hé\"llo\n")],
                    &[(1500, 0.0)],
                    Vec::new(),
                )],
            ),
            response(
                "vector",
                vec![
                    stream(
                        &[("z", "9"), ("__name__", "up"), ("job", "a\\b")],
                        &[(-1500, f64::NAN)],
                        Vec::new(),
                    ),
                    stream(&[("a", "1")], &[(50, 1e22)], Vec::new()),
                    stream(&[], &[(5, f64::NEG_INFINITY)], Vec::new()),
                    stream(&[("dup", "1"), ("dup", "2")], &[(0, -0.0)], Vec::new()),
                    stream(&[("only", "labels")], &[], Vec::new()),
                ],
            ),
            response(
                "vector",
                vec![stream(
                    &[("h", "1")],
                    &[],
                    vec![histogram_pair(2500, Some(histogram()))],
                )],
            ),
            response(
                "matrix",
                vec![
                    stream(
                        &[("b", "1"), ("a", "2")],
                        &[(1000, 1.0), (2000, 0.1), (3000, 1e-7), (4050, 123456.789)],
                        vec![histogram_pair(5000, Some(histogram()))],
                    ),
                    stream(
                        &[("c", "3")],
                        &[],
                        vec![histogram_pair(1, Some(histogram()))],
                    ),
                    stream(&[("d", "4")], &[], Vec::new()),
                ],
            ),
            response("matrix", Vec::new()),
            with_extras,
            errored,
            PrometheusResponse {
                status: "success".to_string(),
                ..Default::default()
            },
        ]
    }

    #[test]
    fn encode_query_response_matches_legacy() {
        for resp in query_fixtures() {
            let actual = encode_query_response(&resp).unwrap();
            let expected = legacy::encode_query_response(&resp).unwrap();
            // The legacy DOM encoder cannot preserve Go jsonutil.MarshalTimestamp's
            // fixed three fractional digits (a JSON number 1.500 is reserialized
            // as 1.5). Exact timestamp bytes are asserted separately; here we
            // compare the semantic JSON produced by both encoders.
            assert_eq!(
                serde_json::from_slice::<Value>(&actual).unwrap(),
                serde_json::from_slice::<Value>(&expected).unwrap(),
                "{resp:?}"
            );
        }
    }

    #[test]
    fn encode_query_response_errors_match_legacy() {
        let invalid_schema = FloatHistogram {
            schema: 100,
            ..histogram()
        };
        let custom_with_negative = FloatHistogram {
            schema: -53,
            custom_values: vec![1.0, 2.0, 3.0],
            ..histogram()
        };
        let too_many_buckets = FloatHistogram {
            positive_buckets: vec![1.0; 9],
            ..histogram()
        };
        let too_few_buckets = FloatHistogram {
            positive_buckets: vec![1.0],
            ..histogram()
        };
        let negative_offset = FloatHistogram {
            positive_spans: vec![
                BucketSpan {
                    offset: 0,
                    length: 2,
                },
                BucketSpan {
                    offset: -1,
                    length: 1,
                },
            ],
            ..histogram()
        };
        let mut cases = vec![
            response("bogus", Vec::new()),
            response("string", Vec::new()),
            response("string", vec![stream(&[("value", "x")], &[], Vec::new())]),
            response(
                "string",
                vec![stream(&[("other", "x")], &[(1, 0.0)], Vec::new())],
            ),
            response("scalar", Vec::new()),
            response("scalar", vec![stream(&[], &[], Vec::new())]),
        ];
        for histogram in [
            None,
            Some(invalid_schema),
            Some(custom_with_negative),
            Some(too_many_buckets),
            Some(too_few_buckets),
            Some(negative_offset),
        ] {
            cases.push(response(
                "vector",
                vec![stream(
                    &[("a", "1")],
                    &[],
                    vec![histogram_pair(1, histogram.clone())],
                )],
            ));
            cases.push(response(
                "matrix",
                vec![stream(
                    &[("a", "1")],
                    &[],
                    vec![histogram_pair(1, histogram)],
                )],
            ));
        }
        for resp in cases {
            let new = encode_query_response(&resp);
            assert_eq!(new, legacy::encode_query_response(&resp), "{resp:?}");
        }
        assert_eq!(
            encode_query_response(&response("bogus", Vec::new())),
            Err("can't marshal prometheus result type 'bogus'".to_string())
        );
        assert_eq!(
            encode_query_response(&response(
                "vector",
                vec![stream(&[], &[], vec![histogram_pair(1, None)])]
            )),
            Err("missing native histogram".to_string())
        );
    }

    #[test]
    fn nan_zero_count_is_no_zero_bucket() {
        let custom = FloatHistogram {
            count: f64::NAN,
            sum: f64::NAN,
            schema: -53,
            zero_count: f64::NAN,
            custom_values: vec![1.0, 5.0],
            positive_spans: vec![BucketSpan {
                offset: 0,
                length: 3,
            }],
            positive_buckets: vec![f64::NAN; 3],
            ..Default::default()
        };
        let mut out = Vec::new();
        write_histogram(&mut out, Some(&custom)).unwrap();
        assert_eq!(
            String::from_utf8(out).unwrap(),
            r#"{"count":"NaN","sum":"NaN","buckets":[[3,"-Inf","1","NaN"],[0,"1","5","NaN"],[0,"5","+Inf","NaN"]]}"#
        );

        let exponential = FloatHistogram {
            zero_count: f64::NAN,
            ..histogram()
        };
        let mut out = Vec::new();
        write_histogram(&mut out, Some(&exponential)).unwrap();
        let out = String::from_utf8(out).unwrap();
        assert!(!out.contains("NaN"), "{out}");
    }

    #[test]
    fn query_response_round_trips() {
        let resp = response(
            "matrix",
            vec![
                stream(
                    &[("a", "2"), ("b", "1")],
                    &[(1000, 1.0), (2000, 0.1), (3500, -4.25)],
                    Vec::new(),
                ),
                stream(&[("c", "x\"y")], &[(0, 0.0)], Vec::new()),
            ],
        );
        let bytes = encode_query_response(&resp).unwrap();
        assert_eq!(bytes.last(), Some(&b'\n'));
        assert_eq!(decode_query_response(&bytes).unwrap(), resp);

        let vector = response(
            "vector",
            vec![stream(&[("a", "1")], &[(1_000_500, 7.0)], Vec::new())],
        );
        let bytes = encode_query_response(&vector).unwrap();
        assert_eq!(decode_query_response(&bytes).unwrap(), vector);

        let scalar = response("scalar", vec![stream(&[], &[(1000, 3.5)], Vec::new())]);
        let bytes = encode_query_response(&scalar).unwrap();
        assert_eq!(decode_query_response(&bytes).unwrap(), scalar);
    }

    fn assert_decode_matches_legacy(input: &str) {
        assert_eq!(
            format!("{:?}", decode_query_response(input.as_bytes())),
            format!("{:?}", legacy::decode_query_response(input.as_bytes())),
            "{input}"
        );
    }

    #[test]
    fn decode_query_response_matches_legacy() {
        for resp in query_fixtures() {
            let bytes = encode_query_response(&resp).unwrap_or_default();
            assert_decode_matches_legacy(&String::from_utf8(bytes).unwrap());
        }
        let inputs = [
            "",
            "   ",
            "{",
            "[]",
            "5",
            "\"x\"",
            "null",
            "true",
            "{} x",
            "{}",
            "{\"status\":1,\"warnings\":[1,\"a\",null,[\"b\"]],\"infos\":\"nope\"}",
            "{\"status\":\"success\",\"data\":null}",
            "{\"status\":\"success\",\"data\":5}",
            "{\"status\":\"success\",\"data\":[]}",
            "{\"status\":\"success\",\"data\":\"s\"}",
            "{\"status\":\"success\",\"data\":{}}",
            "{\"data\":{\"result\":[[1,\"2\"]],\"resultType\":\"scalar\"}}",
            "{\"data\":{\"result\":[[1,\"2\"]],\"resultType\":\"bogus\"}}",
            "{\"data\":{\"result\":[[1,\"2\"]]}}",
            "{\"data\":{\"result\":5,\"resultType\":\"scalar\"}}",
            "{\"data\":{\"result\":5}}",
            "{\"data\":{\"result\":null,\"resultType\":\"bogus\"}}",
            "{\"data\":{\"resultType\":\"bogus\",\"result\":null}}",
            "{\"data\":{\"resultType\":\"bogus\",\"result\":[]}}",
            "{\"data\":{\"resultType\":\"scalar\",\"result\":5}}",
            "{\"data\":{\"resultType\":\"scalar\",\"result\":{}}}",
            "{\"data\":{\"resultType\":\"scalar\",\"result\":[]}}",
            "{\"data\":{\"resultType\":\"scalar\",\"result\":[\"x\",\"1\"]}}",
            "{\"data\":{\"resultType\":\"scalar\",\"result\":[1.5,\"+Inf\"]}}",
            "{\"data\":{\"resultType\":\"scalar\",\"result\":[1.0005,\"NaN\"]}}",
            "{\"data\":{\"resultType\":\"scalar\",\"result\":[1,2,3]}}",
            "{\"data\":{\"resultType\":\"scalar\",\"result\":[1,\"abc\"]}}",
            "{\"data\":{\"resultType\":\"scalar\",\"result\":[-1.5,\"1\\u0032\"]}}",
            "{\"data\":{\"resultType\":\"string\",\"result\":[1.5,\"he\\\"llo\"]}}",
            "{\"data\":{\"resultType\":\"string\",\"result\":[1.5,5]}}",
            "{\"data\":{\"resultType\":\"string\",\"result\":[1.5]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":5}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[5]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[[]]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{}]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{\"b\":\"1\",\"a\":\"2\"},\"value\":[1,\"3\"]}]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{\"b\":\"1\",\"a\":\"2\",\"b\":\"9\"},\"value\":[1,\"3\"]}]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":{\"a\":5,\"c\":null,\"b\":{\"x\":[1]}},\"value\":[1,\"3\"]}]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":[1],\"value\":7}]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{\"metric\":null,\"value\":null}]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{\"value\":[]}]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{\"value\":[\"a\",\"1\"]}]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{\"histogram\":null,\"value\":[1,\"1\"]}]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{\"histogram\":[1,{}]}]}}",
            "{\"data\":{\"resultType\":\"vector\",\"result\":[{\"histogram\":false}]}}",
            "{\"data\":{\"resultType\":\"matrix\",\"result\":[{\"metric\":{\"a\":\"1\"},\"values\":[[1,\"1\"],[2,\"2\"]]}]}}",
            "{\"data\":{\"resultType\":\"matrix\",\"result\":[{\"metric\":{\"a\":\"1\"},\"values\":[[1,\"1\"],5]}]}}",
            "{\"data\":{\"resultType\":\"matrix\",\"result\":[{\"metric\":{\"a\":\"1\"},\"values\":[{}]}]}}",
            "{\"data\":{\"resultType\":\"matrix\",\"result\":[{\"values\":5}]}}",
            "{\"data\":{\"resultType\":\"matrix\",\"result\":[{\"values\":null,\"histograms\":null}]}}",
            "{\"data\":{\"resultType\":\"matrix\",\"result\":[{\"histograms\":[]}]}}",
            "{\"data\":{\"resultType\":\"matrix\",\"result\":[{\"histograms\":[[1,{}]]}]}}",
            "{\"data\":{\"resultType\":\"matrix\",\"result\":[{\"histograms\":{}}]}}",
            "{\"data\":{\"resultType\":\"matrix\",\"result\":[\"x\"]}}",
            "{\"data\":{\"resultType\":\"matrix\",\"result\":[{\"values\":[[1,\"1\"]]}],\"extra\":[1,{\"a\":2}]},\"unknown\":{\"x\":[]}}",
            "{\"nodeCost\":[{\"nodeId\":1,\"samplesRead\":2},{\"nodeId\":1.5,\"samplesRead\":\"3\"},4,null,{\"nodeId\":18446744073709551615}]}",
            "{\"nodeCost\":5}",
            "{\"nodeCost\":{}}",
            "{\"status\":\"a\",\"status\":\"b\",\"error\":\"e\",\"errorType\":\"t\"}",
            "{\"st\\u0061tus\":\"esc\"}",
        ];
        for input in inputs {
            assert_decode_matches_legacy(input);
        }
    }

    #[test]
    fn decode_reports_unmodified_messages() {
        assert_eq!(
            decode_query_response(b"[]"),
            Err("expected JSON object".to_string())
        );
        assert_eq!(
            decode_query_response(b"{\"data\":5}"),
            Err("expected data object".to_string())
        );
        assert_eq!(
            decode_query_response(
                b"{\"data\":{\"resultType\":\"vector\",\"result\":[{\"histogram\":[1]}]}}"
            ),
            Err("cannot unmarshal native histogram from JSON".to_string())
        );
        assert_eq!(
            decode_query_response(b"{\"data\":{\"resultType\":\"vector\",\"result\":{}}}"),
            Err("expected result to contain an array".to_string())
        );
        assert_eq!(
            decode_query_response(b"{\"data\":{\"resultType\":\"x\",\"result\":[]}}"),
            Err("unsupported value type \"x\"".to_string())
        );
    }

    #[test]
    fn decode_handles_result_before_result_type() {
        let decoded = decode_query_response(
            b"{\"data\":{\"result\":[{\"metric\":{\"a\":\"1\"},\"values\":[[1,\"2\"]]}],\"resultType\":\"matrix\"}}",
        )
        .unwrap();
        let data = decoded.data.unwrap();
        assert_eq!(data.result_type, "matrix");
        assert_eq!(data.result[0].samples[0].value, 2.0);
    }

    #[test]
    fn labels_response_matches_legacy() {
        let responses = [
            PrometheusLabelsResponse::default(),
            PrometheusLabelsResponse {
                status: "success".to_string(),
                data: vec!["a".to_string(), "b\"\n".to_string(), String::new()],
                ..Default::default()
            },
            PrometheusLabelsResponse {
                status: "error".to_string(),
                data: Vec::new(),
                error_type: "bad_data".to_string(),
                error: "e".to_string(),
                headers: Vec::new(),
                warnings: vec!["w".to_string()],
                infos: vec!["i".to_string(), "j".to_string()],
            },
        ];
        for resp in &responses {
            let bytes = encode_labels_response(resp).unwrap();
            assert_eq!(bytes, legacy::encode_labels_response(resp).unwrap());
            assert_eq!(
                format!("{:?}", decode_labels_response(&bytes)),
                format!("{:?}", legacy::decode_labels_response(&bytes))
            );
            let decoded = decode_labels_response(&bytes).unwrap();
            assert_eq!(decoded.data, resp.data);
            assert_eq!(decoded.warnings, resp.warnings);
        }
        for input in [
            "[]",
            "",
            "{\"data\":[1,\"a\",null,[\"b\"]],\"status\":3}",
            "{\"data\":{}}",
            "{\"data\":\"x\",\"warnings\":[\"w\"]}",
            "{\"extra\":[1,2],\"data\":[\"z\"]}",
        ] {
            assert_eq!(
                format!("{:?}", decode_labels_response(input.as_bytes())),
                format!("{:?}", legacy::decode_labels_response(input.as_bytes())),
                "{input}"
            );
        }
    }

    #[test]
    fn series_response_matches_legacy() {
        let make = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        let responses = [
            PrometheusSeriesResponse::default(),
            PrometheusSeriesResponse {
                status: "success".to_string(),
                data: vec![
                    make(&[("b", "2"), ("a", "1"), ("__name__", "up"), ("z", "q\"")]),
                    make(&[]),
                    make(&[("only", "one")]),
                ],
                warnings: vec!["w".to_string()],
                error_type: "t".to_string(),
                error: "e".to_string(),
                ..Default::default()
            },
        ];
        for resp in &responses {
            let bytes = encode_series_response(resp).unwrap();
            assert_eq!(bytes, legacy::encode_series_response(resp).unwrap());
            assert_eq!(
                format!("{:?}", decode_series_response(&bytes).map(|r| r.data.len())),
                format!(
                    "{:?}",
                    legacy::decode_series_response(&bytes).map(|r| r.data.len())
                )
            );
            let decoded = decode_series_response(&bytes).unwrap();
            assert_eq!(decoded.data, resp.data);
        }
        for input in [
            "[]",
            "{\"data\":[{\"a\":\"1\",\"b\":2,\"c\":null},5,\"x\",[1],{}]}",
            "{\"data\":{}}",
            "{\"data\":null,\"status\":\"ok\"}",
        ] {
            let new = decode_series_response(input.as_bytes()).map(|r| (r.status, r.data));
            let old = legacy::decode_series_response(input.as_bytes()).map(|r| (r.status, r.data));
            assert_eq!(new, old, "{input}");
        }
    }

    fn assert_merge_matches_legacy(streams: Vec<SampleStream>) {
        assert_eq!(
            merge_series_by_labels(streams.clone()),
            legacy::merge_series_by_labels(streams)
        );
    }

    #[test]
    fn merge_series_by_labels_matches_legacy() {
        assert_merge_matches_legacy(Vec::new());
        assert_merge_matches_legacy(vec![stream(
            &[("a", "1")],
            &[(1, 1.0), (2, 2.0)],
            Vec::new(),
        )]);
        assert_merge_matches_legacy(vec![
            stream(&[("b", "1")], &[(1, 1.0), (2, 2.0)], Vec::new()),
            stream(&[("a", "1")], &[(5, 1.0)], Vec::new()),
            stream(&[("b", "1")], &[(2, 9.0), (3, 3.0)], Vec::new()),
            stream(&[("a", "1")], &[(4, 7.0), (5, 8.0), (6, 9.0)], Vec::new()),
            stream(
                &[("a", "2")],
                &[],
                vec![histogram_pair(1, Some(histogram()))],
            ),
            stream(
                &[("a", "2")],
                &[],
                vec![
                    histogram_pair(1, Some(histogram())),
                    histogram_pair(2, Some(histogram())),
                ],
            ),
            stream(&[("a", "2")], &[(10, 1.0)], Vec::new()),
            stream(&[], &[(1, 1.0)], Vec::new()),
            stream(&[("a", "1"), ("b", "2")], &[(1, 1.0)], Vec::new()),
            stream(&[("a", "1")], &[(9, 1.0)], Vec::new()),
        ]);
    }

    #[test]
    fn merge_series_by_labels_matches_legacy_randomized() {
        let mut seed = 99;
        for _ in 0..300 {
            let count = (next(&mut seed) % 40) as usize;
            let mut streams = Vec::new();
            for _ in 0..count {
                let a = format!("{}", next(&mut seed) % 6);
                let b = format!("{}", next(&mut seed) % 3);
                let start = (next(&mut seed) % 50) as i64;
                let len = (next(&mut seed) % 6) as i64;
                let samples: Vec<(i64, f64)> =
                    (0..len).map(|i| (start + i, (start + i) as f64)).collect();
                let histograms = if next(&mut seed).is_multiple_of(4) {
                    (0..len)
                        .map(|i| histogram_pair(start + i, Some(histogram())))
                        .collect()
                } else {
                    Vec::new()
                };
                streams.push(stream(&[("a", &a), ("b", &b)], &samples, histograms));
            }
            assert_merge_matches_legacy(streams);
        }
    }
}
