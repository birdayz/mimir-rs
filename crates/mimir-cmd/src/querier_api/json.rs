//! Ported from github.com/prometheus/prometheus/web/api/v1/json_codec.go,
//! github.com/prometheus/prometheus/util/jsonutil/marshal.go and
//! github.com/prometheus/prometheus/promql/value.go (JSON wire encoding of query results).

use mimir_common::go_float;
use mimir_storage::series::Labels;
use mimir_tsdb::chunkenc::FloatHistogram;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Escape {
    /// jsoniter `ConfigCompatibleWithStandardLibrary` (Prometheus API codec).
    Jsoniter,
    /// `encoding/json` with HTML escaping (`json.Marshal`).
    Std,
    /// `encoding/json` encoder with `SetEscapeHTML(false)`.
    StdNoHtml,
}

pub(crate) fn write_string(out: &mut String, s: &str, escape: Escape) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let html = escape != Escape::StdNoHtml;
    out.push('"');
    let bytes = s.as_bytes();
    let mut start = 0;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        let special = b < 0x20
            || b == b'"'
            || b == b'\\'
            || (html && (b == b'<' || b == b'>' || b == b'&'))
            || b >= 0x80;
        if !special {
            i += 1;
            continue;
        }
        if b >= 0x80 {
            let ch = s[i..].chars().next().unwrap_or('\u{fffd}');
            let len = ch.len_utf8();
            let rep = match ch {
                '\u{2028}' => "\\u2028",
                '\u{2029}' => "\\u2029",
                _ => {
                    i += len;
                    continue;
                }
            };
            out.push_str(&s[start..i]);
            out.push_str(rep);
            i += len;
            start = i;
            continue;
        }
        out.push_str(&s[start..i]);
        match b {
            b'"' => out.push_str("\\\""),
            b'\\' => out.push_str("\\\\"),
            b'\n' => out.push_str("\\n"),
            b'\r' => out.push_str("\\r"),
            b'\t' => out.push_str("\\t"),
            0x8 if escape != Escape::Jsoniter => out.push_str("\\b"),
            0xc if escape != Escape::Jsoniter => out.push_str("\\f"),
            _ => push_u00(out, b, HEX),
        }
        i += 1;
        start = i;
    }
    out.push_str(&s[start..]);
    out.push('"');
}

fn push_u00(out: &mut String, b: u8, hex: &[u8; 16]) {
    out.push_str("\\u00");
    out.push(hex[(b >> 4) as usize] as char);
    out.push(hex[(b & 0xf) as usize] as char);
}

pub(crate) fn string(s: &str, escape: Escape) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    write_string(&mut out, s, escape);
    out
}

/// Go `strconv.FormatFloat(f, 'f', -1, 64)`.
pub(crate) fn format_float_f(f: f64) -> String {
    if let Some(special) = special_float(f) {
        return special.to_string();
    }
    go_float::shortest(f)
}

/// Go `strconv.FormatFloat(f, 'e', -1, 64)`.
pub(crate) fn format_float_e(f: f64) -> String {
    if let Some(special) = special_float(f) {
        return special.to_string();
    }
    let s = go_float::shortest_exp(f);
    let (mantissa, exp) = s.split_once('e').unwrap_or((s.as_str(), "0"));
    let (sign, digits) = match exp.strip_prefix('-') {
        Some(rest) => ('-', rest),
        None => ('+', exp),
    };
    if digits.len() < 2 {
        format!("{mantissa}e{sign}0{digits}")
    } else {
        format!("{mantissa}e{sign}{digits}")
    }
}

fn special_float(f: f64) -> Option<&'static str> {
    if f.is_nan() {
        Some("NaN")
    } else if f == f64::INFINITY {
        Some("+Inf")
    } else if f == f64::NEG_INFINITY {
        Some("-Inf")
    } else {
        None
    }
}

fn push_u64(out: &mut String, mut n: u64) {
    let mut buf = [0u8; 20];
    let mut pos = buf.len();
    loop {
        pos -= 1;
        buf[pos] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.push_str(std::str::from_utf8(&buf[pos..]).unwrap_or("0"));
}

/// `jsonutil.MarshalFloat`: quoted, `'f'` format unless the magnitude needs `'e'`.
pub(crate) fn write_marshal_float(out: &mut String, f: f64) {
    use std::fmt::Write;
    out.push('"');
    if let Some(special) = special_float(f) {
        out.push_str(special);
    } else if f == 0.0 {
        out.push_str(if f.is_sign_negative() { "-0" } else { "0" });
    } else {
        let abs = f.abs();
        if abs < 1e-6 || abs >= 1e21 {
            out.push_str(&format_float_e(f));
        } else if f.fract() == 0.0 && abs < 9_007_199_254_740_992.0 {
            if f < 0.0 {
                out.push('-');
            }
            push_u64(out, abs as u64);
        } else {
            let start = out.len();
            let _ = write!(out, "{f}");
            go_float::round_tie_to_even(out, start, f);
        }
    }
    out.push('"');
}

/// `jsonutil.MarshalTimestamp`: milliseconds rendered as seconds with up to three decimals.
pub(crate) fn write_timestamp(out: &mut String, t: i64) {
    let abs = t.unsigned_abs();
    if t < 0 {
        out.push('-');
    }
    push_u64(out, abs / 1000);
    let fraction = abs % 1000;
    if fraction != 0 {
        out.push('.');
        out.push((b'0' + (fraction / 100) as u8) as char);
        out.push((b'0' + (fraction / 10 % 10) as u8) as char);
        out.push((b'0' + (fraction % 10) as u8) as char);
    }
}

/// `encoding/json` float encoding (`float64` values in `json.Marshal`).
pub(crate) fn std_float(f: f64) -> Result<String, String> {
    mimir_common::logging::go_format_float_json(f)
        .ok_or_else(|| format!("json: unsupported value: {}", format_float_f(f)))
}

pub(crate) fn write_labels(out: &mut String, labels: &Labels, escape: Escape) {
    out.push('{');
    for (idx, (name, value)) in labels.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_string(out, name, escape);
        out.push(':');
        write_string(out, value, escape);
    }
    out.push('}');
}

pub(crate) fn write_prom_labels(
    out: &mut String,
    labels: &mimir_proto::compat::PromLabels,
    escape: Escape,
) {
    out.push('{');
    for (idx, l) in labels.labels.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_string(out, &l.name, escape);
        out.push(':');
        write_string(out, &l.value, escape);
    }
    out.push('}');
}

pub(crate) fn write_label_pairs(out: &mut String, pairs: &[(String, String)], escape: Escape) {
    out.push('{');
    for (idx, (name, value)) in pairs.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_string(out, name, escape);
        out.push(':');
        write_string(out, value, escape);
    }
    out.push('}');
}

/// `jsonutil.MarshalHistogram`.
pub(crate) fn write_histogram(out: &mut String, h: &FloatHistogram) {
    out.push_str("{\"count\":");
    write_marshal_float(out, h.count);
    out.push_str(",\"sum\":");
    write_marshal_float(out, h.sum);
    let mut found = false;
    for bucket in h.all_bucket_iter() {
        if bucket.count == 0.0 {
            continue;
        }
        out.push(',');
        if !found {
            out.push_str("\"buckets\":[");
        }
        found = true;
        let boundaries = match (bucket.lower_inclusive, bucket.upper_inclusive) {
            (true, true) => 3,
            (true, false) => 1,
            (false, true) => 0,
            (false, false) => 2,
        };
        out.push('[');
        out.push((b'0' + boundaries as u8) as char);
        out.push(',');
        write_marshal_float(out, bucket.lower);
        out.push(',');
        write_marshal_float(out, bucket.upper);
        out.push(',');
        write_marshal_float(out, bucket.count);
        out.push(']');
    }
    if found {
        out.push(']');
    }
    out.push('}');
}

pub(crate) fn write_fpoint(out: &mut String, t: i64, f: f64) {
    out.push('[');
    write_timestamp(out, t);
    out.push(',');
    write_marshal_float(out, f);
    out.push(']');
}

pub(crate) fn write_hpoint(out: &mut String, t: i64, h: &FloatHistogram) {
    out.push('[');
    write_timestamp(out, t);
    out.push(',');
    write_histogram(out, h);
    out.push(']');
}

/// `marshalSampleJSON`.
pub(crate) fn write_sample(
    out: &mut String,
    metric: &Labels,
    t: i64,
    f: f64,
    h: Option<&FloatHistogram>,
) {
    out.push_str("{\"metric\":");
    write_labels(out, metric, Escape::Jsoniter);
    match h {
        None => {
            out.push_str(",\"value\":");
            write_fpoint(out, t, f);
        }
        Some(h) => {
            out.push_str(",\"histogram\":");
            write_hpoint(out, t, h);
        }
    }
    out.push('}');
}

/// `marshalSeriesJSON`.
pub(crate) fn write_series<'a>(
    out: &mut String,
    metric: &Labels,
    floats: impl ExactSizeIterator<Item = (i64, f64)>,
    histograms: impl ExactSizeIterator<Item = (i64, &'a FloatHistogram)>,
) {
    out.push_str("{\"metric\":");
    write_labels(out, metric, Escape::Jsoniter);
    if floats.len() > 0 {
        out.push_str(",\"values\":[");
        for (idx, (t, f)) in floats.enumerate() {
            if idx > 0 {
                out.push(',');
            }
            write_fpoint(out, t, f);
        }
        out.push(']');
    }
    if histograms.len() > 0 {
        out.push_str(",\"histograms\":[");
        for (idx, (t, h)) in histograms.enumerate() {
            if idx > 0 {
                out.push(',');
            }
            write_hpoint(out, t, h);
        }
        out.push(']');
    }
    out.push('}');
}

/// `promql.Scalar.MarshalJSON`.
pub(crate) fn scalar(t: i64, v: f64) -> Result<String, String> {
    let ts = std_float(t as f64 / 1000.0)?;
    Ok(format!(
        "[{ts},{}]",
        string(&format_float_f(v), Escape::Std)
    ))
}

/// `promql.String.MarshalJSON`.
pub(crate) fn string_value(t: i64, v: &str) -> Result<String, String> {
    let ts = std_float(t as f64 / 1000.0)?;
    Ok(format!("[{ts},{}]", string(v, Escape::Std)))
}

/// `v1.Response` success envelope (`status`, `data`, `warnings`, `infos`).
pub(crate) fn success_envelope(data: &str, warnings: &[String], infos: &[String]) -> String {
    let mut out = String::with_capacity(data.len() + 32);
    out.push_str("{\"status\":\"success\",\"data\":");
    out.push_str(data);
    write_string_list_field(&mut out, "warnings", warnings);
    write_string_list_field(&mut out, "infos", infos);
    out.push('}');
    out
}

/// `warnings` / `infos` fields plus the closing brace of the success envelope.
pub(crate) fn write_envelope_tail(out: &mut String, warnings: &[String], infos: &[String]) {
    write_string_list_field(out, "warnings", warnings);
    write_string_list_field(out, "infos", infos);
    out.push('}');
}

fn write_string_list_field(out: &mut String, key: &str, values: &[String]) {
    if values.is_empty() {
        return;
    }
    out.push_str(",\"");
    out.push_str(key);
    out.push_str("\":[");
    for (idx, value) in values.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_string(out, value, Escape::Jsoniter);
    }
    out.push(']');
}

/// `v1.Response` error envelope written by `respondError`.
pub(crate) fn error_envelope(error_type: &str, error: &str) -> String {
    let mut out = String::with_capacity(error.len() + 48);
    out.push_str("{\"status\":\"error\",\"errorType\":");
    write_string(&mut out, error_type, Escape::Jsoniter);
    out.push_str(",\"error\":");
    write_string(&mut out, error, Escape::Jsoniter);
    out.push('}');
    out
}

pub(crate) fn string_array(values: &[String], escape: Escape) -> String {
    let mut out = String::from("[");
    for (idx, value) in values.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        write_string(&mut out, value, escape);
    }
    out.push(']');
    out
}

/// `annotations.AsStrings` truncation: at most `max` entries plus an "omitted" summary.
pub(crate) fn cap_annotations(mut values: Vec<String>, max: usize, kind: &str) -> Vec<String> {
    if max > 0 && values.len() > max {
        let skipped = values.len() - max;
        values.truncate(max);
        values.push(format!("{skipped} more {kind} annotations omitted"));
    }
    values
}
