//! JSON helpers for Prometheus model time and label serialization.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/chunk/json_helpers.go.

use mimir_tsdb::labels::Labels;

/// Decodes `model.Time` using the exact rule from `decodeModelTime`:
/// the JSON number is interpreted as float64 seconds and converted to
/// milliseconds by truncating `f * 1000`.
pub fn decode_model_time(seconds: f64) -> i64 {
    let value = seconds * 1000.0;
    if value.is_nan() || value >= i64::MAX as f64 || value <= i64::MIN as f64 {
        return i64::MIN;
    }
    value as i64
}

/// Encodes `model.Time` (milliseconds) exactly like Go's
/// `encodeModelTime`: integer seconds with a zero-padded millisecond
/// fraction, without converting through a float.
pub fn encode_model_time(ms: i64) -> String {
    let negative = ms < 0;
    let t = ms.wrapping_abs();
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    out.push_str(&(t / 1000).to_string());
    let fraction = t % 1000;
    if fraction != 0 {
        out.push('.');
        if fraction < 100 {
            out.push('0');
        }
        if fraction < 10 {
            out.push('0');
        }
        out.push_str(&fraction.to_string());
    }
    out
}

/// Go `decodeLabels`: JSON object is converted to sorted labels. The
/// `Labels` serde implementation already sorts on deserialization.
pub fn decode_labels_json(json: &str) -> Result<Labels, serde_json::Error> {
    serde_json::from_str(json)
}

/// Go `modelTimeIsEmpty` is always false.
pub const fn model_time_is_empty() -> bool {
    false
}
