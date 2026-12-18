//! Shared label, fingerprint and time helpers.
//!
//! Fingerprints match Prometheus's xxhash64-based model fingerprint so alert
//! identity is stable across Alertmanager-compatible implementations.

use crate::alertspb::AlertConfigDesc;
use chrono::{DateTime, SecondsFormat, Utc};
use std::collections::BTreeMap;

pub type LabelSet = BTreeMap<String, String>;
pub type Annotations = BTreeMap<String, String>;

/// Go `regexp.QuoteMeta`: escapes only the 14 Go regexp metacharacters
/// `\.+*?()|[]{}^$`. Unlike Rust's `regex::escape`, it leaves `-`, `#`,
/// `&` and `~` untouched.
pub fn go_quote_meta(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for c in value.chars() {
        if matches!(
            c,
            '\\' | '.' | '+' | '*' | '?' | '(' | ')' | '|' | '[' | ']' | '{' | '}' | '^' | '$'
        ) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

pub fn labels_to_pairs(labels: &LabelSet) -> Vec<(String, String)> {
    labels.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
}
pub fn label_value<'a>(labels: &'a LabelSet, name: &str) -> &'a str {
    labels.get(name).map(String::as_str).unwrap_or("")
}

const P1: u64 = 11400714785074694791;
const P2: u64 = 14029467366897019727;
const P3: u64 = 1609587929392839161;
const P4: u64 = 9650029242287828579;
const P5: u64 = 2870177450012600261;
fn round(acc: u64, input: u64) -> u64 {
    acc.wrapping_add(input.wrapping_mul(P2))
        .rotate_left(31)
        .wrapping_mul(P1)
}
fn merge(acc: u64, val: u64) -> u64 {
    let val = round(0, val);
    (acc ^ val).wrapping_mul(P1).wrapping_add(P4)
}
/// XXH64 with seed 0, matching the hash used by Prometheus labels.
pub fn xxh64(bytes: &[u8]) -> u64 {
    let mut i = 0usize;
    let mut h;
    if bytes.len() >= 32 {
        let (mut v1, mut v2, mut v3, mut v4) =
            (P1.wrapping_add(P2), P2, 0u64, 0u64.wrapping_sub(P1));
        while i + 32 <= bytes.len() {
            v1 = round(
                v1,
                u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap_or_default()),
            );
            i += 8;
            v2 = round(
                v2,
                u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap_or_default()),
            );
            i += 8;
            v3 = round(
                v3,
                u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap_or_default()),
            );
            i += 8;
            v4 = round(
                v4,
                u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap_or_default()),
            );
            i += 8;
        }
        h = v1
            .rotate_left(1)
            .wrapping_add(v2.rotate_left(7))
            .wrapping_add(v3.rotate_left(12))
            .wrapping_add(v4.rotate_left(18));
        h = merge(h, v1);
        h = merge(h, v2);
        h = merge(h, v3);
        h = merge(h, v4);
    } else {
        h = P5;
    }
    h = h.wrapping_add(bytes.len() as u64);
    while i + 8 <= bytes.len() {
        let k = round(
            0,
            u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap_or_default()),
        );
        h ^= k;
        h = h.rotate_left(27).wrapping_mul(P1).wrapping_add(P4);
        i += 8;
    }
    if i + 4 <= bytes.len() {
        h ^= (u32::from_le_bytes(bytes[i..i + 4].try_into().unwrap_or_default()) as u64)
            .wrapping_mul(P1);
        h = h.rotate_left(23).wrapping_mul(P2).wrapping_add(P3);
        i += 4;
    }
    while i < bytes.len() {
        h ^= (bytes[i] as u64).wrapping_mul(P5);
        h = h.rotate_left(11).wrapping_mul(P1);
        i += 1;
    }
    h ^= h >> 33;
    h = h.wrapping_mul(P2);
    h ^= h >> 29;
    h = h.wrapping_mul(P3);
    h ^= h >> 32;
    h
}
fn labels_hash_bytes(labels: &LabelSet) -> Vec<u8> {
    let mut b = Vec::new();
    for (k, v) in labels {
        b.extend_from_slice(k.as_bytes());
        b.push(0xff);
        b.extend_from_slice(v.as_bytes());
        b.push(0xff);
    }
    b
}
/// Go `strconv.Quote`.
pub fn go_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{7}' => out.push_str("\\a"),
            '\u{8}' => out.push_str("\\b"),
            '\u{c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{b}' => out.push_str("\\v"),
            c if is_go_print(c) => out.push(c),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32));
            }
            c if (c as u32) < 0x10000 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push_str(&format!("\\U{:08x}", c as u32)),
        }
    }
    out.push('"');
    out
}

/// Go `strconv.IsPrint`: exact for ASCII; outside ASCII rejects controls,
/// separators and the common format characters.
fn is_go_print(c: char) -> bool {
    if c.is_ascii() {
        return (' '..='~').contains(&c);
    }
    let cp = c as u32;
    !(c.is_control()
        || c.is_whitespace()
        || cp == 0x00ad
        || (0x0600..=0x0605).contains(&cp)
        || cp == 0x061c
        || cp == 0x06dd
        || cp == 0x070f
        || (0x200b..=0x200f).contains(&cp)
        || (0x202a..=0x202e).contains(&cp)
        || (0x2060..=0x206f).contains(&cp)
        || cp == 0xfeff
        || (0xfff9..=0xfffb).contains(&cp)
        || (0xe000..=0xf8ff).contains(&cp))
}

pub fn labels_hash(labels: &LabelSet) -> u64 {
    xxh64(&labels_hash_bytes(labels))
}
pub fn labels_to_signature(labels: &LabelSet) -> u64 {
    labels_hash(labels)
}
pub fn fingerprint(labels: &LabelSet) -> u64 {
    labels_hash(labels)
}
pub fn fingerprint_hex(labels: &LabelSet) -> String {
    format!("{:016x}", fingerprint(labels))
}
pub fn config_fingerprint(desc: &AlertConfigDesc) -> u64 {
    let mut b = Vec::new();
    b.extend_from_slice(desc.user.as_bytes());
    b.push(0xff);
    b.extend_from_slice(desc.raw_config.as_bytes());
    for t in &desc.templates {
        b.extend_from_slice(t.filename.as_bytes());
        b.push(0xff);
        b.extend_from_slice(t.body.as_bytes());
        b.push(0xff);
    }
    xxh64(&b)
}
pub fn parse_time_rfc3339(s: &str) -> Result<DateTime<Utc>, String> {
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| e.to_string())
}
pub fn format_time_rfc3339(t: &DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, true)
}
fn go_fraction(t: &DateTime<Utc>) -> String {
    let n = t.timestamp_subsec_nanos();
    if n == 0 {
        return String::new();
    }
    format!(".{}", format!("{n:09}").trim_end_matches('0'))
}

/// Go `time.Time.MarshalJSON` (RFC3339Nano) for a UTC time.
pub fn go_time_json(t: &DateTime<Utc>) -> String {
    format!("{}{}Z", t.format("%Y-%m-%dT%H:%M:%S"), go_fraction(t))
}

/// Go `time.Time.String` for a UTC time without a monotonic reading.
pub fn go_time_string(t: &DateTime<Utc>) -> String {
    format!(
        "{}{} +0000 UTC",
        t.format("%Y-%m-%d %H:%M:%S"),
        go_fraction(t)
    )
}

/// Go's zero `time.Time` (0001-01-01T00:00:00Z).
pub fn go_zero_time() -> DateTime<Utc> {
    chrono::NaiveDate::from_ymd_opt(1, 1, 1)
        .and_then(|d| d.and_hms_opt(0, 0, 0))
        .map(|t| t.and_utc())
        .unwrap_or(DateTime::<Utc>::MIN_UTC)
}

/// True iff `t` equals Go's zero `time.Time` (0001-01-01T00:00:00Z),
/// distinct from the Unix epoch (1970-01-01T00:00:00Z).
pub fn is_go_zero_time(t: DateTime<Utc>) -> bool {
    t == go_zero_time()
}

pub fn format_time_millis(t: &DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Millis, false)
}
pub fn contains_templating(s: &str) -> bool {
    s.contains("{{") && s.contains("}}")
}
pub fn truncate_string(s: &str, max: usize) -> String {
    if s.chars().count() <= max {
        s.into()
    } else {
        s.chars().take(max).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fingerprint_stable() {
        let l = LabelSet::from([("a".into(), "b".into()), ("c".into(), "d".into())]);
        assert_eq!(fingerprint(&l), fingerprint(&l.clone()));
        assert_ne!(fingerprint(&l), 0);
    }
    #[test]
    fn xxh_known_vectors() {
        assert_eq!(xxh64(b""), 0xef46db3751d8e999);
        assert_eq!(xxh64(b"a"), 0xd24ec4f1a98c6e5b);
    }
}
