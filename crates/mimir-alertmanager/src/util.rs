//! Shared label, fingerprint and time helpers.
//!
//! Fingerprints match Prometheus's xxhash64-based model fingerprint so alert
//! identity is stable across Alertmanager-compatible implementations.

use crate::alertspb::AlertConfigDesc;
use chrono::{DateTime, SecondsFormat, Utc};
use std::collections::BTreeMap;

pub type LabelSet = BTreeMap<String, String>;
pub type Annotations = BTreeMap<String, String>;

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
