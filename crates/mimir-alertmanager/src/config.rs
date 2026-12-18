//! Alertmanager configuration loading and validation.
//!
//! Mirrors the YAML surface of Prometheus Alertmanager's config package:
//! strict keys, receiver defaults, route validation, classic matchers and the
//! newer UTF-8 matcher syntax. The original input is retained for Mimir.

use crate::timeinterval::TimeInterval as Interval;
use regex::Regex;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::time::Duration;

pub use mimir_config::duration::{format_go_duration, GoDuration};

pub const SECRET_TOKEN: &str = "<secret>";

/// Go yaml.v2 `omitempty`: a field is left out when it holds the zero value
/// of its type (zero-valued structs included).
pub trait GoZero {
    fn is_go_zero(&self) -> bool;
}
pub(crate) fn omit<T: GoZero>(v: &T) -> bool {
    v.is_go_zero()
}
impl GoZero for String {
    fn is_go_zero(&self) -> bool {
        self.is_empty()
    }
}
impl GoZero for bool {
    fn is_go_zero(&self) -> bool {
        !*self
    }
}
impl GoZero for i64 {
    fn is_go_zero(&self) -> bool {
        *self == 0
    }
}
impl GoZero for u64 {
    fn is_go_zero(&self) -> bool {
        *self == 0
    }
}
impl GoZero for f64 {
    fn is_go_zero(&self) -> bool {
        *self == 0.0
    }
}
impl GoZero for Duration {
    fn is_go_zero(&self) -> bool {
        self.is_zero()
    }
}
impl GoZero for GoDuration {
    fn is_go_zero(&self) -> bool {
        self.0 == 0
    }
}
impl<T> GoZero for Option<T> {
    fn is_go_zero(&self) -> bool {
        self.is_none()
    }
}
impl<T> GoZero for Vec<T> {
    fn is_go_zero(&self) -> bool {
        self.is_empty()
    }
}
impl<K, V> GoZero for BTreeMap<K, V> {
    fn is_go_zero(&self) -> bool {
        self.is_empty()
    }
}
impl GoZero for Secret {
    fn is_go_zero(&self) -> bool {
        self.is_empty()
    }
}
impl GoZero for SecretTemplateUrl {
    fn is_go_zero(&self) -> bool {
        self.0.is_empty()
    }
}
impl GoZero for HostPort {
    fn is_go_zero(&self) -> bool {
        self.is_empty()
    }
}
impl GoZero for TlsConfig {
    fn is_go_zero(&self) -> bool {
        self.ca.is_empty()
            && self.cert.is_empty()
            && self.key.is_empty()
            && self.ca_file.is_empty()
            && self.cert_file.is_empty()
            && self.key_file.is_empty()
            && self.ca_ref.is_empty()
            && self.cert_ref.is_empty()
            && self.key_ref.is_empty()
            && self.server_name.is_empty()
            && !self.insecure_skip_verify
            && self.min_version.is_empty()
            && self.max_version.is_empty()
    }
}
impl GoZero for TracingConfig {
    fn is_go_zero(&self) -> bool {
        self.endpoint.is_empty() && self.sampling_fraction == 0.0 && !self.insecure
    }
}
impl GoZero for EventRecorderConfig {
    fn is_go_zero(&self) -> bool {
        !self.enabled
    }
}
impl GoZero for EmailThreading {
    fn is_go_zero(&self) -> bool {
        !self.enabled && self.thread_by_date.is_empty()
    }
}
impl GoZero for JiraFieldConfig {
    fn is_go_zero(&self) -> bool {
        self.template.is_empty() && self.enable_update.is_none()
    }
}

/// Deserialize Go/Prometheus-style duration strings into std::time::Duration.
pub mod duration {
    use super::*;
    const LIMIT: u64 = 1 << 63;

    fn leading_int(s: &str) -> Option<(u64, &str)> {
        let digits = s.bytes().take_while(u8::is_ascii_digit).count();
        let mut x: u64 = 0;
        for c in s.bytes().take(digits) {
            if x > LIMIT / 10 {
                return None;
            }
            x = x * 10 + u64::from(c - b'0');
            if x > LIMIT {
                return None;
            }
        }
        Some((x, &s[digits..]))
    }

    fn leading_fraction(s: &str) -> (u64, f64, &str) {
        let digits = s.bytes().take_while(u8::is_ascii_digit).count();
        let mut x: u64 = 0;
        let mut scale = 1f64;
        let mut overflow = false;
        for c in s.bytes().take(digits) {
            if overflow {
                continue;
            }
            if x > (LIMIT - 1) / 10 {
                overflow = true;
                continue;
            }
            let y = x * 10 + u64::from(c - b'0');
            if y > LIMIT {
                overflow = true;
                continue;
            }
            x = y;
            scale *= 10.0;
        }
        (x, scale, &s[digits..])
    }

    /// Go `time.ParseDuration` in signed nanoseconds: every component is parsed
    /// with checked integer arithmetic and its fraction truncated on its own.
    pub fn parse_nanos(s: &str) -> Result<i64, String> {
        let orig = s;
        let invalid = || format!("time: invalid duration {orig:?}");
        let mut s = s;
        let mut neg = false;
        if let Some(rest) = s.strip_prefix('-') {
            neg = true;
            s = rest;
        } else if let Some(rest) = s.strip_prefix('+') {
            s = rest;
        }
        if s == "0" {
            return Ok(0);
        }
        if s.is_empty() {
            return Err(invalid());
        }
        let mut total: u64 = 0;
        while !s.is_empty() {
            if !(s.starts_with('.') || s.as_bytes()[0].is_ascii_digit()) {
                return Err(invalid());
            }
            let before = s.len();
            let (mut v, rest) = leading_int(s).ok_or_else(invalid)?;
            s = rest;
            let pre = before != s.len();
            let mut f = 0u64;
            let mut scale = 1f64;
            let mut post = false;
            if let Some(rest) = s.strip_prefix('.') {
                s = rest;
                let before = s.len();
                let (frac, sc, rest) = leading_fraction(s);
                f = frac;
                scale = sc;
                s = rest;
                post = before != s.len();
            }
            if !pre && !post {
                return Err(invalid());
            }
            let unit_len = s
                .find(|c: char| c == '.' || c.is_ascii_digit())
                .unwrap_or(s.len());
            if unit_len == 0 {
                return Err(format!("time: missing unit in duration {orig:?}"));
            }
            let unit = &s[..unit_len];
            s = &s[unit_len..];
            let unit_ns: u64 = match unit {
                "ns" => 1,
                "us" | "µs" | "μs" => 1_000,
                "ms" => 1_000_000,
                "s" => 1_000_000_000,
                "m" => 60_000_000_000,
                "h" => 3_600_000_000_000,
                _ => return Err(format!("time: unknown unit {unit:?} in duration {orig:?}")),
            };
            if v > LIMIT / unit_ns {
                return Err(invalid());
            }
            v *= unit_ns;
            if f > 0 {
                v += (f as f64 * (unit_ns as f64 / scale)) as u64;
                if v > LIMIT {
                    return Err(invalid());
                }
            }
            // Go adds in uint64 arithmetic, where 2^63 + 2^63 wraps to zero.
            total = total.wrapping_add(v);
            if total > LIMIT {
                return Err(invalid());
            }
        }
        if neg {
            return Ok((total as i64).wrapping_neg());
        }
        if total > LIMIT - 1 {
            return Err(invalid());
        }
        Ok(total as i64)
    }

    pub fn parse(s: &str) -> Result<GoDuration, String> {
        parse_nanos(s).map(GoDuration)
    }

    /// yaml.v2 decoding into a `time.Duration`: a string goes through
    /// `ParseDuration`, a number is taken verbatim as nanoseconds (floats are
    /// truncated).
    pub fn from_yaml(v: serde_yaml::Value) -> Result<GoDuration, String> {
        match v {
            serde_yaml::Value::String(s) => parse(&s),
            serde_yaml::Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(GoDuration(i))
                } else if let Some(u) = n.as_u64() {
                    i64::try_from(u)
                        .map(GoDuration)
                        .map_err(|_| "invalid duration".to_string())
                } else {
                    match n.as_f64() {
                        Some(f) if f <= i64::MAX as f64 => Ok(GoDuration(f as i64)),
                        _ => Err("invalid duration".into()),
                    }
                }
            }
            _ => Err("invalid duration".into()),
        }
    }
    pub fn format(d: Duration) -> String {
        if d.as_nanos() == 0 {
            "0s".into()
        } else if d.as_millis().is_multiple_of(1000) {
            let secs = d.as_secs();
            if secs.is_multiple_of(3600) {
                format!("{}h", secs / 3600)
            } else if secs.is_multiple_of(60) {
                format!("{}m", secs / 60)
            } else {
                format!("{secs}s")
            }
        } else {
            format!("{}ms", d.as_millis())
        }
    }
    /// `time.Duration.String()` over the full signed nanosecond count.
    pub fn serialize<S: Serializer>(d: &GoDuration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&format_go_duration(d.0))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<GoDuration, D::Error> {
        from_yaml(serde_yaml::Value::deserialize(d)?).map_err(serde::de::Error::custom)
    }

    /// Go `int64(d.Seconds())`: `Seconds` goes through float64, which can round a
    /// sub-second remainder up at very large magnitudes.
    pub fn go_seconds(d: GoDuration) -> i64 {
        let sec = d.0 / 1_000_000_000;
        let nsec = d.0 % 1_000_000_000;
        (sec as f64 + nsec as f64 / 1e9) as i64
    }

    /// A configured timeout as a deadline: only a strictly positive value is one.
    pub fn deadline(d: GoDuration) -> Option<Duration> {
        (d.0 > 0).then(|| Duration::from_nanos(d.0 as u64))
    }
}
/// Pushover's `duration` implements `UnmarshalText`: a number is handed to
/// `ParseDuration` as text, so only a unit-carrying string or "0" loads.
pub mod text_duration {
    pub use super::duration::serialize;
    use super::*;
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<GoDuration, D::Error> {
        match serde_yaml::Value::deserialize(d)? {
            serde_yaml::Value::String(s) => duration::parse(&s).map_err(serde::de::Error::custom),
            serde_yaml::Value::Number(n) => {
                duration::parse(&n.to_string()).map_err(serde::de::Error::custom)
            }
            _ => Err(serde::de::Error::custom("invalid duration")),
        }
    }
}
pub mod duration_opt {
    use super::*;
    pub fn serialize<S: Serializer>(d: &Option<GoDuration>, s: S) -> Result<S::Ok, S::Error> {
        match d {
            Some(d) => s.serialize_str(&format_go_duration(d.0)),
            None => s.serialize_none(),
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<GoDuration>, D::Error> {
        match Option::<serde_yaml::Value>::deserialize(d)? {
            None | Some(serde_yaml::Value::Null) => Ok(None),
            Some(v) => duration::from_yaml(v)
                .map(Some)
                .map_err(serde::de::Error::custom),
        }
    }
}

/// Go `model.Duration` (route intervals, `resolve_timeout`, `reopen_duration`): whole
/// numbers with `y`, `w`, `d`, `h`, `m`, `s`, `ms` units in descending order; a bare
/// number is invalid except "0".
pub mod model_duration {
    use super::*;
    pub fn parse(s: &str) -> Result<Duration, String> {
        match s {
            "0" => return Ok(Duration::ZERO),
            "" => return Err("empty duration string".into()),
            _ => {}
        }
        let orig = s;
        let invalid = || format!("not a valid duration string: {orig:?}");
        let mut rest = s;
        let mut total_ms: u128 = 0;
        let mut last_pos = 0usize;
        while !rest.is_empty() {
            let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
            if digits == 0 {
                return Err(invalid());
            }
            let value: u128 = rest[..digits].parse().map_err(|_| invalid())?;
            rest = &rest[digits..];
            let unit_len = rest.bytes().take_while(|b| !b.is_ascii_digit()).count();
            if unit_len == 0 {
                return Err(invalid());
            }
            let unit = &rest[..unit_len];
            rest = &rest[unit_len..];
            let (pos, mult_ms): (usize, u128) = match unit {
                "y" => (1, 1000 * 60 * 60 * 24 * 365),
                "w" => (2, 1000 * 60 * 60 * 24 * 7),
                "d" => (3, 1000 * 60 * 60 * 24),
                "h" => (4, 1000 * 60 * 60),
                "m" => (5, 1000 * 60),
                "s" => (6, 1000),
                "ms" => (7, 1),
                _ => return Err(format!("unknown unit {unit:?} in duration {orig:?}")),
            };
            if pos <= last_pos {
                return Err(invalid());
            }
            last_pos = pos;
            total_ms = total_ms
                .checked_add(value.checked_mul(mult_ms).ok_or("duration out of range")?)
                .ok_or("duration out of range")?;
            if total_ms > (i64::MAX as u128) / 1_000_000 {
                return Err("duration out of range".into());
            }
        }
        Ok(Duration::from_millis(total_ms as u64))
    }
    pub fn serialize<S: Serializer>(d: &Duration, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&duration::format(*d))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Duration, D::Error> {
        match serde_yaml::Value::deserialize(d)? {
            serde_yaml::Value::String(s) => parse(&s).map_err(serde::de::Error::custom),
            serde_yaml::Value::Number(n) => parse(&n.to_string()).map_err(serde::de::Error::custom),
            _ => Err(serde::de::Error::custom("invalid duration")),
        }
    }
}
pub mod model_duration_opt {
    use super::*;
    pub fn serialize<S: Serializer>(d: &Option<Duration>, s: S) -> Result<S::Ok, S::Error> {
        match d {
            Some(d) => s.serialize_str(&duration::format(*d)),
            None => s.serialize_none(),
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Option<Duration>, D::Error> {
        match Option::<serde_yaml::Value>::deserialize(d)? {
            None | Some(serde_yaml::Value::Null) => Ok(None),
            Some(serde_yaml::Value::String(s)) => model_duration::parse(&s)
                .map(Some)
                .map_err(serde::de::Error::custom),
            Some(serde_yaml::Value::Number(n)) => model_duration::parse(&n.to_string())
                .map(Some)
                .map_err(serde::de::Error::custom),
            _ => Err(serde::de::Error::custom("invalid duration")),
        }
    }
}

/// A secret value which serializes as the Alertmanager redaction token.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct Secret(pub String);
impl Secret {
    pub fn new(v: impl Into<String>) -> Self {
        Self(v.into())
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}
impl std::fmt::Debug for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<secret>")
    }
}
impl std::fmt::Display for Secret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl Serialize for Secret {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if self.0.is_empty() {
            s.serialize_none()
        } else {
            s.serialize_str(SECRET_TOKEN)
        }
    }
}
impl<'de> Deserialize<'de> for Secret {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Ok(Self(if s == SECRET_TOKEN { String::new() } else { s }))
    }
}
impl From<&str> for Secret {
    fn from(v: &str) -> Self {
        Self(v.into())
    }
}
impl From<String> for Secret {
    fn from(v: String) -> Self {
        Self(v)
    }
}

/// An HTTP(S) URL that validates on deserialization.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct Url(pub url::Url, bool);
impl Url {
    pub fn parse(s: &str) -> Result<Self, String> {
        let u = url::Url::parse(s).map_err(|e| e.to_string())?;
        if u.scheme() != "http" && u.scheme() != "https" {
            return Err(format!("unsupported scheme {:?} for URL", u.scheme()));
        }
        if u.host_str().is_none() {
            return Err("missing host for URL".into());
        }
        let empty_path = !has_path(s) && u.path() == "/";
        Ok(Self(u, empty_path))
    }
    /// Go `url.URL.String()`: an empty path stays empty.
    pub fn go_string(&self) -> String {
        Self::go_form(&self.0, self.1)
    }
    fn go_form(u: &url::Url, empty_path: bool) -> String {
        if !empty_path {
            return u.as_str().to_string();
        }
        format!(
            "{}{}",
            &u[..url::Position::BeforePath],
            &u[url::Position::AfterPath..]
        )
    }
    pub fn as_str(&self) -> &str {
        self.0.as_str()
    }
    pub fn set_path_trailing_slash(&mut self) {
        let mut p = self.0.path().to_string();
        if !p.ends_with('/') {
            p.push('/');
        }
        self.0.set_path(&p);
    }
}
impl std::fmt::Display for Url {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
impl std::fmt::Debug for Url {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}
impl Url {
    /// Go `commoncfg.URL.Redacted`: the password in the userinfo is replaced
    /// by `xxxxx`. The live URL is left untouched.
    pub fn redacted(&self) -> String {
        if self.0.password().is_none() {
            return self.go_string();
        }
        let mut redacted = self.0.clone();
        let _ = redacted.set_password(Some(URL_PASSWORD_REDACTION));
        Self::go_form(&redacted, self.1)
    }
}
pub const URL_PASSWORD_REDACTION: &str = "xxxxx";

/// Whether a raw URL carries a path after its authority. The url crate turns
/// an empty path of an http(s) URL into "/", Go's `url.URL` keeps it empty.
fn has_path(raw: &str) -> bool {
    let rest = raw.split_once("://").map_or(raw, |(_, rest)| rest);
    rest.find(['/', '?', '#'])
        .is_some_and(|i| rest.as_bytes()[i] == b'/')
}
impl Serialize for Url {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.redacted())
    }
}
impl<'de> Deserialize<'de> for Url {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

/// A URL which contains credentials or tokens and is redacted when serialized.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SecretUrl(pub Option<Url>);
impl SecretUrl {
    pub fn new(u: Url) -> Self {
        Self(Some(u))
    }
    pub fn as_ref(&self) -> Option<&Url> {
        self.0.as_ref()
    }
    pub fn is_some(&self) -> bool {
        self.0.is_some()
    }
    pub fn is_none(&self) -> bool {
        self.0.is_none()
    }
}
impl std::fmt::Debug for SecretUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<secret>")
    }
}
impl Serialize for SecretUrl {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match &self.0 {
            Some(_) => s.serialize_str(SECRET_TOKEN),
            None => s.serialize_none(),
        }
    }
}
impl<'de> Deserialize<'de> for SecretUrl {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        if s == SECRET_TOKEN {
            return Ok(Self(None));
        }
        Url::parse(&s)
            .map(Self::new)
            .map_err(serde::de::Error::custom)
    }
}

/// A URL which may contain Go template expressions.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct SecretTemplateUrl(pub String);
impl std::fmt::Debug for SecretTemplateUrl {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("<secret>")
    }
}
impl Serialize for SecretTemplateUrl {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if self.0.is_empty() {
            s.serialize_none()
        } else {
            s.serialize_str(SECRET_TOKEN)
        }
    }
}
impl<'de> Deserialize<'de> for SecretTemplateUrl {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        if s != SECRET_TOKEN && !s.is_empty() && !s.contains("{{") {
            Url::parse(&s).map_err(|e| serde::de::Error::custom(format!("invalid URL: {e}")))?;
        }
        Ok(Self(if s == SECRET_TOKEN { String::new() } else { s }))
    }
}

/// A host:port pair used by SMTP configuration.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct HostPort {
    pub host: String,
    pub port: String,
}
impl HostPort {
    pub fn parse(s: &str) -> Result<Self, String> {
        if s.is_empty() {
            return Ok(Self {
                host: String::new(),
                port: String::new(),
            });
        }
        if let Some((h, p)) = s.rsplit_once(':') {
            if p.is_empty() {
                return Err(format!("address {s:?}: port cannot be empty"));
            }
            let host = h
                .strip_prefix('[')
                .and_then(|v| v.strip_suffix(']'))
                .unwrap_or(h);
            Ok(Self {
                host: host.into(),
                port: p.into(),
            })
        } else {
            Err(format!("address {s:?}: missing port in address"))
        }
    }
    pub fn as_string(&self) -> String {
        if self.host.is_empty() && self.port.is_empty() {
            String::new()
        } else if self.host.contains(':') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
    pub fn is_empty(&self) -> bool {
        self.host.is_empty() && self.port.is_empty()
    }
}
impl std::fmt::Display for HostPort {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.as_string())
    }
}
impl Serialize for HostPort {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.as_string())
    }
}
impl<'de> Deserialize<'de> for HostPort {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

/// Match operation compatible with Prometheus label matchers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MatchType {
    Equal,
    NotEqual,
    Regex,
    NotRegex,
}
impl MatchType {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::Regex => "=~",
            Self::NotRegex => "!~",
        }
    }
}

/// One classic or UTF-8 aware label matcher.
#[derive(Debug, Clone)]
pub struct LabelMatcher {
    pub name: String,
    pub value: String,
    pub match_type: MatchType,
    compiled: Option<Regex>,
}
impl LabelMatcher {
    pub fn new(
        match_type: MatchType,
        name: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<Self, String> {
        let mut m = Self {
            name: name.into(),
            value: value.into(),
            match_type,
            compiled: None,
        };
        if m.name.is_empty() {
            return Err(format!("invalid label name {:?}", m.name));
        }
        if matches!(match_type, MatchType::Regex | MatchType::NotRegex) {
            m.compiled =
                Some(Regex::new(&format!("^(?:{})$", m.value)).map_err(|e| e.to_string())?);
        }
        Ok(m)
    }
    pub fn matches(&self, value: &str) -> bool {
        match self.match_type {
            MatchType::Equal => self.value == value,
            MatchType::NotEqual => self.value != value,
            MatchType::Regex => self.compiled.as_ref().is_some_and(|r| r.is_match(value)),
            MatchType::NotRegex => !self.compiled.as_ref().is_some_and(|r| r.is_match(value)),
        }
    }
    pub fn matches_empty(&self) -> bool {
        match self.match_type {
            MatchType::Equal => self.value.is_empty(),
            MatchType::Regex => self.compiled.as_ref().is_some_and(|r| r.is_match("")),
            _ => false,
        }
    }
}
impl PartialEq for LabelMatcher {
    fn eq(&self, o: &Self) -> bool {
        self.name == o.name && self.value == o.value && self.match_type == o.match_type
    }
}
impl Eq for LabelMatcher {}
fn is_reserved_matcher_char(c: char) -> bool {
    c.is_whitespace()
        || matches!(
            c,
            '{' | '}' | '!' | '=' | '~' | ',' | '\\' | '"' | '\'' | '`'
        )
}

fn open_metrics_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '"' => out.push_str("\\\""),
            _ => out.push(c),
        }
    }
    out
}

impl std::fmt::Display for LabelMatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.name.chars().any(is_reserved_matcher_char) {
            write!(
                f,
                "{:?}{}{:?}",
                self.name,
                self.match_type.as_str(),
                self.value
            )
        } else {
            write!(
                f,
                "{}{}\"{}\"",
                self.name,
                self.match_type.as_str(),
                open_metrics_escape(&self.value)
            )
        }
    }
}
impl Serialize for LabelMatcher {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut st = s.serialize_struct("Matcher", 3)?;
        st.serialize_field("name", &self.name)?;
        st.serialize_field("value", &self.value)?;
        st.serialize_field("type", &self.match_type)?;
        st.end()
    }
}

/// A set of matchers which all have to match.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Matchers(pub Vec<LabelMatcher>);
impl Matchers {
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn iter(&self) -> std::slice::Iter<'_, LabelMatcher> {
        self.0.iter()
    }
    pub fn matches(&self, labels: &BTreeMap<String, String>) -> bool {
        self.0
            .iter()
            .all(|m| m.matches(labels.get(&m.name).map(String::as_str).unwrap_or("")))
    }
}
impl From<Vec<LabelMatcher>> for Matchers {
    fn from(v: Vec<LabelMatcher>) -> Self {
        Self(v)
    }
}
impl Serialize for Matchers {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        self.0
            .iter()
            .map(|m| m.to_string())
            .collect::<Vec<_>>()
            .serialize(s)
    }
}
impl<'de> Deserialize<'de> for Matchers {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let lines = Vec::<String>::deserialize(d)?;
        let mut out = Vec::new();
        for line in lines {
            out.extend(parse_matchers(&line).map_err(serde::de::Error::custom)?);
        }
        out.sort_by(|a, b| {
            (&a.name, &a.value, a.match_type.as_str()).cmp(&(
                &b.name,
                &b.value,
                b.match_type.as_str(),
            ))
        });
        Ok(Self(out))
    }
}

fn valid_label_name(s: &str) -> bool {
    if utf8_strict_mode() {
        return !s.is_empty();
    }
    let mut b = s.bytes();
    match b.next() {
        Some(c) if c.is_ascii_alphabetic() || c == b'_' => {}
        _ => return false,
    }
    b.all(|c| c.is_ascii_alphanumeric() || c == b'_')
}

/// Unquote a Go double-quoted string literal (matching Go `strconv.Unquote`).
fn go_unquote_double(inner: &str) -> Result<String, String> {
    let mut out = Vec::with_capacity(inner.len());
    let mut chars = inner.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\n' {
            return Err("invalid syntax: newline in quoted string".into());
        }
        if c != '\\' {
            let mut buf = [0u8; 4];
            out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            continue;
        }
        let Some(esc) = chars.next() else {
            return Err("invalid syntax: trailing backslash".into());
        };
        match esc {
            'a' => out.push(0x07),
            'b' => out.push(0x08),
            'f' => out.push(0x0c),
            'n' => out.push(b'\n'),
            'r' => out.push(b'\r'),
            't' => out.push(b'\t'),
            'v' => out.push(0x0b),
            '\\' => out.push(b'\\'),
            '"' => out.push(b'"'),
            'x' => {
                let h1 = chars
                    .next()
                    .ok_or_else(|| "invalid \\x escape".to_string())?;
                let h2 = chars
                    .next()
                    .ok_or_else(|| "invalid \\x escape".to_string())?;
                let hex = format!("{h1}{h2}");
                let byte = u8::from_str_radix(&hex, 16)
                    .map_err(|_| format!("invalid \\x escape: {hex}"))?;
                out.push(byte);
            }
            'u' | 'U' => {
                let count = if esc == 'u' { 4 } else { 8 };
                let mut hex = String::with_capacity(count);
                for _ in 0..count {
                    hex.push(
                        chars
                            .next()
                            .ok_or_else(|| format!("invalid \\{esc} escape"))?,
                    );
                }
                let code = u32::from_str_radix(&hex, 16)
                    .map_err(|_| format!("invalid \\{esc} escape: {hex}"))?;
                let ch = char::from_u32(code)
                    .ok_or_else(|| format!("invalid Unicode scalar U+{code:X}"))?;
                let mut buf = [0u8; 4];
                out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
            }
            '0'..='7' => {
                let o2 = chars
                    .next()
                    .ok_or_else(|| "invalid octal escape".to_string())?;
                let o3 = chars
                    .next()
                    .ok_or_else(|| "invalid octal escape".to_string())?;
                if !matches!(o2, '0'..='7') || !matches!(o3, '0'..='7') {
                    return Err("invalid octal escape".into());
                }
                let oct = format!("{esc}{o2}{o3}");
                let val = u16::from_str_radix(&oct, 8)
                    .map_err(|_| format!("invalid octal escape: {oct}"))?;
                if val > 255 {
                    return Err(format!("octal escape out of range: {oct}"));
                }
                out.push(val as u8);
            }
            other => return Err(format!("invalid escape sequence \\{other}")),
        }
    }
    String::from_utf8(out).map_err(|_| "quoted string contains invalid UTF-8 code points".into())
}

fn scan_utf8_token<'a>(rest: &'a str, input: &str) -> Result<(String, &'a str), String> {
    if let Some(stripped) = rest.strip_prefix('"') {
        let mut escaped = false;
        let mut end = None;
        for (i, c) in stripped.char_indices() {
            if escaped {
                escaped = false;
            } else if c == '\\' {
                escaped = true;
            } else if c == '"' {
                end = Some(i);
                break;
            }
        }
        let e = end.ok_or_else(|| format!("unterminated quoted token in {input}"))?;
        let unquoted = go_unquote_double(&stripped[..e])?;
        Ok((unquoted, &stripped[e + 1..]))
    } else {
        let end = rest
            .char_indices()
            .find(|(_, c)| is_reserved_matcher_char(*c))
            .map(|(i, _)| i)
            .unwrap_or(rest.len());
        if end == 0 {
            return Err(format!("invalid matcher {input}"));
        }
        Ok((rest[..end].to_string(), &rest[end..]))
    }
}

/// Parse one or more Alertmanager matcher expressions according to the active mode
/// (classic `pkg/labels.ParseMatchers` when `!utf8_strict_mode()`, or UTF-8
/// `matcher/parse.Matchers` when `utf8_strict_mode()`), matching Go
/// `pkg/mimir/modules.go:1474-1488` (`compat.InitFromFlags`).
pub fn parse_matchers(input: &str) -> Result<Vec<LabelMatcher>, String> {
    parse_matchers_with_mode(input, utf8_strict_mode())
}

pub fn parse_matchers_with_mode(
    input: &str,
    utf8_strict: bool,
) -> Result<Vec<LabelMatcher>, String> {
    if utf8_strict {
        parse_matchers_utf8(input)
    } else {
        parse_matchers_classic(input)
    }
}

/// Go `pkg/labels.ParseMatchers` (the classic comma-separated matchers parser).
pub fn parse_matchers_classic(input: &str) -> Result<Vec<LabelMatcher>, String> {
    let mut s = input;
    if let Some(stripped) = s.strip_prefix('{') {
        s = stripped;
    }
    if let Some(stripped) = s.strip_suffix('}') {
        s = stripped;
    }
    let mut inside_quotes = false;
    let mut escaped = false;
    let mut token = String::new();
    let mut tokens = Vec::new();
    for r in s.chars() {
        match r {
            ',' if !inside_quotes => {
                tokens.push(std::mem::take(&mut token));
                continue;
            }
            '"' => {
                if !escaped {
                    inside_quotes = !inside_quotes;
                } else {
                    escaped = false;
                }
            }
            '\\' => {
                escaped = !escaped;
            }
            _ => {
                escaped = false;
            }
        }
        token.push(r);
    }
    let trimmed = token.trim();
    if !trimmed.is_empty() {
        tokens.push(trimmed.to_string());
    }
    let mut out = Vec::with_capacity(tokens.len());
    for tok in tokens {
        out.push(parse_matcher_classic(&tok)?);
    }
    Ok(out)
}

/// Go `matcher/parse.Matchers` (UTF-8 strict matcher parser).
pub fn parse_matchers_utf8(input: &str) -> Result<Vec<LabelMatcher>, String> {
    let s = input.trim();
    let has_open_brace = s.starts_with('{');
    let body = if has_open_brace {
        let inner = s
            .strip_prefix('{')
            .and_then(|t| t.strip_suffix('}'))
            .ok_or_else(|| format!("expected close brace in {input}"))?;
        inner
    } else {
        if s.ends_with('}') {
            return Err(format!("expected opening brace in {input}"));
        }
        s
    };
    if body.trim().is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    let mut rest = body;
    while !rest.trim().is_empty() {
        rest = rest.trim_start();
        let (name, tail) = scan_utf8_token(rest, input)?;
        let tail = tail.trim_start();
        let (op, tail) = if let Some(t) = tail.strip_prefix("!~") {
            (MatchType::NotRegex, t)
        } else if let Some(t) = tail.strip_prefix("!=") {
            (MatchType::NotEqual, t)
        } else if let Some(t) = tail.strip_prefix("=~") {
            (MatchType::Regex, t)
        } else if let Some(t) = tail.strip_prefix('=') {
            (MatchType::Equal, t)
        } else {
            return Err(format!("invalid matcher operator in {input}"));
        };
        let tail = tail.trim_start();
        let (value, after_val) = scan_utf8_token(tail, input)?;
        out.push(LabelMatcher::new(op, name, value)?);
        rest = after_val.trim_start();
        if let Some(after_comma) = rest.strip_prefix(',') {
            rest = after_comma;
        } else if !rest.is_empty() {
            return Err(format!("unexpected token after matcher in {input}"));
        }
    }
    Ok(out)
}

/// Go `pkg/labels.ParseMatcher` (the classic matcher parser).
pub fn parse_matcher_classic(s: &str) -> Result<LabelMatcher, String> {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| {
        Regex::new(
            r"^[\t\n\f\r ]*([a-zA-Z_:][a-zA-Z0-9_:]*)[\t\n\f\r ]*(=~|=|!=|!~)[\t\n\f\r ]*((?s).*?)[\t\n\f\r ]*$",
        )
        .unwrap_or_else(|_| unreachable!())
    });
    let caps = re
        .captures(s)
        .ok_or_else(|| format!("bad matcher format: {s}"))?;
    let raw_full = &caps[3];
    let (mut raw, mut expect_trailing_quote) = (raw_full, false);
    if let Some(after) = raw_full.strip_prefix('"') {
        raw = after;
        expect_trailing_quote = true;
    }
    let mut value = String::new();
    let mut escaped = false;
    for (i, r) in raw.char_indices() {
        if escaped {
            escaped = false;
            match r {
                'n' => value.push('\n'),
                '"' | '\\' => value.push(r),
                _ => {
                    value.push('\\');
                    value.push(r);
                }
            }
            continue;
        }
        match r {
            '\\' => {
                if i < raw.len() - 1 {
                    escaped = true;
                    continue;
                }
                value.push('\\');
            }
            '"' => {
                if !expect_trailing_quote || i < raw.len() - 1 {
                    return Err(format!(
                        "matcher value contains unescaped double quote: {raw_full}"
                    ));
                }
                expect_trailing_quote = false;
            }
            _ => value.push(r),
        }
    }
    if expect_trailing_quote {
        return Err(format!(
            "matcher value contains unescaped double quote: {raw_full}"
        ));
    }
    let op = match &caps[2] {
        "=~" => MatchType::Regex,
        "!=" => MatchType::NotEqual,
        "!~" => MatchType::NotRegex,
        _ => MatchType::Equal,
    };
    LabelMatcher::new(op, &caps[1], &value)
}

static UTF8_STRICT_MODE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

thread_local! {
    static UTF8_STRICT_MODE_OVERRIDE: std::cell::Cell<Option<bool>> = const { std::cell::Cell::new(None) };
}

/// Go `featurecontrol.FeatureUTF8StrictMode`: only the UTF-8 matcher parser is used.
pub fn set_utf8_strict_mode(enabled: bool) {
    UTF8_STRICT_MODE.store(enabled, std::sync::atomic::Ordering::SeqCst);
}

/// Temporarily overrides `utf8_strict_mode()` on the current thread (used when loading
/// configs for an engine with an explicit mode and in race-free parallel tests).
pub fn with_utf8_strict_mode<R>(enabled: bool, f: impl FnOnce() -> R) -> R {
    UTF8_STRICT_MODE_OVERRIDE.with(|cell| {
        let prev = cell.replace(Some(enabled));
        struct Restore<'a>(&'a std::cell::Cell<Option<bool>>, Option<bool>);
        impl Drop for Restore<'_> {
            fn drop(&mut self) {
                self.0.set(self.1);
            }
        }
        let _restore = Restore(cell, prev);
        f()
    })
}

pub fn utf8_strict_mode() -> bool {
    UTF8_STRICT_MODE_OVERRIDE
        .with(|cell| cell.get())
        .unwrap_or_else(|| UTF8_STRICT_MODE.load(std::sync::atomic::Ordering::SeqCst))
}

/// Go `compat.Matcher` matching Mimir's `pkg/mimir/modules.go:1474-1488`:
/// classic parser when `!utf8_strict`, UTF-8 strict parser when `utf8_strict`.
pub fn parse_matcher_with_mode(input: &str, utf8_strict: bool) -> Result<LabelMatcher, String> {
    if !utf8_strict {
        return parse_matcher_classic(input);
    }
    if input.starts_with('{') || input.ends_with('}') {
        return Err(format!("unexpected open or close brace: {input}"));
    }
    let mut ms = parse_matchers_utf8(input)?;
    if ms.len() == 1 {
        Ok(ms.remove(0))
    } else {
        Err(format!("expected exactly one matcher: {input}"))
    }
}

/// Go `compat.FallbackMatcherParser`: the UTF-8 parser, falling back to the
/// classic parser when only it accepts the input or the two disagree.
pub fn parse_matcher_fallback(input: &str) -> Result<LabelMatcher, String> {
    if input.starts_with('{') || input.ends_with('}') {
        return Err(format!("unexpected open or close brace: {input}"));
    }
    let utf8 = parse_matchers_utf8(input).and_then(|mut ms| {
        if ms.len() == 1 {
            Ok(ms.remove(0))
        } else {
            Err(format!("expected exactly one matcher: {input}"))
        }
    });
    if utf8_strict_mode() {
        return utf8;
    }
    let classic = parse_matcher_classic(input);
    match (utf8, classic) {
        (Err(_), Err(e)) => Err(e),
        (Err(_), Ok(c)) => Ok(c),
        (Ok(n), Ok(c)) if n != c => Ok(c),
        (Ok(n), _) => Ok(n),
    }
}

/// Regular expression with the value anchored as Alertmanager does for match_re.
#[derive(Debug, Clone)]
pub struct Regexp {
    pub original: String,
    pub regex: Regex,
}
impl Regexp {
    pub fn parse(s: &str) -> Result<Self, String> {
        Ok(Self {
            original: s.into(),
            regex: Regex::new(&format!("^(?:{s})$")).map_err(|e| e.to_string())?,
        })
    }
}
impl Serialize for Regexp {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.original)
    }
}
impl<'de> Deserialize<'de> for Regexp {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Self::parse(&String::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NotifierConfig {
    pub send_resolved: bool,
}
impl NotifierConfig {
    pub fn new(send_resolved: bool) -> Self {
        Self { send_resolved }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TlsConfig {
    #[serde(default, skip_serializing_if = "omit")]
    pub ca: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub cert: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub key: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub ca_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub cert_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub key_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub ca_ref: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub cert_ref: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub key_ref: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub server_name: String,
    #[serde(default)]
    pub insecure_skip_verify: bool,
    #[serde(default, skip_serializing_if = "omit")]
    pub min_version: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub max_version: String,
}

fn non_zero_count(values: &[bool]) -> usize {
    values.iter().filter(|v| **v).count()
}

pub const TLS_VERSIONS: &[&str] = &["TLS10", "TLS11", "TLS12", "TLS13"];

impl TlsConfig {
    /// Go `TLSConfig.Validate` plus the `TLSVersion` YAML decoding check.
    pub fn validate(&self) -> Result<(), String> {
        for version in [&self.min_version, &self.max_version] {
            if !version.is_empty() && !TLS_VERSIONS.contains(&version.as_str()) {
                return Err(format!("unknown TLS version: {version}"));
            }
        }
        if non_zero_count(&[
            !self.ca.is_empty(),
            !self.ca_file.is_empty(),
            !self.ca_ref.is_empty(),
        ]) > 1
        {
            return Err("at most one of ca, ca_file & ca_ref must be configured".into());
        }
        if non_zero_count(&[
            !self.cert.is_empty(),
            !self.cert_file.is_empty(),
            !self.cert_ref.is_empty(),
        ]) > 1
        {
            return Err("at most one of cert, cert_file & cert_ref must be configured".into());
        }
        if non_zero_count(&[
            !self.key.is_empty(),
            !self.key_file.is_empty(),
            !self.key_ref.is_empty(),
        ]) > 1
        {
            return Err("at most one of key and key_file must be configured".into());
        }
        let using_cert =
            !self.cert.is_empty() || !self.cert_file.is_empty() || !self.cert_ref.is_empty();
        let using_key =
            !self.key.is_empty() || !self.key_file.is_empty() || !self.key_ref.is_empty();
        if using_cert && !using_key {
            return Err(
                "exactly one of key or key_file must be configured when a client certificate is configured"
                    .into(),
            );
        }
        if using_key && !using_cert {
            return Err(
                "exactly one of cert or cert_file must be configured when a client key is configured"
                    .into(),
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BasicAuth {
    #[serde(default, skip_serializing_if = "omit")]
    pub username: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub username_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub username_ref: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub password: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub password_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub password_ref: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Authorization {
    #[serde(default = "bearer", skip_serializing_if = "omit")]
    pub r#type: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub credentials: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub credentials_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub credentials_ref: String,
}
fn bearer() -> String {
    "Bearer".into()
}
impl Default for Authorization {
    fn default() -> Self {
        Self {
            r#type: bearer(),
            credentials: Secret::default(),
            credentials_file: String::new(),
            credentials_ref: String::new(),
        }
    }
}

pub const GRANT_TYPE_JWT_BEARER: &str = "urn:ietf:params:oauth:grant-type:jwt-bearer";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OAuth2 {
    #[serde(default, skip_serializing_if = "omit")]
    pub client_id: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub client_secret: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub client_secret_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub client_secret_ref: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub client_certificate_key_id: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub client_certificate_key: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub client_certificate_key_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub client_certificate_key_ref: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub grant_type: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub signature_algorithm: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub iss: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub audience: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub claims: BTreeMap<String, serde_json::Value>,
    #[serde(default, skip_serializing_if = "omit")]
    pub scopes: Vec<String>,
    #[serde(default, skip_serializing_if = "omit")]
    pub token_url: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub endpoint_params: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "omit")]
    pub tls_config: TlsConfig,
    #[serde(default, skip_serializing_if = "omit")]
    pub proxy_url: Option<Url>,
    #[serde(default, skip_serializing_if = "omit")]
    pub no_proxy: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub proxy_from_environment: bool,
    #[serde(default, skip_serializing_if = "omit")]
    pub proxy_connect_header: BTreeMap<String, Vec<Secret>>,
}

fn validate_proxy(
    proxy_url: &Option<Url>,
    no_proxy: &str,
    proxy_from_environment: bool,
    proxy_connect_header: &BTreeMap<String, Vec<Secret>>,
) -> Result<(), String> {
    if !proxy_connect_header.is_empty() && !proxy_from_environment && proxy_url.is_none() {
        return Err(
            "if proxy_connect_header is configured, proxy_url or proxy_from_environment must also be configured"
                .into(),
        );
    }
    if proxy_from_environment && proxy_url.is_some() {
        return Err(
            "if proxy_from_environment is configured, proxy_url must not be configured".into(),
        );
    }
    if proxy_from_environment && !no_proxy.is_empty() {
        return Err(
            "if proxy_from_environment is configured, no_proxy must not be configured".into(),
        );
    }
    if proxy_url.is_none() && !no_proxy.is_empty() {
        return Err("if no_proxy is configured, proxy_url must also be configured".into());
    }
    Ok(())
}

impl OAuth2 {
    /// Go `OAuth2.UnmarshalYAML`: only the embedded `ProxyConfig.Validate` and the TLS config
    /// checks run here; client_id/token_url are checked by `HttpConfig::validate`.
    pub fn validate(&self) -> Result<(), String> {
        validate_proxy(
            &self.proxy_url,
            &self.no_proxy,
            self.proxy_from_environment,
            &self.proxy_connect_header,
        )?;
        self.tls_config.validate()
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpHeader {
    #[serde(default, skip_serializing_if = "omit")]
    pub values: Vec<String>,
    #[serde(default, skip_serializing_if = "omit")]
    pub secrets: Vec<Secret>,
    #[serde(default, skip_serializing_if = "omit")]
    pub files: Vec<String>,
}

/// Go `commoncfg.ReservedHeaders`, in canonical MIME form.
pub const RESERVED_HTTP_HEADERS: &[&str] = &[
    "Authorization",
    "Host",
    "Content-Encoding",
    "Content-Length",
    "Content-Type",
    "User-Agent",
    "Connection",
    "Keep-Alive",
    "Proxy-Authenticate",
    "Proxy-Authorization",
    "Www-Authenticate",
    "Accept-Encoding",
    "X-Prometheus-Remote-Write-Version",
    "X-Prometheus-Remote-Read-Version",
    "X-Prometheus-Scrape-Timeout-Seconds",
    "X-Amz-Date",
    "X-Amz-Security-Token",
    "X-Amz-Content-Sha256",
];

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpConfig {
    #[serde(default, skip_serializing_if = "omit")]
    pub basic_auth: Option<BasicAuth>,
    #[serde(default, skip_serializing_if = "omit")]
    pub authorization: Option<Authorization>,
    #[serde(default, skip_serializing_if = "omit")]
    pub oauth2: Option<OAuth2>,
    #[serde(default, skip_serializing_if = "omit")]
    pub bearer_token: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub bearer_token_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub tls_config: TlsConfig,
    #[serde(default = "yes")]
    pub follow_redirects: bool,
    #[serde(default = "yes")]
    pub enable_http2: bool,
    #[serde(default, skip_serializing_if = "omit")]
    pub proxy_url: Option<Url>,
    #[serde(default, skip_serializing_if = "omit")]
    pub no_proxy: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub proxy_from_environment: bool,
    #[serde(default, skip_serializing_if = "omit")]
    pub proxy_connect_header: BTreeMap<String, Vec<Secret>>,
    #[serde(default, skip_serializing_if = "omit")]
    pub http_headers: Option<BTreeMap<String, HttpHeader>>,
}
fn yes() -> bool {
    true
}
impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            basic_auth: None,
            authorization: None,
            oauth2: None,
            bearer_token: Secret::default(),
            bearer_token_file: String::new(),
            tls_config: TlsConfig::default(),
            proxy_url: None,
            no_proxy: String::new(),
            proxy_from_environment: false,
            proxy_connect_header: BTreeMap::new(),
            http_headers: None,
            follow_redirects: true,
            enable_http2: true,
        }
    }
}
impl HttpConfig {
    /// Go `HTTPClientConfig.Validate` (without its bearer_token -> authorization rewrite, which
    /// the client builder performs instead).
    pub fn validate(&self) -> Result<(), String> {
        let has_bearer = !self.bearer_token.is_empty() || !self.bearer_token_file.is_empty();
        if !self.bearer_token.is_empty() && !self.bearer_token_file.is_empty() {
            return Err(
                "at most one of bearer_token & bearer_token_file must be configured".into(),
            );
        }
        if (self.basic_auth.is_some() || self.oauth2.is_some()) && has_bearer {
            return Err(
                "at most one of basic_auth, oauth2, bearer_token & bearer_token_file must be configured"
                    .into(),
            );
        }
        if let Some(b) = &self.basic_auth {
            if non_zero_count(&[
                !b.username.is_empty(),
                !b.username_file.is_empty(),
                !b.username_ref.is_empty(),
            ]) > 1
            {
                return Err(
                    "at most one of basic_auth username, username_file & username_ref must be configured"
                        .into(),
                );
            }
            if non_zero_count(&[
                !b.password.is_empty(),
                !b.password_file.is_empty(),
                !b.password_ref.is_empty(),
            ]) > 1
            {
                return Err(
                    "at most one of basic_auth password, password_file & password_ref must be configured"
                        .into(),
                );
            }
        }
        if let Some(a) = &self.authorization {
            if has_bearer {
                return Err(
                    "authorization is not compatible with bearer_token & bearer_token_file".into(),
                );
            }
            if non_zero_count(&[
                !a.credentials.is_empty(),
                !a.credentials_file.is_empty(),
                !a.credentials_ref.is_empty(),
            ]) > 1
            {
                return Err(
                    "at most one of authorization credentials & credentials_file must be configured"
                        .into(),
                );
            }
            if a.r#type.trim().eq_ignore_ascii_case("basic") {
                return Err(
                    "authorization type cannot be set to \"basic\", use \"basic_auth\" instead"
                        .into(),
                );
            }
            if self.basic_auth.is_some() || self.oauth2.is_some() {
                return Err(
                    "at most one of basic_auth, oauth2 & authorization must be configured".into(),
                );
            }
        }
        if let Some(o) = &self.oauth2 {
            o.validate()?;
            if self.basic_auth.is_some() {
                return Err(
                    "at most one of basic_auth, oauth2 & authorization must be configured".into(),
                );
            }
            if o.client_id.is_empty() {
                return Err("oauth2 client_id must be configured".into());
            }
            if o.token_url.is_empty() {
                return Err("oauth2 token_url must be configured".into());
            }
            if o.grant_type == GRANT_TYPE_JWT_BEARER {
                if non_zero_count(&[
                    !o.client_certificate_key.is_empty(),
                    !o.client_certificate_key_file.is_empty(),
                    !o.client_certificate_key_ref.is_empty(),
                ]) > 1
                {
                    return Err("at most one of oauth2 client_certificate_key, client_certificate_key_file & client_certificate_key_ref must be configured using grant-type=urn:ietf:params:oauth:grant-type:jwt-bearer".into());
                }
                if !o.signature_algorithm.is_empty()
                    && !["RS256", "RS384", "RS512"].contains(&o.signature_algorithm.as_str())
                {
                    return Err("valid signature algorithms are RS256, RS384 and RS512".into());
                }
            } else if non_zero_count(&[
                !o.client_secret.is_empty(),
                !o.client_secret_file.is_empty(),
                !o.client_secret_ref.is_empty(),
            ]) > 1
            {
                return Err("at most one of oauth2 client_secret, client_secret_file & client_secret_ref must be configured using grant-type=client_credentials".into());
            }
        }
        validate_proxy(
            &self.proxy_url,
            &self.no_proxy,
            self.proxy_from_environment,
            &self.proxy_connect_header,
        )?;
        if let Some(headers) = &self.http_headers {
            for name in headers.keys() {
                let canonical = canonical_mime_header_key(name);
                if RESERVED_HTTP_HEADERS.contains(&canonical.as_str()) {
                    return Err(format!("setting header {canonical:?} is not allowed"));
                }
            }
        }
        self.tls_config.validate()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GlobalConfig {
    #[serde(default = "default_resolve_timeout", with = "model_duration")]
    pub resolve_timeout: Duration,
    #[serde(default)]
    pub http_config: HttpConfig,
    #[serde(default, skip_serializing_if = "omit")]
    pub jira_api_url: Option<Url>,
    #[serde(default, skip_serializing_if = "omit")]
    pub smtp_from: String,
    #[serde(default = "localhost", skip_serializing_if = "omit")]
    pub smtp_hello: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub smtp_smarthost: HostPort,
    #[serde(default, skip_serializing_if = "omit")]
    pub smtp_auth_username: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub smtp_auth_password: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub smtp_auth_password_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub smtp_auth_secret: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub smtp_auth_secret_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub smtp_auth_identity: String,
    #[serde(default = "yes")]
    pub smtp_require_tls: bool,
    #[serde(default)]
    pub smtp_tls_config: TlsConfig,
    #[serde(default, skip_serializing_if = "omit")]
    pub smtp_force_implicit_tls: Option<bool>,
    #[serde(default, skip_serializing_if = "omit")]
    pub slack_api_url: Option<SecretUrl>,
    #[serde(default, skip_serializing_if = "omit")]
    pub slack_api_url_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub slack_app_token: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub slack_app_token_file: String,
    #[serde(default = "slack_app_url", skip_serializing_if = "omit")]
    pub slack_app_url: Option<Url>,
    #[serde(default = "pagerduty_url", skip_serializing_if = "omit")]
    pub pagerduty_url: Option<Url>,
    #[serde(default = "opsgenie_url", skip_serializing_if = "omit")]
    pub opsgenie_api_url: Option<Url>,
    #[serde(default, skip_serializing_if = "omit")]
    pub opsgenie_api_key: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub opsgenie_api_key_file: String,
    #[serde(default = "wechat_url", skip_serializing_if = "omit")]
    pub wechat_api_url: Option<Url>,
    #[serde(default, skip_serializing_if = "omit")]
    pub wechat_api_secret: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub wechat_api_secret_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub wechat_api_corp_id: String,
    #[serde(default = "victorops_url", skip_serializing_if = "omit")]
    pub victorops_api_url: Option<Url>,
    #[serde(default, skip_serializing_if = "omit")]
    pub victorops_api_key: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub victorops_api_key_file: String,
    #[serde(default = "telegram_url", skip_serializing_if = "omit")]
    pub telegram_api_url: Option<Url>,
    #[serde(default, skip_serializing_if = "omit")]
    pub telegram_bot_token: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub telegram_bot_token_file: String,
    #[serde(default = "webex_url", skip_serializing_if = "omit")]
    pub webex_api_url: Option<Url>,
    #[serde(default = "rocketchat_url", skip_serializing_if = "omit")]
    pub rocketchat_api_url: Option<Url>,
    #[serde(default, skip_serializing_if = "omit")]
    pub rocketchat_token: Option<Secret>,
    #[serde(default, skip_serializing_if = "omit")]
    pub rocketchat_token_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub rocketchat_token_id: Option<Secret>,
    #[serde(default, skip_serializing_if = "omit")]
    pub rocketchat_token_id_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub mattermost_webhook_url: Option<SecretUrl>,
    #[serde(default, skip_serializing_if = "omit")]
    pub mattermost_webhook_url_file: String,
}
fn localhost() -> String {
    "localhost".into()
}
fn default_resolve_timeout() -> Duration {
    Duration::from_secs(300)
}
fn parse_url_opt(s: &str) -> Option<Url> {
    Url::parse(s).ok()
}
fn pagerduty_url() -> Option<Url> {
    parse_url_opt("https://events.pagerduty.com/v2/enqueue")
}
fn opsgenie_url() -> Option<Url> {
    parse_url_opt("https://api.opsgenie.com/")
}
fn wechat_url() -> Option<Url> {
    parse_url_opt("https://qyapi.weixin.qq.com/cgi-bin/")
}
fn victorops_url() -> Option<Url> {
    parse_url_opt("https://alert.victorops.com/integrations/generic/20131114/alert/")
}
fn telegram_url() -> Option<Url> {
    parse_url_opt("https://api.telegram.org")
}
fn webex_url() -> Option<Url> {
    parse_url_opt("https://webexapis.com/v1/messages")
}
fn rocketchat_url() -> Option<Url> {
    parse_url_opt("https://open.rocket.chat/")
}
fn slack_app_url() -> Option<Url> {
    parse_url_opt("https://slack.com/api/chat.postMessage")
}
impl Default for GlobalConfig {
    fn default() -> Self {
        Self {
            resolve_timeout: default_resolve_timeout(),
            http_config: HttpConfig::default(),
            jira_api_url: None,
            smtp_from: String::new(),
            smtp_hello: "localhost".into(),
            smtp_smarthost: HostPort::default(),
            smtp_auth_username: String::new(),
            smtp_auth_password: Secret::default(),
            smtp_auth_password_file: String::new(),
            smtp_auth_secret: Secret::default(),
            smtp_auth_secret_file: String::new(),
            smtp_auth_identity: String::new(),
            smtp_require_tls: true,
            smtp_tls_config: TlsConfig::default(),
            smtp_force_implicit_tls: None,
            slack_api_url: None,
            slack_api_url_file: String::new(),
            slack_app_token: Secret::default(),
            slack_app_token_file: String::new(),
            slack_app_url: slack_app_url(),
            pagerduty_url: pagerduty_url(),
            opsgenie_api_url: opsgenie_url(),
            opsgenie_api_key: Secret::default(),
            opsgenie_api_key_file: String::new(),
            wechat_api_url: wechat_url(),
            wechat_api_secret: Secret::default(),
            wechat_api_secret_file: String::new(),
            wechat_api_corp_id: String::new(),
            victorops_api_url: victorops_url(),
            victorops_api_key: Secret::default(),
            victorops_api_key_file: String::new(),
            telegram_api_url: telegram_url(),
            telegram_bot_token: Secret::default(),
            telegram_bot_token_file: String::new(),
            webex_api_url: webex_url(),
            rocketchat_api_url: rocketchat_url(),
            rocketchat_token: None,
            rocketchat_token_file: String::new(),
            rocketchat_token_id: None,
            rocketchat_token_id_file: String::new(),
            mattermost_webhook_url: None,
            mattermost_webhook_url_file: String::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeInterval {
    pub name: String,
    #[serde(default)]
    pub time_intervals: Vec<Interval>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MuteTimeInterval {
    pub name: String,
    #[serde(default)]
    pub time_intervals: Vec<Interval>,
}

/// A routing tree node.
#[derive(Debug, Clone, Default, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Route {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub receiver: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub group_by: Vec<String>,
    #[serde(skip)]
    pub group_by_all: bool,
    #[serde(skip)]
    pub group_by_set: bool,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub r#match: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub match_re: BTreeMap<String, Regexp>,
    #[serde(default, skip_serializing_if = "Matchers::is_empty")]
    pub matchers: Matchers,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mute_time_intervals: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_time_intervals: Vec<String>,
    #[serde(default)]
    pub r#continue: bool,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub routes: Vec<Route>,
    #[serde(
        default,
        with = "model_duration_opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub group_wait: Option<Duration>,
    #[serde(
        default,
        with = "model_duration_opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub group_interval: Option<Duration>,
    #[serde(
        default,
        with = "model_duration_opt",
        skip_serializing_if = "Option::is_none"
    )]
    pub repeat_interval: Option<Duration>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
}
impl<'de> Deserialize<'de> for Route {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Raw {
            #[serde(default)]
            receiver: String,
            #[serde(default)]
            group_by: Option<Vec<String>>,
            #[serde(default)]
            r#match: BTreeMap<String, String>,
            #[serde(default)]
            match_re: BTreeMap<String, Regexp>,
            #[serde(default)]
            matchers: Matchers,
            #[serde(default)]
            mute_time_intervals: Vec<String>,
            #[serde(default)]
            active_time_intervals: Vec<String>,
            #[serde(default)]
            r#continue: bool,
            #[serde(default)]
            routes: Vec<Route>,
            #[serde(default, with = "model_duration_opt")]
            group_wait: Option<Duration>,
            #[serde(default, with = "model_duration_opt")]
            group_interval: Option<Duration>,
            #[serde(default, with = "model_duration_opt")]
            repeat_interval: Option<Duration>,
            #[serde(default)]
            labels: BTreeMap<String, String>,
        }
        let raw = Raw::deserialize(d)?;
        let group_by_set = raw.group_by.is_some();
        let group_by = raw.group_by.unwrap_or_default();
        let group_by_all = group_by.iter().any(|g| g == "...");
        Ok(Route {
            receiver: raw.receiver,
            group_by,
            group_by_all,
            group_by_set,
            r#match: raw.r#match,
            match_re: raw.match_re,
            matchers: raw.matchers,
            mute_time_intervals: raw.mute_time_intervals,
            active_time_intervals: raw.active_time_intervals,
            r#continue: raw.r#continue,
            routes: raw.routes,
            group_wait: raw.group_wait,
            group_interval: raw.group_interval,
            repeat_interval: raw.repeat_interval,
            labels: raw.labels,
        })
    }
}

impl Route {
    pub fn matches(&self, labels: &BTreeMap<String, String>) -> bool {
        self.r#match.iter().all(|(k, v)| labels.get(k) == Some(v))
            && self.match_re.iter().all(|(k, re)| {
                re.regex
                    .is_match(labels.get(k).map(String::as_str).unwrap_or(""))
            })
            && self.matchers.matches(labels)
    }
    pub fn walk(&self, f: &mut impl FnMut(&Route) -> Result<(), String>) -> Result<(), String> {
        for r in &self.routes {
            r.walk(f)?;
        }
        f(self)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InhibitRule {
    #[serde(default, skip_serializing_if = "omit")]
    pub name: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub source_match: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "omit")]
    pub source_match_re: BTreeMap<String, Regexp>,
    #[serde(default, skip_serializing_if = "Matchers::is_empty")]
    pub source_matchers: Matchers,
    #[serde(default, skip_serializing_if = "omit")]
    pub target_match: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "omit")]
    pub target_match_re: BTreeMap<String, Regexp>,
    #[serde(default, skip_serializing_if = "Matchers::is_empty")]
    pub target_matchers: Matchers,
    #[serde(default, skip_serializing_if = "omit")]
    pub equal: Vec<String>,
}
impl InhibitRule {
    pub fn source_matches(&self, l: &BTreeMap<String, String>) -> bool {
        map_matches(
            &self.source_match,
            &self.source_match_re,
            &self.source_matchers,
            l,
        )
    }
    pub fn target_matches(&self, l: &BTreeMap<String, String>) -> bool {
        map_matches(
            &self.target_match,
            &self.target_match_re,
            &self.target_matchers,
            l,
        )
    }
}
fn map_matches(
    m: &BTreeMap<String, String>,
    re: &BTreeMap<String, Regexp>,
    ms: &Matchers,
    l: &BTreeMap<String, String>,
) -> bool {
    m.iter().all(|(k, v)| l.get(k) == Some(v))
        && re
            .iter()
            .all(|(k, r)| r.regex.is_match(l.get(k).map(String::as_str).unwrap_or("")))
        && ms.matches(l)
}

macro_rules! receiver_config {
    ($name:ident { $( $(#[$attr:meta])* $field:ident : $ty:ty = $def:expr ),* $(,)? }) => {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct $name {
            pub send_resolved: bool,
            $( $(#[$attr])* pub $field : $ty, )*
        }
        impl Default for $name { fn default() -> Self { Self { send_resolved: true, $( $field: $def ),* } } }
    };
    ($name:ident, send_resolved = $send:expr, { $( $(#[$attr:meta])* $field:ident : $ty:ty = $def:expr ),* $(,)? }) => {
        #[derive(Debug, Clone, Serialize, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct $name {
            pub send_resolved: bool,
            $( $(#[$attr])* pub $field : $ty, )*
        }
        impl Default for $name { fn default() -> Self { Self { send_resolved: $send, $( $field: $def ),* } } }
    };
}
/// A nested notifier block (no `send_resolved`).
macro_rules! sub_config {
    ($name:ident { $( $(#[$attr:meta])* $field:ident : $ty:ty ),* $(,)? }) => {
        #[derive(Debug, Clone, Default, Serialize, Deserialize)]
        #[serde(default, deny_unknown_fields)]
        pub struct $name {
            $( $(#[$attr])* pub $field : $ty, )*
        }
    };
}
receiver_config!(WebhookConfig {
    #[serde(skip_serializing_if = "omit")]
    http_config: Option<HttpConfig> = None,
    #[serde(skip_serializing_if = "omit")]
    url: SecretTemplateUrl = SecretTemplateUrl::default(),
    url_file: String = String::new(),
    max_alerts: u64 = 0,
    #[serde(with = "duration")]
    timeout: GoDuration = GoDuration::ZERO,
    #[serde(skip_serializing_if = "omit")]
    payload: Option<serde_json::Value> = None,
});
impl WebhookConfig {
    fn validate(&self) -> Result<(), String> {
        if self.url.0.is_empty() && self.url_file.is_empty() {
            return Err("one of url or url_file must be configured".into());
        }
        if !self.url.0.is_empty() && !self.url_file.is_empty() {
            return Err("at most one of url & url_file must be configured".into());
        }
        Ok(())
    }
}

sub_config!(EmailThreading {
    #[serde(skip_serializing_if = "omit")]
    enabled: bool,
    #[serde(skip_serializing_if = "omit")]
    thread_by_date: String,
});
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EmailConfig {
    #[serde(default)]
    pub send_resolved: bool,
    #[serde(default, skip_serializing_if = "omit")]
    pub to: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub from: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub hello: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub smarthost: HostPort,
    #[serde(default, skip_serializing_if = "omit")]
    pub auth_username: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub auth_password: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub auth_password_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub auth_secret: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub auth_secret_file: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub auth_identity: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub headers: BTreeMap<String, String>,
    #[serde(default = "email_html", skip_serializing_if = "omit")]
    pub html: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub text: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub require_tls: Option<bool>,
    #[serde(default, skip_serializing_if = "omit")]
    pub tls_config: Option<TlsConfig>,
    #[serde(default, skip_serializing_if = "omit")]
    pub force_implicit_tls: Option<bool>,
    #[serde(default, skip_serializing_if = "omit")]
    pub threading: EmailThreading,
}
fn email_html() -> String {
    "{{ template \"email.default.html\" . }}".into()
}
impl Default for EmailConfig {
    fn default() -> Self {
        Self {
            send_resolved: false,
            to: String::new(),
            from: String::new(),
            hello: String::new(),
            smarthost: HostPort::default(),
            auth_username: String::new(),
            auth_password: Secret::default(),
            auth_password_file: String::new(),
            auth_secret: Secret::default(),
            auth_secret_file: String::new(),
            auth_identity: String::new(),
            headers: BTreeMap::new(),
            html: email_html(),
            text: String::new(),
            require_tls: None,
            tls_config: None,
            force_implicit_tls: None,
            threading: EmailThreading::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct SlackField {
    #[serde(default, skip_serializing_if = "omit")]
    pub title: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub value: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub short: Option<bool>,
}
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct SlackConfirmationField {
    #[serde(default, skip_serializing_if = "omit")]
    pub text: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub title: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub ok_text: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub dismiss_text: String,
}
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(deny_unknown_fields)]
pub struct SlackAction {
    #[serde(default, skip_serializing_if = "omit")]
    pub r#type: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub text: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub url: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub style: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub name: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub value: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub confirm: Option<SlackConfirmationField>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SlackConfig {
    pub send_resolved: bool,
    #[serde(skip_serializing_if = "omit")]
    pub http_config: Option<HttpConfig>,
    #[serde(skip_serializing_if = "omit")]
    pub api_url: Option<SecretUrl>,
    #[serde(skip_serializing_if = "omit")]
    pub api_url_file: String,
    #[serde(skip_serializing_if = "omit")]
    pub app_token: Secret,
    #[serde(skip_serializing_if = "omit")]
    pub app_token_file: String,
    #[serde(skip_serializing_if = "omit")]
    pub app_url: Option<Url>,
    #[serde(skip_serializing_if = "omit")]
    pub channel: String,
    #[serde(skip_serializing_if = "omit")]
    pub username: String,
    #[serde(skip_serializing_if = "omit")]
    pub color: String,
    #[serde(skip_serializing_if = "omit")]
    pub title: String,
    #[serde(skip_serializing_if = "omit")]
    pub title_link: String,
    #[serde(skip_serializing_if = "omit")]
    pub pretext: String,
    #[serde(skip_serializing_if = "omit")]
    pub text: String,
    #[serde(skip_serializing_if = "omit")]
    pub message_text: String,
    #[serde(skip_serializing_if = "omit")]
    pub fields: Vec<SlackField>,
    pub short_fields: bool,
    #[serde(skip_serializing_if = "omit")]
    pub footer: String,
    #[serde(skip_serializing_if = "omit")]
    pub fallback: String,
    #[serde(skip_serializing_if = "omit")]
    pub callback_id: String,
    #[serde(skip_serializing_if = "omit")]
    pub icon_emoji: String,
    #[serde(skip_serializing_if = "omit")]
    pub icon_url: String,
    #[serde(skip_serializing_if = "omit")]
    pub image_url: String,
    #[serde(skip_serializing_if = "omit")]
    pub thumb_url: String,
    pub link_names: bool,
    #[serde(skip_serializing_if = "omit")]
    pub mrkdwn_in: Vec<String>,
    #[serde(skip_serializing_if = "omit")]
    pub actions: Vec<SlackAction>,
    pub update_message: bool,
    #[serde(default, with = "duration")]
    pub timeout: GoDuration,
}
impl Default for SlackConfig {
    fn default() -> Self {
        let t = |s: &str| s.to_string();
        Self {
            send_resolved: false,
            http_config: None,
            api_url: None,
            api_url_file: String::new(),
            app_token: Secret::default(),
            app_token_file: String::new(),
            app_url: None,
            channel: String::new(),
            username: t("{{ template \"slack.default.username\" . }}"),
            color: t("{{ template \"slack.default.color\" . }}"),
            title: t("{{ template \"slack.default.title\" . }}"),
            title_link: t("{{ template \"slack.default.titlelink\" . }}"),
            pretext: t("{{ template \"slack.default.pretext\" . }}"),
            text: t("{{ template \"slack.default.text\" . }}"),
            message_text: String::new(),
            fields: vec![],
            short_fields: false,
            footer: t("{{ template \"slack.default.footer\" . }}"),
            fallback: t("{{ template \"slack.default.fallback\" . }}"),
            callback_id: t("{{ template \"slack.default.callbackid\" . }}"),
            icon_emoji: t("{{ template \"slack.default.iconemoji\" . }}"),
            icon_url: t("{{ template \"slack.default.iconurl\" . }}"),
            image_url: String::new(),
            thumb_url: String::new(),
            link_names: false,
            mrkdwn_in: vec![],
            actions: vec![],
            update_message: false,
            timeout: GoDuration::ZERO,
        }
    }
}

sub_config!(PagerdutyLink {
    #[serde(skip_serializing_if = "omit")]
    href: String,
    #[serde(skip_serializing_if = "omit")]
    text: String,
});
sub_config!(PagerdutyImage {
    #[serde(skip_serializing_if = "omit")]
    src: String,
    #[serde(skip_serializing_if = "omit")]
    alt: String,
    #[serde(skip_serializing_if = "omit")]
    href: String,
});
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct PagerdutyConfig {
    pub send_resolved: bool,
    #[serde(skip_serializing_if = "omit")]
    pub http_config: Option<HttpConfig>,
    #[serde(skip_serializing_if = "omit")]
    pub service_key: Secret,
    #[serde(skip_serializing_if = "omit")]
    pub service_key_file: String,
    #[serde(skip_serializing_if = "omit")]
    pub routing_key: Secret,
    #[serde(skip_serializing_if = "omit")]
    pub routing_key_file: String,
    #[serde(skip_serializing_if = "omit")]
    pub url: Option<Url>,
    #[serde(skip_serializing_if = "omit")]
    pub client: String,
    #[serde(skip_serializing_if = "omit")]
    pub client_url: String,
    #[serde(skip_serializing_if = "omit")]
    pub description: String,
    #[serde(skip_serializing_if = "omit")]
    pub details: BTreeMap<String, serde_json::Value>,
    #[serde(skip_serializing_if = "omit")]
    pub images: Vec<PagerdutyImage>,
    #[serde(skip_serializing_if = "omit")]
    pub links: Vec<PagerdutyLink>,
    #[serde(skip_serializing_if = "omit")]
    pub source: String,
    #[serde(skip_serializing_if = "omit")]
    pub severity: String,
    #[serde(skip_serializing_if = "omit")]
    pub class: String,
    #[serde(skip_serializing_if = "omit")]
    pub component: String,
    #[serde(skip_serializing_if = "omit")]
    pub group: String,
    #[serde(default, with = "duration")]
    pub timeout: GoDuration,
}
impl Default for PagerdutyConfig {
    fn default() -> Self {
        Self {
            send_resolved: true,
            http_config: None,
            service_key: Secret::default(),
            service_key_file: String::new(),
            routing_key: Secret::default(),
            routing_key_file: String::new(),
            url: None,
            client: "{{ template \"pagerduty.default.client\" . }}".into(),
            client_url: "{{ template \"pagerduty.default.clientURL\" . }}".into(),
            description: "{{ template \"pagerduty.default.description\" .}}".into(),
            details: BTreeMap::new(),
            images: vec![],
            links: vec![],
            source: String::new(),
            severity: String::new(),
            class: String::new(),
            component: String::new(),
            group: String::new(),
            timeout: GoDuration::ZERO,
        }
    }
}

sub_config!(OpsGenieResponder {
    #[serde(skip_serializing_if = "omit")]
    id: String,
    #[serde(skip_serializing_if = "omit")]
    name: String,
    #[serde(skip_serializing_if = "omit")]
    username: String,
    #[serde(skip_serializing_if = "omit")]
    r#type: String,
});
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct OpsGenieConfig {
    pub send_resolved: bool,
    #[serde(skip_serializing_if = "omit")]
    pub http_config: Option<HttpConfig>,
    #[serde(skip_serializing_if = "omit")]
    pub api_key: Secret,
    #[serde(skip_serializing_if = "omit")]
    pub api_key_file: String,
    #[serde(skip_serializing_if = "omit")]
    pub api_url: Option<Url>,
    #[serde(skip_serializing_if = "omit")]
    pub message: String,
    #[serde(skip_serializing_if = "omit")]
    pub description: String,
    #[serde(skip_serializing_if = "omit")]
    pub source: String,
    #[serde(skip_serializing_if = "omit")]
    pub details: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "omit")]
    pub entity: String,
    #[serde(skip_serializing_if = "omit")]
    pub responders: Vec<OpsGenieResponder>,
    #[serde(skip_serializing_if = "omit")]
    pub actions: String,
    #[serde(skip_serializing_if = "omit")]
    pub tags: String,
    #[serde(skip_serializing_if = "omit")]
    pub note: String,
    #[serde(skip_serializing_if = "omit")]
    pub priority: String,
    #[serde(skip_serializing_if = "omit")]
    pub update_alerts: bool,
}
impl Default for OpsGenieConfig {
    fn default() -> Self {
        Self {
            send_resolved: true,
            http_config: None,
            api_key: Secret::default(),
            api_key_file: String::new(),
            api_url: None,
            message: "{{ template \"opsgenie.default.message\" . }}".into(),
            description: "{{ template \"opsgenie.default.description\" . }}".into(),
            source: "{{ template \"opsgenie.default.source\" . }}".into(),
            details: BTreeMap::new(),
            entity: String::new(),
            responders: vec![],
            actions: String::new(),
            tags: String::new(),
            note: String::new(),
            priority: String::new(),
            update_alerts: false,
        }
    }
}

receiver_config!(VictorOpsConfig {
    #[serde(skip_serializing_if = "omit")]
    http_config: Option<HttpConfig> = None,
    #[serde(skip_serializing_if = "omit")]
    api_key: Secret = Secret::default(),
    #[serde(skip_serializing_if = "omit")]
    api_key_file: String = String::new(),
    api_url: Option<Url> = None,
    routing_key: String = String::new(),
    message_type: String = "CRITICAL".into(),
    state_message: String = "{{ template \"victorops.default.state_message\" . }}".into(),
    entity_display_name: String = "{{ template \"victorops.default.entity_display_name\" . }}".into(),
    monitoring_tool: String = "{{ template \"victorops.default.monitoring_tool\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    custom_fields: BTreeMap<String,String> = BTreeMap::new(),
});
receiver_config!(PushoverConfig {
    #[serde(skip_serializing_if = "omit")]
    http_config: Option<HttpConfig> = None,
    #[serde(skip_serializing_if = "omit")]
    user_key: Secret = Secret::default(),
    #[serde(skip_serializing_if = "omit")]
    user_key_file: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    token: Secret = Secret::default(),
    #[serde(skip_serializing_if = "omit")]
    token_file: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    title: String = "{{ template \"pushover.default.title\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    message: String = "{{ template \"pushover.default.message\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    url: String = "{{ template \"pushover.default.url\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    url_title: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    device: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    sound: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    priority: String = "{{ if eq .Status \"firing\" }}2{{ else }}0{{ end }}".into(),
    #[serde(with = "text_duration", skip_serializing_if = "omit")]
    retry: GoDuration = GoDuration::from_secs(60),
    #[serde(with = "text_duration", skip_serializing_if = "omit")]
    expire: GoDuration = GoDuration::from_secs(3600),
    #[serde(with = "text_duration", skip_serializing_if = "omit")]
    ttl: GoDuration = GoDuration::ZERO,
    #[serde(skip_serializing_if = "omit")]
    html: bool = false,
    #[serde(skip_serializing_if = "omit")]
    monospace: bool = false,
});
receiver_config!(WechatConfig, send_resolved = false, {
    #[serde(skip_serializing_if = "omit")]
    http_config: Option<HttpConfig> = None,
    #[serde(skip_serializing_if = "omit")]
    api_secret: Secret = Secret::default(),
    #[serde(skip_serializing_if = "omit")]
    api_secret_file: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    corp_id: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    message: String = "{{ template \"wechat.default.message\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    api_url: Option<Url> = None,
    #[serde(skip_serializing_if = "omit")]
    to_user: String = "{{ template \"wechat.default.to_user\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    to_party: String = "{{ template \"wechat.default.to_party\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    to_tag: String = "{{ template \"wechat.default.to_tag\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    agent_id: String = "{{ template \"wechat.default.agent_id\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    message_type: String = "text".into(),
});
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[derive(Default)]
pub struct SigV4Config {
    #[serde(default, skip_serializing_if = "omit")]
    pub region: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub access_key: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub secret_key: Secret,
    #[serde(default, skip_serializing_if = "omit")]
    pub profile: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub role_arn: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub external_id: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct SnsConfig {
    pub send_resolved: bool,
    #[serde(skip_serializing_if = "omit")]
    pub http_config: Option<HttpConfig>,
    #[serde(skip_serializing_if = "omit")]
    pub api_url: String,
    pub sigv4: SigV4Config,
    #[serde(skip_serializing_if = "omit")]
    pub topic_arn: String,
    #[serde(skip_serializing_if = "omit")]
    pub phone_number: String,
    #[serde(skip_serializing_if = "omit")]
    pub target_arn: String,
    #[serde(skip_serializing_if = "omit")]
    pub subject: String,
    #[serde(skip_serializing_if = "omit")]
    pub message: String,
    #[serde(skip_serializing_if = "omit")]
    pub attributes: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "omit")]
    pub use_aws_http_client: bool,
}
impl Default for SnsConfig {
    fn default() -> Self {
        Self {
            send_resolved: true,
            http_config: None,
            api_url: String::new(),
            sigv4: SigV4Config::default(),
            topic_arn: String::new(),
            phone_number: String::new(),
            target_arn: String::new(),
            subject: "{{ template \"sns.default.subject\" . }}".into(),
            message: "{{ template \"sns.default.message\" . }}".into(),
            attributes: BTreeMap::new(),
            use_aws_http_client: false,
        }
    }
}
pub type SNSConfig = SnsConfig;

receiver_config!(TelegramConfig {
    #[serde(skip_serializing_if = "omit")]
    http_config: Option<HttpConfig> = None,
    api_url: Option<Url> = None,
    #[serde(skip_serializing_if = "omit")]
    bot_token: Secret = Secret::default(),
    #[serde(skip_serializing_if = "omit")]
    bot_token_file: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    chat_id: i64 = 0,
    #[serde(skip_serializing_if = "omit")]
    chat_id_file: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    message_thread_id: i64 = 0,
    #[serde(skip_serializing_if = "omit")]
    message: String = "{{ template \"telegram.default.message\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    disable_notifications: bool = false,
    #[serde(skip_serializing_if = "omit")]
    parse_mode: String = "HTML".into(),
});
receiver_config!(WebexConfig {
    #[serde(skip_serializing_if = "omit")]
    http_config: Option<HttpConfig> = None,
    #[serde(skip_serializing_if = "omit")]
    api_url: Option<Url> = None,
    #[serde(skip_serializing_if = "omit")]
    message: String = "{{ template \"webex.default.message\" . }}".into(),
    room_id: String = String::new(),
});
receiver_config!(MSTeamsConfig {
    #[serde(skip_serializing_if = "omit")]
    http_config: Option<HttpConfig> = None,
    #[serde(skip_serializing_if = "omit")]
    webhook_url: Option<SecretUrl> = None,
    #[serde(skip_serializing_if = "omit")]
    webhook_url_file: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    title: String = "{{ template \"msteams.default.title\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    summary: String = "{{ template \"msteams.default.summary\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    text: String = "{{ template \"msteams.default.text\" . }}".into(),
});
receiver_config!(MSTeamsV2Config {
    #[serde(skip_serializing_if = "omit")]
    http_config: Option<HttpConfig> = None,
    #[serde(skip_serializing_if = "omit")]
    webhook_url: Option<SecretUrl> = None,
    #[serde(skip_serializing_if = "omit")]
    webhook_url_file: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    title: String = "{{ template \"msteamsv2.default.title\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    text: String = "{{ template \"msteamsv2.default.text\" . }}".into(),
});
receiver_config!(DiscordConfig {
    #[serde(skip_serializing_if = "omit")]
    http_config: Option<HttpConfig> = None,
    #[serde(skip_serializing_if = "omit")]
    webhook_url: Option<SecretUrl> = None,
    #[serde(skip_serializing_if = "omit")]
    webhook_url_file: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    content: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    title: String = "{{ template \"discord.default.title\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    message: String = "{{ template \"discord.default.message\" . }}".into(),
    #[serde(skip_serializing_if = "omit")]
    username: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    avatar_url: String = String::new(),
});
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JiraFieldConfig {
    #[serde(default, skip_serializing_if = "omit")]
    pub template: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub enable_update: Option<bool>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct JiraConfig {
    pub send_resolved: bool,
    #[serde(skip_serializing_if = "omit")]
    pub http_config: Option<HttpConfig>,
    #[serde(skip_serializing_if = "omit")]
    pub api_url: Option<Url>,
    #[serde(skip_serializing_if = "omit")]
    pub api_type: String,
    #[serde(skip_serializing_if = "omit")]
    pub project: String,
    #[serde(skip_serializing_if = "omit")]
    pub summary: JiraFieldConfig,
    #[serde(skip_serializing_if = "omit")]
    pub description: JiraFieldConfig,
    #[serde(skip_serializing_if = "omit")]
    pub labels: Vec<String>,
    #[serde(skip_serializing_if = "omit")]
    pub priority: String,
    #[serde(skip_serializing_if = "omit")]
    pub issue_type: String,
    #[serde(skip_serializing_if = "omit")]
    pub reopen_transition: String,
    #[serde(skip_serializing_if = "omit")]
    pub resolve_transition: String,
    #[serde(skip_serializing_if = "omit")]
    pub wont_fix_resolution: String,
    #[serde(with = "model_duration", skip_serializing_if = "omit")]
    pub reopen_duration: Duration,
    #[serde(skip_serializing_if = "omit")]
    pub fields: BTreeMap<String, serde_json::Value>,
}
impl Default for JiraConfig {
    fn default() -> Self {
        Self {
            send_resolved: true,
            http_config: None,
            api_url: None,
            api_type: "auto".into(),
            project: String::new(),
            summary: JiraFieldConfig {
                template: "{{ template \"jira.default.summary\" . }}".into(),
                enable_update: None,
            },
            description: JiraFieldConfig {
                template: "{{ template \"jira.default.description\" . }}".into(),
                enable_update: None,
            },
            labels: vec![],
            priority: "{{ template \"jira.default.priority\" . }}".into(),
            issue_type: String::new(),
            reopen_transition: String::new(),
            resolve_transition: String::new(),
            wont_fix_resolution: String::new(),
            reopen_duration: Duration::ZERO,
            fields: BTreeMap::new(),
        }
    }
}
sub_config!(RocketchatAttachmentField { short: Option<bool>, title: String, value: String });
sub_config!(RocketchatAttachmentAction {
    r#type: String,
    text: String,
    url: String,
    image_url: String,
    is_webview: bool,
    webview_height_ratio: String,
    msg: String,
    msg_in_chat_window: bool,
    msg_processing_type: String,
});
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct RocketchatConfig {
    pub send_resolved: bool,
    #[serde(skip_serializing_if = "omit")]
    pub http_config: Option<HttpConfig>,
    #[serde(skip_serializing_if = "omit")]
    pub api_url: Option<Url>,
    #[serde(skip_serializing_if = "omit")]
    pub token_id: Option<Secret>,
    #[serde(skip_serializing_if = "omit")]
    pub token_id_file: String,
    #[serde(skip_serializing_if = "omit")]
    pub token: Option<Secret>,
    #[serde(skip_serializing_if = "omit")]
    pub token_file: String,
    #[serde(skip_serializing_if = "omit")]
    pub channel: String,
    #[serde(skip_serializing_if = "omit")]
    pub color: String,
    #[serde(skip_serializing_if = "omit")]
    pub title: String,
    #[serde(skip_serializing_if = "omit")]
    pub title_link: String,
    #[serde(skip_serializing_if = "omit")]
    pub text: String,
    #[serde(skip_serializing_if = "omit")]
    pub fields: Vec<RocketchatAttachmentField>,
    pub short_fields: bool,
    #[serde(skip_serializing_if = "omit")]
    pub emoji: String,
    #[serde(skip_serializing_if = "omit")]
    pub icon_url: String,
    #[serde(skip_serializing_if = "omit")]
    pub image_url: String,
    #[serde(skip_serializing_if = "omit")]
    pub thumb_url: String,
    pub link_names: bool,
    #[serde(skip_serializing_if = "omit")]
    pub actions: Vec<RocketchatAttachmentAction>,
}
impl Default for RocketchatConfig {
    fn default() -> Self {
        Self {
            send_resolved: false,
            http_config: None,
            api_url: None,
            token_id: None,
            token_id_file: String::new(),
            token: None,
            token_file: String::new(),
            channel: String::new(),
            color: "{{ if eq .Status \"firing\" }}red{{ else }}green{{ end }}".into(),
            title: "{{ template \"rocketchat.default.title\" . }}".into(),
            title_link: "{{ template \"rocketchat.default.titlelink\" . }}".into(),
            text: "{{ template \"rocketchat.default.text\" . }}".into(),
            fields: vec![],
            short_fields: false,
            emoji: "{{ template \"rocketchat.default.emoji\" . }}".into(),
            icon_url: "{{ template \"rocketchat.default.iconurl\" . }}".into(),
            image_url: String::new(),
            thumb_url: String::new(),
            link_names: false,
            actions: vec![],
        }
    }
}
receiver_config!(IncidentioConfig {
    #[serde(skip_serializing_if = "omit")]
    http_config: Option<HttpConfig> = None,
    url: Option<Url> = None,
    url_file: String = String::new(),
    #[serde(skip_serializing_if = "omit")]
    alert_source_token: Secret = Secret::default(),
    #[serde(skip_serializing_if = "omit")]
    alert_source_token_file: String = String::new(),
    max_alerts: u64 = 0,
    #[serde(with = "duration")]
    timeout: GoDuration = GoDuration::ZERO,
});
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MattermostField {
    #[serde(default, skip_serializing_if = "omit")]
    pub title: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub value: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub short: Option<bool>,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MattermostProps {
    #[serde(default, skip_serializing_if = "omit")]
    pub card: String,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MattermostPriority {
    #[serde(default, skip_serializing_if = "omit")]
    pub priority: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub requested_ack: bool,
    #[serde(default, skip_serializing_if = "omit")]
    pub persistent_notifications: bool,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MattermostAttachment {
    #[serde(default, skip_serializing_if = "omit")]
    pub fallback: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub color: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub pretext: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub text: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub author_name: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub author_link: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub author_icon: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub title: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub title_link: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub fields: Vec<MattermostField>,
    #[serde(default, skip_serializing_if = "omit")]
    pub thumb_url: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub footer: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub footer_icon: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub image_url: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct MattermostConfig {
    pub send_resolved: bool,
    #[serde(skip_serializing_if = "omit")]
    pub http_config: Option<HttpConfig>,
    #[serde(skip_serializing_if = "omit")]
    pub webhook_url: Option<SecretUrl>,
    #[serde(skip_serializing_if = "omit")]
    pub webhook_url_file: String,
    #[serde(skip_serializing_if = "omit")]
    pub channel: String,
    #[serde(skip_serializing_if = "omit")]
    pub username: String,
    #[serde(skip_serializing_if = "omit")]
    pub text: String,
    #[serde(skip_serializing_if = "omit")]
    pub fallback: String,
    #[serde(skip_serializing_if = "omit")]
    pub color: String,
    #[serde(skip_serializing_if = "omit")]
    pub pretext: String,
    #[serde(skip_serializing_if = "omit")]
    pub author_name: String,
    #[serde(skip_serializing_if = "omit")]
    pub author_link: String,
    #[serde(skip_serializing_if = "omit")]
    pub author_icon: String,
    #[serde(skip_serializing_if = "omit")]
    pub title: String,
    #[serde(skip_serializing_if = "omit")]
    pub title_link: String,
    #[serde(skip_serializing_if = "omit")]
    pub fields: Vec<MattermostField>,
    #[serde(skip_serializing_if = "omit")]
    pub thumb_url: String,
    #[serde(skip_serializing_if = "omit")]
    pub footer: String,
    #[serde(skip_serializing_if = "omit")]
    pub footer_icon: String,
    #[serde(skip_serializing_if = "omit")]
    pub image_url: String,
    #[serde(skip_serializing_if = "omit")]
    pub icon_url: String,
    #[serde(skip_serializing_if = "omit")]
    pub icon_emoji: String,
    #[serde(skip_serializing_if = "omit")]
    pub attachments: Vec<MattermostAttachment>,
    #[serde(skip_serializing_if = "omit")]
    pub r#type: String,
    #[serde(skip_serializing_if = "omit")]
    pub props: Option<MattermostProps>,
    #[serde(skip_serializing_if = "omit")]
    pub priority: Option<MattermostPriority>,
}
impl Default for MattermostConfig {
    fn default() -> Self {
        Self {
            send_resolved: true,
            http_config: None,
            webhook_url: None,
            webhook_url_file: String::new(),
            channel: String::new(),
            username: "{{ template \"mattermost.default.username\" . }}".into(),
            text: "{{ template \"mattermost.default.text\" . }}".into(),
            fallback: "{{ template \"mattermost.default.fallback\" . }}".into(),
            color: "{{ template \"mattermost.default.color\" . }}".into(),
            pretext: String::new(),
            author_name: String::new(),
            author_link: String::new(),
            author_icon: String::new(),
            title: "{{ template \"mattermost.default.title\" . }}".into(),
            title_link: "{{ template \"mattermost.default.titlelink\" . }}".into(),
            fields: vec![],
            thumb_url: String::new(),
            footer: String::new(),
            footer_icon: String::new(),
            image_url: String::new(),
            icon_url: String::new(),
            icon_emoji: String::new(),
            attachments: vec![],
            r#type: String::new(),
            props: None,
            priority: None,
        }
    }
}

/// A receiver with all integration lists. Empty receivers are valid.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Receiver {
    pub name: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub labels: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub discord_configs: Vec<DiscordConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub email_configs: Vec<EmailConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub incidentio_configs: Vec<IncidentioConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pagerduty_configs: Vec<PagerdutyConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub slack_configs: Vec<SlackConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub webhook_configs: Vec<WebhookConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub opsgenie_configs: Vec<OpsGenieConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub wechat_configs: Vec<WechatConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub pushover_configs: Vec<PushoverConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub victorops_configs: Vec<VictorOpsConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub sns_configs: Vec<SnsConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub telegram_configs: Vec<TelegramConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub webex_configs: Vec<WebexConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub msteams_configs: Vec<MSTeamsConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub msteamsv2_configs: Vec<MSTeamsV2Config>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub jira_configs: Vec<JiraConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rocketchat_configs: Vec<RocketchatConfig>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub mattermost_configs: Vec<MattermostConfig>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TracingConfig {
    #[serde(default, skip_serializing_if = "omit")]
    pub endpoint: String,
    #[serde(default, skip_serializing_if = "omit")]
    pub sampling_fraction: f64,
    #[serde(default, skip_serializing_if = "omit")]
    pub insecure: bool,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventRecorderConfig {
    #[serde(default)]
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[derive(Default)]
pub struct Config {
    #[serde(default)]
    pub global: GlobalConfig,
    #[serde(default, skip_serializing_if = "omit")]
    pub route: Option<Route>,
    #[serde(default, skip_serializing_if = "omit")]
    pub inhibit_rules: Vec<InhibitRule>,
    #[serde(default, skip_serializing_if = "omit")]
    pub receivers: Vec<Receiver>,
    #[serde(default)]
    pub templates: Vec<String>,
    #[serde(default, skip_serializing_if = "omit")]
    pub mute_time_intervals: Vec<MuteTimeInterval>,
    #[serde(default, skip_serializing_if = "omit")]
    pub time_intervals: Vec<TimeInterval>,
    #[serde(default, skip_serializing_if = "omit")]
    pub tracing: TracingConfig,
    #[serde(default, skip_serializing_if = "omit")]
    pub event_recorder: EventRecorderConfig,
    #[serde(skip)]
    pub original: String,
}
impl Config {
    pub fn original(&self) -> &str {
        &self.original
    }
    /// Go `config.Config.String()`: the yaml.v2 marshalling of the config.
    pub fn go_yaml(&self) -> String {
        match serde_yaml::to_string(self) {
            Ok(s) => go_yaml_quoting(&s),
            Err(e) => format!("<error creating config string: {e}>"),
        }
    }
    pub fn global(&self) -> &GlobalConfig {
        &self.global
    }
    pub fn load(input: &str) -> Result<Self, String> {
        let mut c: Self = match serde_yaml::from_str(input) {
            Ok(c) => c,
            Err(serde_err) => {
                // Alertmanager parses with gopkg.in/yaml.v2, whose line numbers
                // differ from yaml.v3/serde_yaml. Use its error style when the
                // document is malformed; otherwise it is a type error.
                return match mimir_config::yaml_v3::parse_first_document_yaml_v2(input.as_bytes()) {
                    Err(error) => Err(error),
                    Ok(_) => Err(serde_err.to_string()),
                };
            }
        };
        c.original = input.into();
        c.normalize_and_validate()?;
        Ok(c)
    }
    pub fn load_file(path: impl AsRef<Path>) -> Result<Self, String> {
        let p = path.as_ref();
        let input = std::fs::read_to_string(p).map_err(|e| e.to_string())?;
        let mut c = Self::load(&input)?;
        let base = p.parent().unwrap_or_else(|| Path::new(""));
        c.resolve_filepaths(base);
        Ok(c)
    }
    fn resolve_filepaths(&mut self, base: &Path) {
        for t in &mut self.templates {
            if !Path::new(t).is_absolute() {
                *t = base.join(&t).to_string_lossy().into_owned();
            }
        }
    }
    /// Build a time-interval lookup covering both current and deprecated names.
    pub fn intervener(&self) -> crate::timeinterval::Intervener {
        let mut map = HashMap::new();
        for ti in &self.mute_time_intervals {
            map.insert(ti.name.clone(), ti.time_intervals.clone());
        }
        for ti in &self.time_intervals {
            map.insert(ti.name.clone(), ti.time_intervals.clone());
        }
        crate::timeinterval::Intervener::new(map)
    }
    fn normalize_and_validate(&mut self) -> Result<(), String> {
        let g = self.global.clone();
        g.http_config.validate()?;
        if !g.slack_app_token.is_empty() && !g.slack_app_token_file.is_empty() {
            return Err(
                "at most one of slack_app_token & slack_app_token_file must be configured".into(),
            );
        }
        if g.slack_api_url.is_some() && !g.slack_api_url_file.is_empty() {
            return Err(
                "at most one of slack_api_url & slack_api_url_file must be configured".into(),
            );
        }
        if !g.opsgenie_api_key.is_empty() && !g.opsgenie_api_key_file.is_empty() {
            return Err(
                "at most one of opsgenie_api_key & opsgenie_api_key_file must be configured".into(),
            );
        }
        if !g.victorops_api_key.is_empty() && !g.victorops_api_key_file.is_empty() {
            return Err(
                "at most one of victorops_api_key & victorops_api_key_file must be configured"
                    .into(),
            );
        }
        if !g.telegram_bot_token.is_empty() && !g.telegram_bot_token_file.is_empty() {
            return Err(
                "at most one of telegram_bot_token & telegram_bot_token_file must be configured"
                    .into(),
            );
        }
        if !g.smtp_auth_password.is_empty() && !g.smtp_auth_password_file.is_empty() {
            return Err(
                "at most one of smtp_auth_password & smtp_auth_password_file must be configured"
                    .into(),
            );
        }
        if !g.smtp_auth_secret.is_empty() && !g.smtp_auth_secret_file.is_empty() {
            return Err(
                "at most one of smtp_auth_secret & smtp_auth_secret_file must be configured".into(),
            );
        }
        if !g.wechat_api_secret.is_empty() && !g.wechat_api_secret_file.is_empty() {
            return Err(
                "at most one of wechat_api_secret & wechat_api_secret_file must be configured"
                    .into(),
            );
        }
        if g.mattermost_webhook_url.is_some() && !g.mattermost_webhook_url_file.is_empty() {
            return Err("at most one of mattermost_webhook_url & mattermost_webhook_url_file must be configured".into());
        }
        let mut names = HashMap::new();
        for (i, r) in self.receivers.iter_mut().enumerate() {
            if r.name.is_empty() {
                return Err("missing name in receiver".into());
            }
            if let Some(v) = r.labels.get("name") {
                if v != &r.name {
                    return Err(format!(
                        "receiver label \"name\" must match receiver name {:?}, got {:?}",
                        r.name, v
                    ));
                }
            }
            r.labels.insert("name".into(), r.name.clone());
            if names.insert(r.name.clone(), i).is_some() {
                return Err(format!(
                    "notification config name {:?} is not unique",
                    r.name
                ));
            }
            normalize_receiver(r, &g)?;
        }
        let Some(root) = &self.route else {
            return Err("no route provided in config".into());
        };
        if root.receiver.is_empty() {
            return Err("root route must specify a default receiver".into());
        }
        if !root.r#match.is_empty() || !root.match_re.is_empty() || !root.matchers.is_empty() {
            return Err("root route must not have any matchers".into());
        }
        if !root.mute_time_intervals.is_empty() {
            return Err("root route must not have any mute time intervals".into());
        }
        if !root.active_time_intervals.is_empty() {
            return Err("root route must not have any active time intervals".into());
        }
        if root.r#continue {
            return Err("cannot have continue in root route".into());
        }
        validate_route(root, &names)?;
        let mut tis = HashMap::new();
        for m in &self.mute_time_intervals {
            if m.name.is_empty() {
                return Err("missing name in mute time interval".into());
            }
            if tis.insert(m.name.clone(), ()).is_some() {
                return Err(format!("mute time interval {:?} is not unique", m.name));
            }
        }
        for t in &self.time_intervals {
            if t.name.is_empty() {
                return Err("missing name in time interval".into());
            }
            if tis.insert(t.name.clone(), ()).is_some() {
                return Err(format!("time interval {:?} is not unique", t.name));
            }
        }
        validate_time_refs(root, &tis)?;
        for rule in &self.inhibit_rules {
            for n in rule.source_match.keys().chain(rule.target_match.keys()) {
                if !valid_label_name(n) {
                    return Err(format!("invalid label name {n:?}"));
                }
            }
            for n in &rule.equal {
                if !valid_label_name(n) {
                    return Err(format!("invalid label name {n:?} in equal list"));
                }
            }
        }
        Ok(())
    }
}

/// yaml.v2 emits a string that would resolve to another type (empty, null,
/// bool, number) double-quoted; serde_yaml single-quotes it.
/// Time interval lists yaml.v2 emits in flow style (`yaml:",flow"`).
const FLOW_KEYS: &[&str] = &["weekdays:", "days_of_month:", "months:", "years:"];

fn go_yaml_quoting(s: &str) -> String {
    let lines: Vec<&str> = s.lines().collect();
    let mut out = String::with_capacity(s.len());
    let mut i = 0;
    while i < lines.len() {
        let line = lines[i];
        let indent = line.len() - line.trim_start().len();
        let key = line.trim_start().trim_start_matches("- ");
        if FLOW_KEYS.contains(&key) {
            let item_prefix = format!("{}- ", &line[..indent]);
            let mut items = Vec::new();
            let mut j = i + 1;
            while j < lines.len() && lines[j].starts_with(&item_prefix) {
                items.push(flow_item(&lines[j][item_prefix.len()..]));
                j += 1;
            }
            if !items.is_empty() {
                out.push_str(line);
                out.push_str(" [");
                out.push_str(&items.join(", "));
                out.push_str("]\n");
                i = j;
                continue;
            }
        }
        out.push_str(&requote_line(line));
        out.push('\n');
        i += 1;
    }
    if !s.ends_with('\n') {
        out.pop();
    }
    out
}

/// A scalar in a yaml.v2 flow sequence: non-string-looking values are
/// double-quoted, values with flow indicators single-quoted.
fn flow_item(rendered: &str) -> String {
    let raw = rendered
        .strip_prefix('\'')
        .and_then(|r| r.strip_suffix('\''))
        .map(|r| r.replace("''", "'"))
        .unwrap_or_else(|| rendered.to_string());
    if yaml_resolves_non_string(&raw) {
        format!("\"{raw}\"")
    } else if raw.contains([',', '[', ']', '{', '}', ':', '#', '\'', '"']) {
        format!("'{}'", raw.replace('\'', "''"))
    } else {
        raw
    }
}

fn requote_line(line: &str) -> String {
    if !line.ends_with('\'') {
        if let Some(i) = line.rfind(": ") {
            let value = &line[i + 2..];
            if is_base60_float(value) {
                return format!("{}\"{value}\"", &line[..i + 2]);
            }
        }
        return line.to_string();
    }
    let value_start = match line.rfind(": '") {
        Some(i) => i + 2,
        None => {
            let trimmed = line.trim_start();
            let mut rest = trimmed;
            while let Some(r) = rest.strip_prefix("- ") {
                rest = r;
            }
            if !rest.starts_with('\'') || rest.len() == trimmed.len() {
                return line.to_string();
            }
            line.len() - rest.len()
        }
    };
    let quoted = &line[value_start..];
    if quoted.len() < 2 {
        return line.to_string();
    }
    let inner = &quoted[1..quoted.len() - 1];
    if inner.contains(['\'', '"', '\\']) || !yaml_resolves_non_string(inner) {
        return line.to_string();
    }
    format!("{}\"{inner}\"", &line[..value_start])
}

/// yaml.v2 `resolve`: whether a plain scalar would not be read back as a
/// string.
fn yaml_resolves_non_string(s: &str) -> bool {
    const SPECIAL: &[&str] = &[
        "", "~", "null", "Null", "NULL", "y", "Y", "yes", "Yes", "YES", "n", "N", "no", "No", "NO",
        "true", "True", "TRUE", "false", "False", "FALSE", "on", "On", "ON", "off", "Off", "OFF",
        ".inf", ".Inf", ".INF", "+.inf", "+.Inf", "+.INF", "-.inf", "-.Inf", "-.INF", ".nan",
        ".NaN", ".NAN", "<<",
    ];
    if SPECIAL.contains(&s) || is_base60_float(s) {
        return true;
    }
    let plain = s.replace('_', "");
    let digits = plain.strip_prefix(['+', '-']).unwrap_or(&plain);
    if let Some(hex) = digits.strip_prefix("0x") {
        return !hex.is_empty() && hex.chars().all(|c| c.is_ascii_hexdigit());
    }
    if let Some(bin) = digits.strip_prefix("0b") {
        return !bin.is_empty() && bin.chars().all(|c| c == '0' || c == '1');
    }
    !digits.is_empty()
        && digits
            .chars()
            .next()
            .is_some_and(|c| c.is_ascii_digit() || c == '.')
        && plain.parse::<f64>().is_ok()
}

/// yaml.v2 `isBase60Float`: `^[-+]?[0-9][0-9_]*(?::[0-5]?[0-9])+(?:\.[0-9_]*)?$`.
fn is_base60_float(s: &str) -> bool {
    let s = s.strip_prefix(['+', '-']).unwrap_or(s);
    let (int, frac) = match s.split_once('.') {
        Some((i, f)) => (i, Some(f)),
        None => (s, None),
    };
    if frac.is_some_and(|f| !f.chars().all(|c| c.is_ascii_digit() || c == '_')) {
        return false;
    }
    let mut parts = int.split(':');
    let head = parts.next().unwrap_or_default();
    if !head.starts_with(|c: char| c.is_ascii_digit())
        || !head.chars().all(|c| c.is_ascii_digit() || c == '_')
    {
        return false;
    }
    let mut sexagesimal = 0;
    for p in parts {
        sexagesimal += 1;
        let ok = match p.as_bytes() {
            [d] => d.is_ascii_digit(),
            [a, b] => (b'0'..=b'5').contains(a) && b.is_ascii_digit(),
            _ => false,
        };
        if !ok {
            return false;
        }
    }
    sexagesimal > 0
}

fn validate_route(r: &Route, receivers: &HashMap<String, usize>) -> Result<(), String> {
    let mut seen = HashSet::new();
    for name in &r.group_by {
        if name == "..." {
            continue;
        }
        if !valid_label_name(name) {
            return Err(format!("invalid label name {name:?} in group_by list"));
        }
        if !seen.insert(name) {
            return Err(format!("duplicated label {name:?} in group_by"));
        }
    }
    if r.group_by.iter().any(|x| x == "...") && r.group_by.len() > 1 {
        return Err(
            "cannot have wildcard group_by (`...`) and other labels at the same time".into(),
        );
    }
    if let Some(d) = r.group_interval {
        if d.is_zero() {
            return Err("group_interval cannot be zero".into());
        }
    }
    if let Some(d) = r.repeat_interval {
        if d.is_zero() {
            return Err("repeat_interval cannot be zero".into());
        }
    }
    for n in r.r#match.keys().chain(r.labels.keys()) {
        if !valid_label_name(n) {
            return Err(format!("invalid label name {n:?}"));
        }
    }
    if !r.receiver.is_empty() && !receivers.contains_key(&r.receiver) {
        return Err(format!("undefined receiver {:?} used in route", r.receiver));
    }
    for child in &r.routes {
        validate_route(child, receivers)?;
    }
    Ok(())
}
fn validate_time_refs(r: &Route, names: &HashMap<String, ()>) -> Result<(), String> {
    for child in &r.routes {
        validate_time_refs(child, names)?;
    }
    for n in &r.active_time_intervals {
        if !names.contains_key(n) {
            return Err(format!("undefined time interval {n:?} used in route"));
        }
    }
    for n in &r.mute_time_intervals {
        if !names.contains_key(n) {
            return Err(format!("undefined time interval {n:?} used in route"));
        }
    }
    Ok(())
}
fn normalize_receiver(r: &mut Receiver, g: &GlobalConfig) -> Result<(), String> {
    for w in &r.webhook_configs {
        w.validate()?;
    }
    for e in &mut r.email_configs {
        if e.to.is_empty() {
            return Err("missing to address in email config".into());
        }
        if e.smarthost.is_empty() {
            e.smarthost = g.smtp_smarthost.clone();
        }
        if e.smarthost.is_empty() {
            return Err("no global SMTP smarthost set".into());
        }
        if e.from.is_empty() {
            e.from = g.smtp_from.clone();
        }
        if e.from.is_empty() {
            return Err("no global SMTP from set".into());
        }
        if e.hello.is_empty() {
            e.hello = g.smtp_hello.clone();
        }
        if e.auth_username.is_empty() {
            e.auth_username = g.smtp_auth_username.clone();
        }
        if e.auth_password.is_empty() && e.auth_password_file.is_empty() {
            e.auth_password = g.smtp_auth_password.clone();
            e.auth_password_file = g.smtp_auth_password_file.clone();
        }
        if e.require_tls.is_none() {
            e.require_tls = Some(g.smtp_require_tls);
        }
        if e.force_implicit_tls.is_none() {
            e.force_implicit_tls = g.smtp_force_implicit_tls;
        }
        if e.tls_config.is_none() {
            e.tls_config = Some(g.smtp_tls_config.clone());
        }
    }
    for s in &mut r.slack_configs {
        for a in &mut s.actions {
            if a.r#type.is_empty() {
                return Err("missing type in Slack action configuration".into());
            }
            if a.text.is_empty() {
                return Err("missing text in Slack action configuration".into());
            }
            if a.confirm.as_ref().is_some_and(|c| c.text.is_empty()) {
                return Err("missing text in Slack confirmation configuration".into());
            }
            if !a.url.is_empty() {
                a.name.clear();
                a.value.clear();
                a.confirm = None;
            } else if a.name.is_empty() {
                return Err("missing name or url in Slack action configuration".into());
            }
        }
        for field in &s.fields {
            if field.title.is_empty() {
                return Err("missing title in Slack field configuration".into());
            }
            if field.value.is_empty() {
                return Err("missing value in Slack field configuration".into());
            }
        }
        if s.api_url.is_some() && !s.api_url_file.is_empty() {
            return Err("at most one of api_url & api_url_file must be configured".into());
        }
        if !s.app_token.is_empty() && !s.app_token_file.is_empty() {
            return Err("at most one of app_token & app_token_file must be configured".into());
        }
        if (s.api_url.is_some() || !s.api_url_file.is_empty())
            && (!s.app_token.is_empty() || !s.app_token_file.is_empty())
        {
            return Err(
                "at most one of api_url/api_url_file & app_token/app_token_file must be configured"
                    .into(),
            );
        }
        if s.app_url.is_none() {
            s.app_url = g.slack_app_url.clone();
        }
        if s.app_url.is_none() {
            return Err("no global Slack App URL set".into());
        }
        if s.app_token.is_empty()
            && s.app_token_file.is_empty()
            && s.http_config
                .as_ref()
                .is_none_or(|h| h.authorization.is_none())
            && s.api_url.is_none()
        {
            s.app_token = g.slack_app_token.clone();
            s.app_token_file = g.slack_app_token_file.clone();
        }
        if s.api_url.is_none() && s.api_url_file.is_empty() {
            s.api_url = g.slack_api_url.clone();
            s.api_url_file = g.slack_api_url_file.clone();
        }
        if s.api_url.is_none()
            && s.api_url_file.is_empty()
            && s.app_token.is_empty()
            && s.app_token_file.is_empty()
        {
            return Err("no Slack API URL nor App token set either inline or in a file".into());
        }
    }
    for p in &mut r.pagerduty_configs {
        if p.routing_key.is_empty()
            && p.routing_key_file.is_empty()
            && p.service_key.is_empty()
            && p.service_key_file.is_empty()
        {
            return Err("missing service or routing key in PagerDuty config".into());
        }
        if !p.routing_key.is_empty() && !p.routing_key_file.is_empty() {
            return Err("at most one of routing_key & routing_key_file must be configured".into());
        }
        if !p.service_key.is_empty() && !p.service_key_file.is_empty() {
            return Err("at most one of service_key & service_key_file must be configured".into());
        }
        if p.url.is_none() {
            p.url = g.pagerduty_url.clone();
        }
        if p.url.is_none() {
            return Err("no global PagerDuty URL set".into());
        }
        if p.source.is_empty() {
            p.source = p.client.clone();
        }
    }
    for o in &mut r.opsgenie_configs {
        if !o.api_key.is_empty() && !o.api_key_file.is_empty() {
            return Err("at most one of api_key & api_key_file must be configured".into());
        }
        for resp in &o.responders {
            let templated = resp.r#type.contains("{{");
            let ty = if templated {
                resp.r#type.clone()
            } else {
                resp.r#type.to_lowercase()
            };
            let shown = format!("{{{} {} {} {}}}", resp.id, resp.name, resp.username, ty);
            if resp.id.is_empty() && resp.username.is_empty() && resp.name.is_empty() {
                return Err(format!(
                    "opsGenieConfig responder {shown} has to have at least one of id, username or name specified"
                ));
            }
            if templated {
                crate::template::validate_builtin_template_source("", &resp.r#type).map_err(|e| {
                    format!(
                        "opsGenieConfig responder {shown} type contains invalid template syntax: {e}"
                    )
                })?;
            }
            if !templated
                && !matches!(
                    ty.as_str(),
                    "team" | "teams" | "user" | "escalation" | "schedule"
                )
            {
                return Err(format!(
                    "opsGenieConfig responder {shown} type does not match valid options ^(team|teams|user|escalation|schedule)$"
                ));
            }
        }
        if o.api_url.is_none() {
            o.api_url = g.opsgenie_api_url.clone();
        }
        if o.api_url.is_none() {
            return Err("no global OpsGenie URL set".into());
        }
        if let Some(u) = &mut o.api_url {
            u.set_path_trailing_slash();
        }
        if o.api_key.is_empty() {
            o.api_key = g.opsgenie_api_key.clone();
        }
        if o.api_key_file.is_empty() {
            o.api_key_file = g.opsgenie_api_key_file.clone();
        }
        if o.api_key.is_empty() && o.api_key_file.is_empty() {
            return Err("no global OpsGenie API Key set either inline or in a file".into());
        }
    }
    for v in &mut r.victorops_configs {
        if v.routing_key.is_empty() {
            return Err("missing Routing key in VictorOps config".into());
        }
        if v.api_url.is_none() {
            v.api_url = g.victorops_api_url.clone();
        }
        if v.api_url.is_none() {
            return Err("no global VictorOps URL set".into());
        }
        if let Some(u) = &mut v.api_url {
            u.set_path_trailing_slash();
        }
        if v.api_key.is_empty() {
            v.api_key = g.victorops_api_key.clone();
        }
        if v.api_key_file.is_empty() {
            v.api_key_file = g.victorops_api_key_file.clone();
        }
        if v.api_key.is_empty() && v.api_key_file.is_empty() {
            return Err("no global VictorOps API Key set".into());
        }
        for k in v.custom_fields.keys() {
            if [
                "routing_key",
                "message_type",
                "state_message",
                "entity_display_name",
                "monitoring_tool",
                "entity_id",
                "entity_state",
            ]
            .contains(&k.as_str())
            {
                return Err(format!("victorOps config contains custom field {k} which cannot be used as it conflicts with the fixed/static fields"));
            }
        }
    }
    for w in &mut r.wechat_configs {
        if w.api_url.is_none() {
            w.api_url = g.wechat_api_url.clone();
        }
        if w.api_url.is_none() {
            return Err("no global Wechat URL set".into());
        }
        if w.corp_id.is_empty() {
            w.corp_id = g.wechat_api_corp_id.clone();
        }
        if w.corp_id.is_empty() {
            return Err("no global Wechat CorpID set".into());
        }
        if w.api_secret.is_empty() && w.api_secret_file.is_empty() {
            w.api_secret = g.wechat_api_secret.clone();
            w.api_secret_file = g.wechat_api_secret_file.clone();
        }
        if w.api_secret.is_empty() && w.api_secret_file.is_empty() {
            return Err("no global Wechat Api Secret set either inline or in a file".into());
        }
        if let Some(u) = &mut w.api_url {
            u.set_path_trailing_slash();
        }
        if !["text", "markdown"].contains(&w.message_type.as_str()) {
            return Err(format!(
                "weChat message type {:?} does not match valid options ^(text|markdown)$",
                w.message_type
            ));
        }
    }
    for p in &mut r.pushover_configs {
        if p.user_key.is_empty() && p.user_key_file.is_empty() {
            return Err("one of user_key or user_key_file must be configured".into());
        }
        if !p.user_key.is_empty() && !p.user_key_file.is_empty() {
            return Err("at most one of user_key & user_key_file must be configured".into());
        }
        if p.token.is_empty() && p.token_file.is_empty() {
            return Err("one of token or token_file must be configured".into());
        }
        if !p.token.is_empty() && !p.token_file.is_empty() {
            return Err("at most one of token & token_file must be configured".into());
        }
        if p.html && p.monospace {
            return Err("at most one of monospace & html must be configured".into());
        }
    }
    for s in &r.sns_configs {
        let c = [
            s.target_arn.is_empty(),
            s.topic_arn.is_empty(),
            s.phone_number.is_empty(),
        ]
        .iter()
        .filter(|x| **x)
        .count();
        if c != 2 {
            return Err(
                "must provide either a Target ARN, Topic ARN, or Phone Number for SNS config"
                    .into(),
            );
        }
    }
    for t in &mut r.telegram_configs {
        if t.api_url.is_none() {
            t.api_url = g.telegram_api_url.clone();
        }
        if t.bot_token.is_empty() && t.bot_token_file.is_empty() {
            t.bot_token = g.telegram_bot_token.clone();
            t.bot_token_file = g.telegram_bot_token_file.clone();
        }
        if t.bot_token.is_empty() && t.bot_token_file.is_empty() {
            return Err("missing bot_token or bot_token_file on telegram_config".into());
        }
        if !t.bot_token.is_empty() && !t.bot_token_file.is_empty() {
            return Err("at most one of bot_token & bot_token_file must be configured".into());
        }
        if t.chat_id == 0 && t.chat_id_file.is_empty() {
            return Err("missing chat_id or chat_id_file on telegram_config".into());
        }
        if t.chat_id != 0 && !t.chat_id_file.is_empty() {
            return Err("at most one of chat_id & chat_id_file must be configured".into());
        }
        if !t.parse_mode.is_empty()
            && !["Markdown", "MarkdownV2", "HTML"].contains(&t.parse_mode.as_str())
        {
            return Err("unknown parse_mode on telegram_config, must be Markdown, MarkdownV2, HTML or empty string".into());
        }
    }
    for w in &mut r.webex_configs {
        if w.room_id.is_empty() {
            return Err("missing room_id on webex_config".into());
        }
        if w.http_config.as_ref().is_none_or(|h| {
            h.authorization.is_none() && h.bearer_token.is_empty() && h.bearer_token_file.is_empty()
        }) {
            return Err("missing webex_configs.http_config.authorization".into());
        }
        if w.api_url.is_none() {
            w.api_url = g.webex_api_url.clone();
        }
        if w.api_url.is_none() {
            return Err("no global Webex URL set".into());
        }
    }
    for m in &r.msteams_configs {
        if m.webhook_url.is_none() && m.webhook_url_file.is_empty() {
            return Err("no msteams webhook URL or URLFile provided".into());
        }
    }
    for m in &r.msteamsv2_configs {
        if m.webhook_url.is_none() && m.webhook_url_file.is_empty() {
            return Err("no msteamsv2 webhook URL or URLFile provided".into());
        }
    }
    for d in &r.discord_configs {
        if d.webhook_url.is_none() && d.webhook_url_file.is_empty() {
            return Err("no discord webhook URL or URLFile provided".into());
        }
        if d.webhook_url.is_some() && !d.webhook_url_file.is_empty() {
            return Err("at most one of webhook_url & webhook_url_file must be configured".into());
        }
    }
    for j in &mut r.jira_configs {
        if j.project.is_empty() {
            return Err("missing project in jira_config".into());
        }
        if j.issue_type.is_empty() {
            return Err("missing issue_type in jira_config".into());
        }
        if !["auto", "cloud", "datacenter"].contains(&j.api_type.as_str()) {
            return Err(
                "unknown api_type on jira_config, must be auto, cloud or datacenter".into(),
            );
        }
        if j.api_url.is_none() {
            j.api_url = g.jira_api_url.clone();
        }
        if j.api_url.is_none() {
            return Err("no global Jira Cloud URL set".into());
        }
    }
    for rc in &mut r.rocketchat_configs {
        if rc.api_url.is_none() {
            rc.api_url = g.rocketchat_api_url.clone();
        }
        if rc.token_id.is_none() {
            rc.token_id = g.rocketchat_token_id.clone();
        }
        if rc.token_id_file.is_empty() {
            rc.token_id_file = g.rocketchat_token_id_file.clone();
        }
        if rc.token_id.is_none() && rc.token_id_file.is_empty() {
            return Err("no global Rocketchat TokenID set either inline or in a file".into());
        }
        if rc.token.is_none() {
            rc.token = g.rocketchat_token.clone();
        }
        if rc.token_file.is_empty() {
            rc.token_file = g.rocketchat_token_file.clone();
        }
        if rc.token.is_none() && rc.token_file.is_empty() {
            return Err("no global Rocketchat Token set either inline or in a file".into());
        }
    }
    for m in &mut r.mattermost_configs {
        if m.webhook_url.is_none() && m.webhook_url_file.is_empty() {
            if g.mattermost_webhook_url.is_none() && g.mattermost_webhook_url_file.is_empty() {
                return Err("missing webhook_url or webhook_url_file on mattermost_config".into());
            }
            m.webhook_url = g.mattermost_webhook_url.clone();
            m.webhook_url_file = g.mattermost_webhook_url_file.clone();
        }
        if m.webhook_url.is_some() && !m.webhook_url_file.is_empty() {
            return Err("at most one of webhook_url & webhook_url_file must be configured".into());
        }
    }
    for i in &r.incidentio_configs {
        if i.url.is_none() && i.url_file.is_empty() {
            return Err("one of url or url_file must be configured".into());
        }
        if i.url.is_some() && !i.url_file.is_empty() {
            return Err("at most one of url & url_file must be configured".into());
        }
    }
    for e in &mut r.email_configs {
        normalize_email_headers(e)?;
    }
    for p in &mut r.pagerduty_configs {
        for (k, v) in DEFAULT_PAGERDUTY_DETAILS {
            p.details
                .entry((*k).to_string())
                .or_insert_with(|| serde_json::Value::String((*v).to_string()));
        }
    }
    default_http_configs(r, g)?;
    for s in &mut r.slack_configs {
        if s.app_token.is_empty() && s.app_token_file.is_empty() {
            continue;
        }
        let http = s.http_config.get_or_insert_with(|| g.http_config.clone());
        if http.authorization.is_some() {
            return Err("http authorization can't be set when using Slack App tokens".into());
        }
        http.authorization = Some(Authorization {
            r#type: "Bearer".into(),
            credentials: s.app_token.clone(),
            credentials_file: s.app_token_file.clone(),
            credentials_ref: String::new(),
        });
        s.api_url = s.app_url.clone().map(SecretUrl::new);
    }
    Ok(())
}

/// Go `DefaultPagerdutyDetails`.
pub const DEFAULT_PAGERDUTY_DETAILS: &[(&str, &str)] = &[
    ("firing", "{{ .Alerts.Firing | toJson }}"),
    ("resolved", "{{ .Alerts.Resolved | toJson }}"),
    ("num_firing", "{{ .Alerts.Firing | len }}"),
    ("num_resolved", "{{ .Alerts.Resolved | len }}"),
];

/// Go `DefaultEmailSubject`.
pub const DEFAULT_EMAIL_SUBJECT: &str = "{{ template \"email.default.subject\" . }}";

/// Go `EmailConfig.UnmarshalYAML` header canonicalization plus the
/// Subject/To/From defaults `email.New` writes into the shared config.
fn normalize_email_headers(e: &mut EmailConfig) -> Result<(), String> {
    let mut normalized = BTreeMap::new();
    for (h, v) in std::mem::take(&mut e.headers) {
        let key = canonical_mime_header_key(&h);
        if normalized.insert(key.clone(), v).is_some() {
            return Err(format!("duplicate header {key:?} in email config"));
        }
    }
    if e.threading.enabled {
        if normalized.contains_key("References") {
            return Err("conflicting configuration: threading.enabled conflicts with custom References header".into());
        }
        if normalized.contains_key("In-Reply-To") {
            return Err("conflicting configuration: threading.enabled conflicts with custom In-Reply-To header".into());
        }
        if !matches!(e.threading.thread_by_date.as_str(), "none" | "daily") {
            return Err("threading.thread_by_date must be either 'none' or 'daily'".into());
        }
    }
    normalized
        .entry("Subject".to_string())
        .or_insert_with(|| DEFAULT_EMAIL_SUBJECT.to_string());
    normalized
        .entry("To".to_string())
        .or_insert_with(|| e.to.clone());
    normalized
        .entry("From".to_string())
        .or_insert_with(|| e.from.clone());
    e.headers = normalized;
    Ok(())
}

/// Go `textproto.CanonicalMIMEHeaderKey`.
fn canonical_mime_header_key(s: &str) -> String {
    let token = |c: u8| c.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&c);
    if s.is_empty() || !s.bytes().all(token) {
        return s.to_string();
    }
    let mut upper = true;
    s.chars()
        .map(|c| {
            let out = if upper {
                c.to_ascii_uppercase()
            } else {
                c.to_ascii_lowercase()
            };
            upper = c == '-';
            out
        })
        .collect()
}

/// Go `Config.UnmarshalYAML`: a notifier without its own `http_config` gets
/// a copy of the global one.
fn default_http_configs(r: &mut Receiver, g: &GlobalConfig) -> Result<(), String> {
    macro_rules! default_http {
        ($($list:ident),*) => {
            $(for c in &mut r.$list {
                match &c.http_config {
                    Some(own) => own.validate()?,
                    None => c.http_config = Some(g.http_config.clone()),
                }
            })*
        };
    }
    default_http!(
        webhook_configs,
        slack_configs,
        pushover_configs,
        pagerduty_configs,
        incidentio_configs,
        opsgenie_configs,
        wechat_configs,
        victorops_configs,
        sns_configs,
        telegram_configs,
        discord_configs,
        webex_configs,
        msteams_configs,
        msteamsv2_configs,
        jira_configs,
        rocketchat_configs,
        mattermost_configs
    );
    Ok(())
}

/// Parse an Alertmanager YAML document (compatibility entry point).
pub fn load(input: &str) -> Result<Config, String> {
    Config::load(input)
}

#[cfg(test)]
mod tests {
    use super::*;

    // Go `config.Config.String()` output captured from Mimir 3.2.5's
    // /alertmanager/api/v2/status for the same inputs.
    #[test]
    fn go_yaml_matches_go_config_string() {
        let fallback = Config::load(
            "route:\n  receiver: empty-receiver\nreceivers:\n  - name: empty-receiver\n",
        )
        .unwrap();
        assert_eq!(fallback.go_yaml(), GO_FALLBACK);
        let rich = Config::load(RICH_INPUT).unwrap();
        assert_eq!(rich.go_yaml(), GO_RICH);
    }

    const GO_FALLBACK: &str = r#"global:
  resolve_timeout: 5m
  http_config:
    follow_redirects: true
    enable_http2: true
  smtp_hello: localhost
  smtp_require_tls: true
  smtp_tls_config:
    insecure_skip_verify: false
  slack_app_url: https://slack.com/api/chat.postMessage
  pagerduty_url: https://events.pagerduty.com/v2/enqueue
  opsgenie_api_url: https://api.opsgenie.com/
  wechat_api_url: https://qyapi.weixin.qq.com/cgi-bin/
  victorops_api_url: https://alert.victorops.com/integrations/generic/20131114/alert/
  telegram_api_url: https://api.telegram.org
  webex_api_url: https://webexapis.com/v1/messages
  rocketchat_api_url: https://open.rocket.chat/
route:
  receiver: empty-receiver
  continue: false
receivers:
- name: empty-receiver
  labels:
    name: empty-receiver
templates: []
"#;

    const RICH_INPUT: &str = r#"global:
  smtp_smarthost: 'localhost:25'
  smtp_from: 'am@example.org'
  slack_api_url: 'https://hooks.slack.com/services/x'
  opsgenie_api_key: 'k'
route:
  receiver: default
  group_by: ['alertname', 'job']
  group_wait: 10ms
  routes:
    - receiver: pd
      matchers: ['severity="page"']
      continue: true
      mute_time_intervals: [nights]
inhibit_rules:
  - source_matchers: ['severity="critical"']
    target_matchers: ['severity="warning"']
    equal: ['alertname']
time_intervals:
  - name: nights
    time_intervals:
      - times:
          - start_time: '00:00'
            end_time: '06:00'
        weekdays: ['monday:friday']
receivers:
  - name: default
    webhook_configs:
      - url: http://127.0.0.1:9/hook
        send_resolved: false
        max_alerts: 5
    email_configs:
      - to: 'ops@example.org'
    slack_configs:
      - channel: '#ops'
        actions:
          - type: button
            text: ack
            url: http://x
  - name: pd
    pagerduty_configs:
      - routing_key: 'abc'
        links:
          - href: http://l
            text: link
    opsgenie_configs:
      - responders:
          - name: team
            type: team
"#;

    const GO_RICH: &str = r#"global:
  resolve_timeout: 5m
  http_config:
    follow_redirects: true
    enable_http2: true
  smtp_from: am@example.org
  smtp_hello: localhost
  smtp_smarthost: localhost:25
  smtp_require_tls: true
  smtp_tls_config:
    insecure_skip_verify: false
  slack_api_url: <secret>
  slack_app_url: https://slack.com/api/chat.postMessage
  pagerduty_url: https://events.pagerduty.com/v2/enqueue
  opsgenie_api_url: https://api.opsgenie.com/
  opsgenie_api_key: <secret>
  wechat_api_url: https://qyapi.weixin.qq.com/cgi-bin/
  victorops_api_url: https://alert.victorops.com/integrations/generic/20131114/alert/
  telegram_api_url: https://api.telegram.org
  webex_api_url: https://webexapis.com/v1/messages
  rocketchat_api_url: https://open.rocket.chat/
route:
  receiver: default
  group_by:
  - alertname
  - job
  continue: false
  routes:
  - receiver: pd
    matchers:
    - severity="page"
    mute_time_intervals:
    - nights
    continue: true
  group_wait: 10ms
inhibit_rules:
- source_matchers:
  - severity="critical"
  target_matchers:
  - severity="warning"
  equal:
  - alertname
receivers:
- name: default
  labels:
    name: default
  email_configs:
  - send_resolved: false
    to: ops@example.org
    from: am@example.org
    hello: localhost
    smarthost: localhost:25
    headers:
      From: am@example.org
      Subject: '{{ template "email.default.subject" . }}'
      To: ops@example.org
    html: '{{ template "email.default.html" . }}'
    require_tls: true
    tls_config:
      insecure_skip_verify: false
  slack_configs:
  - send_resolved: false
    http_config:
      follow_redirects: true
      enable_http2: true
    api_url: <secret>
    app_url: https://slack.com/api/chat.postMessage
    channel: '#ops'
    username: '{{ template "slack.default.username" . }}'
    color: '{{ template "slack.default.color" . }}'
    title: '{{ template "slack.default.title" . }}'
    title_link: '{{ template "slack.default.titlelink" . }}'
    pretext: '{{ template "slack.default.pretext" . }}'
    text: '{{ template "slack.default.text" . }}'
    short_fields: false
    footer: '{{ template "slack.default.footer" . }}'
    fallback: '{{ template "slack.default.fallback" . }}'
    callback_id: '{{ template "slack.default.callbackid" . }}'
    icon_emoji: '{{ template "slack.default.iconemoji" . }}'
    icon_url: '{{ template "slack.default.iconurl" . }}'
    link_names: false
    actions:
    - type: button
      text: ack
      url: http://x
    update_message: false
    timeout: 0s
  webhook_configs:
  - send_resolved: false
    http_config:
      follow_redirects: true
      enable_http2: true
    url: <secret>
    url_file: ""
    max_alerts: 5
    timeout: 0s
- name: pd
  labels:
    name: pd
  pagerduty_configs:
  - send_resolved: true
    http_config:
      follow_redirects: true
      enable_http2: true
    routing_key: <secret>
    url: https://events.pagerduty.com/v2/enqueue
    client: '{{ template "pagerduty.default.client" . }}'
    client_url: '{{ template "pagerduty.default.clientURL" . }}'
    description: '{{ template "pagerduty.default.description" .}}'
    details:
      firing: '{{ .Alerts.Firing | toJson }}'
      num_firing: '{{ .Alerts.Firing | len }}'
      num_resolved: '{{ .Alerts.Resolved | len }}'
      resolved: '{{ .Alerts.Resolved | toJson }}'
    links:
    - href: http://l
      text: link
    source: '{{ template "pagerduty.default.client" . }}'
    timeout: 0s
  opsgenie_configs:
  - send_resolved: true
    http_config:
      follow_redirects: true
      enable_http2: true
    api_key: <secret>
    api_url: https://api.opsgenie.com/
    message: '{{ template "opsgenie.default.message" . }}'
    description: '{{ template "opsgenie.default.description" . }}'
    source: '{{ template "opsgenie.default.source" . }}'
    responders:
    - name: team
      type: team
templates: []
time_intervals:
- name: nights
  time_intervals:
  - times:
    - start_time: "00:00"
      end_time: "06:00"
    weekdays: ['monday:friday']
"#;

    fn cfg(route: &str) -> String {
        format!("route:\n{route}receivers:\n- name: default\n")
    }

    #[test]
    fn defaults_are_loaded() {
        let c = Config::load(&cfg("  receiver: default\n")).unwrap();
        assert_eq!(c.global.resolve_timeout, Duration::from_secs(300));
        assert_eq!(c.global.smtp_hello, "localhost");
        assert!(c.global.smtp_require_tls);
        assert!(c.global.pagerduty_url.is_some());
        assert!(c.global.slack_app_url.is_some());
    }

    #[test]
    fn go_durations_are_parsed() {
        let c = Config::load(&cfg("  receiver: default\n  group_wait: 1m30s\n  group_interval: 5m\n  repeat_interval: 4h\n")).unwrap();
        let r = c.route.unwrap();
        assert_eq!(r.group_wait, Some(Duration::from_secs(90)));
        assert_eq!(r.group_interval, Some(Duration::from_secs(300)));
        assert_eq!(r.repeat_interval, Some(Duration::from_secs(14400)));
    }

    #[test]
    fn route_inheritance_and_continue_validation() {
        let c = Config::load("route:\n  receiver: default\n  group_by: [a]\n  routes:\n  - receiver: default\n    matchers: ['b=\"c\"']\nreceivers:\n- name: default\n").unwrap();
        assert_eq!(c.route.unwrap().routes[0].group_by, Vec::<String>::new());
        assert!(Config::load(
            "route:\n  receiver: default\n  continue: true\nreceivers:\n- name: default\n"
        )
        .unwrap_err()
        .contains("root"));
    }

    #[test]
    fn receiver_defaults_and_validation() {
        let c = Config::load("route:\n  receiver: default\nreceivers:\n- name: default\n  webhook_configs:\n  - url: http://example.com\n").unwrap();
        assert!(c.receivers[0].webhook_configs[0].send_resolved);
        assert!(Config::load("route:\n  receiver: default\nreceivers:\n- name: default\n  webhook_configs:\n  - url: http://example.com\n    url_file: /tmp/url\n").is_err());
    }

    #[test]
    fn global_smtp_is_inherited() {
        let c = Config::load("global:\n  smtp_smarthost: mail:25\n  smtp_from: a@example.com\nroute:\n  receiver: default\nreceivers:\n- name: default\n  email_configs:\n  - to: b@example.com\n").unwrap();
        let e = &c.receivers[0].email_configs[0];
        assert_eq!(e.smarthost.as_string(), "mail:25");
        assert_eq!(e.from, "a@example.com");
        assert_eq!(e.require_tls, Some(true));
    }

    #[test]
    fn inhibits_validate_names_and_matchers() {
        let raw = "route:\n  receiver: default\ninhibit_rules:\n- source_matchers: ['severity=\"critical\"']\n  target_matchers: ['severity=\"warning\"']\n  equal: [alertname, cluster]\nreceivers:\n- name: default\n";
        let c = Config::load(raw).unwrap();
        assert_eq!(c.inhibit_rules[0].equal, vec!["alertname", "cluster"]);
        let bad = "route:\n  receiver: default\ninhibit_rules:\n- source_matchers: ['a=\"b\"']\n  target_matchers: ['c=\"d\"']\n  equal: ['bad-name']\nreceivers:\n- name: default\n";
        assert!(Config::load(bad).is_err());
    }

    #[test]
    fn interval_references_and_uniqueness() {
        assert!(Config::load("route:\n  receiver: default\n  mute_time_intervals: [missing]\nreceivers:\n- name: default\n").is_err());
        assert!(Config::load("route:\n  receiver: default\ntime_intervals:\n- name: x\n  time_intervals: []\n- name: x\n  time_intervals: []\nreceivers:\n- name: default\n").is_err());
    }

    #[test]
    fn strict_unknown_keys_are_rejected() {
        assert!(Config::load(
            "route:\n  receiver: default\n  unknown_key: true\nreceivers:\n- name: default\n"
        )
        .is_err());
    }

    #[test]
    fn all_receiver_types_parse() {
        let raw = r#"route:
  receiver: all
receivers:
- name: all
  webhook_configs:
  - url: http://localhost/hook
  email_configs:
  - to: a@example.com
    smarthost: localhost:25
    from: from@example.com
  slack_configs:
  - api_url: http://localhost/slack
  pagerduty_configs:
  - routing_key: key
  opsgenie_configs:
  - api_key: key
  victorops_configs:
  - api_key: key
    routing_key: route
  pushover_configs:
  - user_key: user
    token: token
  wechat_configs:
  - corp_id: corp
    api_secret: secret
  sns_configs:
  - topic_arn: arn
    sigv4:
      region: us-east-1
  telegram_configs:
  - bot_token: token
    chat_id: 1
  webex_configs:
  - room_id: room
    http_config:
      authorization:
        credentials: token
  discord_configs:
  - webhook_url: http://localhost/discord
  msteams_configs:
  - webhook_url: http://localhost/teams
  msteamsv2_configs:
  - webhook_url: http://localhost/teams2
  jira_configs:
  - project: P
    issue_type: Bug
    api_url: http://localhost/jira
  rocketchat_configs:
  - token: token
    token_id: id
  mattermost_configs:
  - webhook_url: http://localhost/mattermost
  incidentio_configs:
  - url: http://localhost/incident
"#;
        let c = Config::load(raw).unwrap();
        let r = &c.receivers[0];
        assert_eq!(r.webhook_configs.len(), 1);
        assert_eq!(r.email_configs.len(), 1);
        assert_eq!(r.slack_configs.len(), 1);
        assert_eq!(r.pagerduty_configs.len(), 1);
        assert_eq!(r.opsgenie_configs.len(), 1);
        assert_eq!(r.victorops_configs.len(), 1);
        assert_eq!(r.pushover_configs.len(), 1);
        assert_eq!(r.wechat_configs.len(), 1);
        assert_eq!(r.sns_configs.len(), 1);
        assert_eq!(r.telegram_configs.len(), 1);
        assert_eq!(r.webex_configs.len(), 1);
        assert_eq!(r.discord_configs.len(), 1);
        assert_eq!(r.msteams_configs.len(), 1);
        assert_eq!(r.msteamsv2_configs.len(), 1);
        assert_eq!(r.jira_configs.len(), 1);
        assert_eq!(r.rocketchat_configs.len(), 1);
        assert_eq!(r.mattermost_configs.len(), 1);
        assert_eq!(r.incidentio_configs.len(), 1);
    }

    #[test]
    fn duplicate_receiver_labels_are_rejected() {
        assert!(Config::load("route:\n  receiver: r\nreceivers:\n- name: r\n- name: r\n").is_err());
    }
    #[test]
    fn route_group_by_empty_is_explicit() {
        let c = Config::load(
            "route:
  receiver: r
  group_by: ['a']
  routes:
  - receiver: r
    group_by: []
receivers:
- name: r
",
        )
        .unwrap();
        let root = c.route.unwrap();
        assert!(root.group_by_set);
        assert!(root.routes[0].group_by_set);
        assert!(root.routes[0].group_by.is_empty());
    }
    #[test]
    fn route_group_by_all_is_tracked() {
        let c = Config::load(
            "route:
  receiver: r
  group_by: ['...']
receivers:
- name: r
",
        )
        .unwrap();
        assert!(c.route.unwrap().group_by_all);
        assert!(Config::load(
            "route:
  receiver: r
  group_by: ['...', 'a']
receivers:
- name: r
"
        )
        .is_err());
    }
    #[test]
    fn webhook_timeout_and_payload_parse() {
        let c = Config::load(
            "route:
  receiver: r
receivers:
- name: r
  webhook_configs:
  - url: http://localhost
    timeout: 2m
    payload:
      text: hello
",
        )
        .unwrap();
        let w = &c.receivers[0].webhook_configs[0];
        assert_eq!(w.timeout, GoDuration::from_secs(120));
        assert!(w.payload.is_some());
    }

    fn load_with_http_config(http: &str) -> Result<Config, String> {
        Config::load(&format!(
            "route:\n  receiver: r\nreceivers:\n- name: r\n  webhook_configs:\n  - url: http://localhost\n    http_config:\n{http}"
        ))
    }

    #[test]
    fn http_config_accepts_basic_auth_http_headers_and_proxy_connect_header() {
        let c = load_with_http_config(
            "      basic_auth:\n        username: u\n        password: p\n      proxy_url: http://proxy:3128\n      proxy_connect_header:\n        X-Proxy:\n          - secret\n      http_headers:\n        X-Custom:\n          values: [a, b]\n          secrets: [s]\n          files: [/tmp/f]\n",
        )
        .unwrap();
        let h = c.receivers[0].webhook_configs[0]
            .http_config
            .as_ref()
            .unwrap();
        let basic = h.basic_auth.as_ref().unwrap();
        assert_eq!(basic.username, "u");
        assert_eq!(basic.password.expose(), "p");
        assert_eq!(h.proxy_connect_header["X-Proxy"][0].expose(), "secret");
        let header = &h.http_headers.as_ref().unwrap()["X-Custom"];
        assert_eq!(header.values, ["a", "b"]);
        assert_eq!(header.secrets[0].expose(), "s");
        assert_eq!(header.files, ["/tmp/f"]);
    }

    #[test]
    fn http_config_still_rejects_unknown_fields() {
        for http in [
            "      bogus: 1\n",
            "      basic_auth:\n        bogus: 1\n",
            "      http_headers:\n        X-A:\n          bogus: [1]\n",
            "      tls_config:\n        bogus: 1\n",
        ] {
            let err = load_with_http_config(http).unwrap_err();
            assert!(err.contains("unknown field"), "{http}: {err}");
        }
    }

    #[test]
    fn global_http_config_is_inherited_by_receivers_without_their_own() {
        let c = Config::load(
            "global:\n  http_config:\n    basic_auth:\n      username: u\n      password_file: /secrets/p\n    proxy_url: http://proxy:3128\n    proxy_connect_header:\n      X-P:\n        - v\n    http_headers:\n      X-G:\n        values: [g]\nroute:\n  receiver: r\nreceivers:\n- name: r\n  webhook_configs:\n  - url: http://localhost\n  - url: http://localhost\n    http_config:\n      bearer_token: own\n",
        )
        .unwrap();
        let inherited = c.receivers[0].webhook_configs[0]
            .http_config
            .as_ref()
            .unwrap();
        assert_eq!(inherited.basic_auth.as_ref().unwrap().username, "u");
        assert_eq!(
            inherited.basic_auth.as_ref().unwrap().password_file,
            "/secrets/p"
        );
        assert_eq!(inherited.proxy_connect_header["X-P"][0].expose(), "v");
        assert_eq!(
            inherited.http_headers.as_ref().unwrap()["X-G"].values,
            ["g"]
        );
        let own = c.receivers[0].webhook_configs[1]
            .http_config
            .as_ref()
            .unwrap();
        assert!(own.basic_auth.is_none());
        assert_eq!(own.bearer_token.expose(), "own");
    }

    #[test]
    fn http_config_validation_matches_go() {
        let cases = [
            (
                "      bearer_token: a\n      bearer_token_file: /f\n",
                "at most one of bearer_token & bearer_token_file must be configured",
            ),
            (
                "      bearer_token: a\n      basic_auth:\n        username: u\n",
                "at most one of basic_auth, oauth2, bearer_token & bearer_token_file must be configured",
            ),
            (
                "      basic_auth:\n        username: u\n        username_file: /f\n",
                "at most one of basic_auth username, username_file & username_ref must be configured",
            ),
            (
                "      basic_auth:\n        password: p\n        password_ref: r\n",
                "at most one of basic_auth password, password_file & password_ref must be configured",
            ),
            (
                "      authorization:\n        credentials: c\n        credentials_file: /f\n",
                "at most one of authorization credentials & credentials_file must be configured",
            ),
            (
                "      authorization:\n        type: ' Basic '\n        credentials: c\n",
                "authorization type cannot be set to \"basic\", use \"basic_auth\" instead",
            ),
            (
                "      bearer_token: a\n      authorization:\n        credentials: c\n",
                "authorization is not compatible with bearer_token & bearer_token_file",
            ),
            (
                "      basic_auth:\n        username: u\n      authorization:\n        credentials: c\n",
                "at most one of basic_auth, oauth2 & authorization must be configured",
            ),
            (
                "      basic_auth:\n        username: u\n      oauth2:\n        client_id: i\n        token_url: http://t\n",
                "at most one of basic_auth, oauth2 & authorization must be configured",
            ),
            (
                "      oauth2:\n        token_url: http://t\n",
                "oauth2 client_id must be configured",
            ),
            (
                "      oauth2:\n        client_id: i\n",
                "oauth2 token_url must be configured",
            ),
            (
                "      oauth2:\n        client_id: i\n        token_url: http://t\n        client_secret: s\n        client_secret_file: /f\n",
                "at most one of oauth2 client_secret, client_secret_file & client_secret_ref must be configured using grant-type=client_credentials",
            ),
            (
                "      oauth2:\n        client_id: i\n        token_url: http://t\n        proxy_connect_header:\n          X-A: [b]\n",
                "if proxy_connect_header is configured, proxy_url or proxy_from_environment must also be configured",
            ),
            (
                "      proxy_connect_header:\n        X-A: [b]\n",
                "if proxy_connect_header is configured, proxy_url or proxy_from_environment must also be configured",
            ),
            (
                "      proxy_url: http://p\n      proxy_from_environment: true\n",
                "if proxy_from_environment is configured, proxy_url must not be configured",
            ),
            (
                "      proxy_from_environment: true\n      no_proxy: example.com\n",
                "if proxy_from_environment is configured, no_proxy must not be configured",
            ),
            (
                "      no_proxy: example.com\n",
                "if no_proxy is configured, proxy_url must also be configured",
            ),
            (
                "      http_headers:\n        authorization:\n          values: [x]\n",
                "setting header \"Authorization\" is not allowed",
            ),
            (
                "      http_headers:\n        content-TYPE:\n          values: [x]\n",
                "setting header \"Content-Type\" is not allowed",
            ),
            (
                "      tls_config:\n        cert: c\n",
                "exactly one of key or key_file must be configured when a client certificate is configured",
            ),
            (
                "      tls_config:\n        key_file: /k\n",
                "exactly one of cert or cert_file must be configured when a client key is configured",
            ),
            (
                "      tls_config:\n        ca: a\n        ca_file: /f\n",
                "at most one of ca, ca_file & ca_ref must be configured",
            ),
            (
                "      tls_config:\n        min_version: TLS99\n",
                "unknown TLS version: TLS99",
            ),
        ];
        for (http, expected) in cases {
            let err = load_with_http_config(http).unwrap_err();
            assert_eq!(err, expected, "{http}");
        }
    }

    #[test]
    fn http_config_valid_combinations_load() {
        for http in [
            "      oauth2:\n        client_id: i\n        client_secret_file: /s\n        token_url: http://t\n        scopes: [a]\n        endpoint_params:\n          k: v\n        tls_config:\n          insecure_skip_verify: true\n          min_version: TLS12\n",
            "      proxy_from_environment: true\n      follow_redirects: false\n      enable_http2: false\n",
            "      authorization:\n        type: Token\n        credentials_file: /c\n",
            "      tls_config:\n        ca_file: /ca\n        cert_file: /c\n        key_file: /k\n        server_name: x\n        max_version: TLS13\n",
            "      http_headers:\n        X-Anything:\n          values: [x]\n",
        ] {
            load_with_http_config(http).unwrap_or_else(|e| panic!("{http}: {e}"));
        }
    }

    fn slack_config(global: &str, receiver: &str) -> Result<Config, String> {
        Config::load(&format!(
            "global:\n  slack_app_url: https://slack.example/app\n{global}route:\n  receiver: r\nreceivers:\n- name: r\n  slack_configs:\n  - channel: '#c'\n{receiver}"
        ))
    }

    #[test]
    fn slack_app_token_becomes_bearer_authorization() {
        let cfg = slack_config("  slack_app_token: xoxb-global\n", "").unwrap();
        let slack = &cfg.receivers[0].slack_configs[0];
        let auth = slack
            .http_config
            .as_ref()
            .unwrap()
            .authorization
            .as_ref()
            .unwrap();
        assert_eq!(auth.r#type, "Bearer");
        assert_eq!(auth.credentials.expose(), "xoxb-global");
        assert_eq!(
            slack
                .api_url
                .as_ref()
                .unwrap()
                .0
                .as_ref()
                .unwrap()
                .0
                .as_str(),
            "https://slack.example/app"
        );

        let cfg = slack_config("", "    app_token_file: /tok\n").unwrap();
        let auth = cfg.receivers[0].slack_configs[0]
            .http_config
            .as_ref()
            .unwrap()
            .authorization
            .as_ref()
            .unwrap();
        assert_eq!(auth.credentials_file, "/tok");
    }

    #[test]
    fn slack_global_api_url_does_not_block_the_global_app_token() {
        let cfg = slack_config(
            "  slack_app_token: xoxb-global\n  slack_api_url: https://hooks.example/x\n",
            "",
        )
        .unwrap();
        assert!(cfg.receivers[0].slack_configs[0]
            .http_config
            .as_ref()
            .unwrap()
            .authorization
            .is_some());
    }

    #[test]
    fn slack_app_token_conflicts_with_http_authorization() {
        let err = slack_config(
            "",
            "    app_token: xoxb\n    http_config:\n      authorization:\n        credentials: other\n",
        )
        .unwrap_err();
        assert_eq!(
            err,
            "http authorization can't be set when using Slack App tokens"
        );
        let cfg = slack_config(
            "  slack_app_token: xoxb-global\n",
            "    http_config:\n      authorization:\n        credentials: own\n    api_url: https://hooks.example/x\n",
        )
        .unwrap();
        let auth = cfg.receivers[0].slack_configs[0]
            .http_config
            .as_ref()
            .unwrap()
            .authorization
            .as_ref()
            .unwrap();
        assert_eq!(auth.credentials.expose(), "own");
    }

    #[test]
    fn global_http_config_is_validated() {
        let err = Config::load(
            "global:\n  http_config:\n    bearer_token: a\n    bearer_token_file: /f\nroute:\n  receiver: r\nreceivers:\n- name: r\n",
        )
        .unwrap_err();
        assert_eq!(
            err,
            "at most one of bearer_token & bearer_token_file must be configured"
        );
    }

    fn receiver_cfg(receiver_yaml: &str) -> String {
        format!(
            "global:\n  smtp_smarthost: mail:25\n  smtp_from: a@example.com\nroute:\n  receiver: r\nreceivers:\n- name: r\n{receiver_yaml}"
        )
    }

    #[test]
    fn slack_url_actions_still_validate_their_confirmation() {
        let load = |body: &str| {
            Config::load(&receiver_cfg(&format!(
                "  slack_configs:\n  - api_url: http://x/\n    actions:\n    - type: button\n      text: t\n      url: http://u\n{body}"
            )))
        };
        assert_eq!(
            load("      confirm: {title: Confirm}\n").unwrap_err(),
            "missing text in Slack confirmation configuration"
        );
        assert_eq!(
            load("      confirm: {}\n").unwrap_err(),
            "missing text in Slack confirmation configuration"
        );
        assert!(load("      confirm: {text: sure}\n").is_ok());
    }

    #[test]
    fn webex_accepts_legacy_bearer_credentials_as_authorization() {
        let load = |http: &str| {
            Config::load(&receiver_cfg(&format!(
                "  webex_configs:\n  - room_id: room\n{http}"
            )))
        };
        assert_eq!(
            load("").unwrap_err(),
            "missing webex_configs.http_config.authorization"
        );
        assert!(load("    http_config:\n      bearer_token: tok\n").is_ok());
        assert!(load("    http_config:\n      bearer_token_file: /tok\n").is_ok());
        assert!(load("    http_config:\n      authorization:\n        credentials: tok\n").is_ok());
    }

    #[test]
    fn opsgenie_templated_responder_types_must_parse() {
        let load = |ty: &str| {
            Config::load(&receiver_cfg(&format!(
                "  opsgenie_configs:\n  - api_key: k\n    responders:\n    - name: n\n      type: '{ty}'\n"
            )))
        };
        assert!(load("{{ if .CommonLabels.x }}team{{ else }}user{{ end }}").is_ok());
        assert!(load("TEAMS").is_ok());
        let err = load("{{").unwrap_err();
        assert!(
            err.contains("type contains invalid template syntax"),
            "{err}"
        );
        assert!(load("{{ if .X }}").is_err());
        assert!(load("bogus").is_err());
    }

    #[test]
    fn slack_actions_and_fields_are_validated_like_go() {
        let load = |body: &str| {
            Config::load(&receiver_cfg(&format!(
                "  slack_configs:\n  - api_url: http://x/\n{body}"
            )))
        };
        assert_eq!(
            load("    actions:\n    - text: t\n      url: http://u\n").unwrap_err(),
            "missing type in Slack action configuration"
        );
        assert_eq!(
            load("    actions:\n    - type: button\n      url: http://u\n").unwrap_err(),
            "missing text in Slack action configuration"
        );
        assert_eq!(
            load("    actions:\n    - type: button\n      text: t\n").unwrap_err(),
            "missing name or url in Slack action configuration"
        );
        assert_eq!(
            load("    fields:\n    - value: v\n").unwrap_err(),
            "missing title in Slack field configuration"
        );
        assert_eq!(
            load("    fields:\n    - title: t\n").unwrap_err(),
            "missing value in Slack field configuration"
        );
        let ok = load("    actions:\n    - type: button\n      text: t\n      url: http://u\n      name: dropped\n    fields:\n    - title: t\n      value: v\n").unwrap();
        assert!(ok.receivers[0].slack_configs[0].actions[0].name.is_empty());
    }

    #[test]
    fn email_threading_needs_a_valid_thread_by_date_and_no_conflicting_headers() {
        let load = |body: &str| {
            Config::load(&receiver_cfg(&format!(
                "  email_configs:\n  - to: b@example.com\n{body}"
            )))
        };
        assert_eq!(
            load("    threading:\n      enabled: true\n").unwrap_err(),
            "threading.thread_by_date must be either 'none' or 'daily'"
        );
        assert_eq!(
            load("    threading:\n      enabled: true\n      thread_by_date: weekly\n")
                .unwrap_err(),
            "threading.thread_by_date must be either 'none' or 'daily'"
        );
        assert!(load("    threading:\n      enabled: true\n      thread_by_date: daily\n").is_ok());
        assert!(load("    threading:\n      thread_by_date: weekly\n").is_ok());
        assert!(load("    threading:\n      enabled: true\n      thread_by_date: none\n    headers:\n      references: x\n")
            .unwrap_err()
            .contains("conflicts with custom References header"));
    }

    #[test]
    fn opsgenie_responders_are_validated_like_go() {
        let load = |responders: &str| {
            Config::load(&receiver_cfg(&format!(
                "  opsgenie_configs:\n  - api_key: k\n    api_url: http://x/\n    responders:\n{responders}"
            )))
        };
        assert!(load("    - type: team\n")
            .unwrap_err()
            .contains("has to have at least one of id, username or name specified"));
        assert!(load("    - name: n\n      type: bogus\n")
            .unwrap_err()
            .contains("type does not match valid options ^(team|teams|user|escalation|schedule)$"));
        assert!(load("    - name: n\n      type: Team\n").is_ok());
        assert!(load("    - name: n\n      type: '{{ .CommonLabels.t }}'\n").is_ok());
        assert_eq!(
            Config::load(&receiver_cfg(
                "  opsgenie_configs:\n  - api_key: k\n    api_key_file: /f\n    api_url: http://x/\n"
            ))
            .unwrap_err(),
            "at most one of api_key & api_key_file must be configured"
        );
    }

    #[test]
    fn webex_requires_http_config_authorization() {
        assert_eq!(
            Config::load(&receiver_cfg("  webex_configs:\n  - room_id: r\n")).unwrap_err(),
            "missing webex_configs.http_config.authorization"
        );
        assert!(Config::load(&receiver_cfg(
            "  webex_configs:\n  - room_id: r\n    http_config:\n      authorization:\n        credentials: t\n"
        ))
        .is_ok());
    }

    #[test]
    fn durations_follow_go_model_and_time_parsers() {
        let route = |wait: &str| {
            Config::load(&cfg(&format!(
                "  receiver: default\n  group_wait: {wait}\n"
            )))
        };
        assert!(route("1.5s").is_err());
        assert!(route("30").is_err());
        assert!(route("1d12h").is_ok());
        assert!(route("1h1d").is_err());
        assert!(route("1ns").is_err());
        assert_eq!(
            route("1s500ms").unwrap().route.unwrap().group_wait,
            Some(Duration::from_millis(1500))
        );
        assert!(route("0").is_ok());
        let timeout = |t: &str| {
            Config::load(&receiver_cfg(&format!(
                "  webhook_configs:\n  - url: http://x\n    timeout: {t}\n"
            )))
        };
        assert_eq!(
            timeout("1.5s").unwrap().receivers[0].webhook_configs[0].timeout,
            GoDuration::from_millis(1500)
        );
        assert_eq!(
            timeout("30").unwrap().receivers[0].webhook_configs[0].timeout,
            GoDuration::from_nanos(30)
        );
        assert_eq!(
            timeout("1.9").unwrap().receivers[0].webhook_configs[0].timeout,
            GoDuration::from_nanos(1)
        );
        assert_eq!(
            timeout("-1s").unwrap().receivers[0].webhook_configs[0].timeout,
            GoDuration::from_secs(-1)
        );
        assert!(timeout("'30'").is_err());
        assert!(timeout("1d").is_err());
        assert!(timeout("9223372036854775808").is_err());
        assert_eq!(
            timeout("0.6ns0.6ns").unwrap().receivers[0].webhook_configs[0].timeout,
            GoDuration::ZERO
        );
        assert!(timeout("9223372036854775808ns").is_err());
        assert_eq!(
            timeout("9223372036854775807ns").unwrap().receivers[0].webhook_configs[0].timeout,
            GoDuration::from_nanos(i64::MAX)
        );
        assert!(timeout("4611686018427387904ns4611686018427387904ns").is_err());
        // Go sums in uint64: 2^63 + 2^63 wraps to zero instead of overflowing.
        assert_eq!(
            duration::parse_nanos("9223372036854775808ns9223372036854775808ns"),
            Ok(0)
        );
        let pushover = |retry: &str| {
            Config::load(&receiver_cfg(&format!(
                "  pushover_configs:\n  - user_key: u\n    token: t\n    retry: {retry}\n"
            )))
        };
        assert!(pushover("30").is_err());
        assert!(pushover("30s").is_ok());
        assert_eq!(
            timeout("100ms").unwrap().receivers[0].webhook_configs[0].timeout,
            GoDuration::from_millis(100)
        );
    }

    #[test]
    fn signed_and_sub_millisecond_durations_survive_the_status_round_trip() {
        let load = |body: &str| Config::load(&receiver_cfg(body)).unwrap();
        let webhook = |t: &str| {
            load(&format!(
                "  webhook_configs:\n  - url_file: /x\n    timeout: {t}\n"
            ))
        };
        for (input, nanos, shown) in [
            ("30", 30i64, "30ns"),
            ("1500us", 1_500_000, "1.5ms"),
            ("-1s", -1_000_000_000, "-1s"),
            ("2m", 120_000_000_000, "2m0s"),
            ("1h30m", 5_400_000_000_000, "1h30m0s"),
            ("1.000000001s", 1_000_000_001, "1.000000001s"),
        ] {
            let cfg = webhook(input);
            assert_eq!(
                cfg.receivers[0].webhook_configs[0].timeout,
                GoDuration(nanos),
                "{input}"
            );
            let yaml = cfg.go_yaml();
            assert!(
                yaml.contains(&format!("timeout: {shown}")),
                "{input}: {yaml}"
            );
            let again = Config::load(&yaml).unwrap();
            assert_eq!(
                again.receivers[0].webhook_configs[0].timeout,
                GoDuration(nanos),
                "{input}"
            );
        }
        let cfg = load(
            "  pushover_configs:\n  - user_key: u\n    token: t\n    retry: -1s\n    expire: -90s\n    ttl: -2s\n",
        );
        let p = &cfg.receivers[0].pushover_configs[0];
        assert_eq!(duration::go_seconds(p.retry), -1);
        assert_eq!(duration::go_seconds(p.expire), -90);
        assert_eq!(duration::go_seconds(p.ttl), -2);
        assert_eq!(duration::deadline(p.ttl), None);
        assert_eq!(duration::go_seconds(GoDuration(1_999_999_999)), 1);
        assert_eq!(
            duration::deadline(GoDuration(30)),
            Some(Duration::from_nanos(30))
        );
        let yaml = cfg.go_yaml();
        assert!(
            yaml.contains("retry: -1s") && yaml.contains("expire: -1m30s"),
            "{yaml}"
        );
    }

    #[test]
    fn opsgenie_responder_types_are_parsed_without_alertmanager_functions() {
        let responder = |ty: &str| {
            Config::load(&receiver_cfg(&format!(
                "  opsgenie_configs:\n  - api_key: k\n    api_url: http://x\n    responders:\n    - name: n\n      type: '{ty}'\n"
            )))
        };
        assert!(responder("team").is_ok());
        assert!(responder("{{ .CommonLabels.type }}").is_ok());
        assert!(responder("{{ if eq .Status \"firing\" }}user{{ else }}team{{ end }}").is_ok());
        let err = responder("{{ toUpper .Status }}").unwrap_err().to_string();
        assert!(err.contains("function \"toUpper\" not defined"), "{err}");
        assert!(responder("{{ .Status | toLower }}").is_err());
        assert!(responder("{{ .Status ").is_err());
        assert!(responder("teamm").is_err());
    }

    #[test]
    fn classic_unquoted_matchers_load_in_routes_and_inhibit_rules() {
        let c = Config::load(
            "route:\n  receiver: r\n  routes:\n  - receiver: r\n    matchers: [severity=critical, 'team=~a.*', env!=dev]\ninhibit_rules:\n- source_matchers: [a=b]\n  target_matchers: ['c!~d']\n  equal: [x]\nreceivers:\n- name: r\n",
        )
        .unwrap();
        assert_eq!(c.route.unwrap().routes[0].matchers.len(), 3);
        assert_eq!(c.inhibit_rules.len(), 1);
    }
}
