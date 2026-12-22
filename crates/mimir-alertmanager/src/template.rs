//! Alertmanager notification template engine.
//!
//! Ported from github.com/prometheus/alertmanager/template/template.go,
//! github.com/prometheus/alertmanager/template/default.tmpl,
//! github.com/prometheus/alertmanager/template/email.tmpl and
//! github.com/grafana/mimir/pkg/alertmanager/alertmanager_template.go.
//!
//! Implements the Go text/template subset used by Alertmanager: actions,
//! pipelines, variables, if/else, range, with, define/template, comparisons
//! and Alertmanager's template functions. Text mode emits raw strings;
//! HTML mode applies html/template-style escaping.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use parking_lot::{MappedRwLockReadGuard, RwLock, RwLockReadGuard};

use chrono::{DateTime, Datelike, FixedOffset, NaiveDate, TimeZone, Timelike, Utc};
use regex::Regex;
use serde::{Deserialize, Serialize};

pub const DEFAULT_TEMPLATE: &str = include_str!("../templates/default.tmpl");
pub const EMAIL_TEMPLATE: &str = include_str!("../templates/email.tmpl");

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pair {
    pub name: String,
    pub value: String,
}

impl Pair {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pairs(pub Vec<Pair>);

impl Pairs {
    pub fn names(&self) -> Strings {
        Strings(self.0.iter().map(|p| p.name.clone()).collect())
    }
    pub fn values(&self) -> Strings {
        Strings(self.0.iter().map(|p| p.value.clone()).collect())
    }
}

impl fmt::Display for Pairs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (i, p) in self.0.iter().enumerate() {
            if i > 0 {
                f.write_str(", ")?;
            }
            write!(f, "{}={}", p.name, p.value)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Strings(pub Vec<String>);

impl Strings {
    pub fn join(&self, sep: &str) -> String {
        self.0.join(sep)
    }
}

impl fmt::Display for Strings {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0.join(", "))
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KV(pub BTreeMap<String, String>);

impl KV {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn insert(&mut self, key: impl Into<String>, value: impl Into<String>) {
        self.0.insert(key.into(), value.into());
    }
    pub fn get(&self, key: &str) -> Option<&String> {
        self.0.get(key)
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    pub fn sorted_pairs(&self) -> Pairs {
        let mut keys: Vec<&String> = self.0.keys().collect();
        let mut ordered = Vec::with_capacity(keys.len());
        if let Some(pos) = keys.iter().position(|k| k.as_str() == "alertname") {
            ordered.push(keys.remove(pos).clone());
        }
        keys.sort();
        ordered.extend(keys.into_iter().cloned());
        Pairs(
            ordered
                .into_iter()
                .map(|k| Pair::new(k.clone(), self.0[&k].clone()))
                .collect(),
        )
    }
    pub fn names(&self) -> Strings {
        self.sorted_pairs().names()
    }
    pub fn values(&self) -> Strings {
        self.sorted_pairs().values()
    }
    pub fn remove(&self, keys: &[String]) -> KV {
        KV(self
            .0
            .iter()
            .filter(|(k, _)| !keys.iter().any(|key| key == *k))
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

impl fmt::Display for KV {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.sorted_pairs())
    }
}
impl From<BTreeMap<String, String>> for KV {
    fn from(value: BTreeMap<String, String>) -> Self {
        KV(value)
    }
}
impl From<KV> for BTreeMap<String, String> {
    fn from(value: KV) -> Self {
        value.0
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Alert {
    pub status: String,
    pub labels: KV,
    pub annotations: KV,
    pub starts_at: DateTime<Utc>,
    pub ends_at: DateTime<Utc>,
    pub generator_url: String,
    pub fingerprint: String,
}

impl Default for Alert {
    fn default() -> Self {
        Self {
            status: "firing".into(),
            labels: KV::default(),
            annotations: KV::default(),
            starts_at: DateTime::<Utc>::UNIX_EPOCH,
            ends_at: DateTime::<Utc>::UNIX_EPOCH,
            generator_url: String::new(),
            fingerprint: String::new(),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Alerts(pub Vec<Alert>);

impl Alerts {
    pub fn new(alerts: Vec<Alert>) -> Self {
        Self(alerts)
    }
    pub fn firing(&self) -> Alerts {
        Alerts(
            self.0
                .iter()
                .filter(|a| a.status == "firing")
                .cloned()
                .collect(),
        )
    }
    pub fn resolved(&self) -> Alerts {
        Alerts(
            self.0
                .iter()
                .filter(|a| a.status == "resolved")
                .cloned()
                .collect(),
        )
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Data {
    pub receiver: String,
    pub status: String,
    pub alerts: Alerts,
    pub notification_reason: String,
    pub group_labels: KV,
    pub common_labels: KV,
    pub common_annotations: KV,
    pub route_labels: KV,
    pub external_url: String,
    pub route_labels_rendered: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum TemplateError {
    #[error("{0}")]
    Parse(String),
    #[error("{0}")]
    Render(String),
    #[error("template {0:?} is not defined")]
    NotDefined(String),
    #[error("{0}")]
    Io(#[from] std::io::Error),
}

/// Timezone-preserving template time value matching Go `time.Time`.
#[derive(Debug, Clone)]
struct TemplateTime {
    dt: DateTime<FixedOffset>,
    tz_name: Option<String>,
}

impl TemplateTime {
    fn from_utc(t: DateTime<Utc>) -> Self {
        Self {
            dt: t.fixed_offset(),
            tz_name: Some("UTC".into()),
        }
    }

    fn utc(&self) -> DateTime<Utc> {
        self.dt.with_timezone(&Utc)
    }

    fn go_string(&self) -> String {
        let secs = self.dt.offset().local_minus_utc();
        let sign = if secs < 0 { '-' } else { '+' };
        let abs = secs.unsigned_abs();
        let oh = abs / 3600;
        let om = (abs % 3600) / 60;
        let offset_str = format!("{sign}{oh:02}{om:02}");
        let tz = self.tz_name.as_deref().unwrap_or(&offset_str);
        let n = self.dt.timestamp_subsec_nanos();
        let frac = if n == 0 {
            String::new()
        } else {
            format!(".{}", format!("{n:09}").trim_end_matches('0'))
        };
        format!(
            "{}{} {} {}",
            self.dt.format("%Y-%m-%d %H:%M:%S"),
            frac,
            offset_str,
            tz
        )
    }
}

#[derive(Debug, Clone)]
struct GoSlice<T> {
    backing: Arc<RwLock<Vec<T>>>,
    start: usize,
    len: usize,
    cap: usize,
}

impl<T> GoSlice<T> {
    fn from_vec(v: Vec<T>) -> Self {
        let len = v.len();
        Self {
            backing: Arc::new(RwLock::new(v)),
            start: 0,
            len,
            cap: len,
        }
    }

    fn as_slice(&self) -> MappedRwLockReadGuard<'_, [T]> {
        RwLockReadGuard::map(self.backing.read(), |v| {
            &v[self.start..self.start + self.len]
        })
    }

    fn len(&self) -> usize {
        self.len
    }

    fn cap(&self) -> usize {
        self.cap
    }

    fn is_empty(&self) -> bool {
        self.len == 0
    }

    fn slice2(&self, low: usize, high: usize) -> Self {
        Self {
            backing: Arc::clone(&self.backing),
            start: self.start + low,
            len: high - low,
            cap: self.cap - low,
        }
    }

    fn slice3(&self, low: usize, high: usize, max: usize) -> Self {
        Self {
            backing: Arc::clone(&self.backing),
            start: self.start + low,
            len: high - low,
            cap: max - low,
        }
    }
}

/// Go's malloc size classes up to 32 KiB, used to reproduce `append` capacity growth.
const GO_SIZE_CLASSES: &[usize] = &[
    8, 16, 24, 32, 48, 64, 80, 96, 112, 128, 144, 160, 176, 192, 208, 224, 240, 256, 288, 320, 352,
    384, 416, 448, 480, 512, 576, 640, 704, 768, 896, 1024, 1152, 1280, 1408, 1536, 1792, 2048,
    2304, 2688, 3072, 3200, 3456, 4096, 4864, 5376, 6144, 6528, 6784, 6912, 8192, 9472, 9728,
    10240, 10880, 12288, 13568, 14336, 16384, 18432, 19072, 20480, 21760, 24576, 27264, 28672,
    32768,
];

/// Whether `value` (transitively, through every backing element and not only the visible
/// ones) holds the backing array `target`.
fn value_reaches_backing(
    value: &Value,
    target: &Arc<RwLock<Vec<Value>>>,
    seen: &mut HashSet<usize>,
) -> bool {
    match value {
        Value::List(list) => {
            if Arc::ptr_eq(&list.backing, target) {
                return true;
            }
            if !seen.insert(Arc::as_ptr(&list.backing) as usize) {
                return false;
            }
            list.backing
                .read()
                .iter()
                .any(|v| value_reaches_backing(v, target, seen))
        }
        Value::Map(map) => map.values().any(|v| value_reaches_backing(v, target, seen)),
        _ => false,
    }
}

/// Go `append(s, extra...)` for a `[]any` (16-byte elements): within capacity the extras
/// are written into the shared backing array (visible through every alias, the tail past
/// the new length untouched); otherwise the runtime's growth rule and size-class rounding
/// apply and a fresh array is allocated.
fn go_append(base: &GoSlice<Value>, extra: &[Value]) -> Result<GoSlice<Value>, String> {
    const ELEM: usize = 16;
    let new_len = base.len() + extra.len();
    if new_len <= base.cap() {
        let mut seen = HashSet::new();
        if extra
            .iter()
            .any(|v| value_reaches_backing(v, &base.backing, &mut seen))
        {
            return Err("append: refusing to create a self-referential list".into());
        }
        {
            let mut backing = base.backing.write();
            for (i, v) in extra.iter().enumerate() {
                backing[base.start + base.len() + i] = v.clone();
            }
        }
        return Ok(GoSlice {
            backing: Arc::clone(&base.backing),
            start: base.start,
            len: new_len,
            cap: base.cap(),
        });
    }
    let mut items = base.as_slice().to_vec();
    items.extend_from_slice(extra);
    let old_cap = base.cap();
    let cap = if new_len <= old_cap {
        old_cap
    } else {
        let double = old_cap.saturating_mul(2);
        let mut new_cap = old_cap;
        if new_len > double {
            new_cap = new_len;
        } else if old_cap < 256 {
            new_cap = double;
        } else {
            while new_cap > 0 && new_cap < new_len {
                new_cap += (new_cap + 3 * 256) / 4;
            }
        }
        let bytes = new_cap.saturating_mul(ELEM);
        // Go's `roundupsize`: pointerful objects above 512 bytes carry an 8-byte malloc header.
        let header = if bytes > 512 { 8 } else { 0 };
        let rounded = if bytes <= 32768 - 8 {
            match GO_SIZE_CLASSES.iter().find(|&&c| c >= bytes + header) {
                Some(&c) => c - header,
                None => bytes,
            }
        } else {
            bytes.div_ceil(8192) * 8192
        };
        rounded / ELEM
    };
    let cap = cap.max(new_len);
    items.resize(cap, Value::Nil);
    Ok(GoSlice {
        backing: Arc::new(RwLock::new(items)),
        start: 0,
        len: new_len,
        cap,
    })
}

#[derive(Debug, Clone)]
enum Value {
    Nil,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    SafeHtml(String),
    RawString {
        bytes: Vec<u8>,
        safe_html: bool,
    },
    Time(TemplateTime),
    KV(KV),
    Pair(Pair),
    Pairs(GoSlice<Pair>),
    Strings(GoSlice<Vec<u8>>),
    Alert(Alert),
    Alerts(GoSlice<Alert>),
    Data(Box<Data>),
    /// Go `[]any` as returned by `list` and `append`.
    List(GoSlice<Value>),
    /// Go `map[string]any` as returned by `dict`.
    Map(BTreeMap<String, Value>),
}

impl Value {
    fn string_bytes(&self) -> Option<&[u8]> {
        match self {
            Value::String(v) | Value::SafeHtml(v) => Some(v.as_bytes()),
            Value::RawString { bytes, .. } => Some(bytes.as_slice()),
            _ => None,
        }
    }

    fn truthy(&self) -> bool {
        match self {
            Value::Nil => false,
            Value::Bool(v) => *v,
            Value::Int(v) => *v != 0,
            Value::Float(v) => *v != 0.0,
            Value::String(v) | Value::SafeHtml(v) => !v.is_empty(),
            Value::RawString { bytes, .. } => !bytes.is_empty(),
            Value::Time(_) => true,
            Value::KV(v) => !v.is_empty(),
            Value::Pair(_) | Value::Alert(_) | Value::Data(_) => true,
            Value::Pairs(v) => !v.is_empty(),
            Value::Strings(v) => !v.is_empty(),
            Value::Alerts(v) => !v.is_empty(),
            Value::List(v) => !v.is_empty(),
            Value::Map(v) => !v.is_empty(),
        }
    }

    fn type_name(&self) -> &'static str {
        match self {
            Value::Nil => "nil",
            Value::Bool(_) => "bool",
            Value::Int(_) => "int",
            Value::Float(_) => "float",
            Value::String(_) | Value::SafeHtml(_) | Value::RawString { .. } => "string",
            Value::Time(_) => "time",
            Value::KV(_) => "KV",
            Value::Pair(_) => "Pair",
            Value::Pairs(_) => "Pairs",
            Value::Strings(_) => "Strings",
            Value::Alert(_) => "Alert",
            Value::Alerts(_) => "Alerts",
            Value::Data(_) => "Data",
            Value::List(_) => "[]interface {}",
            Value::Map(_) => "map[string]interface {}",
        }
    }

    /// Go method set of the value's type.
    fn has_method(&self, name: &str) -> bool {
        match self {
            Value::KV(_) => matches!(name, "SortedPairs" | "Names" | "Values" | "Remove"),
            Value::Pairs(_) => matches!(name, "Names" | "Values"),
            Value::Strings(_) => name == "Join",
            Value::Alerts(_) => matches!(name, "Firing" | "Resolved"),
            Value::Time(_) => time_has_method(name),
            _ => false,
        }
    }

    /// Go `fmt` prints a nil element of a list or map as `<nil>`.
    fn render_nested(&self) -> String {
        match self {
            Value::Nil => "<nil>".to_string(),
            other => other.render(false),
        }
    }

    fn render(&self, html: bool) -> String {
        let raw = match self {
            Value::Nil => String::new(),
            Value::Bool(v) => v.to_string(),
            Value::Int(v) => v.to_string(),
            Value::Float(v) => go_format_g(*v, None, false),
            Value::String(v) => v.clone(),
            Value::SafeHtml(v) => return v.clone(),
            Value::RawString { bytes, safe_html } => {
                let decoded = String::from_utf8_lossy(bytes).into_owned();
                if *safe_html {
                    return decoded;
                }
                decoded
            }
            Value::Time(v) => v.go_string(),
            Value::KV(v) => v.to_string(),
            Value::Pair(v) => format!("{}={}", v.name, v.value),
            Value::Pairs(v) => Pairs(v.as_slice().to_vec()).to_string(),
            Value::Strings(v) => format!(
                "[{}]",
                v.as_slice()
                    .iter()
                    .map(|b| String::from_utf8_lossy(b).into_owned())
                    .collect::<Vec<_>>()
                    .join(" ")
            ),
            Value::List(v) => format!(
                "[{}]",
                v.as_slice()
                    .iter()
                    .map(Value::render_nested)
                    .collect::<Vec<_>>()
                    .join(" ")
            ),
            Value::Map(v) => format!(
                "map[{}]",
                v.iter()
                    .map(|(k, i)| format!("{k}:{}", i.render_nested()))
                    .collect::<Vec<_>>()
                    .join(" ")
            ),
            Value::Alert(v) => format!(
                "Labels:{}\nAnnotations:{}\nSource:{}",
                v.labels, v.annotations, v.generator_url
            ),
            Value::Alerts(v) => v
                .as_slice()
                .iter()
                .map(|a| Value::Alert(a.clone()).render(false))
                .collect::<Vec<_>>()
                .join("\n"),
            Value::Data(v) => format!("{}{}", v.status, v.receiver),
        };
        if html {
            String::from_utf8_lossy(&escape_html_attr_bytes(raw.as_bytes())).into_owned()
        } else {
            raw
        }
    }

    fn render_bytes(&self, html: bool) -> Vec<u8> {
        match self {
            Value::String(v) => {
                if html {
                    escape_html_attr_bytes(v.as_bytes())
                } else {
                    v.as_bytes().to_vec()
                }
            }
            Value::SafeHtml(v) => v.as_bytes().to_vec(),
            Value::RawString { bytes, safe_html } => {
                if html && !*safe_html {
                    escape_html_attr_bytes(bytes)
                } else {
                    bytes.clone()
                }
            }
            _ => self.render(html).into_bytes(),
        }
    }

    fn field(&self, name: &str) -> Option<Value> {
        match self {
            Value::KV(kv) => kv.get(name).cloned().map(Value::String),
            Value::Pair(p) => match name {
                "Name" => Some(Value::String(p.name.clone())),
                "Value" => Some(Value::String(p.value.clone())),
                _ => None,
            },
            Value::Alert(a) => match name {
                "Status" => Some(Value::String(a.status.clone())),
                "Labels" => Some(Value::KV(a.labels.clone())),
                "Annotations" => Some(Value::KV(a.annotations.clone())),
                "StartsAt" => Some(Value::Time(TemplateTime::from_utc(a.starts_at))),
                "EndsAt" => Some(Value::Time(TemplateTime::from_utc(a.ends_at))),
                "GeneratorURL" => Some(Value::String(a.generator_url.clone())),
                "Fingerprint" => Some(Value::String(a.fingerprint.clone())),
                _ => None,
            },
            Value::Data(d) => match name {
                "Receiver" => Some(Value::String(d.receiver.clone())),
                "Status" => Some(Value::String(d.status.clone())),
                "Alerts" => Some(Value::Alerts(GoSlice::from_vec(d.alerts.0.clone()))),
                "NotificationReason" => Some(Value::String(d.notification_reason.clone())),
                "GroupLabels" => Some(Value::KV(d.group_labels.clone())),
                "CommonLabels" => Some(Value::KV(d.common_labels.clone())),
                "CommonAnnotations" => Some(Value::KV(d.common_annotations.clone())),
                "RouteLabels" => Some(Value::KV(d.route_labels.clone())),
                "ExternalURL" => Some(Value::String(d.external_url.clone())),
                _ => None,
            },
            Value::Pairs(pairs) => {
                let p = Pairs(pairs.as_slice().to_vec());
                match name {
                    "Names" => Some(Value::Strings(GoSlice::from_vec(
                        p.names().0.into_iter().map(String::into_bytes).collect(),
                    ))),
                    "Values" => Some(Value::Strings(GoSlice::from_vec(
                        p.values().0.into_iter().map(String::into_bytes).collect(),
                    ))),
                    _ => None,
                }
            }
            Value::Alerts(alerts) => {
                let a = Alerts(alerts.as_slice().to_vec());
                match name {
                    "Firing" => Some(Value::Alerts(GoSlice::from_vec(a.firing().0))),
                    "Resolved" => Some(Value::Alerts(GoSlice::from_vec(a.resolved().0))),
                    _ => None,
                }
            }
            Value::Map(m) => Some(m.get(name).cloned().unwrap_or(Value::Nil)),
            _ => None,
        }
    }

    fn call(&self, method: &str, args: &[Value]) -> Result<Value, String> {
        match (self, method) {
            (Value::KV(kv), "SortedPairs") => {
                Ok(Value::Pairs(GoSlice::from_vec(kv.sorted_pairs().0)))
            }
            (Value::KV(kv), "Names") => Ok(Value::Strings(GoSlice::from_vec(
                kv.names().0.into_iter().map(String::into_bytes).collect(),
            ))),
            (Value::KV(kv), "Values") => Ok(Value::Strings(GoSlice::from_vec(
                kv.values().0.into_iter().map(String::into_bytes).collect(),
            ))),
            (Value::KV(kv), "Remove") => {
                let keys = args.first().map(value_to_strings).unwrap_or_default();
                Ok(Value::KV(kv.remove(&keys)))
            }
            (Value::Pairs(pairs), "Names") => Ok(Value::Strings(GoSlice::from_vec(
                Pairs(pairs.as_slice().to_vec())
                    .names()
                    .0
                    .into_iter()
                    .map(String::into_bytes)
                    .collect(),
            ))),
            (Value::Pairs(pairs), "Values") => Ok(Value::Strings(GoSlice::from_vec(
                Pairs(pairs.as_slice().to_vec())
                    .values()
                    .0
                    .into_iter()
                    .map(String::into_bytes)
                    .collect(),
            ))),
            (Value::Strings(values), "Join") => {
                let sep = args
                    .first()
                    .map(|v| v.render_bytes(false))
                    .unwrap_or_default();
                Ok(value_from_bytes(
                    join_byte_slices(&values.as_slice(), &sep),
                    false,
                ))
            }
            (Value::Alerts(alerts), "Firing") => Ok(Value::Alerts(GoSlice::from_vec(
                Alerts(alerts.as_slice().to_vec()).firing().0,
            ))),
            (Value::Alerts(alerts), "Resolved") => Ok(Value::Alerts(GoSlice::from_vec(
                Alerts(alerts.as_slice().to_vec()).resolved().0,
            ))),
            (Value::Time(t), method) if time_has_method(method) => time_method(t, method, args),
            _ => Err(format!(
                "can't evaluate method {method} on {}",
                self.type_name()
            )),
        }
    }
}

fn value_from_bytes(bytes: Vec<u8>, safe_html: bool) -> Value {
    match String::from_utf8(bytes) {
        Ok(s) if safe_html => Value::SafeHtml(s),
        Ok(s) => Value::String(s),
        Err(e) => Value::RawString {
            bytes: e.into_bytes(),
            safe_html,
        },
    }
}

fn join_byte_slices(parts: &[Vec<u8>], sep: &[u8]) -> Vec<u8> {
    let total: usize = parts.iter().map(Vec::len).sum::<usize>()
        + sep.len().saturating_mul(parts.len().saturating_sub(1));
    let mut out = Vec::with_capacity(total);
    for (i, part) in parts.iter().enumerate() {
        if i > 0 {
            out.extend_from_slice(sep);
        }
        out.extend_from_slice(part);
    }
    out
}

fn trim_space_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut start = 0;
    let mut end = bytes.len();
    while start < end {
        if bytes[start].is_ascii_whitespace() {
            start += 1;
        } else if let Ok(s) = std::str::from_utf8(&bytes[start..end]) {
            if let Some(ch) = s.chars().next() {
                if ch.is_whitespace() {
                    start += ch.len_utf8();
                    continue;
                }
            }
            break;
        } else {
            // Check if the leading bytes form a valid UTF-8 whitespace char.
            let max_len = (end - start).min(4);
            let mut adv = 0;
            for l in 2..=max_len {
                if let Ok(s) = std::str::from_utf8(&bytes[start..start + l]) {
                    if s.chars().next().is_some_and(char::is_whitespace) {
                        adv = l;
                    }
                    break;
                }
            }
            if adv > 0 {
                start += adv;
            } else {
                break;
            }
        }
    }
    while end > start {
        if bytes[end - 1].is_ascii_whitespace() {
            end -= 1;
        } else if let Ok(s) = std::str::from_utf8(&bytes[start..end]) {
            if let Some(ch) = s.chars().next_back() {
                if ch.is_whitespace() {
                    end -= ch.len_utf8();
                    continue;
                }
            }
            break;
        } else {
            let max_len = (end - start).min(4);
            let mut dec = 0;
            for l in 2..=max_len {
                if let Ok(s) = std::str::from_utf8(&bytes[end - l..end]) {
                    if s.chars().next_back().is_some_and(char::is_whitespace) {
                        dec = l;
                    }
                    break;
                }
            }
            if dec > 0 {
                end -= dec;
            } else {
                break;
            }
        }
    }
    bytes[start..end].to_vec()
}

fn value_to_byte_strings(value: &Value) -> Vec<Vec<u8>> {
    match value {
        Value::Strings(v) => v.as_slice().to_vec(),
        Value::String(v) | Value::SafeHtml(v) => vec![v.as_bytes().to_vec()],
        Value::RawString { bytes, .. } => vec![bytes.clone()],
        Value::Pairs(v) => Pairs(v.as_slice().to_vec())
            .names()
            .0
            .into_iter()
            .map(String::into_bytes)
            .collect(),
        Value::KV(v) => v.0.keys().cloned().map(String::into_bytes).collect(),
        Value::List(v) => v.as_slice().iter().map(|i| i.render_bytes(false)).collect(),
        _ => Vec::new(),
    }
}

fn value_to_strings(value: &Value) -> Vec<String> {
    match value {
        Value::Strings(v) => v
            .as_slice()
            .iter()
            .map(|b| String::from_utf8_lossy(b).into_owned())
            .collect(),
        Value::String(v) => vec![v.clone()],
        Value::RawString { bytes, .. } => vec![String::from_utf8_lossy(bytes).into_owned()],
        Value::Pairs(v) => Pairs(v.as_slice().to_vec()).names().0,
        Value::KV(v) => v.0.keys().cloned().collect(),
        Value::List(v) => v.as_slice().iter().map(|i| i.render(false)).collect(),
        _ => Vec::new(),
    }
}

fn escape_html(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&#34;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(c),
        }
    }
    out
}

/// html/template's `htmlReplacementTable`: the five markup characters plus `+` and NUL.
fn escape_html_attr_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    for &b in bytes {
        match b {
            0 => out.extend_from_slice("\u{FFFD}".as_bytes()),
            b'"' => out.extend_from_slice(b"&#34;"),
            b'&' => out.extend_from_slice(b"&amp;"),
            b'\'' => out.extend_from_slice(b"&#39;"),
            b'+' => out.extend_from_slice(b"&#43;"),
            b'<' => out.extend_from_slice(b"&lt;"),
            b'>' => out.extend_from_slice(b"&gt;"),
            b => out.push(b),
        }
    }
    out
}

/// html/template's `htmlNospaceReplacementTable`, for unquoted attribute values.
fn escape_html_nospace_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    for &b in bytes {
        match b {
            0 => out.extend_from_slice(b"&#xfffd;"),
            b'\t' => out.extend_from_slice(b"&#9;"),
            b'\n' => out.extend_from_slice(b"&#10;"),
            0x0b => out.extend_from_slice(b"&#11;"),
            0x0c => out.extend_from_slice(b"&#12;"),
            b'\r' => out.extend_from_slice(b"&#13;"),
            b' ' => out.extend_from_slice(b"&#32;"),
            b'"' => out.extend_from_slice(b"&#34;"),
            b'&' => out.extend_from_slice(b"&amp;"),
            b'\'' => out.extend_from_slice(b"&#39;"),
            b'+' => out.extend_from_slice(b"&#43;"),
            b'<' => out.extend_from_slice(b"&lt;"),
            b'=' => out.extend_from_slice(b"&#61;"),
            b'>' => out.extend_from_slice(b"&gt;"),
            b'`' => out.extend_from_slice(b"&#96;"),
            b => out.push(b),
        }
    }
    out
}

/// html/template `processURLOnto`: percent-encode everything but unreserved
/// characters (and, when normalising, reserved characters and `%`).
fn escape_url_bytes(bytes: &[u8], normalize: bool) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes.len());
    for &b in bytes {
        let keep = match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => true,
            b'!' | b'#' | b'$' | b'&' | b'*' | b'+' | b',' | b'/' | b':' | b';' | b'=' | b'?'
            | b'@' | b'[' | b']' => normalize,
            b'%' => normalize,
            _ => false,
        };
        if keep {
            out.push(b);
        } else {
            out.extend_from_slice(format!("%{b:02x}").as_bytes());
        }
    }
    out
}

/// html/template `isSafeURL`: a scheme other than http, https and mailto is refused.
fn is_safe_url(s: &[u8]) -> bool {
    match s.iter().position(|&b| b == b':') {
        Some(colon) if !s[..colon].contains(&b'/') => {
            let scheme = &s[..colon];
            scheme.eq_ignore_ascii_case(b"http")
                || scheme.eq_ignore_ascii_case(b"https")
                || scheme.eq_ignore_ascii_case(b"mailto")
        }
        _ => true,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum HtmlState {
    Text,
    Lt,
    Bang,
    BangDash,
    Comment,
    BogusComment,
    TagName,
    EndTag,
    InTag,
    AttrName,
    AfterAttrName,
    BeforeValue,
    DoubleQuoted,
    SingleQuoted,
    Unquoted,
    RawText(&'static str),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AttrKind {
    Plain,
    Url,
    /// The `content` attribute of a `<meta>` element, whose `url=` part is a URL.
    MetaContent,
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UrlPart {
    None,
    Start,
    PreQuery,
    QueryOrFragment,
}

/// The slice of Go `html/template`'s escaper context this renderer tracks: text,
/// comments, plain and URL attribute values. Interpolation anywhere else (tags, attribute
/// names, scripts, styles, event handlers, `srcset`) is refused instead of guessed.
#[derive(Debug, Clone)]
struct HtmlContext {
    state: HtmlState,
    tag: String,
    attr: String,
    kind: AttrKind,
    url: UrlPart,
    /// ASCII-only scanner window (non-ASCII input is folded to a placeholder byte), so
    /// byte offsets into it are always character boundaries.
    tail: String,
    /// Inside a `<meta content>` value: how much of `url\s*=` has been seen, and whether
    /// the URL part has begun.
    meta_scan: u8,
    meta_url: bool,
}

impl Default for HtmlContext {
    fn default() -> Self {
        Self {
            state: HtmlState::Text,
            tag: String::new(),
            attr: String::new(),
            kind: AttrKind::Plain,
            url: UrlPart::None,
            tail: String::new(),
            meta_scan: 0,
            meta_url: false,
        }
    }
}

/// Go `html/template` `attrType` plus the `<meta content>` special case from `tTag`.
fn classify_attr(tag: &str, name: &str) -> AttrKind {
    let name = name.to_ascii_lowercase();
    if tag == "meta" && name == "content" {
        return AttrKind::MetaContent;
    }
    let name: &str = if let Some(rest) = name.strip_prefix("data-") {
        rest
    } else if let Some((prefix, short)) = name.split_once(':') {
        if prefix == "xmlns" {
            return AttrKind::Url;
        }
        short
    } else {
        &name
    };
    if name.starts_with("on") || name == "style" || name == "srcset" {
        return AttrKind::Unsupported;
    }
    match name {
        "action" | "archive" | "background" | "cite" | "classid" | "codebase" | "data"
        | "formaction" | "href" | "icon" | "longdesc" | "manifest" | "poster" | "profile"
        | "src" | "usemap" | "xmlns" => AttrKind::Url,
        _ if name.contains("src") || name.contains("uri") || name.contains("url") => AttrKind::Url,
        _ => AttrKind::Plain,
    }
}

impl HtmlContext {
    fn finish_tag(&mut self) {
        self.state = match self.tag.as_str() {
            "script" => HtmlState::RawText("script"),
            "style" => HtmlState::RawText("style"),
            _ => HtmlState::Text,
        };
        self.tail.clear();
        self.kind = AttrKind::Plain;
        self.url = UrlPart::None;
    }

    fn begin_value(&mut self) {
        self.kind = classify_attr(&self.tag, &self.attr);
        self.url = if self.kind == AttrKind::Url {
            UrlPart::Start
        } else {
            UrlPart::None
        };
        self.meta_scan = 0;
        self.meta_url = false;
    }

    fn end_value(&mut self) {
        self.state = HtmlState::InTag;
        self.kind = AttrKind::Plain;
        self.url = UrlPart::None;
        self.meta_scan = 0;
        self.meta_url = false;
    }

    fn value_char(&mut self, c: char) {
        match self.kind {
            AttrKind::Url => {
                if matches!(c, '?' | '#') {
                    self.url = UrlPart::QueryOrFragment;
                } else if self.url == UrlPart::Start
                    && !matches!(c, ' ' | '\t' | '\n' | '\x0c' | '\r')
                {
                    self.url = UrlPart::PreQuery;
                }
            }
            AttrKind::MetaContent => {
                if self.meta_url {
                    if c == ';' {
                        self.meta_url = false;
                        self.meta_scan = 0;
                    }
                    return;
                }
                self.meta_scan = match (self.meta_scan, c.to_ascii_lowercase()) {
                    (_, 'u') => 1,
                    (1, 'r') => 2,
                    (2, 'l') => 3,
                    (3, ' ' | '\t' | '\n' | '\x0c' | '\r') => 3,
                    (3, '=') => {
                        self.meta_url = true;
                        0
                    }
                    _ => 0,
                };
            }
            _ => {}
        }
    }

    /// Advance over literal template text, appending what Go's escaper keeps of it:
    /// everything except HTML comments, which it elides.
    fn feed_into(&mut self, text: &str, out: &mut Vec<u8>) {
        let mut buf = [0u8; 4];
        for c in text.chars() {
            let before = self.state;
            self.step(c);
            match (before, self.state) {
                (HtmlState::Comment, _) => {}
                (HtmlState::BangDash, HtmlState::Comment) => {
                    // The `<!-` already emitted belongs to the comment.
                    out.truncate(out.len().saturating_sub(3));
                }
                _ => out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes()),
            }
        }
    }

    fn step(&mut self, c: char) {
        use HtmlState::*;
        match self.state {
            Text => {
                if c == '<' {
                    self.state = Lt;
                }
            }
            Lt => {
                if c == '!' {
                    self.state = Bang;
                } else if c == '/' {
                    self.state = EndTag;
                } else if c.is_ascii_alphabetic() {
                    self.tag.clear();
                    self.tag.push(c.to_ascii_lowercase());
                    self.state = TagName;
                } else if c != '<' {
                    self.state = Text;
                }
            }
            Bang => {
                self.state = if c == '-' {
                    BangDash
                } else if c == '>' {
                    Text
                } else {
                    BogusComment
                };
            }
            BangDash => {
                self.tail.clear();
                self.state = if c == '-' {
                    Comment
                } else if c == '>' {
                    Text
                } else {
                    BogusComment
                };
            }
            Comment => {
                self.tail.push(if matches!(c, '-' | '>') { c } else { 'x' });
                if self.tail.len() > 3 {
                    let cut = self.tail.len() - 3;
                    self.tail.drain(..cut);
                }
                if self.tail == "-->" {
                    self.tail.clear();
                    self.state = Text;
                }
            }
            BogusComment | EndTag => {
                if c == '>' {
                    self.state = Text;
                }
            }
            TagName => {
                if c.is_whitespace() || c == '/' {
                    self.state = InTag;
                } else if c == '>' {
                    self.finish_tag();
                } else {
                    self.tag.push(c.to_ascii_lowercase());
                }
            }
            InTag => {
                if c == '>' {
                    self.finish_tag();
                } else if !(c.is_whitespace() || c == '/') {
                    self.attr.clear();
                    self.attr.push(c.to_ascii_lowercase());
                    self.state = AttrName;
                }
            }
            AttrName => {
                if c == '=' {
                    self.state = BeforeValue;
                } else if c.is_whitespace() {
                    self.state = AfterAttrName;
                } else if c == '>' {
                    self.finish_tag();
                } else if c == '/' {
                    self.state = InTag;
                } else {
                    self.attr.push(c.to_ascii_lowercase());
                }
            }
            AfterAttrName => {
                if c == '=' {
                    self.state = BeforeValue;
                } else if c == '>' {
                    self.finish_tag();
                } else if !c.is_whitespace() {
                    self.attr.clear();
                    self.attr.push(c.to_ascii_lowercase());
                    self.state = AttrName;
                }
            }
            BeforeValue => {
                if c.is_whitespace() {
                    return;
                }
                self.begin_value();
                match c {
                    '"' => self.state = DoubleQuoted,
                    '\'' => self.state = SingleQuoted,
                    '>' => self.finish_tag(),
                    _ => {
                        self.state = Unquoted;
                        self.value_char(c);
                    }
                }
            }
            DoubleQuoted => {
                if c == '"' {
                    self.end_value();
                } else {
                    self.value_char(c);
                }
            }
            SingleQuoted => {
                if c == '\'' {
                    self.end_value();
                } else {
                    self.value_char(c);
                }
            }
            Unquoted => {
                if c.is_whitespace() {
                    self.end_value();
                } else if c == '>' {
                    self.finish_tag();
                } else {
                    self.value_char(c);
                }
            }
            RawText(end) => {
                self.tail.push(if c.is_ascii() {
                    c.to_ascii_lowercase()
                } else {
                    '\u{1}'
                });
                let marker = format!("</{end}");
                let window = marker.len() + 1;
                if self.tail.len() >= window {
                    let cut = self.tail.len() - window;
                    self.tail.drain(..cut);
                    if self.tail.starts_with(&marker)
                        && matches!(c, '>' | ' ' | '\t' | '\n' | '\x0c' | '/')
                    {
                        self.tail.clear();
                        self.state = if c == '>' { Text } else { EndTag };
                    }
                }
            }
        }
    }

    /// Escape an interpolated value for the current context, advancing the context
    /// as Go's escaper does after an action.
    fn escape(&mut self, value: &Value) -> Result<Vec<u8>, String> {
        use HtmlState::*;
        if self.state == BeforeValue {
            self.begin_value();
            self.state = Unquoted;
        }
        match self.state {
            Text => Ok(value.render_bytes(true)),
            Comment | BogusComment => Ok(Vec::new()),
            DoubleQuoted | SingleQuoted | Unquoted => {
                let raw = value.render_bytes(false);
                let quoted = self.state != Unquoted;
                let finish = |bytes: Vec<u8>| {
                    if quoted {
                        escape_html_attr_bytes(&bytes)
                    } else {
                        escape_html_nospace_bytes(&bytes)
                    }
                };
                match self.kind {
                    AttrKind::Unsupported => Err(format!(
                        "html/template: interpolation in the {:?} attribute is not supported",
                        self.attr
                    )),
                    AttrKind::Plain => Ok(finish(raw)),
                    AttrKind::MetaContent => {
                        self.meta_scan = 0;
                        if self.meta_url && !is_safe_url(&raw) {
                            return Ok(finish(b"#ZgotmplZ".to_vec()));
                        }
                        Ok(finish(raw))
                    }
                    AttrKind::Url => {
                        let out = match self.url {
                            UrlPart::Start => {
                                let filtered = if is_safe_url(&raw) {
                                    raw
                                } else {
                                    b"#ZgotmplZ".to_vec()
                                };
                                escape_url_bytes(&filtered, true)
                            }
                            UrlPart::PreQuery | UrlPart::None => escape_url_bytes(&raw, true),
                            UrlPart::QueryOrFragment => escape_url_bytes(&raw, false),
                        };
                        Ok(finish(out))
                    }
                }
            }
            other => Err(format!(
                "html/template: interpolation in the {other:?} context is not supported"
            )),
        }
    }
}

/// Go text/template JSEscapeString.
fn escape_js(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '"' => out.push_str("\\\""),
            '<' => out.push_str("\\u003C"),
            '>' => out.push_str("\\u003E"),
            '&' => out.push_str("\\u0026"),
            '=' => out.push_str("\\u003D"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u00{:02X}", c as u32)),
            c if !c.is_ascii() && (c.is_control() || c.is_whitespace() && c != ' ') => {
                out.push_str(&format!("\\u{:04X}", c as u32))
            }
            c => out.push(c),
        }
    }
    out
}

#[derive(Debug, Clone)]
enum Expr {
    Nil,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(String),
    Name(String, usize),
    Dot(Vec<String>),
    Var(Vec<String>, usize),
    Field(Box<Expr>, Vec<String>),
    Method(Box<Expr>, String, Vec<Expr>),
    Call(String, Vec<Expr>, usize),
    Pipeline(Vec<Expr>),
}

const MAX_PARSE_DEPTH: usize = 128;

#[derive(Debug, Clone)]
struct ParseErr {
    line: usize,
    msg: String,
}

impl ParseErr {
    fn new(line: usize, msg: impl Into<String>) -> Self {
        Self {
            line,
            msg: msg.into(),
        }
    }
}

impl std::fmt::Display for ParseErr {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.msg)
    }
}

#[derive(Debug, Clone)]
struct VarBind {
    name: String,
    is_declare: bool,
    line: usize,
}

#[derive(Debug, Clone)]
struct IfBranch {
    var: Option<VarBind>,
    cond: Expr,
    body: Vec<SpannedNode>,
    line: usize,
}

#[derive(Debug, Clone)]
struct SpannedNode {
    node: Node,
    line: usize,
}

#[derive(Debug, Clone)]
enum Node {
    Text(String),
    Output(Expr),
    If(Vec<IfBranch>, Option<Vec<SpannedNode>>),
    Range {
        expr: Expr,
        index_var: Option<VarBind>,
        value_var: Option<VarBind>,
        body: Vec<SpannedNode>,
        else_body: Option<Vec<SpannedNode>>,
    },
    With {
        expr: Expr,
        var: Option<VarBind>,
        body: Vec<SpannedNode>,
        else_body: Option<Vec<SpannedNode>>,
    },
    Set {
        var: VarBind,
        expr: Expr,
    },
    Template {
        name: String,
        var: Option<VarBind>,
        expr: Expr,
    },
    Break,
    Continue,
}

#[derive(Debug, Clone)]
struct Token {
    kind: TokenKind,
    text: String,
    spaced: bool,
    line: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TokenKind {
    LParen,
    RParen,
    Pipe,
    Comma,
    Dot,
    Dollar,
    Assign,
    Declare,
    String,
    Number,
    Word,
}

fn lex_expr(input: &str, start_line: usize) -> Result<Vec<Token>, ParseErr> {
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0;
    let mut line = start_line;
    let mut out = Vec::new();
    let mut spaced = false;
    while i < chars.len() {
        let c = chars[i];
        if c.is_whitespace() {
            if c == '\n' {
                line += 1;
            }
            spaced = true;
            i += 1;
            continue;
        }
        let token_spaced = spaced;
        let token_line = line;
        spaced = false;
        match c {
            '(' => {
                out.push(Token {
                    kind: TokenKind::LParen,
                    text: "(".into(),
                    spaced: token_spaced,
                    line: token_line,
                });
                i += 1;
            }
            ')' => {
                out.push(Token {
                    kind: TokenKind::RParen,
                    text: ")".into(),
                    spaced: token_spaced,
                    line: token_line,
                });
                i += 1;
            }
            '|' => {
                out.push(Token {
                    kind: TokenKind::Pipe,
                    text: "|".into(),
                    spaced: token_spaced,
                    line: token_line,
                });
                i += 1;
            }
            ',' => {
                out.push(Token {
                    kind: TokenKind::Comma,
                    text: ",".into(),
                    spaced: token_spaced,
                    line: token_line,
                });
                i += 1;
            }
            ':' if i + 1 < chars.len() && chars[i + 1] == '=' => {
                out.push(Token {
                    kind: TokenKind::Declare,
                    text: ":=".into(),
                    spaced: token_spaced,
                    line: token_line,
                });
                i += 2;
            }
            '=' => {
                out.push(Token {
                    kind: TokenKind::Assign,
                    text: "=".into(),
                    spaced: token_spaced,
                    line: token_line,
                });
                i += 1;
            }
            '$' => {
                out.push(Token {
                    kind: TokenKind::Dollar,
                    text: "$".into(),
                    spaced: token_spaced,
                    line: token_line,
                });
                i += 1;
            }
            '.' => {
                out.push(Token {
                    kind: TokenKind::Dot,
                    text: ".".into(),
                    spaced: token_spaced,
                    line: token_line,
                });
                i += 1;
            }
            '"' | '\'' => {
                let quote = c;
                let start = i;
                i += 1;
                while i < chars.len() && chars[i] != quote {
                    if chars[i] == '\n' {
                        return Err(ParseErr::new(token_line, "unterminated quoted string"));
                    }
                    if chars[i] == '\\' && quote == '"' {
                        i += 1;
                        if i < chars.len() && chars[i] == '\n' {
                            line += 1;
                        }
                    }
                    i += 1;
                }
                if i >= chars.len() {
                    return Err(ParseErr::new(
                        token_line,
                        format!("unterminated string in {input:?}"),
                    ));
                }
                i += 1;
                out.push(Token {
                    kind: TokenKind::String,
                    text: chars[start..i].iter().collect(),
                    spaced: token_spaced,
                    line: token_line,
                });
            }
            '`' => {
                let start = i;
                i += 1;
                while i < chars.len() && chars[i] != '`' {
                    if chars[i] == '\n' {
                        line += 1;
                    }
                    i += 1;
                }
                if i >= chars.len() {
                    return Err(ParseErr::new(token_line, "unterminated raw string"));
                }
                i += 1;
                out.push(Token {
                    kind: TokenKind::String,
                    text: chars[start..i].iter().collect(),
                    spaced: token_spaced,
                    line: token_line,
                });
            }
            _ if c.is_ascii_digit()
                || (c == '-' && i + 1 < chars.len() && chars[i + 1].is_ascii_digit()) =>
            {
                let start = i;
                if c == '-' {
                    i += 1;
                }
                while i < chars.len() && chars[i].is_ascii_digit() {
                    i += 1;
                }
                if i + 1 < chars.len() && chars[i] == '.' && chars[i + 1].is_ascii_digit() {
                    i += 1;
                    while i < chars.len() && chars[i].is_ascii_digit() {
                        i += 1;
                    }
                }
                let text: String = chars[start..i].iter().collect();
                out.push(Token {
                    kind: TokenKind::Number,
                    text,
                    spaced: token_spaced,
                    line: token_line,
                });
            }
            _ => {
                let start = i;
                while i < chars.len()
                    && !chars[i].is_whitespace()
                    && !matches!(chars[i], '(' | ')' | '|' | ',' | '$' | '"' | '\'' | '`')
                {
                    if chars[i] == '='
                        || chars[i] == '.'
                        || (chars[i] == ':' && i + 1 < chars.len() && chars[i + 1] == '=')
                    {
                        break;
                    }
                    i += 1;
                }
                if start == i {
                    return Err(ParseErr::new(
                        token_line,
                        format!("unexpected character {c:?} in {input:?}"),
                    ));
                }
                let text: String = chars[start..i].iter().collect();
                out.push(Token {
                    kind: TokenKind::Word,
                    text,
                    spaced: token_spaced,
                    line: token_line,
                });
            }
        }
    }
    Ok(out)
}

struct ExprParser {
    tokens: Vec<Token>,
    pos: usize,
    paren_depth: usize,
    max_depth: usize,
    fallback_line: usize,
}

impl ExprParser {
    fn new(tokens: Vec<Token>, max_depth: usize, fallback_line: usize) -> Self {
        Self {
            tokens,
            pos: 0,
            paren_depth: 0,
            max_depth,
            fallback_line,
        }
    }
    fn peek(&self) -> Option<&Token> {
        self.tokens.get(self.pos)
    }
    fn cur_line(&self) -> usize {
        self.peek()
            .map(|t| t.line)
            .or_else(|| self.tokens.last().map(|t| t.line))
            .unwrap_or(self.fallback_line)
    }
    fn next(&mut self) -> Option<Token> {
        let token = self.tokens.get(self.pos).cloned();
        if token.is_some() {
            self.pos += 1;
        }
        token
    }
    fn eat(&mut self, kind: &TokenKind) -> bool {
        if self.peek().is_some_and(|t| &t.kind == kind) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn eat_unspaced(&mut self, kind: &TokenKind) -> bool {
        if self.peek().is_some_and(|t| &t.kind == kind && !t.spaced) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    fn check_height(&self, height: usize, line: usize) -> Result<usize, ParseErr> {
        if height > self.max_depth {
            Err(ParseErr::new(line, "template nesting depth exceeded"))
        } else {
            Ok(height)
        }
    }

    /// Parse a pipeline, returning (Expr, ast_height).
    /// Pipelines are stored flat (Expr::Pipeline(Vec<Expr>)) so long chains
    /// never create recursive ownership or stack blowups.
    fn parse_pipeline(&mut self, stop_at_rparen: bool) -> Result<(Expr, usize), ParseErr> {
        let line = self.cur_line();
        let (first, mut max_h) = self.parse_command(stop_at_rparen)?;
        if !self.eat(&TokenKind::Pipe) {
            return Ok((first, max_h));
        }
        let mut stages = vec![first];
        loop {
            let (stage, h) = self.parse_command(stop_at_rparen)?;
            match &stage {
                Expr::Call(..) | Expr::Name(..) | Expr::Method(..) => {}
                Expr::Dot(segs) if !segs.is_empty() => {}
                Expr::Var(segs, _) if segs.len() >= 2 => {}
                other => {
                    return Err(ParseErr::new(
                        self.cur_line(),
                        format!("invalid pipeline target {other:?}"),
                    ));
                }
            }
            if h > max_h {
                max_h = h;
            }
            stages.push(stage);
            if !self.eat(&TokenKind::Pipe) {
                break;
            }
        }
        let height = self.check_height(max_h + 1, line)?;
        Ok((Expr::Pipeline(stages), height))
    }

    fn parse_command(&mut self, stop_at_rparen: bool) -> Result<(Expr, usize), ParseErr> {
        let line = self.cur_line();
        let mut terms: Vec<(Expr, usize)> = Vec::new();
        while let Some(token) = self.peek() {
            if token.kind == TokenKind::Pipe
                || (stop_at_rparen && token.kind == TokenKind::RParen)
                || token.kind == TokenKind::Assign
                || token.kind == TokenKind::Declare
            {
                break;
            }
            terms.push(self.parse_term()?);
        }
        if terms.is_empty() {
            return Err(ParseErr::new(line, "missing value for command"));
        }
        if terms.len() == 1 {
            return Ok(terms.remove(0));
        }
        let (first, first_h) = terms.remove(0);
        let mut max_child_h = first_h;
        let mut args = Vec::with_capacity(terms.len());
        for (arg, h) in terms {
            if h > max_child_h {
                max_child_h = h;
            }
            args.push(arg);
        }
        let height = self.check_height(max_child_h + 1, line)?;
        match first {
            Expr::Name(name, name_line) => Ok((Expr::Call(name, args, name_line), height)),
            Expr::Dot(mut segments) if !segments.is_empty() => {
                let method = segments.pop().unwrap_or_default();
                Ok((
                    Expr::Method(Box::new(Expr::Dot(segments)), method, args),
                    height,
                ))
            }
            Expr::Var(mut segments, var_line) if segments.len() >= 2 => {
                let method = segments.pop().unwrap_or_default();
                Ok((
                    Expr::Method(Box::new(Expr::Var(segments, var_line)), method, args),
                    height,
                ))
            }
            Expr::Field(base, mut fields) if !fields.is_empty() => {
                let method = fields.pop().unwrap_or_default();
                let recv = if fields.is_empty() {
                    base
                } else {
                    Box::new(Expr::Field(base, fields))
                };
                Ok((Expr::Method(recv, method, args), height))
            }
            other => Err(ParseErr::new(
                line,
                format!("invalid function call on {other:?}"),
            )),
        }
    }

    fn parse_term(&mut self) -> Result<(Expr, usize), ParseErr> {
        let token = self
            .next()
            .ok_or_else(|| ParseErr::new(self.fallback_line, "unexpected end of expression"))?;
        let tok_line = token.line;
        match token.kind {
            TokenKind::LParen => {
                if self.paren_depth >= self.max_depth {
                    return Err(ParseErr::new(tok_line, "template nesting depth exceeded"));
                }
                self.paren_depth += 1;
                let res = self.parse_pipeline(true);
                self.paren_depth -= 1;
                let (mut expr, mut height) = res?;
                if !self.eat(&TokenKind::RParen) {
                    return Err(ParseErr::new(
                        self.cur_line(),
                        "missing closing parenthesis",
                    ));
                }
                // Collect postfix .field chains into a single flat Vec (no recursive AST edge per dot).
                let mut fields = Vec::new();
                while self.eat_unspaced(&TokenKind::Dot) {
                    let field = self
                        .next()
                        .filter(|t| !t.spaced)
                        .ok_or_else(|| ParseErr::new(self.cur_line(), "missing field after dot"))?;
                    fields.push(field.text);
                }
                if !fields.is_empty() {
                    height = self.check_height(height + 1, tok_line)?;
                    expr = Expr::Field(Box::new(expr), fields);
                }
                Ok((expr, height))
            }
            TokenKind::String => {
                let raw = token.text;
                if raw.starts_with('`') {
                    Ok((Expr::String(raw[1..raw.len() - 1].to_string()), 1))
                } else {
                    Ok((Expr::String(unescape_string(&raw[1..raw.len() - 1])), 1))
                }
            }
            TokenKind::Number => {
                if token.text.contains('.') {
                    token
                        .text
                        .parse::<f64>()
                        .map(|f| (Expr::Float(f), 1))
                        .map_err(|_| {
                            ParseErr::new(tok_line, format!("invalid number {}", token.text))
                        })
                } else {
                    token
                        .text
                        .parse::<i64>()
                        .map(|n| (Expr::Int(n), 1))
                        .map_err(|_| {
                            ParseErr::new(tok_line, format!("invalid number {}", token.text))
                        })
                }
            }
            TokenKind::Dot => {
                let mut segments = Vec::new();
                while let Some(t) = self.peek() {
                    if t.spaced || (t.kind != TokenKind::Word && t.kind != TokenKind::Number) {
                        break;
                    }
                    segments.push(t.text.clone());
                    self.pos += 1;
                    if !self.eat_unspaced(&TokenKind::Dot) {
                        break;
                    }
                }
                Ok((Expr::Dot(segments), 1))
            }
            TokenKind::Dollar => {
                let var_name = match self.peek() {
                    Some(t)
                        if !t.spaced
                            && (t.kind == TokenKind::Word || t.kind == TokenKind::Number) =>
                    {
                        self.next().unwrap().text
                    }
                    _ => "$".to_string(),
                };
                let mut segments = vec![var_name];
                while self.eat_unspaced(&TokenKind::Dot) {
                    let field = self
                        .next()
                        .filter(|t| !t.spaced)
                        .ok_or_else(|| ParseErr::new(self.cur_line(), "missing field after dot"))?;
                    segments.push(field.text);
                }
                Ok((Expr::Var(segments, tok_line), 1))
            }
            TokenKind::Word => match token.text.as_str() {
                "true" => Ok((Expr::Bool(true), 1)),
                "false" => Ok((Expr::Bool(false), 1)),
                "nil" | "null" => Ok((Expr::Nil, 1)),
                _ => Ok((Expr::Name(token.text, tok_line), 1)),
            },
            other => Err(ParseErr::new(
                tok_line,
                format!("unexpected token {other:?} in expression"),
            )),
        }
    }
}

fn unescape_string(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars();
    while let Some(c) = chars.next() {
        if c == '\\' {
            match chars.next() {
                Some('n') => out.push('\n'),
                Some('r') => out.push('\r'),
                Some('t') => out.push('\t'),
                Some('\\') => out.push('\\'),
                Some('"') => out.push('"'),
                Some('\'') => out.push('\''),
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            }
        } else {
            out.push(c);
        }
    }
    out
}

fn parse_expr_tokens(
    tokens: Vec<Token>,
    max_depth: usize,
    fallback_line: usize,
) -> Result<Expr, ParseErr> {
    if tokens.is_empty() {
        return Err(ParseErr::new(fallback_line, "missing value for command"));
    }
    let mut parser = ExprParser::new(tokens, max_depth, fallback_line);
    let (expr, _) = parser.parse_pipeline(false)?;
    if parser.pos != parser.tokens.len() {
        let line = parser.tokens[parser.pos].line;
        return Err(ParseErr::new(
            line,
            format!(
                "unexpected tokens in expression: {:?}",
                &parser.tokens[parser.pos..]
            ),
        ));
    }
    Ok(expr)
}

/// Parse an optional leading $v := or $v = variable binding followed by a pipeline.
fn parse_bound_pipeline(
    input: &str,
    start_line: usize,
    max_depth: usize,
) -> Result<(Option<VarBind>, Expr), ParseErr> {
    let tokens = lex_expr(input, start_line)?;
    if tokens.len() >= 3
        && tokens[0].kind == TokenKind::Dollar
        && !tokens[1].spaced
        && tokens[1].kind == TokenKind::Word
        && matches!(tokens[2].kind, TokenKind::Declare | TokenKind::Assign)
    {
        let var = VarBind {
            name: tokens[1].text.clone(),
            is_declare: tokens[2].kind == TokenKind::Declare,
            line: tokens[0].line,
        };
        let rhs_line = tokens.get(3).map(|t| t.line).unwrap_or(tokens[2].line);
        let expr = parse_expr_tokens(tokens[3..].to_vec(), max_depth, rhs_line)?;
        return Ok((Some(var), expr));
    }
    Ok((None, parse_expr_tokens(tokens, max_depth, start_line)?))
}

/// Parse a range header supporting optional $v :=, $v =, $k, $v :=, or $k, $v =.
fn parse_range_pipeline(
    input: &str,
    start_line: usize,
    max_depth: usize,
) -> Result<(Option<VarBind>, Option<VarBind>, Expr), ParseErr> {
    let tokens = lex_expr(input, start_line)?;
    if tokens.len() >= 6
        && tokens[0].kind == TokenKind::Dollar
        && !tokens[1].spaced
        && tokens[1].kind == TokenKind::Word
        && tokens[2].kind == TokenKind::Comma
        && tokens[3].kind == TokenKind::Dollar
        && !tokens[4].spaced
        && tokens[4].kind == TokenKind::Word
        && matches!(tokens[5].kind, TokenKind::Declare | TokenKind::Assign)
    {
        let is_declare = tokens[5].kind == TokenKind::Declare;
        let idx = VarBind {
            name: tokens[1].text.clone(),
            is_declare,
            line: tokens[0].line,
        };
        let val = VarBind {
            name: tokens[4].text.clone(),
            is_declare,
            line: tokens[3].line,
        };
        let rhs_line = tokens.get(6).map(|t| t.line).unwrap_or(tokens[5].line);
        let expr = parse_expr_tokens(tokens[6..].to_vec(), max_depth, rhs_line)?;
        return Ok((Some(idx), Some(val), expr));
    }
    if tokens.len() >= 3
        && tokens[0].kind == TokenKind::Dollar
        && !tokens[1].spaced
        && tokens[1].kind == TokenKind::Word
        && matches!(tokens[2].kind, TokenKind::Declare | TokenKind::Assign)
    {
        let val = VarBind {
            name: tokens[1].text.clone(),
            is_declare: tokens[2].kind == TokenKind::Declare,
            line: tokens[0].line,
        };
        let rhs_line = tokens.get(3).map(|t| t.line).unwrap_or(tokens[2].line);
        let expr = parse_expr_tokens(tokens[3..].to_vec(), max_depth, rhs_line)?;
        return Ok((None, Some(val), expr));
    }
    Ok((
        None,
        None,
        parse_expr_tokens(tokens, max_depth, start_line)?,
    ))
}

fn is_go_template_space(c: char) -> bool {
    matches!(c, ' ' | '\t' | '\r' | '\n')
}

#[derive(Debug, Clone)]
enum TemplateToken {
    Text(String, usize),
    Action { text: String, line: usize },
}

/// Streaming Go text/template lexer so earlier semantic errors (unknown function,
/// undefined variable) are reported BEFORE scanning later lexical errors (F20, F59)
/// and comment trim delimiters follow Go text/template/parse/lex.go strictly (F55).
struct TemplateLexer {
    chars: Vec<char>,
    pos: usize,
    line: usize,
    pending_action: Option<TemplateToken>,
    eof_reached: bool,
}

impl TemplateLexer {
    fn new(input: &str) -> Self {
        Self {
            chars: input.chars().collect(),
            pos: 0,
            line: 1,
            pending_action: None,
            eof_reached: false,
        }
    }

    fn current_line(&self) -> usize {
        self.line
    }

    fn next_token(&mut self) -> Result<Option<TemplateToken>, ParseErr> {
        if let Some(tok) = self.pending_action.take() {
            return Ok(Some(tok));
        }
        let mut text = String::new();
        let mut text_line = self.line;
        loop {
            if self.pos >= self.chars.len() {
                self.eof_reached = true;
                if !text.is_empty() {
                    return Ok(Some(TemplateToken::Text(text, text_line)));
                }
                return Ok(None);
            }
            if self.pos + 1 < self.chars.len()
                && self.chars[self.pos] == '{'
                && self.chars[self.pos + 1] == '{'
            {
                let action_start_line = self.line;
                self.pos += 2;
                // Go lex.go:hasLeftTrimMarker: '-' followed by ASCII space.
                let left_trim = self.pos + 1 < self.chars.len()
                    && self.chars[self.pos] == '-'
                    && is_go_template_space(self.chars[self.pos + 1]);
                if left_trim {
                    self.pos += 1;
                    while !text.is_empty() && text.ends_with(is_go_template_space) {
                        text.pop();
                    }
                    while self.pos < self.chars.len() && is_go_template_space(self.chars[self.pos])
                    {
                        if self.chars[self.pos] == '\n' {
                            self.line += 1;
                        }
                        self.pos += 1;
                    }
                }

                // F55: Go lex.go:lexLeftDelim checks for /* immediately at the delimiter
                // (or immediately after {{- whitespace). Spaces in {{ /* */ }} without
                // a left trim marker are NOT a comment.
                if self.pos + 1 < self.chars.len()
                    && self.chars[self.pos] == '/'
                    && self.chars[self.pos + 1] == '*'
                {
                    let comment_line = self.line;
                    self.pos += 2;
                    let mut comment_closed = false;
                    while self.pos + 1 < self.chars.len() {
                        if self.chars[self.pos] == '*' && self.chars[self.pos + 1] == '/' {
                            comment_closed = true;
                            self.pos += 2;
                            break;
                        }
                        if self.chars[self.pos] == '\n' {
                            self.line += 1;
                        }
                        self.pos += 1;
                    }
                    if !comment_closed {
                        return Err(ParseErr::new(comment_line, "unclosed comment"));
                    }
                    // Go lex.go:lexComment: after */, either immediate }} OR
                    // space(s) + -}} (right trim marker).
                    let right_trim = if self.pos + 1 < self.chars.len()
                        && self.chars[self.pos] == '}'
                        && self.chars[self.pos + 1] == '}'
                    {
                        self.pos += 2;
                        false
                    } else {
                        let mut probe = self.pos;
                        let mut probe_line = self.line;
                        let mut saw_space = false;
                        while probe < self.chars.len() && is_go_template_space(self.chars[probe]) {
                            saw_space = true;
                            if self.chars[probe] == '\n' {
                                probe_line += 1;
                            }
                            probe += 1;
                        }
                        if saw_space
                            && probe + 2 < self.chars.len()
                            && self.chars[probe] == '-'
                            && self.chars[probe + 1] == '}'
                            && self.chars[probe + 2] == '}'
                        {
                            self.pos = probe + 3;
                            self.line = probe_line;
                            true
                        } else {
                            return Err(ParseErr::new(
                                self.line,
                                "comment ends before closing delimiter",
                            ));
                        }
                    };
                    if right_trim {
                        while self.pos < self.chars.len()
                            && is_go_template_space(self.chars[self.pos])
                        {
                            if self.chars[self.pos] == '\n' {
                                self.line += 1;
                            }
                            self.pos += 1;
                        }
                    }
                    continue;
                }

                // Regular action: scan until matching }} outside strings/raw strings.
                let mut action = String::new();
                let mut quote: Option<char> = None;
                let mut raw = false;
                let mut closed = false;
                let content_start_line = self.line;
                while self.pos < self.chars.len() {
                    let c = self.chars[self.pos];
                    if c == '\n' {
                        self.line += 1;
                    }
                    if raw {
                        if c == '`' {
                            raw = false;
                        }
                        action.push(c);
                        self.pos += 1;
                        continue;
                    }
                    if let Some(q) = quote {
                        if c == '\\' && q == '"' {
                            action.push(c);
                            self.pos += 1;
                            if self.pos < self.chars.len() {
                                if self.chars[self.pos] == '\n' {
                                    self.line += 1;
                                }
                                action.push(self.chars[self.pos]);
                                self.pos += 1;
                            }
                            continue;
                        }
                        if c == q {
                            quote = None;
                        }
                        action.push(c);
                        self.pos += 1;
                        continue;
                    }
                    if c == '"' || c == '\'' {
                        quote = Some(c);
                        action.push(c);
                        self.pos += 1;
                        continue;
                    }
                    if c == '`' {
                        raw = true;
                        action.push(c);
                        self.pos += 1;
                        continue;
                    }
                    if c == '}'
                        && self.pos + 1 < self.chars.len()
                        && self.chars[self.pos + 1] == '}'
                    {
                        closed = true;
                        self.pos += 2;
                        break;
                    }
                    action.push(c);
                    self.pos += 1;
                }
                if !closed {
                    return Err(ParseErr::new(action_start_line, "unclosed action"));
                }
                // Go hasRightTrimMarker: space + '-' immediately before }}.
                let right_trim = {
                    let mut chars_rev = action.chars().rev();
                    matches!(
                        (chars_rev.next(), chars_rev.next()),
                        (Some('-'), Some(prev)) if is_go_template_space(prev)
                    )
                };
                if right_trim {
                    action.pop();
                    while self.pos < self.chars.len() && is_go_template_space(self.chars[self.pos])
                    {
                        if self.chars[self.pos] == '\n' {
                            self.line += 1;
                        }
                        self.pos += 1;
                    }
                }
                let mut trimmed_line = content_start_line;
                let mut trim_start = 0usize;
                for (idx, ch) in action.char_indices() {
                    if ch.is_whitespace() {
                        if ch == '\n' {
                            trimmed_line += 1;
                        }
                        trim_start = idx + ch.len_utf8();
                    } else {
                        break;
                    }
                }
                let trimmed = action[trim_start..].trim_end().to_string();
                let act_tok = TemplateToken::Action {
                    text: trimmed,
                    line: trimmed_line,
                };
                if !text.is_empty() {
                    self.pending_action = Some(act_tok);
                    return Ok(Some(TemplateToken::Text(text, text_line)));
                }
                return Ok(Some(act_tok));
            } else {
                if text.is_empty() {
                    text_line = self.line;
                }
                if self.chars[self.pos] == '\n' {
                    self.line += 1;
                }
                text.push(self.chars[self.pos]);
                self.pos += 1;
            }
        }
    }
}

fn is_empty_tree(nodes: &[SpannedNode]) -> bool {
    nodes.iter().all(|n| match &n.node {
        Node::Text(t) => t.trim().is_empty(),
        _ => false,
    })
}

struct ParsedTemplate {
    defines: HashMap<String, Vec<SpannedNode>>,
}

fn is_go_ident_char(ch: char) -> bool {
    ch == '_' || ch.is_alphanumeric()
}

/// Go `text/template/parse/lex.go:atTerminator`.
fn is_go_ident_terminator(ch: char) -> bool {
    ch.is_whitespace() || matches!(ch, '.' | ',' | '|' | ':' | ')' | '(')
}

/// Split the first Go-lexed keyword token from an action (honoring Go's
/// identifier terminators such as `(` and `.`, not just whitespace) and compute
/// the exact starting line of the remainder.
fn split_keyword_and_rest(action: &str, start_line: usize) -> (&str, &str, usize) {
    let mut chars = action.char_indices().peekable();
    let mut kw_end = 0usize;
    if let Some(&(_, first)) = chars.peek() {
        if first == '_' || first.is_alphabetic() {
            while let Some(&(idx, ch)) = chars.peek() {
                if is_go_ident_char(ch) {
                    kw_end = idx + ch.len_utf8();
                    chars.next();
                } else {
                    break;
                }
            }
            if let Some(&(_, next_ch)) = chars.peek() {
                if !is_go_ident_terminator(next_ch) {
                    return ("", action, start_line);
                }
            }
        }
    }
    let keyword = &action[..kw_end];
    let after_kw = &action[kw_end..];
    let mut rest_line = start_line;
    let mut rest_start = 0usize;
    for (idx, ch) in after_kw.char_indices() {
        if ch.is_whitespace() {
            if ch == '\n' {
                rest_line += 1;
            }
            rest_start = idx + ch.len_utf8();
        } else {
            break;
        }
    }
    (keyword, after_kw[rest_start..].trim_end(), rest_line)
}

struct Parser {
    lexer: TemplateLexer,
    peeked: Option<TemplateToken>,
    depth: usize,
    max_depth: usize,
    range_depth: usize,
    /// Parse-time variable stack matching Go text/template/parse/parse.go:Tree.vars.
    vars: Vec<String>,
    defines: HashMap<String, Vec<SpannedNode>>,
}

impl Parser {
    fn new(input: &str, max_depth: usize) -> Self {
        Self {
            lexer: TemplateLexer::new(input),
            peeked: None,
            depth: 0,
            max_depth,
            range_depth: 0,
            vars: vec!["$".to_string()],
            defines: HashMap::new(),
        }
    }

    fn peek_token(&mut self) -> Result<Option<&TemplateToken>, ParseErr> {
        if self.peeked.is_none() {
            self.peeked = self.lexer.next_token()?;
        }
        Ok(self.peeked.as_ref())
    }

    fn next_token(&mut self) -> Result<Option<TemplateToken>, ParseErr> {
        if let Some(tok) = self.peeked.take() {
            return Ok(Some(tok));
        }
        self.lexer.next_token()
    }

    fn peek_action(&mut self) -> Result<Option<(String, usize)>, ParseErr> {
        Ok(match self.peek_token()? {
            Some(TemplateToken::Action { text, line }) => Some((text.clone(), *line)),
            _ => None,
        })
    }

    fn check_expr_parse_time(&self, expr: &Expr) -> Result<(), ParseErr> {
        match expr {
            Expr::Nil
            | Expr::Bool(_)
            | Expr::Int(_)
            | Expr::Float(_)
            | Expr::String(_)
            | Expr::Dot(_) => Ok(()),
            Expr::Var(segments, line) => {
                if let Some(first) = segments.first() {
                    if !self.vars.iter().any(|v| v == first) {
                        return Err(ParseErr::new(
                            *line,
                            format!("undefined variable \"${first}\""),
                        ));
                    }
                }
                Ok(())
            }
            Expr::Name(name, line) => {
                if is_known_function(name) {
                    Ok(())
                } else {
                    Err(ParseErr::new(
                        *line,
                        format!("function {name:?} not defined"),
                    ))
                }
            }
            Expr::Field(base, _) => self.check_expr_parse_time(base),
            Expr::Method(base, _, args) => {
                self.check_expr_parse_time(base)?;
                for arg in args {
                    self.check_expr_parse_time(arg)?;
                }
                Ok(())
            }
            Expr::Call(name, args, line) => {
                if !is_known_function(name) {
                    return Err(ParseErr::new(
                        *line,
                        format!("function {name:?} not defined"),
                    ));
                }
                for arg in args {
                    self.check_expr_parse_time(arg)?;
                }
                Ok(())
            }
            Expr::Pipeline(stages) => {
                for stage in stages {
                    self.check_expr_parse_time(stage)?;
                }
                Ok(())
            }
        }
    }

    fn register_define(
        &mut self,
        name: String,
        body: Vec<SpannedNode>,
        line: usize,
    ) -> Result<(), ParseErr> {
        if let Some(existing) = self.defines.get(&name) {
            if !is_empty_tree(existing) && !is_empty_tree(&body) {
                return Err(ParseErr::new(
                    line,
                    format!("template: multiple definition of template {name:?}"),
                ));
            }
            if is_empty_tree(&body) {
                return Ok(());
            }
        }
        self.defines.insert(name, body);
        Ok(())
    }

    fn parse_nodes(
        &mut self,
        stops: &[&str],
        allow_define: bool,
    ) -> Result<Vec<SpannedNode>, ParseErr> {
        if self.depth > self.max_depth {
            let line = self.lexer.current_line();
            return Err(ParseErr::new(line, "template nesting depth exceeded"));
        }
        let mut nodes = Vec::new();
        loop {
            if let Some((action, line)) = self.peek_action()? {
                let (keyword, _, _) = split_keyword_and_rest(&action, line);
                if stops.contains(&keyword) {
                    break;
                }
            }
            let Some(tok) = self.next_token()? else {
                break;
            };
            match tok {
                TemplateToken::Text(text, line) => {
                    nodes.push(SpannedNode {
                        node: Node::Text(text),
                        line,
                    });
                }
                TemplateToken::Action { text, line } => {
                    nodes.extend(self.parse_action(&text, line, allow_define)?);
                }
            }
        }
        Ok(nodes)
    }

    fn parse_with_clause(
        &mut self,
        rest: &str,
        rest_line: usize,
        clause_line: usize,
    ) -> Result<SpannedNode, ParseErr> {
        if self.depth >= self.max_depth {
            return Err(ParseErr::new(
                clause_line,
                "template nesting depth exceeded",
            ));
        }
        self.depth += 1;
        let var_mark = self.vars.len();
        let res = (|| {
            let (var, expr) = parse_bound_pipeline(rest, rest_line, self.max_depth)?;
            // Go parse.go:495-505: register target variable before checking pipeline expression.
            if let Some(v) = &var {
                self.vars.push(v.name.clone());
            }
            self.check_expr_parse_time(&expr)?;
            let body = self.parse_nodes(&["else", "end"], false)?;
            let else_body = match self.peek_action()? {
                Some((a, _)) if a == "else" => {
                    let _ = self.next_token()?;
                    let eb = self.parse_nodes(&["end"], false)?;
                    self.expect_end()?;
                    Some(eb)
                }
                Some((a, else_line)) => {
                    let (kw1, after1, after1_line) = split_keyword_and_rest(&a, else_line);
                    if kw1 == "else" {
                        let (kw2, after2, after2_line) =
                            split_keyword_and_rest(after1, after1_line);
                        if kw2 == "with" {
                            let _ = self.next_token()?;
                            let nested = self.parse_with_clause(after2, after2_line, else_line)?;
                            Some(vec![nested])
                        } else {
                            return Err(ParseErr::new(
                                else_line,
                                format!("unexpected {a:?} in with"),
                            ));
                        }
                    } else {
                        self.expect_end()?;
                        None
                    }
                }
                None => {
                    return Err(ParseErr::new(self.lexer.current_line(), "unexpected EOF"));
                }
            };
            Ok(SpannedNode {
                node: Node::With {
                    expr,
                    var,
                    body,
                    else_body,
                },
                line: clause_line,
            })
        })();
        self.vars.truncate(var_mark);
        self.depth -= 1;
        res
    }

    fn parse_action(
        &mut self,
        action: &str,
        line: usize,
        allow_define: bool,
    ) -> Result<Vec<SpannedNode>, ParseErr> {
        if action.is_empty() {
            return Err(ParseErr::new(line, "missing value for command"));
        }
        let (keyword, rest, rest_line) = split_keyword_and_rest(action, line);
        match keyword {
            "define" => {
                if !allow_define {
                    return Err(ParseErr::new(line, "unexpected <define>"));
                }
                if self.depth >= self.max_depth {
                    return Err(ParseErr::new(line, "template nesting depth exceeded"));
                }
                let name = parse_template_name(rest).map_err(|m| ParseErr::new(rest_line, m))?;
                let saved_range = self.range_depth;
                let saved_vars = std::mem::replace(&mut self.vars, vec!["$".to_string()]);
                self.range_depth = 0;
                self.depth += 1;
                let body = self.parse_nodes(&["end"], false);
                self.depth -= 1;
                self.range_depth = saved_range;
                self.vars = saved_vars;
                let body = body?;
                self.expect_end()?;
                self.register_define(name, body, line)?;
                Ok(Vec::new())
            }
            "block" => {
                if self.depth >= self.max_depth {
                    return Err(ParseErr::new(line, "template nesting depth exceeded"));
                }
                let (name, pipeline_str, pipeline_line) =
                    parse_template_name_and_rest(rest, rest_line)
                        .map_err(|m| ParseErr::new(rest_line, m))?;
                if pipeline_str.is_empty() {
                    return Err(ParseErr::new(pipeline_line, "missing value for command"));
                }
                let (var, expr) =
                    parse_bound_pipeline(pipeline_str, pipeline_line, self.max_depth)?;
                if let Some(v) = &var {
                    self.vars.push(v.name.clone());
                }
                self.check_expr_parse_time(&expr)?;
                let saved_range = self.range_depth;
                let saved_vars = std::mem::replace(&mut self.vars, vec!["$".to_string()]);
                self.range_depth = 0;
                self.depth += 1;
                let body = self.parse_nodes(&["end"], false);
                self.depth -= 1;
                self.range_depth = saved_range;
                self.vars = saved_vars;
                let body = body?;
                self.expect_end()?;
                self.register_define(name.clone(), body, line)?;
                Ok(vec![SpannedNode {
                    node: Node::Template { name, var, expr },
                    line,
                }])
            }
            "if" => {
                if self.depth >= self.max_depth {
                    return Err(ParseErr::new(line, "template nesting depth exceeded"));
                }
                self.depth += 1;
                let var_mark = self.vars.len();
                let res = (|| {
                    let mut branches = Vec::new();
                    let (mut cur_var, mut cur_cond) =
                        parse_bound_pipeline(rest, rest_line, self.max_depth)?;
                    if let Some(v) = &cur_var {
                        self.vars.push(v.name.clone());
                    }
                    self.check_expr_parse_time(&cur_cond)?;
                    let mut cur_line = line;
                    let mut body = self.parse_nodes(&["else", "end"], false)?;
                    loop {
                        branches.push(IfBranch {
                            var: cur_var,
                            cond: cur_cond,
                            body,
                            line: cur_line,
                        });
                        match self.peek_action()? {
                            Some((a, _)) if a == "else" => {
                                let _ = self.next_token()?;
                                let else_body = self.parse_nodes(&["end"], false)?;
                                self.expect_end()?;
                                return Ok(vec![SpannedNode {
                                    node: Node::If(branches, Some(else_body)),
                                    line,
                                }]);
                            }
                            Some((a, else_line)) => {
                                let (kw1, after1, after1_line) =
                                    split_keyword_and_rest(&a, else_line);
                                if kw1 == "else" {
                                    let (kw2, after2, after2_line) =
                                        split_keyword_and_rest(after1, after1_line);
                                    if kw2 == "if" {
                                        let _ = self.next_token()?;
                                        let (v, c) = parse_bound_pipeline(
                                            after2,
                                            after2_line,
                                            self.max_depth,
                                        )?;
                                        if let Some(vb) = &v {
                                            self.vars.push(vb.name.clone());
                                        }
                                        self.check_expr_parse_time(&c)?;
                                        cur_var = v;
                                        cur_cond = c;
                                        cur_line = else_line;
                                        body = self.parse_nodes(&["else", "end"], false)?;
                                        continue;
                                    }
                                    return Err(ParseErr::new(
                                        else_line,
                                        format!("unexpected {a:?} in if"),
                                    ));
                                }
                                if a == "end" {
                                    let _ = self.next_token()?;
                                    return Ok(vec![SpannedNode {
                                        node: Node::If(branches, None),
                                        line,
                                    }]);
                                }
                                return Err(ParseErr::new(
                                    else_line,
                                    format!("unexpected {a:?} in if"),
                                ));
                            }
                            None => {
                                return Err(ParseErr::new(
                                    self.lexer.current_line(),
                                    "unexpected EOF",
                                ));
                            }
                        }
                    }
                })();
                self.vars.truncate(var_mark);
                self.depth -= 1;
                res
            }
            "range" => {
                if self.depth >= self.max_depth {
                    return Err(ParseErr::new(line, "template nesting depth exceeded"));
                }
                self.depth += 1;
                let var_mark = self.vars.len();
                let res = (|| {
                    let (index_var, value_var, expr) =
                        parse_range_pipeline(rest, rest_line, self.max_depth)?;
                    if let Some(v) = &index_var {
                        self.vars.push(v.name.clone());
                    }
                    if let Some(v) = &value_var {
                        self.vars.push(v.name.clone());
                    }
                    self.check_expr_parse_time(&expr)?;
                    self.range_depth += 1;
                    let body = self.parse_nodes(&["else", "end"], false);
                    self.range_depth -= 1;
                    let body = body?;
                    let else_body = match self.peek_action()? {
                        Some((a, else_line)) => {
                            let (kw1, after1, _) = split_keyword_and_rest(&a, else_line);
                            if kw1 == "else" {
                                if !after1.is_empty() {
                                    return Err(ParseErr::new(
                                        else_line,
                                        format!("unexpected {a:?} in range"),
                                    ));
                                }
                                let _ = self.next_token()?;
                                Some(self.parse_nodes(&["end"], false)?)
                            } else {
                                None
                            }
                        }
                        None => None,
                    };
                    self.expect_end()?;
                    Ok(vec![SpannedNode {
                        node: Node::Range {
                            expr,
                            index_var,
                            value_var,
                            body,
                            else_body,
                        },
                        line,
                    }])
                })();
                self.vars.truncate(var_mark);
                self.depth -= 1;
                res
            }
            "with" => {
                let node = self.parse_with_clause(rest, rest_line, line)?;
                Ok(vec![node])
            }
            "template" => {
                let (name, pipeline_str, pipeline_line) =
                    parse_template_name_and_rest(rest, rest_line)
                        .map_err(|m| ParseErr::new(rest_line, m))?;
                let (var, expr) = if pipeline_str.is_empty() {
                    (None, Expr::Nil)
                } else {
                    let (v, e) = parse_bound_pipeline(pipeline_str, pipeline_line, self.max_depth)?;
                    if let Some(vb) = &v {
                        self.vars.push(vb.name.clone());
                    }
                    self.check_expr_parse_time(&e)?;
                    (v, e)
                };
                Ok(vec![SpannedNode {
                    node: Node::Template { name, var, expr },
                    line,
                }])
            }
            "break" => {
                if !rest.is_empty() {
                    return Err(ParseErr::new(rest_line, "unexpected token in break"));
                }
                if self.range_depth == 0 {
                    return Err(ParseErr::new(line, "break outside of range"));
                }
                Ok(vec![SpannedNode {
                    node: Node::Break,
                    line,
                }])
            }
            "continue" => {
                if !rest.is_empty() {
                    return Err(ParseErr::new(rest_line, "unexpected token in continue"));
                }
                if self.range_depth == 0 {
                    return Err(ParseErr::new(line, "continue outside of range"));
                }
                Ok(vec![SpannedNode {
                    node: Node::Continue,
                    line,
                }])
            }
            "end" | "else" => Err(ParseErr::new(line, format!("unexpected {keyword}"))),
            _ => {
                let (var, expr) = parse_bound_pipeline(action, line, self.max_depth)?;
                if let Some(v) = &var {
                    self.vars.push(v.name.clone());
                }
                self.check_expr_parse_time(&expr)?;
                if let Some(var) = var {
                    Ok(vec![SpannedNode {
                        node: Node::Set { var, expr },
                        line,
                    }])
                } else {
                    Ok(vec![SpannedNode {
                        node: Node::Output(expr),
                        line,
                    }])
                }
            }
        }
    }

    fn expect_end(&mut self) -> Result<(), ParseErr> {
        match self.peek_action()? {
            Some((action, _)) if action == "end" => {
                let _ = self.next_token()?;
                Ok(())
            }
            None => Err(ParseErr::new(self.lexer.current_line(), "unexpected EOF")),
            Some((other, line)) => Err(ParseErr::new(
                line,
                format!("expected end, found {other:?}"),
            )),
        }
    }
}

/// Parse a double-quoted or raw backtick template name (no trailing tokens allowed).
fn parse_template_name(input: &str) -> Result<String, String> {
    let (name, rest, _) = parse_template_name_and_rest(input, 1)?;
    if !rest.is_empty() {
        return Err(format!("unexpected {rest:?} in define clause"));
    }
    Ok(name)
}

/// Parse a double-quoted ("...") or raw backtick (`...`) template name and
/// return (name, rest, rest_line).
fn parse_template_name_and_rest(
    input: &str,
    start_line: usize,
) -> Result<(String, &str, usize), String> {
    let input = input.trim();
    if input.starts_with('"') {
        let bytes = input.as_bytes();
        let mut i = 1;
        while i < bytes.len() {
            if bytes[i] == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if bytes[i] == b'"' {
                let name = unescape_string(&input[1..i]);
                let after = &input[i + 1..];
                let mut rest_line = start_line;
                let mut offset = 0usize;
                for (idx, ch) in after.char_indices() {
                    if ch.is_whitespace() {
                        if ch == '\n' {
                            rest_line += 1;
                        }
                        offset = idx + ch.len_utf8();
                    } else {
                        break;
                    }
                }
                return Ok((name, after[offset..].trim_end(), rest_line));
            }
            i += 1;
        }
        return Err(format!("unterminated quoted string in {input:?}"));
    }
    if let Some(rest_raw) = input.strip_prefix('`') {
        let mut line = start_line;
        for (idx, ch) in rest_raw.char_indices() {
            if ch == '\n' {
                line += 1;
            }
            if ch == '`' {
                let name = rest_raw[..idx].to_string();
                let after = &rest_raw[idx + 1..];
                let mut rest_line = line;
                let mut offset = 0usize;
                for (aidx, ach) in after.char_indices() {
                    if ach.is_whitespace() {
                        if ach == '\n' {
                            rest_line += 1;
                        }
                        offset = aidx + ach.len_utf8();
                    } else {
                        break;
                    }
                }
                return Ok((name, after[offset..].trim_end(), rest_line));
            }
        }
        return Err(format!("unterminated raw string in {input:?}"));
    }
    Err(format!("expected quoted string, got {input:?}"))
}

fn parse_template_with_limit(input: &str, max_depth: usize) -> Result<ParsedTemplate, ParseErr> {
    let mut parser = Parser::new(input, max_depth);
    let nodes = parser.parse_nodes(&[], true)?;
    if let Some(tok) = parser.next_token()? {
        let line = match tok {
            TemplateToken::Action { line, .. } | TemplateToken::Text(_, line) => line,
        };
        return Err(ParseErr::new(line, "unexpected trailing template content"));
    }
    if !nodes.is_empty() {
        parser.defines.entry(String::new()).or_insert(nodes);
    }
    Ok(ParsedTemplate {
        defines: parser.defines,
    })
}

fn parse_template(input: &str) -> Result<HashMap<String, Vec<SpannedNode>>, String> {
    parse_template_with_limit(input, MAX_PARSE_DEPTH)
        .map(|p| p.defines)
        .map_err(|e| e.msg)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flow {
    Normal,
    Break,
    Continue,
}

/// Shared per-render route label resolver matching Go
/// template/template.go:routeLabelResolver (cycle detection + memoization).
struct RouteLabelResolver {
    data: Value,
    raw: BTreeMap<String, String>,
    rendered: bool,
    memo: HashMap<String, String>,
    in_progress: HashSet<String>,
    stack: Vec<String>,
}

impl RouteLabelResolver {
    fn from_data(data: &Data) -> Self {
        Self {
            data: Value::Data(Box::new(data.clone())),
            raw: data.route_labels.0.clone(),
            rendered: data.route_labels_rendered,
            memo: HashMap::new(),
            in_progress: HashSet::new(),
            stack: Vec::new(),
        }
    }
}

struct RenderContext<'a> {
    template: &'a Template,
    overrides: &'a HashMap<String, Vec<SpannedNode>>,
    /// Scoped variable binding stack matching Go text/template/exec.go:state.vars.
    /// Declarations push a slot; assignments mutate the nearest existing slot in place.
    vars: Vec<(String, Value)>,
    root: Value,
    dot: Value,
    html: bool,
    html_ctx: HtmlContext,
    depth: usize,
    max_depth: usize,
    route_resolver: &'a mut RouteLabelResolver,
}

impl<'a> RenderContext<'a> {
    fn new(
        template: &'a Template,
        overrides: &'a HashMap<String, Vec<SpannedNode>>,
        root: Value,
        html: bool,
        depth: usize,
        max_depth: usize,
        route_resolver: &'a mut RouteLabelResolver,
    ) -> Self {
        Self {
            template,
            overrides,
            vars: vec![("$".to_string(), root.clone())],
            root: root.clone(),
            dot: root,
            html,
            html_ctx: HtmlContext::default(),
            depth,
            max_depth,
            route_resolver,
        }
    }

    fn mark(&self) -> usize {
        self.vars.len()
    }

    fn pop(&mut self, mark: usize) {
        self.vars.truncate(mark);
    }

    fn push_var(&mut self, name: String, value: Value) {
        self.vars.push((name, value));
    }

    fn set_var(&mut self, name: &str, value: Value) -> Result<(), String> {
        for (k, v) in self.vars.iter_mut().rev() {
            if k == name {
                *v = value;
                return Ok(());
            }
        }
        Err(format!("undefined variable \"${name}\""))
    }

    fn bind_var(&mut self, var: &VarBind, value: Value) -> Result<(), String> {
        if var.is_declare {
            self.push_var(var.name.clone(), value);
            Ok(())
        } else {
            self.set_var(&var.name, value)
        }
    }

    fn get_var(&self, name: &str) -> Option<Value> {
        if name == "$" {
            return Some(self.root.clone());
        }
        self.vars
            .iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    }

    fn eval(&mut self, expr: &Expr) -> Result<Value, String> {
        self.eval_at(expr, self.depth)
    }

    fn eval_at(&mut self, expr: &Expr, depth: usize) -> Result<Value, String> {
        if depth > self.max_depth {
            return Err("template nesting depth exceeded".into());
        }
        match expr {
            Expr::Nil => Ok(Value::Nil),
            Expr::Bool(v) => Ok(Value::Bool(*v)),
            Expr::Int(v) => Ok(Value::Int(*v)),
            Expr::Float(v) => Ok(Value::Float(*v)),
            Expr::String(v) => Ok(Value::String(v.clone())),
            Expr::Name(name, _) => self.call_function(name, &[], depth + 1),
            Expr::Dot(segments) => self.eval_path(&self.dot.clone(), segments),
            Expr::Var(segments, _) => {
                let Some((first, rest)) = segments.split_first() else {
                    return Ok(Value::Nil);
                };
                let value = self
                    .get_var(first)
                    .ok_or_else(|| format!("undefined variable \"${first}\""))?;
                self.eval_path(&value, rest)
            }
            Expr::Field(base, fields) => {
                let value = self.eval_at(base, depth + 1)?;
                self.eval_path(&value, fields)
            }
            Expr::Method(base, method, args) => {
                let base = self.eval_at(base, depth + 1)?;
                let args = self.eval_args(args, depth + 1)?;
                base.call(method, &args)
            }
            Expr::Call(name, args, _) => {
                if name == "and" {
                    let mut last = Value::Bool(true);
                    for arg in args {
                        last = self.eval_at(arg, depth + 1)?;
                        if !last.truthy() {
                            return Ok(last);
                        }
                    }
                    return Ok(last);
                }
                if name == "or" {
                    let mut last = Value::Bool(false);
                    for arg in args {
                        last = self.eval_at(arg, depth + 1)?;
                        if last.truthy() {
                            return Ok(last);
                        }
                    }
                    return Ok(last);
                }
                let args = self.eval_args(args, depth + 1)?;
                self.call_function(name, &args, depth + 1)
            }
            Expr::Pipeline(stages) => {
                let Some((first, rest)) = stages.split_first() else {
                    return Ok(Value::Nil);
                };
                let mut acc = self.eval_at(first, depth + 1)?;
                for stage in rest {
                    acc = self.eval_pipeline_stage(stage, acc, depth + 1)?;
                }
                Ok(acc)
            }
        }
    }

    fn eval_pipeline_stage(
        &mut self,
        stage: &Expr,
        piped: Value,
        depth: usize,
    ) -> Result<Value, String> {
        if depth > self.max_depth {
            return Err("template nesting depth exceeded".into());
        }
        match stage {
            Expr::Name(name, _) => self.call_function(name, &[piped], depth + 1),
            Expr::Call(name, args, _) => {
                if name == "and" {
                    for arg in args {
                        let v = self.eval_at(arg, depth + 1)?;
                        if !v.truthy() {
                            return Ok(v);
                        }
                    }
                    return Ok(piped);
                }
                if name == "or" {
                    for arg in args {
                        let v = self.eval_at(arg, depth + 1)?;
                        if v.truthy() {
                            return Ok(v);
                        }
                    }
                    return Ok(piped);
                }
                let mut vals = self.eval_args(args, depth + 1)?;
                vals.push(piped);
                self.call_function(name, &vals, depth + 1)
            }
            Expr::Dot(segments) if !segments.is_empty() => {
                let (method, prefix) = segments.split_last().unwrap();
                let base = self.eval_path(&self.dot.clone(), prefix)?;
                base.call(method, &[piped])
            }
            Expr::Var(segments, _) if segments.len() >= 2 => {
                let (method, prefix) = segments.split_last().unwrap();
                let (first, rest) = prefix.split_first().unwrap();
                let root_v = self
                    .get_var(first)
                    .ok_or_else(|| format!("undefined variable \"${first}\""))?;
                let base = self.eval_path(&root_v, rest)?;
                base.call(method, &[piped])
            }
            Expr::Method(base, method, args) => {
                let base = self.eval_at(base, depth + 1)?;
                let mut vals = self.eval_args(args, depth + 1)?;
                vals.push(piped);
                base.call(method, &vals)
            }
            other => Err(format!("invalid pipeline target {other:?}")),
        }
    }

    fn eval_args(&mut self, args: &[Expr], depth: usize) -> Result<Vec<Value>, String> {
        let mut out = Vec::with_capacity(args.len());
        for arg in args {
            out.push(self.eval_at(arg, depth)?);
        }
        Ok(out)
    }

    fn eval_path(&self, root: &Value, segments: &[String]) -> Result<Value, String> {
        let mut value = root.clone();
        for segment in segments {
            if value.has_method(segment) {
                value = value.call(segment, &[])?;
                continue;
            }
            value = match value.field(segment) {
                Some(next) => next,
                // Go map[string]string lookups of a missing key yield "".
                None if matches!(value, Value::KV(_)) => Value::String(String::new()),
                None => {
                    return Err(format!(
                        "can't evaluate field {segment} in type {}",
                        value.type_name()
                    ));
                }
            };
        }
        Ok(value)
    }

    fn call_function(&mut self, name: &str, args: &[Value], depth: usize) -> Result<Value, String> {
        let arg = |i: usize| args.get(i).cloned().unwrap_or(Value::Nil);
        let s = |i: usize| arg(i).render(false);
        match name {
            "toUpper" => Ok(Value::String(s(0).to_uppercase())),
            "toLower" => Ok(Value::String(s(0).to_lowercase())),
            "title" => Ok(Value::String(title_case(&s(0)))),
            "trimSpace" => Ok(value_from_bytes(
                trim_space_bytes(&arg(0).render_bytes(false)),
                false,
            )),
            "join" => Ok(value_from_bytes(
                join_byte_slices(&value_to_byte_strings(&arg(1)), &arg(0).render_bytes(false)),
                false,
            )),
            "match" => {
                let re = Regex::new(&s(0)).map_err(|e| e.to_string())?;
                Ok(Value::Bool(re.is_match(&s(1))))
            }
            "safeHtml" | "safeUrl" => Ok(value_from_bytes(arg(0).render_bytes(false), true)),
            "urlUnescape" => {
                let decoded = url::form_urlencoded::parse(s(0).as_bytes())
                    .map(|(k, v)| {
                        if v.is_empty() {
                            k.into_owned()
                        } else {
                            format!("{k}={v}")
                        }
                    })
                    .collect::<Vec<_>>()
                    .join("&");
                Ok(Value::String(decoded))
            }
            "reReplaceAll" => {
                let re = Regex::new(&s(0)).map_err(|e| e.to_string())?;
                Ok(Value::String(
                    re.replace_all(&s(2), s(1).as_str()).into_owned(),
                ))
            }
            "stringSlice" => Ok(Value::Strings(GoSlice::from_vec(
                args.iter().map(|v| v.render_bytes(false)).collect(),
            ))),
            "urlquery" => {
                let first = arg(0);
                let encoded: String = if let Some(raw) = first.string_bytes() {
                    url::form_urlencoded::byte_serialize(raw).collect()
                } else {
                    url::form_urlencoded::byte_serialize(first.render(false).as_bytes()).collect()
                };
                Ok(Value::String(encoded))
            }
            "html" => Ok(Value::String(escape_html(&s(0)))),
            "js" => Ok(Value::String(escape_js(&s(0)))),
            "eq" => {
                let first = arg(0);
                Ok(Value::Bool(
                    args.iter().skip(1).any(|other| values_equal(&first, other)),
                ))
            }
            "ne" => Ok(Value::Bool(!values_equal(&arg(0), &arg(1)))),
            "lt" => Ok(Value::Bool(compare_values(&arg(0), &arg(1)).is_lt())),
            "le" => Ok(Value::Bool(compare_values(&arg(0), &arg(1)).is_le())),
            "gt" => Ok(Value::Bool(compare_values(&arg(0), &arg(1)).is_gt())),
            "ge" => Ok(Value::Bool(compare_values(&arg(0), &arg(1)).is_ge())),
            "not" => Ok(Value::Bool(!arg(0).truthy())),
            "len" => Ok(Value::Int(match arg(0) {
                Value::String(v) | Value::SafeHtml(v) => v.len() as i64,
                Value::RawString { bytes, .. } => bytes.len() as i64,
                Value::KV(v) => v.len() as i64,
                Value::Pair(_) | Value::Alert(_) => 1,
                Value::Pairs(v) => v.len() as i64,
                Value::Strings(v) => v.len() as i64,
                Value::Alerts(v) => v.len() as i64,
                Value::List(v) => v.len() as i64,
                Value::Map(v) => v.len() as i64,
                _ => 0,
            })),
            "slice" => {
                // Go text/template/funcs.go:252-293: preserve raw string bytes without UTF-8
                // normalization, forbid 3-index string slices, validate against cap, and preserve
                // backing range & capacity across 2-index and 3-index subslices.
                if args.is_empty() {
                    return Err("wrong number of args for slice: want at least 1 got 0".into());
                }
                let target = arg(0);
                let is_string = matches!(
                    &target,
                    Value::String(_) | Value::SafeHtml(_) | Value::RawString { .. }
                );
                let (len, cap) = match &target {
                    Value::String(v) | Value::SafeHtml(v) => (v.len(), v.len()),
                    Value::RawString { bytes, .. } => (bytes.len(), bytes.len()),
                    Value::Strings(v) => (v.len(), v.cap()),
                    Value::Alerts(v) => (v.len(), v.cap()),
                    Value::Pairs(v) => (v.len(), v.cap()),
                    Value::List(v) => (v.len(), v.cap()),
                    _ => return Err(format!("can't slice item of type {}", target.type_name())),
                };
                let idx_args = &args[1..];
                if idx_args.len() > 3 {
                    return Err(format!("too many slice indexes: {}", idx_args.len()));
                }
                if is_string && idx_args.len() == 3 {
                    return Err("cannot 3-index slice a string".into());
                }
                let parse_idx = |v: &Value| -> Result<usize, String> {
                    match v {
                        Value::Int(n) if *n >= 0 => {
                            let u = *n as usize;
                            if u > cap {
                                return Err(format!("slice index out of range: {u}"));
                            }
                            Ok(u)
                        }
                        Value::Int(n) => Err(format!("invalid slice index: {n}")),
                        _ => Err("cannot index slice/array with non-integer".into()),
                    }
                };
                let low = if let Some(v) = idx_args.first() {
                    parse_idx(v)?
                } else {
                    0
                };
                let high = if let Some(v) = idx_args.get(1) {
                    parse_idx(v)?
                } else {
                    len
                };
                if low > high {
                    return Err(format!("invalid slice index: {low} > {high}"));
                }
                let third_max = if let Some(v) = idx_args.get(2) {
                    let max = parse_idx(v)?;
                    if high > max {
                        return Err(format!("invalid slice index: {high} > {max}"));
                    }
                    Some(max)
                } else {
                    None
                };
                let slice_bytes = |raw: &[u8], safe_html: bool| -> Value {
                    let sliced = raw[low..high].to_vec();
                    match String::from_utf8(sliced) {
                        Ok(s) if safe_html => Value::SafeHtml(s),
                        Ok(s) => Value::String(s),
                        Err(e) => Value::RawString {
                            bytes: e.into_bytes(),
                            safe_html,
                        },
                    }
                };
                match target {
                    Value::String(v) => Ok(slice_bytes(v.as_bytes(), false)),
                    Value::SafeHtml(v) => Ok(slice_bytes(v.as_bytes(), true)),
                    Value::RawString { bytes, safe_html } => Ok(slice_bytes(&bytes, safe_html)),
                    Value::Strings(v) => Ok(Value::Strings(match third_max {
                        Some(max) => v.slice3(low, high, max),
                        None => v.slice2(low, high),
                    })),
                    Value::Alerts(v) => Ok(Value::Alerts(match third_max {
                        Some(max) => v.slice3(low, high, max),
                        None => v.slice2(low, high),
                    })),
                    Value::Pairs(v) => Ok(Value::Pairs(match third_max {
                        Some(max) => v.slice3(low, high, max),
                        None => v.slice2(low, high),
                    })),
                    Value::List(v) => Ok(Value::List(match third_max {
                        Some(max) => v.slice3(low, high, max),
                        None => v.slice2(low, high),
                    })),
                    _ => Err(format!("can't slice item of type {}", target.type_name())),
                }
            }
            "call" => Err("can't call non-function".into()),
            "index" => {
                let mut value = arg(0);
                for index in args.iter().skip(1) {
                    value = match (&value, index) {
                        (Value::KV(kv), Value::String(key)) => kv
                            .get(key)
                            .cloned()
                            .map(Value::String)
                            .unwrap_or(Value::Nil),
                        (Value::Alerts(alerts), Value::Int(i))
                            if *i >= 0 && (*i as usize) < alerts.len() =>
                        {
                            Value::Alert(alerts.as_slice()[*i as usize].clone())
                        }
                        (Value::List(items), Value::Int(i))
                            if *i >= 0 && (*i as usize) < items.len() =>
                        {
                            items.as_slice()[*i as usize].clone()
                        }
                        (Value::Map(m), Value::String(key)) => {
                            m.get(key).cloned().unwrap_or(Value::Nil)
                        }
                        (Value::Alert(alert), Value::String(key)) => alert
                            .labels
                            .get(key)
                            .cloned()
                            .map(Value::String)
                            .unwrap_or(Value::Nil),
                        (Value::Pairs(pairs), Value::Int(i))
                            if *i >= 0 && (*i as usize) < pairs.len() =>
                        {
                            Value::Pair(pairs.as_slice()[*i as usize].clone())
                        }
                        (Value::Pair(pair), Value::String(field)) => match field.as_str() {
                            "Name" => Value::String(pair.name.clone()),
                            "Value" => Value::String(pair.value.clone()),
                            _ => Value::Nil,
                        },
                        (Value::Strings(values), Value::Int(i))
                            if *i >= 0 && (*i as usize) < values.len() =>
                        {
                            value_from_bytes(values.as_slice()[*i as usize].clone(), false)
                        }
                        (
                            Value::Alerts(_) | Value::Pairs(_) | Value::Strings(_) | Value::List(_),
                            Value::Int(i),
                        ) => {
                            return Err(format!("error calling index: index out of range: {i}"));
                        }
                        (
                            Value::String(_) | Value::SafeHtml(_) | Value::RawString { .. },
                            Value::Int(i),
                        ) if *i >= 0 => value
                            .string_bytes()
                            .and_then(|b| b.get(*i as usize))
                            .map(|b| Value::Int(i64::from(*b)))
                            .unwrap_or(Value::Nil),
                        _ => Value::Nil,
                    };
                }
                Ok(value)
            }
            "printf" => {
                let Some(format) = args.first() else {
                    return Err("wrong number of args for printf: want at least 1 got 0".into());
                };
                let Some(raw) = format.string_bytes() else {
                    return Err(format!(
                        "wrong type for value; expected string; got {}",
                        format.type_name()
                    ));
                };
                let format = String::from_utf8_lossy(raw);
                Ok(value_from_bytes(printf_bytes(&format, &args[1..])?, false))
            }
            "print" => {
                // Go fmt.Sprint: a space only between operands when neither is a string.
                let mut out: Vec<u8> = Vec::new();
                for (i, v) in args.iter().enumerate() {
                    if i > 0 && v.string_bytes().is_none() && args[i - 1].string_bytes().is_none() {
                        out.push(b' ');
                    }
                    out.extend(v.render_bytes(false));
                }
                Ok(value_from_bytes(out, false))
            }
            "println" => {
                let parts: Vec<Vec<u8>> = args.iter().map(|v| v.render_bytes(false)).collect();
                let mut out = join_byte_slices(&parts, b" ");
                out.push(b'\n');
                Ok(value_from_bytes(out, false))
            }
            "tenantID" => Ok(Value::String(self.template.user.clone())),
            "grafanaExploreURL" => Ok(Value::String(grafana_explore_url(
                &s(0),
                &s(1),
                &s(2),
                &s(3),
                &s(4),
            ))),
            "queryFromGeneratorURL" => query_from_generator_url(&s(0)).map(Value::String),
            "date" => match arg(1) {
                Value::Time(t) => Ok(Value::String(format_go_layout(&t, &s(0)))),
                other => Err(wrong_time_arg(&other)),
            },
            "toDate" => Ok(Value::Time(
                parse_go_layout(&s(0), &s(1))
                    .unwrap_or_else(|_| TemplateTime::from_utc(go_zero_time())),
            )),
            "mustToDate" => parse_go_layout(&s(0), &s(1)).map(Value::Time),
            "tz" => {
                let time = match arg(1) {
                    Value::Time(t) => t.utc(),
                    other => return Err(wrong_time_arg(&other)),
                };
                let tz_name = s(0);
                let location = crate::timeinterval::Location::load(&tz_name)?;
                let (converted, abbr) = location.convert_with_name(time);
                Ok(Value::Time(TemplateTime {
                    dt: converted,
                    tz_name: Some(abbr),
                }))
            }
            "now" => Ok(Value::Time(TemplateTime::from_utc(Utc::now()))),
            "since" => {
                let time = match arg(0) {
                    Value::Time(t) => Some(t.utc()),
                    other => parse_time_value(&other.render(false)).map(|t| t.utc()),
                };
                Ok(Value::Int(
                    time.map(|t| (Utc::now() - t).num_seconds()).unwrap_or(0),
                ))
            }
            "humanizeDuration" => {
                let seconds = match arg(0) {
                    Value::Int(v) => v as f64,
                    Value::Float(v) => v,
                    Value::String(v) => v
                        .parse::<f64>()
                        .map_err(|e| format!("strconv.ParseFloat: parsing {v:?}: {e}"))?,
                    other => return Err(format!("can't convert {} to float", other.type_name())),
                };
                Ok(Value::String(humanize_duration(seconds)))
            }
            "toJson" => Ok(Value::String(
                serde_json::to_string(
                    &args
                        .first()
                        .map(value_to_json)
                        .unwrap_or(serde_json::Value::Null),
                )
                .map_err(|e| e.to_string())?,
            )),
            "base64encode" => {
                use base64::Engine;
                let first = arg(0);
                let encoded = if let Some(raw) = first.string_bytes() {
                    base64::engine::general_purpose::URL_SAFE.encode(raw)
                } else {
                    base64::engine::general_purpose::URL_SAFE.encode(first.render(false))
                };
                Ok(Value::String(encoded))
            }
            "base64decode" => {
                use base64::Engine;
                let bytes = base64::engine::general_purpose::URL_SAFE
                    .decode(s(0))
                    .map_err(|e| e.to_string())?;
                match String::from_utf8(bytes) {
                    Ok(s) => Ok(Value::String(s)),
                    Err(e) => Ok(Value::RawString {
                        bytes: e.into_bytes(),
                        safe_html: false,
                    }),
                }
            }
            "list" => Ok(Value::List(GoSlice::from_vec(args.to_vec()))),
            "append" => {
                let base = match arg(0) {
                    Value::List(v) => v,
                    Value::Strings(v) => GoSlice::from_vec(
                        v.as_slice()
                            .iter()
                            .map(|b| value_from_bytes(b.clone(), false))
                            .collect(),
                    ),
                    Value::String(v) | Value::SafeHtml(v) => {
                        GoSlice::from_vec(vec![Value::String(v)])
                    }
                    Value::RawString { bytes, safe_html } => {
                        GoSlice::from_vec(vec![value_from_bytes(bytes, safe_html)])
                    }
                    _ => GoSlice::from_vec(Vec::new()),
                };
                Ok(Value::List(go_append(&base, &args[args.len().min(1)..])?))
            }
            "dict" => {
                if !args.len().is_multiple_of(2) {
                    return Err("dict requires an even number of arguments".into());
                }
                let mut map = BTreeMap::new();
                for pair in args.chunks(2) {
                    if pair[0].string_bytes().is_none() {
                        return Err("dict keys must be strings".into());
                    }
                    map.insert(pair[0].render(false), pair[1].clone());
                }
                Ok(Value::Map(map))
            }
            "routeLabels" => self.resolve_route_label(&s(0), depth).map(Value::String),
            other => Err(format!("function {other:?} not defined")),
        }
    }

    /// Resolve a route label using the shared per-render resolver (cycle
    /// detection, memoization, top-level notification Data root, and active
    /// expression + block depth budget).
    fn resolve_route_label(&mut self, name: &str, depth: usize) -> Result<String, String> {
        let Some(raw) = self.route_resolver.raw.get(name).cloned() else {
            return Ok(String::new());
        };
        if self.route_resolver.rendered {
            return Ok(raw);
        }
        if let Some(cached) = self.route_resolver.memo.get(name) {
            return Ok(cached.clone());
        }
        if self.route_resolver.in_progress.contains(name) {
            let mut chain = self.route_resolver.stack.clone();
            chain.push(name.to_string());
            return Err(format!(
                "route label cycle detected: {}",
                chain.join(" -> ")
            ));
        }
        if depth >= self.max_depth {
            return Err("template nesting depth exceeded".into());
        }
        self.route_resolver.in_progress.insert(name.to_string());
        self.route_resolver.stack.push(name.to_string());
        let top_data = self.route_resolver.data.clone();
        let res = self.template.execute_inline_with_resolver(
            &raw,
            top_data,
            self.html,
            depth + 1,
            self.max_depth,
            self.route_resolver,
        );
        self.route_resolver.stack.pop();
        self.route_resolver.in_progress.remove(name);
        let value = res.map_err(|e| e.to_string())?;
        self.route_resolver
            .memo
            .insert(name.to_string(), value.clone());
        Ok(value)
    }

    fn render_nodes(&mut self, nodes: &[SpannedNode]) -> Result<String, String> {
        let mut out = Vec::new();
        let _ = self.render_nodes_flow(nodes, &mut out)?;
        Ok(String::from_utf8(out)
            .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned()))
    }

    fn render_nodes_flow(
        &mut self,
        nodes: &[SpannedNode],
        out: &mut Vec<u8>,
    ) -> Result<Flow, String> {
        if self.depth > self.max_depth {
            return Err("template nesting depth exceeded".into());
        }
        for spanned in nodes {
            match &spanned.node {
                Node::Text(text) => {
                    if self.html {
                        self.html_ctx.feed_into(text, out);
                    } else {
                        out.extend_from_slice(text.as_bytes());
                    }
                }
                Node::Output(expr) => {
                    let value = self.eval(expr)?;
                    let rendered = if self.html {
                        self.html_ctx.escape(&value)?
                    } else {
                        value.render_bytes(false)
                    };
                    out.extend_from_slice(&rendered);
                }
                Node::If(branches, else_body) => {
                    if self.depth >= self.max_depth {
                        return Err("template nesting depth exceeded".into());
                    }
                    let mark = self.mark();
                    self.depth += 1;
                    let res: Result<Flow, String> = (|| {
                        let mut matched = false;
                        for branch in branches {
                            let val = self.eval(&branch.cond)?;
                            if let Some(v) = &branch.var {
                                self.bind_var(v, val.clone())?;
                            }
                            if val.truthy() {
                                let flow = self.render_nodes_flow(&branch.body, out)?;
                                matched = true;
                                if flow != Flow::Normal {
                                    return Ok(flow);
                                }
                                break;
                            }
                        }
                        if !matched {
                            if let Some(body) = else_body {
                                let flow = self.render_nodes_flow(body, out)?;
                                if flow != Flow::Normal {
                                    return Ok(flow);
                                }
                            }
                        }
                        Ok(Flow::Normal)
                    })();
                    self.depth -= 1;
                    self.pop(mark);
                    let flow = res?;
                    if flow != Flow::Normal {
                        return Ok(flow);
                    }
                }
                Node::Range {
                    expr,
                    index_var,
                    value_var,
                    body,
                    else_body,
                } => {
                    if self.depth >= self.max_depth {
                        return Err("template nesting depth exceeded".into());
                    }
                    let mark = self.mark();
                    self.depth += 1;
                    let res: Result<Flow, String> = (|| {
                        let collection = self.eval(expr)?;
                        // F19: Go text/template/exec.go:359-385 binds range pipeline variables
                        // BEFORE testing for emptiness so else branch sees initialized slots.
                        let idx_slot = if let Some(var) = index_var {
                            self.bind_var(var, collection.clone())?;
                            if var.is_declare {
                                Some(self.vars.len() - 1)
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        let val_slot = if let Some(var) = value_var {
                            self.bind_var(var, collection.clone())?;
                            if var.is_declare {
                                Some(self.vars.len() - 1)
                            } else {
                                None
                            }
                        } else {
                            None
                        };
                        let items = value_to_iterable(collection);
                        if items.is_empty() {
                            if let Some(else_nodes) = else_body {
                                let flow = self.render_nodes_flow(else_nodes, out)?;
                                if flow != Flow::Normal {
                                    return Ok(flow);
                                }
                            }
                            return Ok(Flow::Normal);
                        }
                        let saved_dot = self.dot.clone();
                        for (key, item) in items {
                            let iter_mark = self.mark();
                            if let Some(var) = index_var {
                                if let Some(slot) = idx_slot {
                                    self.vars[slot].1 = key;
                                } else {
                                    self.set_var(&var.name, key)?;
                                }
                            }
                            if let Some(var) = value_var {
                                if let Some(slot) = val_slot {
                                    self.vars[slot].1 = item.clone();
                                } else {
                                    self.set_var(&var.name, item.clone())?;
                                }
                            }
                            self.dot = item;
                            let iter_res = self.render_nodes_flow(body, out);
                            self.pop(iter_mark);
                            match iter_res? {
                                Flow::Normal | Flow::Continue => {}
                                Flow::Break => break,
                            }
                        }
                        self.dot = saved_dot;
                        Ok(Flow::Normal)
                    })();
                    self.depth -= 1;
                    self.pop(mark);
                    let flow = res?;
                    if flow != Flow::Normal {
                        return Ok(flow);
                    }
                }
                Node::With {
                    expr,
                    var,
                    body,
                    else_body,
                } => {
                    if self.depth >= self.max_depth {
                        return Err("template nesting depth exceeded".into());
                    }
                    let mark = self.mark();
                    self.depth += 1;
                    let res = (|| {
                        let value = self.eval(expr)?;
                        if let Some(v) = var {
                            self.bind_var(v, value.clone())?;
                        }
                        if !value.truthy() {
                            if let Some(else_nodes) = else_body {
                                let flow = self.render_nodes_flow(else_nodes, out)?;
                                if flow != Flow::Normal {
                                    return Ok(flow);
                                }
                            }
                            return Ok(Flow::Normal);
                        }
                        let saved_dot = std::mem::replace(&mut self.dot, value);
                        let body_res = self.render_nodes_flow(body, out);
                        self.dot = saved_dot;
                        body_res
                    })();
                    self.depth -= 1;
                    self.pop(mark);
                    let flow = res?;
                    if flow != Flow::Normal {
                        return Ok(flow);
                    }
                }
                Node::Set { var, expr } => {
                    let val = self.eval(expr)?;
                    self.bind_var(var, val)?;
                }
                Node::Template { name, var, expr } => {
                    if self.depth >= self.max_depth {
                        return Err("template nesting depth exceeded".into());
                    }
                    let dot = self.eval(expr)?;
                    if let Some(v) = var {
                        self.bind_var(v, dot.clone())?;
                    }
                    let body = self
                        .overrides
                        .get(name)
                        .or_else(|| self.template.templates.get(name))
                        .ok_or_else(|| format!("template {name:?} is not defined"))?;
                    // In Go, an invoked template binds root "$" to its pipeline argument
                    // and starts with a fresh variable scope while sharing depth & route_resolver.
                    let mut child = RenderContext::new(
                        self.template,
                        self.overrides,
                        dot,
                        self.html,
                        self.depth + 1,
                        self.max_depth,
                        self.route_resolver,
                    );
                    child.html_ctx = self.html_ctx.clone();
                    let flow = child.render_nodes_flow(body, out);
                    self.html_ctx = child.html_ctx;
                    let _ = flow?;
                }
                Node::Break => return Ok(Flow::Break),
                Node::Continue => return Ok(Flow::Continue),
            }
        }
        Ok(Flow::Normal)
    }
}

/// F19/F57: Preserve typed (key, value) tuples for range iteration.
/// Ranging over KV (label map) yields sorted (label_name: String, label_value: String),
/// matching Go text/template map iteration.
fn value_to_iterable(value: Value) -> Vec<(Value, Value)> {
    match value {
        Value::Alerts(alerts) => alerts
            .as_slice()
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, a)| (Value::Int(i as i64), Value::Alert(a)))
            .collect(),
        Value::Pairs(pairs) => pairs
            .as_slice()
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, p)| (Value::Int(i as i64), Value::Pair(p)))
            .collect(),
        Value::Strings(values) => values
            .as_slice()
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, b)| (Value::Int(i as i64), value_from_bytes(b, false)))
            .collect(),
        Value::KV(kv) => {
            kv.0.into_iter()
                .map(|(k, v)| (Value::String(k), Value::String(v)))
                .collect()
        }
        Value::List(items) => items
            .as_slice()
            .iter()
            .cloned()
            .enumerate()
            .map(|(i, v)| (Value::Int(i as i64), v))
            .collect(),
        Value::Map(m) => m.into_iter().map(|(k, v)| (Value::String(k), v)).collect(),
        _ => Vec::new(),
    }
}

/// Exact Alertmanager template function registry:
/// Go text/template builtins + Alertmanager DefaultFuncs (template/template.go:283-387)
/// + Mimir WithCustomFunctions (pkg/alertmanager/alertmanager_template.go:80-84).
fn is_known_function(name: &str) -> bool {
    is_builtin_function(name)
        || (!BUILTIN_FUNCS_ONLY.with(std::cell::Cell::get) && is_alertmanager_function(name))
}

thread_local! {
    /// Set while validating a field that Go parses on a bare `html/template.New("")`
    /// (no `FuncMap`), where only the text/template builtins are defined.
    static BUILTIN_FUNCS_ONLY: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

fn is_builtin_function(name: &str) -> bool {
    matches!(
        name,
        "and"
            | "call"
            | "html"
            | "index"
            | "slice"
            | "js"
            | "len"
            | "not"
            | "or"
            | "print"
            | "printf"
            | "println"
            | "urlquery"
            | "eq"
            | "ne"
            | "lt"
            | "le"
            | "gt"
            | "ge"
    )
}

fn is_alertmanager_function(name: &str) -> bool {
    matches!(
        name,
        // Alertmanager DefaultFuncs
        "toUpper"
            | "toLower"
            | "title"
            | "trimSpace"
            | "join"
            | "match"
            | "safeHtml"
            | "safeUrl"
            | "urlUnescape"
            | "reReplaceAll"
            | "stringSlice"
            | "routeLabels"
            | "date"
            | "tz"
            | "now"
            | "since"
            | "humanizeDuration"
            | "toDate"
            | "mustToDate"
            | "toJson"
            | "base64encode"
            | "base64decode"
            | "list"
            | "append"
            | "dict"
            // Mimir WithCustomFunctions
            | "tenantID"
            | "grafanaExploreURL"
            | "queryFromGeneratorURL"
    )
}

fn validate_expr_with_limit(
    expr: &Expr,
    vars: &[String],
    line: usize,
    depth: usize,
    max_depth: usize,
) -> Result<(), ParseErr> {
    if depth > max_depth {
        return Err(ParseErr::new(line, "template nesting depth exceeded"));
    }
    match expr {
        Expr::Nil
        | Expr::Bool(_)
        | Expr::Int(_)
        | Expr::Float(_)
        | Expr::String(_)
        | Expr::Dot(_) => Ok(()),
        Expr::Var(segments, vline) => {
            if let Some(first) = segments.first() {
                if !vars.iter().any(|v| v == first) {
                    return Err(ParseErr::new(
                        *vline,
                        format!("undefined variable \"${first}\""),
                    ));
                }
            }
            Ok(())
        }
        Expr::Name(name, nline) => {
            if is_known_function(name) {
                Ok(())
            } else {
                Err(ParseErr::new(
                    *nline,
                    format!("function {name:?} not defined"),
                ))
            }
        }
        Expr::Field(base, _) => validate_expr_with_limit(base, vars, line, depth + 1, max_depth),
        Expr::Method(base, _, args) => {
            validate_expr_with_limit(base, vars, line, depth + 1, max_depth)?;
            for arg in args {
                validate_expr_with_limit(arg, vars, line, depth + 1, max_depth)?;
            }
            Ok(())
        }
        Expr::Call(name, args, cline) => {
            if !is_known_function(name) {
                return Err(ParseErr::new(
                    *cline,
                    format!("function {name:?} not defined"),
                ));
            }
            for arg in args {
                validate_expr_with_limit(arg, vars, line, depth + 1, max_depth)?;
            }
            Ok(())
        }
        Expr::Pipeline(stages) => {
            for stage in stages {
                validate_expr_with_limit(stage, vars, line, depth + 1, max_depth)?;
            }
            Ok(())
        }
    }
}

fn validate_nodes_with_limit(
    nodes: &[SpannedNode],
    vars: &mut Vec<String>,
    depth: usize,
    max_depth: usize,
) -> Result<(), ParseErr> {
    if depth > max_depth {
        let line = nodes.first().map(|n| n.line).unwrap_or(1);
        return Err(ParseErr::new(line, "template nesting depth exceeded"));
    }
    for spanned in nodes {
        let line = spanned.line;
        match &spanned.node {
            Node::Text(_) | Node::Break | Node::Continue => {}
            Node::Output(expr) => {
                validate_expr_with_limit(expr, vars, line, depth + 1, max_depth)?;
            }
            Node::Template { var, expr, .. } => {
                if let Some(v) = var {
                    vars.push(v.name.clone());
                }
                validate_expr_with_limit(expr, vars, line, depth + 1, max_depth)?;
            }
            Node::Set { var, expr } => {
                vars.push(var.name.clone());
                validate_expr_with_limit(expr, vars, var.line, depth + 1, max_depth)?;
            }
            Node::If(branches, else_body) => {
                let mark = vars.len();
                let res = (|| {
                    for branch in branches {
                        if let Some(v) = &branch.var {
                            vars.push(v.name.clone());
                        }
                        validate_expr_with_limit(
                            &branch.cond,
                            vars,
                            branch.line,
                            depth + 1,
                            max_depth,
                        )?;
                        validate_nodes_with_limit(&branch.body, vars, depth + 1, max_depth)?;
                    }
                    if let Some(body) = else_body {
                        validate_nodes_with_limit(body, vars, depth + 1, max_depth)?;
                    }
                    Ok(())
                })();
                vars.truncate(mark);
                res?;
            }
            Node::Range {
                expr,
                index_var,
                value_var,
                body,
                else_body,
            } => {
                let mark = vars.len();
                let res = (|| {
                    if let Some(v) = index_var {
                        vars.push(v.name.clone());
                    }
                    if let Some(v) = value_var {
                        vars.push(v.name.clone());
                    }
                    validate_expr_with_limit(expr, vars, line, depth + 1, max_depth)?;
                    validate_nodes_with_limit(body, vars, depth + 1, max_depth)?;
                    if let Some(else_nodes) = else_body {
                        validate_nodes_with_limit(else_nodes, vars, depth + 1, max_depth)?;
                    }
                    Ok(())
                })();
                vars.truncate(mark);
                res?;
            }
            Node::With {
                expr,
                var,
                body,
                else_body,
            } => {
                let mark = vars.len();
                let res = (|| {
                    if let Some(v) = var {
                        vars.push(v.name.clone());
                    }
                    validate_expr_with_limit(expr, vars, line, depth + 1, max_depth)?;
                    validate_nodes_with_limit(body, vars, depth + 1, max_depth)?;
                    if let Some(else_nodes) = else_body {
                        validate_nodes_with_limit(else_nodes, vars, depth + 1, max_depth)?;
                    }
                    Ok(())
                })();
                vars.truncate(mark);
                res?;
            }
        }
    }
    Ok(())
}

/// `validate_template_source` against the builtin-only function set of a template parsed
/// with `template.New("").Parse` and no `FuncMap` (e.g. `ContainsTemplating`).
pub fn validate_builtin_template_source(filename: &str, source: &str) -> Result<(), String> {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            BUILTIN_FUNCS_ONLY.with(|c| c.set(self.0));
        }
    }
    let _restore = Restore(BUILTIN_FUNCS_ONLY.with(|c| c.replace(true)));
    validate_template_source(filename, source)
}

/// Strictly parse and validate a Go text/template source file in token order,
/// returning Go-compatible template: <filename>:<line>: <err> diagnostics.
pub fn validate_template_source(filename: &str, source: &str) -> Result<(), String> {
    let parsed = parse_template_with_limit(source, MAX_PARSE_DEPTH)
        .map_err(|err| format!("template: {filename}:{}: {}", err.line, err.msg))?;
    // Also run the independent AST validator so its invariant is exercised on every admission.
    for nodes in parsed.defines.values() {
        let mut vars = vec!["$".to_string()];
        validate_nodes_with_limit(nodes, &mut vars, 0, MAX_PARSE_DEPTH)
            .map_err(|err| format!("template: {filename}:{}: {}", err.line, err.msg))?;
    }
    Ok(())
}

fn values_equal(a: &Value, b: &Value) -> bool {
    if let (Some(ab), Some(bb)) = (a.string_bytes(), b.string_bytes()) {
        return ab == bb;
    }
    match (a, b) {
        (Value::Int(a), Value::Int(b)) => a == b,
        (Value::Float(a), Value::Float(b)) => a == b,
        (Value::Int(a), Value::Float(b)) | (Value::Float(b), Value::Int(a)) => (*a as f64) == *b,
        (Value::Bool(a), Value::Bool(b)) => a == b,
        (Value::Nil, Value::Nil) => true,
        _ => false,
    }
}

fn compare_values(a: &Value, b: &Value) -> std::cmp::Ordering {
    if let (Some(ab), Some(bb)) = (a.string_bytes(), b.string_bytes()) {
        return ab.cmp(bb);
    }
    match (a, b) {
        (Value::Int(a), Value::Int(b)) => a.cmp(b),
        (Value::Int(a), Value::Float(b)) => (*a as f64)
            .partial_cmp(b)
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::Float(a), Value::Int(b)) => a
            .partial_cmp(&(*b as f64))
            .unwrap_or(std::cmp::Ordering::Equal),
        (Value::Float(a), Value::Float(b)) => a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal),
        _ => a.render(false).cmp(&b.render(false)),
    }
}

fn wrong_time_arg(value: &Value) -> String {
    format!(
        "wrong type for value; expected time.Time; got {}",
        go_type_name(value)
    )
}

fn go_type_name(value: &Value) -> &'static str {
    match value {
        Value::Nil => "<nil>",
        Value::Bool(_) => "bool",
        Value::Int(_) => "int",
        Value::Float(_) => "float64",
        Value::String(_) | Value::SafeHtml(_) | Value::RawString { .. } => "string",
        other => other.type_name(),
    }
}

const TIME_METHODS: &[&str] = &[
    "Format",
    "Year",
    "Month",
    "Day",
    "Hour",
    "Minute",
    "Second",
    "Nanosecond",
    "YearDay",
    "Weekday",
    "Unix",
    "UnixNano",
    "UnixMilli",
    "UnixMicro",
    "String",
    "UTC",
    "IsZero",
    "Before",
    "After",
    "Equal",
];

fn time_has_method(name: &str) -> bool {
    TIME_METHODS.contains(&name)
}

/// The subset of Go time.Time methods usable from templates.
fn time_method(t: &TemplateTime, method: &str, args: &[Value]) -> Result<Value, String> {
    let want = |n: usize| -> Result<(), String> {
        if args.len() == n {
            Ok(())
        } else {
            Err(format!(
                "wrong number of args for {method}: want {n} got {}",
                args.len()
            ))
        }
    };
    let other_time = |args: &[Value]| -> Result<DateTime<Utc>, String> {
        match args.first() {
            Some(Value::Time(o)) => Ok(o.utc()),
            Some(other) => Err(wrong_time_arg(other)),
            None => Err(format!("wrong number of args for {method}: want 1 got 0")),
        }
    };
    let dt = &t.dt;
    Ok(match method {
        "Format" => {
            want(1)?;
            Value::String(format_go_layout(t, &args[0].render(false)))
        }
        "Year" => {
            want(0)?;
            Value::Int(i64::from(dt.year()))
        }
        "Month" => {
            want(0)?;
            Value::String(dt.format("%B").to_string())
        }
        "Day" => {
            want(0)?;
            Value::Int(i64::from(dt.day()))
        }
        "Hour" => {
            want(0)?;
            Value::Int(i64::from(dt.hour()))
        }
        "Minute" => {
            want(0)?;
            Value::Int(i64::from(dt.minute()))
        }
        "Second" => {
            want(0)?;
            Value::Int(i64::from(dt.second()))
        }
        "Nanosecond" => {
            want(0)?;
            Value::Int(i64::from(dt.timestamp_subsec_nanos()))
        }
        "YearDay" => {
            want(0)?;
            Value::Int(i64::from(dt.ordinal()))
        }
        "Weekday" => {
            want(0)?;
            Value::String(dt.format("%A").to_string())
        }
        "Unix" => {
            want(0)?;
            Value::Int(dt.timestamp())
        }
        "UnixNano" => {
            want(0)?;
            Value::Int(dt.timestamp_nanos_opt().unwrap_or_default())
        }
        "UnixMilli" => {
            want(0)?;
            Value::Int(dt.timestamp_millis())
        }
        "UnixMicro" => {
            want(0)?;
            Value::Int(dt.timestamp_micros())
        }
        "String" => {
            want(0)?;
            Value::String(t.go_string())
        }
        "UTC" => {
            want(0)?;
            Value::Time(TemplateTime::from_utc(t.utc()))
        }
        "IsZero" => {
            want(0)?;
            Value::Bool(t.utc() == go_zero_time())
        }
        "Before" => {
            want(1)?;
            Value::Bool(t.utc() < other_time(args)?)
        }
        "After" => {
            want(1)?;
            Value::Bool(t.utc() > other_time(args)?)
        }
        "Equal" => {
            want(1)?;
            Value::Bool(t.utc() == other_time(args)?)
        }
        _ => return Err(format!("can't evaluate method {method} on time")),
    })
}

/// Decimal digits (shortest round-trip, or rounded to prec significant digits)
/// of a finite positive number and the position of the decimal point.
fn float_digits(v: f64, prec: Option<usize>) -> (Vec<u8>, i32) {
    let s = match prec {
        None => format!("{v:e}"),
        Some(p) => format!("{v:.*e}", p.saturating_sub(1).min(FLOAT_EXACT_DIGITS)),
    };
    let (mantissa, exp) = s.split_once('e').unwrap_or((s.as_str(), "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let mut digits: Vec<u8> = mantissa.bytes().filter(u8::is_ascii_digit).collect();
    while digits.len() > 1 && digits.last() == Some(&b'0') {
        digits.pop();
    }
    (digits, exp + 1)
}

fn fmt_exp_digits(digits: &[u8], dp: i32, prec: usize, upper: bool) -> String {
    let mut out = String::new();
    out.push(digits.first().copied().unwrap_or(b'0') as char);
    if prec > 0 {
        out.push('.');
        for i in 1..=prec {
            out.push(digits.get(i).copied().unwrap_or(b'0') as char);
        }
    }
    out.push(if upper { 'E' } else { 'e' });
    let exp = dp - 1;
    out.push(if exp < 0 { '-' } else { '+' });
    out.push_str(&format!("{:02}", exp.abs()));
    out
}

fn fmt_fixed_digits(digits: &[u8], dp: i32, prec: usize) -> String {
    let mut out = String::new();
    if dp > 0 {
        for i in 0..dp as usize {
            out.push(digits.get(i).copied().unwrap_or(b'0') as char);
        }
    } else {
        out.push('0');
    }
    if prec > 0 {
        out.push('.');
        for i in 0..prec as i32 {
            let j = dp + i;
            out.push(if j >= 0 {
                digits.get(j as usize).copied().unwrap_or(b'0') as char
            } else {
                '0'
            });
        }
    }
    out
}

/// Go strconv.FormatFloat(v, 'g', prec, 64); prec None is the shortest form.
fn go_format_g(v: f64, prec: Option<usize>, upper: bool) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 {
            "+Inf".into()
        } else {
            "-Inf".into()
        };
    }
    let mut out = String::new();
    if v.is_sign_negative() {
        out.push('-');
    }
    let a = v.abs();
    if a == 0.0 {
        out.push('0');
        return out;
    }
    let shortest = prec.is_none();
    let prec = prec.map(|p| p.max(1));
    let (digits, dp) = float_digits(a, prec);
    let nd = digits.len() as i32;
    let mut p = prec.map_or(nd, |p| p as i32);
    let mut eprec = p;
    if eprec > nd && nd >= dp {
        eprec = nd;
    }
    if shortest {
        eprec = 6;
    }
    let exp = dp - 1;
    if exp < -4 || exp >= eprec {
        if p > nd {
            p = nd;
        }
        out.push_str(&fmt_exp_digits(&digits, dp, (p - 1).max(0) as usize, upper));
    } else {
        if p > dp {
            p = nd;
        }
        out.push_str(&fmt_fixed_digits(&digits, dp, (p - dp).max(0) as usize));
    }
    out
}

/// A finite f64 has an exact decimal expansion of at most 1074 fractional digits and 767
/// significant ones, so any requested precision beyond this is zero padding. Rust's
/// formatter panics on dynamic precisions above `u16::MAX`; this keeps it far below.
const FLOAT_EXACT_DIGITS: usize = 1100;

/// Go strconv.FormatFloat(|v|, 'f', prec, 64) for a finite positive number.
fn go_format_f(a: f64, prec: usize) -> String {
    let capped = prec.min(FLOAT_EXACT_DIGITS);
    let mut s = format!("{a:.capped$}");
    if prec > capped {
        s.push_str(&"0".repeat(prec - capped));
    }
    s
}

/// Go strconv.FormatFloat(|v|, 'e', prec, 64) for a finite positive number.
fn go_format_e(a: f64, prec: usize, upper: bool) -> String {
    let capped = prec.min(FLOAT_EXACT_DIGITS);
    let s = format!("{a:.capped$e}");
    let (mantissa, exp) = s.split_once('e').unwrap_or((s.as_str(), "0"));
    let exp: i32 = exp.parse().unwrap_or(0);
    let mantissa = if prec > capped {
        format!("{mantissa}{}", "0".repeat(prec - capped))
    } else {
        mantissa.to_string()
    };
    format!(
        "{mantissa}{}{}{:02}",
        if upper { 'E' } else { 'e' },
        if exp < 0 { '-' } else { '+' },
        exp.abs()
    )
}

#[derive(Default, Clone)]
struct FmtFlags {
    minus: bool,
    plus: bool,
    sharp: bool,
    space: bool,
    zero: bool,
    width: Option<usize>,
    prec: Option<usize>,
}

fn fmt_pad(s: String, f: &FmtFlags) -> String {
    let width = f.width.unwrap_or(0);
    let len = s.chars().count();
    if len >= width {
        return s;
    }
    let fill = " ".repeat(width - len);
    if f.minus {
        s + &fill
    } else {
        fill + &s
    }
}

fn fmt_number(sign: &str, body: &str, f: &FmtFlags, zero_pad: bool) -> String {
    let width = f.width.unwrap_or(0);
    let len = sign.chars().count() + body.chars().count();
    if f.zero && zero_pad && !f.minus && len < width {
        format!("{sign}{}{body}", "0".repeat(width - len))
    } else {
        fmt_pad(format!("{sign}{body}"), f)
    }
}

fn fmt_sign(neg: bool, f: &FmtFlags) -> &'static str {
    if neg {
        "-"
    } else if f.plus {
        "+"
    } else if f.space {
        " "
    } else {
        ""
    }
}

fn fmt_int(v: i64, verb: char, f: &FmtFlags) -> Option<String> {
    let mag = v.unsigned_abs();
    let (mut digits, prefix) = match verb {
        'd' | 'v' => (mag.to_string(), ""),
        'b' => (format!("{mag:b}"), "0b"),
        'o' => (format!("{mag:o}"), "0"),
        'O' => (format!("{mag:o}"), "0o"),
        'x' => (format!("{mag:x}"), "0x"),
        'X' => (format!("{mag:X}"), "0X"),
        'c' => {
            let c = char::from_u32(u32::try_from(v).unwrap_or(0xFFFD)).unwrap_or('\u{FFFD}');
            return Some(fmt_pad(c.to_string(), f));
        }
        'q' => {
            let c = char::from_u32(u32::try_from(v).unwrap_or(0xFFFD)).unwrap_or('\u{FFFD}');
            return Some(fmt_pad(format!("{:?}", c), f));
        }
        'U' => return Some(fmt_pad(format!("U+{mag:04X}"), f)),
        _ => return None,
    };
    if let Some(p) = f.prec {
        if p == 0 && mag == 0 {
            digits.clear();
        }
        if digits.len() < p {
            digits.insert_str(0, &"0".repeat(p - digits.len()));
        }
    }
    let use_prefix = (f.sharp && !matches!(verb, 'd' | 'v')) || verb == 'O';
    let body = if use_prefix {
        format!("{prefix}{digits}")
    } else {
        digits
    };
    Some(fmt_number(fmt_sign(v < 0, f), &body, f, f.prec.is_none()))
}

fn fmt_float(v: f64, verb: char, f: &FmtFlags) -> Option<String> {
    if !matches!(verb, 'e' | 'E' | 'f' | 'F' | 'g' | 'G' | 'v') {
        return None;
    }
    if v.is_nan() || v.is_infinite() {
        let sign = if v.is_nan() {
            if f.plus {
                "+"
            } else if f.space {
                " "
            } else {
                ""
            }
        } else if v > 0.0 {
            "+"
        } else {
            "-"
        };
        let body = if v.is_nan() { "NaN" } else { "Inf" };
        return Some(fmt_number(sign, body, f, false));
    }
    let neg = v.is_sign_negative();
    let a = v.abs();
    let body = match verb {
        'e' | 'E' => go_format_e(a, f.prec.unwrap_or(6), verb == 'E'),
        'f' | 'F' => go_format_f(a, f.prec.unwrap_or(6)),
        _ => go_format_g(a, f.prec, verb == 'G'),
    };
    Some(fmt_number(fmt_sign(neg, f), &body, f, true))
}

fn fmt_string(bytes: &[u8], verb: char, f: &FmtFlags) -> Option<String> {
    let text = String::from_utf8_lossy(bytes).into_owned();
    match verb {
        's' | 'v' => {
            let text = match f.prec {
                Some(p) => text.chars().take(p).collect(),
                None => text,
            };
            Some(fmt_pad(text, f))
        }
        'q' => {
            let text: String = match f.prec {
                Some(p) => text.chars().take(p).collect(),
                None => text,
            };
            Some(fmt_pad(go_quote(&text), f))
        }
        'x' | 'X' => {
            let hex: String = bytes
                .iter()
                .map(|b| {
                    if verb == 'x' {
                        format!("{b:02x}")
                    } else {
                        format!("{b:02X}")
                    }
                })
                .collect();
            Some(fmt_pad(hex, f))
        }
        _ => None,
    }
}

fn go_quote(s: &str) -> String {
    let mut out = String::from("\"");
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 || c as u32 == 0x7f => {
                out.push_str(&format!("\\x{:02x}", c as u32))
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn fmt_value(verb: char, arg: &Value, f: &FmtFlags) -> Option<String> {
    match arg {
        Value::Int(v) => fmt_int(*v, verb, f),
        Value::Float(v) => fmt_float(*v, verb, f),
        Value::Bool(b) => matches!(verb, 't' | 'v').then(|| fmt_pad(b.to_string(), f)),
        Value::Nil => (verb == 'v').then(|| fmt_pad("<nil>".into(), f)),
        other => match other.string_bytes() {
            Some(bytes) => fmt_string(bytes, verb, f),
            None => matches!(verb, 'v' | 's').then(|| fmt_pad(other.render(false), f)),
        },
    }
}

/// Upper bound on what one `printf` call may render, so a tenant template cannot
/// pad its way into exhausting the shared process.
const PRINTF_MAX_OUTPUT_BYTES: usize = 4 * 1024 * 1024;

/// Go `fmt` `tooLarge`: digits are only consumed while the number stays <= 1e6.
fn parse_fmt_num(bytes: &[u8], i: &mut usize) -> Option<usize> {
    let mut num = 0usize;
    let mut present = false;
    while let Some(&b) = bytes.get(*i).filter(|b| b.is_ascii_digit()) {
        if num > 1_000_000 {
            *i = bytes.len();
            return None;
        }
        num = num * 10 + usize::from(b - b'0');
        present = true;
        *i += 1;
    }
    present.then_some(num)
}

/// Appends `bytes` to `out` unless that would cross `limit`.
fn printf_push(out: &mut Vec<u8>, bytes: &[u8], limit: usize) -> Result<(), String> {
    if out.len().saturating_add(bytes.len()) > limit {
        return Err(format!("printf: output exceeds {limit} bytes"));
    }
    out.extend_from_slice(bytes);
    Ok(())
}

/// Go fmt.Sprintf over template values.
fn printf_bytes(format: &str, args: &[Value]) -> Result<Vec<u8>, String> {
    printf_bytes_limited(format, args, PRINTF_MAX_OUTPUT_BYTES)
}

/// `printf_bytes` with an explicit output budget; every byte written, including literals,
/// diagnostics and EXTRA output, is checked against it before it is appended.
fn printf_bytes_limited(format: &str, args: &[Value], limit: usize) -> Result<Vec<u8>, String> {
    let bytes = format.as_bytes();
    let mut out: Vec<u8> = Vec::new();
    let mut next_arg = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        if bytes[i] != b'%' {
            printf_push(&mut out, &bytes[i..=i], limit)?;
            i += 1;
            continue;
        }
        i += 1;
        let mut f = FmtFlags::default();
        while let Some(&b) = bytes.get(i) {
            match b {
                b'-' => {
                    f.minus = true;
                    f.zero = false;
                }
                b'+' => f.plus = true,
                b'#' => f.sharp = true,
                b' ' => f.space = true,
                b'0' => f.zero = !f.minus,
                _ => break,
            }
            i += 1;
        }
        f.width = parse_fmt_num(bytes, &mut i);
        if bytes.get(i) == Some(&b'.') {
            i += 1;
            f.prec = Some(parse_fmt_num(bytes, &mut i).unwrap_or(0));
        }
        let Some(rest) = format.get(i..).filter(|r| !r.is_empty()) else {
            printf_push(&mut out, b"%!(NOVERB)", limit)?;
            break;
        };
        let verb = rest.chars().next().unwrap_or('%');
        i += verb.len_utf8();
        if verb == '%' {
            printf_push(&mut out, b"%", limit)?;
            continue;
        }
        let Some(arg) = args.get(next_arg) else {
            printf_push(&mut out, format!("%!{verb}(MISSING)").as_bytes(), limit)?;
            continue;
        };
        next_arg += 1;
        let remaining = limit.saturating_sub(out.len());
        let hex_len = match (verb, arg.string_bytes()) {
            ('x' | 'X', Some(raw)) => raw.len().saturating_mul(2),
            _ => 0,
        };
        if f.width.unwrap_or(0).max(f.prec.unwrap_or(0)).max(hex_len) > remaining {
            return Err(format!("printf: output exceeds {limit} bytes"));
        }
        match fmt_value(verb, arg, &f) {
            Some(text) => {
                if let (Some(raw), 's' | 'v', None, None) =
                    (arg.string_bytes(), verb, f.width, f.prec)
                {
                    printf_push(&mut out, raw, limit)?;
                } else {
                    printf_push(&mut out, text.as_bytes(), limit)?;
                }
            }
            None => printf_push(
                &mut out,
                format!("%!{verb}({}={})", go_type_name(arg), arg.render(false)).as_bytes(),
                limit,
            )?,
        }
    }
    if next_arg < args.len() {
        printf_push(&mut out, b"%!(EXTRA ", limit)?;
        for (n, a) in args[next_arg..].iter().enumerate() {
            if n > 0 {
                printf_push(&mut out, b", ", limit)?;
            }
            printf_push(
                &mut out,
                format!("{}={}", go_type_name(a), a.render(false)).as_bytes(),
                limit,
            )?;
        }
        printf_push(&mut out, b")", limit)?;
    }
    Ok(out)
}

fn value_to_json(value: &Value) -> serde_json::Value {
    match value {
        Value::Nil => serde_json::Value::Null,
        Value::Bool(v) => serde_json::Value::Bool(*v),
        Value::Int(v) => serde_json::Value::Number((*v).into()),
        Value::Float(v) => serde_json::Number::from_f64(*v)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Value::String(v) | Value::SafeHtml(v) => serde_json::Value::String(v.clone()),
        Value::RawString { bytes, .. } => {
            serde_json::Value::String(String::from_utf8_lossy(bytes).into_owned())
        }
        Value::Time(v) => serde_json::Value::String(crate::util::go_time_json(&v.utc())),
        Value::KV(v) => serde_json::to_value(&v.0).unwrap_or(serde_json::Value::Null),
        Value::Pair(v) => serde_json::json!({v.name.clone(): v.value}),
        Value::Pairs(v) => serde_json::to_value(
            v.as_slice()
                .iter()
                .map(|p| (p.name.clone(), p.value.clone()))
                .collect::<BTreeMap<_, _>>(),
        )
        .unwrap_or(serde_json::Value::Null),
        Value::Strings(v) => serde_json::to_value(
            v.as_slice()
                .iter()
                .map(|b| String::from_utf8_lossy(b).into_owned())
                .collect::<Vec<_>>(),
        )
        .unwrap_or(serde_json::Value::Null),
        Value::Alert(v) => serde_json::json!({
            "status": v.status,
            "labels": v.labels.0,
            "annotations": v.annotations.0,
            "startsAt": crate::util::go_time_json(&v.starts_at),
            "endsAt": crate::util::go_time_json(&v.ends_at),
            "generatorURL": v.generator_url,
            "fingerprint": v.fingerprint,
        }),
        Value::Alerts(v) => serde_json::Value::Array(
            v.as_slice()
                .iter()
                .map(|a| value_to_json(&Value::Alert(a.clone())))
                .collect(),
        ),
        Value::List(v) => {
            serde_json::Value::Array(v.as_slice().iter().map(value_to_json).collect())
        }
        Value::Map(v) => serde_json::Value::Object(
            v.iter()
                .map(|(k, i)| (k.clone(), value_to_json(i)))
                .collect(),
        ),
        Value::Data(v) => serde_json::json!({
            "receiver": v.receiver,
            "status": v.status,
            "alerts": value_to_json(&Value::Alerts(GoSlice::from_vec(v.alerts.0.clone()))),
            "groupLabels": v.group_labels.0,
            "commonLabels": v.common_labels.0,
            "commonAnnotations": v.common_annotations.0,
            "routeLabels": v.route_labels.0,
            "externalURL": v.external_url,
        }),
    }
}

fn title_case(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut upper = true;
    for c in s.chars() {
        if upper {
            out.extend(c.to_uppercase());
        } else {
            out.push(c);
        }
        upper = !c.is_alphanumeric();
    }
    out
}

/// Go prometheus/common helpers/templates HumanizeDuration.
fn humanize_duration(v: f64) -> String {
    if v.is_nan() || v.is_infinite() {
        return go_format_g(v, Some(4), false);
    }
    if v == 0.0 {
        return format!("{}s", go_format_g(v, Some(4), false));
    }
    let mut v = v;
    if v.abs() >= 1.0 {
        let sign = if v < 0.0 {
            v = -v;
            "-"
        } else {
            ""
        };
        let duration = v as i64;
        let seconds = duration % 60;
        let minutes = (duration / 60) % 60;
        let hours = (duration / 60 / 60) % 24;
        let days = duration / 60 / 60 / 24;
        if days != 0 {
            return format!("{sign}{days}d {hours}h {minutes}m {seconds}s");
        }
        if hours != 0 {
            return format!("{sign}{hours}h {minutes}m {seconds}s");
        }
        if minutes != 0 {
            return format!("{sign}{minutes}m {seconds}s");
        }
        return format!("{sign}{}s", go_format_g(v, Some(4), false));
    }
    let mut prefix = "";
    for p in ["m", "u", "n", "p", "f", "a", "z", "y"] {
        if v.abs() >= 1.0 {
            break;
        }
        prefix = p;
        v *= 1000.0;
    }
    format!("{}{prefix}s", go_format_g(v, Some(4), false))
}

fn go_zero_time() -> DateTime<Utc> {
    crate::util::go_zero_time()
}

/// Standard Go time layout chunk per Go time/format.go:nextStdChunk.
#[derive(Debug, Clone, PartialEq, Eq)]
enum GoTimeChunk<'a> {
    Literal(&'a str),
    Year4,              // 2006
    Year2,              // 06
    LongMonth,          // January
    Month,              // Jan
    ZeroMonth,          // 01
    NumMonth,           // 1
    LongWeekDay,        // Monday
    WeekDay,            // Mon
    ZeroYearDay,        // 002
    UnderYearDay,       // __2
    ZeroDay,            // 02
    UnderDay,           // _2
    Day,                // 2
    Hour24,             // 15
    ZeroHour12,         // 03
    Hour12,             // 3
    ZeroMinute,         // 04
    Minute,             // 4
    ZeroSecond,         // 05
    Second,             // 5
    PM,                 // PM
    PmLower,            // pm
    TzName,             // MST
    ISO8601ColonSecTz,  // Z07:00:00
    ISO8601ColonTz,     // Z07:00
    ISO8601SecTz,       // Z070000
    ISO8601Tz,          // Z0700
    ISO8601ShortTz,     // Z07
    NumColonSecTz,      // -07:00:00
    NumColonTz,         // -07:00
    NumSecTz,           // -070000
    NumTz,              // -0700
    NumShortTz,         // -07
    FracZero(u8, char), // .000 / ,000 (n digits, sep)
    FracNine(u8, char), // .999 / ,999 (max n digits, sep)
}

fn tokenize_go_layout<'a>(layout: &'a str) -> Vec<GoTimeChunk<'a>> {
    let mut chunks: Vec<GoTimeChunk<'a>> = Vec::new();
    let b = layout.as_bytes();
    let mut i = 0usize;
    let mut lit_start = 0usize;
    let flush_lit = |chunks: &mut Vec<GoTimeChunk<'a>>, start: usize, end: usize| {
        if end > start {
            chunks.push(GoTimeChunk::Literal(&layout[start..end]));
        }
    };
    while i < b.len() {
        let rest = &layout[i..];
        let matched: Option<(GoTimeChunk<'_>, usize)> = if rest.starts_with("January") {
            Some((GoTimeChunk::LongMonth, 7))
        } else if rest.starts_with("Jan") {
            Some((GoTimeChunk::Month, 3))
        } else if rest.starts_with("Monday") {
            Some((GoTimeChunk::LongWeekDay, 6))
        } else if rest.starts_with("Mon") {
            Some((GoTimeChunk::WeekDay, 3))
        } else if rest.starts_with("MST") {
            Some((GoTimeChunk::TzName, 3))
        } else if rest.starts_with("2006") {
            Some((GoTimeChunk::Year4, 4))
        } else if rest.starts_with("Z07:00:00") {
            Some((GoTimeChunk::ISO8601ColonSecTz, 9))
        } else if rest.starts_with("Z07:00") {
            Some((GoTimeChunk::ISO8601ColonTz, 6))
        } else if rest.starts_with("Z070000") {
            Some((GoTimeChunk::ISO8601SecTz, 7))
        } else if rest.starts_with("Z0700") {
            Some((GoTimeChunk::ISO8601Tz, 5))
        } else if rest.starts_with("Z07") {
            Some((GoTimeChunk::ISO8601ShortTz, 3))
        } else if rest.starts_with("-07:00:00") {
            Some((GoTimeChunk::NumColonSecTz, 9))
        } else if rest.starts_with("-07:00") {
            Some((GoTimeChunk::NumColonTz, 6))
        } else if rest.starts_with("-070000") {
            Some((GoTimeChunk::NumSecTz, 7))
        } else if rest.starts_with("-0700") {
            Some((GoTimeChunk::NumTz, 5))
        } else if rest.starts_with("-07") {
            Some((GoTimeChunk::NumShortTz, 3))
        } else if rest.starts_with("15") {
            Some((GoTimeChunk::Hour24, 2))
        } else if rest.starts_with("002") {
            Some((GoTimeChunk::ZeroYearDay, 3))
        } else if rest.starts_with("__2") {
            Some((GoTimeChunk::UnderYearDay, 3))
        } else if rest.starts_with("_2006") {
            // Go time/format.go:235: _2006 is literal '_' followed by 2006.
            None
        } else if rest.starts_with("01") {
            Some((GoTimeChunk::ZeroMonth, 2))
        } else if rest.starts_with("02") {
            Some((GoTimeChunk::ZeroDay, 2))
        } else if rest.starts_with("_2") {
            Some((GoTimeChunk::UnderDay, 2))
        } else if rest.starts_with("03") {
            Some((GoTimeChunk::ZeroHour12, 2))
        } else if rest.starts_with("04") {
            Some((GoTimeChunk::ZeroMinute, 2))
        } else if rest.starts_with("05") {
            Some((GoTimeChunk::ZeroSecond, 2))
        } else if rest.starts_with("06") {
            Some((GoTimeChunk::Year2, 2))
        } else if rest.starts_with("PM") {
            Some((GoTimeChunk::PM, 2))
        } else if rest.starts_with("pm") {
            Some((GoTimeChunk::PmLower, 2))
        } else if (b[i] == b'.' || b[i] == b',')
            && i + 1 < b.len()
            && (b[i + 1] == b'0' || b[i + 1] == b'9')
        {
            let sep = b[i] as char;
            let digit = b[i + 1];
            let mut n = 0usize;
            while i + 1 + n < b.len() && b[i + 1 + n] == digit && n < 9 {
                n += 1;
            }
            // Only treat as frac if not followed by another digit.
            let next_is_digit = i + 1 + n < b.len() && b[i + 1 + n].is_ascii_digit();
            if !next_is_digit && n > 0 {
                let chunk = if digit == b'0' {
                    GoTimeChunk::FracZero(n as u8, sep)
                } else {
                    GoTimeChunk::FracNine(n as u8, sep)
                };
                Some((chunk, 1 + n))
            } else {
                None
            }
        } else if b[i] == b'1' {
            Some((GoTimeChunk::NumMonth, 1))
        } else if b[i] == b'2' {
            Some((GoTimeChunk::Day, 1))
        } else if b[i] == b'3' {
            Some((GoTimeChunk::Hour12, 1))
        } else if b[i] == b'4' {
            Some((GoTimeChunk::Minute, 1))
        } else if b[i] == b'5' {
            Some((GoTimeChunk::Second, 1))
        } else {
            None
        };
        if let Some((chunk, len)) = matched {
            flush_lit(&mut chunks, lit_start, i);
            chunks.push(chunk);
            i += len;
            lit_start = i;
        } else {
            // Advance by one UTF-8 char.
            let ch_len = rest.chars().next().map(char::len_utf8).unwrap_or(1);
            i += ch_len;
        }
    }
    flush_lit(&mut chunks, lit_start, b.len());
    chunks
}

fn format_go_tz(
    offset_secs: i32,
    iso_z: bool,
    colon: bool,
    include_min: bool,
    include_sec: bool,
) -> String {
    if iso_z && offset_secs == 0 {
        return "Z".to_string();
    }
    let sign = if offset_secs < 0 { '-' } else { '+' };
    let abs = offset_secs.unsigned_abs();
    let h = abs / 3600;
    let m = (abs % 3600) / 60;
    let s = abs % 60;
    if !include_min {
        return format!("{sign}{h:02}");
    }
    if include_sec {
        if colon {
            format!("{sign}{h:02}:{m:02}:{s:02}")
        } else {
            format!("{sign}{h:02}{m:02}{s:02}")
        }
    } else if colon {
        format!("{sign}{h:02}:{m:02}")
    } else {
        format!("{sign}{h:02}{m:02}")
    }
}

fn format_go_layout(t: &TemplateTime, layout: &str) -> String {
    let dt = t.dt;
    let mut out = String::with_capacity(layout.len() + 8);
    let offset_secs = dt.offset().local_minus_utc();
    for chunk in tokenize_go_layout(layout) {
        match chunk {
            GoTimeChunk::Literal(s) => out.push_str(s),
            GoTimeChunk::Year4 => out.push_str(&format!("{:04}", dt.year())),
            GoTimeChunk::Year2 => out.push_str(&format!("{:02}", dt.year().rem_euclid(100))),
            GoTimeChunk::LongMonth => out.push_str(&dt.format("%B").to_string()),
            GoTimeChunk::Month => out.push_str(&dt.format("%b").to_string()),
            GoTimeChunk::ZeroMonth => out.push_str(&format!("{:02}", dt.month())),
            GoTimeChunk::NumMonth => out.push_str(&dt.month().to_string()),
            GoTimeChunk::LongWeekDay => out.push_str(&dt.format("%A").to_string()),
            GoTimeChunk::WeekDay => out.push_str(&dt.format("%a").to_string()),
            GoTimeChunk::ZeroYearDay => out.push_str(&format!("{:03}", dt.ordinal())),
            GoTimeChunk::UnderYearDay => out.push_str(&format!("{:3}", dt.ordinal())),
            GoTimeChunk::ZeroDay => out.push_str(&format!("{:02}", dt.day())),
            GoTimeChunk::UnderDay => out.push_str(&format!("{:2}", dt.day())),
            GoTimeChunk::Day => out.push_str(&dt.day().to_string()),
            GoTimeChunk::Hour24 => out.push_str(&format!("{:02}", dt.hour())),
            GoTimeChunk::ZeroHour12 => {
                let h = match dt.hour() % 12 {
                    0 => 12,
                    x => x,
                };
                out.push_str(&format!("{h:02}"));
            }
            GoTimeChunk::Hour12 => {
                let h = match dt.hour() % 12 {
                    0 => 12,
                    x => x,
                };
                out.push_str(&h.to_string());
            }
            GoTimeChunk::ZeroMinute => out.push_str(&format!("{:02}", dt.minute())),
            GoTimeChunk::Minute => out.push_str(&dt.minute().to_string()),
            GoTimeChunk::ZeroSecond => out.push_str(&format!("{:02}", dt.second())),
            GoTimeChunk::Second => out.push_str(&dt.second().to_string()),
            GoTimeChunk::PM => out.push_str(if dt.hour() >= 12 { "PM" } else { "AM" }),
            GoTimeChunk::PmLower => out.push_str(if dt.hour() >= 12 { "pm" } else { "am" }),
            GoTimeChunk::TzName => {
                if let Some(name) = &t.tz_name {
                    out.push_str(name);
                } else {
                    out.push_str(&format_go_tz(offset_secs, false, false, true, false));
                }
            }
            GoTimeChunk::ISO8601ColonSecTz => {
                out.push_str(&format_go_tz(offset_secs, true, true, true, true))
            }
            GoTimeChunk::ISO8601ColonTz => {
                out.push_str(&format_go_tz(offset_secs, true, true, true, false))
            }
            GoTimeChunk::ISO8601SecTz => {
                out.push_str(&format_go_tz(offset_secs, true, false, true, true))
            }
            GoTimeChunk::ISO8601Tz => {
                out.push_str(&format_go_tz(offset_secs, true, false, true, false))
            }
            GoTimeChunk::ISO8601ShortTz => {
                out.push_str(&format_go_tz(offset_secs, true, false, false, false))
            }
            GoTimeChunk::NumColonSecTz => {
                out.push_str(&format_go_tz(offset_secs, false, true, true, true))
            }
            GoTimeChunk::NumColonTz => {
                out.push_str(&format_go_tz(offset_secs, false, true, true, false))
            }
            GoTimeChunk::NumSecTz => {
                out.push_str(&format_go_tz(offset_secs, false, false, true, true))
            }
            GoTimeChunk::NumTz => {
                out.push_str(&format_go_tz(offset_secs, false, false, true, false))
            }
            GoTimeChunk::NumShortTz => {
                out.push_str(&format_go_tz(offset_secs, false, false, false, false))
            }
            GoTimeChunk::FracZero(n, sep) => {
                let ns = format!("{:09}", dt.timestamp_subsec_nanos());
                out.push(sep);
                out.push_str(&ns[..usize::from(n)]);
            }
            GoTimeChunk::FracNine(n, sep) => {
                let ns = format!("{:09}", dt.timestamp_subsec_nanos());
                let trimmed = ns[..usize::from(n)].trim_end_matches('0');
                if !trimmed.is_empty() {
                    out.push(sep);
                    out.push_str(trimmed);
                }
            }
        }
    }
    out
}

fn parse_go_nanos(after_sep: &str, digits: usize) -> u32 {
    let mut scale = 100_000_000u32;
    let mut ns = 0u32;
    for &d in &after_sep.as_bytes()[..digits.min(9)] {
        ns += u32::from(d - b'0') * scale;
        scale /= 10;
    }
    ns
}

fn parse_n_digits(s: &str, min: usize, max: usize) -> Option<(u32, &str)> {
    let b = s.as_bytes();
    let count = b
        .iter()
        .take(max)
        .take_while(|c| c.is_ascii_digit())
        .count();
    if count < min {
        return None;
    }
    let val = s[..count].parse::<u32>().ok()?;
    Some((val, &s[count..]))
}

fn parse_go_tz(
    s: &str,
    allow_z: bool,
    colon: bool,
    include_min: bool,
    include_sec: bool,
) -> Option<(i32, Option<String>, &str)> {
    if allow_z {
        if let Some(rest) = s.strip_prefix('Z') {
            return Some((0, Some("UTC".into()), rest));
        }
    }
    let (sign, rest) = if let Some(r) = s.strip_prefix('+') {
        (1i32, r)
    } else {
        let r = s.strip_prefix('-')?;
        (-1i32, r)
    };
    let (hh, mut rest) = parse_n_digits(rest, 2, 2)?;
    if hh > 23 {
        return None;
    }
    let mut mm = 0u32;
    let mut ss = 0u32;
    if include_min {
        if colon {
            rest = rest.strip_prefix(':')?;
        }
        let (m, r) = parse_n_digits(rest, 2, 2)?;
        if m > 59 {
            return None;
        }
        mm = m;
        rest = r;
        if include_sec {
            if colon {
                rest = rest.strip_prefix(':')?;
            }
            let (sec, r) = parse_n_digits(rest, 2, 2)?;
            if sec > 59 {
                return None;
            }
            ss = sec;
            rest = r;
        }
    }
    let secs = sign * (hh as i32 * 3600 + mm as i32 * 60 + ss as i32);
    Some((secs, None, rest))
}

/// F21/F60: Parse a timestamp using Go's time.ParseInLocation(layout, value, time.UTC)
/// semantics: defaults omitted components (year=0, month=1, day=1, 00:00:00, UTC)
/// and preserves parsed numeric timezone offsets in TemplateTime.
fn parse_go_layout(layout: &str, value: &str) -> Result<TemplateTime, String> {
    let err = || format!("parsing time {value:?} as {layout:?}: invalid time");
    let chunks = tokenize_go_layout(layout);
    let mut rem = value;

    // Go time/format.go:995-998 omitted-component defaults.
    let mut year: i32 = 0;
    let mut month: Option<u32> = None;
    let mut day: Option<u32> = None;
    let mut yday: Option<u32> = None;
    let mut hour: u32 = 0;
    let mut min: u32 = 0;
    let mut sec: u32 = 0;
    let mut nsec: u32 = 0;
    let mut is_12h = false;
    let mut pm: Option<bool> = None;
    let mut offset_secs: i32 = 0;
    let mut tz_name: Option<String> = Some("UTC".into());
    let mut has_explicit_tz = false;

    const LONG_MONTHS: [&str; 12] = [
        "January",
        "February",
        "March",
        "April",
        "May",
        "June",
        "July",
        "August",
        "September",
        "October",
        "November",
        "December",
    ];
    const SHORT_MONTHS: [&str; 12] = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ];
    const LONG_DAYS: [&str; 7] = [
        "Sunday",
        "Monday",
        "Tuesday",
        "Wednesday",
        "Thursday",
        "Friday",
        "Saturday",
    ];
    const SHORT_DAYS: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

    for (idx, chunk) in chunks.iter().enumerate() {
        match chunk {
            GoTimeChunk::Literal(lit) => {
                rem = rem.strip_prefix(lit).ok_or_else(err)?;
            }
            GoTimeChunk::Year4 => {
                let (v, r) = parse_n_digits(rem, 4, 4).ok_or_else(err)?;
                year = v as i32;
                rem = r;
            }
            GoTimeChunk::Year2 => {
                let (v, r) = parse_n_digits(rem, 2, 2).ok_or_else(err)?;
                year = if v >= 69 {
                    1900 + v as i32
                } else {
                    2000 + v as i32
                };
                rem = r;
            }
            GoTimeChunk::LongMonth => {
                let (m, r) = LONG_MONTHS
                    .iter()
                    .enumerate()
                    .find_map(|(i, name)| {
                        rem.get(..name.len())
                            .filter(|p| p.eq_ignore_ascii_case(name))
                            .map(|_| (i as u32 + 1, &rem[name.len()..]))
                    })
                    .ok_or_else(err)?;
                month = Some(m);
                rem = r;
            }
            GoTimeChunk::Month => {
                let (m, r) = SHORT_MONTHS
                    .iter()
                    .enumerate()
                    .find_map(|(i, name)| {
                        rem.get(..name.len())
                            .filter(|p| p.eq_ignore_ascii_case(name))
                            .map(|_| (i as u32 + 1, &rem[name.len()..]))
                    })
                    .ok_or_else(err)?;
                month = Some(m);
                rem = r;
            }
            GoTimeChunk::ZeroMonth => {
                let (v, r) = parse_n_digits(rem, 2, 2).ok_or_else(err)?;
                if !(1..=12).contains(&v) {
                    return Err(err());
                }
                month = Some(v);
                rem = r;
            }
            GoTimeChunk::NumMonth => {
                let (v, r) = parse_n_digits(rem, 1, 2).ok_or_else(err)?;
                if !(1..=12).contains(&v) {
                    return Err(err());
                }
                month = Some(v);
                rem = r;
            }
            GoTimeChunk::LongWeekDay => {
                let r = LONG_DAYS
                    .iter()
                    .find_map(|name| {
                        rem.get(..name.len())
                            .filter(|p| p.eq_ignore_ascii_case(name))
                            .map(|_| &rem[name.len()..])
                    })
                    .ok_or_else(err)?;
                rem = r;
            }
            GoTimeChunk::WeekDay => {
                let r = SHORT_DAYS
                    .iter()
                    .find_map(|name| {
                        rem.get(..name.len())
                            .filter(|p| p.eq_ignore_ascii_case(name))
                            .map(|_| &rem[name.len()..])
                    })
                    .ok_or_else(err)?;
                rem = r;
            }
            GoTimeChunk::ZeroYearDay => {
                let (v, r) = parse_n_digits(rem, 3, 3).ok_or_else(err)?;
                yday = Some(v);
                rem = r;
            }
            GoTimeChunk::UnderYearDay => {
                if rem.len() >= 2 && rem.starts_with(' ') {
                    rem = &rem[1..];
                    if rem.len() >= 2 && rem.starts_with(' ') {
                        rem = &rem[1..];
                    }
                }
                let (v, r) = parse_n_digits(rem, 1, 3).ok_or_else(err)?;
                yday = Some(v);
                rem = r;
            }
            GoTimeChunk::ZeroDay => {
                let (v, r) = parse_n_digits(rem, 2, 2).ok_or_else(err)?;
                if !(1..=31).contains(&v) {
                    return Err(err());
                }
                day = Some(v);
                rem = r;
            }
            GoTimeChunk::UnderDay => {
                let trimmed = rem.strip_prefix(' ').unwrap_or(rem);
                let (v, r) = parse_n_digits(trimmed, 1, 2).ok_or_else(err)?;
                if !(1..=31).contains(&v) {
                    return Err(err());
                }
                day = Some(v);
                rem = r;
            }
            GoTimeChunk::Day => {
                let (v, r) = parse_n_digits(rem, 1, 2).ok_or_else(err)?;
                if !(1..=31).contains(&v) {
                    return Err(err());
                }
                day = Some(v);
                rem = r;
            }
            GoTimeChunk::Hour24 => {
                let (v, r) = parse_n_digits(rem, 1, 2).ok_or_else(err)?;
                if v > 23 {
                    return Err(err());
                }
                hour = v;
                rem = r;
            }
            GoTimeChunk::ZeroHour12 => {
                let (v, r) = parse_n_digits(rem, 2, 2).ok_or_else(err)?;
                if !(1..=12).contains(&v) {
                    return Err(err());
                }
                hour = v;
                is_12h = true;
                rem = r;
            }
            GoTimeChunk::Hour12 => {
                let (v, r) = parse_n_digits(rem, 1, 2).ok_or_else(err)?;
                if !(1..=12).contains(&v) {
                    return Err(err());
                }
                hour = v;
                is_12h = true;
                rem = r;
            }
            GoTimeChunk::ZeroMinute => {
                let (v, r) = parse_n_digits(rem, 2, 2).ok_or_else(err)?;
                if v > 59 {
                    return Err(err());
                }
                min = v;
                rem = r;
            }
            GoTimeChunk::Minute => {
                let (v, r) = parse_n_digits(rem, 1, 2).ok_or_else(err)?;
                if v > 59 {
                    return Err(err());
                }
                min = v;
                rem = r;
            }
            GoTimeChunk::ZeroSecond | GoTimeChunk::Second => {
                let min_d = if matches!(chunk, GoTimeChunk::ZeroSecond) {
                    2
                } else {
                    1
                };
                let (v, r) = parse_n_digits(rem, min_d, 2).ok_or_else(err)?;
                if v > 59 {
                    return Err(err());
                }
                sec = v;
                rem = r;
                // Go time/format.go:1150-1165: stdZeroSecond/stdSecond accepts optional '.' or ','
                // fractional seconds of any digit count (truncated to nanoseconds) when the next
                // chunk is NOT an explicit FracZero/FracNine.
                let next_is_frac = matches!(
                    chunks.get(idx + 1),
                    Some(GoTimeChunk::FracZero(..) | GoTimeChunk::FracNine(..))
                );
                if !next_is_frac
                    && rem.len() >= 2
                    && matches!(rem.as_bytes()[0], b'.' | b',')
                    && rem.as_bytes()[1].is_ascii_digit()
                {
                    let after_sep = &rem[1..];
                    let digits = after_sep.bytes().take_while(u8::is_ascii_digit).count();
                    nsec = parse_go_nanos(after_sep, digits);
                    rem = &after_sep[digits..];
                }
            }
            GoTimeChunk::PM => {
                if let Some(r) = rem.strip_prefix("PM") {
                    pm = Some(true);
                    rem = r;
                } else if let Some(r) = rem.strip_prefix("AM") {
                    pm = Some(false);
                    rem = r;
                } else {
                    return Err(err());
                }
            }
            GoTimeChunk::PmLower => {
                if let Some(r) = rem.strip_prefix("pm") {
                    pm = Some(true);
                    rem = r;
                } else if let Some(r) = rem.strip_prefix("am") {
                    pm = Some(false);
                    rem = r;
                } else {
                    return Err(err());
                }
            }
            GoTimeChunk::FracZero(n, _sep) => {
                // Go time/format.go:1270-1279: requires exact n digits, accepts '.' or ','.
                if !matches!(rem.as_bytes().first(), Some(b'.' | b',')) {
                    return Err(err());
                }
                let after_sep = &rem[1..];
                let n = usize::from(*n);
                if after_sep.len() < n || !after_sep.as_bytes()[..n].iter().all(u8::is_ascii_digit)
                {
                    return Err(err());
                }
                nsec = parse_go_nanos(after_sep, n);
                rem = &after_sep[n..];
            }
            GoTimeChunk::FracNine(_n, _sep) => {
                // Go time/format.go:1281-1293: accepts '.' or ',' and consumes any number of
                // fractional digits (even more than the layout's 9-count), truncating to nanos.
                if rem.len() >= 2
                    && matches!(rem.as_bytes()[0], b'.' | b',')
                    && rem.as_bytes()[1].is_ascii_digit()
                {
                    let after_sep = &rem[1..];
                    let digits = after_sep.bytes().take_while(u8::is_ascii_digit).count();
                    nsec = parse_go_nanos(after_sep, digits);
                    rem = &after_sep[digits..];
                }
            }
            GoTimeChunk::TzName => {
                let len = rem.bytes().take_while(|b| b.is_ascii_uppercase()).count();
                if !(2..=5).contains(&len) {
                    return Err(err());
                }
                let abbr = &rem[..len];
                tz_name = Some(abbr.to_string());
                offset_secs = match abbr {
                    "UTC" | "GMT" => 0,
                    _ => 0,
                };
                has_explicit_tz = true;
                rem = &rem[len..];
            }
            GoTimeChunk::ISO8601ColonSecTz => {
                let (o, n, r) = parse_go_tz(rem, true, true, true, true).ok_or_else(err)?;
                offset_secs = o;
                tz_name = n;
                has_explicit_tz = true;
                rem = r;
            }
            GoTimeChunk::ISO8601ColonTz => {
                let (o, n, r) = parse_go_tz(rem, true, true, true, false).ok_or_else(err)?;
                offset_secs = o;
                tz_name = n;
                has_explicit_tz = true;
                rem = r;
            }
            GoTimeChunk::ISO8601SecTz => {
                let (o, n, r) = parse_go_tz(rem, true, false, true, true).ok_or_else(err)?;
                offset_secs = o;
                tz_name = n;
                has_explicit_tz = true;
                rem = r;
            }
            GoTimeChunk::ISO8601Tz => {
                let (o, n, r) = parse_go_tz(rem, true, false, true, false).ok_or_else(err)?;
                offset_secs = o;
                tz_name = n;
                has_explicit_tz = true;
                rem = r;
            }
            GoTimeChunk::ISO8601ShortTz => {
                let (o, n, r) = parse_go_tz(rem, true, false, false, false).ok_or_else(err)?;
                offset_secs = o;
                tz_name = n;
                has_explicit_tz = true;
                rem = r;
            }
            GoTimeChunk::NumColonSecTz => {
                let (o, n, r) = parse_go_tz(rem, false, true, true, true).ok_or_else(err)?;
                offset_secs = o;
                tz_name = n;
                has_explicit_tz = true;
                rem = r;
            }
            GoTimeChunk::NumColonTz => {
                let (o, n, r) = parse_go_tz(rem, false, true, true, false).ok_or_else(err)?;
                offset_secs = o;
                tz_name = n;
                has_explicit_tz = true;
                rem = r;
            }
            GoTimeChunk::NumSecTz => {
                let (o, n, r) = parse_go_tz(rem, false, false, true, true).ok_or_else(err)?;
                offset_secs = o;
                tz_name = n;
                has_explicit_tz = true;
                rem = r;
            }
            GoTimeChunk::NumTz => {
                let (o, n, r) = parse_go_tz(rem, false, false, true, false).ok_or_else(err)?;
                offset_secs = o;
                tz_name = n;
                has_explicit_tz = true;
                rem = r;
            }
            GoTimeChunk::NumShortTz => {
                let (o, n, r) = parse_go_tz(rem, false, false, false, false).ok_or_else(err)?;
                offset_secs = o;
                tz_name = n;
                has_explicit_tz = true;
                rem = r;
            }
        }
    }
    if !rem.is_empty() {
        return Err(err());
    }
    if is_12h {
        if let Some(is_pm) = pm {
            hour = match (hour, is_pm) {
                (12, false) => 0,
                (12, true) => 12,
                (h, true) => h + 12,
                (h, false) => h,
            };
        }
    }
    let (final_month, final_day) = if let Some(yd) = yday {
        let ordinal_date = NaiveDate::from_yo_opt(year, yd).ok_or_else(err)?;
        if let Some(m) = month {
            if ordinal_date.month() != m {
                return Err(err());
            }
        }
        if let Some(d) = day {
            if ordinal_date.day() != d {
                return Err(err());
            }
        }
        (ordinal_date.month(), ordinal_date.day())
    } else {
        (month.unwrap_or(1), day.unwrap_or(1))
    };
    let date = NaiveDate::from_ymd_opt(year, final_month, final_day).ok_or_else(err)?;
    let ndt = date
        .and_hms_nano_opt(hour, min, sec, nsec)
        .ok_or_else(err)?;
    let offset = FixedOffset::east_opt(offset_secs).ok_or_else(err)?;
    let dt = offset.from_local_datetime(&ndt).single().ok_or_else(err)?;
    Ok(TemplateTime {
        dt,
        tz_name: if has_explicit_tz {
            tz_name
        } else {
            Some("UTC".into())
        },
    })
}

fn parse_time_value(s: &str) -> Option<TemplateTime> {
    DateTime::parse_from_rfc3339(s).ok().map(|dt| {
        let tz_name = if s.ends_with('Z') || s.ends_with('z') {
            Some("UTC".into())
        } else {
            None
        };
        TemplateTime { dt, tz_name }
    })
}

pub fn grafana_explore_url(
    grafana_url: &str,
    datasource: &str,
    from: &str,
    to: &str,
    expr: &str,
) -> String {
    // Go's encoding/json emits struct fields in declaration order: range,
    // then queries; each query datasource, expr, instant, range, refId.
    let quote = |s: &str| serde_json::to_string(s).unwrap_or_else(|_| "\"\"".to_string());
    let params = format!(
        "{{\"range\":{{\"from\":{},\"to\":{}}},\"queries\":[{{\"datasource\":{{\"type\":\"prometheus\",\"uid\":{}}},\"expr\":{},\"instant\":false,\"range\":true,\"refId\":\"A\"}}]}}",
        quote(from),
        quote(to),
        quote(datasource),
        quote(expr),
    );
    let encoded = url::form_urlencoded::byte_serialize(params.as_bytes()).collect::<String>();
    format!("{grafana_url}/explore?left={encoded}")
}

pub fn query_from_generator_url(generator_url: &str) -> Result<String, String> {
    let url = url::Url::parse(generator_url)
        .map_err(|e| format!("failed to parse generator URL: {e}"))?;
    url.query_pairs()
        .find(|(key, _)| key == "g0.expr")
        .map(|(_, value)| value.into_owned())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "query not found in the generator URL".to_string())
}

#[derive(Clone)]
pub struct Template {
    templates: HashMap<String, Vec<SpannedNode>>,
    user: String,
    pub external_url: String,
    pub path_prefix: String,
}

impl Template {
    pub fn new(user: &str) -> Result<Self, TemplateError> {
        let mut template = Self {
            templates: HashMap::new(),
            user: user.to_string(),
            external_url: String::new(),
            path_prefix: String::new(),
        };
        template.parse(DEFAULT_TEMPLATE)?;
        template.parse(EMAIL_TEMPLATE)?;
        Ok(template)
    }

    pub fn parse(&mut self, source: &str) -> Result<(), TemplateError> {
        let parsed = parse_template(source).map_err(TemplateError::Parse)?;
        for (name, body) in parsed {
            // F61: Go text/template/template.go:227-235 preserves an existing
            // non-empty definition when a later file defines an empty template
            // with the same name.
            if let Some(existing) = self.templates.get(&name) {
                if !is_empty_tree(existing) && is_empty_tree(&body) {
                    continue;
                }
            }
            self.templates.insert(name, body);
        }
        Ok(())
    }

    fn execute_inline_with_resolver(
        &self,
        source: &str,
        root: Value,
        html: bool,
        depth: usize,
        max_depth: usize,
        resolver: &mut RouteLabelResolver,
    ) -> Result<String, TemplateError> {
        if source.is_empty() {
            return Ok(String::new());
        }
        if depth > max_depth {
            return Err(TemplateError::Render(
                "template nesting depth exceeded".into(),
            ));
        }
        let parsed = parse_template_with_limit(source, max_depth)
            .map_err(|e| TemplateError::Parse(e.msg))?;
        let nodes = parsed.defines.get("").cloned().unwrap_or_default();
        // F22/F24: Keep inline-defined named/block templates in an invocation-local
        // overlay (preserving existing non-empty templates against empty redefinitions).
        let mut overrides = HashMap::new();
        for (name, body) in parsed.defines {
            if name.is_empty() {
                continue;
            }
            if let Some(existing) = self.templates.get(&name) {
                if !is_empty_tree(existing) && is_empty_tree(&body) {
                    continue;
                }
            }
            overrides.insert(name, body);
        }
        let mut ctx = RenderContext::new(self, &overrides, root, html, depth, max_depth, resolver);
        ctx.render_nodes(&nodes).map_err(TemplateError::Render)
    }

    pub fn execute_text_string(&self, text: &str, data: &Data) -> Result<String, TemplateError> {
        if text.is_empty() {
            return Ok(String::new());
        }
        let mut resolver = RouteLabelResolver::from_data(data);
        let root = Value::Data(Box::new(data.clone()));
        self.execute_inline_with_resolver(text, root, false, 0, MAX_PARSE_DEPTH, &mut resolver)
    }

    pub fn execute_html_string(&self, html: &str, data: &Data) -> Result<String, TemplateError> {
        if html.is_empty() {
            return Ok(String::new());
        }
        let mut resolver = RouteLabelResolver::from_data(data);
        let root = Value::Data(Box::new(data.clone()));
        self.execute_inline_with_resolver(html, root, true, 0, MAX_PARSE_DEPTH, &mut resolver)
    }

    pub fn execute_template(&self, name: &str, data: &Data) -> Result<String, TemplateError> {
        let body = self
            .templates
            .get(name)
            .ok_or_else(|| TemplateError::NotDefined(name.to_string()))?;
        let mut resolver = RouteLabelResolver::from_data(data);
        let empty = HashMap::new();
        let root = Value::Data(Box::new(data.clone()));
        let mut ctx =
            RenderContext::new(self, &empty, root, false, 0, MAX_PARSE_DEPTH, &mut resolver);
        ctx.render_nodes(body).map_err(TemplateError::Render)
    }

    pub fn execute_html_template(&self, name: &str, data: &Data) -> Result<String, TemplateError> {
        let body = self
            .templates
            .get(name)
            .ok_or_else(|| TemplateError::NotDefined(name.to_string()))?;
        let mut resolver = RouteLabelResolver::from_data(data);
        let empty = HashMap::new();
        let root = Value::Data(Box::new(data.clone()));
        let mut ctx =
            RenderContext::new(self, &empty, root, true, 0, MAX_PARSE_DEPTH, &mut resolver);
        ctx.render_nodes(body).map_err(TemplateError::Render)
    }

    pub fn data(
        &self,
        receiver: &str,
        group_labels: &BTreeMap<String, String>,
        route_labels: &BTreeMap<String, String>,
        notification_reason: &str,
        alerts: &[Alert],
    ) -> Data {
        let mut data = Data {
            receiver: crate::util::go_quote_meta(receiver),
            status: if alerts.iter().any(|a| a.status == "firing") {
                "firing".into()
            } else {
                "resolved".into()
            },
            alerts: Alerts(alerts.to_vec()),
            notification_reason: notification_reason.into(),
            group_labels: KV(group_labels.clone()),
            common_labels: KV::default(),
            common_annotations: KV::default(),
            route_labels: KV(route_labels.clone()),
            external_url: self.external_url.clone(),
            route_labels_rendered: false,
        };
        if let Some(first) = alerts.first() {
            let mut labels = first.labels.clone();
            let mut annotations = first.annotations.clone();
            for alert in &alerts[1..] {
                if labels.is_empty() && annotations.is_empty() {
                    break;
                }
                labels.0.retain(|k, v| alert.labels.0.get(k) == Some(v));
                annotations
                    .0
                    .retain(|k, v| alert.annotations.0.get(k) == Some(v));
            }
            data.common_labels = labels;
            data.common_annotations = annotations;
        }
        data
    }

    pub fn route_label(&self, data: Option<&Data>, name: &str) -> Result<String, String> {
        let Some(data) = data else {
            return Ok(String::new());
        };
        let mut resolver = RouteLabelResolver::from_data(data);
        let empty = HashMap::new();
        let root = Value::Data(Box::new(data.clone()));
        let mut ctx =
            RenderContext::new(self, &empty, root, false, 0, MAX_PARSE_DEPTH, &mut resolver);
        ctx.resolve_route_label(name, 0)
    }
}

pub fn load_templates(
    tmpls: &[crate::alertspb::TemplateDesc],
    user: &str,
) -> Result<Template, TemplateError> {
    let mut template = Template::new(user)?;
    for tmpl in tmpls {
        template.parse(&tmpl.body)?;
    }
    Ok(template)
}

pub fn validate_template_filename(filename: &str) -> Result<(), String> {
    crate::api::validate_template_filename(filename)
}

pub fn safe_template_filepath(dir: &Path, template_name: &str) -> Result<PathBuf, String> {
    let container = if dir.is_absolute() {
        dir.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| e.to_string())?
            .join(dir)
    };
    let container = normalize_path(&container);
    let actual = normalize_path(&container.join(template_name));
    if actual == container {
        return Err(format!("invalid template name {template_name:?}"));
    }
    if !actual.starts_with(&container) {
        return Err(format!(
            "invalid template name {template_name:?}: the template filepath is escaping the per-tenant local directory"
        ));
    }
    Ok(actual)
}

fn normalize_path(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for component in path.components() {
        match component {
            std::path::Component::ParentDir => {
                out.pop();
            }
            std::path::Component::CurDir => {}
            other => out.push(other.as_os_str()),
        }
    }
    out
}

pub fn store_template_file(path: &Path, content: &str) -> Result<bool, String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent).map_err(|e| {
            format!("unable to create Alertmanager templates directory {parent:?}: {e}")
        })?;
    }
    match std::fs::read_to_string(path) {
        Ok(existing) if existing == content => return Ok(false),
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.to_string()),
    }
    std::fs::write(path, content)
        .map_err(|e| format!("unable to create Alertmanager template file {path:?}: {e}"))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_data(template: &Template) -> Data {
        let mut data = template.data(
            "receiver",
            &BTreeMap::new(),
            &BTreeMap::new(),
            "",
            &[Alert {
                status: "firing".into(),
                labels: KV::default(),
                annotations: KV::default(),
                starts_at: DateTime::<Utc>::UNIX_EPOCH,
                ends_at: DateTime::<Utc>::UNIX_EPOCH,
                generator_url: "http://localhost:9090".into(),
                fingerprint: "abc".into(),
            }],
        );
        data.external_url = "http://localhost:9090".into();
        data
    }

    // Upstream: pkg/alertmanager/alertmanager_template_test.go::Test_withCustomFunctions
    #[test]
    fn test_with_custom_functions() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        assert_eq!(
            template
                .execute_text_string("{{ tenantID }}", &data)
                .unwrap(),
            "test"
        );

        let mut data = test_data(&template);
        data.alerts.0[0].generator_url = "http://localhost:9090/graph?g0.expr=sum%20by%20(foo)(rate(bar%7Bfoo%3D%22bar%22%7D%5B3m%5D))".into();
        assert_eq!(
            template
                .execute_text_string(
                    "{{ queryFromGeneratorURL (index .Alerts 0).GeneratorURL }}",
                    &data
                )
                .unwrap(),
            "sum by (foo)(rate(bar{foo=\"bar\"}[3m]))"
        );

        let mut data = test_data(&template);
        data.alerts.0[0].generator_url = "http://localhost:9090?foo=bar".into();
        let err = template
            .execute_text_string(
                "{{ queryFromGeneratorURL (index .Alerts 0).GeneratorURL }}",
                &data,
            )
            .unwrap_err();
        assert!(err
            .to_string()
            .contains("query not found in the generator URL"));

        let mut data = test_data(&template);
        data.alerts.0[0].generator_url = "http://localhost:9090-g0.expr=up{foo=bar}".into();
        let err = template
            .execute_text_string(
                "{{ queryFromGeneratorURL (index .Alerts 0).GeneratorURL }}",
                &data,
            )
            .unwrap_err();
        assert!(err.to_string().contains("failed to parse generator URL"));

        let out = template.execute_text_string(
            "{{ grafanaExploreURL \"https://foo.bar\" \"test_datasoruce\" \"now-12h\" \"now\" \"up{foo!=\\\"bar\\\"}\" }}",
            &test_data(&template),
        ).unwrap();
        let expected_json = r#"{"range":{"from":"now-12h","to":"now"},"queries":[{"datasource":{"type":"prometheus","uid":"test_datasoruce"},"expr":"up{foo!=\"bar\"}","instant":false,"range":true,"refId":"A"}]}"#;
        assert_eq!(
            out,
            format!(
                "https://foo.bar/explore?left={}",
                url::form_urlencoded::byte_serialize(expected_json.as_bytes()).collect::<String>()
            )
        );
    }

    // Upstream: pkg/alertmanager/alertmanager_template_test.go::Test_loadTemplates
    #[test]
    fn test_load_templates() {
        let loaded = vec![crate::alertspb::TemplateDesc {
            filename: "test_0".into(),
            body: "\n{{ define \"my_tmpl_1\" }}My Template 1{{ end }}\n".into(),
        }];
        let template = load_templates(&loaded, "test").unwrap();
        let data = test_data(&template);
        assert_eq!(
            template.execute_template("my_tmpl_1", &data).unwrap(),
            "My Template 1"
        );
        assert!(template
            .execute_template("does_not_exist", &data)
            .unwrap_err()
            .to_string()
            .contains("not defined"));

        let out = template
            .execute_template("discord.default.message", &data)
            .unwrap();
        assert!(out.contains("Alerts Firing:"));
        assert!(out.contains("Labels:"));
        assert!(out.contains("Annotations:"));
        assert!(out.contains("Source: http://localhost:9090"));

        let out = template
            .execute_html_template("email.default.html", &data)
            .unwrap();
        assert!(out.contains("DOCTYPE html"));
    }

    #[test]
    fn kv_helpers_match_alertmanager_order() {
        let mut kv = KV::default();
        kv.insert("job", "api");
        kv.insert("alertname", "High");
        kv.insert("instance", "a");
        let pairs = kv.sorted_pairs();
        assert_eq!(pairs.0[0].name, "alertname");
        assert_eq!(pairs.names().0, vec!["alertname", "instance", "job"]);
        assert_eq!(pairs.values().0, vec!["High", "a", "api"]);
        assert_eq!(kv.remove(&["job".into()]).0.len(), 2);
        assert_eq!(pairs.to_string(), "alertname=High, instance=a, job=api");
    }

    #[test]
    fn default_templates_render_with_common_labels_exceeding_group_labels() {
        let template = Template::new("test").unwrap();
        let mut group_labels = BTreeMap::new();
        group_labels.insert("grouplabelkey1".into(), "grouplabelvalue1".into());
        group_labels.insert("grouplabelkey2".into(), "grouplabelvalue2".into());
        let mut common_labels = BTreeMap::new();
        common_labels.insert("alertname".into(), "AlertNameExample".into());
        common_labels.insert("customer".into(), "testing_purpose".into());
        common_labels.insert("environment".into(), "lab".into());
        let data = Data {
            receiver: "receiver".into(),
            status: "alertstatus".into(),
            alerts: Alerts(vec![Alert {
                status: "alertstatus".into(),
                labels: KV(BTreeMap::from([
                    ("alertname".into(), "AlertNameExample".into()),
                    ("customer".into(), "testing_purpose".into()),
                    ("environment".into(), "lab".into()),
                    ("severity".into(), "warning".into()),
                ])),
                annotations: KV(BTreeMap::from([(
                    "description".into(),
                    "blablablabla".into(),
                )])),
                starts_at: DateTime::parse_from_rfc3339("2024-02-07T09:00:51.0982886+01:00")
                    .unwrap()
                    .with_timezone(&Utc),
                ends_at: DateTime::parse_from_rfc3339("2024-02-07T09:10:51.0982886+01:00")
                    .unwrap()
                    .with_timezone(&Utc),
                generator_url: "https://localhost/graph?g0.expr=up".into(),
                fingerprint: "fingerprint2".into(),
            }]),
            notification_reason: String::new(),
            group_labels: KV(group_labels),
            common_labels: KV(common_labels),
            common_annotations: KV(BTreeMap::from([
                (
                    "commonannotationkey1".into(),
                    "commonannotationvalue1".into(),
                ),
                (
                    "commonannotationkey2".into(),
                    "commonannotationvalue2".into(),
                ),
            ])),
            route_labels: KV::default(),
            external_url: "https://example.com".into(),
            route_labels_rendered: false,
        };
        let want = "[ALERTSTATUS] grouplabelvalue1 grouplabelvalue2 (AlertNameExample testing_purpose lab)";
        assert_eq!(
            template
                .execute_text_string(r#"{{ template "email.default.subject" . }}"#, &data)
                .unwrap(),
            want
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ template "slack.default.title" . }}"#, &data)
                .unwrap(),
            want
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ template "__subject" . }}"#, &data)
                .unwrap(),
            want
        );
        // Verify Remove actually strips overlapping group keys (F53) and also test
        // variable-receiver and piped-method forms.
        let mut overlap = data.clone();
        overlap
            .common_labels
            .insert("grouplabelkey1", "grouplabelvalue1");
        overlap
            .common_labels
            .insert("grouplabelkey2", "grouplabelvalue2");
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ with .CommonLabels.Remove .GroupLabels.Names }}{{ .Values | join "," }}{{ end }}"#,
                    &overlap
                )
                .unwrap(),
            "AlertNameExample,testing_purpose,lab"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ $cl := .CommonLabels }}{{ $gl := .GroupLabels.Names }}{{ ($cl.Remove $gl).Values | join "," }}"#,
                    &overlap
                )
                .unwrap(),
            "AlertNameExample,testing_purpose,lab"
        );
        // F62: assert Go-supported piped method call directly (no fallback expression).
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ with (.GroupLabels.Names | .CommonLabels.Remove) }}{{ .Values | join "," }}{{ end }}"#,
                    &overlap,
                )
                .unwrap(),
            "AlertNameExample,testing_purpose,lab"
        );
    }

    #[test]
    fn validate_template_source_rejects_unclosed_actions_and_unknown_functions() {
        let err = validate_template_source("bad.tmpl", "{{ if .Broken").unwrap_err();
        assert_eq!(err, "template: bad.tmpl:1: unclosed action");
        // Missing end must emit Go's exact unexpected EOF diagnostic (F47/F48).
        let err = validate_template_source("bad.tmpl", "{{ if .Status }}missing end").unwrap_err();
        assert_eq!(err, "template: bad.tmpl:1: unexpected EOF");
        // Multiline unknown function inside a named definition reports actual line number.
        let multiline = "\n{{ define \"first\" }}\nok\n{{ end }}\n{{ define \"second\" }}\n{{ bogusHelper .Status }}\n{{ end }}";
        let err = validate_template_source("multi.tmpl", multiline).unwrap_err();
        assert_eq!(
            err,
            r#"template: multi.tmpl:6: function "bogusHelper" not defined"#
        );
        // F20/F59/F63: earlier semantic error MUST be reported BEFORE a later lexical/syntax error.
        let err =
            validate_template_source("ord.tmpl", "{{ earlyUnknown }} {{ if .Unclosed").unwrap_err();
        assert_eq!(
            err,
            r#"template: ord.tmpl:1: function "earlyUnknown" not defined"#
        );
        // Same-line competing errors: top-level action before define reports top-level first,
        // and define before top-level reports define first.
        let err = validate_template_source(
            "same1.tmpl",
            r#"{{ firstBad }}{{ define "x" }}{{ secondBad }}{{ end }}"#,
        )
        .unwrap_err();
        assert_eq!(
            err,
            r#"template: same1.tmpl:1: function "firstBad" not defined"#
        );
        let err = validate_template_source(
            "same2.tmpl",
            r#"{{ define "x" }}{{ firstDefBad }}{{ end }}{{ secondTopBad }}"#,
        )
        .unwrap_err();
        assert_eq!(
            err,
            r#"template: same2.tmpl:1: function "firstDefBad" not defined"#
        );
        // Multiline action reports the offending token's line (line 2), not opening delimiter's line (line 1).
        let err =
            validate_template_source("ml.tmpl", "{{ .Status |\n  multilineUnknown }}").unwrap_err();
        assert_eq!(
            err,
            r#"template: ml.tmpl:2: function "multilineUnknown" not defined"#
        );
        // Unknown function in non-alertmanager ruler namespace must be rejected (F19).
        for rejected in [
            "{{ humanize1024 10 }}",
            "{{ stripPort .Status }}",
            "{{ __index .Status }}",
        ] {
            assert!(
                validate_template_source("ruler.tmpl", rejected).is_err(),
                "expected {rejected} to be rejected"
            );
        }
        assert!(validate_template_source(
            "ok.tmpl",
            r#"{{ define "x" }}{{ .Status | toUpper }}{{ end }}"#
        )
        .is_ok());
    }

    #[test]
    fn template_parser_bounds_deep_nesting_without_stack_overflow() {
        // Rendering a template at MAX_PARSE_DEPTH needs about 2 MiB of stack in unoptimized test
        // builds (under 256 KiB in release), right at libtest's 2 MiB default thread stack, so
        // run it on a thread with an explicit stack.
        std::thread::Builder::new()
            .stack_size(8 << 20)
            .spawn(deep_nesting_bounds_body)
            .unwrap()
            .join()
            .unwrap();
    }

    fn deep_nesting_bounds_body() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);

        // F25: pin exact contractual boundary MAX_PARSE_DEPTH = 128 on BOTH sides (accepted + rendered vs rejected).
        let ok_parens = format!(
            "{{{{ {}1{} }}}}",
            "(".repeat(MAX_PARSE_DEPTH),
            ")".repeat(MAX_PARSE_DEPTH)
        );
        assert!(validate_template_source("ok_parens.tmpl", &ok_parens).is_ok());
        assert_eq!(
            template.execute_text_string(&ok_parens, &data).unwrap(),
            "1"
        );
        let bad_parens = format!(
            "{{{{ {}1{} }}}}",
            "(".repeat(MAX_PARSE_DEPTH + 1),
            ")".repeat(MAX_PARSE_DEPTH + 1)
        );
        let err = validate_template_source("bad_parens.tmpl", &bad_parens).unwrap_err();
        assert!(err.contains("nesting depth"), "{err}");

        let ok_blocks = format!(
            "{}ok{}",
            "{{ if .Status }}".repeat(MAX_PARSE_DEPTH),
            "{{ end }}".repeat(MAX_PARSE_DEPTH)
        );
        assert!(validate_template_source("ok_blocks.tmpl", &ok_blocks).is_ok());
        assert_eq!(
            template.execute_text_string(&ok_blocks, &data).unwrap(),
            "ok"
        );
        let bad_blocks = format!(
            "{}ok{}",
            "{{ if .Status }}".repeat(MAX_PARSE_DEPTH + 1),
            "{{ end }}".repeat(MAX_PARSE_DEPTH + 1)
        );
        let err = validate_template_source("bad_blocks.tmpl", &bad_blocks).unwrap_err();
        assert!(err.contains("nesting depth"), "{err}");

        // F1: long pipelines and postfix field chains are represented flat (never stack-overflow on clone/eval/drop).
        let long_pipe = format!("{{{{ \"hi\"{} }}}}", " | toUpper".repeat(500));
        assert!(validate_template_source("pipe.tmpl", &long_pipe).is_ok());
        assert_eq!(
            template.execute_text_string(&long_pipe, &data).unwrap(),
            "HI"
        );

        // F25: independently exercise validator depth guard and renderer depth guard with a small budget (3).
        let depth3 = "{{ if true }}{{ if true }}{{ if true }}ok{{ end }}{{ end }}{{ end }}";
        let depth4 = "{{ if true }}{{ if true }}{{ if true }}{{ if true }}ok{{ end }}{{ end }}{{ end }}{{ end }}";
        let parsed3 = parse_template_with_limit(depth3, 10).unwrap();
        let parsed4 = parse_template_with_limit(depth4, 10).unwrap();
        let mut v3 = vec!["$".to_string()];
        assert!(validate_nodes_with_limit(&parsed3.defines[""], &mut v3, 0, 3).is_ok());
        let mut v4 = vec!["$".to_string()];
        assert!(
            validate_nodes_with_limit(&parsed4.defines[""], &mut v4, 0, 3)
                .unwrap_err()
                .msg
                .contains("nesting depth")
        );

        let empty = HashMap::new();
        let mut r3 = RouteLabelResolver::from_data(&data);
        let mut ctx3 = RenderContext::new(
            &template,
            &empty,
            Value::Data(Box::new(data.clone())),
            false,
            0,
            3,
            &mut r3,
        );
        assert_eq!(ctx3.render_nodes(&parsed3.defines[""]).unwrap(), "ok");
        let mut r4 = RouteLabelResolver::from_data(&data);
        let mut ctx4 = RenderContext::new(
            &template,
            &empty,
            Value::Data(Box::new(data.clone())),
            false,
            0,
            3,
            &mut r4,
        );
        assert!(ctx4
            .render_nodes(&parsed4.defines[""])
            .unwrap_err()
            .contains("nesting depth"));

        // Expression eval depth guard independently exercised with small budget.
        let nested_call =
            parse_template_with_limit("{{ toUpper (toUpper (toUpper \"a\")) }}", 10).unwrap();
        let mut r_ok = RouteLabelResolver::from_data(&data);
        let mut ctx_ok = RenderContext::new(
            &template,
            &empty,
            Value::Data(Box::new(data.clone())),
            false,
            0,
            4,
            &mut r_ok,
        );
        assert_eq!(ctx_ok.render_nodes(&nested_call.defines[""]).unwrap(), "A");
        let mut r_fail = RouteLabelResolver::from_data(&data);
        let mut ctx_fail = RenderContext::new(
            &template,
            &empty,
            Value::Data(Box::new(data)),
            false,
            0,
            2,
            &mut r_fail,
        );
        assert!(ctx_fail
            .render_nodes(&nested_call.defines[""])
            .unwrap_err()
            .contains("nesting depth"));
    }

    #[test]
    fn template_supports_go_root_var_control_decls_break_continue_and_date_funcs() {
        // Valid Go syntax accepted at admission (F2 & F19).
        for src in [
            r#"{{ template "__subject" $ }}"#,
            r#"{{ if $a := .Alerts }}{{ len $a }}{{ end }}"#,
            r#"{{ range $i, $a := .Alerts }}{{ if eq $i 1 }}{{ break }}{{ end }}{{ continue }}{{ end }}"#,
            r#"{{ toDate "2006-01-02" "2024-05-06" }}"#,
            r#"{{ mustToDate "2006-01-02" "2024-05-06" }}"#,
            r#"{{ slice .Alerts 0 1 }}"#,
            r#"{{/* valid comment */}}ok"#,
            r#"{{ block "blk" . }}hi{{ end }}"#,
        ] {
            assert!(
                validate_template_source("valid.tmpl", src).is_ok(),
                "expected valid template to pass: {src} -> {:?}",
                validate_template_source("valid.tmpl", src)
            );
        }

        // Execution tests for root $, if decl, break/continue, toDate, mustToDate, slice.
        let template = Template::new("test").unwrap();
        let mut data = test_data(&template);
        data.alerts = Alerts(vec![
            Alert {
                status: "firing".into(),
                labels: KV(BTreeMap::from([("alertname".into(), "A".into())])),
                ..Default::default()
            },
            Alert {
                status: "firing".into(),
                labels: KV(BTreeMap::from([("alertname".into(), "B".into())])),
                ..Default::default()
            },
            Alert {
                status: "firing".into(),
                labels: KV(BTreeMap::from([("alertname".into(), "C".into())])),
                ..Default::default()
            },
            // F65: 4th alert ensures breaking at index 2 is distinguishable from continue!
            Alert {
                status: "firing".into(),
                labels: KV(BTreeMap::from([("alertname".into(), "D".into())])),
                ..Default::default()
            },
        ]);
        data.common_labels = KV(BTreeMap::from([
            ("alertname".into(), "HighCPU".into()),
            ("env".into(), "prod".into()),
        ]));
        assert_eq!(
            template
                .execute_text_string(r#"{{ with .Alerts }}{{ $.Status }}{{ end }}"#, &data)
                .unwrap(),
            "firing"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ if $a := .Alerts }}{{ len $a }}{{ end }}"#, &data)
                .unwrap(),
            "4"
        );
        // F65: skip index 0 (A), emit index 1 (B), break at index 2 (skipping BOTH C and D).
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ range $i, $a := .Alerts }}{{ if eq $i 0 }}{{ continue }}{{ end }}{{ if eq $i 2 }}{{ break }}{{ end }}{{ $a.Labels.alertname }}{{ end }}"#,
                    &data
                )
                .unwrap(),
            "B"
        );

        // F15: else with chains, raw-string template names, and declarations in block/template pipelines.
        for src in [
            r#"{{ with "" }}a{{ else with .Status }}b={{ . }}{{ else }}c{{ end }}"#,
            "{{ define `raw_name` }}hello {{ . }}{{ end }}{{ template `raw_name` .Status }}",
            "{{ block `raw_blk` $s := .Status }}blk={{ . }}|root={{ $ }}{{ end }}|after={{ $s }}",
        ] {
            assert!(
                validate_template_source("go_syntax.tmpl", src).is_ok(),
                "expected valid Go template: {src} -> {:?}",
                validate_template_source("go_syntax.tmpl", src)
            );
        }
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ with "" }}a{{ else with .Status }}b={{ . }}{{ else }}c{{ end }}"#,
                    &data
                )
                .unwrap(),
            "b=firing"
        );
        // F22/F64: inline block definitions MUST render their own default body (both text & HTML)
        // and bind both dot and $ to the pipeline argument (not outer root).
        assert_eq!(
            template
                .execute_text_string(
                    "{{ block `inline_blk` $s := .Status }}dot={{ . }},root={{ $ }}{{ end }}|var={{ $s }}",
                    &data
                )
                .unwrap(),
            "dot=firing,root=firing|var=firing"
        );
        assert_eq!(
            template
                .execute_html_string(r#"{{ block "html_blk" "<a>" }}{{ . }}{{ end }}"#, &data)
                .unwrap(),
            "&lt;a&gt;"
        );

        // F17: assignments (=) inside if/with/range mutate outer variable slots!
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ $x := "old" }}{{ if true }}{{ $x = "new" }}{{ end }}{{ $x }}"#,
                    &data
                )
                .unwrap(),
            "new"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ $x := "outer" }}{{ if true }}{{ $x := "shadow" }}{{ $x }}{{ end }}-{{ $x }}"#,
                    &data
                )
                .unwrap(),
            "shadow-outer"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ $acc := "" }}{{ range .Alerts }}{{ $acc = printf "%s%s" $acc .Labels.alertname }}{{ end }}{{ $acc }}"#,
                    &data
                )
                .unwrap(),
            "ABCD"
        );

        // F19: range over KV binds label name & string value, and empty-range else sees bound var.
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ range $k, $v := .CommonLabels }}{{ $k }}={{ $v }};{{ end }}"#,
                    &data
                )
                .unwrap(),
            "alertname=HighCPU;env=prod;"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ range $v := .CommonLabels }}{{ $v }};{{ end }}"#,
                    &data
                )
                .unwrap(),
            "HighCPU;prod;"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ range $v := .CommonAnnotations }}hit{{ else }}empty={{ len $v }}{{ end }}"#,
                    &data
                )
                .unwrap(),
            "empty=0"
        );

        // F21/F60: time-only layout, fractional seconds, and preserved numeric offset in toDate/mustToDate/date/tz.
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "2006-01-02" (toDate "2006-01-02" "2024-05-06") }}"#,
                    &data
                )
                .unwrap(),
            "2024-05-06"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "2006-01-02" (mustToDate "2006-01-02" "2024-05-06") }}"#,
                    &data
                )
                .unwrap(),
            "2024-05-06"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ date "15:04" (mustToDate "15:04" "13:45") }}"#, &data)
                .unwrap(),
            "13:45"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "15:04:05.000 -07:00" (mustToDate "2006-01-02T15:04:05.999999999Z07:00" "2024-05-06T14:30:05.25+02:00") }}"#,
                    &data
                )
                .unwrap(),
            "14:30:05.250 +02:00"
        );
        // F13: tz uses Go time.LoadLocation (rejects numeric offsets) and preserves active zone abbreviation across DST.
        assert!(template
            .execute_text_string(
                r#"{{ date "15:04 -07:00" (tz "+02:00" (mustToDate "2006-01-02T15:04:05Z07:00" "2024-05-06T12:00:00Z")) }}"#,
                &data
            )
            .is_err());
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "15:04 MST -07:00" (tz "America/New_York" (mustToDate "2006-01-02T15:04:05Z07:00" "2024-01-15T12:00:00Z")) }}"#,
                    &data
                )
                .unwrap(),
            "07:00 EST -05:00"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "15:04 MST -07:00" (tz "America/New_York" (mustToDate "2006-01-02T15:04:05Z07:00" "2024-07-15T12:00:00Z")) }}"#,
                    &data
                )
                .unwrap(),
            "08:00 EDT -04:00"
        );
        // F18: Go ordinal-day tokens (002 / __2) and variable fractional precision independent of layout width.
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "2006-01-02 002 __2" (mustToDate "2006-002" "2024-060") }}"#,
                    &data
                )
                .unwrap(),
            "2024-02-29 060  60"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "2006-01-02" (mustToDate "2006-__2" "2024-  5") }}"#,
                    &data
                )
                .unwrap(),
            "2024-01-05"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "15:04:05.000000" (mustToDate "15:04:05.999" "10:20:30.123456") }}"#,
                    &data
                )
                .unwrap(),
            "10:20:30.123456"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "15:04:05.000000000" (mustToDate "15:04:05" "10:20:30,123456789999") }}"#,
                    &data
                )
                .unwrap(),
            "10:20:30.123456789"
        );
        assert!(template
            .execute_text_string(r#"{{ mustToDate "2006-01-02" "not-a-date" }}"#, &data)
            .is_err());
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "2006" (toDate "2006-01-02" "not-a-date") }}"#,
                    &data
                )
                .unwrap(),
            "0001"
        );

        // F11/F12: byte-preserving intermediate string slices + capacity-preserving 2/3-index collection slices.
        assert_eq!(
            template
                .execute_text_string(r#"{{ slice "é" 0 2 }}"#, &data)
                .unwrap(),
            "é"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ len (slice "é" 0 1) }}"#, &data)
                .unwrap(),
            "1"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ index (slice "é" 0 1) 0 }}"#, &data)
                .unwrap(),
            "195"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ base64encode (slice "é" 0 1) }}"#, &data)
                .unwrap(),
            "ww=="
        );
        assert!(template
            .execute_text_string(r#"{{ slice "abc" 0 1 2 }}"#, &data)
            .is_err());
        assert!(template
            .execute_text_string(r#"{{ slice .Alerts 0 3 2 }}"#, &data)
            .is_err());
        assert_eq!(
            template
                .execute_text_string(r#"{{ len (slice (slice .Alerts 0 1 3) 0 3) }}"#, &data)
                .unwrap(),
            "3"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ range (slice (slice .Alerts 1 2) 0 2) }}{{ .Labels.alertname }}{{ end }}"#,
                    &data
                )
                .unwrap(),
            "BC"
        );
        assert!(template
            .execute_text_string(r#"{{ slice (slice .Alerts 0 1 2) 0 3 }}"#, &data)
            .is_err());
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ range (slice .Alerts 1 3) }}{{ .Labels.alertname }}{{ end }}"#,
                    &data
                )
                .unwrap(),
            "BC"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ range (slice .Alerts 1 3 3) }}{{ .Labels.alertname }}{{ end }}"#,
                    &data
                )
                .unwrap(),
            "BC"
        );
        // F10: parenthesized control pipelines (if/else if/with/else with/range) pass admission and render.
        for src in [
            r#"{{if(eq .Status "firing")}}yes{{end}}"#,
            r#"{{if(eq .Status "resolved")}}no{{else if(eq .Status "firing")}}yes{{end}}"#,
            r#"{{with(.CommonLabels)}}ok{{end}}"#,
            r#"{{with(index .CommonLabels "missing")}}no{{else with(.CommonLabels)}}ok{{end}}"#,
            r#"{{range(.Alerts)}}{{.Labels.alertname}}{{end}}"#,
        ] {
            validate_template_source("paren.tmpl", src)
                .unwrap_or_else(|e| panic!("admission failed for {src}: {e}"));
        }
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{if(eq .Status "resolved")}}no{{else if(eq .Status "firing")}}yes{{end}}|{{range(.Alerts)}}{{.Labels.alertname}}{{end}}"#,
                    &data
                )
                .unwrap(),
            "yes|ABCD"
        );
        // F14: combined expression nesting + acyclic route-label chain enforces shared depth limit.
        let mut chain_data = data.clone();
        chain_data.route_labels = KV(BTreeMap::from([
            (
                "l1".into(),
                r#"{{ print (print (routeLabels "l2")) }}"#.into(),
            ),
            (
                "l2".into(),
                r#"{{ print (print (routeLabels "l3")) }}"#.into(),
            ),
            ("l3".into(), "leaf".into()),
        ]));
        chain_data.route_labels_rendered = false;
        let mut r_tight = RouteLabelResolver::from_data(&chain_data);
        assert!(template
            .execute_inline_with_resolver(
                r#"{{ print (print (routeLabels "l1")) }}"#,
                Value::Data(Box::new(chain_data.clone())),
                false,
                0,
                6,
                &mut r_tight,
            )
            .is_err());
        // F15: route labels evaluated inside a named template invoked with a non-Data argument
        // must still render against top-level notification Data, not the named template's dot.
        let mut root_data = data.clone();
        root_data.receiver = "pagerduty".into();
        root_data.common_labels = KV(BTreeMap::from([("Receiver".into(), "wrong".into())]));
        root_data.route_labels = KV(BTreeMap::from([("owner".into(), "{{ .Receiver }}".into())]));
        root_data.route_labels_rendered = false;
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ define "sub" }}{{ routeLabels "owner" }}{{ end }}{{ template "sub" .CommonLabels }}|{{ routeLabels "owner" }}"#,
                    &root_data
                )
                .unwrap(),
            "pagerduty|pagerduty"
        );

        // F23: cyclic route labels return a cycle error instead of overflowing the stack.
        let mut cyc = data.clone();
        cyc.route_labels = KV(BTreeMap::from([
            ("a".into(), r#"{{ routeLabels "b" }}"#.into()),
            ("b".into(), r#"{{ routeLabels "a" }}"#.into()),
        ]));
        cyc.route_labels_rendered = false;
        let err = template
            .execute_text_string(r#"{{ routeLabels "a" }}"#, &cyc)
            .unwrap_err()
            .to_string();
        assert!(err.contains("route label cycle detected"), "{err}");

        // F61: empty redefinition in a later file preserves existing non-empty template.
        let mut multi = Template::new("test").unwrap();
        multi
            .parse(r#"{{ define "keep" }}working{{ end }}"#)
            .unwrap();
        multi.parse(r#"{{ define "keep" }}{{ end }}"#).unwrap();
        assert_eq!(multi.execute_template("keep", &data).unwrap(), "working");
    }

    #[test]
    fn template_admission_rejects_undefined_vars_invalid_blocks_empty_actions_and_dup_defines() {
        // Undefined variable & lexical scope boundaries (F67).
        let err = validate_template_source("vars.tmpl", "{{ $missing }}").unwrap_err();
        assert_eq!(
            err,
            r#"template: vars.tmpl:1: undefined variable "$missing""#
        );
        let err = validate_template_source(
            "scope.tmpl",
            "{{ if true }}{{ $local := 1 }}{{ end }}\n{{ $local }}",
        )
        .unwrap_err();
        assert_eq!(
            err,
            r#"template: scope.tmpl:2: undefined variable "$local""#
        );
        let err = validate_template_source(
            "defscope.tmpl",
            "{{ $outer := 1 }}{{ define \"d\" }}{{ $outer }}{{ end }}",
        )
        .unwrap_err();
        assert_eq!(
            err,
            r#"template: defscope.tmpl:1: undefined variable "$outer""#
        );

        // F58: Go parse-time allows $x = 1 (registers target at parse time) and fails at runtime.
        assert!(validate_template_source("assign.tmpl", "{{ $x = 1 }}").is_ok());
        let tmpl = Template::new("test").unwrap();
        let data = test_data(&tmpl);
        assert!(tmpl.execute_text_string("{{ $x = 1 }}", &data).is_err());

        // F14: nested define and malformed closing end with extra tokens rejected.
        assert!(validate_template_source(
            "nested_def.tmpl",
            r#"{{ if true }}{{ define "x" }}a{{ end }}{{ end }}"#
        )
        .is_err());
        assert!(
            validate_template_source("bad_end.tmpl", r#"{{ if true }}a{{ end extra }}"#).is_err()
        );
        assert!(validate_template_source(
            "bad_end2.tmpl",
            r#"{{ range .Alerts }}a{{ end extra }}"#
        )
        .is_err());

        // F55: Go comment delimiter strictness ({{ /* */ }} and {{/* */ }} rejected; {{- /* */ -}} accepted).
        assert!(validate_template_source("cmt_ok.tmpl", "a{{- /* comment */ -}}b").is_ok());
        assert!(validate_template_source("cmt_sp1.tmpl", "{{ /* bad */ }}").is_err());
        assert!(validate_template_source("cmt_sp2.tmpl", "{{/* bad */ }}").is_err());
        // Unknown function in block pipeline (F21)
        let err =
            validate_template_source("blk.tmpl", r#"{{ block "x" nonexistent }}text{{ end }}"#)
                .unwrap_err();
        assert_eq!(
            err,
            r#"template: blk.tmpl:1: function "nonexistent" not defined"#
        );
        // Empty action (F21)
        let err = validate_template_source("empty.tmpl", "{{ }}").unwrap_err();
        assert_eq!(err, "template: empty.tmpl:1: missing value for command");
        // Unclosed comment (F22)
        let err = validate_template_source("cmt.tmpl", "{{/* unclosed }}").unwrap_err();
        assert_eq!(err, "template: cmt.tmpl:1: unclosed comment");
        // Duplicate nonempty define (F21)
        let err = validate_template_source(
            "dup.tmpl",
            r#"{{ define "x" }}a{{ end }}{{ define "x" }}b{{ end }}"#,
        )
        .unwrap_err();
        assert!(err.contains("multiple definition of template"), "{err}");
        // Break / continue outside range
        assert!(validate_template_source("brk.tmpl", "{{ break }}").is_err());
        assert!(validate_template_source("cnt.tmpl", "{{ continue }}").is_err());
    }

    #[test]
    fn default_templates_render() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        let subject = template
            .execute_text_string("{{ template \"__subject\" . }}", &data)
            .unwrap();
        assert!(subject.contains("FIRING"));
        assert_eq!(
            template
                .execute_text_string("{{ template \"slack.default.color\" . }}", &data)
                .unwrap(),
            "danger"
        );
        assert!(template
            .execute_text_string("{{ template \"telegram.default.message\" . }}", &data)
            .unwrap()
            .contains("Alerts Firing:"));
    }

    #[test]
    fn functions_and_pipelines_work() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        let cases = [
            ("{{ toUpper \"abc\" }}", "ABC"),
            ("{{ toLower \"ABC\" }}", "abc"),
            ("{{ title \"hello world\" }}", "Hello World"),
            ("{{ join \"-\" (stringSlice \"a\" \"b\") }}", "a-b"),
            ("{{ reReplaceAll \"a\" \"x\" \"aba\" }}", "xbx"),
            ("{{ match \"^a\" \"abc\" }}", "true"),
            ("{{ base64encode \"hi\" }}", "aGk="),
            ("{{ humanizeDuration 65 }}", "1m 5s"),
            ("{{ if gt (len .Alerts) 0 }}yes{{ else }}no{{ end }}", "yes"),
            ("{{ .Alerts.Firing | len }}", "1"),
        ];
        for (source, expected) in cases {
            assert_eq!(
                template.execute_text_string(source, &data).unwrap(),
                expected,
                "{source}"
            );
        }
    }

    #[test]
    fn range_with_and_assignments_work() {
        let template = Template::new("test").unwrap();
        let mut data = test_data(&template);
        data.alerts = Alerts(vec![
            Alert {
                labels: KV(BTreeMap::from([("alertname".into(), "A".into())])),
                ..Default::default()
            },
            Alert {
                labels: KV(BTreeMap::from([("alertname".into(), "B".into())])),
                ..Default::default()
            },
        ]);
        assert_eq!(
            template
                .execute_text_string("{{ range .Alerts }}{{ .Labels.alertname }}{{ end }}", &data)
                .unwrap(),
            "AB"
        );
        assert_eq!(
            template
                .execute_text_string("{{ $x := \"a\" }}{{ $x = \"b\" }}{{ $x }}", &data)
                .unwrap(),
            "b"
        );
        assert!(template
            .execute_text_string("{{ with .CommonLabels }}{{ . }}{{ end }}", &data)
            .unwrap()
            .is_empty());
    }

    #[test]
    fn printf_widths_precisions_and_output_are_bounded() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        let run = |src: &str| template.execute_text_string(src, &data);
        assert_eq!(
            run(r#"{{ printf "%9999999999s|" "x" }}"#).unwrap(),
            "%!(NOVERB)%!(EXTRA string=x)"
        );
        assert_eq!(
            run(r#"{{ printf "ab%.9999999999dcd" 1 }}"#).unwrap(),
            "ab%!(NOVERB)%!(EXTRA int=1)"
        );
        assert_eq!(
            run(r#"{{ printf "%5s|%-5s|%05d|%.3d" "x" "y" 42 7 }}"#).unwrap(),
            "    x|y    |00042|007"
        );
        assert!(run(r#"{{ printf "%5000000s" "x" }}"#).is_err());
        assert!(run(r#"{{ printf "%.5000000f" 1.5 }}"#).is_err());
        let many = "%1000000s".repeat(5);
        let err = run(&format!(r#"{{{{ printf "{many}" "a" "b" "c" "d" "e" }}}}"#)).unwrap_err();
        assert!(err.to_string().contains("exceeds"), "{err}");
        assert_eq!(
            run(r#"{{ len (printf "%1000000s" "x") }}"#).unwrap(),
            "1000000"
        );
    }

    #[test]
    fn printf_float_precision_never_reaches_rusts_formatter_limit() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        let run = |src: &str| template.execute_text_string(src, &data).unwrap();
        for prec in [65_535usize, 65_536, 70_000, 1_000_000] {
            assert_eq!(
                run(&format!(r#"{{{{ len (printf "%.{prec}f" 1.5) }}}}"#)),
                (prec + 2).to_string()
            );
            assert_eq!(
                run(&format!(r#"{{{{ len (printf "%.{prec}e" 1.5) }}}}"#)),
                (prec + 6).to_string()
            );
            assert_eq!(run(&format!(r#"{{{{ printf "%.{prec}g" 1.5 }}}}"#)), "1.5");
        }
        assert!(run(r#"{{ printf "%.1000000f" 0.1 }}"#)
            .starts_with("0.1000000000000000055511151231257827021181583404541015625000"));
    }

    #[test]
    fn printf_budget_covers_literals_diagnostics_and_extra_output() {
        let limit = 8;
        let exact = |fmt: &str, args: &[Value]| printf_bytes_limited(fmt, args, limit);
        assert_eq!(exact("12345678", &[]).unwrap(), b"12345678");
        assert!(exact("123456789", &[]).is_err());
        assert_eq!(exact("1234567%%", &[]).unwrap(), b"1234567%");
        assert!(exact("12345678%%", &[]).is_err());
        assert!(exact("1234%d%%", &[Value::Int(1)]).is_ok());
        assert!(exact("12345678%!", &[]).is_err());
        assert!(exact("123%d", &[]).is_err());
        assert!(exact("12345%", &[]).is_err());
        assert!(exact("1234567%", &[]).is_err());
        assert!(exact("abc", &[Value::Int(1)]).is_err());
        assert_eq!(
            printf_bytes_limited("", &[Value::Int(1)], 20).unwrap(),
            b"%!(EXTRA int=1)"
        );
        assert!(printf_bytes_limited("", &[Value::Int(1)], 14).is_err());
        let big = [Value::String("x".repeat(100))];
        assert!(printf_bytes_limited("", &big, 50).is_err());
        assert!(printf_bytes_limited("%x", &big, 200).is_ok());
        assert!(printf_bytes_limited("%x", &big, 199).is_err());
    }

    #[test]
    fn printf_without_a_format_is_an_error_not_a_panic() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        let err = template
            .execute_text_string("{{ printf }}", &data)
            .unwrap_err();
        assert!(
            err.to_string().contains("wrong number of args for printf"),
            "{err}"
        );
        let err = template
            .execute_text_string("{{ printf 5 }}", &data)
            .unwrap_err();
        assert!(err.to_string().contains("expected string"), "{err}");
    }

    #[test]
    fn lists_can_be_sliced_and_appended_with_go_capacity() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        let run = |src: &str| template.execute_text_string(src, &data).unwrap();
        assert_eq!(run("{{ slice (list 1 2) 1 }}"), "[2]");
        assert_eq!(run("{{ index (slice (list 1 2 3) 1 3) 1 }}"), "3");
        assert_eq!(run("{{ len (slice (append (list 1 2) 3) 0 2) }}"), "2");
        assert_eq!(run("{{ len (slice (append (list 1 2) 3) 0 4) }}"), "4");
        assert_eq!(run("{{ len (slice (list 1 2 3) 0 2 3) }}"), "2");
        assert_eq!(
            run("{{ $l := list 1 2 3 }}{{ $s := slice $l 0 1 }}{{ $a := append $s 9 }}{{ $l }} {{ $a }} {{ slice $a 0 3 }}"),
            "[1 9 3] [1 9] [1 9 3]"
        );
        assert_eq!(
            run("{{ $l := list 1 2 3 }}{{ $s := slice $l 0 1 1 }}{{ $a := append $s 9 }}{{ $l }} {{ $a }}"),
            "[1 2 3] [1 9]"
        );
        assert!(template
            .execute_text_string(
                "{{ $l := list 1 2 3 }}{{ $s := slice $l 0 1 }}{{ append $s $l }}",
                &data
            )
            .is_err());
        assert!(template
            .execute_text_string("{{ slice (list 1 2) 3 }}", &data)
            .is_err());
        assert!(template
            .execute_text_string("{{ slice (list 1 2) 0 1 5 }}", &data)
            .is_err());
    }

    #[test]
    fn html_interpolation_is_escaped_for_its_context() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        let html = |src: &str| template.execute_html_string(src, &data);
        assert_eq!(
            html(r#"<a href="{{ "javascript:alert(1)" }}">x</a>"#).unwrap(),
            r##"<a href="#ZgotmplZ">x</a>"##
        );
        assert_eq!(
            html(r#"<a href="{{ "https://x/a b?q=1&r=2" }}">x</a>"#).unwrap(),
            r#"<a href="https://x/a%20b?q=1&amp;r=2">x</a>"#
        );
        assert_eq!(
            html(r#"<a href="/p?next={{ "a b&c" }}">x</a>"#).unwrap(),
            r#"<a href="/p?next=a%20b%26c">x</a>"#
        );
        assert_eq!(
            html(r#"<a href={{ "mailto:a@b" }} class={{ "x y" }}>x</a>"#).unwrap(),
            "<a href=mailto:a@b class=x&#32;y>x</a>"
        );
        assert_eq!(
            html(r#"<p title="{{ "\"q\" 'a'" }}">{{ "<b>+" }}</p>"#).unwrap(),
            r#"<p title="&#34;q&#34; &#39;a&#39;">&lt;b&gt;&#43;</p>"#
        );
        assert_eq!(
            html(r#"<a href="{{ template "u" . }}">x</a>{{ define "u" }}{{ "javascript:x" }}{{ end }}"#)
                .unwrap(),
            r##"<a href="#ZgotmplZ">x</a>"##
        );
        for unsupported in [
            r#"<script>var x = {{ "1" }};</script>"#,
            r#"<style>p { color: {{ "red" }} }</style>"#,
            r#"<div onclick="{{ "x" }}">"#,
            r#"<div style="{{ "x" }}">"#,
            r#"<{{ "div" }}>"#,
            r#"<div {{ "x" }}>"#,
        ] {
            assert!(html(unsupported).is_err(), "{unsupported}");
        }
        assert_eq!(
            html(r#"<p>a < b</p><script>x</script>{{ "<i>" }}"#).unwrap(),
            "<p>a < b</p><script>x</script>&lt;i&gt;"
        );
    }

    #[test]
    fn html_scanner_survives_unicode_and_matches_go_transitions() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);
        let html = |src: &str| template.execute_html_string(src, &data);
        assert_eq!(html("a<!-- 😀é世 -->b{{ \"<\" }}").unwrap(), "ab&lt;");
        assert_eq!(
            html("<script>😀é</script>{{ \"<\" }}").unwrap(),
            "<script>😀é</script>&lt;"
        );
        assert_eq!(
            html("<style>😀</style >{{ \"<\" }}").unwrap(),
            "<style>😀</style >&lt;"
        );
        assert_eq!(
            html("<script>x</script/>{{ \"<\" }}").unwrap(),
            "<script>x</script/>&lt;"
        );
        assert!(html("<script>x</scripty>{{ \"<\" }}").is_err());
        assert!(html("<style>x</styles >{{ \"<\" }}").is_err());
        assert!(html("<script>x</script{{ \"<\" }}").is_err());
        assert_eq!(
            html(r#"<a href=" {{ "javascript:x" }}">"#).unwrap(),
            r##"<a href=" #ZgotmplZ">"##
        );
        assert_eq!(
            html(r#"<a href="{{ "" }}{{ "javascript:x" }}">"#).unwrap(),
            r##"<a href="#ZgotmplZ">"##
        );
        assert_eq!(
            html(r#"<a href="{{ "https://a" }}{{ "javascript:x" }}">"#).unwrap(),
            r##"<a href="https://a#ZgotmplZ">"##
        );
        assert_eq!(
            html(r#"<a href="h{{ "javascript:x" }}">"#).unwrap(),
            r#"<a href="hjavascript:x">"#
        );
        assert_eq!(
            html(r#"<a xmlns:foo="{{ "javascript:x" }}">"#).unwrap(),
            r##"<a xmlns:foo="#ZgotmplZ">"##
        );
        assert_eq!(
            html(r#"<meta http-equiv="refresh" content="0; url={{ "javascript:x" }}">"#).unwrap(),
            r##"<meta http-equiv="refresh" content="0; url=#ZgotmplZ">"##
        );
        assert_eq!(
            html(r#"<meta content="0; URL = {{ "https://ok/a b" }}; x">"#).unwrap(),
            r#"<meta content="0; URL = https://ok/a b; x">"#
        );
        assert_eq!(
            html(r#"<meta content="{{ "javascript:x" }}; url=/p">"#).unwrap(),
            r#"<meta content="javascript:x; url=/p">"#
        );
        assert_eq!(
            html(r#"<div content="url={{ "javascript:x" }}">"#).unwrap(),
            r#"<div content="url=javascript:x">"#
        );
    }

    #[test]
    fn html_mode_escapes_unless_safe() {
        let template = Template::new("test").unwrap();
        let mut data = test_data(&template);
        data.alerts.0[0]
            .annotations
            .insert("summary", "<b>bold</b>");
        assert_eq!(
            template
                .execute_text_string("{{ (index .Alerts 0).Annotations.summary }}", &data)
                .unwrap(),
            "<b>bold</b>"
        );
        assert_eq!(
            template
                .execute_html_string("{{ (index .Alerts 0).Annotations.summary }}", &data)
                .unwrap(),
            "&lt;b&gt;bold&lt;/b&gt;"
        );
        assert_eq!(
            template
                .execute_html_string(
                    "{{ safeHtml (index .Alerts 0).Annotations.summary }}",
                    &data
                )
                .unwrap(),
            "<b>bold</b>"
        );
    }

    #[test]
    fn template_filenames_are_safe() {
        assert!(validate_template_filename("good.tmpl").is_ok());
        assert!(validate_template_filename("../bad").is_err());
        assert!(validate_template_filename("/bad").is_err());
    }

    #[test]
    fn safe_path_and_store_behave() {
        let dir = tempfile::tempdir().unwrap();
        assert!(safe_template_filepath(dir.path(), "../escape").is_err());
        assert!(safe_template_filepath(dir.path(), ".").is_err());
        let path = dir.path().join("templates").join("a.tmpl");
        assert!(store_template_file(&path, "one").unwrap());
        assert!(!store_template_file(&path, "one").unwrap());
        assert!(store_template_file(&path, "two").unwrap());
    }

    #[test]
    fn template_preserves_raw_utf8_bytes_through_string_containers_and_parses_1digit_hour() {
        let template = Template::new("test").unwrap();
        let data = test_data(&template);

        // F6: stringSlice, printf %s, print, trimSpace, safeHtml, and output assembly preserve raw bytes.
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ len (index (stringSlice (slice "é" 0 1)) 0) }}"#,
                    &data
                )
                .unwrap(),
            "1"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ len (printf "%s" (slice "é" 0 1)) }}"#, &data)
                .unwrap(),
            "1"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ len (print (slice "é" 0 1)) }}"#, &data)
                .unwrap(),
            "1"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ len (trimSpace (slice "é" 0 1)) }}"#, &data)
                .unwrap(),
            "1"
        );
        assert_eq!(
            template
                .execute_text_string(r#"{{ len (safeHtml (slice "é" 0 1)) }}"#, &data)
                .unwrap(),
            "1"
        );
        // Adjacent partial UTF-8 slices recombine into the original character.
        assert_eq!(
            template
                .execute_text_string(r#"{{ slice "é" 0 1 }}{{ slice "é" 1 2 }}"#, &data)
                .unwrap(),
            "é"
        );
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ join "" (stringSlice (slice "é" 0 1) (slice "é" 1 2)) }}"#,
                    &data
                )
                .unwrap(),
            "é"
        );

        // F2: Go stdHour "15" accepts 1-digit hours in mustToDate.
        assert_eq!(
            template
                .execute_text_string(
                    r#"{{ date "2006-01-02T15:04:05.000" (mustToDate "2006-01-02T15:04:05" "2030-05-01T9:20:30.125") }}"#,
                    &data
                )
                .unwrap(),
            "2030-05-01T09:20:30.125"
        );
    }

    fn go_exec(template: &str) -> Result<String, TemplateError> {
        let t = Template::new("test").unwrap();
        let mut data = t.data(
            "receiver",
            &BTreeMap::from([
                ("alertname".to_string(), "WtAlert".to_string()),
                ("job".to_string(), "t014".to_string()),
            ]),
            &BTreeMap::new(),
            "",
            &[Alert {
                status: "firing".into(),
                labels: KV::default(),
                annotations: KV::default(),
                starts_at: DateTime::<Utc>::UNIX_EPOCH,
                ends_at: crate::util::go_zero_time(),
                generator_url: String::new(),
                fingerprint: "abc".into(),
            }],
        );
        data.external_url = "http://am".into();
        t.execute_text_string(template, &data)
    }

    #[test]
    fn time_methods_work_on_alert_timestamps_and_date_helpers() {
        assert_eq!(
            go_exec(
                r#"{{ range .Alerts }}{{ .StartsAt.Format "2006-01-02T15:04:05Z07:00" }}{{ end }}"#
            )
            .unwrap(),
            "1970-01-01T00:00:00Z"
        );
        assert_eq!(
            go_exec(r#"{{ range .Alerts }}{{ .EndsAt.Format "2006" }}{{ end }}"#).unwrap(),
            "0001"
        );
        assert_eq!(
            go_exec(r#"{{ (index .Alerts 0).StartsAt.Year }}"#).unwrap(),
            "1970"
        );
        assert_eq!(
            go_exec(r#"{{ (tz "UTC" (index .Alerts 0).StartsAt).Format "15:04 MST" }}"#).unwrap(),
            "00:00 UTC"
        );
        assert_eq!(
            go_exec(r#"{{ (toDate "2006-01-02" "2024-05-06").Year }}"#).unwrap(),
            "2024"
        );
        assert_eq!(
            go_exec(r#"{{ (mustToDate "2006-01-02" "2024-05-06").Format "Jan 2" }}"#).unwrap(),
            "May 6"
        );
        assert_eq!(
            go_exec(r#"{{ (toDate "2006-01-02" "garbage").IsZero }}"#).unwrap(),
            "true"
        );
        assert_eq!(
            go_exec(r#"{{ (index .Alerts 0).StartsAt.Unix }}"#).unwrap(),
            "0"
        );
    }

    #[test]
    fn missing_map_keys_are_empty_and_real_errors_propagate() {
        assert_eq!(go_exec("[{{ .CommonLabels.nonexist }}]").unwrap(), "[]");
        assert_eq!(
            go_exec("{{ with .CommonAnnotations.summary }}{{ . }}{{ else }}none{{ end }}").unwrap(),
            "none"
        );
        for broken in [
            "{{ .Alerts.Nope }}",
            "{{ index .Alerts 5 }}",
            "{{ nosuchfunc }}",
            r#"{{ template "default.title" . }}"#,
            r#"{{ date "2006-01-02" .GroupLabels.x }}"#,
            "{{ .GroupLabels.alertname | len }} {{ .Data }}",
            "{{ \"unterminated\n\" }}",
        ] {
            assert!(go_exec(broken).is_err(), "{broken}");
        }
    }

    #[test]
    fn printf_follows_go_fmt() {
        for (template, expected) in [
            (r#"{{ printf "%03d" 2 }}"#, "002"),
            (r#"{{ printf "%10s|" "WtAlert" }}"#, "   WtAlert|"),
            (r#"{{ printf "%-5d|" 42 }}"#, "42   |"),
            (r#"{{ printf "%+d" 5 }}"#, "+5"),
            (r#"{{ printf "%5.2f" 3.14159 }}"#, " 3.14"),
            (
                r#"{{ printf "%x %X %o %c %U" 255 255 8 65 65 }}"#,
                "ff FF 10 A U+0041",
            ),
            (r#"{{ printf "%e" 1234.5678 }}"#, "1.234568e+03"),
            (r#"{{ printf "%g %v" 100000.0 1000000.0 }}"#, "100000 1e+06"),
            (
                r#"{{ printf "%q %v %t" "a\"b" "s" true }}"#,
                r#""a\"b" s true"#,
            ),
            (r#"{{ printf "%d%%" 5 }}"#, "5%"),
            (r#"{{ printf "%d" "x" }}"#, "%!d(string=x)"),
            (r#"{{ printf "%d %d" 1 }}"#, "1 %!d(MISSING)"),
            (r#"{{ printf "x" 1 }}"#, "x%!(EXTRA int=1)"),
        ] {
            assert_eq!(go_exec(template).unwrap(), expected, "{template}");
        }
    }

    #[test]
    fn print_js_and_humanize_duration_follow_go() {
        assert_eq!(go_exec(r#"{{ print 1 2 "a" "b" 3 }}"#).unwrap(), "1 2ab3");
        assert_eq!(go_exec(r#"{{ js "a'b" }}"#).unwrap(), r"a\'b");
        assert_eq!(
            go_exec(r#"{{ js "<x>&=" }}"#).unwrap(),
            r"\u003Cx\u003E\u0026\u003D"
        );
        for (input, expected) in [
            ("3725.5", "1h 2m 5s"),
            ("90061", "1d 1h 1m 1s"),
            ("90", "1m 30s"),
            ("5", "5s"),
            ("1.5", "1.5s"),
            ("0.0123", "12.3ms"),
            ("0", "0s"),
            ("-90", "-1m 30s"),
        ] {
            assert_eq!(
                go_exec(&format!("{{{{ humanizeDuration {input} }}}}")).unwrap(),
                expected,
                "{input}"
            );
        }
        assert!(go_exec(r#"{{ humanizeDuration "abc" }}"#).is_err());
    }

    #[test]
    fn lists_dicts_and_strings_render_and_encode_like_go() {
        assert_eq!(go_exec("{{ list 1 2 3 }}").unwrap(), "[1 2 3]");
        assert_eq!(
            go_exec(r#"{{ toJson (list 1 "a" true) }}"#).unwrap(),
            r#"[1,"a",true]"#
        );
        assert_eq!(
            go_exec(r#"{{ toJson (dict "a" 1 "b" "x") }}"#).unwrap(),
            r#"{"a":1,"b":"x"}"#
        );
        assert_eq!(go_exec(r#"{{ (dict "a" 1).a }}"#).unwrap(), "1");
        assert!(go_exec("{{ dict 1 2 }}").is_err());
        assert_eq!(
            go_exec("{{ .GroupLabels.Values }}").unwrap(),
            "[WtAlert t014]"
        );
        assert_eq!(
            go_exec("{{ .GroupLabels.Names }}").unwrap(),
            "[alertname job]"
        );
        assert_eq!(
            go_exec(r#"{{ .GroupLabels.Values.Join "," }}"#).unwrap(),
            "WtAlert,t014"
        );
        assert_eq!(
            go_exec("{{ .GroupLabels }}").unwrap(),
            "alertname=WtAlert, job=t014"
        );
        assert_eq!(
            go_exec(r#"{{ range $i, $e := list "x" "y" }}{{ $i }}{{ $e }}{{ end }}"#).unwrap(),
            "0x1y"
        );
    }
}
