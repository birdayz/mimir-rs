//! Response mergers for the Alertmanager v2 API.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/alertmanager/merger/merger.go
//! - github.com/grafana/mimir/pkg/alertmanager/merger/v2_alerts.go
//! - github.com/grafana/mimir/pkg/alertmanager/merger/v2_alert_groups.go
//! - github.com/grafana/mimir/pkg/alertmanager/merger/v2_silences.go
//! - github.com/grafana/mimir/pkg/alertmanager/merger/v2_silence_id.go
//!
//! The JSON field order and timestamp formatting intentionally match the
//! go-openapi models and strfmt.DateTime used by Alertmanager.

use std::collections::BTreeMap;
use std::fmt;

use chrono::{DateTime as ChronoDateTime, FixedOffset, NaiveDate, NaiveDateTime, TimeZone, Utc};
use serde::de::Error as _;
use serde::ser::SerializeMap;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

/// A Prometheus API label set. Go's encoding/json emits map keys sorted.
pub type LabelSet = BTreeMap<String, String>;
pub type GettableAlerts = Vec<GettableAlert>;
pub type AlertGroups = Vec<AlertGroup>;
pub type GettableSilences = Vec<GettableSilence>;
pub type Matchers = Vec<Matcher>;

#[derive(Debug, thiserror::Error)]
pub enum MergerError {
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Message(String),
    #[error("invalid timestamp {value:?}: {reason}")]
    Timestamp { value: String, reason: String },
}

impl MergerError {
    fn msg(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }
}

pub type Result<T> = std::result::Result<T, MergerError>;

/// Merger represents logic for merging response bodies.
pub trait Merger {
    fn merge_responses(&self, responses: &[Vec<u8>]) -> Result<Vec<u8>>;
}

/// Noop returns an arbitrary response (the first in the list), matching the Go
/// implementation. It is used for write requests whose response is ignored.
#[derive(Debug, Clone, Copy, Default)]
pub struct Noop;

impl Noop {
    pub fn merge_responses<T: AsRef<[u8]>>(&self, responses: &[T]) -> Result<Vec<u8>> {
        <Self as Merger>::merge_responses(
            self,
            &responses
                .iter()
                .map(|r| r.as_ref().to_vec())
                .collect::<Vec<_>>(),
        )
    }
}

impl Merger for Noop {
    fn merge_responses(&self, responses: &[Vec<u8>]) -> Result<Vec<u8>> {
        Ok(responses.first().cloned().unwrap_or_default())
    }
}

/// strfmt.DateTime uses milliseconds and retains the parsed UTC offset.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct DateTime {
    rendered: String,
    unix_nanos: i128,
}

impl DateTime {
    pub fn parse(value: &str) -> Result<Self> {
        if value.is_empty() {
            let epoch = Utc
                .timestamp_opt(0, 0)
                .single()
                .ok_or_else(|| MergerError::msg("failed to construct the Unix epoch timestamp"))?;
            return Ok(Self::from_chrono(epoch.fixed_offset()));
        }

        if let Ok(parsed) = ChronoDateTime::parse_from_rfc3339(value) {
            return Ok(Self::from_chrono(parsed));
        }
        // The swagger parser also accepts a numeric offset without a colon.
        for format in [
            "%Y-%m-%dT%H:%M:%S%.f%z",
            "%Y-%m-%dT%H:%M:%S%.f%:z",
            "%Y-%m-%dT%H:%M:%S%z",
            "%Y-%m-%dT%H:%M:%S%:z",
        ] {
            if let Ok(parsed) = ChronoDateTime::parse_from_str(value, format) {
                return Ok(Self::from_chrono(parsed));
            }
        }
        for format in [
            "%Y-%m-%dT%H:%M:%S%.f",
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%dT%H:%M",
            "%Y-%m-%d %H:%M:%S%.f",
            "%Y-%m-%d %H:%M:%S",
        ] {
            if let Ok(parsed) = NaiveDateTime::parse_from_str(value, format) {
                return Ok(Self::from_chrono(
                    Utc.from_utc_datetime(&parsed).fixed_offset(),
                ));
            }
        }
        if let Ok(parsed) = NaiveDate::parse_from_str(value, "%Y-%m-%d") {
            let midnight = parsed
                .and_hms_opt(0, 0, 0)
                .ok_or_else(|| MergerError::Timestamp {
                    value: value.to_string(),
                    reason: "invalid midnight".to_string(),
                })?;
            return Ok(Self::from_chrono(
                Utc.from_utc_datetime(&midnight).fixed_offset(),
            ));
        }

        Err(MergerError::Timestamp {
            value: value.to_string(),
            reason: "unsupported date-time representation".to_string(),
        })
    }

    fn from_chrono(value: ChronoDateTime<FixedOffset>) -> Self {
        let nanos = i128::from(value.timestamp()) * 1_000_000_000
            + i128::from(value.timestamp_subsec_nanos());
        Self {
            rendered: format_datetime(&value),
            unix_nanos: nanos,
        }
    }

    pub fn as_str(&self) -> &str {
        &self.rendered
    }

    pub fn unix_nanos(&self) -> i128 {
        self.unix_nanos
    }
}

impl fmt::Debug for DateTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.rendered)
    }
}

impl Serialize for DateTime {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.rendered)
    }
}

impl<'de> Deserialize<'de> for DateTime {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(D::Error::custom)
    }
}

fn format_datetime(value: &ChronoDateTime<FixedOffset>) -> String {
    let base = value.format("%Y-%m-%dT%H:%M:%S%.3f").to_string();
    let offset = value.offset().local_minus_utc();
    if offset == 0 {
        return format!("{base}Z");
    }
    let sign = if offset < 0 { '-' } else { '+' };
    let minutes = offset.unsigned_abs() / 60;
    format!("{base}{sign}{:02}:{:02}", minutes / 60, minutes % 60)
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReceiverReference {
    pub name: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertStatus {
    pub inhibited_by: Option<Vec<String>>,
    pub muted_by: Option<Vec<String>>,
    pub silenced_by: Option<Vec<String>>,
    pub state: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Alert {
    pub generator_url: String,
    pub labels: Option<LabelSet>,
}

impl Serialize for Alert {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        if !self.generator_url.is_empty() {
            map.serialize_entry("generatorURL", &self.generator_url)?;
        }
        map.serialize_entry("labels", &self.labels)?;
        map.end()
    }
}

impl<'de> Deserialize<'de> for Alert {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct AlertFields {
            #[serde(rename = "generatorURL", default)]
            generator_url: String,
            #[serde(default)]
            labels: Option<LabelSet>,
        }
        let fields = AlertFields::deserialize(deserializer)?;
        Ok(Self {
            generator_url: fields.generator_url,
            labels: fields.labels,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GettableAlert {
    pub annotations: Option<LabelSet>,
    pub ends_at: Option<DateTime>,
    pub fingerprint: Option<String>,
    pub receivers: Option<Vec<ReceiverReference>>,
    pub starts_at: Option<DateTime>,
    pub status: Option<AlertStatus>,
    pub updated_at: Option<DateTime>,
    #[serde(flatten)]
    pub alert: Alert,
}

impl Serialize for GettableAlert {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        // GettableAlert's generated MarshalJSON concatenates its own fields with
        // the embedded Alert's fields, in this exact order.
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("annotations", &self.annotations)?;
        map.serialize_entry("endsAt", &self.ends_at)?;
        map.serialize_entry("fingerprint", &self.fingerprint)?;
        map.serialize_entry("receivers", &self.receivers)?;
        map.serialize_entry("startsAt", &self.starts_at)?;
        map.serialize_entry("status", &self.status)?;
        map.serialize_entry("updatedAt", &self.updated_at)?;
        if !self.alert.generator_url.is_empty() {
            map.serialize_entry("generatorURL", &self.alert.generator_url)?;
        }
        map.serialize_entry("labels", &self.alert.labels)?;
        map.end()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlertGroup {
    pub alerts: Option<Vec<GettableAlert>>,
    pub labels: Option<LabelSet>,
    pub receiver: Option<ReceiverReference>,
    pub route_labels: Option<LabelSet>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SilenceState {
    Active,
    Pending,
    Expired,
}

impl SilenceState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Pending => "pending",
            Self::Expired => "expired",
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SilenceStatus {
    pub state: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Matcher {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_equal: Option<bool>,
    pub is_regex: Option<bool>,
    pub name: Option<String>,
    pub value: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct Silence {
    pub annotations: Option<LabelSet>,
    pub comment: Option<String>,
    pub created_by: Option<String>,
    pub ends_at: Option<DateTime>,
    pub matchers: Option<Matchers>,
    pub starts_at: Option<DateTime>,
}

impl Serialize for Silence {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(None)?;
        if self
            .annotations
            .as_ref()
            .is_some_and(|annotations| !annotations.is_empty())
        {
            map.serialize_entry("annotations", &self.annotations)?;
        }
        map.serialize_entry("comment", &self.comment)?;
        map.serialize_entry("createdBy", &self.created_by)?;
        map.serialize_entry("endsAt", &self.ends_at)?;
        map.serialize_entry("matchers", &self.matchers)?;
        map.serialize_entry("startsAt", &self.starts_at)?;
        map.end()
    }
}

impl<'de> Deserialize<'de> for Silence {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct SilenceFields {
            #[serde(default)]
            annotations: Option<LabelSet>,
            #[serde(default)]
            comment: Option<String>,
            #[serde(rename = "createdBy", default)]
            created_by: Option<String>,
            #[serde(rename = "endsAt", default)]
            ends_at: Option<DateTime>,
            #[serde(default)]
            matchers: Option<Matchers>,
            #[serde(rename = "startsAt", default)]
            starts_at: Option<DateTime>,
        }
        let fields = SilenceFields::deserialize(deserializer)?;
        Ok(Self {
            annotations: fields.annotations,
            comment: fields.comment,
            created_by: fields.created_by,
            ends_at: fields.ends_at,
            matchers: fields.matchers,
            starts_at: fields.starts_at,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GettableSilence {
    pub id: Option<String>,
    pub status: Option<SilenceStatus>,
    pub updated_at: Option<DateTime>,
    #[serde(flatten)]
    pub silence: Silence,
}

impl Serialize for GettableSilence {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        // Generated MarshalJSON concatenates GettableSilence and Silence.
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("id", &self.id)?;
        map.serialize_entry("status", &self.status)?;
        map.serialize_entry("updatedAt", &self.updated_at)?;
        if self
            .silence
            .annotations
            .as_ref()
            .is_some_and(|annotations| !annotations.is_empty())
        {
            map.serialize_entry("annotations", &self.silence.annotations)?;
        }
        map.serialize_entry("comment", &self.silence.comment)?;
        map.serialize_entry("createdBy", &self.silence.created_by)?;
        map.serialize_entry("endsAt", &self.silence.ends_at)?;
        map.serialize_entry("matchers", &self.silence.matchers)?;
        map.serialize_entry("startsAt", &self.silence.starts_at)?;
        map.end()
    }
}

/// V2Alerts implements the Merger interface for GET /v2/alerts.
#[derive(Debug, Clone, Copy, Default)]
pub struct V2Alerts;

impl V2Alerts {
    pub fn merge_responses<T: AsRef<[u8]>>(&self, responses: &[T]) -> Result<Vec<u8>> {
        <Self as Merger>::merge_responses(
            self,
            &responses
                .iter()
                .map(|r| r.as_ref().to_vec())
                .collect::<Vec<_>>(),
        )
    }
}

impl Merger for V2Alerts {
    fn merge_responses(&self, responses: &[Vec<u8>]) -> Result<Vec<u8>> {
        let mut alerts = GettableAlerts::new();
        for body in responses {
            let parsed: GettableAlerts = serde_json::from_slice(body.as_ref())?;
            alerts.extend(parsed);
        }
        let merged = merge_v2_alerts(&alerts)?;
        Ok(serde_json::to_vec(&merged)?)
    }
}

/// V2AlertGroups implements the Merger interface for GET /v2/alerts/groups.
#[derive(Debug, Clone, Copy, Default)]
pub struct V2AlertGroups;

impl V2AlertGroups {
    pub fn merge_responses<T: AsRef<[u8]>>(&self, responses: &[T]) -> Result<Vec<u8>> {
        <Self as Merger>::merge_responses(
            self,
            &responses
                .iter()
                .map(|r| r.as_ref().to_vec())
                .collect::<Vec<_>>(),
        )
    }
}

impl Merger for V2AlertGroups {
    fn merge_responses(&self, responses: &[Vec<u8>]) -> Result<Vec<u8>> {
        let mut groups = AlertGroups::new();
        for body in responses {
            let parsed: AlertGroups = serde_json::from_slice(body.as_ref())?;
            groups.extend(parsed);
        }
        let merged = merge_v2_alert_groups(&groups)?;
        Ok(serde_json::to_vec(&merged)?)
    }
}

/// V2Silences implements the Merger interface for GET /v2/silences.
#[derive(Debug, Clone, Copy, Default)]
pub struct V2Silences;

impl V2Silences {
    pub fn merge_responses<T: AsRef<[u8]>>(&self, responses: &[T]) -> Result<Vec<u8>> {
        <Self as Merger>::merge_responses(
            self,
            &responses
                .iter()
                .map(|r| r.as_ref().to_vec())
                .collect::<Vec<_>>(),
        )
    }
}

impl Merger for V2Silences {
    fn merge_responses(&self, responses: &[Vec<u8>]) -> Result<Vec<u8>> {
        let mut silences = GettableSilences::new();
        for body in responses {
            let parsed: GettableSilences = serde_json::from_slice(body.as_ref())?;
            silences.extend(parsed);
        }
        let merged = merge_v2_silences(&silences)?;
        Ok(serde_json::to_vec(&merged)?)
    }
}

/// V2SilenceID implements the Merger interface for GET /v2/silence/{id}.
#[derive(Debug, Clone, Copy, Default)]
pub struct V2SilenceId;

/// Alias matching the Go type name V2SilenceID.
pub type V2SilenceID = V2SilenceId;

impl V2SilenceId {
    pub fn merge_responses<T: AsRef<[u8]>>(&self, responses: &[T]) -> Result<Vec<u8>> {
        <Self as Merger>::merge_responses(
            self,
            &responses
                .iter()
                .map(|r| r.as_ref().to_vec())
                .collect::<Vec<_>>(),
        )
    }
}

impl Merger for V2SilenceId {
    fn merge_responses(&self, responses: &[Vec<u8>]) -> Result<Vec<u8>> {
        let mut silences = GettableSilences::new();
        for body in responses {
            let parsed: GettableSilence = serde_json::from_slice(body.as_ref())?;
            silences.push(parsed);
        }
        let merged = merge_v2_silences(&silences)?;
        if merged.len() != 1 {
            return Err(MergerError::msg("unexpected mismatched silence ids"));
        }
        Ok(serde_json::to_vec(&merged[0])?)
    }
}

pub fn merge_v2_alerts(input: &[GettableAlert]) -> Result<GettableAlerts> {
    let mut alerts: BTreeMap<String, GettableAlert> = BTreeMap::new();
    for alert in input {
        let fingerprint = alert
            .fingerprint
            .as_ref()
            .ok_or_else(|| MergerError::msg("unexpected nil fingerprint"))?;
        let updated_at = alert
            .updated_at
            .as_ref()
            .ok_or_else(|| MergerError::msg("unexpected nil updatedAt"))?;
        match alerts.get(fingerprint) {
            Some(current) => {
                let current_updated = current
                    .updated_at
                    .as_ref()
                    .ok_or_else(|| MergerError::msg("unexpected nil updatedAt"))?;
                if updated_at.unix_nanos() > current_updated.unix_nanos() {
                    alerts.insert(fingerprint.clone(), alert.clone());
                }
            }
            None => {
                alerts.insert(fingerprint.clone(), alert.clone());
            }
        }
    }

    let mut result: GettableAlerts = alerts.into_values().collect();
    result.sort_by(|a, b| {
        let a = a.fingerprint.as_deref().unwrap_or_default();
        let b = b.fingerprint.as_deref().unwrap_or_default();
        a.cmp(b)
    });
    Ok(result)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct GroupKey {
    pub fingerprint: u64,
    pub receiver: String,
}

pub fn get_group_key(group: &AlertGroup) -> Result<GroupKey> {
    let receiver = group
        .receiver
        .as_ref()
        .ok_or_else(|| MergerError::msg("unexpected nil receiver"))?;
    let name = receiver
        .name
        .as_ref()
        .ok_or_else(|| MergerError::msg("unexpected nil receiver name"))?;
    Ok(GroupKey {
        fingerprint: labels_to_signature(group.labels.as_ref().unwrap_or(&LabelSet::new())),
        receiver: name.clone(),
    })
}

pub fn merge_v2_alert_groups(input: &[AlertGroup]) -> Result<AlertGroups> {
    let mut groups: BTreeMap<GroupKey, AlertGroup> = BTreeMap::new();
    for group in input {
        let key = get_group_key(group)?;
        match groups.get_mut(&key) {
            Some(current) => {
                let mut alerts = current.alerts.take().unwrap_or_default();
                alerts.extend(group.alerts.clone().unwrap_or_default());
                current.alerts = Some(alerts);
            }
            None => {
                groups.insert(key, group.clone());
            }
        }
    }

    for group in groups.values_mut() {
        let alerts = group.alerts.take().unwrap_or_default();
        group.alerts = Some(merge_v2_alerts(&alerts)?);
    }

    let mut result: AlertGroups = groups.into_values().collect();
    result.sort_by(group_less);
    Ok(result)
}

fn group_less(a: &AlertGroup, b: &AlertGroup) -> std::cmp::Ordering {
    let a_labels = a.labels.clone().unwrap_or_default();
    let b_labels = b.labels.clone().unwrap_or_default();
    if a_labels == b_labels {
        let a_name = a
            .receiver
            .as_ref()
            .and_then(|r| r.name.as_deref())
            .unwrap_or_default();
        let b_name = b
            .receiver
            .as_ref()
            .and_then(|r| r.name.as_deref())
            .unwrap_or_default();
        return a_name.cmp(b_name);
    }
    if label_set_before(&a_labels, &b_labels) {
        std::cmp::Ordering::Less
    } else {
        std::cmp::Ordering::Greater
    }
}

/// Ports prometheus/common/model.LabelSet.Before.
pub fn label_set_before(left: &LabelSet, right: &LabelSet) -> bool {
    if left.len() < right.len() {
        return true;
    }
    if left.len() > right.len() {
        return false;
    }
    let mut names: Vec<&str> = left
        .keys()
        .chain(right.keys())
        .map(String::as_str)
        .collect();
    names.sort_unstable();
    for name in names {
        let Some(left_value) = left.get(name) else {
            return true;
        };
        let Some(right_value) = right.get(name) else {
            return false;
        };
        match left_value.cmp(right_value) {
            std::cmp::Ordering::Less => return true,
            std::cmp::Ordering::Greater => return false,
            std::cmp::Ordering::Equal => {}
        }
    }
    false
}

/// Ports prometheus/common/model.LabelsToSignature (FNV-1a over sorted labels
/// separated by 0xff).
pub fn labels_to_signature(labels: &LabelSet) -> u64 {
    const OFFSET: u64 = 14_695_981_039_346_656_037;
    const PRIME: u64 = 1_099_511_628_211;
    fn add(mut hash: u64, bytes: &[u8]) -> u64 {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(PRIME);
        }
        hash
    }
    let mut hash = OFFSET;
    for (name, value) in labels {
        hash = add(hash, name.as_bytes());
        hash = add(hash, &[u8::MAX]);
        hash = add(hash, value.as_bytes());
        hash = add(hash, &[u8::MAX]);
    }
    hash
}

pub fn merge_v2_silences(input: &[GettableSilence]) -> Result<GettableSilences> {
    let mut silences: BTreeMap<String, GettableSilence> = BTreeMap::new();
    for silence in input {
        let id = silence
            .id
            .as_ref()
            .ok_or_else(|| MergerError::msg("unexpected nil id"))?;
        let updated_at = silence
            .updated_at
            .as_ref()
            .ok_or_else(|| MergerError::msg("unexpected nil updatedAt"))?;
        match silences.get(id) {
            Some(current) => {
                let current_updated = current
                    .updated_at
                    .as_ref()
                    .ok_or_else(|| MergerError::msg("unexpected nil updatedAt"))?;
                if updated_at.unix_nanos() > current_updated.unix_nanos() {
                    silences.insert(id.clone(), silence.clone());
                }
            }
            None => {
                silences.insert(id.clone(), silence.clone());
            }
        }
    }

    let mut result: GettableSilences = silences.into_values().collect();
    sort_silences(&mut result)?;
    Ok(result)
}

/// Ports prometheus/alertmanager/api/v2.SortSilences.
pub fn sort_silences(silences: &mut [GettableSilence]) -> Result<()> {
    for silence in silences.iter() {
        let status = silence
            .status
            .as_ref()
            .ok_or_else(|| MergerError::msg("unexpected nil status"))?;
        let state = status
            .state
            .as_deref()
            .ok_or_else(|| MergerError::msg("unexpected nil status state"))?;
        match state {
            "active" | "expired" => {
                if silence.silence.ends_at.is_none() {
                    return Err(MergerError::msg("unexpected nil endsAt"));
                }
            }
            "pending" if silence.silence.starts_at.is_none() => {
                return Err(MergerError::msg("unexpected nil startsAt"));
            }
            "pending" => {}
            _ => {}
        }
    }

    silences.sort_by(|a, b| {
        let a_state = a
            .status
            .as_ref()
            .and_then(|s| s.state.as_deref())
            .unwrap_or_default();
        let b_state = b
            .status
            .as_ref()
            .and_then(|s| s.state.as_deref())
            .unwrap_or_default();
        let a_order = silence_state_order(a_state);
        let b_order = silence_state_order(b_state);
        if a_order != b_order {
            return a_order.cmp(&b_order);
        }
        match a_state {
            "active" => {
                let a_end = a
                    .silence
                    .ends_at
                    .as_ref()
                    .map(DateTime::unix_nanos)
                    .unwrap_or_default();
                let b_end = b
                    .silence
                    .ends_at
                    .as_ref()
                    .map(DateTime::unix_nanos)
                    .unwrap_or_default();
                a_end.cmp(&b_end)
            }
            "pending" => {
                let a_start = a
                    .silence
                    .starts_at
                    .as_ref()
                    .map(DateTime::unix_nanos)
                    .unwrap_or_default();
                let b_start = b
                    .silence
                    .starts_at
                    .as_ref()
                    .map(DateTime::unix_nanos)
                    .unwrap_or_default();
                a_start.cmp(&b_start)
            }
            "expired" => {
                let a_end = a
                    .silence
                    .ends_at
                    .as_ref()
                    .map(DateTime::unix_nanos)
                    .unwrap_or_default();
                let b_end = b
                    .silence
                    .ends_at
                    .as_ref()
                    .map(DateTime::unix_nanos)
                    .unwrap_or_default();
                b_end.cmp(&a_end)
            }
            _ => std::cmp::Ordering::Equal,
        }
    });
    Ok(())
}

fn silence_state_order(state: &str) -> u8 {
    match state {
        "active" => 1,
        "pending" => 2,
        "expired" => 3,
        _ => 0,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn noop_returns_first_response() {
        assert_eq!(
            Noop.merge_responses(&[b"first".to_vec()]).unwrap(),
            b"first"
        );
        assert!(Noop.merge_responses(&[] as &[Vec<u8>]).unwrap().is_empty());
    }
}

#[cfg(test)]
mod test_util;
#[cfg(test)]
mod v2_alert_groups_test;
#[cfg(test)]
mod v2_alerts_test;
#[cfg(test)]
mod v2_silence_id_test;
#[cfg(test)]
mod v2_silences_test;
