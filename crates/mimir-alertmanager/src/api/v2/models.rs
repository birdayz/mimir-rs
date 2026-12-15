//! API v2 JSON models with Alertmanager's exact field names.

use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;

/// Go `go-openapi/strfmt.ParseDateTime`: supports RFC3339/Nano/Millis/Micro
/// (with or without colon in timezone offset), ISO8601 local/reduced-precision
/// variants, sortable datetime, and date-only (`YYYY-MM-DD`) as midnight UTC.
pub fn parse_strfmt_datetime(s: &str) -> Result<DateTime<Utc>, String> {
    if s.is_empty() {
        return Ok(DateTime::<Utc>::UNIX_EPOCH);
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        return Ok(dt.with_timezone(&Utc));
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f%z",
        "%Y-%m-%dT%H:%M:%S%z",
    ] {
        if let Ok(dt) = DateTime::parse_from_str(s, fmt) {
            return Ok(dt.with_timezone(&Utc));
        }
    }
    for fmt in [
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%MZ",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M:%S",
    ] {
        if let Ok(ndt) = chrono::NaiveDateTime::parse_from_str(s, fmt) {
            return Ok(ndt.and_utc());
        }
    }
    if let Ok(nd) = chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d") {
        if let Some(ndt) = nd.and_hms_opt(0, 0, 0) {
            return Ok(ndt.and_utc());
        }
    }
    Err(format!("parsing time {s:?}: cannot parse as date-time"))
}

pub mod time_format {
    use super::*;
    pub fn serialize<S: Serializer>(t: &DateTime<Utc>, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&t.to_rfc3339_opts(SecondsFormat::Millis, true))
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<DateTime<Utc>, D::Error> {
        let s = String::deserialize(d)?;
        parse_strfmt_datetime(&s).map_err(serde::de::Error::custom)
    }
    pub mod option {
        use super::*;
        pub fn serialize<S: Serializer>(
            t: &Option<DateTime<Utc>>,
            s: S,
        ) -> Result<S::Ok, S::Error> {
            match t {
                Some(t) => s.serialize_str(&t.to_rfc3339_opts(SecondsFormat::Millis, true)),
                None => s.serialize_none(),
            }
        }
        pub fn deserialize<'de, D: Deserializer<'de>>(
            d: D,
        ) -> Result<Option<DateTime<Utc>>, D::Error> {
            let v = Option::<String>::deserialize(d)?;
            match v {
                Some(s) => parse_strfmt_datetime(&s)
                    .map(Some)
                    .map_err(serde::de::Error::custom),
                None => Ok(None),
            }
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Alert {
    pub labels: BTreeMap<String, String>,
    #[serde(
        rename = "generatorURL",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub generator_url: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostableAlert {
    pub labels: BTreeMap<String, String>,
    #[serde(default)]
    pub annotations: BTreeMap<String, String>,
    #[serde(
        rename = "startsAt",
        default,
        with = "time_format::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub starts_at: Option<DateTime<Utc>>,
    #[serde(
        rename = "endsAt",
        default,
        with = "time_format::option",
        skip_serializing_if = "Option::is_none"
    )]
    pub ends_at: Option<DateTime<Utc>>,
    #[serde(
        rename = "generatorURL",
        default,
        skip_serializing_if = "String::is_empty"
    )]
    pub generator_url: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Receiver {
    pub name: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReceiverReference {
    pub name: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertStatus {
    pub state: String,
    #[serde(rename = "silencedBy")]
    pub silenced_by: Vec<String>,
    #[serde(rename = "inhibitedBy")]
    pub inhibited_by: Vec<String>,
    #[serde(rename = "mutedBy")]
    pub muted_by: Vec<String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GettableAlert {
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    #[serde(rename = "startsAt", with = "time_format")]
    pub starts_at: DateTime<Utc>,
    #[serde(rename = "endsAt", with = "time_format")]
    pub ends_at: DateTime<Utc>,
    #[serde(rename = "generatorURL", default)]
    pub generator_url: String,
    pub fingerprint: String,
    pub status: AlertStatus,
    pub receivers: Vec<ReceiverReference>,
    #[serde(rename = "updatedAt", with = "time_format")]
    pub updated_at: DateTime<Utc>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertGroup {
    pub labels: BTreeMap<String, String>,
    pub receiver: ReceiverReference,
    #[serde(rename = "routeLabels")]
    pub route_labels: BTreeMap<String, String>,
    pub alerts: Vec<GettableAlert>,
}
fn default_true() -> bool {
    true
}
/// Go `api/v2/compat.go:112-115`: omitted OR explicit `null` `isEqual` defaults to true.
fn deserialize_is_equal<'de, D: Deserializer<'de>>(d: D) -> Result<bool, D::Error> {
    Ok(Option::<bool>::deserialize(d)?.unwrap_or(true))
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Matcher {
    pub name: String,
    pub value: String,
    #[serde(rename = "isRegex")]
    pub is_regex: bool,
    #[serde(
        rename = "isEqual",
        default = "default_true",
        deserialize_with = "deserialize_is_equal"
    )]
    pub is_equal: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Silence {
    pub matchers: Vec<Matcher>,
    #[serde(rename = "startsAt", with = "time_format")]
    pub starts_at: DateTime<Utc>,
    #[serde(rename = "endsAt", with = "time_format")]
    pub ends_at: DateTime<Utc>,
    #[serde(rename = "createdBy")]
    pub created_by: String,
    pub comment: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub annotations: BTreeMap<String, String>,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostableSilence {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub id: String,
    #[serde(flatten)]
    pub silence: Silence,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GettableSilence {
    pub id: String,
    pub status: SilenceStatus,
    #[serde(rename = "updatedAt", with = "time_format")]
    pub updated_at: DateTime<Utc>,
    #[serde(flatten)]
    pub silence: Silence,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SilenceStatus {
    pub state: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SilenceID {
    #[serde(rename = "silenceID")]
    pub silence_id: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VersionInfo {
    pub branch: String,
    #[serde(rename = "buildDate")]
    pub build_date: String,
    #[serde(rename = "buildUser")]
    pub build_user: String,
    #[serde(rename = "goVersion")]
    pub go_version: String,
    pub revision: String,
    pub version: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerStatus {
    pub name: String,
    pub address: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClusterStatus {
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    pub peers: Vec<PeerStatus>,
    pub status: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub original: String,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AlertmanagerStatus {
    pub cluster: ClusterStatus,
    pub config: Config,
    #[serde(with = "time_format")]
    pub uptime: DateTime<Utc>,
    #[serde(rename = "versionInfo")]
    pub version_info: VersionInfo,
}

pub fn from_proto_silence(s: &crate::silence::Silence) -> GettableSilence {
    use crate::silence::MatcherType;
    let status = match crate::silence::state_at(s, Utc::now()) {
        crate::silence::SilenceState::Active => "active",
        crate::silence::SilenceState::Pending => "pending",
        crate::silence::SilenceState::Expired => "expired",
    };
    let sets = if s.matcher_sets.is_empty() {
        vec![crate::silence::MatcherSet {
            matchers: s.matchers.clone(),
        }]
    } else {
        s.matcher_sets.clone()
    };
    let matchers = sets
        .into_iter()
        .next()
        .unwrap_or_default()
        .matchers
        .into_iter()
        .filter_map(|m| {
            let ty = MatcherType::try_from(m.r#type).ok()?;
            Some(Matcher {
                name: m.name,
                value: m.pattern,
                is_regex: matches!(ty, MatcherType::Regexp | MatcherType::NotRegexp),
                is_equal: matches!(ty, MatcherType::Equal | MatcherType::Regexp),
            })
        })
        .collect();
    let time = |t: Option<&prost_types::Timestamp>| {
        t.and_then(|t| {
            chrono::TimeZone::timestamp_opt(&Utc, t.seconds, t.nanos.max(0) as u32).single()
        })
        .unwrap_or(DateTime::<Utc>::UNIX_EPOCH)
    };
    GettableSilence {
        id: s.id.clone(),
        status: SilenceStatus {
            state: status.into(),
        },
        updated_at: time(s.updated_at.as_ref()),
        silence: Silence {
            matchers,
            starts_at: time(s.starts_at.as_ref()),
            ends_at: time(s.ends_at.as_ref()),
            created_by: s.created_by.clone(),
            comment: s.comment.clone(),
            annotations: s
                .annotations
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
        },
    }
}
pub fn to_proto_silence(s: &PostableSilence) -> Result<crate::silence::Silence, String> {
    use crate::silence::{Matcher, MatcherSet, MatcherType};
    let ts = |t: DateTime<Utc>| {
        Some(prost_types::Timestamp {
            seconds: t.timestamp(),
            nanos: t.timestamp_subsec_nanos() as i32,
        })
    };
    let matchers = s
        .silence
        .matchers
        .iter()
        .map(|m| Matcher {
            r#type: match (m.is_regex, m.is_equal) {
                (false, true) => MatcherType::Equal as i32,
                (true, true) => MatcherType::Regexp as i32,
                (false, false) => MatcherType::NotEqual as i32,
                (true, false) => MatcherType::NotRegexp as i32,
            },
            name: m.name.clone(),
            pattern: m.value.clone(),
        })
        .collect::<Vec<_>>();
    Ok(crate::silence::Silence {
        id: s.id.clone(),
        matchers: matchers.clone(),
        starts_at: ts(s.silence.starts_at),
        ends_at: ts(s.silence.ends_at),
        updated_at: ts(Utc::now()),
        created_by: s.silence.created_by.clone(),
        comment: s.silence.comment.clone(),
        annotations: s
            .silence
            .annotations
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect(),
        matcher_sets: vec![MatcherSet { matchers }],
        ..Default::default()
    })
}

/// Alertmanager's API sorts active, pending, expired, then by expiration or
/// start time depending on state.
pub fn sort_silences(sils: &mut [GettableSilence]) {
    fn order(s: &str) -> u8 {
        match s {
            "active" => 1,
            "pending" => 2,
            "expired" => 3,
            _ => 4,
        }
    }
    sils.sort_by(|a, b| {
        let oa = order(&a.status.state);
        let ob = order(&b.status.state);
        oa.cmp(&ob).then_with(|| match oa {
            1 => a.silence.ends_at.cmp(&b.silence.ends_at),
            2 => a.silence.starts_at.cmp(&b.silence.starts_at),
            3 => b.silence.ends_at.cmp(&a.silence.ends_at),
            _ => a.id.cmp(&b.id),
        })
    });
}

/// Convert a postable API alert into the provider representation.
pub fn postable_to_provider(alert: &PostableAlert) -> crate::provider::Alert {
    crate::provider::Alert {
        labels: alert.labels.clone(),
        annotations: alert.annotations.clone(),
        starts_at: alert.starts_at.unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
        ends_at: alert.ends_at.unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
        generator_url: alert.generator_url.clone(),
        updated_at: Utc::now(),
        timeout: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn alert_json_shape() {
        let a = GettableAlert {
            labels: BTreeMap::from([("a".into(), "b".into())]),
            annotations: BTreeMap::new(),
            starts_at: Utc::now(),
            ends_at: Utc::now(),
            generator_url: String::new(),
            fingerprint: "f".into(),
            status: AlertStatus {
                state: "active".into(),
                silenced_by: vec![],
                inhibited_by: vec![],
                muted_by: vec![],
            },
            receivers: vec![ReceiverReference { name: "r".into() }],
            updated_at: Utc::now(),
        };
        let v = serde_json::to_value(a).unwrap();
        assert!(v.get("labels").is_some());
        assert!(v.get("receivers").is_some());
        assert!(v.get("startsAt").is_some());
    }
    #[test]
    fn silence_json_shape() {
        let s = GettableSilence {
            id: "id".into(),
            status: SilenceStatus {
                state: "active".into(),
            },
            updated_at: Utc::now(),
            silence: Silence {
                matchers: vec![Matcher {
                    name: "a".into(),
                    value: "b".into(),
                    is_regex: false,
                    is_equal: true,
                }],
                starts_at: Utc::now(),
                ends_at: Utc::now(),
                created_by: "me".into(),
                comment: "c".into(),
                annotations: BTreeMap::new(),
            },
        };
        let v = serde_json::to_value(s).unwrap();
        assert!(v.get("createdBy").is_some());
        assert!(v.get("isRegex").is_none());
        assert_eq!(v["matchers"][0]["isRegex"], false);
    }
}
