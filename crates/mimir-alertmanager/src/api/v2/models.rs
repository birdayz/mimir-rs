//! API v2 JSON models with Alertmanager's exact field names.

use chrono::{DateTime, SecondsFormat, TimeZone, Utc};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::BTreeMap;

/// Format Go's `time.ParseInLocation("2006-01-02", s, time.UTC)` error, which
/// `go-openapi/strfmt.ParseDateTime` returns as `lastError` when all layouts fail.
fn go_date_only_parse_error(s: &str) -> String {
    let b = s.as_bytes();
    if b.len() < 4 || !b[..4].iter().all(u8::is_ascii_digit) {
        return format!("parsing time {s:?} as \"2006-01-02\": cannot parse {s:?} as \"2006\"");
    }
    let year: i32 = s[..4].parse().unwrap_or(0);
    let rest = &s[4..];
    if !rest.starts_with('-') {
        return format!("parsing time {s:?} as \"2006-01-02\": cannot parse {rest:?} as \"-\"");
    }
    let rest = &rest[1..];
    if rest.len() < 2 || !rest.as_bytes()[..2].iter().all(u8::is_ascii_digit) {
        return format!("parsing time {s:?} as \"2006-01-02\": cannot parse {rest:?} as \"01\"");
    }
    let month: u32 = rest[..2].parse().unwrap_or(0);
    let rest = &rest[2..];
    if !rest.starts_with('-') {
        return format!("parsing time {s:?} as \"2006-01-02\": cannot parse {rest:?} as \"-\"");
    }
    let rest = &rest[1..];
    if rest.len() < 2 || !rest.as_bytes()[..2].iter().all(u8::is_ascii_digit) {
        return format!("parsing time {s:?} as \"2006-01-02\": cannot parse {rest:?} as \"02\"");
    }
    let day: u32 = rest[..2].parse().unwrap_or(0);
    let tail = &rest[2..];
    if !(1..=12).contains(&month) {
        return format!("parsing time {s:?}: month out of range");
    }
    if chrono::NaiveDate::from_ymd_opt(year, month, day).is_none() {
        return format!("parsing time {s:?}: day out of range");
    }
    if !tail.is_empty() {
        return format!("parsing time {s:?} as \"2006-01-02\": extra text: {tail:?}");
    }
    format!("parsing time {s:?} as \"2006-01-02\": cannot parse {s:?} as \"2006\"")
}

/// Go `go-openapi/strfmt.ParseDateTime`: matches the exact 11 layouts in
/// `strfmt.DateTimeFormats` (including colonless offsets ONLY for exact 3-digit
/// millisecond and 6-digit microsecond fractional layouts).
pub fn parse_strfmt_datetime(s: &str) -> Result<DateTime<Utc>, String> {
    if s.is_empty() {
        return Ok(DateTime::<Utc>::UNIX_EPOCH);
    }
    let b = s.as_bytes();
    if b.len() < 10
        || !b[..4].iter().all(u8::is_ascii_digit)
        || b[4] != b'-'
        || !b[5..7].iter().all(u8::is_ascii_digit)
        || b[7] != b'-'
        || !b[8..10].iter().all(u8::is_ascii_digit)
    {
        return Err(go_date_only_parse_error(s));
    }
    let year: i32 = s[..4].parse().map_err(|_| go_date_only_parse_error(s))?;
    let month: u32 = s[5..7].parse().map_err(|_| go_date_only_parse_error(s))?;
    let day: u32 = s[8..10].parse().map_err(|_| go_date_only_parse_error(s))?;
    let Some(date) = chrono::NaiveDate::from_ymd_opt(year, month, day) else {
        return Err(go_date_only_parse_error(s));
    };
    let tail = &s[10..];
    if tail.is_empty() {
        // ISO8601TimeUniversalSortableDateTimePatternShortForm ("2006-01-02")
        return date
            .and_hms_opt(0, 0, 0)
            .map(|ndt| ndt.and_utc())
            .ok_or_else(|| go_date_only_parse_error(s));
    }
    let sep = tail.as_bytes()[0];
    if sep != b'T' && sep != b' ' {
        return Err(go_date_only_parse_error(s));
    }
    let time_part = &tail[1..];
    let tb = time_part.as_bytes();
    // Go time/format.go:1145-1149: stdHour ("15") uses getnum(value, false) -> 1 or 2 digits;
    // minute ("04") and second ("05") remain strictly 2 digits.
    let hour_len = if tb.len() >= 2 && tb[0].is_ascii_digit() && tb[1].is_ascii_digit() {
        2
    } else if !tb.is_empty() && tb[0].is_ascii_digit() {
        1
    } else {
        return Err(go_date_only_parse_error(s));
    };
    if tb.len() < hour_len + 3
        || tb[hour_len] != b':'
        || !tb[hour_len + 1..hour_len + 3]
            .iter()
            .all(u8::is_ascii_digit)
    {
        return Err(go_date_only_parse_error(s));
    }
    let hour: u32 = time_part[..hour_len].parse().unwrap_or(99);
    let min: u32 = time_part[hour_len + 1..hour_len + 3].parse().unwrap_or(99);
    let after_hm = &time_part[hour_len + 3..];
    // Go time/format.go:1150-1165, 1494-1517: after seconds, accept optional '.' or ','
    // followed by 1+ digits, consuming all digits and truncating to nanoseconds.
    fn parse_optional_frac(input: &str) -> (u32, usize, &str) {
        let ib = input.as_bytes();
        if ib.len() >= 2 && matches!(ib[0], b'.' | b',') && ib[1].is_ascii_digit() {
            let after_sep = &input[1..];
            let digits = after_sep.bytes().take_while(u8::is_ascii_digit).count();
            let mut scale = 100_000_000u32;
            let mut ns = 0u32;
            for &d in &after_sep.as_bytes()[..digits.min(9)] {
                ns += u32::from(d - b'0') * scale;
                scale /= 10;
            }
            (ns, digits, &after_sep[digits..])
        } else {
            (0, 0, input)
        }
    }

    if sep == b' ' {
        // ISO8601TimeUniversalSortableDateTimePattern ("2006-01-02 15:04:05")
        if after_hm.len() < 3
            || after_hm.as_bytes()[0] != b':'
            || !after_hm.as_bytes()[1..3].iter().all(u8::is_ascii_digit)
        {
            return Err(go_date_only_parse_error(s));
        }
        let sec: u32 = after_hm[1..3].parse().unwrap_or(99);
        let (nanos, _, rem) = parse_optional_frac(&after_hm[3..]);
        if !rem.is_empty() {
            return Err(go_date_only_parse_error(s));
        }
        return date
            .and_hms_nano_opt(hour, min, sec, nanos)
            .map(|ndt| ndt.and_utc())
            .ok_or_else(|| go_date_only_parse_error(s));
    }
    // sep == b'T'
    if after_hm.is_empty() || after_hm == "Z" {
        // ISO8601TimeWithReducedPrecisionLocaltime / ISO8601TimeWithReducedPrecision
        return date
            .and_hms_opt(hour, min, 0)
            .map(|ndt| ndt.and_utc())
            .ok_or_else(|| go_date_only_parse_error(s));
    }
    if after_hm.len() < 3
        || after_hm.as_bytes()[0] != b':'
        || !after_hm.as_bytes()[1..3].iter().all(u8::is_ascii_digit)
    {
        return Err(go_date_only_parse_error(s));
    }
    let sec: u32 = after_hm[1..3].parse().unwrap_or(99);
    let (nanos, frac_len, rem) = parse_optional_frac(&after_hm[3..]);
    if rem.is_empty() {
        // ISO8601LocalTime ("2006-01-02T15:04:05") in UTC, with Go's implicit fractional seconds.
        return date
            .and_hms_nano_opt(hour, min, sec, nanos)
            .map(|ndt| ndt.and_utc())
            .ok_or_else(|| go_date_only_parse_error(s));
    }
    let offset_secs: i32 = if rem == "Z" {
        0
    } else {
        let rb = rem.as_bytes();
        let sign = match rb.first() {
            Some(b'+') => 1i32,
            Some(b'-') => -1i32,
            _ => return Err(go_date_only_parse_error(s)),
        };
        if rb.len() == 6
            && rb[3] == b':'
            && rb[1..3].iter().all(u8::is_ascii_digit)
            && rb[4..6].iter().all(u8::is_ascii_digit)
        {
            let oh: i32 = rem[1..3].parse().unwrap_or(99);
            let om: i32 = rem[4..6].parse().unwrap_or(99);
            if oh > 23 || om > 59 {
                return Err(go_date_only_parse_error(s));
            }
            sign * (oh * 3600 + om * 60)
        } else if rb.len() == 5
            && (frac_len == 3 || frac_len == 6)
            && rb[1..5].iter().all(u8::is_ascii_digit)
        {
            // Colonless offsets are ONLY accepted by RFC3339MillisNoColon (.000Z0700)
            // and RFC3339MicroNoColon (.000000Z0700) in strfmt.DateTimeFormats.
            let oh: i32 = rem[1..3].parse().unwrap_or(99);
            let om: i32 = rem[3..5].parse().unwrap_or(99);
            if oh > 23 || om > 59 {
                return Err(go_date_only_parse_error(s));
            }
            sign * (oh * 3600 + om * 60)
        } else {
            return Err(go_date_only_parse_error(s));
        }
    };
    let Some(ndt) = date.and_hms_nano_opt(hour, min, sec, nanos) else {
        return Err(go_date_only_parse_error(s));
    };
    let Some(offset) = chrono::FixedOffset::east_opt(offset_secs) else {
        return Err(go_date_only_parse_error(s));
    };
    offset
        .from_local_datetime(&ndt)
        .single()
        .map(|dt| dt.with_timezone(&Utc))
        .ok_or_else(|| go_date_only_parse_error(s))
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
    // Go's model field order is labels then name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub labels: BTreeMap<String, String>,
    pub name: String,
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

/// Convert a postable API alert into the provider representation, preserving
/// omitted timestamps as Go zero time (year 1) so explicit Unix epoch values
/// are never mistaken for missing timestamps.
pub fn postable_to_provider(alert: &PostableAlert) -> crate::provider::Alert {
    crate::provider::Alert {
        labels: alert.labels.clone(),
        annotations: alert.annotations.clone(),
        starts_at: alert.starts_at.unwrap_or_else(crate::util::go_zero_time),
        ends_at: alert.ends_at.unwrap_or_else(crate::util::go_zero_time),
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
    #[test]
    fn strfmt_datetime_exact_layouts_and_colonless_offset_boundaries() {
        // F42/F43: match go-openapi/strfmt.DateTimeFormats exactly.
        assert_eq!(
            parse_strfmt_datetime("").unwrap(),
            DateTime::<Utc>::UNIX_EPOCH
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 0, 0, 0).unwrap()
        );
        // Single-digit hour (Go stdHour "15"): local with fraction, offset, reduced-precision.
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T9:20:30.125").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 9, 20, 30).unwrap()
                + chrono::Duration::milliseconds(125)
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T9:20:30+02:00").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 7, 20, 30).unwrap()
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T9:20Z").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 9, 20, 0).unwrap()
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01 9:20:30").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 9, 20, 30).unwrap()
        );
        // Single-digit minute/second must still be rejected.
        assert!(parse_strfmt_datetime("2030-05-01T09:5:30Z").is_err());
        assert!(parse_strfmt_datetime("2030-05-01T09:20:5Z").is_err());
        assert_eq!(
            parse_strfmt_datetime("2030-05-01 10:20:30").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 10, 20, 30).unwrap()
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T10:20").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 10, 20, 0).unwrap()
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T10:20Z").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 10, 20, 0).unwrap()
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T10:20:30").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 10, 20, 30).unwrap()
        );
        // F3: Go implicit fractional seconds on local T/space layouts, comma separator, and >9 digits.
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T10:20:30.125").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 10, 20, 30).unwrap()
                + chrono::Duration::milliseconds(125)
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01 10:20:30,25").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 10, 20, 30).unwrap()
                + chrono::Duration::milliseconds(250)
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T10:20:30.123456789999").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 10, 20, 30).unwrap()
                + chrono::Duration::nanoseconds(123_456_789)
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T10:20:30,123456789999Z").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 10, 20, 30).unwrap()
                + chrono::Duration::nanoseconds(123_456_789)
        );
        // Offset conversion to UTC
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T10:20:30+02:30").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 7, 50, 30).unwrap()
        );
        // Colonless offset accepted ONLY for exact 3-digit millis and 6-digit micros
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T10:20:30.123+0230").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 7, 50, 30).unwrap()
                + chrono::Duration::milliseconds(123)
        );
        assert_eq!(
            parse_strfmt_datetime("2030-05-01T10:20:30.123456-0100").unwrap(),
            Utc.with_ymd_and_hms(2030, 5, 1, 11, 20, 30).unwrap()
                + chrono::Duration::microseconds(123456)
        );
        // Colonless offset REJECTED when no fraction or non-3/6 fraction digits
        for bad in [
            "2030-05-01T10:20:30+0230",
            "2030-05-01T10:20:30.1+0230",
            "2030-05-01T10:20:30.12+0230",
            "2030-05-01T10:20:30.1234+0230",
            "2030-05-01T10:20:30.123456789+0230",
        ] {
            let err = parse_strfmt_datetime(bad).unwrap_err();
            assert!(
                err.contains(r#"as "2006-01-02""#),
                "expected rejection for {bad}: {err}"
            );
        }
    }
    #[test]
    fn matcher_direct_deserializer_handles_omitted_null_and_false_is_equal() {
        // F70: exercise Matcher's deserialize_is_equal directly.
        let omitted: Matcher =
            serde_json::from_str(r#"{"name":"a","value":"b","isRegex":false}"#).unwrap();
        assert!(omitted.is_equal);
        let null_eq: Matcher =
            serde_json::from_str(r#"{"name":"a","value":"b","isRegex":false,"isEqual":null}"#)
                .unwrap();
        assert!(null_eq.is_equal);
        let false_eq: Matcher =
            serde_json::from_str(r#"{"name":"a","value":"b","isRegex":false,"isEqual":false}"#)
                .unwrap();
        assert!(!false_eq.is_equal);
    }
}
