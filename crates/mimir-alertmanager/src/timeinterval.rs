//! Time interval parsing and matching, ported from Prometheus Alertmanager.
//!
//! The YAML representation uses inclusive ranges such as monday:friday and
//! exclusive-end time ranges such as 09:00-17:00. Named locations are read
//! from the system zoneinfo database so daylight-saving transitions match Go.

use chrono::{DateTime, Datelike, FixedOffset, Offset, TimeZone, Timelike, Utc, Weekday};
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::fmt;
use std::fs;
use std::path::Path;

/// A named location together with the rules needed to resolve UTC offsets.
#[derive(Debug, Clone)]
pub struct Location {
    name: String,
    kind: LocationKind,
}

#[derive(Debug, Clone)]
enum LocationKind {
    Utc,
    Fixed(FixedOffset, String),
    Zone(ZoneInfo),
}

const PLATFORM_ZONE_SOURCES: &[&str] = &[
    "/usr/share/zoneinfo",
    "/usr/share/lib/zoneinfo",
    "/usr/lib/locale/TZ",
    "/usr/lib/zoneinfo",
    "/etc/zoneinfo",
];

impl Location {
    /// Resolve a location name using Go `time.LoadLocation` semantics.
    pub fn load(name: &str) -> Result<Self, String> {
        let tz = std::env::var("TZ").ok();
        let zoneinfo = std::env::var("ZONEINFO").ok();
        Self::load_with_env(name, tz.as_deref(), zoneinfo.as_deref())
    }

    fn load_with_env(
        name: &str,
        tz: Option<&str>,
        zoneinfo: Option<&str>,
    ) -> Result<Self, String> {
        match name {
            "" | "UTC" => Ok(Self {
                name: "UTC".into(),
                kind: LocationKind::Utc,
            }),
            "Local" => Ok(Self::init_local(tz, zoneinfo)),
            _ => {
                if name.contains("..") || name.starts_with('/') || name.starts_with('\\') {
                    return Err("time: invalid location name".into());
                }
                if let Some(zi) = zoneinfo.filter(|s| !s.is_empty()) {
                    if let Some(bytes) = load_tzinfo_from_dir_or_zip(zi, name)? {
                        return ZoneInfo::parse(&bytes)
                            .map(|z| Self {
                                name: name.into(),
                                kind: LocationKind::Zone(z),
                            })
                            .map_err(|e| format!("unable to parse timezone {name}: {e}"));
                    }
                }
                for base in PLATFORM_ZONE_SOURCES {
                    if let Ok(Some(bytes)) = load_tzinfo_from_dir_or_zip(base, name) {
                        return ZoneInfo::parse(&bytes)
                            .map(|z| Self {
                                name: name.into(),
                                kind: LocationKind::Zone(z),
                            })
                            .map_err(|e| format!("unable to parse timezone {name}: {e}"));
                    }
                }
                match name {
                    "Etc/UTC" | "Zulu" => Ok(Self {
                        name: name.into(),
                        kind: LocationKind::Utc,
                    }),
                    "Etc/GMT" | "GMT" => Ok(Self {
                        name: name.into(),
                        kind: LocationKind::Fixed(Utc.fix(), "GMT".into()),
                    }),
                    _ => Err(format!("unknown time zone {name}")),
                }
            }
        }
    }

    /// Go `time/zoneinfo_unix.go:initLocal`:
    /// - unset TZ -> /etc/localtime (or UTC fallback)
    /// - empty TZ -> UTC
    /// - TZ starting with optional ':' then '/' -> file path
    /// - TZ non-empty named zone -> load from ZONEINFO/platform sources (or UTC fallback)
    fn init_local(tz: Option<&str>, zoneinfo: Option<&str>) -> Self {
        match tz {
            None => {
                if let Ok(bytes) = fs::read("/etc/localtime") {
                    if let Ok(z) = ZoneInfo::parse(&bytes) {
                        return Self {
                            name: "Local".into(),
                            kind: LocationKind::Zone(z),
                        };
                    }
                }
            }
            Some("") => {}
            Some(raw) => {
                let tz_val = raw.strip_prefix(':').unwrap_or(raw);
                if tz_val.starts_with('/') {
                    if let Ok(bytes) = fs::read(tz_val) {
                        if let Ok(z) = ZoneInfo::parse(&bytes) {
                            let loc_name = if tz_val == "/etc/localtime" {
                                "Local"
                            } else {
                                tz_val
                            };
                            return Self {
                                name: loc_name.into(),
                                kind: LocationKind::Zone(z),
                            };
                        }
                    }
                } else if !tz_val.is_empty() && tz_val != "UTC" {
                    if let Some(zi) = zoneinfo.filter(|s| !s.is_empty()) {
                        if let Ok(Some(bytes)) = load_tzinfo_from_dir_or_zip(zi, tz_val) {
                            if let Ok(z) = ZoneInfo::parse(&bytes) {
                                return Self {
                                    name: tz_val.into(),
                                    kind: LocationKind::Zone(z),
                                };
                            }
                        }
                    }
                    for base in PLATFORM_ZONE_SOURCES {
                        if let Ok(Some(bytes)) = load_tzinfo_from_dir_or_zip(base, tz_val) {
                            if let Ok(z) = ZoneInfo::parse(&bytes) {
                                return Self {
                                    name: tz_val.into(),
                                    kind: LocationKind::Zone(z),
                                };
                            }
                        }
                    }
                }
            }
        }
        Self {
            name: "UTC".into(),
            kind: LocationKind::Utc,
        }
    }

    /// Convert a UTC timestamp into this location, returning both the converted
    /// timestamp and the active zone abbreviation (e.g. \`EST\` / \`EDT\`, \`UTC\`).
    pub fn convert_with_name(&self, t: DateTime<Utc>) -> (DateTime<FixedOffset>, String) {
        match &self.kind {
            LocationKind::Utc => (t.with_timezone(&Utc).fixed_offset(), "UTC".into()),
            LocationKind::Fixed(o, abbr) => (t.with_timezone(o), abbr.clone()),
            LocationKind::Zone(z) => {
                let (off, abbr) = z.zone_at(t.timestamp());
                (t.with_timezone(&off), abbr)
            }
        }
    }

    /// Convert a UTC timestamp into this location.
    pub fn convert(&self, t: DateTime<Utc>) -> DateTime<FixedOffset> {
        self.convert_with_name(t).0
    }
}

impl fmt::Display for Location {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.name)
    }
}
impl Serialize for Location {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&self.name)
    }
}
impl<'de> Deserialize<'de> for Location {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let s = String::deserialize(d)?;
        Self::load(&s).map_err(serde::de::Error::custom)
    }
}
fn load_tzinfo_from_dir_or_zip(source: &str, name: &str) -> Result<Option<Vec<u8>>, String> {
    let base = Path::new(source);
    if base.is_dir() {
        let p = base.join(name);
        if p.is_file() {
            return fs::read(&p)
                .map(Some)
                .map_err(|e| format!("unable to read timezone {name}: {e}"));
        }
        return Ok(None);
    }
    if base.is_file() {
        return load_tzinfo_from_zip(base, name);
    }
    Ok(None)
}

/// Minimal safe ZIP reader matching Go `time/zoneinfo_read.go:loadTzinfoFromZip`
/// (supports STORED and DEFLATED entries).
fn load_tzinfo_from_zip(zip_path: &Path, name: &str) -> Result<Option<Vec<u8>>, String> {
    use std::io::Read;
    const MAX_TZIF_BYTES: u64 = 16 * 1024 * 1024;
    let buf = fs::read(zip_path).map_err(|e| format!("unable to read zoneinfo zip: {e}"))?;
    if buf.len() < 22 {
        return Ok(None);
    }
    let min_eocd = buf.len().saturating_sub(22 + 65535);
    let mut eocd = None;
    let mut pos = buf.len() - 22;
    loop {
        if &buf[pos..pos + 4] == b"PK\x05\x06" {
            eocd = Some(pos);
            break;
        }
        if pos == min_eocd {
            break;
        }
        pos -= 1;
    }
    let Some(eocd) = eocd else {
        return Ok(None);
    };
    let entries = u16::from_le_bytes([buf[eocd + 10], buf[eocd + 11]]) as usize;
    let cd_offset = u32::from_le_bytes([
        buf[eocd + 16],
        buf[eocd + 17],
        buf[eocd + 18],
        buf[eocd + 19],
    ]) as usize;
    let mut cur = cd_offset;
    for _ in 0..entries {
        if cur + 46 > buf.len() || &buf[cur..cur + 4] != b"PK\x01\x02" {
            break;
        }
        let method = u16::from_le_bytes([buf[cur + 10], buf[cur + 11]]);
        let comp_size = u32::from_le_bytes([
            buf[cur + 20],
            buf[cur + 21],
            buf[cur + 22],
            buf[cur + 23],
        ]) as usize;
        let name_len = u16::from_le_bytes([buf[cur + 28], buf[cur + 29]]) as usize;
        let extra_len = u16::from_le_bytes([buf[cur + 30], buf[cur + 31]]) as usize;
        let comment_len = u16::from_le_bytes([buf[cur + 32], buf[cur + 33]]) as usize;
        let local_off = u32::from_le_bytes([
            buf[cur + 42],
            buf[cur + 43],
            buf[cur + 44],
            buf[cur + 45],
        ]) as usize;
        let Some(entry_name) = buf.get(cur + 46..cur + 46 + name_len) else {
            break;
        };
        if entry_name == name.as_bytes() {
            if local_off + 30 > buf.len() || &buf[local_off..local_off + 4] != b"PK\x03\x04" {
                return Err(format!("corrupt zip header for timezone {name}"));
            }
            let l_name_len =
                u16::from_le_bytes([buf[local_off + 26], buf[local_off + 27]]) as usize;
            let l_extra_len =
                u16::from_le_bytes([buf[local_off + 28], buf[local_off + 29]]) as usize;
            let data_start = local_off + 30 + l_name_len + l_extra_len;
            let Some(raw) = buf.get(data_start..data_start.saturating_add(comp_size)) else {
                return Err(format!("truncated zip entry for timezone {name}"));
            };
            return match method {
                0 => Ok(Some(raw.to_vec())),
                8 => {
                    let mut dec = flate2::read::DeflateDecoder::new(raw).take(MAX_TZIF_BYTES);
                    let mut out = Vec::new();
                    dec.read_to_end(&mut out)
                        .map_err(|e| format!("unable to inflate timezone {name}: {e}"))?;
                    Ok(Some(out))
                }
                other => Err(format!(
                    "unsupported zip compression method {other} for timezone {name}"
                )),
            };
        }
        cur = cur + 46 + name_len + extra_len + comment_len;
    }
    Ok(None)
}

/// Inclusive integer range used by calendar interval fields.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InclusiveRange {
    pub begin: u32,
    pub end: u32,
}
impl InclusiveRange {
    fn parse(
        s: &str,
        names: &[(&str, u32)],
        min: u32,
        max: u32,
        kind: &str,
    ) -> Result<Self, String> {
        let lower = s.to_ascii_lowercase();
        let mut p = lower.split(':');
        let a = p.next().unwrap_or_default();
        let b = p.next();
        if p.next().is_some() {
            return Err(format!("couldn't parse range {s}, invalid format"));
        }
        let one = |v: &str| -> Result<u32, String> {
            if let Some((_, n)) = names.iter().find(|(name, _)| *name == v) {
                return Ok(*n);
            }
            let n: u32 = v
                .parse()
                .map_err(|_| format!("{v} is not a valid {kind}"))?;
            if n < min || n > max {
                return Err(format!("{s} is not a valid {kind}: out of range"));
            }
            Ok(n)
        };
        let begin = one(a)?;
        let end = match b {
            Some(v) => one(v)?,
            None => begin,
        };
        if begin > end {
            return Err(format!("start {kind} cannot be before end {kind}"));
        }
        Ok(Self { begin, end })
    }
}
fn serialize_range<S: Serializer>(r: &InclusiveRange, s: S) -> Result<S::Ok, S::Error> {
    if r.begin == r.end {
        s.serialize_str(&r.begin.to_string())
    } else {
        s.serialize_str(&format!("{}:{}", r.begin, r.end))
    }
}

macro_rules! range_type {
    ($name:ident, $kind:literal, $min:expr, $max:expr, $names:expr) => {
        range_type!($name, $kind, $min, $max, $names, serialize_range);
    };
    ($name:ident, $kind:literal, $min:expr, $max:expr, $names:expr, $ser:ident) => {
        #[doc = concat!("Inclusive range for ", $kind, ".")]
        #[derive(Debug, Clone, Copy, PartialEq, Eq)]
        pub struct $name(pub InclusiveRange);
        impl Serialize for $name {
            fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
                $ser(&self.0, s)
            }
        }
        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
                struct V;
                impl<'de> serde::de::Visitor<'de> for V {
                    type Value = $name;
                    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                        f.write_str("a range")
                    }
                    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Self::Value, E> {
                        InclusiveRange::parse(v, $names, $min, $max, $kind)
                            .map($name)
                            .map_err(E::custom)
                    }
                    fn visit_u64<E: serde::de::Error>(self, v: u64) -> Result<Self::Value, E> {
                        if v < $min as u64 || v > $max as u64 {
                            return Err(E::custom(format!("{} out of range", v)));
                        }
                        Ok($name(InclusiveRange {
                            begin: v as u32,
                            end: v as u32,
                        }))
                    }
                    fn visit_i64<E: serde::de::Error>(self, v: i64) -> Result<Self::Value, E> {
                        if v < 0 {
                            return Err(E::custom("negative value out of range"));
                        }
                        self.visit_u64(v as u64)
                    }
                }
                d.deserialize_any(V)
            }
        }
    };
}

const DAYS: &[(&str, u32)] = &[
    ("sunday", 0),
    ("monday", 1),
    ("tuesday", 2),
    ("wednesday", 3),
    ("thursday", 4),
    ("friday", 5),
    ("saturday", 6),
];
const MONTHS: &[(&str, u32)] = &[
    ("january", 1),
    ("february", 2),
    ("march", 3),
    ("april", 4),
    ("may", 5),
    ("june", 6),
    ("july", 7),
    ("august", 8),
    ("september", 9),
    ("october", 10),
    ("november", 11),
    ("december", 12),
];
/// Go `WeekdayRange.MarshalText`: weekday names, e.g. "monday:friday".
fn serialize_weekdays<S: Serializer>(r: &InclusiveRange, s: S) -> Result<S::Ok, S::Error> {
    let name = |d: u32| {
        DAYS.iter()
            .find(|(_, n)| *n == d)
            .map(|(name, _)| *name)
            .ok_or_else(|| serde::ser::Error::custom(format!("unable to convert {d} into weekday string")))
    };
    if r.begin == r.end {
        s.serialize_str(name(r.begin)?)
    } else {
        s.serialize_str(&format!("{}:{}", name(r.begin)?, name(r.end)?))
    }
}
range_type!(WeekdayRange, "day of the week", 0, 6, DAYS, serialize_weekdays);
range_type!(MonthRange, "month", 1, 12, MONTHS);
range_type!(YearRange, "year", 0, 9999, &[]);

/// Day-of-month range. Negative values count backwards from month end (-1 is last day).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DayOfMonthRange(pub InclusiveRange);
impl Serialize for DayOfMonthRange {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        serialize_range(&self.0, s)
    }
}
impl<'de> Deserialize<'de> for DayOfMonthRange {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        let text = String::deserialize(d)?;
        let lower = text.to_ascii_lowercase();
        let mut p = lower.split(':');
        let a = p.next().unwrap_or_default();
        let b = p.next();
        if p.next().is_some() {
            return Err(serde::de::Error::custom(
                "couldn't parse range, invalid format",
            ));
        }
        let one = |v: &str| -> Result<i32, String> {
            let n: i32 = v
                .parse()
                .map_err(|_| format!("{v} is not a valid day of the month"))?;
            if n == 0 || !(-31..=31).contains(&n) {
                return Err(format!("{n} is not a valid day of the month: out of range"));
            }
            Ok(n)
        };
        let begin = one(a).map_err(serde::de::Error::custom)?;
        let end = match b {
            Some(v) => one(v).map_err(serde::de::Error::custom)?,
            None => begin,
        };
        if begin < 0 && end > 0 {
            return Err(serde::de::Error::custom(
                "end day must be negative if start day is negative",
            ));
        }
        let cb = if begin < 0 { 28 + begin } else { begin };
        let ce = if end < 0 { 28 + end } else { end };
        if cb > ce {
            return Err(serde::de::Error::custom(format!(
                "end day {end} is always before start day {begin}"
            )));
        }
        Ok(Self(InclusiveRange {
            begin: begin as u32,
            end: end as u32,
        }))
    }
}
impl DayOfMonthRange {
    /// Signed begin/end values, preserving negative-month-day semantics.
    pub fn signed(&self) -> (i32, i32) {
        (self.0.begin as i32, self.0.end as i32)
    }
}

/// Minutes since midnight. The end minute is exclusive; 24:00 is allowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TimeRange {
    pub start_minute: u32,
    pub end_minute: u32,
}
impl TimeRange {
    fn parse(s: &str) -> Result<u32, String> {
        let (h, m) = s
            .split_once(':')
            .ok_or_else(|| format!("couldn't parse timestamp {s}, invalid format"))?;
        if h.len() != 2 || m.len() != 2 || !h.bytes().chain(m.bytes()).all(|b| b.is_ascii_digit()) {
            return Err(format!("couldn't parse timestamp {s}, invalid format"));
        }
        let h: u32 = h.parse().map_err(|_| format!("invalid timestamp {s}"))?;
        let m: u32 = m.parse().map_err(|_| format!("invalid timestamp {s}"))?;
        if h > 24 || m > 59 || (h == 24 && m != 0) {
            return Err(format!("timestamp {s} out of range"));
        }
        Ok(h * 60 + m)
    }
}
impl Serialize for TimeRange {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct R {
            start_time: String,
            end_time: String,
        }
        R {
            start_time: format!(
                "{:02}:{:02}",
                self.start_minute / 60,
                self.start_minute % 60
            ),
            end_time: format!("{:02}:{:02}", self.end_minute / 60, self.end_minute % 60),
        }
        .serialize(s)
    }
}
impl<'de> Deserialize<'de> for TimeRange {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct R {
            start_time: String,
            end_time: String,
        }
        let r = R::deserialize(d)?;
        if r.start_time.is_empty() || r.end_time.is_empty() {
            return Err(serde::de::Error::custom(
                "both start and end times must be provided",
            ));
        }
        let start = Self::parse(&r.start_time).map_err(serde::de::Error::custom)?;
        let end = Self::parse(&r.end_time).map_err(serde::de::Error::custom)?;
        if start >= end {
            return Err(serde::de::Error::custom(
                "start time cannot be equal or greater than end time",
            ));
        }
        Ok(Self {
            start_minute: start,
            end_minute: end,
        })
    }
}

/// A complete time interval. Empty fields are wildcards.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TimeInterval {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub times: Vec<TimeRange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub weekdays: Vec<WeekdayRange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub days_of_month: Vec<DayOfMonthRange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub months: Vec<MonthRange>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub years: Vec<YearRange>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub location: Option<Location>,
}
impl TimeInterval {
    /// Return true when the timestamp belongs to all specified dimensions.
    pub fn contains(&self, t: DateTime<Utc>) -> bool {
        let t = match &self.location {
            Some(l) => l.convert(t),
            None => t.fixed_offset(),
        };
        let minute = t.hour() * 60 + t.minute();
        if !self.times.is_empty()
            && !self
                .times
                .iter()
                .any(|r| minute >= r.start_minute && minute < r.end_minute)
        {
            return false;
        }
        if !self.days_of_month.is_empty() {
            let dim = days_in_month(t.year(), t.month()) as i32;
            let day = t.day() as i32;
            let ok = self.days_of_month.iter().any(|r| {
                let (b, e) = r.signed();
                let begin = if b < 0 { dim + b + 1 } else { b };
                let end = if e < 0 { dim + e + 1 } else { e };
                if begin > dim {
                    return false;
                }
                day >= begin.clamp(-dim, dim) && day <= end.clamp(-dim, dim)
            });
            if !ok {
                return false;
            }
        }
        if !self.months.is_empty()
            && !self
                .months
                .iter()
                .any(|r| t.month() >= r.0.begin && t.month() <= r.0.end)
        {
            return false;
        }
        if !self.weekdays.is_empty() {
            let wd = match t.weekday() {
                Weekday::Sun => 0,
                Weekday::Mon => 1,
                Weekday::Tue => 2,
                Weekday::Wed => 3,
                Weekday::Thu => 4,
                Weekday::Fri => 5,
                Weekday::Sat => 6,
            };
            if !self
                .weekdays
                .iter()
                .any(|r| wd >= r.0.begin && wd <= r.0.end)
            {
                return false;
            }
        }
        !(!self.years.is_empty()
            && !self
                .years
                .iter()
                .any(|r| (t.year() as u32) >= r.0.begin && (t.year() as u32) <= r.0.end))
    }
}
fn days_in_month(year: i32, month: u32) -> u32 {
    let (ny, nm) = if month == 12 {
        (year + 1, 1)
    } else {
        (year, month + 1)
    };
    let first = Utc.with_ymd_and_hms(year, month, 1, 0, 0, 0).single();
    let next = Utc.with_ymd_and_hms(ny, nm, 1, 0, 0, 0).single();
    match (first, next) {
        (Some(a), Some(b)) => (b - a).num_days() as u32,
        _ => 30,
    }
}

/// A collection of named intervals used by a route.
#[derive(Debug, Clone, Default)]
pub struct Intervener {
    intervals: std::collections::HashMap<String, Vec<TimeInterval>>,
}
impl Intervener {
    pub fn new(intervals: std::collections::HashMap<String, Vec<TimeInterval>>) -> Self {
        Self { intervals }
    }
    /// Returns whether any named interval is active, and the matching names.
    pub fn mutes(
        &self,
        names: &[String],
        now: DateTime<Utc>,
    ) -> Result<(bool, Vec<String>), String> {
        let mut active = Vec::new();
        for name in names {
            let tis = self
                .intervals
                .get(name)
                .ok_or_else(|| format!("time interval {name} doesn't exist in config"))?;
            if tis.iter().any(|ti| ti.contains(now)) {
                active.push(name.clone());
            }
        }
        Ok((!active.is_empty(), active))
    }
}

#[derive(Debug, Clone)]
struct ZoneType {
    offset: FixedOffset,
    name: String,
}

#[derive(Debug, Clone)]
struct ZoneInfo {
    transitions: Vec<i64>,
    indices: Vec<usize>,
    types: Vec<ZoneType>,
}
impl ZoneInfo {
    fn parse(data: &[u8]) -> Result<Self, String> {
        fn be32(b: &[u8], o: usize) -> Result<usize, String> {
            b.get(o..o + 4)
                .map(|x| u32::from_be_bytes([x[0], x[1], x[2], x[3]]) as usize)
                .ok_or_else(|| "truncated tzfile".into())
        }
        fn header(
            b: &[u8],
            o: usize,
        ) -> Result<(usize, usize, usize, usize, usize, usize), String> {
            if b.get(o..o + 4) != Some(b"TZif") {
                return Err("bad tzfile magic".into());
            }
            Ok((
                be32(b, o + 20)?,
                be32(b, o + 24)?,
                be32(b, o + 28)?,
                be32(b, o + 32)?,
                be32(b, o + 36)?,
                be32(b, o + 40)?,
            ))
        }
        let (ttisgmt, ttisstd, leap, timecnt, typecnt, charcnt) = header(data, 0)?;
        if typecnt == 0 {
            return Err("tzfile has no local time types".into());
        }
        let version = *data.get(4).ok_or_else(|| "truncated tzfile".to_string())?;
        let is_v2 = matches!(version, b'2' | b'3' | b'4');
        let (data_start, timecnt_actual, typecnt_actual, charcnt_actual) = if is_v2 {
            let h1 =
                44 + timecnt * 4 + timecnt + typecnt * 6 + charcnt + leap * 8 + ttisstd + ttisgmt;
            let (_isut2, _isstd2, _leap2, timecnt2, typecnt2, charcnt2) = header(data, h1)?;
            (h1 + 44, timecnt2, typecnt2, charcnt2)
        } else {
            (44, timecnt, typecnt, charcnt)
        };
        let mut o = data_start;
        let mut trans = Vec::with_capacity(timecnt_actual);
        if is_v2 {
            for _ in 0..timecnt_actual {
                let x = data
                    .get(o..o + 8)
                    .ok_or_else(|| "truncated tzfile transitions".to_string())?;
                trans.push(i64::from_be_bytes([
                    x[0], x[1], x[2], x[3], x[4], x[5], x[6], x[7],
                ]));
                o += 8;
            }
        } else {
            for _ in 0..timecnt_actual {
                let x = data
                    .get(o..o + 4)
                    .ok_or_else(|| "truncated tzfile transitions".to_string())?;
                trans.push(i64::from(i32::from_be_bytes([x[0], x[1], x[2], x[3]])));
                o += 4;
            }
        }
        let idx_start = o;
        o += timecnt_actual;
        let abbrevs_start = o + typecnt_actual * 6;
        let abbrevs = data
            .get(abbrevs_start..abbrevs_start + charcnt_actual)
            .ok_or_else(|| "truncated tzfile abbreviations".to_string())?;
        let mut types = Vec::with_capacity(typecnt_actual);
        for i in 0..typecnt_actual {
            let p = o + i * 6;
            let x = data
                .get(p..p + 6)
                .ok_or_else(|| "truncated tzfile types".to_string())?;
            let secs = i32::from_be_bytes([x[0], x[1], x[2], x[3]]);
            let off =
                FixedOffset::east_opt(secs).ok_or_else(|| "invalid tzfile offset".to_string())?;
            let desig_idx = x[5] as usize;
            let abbr = abbrevs
                .get(desig_idx..)
                .map(|tail| {
                    let end = tail.iter().position(|&b| b == 0).unwrap_or(tail.len());
                    String::from_utf8_lossy(&tail[..end]).into_owned()
                })
                .unwrap_or_default();
            types.push(ZoneType {
                offset: off,
                name: abbr,
            });
        }
        let indices = data
            .get(idx_start..idx_start + timecnt_actual)
            .ok_or_else(|| "truncated tzfile indices".to_string())?
            .iter()
            .map(|v| *v as usize)
            .collect::<Vec<_>>();
        Ok(Self {
            transitions: trans,
            indices,
            types,
        })
    }
    fn zone_at(&self, ts: i64) -> (FixedOffset, String) {
        let utc = (Utc.fix(), "UTC".to_string());
        if self.transitions.is_empty() {
            return self
                .types
                .first()
                .map(|t| (t.offset, t.name.clone()))
                .unwrap_or(utc);
        }
        let idx = match self.transitions.binary_search(&ts) {
            Ok(i) => i,
            Err(0) => 0,
            Err(i) => i - 1,
        };
        let ty = self.indices.get(idx).copied().unwrap_or(0);
        self.types
            .get(ty)
            .map(|t| (t.offset, t.name.clone()))
            .unwrap_or(utc)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    #[test]
    fn parses_ranges() {
        let ti: TimeInterval = serde_yaml::from_str(
            "weekdays: [monday:friday]
times: [{start_time: '09:00', end_time: '17:00'}]
",
        )
        .unwrap();
        assert_eq!(ti.weekdays[0].0, InclusiveRange { begin: 1, end: 5 });
        let t = Utc.with_ymd_and_hms(2024, 1, 3, 12, 0, 0).unwrap();
        assert!(ti.contains(t));
    }

    #[test]
    fn day_of_month_negative() {
        let d: DayOfMonthRange = serde_yaml::from_str("-2:-1").unwrap();
        let ti = TimeInterval {
            days_of_month: vec![d],
            ..Default::default()
        };
        let t = Utc.with_ymd_and_hms(2024, 2, 29, 12, 0, 0).unwrap();
        assert!(ti.contains(t));
    }

    #[test]
    fn unknown_location_fails() {
        assert!(serde_yaml::from_str::<TimeInterval>("location: Not/AZone").is_err());
    }

    fn build_minimal_tzif(offset_secs: i32, abbr: &str) -> Vec<u8> {
        let mut abbr_bytes = abbr.as_bytes().to_vec();
        abbr_bytes.push(0);
        let mut buf = Vec::new();
        buf.extend_from_slice(b"TZif");
        buf.push(0);
        buf.extend_from_slice(&[0u8; 15]);
        for v in [0u32, 0, 0, 0, 1, abbr_bytes.len() as u32] {
            buf.extend_from_slice(&v.to_be_bytes());
        }
        buf.extend_from_slice(&offset_secs.to_be_bytes());
        buf.push(0);
        buf.push(0);
        buf.extend_from_slice(&abbr_bytes);
        buf
    }

    fn build_stored_zip(entry_name: &str, payload: &[u8]) -> Vec<u8> {
        let name = entry_name.as_bytes();
        let mut z = Vec::new();
        z.extend_from_slice(b"PK\x03\x04");
        z.extend_from_slice(&20u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u32.to_le_bytes());
        z.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        z.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        z.extend_from_slice(&(name.len() as u16).to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(name);
        z.extend_from_slice(payload);
        let cd_offset = z.len() as u32;
        z.extend_from_slice(b"PK\x01\x02");
        z.extend_from_slice(&20u16.to_le_bytes());
        z.extend_from_slice(&20u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u32.to_le_bytes());
        z.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        z.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        z.extend_from_slice(&(name.len() as u16).to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u32.to_le_bytes());
        z.extend_from_slice(&0u32.to_le_bytes());
        z.extend_from_slice(name);
        let cd_size = z.len() as u32 - cd_offset;
        z.extend_from_slice(b"PK\x05\x06");
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z.extend_from_slice(&1u16.to_le_bytes());
        z.extend_from_slice(&1u16.to_le_bytes());
        z.extend_from_slice(&cd_size.to_le_bytes());
        z.extend_from_slice(&cd_offset.to_le_bytes());
        z.extend_from_slice(&0u16.to_le_bytes());
        z
    }

    #[test]
    fn load_location_honors_tz_zoneinfo_dir_zip_and_invalid_name_error() {
        let july = Utc.with_ymd_and_hms(2025, 7, 15, 12, 0, 0).unwrap();

        for bad in ["../UTC", "/etc/localtime", "\\UTC", "America/../New_York"] {
            assert_eq!(
                Location::load_with_env(bad, None, None).unwrap_err(),
                "time: invalid location name",
                "for {bad}"
            );
        }

        let loc_empty_tz = Location::load_with_env("Local", Some(""), None).unwrap();
        let (dt, abbr) = loc_empty_tz.convert_with_name(july);
        assert_eq!(dt.offset().local_minus_utc(), 0);
        assert_eq!(abbr, "UTC");

        if Path::new("/usr/share/zoneinfo/America/New_York").is_file() {
            let loc_ny = Location::load_with_env("Local", Some("America/New_York"), None).unwrap();
            let (dt, abbr) = loc_ny.convert_with_name(july);
            assert_eq!(dt.offset().local_minus_utc(), -4 * 3600);
            assert_eq!(abbr, "EDT");

            let loc_path = Location::load_with_env(
                "Local",
                Some(":/usr/share/zoneinfo/America/New_York"),
                None,
            )
            .unwrap();
            let (dt_p, abbr_p) = loc_path.convert_with_name(july);
            assert_eq!(dt_p.offset().local_minus_utc(), -4 * 3600);
            assert_eq!(abbr_p, "EDT");
        }

        let tmp = tempfile::tempdir().unwrap();
        let custom_dir = tmp.path().join("Custom");
        fs::create_dir_all(&custom_dir).unwrap();
        let tz_bytes = build_minimal_tzif(5 * 3600 + 30 * 60, "CSTX");
        fs::write(custom_dir.join("ZoneA"), &tz_bytes).unwrap();
        let loc_dir = Location::load_with_env(
            "Custom/ZoneA",
            None,
            Some(tmp.path().to_str().unwrap()),
        )
        .unwrap();
        let (dt_d, abbr_d) = loc_dir.convert_with_name(july);
        assert_eq!(dt_d.offset().local_minus_utc(), 5 * 3600 + 30 * 60);
        assert_eq!(abbr_d, "CSTX");

        let zip_path = tmp.path().join("zoneinfo.zip");
        let zip_bytes = build_stored_zip("Custom/ZoneZip", &tz_bytes);
        fs::write(&zip_path, &zip_bytes).unwrap();
        let loc_zip = Location::load_with_env(
            "Custom/ZoneZip",
            None,
            Some(zip_path.to_str().unwrap()),
        )
        .unwrap();
        let (dt_z, abbr_z) = loc_zip.convert_with_name(july);
        assert_eq!(dt_z.offset().local_minus_utc(), 5 * 3600 + 30 * 60);
        assert_eq!(abbr_z, "CSTX");
    }
}
