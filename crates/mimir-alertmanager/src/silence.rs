//! Silence storage, matching, queries, snapshots and mutation.
//!
//! Ported from Prometheus Alertmanager's silence package. The snapshot format
//! is a sequence of protobuf-delimited MeshSilence messages, matching Go's
//! protodelim encoding.

pub mod silencepb;

pub use silencepb::{Comment, Matcher, MatcherSet, MatcherType, MeshSilence, Silence};

/// Compatibility aliases used by Alertmanager's API and cluster integration.
pub type SilenceStateName = SilenceState;
pub type QueryParam = fn(&mut Query) -> Result<()>;
pub fn q_ids(ids: impl IntoIterator<Item = String>) -> impl Fn(&mut Query) -> Result<()> {
    let ids: Vec<String> = ids.into_iter().collect();
    move |q| {
        if ids.is_empty() {
            return Err(Error::InvalidState);
        }
        q.ids = ids.clone();
        Ok(())
    }
}
pub fn q_state(states: &[SilenceState]) -> impl Fn(&mut Query) -> Result<()> {
    let states = states.to_vec();
    move |q| {
        q.states = states.clone();
        Ok(())
    }
}
pub fn q_matches(labels: BTreeMap<String, String>) -> impl Fn(&mut Query) -> Result<()> {
    move |q| {
        q.matches = Some(labels.clone());
        Ok(())
    }
}
pub fn q_since(version: u64) -> impl Fn(&mut Query) -> Result<()> {
    move |q| {
        q.since = Some(version);
        Ok(())
    }
}

use chrono::{DateTime, TimeZone, Utc};
use prost::Message;
use regex::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Read, Write};
use std::sync::Arc;
use std::time::Duration;

pub const ERR_NOT_FOUND: &str = "silence not found";
pub const ERR_INVALID_STATE: &str = "invalid state";

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("silence not found")]
    NotFound,
    #[error("invalid state")]
    InvalidState,
    #[error("invalid silence: {0}")]
    InvalidSilence(String),
    #[error("{0}")]
    Limit(String),
    #[error("protobuf decode: {0}")]
    Decode(#[from] prost::DecodeError),
    #[error("protobuf encode: {0}")]
    Encode(#[from] prost::EncodeError),
    #[error("I/O: {0}")]
    Io(#[from] std::io::Error),
}
pub type Result<T> = std::result::Result<T, Error>;

/// Limits are closures because Mimir resolves them per tenant at runtime.
#[derive(Clone, Default)]
pub struct Limits {
    pub max_silences: Option<Arc<dyn Fn() -> i32 + Send + Sync>>,
    pub max_silence_size_bytes: Option<Arc<dyn Fn() -> i32 + Send + Sync>>,
}
impl std::fmt::Debug for Limits {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Limits")
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SilenceState {
    Active,
    Pending,
    Expired,
}

/// A silence with its mesh expiration.
#[derive(Debug, Clone, PartialEq)]
pub struct MeshEntry {
    pub silence: Silence,
    pub expires_at: DateTime<Utc>,
}

/// Thread-safe silence store.
///
/// The broadcast callback runs with the store locked, so parts are queued in
/// mutation order; it must not call back into the same store.
pub type BroadcastFn = Arc<dyn Fn(&[u8]) + Send + Sync>;

pub struct Silences {
    inner: parking_lot::RwLock<Inner>,
    retention: Duration,
    version: parking_lot::RwLock<u64>,
    broadcast: parking_lot::RwLock<BroadcastFn>,
    limits: parking_lot::RwLock<Limits>,
    metrics: parking_lot::RwLock<Option<Arc<crate::tenant_metrics::TenantMetrics>>>,
}
struct Inner {
    entries: BTreeMap<String, MeshEntry>,
    index: BTreeMap<String, u64>,
}

impl Silences {
    pub fn new(retention: Duration) -> Self {
        Self::with_limits(retention, Limits::default())
    }
    pub fn with_limits(retention: Duration, limits: Limits) -> Self {
        Self {
            inner: parking_lot::RwLock::new(Inner {
                entries: BTreeMap::new(),
                index: BTreeMap::new(),
            }),
            retention,
            limits: parking_lot::RwLock::new(limits),
            version: parking_lot::RwLock::new(0),
            broadcast: parking_lot::RwLock::new(Arc::new(|_| {})),
            metrics: parking_lot::RwLock::new(None),
        }
    }
    pub fn set_metrics(&self, metrics: Arc<crate::tenant_metrics::TenantMetrics>) {
        *self.metrics.write() = Some(metrics);
    }
    fn metrics(&self) -> Option<Arc<crate::tenant_metrics::TenantMetrics>> {
        self.metrics.read().clone()
    }
    pub fn version(&self) -> u64 {
        *self.version.read()
    }
    pub fn set_broadcast(&self, f: BroadcastFn) {
        *self.broadcast.write() = f;
    }
    pub fn set_limits(&self, limits: Limits) {
        *self.limits.write() = limits;
    }
    pub fn set(&self, silence: Silence) -> Result<String> {
        self.set_at(silence, Utc::now())
    }
    pub fn set_mut(&self, silence: &mut Silence) -> Result<String> {
        self.set_mut_at(silence, Utc::now())
    }
    pub fn set_at(&self, mut silence: Silence, now: DateTime<Utc>) -> Result<String> {
        self.set_mut_at(&mut silence, now)
    }
    pub fn set_mut_at(&self, silence: &mut Silence, now: DateTime<Utc>) -> Result<String> {
        self.set_mut_at_with_mode(silence, now, crate::config::utf8_strict_mode())
    }
    /// API-facing entry point that uses the tenant's effective matcher mode
    /// instead of the process-global default.
    pub fn set_mut_at_with_mode(
        &self,
        silence: &mut Silence,
        now: DateTime<Utc>,
        utf8_strict: bool,
    ) -> Result<String> {
        if silence
            .starts_at
            .as_ref()
            .is_none_or(|t| t.seconds == 0 && t.nanos == 0)
        {
            silence.starts_at = Some(ts(now));
        }
        postprocess(silence);
        validate_with_mode(silence, utf8_strict)?;
        let mut inner = self.inner.write();
        let prev = inner.entries.get(&silence.id).cloned();
        if !silence.id.is_empty() && prev.is_none() {
            return Err(Error::NotFound);
        }
        let can_update = prev
            .as_ref()
            .is_some_and(|p| can_update(&p.silence, silence, now));
        if can_update {
            silence.updated_at = Some(ts(now));
        } else {
            let limits = self.limits.read().clone();
            if let Some(limit) = &limits.max_silences {
                let max = limit();
                if max > 0 && inner.entries.len() as i32 + 1 > max {
                    return Err(Error::Limit(format!(
                        "exceeded maximum number of silences: {} (limit: {max})",
                        inner.entries.len()
                    )));
                }
            }
            silence.id = uuid::Uuid::new_v4().to_string();
            if ts_time(silence.starts_at.as_ref()).is_some_and(|t| t < now) {
                silence.starts_at = Some(ts(now));
            }
            silence.updated_at = Some(ts(now));
        }
        let expires = ts_time(silence.ends_at.as_ref()).unwrap_or(now)
            + chrono::Duration::from_std(self.retention)
                .unwrap_or_else(|_| chrono::Duration::zero());
        let mesh = MeshSilence {
            silence: Some(silence.clone()),
            expires_at: Some(ts(expires)),
        };
        let limits = self.limits.read().clone();
        if let Some(limit) = &limits.max_silence_size_bytes {
            let max = limit();
            let size = mesh.encoded_len() as i32;
            if max > 0 && size > max {
                return Err(Error::Limit(format!(
                    "silence exceeded maximum size: {size} bytes (limit: {max} bytes)"
                )));
            }
        }
        let mut expired = None;
        if !can_update {
            if let Some(p) = prev {
                if state_at(&p.silence, now) != SilenceState::Expired {
                    expired = self.expire_locked(&mut inner, &p.silence.id, now)?;
                }
            }
        }
        let id = silence.id.clone();
        inner.entries.insert(
            id.clone(),
            MeshEntry {
                silence: silence.clone(),
                expires_at: expires,
            },
        );
        let version = {
            let mut v = self.version.write();
            *v += 1;
            *v
        };
        inner.index.insert(id.clone(), version);
        let broadcast = self.broadcast.read().clone();
        if let Some(expired) = expired {
            broadcast(&encode_delimited(&expired)?);
        }
        broadcast(&encode_delimited(&mesh)?);
        drop(inner);
        Ok(id)
    }
    pub fn expire(&self, id: &str) -> Result<()> {
        self.expire_at(id, Utc::now())
    }
    /// Go `Silences.expire` goes through `setSilence`: the expired silence
    /// gets a new version and is broadcast so peers unmute immediately.
    pub fn expire_at(&self, id: &str, now: DateTime<Utc>) -> Result<()> {
        let mut inner = self.inner.write();
        let expired = self.expire_locked(&mut inner, id, now)?;
        if let Some(expired) = expired {
            let bytes = encode_delimited(&expired)?;
            (self.broadcast.read().clone())(&bytes);
        }
        drop(inner);
        Ok(())
    }
    fn expire_locked(
        &self,
        inner: &mut Inner,
        id: &str,
        now: DateTime<Utc>,
    ) -> Result<Option<MeshSilence>> {
        let Some(mesh) = expire_inner(inner, id, now, self.retention)? else {
            return Ok(None);
        };
        let version = {
            let mut v = self.version.write();
            *v += 1;
            *v
        };
        inner.index.insert(id.to_string(), version);
        Ok(Some(mesh))
    }
    pub fn get(&self, id: &str) -> Option<Silence> {
        self.inner.read().entries.get(id).map(|e| e.silence.clone())
    }
    pub fn query_params(&self, params: &[QueryParam]) -> Result<(Vec<Silence>, u64)> {
        let mut q = Query::default();
        if let Err(e) = params.iter().try_for_each(|p| p(&mut q)) {
            if let Some(m) = self.metrics() {
                m.silences.queries_total.inc();
                m.silences.query_errors_total.inc();
                m.silences.query_duration.observe(0.0);
            }
            return Err(e);
        }
        Ok(self.query(&q))
    }
    /// Go `Silences.Query`: every query is counted and timed.
    pub fn query(&self, q: &Query) -> (Vec<Silence>, u64) {
        let started = std::time::Instant::now();
        let result = self.query_inner(q);
        if let Some(m) = self.metrics() {
            m.silences.queries_total.inc();
            m.silences
                .query_duration
                .observe(started.elapsed().as_secs_f64());
        }
        result
    }
    fn query_inner(&self, q: &Query) -> (Vec<Silence>, u64) {
        let now = q.now.unwrap_or_else(Utc::now);
        let inner = self.inner.read();
        let version = *self.version.read();
        let mut out = Vec::new();
        let ids: Vec<String> = if q.ids.is_empty() {
            inner.entries.keys().cloned().collect()
        } else {
            q.ids
                .iter()
                .filter(|id| inner.entries.contains_key(*id))
                .cloned()
                .collect()
        };
        for id in ids {
            let Some(entry) = inner.entries.get(&id) else {
                continue;
            };
            if let Some(since) = q.since {
                if inner.index.get(&id).is_none_or(|v| *v <= since) {
                    continue;
                }
            }
            if !q.states.is_empty() && !q.states.contains(&state_at(&entry.silence, now)) {
                continue;
            }
            if let Some(labels) = &q.matches {
                if !silence_matches(&entry.silence, labels) {
                    continue;
                }
            }
            out.push(entry.silence.clone());
        }
        (out, version)
    }
    pub fn count_state(&self, state: SilenceState) -> usize {
        self.query(&Query::default().state(state)).0.len()
    }
    pub fn gc(&self) -> Result<usize> {
        let started = std::time::Instant::now();
        let result = self.gc_at(Utc::now());
        if let Some(m) = self.metrics() {
            m.silences
                .gc_duration
                .observe(started.elapsed().as_secs_f64());
        }
        result
    }
    pub fn gc_at(&self, now: DateTime<Utc>) -> Result<usize> {
        let mut inner = self.inner.write();
        let before = inner.entries.len();
        inner.entries.retain(|_, e| e.expires_at > now);
        let ids: BTreeSet<String> = inner.entries.keys().cloned().collect();
        inner.index.retain(|id, _| ids.contains(id));
        Ok(before - inner.entries.len())
    }
    pub fn snapshot<W: Write>(&self, w: W) -> Result<u64> {
        let started = std::time::Instant::now();
        let result = self.write_state(w);
        if let Some(m) = self.metrics() {
            m.silences
                .snapshot_duration
                .observe(started.elapsed().as_secs_f64());
        }
        result
    }
    fn write_state<W: Write>(&self, mut w: W) -> Result<u64> {
        let inner = self.inner.read();
        let mut n = 0u64;
        for e in inner.entries.values() {
            let m = MeshSilence {
                silence: Some(e.silence.clone()),
                expires_at: Some(ts(e.expires_at)),
            };
            n += encode_delimited(&m)
                .and_then(|b| w.write_all(&b).map(|_| b.len() as u64).map_err(Error::from))?;
        }
        Ok(n)
    }
    pub fn marshal_binary(&self) -> Result<Vec<u8>> {
        let mut v = Vec::new();
        self.write_state(&mut v)?;
        Ok(v)
    }
    pub fn load_snapshot<R: Read>(&self, r: R) -> Result<()> {
        let entries = decode_state(r)?;
        let mut inner = self.inner.write();
        let mut version = self.version.write();
        let mut index = BTreeMap::new();
        for (id, e) in &entries {
            if let Err(err) = compile_silence(&e.silence) {
                tracing::error!(
                    silence_id = %id,
                    err = %err,
                    "Failed to compile silence matchers during snapshot load"
                );
                continue;
            }
            index.insert(id.clone(), *version + 1);
        }
        *version += 1;
        drop(version);
        inner.entries = entries;
        inner.index = index;
        Ok(())
    }
    pub fn merge(&self, bytes: &[u8]) -> Result<()> {
        let incoming = decode_state(bytes)?;
        let now = Utc::now();
        let mut merged = 0usize;
        let mut inner = self.inner.write();
        for (id, entry) in incoming {
            // Under retention 0 an expiry (DELETE or replacement) arrives
            // already past expires_at; it must still supersede an older
            // local copy, or the peer stays muted.
            if entry.expires_at <= now
                && inner.entries.get(&id).is_none_or(|old| {
                    ts_time(old.silence.updated_at.as_ref())
                        >= ts_time(entry.silence.updated_at.as_ref())
                })
            {
                continue;
            }
            let replace = inner.entries.get(&id).is_none_or(|old| {
                ts_time(old.silence.updated_at.as_ref())
                    < ts_time(entry.silence.updated_at.as_ref())
                    || (entry.silence.updated_at == old.silence.updated_at
                        && entry.silence != old.silence)
            });
            if replace {
                compile_silence(&entry.silence)?;
                inner.entries.insert(id.clone(), entry);
                let v = {
                    let mut v = self.version.write();
                    *v += 1;
                    *v
                };
                inner.index.insert(id, v);
                merged += 1;
            }
        }
        if !crate::nflog::oversized_message(bytes) {
            let broadcast = self.broadcast.read().clone();
            let metrics = self.metrics();
            for _ in 0..merged {
                broadcast(bytes);
                if let Some(m) = &metrics {
                    m.silences.propagated_messages_total.inc();
                }
            }
        }
        drop(inner);
        Ok(())
    }
    pub fn len(&self) -> usize {
        self.inner.read().entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Whether `bytes` carry only expired silences: a DELETE, or the expiry
/// half of a replacement. Delivering one can never mute a peer.
pub fn only_expiries(bytes: &[u8]) -> bool {
    let now = Utc::now();
    decode_state(bytes).is_ok_and(|entries| {
        !entries.is_empty()
            && entries
                .values()
                .all(|e| state_at(&e.silence, now) == SilenceState::Expired)
    })
}

fn expire_inner(
    inner: &mut Inner,
    id: &str,
    now: DateTime<Utc>,
    retention: Duration,
) -> Result<Option<MeshSilence>> {
    let Some(entry) = inner.entries.get_mut(id) else {
        return Err(Error::NotFound);
    };
    let sil = &mut entry.silence;
    match state_at(sil, now) {
        SilenceState::Expired => return Ok(None),
        SilenceState::Active => sil.ends_at = Some(ts(now)),
        SilenceState::Pending => {
            sil.starts_at = Some(ts(now));
            sil.ends_at = Some(ts(now));
        }
    }
    sil.updated_at = Some(ts(now));
    entry.expires_at = ts_time(sil.ends_at.as_ref()).unwrap_or(now)
        + chrono::Duration::from_std(retention).unwrap_or_else(|_| chrono::Duration::zero());
    Ok(Some(MeshSilence {
        silence: Some(entry.silence.clone()),
        expires_at: Some(ts(entry.expires_at)),
    }))
}

fn can_update(a: &Silence, b: &Silence, now: DateTime<Utc>) -> bool {
    if a.matcher_sets != b.matcher_sets {
        return false;
    }
    match state_at(a, now) {
        SilenceState::Active => {
            ts_time(a.starts_at.as_ref()).map(|t| t.timestamp())
                == ts_time(b.starts_at.as_ref()).map(|t| t.timestamp())
                && ts_time(b.ends_at.as_ref()).is_some_and(|t| t >= now)
        }
        SilenceState::Pending => ts_time(b.starts_at.as_ref()).is_some_and(|t| t >= now),
        SilenceState::Expired => false,
    }
}

/// Query parameters for silences.
#[derive(Debug, Clone, Default)]
pub struct Query {
    pub ids: Vec<String>,
    pub since: Option<u64>,
    pub states: Vec<SilenceState>,
    pub matches: Option<BTreeMap<String, String>>,
    pub now: Option<DateTime<Utc>>,
}
impl Query {
    pub fn ids(mut self, ids: impl IntoIterator<Item = String>) -> Self {
        self.ids = ids.into_iter().collect();
        self
    }
    pub fn since(mut self, version: u64) -> Self {
        self.since = Some(version);
        self
    }
    pub fn state(mut self, state: SilenceState) -> Self {
        self.states.push(state);
        self
    }
    pub fn states(mut self, states: &[SilenceState]) -> Self {
        self.states = states.to_vec();
        self
    }
    pub fn matches(mut self, labels: BTreeMap<String, String>) -> Self {
        self.matches = Some(labels);
        self
    }
    pub fn at(mut self, now: DateTime<Utc>) -> Self {
        self.now = Some(now);
        self
    }
}

pub fn state_at(s: &Silence, now: DateTime<Utc>) -> SilenceState {
    let start = ts_time(s.starts_at.as_ref()).unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
    let end = ts_time(s.ends_at.as_ref()).unwrap_or(DateTime::<Utc>::UNIX_EPOCH);
    if now < start {
        SilenceState::Pending
    } else if now > end {
        SilenceState::Expired
    } else {
        SilenceState::Active
    }
}

pub fn postprocess(s: &mut Silence) {
    if !s.matchers.is_empty() {
        if s.matcher_sets.is_empty() {
            s.matcher_sets = vec![MatcherSet {
                matchers: s.matchers.clone(),
            }];
        }
        s.matchers.clear();
    }
    // Go silence/silence.go:1244-1248,1347-1351: upgrade legacy comments list
    // unconditionally and clear the deprecated repeated field.
    if let Some(c) = s.comments.first() {
        s.comment = c.comment.clone();
        s.created_by = c.author.clone();
        s.comments.clear();
    }
}
pub fn validate(s: &Silence) -> Result<()> {
    validate_with_mode(s, crate::config::utf8_strict_mode())
}

/// Go `validateSilence` with the label-name mode selected by
/// `compat.InitFromFlags`.
pub fn validate_with_mode(s: &Silence, utf8_strict: bool) -> Result<()> {
    let mut s = s.clone();
    postprocess(&mut s);
    if s.matcher_sets.is_empty() {
        return Err(Error::InvalidSilence(
            "at least one matcher set required".into(),
        ));
    }
    for (i, set) in s.matcher_sets.iter().enumerate() {
        if set.matchers.is_empty() {
            return Err(Error::InvalidSilence(format!("matcher set {i} is empty")));
        }
        let mut all_empty = true;
        for (j, m) in set.matchers.iter().enumerate() {
            validate_matcher(m, utf8_strict).map_err(|e| {
                Error::InvalidSilence(format!("invalid label matcher {j} in set {i}: {e}"))
            })?;
            all_empty &= matcher_matches_empty(m);
        }
        if all_empty {
            return Err(Error::InvalidSilence(format!(
                "matcher set {i}: at least one matcher must not match the empty string"
            )));
        }
    }
    if s.starts_at
        .as_ref()
        .is_none_or(|t| t.seconds == 0 && t.nanos == 0)
    {
        return Err(Error::InvalidSilence("invalid zero start timestamp".into()));
    }
    if s.ends_at
        .as_ref()
        .is_none_or(|t| t.seconds == 0 && t.nanos == 0)
    {
        return Err(Error::InvalidSilence("invalid zero end timestamp".into()));
    }
    if ts_time(s.ends_at.as_ref()) < ts_time(s.starts_at.as_ref()) {
        return Err(Error::InvalidSilence(
            "end time must not be before start time".into(),
        ));
    }
    Ok(())
}
fn validate_matcher(m: &Matcher, utf8_strict: bool) -> std::result::Result<(), String> {
    // Go compat.IsValidLabelName runs on the raw matcher name, before any
    // quote trimming. Strict mode accepts a bare quote character because it
    // is non-empty valid UTF-8; classic mode only accepts
    // [a-zA-Z_][a-zA-Z0-9_]*.
    let valid = if utf8_strict {
        !m.name.is_empty()
    } else {
        let mut b = m.name.bytes();
        matches!(b.next(), Some(c) if c.is_ascii_alphabetic() || c == b'_')
            && b.all(|c| c.is_ascii_alphanumeric() || c == b'_')
    };
    if !valid {
        return Err(format!(
            "invalid label name {}",
            crate::util::go_quote(&m.name)
        ));
    }
    match MatcherType::try_from(m.r#type)
        .map_err(|_| format!("unknown matcher type {}", m.r#type))?
    {
        // Go model.LabelValue.IsValid accepts every valid UTF-8 value,
        // including the empty string.
        MatcherType::Equal | MatcherType::NotEqual => Ok(()),
        MatcherType::Regexp | MatcherType::NotRegexp => {
            mimir_config::go_regexp_syntax::check(&m.pattern)
                .map(|_| ())
                .map_err(|e| {
                    format!(
                        "invalid regular expression {}: {e}",
                        crate::util::go_quote(&m.pattern)
                    )
                })
        }
    }
}
fn matcher_matches_empty(m: &Matcher) -> bool {
    match MatcherType::try_from(m.r#type) {
        Ok(MatcherType::Equal) => m.pattern.is_empty(),
        Ok(MatcherType::Regexp) => {
            Regex::new(&format!("^(?:{})$", m.pattern)).is_ok_and(|r| r.is_match(""))
        }
        _ => false,
    }
}
/// Go `labels.NewMatcher`: only regex matchers compile a pattern; `=` and `!=`
/// compare the value directly.
fn compile_matcher(m: &Matcher) -> Result<()> {
    match MatcherType::try_from(m.r#type) {
        Ok(MatcherType::Equal | MatcherType::NotEqual) => Ok(()),
        Ok(MatcherType::Regexp | MatcherType::NotRegexp) => {
            Regex::new(&format!("^(?:{})$", m.pattern))
                .map(|_| ())
                .map_err(|e| Error::InvalidSilence(e.to_string()))
        }
        Err(_) => Err(Error::InvalidSilence(format!(
            "unknown matcher type {}",
            m.r#type
        ))),
    }
}
fn compile_silence(s: &Silence) -> Result<()> {
    s.matcher_sets
        .iter()
        .flat_map(|set| &set.matchers)
        .try_for_each(compile_matcher)
}
fn silence_matches(s: &Silence, labels: &BTreeMap<String, String>) -> bool {
    let sets = if s.matcher_sets.is_empty() {
        vec![MatcherSet {
            matchers: s.matchers.clone(),
        }]
    } else {
        s.matcher_sets.clone()
    };
    sets.iter().any(|set| {
        set.matchers.iter().all(|m| {
            let v = labels
                .get(m.name.as_str())
                .map(String::as_str)
                .unwrap_or("");
            match MatcherType::try_from(m.r#type) {
                Ok(MatcherType::Equal) => v == m.pattern,
                Ok(MatcherType::NotEqual) => v != m.pattern,
                Ok(MatcherType::Regexp) => {
                    Regex::new(&format!("^(?:{})$", m.pattern)).is_ok_and(|r| r.is_match(v))
                }
                Ok(MatcherType::NotRegexp) => {
                    Regex::new(&format!("^(?:{})$", m.pattern)).is_ok_and(|r| !r.is_match(v))
                }
                Err(_) => false,
            }
        })
    })
}

fn ts(t: DateTime<Utc>) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: t.timestamp(),
        nanos: t.timestamp_subsec_nanos() as i32,
    }
}
fn ts_time(t: Option<&prost_types::Timestamp>) -> Option<DateTime<Utc>> {
    t.and_then(|t| Utc.timestamp_opt(t.seconds, t.nanos.max(0) as u32).single())
}
/// Go `prepareSilenceForMarshalling`: mirror the first matcher set into
/// legacy field 2 `matchers` so older Alertmanager peers and wire decoders
/// observe both `matchers` and `matcher_sets`.
fn prepare_silence_for_marshalling(s: &mut Silence) {
    if let Some(first) = s.matcher_sets.first() {
        s.matchers = first.matchers.clone();
    }
}

fn encode_delimited(m: &MeshSilence) -> Result<Vec<u8>> {
    let mut mesh_copy = m.clone();
    if let Some(sil) = mesh_copy.silence.as_mut() {
        prepare_silence_for_marshalling(sil);
    }
    let mut out = Vec::with_capacity(mesh_copy.encoded_len() + 10);
    mesh_copy.encode_length_delimited(&mut out)?;
    Ok(out)
}
fn decode_state<R: Read>(mut r: R) -> Result<BTreeMap<String, MeshEntry>> {
    let mut buf = Vec::new();
    r.read_to_end(&mut buf)?;
    let mut slice = &buf[..];
    let mut out = BTreeMap::new();
    while !slice.is_empty() {
        let m = MeshSilence::decode_length_delimited(&mut slice)?;
        let mut s = m.silence.ok_or(Error::InvalidState)?;
        if s.id.is_empty() {
            return Err(Error::InvalidState);
        }
        // Go silence/silence.go:1384,1409-1417: normalize legacy field 2 matchers on decode.
        postprocess(&mut s);
        out.insert(
            s.id.clone(),
            MeshEntry {
                silence: s,
                expires_at: ts_time(m.expires_at.as_ref()).unwrap_or(DateTime::<Utc>::UNIX_EPOCH),
            },
        );
    }
    Ok(out)
}

/// Silence-based muter used by the notification pipeline.
pub struct Silencer {
    silences: Arc<Silences>,
    cache: parking_lot::Mutex<BTreeMap<u64, (u64, BTreeSet<String>)>>,
}
impl Silencer {
    pub fn new(silences: Arc<Silences>) -> Self {
        Self {
            silences,
            cache: parking_lot::Mutex::new(BTreeMap::new()),
        }
    }
    pub fn mutes(&self, labels: &BTreeMap<String, String>) -> Vec<String> {
        self.mutes_at(labels, Utc::now())
    }
    /// Go `Silencer.Mutes`: the cache holds active and pending silence IDs, so a
    /// scheduled silence starts muting once `now` reaches its start even though
    /// the store version did not change.
    pub fn mutes_at(&self, labels: &BTreeMap<String, String>, now: DateTime<Utc>) -> Vec<String> {
        const LIVE: [SilenceState; 2] = [SilenceState::Active, SilenceState::Pending];
        let fp = crate::provider::Fingerprint::of(labels).0;
        let mut cache = self.cache.lock();
        let (cached_version, cached_ids) = cache.get(&fp).cloned().unwrap_or((0, BTreeSet::new()));
        let up_to_date = cached_version == self.silences.version();
        if up_to_date && cached_ids.is_empty() {
            return Vec::new();
        }
        let mut new_version = cached_version;
        let mut sils = Vec::new();
        if !cached_ids.is_empty() {
            let q = Query::default().ids(cached_ids).states(&LIVE).at(now);
            sils.extend(self.silences.query(&q).0);
        }
        if !up_to_date {
            let q = Query::default()
                .since(cached_version)
                .states(&LIVE)
                .matches(labels.clone())
                .at(now);
            let (found, version) = self.silences.query(&q);
            sils.extend(found);
            new_version = version;
        }
        let mut active = BTreeSet::new();
        let mut all = BTreeSet::new();
        for s in sils {
            match state_at(&s, now) {
                SilenceState::Pending => {
                    all.insert(s.id);
                }
                SilenceState::Active => {
                    active.insert(s.id.clone());
                    all.insert(s.id);
                }
                SilenceState::Expired => {}
            }
        }
        cache.insert(fp, (new_version, all));
        active.into_iter().collect()
    }
    /// Go `Silencer.PostGC`: forget the cache entries of garbage-collected alerts.
    pub fn gc(&self, deleted: &[crate::provider::Fingerprint]) {
        let mut cache = self.cache.lock();
        for fp in deleted {
            cache.remove(&fp.0);
        }
    }
    pub fn cache_len(&self) -> usize {
        self.cache.lock().len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn sil(id: &str, start: DateTime<Utc>, end: DateTime<Utc>) -> Silence {
        Silence {
            id: id.into(),
            starts_at: Some(ts(start)),
            ends_at: Some(ts(end)),
            matchers: vec![Matcher {
                r#type: MatcherType::Equal as i32,
                name: "alertname".into(),
                pattern: "Test".into(),
            }],
            ..Default::default()
        }
    }
    #[test]
    fn broadcast_runs_with_the_mutation_still_locked() {
        let locked = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let store = || {
            let s = Arc::new(Silences::new(Duration::from_secs(3600)));
            let (weak, seen) = (Arc::downgrade(&s), locked.clone());
            s.set_broadcast(Arc::new(move |_| {
                let s = weak.upgrade().unwrap();
                seen.lock().push(s.inner.try_read().is_none());
            }));
            s
        };
        let (s, peer) = (store(), store());
        let now = Utc::now();
        let mut first = sil(
            "",
            now - chrono::Duration::minutes(1),
            now + chrono::Duration::hours(1),
        );
        s.set_mut_at(&mut first, now).unwrap();
        let mut replacement = first.clone();
        replacement.matcher_sets[0].matchers[0].pattern = "Other".into();
        s.set_mut_at(&mut replacement, now).unwrap();
        s.expire_at(&replacement.id, now).unwrap();
        peer.merge(&s.marshal_binary().unwrap()).unwrap();
        assert_eq!(
            *locked.lock(),
            vec![true; 6],
            "create, replacement (expiry + new), delete, and two merged re-broadcasts"
        );
    }

    #[test]
    fn crud_and_query() {
        let s = Silences::new(Duration::from_secs(3600));
        let now = Utc::now();
        let id = s
            .set_at(
                sil(
                    "",
                    now - chrono::Duration::minutes(1),
                    now + chrono::Duration::hours(1),
                ),
                now,
            )
            .unwrap();
        assert!(!id.is_empty());
        assert_eq!(s.count_state(SilenceState::Active), 1);
        assert_eq!(
            s.query(&Query::default().matches([("alertname".into(), "Test".into())].into()))
                .0
                .len(),
            1
        );
        s.expire_at(&id, now).unwrap();
        assert_eq!(s.count_state(SilenceState::Expired), 1);
    }
    #[test]
    fn snapshot_roundtrip() {
        let s = Silences::new(Duration::from_secs(3600));
        let now = Utc::now();
        // F52: two distinguishable matcher sets so we pin that field 2 mirrors ONLY set 0
        // while both sets survive in field 8.
        let mut two_sets = sil("", now, now + chrono::Duration::hours(1));
        two_sets.matcher_sets = vec![
            MatcherSet {
                matchers: vec![Matcher {
                    r#type: MatcherType::Equal as i32,
                    name: "alertname".into(),
                    pattern: "FirstSet".into(),
                }],
            },
            MatcherSet {
                matchers: vec![Matcher {
                    r#type: MatcherType::Equal as i32,
                    name: "env".into(),
                    pattern: "SecondSet".into(),
                }],
            },
        ];
        two_sets.matchers.clear();
        s.set_at(two_sets, now).unwrap();
        let version_before = s.version();
        let b = s.marshal_binary().unwrap();

        let mut slice = b.as_slice();
        let raw = MeshSilence::decode_length_delimited(&mut slice).unwrap();
        let raw_sil = raw.silence.unwrap();
        assert_eq!(raw_sil.matcher_sets.len(), 2);
        assert_eq!(raw_sil.matchers, raw_sil.matcher_sets[0].matchers);
        assert_ne!(raw_sil.matchers, raw_sil.matcher_sets[1].matchers);

        // F44: merging our own marshalled state back into the originating store must be a no-op
        // with unchanged version (postprocess clears legacy field 2 on decode).
        s.merge(&b).unwrap();
        assert_eq!(s.version(), version_before);

        let s2 = Silences::new(Duration::from_secs(3600));
        s2.load_snapshot(b.as_slice()).unwrap();
        assert_eq!(s2.len(), 1);
        let (loaded, _) = s2.query(&Query::default());
        assert_eq!(loaded[0].matcher_sets.len(), 2);
        assert!(loaded[0].matchers.is_empty());

        // F51/F52/F54: raw legacy-only MeshSilence (field 2 matchers, no field 8 matcher_sets,
        // AND deprecated comments list alongside non-empty scalar comment/created_by) must
        // promote field 2 into matcher_sets[0], clear matchers, overwrite scalar comment/created_by
        // from comments[0], clear comments, and match labels properly.
        let legacy_sil = Silence {
            id: "legacy-1".into(),
            matchers: vec![Matcher {
                r#type: MatcherType::Equal as i32,
                name: "env".into(),
                pattern: "legacy-prod".into(),
            }],
            matcher_sets: vec![],
            starts_at: Some(ts(now)),
            ends_at: Some(ts(now + chrono::Duration::hours(1))),
            updated_at: Some(ts(now)),
            created_by: "stale-scalar-author".into(),
            comment: "stale-scalar-comment".into(),
            comments: vec![Comment {
                author: "legacy-author".into(),
                comment: "legacy-comment".into(),
                timestamp: Some(ts(now)),
            }],
            ..Default::default()
        };
        let legacy_mesh = MeshSilence {
            silence: Some(legacy_sil),
            expires_at: Some(ts(now + chrono::Duration::hours(2))),
        };
        let mut raw_legacy = Vec::new();
        legacy_mesh
            .encode_length_delimited(&mut raw_legacy)
            .unwrap();

        let s_snap = Silences::new(Duration::from_secs(3600));
        s_snap.load_snapshot(raw_legacy.as_slice()).unwrap();
        let (snap_sils, _) = s_snap.query(&Query::default());
        assert_eq!(snap_sils.len(), 1);
        assert_eq!(snap_sils[0].matcher_sets.len(), 1);
        assert_eq!(snap_sils[0].matcher_sets[0].matchers[0].name, "env");
        assert_eq!(
            snap_sils[0].matcher_sets[0].matchers[0].pattern,
            "legacy-prod"
        );
        assert!(snap_sils[0].matchers.is_empty());
        assert_eq!(snap_sils[0].created_by, "legacy-author");
        assert_eq!(snap_sils[0].comment, "legacy-comment");
        assert!(snap_sils[0].comments.is_empty());
        let sil_snap = Silencer::new(Arc::new(s_snap));
        assert_eq!(
            sil_snap.mutes_at(&BTreeMap::from([("env".into(), "legacy-prod".into())]), now),
            vec!["legacy-1".to_string()]
        );

        let s_merge = Silences::new(Duration::from_secs(3600));
        s_merge.merge(&raw_legacy).unwrap();
        let (merged_sils, _) = s_merge.query(&Query::default());
        assert_eq!(merged_sils.len(), 1);
        assert_eq!(merged_sils[0].created_by, "legacy-author");
        assert_eq!(merged_sils[0].comment, "legacy-comment");
        assert!(merged_sils[0].comments.is_empty());
        assert!(merged_sils[0].matchers.is_empty());
        assert_eq!(merged_sils[0].matcher_sets.len(), 1);
        // Re-marshalled bytes must NOT carry the deprecated comments list.
        let re_bytes = s_merge.marshal_binary().unwrap();
        let mut re_slice = re_bytes.as_slice();
        let re_decoded = MeshSilence::decode_length_delimited(&mut re_slice).unwrap();
        assert!(re_decoded.silence.unwrap().comments.is_empty());
    }
    #[test]
    fn rejects_all_empty_matchers() {
        let now = Utc::now();
        let mut x = sil("", now, now + chrono::Duration::hours(1));
        x.matchers[0].pattern = "".into();
        assert!(matches!(validate(&x), Err(Error::InvalidSilence(_))));
    }
    #[test]
    fn merge_preserves_newer() {
        let s = Silences::new(Duration::from_secs(3600));
        let now = Utc::now();
        let id = s
            .set_at(sil("", now, now + chrono::Duration::hours(1)), now)
            .unwrap();
        let b = s.marshal_binary().unwrap();
        let s2 = Silences::new(Duration::from_secs(3600));
        s2.load_snapshot(b.as_slice()).unwrap();
        assert_eq!(s2.get(&id).unwrap().id, id);
    }
    #[test]
    fn matcher_sets_are_or_logic() {
        let mut x = sil(
            "",
            Utc::now() - chrono::Duration::minutes(1),
            Utc::now() + chrono::Duration::hours(1),
        );
        x.matcher_sets = vec![
            MatcherSet {
                matchers: vec![Matcher {
                    r#type: MatcherType::Equal as i32,
                    name: "a".into(),
                    pattern: "b".into(),
                }],
            },
            MatcherSet {
                matchers: vec![Matcher {
                    r#type: MatcherType::Equal as i32,
                    name: "c".into(),
                    pattern: "d".into(),
                }],
            },
        ];
        assert!(silence_matches(&x, &[("c".into(), "d".into())].into()));
        assert!(!silence_matches(&x, &[("c".into(), "e".into())].into()));
    }
    #[test]
    fn validation_order_and_raw_quote_name_match_go() {
        let now = Utc::now();
        let mut x = sil("", now, now + chrono::Duration::hours(1));
        x.matchers = vec![
            Matcher {
                r#type: MatcherType::Regexp as i32,
                name: "ok".into(),
                pattern: "[".into(),
            },
            Matcher {
                r#type: MatcherType::Equal as i32,
                name: "service.name".into(),
                pattern: "prod".into(),
            },
        ];
        x.matcher_sets = vec![MatcherSet {
            matchers: x.matchers.clone(),
        }];
        let err = validate_with_mode(&x, false).unwrap_err().to_string();
        assert!(
            err.starts_with(
                "invalid silence: invalid label matcher 0 in set 0: invalid regular expression"
            ),
            "{err}"
        );
        assert!(err.contains(r#""[""#), "{err}");

        // Raw name validation happens before the quote-trimming used for
        // lookup: strict mode accepts a single quote character.
        let mut q = sil("", now, now + chrono::Duration::hours(1));
        q.matchers = vec![Matcher {
            r#type: MatcherType::Equal as i32,
            name: "\"".into(),
            pattern: "v".into(),
        }];
        q.matcher_sets = vec![MatcherSet {
            matchers: q.matchers.clone(),
        }];
        assert!(validate_with_mode(&q, true).is_ok());
        assert!(validate_with_mode(&q, false).is_err());

        // Go %q: NUL is \x00, not Rust Debug's \0.
        let mut nul = sil("", now, now + chrono::Duration::hours(1));
        nul.matchers = vec![Matcher {
            r#type: MatcherType::Equal as i32,
            name: "bad\0name".into(),
            pattern: "v".into(),
        }];
        nul.matcher_sets = vec![MatcherSet {
            matchers: nul.matchers.clone(),
        }];
        assert_eq!(
            validate_with_mode(&nul, false).unwrap_err().to_string(),
            r#"invalid silence: invalid label matcher 0 in set 0: invalid label name "bad\x00name""#
        );
    }

    #[test]
    fn matcher_validation_rejects_bad_regex() {
        let now = Utc::now();
        let mut x = sil("", now, now + chrono::Duration::hours(1));
        x.matchers = vec![Matcher {
            r#type: MatcherType::Regexp as i32,
            name: "a".into(),
            pattern: "[".into(),
        }];
        x.matcher_sets = vec![MatcherSet {
            matchers: x.matchers.clone(),
        }];
        assert!(validate(&x).is_err());
    }
    #[test]
    fn limits_are_enforced() {
        let s = Silences::with_limits(
            Duration::from_secs(3600),
            Limits {
                max_silences: Some(Arc::new(|| 1)),
                max_silence_size_bytes: None,
            },
        );
        let now = Utc::now();
        s.set_at(sil("", now, now + chrono::Duration::hours(1)), now)
            .unwrap();
        assert!(matches!(
            s.set_at(sil("", now, now + chrono::Duration::hours(1)), now),
            Err(Error::Limit(_))
        ));
    }
    #[test]
    fn silencer_caches_and_invalidates() {
        let s = Arc::new(Silences::new(Duration::from_secs(3600)));
        let now = Utc::now();
        s.set_at(
            sil(
                "",
                now - chrono::Duration::minutes(1),
                now + chrono::Duration::hours(1),
            ),
            now,
        )
        .unwrap();
        let silencer = Silencer::new(s.clone());
        let labels = [("alertname".into(), "Test".into())].into();
        assert_eq!(silencer.mutes_at(&labels, now).len(), 1);
        assert_eq!(silencer.mutes_at(&labels, now).len(), 1);
        s.set_at(
            sil(
                "",
                now - chrono::Duration::minutes(1),
                now + chrono::Duration::hours(1),
            ),
            now,
        )
        .unwrap();
        assert_eq!(silencer.mutes_at(&labels, now).len(), 2);
    }

    // Regression: a pending silence evaluated before startsAt cached an empty result
    // and, since crossing startsAt bumps no version, the alert stayed unmuted for the
    // whole active window. Upstream Silencer caches pending+active IDs and re-checks
    // their state against now.
    #[test]
    fn scheduled_silence_mutes_once_start_is_reached() {
        let s = Arc::new(Silences::new(Duration::from_secs(3600)));
        let now = Utc::now();
        let id = s
            .set_at(
                sil(
                    "",
                    now + chrono::Duration::minutes(5),
                    now + chrono::Duration::hours(1),
                ),
                now,
            )
            .unwrap();
        let silencer = Silencer::new(s.clone());
        let labels = [("alertname".into(), "Test".into())].into();
        let version = s.version();
        assert!(silencer.mutes_at(&labels, now).is_empty());
        assert!(silencer
            .mutes_at(&labels, now + chrono::Duration::minutes(4))
            .is_empty());
        assert_eq!(s.version(), version);
        assert_eq!(
            silencer.mutes_at(&labels, now + chrono::Duration::minutes(5)),
            vec![id.clone()]
        );
        assert_eq!(
            silencer.mutes_at(&labels, now + chrono::Duration::minutes(30)),
            vec![id]
        );
        assert!(silencer
            .mutes_at(&labels, now + chrono::Duration::hours(2))
            .is_empty());
        let other = [("alertname".into(), "Other".into())].into();
        assert!(silencer
            .mutes_at(&other, now + chrono::Duration::minutes(10))
            .is_empty());
    }

    // Regression: `!=` used to compile to a negative-lookahead regex, which the regex
    // crate rejects, so loading a valid snapshot with `team!="dev"` failed.
    #[test]
    fn load_snapshot_with_not_equal_matcher() {
        let s = Silences::new(Duration::from_secs(3600));
        let now = Utc::now();
        let mut x = sil(
            "",
            now - chrono::Duration::minutes(1),
            now + chrono::Duration::hours(1),
        );
        x.matchers.push(Matcher {
            r#type: MatcherType::NotEqual as i32,
            name: "team".into(),
            pattern: "dev".into(),
        });
        x.matchers.push(Matcher {
            r#type: MatcherType::NotRegexp as i32,
            name: "env".into(),
            pattern: "stag.*".into(),
        });
        let id = s.set_at(x, now).unwrap();
        let snapshot = s.marshal_binary().unwrap();

        let restored = Arc::new(Silences::new(Duration::from_secs(3600)));
        restored.load_snapshot(snapshot.as_slice()).unwrap();
        assert!(restored.get(&id).is_some());
        let silencer = Silencer::new(restored);
        let lset = |pairs: &[(&str, &str)]| -> BTreeMap<String, String> {
            pairs
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect()
        };
        assert_eq!(
            silencer.mutes_at(&lset(&[("alertname", "Test"), ("team", "ops")]), now),
            vec![id.clone()]
        );
        assert_eq!(
            silencer.mutes_at(&lset(&[("alertname", "Test")]), now),
            vec![id]
        );
        assert!(silencer
            .mutes_at(&lset(&[("alertname", "Test"), ("team", "dev")]), now)
            .is_empty());
        assert!(silencer
            .mutes_at(
                &lset(&[("alertname", "Test"), ("team", "ops"), ("env", "staging")]),
                now
            )
            .is_empty());
    }
}
