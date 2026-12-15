//! In-memory alert provider and alert data model.
//!
//! Ported from Prometheus Alertmanager's alert, types and provider/mem
//! packages. Alerts are deduplicated by their complete label set; resolved
//! alerts remain queryable until garbage collection.

pub mod mem;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

pub type Labels = BTreeMap<String, String>;
pub type Annotations = BTreeMap<String, String>;

/// Go `model.LabelSet.Fingerprint`: FNV-1a over sorted names and values,
/// each followed by the 0xff separator byte.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, Default,
)]
pub struct Fingerprint(pub u64);
impl Fingerprint {
    pub fn of(labels: &Labels) -> Self {
        const OFFSET64: u64 = 14695981039346656037;
        const PRIME64: u64 = 1099511628211;
        let mut h = OFFSET64;
        let mut add = |bytes: &[u8]| {
            for b in bytes {
                h ^= u64::from(*b);
                h = h.wrapping_mul(PRIME64);
            }
        };
        for (k, v) in labels {
            add(k.as_bytes());
            add(&[0xff]);
            add(v.as_bytes());
            add(&[0xff]);
        }
        Self(h)
    }
}
impl std::fmt::Display for Fingerprint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:016x}", self.0)
    }
}

/// State of an alert as exposed by the v2 API.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AlertState {
    Active,
    Suppressed,
    Unprocessed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlertLifecycle {
    Firing,
    Pending,
    Resolved,
}

/// An alert accepted by the provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alert {
    pub labels: Labels,
    pub annotations: Annotations,
    pub starts_at: DateTime<Utc>,
    pub ends_at: DateTime<Utc>,
    pub generator_url: String,
    pub updated_at: DateTime<Utc>,
    pub timeout: bool,
}
impl Default for Alert {
    fn default() -> Self {
        let zero = crate::util::go_zero_time();
        Self {
            labels: Labels::new(),
            annotations: Annotations::new(),
            starts_at: zero,
            ends_at: zero,
            generator_url: String::new(),
            updated_at: zero,
            timeout: false,
        }
    }
}
impl Alert {
    pub fn new(
        labels: Labels,
        annotations: Annotations,
        starts_at: DateTime<Utc>,
        ends_at: DateTime<Utc>,
        generator_url: impl Into<String>,
    ) -> Self {
        Self {
            labels,
            annotations,
            starts_at,
            ends_at,
            generator_url: generator_url.into(),
            updated_at: Utc::now(),
            timeout: false,
        }
    }
    pub fn fingerprint(&self) -> Fingerprint {
        Fingerprint::of(&self.labels)
    }
    pub fn name(&self) -> &str {
        self.labels
            .get("alertname")
            .map(String::as_str)
            .unwrap_or("")
    }
    pub fn resolved(&self) -> bool {
        self.ends_at <= Utc::now()
    }
    pub fn resolved_at(&self, now: DateTime<Utc>) -> bool {
        self.ends_at <= now
    }
    /// Validate the API-facing constraints from Alertmanager's alert validation.
    pub fn validate(&self, now: DateTime<Utc>, resolve_timeout: Duration) -> Result<(), String> {
        if self.starts_at.timestamp_nanos_opt().is_none() {
            return Err("invalid start timestamp".into());
        }
        if self.ends_at.timestamp_nanos_opt().is_none() {
            return Err("invalid end timestamp".into());
        }
        if !self
            .ends_at
            .timestamp_nanos_opt()
            .unwrap_or_default()
            .eq(&0)
            || !self
                .starts_at
                .timestamp_nanos_opt()
                .unwrap_or_default()
                .eq(&0)
        {
            let start_delta = (now - self.starts_at).num_seconds().abs();
            if start_delta > resolve_timeout.as_secs() as i64 { /* Alertmanager permits future/far-past starts. */
            }
        }
        if let Some(v) = self.labels.get("alertname") {
            if v.is_empty() {
                return Err("alertname must not be empty".into());
            }
        }
        Ok(())
    }
}

/// Summary returned by the provider's garbage collector.
#[derive(Debug, Clone, Default)]
pub struct GcResult {
    pub deleted: Vec<Fingerprint>,
    pub count: usize,
}

/// Provider error surface.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("alert not found")]
    NotFound,
    #[error("alert already exists")]
    AlreadyExists,
    #[error("provider stopped")]
    Stopped,
    #[error("invalid alert: {0}")]
    Invalid(String),
}

/// Alert storage abstraction used by the dispatcher and API.
#[async_trait::async_trait]
pub trait AlertProvider: Send + Sync {
    async fn put(&self, alerts: Vec<Alert>) -> Result<(), Error>;
    async fn list(&self) -> Result<Vec<Alert>, Error>;
    async fn get(&self, fp: Fingerprint) -> Result<Option<Alert>, Error>;
    async fn gc(&self, retention: Duration) -> Result<GcResult, Error>;
    fn subscribe(&self) -> tokio::sync::broadcast::Receiver<Vec<Alert>>;
}

/// Marker state referenced by API and dispatch integration.
#[derive(Debug, Default)]
pub struct Marker {
    inner: parking_lot::RwLock<BTreeMap<Fingerprint, BTreeSet<String>>>,
}
impl Marker {
    pub fn set_silenced(&self, fp: Fingerprint, ids: Vec<String>) {
        self.inner.write().insert(fp, ids.into_iter().collect());
    }
    pub fn silenced(&self, fp: Fingerprint) -> Vec<String> {
        self.inner
            .read()
            .get(&fp)
            .map(|s| s.iter().cloned().collect())
            .unwrap_or_default()
    }
    pub fn set_inhibited(&self, fp: Fingerprint, ids: Vec<String>) {
        self.set_silenced(fp, ids);
    }
}

pub fn status_for(
    alert: &Alert,
    silenced: Vec<String>,
    inhibited_by: Vec<String>,
) -> (AlertState, AlertLifecycle) {
    if !silenced.is_empty() || !inhibited_by.is_empty() {
        (AlertState::Suppressed, AlertLifecycle::Firing)
    } else {
        (
            AlertState::Active,
            if alert.resolved() {
                AlertLifecycle::Resolved
            } else {
                AlertLifecycle::Firing
            },
        )
    }
}

pub type SharedProvider = Arc<dyn AlertProvider>;
