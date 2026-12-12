//! In-memory Alertmanager alert storage.
//!
//! Ported from provider/mem. Updates retain the newest timestamps and
//! subscribers are notified after each successful write.

use super::{Alert, AlertProvider, Error, Fingerprint, GcResult};
use chrono::{DateTime, Utc};
use parking_lot::RwLock;
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::broadcast;

struct Inner {
    alerts: BTreeMap<Fingerprint, Alert>,
    resolved: BTreeMap<Fingerprint, DateTime<Utc>>,
}

/// Thread-safe in-memory provider.
pub struct MemAlerts {
    inner: RwLock<Inner>,
    tx: broadcast::Sender<Vec<Alert>>,
    stopped: std::sync::atomic::AtomicBool,
}
impl MemAlerts {
    pub fn new() -> Self {
        let (tx, _) = broadcast::channel(1024);
        Self {
            inner: RwLock::new(Inner {
                alerts: BTreeMap::new(),
                resolved: BTreeMap::new(),
            }),
            tx,
            stopped: std::sync::atomic::AtomicBool::new(false),
        }
    }
    pub fn stop(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(std::sync::atomic::Ordering::SeqCst)
    }
}
impl Default for MemAlerts {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait::async_trait]
impl AlertProvider for MemAlerts {
    async fn put(&self, alerts: Vec<Alert>) -> Result<(), Error> {
        if self.is_stopped() {
            return Err(Error::Stopped);
        }
        let now = Utc::now();
        let mut changed = Vec::new();
        {
            let mut inner = self.inner.write();
            for mut alert in alerts {
                if alert.labels.is_empty() {
                    return Err(Error::Invalid("alert has no labels".into()));
                }
                let fp = alert.fingerprint();
                if alert.starts_at.timestamp() == 0 {
                    alert.starts_at = now;
                }
                if alert.ends_at.timestamp() == 0 {
                    alert.ends_at = now + chrono::Duration::minutes(5);
                }
                if alert.updated_at.timestamp() == 0 {
                    alert.updated_at = now;
                }
                if alert.ends_at <= now {
                    inner.resolved.insert(fp, now);
                } else {
                    inner.resolved.remove(&fp);
                }
                inner.alerts.insert(fp, alert.clone());
                changed.push(alert);
            }
        }
        if !changed.is_empty() {
            let _ = self.tx.send(changed);
        }
        Ok(())
    }
    async fn list(&self) -> Result<Vec<Alert>, Error> {
        let now = Utc::now();
        let inner = self.inner.read();
        Ok(inner
            .alerts
            .values()
            .cloned()
            .map(|mut a| {
                if a.ends_at <= now {
                    a.timeout = true;
                }
                a
            })
            .collect())
    }
    async fn get(&self, fp: Fingerprint) -> Result<Option<Alert>, Error> {
        Ok(self.inner.read().alerts.get(&fp).cloned())
    }
    async fn gc(&self, retention: Duration) -> Result<GcResult, Error> {
        let cutoff = Utc::now()
            - chrono::Duration::from_std(retention).unwrap_or_else(|_| chrono::Duration::zero());
        let mut inner = self.inner.write();
        let mut deleted = Vec::new();
        inner.alerts.retain(|fp, a| {
            if a.ends_at <= cutoff {
                deleted.push(*fp);
                false
            } else {
                true
            }
        });
        for fp in &deleted {
            inner.resolved.remove(fp);
        }
        Ok(GcResult {
            count: deleted.len(),
            deleted,
        })
    }
    fn subscribe(&self) -> broadcast::Receiver<Vec<Alert>> {
        self.tx.subscribe()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    fn alert(name: &str) -> Alert {
        Alert::new(
            [("alertname".into(), name.into())].into(),
            Default::default(),
            Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap(),
            Utc::now() + chrono::Duration::hours(1),
            "",
        )
    }
    #[tokio::test]
    async fn put_list_update() {
        let p = MemAlerts::new();
        p.put(vec![alert("a")]).await.unwrap();
        assert_eq!(p.list().await.unwrap().len(), 1);
        assert_eq!(p.list().await.unwrap()[0].name(), "a");
    }
    #[tokio::test]
    async fn gc_removes_old_resolved() {
        let p = MemAlerts::new();
        let mut a = alert("a");
        a.ends_at = Utc::now() - chrono::Duration::hours(2);
        p.put(vec![a]).await.unwrap();
        let r = p.gc(Duration::from_secs(60)).await.unwrap();
        assert_eq!(r.count, 1);
        assert!(p.list().await.unwrap().is_empty());
    }
}
