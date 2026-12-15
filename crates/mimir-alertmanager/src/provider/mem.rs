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

/// Go `mem.AlertStoreCallback`.
pub trait AlertStoreCallback: Send + Sync {
    /// Called before an alert is stored; an error drops the alert.
    fn pre_store(&self, alert: &Alert, existing: bool) -> Result<(), String>;
    fn post_store(&self, alert: &Alert, existing: bool);
    fn post_delete(&self, alert: &Alert);
}

/// Thread-safe in-memory provider.
pub struct MemAlerts {
    inner: RwLock<Inner>,
    tx: broadcast::Sender<Vec<Alert>>,
    stopped: std::sync::atomic::AtomicBool,
    callback: RwLock<Option<std::sync::Arc<dyn AlertStoreCallback>>>,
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
            callback: RwLock::new(None),
        }
    }
    pub fn set_callback(&self, callback: std::sync::Arc<dyn AlertStoreCallback>) {
        *self.callback.write() = Some(callback);
    }
    pub fn stop(&self) {
        self.stopped
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(std::sync::atomic::Ordering::SeqCst)
    }
    /// Go `Alerts.gc`: delete alerts resolved for at least `retention`.
    pub fn gc_sync(&self, retention: Duration) -> GcResult {
        let cutoff = Utc::now()
            - chrono::Duration::from_std(retention).unwrap_or_else(|_| chrono::Duration::zero());
        let callback = self.callback.read().clone();
        let mut inner = self.inner.write();
        let mut deleted = Vec::new();
        inner.alerts.retain(|fp, a| {
            if a.ends_at <= cutoff {
                deleted.push(*fp);
                if let Some(cb) = &callback {
                    cb.post_delete(a);
                }
                false
            } else {
                true
            }
        });
        for fp in &deleted {
            inner.resolved.remove(fp);
        }
        GcResult {
            count: deleted.len(),
            deleted,
        }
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
        if alerts.iter().any(|a| a.labels.is_empty()) {
            return Err(Error::Invalid("alert has no labels".into()));
        }
        let now = Utc::now();
        let mut changed = Vec::new();
        let callback = self.callback.read().clone();
        {
            let mut inner = self.inner.write();
            for mut alert in alerts {
                let fp = alert.fingerprint();
                if crate::util::is_go_zero_time(alert.starts_at) {
                    alert.starts_at = now;
                }
                if crate::util::is_go_zero_time(alert.ends_at) {
                    alert.ends_at = now + chrono::Duration::minutes(5);
                }
                if crate::util::is_go_zero_time(alert.updated_at) {
                    alert.updated_at = now;
                }
                let existing = inner.alerts.contains_key(&fp);
                if let Some(cb) = &callback {
                    if let Err(err) = cb.pre_store(&alert, existing) {
                        tracing::error!(err = %err, "pre-store callback returned error on set alert");
                        continue;
                    }
                }
                if alert.ends_at <= now {
                    inner.resolved.insert(fp, now);
                } else {
                    inner.resolved.remove(&fp);
                }
                inner.alerts.insert(fp, alert.clone());
                if let Some(cb) = &callback {
                    cb.post_store(&alert, existing);
                }
                changed.push(alert);
            }
            if !changed.is_empty() {
                let _ = self.tx.send(changed);
            }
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
        Ok(self.gc_sync(retention))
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
    async fn invalid_batch_is_rejected_before_any_mutation() {
        let p = MemAlerts::new();
        let mut rx = p.subscribe();
        let err = p
            .put(vec![alert("a"), Alert::default()])
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Invalid(_)));
        assert!(p.list().await.unwrap().is_empty());
        assert!(rx.try_recv().is_err());
    }
    #[tokio::test]
    async fn subscribers_see_updates_in_store_commit_order() {
        let p = std::sync::Arc::new(MemAlerts::new());
        let mut rx = p.subscribe();
        let mut writers = Vec::new();
        for t in 0..8i64 {
            let p = p.clone();
            writers.push(tokio::spawn(async move {
                for i in 0..50i64 {
                    let mut a = alert("same");
                    a.updated_at = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap()
                        + chrono::Duration::milliseconds(t * 1000 + i);
                    p.put(vec![a]).await.unwrap();
                }
            }));
        }
        for w in writers {
            w.await.unwrap();
        }
        let mut last = None;
        while let Ok(batch) = rx.try_recv() {
            last = batch.into_iter().last();
        }
        let stored = p.list().await.unwrap().remove(0);
        assert_eq!(last.unwrap().updated_at, stored.updated_at);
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
    #[tokio::test]
    async fn gc_sync_deletes_only_resolved_and_reports_fingerprints() {
        let p = MemAlerts::new();
        let mut resolved = alert("resolved");
        resolved.ends_at = Utc::now() - chrono::Duration::seconds(1);
        let firing = alert("firing");
        let resolved_fp = resolved.fingerprint();
        p.put(vec![resolved, firing.clone()]).await.unwrap();
        let res = p.gc_sync(Duration::ZERO);
        assert_eq!(res.count, 1);
        assert_eq!(res.deleted, vec![resolved_fp]);
        let left = p.list().await.unwrap();
        assert_eq!(left.len(), 1);
        assert_eq!(left[0].fingerprint(), firing.fingerprint());
        assert_eq!(p.gc_sync(Duration::ZERO).count, 0);
    }
    #[tokio::test]
    async fn gc_sync_calls_post_delete_for_every_deleted_alert() {
        struct Counter(std::sync::atomic::AtomicUsize);
        impl AlertStoreCallback for Counter {
            fn pre_store(&self, _: &Alert, _: bool) -> Result<(), String> {
                Ok(())
            }
            fn post_store(&self, _: &Alert, _: bool) {}
            fn post_delete(&self, _: &Alert) {
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let p = MemAlerts::new();
        let cb = std::sync::Arc::new(Counter(Default::default()));
        p.set_callback(cb.clone());
        let mut a = alert("a");
        a.ends_at = Utc::now() - chrono::Duration::seconds(1);
        let mut b = alert("b");
        b.ends_at = Utc::now() - chrono::Duration::seconds(1);
        p.put(vec![a, b]).await.unwrap();
        assert_eq!(p.gc_sync(Duration::ZERO).count, 2);
        assert_eq!(cb.0.load(std::sync::atomic::Ordering::SeqCst), 2);
    }
}
