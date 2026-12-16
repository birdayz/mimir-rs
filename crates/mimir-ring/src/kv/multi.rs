//! Multi-backend KV client with runtime primary switchover and mirroring.
//!
//! Ported from:
//! - github.com/grafana/dskit/kv/multi.go
//! - github.com/grafana/mimir/pkg/mimir/runtime_config.go (`multiClientRuntimeConfigChannel`)

use std::any::Any;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use mimir_common::services::ServiceContext;
use mimir_config::ingester::MultiKVConfig;
use mimir_config::RuntimeConfigManager;
use parking_lot::Mutex;
use prometheus::{Counter, Gauge, GaugeVec, Opts, Registry};
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

use super::{
    AsRegisterer, BoxFuture, CasCallbackError, CasFn, CasOutcome, Codec, KvClient, KvError,
    Registerer,
};

#[derive(Clone)]
pub struct NamedKvClient {
    pub name: String,
    pub client: Arc<dyn KvClient>,
}

/// `kv.MultiRuntimeConfig`: values that can change at runtime (via runtime config).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MultiRuntimeConfig {
    /// Primary store; empty values are ignored.
    pub primary_store: String,
    /// Mirroring enabled or not; `None` = no change.
    pub mirroring: Option<bool>,
}

impl From<&mimir_config::MultiRuntimeConfig> for MultiRuntimeConfig {
    fn from(c: &mimir_config::MultiRuntimeConfig) -> Self {
        Self {
            primary_store: c.primary.clone(),
            mirroring: c.mirror_enabled,
        }
    }
}

/// `MultiConfig.ConfigProvider`: returns a channel with `MultiRuntimeConfig` updates.
pub type MultiConfigProvider = Arc<dyn Fn() -> mpsc::Receiver<MultiRuntimeConfig> + Send + Sync>;

/// `multiClientRuntimeConfigChannel` (pkg/mimir/runtime_config.go): a provider that pushes the
/// current `multi_kv_config` and then every value applied by the runtime config manager.
pub fn runtime_config_provider(manager: &Arc<RuntimeConfigManager>) -> MultiConfigProvider {
    let manager = Arc::clone(manager);
    Arc::new(move || {
        let (out_tx, out_rx) = mpsc::channel(1);
        // Push the initial config.
        let _ = out_tx.try_send(MultiRuntimeConfig::from(&manager.get_config().multi_kv_config));

        let mut ch = manager.create_listener_channel(1);
        let forward = async move {
            while let Some(val) = ch.recv().await {
                if out_tx
                    .send(MultiRuntimeConfig::from(&val.multi_kv_config))
                    .await
                    .is_err()
                {
                    return;
                }
            }
        };
        spawn_background("multikv-runtime-config", forward);
        out_rx
    })
}

/// Spawns `fut` on the current Tokio runtime, or on a dedicated thread when there is none.
fn spawn_background<F>(name: &str, fut: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    match tokio::runtime::Handle::try_current() {
        Ok(h) => {
            h.spawn(fut);
        }
        Err(_) => {
            let _ = std::thread::Builder::new()
                .name(name.to_string())
                .spawn(move || {
                    if let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                    {
                        rt.block_on(fut);
                    }
                });
        }
    }
}

struct InProgressWatch {
    client_idx: usize,
    ctx: ServiceContext,
}

struct MultiMetrics {
    primary_store: GaugeVec,
    mirror_enabled: Gauge,
    mirror_writes: Counter,
    mirror_failures: Counter,
}

impl MultiMetrics {
    fn new(reg: Option<&Registerer>) -> Self {
        let primary_store = GaugeVec::new(
            Opts::new("multikv_primary_store", "Selected primary KV store"),
            &["store"],
        )
        .expect("valid metric");
        let mirror_enabled = Gauge::new(
            "multikv_mirror_enabled",
            "Is mirroring to secondary store enabled",
        )
        .expect("valid metric");
        let mirror_writes = Counter::new(
            "multikv_mirror_writes_total",
            "Number of mirror-writes to secondary store",
        )
        .expect("valid metric");
        let mirror_failures = Counter::new(
            "multikv_mirror_write_errors_total",
            "Number of failures to mirror-write to secondary store",
        )
        .expect("valid metric");

        if let Some(r) = reg {
            let _ = r.register(Box::new(primary_store.clone()));
            let _ = r.register(Box::new(mirror_enabled.clone()));
            let _ = r.register(Box::new(mirror_writes.clone()));
            let _ = r.register(Box::new(mirror_failures.clone()));
        }

        Self {
            primary_store,
            mirror_enabled,
            mirror_writes,
            mirror_failures,
        }
    }
}

pub struct MultiKv {
    clients: Vec<NamedKvClient>,
    /// Codec of the stored values, used to hand the value written to the primary over to the
    /// secondary stores when mirroring (Go passes the same `interface{}` value).
    codec: Option<Arc<dyn Codec>>,
    mirror_timeout: Duration,
    mirroring_enabled: AtomicBool,
    primary_id: AtomicUsize,
    in_progress: Mutex<HashMap<usize, InProgressWatch>>,
    in_progress_cnt: AtomicUsize,
    metrics: MultiMetrics,
}

impl MultiKv {
    pub fn new(
        cfg: MultiKVConfig,
        clients: Vec<NamedKvClient>,
        reg: Option<&Registry>,
    ) -> Arc<Self> {
        Self::with_registerer_and_options(
            cfg,
            clients,
            None,
            reg.map(Registerer::new).as_ref(),
            None,
        )
    }

    /// Go `NewMultiClient(cfg, clients, logger, reg)` with a (possibly
    /// wrapped) Go-style registerer.
    pub fn with_registerer(
        cfg: MultiKVConfig,
        clients: Vec<NamedKvClient>,
        codec: Option<Arc<dyn Codec>>,
        reg: Option<&Registerer>,
    ) -> Arc<Self> {
        Self::with_registerer_and_options(cfg, clients, codec, reg, None)
    }

    /// `NewMultiClient`: `codec` enables mirroring of generic [`KvClient::cas`] writes, and
    /// `config_provider` (`MultiConfig.ConfigProvider`) is watched for runtime primary switches
    /// and mirroring toggles.
    pub fn new_with_options<R: AsRegisterer + ?Sized>(
        cfg: MultiKVConfig,
        clients: Vec<NamedKvClient>,
        reg: Option<&R>,
        codec: Option<Arc<dyn Codec>>,
        config_provider: Option<MultiConfigProvider>,
    ) -> Arc<Self> {
        let reg = reg.map(|r| r.as_registerer());
        Self::with_registerer_and_options(cfg, clients, codec, reg.as_ref(), config_provider)
    }

    pub fn with_registerer_and_options(
        cfg: MultiKVConfig,
        clients: Vec<NamedKvClient>,
        codec: Option<Arc<dyn Codec>>,
        reg: Option<&Registerer>,
        config_provider: Option<MultiConfigProvider>,
    ) -> Arc<Self> {
        let m = Arc::new(Self {
            clients,
            codec,
            mirror_timeout: cfg.mirror_timeout.as_std().unwrap_or(Duration::ZERO),
            mirroring_enabled: AtomicBool::new(cfg.mirror_enabled),
            primary_id: AtomicUsize::new(0),
            in_progress: Mutex::new(HashMap::new()),
            in_progress_cnt: AtomicUsize::new(0),
            metrics: MultiMetrics::new(reg),
        });
        m.update_primary_store_gauge();
        m.update_mirror_enabled_gauge();

        if let Some(provider) = config_provider {
            let rx = provider();
            spawn_background("multikv-watch-config", Self::watch_config_channel(Arc::downgrade(&m), rx));
        }
        m
    }

    /// `watchConfigChannel`: applies every received runtime config until the channel closes or
    /// the client is dropped.
    async fn watch_config_channel(this: Weak<Self>, mut rx: mpsc::Receiver<MultiRuntimeConfig>) {
        while let Some(cfg) = rx.recv().await {
            let Some(m) = this.upgrade() else { return };
            if let Err(err) = m.apply_runtime_config(cfg.clone()) {
                error!(
                    component = "multikv",
                    primary = %cfg.primary_store,
                    %err,
                    "failed to switch primary KV store"
                );
            }
        }
    }

    /// Name of the current primary store.
    pub fn primary_store(&self) -> &str {
        &self.get_primary_client().1.name
    }

    /// Whether writes are currently mirrored to the secondary store.
    pub fn mirroring_enabled(&self) -> bool {
        self.mirroring_enabled.load(Ordering::Acquire)
    }

    pub fn apply_runtime_config(&self, cfg: MultiRuntimeConfig) -> Result<(), KvError> {
        if let Some(enabled) = cfg.mirroring {
            let old = self.mirroring_enabled.swap(enabled, Ordering::AcqRel);
            if old != enabled {
                info!(enabled, "toggled mirroring");
            }
            self.update_mirror_enabled_gauge();
        }
        if !cfg.primary_store.is_empty() {
            let switched = self.set_new_primary_client(&cfg.primary_store)?;
            if switched {
                info!(primary = %cfg.primary_store, "switched primary KV store");
            }
        }
        Ok(())
    }

    pub fn set_new_primary_client(&self, store: &str) -> Result<bool, KvError> {
        let new_ix = self
            .clients
            .iter()
            .position(|c| c.name == store)
            .ok_or_else(|| KvError::Other("KV store not found".to_string()))?;

        // Hold `in_progress` across swapping `primary_id` and collecting active watches so
        // `watch_key`/`watch_prefix` can never register against the stale primary after
        // cancellation has already scanned `in_progress`.
        let to_cancel: Vec<ServiceContext> = {
            let guard = self.in_progress.lock();
            let prev = self.primary_id.swap(new_ix, Ordering::AcqRel);
            if prev == new_ix {
                return Ok(false);
            }
            guard
                .values()
                .filter(|w| w.client_idx == prev)
                .map(|w| w.ctx.clone())
                .collect()
        };

        self.update_primary_store_gauge();
        for ctx in to_cancel {
            ctx.cancel();
        }
        Ok(true)
    }

    fn get_primary_client(&self) -> (usize, &NamedKvClient) {
        let idx = self.primary_id.load(Ordering::Acquire);
        (idx, &self.clients[idx])
    }

    fn update_primary_store_gauge(&self) {
        let (pid, _) = self.get_primary_client();
        for (i, kv) in self.clients.iter().enumerate() {
            let val = if i == pid { 1.0 } else { 0.0 };
            self.metrics
                .primary_store
                .with_label_values(&[kv.name.as_str()])
                .set(val);
        }
    }

    fn update_mirror_enabled_gauge(&self) {
        let val = if self.mirroring_enabled.load(Ordering::Acquire) {
            1.0
        } else {
            0.0
        };
        self.metrics.mirror_enabled.set(val);
    }

    fn register_watch_for_primary(&self, ctx: ServiceContext) -> (usize, &NamedKvClient) {
        let mut guard = self.in_progress.lock();
        let pid = self.primary_id.load(Ordering::Acquire);
        let id = self.in_progress_cnt.fetch_add(1, Ordering::Relaxed) + 1;
        guard.insert(id, InProgressWatch { client_idx: pid, ctx });
        (id, &self.clients[pid])
    }

    fn unregister_watch(&self, id: usize) {
        self.in_progress.lock().remove(&id);
    }
}

impl MultiKv {
    /// `writeToSecondary`: stores the value written to the primary in every other store
    /// (single attempt, bounded by `mirror_timeout` when > 0).
    async fn write_to_secondary(
        &self,
        primary: &NamedKvClient,
        key: &str,
        codec: &Arc<dyn Codec>,
        bytes: Vec<u8>,
    ) {
        let deadline = (!self.mirror_timeout.is_zero())
            .then(|| tokio::time::Instant::now() + self.mirror_timeout);
        let bytes = Arc::new(bytes);
        for kv in &self.clients {
            if kv.name == primary.name {
                continue;
            }
            self.metrics.mirror_writes.inc();
            let (b, c) = (Arc::clone(&bytes), Arc::clone(codec));
            let sec_cb: CasFn = Box::new(move |_| {
                c.decode(&b)
                    .map(CasOutcome::UpdateOnce)
                    .map_err(CasCallbackError::fatal)
            });
            let fut = kv.client.cas(key, sec_cb);
            let r = match deadline {
                Some(dl) => match tokio::time::timeout_at(dl, fut).await {
                    Ok(r) => r,
                    Err(_) => Err(KvError::Other("context deadline exceeded".to_string())),
                },
                None => fut.await,
            };
            match r {
                Err(err) => {
                    self.metrics.mirror_failures.inc();
                    warn!(component = "multikv", key, %err, primary = %primary.name, secondary = %kv.name, "failed to update value in secondary store");
                }
                Ok(()) => {
                    debug!(component = "multikv", key, primary = %primary.name, secondary = %kv.name, "stored updated value to secondary store");
                }
            }
        }
    }

    /// CAS helper that can mirror a known-clonable value to secondary stores when mirroring is enabled.
    pub async fn cas_with_mirror_clone<T, F>(
        &self,
        key: &str,
        mut f: F,
    ) -> Result<(), KvError>
    where
        T: Clone + Send + Sync + 'static,
        F: FnMut(Option<&T>) -> Result<Option<T>, CasCallbackError> + Send + 'static,
    {
        let (_, primary) = self.get_primary_client();
        let last_written: Arc<Mutex<Option<T>>> = Arc::new(Mutex::new(None));
        let last_written_cb = last_written.clone();

        let cb: CasFn = Box::new(move |cur| {
            let typed = match cur {
                None => None,
                Some(a) => Some(
                    a.downcast_ref::<T>()
                        .ok_or_else(|| CasCallbackError::fatal(KvError::InvalidType("mismatch".into())))?,
                ),
            };
            match f(typed)? {
                None => {
                    *last_written_cb.lock() = None;
                    Ok(CasOutcome::NoChange)
                }
                Some(v) => {
                    *last_written_cb.lock() = Some(v.clone());
                    Ok(CasOutcome::Update(Box::new(v)))
                }
            }
        });

        let res = primary.client.cas(key, cb).await;
        if res.is_ok() && self.mirroring_enabled.load(Ordering::Acquire) {
            let maybe_val = last_written.lock().take();
            if let Some(val) = maybe_val {
                let deadline = (!self.mirror_timeout.is_zero())
                    .then(|| tokio::time::Instant::now() + self.mirror_timeout);
                for kv in &self.clients {
                    if kv.name == primary.name {
                        continue;
                    }
                    self.metrics.mirror_writes.inc();
                    let v_clone = val.clone();
                    let sec_cb: CasFn = Box::new(move |_| Ok(CasOutcome::UpdateOnce(Box::new(v_clone.clone()))));
                    let fut = kv.client.cas(key, sec_cb);
                    let r = match deadline {
                        Some(dl) => match tokio::time::timeout_at(dl, fut).await {
                            Ok(r) => r,
                            Err(_) => Err(KvError::Other("mirror write timeout".to_string())),
                        },
                        None => fut.await,
                    };
                    if let Err(err) = r {
                        self.metrics.mirror_failures.inc();
                        warn!(key, secondary = %kv.name, %err, "failed to mirror-write value to secondary store");
                    }
                }
            }
        }
        res
    }
}

struct WatchRegGuard<'a> {
    multi: &'a MultiKv,
    reg_id: usize,
}

impl Drop for WatchRegGuard<'_> {
    fn drop(&mut self) {
        self.multi.unregister_watch(self.reg_id);
    }
}

impl KvClient for MultiKv {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KvError>> {
        Box::pin(async move {
            let (_, primary) = self.get_primary_client();
            primary.client.list(prefix).await
        })
    }

    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Box<dyn Any + Send + Sync>>, KvError>> {
        Box::pin(async move {
            let (_, primary) = self.get_primary_client();
            primary.client.get(key).await
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), KvError>> {
        Box::pin(async move {
            let (_, primary) = self.get_primary_client();
            primary.client.delete(key).await
        })
    }

    fn cas<'a>(&'a self, key: &'a str, mut f: CasFn) -> BoxFuture<'a, Result<(), KvError>> {
        Box::pin(async move {
            let (_, primary) = self.get_primary_client();

            // Go keeps the last value returned by `f` and, if mirroring is enabled after a
            // successful CAS, writes it to every secondary. Values are `Box<dyn Any>` here, so
            // capture the encoded bytes whenever a codec is available (even if mirroring flips
            // false -> true while primary CAS is in flight).
            let Some(codec) = self.codec.clone() else {
                return primary.client.cas(key, f).await;
            };
            let updated: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));
            let updated_cb = Arc::clone(&updated);
            let cb_codec = Arc::clone(&codec);
            let wrapped: CasFn = Box::new(move |cur| {
                let out = f(cur);
                *updated_cb.lock() = match &out {
                    Ok(CasOutcome::Update(v) | CasOutcome::UpdateOnce(v)) => {
                        match cb_codec.encode(v.as_ref()) {
                            Ok(b) => Some(b),
                            Err(err) => {
                                warn!(component = "multikv", %err, "failed to encode value for mirroring");
                                None
                            }
                        }
                    }
                    _ => None,
                };
                out
            });

            let res = primary.client.cas(key, wrapped).await;
            let value = updated.lock().take();
            if res.is_ok() && self.mirroring_enabled() {
                if let Some(bytes) = value {
                    self.write_to_secondary(primary, key, &codec, bytes).await;
                }
            }
            res
        })
    }

    fn watch_key<'a>(
        &'a self,
        key: &'a str,
        cancel: ServiceContext,
        mut f: Box<dyn FnMut(Box<dyn Any + Send + Sync>) -> bool + Send>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let shared_f = Arc::new(Mutex::new(move |val: Box<dyn Any + Send + Sync>| f(val)));
            loop {
                if cancel.is_canceled() {
                    return;
                }
                let child_ctx = cancel.child();
                let (reg_id, primary) = self.register_watch_for_primary(child_ctx.clone());
                let _reg_guard = WatchRegGuard {
                    multi: self,
                    reg_id,
                };

                let stopped_by_cb = Arc::new(AtomicBool::new(false));
                let stopped_flag = stopped_by_cb.clone();
                let cb_ref = shared_f.clone();
                primary
                    .client
                    .watch_key(
                        key,
                        child_ctx.clone(),
                        Box::new(move |v| {
                            let cont = (cb_ref.lock())(v);
                            if !cont {
                                stopped_flag.store(true, Ordering::Release);
                            }
                            cont
                        }),
                    )
                    .await;
                drop(_reg_guard);

                if stopped_by_cb.load(Ordering::Acquire) || cancel.is_canceled() {
                    return;
                }
                // If child_ctx was canceled due to primary switchover, loop and re-watch on new primary.
                if !child_ctx.is_canceled() {
                    return;
                }
            }
        })
    }

    fn watch_prefix<'a>(
        &'a self,
        prefix: &'a str,
        cancel: ServiceContext,
        f: Box<dyn FnMut(&str, Box<dyn Any + Send + Sync>) -> bool + Send>,
    ) -> BoxFuture<'a, ()> {
        self.watch_prefix_session(prefix, cancel, None, f)
    }

    fn watch_prefix_ready<'a>(
        &'a self,
        prefix: &'a str,
        cancel: ServiceContext,
        ready: super::WatchReadyFn,
        f: Box<dyn FnMut(&str, Box<dyn Any + Send + Sync>) -> bool + Send>,
    ) -> BoxFuture<'a, ()> {
        self.watch_prefix_session(prefix, cancel, Some(ready), f)
    }
}

impl MultiKv {
    /// Plain watches (`ready` is `None`) follow the primary across switches, like dskit. A
    /// supervised watch instead ends on a switch: the new primary's watch only reports changes
    /// from now on, so the caller must resubscribe and snapshot the new store.
    fn watch_prefix_session<'a>(
        &'a self,
        prefix: &'a str,
        cancel: ServiceContext,
        ready: Option<super::WatchReadyFn>,
        mut f: super::WatchPrefixFn,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let supervised = ready.is_some();
            let mut ready = ready;
            let shared_f = Arc::new(Mutex::new(
                move |k: &str, val: Box<dyn Any + Send + Sync>| f(k, val),
            ));
            loop {
                if cancel.is_canceled() {
                    return;
                }
                let child_ctx = cancel.child();
                let (reg_id, primary) = self.register_watch_for_primary(child_ctx.clone());
                let _reg_guard = WatchRegGuard {
                    multi: self,
                    reg_id,
                };

                let stopped_by_cb = Arc::new(AtomicBool::new(false));
                let stopped_flag = stopped_by_cb.clone();
                let cb_ref = shared_f.clone();
                let ready_fn: super::WatchReadyFn = match ready.take() {
                    Some(r) => r,
                    None => Box::new(|| {}),
                };
                primary
                    .client
                    .watch_prefix_ready(
                        prefix,
                        child_ctx.clone(),
                        ready_fn,
                        Box::new(move |k, v| {
                            let cont = (cb_ref.lock())(k, v);
                            if !cont {
                                stopped_flag.store(true, Ordering::Release);
                            }
                            cont
                        }),
                    )
                    .await;
                drop(_reg_guard);

                if stopped_by_cb.load(Ordering::Acquire) || cancel.is_canceled() {
                    return;
                }
                if supervised || !child_ctx.is_canceled() {
                    return;
                }
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::kv::inmemory::InMemoryKv;
    use crate::kv::memberlist::{MemberlistKv, MemberlistKvClient};
    use crate::kv::StringCodec;
    use mimir_config::server::MemberlistConfig;
    use mimir_config::GoDuration;
    use mimir_proto::ringpb::{Desc, InstanceDesc, InstanceState};

    #[tokio::test]
    async fn multi_kv_memberlist_secondary_zero_stall_and_mid_cas_mirror_toggle() {
        let codec: Arc<dyn Codec> = crate::ring::model::ring_desc_codec();
        let primary = Arc::new(InMemoryKv::new(Arc::clone(&codec)));

        let ml_cfg = MemberlistConfig {
            bind_addr: vec!["127.0.0.1".to_string()],
            bind_port: 0,
            node_name: "multi-ml-sec".to_string(),
            randomize_node_name: false,
            ..Default::default()
        };
        let ml = MemberlistKv::start(ml_cfg, vec![Arc::clone(&codec)], "test", None)
            .await
            .unwrap();
        let secondary: Arc<dyn KvClient> =
            Arc::new(MemberlistKvClient::new(Arc::clone(&ml), Arc::clone(&codec)).unwrap());

        let multi_cfg = MultiKVConfig {
            primary: "inmemory".to_string(),
            secondary: "memberlist".to_string(),
            mirror_enabled: true,
            mirror_timeout: GoDuration::from_secs(5),
        };

        let multi = MultiKv::with_registerer_and_options(
            multi_cfg,
            vec![
                NamedKvClient {
                    name: "inmemory".to_string(),
                    client: Arc::clone(&primary) as Arc<dyn KvClient>,
                },
                NamedKvClient {
                    name: "memberlist".to_string(),
                    client: Arc::clone(&secondary),
                },
            ],
            Some(Arc::clone(&codec)),
            None,
            None,
        );

        let mut d = Desc::default();
        d.ingesters.insert(
            "ing-1".to_string(),
            InstanceDesc {
                id: "ing-1".to_string(),
                addr: "127.0.0.1:9095".to_string(),
                timestamp: 1000,
                state: InstanceState::Active as i32,
                tokens: vec![1, 2, 3],
                ..Default::default()
            },
        );

        // Pre-seed secondary with identical state so secondary merge produces new_ver == 0.
        let d_sec = d.clone();
        secondary
            .cas("ring", Box::new(move |_| Ok(CasOutcome::Update(Box::new(d_sec.clone())))))
            .await
            .unwrap();

        let started = std::time::Instant::now();
        let d_pri = d.clone();
        multi
            .cas("ring", Box::new(move |_| Ok(CasOutcome::Update(Box::new(d_pri.clone())))))
            .await
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "MultiKv::cas stalled {:?} on memberlist secondary no-change",
            started.elapsed()
        );

        // Now test mid-CAS mirror_enabled false -> true toggle!
        let multi_rc = MultiKv::with_registerer_and_options(
            MultiKVConfig {
                primary: "inmemory".to_string(),
                secondary: "memberlist".to_string(),
                mirror_enabled: false,
                mirror_timeout: GoDuration::from_secs(2),
            },
            vec![
                NamedKvClient {
                    name: "inmemory".to_string(),
                    client: Arc::new(InMemoryKv::new(Arc::new(StringCodec))),
                },
                NamedKvClient {
                    name: "memberlist".to_string(),
                    client: Arc::new(InMemoryKv::new(Arc::new(StringCodec))),
                },
            ],
            Some(Arc::new(StringCodec)),
            None,
            None,
        );
        let multi_rc_cb = Arc::clone(&multi_rc);
        multi_rc
            .cas(
                "k",
                Box::new(move |_| {
                    multi_rc_cb
                        .apply_runtime_config(MultiRuntimeConfig {
                            primary_store: String::new(),
                            mirroring: Some(true),
                        })
                        .unwrap();
                    Ok(CasOutcome::Update(Box::new("hello".to_string())))
                }),
            )
            .await
            .unwrap();
        assert_eq!(multi_rc.metrics.mirror_writes.get(), 1.0);

        ml.shutdown().await;
    }
}
