//! In-memory KV store (port of Consul mock KV).
//!
//! Ported from:
//! - github.com/grafana/dskit/kv/consul/mock.go
//! - github.com/grafana/dskit/kv/client.go

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use mimir_common::services::ServiceContext;
use parking_lot::Mutex;
use prometheus::HistogramVec;
use tokio::sync::watch;

use super::{BoxFuture, CasFn, CasOutcome, Codec, KvClient, KvError, Registerer};

#[derive(Clone)]
struct KvEntry {
    value: Vec<u8>,
    modify_index: u64,
}

pub struct InMemoryStore {
    inner: Mutex<InMemoryState>,
    notify: watch::Sender<u64>,
    request_duration: Option<HistogramVec>,
}

struct InMemoryState {
    kvps: HashMap<String, KvEntry>,
    current: u64,
}

impl Default for InMemoryStore {
    fn default() -> Self {
        Self::new()
    }
}

impl InMemoryStore {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(InMemoryState {
                kvps: HashMap::new(),
                // Start from 1 to match Consul/dskit mock.go semantics.
                current: 1,
            }),
            notify: watch::channel(0u64).0,
            request_duration: None,
        }
    }

    fn bump_notify(&self) {
        self.notify.send_modify(|v| *v = v.wrapping_add(1));
    }

    pub fn put_raw(&self, key: &str, value: Vec<u8>) {
        {
            let mut st = self.inner.lock();
            st.current += 1;
            let idx = st.current;
            match st.kvps.get_mut(key) {
                Some(entry) => {
                    entry.value = value;
                    entry.modify_index = idx;
                }
                None => {
                    st.kvps.insert(
                        key.to_string(),
                        KvEntry {
                            value,
                            modify_index: idx,
                        },
                    );
                }
            }
        }
        self.bump_notify();
    }
}

static SHARED: Mutex<Option<Arc<InMemoryStore>>> = Mutex::new(None);

/// In-memory [`KvClient`] implementation matching `dskit/kv/consul.NewInMemoryClient`.
pub struct InMemoryKv {
    store: Arc<InMemoryStore>,
    codec: Arc<dyn Codec>,
    max_cas_retries: usize,
}

impl InMemoryKv {
    pub fn new(codec: Arc<dyn Codec>) -> Self {
        Self {
            store: Arc::new(InMemoryStore::new()),
            codec,
            max_cas_retries: 10,
        }
    }

    pub fn with_store(store: Arc<InMemoryStore>, codec: Arc<dyn Codec>) -> Self {
        Self {
            store,
            codec,
            max_cas_retries: 10,
        }
    }

    pub fn shared_with_codec(codec: Arc<dyn Codec>) -> Self {
        let mut shared = SHARED.lock();
        let store = shared.get_or_insert_with(|| Arc::new(InMemoryStore::new()));
        Self::with_store(Arc::clone(store), codec)
    }

    pub(super) fn shared_with_registerer(codec: Arc<dyn Codec>, reg: Option<&Registerer>) -> Result<Self, KvError> {
        let Some(reg) = reg else { return Ok(Self::shared_with_codec(codec)); };
        let mut shared = SHARED.lock();
        let store = match shared.as_ref() {
            Some(store) => Arc::clone(store),
            None => {
                let histogram = super::consul::new_request_histogram()?;
                reg.register(Box::new(histogram.clone())).map_err(|e| KvError::Other(e.to_string()))?;
                let store = Arc::new(InMemoryStore { request_duration: Some(histogram), ..InMemoryStore::new() });
                *shared = Some(Arc::clone(&store));
                store
            }
        };
        Ok(Self::with_store(store, codec))
    }

    pub fn with_codec(&self, codec: Arc<dyn Codec>) -> Self {
        Self {
            store: self.store.clone(),
            codec,
            max_cas_retries: self.max_cas_retries,
        }
    }

    pub fn store(&self) -> &Arc<InMemoryStore> {
        &self.store
    }

    fn cas_inner(&self, key: &str, mut f: CasFn) -> Result<(), KvError> {
        for _ in 0..self.max_cas_retries {
            let (existing_bytes, expected_index) = {
                let st = self.store.inner.lock();
                match st.kvps.get(key) {
                    Some(entry) => (Some(entry.value.clone()), entry.modify_index),
                    None => (None, 0),
                }
            };

            let decoded = match existing_bytes {
                Some(b) => Some(self.codec.decode(&b)?),
                None => None,
            };

            let outcome = match f(decoded.as_deref()) {
                Ok(o) => o,
                Err(cb_err) => {
                    if !cb_err.retry {
                        return Err(cb_err.err);
                    }
                    continue;
                }
            };

            let new_val = match outcome {
                CasOutcome::NoChange => return Ok(()),
                CasOutcome::Update(v) | CasOutcome::UpdateOnce(v) => v,
            };

            let encoded = self.codec.encode(new_val.as_ref())?;
            let swapped = {
                let mut st = self.store.inner.lock();
                let cur_idx = st.kvps.get(key).map(|e| e.modify_index).unwrap_or(0);
                if cur_idx != expected_index {
                    false
                } else {
                    st.current += 1;
                    let new_idx = st.current;
                    match st.kvps.get_mut(key) {
                        Some(entry) => {
                            entry.value = encoded;
                            entry.modify_index = new_idx;
                        }
                        None => {
                            st.kvps.insert(
                                key.to_string(),
                                KvEntry {
                                    value: encoded,
                                    modify_index: new_idx,
                                },
                            );
                        }
                    }
                    true
                }
            };

            if swapped {
                self.store.bump_notify();
                return Ok(());
            }
        }
        Err(KvError::CasFailed {
            key: key.to_string(),
            reason: "max retries exceeded".to_string(),
        })
    }

    pub async fn put_any(&self, key: &str, val: &(dyn Any + Send + Sync)) -> Result<(), KvError> {
        let bytes = self.codec.encode(val)?;
        self.store.put_raw(key, bytes);
        Ok(())
    }
}

impl KvClient for InMemoryKv {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KvError>> {
        Box::pin(async move {
            let st = self.store.inner.lock();
            let keys = st
                .kvps
                .keys()
                .filter(|k| k.starts_with(prefix))
                .cloned()
                .collect();
            Ok(keys)
        })
    }

    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Box<dyn Any + Send + Sync>>, KvError>> {
        Box::pin(async move {
            let bytes = {
                let st = self.store.inner.lock();
                st.kvps.get(key).map(|e| e.value.clone())
            };
            match bytes {
                None => Ok(None),
                Some(b) => Ok(Some(self.codec.decode(&b)?)),
            }
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), KvError>> {
        Box::pin(async move {
            let removed = {
                let mut st = self.store.inner.lock();
                let r = st.kvps.remove(key).is_some();
                if r {
                    st.current += 1;
                }
                r
            };
            if removed {
                self.store.bump_notify();
            }
            Ok(())
        })
    }

    fn cas<'a>(&'a self, key: &'a str, f: CasFn) -> BoxFuture<'a, Result<(), KvError>> {
        Box::pin(async move {
            let Some(histogram) = &self.store.request_duration else {
                return self.cas_inner(key, f);
            };
            let start = Instant::now();
            let result = self.cas_inner(key, f);
            let code = if result.is_ok() { "200" } else { "500" };
            histogram.with_label_values(&["CAS loop", code]).observe(start.elapsed().as_secs_f64());
            result
        })
    }

    fn watch_key<'a>(
        &'a self,
        key: &'a str,
        cancel: ServiceContext,
        mut f: Box<dyn FnMut(Box<dyn Any + Send + Sync>) -> bool + Send>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut last_index = 0u64;
            let mut rx = self.store.notify.subscribe();
            loop {
                if cancel.is_canceled() {
                    return;
                }

                let _ = rx.borrow_and_update();
                let snapshot = {
                    let st = self.store.inner.lock();
                    st.kvps
                        .get(key)
                        .map(|e| (e.modify_index, e.value.clone()))
                };

                if let Some((idx, bytes)) = snapshot {
                    if idx != last_index {
                        last_index = idx;
                        if let Ok(decoded) = self.codec.decode(&bytes) {
                            if !f(decoded) {
                                return;
                            }
                        }
                        continue;
                    }
                }

                tokio::select! {
                    _ = cancel.canceled() => return,
                    res = rx.changed() => {
                        if res.is_err() {
                            return;
                        }
                    }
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
        self.watch_prefix_deletes(prefix, cancel, false, f)
    }

    fn watch_prefix_ready<'a>(
        &'a self,
        prefix: &'a str,
        cancel: ServiceContext,
        ready: super::WatchReadyFn,
        f: Box<dyn FnMut(&str, Box<dyn Any + Send + Sync>) -> bool + Send>,
    ) -> BoxFuture<'a, ()> {
        ready();
        self.watch_prefix_deletes(prefix, cancel, true, f)
    }
}

type ChangedEntry = (String, u64, Vec<u8>);

impl InMemoryKv {
    fn watch_prefix_deletes<'a>(
        &'a self,
        prefix: &'a str,
        cancel: ServiceContext,
        deliver_deletes: bool,
        mut f: super::WatchPrefixFn,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut last_seen: HashMap<String, u64> = HashMap::new();
            let mut rx = self.store.notify.subscribe();
            loop {
                if cancel.is_canceled() {
                    return;
                }

                let _ = rx.borrow_and_update();
                let (changed, removed): (Vec<ChangedEntry>, Vec<String>) = {
                    let st = self.store.inner.lock();
                    let removed: Vec<String> = if deliver_deletes {
                        last_seen
                            .keys()
                            .filter(|k| !st.kvps.contains_key(k.as_str()))
                            .cloned()
                            .collect()
                    } else {
                        Vec::new()
                    };
                    let mut out = Vec::new();
                    for (k, entry) in &st.kvps {
                        if k.starts_with(prefix) {
                            let prev = last_seen.get(k).copied().unwrap_or(0);
                            if entry.modify_index > prev {
                                out.push((k.clone(), entry.modify_index, entry.value.clone()));
                            }
                        }
                    }
                    (out, removed)
                };

                for key in &removed {
                    last_seen.remove(key);
                    if !f(key, Box::new(super::KeyDeleted)) {
                        return;
                    }
                }
                if !removed.is_empty() {
                    continue;
                }

                if !changed.is_empty() {
                    for (k, idx, bytes) in changed {
                        last_seen.insert(k.clone(), idx);
                        if let Ok(decoded) = self.codec.decode(&bytes) {
                            if !f(&k, decoded) {
                                return;
                            }
                        }
                    }
                    continue;
                }

                tokio::select! {
                    _ = cancel.canceled() => return,
                    res = rx.changed() => {
                        if res.is_err() {
                            return;
                        }
                    }
                }
            }
        })
    }
}
