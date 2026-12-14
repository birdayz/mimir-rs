#![allow(dead_code)]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::ServiceContext;
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::kv::{BoxFuture, CasFn, KvClient, KvError, WatchKeyFn, WatchPrefixFn};
use mimir_ring::ring::model::ring_desc_codec;

/// KV client whose ring watch or lifecycler CAS panics on demand, which fails the owning service.
pub struct FailureInjectingKv {
    inner: InMemoryKv,
    pub fail_ring_watch: AtomicBool,
    pub fail_lifecycler_cas: AtomicBool,
}

impl FailureInjectingKv {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: InMemoryKv::new(ring_desc_codec()),
            fail_ring_watch: AtomicBool::new(false),
            fail_lifecycler_cas: AtomicBool::new(false),
        })
    }
}

impl KvClient for FailureInjectingKv {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KvError>> {
        self.inner.list(prefix)
    }

    fn get<'a>(
        &'a self,
        key: &'a str,
    ) -> BoxFuture<'a, Result<Option<Box<dyn std::any::Any + Send + Sync>>, KvError>> {
        self.inner.get(key)
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), KvError>> {
        self.inner.delete(key)
    }

    fn cas<'a>(&'a self, key: &'a str, f: CasFn) -> BoxFuture<'a, Result<(), KvError>> {
        if self.fail_lifecycler_cas.load(Ordering::SeqCst) {
            panic!("injected lifecycler failure");
        }
        self.inner.cas(key, f)
    }

    fn watch_key<'a>(
        &'a self,
        key: &'a str,
        cancel: ServiceContext,
        f: WatchKeyFn,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let watch = self.inner.watch_key(key, cancel, f);
            tokio::pin!(watch);
            loop {
                tokio::select! {
                    _ = &mut watch => return,
                    _ = tokio::time::sleep(Duration::from_millis(10)) => {
                        if self.fail_ring_watch.load(Ordering::SeqCst) {
                            panic!("injected ring failure");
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
        f: WatchPrefixFn,
    ) -> BoxFuture<'a, ()> {
        self.inner.watch_prefix(prefix, cancel, f)
    }
}
