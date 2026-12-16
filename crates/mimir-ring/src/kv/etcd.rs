//! Ported from github.com/grafana/dskit/kv/etcd/etcd.go and go.etcd.io/etcd/client/v3/watch.go.
mod rpc;
#[cfg(test)]
mod tests;
mod transport;
mod wire;

use std::any::Any;
use std::sync::{atomic::Ordering, Arc};
use std::time::Duration;

use mimir_common::backoff::{Backoff, BackoffConfig};
use mimir_common::services::ServiceContext;
use mimir_config::ingester::EtcdConfig;
use tokio::runtime::{Builder, Handle, RuntimeFlavor};
use tracing::{error, warn};

use super::etcd_mock::{CmpOp, CmpTarget, MockCmp, MockEtcdKv, MockEventType, MockOp};
use super::{BoxFuture, CasFn, CasOutcome, Codec, KvClient, KvError};
use rpc::Rpc;
use wire::*;

type Value = Box<dyn Any + Send + Sync>;

enum Backend {
    Native(Box<Rpc>),
    Mock(Arc<MockEtcdKv>),
}

pub struct EtcdKv {
    backend: Backend,
    codec: Arc<dyn Codec>,
    max_retries: i64,
}

fn prefix_range(prefix: &str) -> (Vec<u8>, Vec<u8>) {
    if prefix.is_empty() {
        return (vec![0], vec![0]);
    }
    let mut end = prefix.as_bytes().to_vec();
    match end.iter().rposition(|&b| b != 0xff) {
        Some(i) => {
            end[i] += 1;
            end.truncate(i + 1);
        }
        None => end = vec![0],
    }
    (prefix.as_bytes().to_vec(), end)
}

fn key_range(key: &str, prefix: bool) -> (Vec<u8>, Vec<u8>) {
    if prefix {
        prefix_range(key)
    } else {
        (key.as_bytes().to_vec(), Vec::new())
    }
}

impl EtcdKv {
    /// Synchronous KV factory entry point. Without credentials, clientv3 dials lazily.
    pub fn new(cfg: EtcdConfig, codec: Arc<dyn Codec>) -> Result<Self, KvError> {
        let mut rpc = Rpc::new(&cfg)?;
        if rpc.has_credentials() {
            if let Some(handle) = Handle::try_current()
                .ok()
                .filter(|h| h.runtime_flavor() == RuntimeFlavor::MultiThread)
            {
                tokio::task::block_in_place(|| handle.block_on(rpc.authenticate(&None)))
                    .map_err(|e| KvError::Other(e.to_string()))?;
            } else {
                // A synchronous factory may also be called without a runtime or on a
                // current-thread runtime. Don't nest block_on or retain a retired executor.
                rpc = std::thread::Builder::new()
                    .name("etcd-auth".into())
                    .spawn(move || {
                        let rt = Builder::new_current_thread().enable_all().build()?;
                        rt.block_on(rpc.authenticate(&None))
                            .map_err(|e| KvError::Other(e.to_string()))?;
                        for peer in &mut rpc.peers {
                            peer.clear_channel();
                        }
                        Ok::<_, KvError>(rpc)
                    })?
                    .join()
                    .map_err(|_| KvError::Other("etcd auth thread terminated".into()))??;
            }
        }
        Ok(Self {
            backend: Backend::Native(Box::new(rpc)),
            codec,
            max_retries: cfg.max_retries,
        })
    }

    /// Async equivalent of the KV factory, for callers that can await authentication.
    pub async fn connect(cfg: EtcdConfig, codec: Arc<dyn Codec>) -> Result<Self, KvError> {
        let rpc = Rpc::new(&cfg)?;
        rpc.authenticate(&None)
            .await
            .map_err(|e| KvError::Other(e.to_string()))?;
        Ok(Self {
            backend: Backend::Native(Box::new(rpc)),
            codec,
            max_retries: cfg.max_retries,
        })
    }

    pub fn new_in_memory_client(codec: Arc<dyn Codec>) -> (Self, Arc<MockEtcdKv>) {
        let mock = MockEtcdKv::new();
        (
            Self {
                backend: Backend::Mock(Arc::clone(&mock)),
                codec,
                max_retries: EtcdConfig::default().max_retries,
            },
            mock,
        )
    }

    async fn range(
        &self,
        key: &str,
        prefix: bool,
        keys_only: bool,
    ) -> Result<RangeResponse, KvError> {
        match &self.backend {
            Backend::Mock(mock) => Ok(RangeResponse {
                header: None,
                kvs: mock
                    .get(key, prefix)
                    .kvs
                    .into_iter()
                    .map(|v| KeyValue {
                        key: v.key,
                        version: v.version,
                        mod_revision: v.mod_revision,
                        value: v.value,
                    })
                    .collect(),
            }),
            Backend::Native(rpc) => {
                let (key, range_end) = key_range(key, prefix);
                rpc.unary(
                    rpc::RANGE,
                    &RangeRequest {
                        key,
                        range_end,
                        keys_only,
                    },
                )
                .await
            }
        }
    }

    async fn compare_put(&self, key: &str, version: i64, value: Vec<u8>) -> Result<bool, KvError> {
        match &self.backend {
            Backend::Native(rpc) => {
                let req = TxnRequest {
                    compare: vec![Compare {
                        key: key.as_bytes().to_vec(),
                        version: Some(version),
                    }],
                    success: vec![RequestOp {
                        request_put: Some(PutRequest {
                            key: key.as_bytes().to_vec(),
                            value,
                        }),
                    }],
                };
                Ok(rpc.unary::<_, TxnResponse>(rpc::TXN, &req).await?.succeeded)
            }
            Backend::Mock(mock) => Ok(mock
                .txn(
                    &[MockCmp {
                        key: key.into(),
                        op: CmpOp::Equal,
                        target: CmpTarget::Version(version),
                    }],
                    &[MockOp::Put {
                        key: key.into(),
                        value,
                    }],
                    &[],
                )
                .succeeded),
        }
    }

    async fn watch<F>(
        &self,
        key: &str,
        prefix: bool,
        cancel: ServiceContext,
        mut ready: Option<super::WatchReadyFn>,
        mut callback: F,
    ) where
        F: FnMut(&str, Value) -> bool + Send,
    {
        let deliver_deletes = prefix && ready.is_some();
        let rpc = match &self.backend {
            Backend::Native(rpc) => rpc,
            Backend::Mock(mock) => {
                let mut rx = mock.watch(cancel.clone(), key, prefix);
                if let Some(r) = ready.take() {
                    r();
                }
                while let Some(response) = rx.recv().await {
                    if response.canceled {
                        break;
                    }
                    for e in response.events {
                        if prefix && e.event_type == MockEventType::Delete {
                            if deliver_deletes
                                && !callback(&String::from_utf8_lossy(&e.kv.key), Box::new(super::KeyDeleted))
                            {
                                return;
                            }
                            continue;
                        }
                        if let Ok(value) = self.codec.decode(&e.kv.value) {
                            if !callback(&String::from_utf8_lossy(&e.kv.key), value) {
                                return;
                            }
                        }
                    }
                }
                return;
            }
        };
        let (watch_key, range_end) = key_range(key, prefix);
        let mut revision = 0;
        let mut idx = rpc.current.load(Ordering::Relaxed);
        let mut backoff = Backoff::new(BackoffConfig {
            min_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            max_retries: 0,
        });
        let mut reauthenticated = false;
        // Distinct peers that rejected stale_token_value since the last refresh or delivered
        // message; the watch is only abandoned once every peer has rejected the same current token.
        let mut stale_peers = std::collections::BTreeSet::<usize>::new();
        let mut stale_token_value: Option<String> = None;
        while !cancel.is_canceled() {
            let req = WatchCreateRequest {
                key: watch_key.clone(),
                range_end: range_end.clone(),
                start_revision: revision,
            };
            let token = tokio::select! { _ = cancel.canceled() => return, t = rpc.token() => t };
            let token_value = token
                .as_ref()
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            if token_value != stale_token_value {
                stale_peers.clear();
                stale_token_value = token_value;
            }
            // Sweep every peer before backing off so a dead peer cannot burn the backoff
            // while a healthy one is ready.
            let peer_count = rpc.peers.len();
            let mut open = None;
            let mut open_err = None;
            for offset in 0..peer_count {
                let peer_idx = (idx + offset) % peer_count;
                let attempt = tokio::select! { _ = cancel.canceled() => return, r = rpc.open_watch(peer_idx, req.clone(), &token) => r };
                match attempt {
                    Ok((generation, stream)) => {
                        open = Some((peer_idx, generation, stream));
                        break;
                    }
                    Err(e) => {
                        let stale = rpc.has_credentials() && rpc::stale_token(&e);
                        open_err = Some(e);
                        if stale {
                            stale_peers.insert(peer_idx);
                            if !reauthenticated {
                                idx = (peer_idx + 1) % peer_count;
                                break;
                            }
                        }
                    }
                }
            }
            let status = match open {
                Some((peer_idx, generation, mut stream)) => {
                    idx = (peer_idx + 1) % peer_count;
                    loop {
                        let response = tokio::select! { _ = cancel.canceled() => return, r = stream.message() => r };
                        let wr = match response {
                            Ok(Some(wr)) => wr,
                            Ok(None) => {
                                rpc.peers[peer_idx].invalidate_channel(generation);
                                break None;
                            }
                            Err(e) => {
                                rpc.peers[peer_idx].invalidate_channel(generation);
                                if rpc.has_credentials() && rpc::stale_token(&e) {
                                    stale_peers.insert(peer_idx);
                                }
                                break Some(e);
                            }
                        };
                        if wr.created {
                            if let Some(r) = ready.take() {
                                r();
                            }
                        }
                        if wr.canceled {
                            if wr.compact_revision > 0 && deliver_deletes {
                                // Removals in the compacted range are unrecoverable: end the
                                // session so the caller resnapshots.
                                return;
                            }
                            if wr.compact_revision > 0 {
                                // Recover a consistent snapshot before following its next revision.
                                let snapshot = tokio::select! { _ = cancel.canceled() => return, r = self.range(key, prefix, false) => r };
                                match snapshot {
                                    Ok(range) => {
                                        for kv in range.kvs {
                                            if !self.deliver(kv, &mut callback) {
                                                return;
                                            }
                                        }
                                        if let Some(header) = range.header {
                                            revision = header.revision.saturating_add(1);
                                        }
                                    }
                                    Err(e) => {
                                        warn!(key, err = %e, "etcd compacted watch range failed")
                                    }
                                }
                            } else {
                                warn!(key, reason = %wr.cancel_reason, "etcd watch canceled");
                            }
                            break None;
                        }
                        reauthenticated = false;
                        stale_peers.clear();
                        stale_token_value = None;
                        backoff.reset();
                        // A resumed creation acknowledges a subscription, not replay of the backlog.
                        // client/v3/watch.go uses the final event before considering a store header.
                        if let Some(last) = wr.events.last().and_then(|e| e.kv.as_ref()) {
                            revision = last.mod_revision.saturating_add(1);
                        } else if let Some(header) = wr.header {
                            if !wr.created {
                                revision = header.revision.saturating_add(1);
                            } else if revision == 0 {
                                revision = header.revision;
                            }
                        }
                        for event in wr.events {
                            if let Some(kv) = event.kv {
                                if prefix
                                    && (event.event_type == 1
                                        || (kv.version == 0 && kv.value.is_empty()))
                                {
                                    if deliver_deletes {
                                        if let Ok(key) = std::str::from_utf8(&kv.key) {
                                            if !callback(key, Box::new(super::KeyDeleted)) {
                                                return;
                                            }
                                        }
                                    }
                                    continue;
                                }
                                if !self.deliver(kv, &mut callback) {
                                    return;
                                }
                            }
                        }
                    }
                }
                None => open_err.map(|e| *e),
            };
            if let Some(status) = status {
                if rpc.has_credentials() && rpc::stale_token(&status) {
                    if reauthenticated {
                        let current_token =
                            tokio::select! { _ = cancel.canceled() => return, t = rpc.token() => t };
                        if current_token != token {
                            stale_peers.clear();
                            stale_token_value = None;
                            continue;
                        }
                        if stale_peers.len() >= peer_count {
                            return;
                        }
                        warn!(key, err = %status, "etcd watch token rejected by a peer");
                        tokio::select! { _ = cancel.canceled() => return, _ = backoff.wait() => {} }
                        continue;
                    }
                    let refresh = tokio::select! { _ = cancel.canceled() => return, r = rpc.authenticate(&token) => r };
                    match refresh {
                        Ok(()) => {
                            reauthenticated = true;
                            stale_peers.clear();
                            stale_token_value = None;
                            continue;
                        }
                        Err(e)
                            if matches!(
                                e.code(),
                                tonic::Code::Unavailable | tonic::Code::DeadlineExceeded
                            ) =>
                        {
                            warn!(key, err = %e, "etcd watch auth unavailable")
                        }
                        Err(e) => {
                            error!(key, err = %e, "etcd watch auth rejected");
                            return;
                        }
                    }
                } else {
                    warn!(key, err = %status, "etcd watch disconnected");
                }
            }
            tokio::select! { _ = cancel.canceled() => return, _ = backoff.wait() => {} }
        }
    }

    fn deliver(&self, kv: KeyValue, callback: &mut impl FnMut(&str, Value) -> bool) -> bool {
        let Ok(key) = std::str::from_utf8(&kv.key) else {
            return true;
        };
        match self.codec.decode(&kv.value) {
            Ok(v) => callback(key, v),
            Err(e) => {
                error!(key, err = %e, "error decoding etcd key");
                true
            }
        }
    }
}

impl KvClient for EtcdKv {
    fn list<'a>(&'a self, prefix: &'a str) -> BoxFuture<'a, Result<Vec<String>, KvError>> {
        Box::pin(async move {
            self.range(prefix, true, true)
                .await?
                .kvs
                .into_iter()
                .map(|kv| {
                    String::from_utf8(kv.key)
                        .map_err(|e| KvError::Codec(format!("etcd key utf8: {e}")))
                })
                .collect()
        })
    }

    fn get<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<Option<Value>, KvError>> {
        Box::pin(async move {
            let kvs = self.range(key, false, false).await?.kvs;
            match kvs.as_slice() {
                [] => Ok(None),
                [kv] => self.codec.decode(&kv.value).map(Some),
                _ => Err(KvError::Other(format!(
                    "got {} kvs, expected 1 or 0",
                    kvs.len()
                ))),
            }
        })
    }

    fn delete<'a>(&'a self, key: &'a str) -> BoxFuture<'a, Result<(), KvError>> {
        Box::pin(async move {
            match &self.backend {
                Backend::Mock(mock) => {
                    mock.delete(key, false);
                }
                Backend::Native(rpc) => {
                    rpc.unary::<_, DeleteRangeResponse>(
                        rpc::DELETE,
                        &DeleteRangeRequest {
                            key: key.as_bytes().to_vec(),
                        },
                    )
                    .await?;
                }
            }
            Ok(())
        })
    }

    fn cas<'a>(&'a self, key: &'a str, mut callback: CasFn) -> BoxFuture<'a, Result<(), KvError>> {
        Box::pin(async move {
            let mut last_err = None;
            for _ in 0..self.max_retries {
                let kvs = match self.range(key, false, false).await {
                    Ok(range) => range.kvs,
                    Err(e) => {
                        last_err = Some(e);
                        continue;
                    }
                };
                let (version, decoded) = match kvs.first() {
                    Some(kv) => match self.codec.decode(&kv.value) {
                        Ok(v) => (kv.version, Some(v)),
                        Err(e) => {
                            last_err = Some(e);
                            continue;
                        }
                    },
                    None => (0, None),
                };
                let value = match callback(decoded.as_deref()) {
                    Ok(CasOutcome::NoChange) => return Ok(()),
                    Ok(CasOutcome::Update(v) | CasOutcome::UpdateOnce(v)) => v,
                    Err(e) if !e.retry => return Err(e.err),
                    Err(e) => {
                        last_err = Some(e.err);
                        continue;
                    }
                };
                let encoded = match self.codec.encode(value.as_ref()) {
                    Ok(v) => v,
                    Err(e) => {
                        last_err = Some(e);
                        continue;
                    }
                };
                match self.compare_put(key, version, encoded).await {
                    Ok(true) => return Ok(()),
                    Ok(false) => {}
                    Err(e) => last_err = Some(e),
                }
            }
            Err(last_err.unwrap_or_else(|| KvError::CasFailed {
                key: key.into(),
                reason: "failed to CAS".into(),
            }))
        })
    }

    fn watch_key<'a>(
        &'a self,
        key: &'a str,
        cancel: ServiceContext,
        mut f: Box<dyn FnMut(Value) -> bool + Send>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(self.watch(key, false, cancel, None, move |_, v| f(v)))
    }

    fn watch_prefix<'a>(
        &'a self,
        prefix: &'a str,
        cancel: ServiceContext,
        f: Box<dyn FnMut(&str, Value) -> bool + Send>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(self.watch(prefix, true, cancel, None, f))
    }

    fn watch_prefix_ready<'a>(
        &'a self,
        prefix: &'a str,
        cancel: ServiceContext,
        ready: super::WatchReadyFn,
        f: Box<dyn FnMut(&str, Value) -> bool + Send>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(self.watch(prefix, true, cancel, Some(ready), f))
    }
}
