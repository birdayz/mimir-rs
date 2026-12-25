//! Native RPCs used by dskit/kv/etcd (client/v3/{kv,auth,watch,retry_interceptor}.go).
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::{stream, StreamExt};
use mimir_common::backoff::{Backoff, BackoffConfig};
use mimir_config::ingester::EtcdConfig;
use prost::Message;
use tokio::sync::RwLock;
use tonic::codegen::http::uri::PathAndQuery;
use tonic::{
    client::Grpc, codec::ProstCodec, metadata::AsciiMetadataValue, transport::Channel, Code,
    Request, Status, Streaming,
};

use super::{transport::Peer, wire::*, KvError};

pub(super) const RANGE: &str = "/etcdserverpb.KV/Range";
pub(super) const DELETE: &str = "/etcdserverpb.KV/DeleteRange";
pub(super) const TXN: &str = "/etcdserverpb.KV/Txn";
const AUTH: &str = "/etcdserverpb.Auth/Authenticate";
const WATCH: &str = "/etcdserverpb.Watch/Watch";

type Token = Option<AsciiMetadataValue>;

fn request<T>(body: T, token: &Token) -> Request<T> {
    let mut req = Request::new(body);
    if let Some(value) = token {
        req.metadata_mut().insert("token", value.clone());
    }
    req
}

/// client/v3 `defaultMaxCallRecvMsgSize` (`math.MaxInt32`): an unpaged prefix Range, such as
/// the snapshot recovered after a watch compaction, must never be capped below what etcd sends.
const UNARY_MAX_RECV: usize = i32::MAX as usize;
const WATCH_MAX_RECV: usize = 64 * 1024 * 1024;
/// client/v3 `defaultUnaryMaxRetries`: attempts of a repeatable unary RPC that was dispatched.
const UNARY_MAX_DISPATCHED: u32 = 100;

fn grpc(channel: Channel, max_recv: usize) -> Grpc<Channel> {
    Grpc::new(channel)
        .max_encoding_message_size(2 * 1024 * 1024)
        .max_decoding_message_size(max_recv)
}

/// True when tonic failed locally at the transport/TLS/HTTP2 layer before receiving a gRPC
/// status from etcd (for example a TLS 1.3 post-handshake `certificate_required` alert).
fn is_transport_error(s: &Status) -> bool {
    std::error::Error::source(s).is_some()
        && matches!(
            s.code(),
            Code::Unknown | Code::Cancelled | Code::Unavailable
        )
}

pub(super) fn stale_token(s: &Status) -> bool {
    s.code() == Code::Unauthenticated
        || (s.code() == Code::InvalidArgument
            && matches!(
                s.message(),
                "etcdserver: revision of auth store is old" | "etcdserver: user name is empty"
            ))
}

pub(super) struct Rpc {
    pub peers: Vec<Peer>,
    pub current: AtomicUsize,
    dial: Duration,
    username: String,
    password: String,
    token: RwLock<Token>,
    pub max_dispatched: u32,
    pub reconnect_backoff: BackoffConfig,
}

impl Rpc {
    pub fn new(cfg: &EtcdConfig) -> Result<Self, KvError> {
        Ok(Self {
            peers: Peer::from_config(cfg)?,
            current: AtomicUsize::new(0),
            dial: cfg.dial_timeout.as_std().unwrap_or_default(),
            username: cfg.username.clone(),
            password: cfg.password.clone(),
            token: RwLock::new(None),
            max_dispatched: UNARY_MAX_DISPATCHED,
            reconnect_backoff: BackoffConfig {
                min_backoff: Duration::from_secs(1),
                max_backoff: Duration::from_secs(120),
                max_retries: 0,
            },
        })
    }

    pub fn has_credentials(&self) -> bool {
        !self.username.is_empty() && !self.password.is_empty()
    }

    fn request_timeout(&self) -> Duration {
        if self.dial.is_zero() {
            Duration::from_secs(30)
        } else {
            self.dial.saturating_mul(2)
        }
    }

    pub async fn token(&self) -> Token {
        self.token.read().await.clone()
    }

    pub async fn authenticate(&self, previous: &Token) -> Result<(), Box<Status>> {
        self.authenticate_budgeted(previous, &mut 0).await
    }

    /// `dispatched` counts the requests already handed to the transport by the caller's RPC,
    /// so one call never sends more than `max_dispatched`, refreshes included.
    async fn authenticate_budgeted(
        &self,
        previous: &Token,
        dispatched: &mut u32,
    ) -> Result<(), Box<Status>> {
        let mut token = self.token.write().await;
        if !self.has_credentials() || token.as_ref() != previous.as_ref() {
            return Ok(());
        }
        let req = AuthenticateRequest {
            name: self.username.clone(),
            password: self.password.clone(),
        };
        let result = if self.dial.is_zero() {
            self.dispatch::<_, AuthenticateResponse>(AUTH, &req, &None, dispatched)
                .await
        } else {
            self.authenticate_with_failover(&req, dispatched).await
        };
        *token = match result {
            Ok(resp) if !resp.token.is_empty() => {
                let mut value: AsciiMetadataValue = resp
                    .token
                    .parse()
                    .map_err(|_| Status::unauthenticated("invalid etcd token metadata"))?;
                value.set_sensitive(true);
                Some(value)
            }
            Ok(_) => return Err(Status::unauthenticated("empty etcd auth token").into()),
            Err(e)
                if e.code() == Code::FailedPrecondition
                    && e.message() == "etcdserver: authentication is not enabled" =>
            {
                None
            }
            Err(e) => return Err(e),
        };
        Ok(())
    }

    /// client/v3 `getToken` runs under a DialTimeout context, but the balancer dials every
    /// endpoint and picks a ready one. Give each peer its own dial budget, so a peer that stalls
    /// for the whole timeout cannot starve the healthy peers behind it.
    async fn authenticate_with_failover(
        &self,
        req: &AuthenticateRequest,
        dispatched: &mut u32,
    ) -> Result<AuthenticateResponse, Box<Status>> {
        let deadline_exceeded = || {
            Box::new(Status::deadline_exceeded(
                "etcd authenticate: context deadline exceeded",
            ))
        };
        let deadline = tokio::time::Instant::now()
            + self
                .dial
                .saturating_mul(u32::try_from(self.peers.len()).unwrap_or(u32::MAX));
        loop {
            let first = self.current.load(Ordering::Relaxed);
            let mut response_error = None;
            for offset in 0..self.peers.len() {
                let now = tokio::time::Instant::now();
                if now >= deadline {
                    return Err(response_error.map_or_else(deadline_exceeded, Box::new));
                }
                let idx = (first + offset) % self.peers.len();
                let peer = &self.peers[idx];
                let peer_deadline = (now + self.dial).min(deadline);
                let (generation, chan, _) =
                    match tokio::time::timeout_at(peer_deadline, peer.channel()).await {
                        Ok(Ok(ch)) => ch,
                        Ok(Err(e)) => {
                            tracing::warn!(path = AUTH, err = %e, "etcd connection failed");
                            continue;
                        }
                        Err(_) => {
                            tracing::warn!(path = AUTH, "etcd connection timed out");
                            continue;
                        }
                    };
                let mut client = grpc(chan, UNARY_MAX_RECV);
                match tokio::time::timeout_at(peer_deadline, client.ready()).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        peer.invalidate_channel(generation);
                        tracing::warn!(path = AUTH, err = %e, "etcd connection not ready");
                        continue;
                    }
                    Err(_) => {
                        peer.invalidate_channel(generation);
                        tracing::warn!(path = AUTH, "etcd connection not ready in time");
                        continue;
                    }
                }
                *dispatched += 1;
                let exhausted = *dispatched >= self.max_dispatched;
                let call = client.unary(
                    request(req.clone(), &None),
                    PathAndQuery::from_static(AUTH),
                    ProstCodec::default(),
                );
                match tokio::time::timeout_at(peer_deadline, call).await {
                    Ok(Ok(resp)) => {
                        self.current.store(idx, Ordering::Relaxed);
                        return Ok(resp.into_inner());
                    }
                    Ok(Err(e)) if is_transport_error(&e) => {
                        peer.invalidate_channel(generation);
                        if exhausted {
                            return Err(e.into());
                        }
                        tracing::warn!(path = AUTH, err = %e, "etcd transport error");
                    }
                    Ok(Err(e)) if e.code() == Code::Unavailable => {
                        if exhausted {
                            return Err(e.into());
                        }
                        response_error = Some(e);
                    }
                    Ok(Err(e)) => return Err(e.into()),
                    Err(_) => {
                        if exhausted {
                            return Err(deadline_exceeded());
                        }
                        response_error = Some(*deadline_exceeded());
                    }
                }
            }
            if let Some(e) = response_error {
                return Err(e.into());
            }
            // Every peer either failed before dispatch (wait for one, as WaitForReady does) or
            // lost a dispatched Authenticate without a status. Authenticate is repeatable; the
            // dial deadline and the dispatch budget bound these retries.
            let retry = tokio::time::Instant::now() + Duration::from_millis(25);
            if retry >= deadline {
                tokio::time::sleep_until(deadline).await;
                return Err(deadline_exceeded());
            }
            tokio::time::sleep_until(retry).await;
        }
    }

    pub async fn unary<Q, A>(&self, path: &'static str, body: &Q) -> Result<A, KvError>
    where
        Q: Message + Default + Clone + 'static,
        A: Message + Default + 'static,
    {
        let token = self.token().await;
        let mut dispatched = 0;
        let result = match self.dispatch(path, body, &token, &mut dispatched).await {
            Err(s)
                if self.has_credentials()
                    && stale_token(&s)
                    && dispatched < self.max_dispatched =>
            {
                self.authenticate_budgeted(&token, &mut dispatched)
                    .await
                    .map_err(|e| KvError::Other(e.to_string()))?;
                if dispatched < self.max_dispatched {
                    self.dispatch(path, body, &self.token().await, &mut dispatched)
                        .await
                } else {
                    Err(s)
                }
            }
            res => res,
        };
        result.map_err(|e| KvError::Other(format!("etcd {path}: {e}")))
    }

    #[cfg(test)]
    pub(super) async fn raw_unary<Q, A>(
        &self,
        path: &'static str,
        body: &Q,
        token: &Token,
    ) -> Result<A, Box<Status>>
    where
        Q: Message + Default + Clone + 'static,
        A: Message + Default + 'static,
    {
        self.dispatch(path, body, token, &mut 0).await
    }

    /// Callers guarantee `*dispatched < max_dispatched`; every request handed to the transport
    /// is charged before its outcome is known.
    ///
    /// A repeatable RPC has no deadline of its own, like in clientv3: it waits for a ready
    /// connection and then for the answer, as long as keepalive finds the connection alive. Callers
    /// stop it by dropping the future.
    async fn dispatch<Q, A>(
        &self,
        path: &'static str,
        body: &Q,
        token: &Token,
        dispatched: &mut u32,
    ) -> Result<A, Box<Status>>
    where
        Q: Message + Default + Clone + 'static,
        A: Message + Default + 'static,
    {
        let mut backoff = Backoff::new(self.reconnect_backoff);
        let repeatable = path == RANGE || path == AUTH;
        loop {
            let first = self.current.load(Ordering::Relaxed);
            let mut response_error = None;
            for offset in 0..self.peers.len() {
                let idx = (first + offset) % self.peers.len();
                let peer = &self.peers[idx];
                let timeout = self.request_timeout();
                if repeatable {
                    peer.drop_closed_channel();
                }
                let (generation, chan, mut link) =
                    match tokio::time::timeout(timeout, peer.channel()).await {
                        Ok(Ok(ch)) => ch,
                        Ok(Err(e)) => {
                            tracing::warn!(path, err = %e, "etcd connection failed");
                            continue;
                        }
                        Err(_) => continue,
                    };
                let deadline = tokio::time::Instant::now() + timeout;
                let mut client = grpc(chan, UNARY_MAX_RECV);
                match tokio::time::timeout_at(deadline, client.ready()).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        peer.invalidate_channel(generation);
                        tracing::warn!(path, err = %e, "etcd connection not ready");
                        continue;
                    }
                    Err(_) => {
                        peer.invalidate_channel(generation);
                        continue;
                    }
                }
                if repeatable
                    && !matches!(
                        tokio::time::timeout_at(deadline, link.ready()).await,
                        Ok(true)
                    )
                {
                    peer.invalidate_channel(generation);
                    tracing::warn!(path, "etcd did not accept the connection");
                    continue;
                }
                *dispatched += 1;
                let exhausted = *dispatched >= self.max_dispatched;
                let call = client.unary(
                    request(body.clone(), token),
                    PathAndQuery::from_static(path),
                    ProstCodec::default(),
                );
                let outcome = if repeatable {
                    tokio::select! {
                        biased;
                        result = call => Some(result),
                        () = link.lost() => None,
                    }
                } else {
                    tokio::time::timeout_at(deadline, call).await.ok()
                };
                match outcome {
                    Some(Ok(resp)) => {
                        self.current.store(idx, Ordering::Relaxed);
                        return Ok(resp.into_inner());
                    }
                    Some(Err(e)) if is_transport_error(&e) => {
                        peer.invalidate_channel(generation);
                        // etcd may have applied a mutation whose response was lost: never replay
                        // it. Repeatable RPCs retry like client/v3's retry interceptor, bounded.
                        if !repeatable || exhausted {
                            return Err(e.into());
                        }
                        tracing::warn!(path, err = %e, "etcd transport error");
                    }
                    Some(Err(e)) if repeatable && e.code() == Code::Unavailable => {
                        if exhausted {
                            return Err(e.into());
                        }
                        response_error = Some(e);
                    }
                    Some(Err(e)) => return Err(e.into()),
                    None if repeatable => {
                        peer.invalidate_channel(generation);
                        let e = Status::unavailable("etcd connection closed without an answer");
                        if exhausted {
                            return Err(e.into());
                        }
                        tracing::warn!(path, err = %e, "etcd transport error");
                    }
                    None => {
                        return Err(Status::deadline_exceeded("etcd request timed out").into());
                    }
                }
            }
            if let Some(e) = response_error {
                return Err(e.into());
            }
            // Every peer failed before dispatch, which waits like WaitForReady for any RPC, or
            // lost a dispatched repeatable RPC without a status, which retries (bounded above).
            backoff.wait().await;
        }
    }

    pub async fn open_watch(
        &self,
        idx: usize,
        create: WatchCreateRequest,
        token: &Token,
    ) -> Result<(u64, Streaming<WatchResponse>), Box<Status>> {
        let peer = &self.peers[idx];
        let timed_out = || Box::new(Status::deadline_exceeded("etcd watch open timed out"));
        let deadline = tokio::time::Instant::now() + self.request_timeout();
        let (generation, chan, _) = tokio::time::timeout_at(deadline, peer.channel())
            .await
            .map_err(|_| timed_out())?
            .map_err(|e| Status::unavailable(e.to_string()))?;
        let mut client = grpc(chan, WATCH_MAX_RECV);
        match tokio::time::timeout_at(deadline, client.ready()).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => {
                peer.invalidate_channel(generation);
                return Err(Status::unavailable(format!("etcd connection not ready: {e}")).into());
            }
            Err(_) => {
                peer.invalidate_channel(generation);
                return Err(timed_out());
            }
        }
        // Keep the send half open for the lifetime of the bidirectional RPC.
        let outgoing = stream::iter([WatchRequest {
            create_request: Some(create),
        }])
        .chain(stream::pending());
        let open = client.streaming(
            request(outgoing, token),
            PathAndQuery::from_static(WATCH),
            ProstCodec::default(),
        );
        match tokio::time::timeout_at(deadline, open).await {
            Ok(Ok(resp)) => Ok((generation, resp.into_inner())),
            Ok(Err(e)) => {
                if is_transport_error(&e) {
                    peer.invalidate_channel(generation);
                }
                Err(e.into())
            }
            Err(_) => Err(timed_out()),
        }
    }
}
