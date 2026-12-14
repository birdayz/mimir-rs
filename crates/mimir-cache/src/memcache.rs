//! Memcached text protocol client.
//!
//! Ported from github.com/grafana/gomemcache/memcache:
//! - memcache.go
//! - selector.go
//! - options.go
//! - line_reader.go

use std::collections::HashMap;
use std::fmt;
use std::io;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use crc32fast::Hasher;
use mimir_common::tls::ResolvedClientConfig;
use parking_lot::Mutex;
use thiserror::Error;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::TlsConnector;

use crate::cache::{Allocator, CacheContext, CacheError};

/// Go `memcache.ErrCacheMiss` and friends.
#[derive(Debug, Error)]
pub enum MemcacheError {
    #[error("memcache: cache miss")]
    CacheMiss,
    #[error("memcache: compare-and-swap conflict")]
    CASConflict,
    #[error("memcache: item not stored")]
    NotStored,
    #[error("memcache: server error{0}")]
    ServerError(String),
    #[error("memcache: no statistics available")]
    NoStats,
    #[error("malformed: key is too long or contains invalid characters")]
    MalformedKey,
    #[error("memcache: no servers configured or available")]
    NoServers,
    #[error("memcache: connect timeout to {0}")]
    ConnectTimeout(String),
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("{0}")]
    Other(String),
}

impl Clone for MemcacheError {
    fn clone(&self) -> Self {
        match self {
            MemcacheError::CacheMiss => MemcacheError::CacheMiss,
            MemcacheError::CASConflict => MemcacheError::CASConflict,
            MemcacheError::NotStored => MemcacheError::NotStored,
            MemcacheError::ServerError(s) => MemcacheError::ServerError(s.clone()),
            MemcacheError::NoStats => MemcacheError::NoStats,
            MemcacheError::MalformedKey => MemcacheError::MalformedKey,
            MemcacheError::NoServers => MemcacheError::NoServers,
            MemcacheError::ConnectTimeout(s) => MemcacheError::ConnectTimeout(s.clone()),
            MemcacheError::Io(e) => MemcacheError::Io(io::Error::new(e.kind(), e.to_string())),
            MemcacheError::Other(s) => MemcacheError::Other(s.clone()),
        }
    }
}

impl PartialEq for MemcacheError {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (MemcacheError::CacheMiss, MemcacheError::CacheMiss)
            | (MemcacheError::CASConflict, MemcacheError::CASConflict)
            | (MemcacheError::NotStored, MemcacheError::NotStored)
            | (MemcacheError::NoStats, MemcacheError::NoStats)
            | (MemcacheError::MalformedKey, MemcacheError::MalformedKey)
            | (MemcacheError::NoServers, MemcacheError::NoServers) => true,
            (MemcacheError::ServerError(a), MemcacheError::ServerError(b))
            | (MemcacheError::ConnectTimeout(a), MemcacheError::ConnectTimeout(b))
            | (MemcacheError::Other(a), MemcacheError::Other(b)) => a == b,
            (MemcacheError::Io(a), MemcacheError::Io(b)) => {
                a.kind() == b.kind() && a.to_string() == b.to_string()
            }
            _ => false,
        }
    }
}

impl Eq for MemcacheError {}

impl MemcacheError {
    /// Go `errors.Is` over the memcache sentinels.
    pub fn is(&self, target: &MemcacheError) -> bool {
        match self {
            MemcacheError::ServerError(a) => match target {
                MemcacheError::ServerError(b) => a == b,
                _ => false,
            },
            _ => self == target,
        }
    }

    /// Go `resumableError`: protocol-level errors keep the connection in
    /// the pool; everything else closes it.
    pub fn resumable(&self) -> bool {
        matches!(
            self,
            MemcacheError::CacheMiss
                | MemcacheError::CASConflict
                | MemcacheError::NotStored
                | MemcacheError::MalformedKey
                | MemcacheError::ServerError(_)
        )
    }

    pub fn is_timeout(&self) -> bool {
        matches!(self, MemcacheError::Io(e) if e.kind() == io::ErrorKind::TimedOut)
    }
}

/// Go `memcache.ConnectTimeoutError`.
#[derive(Debug, Clone, Error, PartialEq, Eq)]
#[error("memcache: connect timeout to {addr}")]
pub struct ConnectTimeoutError {
    pub addr: String,
}

/// Go `memcache.Item`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Item {
    pub key: String,
    pub value: Vec<u8>,
    pub flags: u32,
    pub expiration: i32,
    pub cas_id: u64,
}

/// Equivalent of Go `net.Addr` used by the selector.
pub trait NetAddr: Send + Sync + fmt::Debug {
    fn network(&self) -> &str;
    fn as_string(&self) -> String;
}

#[derive(Debug, Clone)]
struct StaticAddr {
    network: String,
    addr: String,
}

impl NetAddr for StaticAddr {
    fn network(&self) -> &str {
        &self.network
    }

    fn as_string(&self) -> String {
        self.addr.clone()
    }
}

/// Go `memcache.ServerSelector`.
pub trait ServerSelector: Send + Sync {
    fn pick_server(&self, key: &str) -> Result<Arc<dyn NetAddr>, MemcacheError>;
    fn single_server(&self) -> Option<Arc<dyn NetAddr>> {
        None
    }
    fn each(
        &self,
        f: &mut dyn FnMut(Arc<dyn NetAddr>) -> Result<(), MemcacheError>,
    ) -> Result<(), MemcacheError>;
}

/// Go `memcache.ServerList`: simple CRC32-based selector.
#[derive(Debug, Default)]
pub struct ServerList {
    addrs: Mutex<Vec<Arc<dyn NetAddr>>>,
}

impl ServerList {
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `ServerList.SetServers`: resolves all servers first; on any error
    /// no changes are made.
    pub fn set_servers(&self, servers: &[String]) -> Result<(), MemcacheError> {
        let addrs = resolve_servers(servers)?;
        *self.addrs.lock() = addrs;
        Ok(())
    }

    pub fn addrs(&self) -> Vec<String> {
        self.addrs.lock().iter().map(|a| a.as_string()).collect()
    }
}

impl ServerSelector for ServerList {
    fn pick_server(&self, key: &str) -> Result<Arc<dyn NetAddr>, MemcacheError> {
        let addrs = self.addrs.lock();
        if addrs.is_empty() {
            return Err(MemcacheError::NoServers);
        }
        if addrs.len() == 1 {
            return Ok(Arc::clone(&addrs[0]));
        }

        let mut hasher = Hasher::new();
        hasher.update(key.as_bytes());
        let checksum = hasher.finalize();
        let idx = (checksum as usize) % addrs.len();
        Ok(Arc::clone(&addrs[idx]))
    }

    fn each(
        &self,
        f: &mut dyn FnMut(Arc<dyn NetAddr>) -> Result<(), MemcacheError>,
    ) -> Result<(), MemcacheError> {
        let addrs = self.addrs.lock().clone();
        for addr in addrs {
            f(addr)?;
        }
        Ok(())
    }
}

/// Go `memcache.ResolveServers`. Unix sockets (paths containing `/`) are
/// preserved; TCP hosts are resolved to IP addresses like `net.ResolveTCPAddr`.
pub fn resolve_servers(servers: &[String]) -> Result<Vec<Arc<dyn NetAddr>>, MemcacheError> {
    servers
        .iter()
        .map(|server| resolve_server(server))
        .collect()
}

fn resolve_server(server: &str) -> Result<Arc<dyn NetAddr>, MemcacheError> {
    if server.contains('/') {
        return Ok(Arc::new(StaticAddr {
            network: "unix".to_string(),
            addr: server.to_string(),
        }));
    }

    let (host, port) = split_host_port_for_resolve(server)?;
    let port: u16 = port
        .parse()
        .map_err(|_| MemcacheError::Other(format!("invalid port in {server:?}")))?;

    let addr = if host.is_empty() {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::UNSPECIFIED), port)
    } else if let Ok(ip) = host.parse::<IpAddr>() {
        SocketAddr::new(ip, port)
    } else {
        let addrs: Vec<SocketAddr> = std::net::ToSocketAddrs::to_socket_addrs(&(host, port))
            .map_err(MemcacheError::Io)?
            .collect();
        match addrs.first() {
            Some(addr) => *addr,
            None => {
                return Err(MemcacheError::Other(format!(
                    "no addresses found for {host:?}"
                )))
            }
        }
    };

    Ok(Arc::new(StaticAddr {
        network: "tcp".to_string(),
        addr: addr.to_string(),
    }))
}

fn split_host_port_for_resolve(server: &str) -> Result<(&str, &str), MemcacheError> {
    if let Some(rest) = server.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            let host = &rest[..end];
            let port = rest[end + 1..]
                .strip_prefix(':')
                .ok_or_else(|| MemcacheError::Other(format!("missing port in {server:?}")))?;
            return Ok((host, port));
        }
    }
    match server.rsplit_once(':') {
        Some((host, port)) => Ok((host, port)),
        None => Err(MemcacheError::Other(format!(
            "address {server:?}: missing port in address"
        ))),
    }
}

fn legal_key(key: &str) -> bool {
    if key.len() > 250 {
        return false;
    }
    for &b in key.as_bytes() {
        if b <= b' ' || b == 0x7f {
            return false;
        }
    }
    true
}

/// Go `memcache.Options`.
#[derive(Default)]
pub struct MemcacheOptions {
    /// `None` is the default allocator, matching gomemcache's
    /// `nopAllocator`.
    pub alloc: Option<Arc<dyn Allocator>>,
    pub explicit_allocator: bool,
}

const SUBRANGE_POOL_SHARDS: usize = 8;
const SUBRANGE_POOL_MAX_PER_SHARD: usize = 64;
const SUBRANGE_MIN_BYTES: usize = 14_000;
const SUBRANGE_MAX_BYTES: usize = 32_768;

struct SubrangePool {
    shards: [Mutex<Vec<Vec<u8>>>; SUBRANGE_POOL_SHARDS],
    cursor: AtomicUsize,
}

impl SubrangePool {
    fn new() -> Self {
        Self {
            shards: std::array::from_fn(|_| Mutex::new(Vec::new())),
            cursor: AtomicUsize::new(0),
        }
    }

    fn recycle(&self, buf: Vec<u8>) {
        let cap = buf.capacity();
        if !(SUBRANGE_MIN_BYTES..=SUBRANGE_MAX_BYTES).contains(&cap) {
            return;
        }
        let start = self.cursor.fetch_add(1, Ordering::Relaxed);
        for offset in 0..SUBRANGE_POOL_SHARDS {
            let mut shard = self.shards[(start + offset) % SUBRANGE_POOL_SHARDS].lock();
            if shard.len() < SUBRANGE_POOL_MAX_PER_SHARD {
                shard.push(buf);
                return;
            }
        }
    }

    fn take(&self, size: usize) -> Vec<u8> {
        if (SUBRANGE_MIN_BYTES..=SUBRANGE_MAX_BYTES).contains(&size) {
            let start = self.cursor.load(Ordering::Relaxed);
            for offset in 0..SUBRANGE_POOL_SHARDS {
                let mut shard = self.shards[(start + offset) % SUBRANGE_POOL_SHARDS].lock();
                if let Some(pos) = shard.iter().rposition(|buf| buf.capacity() >= size) {
                    return shard.swap_remove(pos);
                }
            }
        }
        Vec::with_capacity(size)
    }

    #[cfg(test)]
    fn retained(&self) -> usize {
        self.shards.iter().map(|shard| shard.lock().len()).sum()
    }
}

fn subrange_pool() -> &'static SubrangePool {
    static POOL: OnceLock<SubrangePool> = OnceLock::new();
    POOL.get_or_init(SubrangePool::new)
}

/// Returns a 16 KiB-class subrange buffer to the bounded pool so jemalloc does not repeatedly
/// unmap/re-fault 20 KiB extents and `parse_get_response` avoids zero-filling already initialized
/// bytes.
pub fn recycle_subrange_buf(buf: Vec<u8>) {
    subrange_pool().recycle(buf);
}

fn take_subrange_buf(size: usize) -> Vec<u8> {
    subrange_pool().take(size)
}

struct SubrangePooledAllocator;

impl Allocator for SubrangePooledAllocator {
    fn get(&self, size: usize) -> Vec<u8> {
        take_subrange_buf(size)
    }

    fn put(&self, buf: Vec<u8>) {
        recycle_subrange_buf(buf);
    }
}

impl MemcacheOptions {
    /// Go tests construct `&memcache.Options{}` directly (no default
    /// allocator), then apply options before inspecting `Alloc`.
    pub fn empty() -> Self {
        Self {
            alloc: None,
            explicit_allocator: false,
        }
    }

    pub fn allocator(&self) -> Arc<dyn Allocator> {
        match &self.alloc {
            Some(a) => Arc::clone(a),
            None => {
                static DEFAULT_ALLOC: OnceLock<Arc<dyn Allocator>> = OnceLock::new();
                Arc::clone(DEFAULT_ALLOC.get_or_init(|| Arc::new(SubrangePooledAllocator)))
            }
        }
    }
}

/// Go `memcache.Option`.
#[derive(Clone)]
pub struct MemcacheOption(Arc<dyn Fn(&mut MemcacheOptions) + Send + Sync>);

impl MemcacheOption {
    pub fn apply(&self, opts: &mut MemcacheOptions) {
        (self.0)(opts)
    }
}

pub fn with_allocator(alloc: Arc<dyn Allocator>) -> MemcacheOption {
    MemcacheOption(Arc::new(move |opts| {
        opts.alloc = Some(Arc::clone(&alloc));
        opts.explicit_allocator = true;
    }))
}

pub fn new_options(opts: &[MemcacheOption]) -> MemcacheOptions {
    let mut out = MemcacheOptions::default();
    for opt in opts {
        opt.apply(&mut out);
    }
    out
}

pub const DEFAULT_TIMEOUT: Duration = Duration::from_millis(100);
pub const DEFAULT_MAX_IDLE_CONNS: usize = 2;
pub const RELEASE_IDLE_CONNS_CHECK_FREQUENCY: Duration = Duration::from_secs(60);
pub const DEFAULT_RECENTLY_USED_CONNS_THRESHOLD: Duration = Duration::from_secs(120);

struct FreeConnectionShard {
    free: Mutex<HashMap<String, Vec<PooledConn>>>,
}

const MAX_RETAINED_WRITE_BUF: usize = 64 * 1024;
const MAX_RETAINED_LINE_BUF: usize = 4 * 1024;

struct PooledConn {
    stream: BufReader<Stream>,
    write_buf: Vec<u8>,
    line_buf: Vec<u8>,
    idle_since: Instant,
}

/// A connected socket, either plaintext or TLS, implementing
/// `AsyncRead` + `AsyncWrite`.
enum Stream {
    Tcp(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl tokio::io::AsyncRead for Stream {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => std::pin::Pin::new(s).poll_read(cx, buf),
            Stream::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_read(cx, buf),
        }
    }
}

impl tokio::io::AsyncWrite for Stream {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<io::Result<usize>> {
        match self.get_mut() {
            Stream::Tcp(s) => std::pin::Pin::new(s).poll_write(cx, buf),
            Stream::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_write(cx, buf),
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => std::pin::Pin::new(s).poll_flush(cx),
            Stream::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_flush(cx),
        }
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<io::Result<()>> {
        match self.get_mut() {
            Stream::Tcp(s) => std::pin::Pin::new(s).poll_shutdown(cx),
            Stream::Tls(s) => std::pin::Pin::new(s.as_mut()).poll_shutdown(cx),
        }
    }
}

fn next_power_two(n: usize) -> usize {
    if n <= 1 {
        return 1;
    }
    let u = n - 1;
    1usize << (usize::BITS - u.leading_zeros()) as usize
}

fn pick_shard(addr: &str, num_shards: usize) -> usize {
    if num_shards == 1 {
        return 0;
    }
    let sum = xxhash_rust::xxh64::xxh64(addr.as_bytes(), 0);
    (sum & (num_shards as u64 - 1)) as usize
}

fn server_error_from_line(line: &[u8]) -> Option<MemcacheError> {
    const PREFIX: &[u8] = b"SERVER_ERROR ";
    if !line.starts_with(PREFIX) {
        return None;
    }
    let msg = trim_crlf(&line[PREFIX.len()..]);
    Some(MemcacheError::ServerError(format!(
        ": {}",
        String::from_utf8_lossy(msg)
    )))
}

fn trim_crlf(line: &[u8]) -> &[u8] {
    line.strip_suffix(b"\r\n").unwrap_or(line)
}

fn unexpected_response(op: &str, line: &[u8]) -> MemcacheError {
    MemcacheError::Other(format!(
        "memcache: unexpected response line from {op:?}: {:?}",
        String::from_utf8_lossy(line)
    ))
}

/// Go `memcache.Client`. The client is safe for concurrent use.
pub struct Client {
    pub timeout: Duration,
    pub connect_timeout: Duration,
    pub min_idle_conns_headroom_percentage: f64,
    pub max_idle_conns: usize,
    pub recently_used_conns_threshold: Duration,
    pub tls_config: Option<ResolvedClientConfig>,
    pub dial_timeout: Option<DialTimeoutFn>,
    selector: Arc<dyn ServerSelector>,
    shards: Vec<FreeConnectionShard>,
    closed: Arc<AtomicBool>,
    close_once: Mutex<bool>,
}

pub type DialTimeoutFn = Arc<dyn Fn(&str, &str, Duration) -> io::Result<TcpStream> + Send + Sync>;

pub type MemcacheClient = Client;

impl Client {
    pub fn new_from_selector(selector: Arc<dyn ServerSelector>) -> Arc<Self> {
        Self::new_sharded_from_selector(selector, 1)
    }

    /// Go `memcache.NewShardedFromSelector`. Spawns the idle reaper.
    pub fn new_sharded_from_selector(
        selector: Arc<dyn ServerSelector>,
        num_shards: usize,
    ) -> Arc<Self> {
        Self::unstarted(selector, num_shards).start_idle_reaper()
    }

    pub fn unstarted(selector: Arc<dyn ServerSelector>, num_shards: usize) -> Self {
        let num_shards = next_power_two(num_shards);
        let shards = (0..num_shards)
            .map(|_| FreeConnectionShard {
                free: Mutex::new(HashMap::new()),
            })
            .collect();
        Self {
            timeout: Duration::ZERO,
            connect_timeout: Duration::ZERO,
            min_idle_conns_headroom_percentage: -1.0,
            max_idle_conns: 0,
            recently_used_conns_threshold: Duration::ZERO,
            tls_config: None,
            dial_timeout: None,
            selector,
            shards,
            closed: Arc::new(AtomicBool::new(false)),
            close_once: Mutex::new(false),
        }
    }

    pub fn start_idle_reaper(self) -> Arc<Self> {
        let client = Arc::new(self);
        let weak = Arc::downgrade(&client);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(RELEASE_IDLE_CONNS_CHECK_FREQUENCY).await;
                let Some(client) = weak.upgrade() else {
                    return;
                };
                if client.closed.load(Ordering::SeqCst) {
                    return;
                }
                client.release_idle_connections();
            }
        });
        client
    }

    pub fn net_timeout(&self) -> Duration {
        if !self.timeout.is_zero() {
            self.timeout
        } else {
            DEFAULT_TIMEOUT
        }
    }

    async fn run_with_timeout<T, F>(&self, fut: F) -> Result<T, MemcacheError>
    where
        F: std::future::Future<Output = Result<T, MemcacheError>>,
    {
        match timeout(self.net_timeout(), fut).await {
            Ok(res) => res,
            Err(_) => Err(MemcacheError::Io(io::Error::new(
                io::ErrorKind::TimedOut,
                "i/o timeout",
            ))),
        }
    }

    pub fn connect_timeout_or_default(&self) -> Duration {
        if !self.connect_timeout.is_zero() {
            self.connect_timeout
        } else {
            DEFAULT_TIMEOUT
        }
    }

    fn max_idle_conns(&self) -> usize {
        if self.max_idle_conns > 0 {
            self.max_idle_conns
        } else {
            DEFAULT_MAX_IDLE_CONNS
        }
    }

    fn pick_shard(&self, id: &str) -> &FreeConnectionShard {
        &self.shards[pick_shard(id, self.shards.len())]
    }

    fn put_free_conn(&self, addr_str: String, mut conn: PooledConn) {
        conn.write_buf.clear();
        if conn.write_buf.capacity() > MAX_RETAINED_WRITE_BUF {
            conn.write_buf = Vec::new();
        }
        conn.line_buf.clear();
        if conn.line_buf.capacity() > MAX_RETAINED_LINE_BUF {
            conn.line_buf = Vec::new();
        }
        let shard = self.pick_shard(&addr_str);
        let mut free = shard.free.lock();
        let list = free.entry(addr_str).or_default();
        if list.len() >= self.max_idle_conns() {
            return;
        }
        list.push(PooledConn {
            idle_since: Instant::now(),
            ..conn
        });
    }

    fn get_free_conn(&self, addr_str: &str) -> Option<PooledConn> {
        let shard = self.pick_shard(addr_str);
        let mut free = shard.free.lock();
        let list = free.get_mut(addr_str)?;
        list.pop()
    }

    /// Go `releaseIdleConnections`.
    pub fn release_idle_connections(&self) {
        let percentage = self.min_idle_conns_headroom_percentage;
        if percentage < 0.0 {
            return;
        }
        let threshold = if self.recently_used_conns_threshold.is_zero() {
            DEFAULT_RECENTLY_USED_CONNS_THRESHOLD
        } else {
            self.recently_used_conns_threshold
        };

        let mut to_close = Vec::new();
        for shard in &self.shards {
            let mut free = shard.free.lock();
            for list in free.values_mut() {
                let mut num_idle = 0;
                for conn in list.iter() {
                    if conn.idle_since.elapsed() < threshold {
                        break;
                    }
                    num_idle += 1;
                }
                let num_recently_used = list.len() - num_idle;
                let num_idle_to_keep = ((num_recently_used as f64 * percentage / 100.0)
                    .ceil()
                    .max(0.0)) as usize;
                let num_idle_to_close = num_idle.saturating_sub(num_idle_to_keep);
                if num_idle_to_close == 0 {
                    continue;
                }
                for conn in list.drain(..num_idle_to_close) {
                    to_close.push(conn);
                }
            }
        }
        drop(to_close);
    }

    /// Go `Client.Close`: idempotent.
    pub fn close(&self) {
        let mut once = self.close_once.lock();
        if *once {
            return;
        }
        *once = true;
        self.closed.store(true, Ordering::SeqCst);
        for shard in &self.shards {
            shard.free.lock().clear();
        }
    }

    async fn dial(&self, addr: &Arc<dyn NetAddr>) -> Result<BufReader<Stream>, MemcacheError> {
        let timeout_duration = self.connect_timeout_or_default();
        let network = addr.network().to_string();
        let address = addr.as_string();
        let dial_result = if let Some(dial) = &self.dial_timeout {
            dial(&network, &address, timeout_duration)
        } else {
            match timeout(timeout_duration, TcpStream::connect(&address)).await {
                Ok(result) => result,
                Err(_) => return Err(MemcacheError::ConnectTimeout(address)),
            }
        };
        let stream = match dial_result {
            Ok(stream) => stream,
            Err(err) => {
                if err.kind() == io::ErrorKind::TimedOut {
                    return Err(MemcacheError::ConnectTimeout(address));
                }
                return Err(MemcacheError::Io(err));
            }
        };
        let _ = stream.set_nodelay(true);

        let stream = if let Some(tls) = &self.tls_config {
            let server_name = match &tls.server_name {
                Some(name) => name.clone(),
                None => {
                    let host = address.rsplit_once(':').map(|(h, _)| h).unwrap_or(&address);
                    let host = host.trim_start_matches('[').trim_end_matches(']');
                    mimir_common::tls::parse_server_name(host)
                        .map_err(|e| MemcacheError::Other(format!("TLS configuration: {e}")))?
                }
            };
            let connector = TlsConnector::from(Arc::clone(&tls.config));
            let tls_stream = timeout(timeout_duration, connector.connect(server_name, stream))
                .await
                .map_err(|_| MemcacheError::ConnectTimeout(address.clone()))?
                .map_err(|e| MemcacheError::Other(e.to_string()))?;
            Stream::Tls(Box::new(tls_stream))
        } else {
            Stream::Tcp(stream)
        };
        Ok(BufReader::with_capacity(64 * 1024, stream))
    }

    async fn get_conn(&self, addr: &Arc<dyn NetAddr>) -> Result<ConnGuard<'_>, MemcacheError> {
        let addr_str = addr.as_string();
        if let Some(conn) = self.get_free_conn(&addr_str) {
            return Ok(ConnGuard {
                client: self,
                conn: Some(conn),
                addr_str,
                release: false,
            });
        }
        let stream = self.dial(addr).await?;
        Ok(ConnGuard {
            client: self,
            conn: Some(PooledConn {
                stream,
                write_buf: Vec::new(),
                line_buf: Vec::new(),
                idle_since: Instant::now(),
            }),
            addr_str,
            release: false,
        })
    }

    async fn get_from_addr<S: AsRef<str>>(
        &self,
        ctx: &CacheContext,
        addr: &Arc<dyn NetAddr>,
        keys: &[S],
        opts: &MemcacheOptions,
        cb: &mut (dyn FnMut(Item) + Send),
    ) -> Result<(), MemcacheError> {
        let mut guard = self.get_conn(addr).await?;
        let result = async {
            let conn = guard.conn.as_mut().ok_or_else(|| {
                MemcacheError::Other("memcache: connection already released".to_string())
            })?;
            let cap = 7 + keys.iter().map(|k| k.as_ref().len() + 1).sum::<usize>();
            conn.write_buf.clear();
            conn.write_buf.reserve(cap);
            conn.write_buf.extend_from_slice(b"gets");
            for key in keys {
                conn.write_buf.push(b' ');
                conn.write_buf.extend_from_slice(key.as_ref().as_bytes());
            }
            conn.write_buf.extend_from_slice(b"\r\n");
            let stream = &mut conn.stream;
            let cmd = conn.write_buf.as_slice();
            self.run_with_timeout(async {
                stream.write_all(cmd).await?;
                stream.flush().await?;
                Ok(())
            })
            .await?;
            self.parse_get_response(ctx, &mut conn.stream, &mut conn.line_buf, opts, cb)
                .await
        }
        .await;
        guard.release = result.as_ref().err().is_none_or(MemcacheError::resumable);
        result
    }

    async fn parse_get_response(
        &self,
        ctx: &CacheContext,
        stream: &mut BufReader<Stream>,
        line: &mut Vec<u8>,
        opts: &MemcacheOptions,
        cb: &mut (dyn FnMut(Item) + Send),
    ) -> Result<(), MemcacheError> {
        let allocator = opts.allocator();
        loop {
            if let Some(ctx_err) = ctx.err() {
                let discard = match timeout(
                    5 * self.net_timeout(),
                    self.try_discard_lines(stream, line),
                )
                .await
                {
                    Ok(res) => res,
                    Err(_) => Err(MemcacheError::Io(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "i/o timeout",
                    ))),
                };
                return match discard {
                    Ok(()) => Ok(()),
                    Err(e) => Err(MemcacheError::Other(format!(
                        "memcache GetMulti: {ctx_err} {e}"
                    ))),
                };
            }

            let mut item = Item::default();
            let size = if let Some(nl_pos) = stream.buffer().iter().position(|&b| b == b'\n') {
                let line_len = nl_pos + 1;
                let line_slice = &stream.buffer()[..line_len];
                if line_slice == b"END\r\n" {
                    stream.consume(line_len);
                    return Ok(());
                }
                let parsed = match scan_get_response_line(line_slice, &mut item) {
                    Ok(size) => Ok(size),
                    Err(err) => {
                        if let Some(server_err) = server_error_from_line(line_slice) {
                            Err(server_err)
                        } else {
                            Err(err)
                        }
                    }
                };
                stream.consume(line_len);
                parsed?
            } else {
                line.clear();
                let read = self
                    .run_with_timeout(async {
                        stream
                            .read_until(b'\n', line)
                            .await
                            .map_err(MemcacheError::Io)
                    })
                    .await?;
                if read == 0 {
                    return Err(MemcacheError::Other(
                        "memcache: corrupt get result: failed to read line: EOF".to_string(),
                    ));
                }
                if line.as_slice() == b"END\r\n" {
                    return Ok(());
                }
                match scan_get_response_line(line, &mut item) {
                    Ok(size) => size,
                    Err(err) => {
                        if let Some(server_err) = server_error_from_line(line) {
                            return Err(server_err);
                        }
                        return Err(err);
                    }
                }
            };

            let read_size = size + 2;
            if stream.buffer().len() >= read_size {
                let buffered = stream.buffer();
                if &buffered[size..read_size] != b"\r\n" {
                    return Err(MemcacheError::Other(
                        "memcache: corrupt get result: line is not followed by CRLF".to_string(),
                    ));
                }
                let mut buf = allocator.get(read_size);
                buf.clear();
                buf.extend_from_slice(&buffered[..size]);
                stream.consume(read_size);
                item.value = buf;
                cb(item);
                continue;
            }

            let mut buf = allocator.get(read_size);
            let buffered_len = stream.buffer().len();
            buf.clear();
            if buffered_len > 0 {
                buf.extend_from_slice(stream.buffer());
                stream.consume(buffered_len);
            }
            buf.resize(read_size, 0);
            let read_res = self
                .run_with_timeout(async {
                    stream
                        .read_exact(&mut buf[buffered_len..read_size])
                        .await
                        .map(|_| ())
                        .map_err(MemcacheError::Io)
                })
                .await;
            if let Err(err) = read_res {
                allocator.put(buf);
                if err.is_timeout() {
                    return Err(err);
                }
                return Err(MemcacheError::Other(format!(
                    "memcache: corrupt get result: failed to read line: {err}"
                )));
            }
            if !buf.ends_with(b"\r\n") {
                allocator.put(buf);
                return Err(MemcacheError::Other(
                    "memcache: corrupt get result: line is not followed by CRLF".to_string(),
                ));
            }
            buf.truncate(size);
            item.value = buf;
            cb(item);
        }
    }

    async fn try_discard_lines(
        &self,
        stream: &mut BufReader<Stream>,
        line: &mut Vec<u8>,
    ) -> Result<(), MemcacheError> {
        loop {
            if let Some(nl_pos) = stream.buffer().iter().position(|&b| b == b'\n') {
                let line_len = nl_pos + 1;
                let is_end = &stream.buffer()[..line_len] == b"END\r\n";
                stream.consume(line_len);
                if is_end {
                    return Ok(());
                }
                continue;
            }
            line.clear();
            let read = stream.read_until(b'\n', line).await?;
            if read == 0 {
                return Err(MemcacheError::Other(
                    "memcache GetMulti: discarding cancelled response: failed to read line: EOF"
                        .to_string(),
                ));
            }
            if line.as_slice() == b"END\r\n" {
                return Ok(());
            }
        }
    }

    /// Go `Client.Get`.
    pub async fn get(&self, key: &str, opts: &[MemcacheOption]) -> Result<Item, MemcacheError> {
        if !legal_key(key) {
            return Err(MemcacheError::MalformedKey);
        }
        let options = new_options(opts);
        let mut item: Option<Item> = None;
        let addr = self.selector.pick_server(key)?;
        self.get_from_addr(
            &CacheContext::background(),
            &addr,
            &[key],
            &options,
            &mut |it| {
                item = Some(it);
            },
        )
        .await?;
        match item {
            Some(item) => Ok(item),
            None => Err(MemcacheError::CacheMiss),
        }
    }

    /// Go `Client.GetMulti`.
    pub async fn get_multi(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Arc<Item>>, MemcacheError> {
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }

        let options = new_options(opts);
        if let Some(addr) = self.selector.single_server() {
            if !keys.iter().all(|key| legal_key(key)) {
                return Err(MemcacheError::MalformedKey);
            }
            if keys.is_empty() {
                return Ok(HashMap::new());
            }
            let mut results = HashMap::with_capacity(keys.len());
            self.get_from_addr(ctx, &addr, keys, &options, &mut |item| {
                results.insert(item.key.clone(), Arc::new(item));
            })
            .await?;
            if let Some(err) = ctx.err() {
                return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
            }
            return Ok(results);
        }
        let mut key_map: HashMap<String, (Arc<dyn NetAddr>, Vec<&str>)> = HashMap::new();
        for key in keys {
            if !legal_key(key) {
                return Err(MemcacheError::MalformedKey);
            }
            let addr = self.selector.pick_server(key)?;
            let entry = key_map
                .entry(addr.as_string())
                .or_insert_with(|| (Arc::clone(&addr), Vec::new()));
            entry.1.push(key.as_str());
        }
        if key_map.len() == 1 {
            let (_, (addr, server_keys)) = key_map.into_iter().next().unwrap();
            let mut results = HashMap::with_capacity(server_keys.len());
            self.get_from_addr(ctx, &addr, &server_keys, &options, &mut |item| {
                results.insert(item.key.clone(), Arc::new(item));
            })
            .await?;
            if let Some(err) = ctx.err() {
                return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
            }
            return Ok(results);
        }

        let results = Arc::new(Mutex::new(HashMap::with_capacity(keys.len())));
        let mut futures = Vec::with_capacity(key_map.len());
        for (_, (addr, server_keys)) in key_map {
            let options = MemcacheOptions {
                alloc: options.alloc.clone(),
                explicit_allocator: options.explicit_allocator,
            };
            let results = Arc::clone(&results);
            let ctx = ctx.clone();
            futures.push(async move {
                let mut local = Vec::with_capacity(server_keys.len());
                let result = self
                    .get_from_addr(&ctx, &addr, &server_keys, &options, &mut |item| {
                        local.push(item)
                    })
                    .await;
                if result.is_ok() {
                    let mut results = results.lock();
                    for item in local {
                        results.insert(item.key.clone(), Arc::new(item));
                    }
                }
                result
            });
        }

        let mut last_err = None;
        for result in futures::future::join_all(futures).await {
            if let Err(err) = result {
                last_err = Some(err);
            }
        }
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }

        let out = Arc::try_unwrap(results)
            .map_err(|_| MemcacheError::Other("memcache: result contention".to_string()))?
            .into_inner();
        if let Some(err) = last_err {
            return Err(err);
        }
        Ok(out)
    }

    /// Like `get_multi` but returns owned values without `Arc<Item>` wrapping.
    pub async fn get_multi_values(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<HashMap<String, Vec<u8>>, MemcacheError> {
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }

        let options = new_options(opts);
        if let Some(addr) = self.selector.single_server() {
            if !keys.iter().all(|key| legal_key(key)) {
                return Err(MemcacheError::MalformedKey);
            }
            if keys.is_empty() {
                return Ok(HashMap::new());
            }
            let mut results = HashMap::with_capacity(keys.len());
            self.get_from_addr(ctx, &addr, keys, &options, &mut |item| {
                results.insert(item.key, item.value);
            })
            .await?;
            if let Some(err) = ctx.err() {
                return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
            }
            return Ok(results);
        }
        let mut key_map: HashMap<String, (Arc<dyn NetAddr>, Vec<&str>)> = HashMap::new();
        for key in keys {
            if !legal_key(key) {
                return Err(MemcacheError::MalformedKey);
            }
            let addr = self.selector.pick_server(key)?;
            let entry = key_map
                .entry(addr.as_string())
                .or_insert_with(|| (Arc::clone(&addr), Vec::new()));
            entry.1.push(key.as_str());
        }
        if key_map.len() == 1 {
            let (_, (addr, server_keys)) = key_map.into_iter().next().unwrap();
            let mut results = HashMap::with_capacity(server_keys.len());
            self.get_from_addr(ctx, &addr, &server_keys, &options, &mut |item| {
                results.insert(item.key, item.value);
            })
            .await?;
            if let Some(err) = ctx.err() {
                return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
            }
            return Ok(results);
        }

        let results: Arc<Mutex<HashMap<String, Vec<u8>>>> =
            Arc::new(Mutex::new(HashMap::with_capacity(keys.len())));
        let mut futures = Vec::with_capacity(key_map.len());
        for (_, (addr, server_keys)) in key_map {
            let options = MemcacheOptions {
                alloc: options.alloc.clone(),
                explicit_allocator: options.explicit_allocator,
            };
            let results = Arc::clone(&results);
            let ctx = ctx.clone();
            futures.push(async move {
                let mut local = Vec::with_capacity(server_keys.len());
                let result = self
                    .get_from_addr(&ctx, &addr, &server_keys, &options, &mut |item| {
                        local.push(item)
                    })
                    .await;
                if result.is_ok() {
                    let mut results = results.lock();
                    for item in local {
                        results.insert(item.key, item.value);
                    }
                }
                result
            });
        }

        let mut last_err = None;
        for result in futures::future::join_all(futures).await {
            if let Err(err) = result {
                last_err = Some(err);
            }
        }
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }

        let out = Arc::try_unwrap(results)
            .map_err(|_| MemcacheError::Other("memcache: result contention".to_string()))?
            .into_inner();
        if let Some(err) = last_err {
            return Err(err);
        }
        Ok(out)
    }

    /// Go `Client.FlushAll`.
    pub async fn flush_all(&self) -> Result<(), MemcacheError> {
        let mut addrs = Vec::new();
        self.selector.each(&mut |addr| {
            addrs.push(addr);
            Ok(())
        })?;
        for addr in addrs {
            let mut guard = self.get_conn(&addr).await?;
            let result = self
                .run_with_timeout(async {
                    let stream = &mut guard
                        .conn
                        .as_mut()
                        .ok_or_else(|| {
                            MemcacheError::Other("memcache: connection already released".to_string())
                        })?
                        .stream;
                    stream.write_all(b"flush_all\r\n").await?;
                    stream.flush().await?;
                    let mut line = Vec::new();
                    stream.read_until(b'\n', &mut line).await?;
                    if line == b"OK\r\n" {
                        Ok(())
                    } else {
                        Err(unexpected_response("flush_all", &line))
                    }
                })
                .await;
            guard.release = result.as_ref().err().is_none_or(MemcacheError::resumable);
            result?;
        }
        Ok(())
    }

    /// Go `Client.Touch`.
    pub async fn touch(&self, key: &str, seconds: i32) -> Result<(), MemcacheError> {
        if !legal_key(key) {
            return Err(MemcacheError::MalformedKey);
        }
        let addr = self.selector.pick_server(key)?;
        self.touch_from_addr(&addr, std::slice::from_ref(&key.to_string()), seconds)
            .await
    }

    async fn touch_from_addr(
        &self,
        addr: &Arc<dyn NetAddr>,
        keys: &[String],
        expiration: i32,
    ) -> Result<(), MemcacheError> {
        let mut guard = self.get_conn(addr).await?;
        let result = self
            .run_with_timeout(async {
                let stream = &mut guard
                    .conn
                    .as_mut()
                    .ok_or_else(|| {
                        MemcacheError::Other("memcache: connection already released".to_string())
                    })?
                    .stream;
                for key in keys {
                    let command = format!("touch {key} {expiration}\r\n");
                    stream.write_all(command.as_bytes()).await?;
                    stream.flush().await?;
                    let mut line = Vec::new();
                    stream.read_until(b'\n', &mut line).await?;
                    if line == b"TOUCHED\r\n" {
                        continue;
                    }
                    if line == b"NOT_FOUND\r\n" {
                        return Err(MemcacheError::CacheMiss);
                    }
                    if let Some(server_err) = server_error_from_line(&line) {
                        return Err(server_err);
                    }
                    return Err(unexpected_response("touch", &line));
                }
                Ok(())
            })
            .await;
        guard.release = result.as_ref().err().is_none_or(MemcacheError::resumable);
        result
    }

    /// Go `Client.Set`.
    pub async fn set(&self, item: &Item) -> Result<(), MemcacheError> {
        self.on_item(item, "set").await
    }

    /// Go `Client.Add`.
    pub async fn add(&self, item: &Item) -> Result<(), MemcacheError> {
        self.on_item(item, "add").await
    }

    /// Go `Client.Replace`.
    pub async fn replace(&self, item: &Item) -> Result<(), MemcacheError> {
        self.on_item(item, "replace").await
    }

    /// Go `Client.CompareAndSwap`.
    pub async fn compare_and_swap(&self, item: &Item) -> Result<(), MemcacheError> {
        self.on_item(item, "cas").await
    }

    async fn on_item(&self, item: &Item, verb: &str) -> Result<(), MemcacheError> {
        if !legal_key(&item.key) {
            return Err(MemcacheError::MalformedKey);
        }
        let addr = self.selector.pick_server(&item.key)?;
        let mut guard = self.get_conn(&addr).await?;
        let result = self
            .run_with_timeout(async {
                let conn = guard.conn.as_mut().ok_or_else(|| {
                    MemcacheError::Other("memcache: connection already released".to_string())
                })?;
                self.populate_one(conn, verb, item).await
            })
            .await;
        guard.release = result.as_ref().err().is_none_or(MemcacheError::resumable);
        result
    }

    async fn populate_one(
        &self,
        conn: &mut PooledConn,
        verb: &str,
        item: &Item,
    ) -> Result<(), MemcacheError> {
        use std::io::Write as _;
        conn.write_buf.clear();
        if verb == "cas" {
            let _ = write!(
                conn.write_buf,
                "cas {} {} {} {} {}\r\n",
                item.key,
                item.flags,
                item.expiration,
                item.value.len(),
                item.cas_id
            );
        } else {
            let _ = write!(
                conn.write_buf,
                "{verb} {} {} {} {}\r\n",
                item.key,
                item.flags,
                item.expiration,
                item.value.len()
            );
        }
        let stream = &mut conn.stream;
        if item.value.len() <= MAX_RETAINED_WRITE_BUF {
            conn.write_buf.reserve(item.value.len() + 2);
            conn.write_buf.extend_from_slice(&item.value);
            conn.write_buf.extend_from_slice(b"\r\n");
            stream.write_all(&conn.write_buf).await?;
        } else {
            stream.write_all(&conn.write_buf).await?;
            stream.write_all(&item.value).await?;
            stream.write_all(b"\r\n").await?;
        }
        stream.flush().await?;
        let line = &mut conn.line_buf;
        line.clear();
        stream.read_until(b'\n', line).await?;
        if line.as_slice() == b"STORED\r\n" {
            return Ok(());
        }
        if line.as_slice() == b"NOT_STORED\r\n" {
            return Err(MemcacheError::NotStored);
        }
        if line.as_slice() == b"EXISTS\r\n" {
            return Err(MemcacheError::CASConflict);
        }
        if line.as_slice() == b"NOT_FOUND\r\n" {
            return Err(MemcacheError::CacheMiss);
        }
        if let Some(server_err) = server_error_from_line(line) {
            return Err(server_err);
        }
        Err(unexpected_response(verb, line))
    }

    /// Go `Client.Delete`.
    pub async fn delete(&self, key: &str) -> Result<(), MemcacheError> {
        self.command_for_key(key, format!("delete {key}\r\n"), b"DELETED\r\n")
            .await
    }

    /// Go `Client.DeleteAll`.
    pub async fn delete_all(&self) -> Result<(), MemcacheError> {
        self.command_for_key("", "flush_all\r\n".to_string(), b"DELETED\r\n")
            .await
    }

    async fn command_for_key(
        &self,
        key: &str,
        command: String,
        expect: &[u8],
    ) -> Result<(), MemcacheError> {
        if !key.is_empty() && !legal_key(key) {
            return Err(MemcacheError::MalformedKey);
        }
        let addr = self.selector.pick_server(key)?;
        let mut guard = self.get_conn(&addr).await?;
        let result = self
            .run_with_timeout(async {
                let stream = &mut guard
                    .conn
                    .as_mut()
                    .ok_or_else(|| {
                        MemcacheError::Other("memcache: connection already released".to_string())
                    })?
                    .stream;
                write_expect(stream, expect, command).await
            })
            .await;
        guard.release = result.as_ref().err().is_none_or(MemcacheError::resumable);
        result
    }

    /// Go `Client.Ping`.
    pub async fn ping(&self) -> Result<(), MemcacheError> {
        let mut addrs = Vec::new();
        self.selector.each(&mut |addr| {
            addrs.push(addr);
            Ok(())
        })?;
        for addr in addrs {
            let mut guard = self.get_conn(&addr).await?;
            let result = self
                .run_with_timeout(async {
                    let stream = &mut guard
                        .conn
                        .as_mut()
                        .ok_or_else(|| {
                            MemcacheError::Other("memcache: connection already released".to_string())
                        })?
                        .stream;
                    stream.write_all(b"version\r\n").await?;
                    stream.flush().await?;
                    let mut line = Vec::new();
                    stream.read_until(b'\n', &mut line).await?;
                    if line.starts_with(b"VERSION") {
                        Ok(())
                    } else {
                        Err(unexpected_response("ping", &line))
                    }
                })
                .await;
            guard.release = result.as_ref().err().is_none_or(MemcacheError::resumable);
            result?;
        }
        Ok(())
    }

    /// Go `Client.Increment`.
    pub async fn increment(&self, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        self.incr_decr("incr", key, delta).await
    }

    /// Go `Client.Decrement`.
    pub async fn decrement(&self, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        self.incr_decr("decr", key, delta).await
    }

    async fn incr_decr(&self, verb: &str, key: &str, delta: u64) -> Result<u64, MemcacheError> {
        if !legal_key(key) {
            return Err(MemcacheError::MalformedKey);
        }
        let addr = self.selector.pick_server(key)?;
        let mut guard = self.get_conn(&addr).await?;
        let result = self
            .run_with_timeout(async {
                let stream = &mut guard
                    .conn
                    .as_mut()
                    .ok_or_else(|| {
                        MemcacheError::Other("memcache: connection already released".to_string())
                    })?
                    .stream;
                let command = format!("{verb} {key} {delta}\r\n");
                stream.write_all(command.as_bytes()).await?;
                stream.flush().await?;
                let mut line = Vec::new();
                stream.read_until(b'\n', &mut line).await?;
                if line == b"NOT_FOUND\r\n" {
                    return Err(MemcacheError::CacheMiss);
                }
                if line.starts_with(b"CLIENT_ERROR ") {
                    let msg = trim_crlf(&line[b"CLIENT_ERROR ".len()..]);
                    return Err(MemcacheError::Other(format!(
                        "memcache: client error: {}",
                        String::from_utf8_lossy(msg)
                    )));
                }
                if let Some(server_err) = server_error_from_line(&line) {
                    return Err(server_err);
                }
                let body = trim_crlf(&line);
                std::str::from_utf8(body)
                    .map_err(|e| MemcacheError::Other(e.to_string()))?
                    .parse::<u64>()
                    .map_err(|e| MemcacheError::Other(e.to_string()))
            })
            .await;
        guard.release = result.as_ref().err().is_none_or(MemcacheError::resumable);
        result
    }
}

async fn write_expect(
    stream: &mut BufReader<Stream>,
    expect: &[u8],
    command: String,
) -> Result<(), MemcacheError> {
    stream.write_all(command.as_bytes()).await?;
    stream.flush().await?;
    let mut line = Vec::new();
    stream.read_until(b'\n', &mut line).await?;
    if line == b"OK\r\n" || line == expect {
        return Ok(());
    }
    if line == b"NOT_STORED\r\n" {
        return Err(MemcacheError::NotStored);
    }
    if line == b"EXISTS\r\n" {
        return Err(MemcacheError::CASConflict);
    }
    if line == b"NOT_FOUND\r\n" {
        return Err(MemcacheError::CacheMiss);
    }
    if let Some(server_err) = server_error_from_line(&line) {
        return Err(server_err);
    }
    Err(MemcacheError::Other(format!(
        "memcache: unexpected response line: {:?}",
        String::from_utf8_lossy(&line)
    )))
}

struct ConnGuard<'a> {
    client: &'a Client,
    conn: Option<PooledConn>,
    addr_str: String,
    release: bool,
}

impl Drop for ConnGuard<'_> {
    fn drop(&mut self) {
        if let Some(conn) = self.conn.take() {
            if self.release {
                self.client
                    .put_free_conn(std::mem::take(&mut self.addr_str), conn);
            }
        }
    }
}

/// Go `scanGetResponseLine`.
fn scan_get_response_line(line: &[u8], item: &mut Item) -> Result<usize, MemcacheError> {
    let errf = || {
        MemcacheError::Other(format!(
            "memcache: unexpected line in get response: {:?}",
            String::from_utf8_lossy(line)
        ))
    };
    if !line.starts_with(b"VALUE ") || !line.ends_with(b"\r\n") {
        return Err(errf());
    }
    let s = std::str::from_utf8(&line[6..line.len() - 2]).map_err(|_| errf())?;
    let (key, rest, found) = cut(s, ' ');
    if !found {
        return Err(errf());
    }
    item.key = key.to_string();
    let (flags, rest, found) = cut(rest, ' ');
    if !found {
        return Err(errf());
    }
    item.flags = flags.parse::<u32>().map_err(|_| errf())?;
    let (size, rest, found) = cut(rest, ' ');
    let size = size.parse::<usize>().map_err(|_| errf())?;
    if !found {
        return Ok(size);
    }
    item.cas_id = rest.parse::<u64>().map_err(|_| errf())?;
    Ok(size)
}

fn cut(s: &str, sep: char) -> (&str, &str, bool) {
    match s.find(sep) {
        Some(i) => (&s[..i], &s[i + sep.len_utf8()..], true),
        None => (s, "", false),
    }
}

/// Convenience conversion used by `MemcachedClient`.
pub fn memcache_error_to_cache(err: MemcacheError) -> CacheError {
    CacheError::Memcache(err)
}

#[cfg(test)]
mod subrange_pool_tests {
    use super::*;

    #[test]
    fn alternating_take_and_recycle_reuses_buffers_from_an_empty_pool() {
        let pool = SubrangePool::new();
        let mut hits = 0;
        for _ in 0..64 {
            let buf = pool.take(16_384);
            if buf.capacity() >= 16_384 && !buf.is_empty() {
                hits += 1;
            }
            let mut buf = buf;
            buf.resize(16_384, 0xCD);
            pool.recycle(buf);
        }
        assert_eq!(hits, 63);
        assert_eq!(pool.retained(), 1);
    }

    #[test]
    fn retention_is_bounded_by_the_per_shard_cap() {
        let pool = SubrangePool::new();
        let total = SUBRANGE_POOL_SHARDS * SUBRANGE_POOL_MAX_PER_SHARD;
        for _ in 0..total * 2 {
            pool.recycle(vec![0u8; 16_384]);
        }
        assert_eq!(pool.retained(), total);
        for shard in &pool.shards {
            assert!(shard.lock().len() <= SUBRANGE_POOL_MAX_PER_SHARD);
        }
    }

    #[test]
    fn out_of_class_buffers_are_not_retained() {
        let pool = SubrangePool::new();
        pool.recycle(Vec::with_capacity(SUBRANGE_MIN_BYTES - 1));
        pool.recycle(Vec::with_capacity(SUBRANGE_MAX_BYTES * 2));
        assert_eq!(pool.retained(), 0);
    }
}

#[cfg(test)]
mod perf_w2_memcache_tests {
    use super::*;
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[tokio::test]
    async fn bench_get_multi_values_loopback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let num_keys = 128usize;
        let keys: Vec<String> = (0..num_keys).map(|i| format!("idx:block01:series:{i:05}")).collect();
        let mut resp_bytes = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            let val_len = if i % 8 == 0 { 16_384 } else { 192 };
            resp_bytes.extend_from_slice(format!("VALUE {k} 0 {val_len} {i}\r\n").as_bytes());
            resp_bytes.extend(std::iter::repeat_n((i & 0xff) as u8, val_len));
            resp_bytes.extend_from_slice(b"\r\n");
        }
        resp_bytes.extend_from_slice(b"END\r\n");
        let resp_bytes = Arc::new(resp_bytes);

        let srv_resp = Arc::clone(&resp_bytes);
        let server_task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let _ = socket.set_nodelay(true);
                let resp = Arc::clone(&srv_resp);
                tokio::spawn(async move {
                    let mut reader = tokio::io::BufReader::new(socket);
                    let mut line = Vec::new();
                    loop {
                        line.clear();
                        match reader.read_until(b'\n', &mut line).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {
                                if reader.get_mut().write_all(&resp).await.is_err() {
                                    break;
                                }
                            }
                        }
                    }
                });
            }
        });

        let list = Arc::new(ServerList::new());
        list.set_servers(&[addr.to_string()]).unwrap();
        let mut client = Client::unstarted(list, 1);
        client.timeout = Duration::from_secs(2);
        client.max_idle_conns = 4;
        let client = Arc::new(client);

        let rounds: usize = std::env::var("PERF_W2_BENCH_ROUNDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(2);
        let ctx = CacheContext::background();

        // Warm connection
        let warm = client.get_multi_values(&ctx, &keys, &[]).await.unwrap();
        assert_eq!(warm.len(), num_keys);

        let t0 = Instant::now();
        let mut total_bytes = 0usize;
        for _ in 0..rounds {
            let got = client.get_multi_values(&ctx, &keys, &[]).await.unwrap();
            assert_eq!(got.len(), num_keys);
            for (k, v) in got {
                total_bytes += k.len() + v.len();
                recycle_subrange_buf(v);
            }
        }
        let elapsed = t0.elapsed();
        assert!(total_bytes > 0);
        eprintln!(
            "[BENCH memcache_get_multi] {:.2}ms ({:.2} us/call, {:.1} MB/s) rounds={rounds}",
            elapsed.as_secs_f64() * 1000.0,
            elapsed.as_secs_f64() * 1_000_000.0 / rounds as f64,
            (total_bytes as f64 / (1024.0 * 1024.0)) / elapsed.as_secs_f64().max(1e-9),
        );
        client.close();
        server_task.abort();
    }
}

