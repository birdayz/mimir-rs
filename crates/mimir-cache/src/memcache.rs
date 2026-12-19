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

/// One record of a raw `gets` response. `key_*` and `value_*` index the
/// owning `RawMultiValues` arenas.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RawMultiValue {
    pub key_off: u32,
    pub key_len: u32,
    pub value_off: u32,
    pub value_len: u32,
}

/// Flat per-batch raw `gets` response: one key arena, one value arena and one
/// entry table, so no key `String`, value `Vec` or UTF-8 conversion is needed
/// per item.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RawMultiValues {
    pub keys: Vec<u8>,
    pub values: Vec<u8>,
    pub entries: Vec<RawMultiValue>,
}

impl RawMultiValues {
    #[inline]
    pub fn key(&self, entry: &RawMultiValue) -> &[u8] {
        &self.keys[entry.key_off as usize..entry.key_off as usize + entry.key_len as usize]
    }

    #[inline]
    pub fn value(&self, entry: &RawMultiValue) -> &[u8] {
        &self.values[entry.value_off as usize..entry.value_off as usize + entry.value_len as usize]
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn push(&mut self, key: &[u8], value: &[u8]) {
        let (Ok(key_off), Ok(value_off)) = (
            u32::try_from(self.keys.len()),
            u32::try_from(self.values.len()),
        ) else {
            return;
        };
        let (Ok(key_len), Ok(value_len)) = (u32::try_from(key.len()), u32::try_from(value.len()))
        else {
            return;
        };
        if self
            .keys
            .len()
            .checked_add(key.len())
            .is_none_or(|end| end > u32::MAX as usize)
            || self
                .values
                .len()
                .checked_add(value.len())
                .is_none_or(|end| end > u32::MAX as usize)
        {
            return;
        }
        self.keys.extend_from_slice(key);
        self.values.extend_from_slice(value);
        self.entries.push(RawMultiValue {
            key_off,
            key_len,
            value_off,
            value_len,
        });
    }

    /// Appends `other`, rebasing its entry offsets into this arena. Entries that
    /// cannot be represented in the `u32` arena offsets are left out.
    pub fn extend(&mut self, other: RawMultiValues) {
        let (Ok(key_base), Ok(value_base)) = (
            u32::try_from(self.keys.len()),
            u32::try_from(self.values.len()),
        ) else {
            return;
        };
        if self
            .keys
            .len()
            .checked_add(other.keys.len())
            .is_none_or(|end| end > u32::MAX as usize)
            || self
                .values
                .len()
                .checked_add(other.values.len())
                .is_none_or(|end| end > u32::MAX as usize)
        {
            return;
        }
        self.keys.extend_from_slice(&other.keys);
        self.values.extend_from_slice(&other.values);
        let keys_len = self.keys.len();
        let values_len = self.values.len();
        self.entries
            .extend(other.entries.into_iter().filter_map(|entry| {
                let key_off = entry.key_off.checked_add(key_base)?;
                let value_off = entry.value_off.checked_add(value_base)?;
                let key_end = key_off.checked_add(entry.key_len)? as usize;
                let value_end = value_off.checked_add(entry.value_len)? as usize;
                if key_end > keys_len || value_end > values_len {
                    return None;
                }
                Some(RawMultiValue {
                    key_off,
                    value_off,
                    ..entry
                })
            }));
    }

    /// Collapses duplicate response keys, keeping the last record as Go's
    /// `hits[key] = item` does. Stable ordering is not observable to callers;
    /// only the retained value matters.
    pub fn dedup_last_wins(&mut self) {
        if self.entries.len() < 2 {
            return;
        }
        let keys = &self.keys;
        self.entries.sort_by(|a, b| {
            let a_key = &keys[a.key_off as usize..a.key_off as usize + a.key_len as usize];
            let b_key = &keys[b.key_off as usize..b.key_off as usize + b.key_len as usize];
            a_key.cmp(b_key)
        });
        let mut write = 0usize;
        let mut start = 0usize;
        while start < self.entries.len() {
            let mut end = start + 1;
            while end < self.entries.len() {
                let left = &self.entries[end];
                let left =
                    &keys[left.key_off as usize..left.key_off as usize + left.key_len as usize];
                let right = &self.entries[start];
                let right =
                    &keys[right.key_off as usize..right.key_off as usize + right.key_len as usize];
                if left != right {
                    break;
                }
                end += 1;
            }
            self.entries[write] = self.entries[end - 1];
            write += 1;
            start = end;
        }
        self.entries.truncate(write);
    }

    /// Sum of retained values (one per distinct key), matching dskit's
    /// `operation_data_size_bytes{getmulti}`.
    pub fn value_bytes(&self) -> usize {
        self.entries
            .iter()
            .map(|entry| entry.value_len as usize)
            .sum()
    }
}

/// Per-request-id `gets` hits for keys `prefix + decimal(id)`, in arrival order.
/// Invariant: every id was requested, ids are pairwise distinct.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IdValueArena {
    pub data: Vec<u8>,
    pub entries: Vec<(u64, u32, u32)>,
}

/// Result of a prefixed-id `gets`. `Raw` is exactly what `get_multi_raw` would have returned
/// for the same response stream; it is produced whenever the response deviates from
/// "each requested key at most once, in request order".
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PrefixedIdValues {
    Ordered(IdValueArena),
    Raw(RawMultiValues),
}

impl Default for PrefixedIdValues {
    fn default() -> Self {
        Self::Ordered(IdValueArena::default())
    }
}

impl IdValueArena {
    pub fn push(&mut self, id: u64, value: &[u8]) -> bool {
        let (Ok(off), Ok(len)) = (u32::try_from(self.data.len()), u32::try_from(value.len()))
        else {
            return false;
        };
        let Some(end) = self.data.len().checked_add(len as usize) else {
            return false;
        };
        if u32::try_from(end).is_err() {
            return false;
        }
        self.data.extend_from_slice(value);
        self.entries.push((id, off, len));
        true
    }

    pub fn value_bytes(&self) -> usize {
        self.entries.iter().map(|&(_, _, len)| len as usize).sum()
    }

    pub fn to_raw(&self, prefix: &[u8]) -> RawMultiValues {
        let mut raw = RawMultiValues::default();
        let mut key = Vec::with_capacity(prefix.len() + 20);
        for &(id, off, len) in &self.entries {
            key.clear();
            key.extend_from_slice(prefix);
            push_decimal_u64(&mut key, id);
            raw.push(&key, &self.data[off as usize..off as usize + len as usize]);
        }
        raw
    }

    fn append(&mut self, other: IdValueArena) -> Result<(), IdValueArena> {
        let Some(total) = self.data.len().checked_add(other.data.len()) else {
            return Err(other);
        };
        if u32::try_from(total).is_err() {
            return Err(other);
        }
        let base = u32::try_from(self.data.len()).expect("arena length fits u32");
        let mut rebased = Vec::with_capacity(other.entries.len());
        for &(id, off, len) in &other.entries {
            let Some(off) = off.checked_add(base) else {
                return Err(other);
            };
            let Some(end) = off.checked_add(len) else {
                return Err(other);
            };
            if end as usize > total {
                return Err(other);
            }
            rebased.push((id, off, len));
        }
        self.data.extend_from_slice(&other.data);
        self.entries.extend(rebased);
        Ok(())
    }
}

impl PrefixedIdValues {
    pub fn len(&self) -> usize {
        match self {
            Self::Ordered(values) => values.entries.len(),
            Self::Raw(values) => values.len(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn value_bytes(&self) -> usize {
        match self {
            Self::Ordered(values) => values.value_bytes(),
            Self::Raw(values) => values.value_bytes(),
        }
    }

    pub fn dedup_last_wins(&mut self) {
        if let Self::Raw(values) = self {
            values.dedup_last_wins();
        }
    }

    pub fn into_raw(self, prefix: &[u8]) -> RawMultiValues {
        match self {
            Self::Raw(values) => values,
            Self::Ordered(values) => values.to_raw(prefix),
        }
    }

    pub fn extend(&mut self, other: PrefixedIdValues, prefix: &[u8]) {
        match (std::mem::take(self), other) {
            (Self::Ordered(mut values), Self::Ordered(other)) => match values.append(other) {
                Ok(()) => *self = Self::Ordered(values),
                Err(other) => {
                    let mut raw = values.to_raw(prefix);
                    raw.extend(other.to_raw(prefix));
                    *self = Self::Raw(raw);
                }
            },
            (values, other) => {
                let mut raw = values.into_raw(prefix);
                raw.extend(other.into_raw(prefix));
                *self = Self::Raw(raw);
            }
        }
    }
}

/// Go `strconv.AppendUint(id, 10)` bytes.
#[inline]
pub fn push_decimal_u64(out: &mut Vec<u8>, id: u64) {
    let mut buf = [0u8; 20];
    if id == 0 {
        out.push(b'0');
        return;
    }
    let mut value = id;
    let mut pos = buf.len();
    while value > 0 {
        pos -= 1;
        buf[pos] = b'0' + (value % 10) as u8;
        value /= 10;
    }
    out.extend_from_slice(&buf[pos..]);
}

/// Builds exactly the key arena of the old SeriesForRef loop.
pub fn prefixed_id_keys(prefix: &[u8], ids: &[u64]) -> (Vec<u8>, Vec<(u32, u32)>) {
    let mut key_bytes = Vec::with_capacity(prefix.len() * ids.len() + ids.len() * 10);
    let mut key_spans = Vec::with_capacity(ids.len());
    for &id in ids {
        let start = u32::try_from(key_bytes.len()).unwrap_or(u32::MAX);
        key_bytes.extend_from_slice(prefix);
        let digits_start = key_bytes.len();
        push_decimal_u64(&mut key_bytes, id);
        let len = key_bytes.len() - digits_start;
        let key_len = u32::try_from(prefix.len() + len).unwrap_or(u32::MAX);
        key_spans.push((start, key_len));
    }
    (key_bytes, key_spans)
}

#[inline]
fn strictly_increasing(ids: &[u64]) -> bool {
    ids.windows(2).all(|pair| pair[0] < pair[1])
}

#[inline]
pub(crate) fn strictly_increasing_pub(ids: &[u64]) -> bool {
    strictly_increasing(ids)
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

    fn single_server(&self) -> Option<Arc<dyn NetAddr>> {
        let addrs = self.addrs.lock();
        if addrs.len() == 1 {
            Some(Arc::clone(&addrs[0]))
        } else {
            None
        }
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

type ServerKeyGroups<'a> = Vec<(Arc<dyn NetAddr>, Vec<&'a str>)>;
pub(crate) type ServerKeySpanGroups = Vec<(Arc<dyn NetAddr>, Vec<(u32, u32)>)>;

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
/// Matches Go's default bufio.NewReader 4 KiB buffer limit enforced by ReadSlice('\n').
const MAX_RESPONSE_LINE_BYTES: usize = 4 * 1024;
/// Maximum value length pre-allocated in one shot; larger values grow incrementally as bytes arrive.
const VALUE_READ_CHUNK_BYTES: usize = 64 * 1024;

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

/// Byte form of `legal_key`, used by the allocation-free key write path.
#[inline]
fn legal_key_bytes(key: &[u8]) -> bool {
    if key.is_empty() || key.len() > 250 {
        return false;
    }
    key.iter().all(|&b| b > b' ' && b != 0x7f)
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

struct PrefixedSink<'a> {
    prefix: &'a [u8],
    ids: &'a [u64],
    cursor: usize,
    fast: IdValueArena,
    slow: Option<RawMultiValues>,
}

impl PrefixedSink<'_> {
    fn record(&mut self, id: Option<u64>, key: &[u8], value: &[u8]) {
        if self.slow.is_none() {
            if let Some(id) = id {
                let mut cursor = self.cursor;
                while cursor < self.ids.len() && self.ids[cursor] < id {
                    cursor += 1;
                }
                if cursor < self.ids.len() && self.ids[cursor] == id && self.fast.push(id, value) {
                    self.cursor = cursor + 1;
                    return;
                }
            }
            self.slow = Some(self.fast.to_raw(self.prefix));
            self.fast = IdValueArena::default();
        }
        if let Some(slow) = self.slow.as_mut() {
            slow.push(key, value);
        }
    }

    fn finish(self) -> PrefixedIdValues {
        match self.slow {
            Some(raw) => PrefixedIdValues::Raw(raw),
            None => PrefixedIdValues::Ordered(self.fast),
        }
    }
}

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

    async fn get_from_addr<S: AsRef<str>, F: FnMut(Item) + Send>(
        &self,
        ctx: &CacheContext,
        addr: &Arc<dyn NetAddr>,
        keys: &[S],
        opts: &MemcacheOptions,
        cb: F,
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

    async fn parse_get_response<F: FnMut(Item) + Send>(
        &self,
        ctx: &CacheContext,
        stream: &mut BufReader<Stream>,
        line: &mut Vec<u8>,
        opts: &MemcacheOptions,
        mut cb: F,
    ) -> Result<(), MemcacheError> {
        let allocator = opts.allocator();
        loop {
            if let Some(ctx_err) = ctx.err() {
                let discard =
                    match timeout(5 * self.net_timeout(), self.try_discard_lines(stream, line))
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
            let size = if let Some(line_len) = check_buffered_line(stream.buffer())? {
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
                let read = self
                    .run_with_timeout(read_bounded_line_into(stream, line))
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

            let read_size = size.checked_add(2).ok_or_else(|| {
                MemcacheError::Other(
                    "memcache: corrupt get result: value size overflow".to_string(),
                )
            })?;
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

            let mut buf = if read_size <= VALUE_READ_CHUNK_BYTES {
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
                buf
            } else {
                // Bound untrusted allocations incrementally: only grow buf as bytes
                // are actually delivered by the peer.
                let initial_cap = stream.buffer().len().min(VALUE_READ_CHUNK_BYTES);
                let mut buf = allocator.get(initial_cap);
                buf.clear();
                let read_res = self
                    .run_with_timeout(async {
                        while buf.len() < read_size {
                            let avail = stream.fill_buf().await.map_err(MemcacheError::Io)?;
                            if avail.is_empty() {
                                return Err(MemcacheError::Io(io::Error::new(
                                    io::ErrorKind::UnexpectedEof,
                                    "unexpected EOF",
                                )));
                            }
                            let want = (read_size - buf.len()).min(avail.len());
                            if buf.try_reserve(want).is_err() {
                                return Err(MemcacheError::Other(
                                    "memcache: corrupt get result: allocation failed".to_string(),
                                ));
                            }
                            buf.extend_from_slice(&avail[..want]);
                            stream.consume(want);
                        }
                        Ok(())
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
                buf
            };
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

    /// Borrowed-byte `gets` response parser. On the buffered fast path the
    /// callback receives key and value slices straight out of the BufReader;
    /// on the straddle path the value is assembled in one reusable scratch
    /// buffer and the key is borrowed from the line buffer. No `String`,
    /// `Vec`, or UTF-8 validation is done per item.
    async fn parse_get_response_raw<F: FnMut(&[u8], &[u8]) + Send>(
        &self,
        ctx: &CacheContext,
        stream: &mut BufReader<Stream>,
        line: &mut Vec<u8>,
        mut cb: F,
    ) -> Result<(), MemcacheError> {
        let mut value_scratch: Vec<u8> = Vec::new();
        let mut key_scratch: Vec<u8> = Vec::new();
        // One allocation per batch, not per item: values and keys are copied
        // into the caller's arenas only inside the callback.
        loop {
            if let Some(ctx_err) = ctx.err() {
                let discard =
                    match timeout(5 * self.net_timeout(), self.try_discard_lines(stream, line))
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

            if let Some(line_len) = check_buffered_line(stream.buffer())? {
                let buffered = stream.buffer();
                if &buffered[..line_len] == b"END\r\n" {
                    stream.consume(line_len);
                    return Ok(());
                }
                let line_slice = &buffered[..line_len];
                let (key, _, size, _) = match scan_get_response_header_raw(line_slice) {
                    Ok(fields) => fields,
                    Err(err) => {
                        let server_err = server_error_from_line(line_slice);
                        stream.consume(line_len);
                        if let Some(server_err) = server_err {
                            return Err(server_err);
                        }
                        return Err(err);
                    }
                };
                let key_range = 6..6 + key.len();
                let read_size = size.checked_add(2).ok_or_else(|| {
                    MemcacheError::Other(
                        "memcache: corrupt get result: value size overflow".to_string(),
                    )
                })?;
                if buffered.len() >= line_len + read_size {
                    let value_end = line_len + size;
                    if &buffered[value_end..value_end + 2] != b"\r\n" {
                        stream.consume(line_len + read_size);
                        return Err(MemcacheError::Other(
                            "memcache: corrupt get result: line is not followed by CRLF"
                                .to_string(),
                        ));
                    }
                    cb(&buffered[key_range], &buffered[line_len..value_end]);
                    stream.consume(line_len + read_size);
                    continue;
                }

                key_scratch.clear();
                key_scratch.extend_from_slice(&buffered[key_range]);
                stream.consume(line_len);
                self.read_raw_value(stream, size, &mut value_scratch)
                    .await?;
                cb(&key_scratch, &value_scratch);
                continue;
            }

            let read = self
                .run_with_timeout(read_bounded_line_into(stream, line))
                .await?;
            if read == 0 {
                return Err(MemcacheError::Other(
                    "memcache: corrupt get result: failed to read line: EOF".to_string(),
                ));
            }
            if line.as_slice() == b"END\r\n" {
                return Ok(());
            }
            let (key, _, size, _) = match scan_get_response_header_raw(line) {
                Ok(fields) => fields,
                Err(err) => {
                    if let Some(server_err) = server_error_from_line(line) {
                        return Err(server_err);
                    }
                    return Err(err);
                }
            };
            let key_len = key.len();
            self.read_raw_value(stream, size, &mut value_scratch)
                .await?;
            cb(&line[6..6 + key_len], &value_scratch[..size]);
        }
    }

    /// `gets` response parser for `prefix + decimal(id)` keys. Conforming responses are
    /// filled directly into a per-id arena; the first deviation switches to the raw
    /// record stream used by `parse_get_response_raw`.
    async fn parse_get_response_prefixed(
        &self,
        ctx: &CacheContext,
        stream: &mut BufReader<Stream>,
        line: &mut Vec<u8>,
        prefix: &[u8],
        ids: &[u64],
    ) -> Result<PrefixedIdValues, MemcacheError> {
        let mut sink = PrefixedSink {
            prefix,
            ids,
            cursor: 0,
            fast: IdValueArena {
                data: Vec::new(),
                entries: Vec::with_capacity(ids.len()),
            },
            slow: None,
        };
        let mut value_scratch: Vec<u8> = Vec::new();
        let mut key_scratch: Vec<u8> = Vec::new();
        loop {
            if let Some(ctx_err) = ctx.err() {
                let discard =
                    match timeout(5 * self.net_timeout(), self.try_discard_lines(stream, line))
                        .await
                    {
                        Ok(res) => res,
                        Err(_) => Err(MemcacheError::Io(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "i/o timeout",
                        ))),
                    };
                return match discard {
                    Ok(()) => Ok(sink.finish()),
                    Err(e) => Err(MemcacheError::Other(format!(
                        "memcache GetMulti: {ctx_err} {e}"
                    ))),
                };
            }

            if let Some(line_len) = check_buffered_line(stream.buffer())? {
                let buffered = stream.buffer();
                if &buffered[..line_len] == b"END\r\n" {
                    stream.consume(line_len);
                    return Ok(sink.finish());
                }
                let line_slice = &buffered[..line_len];
                let fast = if sink.slow.is_none() {
                    scan_expected_prefixed_id(line_slice, prefix)
                } else {
                    None
                };
                let (id, key_len, size) = match fast {
                    Some((id, key_len, size)) => (Some(id), key_len, size),
                    None => match scan_get_response_header_raw(line_slice) {
                        Ok((key, _, size, _)) => (None, key.len(), size),
                        Err(err) => {
                            let server_err = server_error_from_line(line_slice);
                            stream.consume(line_len);
                            if let Some(server_err) = server_err {
                                return Err(server_err);
                            }
                            return Err(err);
                        }
                    },
                };
                let key_range = 6..6 + key_len;
                let read_size = size.checked_add(2).ok_or_else(|| {
                    MemcacheError::Other(
                        "memcache: corrupt get result: value size overflow".to_string(),
                    )
                })?;
                if buffered.len() >= line_len + read_size {
                    let value_end = line_len + size;
                    if &buffered[value_end..value_end + 2] != b"\r\n" {
                        stream.consume(line_len + read_size);
                        return Err(MemcacheError::Other(
                            "memcache: corrupt get result: line is not followed by CRLF"
                                .to_string(),
                        ));
                    }
                    sink.record(id, &buffered[key_range], &buffered[line_len..value_end]);
                    stream.consume(line_len + read_size);
                    continue;
                }

                key_scratch.clear();
                key_scratch.extend_from_slice(&buffered[key_range]);
                stream.consume(line_len);
                self.read_raw_value(stream, size, &mut value_scratch)
                    .await?;
                sink.record(id, &key_scratch, &value_scratch);
                continue;
            }

            let read = self
                .run_with_timeout(read_bounded_line_into(stream, line))
                .await?;
            if read == 0 {
                return Err(MemcacheError::Other(
                    "memcache: corrupt get result: failed to read line: EOF".to_string(),
                ));
            }
            if line.as_slice() == b"END\r\n" {
                return Ok(sink.finish());
            }
            let fast = if sink.slow.is_none() {
                scan_expected_prefixed_id(line, prefix)
            } else {
                None
            };
            let (id, key_len, size) = match fast {
                Some((id, key_len, size)) => (Some(id), key_len, size),
                None => match scan_get_response_header_raw(line) {
                    Ok((key, _, size, _)) => (None, key.len(), size),
                    Err(err) => {
                        if let Some(server_err) = server_error_from_line(line) {
                            return Err(server_err);
                        }
                        return Err(err);
                    }
                },
            };
            self.read_raw_value(stream, size, &mut value_scratch)
                .await?;
            sink.record(id, &line[6..6 + key_len], &value_scratch[..size]);
        }
    }

    /// Reads exactly `size` value bytes plus the trailing CRLF into the
    /// reusable scratch buffer, returning the bytes without the CRLF.
    async fn read_raw_value(
        &self,
        stream: &mut BufReader<Stream>,
        size: usize,
        scratch: &mut Vec<u8>,
    ) -> Result<(), MemcacheError> {
        let read_size = size.checked_add(2).ok_or_else(|| {
            MemcacheError::Other("memcache: corrupt get result: value size overflow".to_string())
        })?;
        scratch.clear();
        if read_size <= VALUE_READ_CHUNK_BYTES {
            let buffered_len = stream.buffer().len().min(read_size);
            if scratch.try_reserve(read_size).is_err() {
                return Err(MemcacheError::Other(
                    "memcache: corrupt get result: allocation failed".to_string(),
                ));
            }
            scratch.extend_from_slice(&stream.buffer()[..buffered_len]);
            stream.consume(buffered_len);
            scratch.resize(read_size, 0);
            let read_res = self
                .run_with_timeout(async {
                    stream
                        .read_exact(&mut scratch[buffered_len..read_size])
                        .await
                        .map(|_| ())
                        .map_err(MemcacheError::Io)
                })
                .await;
            if let Err(err) = read_res {
                if err.is_timeout() {
                    return Err(err);
                }
                return Err(MemcacheError::Other(format!(
                    "memcache: corrupt get result: failed to read line: {err}"
                )));
            }
        } else {
            let initial_cap = stream.buffer().len().min(VALUE_READ_CHUNK_BYTES);
            if scratch.try_reserve(initial_cap).is_err() {
                return Err(MemcacheError::Other(
                    "memcache: corrupt get result: allocation failed".to_string(),
                ));
            }
            let read_res = self
                .run_with_timeout(async {
                    while scratch.len() < read_size {
                        let avail = stream.fill_buf().await.map_err(MemcacheError::Io)?;
                        if avail.is_empty() {
                            return Err(MemcacheError::Io(io::Error::new(
                                io::ErrorKind::UnexpectedEof,
                                "unexpected EOF",
                            )));
                        }
                        let want = (read_size - scratch.len()).min(avail.len());
                        if scratch.try_reserve(want).is_err() {
                            return Err(MemcacheError::Other(
                                "memcache: corrupt get result: allocation failed".to_string(),
                            ));
                        }
                        scratch.extend_from_slice(&avail[..want]);
                        stream.consume(want);
                    }
                    Ok(())
                })
                .await;
            if let Err(err) = read_res {
                if err.is_timeout() {
                    return Err(err);
                }
                return Err(MemcacheError::Other(format!(
                    "memcache: corrupt get result: failed to read line: {err}"
                )));
            }
        }
        if !scratch.ends_with(b"\r\n") {
            return Err(MemcacheError::Other(
                "memcache: corrupt get result: line is not followed by CRLF".to_string(),
            ));
        }
        scratch.truncate(size);
        Ok(())
    }

    async fn try_discard_lines(
        &self,
        stream: &mut BufReader<Stream>,
        line: &mut Vec<u8>,
    ) -> Result<(), MemcacheError> {
        loop {
            let size = if let Some(line_len) = check_buffered_line(stream.buffer())? {
                let line_slice = &stream.buffer()[..line_len];
                if line_slice == b"END\r\n" {
                    stream.consume(line_len);
                    return Ok(());
                }
                let parsed = match scan_get_response_header(line_slice) {
                    Ok((_, _, size, _)) => Ok(size),
                    Err(err) => {
                        if let Some(server_err) = server_error_from_line(line_slice) {
                            Err(server_err)
                        } else {
                            Err(err)
                        }
                    }
                };
                stream.consume(line_len);
                parsed.map_err(|e| {
                    MemcacheError::Other(format!(
                        "memcache GetMulti: discarding cancelled response: {e}"
                    ))
                })?
            } else {
                let read = read_bounded_line_into(stream, line).await.map_err(|e| {
                    MemcacheError::Other(format!(
                        "memcache GetMulti: discarding cancelled response: {e}"
                    ))
                })?;
                if read == 0 {
                    return Err(MemcacheError::Other(
                        "memcache GetMulti: discarding cancelled response: failed to read line: EOF"
                            .to_string(),
                    ));
                }
                if line.as_slice() == b"END\r\n" {
                    return Ok(());
                }
                match scan_get_response_header_raw(line) {
                    Ok((_, _, size, _)) => size,
                    Err(err) => {
                        let inner = server_error_from_line(line).unwrap_or(err);
                        return Err(MemcacheError::Other(format!(
                            "memcache GetMulti: discarding cancelled response: {inner}"
                        )));
                    }
                }
            };
            discard_value_and_crlf(stream, size).await?;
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

    async fn get_multi_single_addr<S, F>(
        &self,
        ctx: &CacheContext,
        addr: &Arc<dyn NetAddr>,
        keys: &[S],
        options: &MemcacheOptions,
        mut cb: F,
    ) -> Result<(), MemcacheError>
    where
        S: AsRef<str>,
        F: FnMut(Item) + Send,
    {
        let res = self.get_from_addr(ctx, addr, keys, options, &mut cb).await;
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }
        res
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
                if let Some(err) = ctx.err() {
                    return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
                }
                return Ok(HashMap::new());
            }
            let mut results = HashMap::with_capacity(keys.len());
            self.get_multi_single_addr(ctx, &addr, keys, &options, |item| {
                results.insert(item.key.clone(), Arc::new(item));
            })
            .await?;
            return Ok(results);
        }
        let mut groups = self.group_keys_by_server(keys)?;
        if groups.len() == 1 {
            let (addr, server_keys) = groups.pop().unwrap();
            let mut results = HashMap::with_capacity(server_keys.len());
            self.get_multi_single_addr(ctx, &addr, &server_keys, &options, |item| {
                results.insert(item.key.clone(), Arc::new(item));
            })
            .await?;
            return Ok(results);
        }

        let results = Arc::new(Mutex::new(HashMap::with_capacity(keys.len())));
        let mut futures = Vec::with_capacity(groups.len());
        for (addr, server_keys) in groups {
            let options = MemcacheOptions {
                alloc: options.alloc.clone(),
                explicit_allocator: options.explicit_allocator,
            };
            let results = Arc::clone(&results);
            let ctx = ctx.clone();
            futures.push(async move {
                let mut local = Vec::with_capacity(server_keys.len());
                let result = self
                    .get_from_addr(&ctx, &addr, &server_keys, &options, |item| local.push(item))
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
        let pairs = self.get_multi_value_pairs(ctx, keys, opts).await?;
        let mut out = HashMap::with_capacity(pairs.len());
        out.extend(pairs);
        Ok(out)
    }

    /// `get_multi_values` without the intermediate map: one `(key, value)` per hit, so callers
    /// that merge several batches hash every key once, when they build their final map.
    pub async fn get_multi_value_pairs(
        &self,
        ctx: &CacheContext,
        keys: &[String],
        opts: &[MemcacheOption],
    ) -> Result<Vec<(String, Vec<u8>)>, MemcacheError> {
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }

        let options = new_options(opts);
        if let Some(addr) = self.selector.single_server() {
            if !keys.iter().all(|key| legal_key(key)) {
                return Err(MemcacheError::MalformedKey);
            }
            if keys.is_empty() {
                if let Some(err) = ctx.err() {
                    return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
                }
                return Ok(Vec::new());
            }
            let mut results = Vec::with_capacity(keys.len());
            self.get_multi_single_addr(ctx, &addr, keys, &options, |item| {
                results.push((item.key, item.value));
            })
            .await?;
            return Ok(results);
        }
        let mut groups = self.group_keys_by_server(keys)?;
        if groups.len() == 1 {
            let (addr, server_keys) = groups.pop().unwrap();
            let mut results = Vec::with_capacity(server_keys.len());
            self.get_multi_single_addr(ctx, &addr, &server_keys, &options, |item| {
                results.push((item.key, item.value));
            })
            .await?;
            return Ok(results);
        }

        let mut futures = Vec::with_capacity(groups.len());
        for (addr, server_keys) in groups {
            let options = MemcacheOptions {
                alloc: options.alloc.clone(),
                explicit_allocator: options.explicit_allocator,
            };
            let ctx = ctx.clone();
            futures.push(async move {
                let mut local = Vec::with_capacity(server_keys.len());
                let result = self
                    .get_from_addr(&ctx, &addr, &server_keys, &options, |item| {
                        local.push((item.key, item.value))
                    })
                    .await;
                (result, local)
            });
        }

        let mut last_err = None;
        let mut out = Vec::with_capacity(keys.len());
        for (result, local) in futures::future::join_all(futures).await {
            match result {
                Ok(()) => out.extend(local),
                Err(err) => last_err = Some(err),
            }
        }
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        Ok(out)
    }

    /// Raw `gets` for one address. Keys are addressed as spans of
    /// `key_bytes`, avoiding a `String` per key. Hits are returned in flat
    /// arenas; duplicate response keys are preserved in arrival order.
    async fn get_raw_from_addr(
        &self,
        ctx: &CacheContext,
        addr: &Arc<dyn NetAddr>,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
        _opts: &MemcacheOptions,
    ) -> Result<RawMultiValues, MemcacheError> {
        let mut guard = self.get_conn(addr).await?;
        let result = async {
            let conn = guard.conn.as_mut().ok_or_else(|| {
                MemcacheError::Other("memcache: connection already released".to_string())
            })?;
            let cap = 7 + key_bytes.len() + key_spans.len();
            conn.write_buf.clear();
            conn.write_buf.reserve(cap);
            conn.write_buf.extend_from_slice(b"gets");
            for &(off, len) in key_spans {
                let start = off as usize;
                let end = start + len as usize;
                let key = key_bytes
                    .get(start..end)
                    .ok_or(MemcacheError::MalformedKey)?;
                if !legal_key_bytes(key) {
                    return Err(MemcacheError::MalformedKey);
                }
                conn.write_buf.push(b' ');
                conn.write_buf.extend_from_slice(key);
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
            let mut raw = RawMultiValues::default();
            self.parse_get_response_raw(ctx, &mut conn.stream, &mut conn.line_buf, |key, value| {
                raw.push(key, value)
            })
            .await?;
            Ok(raw)
        }
        .await;
        guard.release = result.as_ref().err().is_none_or(MemcacheError::resumable);
        result
    }

    /// One prefixed-id `gets` for an address. Request bytes are identical to the
    /// raw path; only response processing differs.
    async fn get_prefixed_ids_from_addr(
        &self,
        ctx: &CacheContext,
        addr: &Arc<dyn NetAddr>,
        prefix: &str,
        ids: &[u64],
        _opts: &MemcacheOptions,
    ) -> Result<PrefixedIdValues, MemcacheError> {
        let mut guard = self.get_conn(addr).await?;
        let result = async {
            let conn = guard.conn.as_mut().ok_or_else(|| {
                MemcacheError::Other("memcache: connection already released".to_string())
            })?;
            conn.write_buf.clear();
            conn.write_buf
                .reserve(6 + ids.len() * (1 + prefix.len() + 20));
            conn.write_buf.extend_from_slice(b"gets");
            for &id in ids {
                conn.write_buf.push(b' ');
                conn.write_buf.extend_from_slice(prefix.as_bytes());
                push_decimal_u64(&mut conn.write_buf, id);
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
            self.parse_get_response_prefixed(
                ctx,
                &mut conn.stream,
                &mut conn.line_buf,
                prefix.as_bytes(),
                ids,
            )
            .await
        }
        .await;
        guard.release = result.as_ref().err().is_none_or(MemcacheError::resumable);
        result
    }

    /// Allocation-free-key `gets` fan-out. This mirrors `get_multi_value_pairs`
    /// batching, gating and server selection, but keys are reconstructed only
    /// as borrowed byte spans.
    pub async fn get_multi_raw(
        &self,
        ctx: &CacheContext,
        key_bytes: &[u8],
        key_spans: &[(u32, u32)],
        opts: &[MemcacheOption],
    ) -> Result<RawMultiValues, MemcacheError> {
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }
        let options = new_options(opts);
        if key_spans.is_empty() {
            if let Some(err) = ctx.err() {
                return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
            }
            return Ok(RawMultiValues::default());
        }
        for &(off, len) in key_spans {
            let start = off as usize;
            let key = key_bytes
                .get(start..start + len as usize)
                .ok_or(MemcacheError::MalformedKey)?;
            if !legal_key_bytes(key) {
                return Err(MemcacheError::MalformedKey);
            }
        }
        if let Some(addr) = self.selector.single_server() {
            let result = self
                .get_raw_from_addr(ctx, &addr, key_bytes, key_spans, &options)
                .await;
            if let Some(err) = ctx.err() {
                return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
            }
            return result;
        }

        let mut groups: ServerKeySpanGroups = Vec::new();
        for &(off, len) in key_spans {
            let start = off as usize;
            let key = key_bytes
                .get(start..start + len as usize)
                .ok_or(MemcacheError::MalformedKey)?;
            let key = std::str::from_utf8(key).map_err(|_| MemcacheError::MalformedKey)?;
            let addr = self.selector.pick_server(key)?;
            let at = match groups
                .iter()
                .position(|(known, _)| Arc::ptr_eq(known, &addr))
            {
                Some(at) => at,
                None => {
                    let name = addr.as_string();
                    match groups
                        .iter()
                        .position(|(known, _)| known.as_string() == name)
                    {
                        Some(at) => at,
                        None => {
                            groups.push((addr, Vec::new()));
                            groups.len() - 1
                        }
                    }
                }
            };
            groups[at].1.push((off, len));
        }
        if groups.len() == 1 {
            let (addr, spans) = groups.pop().unwrap();
            return self
                .get_raw_from_addr(ctx, &addr, key_bytes, &spans, &options)
                .await;
        }

        let mut futures = Vec::with_capacity(groups.len());
        for (addr, spans) in groups {
            let options = MemcacheOptions {
                alloc: options.alloc.clone(),
                explicit_allocator: options.explicit_allocator,
            };
            let ctx = ctx.clone();
            futures.push(async move {
                self.get_raw_from_addr(&ctx, &addr, key_bytes, &spans, &options)
                    .await
            });
        }
        let mut last_err = None;
        let mut out = RawMultiValues::default();
        for result in futures::future::join_all(futures).await {
            match result {
                Ok(raw) => out.extend(raw),
                Err(err) => last_err = Some(err),
            }
        }
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        Ok(out)
    }

    /// `get_multi_raw` for keys `prefix + decimal(id)`, with the same gating, server
    /// selection, errors and wire bytes. Anything unexpected falls back to the raw path.
    pub async fn get_multi_prefixed_ids(
        &self,
        ctx: &CacheContext,
        prefix: &str,
        ids: &[u64],
        opts: &[MemcacheOption],
    ) -> Result<PrefixedIdValues, MemcacheError> {
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }
        let options = new_options(opts);
        if ids.is_empty() {
            if let Some(err) = ctx.err() {
                return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
            }
            return Ok(PrefixedIdValues::default());
        }
        if !legal_key_bytes(prefix.as_bytes()) || prefix.len() + 20 > 250 {
            let (key_bytes, key_spans) = prefixed_id_keys(prefix.as_bytes(), ids);
            return self
                .get_multi_raw(ctx, &key_bytes, &key_spans, opts)
                .await
                .map(PrefixedIdValues::Raw);
        }
        if let Some(addr) = self.selector.single_server() {
            if !strictly_increasing(ids) {
                let (key_bytes, key_spans) = prefixed_id_keys(prefix.as_bytes(), ids);
                return self
                    .get_multi_raw(ctx, &key_bytes, &key_spans, opts)
                    .await
                    .map(PrefixedIdValues::Raw);
            }
            let result = self
                .get_prefixed_ids_from_addr(ctx, &addr, prefix, ids, &options)
                .await;
            if let Some(err) = ctx.err() {
                return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
            }
            return result;
        }

        let mut groups: Vec<(Arc<dyn NetAddr>, Vec<u64>)> = Vec::new();
        let mut key = String::with_capacity(prefix.len() + 20);
        key.push_str(prefix);
        for &id in ids {
            key.truncate(prefix.len());
            std::fmt::Write::write_fmt(&mut key, format_args!("{id}")).expect("write to String");
            let addr = self.selector.pick_server(&key)?;
            let at = match groups
                .iter()
                .position(|(known, _)| Arc::ptr_eq(known, &addr))
            {
                Some(at) => at,
                None => {
                    let name = addr.as_string();
                    match groups
                        .iter()
                        .position(|(known, _)| known.as_string() == name)
                    {
                        Some(at) => at,
                        None => {
                            groups.push((addr, Vec::new()));
                            groups.len() - 1
                        }
                    }
                }
            };
            groups[at].1.push(id);
        }
        if groups
            .iter()
            .any(|(_, group_ids)| !strictly_increasing(group_ids))
        {
            let (key_bytes, key_spans) = prefixed_id_keys(prefix.as_bytes(), ids);
            return self
                .get_multi_raw(ctx, &key_bytes, &key_spans, opts)
                .await
                .map(PrefixedIdValues::Raw);
        }
        if groups.len() == 1 {
            let (addr, group_ids) = groups.pop().unwrap();
            return self
                .get_prefixed_ids_from_addr(ctx, &addr, prefix, &group_ids, &options)
                .await;
        }

        let mut futures = Vec::with_capacity(groups.len());
        for (addr, group_ids) in groups {
            let options = MemcacheOptions {
                alloc: options.alloc.clone(),
                explicit_allocator: options.explicit_allocator,
            };
            let ctx = ctx.clone();
            futures.push(async move {
                self.get_prefixed_ids_from_addr(&ctx, &addr, prefix, &group_ids, &options)
                    .await
            });
        }
        let mut last_err = None;
        let mut out = PrefixedIdValues::default();
        for result in futures::future::join_all(futures).await {
            match result {
                Ok(values) => out.extend(values, prefix.as_bytes()),
                Err(err) => last_err = Some(err),
            }
        }
        if let Some(err) = ctx.err() {
            return Err(MemcacheError::Other(format!("memcache GetMulti: {err}")));
        }
        if let Some(err) = last_err {
            return Err(err);
        }
        Ok(out)
    }

    /// Groups `keys` by the server that owns them (first-seen order). Servers are matched by
    /// `Arc` identity first, which the selectors hand out, before comparing address strings.
    fn group_keys_by_server<'a>(
        &self,
        keys: &'a [String],
    ) -> Result<ServerKeyGroups<'a>, MemcacheError> {
        let mut groups: ServerKeyGroups<'a> = Vec::new();
        for key in keys {
            if !legal_key(key) {
                return Err(MemcacheError::MalformedKey);
            }
            let addr = self.selector.pick_server(key)?;
            let at = match groups
                .iter()
                .position(|(known, _)| Arc::ptr_eq(known, &addr))
            {
                Some(at) => at,
                None => {
                    let name = addr.as_string();
                    match groups
                        .iter()
                        .position(|(known, _)| known.as_string() == name)
                    {
                        Some(at) => at,
                        None => {
                            groups.push((addr, Vec::new()));
                            groups.len() - 1
                        }
                    }
                }
            };
            groups[at].1.push(key.as_str());
        }
        Ok(groups)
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
                            MemcacheError::Other(
                                "memcache: connection already released".to_string(),
                            )
                        })?
                        .stream;
                    stream.write_all(b"flush_all\r\n").await?;
                    stream.flush().await?;
                    let mut line = Vec::new();
                    read_bounded_line_into(stream, &mut line).await?;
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
                    read_bounded_line_into(stream, &mut line).await?;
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
        read_bounded_line_into(stream, line).await?;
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
                            MemcacheError::Other(
                                "memcache: connection already released".to_string(),
                            )
                        })?
                        .stream;
                    stream.write_all(b"version\r\n").await?;
                    stream.flush().await?;
                    let mut line = Vec::new();
                    read_bounded_line_into(stream, &mut line).await?;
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
                read_bounded_line_into(stream, &mut line).await?;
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
    read_bounded_line_into(stream, &mut line).await?;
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

#[inline]
fn check_buffered_line(buf: &[u8]) -> Result<Option<usize>, MemcacheError> {
    let scan_len = buf.len().min(MAX_RESPONSE_LINE_BYTES);
    if let Some(nl_pos) = buf[..scan_len].iter().position(|&b| b == b'\n') {
        return Ok(Some(nl_pos + 1));
    }
    if buf.len() >= MAX_RESPONSE_LINE_BYTES {
        return Err(MemcacheError::Other(
            "memcache: response line too long".to_string(),
        ));
    }
    Ok(None)
}

async fn read_bounded_line_into(
    stream: &mut BufReader<Stream>,
    line: &mut Vec<u8>,
) -> Result<usize, MemcacheError> {
    line.clear();
    loop {
        let buf = stream.fill_buf().await.map_err(MemcacheError::Io)?;
        if buf.is_empty() {
            if line.is_empty() {
                return Ok(0);
            }
            return Err(MemcacheError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "unexpected EOF reading memcache response line",
            )));
        }
        let remaining = MAX_RESPONSE_LINE_BYTES - line.len();
        let scan_len = buf.len().min(remaining);
        if let Some(nl_pos) = buf[..scan_len].iter().position(|&b| b == b'\n') {
            let take = nl_pos + 1;
            line.extend_from_slice(&buf[..take]);
            stream.consume(take);
            return Ok(line.len());
        }
        if buf.len() >= remaining {
            return Err(MemcacheError::Other(
                "memcache: response line too long".to_string(),
            ));
        }
        let take = buf.len();
        line.extend_from_slice(buf);
        stream.consume(take);
    }
}

async fn discard_value_and_crlf(
    stream: &mut BufReader<Stream>,
    size: usize,
) -> Result<(), MemcacheError> {
    let mut remaining = size.checked_add(2).ok_or_else(|| {
        MemcacheError::Other(
            "memcache GetMulti: discarding cancelled response: value size overflow".to_string(),
        )
    })?;
    let mut tail = [0u8; 2];
    while remaining > 0 {
        let buf = stream.fill_buf().await.map_err(MemcacheError::Io)?;
        if buf.is_empty() {
            return Err(MemcacheError::Other(
                "memcache GetMulti: discarding cancelled response: discarding line: unexpected EOF"
                    .to_string(),
            ));
        }
        let take = remaining.min(buf.len());
        let chunk = &buf[..take];
        if remaining <= 2 {
            let dst_start = 2 - remaining;
            tail[dst_start..dst_start + take].copy_from_slice(chunk);
        } else if remaining - take < 2 {
            let tail_bytes = 2 - (remaining - take);
            tail[..tail_bytes].copy_from_slice(&chunk[take - tail_bytes..]);
        }
        stream.consume(take);
        remaining -= take;
    }
    if &tail != b"\r\n" {
        return Err(MemcacheError::Other(
            "memcache GetMulti: discarding cancelled response: line is not followed by CRLF"
                .to_string(),
        ));
    }
    Ok(())
}

/// Go `scanGetResponseLine`: parses key, flags (u32), size (u32), and optional CAS ID (u64).
#[inline]
fn scan_get_response_header(line: &[u8]) -> Result<(&str, u32, usize, u64), MemcacheError> {
    match scan_get_response_fields(line) {
        Some(fields) => Ok(fields),
        None => Err(unexpected_get_response_line(line)),
    }
}

#[cold]
#[inline(never)]
fn unexpected_get_response_line(line: &[u8]) -> MemcacheError {
    MemcacheError::Other(format!(
        "memcache: unexpected line in get response: {:?}",
        String::from_utf8_lossy(line)
    ))
}

#[inline]
fn scan_get_response_fields(line: &[u8]) -> Option<(&str, u32, usize, u64)> {
    let (key, flags, size, cas_id) = scan_get_response_fields_raw(line)?;
    let key = std::str::from_utf8(key).ok()?;
    Some((key, flags, size, cas_id))
}

/// Raw `gets` header scan. The key stays borrowed bytes: Go keeps it as an
/// arbitrary-byte Go string and simply fails to match a non-UTF-8 key, while
/// the whole batch must not fail.
#[inline]
fn scan_get_response_after_key(rest: &[u8]) -> Option<(u32, usize, u64)> {
    let flags_end = rest.iter().position(|&b| b == b' ')?;
    let flags = parse_ascii_u64(&rest[..flags_end], u64::from(u32::MAX))? as u32;
    let rest = &rest[flags_end + 1..];
    let (size, cas) = match rest.iter().position(|&b| b == b' ') {
        Some(i) => (&rest[..i], Some(&rest[i + 1..])),
        None => (rest, None),
    };
    let size = usize::try_from(parse_ascii_u64(size, u64::from(u32::MAX))?).ok()?;
    let cas_id = match cas {
        Some(cas) => parse_ascii_u64(cas, u64::MAX)?,
        None => 0,
    };
    Some((flags, size, cas_id))
}

#[inline]
fn scan_get_response_fields_raw(line: &[u8]) -> Option<(&[u8], u32, usize, u64)> {
    if line.len() < 8 || !line.starts_with(b"VALUE ") || !line.ends_with(b"\r\n") {
        return None;
    }
    let body = &line[6..line.len() - 2];
    let key_end = body.iter().position(|&b| b == b' ')?;
    let (flags, size, cas_id) = scan_get_response_after_key(&body[key_end + 1..])?;
    Some((&body[..key_end], flags, size, cas_id))
}

/// Fast header scan for an expected `prefix + canonical decimal` key. `Some` implies
/// `scan_get_response_fields_raw(line) == Some((prefix ++ digits, flags, size, cas))`.
#[inline]
fn scan_expected_prefixed_id(line: &[u8], prefix: &[u8]) -> Option<(u64, usize, usize)> {
    if line.len() < 8 || !line.starts_with(b"VALUE ") || !line.ends_with(b"\r\n") {
        return None;
    }
    let body = &line[6..line.len() - 2];
    let rest = body.strip_prefix(prefix)?;
    let mut id = 0u64;
    let mut digits = 0usize;
    while let Some(&byte) = rest.get(digits) {
        let digit = byte.wrapping_sub(b'0');
        if digit > 9 {
            break;
        }
        id = id.checked_mul(10)?.checked_add(u64::from(digit))?;
        digits += 1;
    }
    if digits == 0 || (digits > 1 && rest[0] == b'0') || rest.get(digits) != Some(&b' ') {
        return None;
    }
    let (_, size, _) = scan_get_response_after_key(&rest[digits + 1..])?;
    Some((id, prefix.len() + digits, size))
}

#[inline]
fn scan_get_response_header_raw(line: &[u8]) -> Result<(&[u8], u32, usize, u64), MemcacheError> {
    match scan_get_response_fields_raw(line) {
        Some(fields) => Ok(fields),
        None => Err(unexpected_get_response_line(line)),
    }
}

/// Go `strconv.ParseUint(s, 10, bits)`: non-empty ASCII decimal digits only, no sign and no
/// underscores, value <= `max`.
#[inline(always)]
fn parse_ascii_u64(digits: &[u8], max: u64) -> Option<u64> {
    if digits.is_empty() {
        return None;
    }
    let mut v: u64 = 0;
    for &b in digits {
        let d = b.wrapping_sub(b'0');
        if d > 9 {
            return None;
        }
        v = v.checked_mul(10)?.checked_add(u64::from(d))?;
    }
    (v <= max).then_some(v)
}

/// Go `scanGetResponseLine`.
fn scan_get_response_line(line: &[u8], item: &mut Item) -> Result<usize, MemcacheError> {
    let (key, flags, size, cas_id) = scan_get_response_header(line)?;
    item.key = key.to_string();
    item.flags = flags;
    item.cas_id = cas_id;
    Ok(size)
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
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    fn varying_payload(seed: usize, len: usize) -> Vec<u8> {
        (0..len)
            .map(|pos| {
                ((seed.wrapping_mul(31) ^ pos.wrapping_mul(17) ^ (pos >> 8).wrapping_mul(13))
                    & 0xff) as u8
            })
            .collect()
    }

    #[tokio::test]
    async fn bench_get_multi_values_loopback() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let num_keys = 128usize;
        let keys: Vec<String> = (0..num_keys)
            .map(|i| format!("idx:block01:series:{i:05}"))
            .collect();
        let expected_cmd = Arc::new(format!("gets {}\r\n", keys.join(" ")).into_bytes());
        let mut expected_vals: HashMap<String, Vec<u8>> = HashMap::with_capacity(num_keys);
        let mut resp_bytes = Vec::new();
        for (i, k) in keys.iter().enumerate() {
            let val_len = if i % 8 == 0 { 16_384 } else { 192 };
            let payload = varying_payload(i + 1, val_len);
            resp_bytes.extend_from_slice(format!("VALUE {k} 0 {val_len} {i}\r\n").as_bytes());
            resp_bytes.extend_from_slice(&payload);
            resp_bytes.extend_from_slice(b"\r\n");
            expected_vals.insert(k.clone(), payload);
        }
        resp_bytes.extend_from_slice(b"END\r\n");
        let resp_bytes = Arc::new(resp_bytes);

        let srv_resp = Arc::clone(&resp_bytes);
        let srv_cmd = Arc::clone(&expected_cmd);
        let server_task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let _ = socket.set_nodelay(true);
                let resp = Arc::clone(&srv_resp);
                let want_cmd = Arc::clone(&srv_cmd);
                tokio::spawn(async move {
                    let mut reader = tokio::io::BufReader::new(socket);
                    let mut line = Vec::new();
                    loop {
                        line.clear();
                        match reader.read_until(b'\n', &mut line).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {
                                if line.as_slice() != want_cmd.as_slice() {
                                    let _ = reader
                                        .get_mut()
                                        .write_all(b"CLIENT_ERROR unexpected gets command\r\n")
                                        .await;
                                    break;
                                }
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
            .filter(|&n| n > 0)
            .unwrap_or(2);
        let ctx = CacheContext::background();

        // Warm connection and assert exact byte-for-byte key/value parity.
        let warm = client.get_multi_values(&ctx, &keys, &[]).await.unwrap();
        assert_eq!(warm.len(), num_keys);
        for (k, exp) in &expected_vals {
            assert_eq!(
                warm.get(k).map(Vec::as_slice),
                Some(exp.as_slice()),
                "warm mismatch for {k}"
            );
        }

        let t0 = Instant::now();
        let mut total_bytes = 0usize;
        for _ in 0..rounds {
            let got = client.get_multi_values(&ctx, &keys, &[]).await.unwrap();
            assert_eq!(got.len(), num_keys);
            for (k, v) in got {
                assert_eq!(
                    v.as_slice(),
                    expected_vals[&k].as_slice(),
                    "round mismatch for {k}"
                );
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

    #[tokio::test]
    async fn cancel_drain_skips_binary_end_values_and_reuses_pooled_conn() {
        for dripped in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let accept_count = Arc::new(AtomicUsize::new(0));
            let srv_accepts = Arc::clone(&accept_count);

            let server_task = tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    srv_accepts.fetch_add(1, Ordering::SeqCst);
                    let _ = socket.set_nodelay(true);
                    tokio::spawn(async move {
                        let mut reader = tokio::io::BufReader::new(socket);
                        let mut line = Vec::new();
                        loop {
                            line.clear();
                            match reader.read_until(b'\n', &mut line).await {
                                Ok(0) | Err(_) => break,
                                Ok(_) => {
                                    if line == b"gets k1 k2 k3 k4\r\n" {
                                        let mut resp = Vec::new();
                                        resp.extend_from_slice(b"VALUE k1 0 2 1\r\nok\r\n");
                                        resp.extend_from_slice(b"VALUE k2 0 3 2\r\nEND\r\n");
                                        resp.extend_from_slice(
                                            b"VALUE k3 0 13 3\r\nfoo\r\nEND\r\nbar\r\n",
                                        );
                                        resp.extend_from_slice(b"VALUE k4 0 4 4\r\ntail\r\n");
                                        resp.extend_from_slice(b"END\r\n");
                                        if dripped {
                                            // Send k1 first so client cancels before k2 arrives, then drip k2..END.
                                            let split = b"VALUE k1 0 2 1\r\nok\r\n".len();
                                            let _ =
                                                reader.get_mut().write_all(&resp[..split]).await;
                                            let _ = reader.get_mut().flush().await;
                                            for chunk in resp[split..].chunks(3) {
                                                tokio::time::sleep(Duration::from_millis(1)).await;
                                                if reader.get_mut().write_all(chunk).await.is_err()
                                                {
                                                    return;
                                                }
                                                let _ = reader.get_mut().flush().await;
                                            }
                                        } else {
                                            let _ = reader.get_mut().write_all(&resp).await;
                                            let _ = reader.get_mut().flush().await;
                                        }
                                    } else if line == b"gets next_key\r\n" {
                                        let _ = reader
                                            .get_mut()
                                            .write_all(
                                                b"VALUE next_key 0 10 9\r\nnext_value\r\nEND\r\n",
                                            )
                                            .await;
                                        let _ = reader.get_mut().flush().await;
                                    } else {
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

            let (ctx, cancel) = CacheContext::with_cancel();
            let net_addr = client.selector.pick_server("k1").unwrap();
            let mut seen = Vec::new();
            let res = client
                .get_from_addr(
                    &ctx,
                    &net_addr,
                    &["k1", "k2", "k3", "k4"],
                    &MemcacheOptions::default(),
                    &mut |item: Item| {
                        seen.push((item.key, item.value));
                        cancel.cancel();
                    },
                )
                .await;
            assert!(
                res.is_ok(),
                "dripped={dripped} expected clean drain, got {res:?}"
            );
            assert_eq!(seen, vec![("k1".to_string(), b"ok".to_vec())]);

            // Connection must be pooled and cleanly framed for the next request.
            let next = client.get("next_key", &[]).await.unwrap();
            assert_eq!(next.key, "next_key");
            assert_eq!(next.value, b"next_value");
            assert_eq!(
                accept_count.load(Ordering::SeqCst),
                1,
                "dripped={dripped} should reuse pooled socket"
            );

            client.close();
            server_task.abort();
        }
    }

    #[tokio::test]
    async fn cancel_drain_failure_drops_socket_without_pooling() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept_count = Arc::new(AtomicUsize::new(0));
        let srv_accepts = Arc::clone(&accept_count);

        let server_task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let n = srv_accepts.fetch_add(1, Ordering::SeqCst);
                let _ = socket.set_nodelay(true);
                tokio::spawn(async move {
                    let mut reader = tokio::io::BufReader::new(socket);
                    let mut line = Vec::new();
                    if reader.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    if n == 0 {
                        // First item valid, second item truncated before END -> drain must fail.
                        let _ = reader
                            .get_mut()
                            .write_all(b"VALUE k1 0 2 1\r\nok\r\nVALUE k2 0 10 2\r\nshort")
                            .await;
                        let _ = reader.get_mut().flush().await;
                    } else {
                        let _ = reader
                            .get_mut()
                            .write_all(b"VALUE fresh 0 2 1\r\nok\r\nEND\r\n")
                            .await;
                        let _ = reader.get_mut().flush().await;
                    }
                });
            }
        });

        let list = Arc::new(ServerList::new());
        list.set_servers(&[addr.to_string()]).unwrap();
        let mut client = Client::unstarted(list, 1);
        client.timeout = Duration::from_secs(2);
        client.max_idle_conns = 4;

        let (ctx, cancel) = CacheContext::with_cancel();
        let net_addr = client.selector.pick_server("k1").unwrap();
        let err = client
            .get_from_addr(
                &ctx,
                &net_addr,
                &["k1", "k2"],
                &MemcacheOptions::default(),
                &mut |_| cancel.cancel(),
            )
            .await
            .unwrap_err();
        assert!(!err.resumable());

        // Subsequent request must open a second connection because the broken socket was dropped.
        let got = client.get("fresh", &[]).await.unwrap();
        assert_eq!(got.value, b"ok");
        assert_eq!(accept_count.load(Ordering::SeqCst), 2);

        client.close();
        server_task.abort();
    }

    #[tokio::test]
    async fn bounded_response_lines_and_value_sizes_reject_without_pooling() {
        const TOO_LONG_ERR: &str = "memcache: response line too long";

        fn value_header_of_len(target_len: usize) -> (String, Vec<u8>) {
            const PREFIX: &str = "VALUE ";
            const SUFFIX: &str = " 0 2\r\n";
            let key = "k".repeat(target_len - PREFIX.len() - SUFFIX.len());
            let line = format!("{PREFIX}{key}{SUFFIX}").into_bytes();
            assert_eq!(line.len(), target_len);
            (key, line)
        }

        fn server_error_reply_of_len(target_len: usize) -> (String, Vec<u8>) {
            const PREFIX: &str = "SERVER_ERROR ";
            const SUFFIX: &str = "\r\n";
            let payload = "e".repeat(target_len - PREFIX.len() - SUFFIX.len());
            let line = format!("{PREFIX}{payload}{SUFFIX}").into_bytes();
            assert_eq!(line.len(), target_len);
            (format!(": {payload}"), line)
        }

        // Direct buffered-line boundary check at exact limit vs limit + 1.
        let (_, at_limit_hdr) = value_header_of_len(MAX_RESPONSE_LINE_BYTES);
        let (_, over_limit_hdr) = value_header_of_len(MAX_RESPONSE_LINE_BYTES + 1);
        assert_eq!(
            check_buffered_line(&at_limit_hdr).unwrap(),
            Some(MAX_RESPONSE_LINE_BYTES)
        );
        assert_eq!(
            check_buffered_line(&over_limit_hdr).unwrap_err(),
            MemcacheError::Other(TOO_LONG_ERR.to_string())
        );

        // F1(a): Pre-buffered second header already inside BufReader after a valid first item,
        // tested at exact MAX_RESPONSE_LINE_BYTES (succeeds) and MAX_RESPONSE_LINE_BYTES + 1 (fails).
        for (target_len, expect_ok) in [
            (MAX_RESPONSE_LINE_BYTES, true),
            (MAX_RESPONSE_LINE_BYTES + 1, false),
        ] {
            let (long_key, second_hdr) = value_header_of_len(target_len);
            let mut full_resp = Vec::with_capacity(second_hdr.len() + 32);
            full_resp.extend_from_slice(b"VALUE k1 0 2\r\nhi\r\n");
            full_resp.extend_from_slice(&second_hdr);
            full_resp.extend_from_slice(b"ok\r\nEND\r\n");

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let accept_count = Arc::new(AtomicUsize::new(0));
            let srv_accepts = Arc::clone(&accept_count);
            let resp_bytes = Arc::new(full_resp);

            let server_task = tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let conn_idx = srv_accepts.fetch_add(1, Ordering::SeqCst);
                    let resp_bytes = Arc::clone(&resp_bytes);
                    tokio::spawn(async move {
                        let mut reader = tokio::io::BufReader::new(socket);
                        let mut req_idx = 0usize;
                        loop {
                            let mut line = Vec::new();
                            if reader.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
                                break;
                            }
                            if conn_idx == 0 && req_idx == 0 {
                                let _ = reader.get_mut().write_all(&resp_bytes).await;
                                let _ = reader.get_mut().flush().await;
                            } else {
                                let _ = reader
                                    .get_mut()
                                    .write_all(b"VALUE ok 0 2 1\r\nhi\r\nEND\r\n")
                                    .await;
                                let _ = reader.get_mut().flush().await;
                            }
                            req_idx += 1;
                        }
                    });
                }
            });

            let list = Arc::new(ServerList::new());
            list.set_servers(&[addr.to_string()]).unwrap();
            let mut client = Client::unstarted(list, 1);
            client.timeout = Duration::from_secs(2);
            client.max_idle_conns = 4;

            let keys = vec!["k1".to_string(), "k2".to_string()];
            let res = client
                .get_multi(&CacheContext::background(), &keys, &[])
                .await;
            if expect_ok {
                let items = res.expect("pre-buffered header at exact limit must succeed");
                assert_eq!(items.get("k1").unwrap().value, b"hi");
                assert_eq!(items.get(&long_key).unwrap().value, b"ok");
                let ok = client.get("ok", &[]).await.unwrap();
                assert_eq!(ok.value, b"hi");
                assert_eq!(accept_count.load(Ordering::SeqCst), 1);
            } else {
                let err = res.unwrap_err();
                assert_eq!(err, MemcacheError::Other(TOO_LONG_ERR.to_string()));
                assert!(!err.resumable());
                let ok = client.get("ok", &[]).await.unwrap();
                assert_eq!(ok.value, b"hi");
                assert_eq!(accept_count.load(Ordering::SeqCst), 2);
            }

            client.close();
            server_task.abort();
        }

        // F1(b): Forced small-chunk refills at exact MAX_RESPONSE_LINE_BYTES vs + 1.
        for (target_len, expect_ok) in [
            (MAX_RESPONSE_LINE_BYTES, true),
            (MAX_RESPONSE_LINE_BYTES + 1, false),
        ] {
            let (long_key, hdr) = value_header_of_len(target_len);
            let mut resp = Vec::with_capacity(hdr.len() + 16);
            resp.extend_from_slice(&hdr);
            resp.extend_from_slice(b"ok\r\nEND\r\n");

            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let accept_count = Arc::new(AtomicUsize::new(0));
            let srv_accepts = Arc::clone(&accept_count);
            let resp_bytes = Arc::new(resp);

            let server_task = tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let conn_idx = srv_accepts.fetch_add(1, Ordering::SeqCst);
                    let resp_bytes = Arc::clone(&resp_bytes);
                    tokio::spawn(async move {
                        let _ = socket.set_nodelay(true);
                        let mut reader = tokio::io::BufReader::new(socket);
                        let mut req_idx = 0usize;
                        loop {
                            let mut line = Vec::new();
                            if reader.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
                                break;
                            }
                            if conn_idx == 0 && req_idx == 0 {
                                for chunk in resp_bytes.chunks(512) {
                                    if reader.get_mut().write_all(chunk).await.is_err() {
                                        break;
                                    }
                                    let _ = reader.get_mut().flush().await;
                                    tokio::time::sleep(Duration::from_millis(1)).await;
                                }
                            } else {
                                let _ = reader
                                    .get_mut()
                                    .write_all(b"VALUE ok 0 2 1\r\nhi\r\nEND\r\n")
                                    .await;
                                let _ = reader.get_mut().flush().await;
                            }
                            req_idx += 1;
                        }
                    });
                }
            });

            let list = Arc::new(ServerList::new());
            list.set_servers(&[addr.to_string()]).unwrap();
            let mut client = Client::unstarted(list, 1);
            client.timeout = Duration::from_secs(2);
            client.max_idle_conns = 4;

            let res = client.get("k", &[]).await;
            if expect_ok {
                let item = res.expect("chunked refill header at exact limit must succeed");
                assert_eq!(item.key, long_key);
                assert_eq!(item.value, b"ok");
                let ok = client.get("ok", &[]).await.unwrap();
                assert_eq!(ok.value, b"hi");
                assert_eq!(accept_count.load(Ordering::SeqCst), 1);
            } else {
                let err = res.unwrap_err();
                assert_eq!(err, MemcacheError::Other(TOO_LONG_ERR.to_string()));
                assert!(!err.resumable());
                let ok = client.get("ok", &[]).await.unwrap();
                assert_eq!(ok.value, b"hi");
                assert_eq!(accept_count.load(Ordering::SeqCst), 2);
            }

            client.close();
            server_task.abort();
        }

        // F1(c): Store reply at exact MAX_RESPONSE_LINE_BYTES (valid SERVER_ERROR, pooled)
        // vs MAX_RESPONSE_LINE_BYTES + 1 (rejected as response line too long, dropped).
        for (target_len, expect_server_err) in [
            (MAX_RESPONSE_LINE_BYTES, true),
            (MAX_RESPONSE_LINE_BYTES + 1, false),
        ] {
            let (expected_msg, reply_bytes) = server_error_reply_of_len(target_len);
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let accept_count = Arc::new(AtomicUsize::new(0));
            let srv_accepts = Arc::clone(&accept_count);
            let reply_bytes = Arc::new(reply_bytes);

            let server_task = tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let conn_idx = srv_accepts.fetch_add(1, Ordering::SeqCst);
                    let reply_bytes = Arc::clone(&reply_bytes);
                    tokio::spawn(async move {
                        let mut reader = tokio::io::BufReader::new(socket);
                        let mut req_idx = 0usize;
                        loop {
                            let mut line = Vec::new();
                            if reader.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
                                break;
                            }
                            let mut body = [0u8; 4];
                            if reader.read_exact(&mut body).await.is_err() {
                                break;
                            }
                            if conn_idx == 0 && req_idx == 0 {
                                let _ = reader.get_mut().write_all(&reply_bytes).await;
                                let _ = reader.get_mut().flush().await;
                            } else {
                                let _ = reader.get_mut().write_all(b"STORED\r\n").await;
                                let _ = reader.get_mut().flush().await;
                            }
                            req_idx += 1;
                        }
                    });
                }
            });

            let list = Arc::new(ServerList::new());
            list.set_servers(&[addr.to_string()]).unwrap();
            let mut client = Client::unstarted(list, 1);
            client.timeout = Duration::from_secs(2);
            client.max_idle_conns = 4;

            let item = Item {
                key: "k".to_string(),
                value: b"ab".to_vec(),
                ..Item::default()
            };
            let err = client.set(&item).await.unwrap_err();
            if expect_server_err {
                assert_eq!(err, MemcacheError::ServerError(expected_msg));
                assert!(err.resumable());
                client.set(&item).await.unwrap();
                assert_eq!(accept_count.load(Ordering::SeqCst), 1);
            } else {
                assert_eq!(err, MemcacheError::Other(TOO_LONG_ERR.to_string()));
                assert!(!err.resumable());
                client.set(&item).await.unwrap();
                assert_eq!(accept_count.load(Ordering::SeqCst), 2);
            }

            client.close();
            server_task.abort();
        }

        // F2: Recording/rejecting allocator proving (a) 0 allocator calls + parse error on
        // out-of-range usize::MAX - 1 VALUE header, and (b) bounded initial allocation
        // request (<= 64 KiB) + EOF error on valid u32::MAX truncated header.
        struct BoundedRecordingAllocator {
            max_allowed: usize,
            requests: Mutex<Vec<usize>>,
            puts: AtomicUsize,
        }

        impl BoundedRecordingAllocator {
            fn new(max_allowed: usize) -> Arc<Self> {
                Arc::new(Self {
                    max_allowed,
                    requests: Mutex::new(Vec::new()),
                    puts: AtomicUsize::new(0),
                })
            }
        }

        impl Allocator for BoundedRecordingAllocator {
            fn get(&self, size: usize) -> Vec<u8> {
                self.requests.lock().push(size);
                assert!(
                    size <= self.max_allowed,
                    "allocator requested oversized buffer: {size} > {}",
                    self.max_allowed
                );
                Vec::with_capacity(size)
            }

            fn put(&self, _buf: Vec<u8>) {
                self.puts.fetch_add(1, Ordering::SeqCst);
            }
        }

        let value_size_cases: Vec<(&str, Vec<u8>, bool)> = vec![
            (
                "usize_max_minus_1_parse_reject",
                format!("VALUE k 0 {}\r\n", usize::MAX - 1).into_bytes(),
                true,
            ),
            (
                "u32_max_truncated_empty_body",
                format!("VALUE k 0 {}\r\n", u32::MAX).into_bytes(),
                false,
            ),
            (
                "u32_max_truncated_partial_body",
                [
                    format!("VALUE k 0 {}\r\n", u32::MAX).into_bytes(),
                    vec![b'p'; 128],
                ]
                .concat(),
                false,
            ),
        ];

        for (name, bad_payload, expect_parse_error) in value_size_cases {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let accept_count = Arc::new(AtomicUsize::new(0));
            let srv_accepts = Arc::clone(&accept_count);
            let bad = Arc::new(bad_payload);

            let server_task = tokio::spawn(async move {
                while let Ok((socket, _)) = listener.accept().await {
                    let n = srv_accepts.fetch_add(1, Ordering::SeqCst);
                    let bad = Arc::clone(&bad);
                    tokio::spawn(async move {
                        let mut reader = tokio::io::BufReader::new(socket);
                        let mut line = Vec::new();
                        if reader.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
                            return;
                        }
                        if n == 0 {
                            let _ = reader.get_mut().write_all(&bad).await;
                            let _ = reader.get_mut().flush().await;
                        } else {
                            let _ = reader
                                .get_mut()
                                .write_all(b"VALUE ok 0 2 1\r\nhi\r\nEND\r\n")
                                .await;
                            let _ = reader.get_mut().flush().await;
                        }
                    });
                }
            });

            let list = Arc::new(ServerList::new());
            list.set_servers(&[addr.to_string()]).unwrap();
            let mut client = Client::unstarted(list, 1);
            client.timeout = Duration::from_secs(2);
            client.max_idle_conns = 4;

            let alloc = BoundedRecordingAllocator::new(128 * 1024);
            let alloc_dyn: Arc<dyn Allocator> = alloc.clone();
            let err = client
                .get("k", &[with_allocator(alloc_dyn)])
                .await
                .unwrap_err();
            assert!(
                !err.resumable(),
                "case {name}: error must not be resumable: {err:?}"
            );

            let reqs = alloc.requests.lock().clone();
            if expect_parse_error {
                assert!(
                    matches!(&err, MemcacheError::Other(msg) if msg.contains("unexpected line in get response")),
                    "case {name}: expected header parse error, got {err:?}"
                );
                assert!(
                    reqs.is_empty(),
                    "case {name}: rejected header must make 0 allocator calls, got {reqs:?}"
                );
            } else {
                assert!(
                    matches!(&err, MemcacheError::Other(msg) if msg.contains("unexpected EOF")),
                    "case {name}: expected EOF error, got {err:?}"
                );
                assert_eq!(
                    reqs.len(),
                    1,
                    "case {name}: expected 1 initial allocation request"
                );
                assert!(
                    reqs[0] <= VALUE_READ_CHUNK_BYTES,
                    "case {name}: initial allocation request {} exceeded 64 KiB",
                    reqs[0]
                );
                assert_eq!(
                    alloc.puts.load(Ordering::SeqCst),
                    1,
                    "case {name}: buffer must be returned to allocator on EOF"
                );
            }

            let ok = client.get("ok", &[]).await.unwrap();
            assert_eq!(ok.value, b"hi", "case {name}");
            assert_eq!(accept_count.load(Ordering::SeqCst), 2, "case {name}");

            client.close();
            server_task.abort();
        }
    }

    #[tokio::test]
    async fn set_and_cas_across_coalesced_cutoff_and_pooled_buffer_caps() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accept_count = Arc::new(AtomicUsize::new(0));
        let srv_accepts = Arc::clone(&accept_count);

        let store: Arc<Mutex<HashMap<String, Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
        let srv_store = Arc::clone(&store);
        let server_task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                srv_accepts.fetch_add(1, Ordering::SeqCst);
                let store = Arc::clone(&srv_store);
                tokio::spawn(async move {
                    let mut reader = tokio::io::BufReader::new(socket);
                    let mut line = Vec::new();
                    loop {
                        line.clear();
                        match reader.read_until(b'\n', &mut line).await {
                            Ok(0) | Err(_) => break,
                            Ok(_) => {
                                let cmd = String::from_utf8_lossy(&line).trim_end().to_string();
                                let parts: Vec<&str> = cmd.split(' ').collect();
                                match parts.first().copied() {
                                    Some("set") | Some("cas") => {
                                        let key = parts[1].to_string();
                                        let len: usize = parts[4].parse().unwrap();
                                        let mut buf = vec![0u8; len + 2];
                                        if reader.read_exact(&mut buf).await.is_err() {
                                            break;
                                        }
                                        assert_eq!(&buf[len..], b"\r\n", "missing CRLF on {cmd}");
                                        buf.truncate(len);
                                        store.lock().insert(key, buf);
                                        let _ = reader.get_mut().write_all(b"STORED\r\n").await;
                                        let _ = reader.get_mut().flush().await;
                                    }
                                    Some("gets") => {
                                        let mut out = Vec::new();
                                        for &k in &parts[1..] {
                                            if let Some(val) = store.lock().get(k).cloned() {
                                                out.extend_from_slice(
                                                    format!("VALUE {k} 0 {} 1\r\n", val.len())
                                                        .as_bytes(),
                                                );
                                                out.extend_from_slice(&val);
                                                out.extend_from_slice(b"\r\n");
                                            }
                                        }
                                        out.extend_from_slice(b"END\r\n");
                                        let _ = reader.get_mut().write_all(&out).await;
                                        let _ = reader.get_mut().flush().await;
                                    }
                                    _ => break,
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
        client.max_idle_conns = 2;

        let val_64k = varying_payload(1, MAX_RETAINED_WRITE_BUF);
        let val_64k_plus_1 = varying_payload(2, MAX_RETAINED_WRITE_BUF + 1);
        let val_short = b"short_after_large".to_vec();

        client
            .set(&Item {
                key: "k64k".to_string(),
                value: val_64k.clone(),
                ..Item::default()
            })
            .await
            .unwrap();
        client
            .compare_and_swap(&Item {
                key: "k64k1".to_string(),
                value: val_64k_plus_1.clone(),
                cas_id: 7,
                ..Item::default()
            })
            .await
            .unwrap();
        client
            .set(&Item {
                key: "kshort".to_string(),
                value: val_short.clone(),
                ..Item::default()
            })
            .await
            .unwrap();

        assert_eq!(client.get("k64k", &[]).await.unwrap().value, val_64k);
        assert_eq!(
            client.get("k64k1", &[]).await.unwrap().value,
            val_64k_plus_1
        );
        assert_eq!(client.get("kshort", &[]).await.unwrap().value, val_short);
        assert_eq!(
            accept_count.load(Ordering::SeqCst),
            1,
            "all ops must reuse one socket"
        );

        // Verify pooled buffers stay within retention caps.
        let shard = client.pick_shard(&addr.to_string());
        let free = shard.free.lock();
        let conns = free.get(&addr.to_string()).unwrap();
        assert_eq!(conns.len(), 1);
        assert!(conns[0].write_buf.capacity() <= MAX_RETAINED_WRITE_BUF);
        assert!(conns[0].line_buf.capacity() <= MAX_RETAINED_LINE_BUF);
        drop(free);

        client.close();
        server_task.abort();
    }

    #[tokio::test]
    async fn single_addr_get_multi_gives_cancellation_precedence_over_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server_task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut reader = tokio::io::BufReader::new(socket);
                    let mut line = Vec::new();
                    let _ = reader.read_until(b'\n', &mut line).await;
                    // Hold open without responding so client read times out.
                    tokio::time::sleep(Duration::from_secs(5)).await;
                });
            }
        });

        let list = Arc::new(ServerList::new());
        list.set_servers(&[addr.to_string()]).unwrap();
        let mut client = Client::unstarted(list, 1);
        client.timeout = Duration::from_millis(80);
        let client = Arc::new(client);

        let keys = vec!["only_key".to_string()];

        // Test get_multi single-server shortcut
        let (ctx1, cancel1) = CacheContext::with_cancel();
        let c1 = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            cancel1.cancel();
        });
        let err1 = client.get_multi(&ctx1, &keys, &[]).await.unwrap_err();
        let _ = c1.await;
        assert!(
            !err1.is_timeout(),
            "get_multi must report cancellation, not timeout: {err1:?}"
        );
        assert!(err1.to_string().contains("context canceled"), "got: {err1}");

        // Test get_multi_values single-server shortcut
        let (ctx2, cancel2) = CacheContext::with_cancel();
        let c2 = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            cancel2.cancel();
        });
        let err2 = client
            .get_multi_values(&ctx2, &keys, &[])
            .await
            .unwrap_err();
        let _ = c2.await;
        assert!(
            !err2.is_timeout(),
            "get_multi_values must report cancellation, not timeout: {err2:?}"
        );
        assert!(err2.to_string().contains("context canceled"), "got: {err2}");

        client.close();
        server_task.abort();
    }
}

#[cfg(test)]
mod group_keys_by_server_tests {
    use super::*;

    #[derive(Debug)]
    struct NamedAddr(String);

    impl NetAddr for NamedAddr {
        fn network(&self) -> &str {
            "tcp"
        }

        fn as_string(&self) -> String {
            self.0.clone()
        }
    }

    /// Hands out a fresh `Arc` on every pick, so grouping cannot rely on pointer identity.
    struct FreshArcSelector;

    impl ServerSelector for FreshArcSelector {
        fn pick_server(&self, key: &str) -> Result<Arc<dyn NetAddr>, MemcacheError> {
            let owner = key.trim_start_matches('k').parse::<usize>().unwrap() % 3;
            Ok(Arc::new(NamedAddr(format!("server-{owner}"))))
        }

        fn each(
            &self,
            _f: &mut dyn FnMut(Arc<dyn NetAddr>) -> Result<(), MemcacheError>,
        ) -> Result<(), MemcacheError> {
            Ok(())
        }
    }

    #[test]
    fn distinct_arcs_naming_one_server_share_a_group() {
        let client = Client::unstarted(Arc::new(FreshArcSelector), 1);
        let keys: Vec<String> = (0..12).map(|i| format!("k{i}")).collect();
        let groups = client.group_keys_by_server(&keys).unwrap();

        let got: Vec<(String, Vec<&str>)> = groups
            .iter()
            .map(|(addr, keys)| (addr.as_string(), keys.clone()))
            .collect();
        assert_eq!(
            got,
            vec![
                ("server-0".to_string(), vec!["k0", "k3", "k6", "k9"]),
                ("server-1".to_string(), vec!["k1", "k4", "k7", "k10"]),
                ("server-2".to_string(), vec!["k2", "k5", "k8", "k11"]),
            ]
        );
    }

    #[test]
    fn illegal_keys_are_rejected_before_any_grouping() {
        let client = Client::unstarted(Arc::new(FreshArcSelector), 1);
        let keys = vec!["k0".to_string(), "bad key".to_string()];
        assert!(matches!(
            client.group_keys_by_server(&keys),
            Err(MemcacheError::MalformedKey)
        ));
    }
}

#[cfg(test)]
mod server_list_tests {
    use super::*;

    #[test]
    fn server_list_reconfiguration_updates_single_server_and_routing() {
        let list = ServerList::new();
        assert!(list.single_server().is_none());

        list.set_servers(&["127.0.0.1:11211".to_string()]).unwrap();
        assert_eq!(list.single_server().unwrap().as_string(), "127.0.0.1:11211");
        assert_eq!(
            list.pick_server("key").unwrap().as_string(),
            "127.0.0.1:11211"
        );

        list.set_servers(&["127.0.0.1:11211".to_string(), "127.0.0.1:11212".to_string()])
            .unwrap();
        assert!(list.single_server().is_none());
        let mut key_a = None;
        let mut key_b = None;
        for i in 0..1000 {
            let key = format!("key-{i}");
            let picked = list.pick_server(&key).unwrap().as_string();
            match picked.as_str() {
                "127.0.0.1:11211" => {
                    key_a.get_or_insert(key);
                }
                "127.0.0.1:11212" => {
                    key_b.get_or_insert(key);
                }
                other => panic!("unexpected server {other}"),
            }
            if key_a.is_some() && key_b.is_some() {
                break;
            }
        }
        let key_a = key_a.expect("no key routed to 127.0.0.1:11211");
        let key_b = key_b.expect("no key routed to 127.0.0.1:11212");
        assert_eq!(
            list.pick_server(&key_a).unwrap().as_string(),
            "127.0.0.1:11211"
        );
        assert_eq!(
            list.pick_server(&key_b).unwrap().as_string(),
            "127.0.0.1:11212"
        );

        list.set_servers(&["127.0.0.1:11212".to_string()]).unwrap();
        assert_eq!(list.single_server().unwrap().as_string(), "127.0.0.1:11212");
        assert_eq!(
            list.pick_server("key").unwrap().as_string(),
            "127.0.0.1:11212"
        );

        list.set_servers(&[]).unwrap();
        assert!(list.single_server().is_none());
        assert!(matches!(
            list.pick_server("key"),
            Err(MemcacheError::NoServers)
        ));
    }

    #[derive(Debug)]
    struct CancelOnSingleServer {
        cancel: crate::cache::CancelHandle,
        addr: Arc<dyn NetAddr>,
    }

    impl ServerSelector for CancelOnSingleServer {
        fn pick_server(&self, _key: &str) -> Result<Arc<dyn NetAddr>, MemcacheError> {
            Ok(Arc::clone(&self.addr))
        }

        fn single_server(&self) -> Option<Arc<dyn NetAddr>> {
            self.cancel.cancel();
            Some(Arc::clone(&self.addr))
        }

        fn each(
            &self,
            f: &mut dyn FnMut(Arc<dyn NetAddr>) -> Result<(), MemcacheError>,
        ) -> Result<(), MemcacheError> {
            f(Arc::clone(&self.addr))
        }
    }

    fn cancel_on_single_server_client() -> (Client, CacheContext) {
        let (ctx, cancel) = CacheContext::with_cancel();
        let selector = Arc::new(CancelOnSingleServer {
            cancel,
            addr: Arc::new(StaticAddr {
                network: "tcp".to_string(),
                addr: "127.0.0.1:11211".to_string(),
            }),
        });
        (Client::unstarted(selector, 1), ctx)
    }

    #[tokio::test]
    async fn empty_single_server_gets_still_check_cancellation() {
        let (client, ctx) = cancel_on_single_server_client();
        let err = client.get_multi(&ctx, &[], &[]).await.unwrap_err();
        assert_eq!(
            err,
            MemcacheError::Other("memcache GetMulti: context canceled".to_string())
        );

        let (client, ctx) = cancel_on_single_server_client();
        let err = client
            .get_multi_value_pairs(&ctx, &[], &[])
            .await
            .unwrap_err();
        assert_eq!(
            err,
            MemcacheError::Other("memcache GetMulti: context canceled".to_string())
        );
    }
}

#[cfg(test)]
mod perf_w5a_bench;

#[cfg(test)]
mod perf_w6e_header_tests;

#[cfg(test)]
mod perf_w8_sg2_prefixed_tests;
