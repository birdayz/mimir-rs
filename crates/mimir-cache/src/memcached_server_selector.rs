//! Memcached server selection (jump hash + natural sort).
//!
//! Ported from github.com/grafana/dskit/cache/memcached_server_selector.go.

use std::sync::Arc;

use parking_lot::RwLock;

use crate::jump_hash::jump_hash;
use crate::memcache::{resolve_servers, MemcacheError, NetAddr, ServerSelector};

/// Go `MemcachedJumpHashSelector`.
#[derive(Debug, Default)]
pub struct MemcachedJumpHashSelector {
    addrs: RwLock<Vec<Arc<dyn NetAddr>>>,
}

impl MemcachedJumpHashSelector {
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `SetServers`: natural-sorts a copy, resolves all addresses, then
    /// atomically replaces the server list.
    pub fn set_servers(&self, servers: &[String]) -> Result<(), MemcacheError> {
        let mut sorted = servers.to_vec();
        nat_sort(&mut sorted);
        let addrs = resolve_servers(&sorted)?;
        *self.addrs.write() = addrs;
        Ok(())
    }

    pub fn addrs(&self) -> Vec<Arc<dyn NetAddr>> {
        self.addrs.read().clone()
    }

    /// Returns the only server when exactly one is configured.
    pub fn single_server(&self) -> Option<Arc<dyn NetAddr>> {
        let addrs = self.addrs.read();
        if addrs.len() == 1 {
            Some(Arc::clone(&addrs[0]))
        } else {
            None
        }
    }
}

impl ServerSelector for MemcachedJumpHashSelector {
    fn pick_server(&self, key: &str) -> Result<Arc<dyn NetAddr>, MemcacheError> {
        let addrs = self.addrs.read();
        if addrs.is_empty() {
            return Err(MemcacheError::NoServers);
        }
        if addrs.len() == 1 {
            return Ok(Arc::clone(&addrs[0]));
        }
        let hash = xxhash_rust::xxh64::xxh64(key.as_bytes(), 0);
        let idx = jump_hash(hash, addrs.len() as i32) as usize;
        Ok(Arc::clone(&addrs[idx]))
    }

    fn single_server(&self) -> Option<Arc<dyn NetAddr>> {
        Self::single_server(self)
    }

    fn each(
        &self,
        f: &mut dyn FnMut(Arc<dyn NetAddr>) -> Result<(), MemcacheError>,
    ) -> Result<(), MemcacheError> {
        let addrs = self.addrs.read().clone();
        for addr in addrs {
            f(addr)?;
        }
        Ok(())
    }
}

/// `MemcachedAddr` alias used by callers that want a concrete type.
pub type MemcachedAddr = Arc<dyn NetAddr>;

/// `natsort.Sort` from github.com/facette/natsort.
pub fn nat_sort(values: &mut [String]) {
    values.sort_by(|a, b| {
        if nat_compare(a, b) {
            std::cmp::Ordering::Less
        } else if nat_compare(b, a) {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    });
}

fn chunkify(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let bytes = s.as_bytes();
    let mut start = 0;
    let mut in_digits = bytes.first().is_some_and(u8::is_ascii_digit);
    for (i, b) in bytes.iter().enumerate() {
        let digit = b.is_ascii_digit();
        if digit != in_digits {
            out.push(&s[start..i]);
            start = i;
            in_digits = digit;
        }
    }
    if start < s.len() {
        out.push(&s[start..]);
    }
    out
}

fn nat_compare(a: &str, b: &str) -> bool {
    let chunks_a = chunkify(a);
    let chunks_b = chunkify(b);
    for (i, chunk_a) in chunks_a.iter().enumerate() {
        if i >= chunks_b.len() {
            return false;
        }
        let chunk_b = chunks_b[i];
        let a_int = chunk_a.parse::<i64>();
        let b_int = chunk_b.parse::<i64>();
        if let (Ok(a_int), Ok(b_int)) = (a_int, b_int) {
            if a_int == b_int {
                if i == chunks_a.len() - 1 {
                    return true;
                }
                if i == chunks_b.len() - 1 {
                    return false;
                }
                continue;
            }
            return a_int < b_int;
        }
        if *chunk_a == chunk_b {
            if i == chunks_a.len() - 1 {
                return true;
            }
            if i == chunks_b.len() - 1 {
                return false;
            }
            continue;
        }
        return *chunk_a < chunk_b;
    }
    false
}
