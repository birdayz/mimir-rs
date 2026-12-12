//! Snapshot persistence format for the usage tracker store.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker_store_snapshot.go

use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::clock::{are_in_valid_span_to_compare_minutes, to_minutes, Minutes};
use crate::tenantshard::{is_power_of_two, MAX_NUM_SHARDS};
use crate::tracker_store::{TrackedTenant, TrackerStore};

pub const SNAPSHOT_ENCODING_VERSION_V1: u8 = 1;
pub const SNAPSHOT_ENCODING_VERSION_V2: u8 = 2;
pub const SNAPSHOT_ENCODING_VERSION: u8 = SNAPSHOT_ENCODING_VERSION_V2;
pub const LEGACY_SNAPSHOT_NUM_SHARDS: i32 = 16;
pub const SNAPSHOT_SERIES_SIZE: usize = 9;
pub const LOAD_SNAPSHOT_BATCH_SIZE: usize = 16 << 10;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RefTimestamp {
    pub reference: u64,
    pub timestamp: Minutes,
}

fn unix_secs(t: SystemTime) -> u64 {
    t.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
}

fn from_unix_secs(s: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(s)
}

fn put_uvarint(buf: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        buf.push((v as u8) | 0x80);
        v >>= 7;
    }
    buf.push(v as u8);
}

fn put_uvarint_str(buf: &mut Vec<u8>, s: &str) {
    put_uvarint(buf, s.len() as u64);
    buf.extend_from_slice(s.as_bytes());
}

struct Decbuf<'a> {
    b: &'a [u8],
    err: Option<String>,
}

impl<'a> Decbuf<'a> {
    fn new(b: &'a [u8]) -> Self {
        Decbuf { b, err: None }
    }
    fn byte(&mut self) -> u8 {
        if self.b.is_empty() {
            if self.err.is_none() {
                self.err = Some("unexpected EOF".to_string());
            }
            return 0;
        }
        let v = self.b[0];
        self.b = &self.b[1..];
        v
    }
    fn uvarint64(&mut self) -> u64 {
        let mut v = 0u64;
        for i in 0..10 {
            if self.b.is_empty() {
                if self.err.is_none() {
                    self.err = Some("unexpected EOF".to_string());
                }
                return 0;
            }
            let b = self.b[0];
            self.b = &self.b[1..];
            if i == 9 && b > 1 {
                if self.err.is_none() {
                    self.err = Some("uvarint overflow".to_string());
                }
                return 0;
            }
            if b < 0x80 {
                return v | (u64::from(b) << (7 * i));
            }
            v |= u64::from(b & 0x7f) << (7 * i);
        }
        if self.err.is_none() {
            self.err = Some("uvarint overflow".to_string());
        }
        0
    }
    fn uvarint_str(&mut self) -> String {
        let len = self.uvarint64() as usize;
        if self.err.is_some() {
            return String::new();
        }
        if self.b.len() < len {
            self.err = Some("unexpected EOF".to_string());
            return String::new();
        }
        let s = String::from_utf8_lossy(&self.b[..len]).into_owned();
        self.b = &self.b[len..];
        s
    }
    fn be64(&mut self) -> u64 {
        if self.b.len() < 8 {
            if self.err.is_none() {
                self.err = Some("unexpected EOF".to_string());
            }
            return 0;
        }
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&self.b[..8]);
        self.b = &self.b[8..];
        u64::from_be_bytes(bytes)
    }
    fn err(&self) -> Option<String> {
        self.err.clone()
    }
}

/// Encodes `v` as a uvarint that fills `b`, which must be MaxVarintLen64 bytes.
pub fn put_padded_uvarint(b: &mut [u8], mut v: u64) {
    let last = b.len() - 1;
    for slot in b.iter_mut().take(last) {
        *slot = (v as u8) | 0x80;
        v >>= 7;
    }
    b[last] = v as u8;
}

impl TrackerStore {
    pub fn snapshot(&self, shard: u8, now: SystemTime, mut buf: Vec<u8>) -> Vec<u8> {
        let cloned_tenants: Vec<(String, _)> = {
            let inner = self.inner_read();
            inner
                .tenants
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect()
        };
        buf.clear();
        buf.push(SNAPSHOT_ENCODING_VERSION);
        put_uvarint(&mut buf, self.num_shards as u64);
        buf.push(shard);
        buf.extend_from_slice(&unix_secs(now).to_be_bytes());
        put_uvarint(&mut buf, cloned_tenants.len() as u64);
        for (tenant_id, tenant) in cloned_tenants {
            put_uvarint_str(&mut buf, &tenant_id);
            let tenant_guard = tenant.read();
            let m = &tenant_guard.shards[shard as usize];
            let count_at = buf.len();
            buf.extend_from_slice(&[0u8; 10]);
            let resident = m.stats().resident as usize;
            buf.reserve(resident * SNAPSHOT_SERIES_SIZE);
            let mut count = 0u64;
            m.iterate(&mut |reference, ts| {
                buf.extend_from_slice(&reference.to_be_bytes());
                buf.push(ts.0);
                count += 1;
            });
            drop(tenant_guard);
            let mut count_buf = [0u8; 10];
            put_padded_uvarint(&mut count_buf, count);
            buf[count_at..count_at + 10].copy_from_slice(&count_buf);
        }
        buf
    }

    pub fn load_snapshots(
        &self,
        shard_snapshots: &[Vec<u8>],
        now: SystemTime,
    ) -> Result<(), String> {
        for snapshot in shard_snapshots {
            self.load_snapshot(snapshot, now)?;
        }
        Ok(())
    }

    pub fn load_snapshot(&self, data: &[u8], now: SystemTime) -> Result<(), String> {
        let mut snapshot = Decbuf::new(data);
        let version = snapshot.byte();
        if let Some(err) = snapshot.err() {
            return Err(format!("invalid snapshot format, expected version: {err}"));
        }
        let snapshot_num_shards: u64 = match version {
            SNAPSHOT_ENCODING_VERSION_V1 => LEGACY_SNAPSHOT_NUM_SHARDS as u64,
            SNAPSHOT_ENCODING_VERSION_V2 => {
                let n = snapshot.uvarint64();
                if let Some(err) = snapshot.err() {
                    return Err(format!(
                        "invalid snapshot format, shard count expected: {err}"
                    ));
                }
                if n > MAX_NUM_SHARDS as u64 || !is_power_of_two(n as i32) {
                    return Err(format!(
                        "invalid snapshot format, shard count {n} is not a power of 2 between 1 and {MAX_NUM_SHARDS}"
                    ));
                }
                n
            }
            _ => return Err(format!("unexpected snapshot version {version}")),
        };
        let shard = snapshot.byte();
        if let Some(err) = snapshot.err() {
            return Err(format!("invalid snapshot format, shard expected: {err}"));
        }
        if u64::from(shard) >= snapshot_num_shards {
            return Err(format!(
                "invalid snapshot format, shard {shard} out of bounds"
            ));
        }
        if snapshot_num_shards != self.num_shards as u64 {
            tracing::debug!(
                shard,
                snapshot_shards = snapshot_num_shards,
                configured_shards = self.num_shards,
                "re-sharding snapshot written with a different shard count"
            );
        }
        let snapshot_time = from_unix_secs(snapshot.be64());
        if let Some(err) = snapshot.err() {
            return Err(format!("invalid snapshot format, time expected: {err}"));
        }
        if !are_in_valid_span_to_compare_minutes(now, snapshot_time) {
            return Err(format!(
                "snapshot is too old, snapshot time is {snapshot_time:?}, now is {now:?}"
            ));
        }
        let tenants_len = snapshot.uvarint64();
        if let Some(err) = snapshot.err() {
            return Err(format!(
                "invalid snapshot format, expected tenants len: {err}"
            ));
        }
        let expiration_watermark = to_minutes(now - self.idle_timeout);
        let shard_mask = self.shard_mask();
        let first_shard = u64::from(shard) & shard_mask;
        let passes = (self.num_shards as u64 / snapshot_num_shards).max(1);

        for i in 0..tenants_len {
            let tenant_id = snapshot.uvarint_str();
            if let Some(err) = snapshot.err() {
                return Err(format!("failed to read tenant ID {i}: {err}"));
            }
            let series_len = snapshot.uvarint64() as usize;
            if let Some(err) = snapshot.err() {
                return Err(format!("failed to read series len: {err}"));
            }
            let mut refs = Vec::with_capacity(series_len);
            for i in 0..series_len {
                let s = snapshot.be64();
                if let Some(err) = snapshot.err() {
                    return Err(format!("failed to read series ref {i}: {err}"));
                }
                let snapshot_ts = Minutes(snapshot.byte());
                if let Some(err) = snapshot.err() {
                    return Err(format!("failed to read series timestamp {i}: {err}"));
                }
                if expiration_watermark.greater_than(snapshot_ts) {
                    continue;
                }
                refs.push(RefTimestamp {
                    reference: s,
                    timestamp: snapshot_ts,
                });
            }
            if crate::usagetrackerpb::validate_tenant_id(&tenant_id).is_err() {
                tracing::warn!(tenant = ?tenant_id, "skipping snapshot data for invalid tenant ID");
                continue;
            }
            let tenant_lock = self.get_or_create_tenant(&tenant_id);
            let tenant = tenant_lock.read();
            let mut s = first_shard;
            while s < self.num_shards as u64 {
                self.load_snapshot_series(
                    &tenant,
                    s as u8,
                    &refs,
                    shard_mask,
                    refs.len() / passes as usize,
                );
                s += snapshot_num_shards;
            }
        }
        Ok(())
    }

    pub fn load_snapshot_series(
        &self,
        tenant: &TrackedTenant,
        shard: u8,
        refs: &[RefTimestamp],
        shard_mask: u64,
        capacity: usize,
    ) {
        let m = &tenant.shards[shard as usize];
        m.ensure_capacity(capacity as u32);
        if m.count() == 0 {
            let mut loaded = 0u64;
            m.with_lock(&mut |m| {
                for r in refs {
                    if r.reference & shard_mask == u64::from(shard) {
                        m.load(r.reference, r.timestamp);
                        loaded += 1;
                    }
                }
            });
            tenant.series.fetch_add(loaded, Ordering::Relaxed);
            return;
        }
        let mut start = 0;
        while start < refs.len() {
            let end = (start + LOAD_SNAPSHOT_BATCH_SIZE).min(refs.len());
            m.with_lock(&mut |m| {
                for r in &refs[start..end] {
                    if r.reference & shard_mask == u64::from(shard) {
                        let _ = m.put(r.reference, r.timestamp, Some(&tenant.series), None, false);
                    }
                }
            });
            start = end;
        }
    }
}
