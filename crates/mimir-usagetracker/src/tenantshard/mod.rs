// Ported from github.com/grafana/mimir/pkg/usagetracker/tenantshard/tenantshard.go

//! Per-tenant shard maps holding series hashes and their last-seen minute.
//!
//! The only implementation is v2, which keeps one spillmark per group for the
//! series that idle-series cleanup removes, so cleanup never writes to the keys
//! array.

use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use serde::Serialize;

use crate::clock::Minutes;

pub mod v2;

/// Default number of shards used by the tracker store per tenant.
pub const DEFAULT_NUM_SHARDS: i32 = 16;

/// Maximum number of shards allowed per tenant.
///
/// The shard index is stored as a single byte in snapshots, and the tracker
/// store picks a shard by masking a hash, so it must fit in [0, 256) and be a
/// power of 2.
pub const MAX_NUM_SHARDS: i32 = 256;

/// The implementation used unless it is configured otherwise.
pub const DEFAULT_IMPL_VERSION: i32 = 2;

/// A point-in-time snapshot of a Map's internal counters, used for debugging.
///
/// Counters that don't apply to the implementation in use are zero.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct Stats {
    /// Number of elements held in the map.
    pub resident: u32,
    /// Number of groups that spilled to the next one(s).
    pub spilled: u32,
    /// Resident count that triggers a rehash when reached.
    pub limit: u32,
    /// Number of groups, i.e. the (identical) length of the index, keys and
    /// data arrays.
    pub length: usize,
    /// Number of rehashes since the Map was created.
    pub rehashes: u32,
}

/// Operations available while holding the map lock.
///
/// Implementations are not internally synchronized: the caller holds the map
/// lock for the whole sequence of calls.
pub trait MapAccess {
    /// Inserts key and value into the map.
    ///
    /// series is incremented if it's not nil and it's below limit, unless track
    /// is false. If track is false, then the value is only updated if it's
    /// greater than the current value.
    fn put(
        &mut self,
        key: u64,
        value: Minutes,
        series: Option<&AtomicU64>,
        limit: Option<&AtomicU64>,
        track: bool,
    ) -> (bool, bool);

    /// Inserts key and value without checking whether key already exists.
    ///
    /// No limits are checked, and the series count should be incremented by
    /// the caller.
    fn load(&mut self, key: u64, value: Minutes);

    /// Returns the number of series in the map.
    fn count(&self) -> usize;

    /// Removes the series that were last seen at or before watermark, and
    /// returns how many were removed. limit is the tenant-wide series limit,
    /// and may be nil.
    fn cleanup(&mut self, watermark: Minutes, limit: Option<&AtomicU64>) -> usize;

    /// Makes sure that the map can store n elements without growing.
    fn ensure_capacity(&mut self, n: u32);
}

/// Stores the last time each series of one tenant shard was seen.
///
/// The map owns a parking_lot mutex. lock() returns a guard exposing the
/// MapAccess operations; callers hold it for as long as they access the map.
/// unlock() is provided for symmetry: dropping the guard releases the lock,
/// so a standalone lock()/unlock() pair also works. Iterate takes the lock
/// itself, a few groups at a time.
pub trait Map: Send + Sync {
    /// Locks the map and returns access to it. The lock is released when the
    /// returned guard is dropped.
    fn lock(&self) -> Box<dyn MapAccess + '_>;

    /// Releases the lock. Guard-based locking releases on drop, so this is a
    /// no-op that exists to mirror the Go Locker interface.
    fn unlock(&self) {}

    /// Inserts key and value into the map. Returns (created, rejected).
    fn put(
        &self,
        key: u64,
        value: Minutes,
        series: Option<&AtomicU64>,
        limit: Option<&AtomicU64>,
        track: bool,
    ) -> (bool, bool) {
        self.lock().put(key, value, series, limit, track)
    }

    /// Inserts key and value without checking whether key already exists.
    fn load(&self, key: u64, value: Minutes) {
        self.lock().load(key, value);
    }

    /// Returns the number of series in the map.
    fn count(&self) -> usize {
        self.lock().count()
    }

    /// Removes the series that were last seen at or before watermark, and
    /// returns how many were removed.
    fn cleanup(&self, watermark: Minutes, limit: Option<&AtomicU64>) -> usize {
        self.lock().cleanup(watermark, limit)
    }

    /// Makes sure that the map can store n elements without growing.
    fn ensure_capacity(&self, n: u32) {
        self.lock().ensure_capacity(n);
    }

    /// Calls yield for every series in the map. The caller must NOT hold the
    /// lock: Iterate takes it for a few groups at a time, and calls yield with
    /// the lock released. A series put or removed while Iterate runs may or
    /// may not be yielded.
    fn iterate(&self, yield_fn: &mut dyn FnMut(u64, Minutes));

    /// Returns a snapshot of the map's internal counters.
    fn stats(&self) -> Stats;

    /// Runs f while holding the lock. Convenience wrapper around lock().
    fn with_lock(&self, f: &mut dyn FnMut(&mut dyn MapAccess)) {
        let mut guard = self.lock();
        f(&mut *guard);
    }

    /// Runs f while holding the lock, for read-only access.
    fn with_lock_read(&self, f: &mut dyn FnMut(&dyn MapAccess)) {
        let guard = self.lock();
        f(&*guard);
    }
}

struct V2Map(Arc<v2::Map>);

struct V2Guard<'a>(parking_lot::MutexGuard<'a, v2::MapInner>);

impl MapAccess for V2Guard<'_> {
    fn put(
        &mut self,
        key: u64,
        value: Minutes,
        series: Option<&AtomicU64>,
        limit: Option<&AtomicU64>,
        track: bool,
    ) -> (bool, bool) {
        self.0.put(key, value, series, limit, track)
    }

    fn load(&mut self, key: u64, value: Minutes) {
        self.0.load(key, value);
    }

    fn count(&self) -> usize {
        self.0.count()
    }

    fn cleanup(&mut self, watermark: Minutes, limit: Option<&AtomicU64>) -> usize {
        self.0.cleanup(watermark, limit)
    }

    fn ensure_capacity(&mut self, n: u32) {
        self.0.ensure_capacity(n);
    }
}

impl Map for V2Map {
    fn lock(&self) -> Box<dyn MapAccess + '_> {
        Box::new(V2Guard(self.0.inner.lock()))
    }

    fn iterate(&self, yield_fn: &mut dyn FnMut(u64, Minutes)) {
        self.0.iterate(yield_fn);
    }

    fn stats(&self) -> Stats {
        self.0.stats()
    }
}

/// Creates the per-tenant shard maps of one implementation.
///
/// It also carries the number of shards each tenant is split into: the maps
/// derive their per-shard target size from the tenant-wide series limit, so
/// they need to know how many ways that limit is split.
#[derive(Clone, Debug)]
pub struct Factory {
    num_shards: i32,
    version: i32,
}

impl Factory {
    /// Returns a Factory that builds maps of the given implementation
    /// version, for tenants split into num_shards shards.
    pub fn new(version: i32, num_shards: i32) -> Result<Factory, String> {
        if !is_power_of_two(num_shards) || num_shards > MAX_NUM_SHARDS {
            return Err(format!(
                "invalid number of tenant shards {num_shards}, must be a power of 2 between 1 and {MAX_NUM_SHARDS}"
            ));
        }
        if version != 2 {
            return Err(format!(
                "unsupported tenant shard map implementation version {version}, the only supported version is 2"
            ));
        }
        Ok(Factory {
            num_shards,
            version,
        })
    }

    /// Creates a Map with capacity for size elements.
    pub fn new_map(&self, size: u32) -> Arc<dyn Map> {
        Arc::new(V2Map(Arc::new(v2::Map::new(size, self.num_shards as u32))))
    }

    /// The number of shards each tenant's series are split into.
    pub fn num_shards(&self) -> i32 {
        self.num_shards
    }

    pub fn version(&self) -> i32 {
        self.version
    }
}

/// Returns a Factory that builds maps of the given implementation version.
pub fn new_factory(version: i32, num_shards: i32) -> Result<Factory, String> {
    Factory::new(version, num_shards)
}

/// Local copy of the usagetracker helper: this package can't import the one
/// that validates the configuration, because that package imports this one.
pub fn is_power_of_two(n: i32) -> bool {
    n > 0 && n & (n - 1) == 0
}
