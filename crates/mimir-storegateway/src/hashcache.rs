//! Ported from github.com/prometheus/prometheus/tsdb/hashcache/series_hash_cache.go

use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::{Mutex, RwLock};

pub const NUM_GENERATIONS: usize = 4;
pub const APPROX_BYTES_PER_ENTRY: u64 = 36;

const HASH_MULTIPLIER: u64 = 0x9E37_79B9_7F4A_7C15;
const MAX_TLS_SCRATCH_CAP: usize = 1024 * 1024;
const DELTA_COMPACTION_MIN: usize = 4096;

thread_local! {
    static FILTER_STATE_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
    #[cfg(test)]
    static TEST_LOOKUP_HOOK: RefCell<Option<Box<dyn FnOnce()>>> = const { RefCell::new(None) };
}

#[cfg(test)]
pub(crate) fn set_test_lookup_hook(hook: impl FnOnce() + 'static) {
    TEST_LOOKUP_HOOK.with(|slot| *slot.borrow_mut() = Some(Box::new(hook)));
}

#[cfg(test)]
fn run_test_lookup_hook() {
    TEST_LOOKUP_HOOK.with(|slot| {
        if let Some(hook) = slot.borrow_mut().take() {
            hook();
        }
    });
}

#[derive(Debug, Default)]
struct FxU64Hasher(u64);

impl Hasher for FxU64Hasher {
    #[inline(always)]
    fn finish(&self) -> u64 {
        self.0
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.0 = (self.0.rotate_left(5) ^ u64::from(byte)).wrapping_mul(HASH_MULTIPLIER);
        }
    }

    #[inline(always)]
    fn write_u64(&mut self, value: u64) {
        let x = value.wrapping_mul(HASH_MULTIPLIER);
        self.0 = x ^ (x >> 32);
    }
}

type BatchDedupMap = HashMap<u64, (u64, usize), BuildHasherDefault<FxU64Hasher>>;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct BlockCacheKey {
    user_id: String,
    block_id: String,
}

type SortedBase = Arc<[(u64, u64)]>;
type SortedDelta = Arc<Vec<(u64, u64)>>;

#[derive(Clone, Debug)]
struct MutableSorted {
    base: SortedBase,
    delta: SortedDelta,
}

impl MutableSorted {
    fn new() -> Self {
        Self {
            base: empty_base(),
            delta: empty_delta(),
        }
    }

    #[inline]
    fn get(&self, series_id: u64) -> Option<u64> {
        let mut pos = 0usize;
        let mut prev = 0u64;
        if let Some(hash) = sorted_cursor_get(&self.delta, &mut pos, &mut prev, series_id) {
            return Some(hash);
        }
        let mut pos = 0usize;
        let mut prev = 0u64;
        sorted_cursor_get(&self.base, &mut pos, &mut prev, series_id)
    }
}

#[derive(Clone, Copy)]
enum SeriesLookup<'a> {
    Mutable(&'a MutableSorted),
    Sorted(&'a [(u64, u64)]),
}

#[derive(Debug)]
struct BlockCacheGeneration {
    mutable: RwLock<Option<MutableSorted>>,
    write_lock: Mutex<()>,
    frozen: OnceLock<SortedBase>,
    length: Arc<AtomicU64>,
}

#[inline]
fn empty_base() -> SortedBase {
    Arc::from(Vec::new().into_boxed_slice())
}

#[inline]
fn empty_delta() -> SortedDelta {
    Arc::new(Vec::new())
}

/// Merges two sorted, internally unique runs. Entries in the newer run win on equal IDs.
fn merge_runs(older: &[(u64, u64)], newer: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut out = Vec::with_capacity(older.len() + newer.len());
    let mut older_idx = 0usize;
    let mut newer_idx = 0usize;
    while older_idx < older.len() && newer_idx < newer.len() {
        let old = older[older_idx];
        let new = newer[newer_idx];
        match old.0.cmp(&new.0) {
            std::cmp::Ordering::Less => {
                out.push(old);
                older_idx += 1;
            }
            std::cmp::Ordering::Greater => {
                out.push(new);
                newer_idx += 1;
            }
            std::cmp::Ordering::Equal => {
                out.push(new);
                older_idx += 1;
                newer_idx += 1;
            }
        }
    }
    out.extend_from_slice(&older[older_idx..]);
    out.extend_from_slice(&newer[newer_idx..]);
    out
}

#[inline]
fn run_contains(entries: &[(u64, u64)], series_id: u64) -> bool {
    entries
        .binary_search_by_key(&series_id, |&(id, _)| id)
        .is_ok()
}

impl BlockCacheGeneration {
    fn new(length: Arc<AtomicU64>) -> Self {
        Self {
            mutable: RwLock::new(Some(MutableSorted::new())),
            write_lock: Mutex::new(()),
            frozen: OnceLock::new(),
            length,
        }
    }

    fn freeze(&self) {
        let _writer = self.write_lock.lock();
        if self.frozen.get().is_some() {
            return;
        }
        let Some(snapshot) = self.mutable.read().clone() else {
            return;
        };
        let entries: SortedBase = if snapshot.delta.is_empty() {
            Arc::clone(&snapshot.base)
        } else {
            Arc::from(merge_runs(&snapshot.base, &snapshot.delta))
        };
        let mut guard = self.mutable.write();
        let _ = self.frozen.set(entries);
        *guard = None;
    }

    #[cfg(test)]
    fn frozen_lookup(&self) -> Option<SeriesLookup<'_>> {
        self.frozen
            .get()
            .map(|entries| SeriesLookup::Sorted(entries))
    }

    #[inline]
    fn with_lookup_or<R>(&self, default: R, f: impl FnOnce(SeriesLookup<'_>) -> R) -> R {
        if let Some(entries) = self.frozen.get() {
            return f(SeriesLookup::Sorted(entries));
        }
        #[cfg(test)]
        run_test_lookup_hook();
        let guard = self.mutable.read();
        if let Some(mutable) = guard.as_ref() {
            let snapshot = mutable.clone();
            drop(guard);
            return f(SeriesLookup::Mutable(&snapshot));
        }
        drop(guard);
        match self.frozen.get() {
            Some(entries) => f(SeriesLookup::Sorted(entries)),
            None => default,
        }
    }

    #[inline]
    fn fetch(&self, series_id: u64) -> Option<u64> {
        self.with_lookup_or(None, |lookup| match lookup {
            SeriesLookup::Mutable(mutable) => mutable.get(series_id),
            SeriesLookup::Sorted(entries) => {
                let mut pos = 0usize;
                let mut prev = 0u64;
                sorted_cursor_get(entries, &mut pos, &mut prev, series_id)
            }
        })
    }

    fn insert(&self, series_id: u64, hash: u64, max_entries: u64) {
        if self.frozen.get().is_some() {
            return;
        }
        let _writer = self.write_lock.lock();
        if self.frozen.get().is_some() {
            return;
        }
        let Some(current) = self.mutable.read().clone() else {
            return;
        };
        if let Ok(index) = current
            .delta
            .binary_search_by_key(&series_id, |&(id, _)| id)
        {
            let mut delta = current.delta;
            Arc::make_mut(&mut delta)[index].1 = hash;
            self.publish(current.base, delta);
            return;
        }
        let is_new = !run_contains(&current.base, series_id);
        if is_new && !self.try_admit(max_entries) {
            return;
        }
        let mut delta = current.delta;
        let delta_vec = Arc::make_mut(&mut delta);
        let index = delta_vec.partition_point(|&(id, _)| id < series_id);
        delta_vec.insert(index, (series_id, hash));
        self.compact_and_publish(current.base, delta);
    }

    fn try_admit(&self, max_entries: u64) -> bool {
        let mut length = self.length.load(Ordering::Acquire);
        loop {
            if length >= max_entries {
                return false;
            }
            match self.length.compare_exchange_weak(
                length,
                length + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return true,
                Err(actual) => length = actual,
            }
        }
    }

    fn compact_and_publish(&self, base: SortedBase, delta: SortedDelta) {
        let compact_threshold = DELTA_COMPACTION_MIN.max(base.len() / 8);
        let (base, delta) = if delta.len() > compact_threshold {
            (Arc::from(merge_runs(&base, &delta)), empty_delta())
        } else {
            (base, delta)
        };
        if let Some(mutable) = self.mutable.write().as_mut() {
            *mutable = MutableSorted { base, delta };
        } else {
            self.length.fetch_sub(1, Ordering::AcqRel);
        }
    }

    fn publish(&self, base: SortedBase, delta: SortedDelta) {
        if let Some(mutable) = self.mutable.write().as_mut() {
            *mutable = MutableSorted { base, delta };
        }
    }

    /// Inserts every entry with last-write-wins semantics. New IDs are charged against the
    /// generation budget; updating an ID already in either run is free.
    fn insert_many(&self, entries: &[(u64, u64)], max_entries: u64) {
        if entries.is_empty() || self.frozen.get().is_some() {
            return;
        }

        // Keep the first occurrence for budget admission order and the last value for the
        // final write, matching the previous hash-map implementation.
        let mut dedup = BatchDedupMap::with_capacity_and_hasher(
            entries.len(),
            BuildHasherDefault::<FxU64Hasher>::default(),
        );
        for (index, &(series_id, hash)) in entries.iter().enumerate() {
            match dedup.get_mut(&series_id) {
                Some(slot) => slot.0 = hash,
                None => {
                    dedup.insert(series_id, (hash, index));
                }
            }
        }
        let mut batch: Vec<(u64, u64, usize)> = dedup
            .into_iter()
            .map(|(series_id, (hash, index))| (series_id, hash, index))
            .collect();
        batch.sort_unstable_by_key(|&(_, _, index)| index);

        let _writer = self.write_lock.lock();
        if self.frozen.get().is_some() {
            return;
        }
        let Some(current) = self.mutable.read().clone() else {
            return;
        };

        let mut incoming = Vec::with_capacity(batch.len());
        let mut new_candidates = Vec::new();
        for &(series_id, hash, _) in &batch {
            if run_contains(&current.delta, series_id) || run_contains(&current.base, series_id) {
                incoming.push((series_id, hash));
            } else {
                new_candidates.push((series_id, hash));
            }
        }

        let mut admitted = 0u64;
        for &(series_id, hash) in &new_candidates {
            let mut length = self.length.load(Ordering::Acquire);
            let admitted_id = loop {
                if length >= max_entries {
                    break false;
                }
                match self.length.compare_exchange_weak(
                    length,
                    length + 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => break true,
                    Err(actual) => length = actual,
                }
            };
            if admitted_id {
                incoming.push((series_id, hash));
                admitted += 1;
            }
        }
        if incoming.is_empty() {
            return;
        }
        incoming.sort_unstable_by_key(|&(series_id, _)| series_id);

        let merged_delta = merge_runs(&current.delta, &incoming);
        let compact_threshold = DELTA_COMPACTION_MIN.max(current.base.len() / 8);
        let (base, delta) = if merged_delta.len() > compact_threshold {
            (
                Arc::from(merge_runs(&current.base, &merged_delta)),
                empty_delta(),
            )
        } else {
            (Arc::clone(&current.base), Arc::new(merged_delta))
        };

        let mut guard = self.mutable.write();
        if let Some(mutable) = guard.as_mut() {
            *mutable = MutableSorted { base, delta };
        } else {
            // The writer mutex excludes freeze, so this is unreachable. Roll back the budget
            // reservation rather than leaking it if the invariant is ever broken.
            if admitted > 0 {
                self.length.fetch_sub(admitted, Ordering::AcqRel);
            }
        }
    }
}

#[derive(Debug)]
struct CacheGeneration {
    blocks: RwLock<HashMap<BlockCacheKey, Arc<BlockCacheGeneration>>>,
    length: Arc<AtomicU64>,
    frozen: AtomicBool,
}

impl CacheGeneration {
    fn new() -> Self {
        Self {
            blocks: RwLock::new(HashMap::new()),
            length: Arc::new(AtomicU64::new(0)),
            frozen: AtomicBool::new(false),
        }
    }

    fn freeze(&self) {
        let blocks = self.blocks.write();
        self.frozen.store(true, Ordering::Release);
        for block in blocks.values() {
            block.freeze();
        }
    }
}

/// Bounded cache mapping the per-block series ID to its labels hash. Entries are keyed by
/// tenant and block, and all tenants share one budget. A budget of zero disables the cache.
#[derive(Debug)]
pub struct SeriesHashCache {
    max_entries_per_generation: u64,
    generations: RwLock<[Arc<CacheGeneration>; NUM_GENERATIONS]>,
}

impl SeriesHashCache {
    pub fn new(max_bytes: u64) -> Self {
        let max_entries_per_generation = if max_bytes == 0 {
            0
        } else {
            (max_bytes / APPROX_BYTES_PER_ENTRY / NUM_GENERATIONS as u64).max(1)
        };
        Self {
            max_entries_per_generation,
            generations: RwLock::new(std::array::from_fn(|_| Arc::new(CacheGeneration::new()))),
        }
    }

    pub fn max_entries_per_generation(&self) -> u64 {
        self.max_entries_per_generation
    }

    /// Number of block entries currently tracked across all generations.
    pub fn tracked_block_count(&self) -> usize {
        self.generations
            .read()
            .iter()
            .map(|generation| generation.blocks.read().len())
            .sum()
    }

    /// The returned reference should only be retained for the duration of one query.
    pub fn get_block_cache(&self, user_id: &str, block_id: &str) -> BlockSeriesHashCache {
        if self.max_entries_per_generation == 0 {
            return BlockSeriesHashCache::disabled();
        }
        if self.generations.read()[0].length.load(Ordering::Acquire)
            >= self.max_entries_per_generation
        {
            self.gc();
        }
        let key = BlockCacheKey {
            user_id: user_id.to_string(),
            block_id: block_id.to_string(),
        };
        let generations = self.generations.read();
        let gen0 = Arc::clone(&generations[0]);
        let gen0_weak = Arc::downgrade(&gen0);
        let existing = gen0.blocks.read().get(&key).cloned();
        let older =
            std::array::from_fn(|idx| generations[idx + 1].blocks.read().get(&key).cloned());
        drop(generations);
        BlockSeriesHashCache {
            older,
            current: Some(Arc::new(CurrentBlock {
                block: existing.map_or_else(OnceLock::new, OnceLock::from),
                gen0: gen0_weak,
                key,
                max_entries: self.max_entries_per_generation,
            })),
        }
    }

    /// Number of hashes currently admitted across all generations.
    pub fn entry_count(&self) -> u64 {
        self.generations
            .read()
            .iter()
            .map(|generation| generation.length.load(Ordering::Acquire))
            .sum()
    }

    /// Drops every hash of a block that is no longer served, returning its share of each
    /// generation's budget instead of leaving it to age out through the generation rotation.
    /// Queries still holding the block's handle read what they have and stop inserting.
    ///
    /// Callers must evict after the block's last reader drained: a query that is still pinned
    /// could otherwise create a fresh entry for the evicted block and leave it charged.
    pub fn evict_block(&self, user_id: &str, block_id: &str) {
        self.evict_matching(|key| key.user_id == user_id && key.block_id == block_id);
    }

    /// `evict_block` for every block of one tenant, including blocks no longer in any block set.
    pub fn evict_tenant(&self, user_id: &str) {
        self.evict_matching(|key| key.user_id == user_id);
    }

    fn evict_matching(&self, matches: impl Fn(&BlockCacheKey) -> bool) {
        let generations = self.generations.read().clone();
        for generation in generations.iter() {
            let removed: Vec<Arc<BlockCacheGeneration>> = {
                let mut blocks = generation.blocks.write();
                let keys: Vec<BlockCacheKey> =
                    blocks.keys().filter(|key| matches(key)).cloned().collect();
                keys.iter().filter_map(|key| blocks.remove(key)).collect()
            };
            for block in removed {
                block.freeze();
                let entries = block.frozen.get().map_or(0, |entries| entries.len() as u64);
                let mut length = generation.length.load(Ordering::Acquire);
                while let Err(actual) = generation.length.compare_exchange_weak(
                    length,
                    length.saturating_sub(entries),
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    length = actual;
                }
            }
        }
    }

    pub fn get_block_cache_provider(
        self: &Arc<Self>,
        user_id: impl Into<String>,
        block_id: impl Into<String>,
    ) -> BlockSeriesHashCacheProvider {
        BlockSeriesHashCacheProvider {
            cache: Arc::clone(self),
            user_id: user_id.into(),
            block_id: block_id.into(),
        }
    }

    fn gc(&self) {
        let (rotated, evicted) = {
            let mut generations = self.generations.write();
            if generations[0].length.load(Ordering::Acquire) < self.max_entries_per_generation {
                return;
            }
            generations.rotate_right(1);
            let evicted = std::mem::replace(&mut generations[0], Arc::new(CacheGeneration::new()));
            let rotated = Arc::clone(&generations[1]);
            (rotated, evicted)
        };
        rotated.freeze();
        drop(evicted);
    }
}

#[derive(Debug)]
struct CurrentBlock {
    gen0: Weak<CacheGeneration>,
    key: BlockCacheKey,
    max_entries: u64,
    block: OnceLock<Arc<BlockCacheGeneration>>,
}

impl CurrentBlock {
    fn block(&self, gen0: &CacheGeneration) -> Option<&Arc<BlockCacheGeneration>> {
        if let Some(block) = self.block.get() {
            return Some(block);
        }
        if gen0.frozen.load(Ordering::Acquire) {
            return None;
        }
        let mut blocks = gen0.blocks.write();
        if gen0.frozen.load(Ordering::Acquire) {
            return None;
        }
        let block = Arc::clone(
            blocks
                .entry(self.key.clone())
                .or_insert_with(|| Arc::new(BlockCacheGeneration::new(Arc::clone(&gen0.length)))),
        );
        drop(blocks);
        let _ = self.block.set(block);
        self.block.get()
    }
}

/// Advances a sorted cursor into `entries` for `id`, falling back to binary search if `id < *prev`.
/// Leaves `*pos` on a matched entry so duplicate consecutive IDs hit in one comparison.
#[inline(always)]
fn sorted_cursor_get(
    entries: &[(u64, u64)],
    pos: &mut usize,
    prev: &mut u64,
    id: u64,
) -> Option<u64> {
    let len = entries.len();
    if id < *prev {
        return entries
            .binary_search_by_key(&id, |&(key, _)| key)
            .ok()
            .map(|idx| entries[idx].1);
    }
    *prev = id;
    let mut p = *pos;
    if p >= len {
        return None;
    }
    let k0 = entries[p].0;
    if k0 == id {
        return Some(entries[p].1);
    }
    if k0 > id {
        return None;
    }
    let linear_end = (p + 8).min(len);
    p += 1;
    while p < linear_end {
        let k = entries[p].0;
        if k >= id {
            *pos = p;
            return (k == id).then_some(entries[p].1);
        }
        p += 1;
    }
    if p >= len {
        *pos = len;
        return None;
    }
    let mut step = 8usize;
    let mut lo = p;
    while p < len && entries[p].0 < id {
        lo = p + 1;
        p = lo.saturating_add(step);
        step = step.saturating_mul(2);
    }
    let hi = p.min(len);
    let idx = lo + entries[lo..hi].partition_point(|&(key, _)| key < id);
    *pos = idx;
    if idx < len && entries[idx].0 == id {
        Some(entries[idx].1)
    } else {
        None
    }
}

#[inline]
fn scan_sorted_into_out(entries: &[(u64, u64)], ids: &[u64], out: &mut [Option<u64>]) -> usize {
    if entries.is_empty() {
        return 0;
    }
    let Some(first) = out.iter().position(Option::is_none) else {
        return 0;
    };
    let mut pos = entries.partition_point(|&(key, _)| key < ids[first]);
    let mut prev = ids[first];
    let mut hits = 0usize;
    for (slot, &id) in out[first..].iter_mut().zip(&ids[first..]) {
        if slot.is_some() {
            continue;
        }
        if let Some(hash) = sorted_cursor_get(entries, &mut pos, &mut prev, id) {
            *slot = Some(hash);
            hits += 1;
        }
    }
    hits
}

#[inline]
fn filter_single_sorted(
    entries: &[(u64, u64)],
    postings: &mut Vec<u64>,
    shard_index: u64,
    shard_count: u64,
    mut known_owned: Option<&mut Vec<bool>>,
) -> (usize, usize) {
    let total = postings.len();
    if total == 0 {
        return (0, 0);
    }
    if entries.is_empty() {
        if let Some(known_owned) = known_owned.as_deref_mut() {
            known_owned.extend(std::iter::repeat_n(false, total));
        }
        return (total, 0);
    }
    let mut pos = entries.partition_point(|&(key, _)| key < postings[0]);
    let mut prev = postings[0];
    let mut hits = 0usize;
    let mut write_idx = 0usize;
    if shard_count.is_power_of_two() {
        let mask = shard_count - 1;
        for read_idx in 0..total {
            let id = postings[read_idx];
            let (keep, known) = match sorted_cursor_get(entries, &mut pos, &mut prev, id) {
                Some(hash) => {
                    hits += 1;
                    ((hash & mask) == shard_index, true)
                }
                None => (true, false),
            };
            if keep {
                postings[write_idx] = id;
                if let Some(known_owned) = known_owned.as_deref_mut() {
                    known_owned.push(known);
                }
                write_idx += 1;
            }
        }
    } else {
        for read_idx in 0..total {
            let id = postings[read_idx];
            let (keep, known) = match sorted_cursor_get(entries, &mut pos, &mut prev, id) {
                Some(hash) => {
                    hits += 1;
                    (hash % shard_count == shard_index, true)
                }
                None => (true, false),
            };
            if keep {
                postings[write_idx] = id;
                if let Some(known_owned) = known_owned.as_deref_mut() {
                    known_owned.push(known);
                }
                write_idx += 1;
            }
        }
    }
    postings.truncate(write_idx);
    (total, hits)
}

#[inline]
fn probe_sorted_into_state(
    entries: &[(u64, u64)],
    postings: &[u64],
    state: &mut [u8],
    shard_index: u64,
    shard_count: u64,
) -> (usize, usize) {
    const KEEP: u8 = 1;
    const DROP: u8 = 2;

    if entries.is_empty() {
        let remaining = state.iter().filter(|&&slot| slot == 0).count();
        return (0, remaining);
    }
    let Some(first_unresolved) = state.iter().position(|&slot| slot == 0) else {
        return (0, 0);
    };
    let mut pos = entries.partition_point(|&(key, _)| key < postings[first_unresolved]);
    let mut prev = postings[first_unresolved];
    let mut hits = 0usize;
    let mut remaining = 0usize;
    if shard_count.is_power_of_two() {
        let mask = shard_count - 1;
        for (slot, &id) in state[first_unresolved..]
            .iter_mut()
            .zip(&postings[first_unresolved..])
        {
            if *slot != 0 {
                continue;
            }
            match sorted_cursor_get(entries, &mut pos, &mut prev, id) {
                Some(hash) => {
                    hits += 1;
                    *slot = if (hash & mask) == shard_index {
                        KEEP
                    } else {
                        DROP
                    };
                }
                None => remaining += 1,
            }
        }
    } else {
        for (slot, &id) in state[first_unresolved..]
            .iter_mut()
            .zip(&postings[first_unresolved..])
        {
            if *slot != 0 {
                continue;
            }
            match sorted_cursor_get(entries, &mut pos, &mut prev, id) {
                Some(hash) => {
                    hits += 1;
                    *slot = if hash % shard_count == shard_index {
                        KEEP
                    } else {
                        DROP
                    };
                }
                None => remaining += 1,
            }
        }
    }
    (hits, remaining)
}

#[inline]
fn filter_single_mutable(
    mutable: &MutableSorted,
    postings: &mut Vec<u64>,
    shard_index: u64,
    shard_count: u64,
    mut known_owned: Option<&mut Vec<bool>>,
) -> (usize, usize) {
    if postings.is_empty() {
        return (0, 0);
    }
    if mutable.delta.is_empty() {
        return filter_single_sorted(
            &mutable.base,
            postings,
            shard_index,
            shard_count,
            known_owned,
        );
    }
    if mutable.base.is_empty() {
        return filter_single_sorted(
            &mutable.delta,
            postings,
            shard_index,
            shard_count,
            known_owned,
        );
    }
    let total = postings.len();
    let mut delta_pos = mutable.delta.partition_point(|&(key, _)| key < postings[0]);
    let mut delta_prev = postings[0];
    let mut base_pos = mutable.base.partition_point(|&(key, _)| key < postings[0]);
    let mut base_prev = postings[0];
    let mut hits = 0usize;
    let mut write_idx = 0usize;
    if shard_count.is_power_of_two() {
        let mask = shard_count - 1;
        for read_idx in 0..total {
            let id = postings[read_idx];
            let hash = sorted_cursor_get(&mutable.delta, &mut delta_pos, &mut delta_prev, id)
                .or_else(|| sorted_cursor_get(&mutable.base, &mut base_pos, &mut base_prev, id));
            let (keep, known) = match hash {
                Some(hash) => {
                    hits += 1;
                    ((hash & mask) == shard_index, true)
                }
                None => (true, false),
            };
            if keep {
                postings[write_idx] = id;
                if let Some(known_owned) = known_owned.as_deref_mut() {
                    known_owned.push(known);
                }
                write_idx += 1;
            }
        }
    } else {
        for read_idx in 0..total {
            let id = postings[read_idx];
            let hash = sorted_cursor_get(&mutable.delta, &mut delta_pos, &mut delta_prev, id)
                .or_else(|| sorted_cursor_get(&mutable.base, &mut base_pos, &mut base_prev, id));
            let (keep, known) = match hash {
                Some(hash) => {
                    hits += 1;
                    (hash % shard_count == shard_index, true)
                }
                None => (true, false),
            };
            if keep {
                postings[write_idx] = id;
                if let Some(known_owned) = known_owned.as_deref_mut() {
                    known_owned.push(known);
                }
                write_idx += 1;
            }
        }
    }
    postings.truncate(write_idx);
    (total, hits)
}

#[inline]
fn probe_mutable_into_state(
    mutable: &MutableSorted,
    postings: &[u64],
    state: &mut [u8],
    shard_index: u64,
    shard_count: u64,
) -> (usize, usize) {
    if mutable.delta.is_empty() {
        return probe_sorted_into_state(&mutable.base, postings, state, shard_index, shard_count);
    }
    if mutable.base.is_empty() {
        return probe_sorted_into_state(&mutable.delta, postings, state, shard_index, shard_count);
    }
    let (mut hits, remaining) =
        probe_sorted_into_state(&mutable.delta, postings, state, shard_index, shard_count);
    if remaining > 0 {
        let (base_hits, base_remaining) =
            probe_sorted_into_state(&mutable.base, postings, state, shard_index, shard_count);
        hits += base_hits;
        return (hits, base_remaining);
    }
    (hits, remaining)
}

#[derive(Clone, Debug)]
pub struct BlockSeriesHashCache {
    older: [Option<Arc<BlockCacheGeneration>>; NUM_GENERATIONS - 1],
    current: Option<Arc<CurrentBlock>>,
}

impl BlockSeriesHashCache {
    pub fn disabled() -> Self {
        Self {
            older: std::array::from_fn(|_| None),
            current: None,
        }
    }

    pub fn fetch(&self, series_id: u64) -> Option<u64> {
        let current = self.current.as_ref()?;
        current
            .block
            .get()
            .into_iter()
            .chain(self.older.iter().flatten())
            .find_map(|generation| generation.fetch(series_id))
    }

    /// Looks up every id of `ids` (newest generation first, like `fetch`), taking one lock per
    /// generation instead of one per id. `out[i]` is the hash of `ids[i]`; returns the hit count.
    pub fn fetch_many(&self, ids: &[u64], out: &mut Vec<Option<u64>>) -> usize {
        out.clear();
        out.resize(ids.len(), None);
        let Some(current) = self.current.as_ref() else {
            return 0;
        };
        let mut hits = 0usize;
        for generation in current
            .block
            .get()
            .into_iter()
            .chain(self.older.iter().flatten())
        {
            generation.with_lookup_or((), |lookup| match lookup {
                SeriesLookup::Mutable(mutable) => {
                    hits += scan_sorted_into_out(&mutable.delta, ids, out);
                    if hits < ids.len() {
                        hits += scan_sorted_into_out(&mutable.base, ids, out);
                    }
                }
                SeriesLookup::Sorted(entries) => {
                    hits += scan_sorted_into_out(entries, ids, out);
                }
            });
            if hits == ids.len() {
                break;
            }
        }
        hits
    }

    /// `store` for many entries under a single lock acquisition.
    pub fn store_many(&self, entries: &[(u64, u64)]) {
        if entries.is_empty() {
            return;
        }
        let Some(current) = &self.current else {
            return;
        };
        let Some(gen0) = current.gen0.upgrade() else {
            return;
        };
        if current.block.get().is_none()
            && gen0.length.load(Ordering::Relaxed) >= current.max_entries
        {
            return;
        }
        if let Some(block) = current.block(&gen0) {
            block.insert_many(entries, current.max_entries);
        }
    }

    /// Drops the postings whose cached hash falls outside the shard, keeping cache misses.
    /// Returns `(requests, hits)` exactly as one `fetch` per posting would count them.
    pub fn filter_postings_by_shard_in_place(
        &self,
        postings: &mut Vec<u64>,
        shard_index: u64,
        shard_count: u64,
    ) -> (usize, usize) {
        self.filter_postings_by_shard_in_place_with_known_owned(
            postings,
            shard_index,
            shard_count,
            None,
        )
    }

    /// Filters using cached hashes and records which surviving postings were already proven
    /// shard-owned. The boolean is aligned with the returned, filtered postings.
    pub fn filter_postings_by_shard_in_place_with_known_owned(
        &self,
        postings: &mut Vec<u64>,
        shard_index: u64,
        shard_count: u64,
        mut known_owned: Option<&mut Vec<bool>>,
    ) -> (usize, usize) {
        const DROP: u8 = 2;

        let total = postings.len();
        if let Some(known_owned) = known_owned.as_deref_mut() {
            known_owned.clear();
            known_owned.reserve(total);
        }
        if total == 0 {
            return (0, 0);
        }
        let Some(current) = self.current.as_ref() else {
            if let Some(known_owned) = known_owned.as_deref_mut() {
                known_owned.resize(total, false);
            }
            return (total, 0);
        };

        let mut active: [Option<&BlockCacheGeneration>; NUM_GENERATIONS] = [None; NUM_GENERATIONS];
        let mut active_len = 0usize;
        if let Some(block) = current.block.get() {
            active[active_len] = Some(block.as_ref());
            active_len += 1;
        }
        for older in self.older.iter().flatten() {
            active[active_len] = Some(older.as_ref());
            active_len += 1;
        }
        if active_len == 0 {
            if let Some(known_owned) = known_owned.as_deref_mut() {
                known_owned.resize(total, false);
            }
            return (total, 0);
        }
        if active_len == 1 {
            let generation = active[0].unwrap();
            let mut known_owned = known_owned;
            let result = generation.with_lookup_or(None, |lookup| {
                Some(match lookup {
                    SeriesLookup::Mutable(mutable) => filter_single_mutable(
                        mutable,
                        postings,
                        shard_index,
                        shard_count,
                        known_owned.as_deref_mut(),
                    ),
                    SeriesLookup::Sorted(entries) => filter_single_sorted(
                        entries,
                        postings,
                        shard_index,
                        shard_count,
                        known_owned.as_deref_mut(),
                    ),
                })
            });
            if let Some(result) = result {
                return result;
            }
            if let Some(known_owned) = known_owned {
                known_owned.resize(total, false);
            }
            return (total, 0);
        }

        FILTER_STATE_SCRATCH.with(|cell| {
            let mut state = cell.borrow_mut();
            state.clear();
            state.resize(total, 0);

            let mut hits = 0usize;
            for generation in active[..active_len].iter().flatten() {
                let (gen_hits, remaining) =
                    generation.with_lookup_or((0, total), |lookup| match lookup {
                        SeriesLookup::Mutable(mutable) => probe_mutable_into_state(
                            mutable,
                            postings,
                            &mut state,
                            shard_index,
                            shard_count,
                        ),
                        SeriesLookup::Sorted(entries) => probe_sorted_into_state(
                            entries,
                            postings,
                            &mut state,
                            shard_index,
                            shard_count,
                        ),
                    });
                hits += gen_hits;
                if remaining == 0 {
                    break;
                }
            }

            let mut write_idx = 0usize;
            for read_idx in 0..total {
                if state[read_idx] != DROP {
                    postings[write_idx] = postings[read_idx];
                    if let Some(known_owned) = known_owned.as_deref_mut() {
                        known_owned.push(state[read_idx] == 1);
                    }
                    write_idx += 1;
                }
            }
            postings.truncate(write_idx);

            if state.capacity() > MAX_TLS_SCRATCH_CAP {
                *state = Vec::new();
            }
            (total, hits)
        })
    }

    pub fn store(&self, series_id: u64, hash: u64) {
        let Some(current) = &self.current else {
            return;
        };
        let Some(gen0) = current.gen0.upgrade() else {
            return;
        };
        if current.block.get().is_none()
            && gen0.length.load(Ordering::Relaxed) >= current.max_entries
        {
            return;
        }
        if let Some(block) = current.block(&gen0) {
            block.insert(series_id, hash, current.max_entries);
        }
    }
}

#[derive(Clone, Debug)]
pub struct BlockSeriesHashCacheProvider {
    cache: Arc<SeriesHashCache>,
    user_id: String,
    block_id: String,
}

impl BlockSeriesHashCacheProvider {
    pub fn series_hash_cache(&self) -> BlockSeriesHashCache {
        self.cache.get_block_cache(&self.user_id, &self.block_id)
    }
}
#[cfg(test)]
#[path = "hashcache_tests.rs"]
mod hashcache_tests;

#[cfg(test)]
#[path = "hashcache_frozen_tests.rs"]
mod hashcache_frozen_tests;

#[cfg(test)]
#[path = "hashcache_sorted_tests.rs"]
mod hashcache_sorted_tests;
