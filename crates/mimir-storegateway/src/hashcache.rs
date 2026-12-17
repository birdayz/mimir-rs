//! Ported from github.com/prometheus/prometheus/tsdb/hashcache/series_hash_cache.go

use std::cell::RefCell;
use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::RwLock;

pub const NUM_GENERATIONS: usize = 4;
pub const APPROX_BYTES_PER_ENTRY: u64 = 36;

const HASH_MULTIPLIER: u64 = 0x9E37_79B9_7F4A_7C15;
const MAX_TLS_SCRATCH_CAP: usize = 1024 * 1024;

thread_local! {
    static FILTER_STATE_SCRATCH: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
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

type SeriesMap = HashMap<u64, u64, BuildHasherDefault<FxU64Hasher>>;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct BlockCacheKey {
    user_id: String,
    block_id: String,
}

#[derive(Debug)]
struct BlockCacheGeneration {
    mutable: RwLock<Option<SeriesMap>>,
    frozen: OnceLock<Box<[(u64, u64)]>>,
    length: Arc<AtomicU64>,
}

#[derive(Clone, Copy)]
enum SeriesLookup<'a> {
    Map(&'a SeriesMap),
    Sorted(&'a [(u64, u64)]),
}

impl BlockCacheGeneration {
    fn new(length: Arc<AtomicU64>) -> Self {
        Self {
            mutable: RwLock::new(Some(HashMap::default())),
            frozen: OnceLock::new(),
            length,
        }
    }

    fn freeze(&self) {
        let mut guard = self.mutable.write();
        if let Some(map) = guard.take() {
            let mut entries: Vec<(u64, u64)> = map.into_iter().collect();
            entries.sort_unstable_by_key(|&(series_id, _)| series_id);
            let _ = self.frozen.set(entries.into_boxed_slice());
        }
    }

    #[inline]
    fn frozen_lookup(&self) -> Option<SeriesLookup<'_>> {
        self.frozen
            .get()
            .map(|entries| SeriesLookup::Sorted(entries))
    }

    #[inline]
    fn with_lookup_or<R>(&self, default: R, f: impl FnOnce(SeriesLookup<'_>) -> R) -> R {
        if let Some(lookup) = self.frozen_lookup() {
            return f(lookup);
        }
        let guard = self.mutable.read();
        if let Some(map) = guard.as_ref() {
            return f(SeriesLookup::Map(map));
        }
        drop(guard);
        match self.frozen_lookup() {
            Some(lookup) => f(lookup),
            None => default,
        }
    }

    #[inline]
    fn fetch(&self, series_id: u64) -> Option<u64> {
        self.with_lookup_or(None, |lookup| match lookup {
            SeriesLookup::Map(map) => map.get(&series_id).copied(),
            SeriesLookup::Sorted(entries) => entries
                .binary_search_by_key(&series_id, |&(id, _)| id)
                .ok()
                .map(|index| entries[index].1),
        })
    }

    fn insert(&self, series_id: u64, hash: u64, max_entries: u64) {
        self.insert_many(&[(series_id, hash)], max_entries);
    }

    /// Inserts every entry under a single write-lock acquisition.
    fn insert_many(&self, entries: &[(u64, u64)], max_entries: u64) {
        if self.frozen.get().is_some() {
            return;
        }
        let mut guard = self.mutable.write();
        let Some(map) = guard.as_mut() else {
            return;
        };
        for &(series_id, hash) in entries {
            if let Some(existing) = map.get_mut(&series_id) {
                *existing = hash;
                continue;
            }
            let mut length = self.length.load(Ordering::Acquire);
            let admitted = loop {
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
            if admitted {
                map.insert(series_id, hash);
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

#[inline]
fn filter_single_map(
    map: &SeriesMap,
    postings: &mut Vec<u64>,
    shard_index: u64,
    shard_count: u64,
    mut known_owned: Option<&mut Vec<bool>>,
) -> (usize, usize) {
    let total = postings.len();
    let mut hits = 0usize;
    let mut write_idx = 0usize;
    if shard_count.is_power_of_two() {
        let mask = shard_count - 1;
        for read_idx in 0..total {
            let id = postings[read_idx];
            let (keep, known) = match map.get(&id) {
                Some(&hash) => {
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
            let (keep, known) = match map.get(&id) {
                Some(&hash) => {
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
fn filter_single_sorted(
    entries: &[(u64, u64)],
    postings: &mut Vec<u64>,
    shard_index: u64,
    shard_count: u64,
    mut known_owned: Option<&mut Vec<bool>>,
) -> (usize, usize) {
    let total = postings.len();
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
fn probe_map_into_state(
    map: &SeriesMap,
    postings: &[u64],
    state: &mut [u8],
    shard_index: u64,
    shard_count: u64,
) -> (usize, usize) {
    const KEEP: u8 = 1;
    const DROP: u8 = 2;

    let mut hits = 0usize;
    let mut remaining = 0usize;
    if shard_count.is_power_of_two() {
        let mask = shard_count - 1;
        for (slot, &id) in state.iter_mut().zip(postings.iter()) {
            if *slot != 0 {
                continue;
            }
            if let Some(&hash) = map.get(&id) {
                hits += 1;
                *slot = if (hash & mask) == shard_index {
                    KEEP
                } else {
                    DROP
                };
            } else {
                remaining += 1;
            }
        }
    } else {
        for (slot, &id) in state.iter_mut().zip(postings.iter()) {
            if *slot != 0 {
                continue;
            }
            if let Some(&hash) = map.get(&id) {
                hits += 1;
                *slot = if hash % shard_count == shard_index {
                    KEEP
                } else {
                    DROP
                };
            } else {
                remaining += 1;
            }
        }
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
                SeriesLookup::Map(map) => {
                    for (slot, id) in out.iter_mut().zip(ids) {
                        if slot.is_some() {
                            continue;
                        }
                        if let Some(&hash) = map.get(id) {
                            *slot = Some(hash);
                            hits += 1;
                        }
                    }
                }
                SeriesLookup::Sorted(entries) => {
                    if entries.is_empty() {
                        return;
                    }
                    let Some(first) = out.iter().position(Option::is_none) else {
                        return;
                    };
                    let mut pos = entries.partition_point(|&(key, _)| key < ids[first]);
                    let mut prev = ids[first];
                    for (slot, &id) in out[first..].iter_mut().zip(&ids[first..]) {
                        if slot.is_some() {
                            continue;
                        }
                        if let Some(hash) = sorted_cursor_get(entries, &mut pos, &mut prev, id) {
                            *slot = Some(hash);
                            hits += 1;
                        }
                    }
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
            if let Some(entries) = generation.frozen.get() {
                return filter_single_sorted(
                    entries,
                    postings,
                    shard_index,
                    shard_count,
                    known_owned,
                );
            }
            let guard = generation.mutable.read();
            if let Some(map) = guard.as_ref() {
                return filter_single_map(map, postings, shard_index, shard_count, known_owned);
            }
            drop(guard);
            if let Some(entries) = generation.frozen.get() {
                return filter_single_sorted(
                    entries,
                    postings,
                    shard_index,
                    shard_count,
                    known_owned,
                );
            }
            if let Some(known_owned) = known_owned.as_deref_mut() {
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
                        SeriesLookup::Map(map) => probe_map_into_state(
                            map,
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
mod perf_w2_hashcache_tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn filter_postings_correctness_pow2_and_non_pow2_multi_gen() {
        let per_gen = 512u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);

        let b0 = cache.get_block_cache("t", "blk");
        for id in 0..per_gen {
            b0.store(id, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA);
        }
        let b1 = cache.get_block_cache("t", "blk");
        for id in per_gen..per_gen * 2 {
            b1.store(id, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA);
        }

        let all_ids: Vec<u64> = (0..per_gen * 2 + 100).collect();
        for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
            for shard_index in 0..shard_count {
                let mut got = all_ids.clone();
                let (reqs, hits) =
                    b1.filter_postings_by_shard_in_place(&mut got, shard_index, shard_count);
                assert_eq!(reqs, all_ids.len());
                assert_eq!(hits, (per_gen * 2) as usize);

                let expected: Vec<u64> = all_ids
                    .iter()
                    .copied()
                    .filter(|&id| match b1.fetch(id) {
                        Some(h) => h % shard_count == shard_index,
                        None => true,
                    })
                    .collect();
                assert_eq!(got, expected, "mismatch shard {shard_index}/{shard_count}");
            }
        }
    }

    #[test]
    fn bench_filter_postings_in_place() {
        let per_gen = 65_536u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
        let b0 = cache.get_block_cache("tenant", "block-0");
        for id in 0..per_gen {
            b0.store(id * 3, id.wrapping_mul(0x9E37_79B9_7F4A_7C15));
        }

        let base_postings: Vec<u64> = (0..16_384u64).map(|i| i * 3).collect();
        let rounds: usize = std::env::var("PERF_W2_BENCH_ROUNDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(1);

        let mut work = Vec::with_capacity(base_postings.len());
        let t0 = Instant::now();
        let mut total_kept = 0usize;
        for _ in 0..rounds {
            for shard in 0..16u64 {
                work.clear();
                work.extend_from_slice(&base_postings);
                let (reqs, hits) = b0.filter_postings_by_shard_in_place(&mut work, shard, 16);
                assert_eq!(reqs, base_postings.len());
                assert_eq!(hits, base_postings.len());
                total_kept += work.len();
            }
        }
        let gen0_elapsed = t0.elapsed();
        assert_eq!(total_kept, rounds * base_postings.len());

        // Rotate gen0 into gen1 (older generation) and benchmark again.
        let b_rot = cache.get_block_cache("tenant", "block-0");
        let t1 = Instant::now();
        let mut rot_kept = 0usize;
        for _ in 0..rounds {
            for shard in 0..16u64 {
                work.clear();
                work.extend_from_slice(&base_postings);
                let (reqs, hits) = b_rot.filter_postings_by_shard_in_place(&mut work, shard, 16);
                assert_eq!(reqs, base_postings.len());
                assert_eq!(hits, base_postings.len());
                rot_kept += work.len();
            }
        }
        let gen1_elapsed = t1.elapsed();
        assert_eq!(rot_kept, rounds * base_postings.len());

        let total_ops = (rounds * 16 * base_postings.len()) as f64;
        eprintln!(
            "[BENCH hashcache] gen0={:.2}ms ({:.2} ns/posting) gen1={:.2}ms ({:.2} ns/posting) rounds={rounds}",
            gen0_elapsed.as_secs_f64() * 1000.0,
            gen0_elapsed.as_nanos() as f64 / total_ops,
            gen1_elapsed.as_secs_f64() * 1000.0,
            gen1_elapsed.as_nanos() as f64 / total_ops,
        );
    }

    #[test]
    fn rotated_old_handle_ignores_overwrite_after_single_rotation() {
        let per_gen = 8u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
        let old_handle = cache.get_block_cache("tenant", "blk");
        for id in 0..per_gen {
            old_handle.store(id, 1000 + id);
        }
        // Exactly one rotation: gen0 becomes frozen gen1 (still alive, not evicted).
        let fresh_handle = cache.get_block_cache("tenant", "blk");
        assert_eq!(fresh_handle.fetch(0), Some(1000));

        // Overwrite via old handle must be ignored because its generation is frozen.
        old_handle.store(0, 9999);
        assert_eq!(old_handle.fetch(0), Some(1000));
        assert_eq!(fresh_handle.fetch(0), Some(1000));
    }

    #[test]
    fn overlapping_key_across_generations_uses_newer_hash_precedence() {
        let per_gen = 8u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
        let b0 = cache.get_block_cache("tenant", "blk");
        for id in 0..per_gen {
            b0.store(id, 100 + id);
        }
        // Trigger rotation; b1 writes overlapping ID 0 with a hash mapping to a different shard.
        let b1 = cache.get_block_cache("tenant", "blk");
        let stale_hash = 100u64; // 100 % 4 == 0, 100 % 7 == 2
        let newer_hash = 103u64; // 103 % 4 == 3, 103 % 7 == 5
        assert_eq!(b0.fetch(0), Some(stale_hash));
        b1.store(0, newer_hash);
        assert_eq!(b1.fetch(0), Some(newer_hash));

        // Include duplicates of overlapping key 0, another gen1 key 1, and a cache miss 999.
        let input = vec![0u64, 1, 0, 999];
        for &shard_count in &[4u64, 7] {
            for shard_index in 0..shard_count {
                let mut got = input.clone();
                let (reqs, hits) =
                    b1.filter_postings_by_shard_in_place(&mut got, shard_index, shard_count);
                assert_eq!(reqs, input.len());
                // Overlapping key 0 appears twice + key 1 once => 3 hits total (one per occurrence, never double-counted across gens).
                assert_eq!(hits, 3, "shard {shard_index}/{shard_count}");

                let expected: Vec<u64> = input
                    .iter()
                    .copied()
                    .filter(|&id| match id {
                        0 => newer_hash % shard_count == shard_index,
                        1 => 101 % shard_count == shard_index,
                        _ => true,
                    })
                    .collect();
                assert_eq!(
                    got, expected,
                    "mismatch for shard {shard_index}/{shard_count}"
                );
            }
        }
    }

    #[test]
    fn frozen_filter_handles_empty_postings_for_all_shard_counts() {
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 16);
        let block = cache.get_block_cache("tenant", "blk");
        let entries: Vec<(u64, u64)> = (0..16u64).map(|id| (id, id.wrapping_mul(7))).collect();
        block.store_many(&entries);
        let block = cache.get_block_cache("tenant", "blk");
        for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
            let mut postings = Vec::new();
            let mut known = vec![true; 3];
            let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
                &mut postings,
                0,
                shard_count,
                Some(&mut known),
            );
            assert_eq!((0, 0), (requests, hits));
            assert!(postings.is_empty());
            assert!(known.is_empty());
        }
    }

    #[test]
    fn single_map_filter_exact_ids_pow2_and_non_pow2_mutable_and_rotated() {
        let per_gen = 64u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
        let b0 = cache.get_block_cache("tenant", "blk");
        let mut stored = std::collections::HashMap::new();
        for id in 0..per_gen {
            let h = id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5;
            b0.store(id, h);
            stored.insert(id, h);
        }
        // Input with duplicates and misses.
        let mut postings: Vec<u64> = (0..per_gen + 16).collect();
        postings.extend([0u64, 5, 17, per_gen + 99, 5]);
        let expected_hits = postings.iter().filter(|id| stored.contains_key(id)).count();

        // Check both active mutable single map (b0) and rotated frozen single map (b_rot).
        let b_rot = cache.get_block_cache("tenant", "blk");
        for (label, handle) in [("mutable_gen0", &b0), ("frozen_gen1", &b_rot)] {
            for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
                for shard_index in 0..shard_count {
                    let mut got = postings.clone();
                    let (reqs, hits) = handle.filter_postings_by_shard_in_place(
                        &mut got,
                        shard_index,
                        shard_count,
                    );
                    assert_eq!(reqs, postings.len(), "{label} {shard_index}/{shard_count}");
                    assert_eq!(hits, expected_hits, "{label} {shard_index}/{shard_count}");
                    let expected: Vec<u64> = postings
                        .iter()
                        .copied()
                        .filter(|id| match stored.get(id) {
                            Some(&h) => h % shard_count == shard_index,
                            None => true,
                        })
                        .collect();
                    assert_eq!(got, expected, "{label} {shard_index}/{shard_count}");
                }
            }
        }
    }
}

#[cfg(test)]
mod perf_w3_hashcache_tests {
    use super::*;

    #[test]
    fn fetch_many_and_store_many_match_per_id_fetch_and_store() {
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * 4 * 64);
        let block = cache.get_block_cache("tenant", "blk");
        let entries: Vec<(u64, u64)> = (0..40u64).map(|id| (id * 3, id * 7919 + 1)).collect();
        block.store_many(&entries);
        block.store_many(&[]);

        let ids: Vec<u64> = (0..130u64).collect();
        let mut got = Vec::new();
        let hits = block.fetch_many(&ids, &mut got);
        assert_eq!(got.len(), ids.len());
        let mut expected_hits = 0;
        for (id, found) in ids.iter().zip(&got) {
            assert_eq!(*found, block.fetch(*id), "id {id}");
            expected_hits += usize::from(found.is_some());
        }
        assert_eq!(hits, expected_hits);
        assert_eq!(hits, entries.len());

        let disabled = BlockSeriesHashCache::disabled();
        assert_eq!(0, disabled.fetch_many(&ids, &mut got));
        assert!(got.iter().all(Option::is_none));
        disabled.store_many(&entries);
    }

    #[test]
    fn fetch_many_prefers_newer_generations_and_reads_rotated_ones() {
        let per_gen = 8u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
        let old = cache.get_block_cache("tenant", "blk");
        old.store_many(&(0..per_gen).map(|id| (id, 100 + id)).collect::<Vec<_>>());
        let newer = cache.get_block_cache("tenant", "blk");
        newer.store_many(&[(2, 999)]);
        let after_rotation = cache.get_block_cache("tenant", "blk");
        let mut got = Vec::new();
        after_rotation.fetch_many(&[0, 2, 100], &mut got);
        assert_eq!(got, vec![Some(100), Some(999), None]);
    }

    #[test]
    fn rotation_reads_old_new_overlapping_and_missing_ids_with_ownership() {
        let per_gen = 16u64;
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);

        // Fill generation 0 to its budget, then rotate it into the older generations.
        let old = cache.get_block_cache("tenant", "blk");
        old.store_many(&(0..per_gen).map(|id| (id, 100 + id)).collect::<Vec<_>>());

        // Store additional IDs through the rotated handle so BOTH generations hold entries:
        // old-only ids 0..8 and 12..16, new-only ids 16..20, and overlapping ids 8..12 which
        // must shadow the old generation.
        let rotated = cache.get_block_cache("tenant", "blk");
        assert_eq!(rotated.fetch(0), Some(100));
        rotated.store_many(
            &(16..20u64)
                .map(|id| (id, 200 + id))
                .chain((8..12u64).map(|id| (id, 300 + id)))
                .collect::<Vec<_>>(),
        );
        let reader = cache.get_block_cache("tenant", "blk");

        let ids: Vec<u64> = (0..20).chain([100, 200]).collect();
        let mut got = Vec::new();
        let hits = reader.fetch_many(&ids, &mut got);
        let expected: Vec<Option<u64>> = (0..8u64)
            .map(|id| Some(100 + id))
            .chain((8..12u64).map(|id| Some(300 + id)))
            .chain((12..16u64).map(|id| Some(100 + id)))
            .chain((16..20u64).map(|id| Some(200 + id)))
            .chain([None, None])
            .collect();
        assert_eq!(got, expected);
        assert_eq!(hits, 20);

        // The postings filter must return exactly the surviving ids with matching ownership
        // flags: cached shard-owned entries are known, cache misses are kept unknown.
        let shard = mimir_storage::sharding::ShardSelector::new(0, 2);
        let mut postings = ids.clone();
        let mut known_owned = Vec::new();
        let (requests, filter_hits) = reader.filter_postings_by_shard_in_place_with_known_owned(
            &mut postings,
            shard.shard_index,
            shard.shard_count,
            Some(&mut known_owned),
        );
        assert_eq!(requests, ids.len());
        assert_eq!(filter_hits, 20);
        let mut expected_postings = Vec::new();
        let mut expected_owned = Vec::new();
        for (&id, hash) in ids.iter().zip(&expected) {
            match hash {
                Some(hash) => {
                    if hash & 1 == shard.shard_index {
                        expected_postings.push(id);
                        expected_owned.push(true);
                    }
                }
                None => {
                    expected_postings.push(id);
                    expected_owned.push(false);
                }
            }
        }
        assert_eq!(postings, expected_postings);
        assert_eq!(known_owned, expected_owned);
    }

    #[test]
    fn store_many_respects_the_generation_budget() {
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 5);
        let block = cache.get_block_cache("tenant", "blk");
        block.store_many(&(0..20u64).map(|id| (id, id)).collect::<Vec<_>>());
        assert_eq!(5, cache.entry_count());
        let mut got = Vec::new();
        assert_eq!(
            5,
            block.fetch_many(&(0..20u64).collect::<Vec<_>>(), &mut got)
        );
    }

    #[test]
    fn evict_block_returns_its_budget_and_stops_inflight_inserts() {
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 100);
        let doomed = cache.get_block_cache("tenant", "doomed");
        let kept = cache.get_block_cache("tenant", "kept");
        doomed.store_many(&(0..30u64).map(|id| (id, id)).collect::<Vec<_>>());
        kept.store_many(&(0..10u64).map(|id| (id, id)).collect::<Vec<_>>());
        assert_eq!(40, cache.entry_count());
        assert_eq!(2, cache.tracked_block_count());

        cache.evict_block("tenant", "doomed");
        assert_eq!(10, cache.entry_count());
        assert_eq!(1, cache.tracked_block_count());

        // A query that still holds the evicted block reads what it has and cannot grow the cache.
        assert_eq!(Some(3), doomed.fetch(3));
        doomed.store(500, 500);
        assert_eq!(10, cache.entry_count());
        assert_eq!(None, cache.get_block_cache("tenant", "doomed").fetch(3));
        assert_eq!(Some(4), kept.fetch(4));

        cache.evict_block("tenant", "never-seen");
        assert_eq!(10, cache.entry_count());
    }
}

#[cfg(test)]
mod known_owned_filter_tests {
    use super::*;

    #[test]
    fn known_owned_alignment_matches_filtered_postings_for_single_and_multi_generation() {
        let per_gen = 64u64;
        for rotate in [false, true] {
            let cache =
                SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * per_gen);
            let block = cache.get_block_cache("tenant", "blk");
            for id in 0..per_gen {
                block.store(id, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5);
            }
            let handle = if rotate {
                cache.get_block_cache("tenant", "blk")
            } else {
                block
            };
            let input: Vec<u64> = (0..per_gen + 16).collect();
            for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
                for shard_index in 0..shard_count {
                    let mut postings = input.clone();
                    let mut known = vec![true; 99];
                    let (requests, hits) = handle
                        .filter_postings_by_shard_in_place_with_known_owned(
                            &mut postings,
                            shard_index,
                            shard_count,
                            Some(&mut known),
                        );
                    assert_eq!(requests, input.len());
                    assert_eq!(known.len(), postings.len());
                    let expected: Vec<u64> = input
                        .iter()
                        .copied()
                        .filter(|id| match handle.fetch(*id) {
                            Some(h) => h % shard_count == shard_index,
                            None => true,
                        })
                        .collect();
                    assert_eq!(postings, expected, "shard {shard_index}/{shard_count}");
                    for (&id, &known) in postings.iter().zip(&known) {
                        let owned = handle.fetch(id).map(|h| h % shard_count == shard_index);
                        assert_eq!(known, owned == Some(true), "id {id}");
                    }
                    assert_eq!(
                        hits,
                        input
                            .iter()
                            .filter(|id| handle.fetch(**id).is_some())
                            .count()
                    );
                }
            }
        }
    }

    #[test]
    fn empty_input_clears_known_owned_output() {
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * 64);
        let block = cache.get_block_cache("tenant", "blk");
        let mut postings = Vec::new();
        let mut known = vec![true; 7];
        let result = block.filter_postings_by_shard_in_place_with_known_owned(
            &mut postings,
            0,
            4,
            Some(&mut known),
        );
        assert_eq!(result, (0, 0));
        assert!(known.is_empty());
    }
}

#[cfg(test)]
mod frozen_sorted_filter_tests {
    use super::*;

    fn cache_with_entries(entries: &[(u64, u64)]) -> (SeriesHashCache, BlockSeriesHashCache) {
        let cache = SeriesHashCache::new(
            APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * (entries.len().max(1) as u64),
        );
        let block = cache.get_block_cache("tenant", "blk");
        block.store_many(entries);
        // A full generation rotates and freezes on the first handle lookup, and the
        // rotated (full) generation freezes on the second.
        let _ = cache.get_block_cache("tenant", "blk");
        let frozen = cache.get_block_cache("tenant", "blk");
        (cache, frozen)
    }

    fn expected(
        entries: &[(u64, u64)],
        postings: &[u64],
        shard_index: u64,
        shard_count: u64,
    ) -> (Vec<u64>, Vec<bool>, usize) {
        let map: HashMap<u64, u64> = entries.iter().copied().collect();
        let mut expected_postings = Vec::new();
        let mut known = Vec::new();
        let mut hits = 0;
        for &id in postings {
            match map.get(&id) {
                Some(&hash) => {
                    hits += 1;
                    if hash % shard_count == shard_index {
                        expected_postings.push(id);
                        known.push(true);
                    }
                }
                None => {
                    expected_postings.push(id);
                    known.push(false);
                }
            }
        }
        (expected_postings, known, hits)
    }

    fn check(entries: &[(u64, u64)], postings: &[u64]) {
        let (_cache, block) = cache_with_entries(entries);
        for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
            for shard_index in 0..shard_count {
                let (expected_postings, expected_known, expected_hits) =
                    expected(entries, postings, shard_index, shard_count);
                let mut got = postings.to_vec();
                let mut known = vec![true; 11];
                let (requests, hits) = block.filter_postings_by_shard_in_place_with_known_owned(
                    &mut got,
                    shard_index,
                    shard_count,
                    Some(&mut known),
                );
                assert_eq!(requests, postings.len());
                assert_eq!(hits, expected_hits, "shard {shard_index}/{shard_count}");
                assert_eq!(
                    got, expected_postings,
                    "postings shard {shard_index}/{shard_count}"
                );
                assert_eq!(
                    known, expected_known,
                    "known shard {shard_index}/{shard_count}"
                );
            }
        }
    }

    #[test]
    fn empty_and_single_entry() {
        check(&[], &[]);
        check(&[], &[1, 2, 3]);
        check(&[(7, 0x1234)], &[]);
        check(&[(7, 0x1234)], &[7]);
        check(&[(7, 0x1234)], &[6, 7, 8]);
        check(&[(u64::MAX, u64::MAX)], &[u64::MAX, 0, u64::MAX]);
    }

    #[test]
    fn dense_sparse_all_hit_all_miss_and_mixed() {
        let dense: Vec<(u64, u64)> = (0..512u64)
            .map(|id| (id * 2, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0x55AA))
            .collect();
        let dense_postings: Vec<u64> = (0..1024u64).map(|id| id * 2).collect();
        check(&dense, &dense_postings);
        check(
            &dense,
            &(0..1024u64).map(|id| id * 2 + 1).collect::<Vec<_>>(),
        );
        let sparse: Vec<(u64, u64)> = dense.iter().copied().step_by(7).collect();
        let sparse_postings: Vec<u64> = (0..64u64).map(|i| i * 113 * 2).collect();
        check(&sparse, &sparse_postings);
        check(&dense, &(0..2048u64).map(|id| id * 2).collect::<Vec<_>>());
        let mixed_postings: Vec<u64> = (0..1024u64)
            .map(|id| if id % 3 == 0 { id * 2 } else { id * 2 + 1 })
            .collect();
        check(&dense, &mixed_postings);
    }

    #[test]
    fn unsorted_postings_are_exact() {
        let entries: Vec<(u64, u64)> = (0..256u64)
            .map(|id| (id * 3, id.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ 0xA5A5))
            .collect();
        let mut postings: Vec<u64> = (0..300u64).map(|id| id * 3).collect();
        postings.extend([9, 3, 700, 0, 9, 3, u64::MAX, 1, 2]);
        postings.reverse();
        check(&entries, &postings);
    }

    #[test]
    fn multi_generation_precedence_matches_mutable() {
        let cache = SeriesHashCache::new(APPROX_BYTES_PER_ENTRY * NUM_GENERATIONS as u64 * 64);
        let old = cache.get_block_cache("tenant", "blk");
        let old_entries: Vec<(u64, u64)> = (0..64u64).map(|id| (id, 100 + id)).collect();
        old.store_many(&old_entries);
        let rotated = cache.get_block_cache("tenant", "blk");
        let new_entries: Vec<(u64, u64)> = (8..20u64).map(|id| (id, 500 + id)).collect();
        rotated.store_many(&new_entries);
        let reader = cache.get_block_cache("tenant", "blk");

        let mut expected_map: HashMap<u64, u64> = old_entries.iter().copied().collect();
        for (id, hash) in &new_entries {
            expected_map.insert(*id, *hash);
        }
        let expected_entries: Vec<(u64, u64)> =
            expected_map.iter().map(|(&id, &hash)| (id, hash)).collect();
        let postings: Vec<u64> = (0..80u64).chain([3, 3, 9, u64::MAX]).collect();
        for &shard_count in &[1u64, 3, 4, 7, 16, 17] {
            for shard_index in 0..shard_count {
                let (expected_postings, expected_known, expected_hits) =
                    expected(&expected_entries, &postings, shard_index, shard_count);
                let mut got = postings.clone();
                let mut known = Vec::new();
                let (requests, hits) = reader.filter_postings_by_shard_in_place_with_known_owned(
                    &mut got,
                    shard_index,
                    shard_count,
                    Some(&mut known),
                );
                assert_eq!(requests, postings.len());
                assert_eq!(hits, expected_hits);
                assert_eq!(got, expected_postings, "shard {shard_index}/{shard_count}");
                assert_eq!(known, expected_known, "shard {shard_index}/{shard_count}");
                for &id in &postings {
                    assert_eq!(
                        reader.fetch(id),
                        expected_map.get(&id).copied(),
                        "fetch {id}"
                    );
                }
            }
        }
    }

    #[test]
    fn extreme_sparse_unsorted_duplicates_and_large_ids() {
        let entries: Vec<(u64, u64)> = (0..2048u64)
            .map(|i| (i * 1_000_000_007, i.wrapping_mul(0xDEAD_BEEF_CAFE_BABE)))
            .collect();
        let mut postings: Vec<u64> = (0..2048u64)
            .rev()
            .step_by(3)
            .map(|i| i * 1_000_000_007)
            .collect();
        postings.extend([
            u64::MAX,
            0,
            1_000_000_007,
            1_000_000_007,
            5,
            0,
            u64::MAX,
            999_999_999_999,
        ]);
        check(&entries, &postings);
        let _ = &check;
    }

    #[test]
    fn frozen_fetch_matches_map() {
        let entries: Vec<(u64, u64)> = (0..1000u64)
            .map(|id| (id * 7, id.wrapping_mul(31) ^ 0xABCD))
            .collect();
        let map: HashMap<u64, u64> = entries.iter().copied().collect();
        let (_cache, block) = cache_with_entries(&entries);
        for id in 0..7100u64 {
            assert_eq!(block.fetch(id), map.get(&id).copied(), "id {id}");
        }
    }

    #[test]
    fn frozen_sorted_filter_handles_duplicate_postings_and_tsdb_offset_strides() {
        // Real TSDB v2 SeriesRef byte offsets are 16-byte aligned and spaced by 64..320 bytes.
        let mut entries = Vec::with_capacity(2048);
        let mut offset = 1024u64;
        for i in 0..2048u64 {
            entries.push((offset, i.wrapping_mul(0x9E37_79B9_7F4A_7C15) ^ (i >> 7)));
            offset += 64 + (i % 5) * 48;
        }
        let mutable_map: SeriesMap = entries.iter().copied().collect();
        let sorted_entries = entries.clone().into_boxed_slice();

        // Include duplicates, misses between strides, and realistic TSDB offset batches.
        let mut base_postings = Vec::new();
        for &(id, _) in entries.iter().step_by(3) {
            base_postings.push(id);
            if id % 128 == 0 {
                base_postings.push(id); // duplicate consecutive hit
            }
            base_postings.push(id + 16); // miss between offsets
            if id % 256 == 0 {
                base_postings.push(id + 16); // duplicate consecutive miss
            }
        }
        for shard_count in [2u64, 16, 3] {
            for shard_index in 0..shard_count {
                let mut want_p = base_postings.clone();
                let mut want_owned = Vec::new();
                let want_res = filter_single_map(
                    &mutable_map,
                    &mut want_p,
                    shard_index,
                    shard_count,
                    Some(&mut want_owned),
                );
                let mut got_p = base_postings.clone();
                let mut got_owned = Vec::new();
                let got_res = filter_single_sorted(
                    &sorted_entries,
                    &mut got_p,
                    shard_index,
                    shard_count,
                    Some(&mut got_owned),
                );
                assert_eq!(got_res, want_res, "shard={shard_index}/{shard_count}");
                assert_eq!(got_p, want_p, "shard={shard_index}/{shard_count}");
                assert_eq!(got_owned, want_owned, "shard={shard_index}/{shard_count}");
            }
        }
    }
}
