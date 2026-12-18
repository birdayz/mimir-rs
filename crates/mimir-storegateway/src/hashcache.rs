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
pub const L0_MAX: usize = 512;
pub const L1_MAX: usize = 16_384;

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

type SortedRun = Arc<Vec<(u64, u64)>>;

#[derive(Clone, Debug)]
struct MutableSorted {
    l0: SortedRun,
    l1: SortedRun,
    base: SortedRun,
}

impl MutableSorted {
    fn new() -> Self {
        Self {
            l0: empty_run(),
            l1: empty_run(),
            base: empty_run(),
        }
    }

    #[inline]
    fn get(&self, series_id: u64) -> Option<u64> {
        let mut pos = 0usize;
        let mut prev = 0u64;
        if let Some(hash) = sorted_cursor_get(&self.l0, &mut pos, &mut prev, series_id) {
            return Some(hash);
        }
        let mut pos = 0usize;
        let mut prev = 0u64;
        if let Some(hash) = sorted_cursor_get(&self.l1, &mut pos, &mut prev, series_id) {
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
    frozen: OnceLock<SortedRun>,
    length: Arc<AtomicU64>,
}

#[inline]
fn empty_run() -> SortedRun {
    Arc::new(Vec::new())
}

#[inline]
fn mutable_contains(mutable: &MutableSorted, series_id: u64) -> bool {
    run_contains(&mutable.l0, series_id)
        || run_contains(&mutable.l1, series_id)
        || run_contains(&mutable.base, series_id)
}

/// Merges two sorted, internally unique runs. Entries in the newer run win on equal IDs.
fn merge_runs(older: &[(u64, u64)], newer: &[(u64, u64)]) -> Vec<(u64, u64)> {
    let mut out = Vec::with_capacity(older.len() + newer.len());
    if older.is_empty() {
        out.extend_from_slice(newer);
        return out;
    }
    if newer.is_empty() {
        out.extend_from_slice(older);
        return out;
    }
    // TSDB series refs are append-mostly, so the common compaction is a disjoint append.
    // Copy the large runs in bulk instead of comparing every entry.
    if older.last().unwrap().0 < newer.first().unwrap().0 {
        out.extend_from_slice(older);
        out.extend_from_slice(newer);
        return out;
    }
    if newer.last().unwrap().0 < older.first().unwrap().0 {
        out.extend_from_slice(newer);
        out.extend_from_slice(older);
        return out;
    }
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
fn run_overlaps_range(entries: &[(u64, u64)], first: u64, last: u64) -> bool {
    match (entries.first(), entries.last()) {
        (Some(&(run_first, _)), Some(&(run_last, _))) => first <= run_last && run_first <= last,
        _ => false,
    }
}

#[inline]
fn run_contains(entries: &[(u64, u64)], series_id: u64) -> bool {
    if entries.first().is_some_and(|&(first, _)| series_id < first)
        || entries.last().is_some_and(|&(last, _)| series_id > last)
    {
        return false;
    }
    entries
        .binary_search_by_key(&series_id, |&(id, _)| id)
        .is_ok()
}

/// Cursor membership probe for batched writes. Out-of-range IDs are exact misses without a
/// binary search into a potentially large base run.
#[inline(always)]
fn sorted_cursor_contains(
    entries: &[(u64, u64)],
    pos: &mut usize,
    prev: &mut u64,
    id: u64,
) -> bool {
    if entries.first().is_some_and(|&(first, _)| id < first)
        || entries.last().is_some_and(|&(last, _)| id > last)
    {
        return false;
    }
    sorted_cursor_get(entries, pos, prev, id).is_some()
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
        let entries: SortedRun = if snapshot.l0.is_empty() && snapshot.l1.is_empty() {
            Arc::clone(&snapshot.base)
        } else if snapshot.l0.is_empty() && snapshot.base.is_empty() {
            Arc::clone(&snapshot.l1)
        } else if snapshot.l1.is_empty() && snapshot.base.is_empty() {
            Arc::clone(&snapshot.l0)
        } else {
            let older = merge_runs(&snapshot.base, &snapshot.l1);
            Arc::new(merge_runs(&older, &snapshot.l0))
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
        if let Ok(index) = current.l0.binary_search_by_key(&series_id, |&(id, _)| id) {
            let mut l0 = current.l0;
            Arc::make_mut(&mut l0)[index].1 = hash;
            self.publish(MutableSorted {
                l0,
                l1: current.l1,
                base: current.base,
            });
            return;
        }
        let is_new = !mutable_contains(&current, series_id);
        if is_new && self.reserve_new(1, max_entries) == 0 {
            return;
        }
        let mut l0 = current.l0;
        let l0_vec = Arc::make_mut(&mut l0);
        let index = l0_vec.partition_point(|&(id, _)| id < series_id);
        l0_vec.insert(index, (series_id, hash));
        let mutable = Self::compact_runs(l0, current.l1, current.base);
        self.publish(mutable);
    }

    /// Reserves one contiguous prefix of new IDs with a single CAS, so small batches do not
    /// pay one read-modify-write cycle per entry.
    fn reserve_new(&self, count: usize, max_entries: u64) -> usize {
        if count == 0 {
            return 0;
        }
        let mut length = self.length.load(Ordering::Acquire);
        loop {
            if length >= max_entries {
                return 0;
            }
            let granted = count.min((max_entries - length) as usize);
            match self.length.compare_exchange_weak(
                length,
                length + granted as u64,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return granted,
                Err(actual) => length = actual,
            }
        }
    }

    /// Merges the tiny hot run into l1 and the middle run into base once their fixed ceilings
    /// are exceeded. All O(N) work happens before the O(1) Arc swap in publish.
    fn compact_runs(l0: SortedRun, l1: SortedRun, base: SortedRun) -> MutableSorted {
        let (l0, l1) = if l0.len() > L0_MAX {
            (empty_run(), Arc::new(merge_runs(&l1, &l0)))
        } else {
            (l0, l1)
        };
        if l1.len() > L1_MAX {
            MutableSorted {
                l0,
                l1: empty_run(),
                base: Arc::new(merge_runs(&base, &l1)),
            }
        } else {
            MutableSorted { l0, l1, base }
        }
    }

    fn publish(&self, mutable: MutableSorted) {
        if let Some(slot) = self.mutable.write().as_mut() {
            *slot = mutable;
        }
    }

    /// Inserts every entry with last-write-wins semantics. New IDs are charged against the
    /// generation budget; updating an ID already in any run is free.
    fn insert_many(&self, entries: &[(u64, u64)], max_entries: u64) {
        if entries.is_empty() || self.frozen.get().is_some() {
            return;
        }

        // Strictly ascending unique input needs neither a dedup map nor an admission-order
        // sort; it is already in both orders. Everything else keeps the first occurrence for
        // budget admission order and the last value for the final write.
        let sorted_unique = entries.windows(2).all(|pair| pair[0].0 < pair[1].0);
        let mut batch: Vec<(u64, u64)> = Vec::new();
        if !sorted_unique {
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
            let mut ordered: Vec<(u64, u64, usize)> = dedup
                .into_iter()
                .map(|(series_id, (hash, index))| (series_id, hash, index))
                .collect();
            ordered.sort_unstable_by_key(|&(_, _, index)| index);
            batch = ordered
                .into_iter()
                .map(|(series_id, hash, _)| (series_id, hash))
                .collect();
        }

        let _writer = self.write_lock.lock();
        if self.frozen.get().is_some() {
            return;
        }
        let Some(current) = self.mutable.read().clone() else {
            return;
        };

        let input = if sorted_unique { entries } else { &batch };
        if sorted_unique {
            // The common warm-cache write is a run of brand-new IDs above every existing run.
            // Prove the whole batch new with two range comparisons per tier, then merge it
            // straight into l0 without any per-entry probes or scratch vectors.
            let first = input[0].0;
            let last = input[input.len() - 1].0;
            if !run_overlaps_range(&current.l0, first, last)
                && !run_overlaps_range(&current.l1, first, last)
                && !run_overlaps_range(&current.base, first, last)
            {
                let admitted = self.reserve_new(input.len(), max_entries);
                if admitted == 0 {
                    return;
                }
                let incoming = &input[..admitted];
                let mutable = if incoming.len() > L1_MAX {
                    let mut newer = Vec::new();
                    for run in [current.l1.as_slice(), current.l0.as_slice(), incoming] {
                        if run.is_empty() {
                            continue;
                        }
                        newer = if newer.is_empty() {
                            run.to_vec()
                        } else {
                            merge_runs(&newer, run)
                        };
                    }
                    let base = if current.base.is_empty() {
                        newer
                    } else {
                        merge_runs(&current.base, &newer)
                    };
                    MutableSorted {
                        l0: empty_run(),
                        l1: empty_run(),
                        base: Arc::new(base),
                    }
                } else {
                    let l0 = Arc::new(merge_runs(&current.l0, incoming));
                    Self::compact_runs(l0, Arc::clone(&current.l1), Arc::clone(&current.base))
                };
                self.publish(mutable);
                return;
            }
        }

        let mut existing = Vec::with_capacity(input.len());
        let mut new_candidates = Vec::new();
        if sorted_unique {
            // One cursor per tier classifies the sorted batch without a binary search per
            // entry.
            let mut l0_pos = 0usize;
            let mut l0_prev = 0u64;
            let mut l1_pos = 0usize;
            let mut l1_prev = 0u64;
            let mut base_pos = 0usize;
            let mut base_prev = 0u64;
            for &(series_id, hash) in input {
                if sorted_cursor_contains(&current.l0, &mut l0_pos, &mut l0_prev, series_id)
                    || sorted_cursor_contains(&current.l1, &mut l1_pos, &mut l1_prev, series_id)
                    || sorted_cursor_contains(
                        &current.base,
                        &mut base_pos,
                        &mut base_prev,
                        series_id,
                    )
                {
                    existing.push((series_id, hash));
                } else {
                    new_candidates.push((series_id, hash));
                }
            }
        } else {
            for &(series_id, hash) in input {
                if mutable_contains(&current, series_id) {
                    existing.push((series_id, hash));
                } else {
                    new_candidates.push((series_id, hash));
                }
            }
        }
        let admitted = self.reserve_new(new_candidates.len(), max_entries);
        new_candidates.truncate(admitted);
        if existing.is_empty() && new_candidates.is_empty() {
            return;
        }
        let incoming = if sorted_unique {
            merge_runs(&existing, &new_candidates)
        } else {
            existing.extend(new_candidates);
            existing.sort_unstable_by_key(|&(series_id, _)| series_id);
            existing
        };

        if incoming.len() > L1_MAX {
            // A batch that cannot fit in the middle tier merges straight into base. Fold the
            // two small upper tiers into the incoming batch first so base is copied only once.
            let mut newer = Vec::new();
            for run in [current.l1.as_slice(), current.l0.as_slice(), &incoming] {
                if run.is_empty() {
                    continue;
                }
                newer = if newer.is_empty() {
                    run.to_vec()
                } else {
                    merge_runs(&newer, run)
                };
            }
            let base = if current.base.is_empty() {
                newer
            } else {
                merge_runs(&current.base, &newer)
            };
            self.publish(MutableSorted {
                l0: empty_run(),
                l1: empty_run(),
                base: Arc::new(base),
            });
            return;
        }

        let l0 = Arc::new(merge_runs(&current.l0, &incoming));
        let mutable = Self::compact_runs(l0, Arc::clone(&current.l1), Arc::clone(&current.base));
        self.publish(mutable);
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
    if mutable.l1.is_empty() && mutable.base.is_empty() {
        return filter_single_sorted(&mutable.l0, postings, shard_index, shard_count, known_owned);
    }
    if mutable.l0.is_empty() && mutable.base.is_empty() {
        return filter_single_sorted(&mutable.l1, postings, shard_index, shard_count, known_owned);
    }
    if mutable.l0.is_empty() && mutable.l1.is_empty() {
        return filter_single_sorted(
            &mutable.base,
            postings,
            shard_index,
            shard_count,
            known_owned,
        );
    }
    let total = postings.len();
    let l0: &[(u64, u64)] = &mutable.l0;
    let l1: &[(u64, u64)] = &mutable.l1;
    let base: &[(u64, u64)] = &mutable.base;
    let mut l0_pos = l0.partition_point(|&(key, _)| key < postings[0]);
    let mut l0_prev = postings[0];
    let mut l1_pos = l1.partition_point(|&(key, _)| key < postings[0]);
    let mut l1_prev = postings[0];
    let mut base_pos = base.partition_point(|&(key, _)| key < postings[0]);
    let mut base_prev = postings[0];
    let mut hits = 0usize;
    let mut write_idx = 0usize;
    if shard_count.is_power_of_two() {
        let mask = shard_count - 1;
        for read_idx in 0..total {
            let id = postings[read_idx];
            let hash = sorted_cursor_get(l0, &mut l0_pos, &mut l0_prev, id)
                .or_else(|| sorted_cursor_get(l1, &mut l1_pos, &mut l1_prev, id))
                .or_else(|| sorted_cursor_get(base, &mut base_pos, &mut base_prev, id));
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
            let hash = sorted_cursor_get(l0, &mut l0_pos, &mut l0_prev, id)
                .or_else(|| sorted_cursor_get(l1, &mut l1_pos, &mut l1_prev, id))
                .or_else(|| sorted_cursor_get(base, &mut base_pos, &mut base_prev, id));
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
    let mut hits = 0usize;
    let mut remaining = state.iter().filter(|&&slot| slot == 0).count();
    for run in [&mutable.l0, &mutable.l1, &mutable.base] {
        if remaining == 0 {
            break;
        }
        if run.is_empty() {
            continue;
        }
        let (run_hits, run_remaining) =
            probe_sorted_into_state(run, postings, state, shard_index, shard_count);
        hits += run_hits;
        remaining = run_remaining;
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
                    hits += scan_sorted_into_out(&mutable.l0, ids, out);
                    if hits < ids.len() {
                        hits += scan_sorted_into_out(&mutable.l1, ids, out);
                    }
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

#[cfg(test)]
#[path = "hashcache_tiers_tests.rs"]
mod hashcache_tiers_tests;

#[cfg(test)]
#[path = "hashcache_tiers_boundary_tests.rs"]
mod hashcache_tiers_boundary_tests;
