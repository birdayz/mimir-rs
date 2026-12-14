//! Ported from github.com/prometheus/prometheus/tsdb/hashcache/series_hash_cache.go

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock, Weak};

use parking_lot::RwLock;

pub const NUM_GENERATIONS: usize = 4;
pub const APPROX_BYTES_PER_ENTRY: u64 = 36;

const NUM_STRIPES: usize = 16;
const STRIPE_MULTIPLIER: u64 = 0x9E37_79B9_7F4A_7C15;

#[derive(Debug, Default)]
struct U64MixHasher(u64);

impl Hasher for U64MixHasher {
    fn finish(&self) -> u64 {
        self.0
    }

    fn write(&mut self, bytes: &[u8]) {
        for byte in bytes {
            self.0 = (self.0.rotate_left(5) ^ u64::from(*byte)).wrapping_mul(STRIPE_MULTIPLIER);
        }
    }

    fn write_u64(&mut self, value: u64) {
        let mut x = value.wrapping_add(STRIPE_MULTIPLIER);
        x = (x ^ (x >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        self.0 = x ^ (x >> 31);
    }
}

type Stripe = RwLock<HashMap<u64, u64, BuildHasherDefault<U64MixHasher>>>;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct BlockCacheKey {
    user_id: String,
    block_id: String,
}

#[derive(Debug)]
struct BlockCacheGeneration {
    stripes: [Stripe; NUM_STRIPES],
    length: Arc<AtomicU64>,
}

impl BlockCacheGeneration {
    fn new(length: Arc<AtomicU64>) -> Self {
        Self {
            stripes: std::array::from_fn(|_| RwLock::new(HashMap::default())),
            length,
        }
    }

    fn stripe(&self, series_id: u64) -> &Stripe {
        &self.stripes[(series_id.wrapping_mul(STRIPE_MULTIPLIER) >> 60) as usize]
    }

    fn insert(&self, series_id: u64, hash: u64, max_entries: u64) {
        let mut stripe = self.stripe(series_id).write();
        if let Some(existing) = stripe.get_mut(&series_id) {
            *existing = hash;
            return;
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
            stripe.insert(series_id, hash);
        }
    }
}

#[derive(Debug)]
struct CacheGeneration {
    blocks: RwLock<HashMap<BlockCacheKey, Arc<BlockCacheGeneration>>>,
    length: Arc<AtomicU64>,
}

impl CacheGeneration {
    fn new() -> Self {
        Self {
            blocks: RwLock::new(HashMap::new()),
            length: Arc::new(AtomicU64::new(0)),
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
        let older = std::array::from_fn(|idx| generations[idx + 1].blocks.read().get(&key).cloned());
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
        let evicted = {
            let mut generations = self.generations.write();
            if generations[0].length.load(Ordering::Acquire) < self.max_entries_per_generation {
                return;
            }
            generations.rotate_right(1);
            std::mem::replace(&mut generations[0], Arc::new(CacheGeneration::new()))
        };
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
    fn block(&self, gen0: &CacheGeneration) -> &Arc<BlockCacheGeneration> {
        self.block.get_or_init(|| {
            let mut blocks = gen0.blocks.write();
            Arc::clone(blocks.entry(self.key.clone()).or_insert_with(|| {
                Arc::new(BlockCacheGeneration::new(Arc::clone(&gen0.length)))
            }))
        })
    }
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
            .find_map(|generation| generation.stripe(series_id).read().get(&series_id).copied())
    }

    /// Drops the postings whose cached hash falls outside the shard, keeping cache misses.
    /// Returns `(requests, hits)` exactly as one `fetch` per posting would count them.
    pub fn filter_postings_by_shard_in_place(
        &self,
        postings: &mut Vec<u64>,
        shard_index: u64,
        shard_count: u64,
    ) -> (usize, usize) {
        const BATCH_THRESHOLD: usize = 32;
        const KEEP: u8 = 1;
        const DROP: u8 = 2;

        let total = postings.len();
        if total == 0 {
            return (0, 0);
        }
        let Some(current) = self.current.as_ref() else {
            return (total, 0);
        };
        if total < BATCH_THRESHOLD {
            let mut hits = 0usize;
            let mut write_idx = 0usize;
            for read_idx in 0..total {
                let id = postings[read_idx];
                let keep = match self.fetch(id) {
                    Some(hash) => {
                        hits += 1;
                        hash % shard_count == shard_index
                    }
                    None => true,
                };
                if keep {
                    postings[write_idx] = id;
                    write_idx += 1;
                }
            }
            postings.truncate(write_idx);
            return (total, hits);
        }

        let mut active: Vec<&Arc<BlockCacheGeneration>> = Vec::with_capacity(NUM_GENERATIONS);
        active.extend(current.block.get());
        active.extend(self.older.iter().flatten());
        if active.is_empty() {
            return (total, 0);
        }

        let mut state = vec![0u8; total];
        let mut hits = 0usize;
        for generation in active {
            let guards: [_; NUM_STRIPES] = std::array::from_fn(|i| generation.stripes[i].read());
            let mut remaining = 0usize;
            for (slot, &id) in state.iter_mut().zip(postings.iter()) {
                if *slot != 0 {
                    continue;
                }
                let stripe_idx = (id.wrapping_mul(STRIPE_MULTIPLIER) >> 60) as usize;
                if let Some(&hash) = guards[stripe_idx].get(&id) {
                    hits += 1;
                    *slot = if hash % shard_count == shard_index { KEEP } else { DROP };
                } else {
                    remaining += 1;
                }
            }
            drop(guards);
            if remaining == 0 {
                break;
            }
        }

        let mut idx = 0usize;
        postings.retain(|_| {
            let keep = state[idx] != DROP;
            idx += 1;
            keep
        });
        (total, hits)
    }

    pub fn store(&self, series_id: u64, hash: u64) {
        let Some(current) = &self.current else {
            return;
        };
        let Some(gen0) = current.gen0.upgrade() else {
            return;
        };
        if current.block.get().is_none() && gen0.length.load(Ordering::Relaxed) >= current.max_entries
        {
            return;
        }
        current
            .block(&gen0)
            .insert(series_id, hash, current.max_entries);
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
