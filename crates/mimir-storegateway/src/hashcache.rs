//! Ported from github.com/prometheus/prometheus/tsdb/hashcache/series_hash_cache.go

use std::collections::HashMap;
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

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
}

#[derive(Debug)]
struct CacheGeneration {
    blocks: HashMap<String, Arc<BlockCacheGeneration>>,
    length: Arc<AtomicU64>,
}

impl CacheGeneration {
    fn new() -> Self {
        Self {
            blocks: HashMap::new(),
            length: Arc::new(AtomicU64::new(0)),
        }
    }
}

/// Bounded cache mapping the per-block series ID to its labels hash.
#[derive(Debug)]
pub struct SeriesHashCache {
    max_entries_per_generation: u64,
    generations: RwLock<[CacheGeneration; NUM_GENERATIONS]>,
}

impl SeriesHashCache {
    pub fn new(max_bytes: u64) -> Self {
        Self {
            max_entries_per_generation: (max_bytes
                / APPROX_BYTES_PER_ENTRY
                / NUM_GENERATIONS as u64)
                .max(1),
            generations: RwLock::new(std::array::from_fn(|_| CacheGeneration::new())),
        }
    }

    pub fn max_entries_per_generation(&self) -> u64 {
        self.max_entries_per_generation
    }

    /// The returned reference should only be retained for the duration of one query.
    pub fn get_block_cache(&self, block_id: &str) -> BlockSeriesHashCache {
        if self.generations.read()[0].length.load(Ordering::Acquire)
            >= self.max_entries_per_generation
        {
            self.gc();
        }
        {
            let generations = self.generations.read();
            let cache = Self::collect(&generations, block_id);
            if cache.generations[0].is_some() {
                return cache;
            }
        }
        let mut generations = self.generations.write();
        let current = &mut generations[0];
        if !current.blocks.contains_key(block_id) {
            let block = Arc::new(BlockCacheGeneration::new(Arc::clone(&current.length)));
            current.blocks.insert(block_id.to_string(), block);
        }
        Self::collect(&generations, block_id)
    }

    pub fn get_block_cache_provider(
        self: &Arc<Self>,
        block_id: impl Into<String>,
    ) -> BlockSeriesHashCacheProvider {
        BlockSeriesHashCacheProvider {
            cache: Arc::clone(self),
            block_id: block_id.into(),
        }
    }

    fn collect(
        generations: &[CacheGeneration; NUM_GENERATIONS],
        block_id: &str,
    ) -> BlockSeriesHashCache {
        BlockSeriesHashCache {
            generations: std::array::from_fn(|idx| generations[idx].blocks.get(block_id).cloned()),
        }
    }

    fn gc(&self) {
        let mut generations = self.generations.write();
        if generations[0].length.load(Ordering::Acquire) < self.max_entries_per_generation {
            return;
        }
        generations.rotate_right(1);
        generations[0] = CacheGeneration::new();
    }
}

#[derive(Clone, Debug)]
pub struct BlockSeriesHashCache {
    generations: [Option<Arc<BlockCacheGeneration>>; NUM_GENERATIONS],
}

impl BlockSeriesHashCache {
    pub fn fetch(&self, series_id: u64) -> Option<u64> {
        self.generations.iter().flatten().find_map(|generation| {
            generation.stripe(series_id).read().get(&series_id).copied()
        })
    }

    pub fn store(&self, series_id: u64, hash: u64) {
        let Some(generation) = &self.generations[0] else {
            return;
        };
        let inserted = generation
            .stripe(series_id)
            .write()
            .insert(series_id, hash)
            .is_none();
        if inserted {
            generation.length.fetch_add(1, Ordering::AcqRel);
        }
    }
}

#[derive(Clone, Debug)]
pub struct BlockSeriesHashCacheProvider {
    cache: Arc<SeriesHashCache>,
    block_id: String,
}

impl BlockSeriesHashCacheProvider {
    pub fn series_hash_cache(&self) -> BlockSeriesHashCache {
        self.cache.get_block_cache(&self.block_id)
    }
}
