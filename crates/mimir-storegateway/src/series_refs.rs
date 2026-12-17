//! Ported from github.com/grafana/mimir/pkg/storegateway/series_refs.go

#![allow(non_camel_case_types)]
#![allow(non_snake_case)]
#![allow(non_upper_case_globals)]

use std::cmp::Ordering;

use mimir_storage::sharding::ShardSelector;
use mimir_tsdb::labels::{Labels, ScratchBuilder, METRIC_NAME};
use ulid::Ulid;

use crate::limiter::{ChunksLimiter, SeriesLimiter};
use crate::stats::QueryStats;

pub type SeriesChunkRef = seriesChunkRef;
pub type SeriesId = u64;

impl<T, U: iterator<T> + ?Sized> iterator<T> for Box<U> {
    fn Next(&mut self) -> bool {
        (**self).Next()
    }

    fn At(&self) -> T {
        (**self).At()
    }

    fn Err(&self) -> Option<String> {
        (**self).Err()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct seriesChunkRef {
    pub blockID: Ulid,
    pub segmentFile: u32,
    pub segFileOffset: u32,
    /// Length is 0 when the length of the chunk isn't known.
    pub length: u32,
    pub minTime: i64,
    pub maxTime: i64,
}

impl seriesChunkRef {
    /// Returns > 0 when self sorts before other.
    pub fn Compare(&self, other: &Self) -> i32 {
        match self.minTime.cmp(&other.minTime) {
            Ordering::Less => 1,
            Ordering::Greater => -1,
            Ordering::Equal => match self.maxTime.cmp(&other.maxTime) {
                Ordering::Less => 1,
                Ordering::Greater => -1,
                Ordering::Equal => 0,
            },
        }
    }

    pub fn ref_id(&self) -> u64 {
        chunk_ref(self.segmentFile, self.segFileOffset)
    }
}

#[inline]
pub fn chunk_segment_file(id: u64) -> u32 {
    (id >> 32) as u32
}

#[inline]
pub fn chunk_offset(id: u64) -> u32 {
    id as u32
}

#[inline]
pub fn chunk_ref(segment_file: u32, offset: u32) -> u64 {
    ((segment_file as u64) << 32) | offset as u64
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct seriesChunkRefs {
    pub lset: Labels,
    pub refs: Vec<seriesChunkRef>,
}

/// A set of series sorted by labels.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct seriesChunkRefsSet {
    pub series: Vec<seriesChunkRefs>,
    pub releasable: bool,
}

impl seriesChunkRefsSet {
    pub fn new(capacity: usize, releasable: bool) -> Self {
        Self {
            series: Vec::with_capacity(capacity),
            releasable,
        }
    }

    pub fn len(&self) -> usize {
        self.series.len()
    }

    pub fn is_empty(&self) -> bool {
        self.series.is_empty()
    }

    /// Kept for parity with the pooled Go implementation. Rust ownership makes
    /// releasing a no-op beyond dropping the caller's reference.
    pub fn release(&mut self) {
        if self.releasable {
            self.series.clear();
        }
    }

    pub fn makeUnreleasable(&self) -> Self {
        Self {
            series: self.series.clone(),
            releasable: false,
        }
    }

    pub fn make_unreleasable(&self) -> Self {
        self.makeUnreleasable()
    }
}

pub fn new_series_chunk_refs_set(capacity: usize, releasable: bool) -> seriesChunkRefsSet {
    seriesChunkRefsSet::new(capacity, releasable)
}

pub trait iterator<T> {
    fn Next(&mut self) -> bool;
    fn At(&self) -> T;
    fn Err(&self) -> Option<String>;
}

pub trait SeriesIterator<T>: iterator<T> {}
impl<T, U: iterator<T>> SeriesIterator<T> for U {}

#[derive(Clone, Debug)]
pub struct seriesChunkRefsIterator {
    pub currentOffset: i64,
    pub set: seriesChunkRefsSet,
}

impl seriesChunkRefsIterator {
    pub fn new(set: seriesChunkRefsSet) -> Self {
        Self {
            currentOffset: -1,
            set,
        }
    }

    pub fn reset(&mut self, set: seriesChunkRefsSet) {
        self.set = set;
        self.currentOffset = -1;
    }

    pub fn resetIteratorAndReleasePreviousSet(&mut self, set: seriesChunkRefsSet) {
        self.set.release();
        self.reset(set);
    }

    pub fn Done(&self) -> bool {
        self.set.is_empty() || self.currentOffset >= self.set.len() as i64
    }
}

impl iterator<seriesChunkRefs> for seriesChunkRefsIterator {
    fn Next(&mut self) -> bool {
        self.currentOffset += 1;
        !self.Done()
    }

    fn At(&self) -> seriesChunkRefs {
        if self.currentOffset < 0 || self.currentOffset >= self.set.len() as i64 {
            return seriesChunkRefs::default();
        }
        self.set.series[self.currentOffset as usize].clone()
    }

    fn Err(&self) -> Option<String> {
        None
    }
}

pub fn new_series_chunk_refs_iterator(set: seriesChunkRefsSet) -> seriesChunkRefsIterator {
    seriesChunkRefsIterator::new(set)
}

pub struct sliceSeriesChunkRefsSetIterator {
    pub current: i64,
    pub sets: Vec<seriesChunkRefsSet>,
    pub err: Option<String>,
}

impl sliceSeriesChunkRefsSetIterator {
    pub fn new(err: Option<String>, sets: Vec<seriesChunkRefsSet>) -> Self {
        Self {
            current: -1,
            sets,
            err,
        }
    }

    pub fn reset(&mut self, sets: Vec<seriesChunkRefsSet>) {
        self.current = -1;
        self.sets = sets;
    }
}

impl iterator<seriesChunkRefsSet> for sliceSeriesChunkRefsSetIterator {
    fn Next(&mut self) -> bool {
        self.current += 1;
        self.current < self.sets.len() as i64
    }

    fn At(&self) -> seriesChunkRefsSet {
        if self.current < 0 || self.current >= self.sets.len() as i64 {
            return seriesChunkRefsSet::default();
        }
        self.sets[self.current as usize].clone()
    }

    fn Err(&self) -> Option<String> {
        if self.current >= self.sets.len() as i64 {
            self.err.clone()
        } else {
            None
        }
    }
}

pub fn new_slice_series_chunk_refs_set_iterator(
    err: Option<String>,
    sets: Vec<seriesChunkRefsSet>,
) -> sliceSeriesChunkRefsSetIterator {
    sliceSeriesChunkRefsSetIterator::new(err, sets)
}

#[derive(Clone, Debug, Default)]
pub struct emptySeriesChunkRefsSetIterator;

impl iterator<seriesChunkRefsSet> for emptySeriesChunkRefsSetIterator {
    fn Next(&mut self) -> bool {
        false
    }

    fn At(&self) -> seriesChunkRefsSet {
        seriesChunkRefsSet::default()
    }

    fn Err(&self) -> Option<String> {
        None
    }
}

pub struct flattenedSeriesChunkRefsIterator<I> {
    from: I,
    iterator: seriesChunkRefsIterator,
}

impl<I: iterator<seriesChunkRefsSet>> flattenedSeriesChunkRefsIterator<I> {
    pub fn new(from: I) -> Self {
        Self {
            from,
            iterator: seriesChunkRefsIterator::new(seriesChunkRefsSet::default()),
        }
    }
}

impl<I: iterator<seriesChunkRefsSet>> iterator<seriesChunkRefs>
    for flattenedSeriesChunkRefsIterator<I>
{
    fn Next(&mut self) -> bool {
        loop {
            if self.iterator.Next() {
                return true;
            }
            if !self.from.Next() {
                self.iterator.reset(seriesChunkRefsSet::default());
                return false;
            }
            self.iterator.reset(self.from.At());
        }
    }

    fn At(&self) -> seriesChunkRefs {
        self.iterator.At()
    }

    fn Err(&self) -> Option<String> {
        self.from.Err()
    }
}

pub fn new_flattened_series_chunk_refs_iterator<I: iterator<seriesChunkRefsSet>>(
    from: I,
) -> flattenedSeriesChunkRefsIterator<I> {
    flattenedSeriesChunkRefsIterator::new(from)
}

#[derive(Clone, Debug)]
pub struct postingsSetsIterator {
    pub postings: Vec<SeriesId>,
    pub batchSize: usize,
    pub nextBatchPostingsOffset: usize,
    pub currentBatch: Vec<SeriesId>,
}

impl postingsSetsIterator {
    pub fn new(postings: Vec<SeriesId>, batch_size: usize) -> Self {
        Self {
            postings,
            batchSize: batch_size,
            nextBatchPostingsOffset: 0,
            currentBatch: Vec::new(),
        }
    }

    pub fn Next(&mut self) -> bool {
        if self.nextBatchPostingsOffset >= self.postings.len() {
            return false;
        }
        let end = (self.nextBatchPostingsOffset + self.batchSize).min(self.postings.len());
        self.currentBatch = self.postings[self.nextBatchPostingsOffset..end].to_vec();
        self.nextBatchPostingsOffset += self.batchSize;
        true
    }

    pub fn At(&self) -> Vec<SeriesId> {
        self.currentBatch.clone()
    }
}

pub fn new_postings_sets_iterator(
    postings: Vec<SeriesId>,
    batch_size: usize,
) -> postingsSetsIterator {
    postingsSetsIterator::new(postings, batch_size)
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct seriesIteratorStrategy(pub u8);

impl seriesIteratorStrategy {
    pub const noChunkRefs: Self = Self(0b0000_0001);
    pub const overlapMintMaxt: Self = Self(0b0000_0010);

    pub fn isNoChunkRefs(self) -> bool {
        self.0 & Self::noChunkRefs.0 != 0
    }

    pub fn isOverlapMintMaxt(self) -> bool {
        self.0 & Self::overlapMintMaxt.0 != 0
    }

    pub fn isOnEntireBlock(self) -> bool {
        !self.isOverlapMintMaxt()
    }

    pub fn isNoChunkRefsOnEntireBlock(self) -> bool {
        self.isNoChunkRefs() && self.isOnEntireBlock()
    }

    pub fn isNoChunkRefsAndOverlapMintMaxt(self) -> bool {
        self.isNoChunkRefs() && self.isOverlapMintMaxt()
    }

    pub fn withNoChunkRefs(self) -> Self {
        Self(self.0 | Self::noChunkRefs.0)
    }

    pub fn withChunkRefs(self) -> Self {
        Self(self.0 & !Self::noChunkRefs.0)
    }
}

pub const defaultStrategy: seriesIteratorStrategy = seriesIteratorStrategy::overlapMintMaxt;

pub fn merge_series_chunk_refs(a: &seriesChunkRefs, b: &seriesChunkRefs) -> seriesChunkRefs {
    let mut refs = Vec::with_capacity(a.refs.len() + b.refs.len());
    let mut ai = 0;
    let mut bi = 0;
    while ai < a.refs.len() && bi < b.refs.len() {
        if a.refs[ai].Compare(&b.refs[bi]) > 0 {
            refs.push(a.refs[ai]);
            ai += 1;
        } else {
            refs.push(b.refs[bi]);
            bi += 1;
        }
    }
    refs.extend_from_slice(&a.refs[ai..]);
    refs.extend_from_slice(&b.refs[bi..]);
    seriesChunkRefs {
        lset: a.lset.clone(),
        refs,
    }
}

pub struct mergedSeriesChunkRefsSet<A, B> {
    batchSize: usize,
    a: A,
    b: B,
    aAt: seriesChunkRefsIterator,
    bAt: seriesChunkRefsIterator,
    current: seriesChunkRefsSet,
    done: bool,
    err: Option<String>,
}

impl<A: iterator<seriesChunkRefsSet>, B: iterator<seriesChunkRefsSet>>
    mergedSeriesChunkRefsSet<A, B>
{
    pub fn new(batch_size: usize, a: A, b: B) -> Self {
        Self {
            batchSize: batch_size,
            a,
            b,
            aAt: seriesChunkRefsIterator::new(seriesChunkRefsSet::default()),
            bAt: seriesChunkRefsIterator::new(seriesChunkRefsSet::default()),
            current: seriesChunkRefsSet::default(),
            done: false,
            err: None,
        }
    }

    fn ensure_cursor(&mut self, side_a: bool) -> bool {
        loop {
            let done = if side_a {
                self.aAt.Done()
            } else {
                self.bAt.Done()
            };
            if !done {
                return true;
            }
            let next = if side_a { self.a.Next() } else { self.b.Next() };
            if next {
                let set = if side_a { self.a.At() } else { self.b.At() };
                if side_a {
                    self.aAt.reset(set);
                    self.aAt.Next();
                } else {
                    self.bAt.reset(set);
                    self.bAt.Next();
                }
                continue;
            }
            self.err = if side_a { self.a.Err() } else { self.b.Err() };
            return false;
        }
    }

    fn next_unique_entry(&mut self) -> Option<seriesChunkRefs> {
        if self.aAt.Done() && self.bAt.Done() {
            return None;
        }
        if self.aAt.Done() {
            let out = self.bAt.At();
            self.bAt.Next();
            return Some(out);
        }
        if self.bAt.Done() {
            let out = self.aAt.At();
            self.aAt.Next();
            return Some(out);
        }

        let a = self.aAt.At();
        let b = self.bAt.At();
        match Labels::compare(&a.lset, &b.lset) {
            d if d > 0 => {
                self.bAt.Next();
                Some(b)
            }
            d if d < 0 => {
                self.aAt.Next();
                Some(a)
            }
            _ => {
                self.aAt.Next();
                self.bAt.Next();
                Some(merge_series_chunk_refs(&a, &b))
            }
        }
    }
}

impl<A: iterator<seriesChunkRefsSet>, B: iterator<seriesChunkRefsSet>> iterator<seriesChunkRefsSet>
    for mergedSeriesChunkRefsSet<A, B>
{
    fn Next(&mut self) -> bool {
        if self.done {
            return false;
        }
        let mut next = seriesChunkRefsSet::new(self.batchSize, true);
        for _ in 0..self.batchSize {
            let a_ready = self.ensure_cursor(true);
            let b_ready = self.ensure_cursor(false);
            if self.err.is_some() {
                self.done = true;
                self.current = seriesChunkRefsSet::default();
                return false;
            }
            if !a_ready && !b_ready {
                break;
            }
            match self.next_unique_entry() {
                Some(series) => next.series.push(series),
                None => break,
            }
        }
        if next.is_empty() {
            self.done = true;
            self.current = seriesChunkRefsSet::default();
            return false;
        }
        self.current = next;
        true
    }

    fn At(&self) -> seriesChunkRefsSet {
        self.current.clone()
    }

    fn Err(&self) -> Option<String> {
        self.err
            .clone()
            .or_else(|| self.a.Err())
            .or_else(|| self.b.Err())
    }
}

pub fn deduplicating_series_chunk_refs_set_iterator(
    batch_size: usize,
    all: Vec<Box<dyn iterator<seriesChunkRefsSet>>>,
) -> Box<dyn iterator<seriesChunkRefsSet>> {
    Box::new(deduplicatingSeriesChunkRefsSetIterator::new(
        batch_size,
        oneBoxIterator {
            inner: all.into_iter().next(),
        },
    ))
}

pub fn mergedSeriesChunkRefsSetIterators(
    merged_batch_size: usize,
    all: Vec<Box<dyn iterator<seriesChunkRefsSet>>>,
) -> Box<dyn iterator<seriesChunkRefsSet>> {
    match all.len() {
        0 => Box::new(emptySeriesChunkRefsSetIterator),
        1 => {
            let inner = all.into_iter().next().into_iter().collect::<Vec<_>>();
            Box::new(deduplicating_series_chunk_refs_set_iterator(
                merged_batch_size,
                inner,
            ))
        }
        _ => {
            let mut all = all;
            let right = all.split_off(all.len() / 2);
            Box::new(mergedSeriesChunkRefsSet::new(
                merged_batch_size,
                mergedSeriesChunkRefsSetIterators(merged_batch_size, all),
                mergedSeriesChunkRefsSetIterators(merged_batch_size, right),
            ))
        }
    }
}

struct oneBoxIterator {
    inner: Option<Box<dyn iterator<seriesChunkRefsSet>>>,
}

impl iterator<seriesChunkRefsSet> for oneBoxIterator {
    fn Next(&mut self) -> bool {
        self.inner.as_mut().is_some_and(|it| it.Next())
    }

    fn At(&self) -> seriesChunkRefsSet {
        self.inner.as_ref().map(|it| it.At()).unwrap_or_default()
    }

    fn Err(&self) -> Option<String> {
        self.inner.as_ref().and_then(|it| it.Err())
    }
}

pub struct limitingSeriesChunkRefsSetIterator<I> {
    from: I,
    chunksLimiter: std::sync::Arc<dyn ChunksLimiter>,
    seriesLimiter: std::sync::Arc<dyn SeriesLimiter>,
    err: Option<String>,
    currentBatch: seriesChunkRefsSet,
}

impl<I: iterator<seriesChunkRefsSet>> limitingSeriesChunkRefsSetIterator<I> {
    pub fn new(
        from: I,
        chunks_limiter: std::sync::Arc<dyn ChunksLimiter>,
        series_limiter: std::sync::Arc<dyn SeriesLimiter>,
    ) -> Self {
        Self {
            from,
            chunksLimiter: chunks_limiter,
            seriesLimiter: series_limiter,
            err: None,
            currentBatch: seriesChunkRefsSet::default(),
        }
    }
}

impl<I: iterator<seriesChunkRefsSet>> iterator<seriesChunkRefsSet>
    for limitingSeriesChunkRefsSetIterator<I>
{
    fn Next(&mut self) -> bool {
        if self.err.is_some() {
            return false;
        }
        if !self.from.Next() {
            self.err = self.from.Err();
            return false;
        }
        self.currentBatch = self.from.At();
        if let Err(err) = self.seriesLimiter.reserve(self.currentBatch.len() as u64) {
            self.err = Some(err.to_string());
            return false;
        }
        let total_chunks: usize = self.currentBatch.series.iter().map(|s| s.refs.len()).sum();
        if let Err(err) = self.chunksLimiter.reserve(total_chunks as u64) {
            self.err = Some(err.to_string());
            return false;
        }
        true
    }

    fn At(&self) -> seriesChunkRefsSet {
        self.currentBatch.clone()
    }

    fn Err(&self) -> Option<String> {
        self.err.clone()
    }
}

pub fn new_limiting_series_chunk_refs_set_iterator<I: iterator<seriesChunkRefsSet>>(
    from: I,
    chunks_limiter: std::sync::Arc<dyn ChunksLimiter>,
    series_limiter: std::sync::Arc<dyn SeriesLimiter>,
) -> limitingSeriesChunkRefsSetIterator<I> {
    limitingSeriesChunkRefsSetIterator::new(from, chunks_limiter, series_limiter)
}

pub struct truncatingSeriesChunkRefsSetIterator<I> {
    limit: usize,
    from: I,
    seriesReturned: usize,
    currentBatch: seriesChunkRefsSet,
}

impl<I: iterator<seriesChunkRefsSet>> truncatingSeriesChunkRefsSetIterator<I> {
    pub fn new(limit: usize, from: I) -> Self {
        Self {
            limit,
            from,
            seriesReturned: 0,
            currentBatch: seriesChunkRefsSet::default(),
        }
    }
}

impl<I: iterator<seriesChunkRefsSet>> iterator<seriesChunkRefsSet>
    for truncatingSeriesChunkRefsSetIterator<I>
{
    fn Next(&mut self) -> bool {
        if self.seriesReturned >= self.limit {
            return false;
        }
        if !self.from.Next() {
            return false;
        }
        self.currentBatch = self.from.At();
        let remaining = self.limit - self.seriesReturned;
        if self.currentBatch.len() > remaining {
            self.currentBatch.series.truncate(remaining);
        }
        self.seriesReturned += self.currentBatch.len();
        true
    }

    fn At(&self) -> seriesChunkRefsSet {
        self.currentBatch.clone()
    }

    fn Err(&self) -> Option<String> {
        self.from.Err()
    }
}

pub fn new_truncating_series_chunk_refs_set_iterator<I: iterator<seriesChunkRefsSet>>(
    limit: usize,
    from: I,
) -> truncatingSeriesChunkRefsSetIterator<I> {
    truncatingSeriesChunkRefsSetIterator::new(limit, from)
}

pub trait seriesHasher {
    fn Hash(&self, series_id: SeriesId, lset: &Labels, stats: &mut QueryStats) -> u64;
    fn CachedHash(&self, series_id: SeriesId, stats: &mut QueryStats) -> (u64, bool);

    fn filter_postings_by_shard_in_place(
        &self,
        postings: &mut Vec<SeriesId>,
        shard: &ShardSelector,
        stats: &mut QueryStats,
    ) {
        self.filter_postings_by_shard_in_place_with_known_owned(postings, shard, stats, None);
    }

    fn filter_postings_by_shard_in_place_with_known_owned(
        &self,
        postings: &mut Vec<SeriesId>,
        shard: &ShardSelector,
        stats: &mut QueryStats,
        mut known_owned: Option<&mut Vec<bool>>,
    ) {
        let mut write_idx = 0;
        let is_pow2 = shard.shard_count.is_power_of_two();
        let mask = shard.shard_count.wrapping_sub(1);
        if let Some(known_owned) = known_owned.as_deref_mut() {
            known_owned.clear();
            known_owned.reserve(postings.len());
        }
        for read_idx in 0..postings.len() {
            let series_id = postings[read_idx];
            let (hash, ok) = self.CachedHash(series_id, stats);
            let owned = if is_pow2 {
                (hash & mask) == shard.shard_index
            } else {
                hash % shard.shard_count == shard.shard_index
            };
            if !ok || owned {
                postings[write_idx] = series_id;
                if let Some(known_owned) = known_owned.as_deref_mut() {
                    known_owned.push(ok);
                }
                write_idx += 1;
            }
        }
        postings.truncate(write_idx);
    }
}

#[derive(Clone, Debug)]
pub struct cachedSeriesHasher {
    cache: Option<crate::hashcache::BlockSeriesHashCache>,
    _owned_cache: Option<std::sync::Arc<crate::hashcache::SeriesHashCache>>,
}

impl Default for cachedSeriesHasher {
    fn default() -> Self {
        Self::new()
    }
}

impl cachedSeriesHasher {
    pub fn new() -> Self {
        Self::with_capacity(1024 * 1024)
    }

    pub fn with_capacity(capacity: usize) -> Self {
        let owned = std::sync::Arc::new(crate::hashcache::SeriesHashCache::new(capacity as u64));
        let block = owned.get_block_cache("", "");
        Self {
            cache: Some(block),
            _owned_cache: Some(owned),
        }
    }

    pub fn from_block_cache(cache: crate::hashcache::BlockSeriesHashCache) -> Self {
        Self {
            cache: Some(cache),
            _owned_cache: None,
        }
    }

    pub fn none() -> Self {
        Self {
            cache: None,
            _owned_cache: None,
        }
    }

    /// Batched `seriesHasher.Hash`: one cache lookup pass and one store pass for the whole
    /// batch, with the same request/hit accounting as one `Hash` call per series. `out[i]`
    /// is the hash of `ids[i]`, whose labels are `lsets(i)`.
    pub fn hash_many<'a>(
        &self,
        ids: &[SeriesId],
        lsets: impl Fn(usize) -> &'a Labels,
        stats: &mut QueryStats,
        out: &mut Vec<u64>,
    ) {
        stats.series_hash_cache_requests += ids.len();
        let mut cached = Vec::new();
        let hits = match &self.cache {
            Some(cache) => cache.fetch_many(ids, &mut cached),
            None => {
                cached.resize(ids.len(), None);
                0
            }
        };
        stats.series_hash_cache_hits += hits;
        out.clear();
        out.reserve(ids.len());
        let mut computed = Vec::with_capacity(ids.len() - hits);
        for (i, id) in ids.iter().enumerate() {
            match cached[i] {
                Some(hash) => out.push(hash),
                None => {
                    let hash = lsets(i).stable_hash();
                    computed.push((*id, hash));
                    out.push(hash);
                }
            }
        }
        if let Some(cache) = &self.cache {
            cache.store_many(&computed);
        }
    }

    /// Hash a batch whose cached shard hits were already proven by the postings pre-filter.
    /// `known_owned[i]` means `ids[i]` is cached and shard-owned, so only misses are looked up
    /// and hashed. Requests/hits preserve the accounting of one `Hash` call per id.
    pub fn hash_many_with_known_owned<'a>(
        &self,
        ids: &[SeriesId],
        known_owned: &[bool],
        lsets: impl Fn(usize) -> &'a Labels,
        stats: &mut QueryStats,
        out: &mut Vec<u64>,
    ) {
        debug_assert_eq!(ids.len(), known_owned.len());
        out.clear();
        out.resize(ids.len(), 0);

        let known_count = known_owned.iter().filter(|&&known| known).count();
        stats.series_hash_cache_requests += known_count;
        stats.series_hash_cache_hits += known_count;
        if known_count == ids.len() {
            return;
        }

        let mut miss_indices = Vec::with_capacity(ids.len() - known_count);
        let mut miss_ids = Vec::with_capacity(ids.len() - known_count);
        for (i, (&id, &known)) in ids.iter().zip(known_owned).enumerate() {
            if !known {
                miss_indices.push(i);
                miss_ids.push(id);
            }
        }
        let mut miss_hashes = Vec::with_capacity(miss_ids.len());
        self.hash_many(
            &miss_ids,
            |i| lsets(miss_indices[i]),
            stats,
            &mut miss_hashes,
        );
        for (idx, hash) in miss_indices.into_iter().zip(miss_hashes) {
            out[idx] = hash;
        }
    }
}

impl seriesHasher for cachedSeriesHasher {
    fn Hash(&self, series_id: SeriesId, lset: &Labels, stats: &mut QueryStats) -> u64 {
        if let (hash, true) = self.CachedHash(series_id, stats) {
            return hash;
        }
        let hash = lset.stable_hash();
        if let Some(cache) = &self.cache {
            cache.store(series_id, hash);
        }
        hash
    }

    fn CachedHash(&self, series_id: SeriesId, stats: &mut QueryStats) -> (u64, bool) {
        stats.series_hash_cache_requests += 1;
        let found = self.cache.as_ref().and_then(|cache| cache.fetch(series_id));
        if let Some(hash) = found {
            stats.series_hash_cache_hits += 1;
            (hash, true)
        } else {
            (0, false)
        }
    }

    fn filter_postings_by_shard_in_place(
        &self,
        postings: &mut Vec<SeriesId>,
        shard: &ShardSelector,
        stats: &mut QueryStats,
    ) {
        self.filter_postings_by_shard_in_place_with_known_owned(postings, shard, stats, None);
    }

    fn filter_postings_by_shard_in_place_with_known_owned(
        &self,
        postings: &mut Vec<SeriesId>,
        shard: &ShardSelector,
        stats: &mut QueryStats,
        mut known_owned: Option<&mut Vec<bool>>,
    ) {
        match &self.cache {
            Some(cache) => {
                let (requests, hits) = cache.filter_postings_by_shard_in_place_with_known_owned(
                    postings,
                    shard.shard_index,
                    shard.shard_count,
                    known_owned.as_deref_mut(),
                );
                stats.series_hash_cache_requests += requests;
                stats.series_hash_cache_hits += hits;
            }
            None => {
                stats.series_hash_cache_requests += postings.len();
                if let Some(known_owned) = known_owned {
                    known_owned.clear();
                    known_owned.resize(postings.len(), false);
                }
            }
        }
    }
}

pub fn shard_owned(
    shard: Option<&ShardSelector>,
    hasher: &dyn seriesHasher,
    id: SeriesId,
    lset: &Labels,
    stats: &mut QueryStats,
) -> bool {
    match shard {
        None => true,
        Some(shard) => {
            let hash = hasher.Hash(id, lset, stats);
            if shard.shard_count.is_power_of_two() {
                (hash & (shard.shard_count - 1)) == shard.shard_index
            } else {
                hash % shard.shard_count == shard.shard_index
            }
        }
    }
}

pub fn filter_postings_by_cached_shard_hash(
    postings: &mut Vec<SeriesId>,
    shard: &ShardSelector,
    hasher: &dyn seriesHasher,
    stats: &mut QueryStats,
) -> Vec<SeriesId> {
    filter_postings_by_cached_shard_hash_in_place(postings, shard, hasher, stats);
    postings.clone()
}

pub fn filter_postings_by_cached_shard_hash_in_place(
    postings: &mut Vec<SeriesId>,
    shard: &ShardSelector,
    hasher: &dyn seriesHasher,
    stats: &mut QueryStats,
) {
    hasher.filter_postings_by_shard_in_place(postings, shard, stats);
}

/// Same filtering as the uncached variant, additionally recording for every surviving posting
/// whether its cached hash already proved shard ownership. The result is aligned with `postings`,
/// so the loading path can avoid probing the hash cache a second time.
pub fn filter_postings_by_cached_shard_hash_in_place_with_known_owned(
    postings: &mut Vec<SeriesId>,
    shard: &ShardSelector,
    hasher: &dyn seriesHasher,
    stats: &mut QueryStats,
    known_owned: &mut Vec<bool>,
) {
    hasher.filter_postings_by_shard_in_place_with_known_owned(
        postings,
        shard,
        stats,
        Some(known_owned),
    );
}

pub fn create_series_chunk_refs_set(
    min_series_id: usize,
    max_series_id: usize,
    releasable: bool,
) -> seriesChunkRefsSet {
    let mut set =
        seriesChunkRefsSet::new(max_series_id.saturating_sub(min_series_id) + 1, releasable);
    let mut builder = ScratchBuilder::new(1);
    for series_id in min_series_id..=max_series_id {
        builder.reset();
        builder.add(METRIC_NAME, &format!("metric_{series_id:06}"));
        set.series.push(seriesChunkRefs {
            lset: builder.labels(),
            refs: Vec::new(),
        });
    }
    set
}

#[inline]
pub(crate) fn clamp_chunk_length_against_next(
    segment_file: u32,
    seg_file_offset: u32,
    length: &mut u32,
    next_metas: &[mimir_tsdb::chunks_block::ChunkMeta],
) {
    let Some(first) = next_metas.first() else {
        return;
    };
    if segment_file != chunk_segment_file(first.ref_id) {
        return;
    }
    let Some(diff) = chunk_offset(first.ref_id).checked_sub(seg_file_offset) else {
        return;
    };
    if diff > 0 && *length > diff {
        *length = diff;
    }
}

#[inline]
pub(crate) fn infer_chunk_length(
    metas: &[mimir_tsdb::chunks_block::ChunkMeta],
    idx: usize,
    stats: &mut QueryStats,
) -> u32 {
    let meta = &metas[idx];
    if idx + 1 < metas.len()
        && chunk_segment_file(metas[idx + 1].ref_id) == chunk_segment_file(meta.ref_id)
    {
        let diff = chunk_offset(metas[idx + 1].ref_id).wrapping_sub(chunk_offset(meta.ref_id));
        stats.chunks_inferred_size_count += 1;
        diff.min(crate::bucket_index_postings::ESTIMATED_MAX_CHUNK_SIZE)
    } else {
        stats.chunks_fallback_size_count += 1;
        crate::bucket_index_postings::ESTIMATED_MAX_CHUNK_SIZE
    }
}

/// Go `clampLastChunkLength`: clamps the length of the last chunk of the previous series to the
/// distance to the first chunk of the next series, when both live in the same segment file.
pub fn clamp_last_chunk_length(
    prev_refs: &mut [seriesChunkRef],
    next_metas: &[mimir_tsdb::chunks_block::ChunkMeta],
) {
    let Some(last) = prev_refs.last_mut() else {
        return;
    };
    clamp_chunk_length_against_next(
        last.segmentFile,
        last.segFileOffset,
        &mut last.length,
        next_metas,
    );
}

pub fn metas_to_chunk_refs(
    metas: &[mimir_tsdb::chunks_block::ChunkMeta],
    block_id: Ulid,
    min_t: i64,
    max_t: i64,
    stats: &mut QueryStats,
) -> Vec<seriesChunkRef> {
    let count = metas
        .iter()
        .filter(|m| m.overlaps_closed_interval(min_t, max_t))
        .count();
    let mut refs = Vec::with_capacity(count);
    for (idx, meta) in metas.iter().enumerate() {
        if !meta.overlaps_closed_interval(min_t, max_t) {
            continue;
        }
        let chunk_len = infer_chunk_length(metas, idx, stats);
        refs.push(seriesChunkRef {
            blockID: block_id,
            segmentFile: chunk_segment_file(meta.ref_id),
            segFileOffset: chunk_offset(meta.ref_id),
            length: chunk_len,
            minTime: meta.min_time,
            maxTime: meta.max_time,
        });
    }
    refs
}

pub fn read_all_series_chunk_refs_set<I: iterator<seriesChunkRefsSet>>(
    it: &mut I,
) -> Vec<seriesChunkRefsSet> {
    let mut out = Vec::new();
    while it.Next() {
        out.push(it.At());
    }
    out
}

pub fn read_all_series_chunk_refs<I: iterator<seriesChunkRefs>>(
    it: &mut I,
) -> Vec<seriesChunkRefs> {
    let mut out = Vec::new();
    while it.Next() {
        out.push(it.At());
    }
    out
}

pub struct seriesChunkRefsSeriesSet<I> {
    from: I,
    currentIterator: seriesChunkRefsIterator,
}

impl<I: iterator<seriesChunkRefsSet>> seriesChunkRefsSeriesSet<I> {
    pub fn new(from: I) -> Self {
        Self {
            from,
            currentIterator: seriesChunkRefsIterator::new(seriesChunkRefsSet::default()),
        }
    }

    pub fn Next(&mut self) -> bool {
        loop {
            if self.currentIterator.Next() {
                return true;
            }
            if !self.from.Next() {
                self.currentIterator.reset(seriesChunkRefsSet::default());
                return false;
            }
            self.currentIterator.reset(self.from.At());
        }
    }

    pub fn At(&self) -> (Labels, Vec<mimir_proto::storepb::AggrChunk>) {
        (self.currentIterator.At().lset, Vec::new())
    }

    pub fn Err(&self) -> Option<String> {
        self.from.Err()
    }
}

pub fn new_series_chunk_refs_series_set<I: iterator<seriesChunkRefsSet>>(
    from: I,
) -> seriesChunkRefsSeriesSet<I> {
    seriesChunkRefsSeriesSet::new(from)
}

pub struct deduplicatingSeriesChunkRefsSetIterator<I> {
    batch_size: usize,
    from: flattenedSeriesChunkRefsIterator<I>,
    peek: Option<seriesChunkRefs>,
    current: seriesChunkRefsSet,
}

impl<I: iterator<seriesChunkRefsSet>> deduplicatingSeriesChunkRefsSetIterator<I> {
    pub fn new(batch_size: usize, from: I) -> Self {
        Self {
            batch_size: batch_size.max(1),
            from: flattenedSeriesChunkRefsIterator::new(from),
            peek: None,
            current: seriesChunkRefsSet::default(),
        }
    }
}

impl<I: iterator<seriesChunkRefsSet>> iterator<seriesChunkRefsSet>
    for deduplicatingSeriesChunkRefsSetIterator<I>
{
    fn Next(&mut self) -> bool {
        let first = match self.peek.take() {
            Some(s) => s,
            None => {
                if !self.from.Next() {
                    return false;
                }
                self.from.At()
            }
        };
        let mut next = seriesChunkRefsSet::new(self.batch_size, true);
        next.series.push(first);
        let mut i = 0;
        while i < self.batch_size {
            if !self.from.Next() {
                break;
            }
            let next_series = self.from.At();
            if next.series[i].lset == next_series.lset {
                next.series[i].refs.extend(next_series.refs);
            } else {
                i += 1;
                if i >= self.batch_size {
                    self.peek = Some(next_series);
                    break;
                }
                next.series.push(next_series);
            }
        }
        self.current = next;
        true
    }

    fn At(&self) -> seriesChunkRefsSet {
        self.current.clone()
    }

    fn Err(&self) -> Option<String> {
        self.from.Err()
    }
}

#[cfg(test)]
mod known_owned_hash_tests {
    use super::*;

    fn labels(n: usize) -> Labels {
        Labels::from_pairs([
            ("__name__", "metric"),
            ("instance", format!("host-{n}").as_str()),
            ("job", "test"),
        ])
    }

    fn warm(hasher: &cachedSeriesHasher, cached_ids: &[SeriesId]) {
        let mut stats = QueryStats::default();
        for &id in cached_ids {
            hasher.Hash(id, &labels(id as usize), &mut stats);
        }
    }

    fn cached_hash(hasher: &cachedSeriesHasher, id: SeriesId) -> Option<u64> {
        hasher.cache.as_ref().unwrap().fetch(id)
    }

    #[test]
    fn hash_many_with_known_owned_matches_unoptimized_stats_and_hashes() {
        for cached_ids in [vec![], vec![0], vec![0, 1, 2, 4, 5], vec![0, 1, 2, 3, 4, 5]] {
            let expected_hasher = cachedSeriesHasher::with_capacity(1024);
            let actual_hasher = cachedSeriesHasher::with_capacity(1024);
            warm(&expected_hasher, &cached_ids);
            warm(&actual_hasher, &cached_ids);
            let lsets: Vec<Labels> = (0..6).map(labels).collect();
            let ids: Vec<SeriesId> = (0..6).collect();
            let known: Vec<bool> = ids
                .iter()
                .map(|id| cached_ids.contains(id) && id % 2 == 0)
                .collect();

            let mut expected_stats = QueryStats::default();
            let mut expected = Vec::new();
            expected_hasher.hash_many(&ids, |i| &lsets[i], &mut expected_stats, &mut expected);

            let mut actual_stats = QueryStats::default();
            let mut actual = Vec::new();
            actual_hasher.hash_many_with_known_owned(
                &ids,
                &known,
                |i| &lsets[i],
                &mut actual_stats,
                &mut actual,
            );

            assert_eq!(actual_stats, expected_stats, "cached {cached_ids:?}");
            for (i, &id) in ids.iter().enumerate() {
                if !known[i] {
                    assert_eq!(actual[i], expected[i], "id {id} cached {cached_ids:?}");
                }
                assert_eq!(
                    cached_hash(&actual_hasher, id),
                    cached_hash(&expected_hasher, id),
                    "cache id {id} cached {cached_ids:?}"
                );
            }
        }
    }

    #[test]
    fn hash_many_with_known_owned_all_known_skips_cache_probes() {
        let hasher = cachedSeriesHasher::with_capacity(1024);
        let lsets: Vec<Labels> = (0..8).map(labels).collect();
        let ids: Vec<SeriesId> = (0..8).collect();
        warm(&hasher, &ids);

        let mut stats = QueryStats::default();
        let mut out = Vec::new();
        hasher.hash_many_with_known_owned(&ids, &[true; 8], |i| &lsets[i], &mut stats, &mut out);
        assert_eq!(stats.series_hash_cache_requests, ids.len());
        assert_eq!(stats.series_hash_cache_hits, ids.len());
        assert_eq!(out, vec![0; ids.len()]);
    }
}
