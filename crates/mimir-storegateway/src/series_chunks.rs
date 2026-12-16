//! Ported from github.com/grafana/mimir/pkg/storegateway/series_chunks.go

#![allow(non_snake_case, non_camel_case_types, non_upper_case_globals)]

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use mimir_common::pool::{Interface, SafeSlabPool, TrackedPool};
use mimir_common::services::ServiceContext;
use mimir_proto::storepb::AggrChunk;
use mimir_tsdb::labels::Labels;
use ulid::Ulid;

use crate::series_refs::{iterator, seriesChunkRef, seriesChunkRefsSet};
use crate::stats::SafeQueryStats;

pub const seriesChunksSlabSize: usize = 1000;
pub const chunkBytesSlabSize: usize = 160 * 1024;
pub const seriesBytesSlabSize: usize = 16 * 1024;

/// Slabs a global slice pool keeps for reuse. Go's `sync.Pool` is emptied by the GC; an unbounded
/// stack would keep every slab of the busiest moment the process ever saw.
const MAX_POOLED_SLABS: usize = 128;

/// `mimir_common::pool::SyncPool` that drops what it cannot retain.
#[derive(Debug)]
pub struct BoundedSyncPool {
    values: Mutex<Vec<Box<dyn std::any::Any + Send>>>,
    max: usize,
}

impl BoundedSyncPool {
    pub fn new(max: usize) -> Self {
        Self {
            values: Mutex::new(Vec::new()),
            max,
        }
    }

    pub fn retained(&self) -> usize {
        self.values.lock().unwrap_or_else(|p| p.into_inner()).len()
    }
}

impl Interface for BoundedSyncPool {
    fn put(&self, value: Box<dyn std::any::Any + Send>) {
        let mut values = self.values.lock().unwrap_or_else(|p| p.into_inner());
        if values.len() < self.max {
            values.push(value);
        }
    }

    fn get(&self) -> Option<Box<dyn std::any::Any + Send>> {
        self.values.lock().unwrap_or_else(|p| p.into_inner()).pop()
    }
}

fn new_tracked_pool() -> Arc<TrackedPool> {
    Arc::new(TrackedPool::new(Arc::new(BoundedSyncPool::new(
        MAX_POOLED_SLABS,
    ))))
}

static SERIES_CHUNKS_SLICE_POOL: OnceLock<Arc<TrackedPool>> = OnceLock::new();
static CHUNKS_SLICE_POOL: OnceLock<Arc<TrackedPool>> = OnceLock::new();
static CHUNK_BYTES_SLICE_POOL: OnceLock<Arc<TrackedPool>> = OnceLock::new();

pub fn seriesChunksSlicePool() -> &'static Arc<TrackedPool> {
    SERIES_CHUNKS_SLICE_POOL.get_or_init(new_tracked_pool)
}

pub fn chunksSlicePool() -> &'static Arc<TrackedPool> {
    CHUNKS_SLICE_POOL.get_or_init(new_tracked_pool)
}

pub fn chunkBytesSlicePool() -> &'static Arc<TrackedPool> {
    CHUNK_BYTES_SLICE_POOL.get_or_init(new_tracked_pool)
}

pub trait Releaser: Send + Sync {
    fn release(&self);
}

impl Releaser for SafeSlabPool<u8> {
    fn release(&self) {
        SafeSlabPool::release(self);
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct seriesChunks {
    pub lset: Labels,
    pub chks: Vec<AggrChunk>,
}

impl seriesChunks {
    pub fn reset(&mut self) {
        self.lset = Labels::empty();
        self.chks.clear();
    }
}

struct seriesChunksSlab {
    data: Vec<AggrChunk>,
    used: usize,
}

/// Go's pool.SlabPool[storepb.AggrChunk], specialized so callers observe slices
/// with exactly the requested length and capacity.
struct SeriesChunksPoolInner {
    delegate: Arc<TrackedPool>,
    slab_size: usize,
    slabs: Vec<seriesChunksSlab>,
}

#[derive(Clone)]
pub struct SeriesChunksPool {
    inner: Arc<Mutex<SeriesChunksPoolInner>>,
}

impl SeriesChunksPool {
    pub fn new(delegate: Arc<TrackedPool>, slab_size: usize) -> Self {
        Self {
            inner: Arc::new(Mutex::new(SeriesChunksPoolInner {
                delegate,
                slab_size,
                slabs: Vec::new(),
            })),
        }
    }

    fn exact_copy(slice: &[AggrChunk]) -> Vec<AggrChunk> {
        let mut out = Vec::with_capacity(slice.len());
        out.extend_from_slice(slice);
        out.into_boxed_slice().into_vec()
    }

    pub fn get(&self, size: usize) -> Vec<AggrChunk> {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if size == 0 {
            return Vec::new();
        }
        if size > inner.slab_size {
            return vec![AggrChunk::default(); size];
        }

        let mut chosen = None;
        for i in (0..inner.slabs.len()).rev().take(3) {
            if inner.slabs[i].data.capacity() - inner.slabs[i].used >= size {
                chosen = Some(i);
                break;
            }
        }

        let index = match chosen {
            Some(i) => i,
            None => {
                let mut slab = match inner.delegate.get() {
                    Some(value) => match value.downcast::<Vec<AggrChunk>>() {
                        Ok(v) => *v,
                        Err(_) => Vec::new(),
                    },
                    None => Vec::new(),
                };
                if slab.capacity() < inner.slab_size {
                    slab = Vec::with_capacity(inner.slab_size);
                }
                slab.clear();
                slab.resize(inner.slab_size, AggrChunk::default());
                inner.slabs.push(seriesChunksSlab {
                    data: slab,
                    used: 0,
                });
                inner.slabs.len() - 1
            }
        };

        let slab = &mut inner.slabs[index];
        let start = slab.used;
        slab.used += size;
        Self::exact_copy(&slab.data[start..start + size])
    }

    pub fn release(&self) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let mut slabs = std::mem::take(&mut inner.slabs);
        for slab in &mut slabs {
            slab.used = 0;
            inner.delegate.put(Box::new(std::mem::take(&mut slab.data)));
        }
    }
}

#[derive(Default)]
pub struct seriesChunksSet {
    pub series: Vec<seriesChunks>,
    pub seriesReleasable: bool,
    pub seriesChunksPool: Option<SeriesChunksPool>,
    pub chunksReleaser: Option<Arc<dyn Releaser>>,
}

impl Clone for seriesChunksSet {
    fn clone(&self) -> Self {
        Self {
            series: self.series.clone(),
            seriesReleasable: self.seriesReleasable,
            seriesChunksPool: self.seriesChunksPool.clone(),
            chunksReleaser: self.chunksReleaser.clone(),
        }
    }
}

impl std::fmt::Debug for seriesChunksSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("seriesChunksSet")
            .field("series", &self.series)
            .field("seriesReleasable", &self.seriesReleasable)
            .finish()
    }
}

impl PartialEq for seriesChunksSet {
    fn eq(&self, other: &Self) -> bool {
        self.series == other.series && self.seriesReleasable == other.seriesReleasable
    }
}

impl seriesChunksSet {
    pub fn new(series_capacity: usize, series_releasable: bool) -> Self {
        let mut prealloc = Vec::new();
        if series_releasable {
            if let Some(reused) = seriesChunksSlicePool().get() {
                if let Ok(v) = reused.downcast::<Vec<seriesChunks>>() {
                    if v.capacity() >= series_capacity {
                        prealloc = *v;
                    }
                }
            }
        }
        if prealloc.capacity() < series_capacity {
            prealloc = Vec::with_capacity(series_capacity);
        }
        Self {
            series: prealloc,
            seriesReleasable: series_releasable,
            seriesChunksPool: None,
            chunksReleaser: None,
        }
    }

    pub fn len(&self) -> usize {
        self.series.len()
    }

    pub fn is_empty(&self) -> bool {
        self.series.is_empty()
    }

    pub fn release(&mut self) {
        if let Some(releaser) = self.chunksReleaser.take() {
            releaser.release();
        }
        if !self.seriesReleasable {
            return;
        }
        for series in &mut self.series {
            for chunk in &mut series.chks {
                *chunk = AggrChunk::default();
            }
            *series = seriesChunks::default();
        }
        if let Some(pool) = self.seriesChunksPool.take() {
            pool.release();
        }
        let reuse = std::mem::take(&mut self.series);
        seriesChunksSlicePool().put(Box::new(reuse));
    }

    pub fn newSeriesAggrChunkSlice(&mut self, size: usize) -> Vec<AggrChunk> {
        if !self.seriesReleasable {
            return vec![AggrChunk::default(); size];
        }
        if self.seriesChunksPool.is_none() {
            self.seriesChunksPool = Some(SeriesChunksPool::new(
                chunksSlicePool().clone(),
                seriesChunksSlabSize,
            ));
        }
        self.seriesChunksPool
            .as_mut()
            .map(|pool| pool.get(size))
            .unwrap_or_else(|| vec![AggrChunk::default(); size])
    }
}

pub fn new_series_chunks_set(capacity: usize, releasable: bool) -> seriesChunksSet {
    seriesChunksSet::new(capacity, releasable)
}

pub fn newSeriesChunksSet(capacity: usize, releasable: bool) -> seriesChunksSet {
    seriesChunksSet::new(capacity, releasable)
}

pub fn initializeChunks(refs: &[seriesChunkRef], chunks: &mut [AggrChunk]) {
    for (idx, chunk) in chunks.iter_mut().enumerate() {
        chunk.min_time = refs[idx].minTime;
        chunk.max_time = refs[idx].maxTime;
    }
}

pub fn initialize_chunks(refs: &[seriesChunkRef], chunks: &mut [AggrChunk]) {
    initializeChunks(refs, chunks);
}

pub fn chunkStats(series: &[seriesChunks]) -> (usize, usize) {
    let mut num_chunks = 0;
    let mut total_size = 0;
    for s in series {
        num_chunks += s.chks.len();
        total_size += chunksSizeInSegmentFile(&s.chks);
    }
    (num_chunks, total_size)
}

pub fn chunksSizeInSegmentFile(chks: &[AggrChunk]) -> usize {
    let mut total = 0;
    for c in chks {
        let data_len = c.raw.data.len();
        total += uvarint_size(data_len as u64) + 1 + data_len + 4;
    }
    total
}

fn uvarint_size(mut v: u64) -> usize {
    let mut n = 1;
    while v >= 0x80 {
        v >>= 7;
        n += 1;
    }
    n
}

pub trait ChunkReader: Send {
    fn close(&mut self) -> Result<(), String> {
        Ok(())
    }

    fn add_load(
        &mut self,
        id: u64,
        series_entry: usize,
        chunk_entry: usize,
        length: u32,
    ) -> Result<(), String>;

    fn load(
        &mut self,
        result: &mut [seriesChunks],
        chunks_pool: &SafeSlabPool<u8>,
        stats: &SafeQueryStats,
    ) -> Result<(), String>;

    fn reset(&mut self);
}

pub struct bucketChunkReaders {
    readers: HashMap<Ulid, Box<dyn ChunkReader>>,
}

impl bucketChunkReaders {
    pub fn new(readers: HashMap<Ulid, Box<dyn ChunkReader>>) -> Self {
        Self { readers }
    }

    pub fn add_load(
        &mut self,
        block_id: Ulid,
        id: u64,
        series_entry: usize,
        chunk_entry: usize,
        length: u32,
    ) -> Result<(), String> {
        let reader = self
            .readers
            .get_mut(&block_id)
            .ok_or_else(|| format!("trying to add a chunk for an unknown block {block_id}"))?;
        reader.add_load(id, series_entry, chunk_entry, length)
    }

    pub fn reset(&mut self) {
        for reader in self.readers.values_mut() {
            reader.reset();
        }
    }

    pub fn load(
        &mut self,
        entries: &mut [seriesChunks],
        chunks_pool: &SafeSlabPool<u8>,
        stats: &SafeQueryStats,
    ) -> Result<(), String> {
        let mut first_err = None;
        for (block_id, reader) in self.readers.iter_mut() {
            if let Err(err) = reader.load(entries, chunks_pool, stats) {
                if first_err.is_none() {
                    first_err = Some(format!("block {block_id}: {err}"));
                }
            }
        }
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

pub fn newChunkReaders(readers: HashMap<Ulid, Box<dyn ChunkReader>>) -> bucketChunkReaders {
    bucketChunkReaders::new(readers)
}

/// Go: loadingSeriesChunksSetIterator.
pub struct loadingSeriesChunksSetIterator {
    pub ctx: ServiceContext,
    pub userID: String,
    pub chunkReaders: bucketChunkReaders,
    pub from: Box<dyn iterator<seriesChunkRefsSet> + Send>,
    pub fromBatchSize: usize,
    pub stats: Arc<SafeQueryStats>,
    pub current: Mutex<Option<seriesChunksSet>>,
    pub err: Option<String>,
}

impl loadingSeriesChunksSetIterator {
    pub fn new(
        ctx: ServiceContext,
        _logger: (),
        user_id: String,
        chunk_readers: bucketChunkReaders,
        from: Box<dyn iterator<seriesChunkRefsSet> + Send>,
        from_batch_size: usize,
        stats: Arc<SafeQueryStats>,
    ) -> Self {
        let _ = (&ctx, &user_id, from_batch_size);
        Self {
            ctx,
            userID: user_id,
            chunkReaders: chunk_readers,
            from,
            fromBatchSize: from_batch_size,
            stats,
            current: Mutex::new(None),
            err: None,
        }
    }
}

impl loadingSeriesChunksSetIterator {
    pub fn new_unlogged(
        ctx: ServiceContext,
        user_id: String,
        chunk_readers: bucketChunkReaders,
        from: Box<dyn iterator<seriesChunkRefsSet> + Send>,
        from_batch_size: usize,
        stats: Arc<SafeQueryStats>,
    ) -> Self {
        Self::new(
            ctx,
            (),
            user_id,
            chunk_readers,
            from,
            from_batch_size,
            stats,
        )
    }

    #[allow(dead_code)]
    fn _unused(&self) {
        let _ = (&self.ctx, &self.userID, self.fromBatchSize);
    }
}

#[allow(dead_code)]
impl loadingSeriesChunksSetIterator {
    fn _old_new(
        ctx: ServiceContext,
        _logger: (),
        user_id: String,
        chunk_readers: bucketChunkReaders,
        from: Box<dyn iterator<seriesChunkRefsSet> + Send>,
        from_batch_size: usize,
        stats: Arc<SafeQueryStats>,
    ) -> Self {
        Self {
            ctx,
            userID: user_id,
            chunkReaders: chunk_readers,
            from,
            fromBatchSize: from_batch_size,
            stats,
            current: Mutex::new(None),
            err: None,
        }
    }

    pub fn recordReturnedChunks(&self, series: &[seriesChunks]) {
        let (chunks, bytes) = chunkStats(series);
        self.stats.update(|stats| {
            stats.chunks_returned += chunks;
            stats.chunks_returned_size_sum += bytes;
        });
    }

    pub fn recordProcessedChunks(&self, series: &[seriesChunks]) {
        let (chunks, bytes) = chunkStats(series);
        self.stats.update(|stats| {
            stats.chunks_processed += chunks;
            stats.chunks_processed_size_sum += bytes;
        });
    }
}

impl iterator<seriesChunksSet> for loadingSeriesChunksSetIterator {
    fn Next(&mut self) -> bool {
        if self.err.is_some() {
            return false;
        }
        if !self.from.Next() {
            self.err = self.from.Err();
            return false;
        }

        let mut next_unloaded = self.from.At();
        let mut next_set = seriesChunksSet::new(self.fromBatchSize.max(next_unloaded.len()), true);
        let chunks_pool = Arc::new(SafeSlabPool::<u8>::new(
            chunkBytesSlicePool().clone(),
            chunkBytesSlabSize,
        ));
        next_set.series = vec![seriesChunks::default(); next_unloaded.len()];
        self.chunkReaders.reset();
        for (s_idx, s) in next_unloaded.series.iter().enumerate() {
            next_set.series[s_idx].lset = s.lset.clone();
            let mut chks = next_set.newSeriesAggrChunkSlice(s.refs.len());
            initializeChunks(&s.refs, &mut chks);
            next_set.series[s_idx].chks = chks;
            for (c_idx, chunk) in s.refs.iter().enumerate() {
                if let Err(err) = self.chunkReaders.add_load(
                    chunk.blockID,
                    chunk.ref_id(),
                    s_idx,
                    c_idx,
                    chunk.length,
                ) {
                    self.err = Some(format!("preloading chunks: {err}"));
                    next_set.release();
                    return false;
                }
            }
        }

        if let Err(err) = self.chunkReaders.load(
            &mut next_set.series,
            chunks_pool.as_ref(),
            self.stats.as_ref(),
        ) {
            self.err = Some(format!("loading chunks: {err}"));
            next_set.release();
            return false;
        }
        self.recordProcessedChunks(&next_set.series);
        self.recordReturnedChunks(&next_set.series);
        next_set.chunksReleaser = Some(chunks_pool);
        next_unloaded.release();
        *self.current.lock().unwrap_or_else(|p| p.into_inner()) = Some(next_set);
        true
    }

    fn At(&self) -> seriesChunksSet {
        self.current
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .unwrap_or_default()
    }

    fn Err(&self) -> Option<String> {
        self.err.clone()
    }
}

pub fn newLoadingSeriesChunksSetIterator(
    ctx: ServiceContext,
    logger: (),
    user_id: String,
    chunk_readers: bucketChunkReaders,
    from: Box<dyn iterator<seriesChunkRefsSet> + Send>,
    from_batch_size: usize,
    stats: Arc<SafeQueryStats>,
) -> loadingSeriesChunksSetIterator {
    loadingSeriesChunksSetIterator::new(
        ctx,
        logger,
        user_id,
        chunk_readers,
        from,
        from_batch_size,
        stats,
    )
}

pub fn newChunksPreloadingIterator(
    ctx: ServiceContext,
    logger: (),
    user_id: String,
    chunk_readers: bucketChunkReaders,
    refs_iterator: Box<dyn iterator<seriesChunkRefsSet> + Send>,
    refs_iterator_batch_size: usize,
    stats: Arc<SafeQueryStats>,
) -> Box<dyn iterator<seriesChunksSet>> {
    let loading = newLoadingSeriesChunksSetIterator(
        ctx.clone(),
        logger,
        user_id,
        chunk_readers,
        refs_iterator,
        refs_iterator_batch_size,
        stats.clone(),
    );
    newPreloadingAndStatsTrackingSetIterator(ctx, 1, Box::new(loading), stats)
}

#[derive(Clone)]
enum Preloaded<T> {
    Set(T),
    Err(String),
}

/// Go: preloadingSetIterator. A dedicated thread pulls from the source iterator
/// and keeps up to preloaded_sets_count - 1 sets buffered.
pub struct preloadingSetIterator<Set: Clone + Default + Send + 'static> {
    ctx: ServiceContext,
    receiver: std::sync::mpsc::Receiver<Preloaded<Set>>,
    current: Option<Set>,
    err: Option<String>,
    handle: Option<thread::JoinHandle<()>>,
}

impl<Set: Clone + Default + Send + 'static> preloadingSetIterator<Set> {
    pub fn new(
        ctx: ServiceContext,
        preloaded_sets_count: usize,
        from: Box<dyn iterator<Set> + Send>,
    ) -> Self {
        let (sender, receiver) =
            std::sync::mpsc::sync_channel(preloaded_sets_count.saturating_sub(1));
        let child_ctx = ctx.child();
        let worker_ctx = child_ctx.clone();
        let handle = thread::spawn(move || {
            Self::preload(worker_ctx, sender, from);
        });
        Self {
            ctx: child_ctx,
            receiver,
            current: None,
            err: None,
            handle: Some(handle),
        }
    }

    fn preload(
        ctx: ServiceContext,
        sender: std::sync::mpsc::SyncSender<Preloaded<Set>>,
        mut from: Box<dyn iterator<Set> + Send>,
    ) {
        while from.Next() {
            if !Self::send(&ctx, &sender, Preloaded::Set(from.At())) {
                return;
            }
        }
        if let Some(err) = from.Err() {
            let _ = Self::send(&ctx, &sender, Preloaded::Err(err));
        }
    }

    fn send(
        ctx: &ServiceContext,
        sender: &std::sync::mpsc::SyncSender<Preloaded<Set>>,
        mut value: Preloaded<Set>,
    ) -> bool {
        loop {
            if ctx.is_canceled() {
                return false;
            }
            match sender.try_send(value) {
                Ok(()) => return true,
                Err(std::sync::mpsc::TrySendError::Full(returned)) => {
                    value = returned;
                    thread::sleep(Duration::from_millis(1));
                }
                Err(std::sync::mpsc::TrySendError::Disconnected(_)) => return false,
            }
        }
    }
}

impl<Set: Clone + Default + Send + 'static> Drop for preloadingSetIterator<Set> {
    fn drop(&mut self) {
        self.ctx.cancel();
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl<Set: Clone + Default + Send + 'static> iterator<Set> for preloadingSetIterator<Set> {
    fn Next(&mut self) -> bool {
        loop {
            if self.err.is_some() {
                return false;
            }
            match self.receiver.recv_timeout(Duration::from_millis(10)) {
                Ok(Preloaded::Set(set)) => {
                    self.current = Some(set);
                    self.err = None;
                    return true;
                }
                Ok(Preloaded::Err(err)) => {
                    self.err = Some(err);
                    return false;
                }
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if self.ctx.is_canceled() {
                        return false;
                    }
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return false,
            }
        }
    }

    fn At(&self) -> Set {
        self.current.clone().unwrap_or_default()
    }

    fn Err(&self) -> Option<String> {
        self.err.clone()
    }
}

pub struct nextDurationMeasuringIterator<Set> {
    from: Box<dyn iterator<Set> + Send>,
    observer: Box<dyn FnMut(Duration, bool) + Send>,
}

impl<Set: Send + 'static> nextDurationMeasuringIterator<Set> {
    pub fn new(
        from: Box<dyn iterator<Set> + Send>,
        observer: impl FnMut(Duration, bool) + Send + 'static,
    ) -> Self {
        Self {
            from,
            observer: Box::new(observer),
        }
    }
}

impl<Set: Send + 'static> iterator<Set> for nextDurationMeasuringIterator<Set> {
    fn Next(&mut self) -> bool {
        let start = Instant::now();
        let has_next = self.from.Next();
        (self.observer)(start.elapsed(), has_next);
        has_next
    }

    fn At(&self) -> Set {
        self.from.At()
    }

    fn Err(&self) -> Option<String> {
        self.from.Err()
    }
}

pub fn newNextDurationMeasuringIterator<Set: Send + 'static>(
    from: Box<dyn iterator<Set> + Send>,
    observer: impl FnMut(Duration, bool) + Send + 'static,
) -> Box<dyn iterator<Set> + Send> {
    Box::new(nextDurationMeasuringIterator::new(from, observer))
}

pub fn newPreloadingAndStatsTrackingSetIterator<Set: Clone + Default + Send + 'static>(
    ctx: ServiceContext,
    preloaded_sets_count: usize,
    from: Box<dyn iterator<Set> + Send>,
    stats: Arc<SafeQueryStats>,
) -> Box<dyn iterator<Set>> {
    let batch_stats = stats.clone();
    let batches = Arc::new(Mutex::new(0usize));
    let mut measured = newNextDurationMeasuringIterator(from, move |duration, has_next| {
        let mut num_batches = batches.lock().unwrap_or_else(|p| p.into_inner());
        if has_next {
            *num_batches += 1;
        }
        let count = *num_batches;
        batch_stats.update(|stats| {
            stats.streaming_series_batch_load_duration += duration;
            stats.streaming_series_batch_count = count;
        });
    });
    measured = Box::new(preloadingSetIterator::new(
        ctx,
        preloaded_sets_count,
        measured,
    ));
    let wait_stats = stats;
    Box::new(newNextDurationMeasuringIterator(
        measured,
        move |duration, _| {
            wait_stats.update(|stats| {
                stats.streaming_series_wait_batch_loaded_duration += duration;
            });
        },
    ))
}

#[cfg(test)]
mod perf_w3_pool_tests {
    use super::*;

    #[test]
    fn bounded_pool_retains_at_most_max_values_and_reuses_them() {
        let pool = BoundedSyncPool::new(3);
        for i in 0..10u8 {
            pool.put(Box::new(vec![i; 4]));
        }
        assert_eq!(3, pool.retained());
        let first = pool.get().unwrap().downcast::<Vec<u8>>().unwrap();
        assert_eq!(*first, vec![2u8; 4]);
        assert_eq!(2, pool.retained());
        while pool.get().is_some() {}
        assert_eq!(0, pool.retained());
    }

    #[test]
    fn global_slice_pools_are_bounded() {
        let pool = chunkBytesSlicePool();
        for _ in 0..(MAX_POOLED_SLABS * 4) {
            pool.put(Box::new(Vec::<u8>::with_capacity(8)));
        }
        let mut drained = 0;
        while pool.get().is_some() {
            drained += 1;
        }
        assert!(drained <= MAX_POOLED_SLABS, "drained {drained}");
    }
}
