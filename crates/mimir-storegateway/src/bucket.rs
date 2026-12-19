//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket.go

use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_proto::storepb::{AggrChunk, Chunk};
use mimir_storage::indexheader::index::PostingListOffset;
use mimir_storage::indexheader::{Reader as IndexHeaderReaderTrait, ReaderPool};
use mimir_storage::sharding::remove_shard_from_matchers;
use mimir_storage::shipper::BlockMeta;
use mimir_storage::tsdb_blocks::block::index::{ChunkData, ChunkEncoding};
pub use mimir_storage::tsdb_blocks::bucketcache::caching_bucket::BucketRangeData;
use mimir_storage::tsdb_blocks::indexcache::{
    InMemoryIndexCache, IndexCache, LabelMatchersKey, SeriesRef,
};
use mimir_storage::BucketClient;
use mimir_tsdb::labels::{Label, Labels};
use mimir_tsdb::matcher::LabelMatcher;
use prometheus::Registry;
use ulid::Ulid;

use crate::bucket_index_metadata::{
    BucketIndexBlockMetadataFetcher, BucketIndexLoader, BucketIndexMetadata,
};
use crate::bucket_index_postings::{PostingGroup, PostingsSelectionStrategy, RawPostingGroup};
use crate::bucket_search::{
    apply_per_block_search_hints, storepb_to_ordering, storepb_to_params, VecSearchResultSet,
};
use crate::bucket_store_metrics::BucketStoreMetrics;
use crate::limiter::{ChunksLimiter, ChunksLimiterFactory, SeriesLimiter, SeriesLimiterFactory};
use crate::partitioner::BlockPartitioners;
use crate::stats::QueryStats;
use mimir_storage::series::Annotations;

pub const BLOCK_ID_LABEL: &str = "__block_id";

/// Go `targetQueryStreamBatchMessageSize`.
pub const TARGET_QUERY_STREAM_BATCH_MESSAGE_SIZE: usize = 1024 * 1024;
/// Go `fallbackStreamingBatchSize`.
pub const FALLBACK_STREAMING_BATCH_SIZE: usize = 256;

/// 32-byte chunk reference spooled between the series and the chunks phase.
///
/// One batch writes all of its refs into a single flat `Vec<CompactChunkRef>` arena; each
/// series only keeps a `(start, len)` range into it.
#[derive(Clone, Copy, Debug)]
pub(crate) struct CompactChunkRef {
    pub(crate) block_idx: u32,
    pub(crate) segment_file: u32,
    pub(crate) seg_file_offset: u32,
    pub(crate) length: u32,
    pub(crate) min_time: i64,
    pub(crate) max_time: i64,
}

impl CompactChunkRef {
    pub(crate) fn clamp_last_length(
        prev_refs: &mut [Self],
        next_metas: &[mimir_tsdb::chunks_block::ChunkMeta],
    ) {
        let Some(last) = prev_refs.last_mut() else {
            return;
        };
        crate::series_refs::clamp_chunk_length_against_next(
            last.segment_file,
            last.seg_file_offset,
            &mut last.length,
            next_metas,
        );
    }

    pub(crate) fn append_from_metas(
        metas: &[mimir_tsdb::chunks_block::ChunkMeta],
        block_idx: u32,
        min_t: i64,
        max_t: i64,
        stats: &mut QueryStats,
        out: &mut Vec<Self>,
    ) -> Result<(u32, u32), String> {
        let start = checked_arena_offset(out.len())?;
        for (idx, meta) in metas.iter().enumerate() {
            if !meta.overlaps_closed_interval(min_t, max_t) {
                continue;
            }
            let chunk_len = crate::series_refs::infer_chunk_length(metas, idx, stats);
            out.push(Self {
                block_idx,
                segment_file: crate::series_refs::chunk_segment_file(meta.ref_id),
                seg_file_offset: crate::series_refs::chunk_offset(meta.ref_id),
                length: chunk_len,
                min_time: meta.min_time,
                max_time: meta.max_time,
            });
        }
        let len = checked_arena_offset(out.len())?
            .checked_sub(start)
            .ok_or_else(|| "chunk ref arena length underflow".to_string())?;
        Ok((start, len))
    }

    fn ref_id(&self) -> u64 {
        crate::series_refs::chunk_ref(self.segment_file, self.seg_file_offset)
    }

    /// Go `seriesChunkRef.Compare`: ascending minTime, then ascending maxTime.
    fn time_order(&self, other: &Self) -> std::cmp::Ordering {
        self.min_time
            .cmp(&other.min_time)
            .then(self.max_time.cmp(&other.max_time))
    }
}

const MAX_MERGE_PARTS: usize = 32;

/// Appends the stable sort by `time_order` of `parts` concatenated (Go `nextUniqueEntry` order
/// when `parts` is laid out later-block-first) to `out`. Returns false, leaving `out` untouched,
/// when there are more than MAX_MERGE_PARTS parts or a part is not sorted.
fn merge_time_ordered_parts(parts: &[&[CompactChunkRef]], out: &mut Vec<CompactChunkRef>) -> bool {
    if parts.len() > MAX_MERGE_PARTS {
        return false;
    }
    if !parts.iter().all(|p| {
        p.windows(2)
            .all(|w| w[0].time_order(&w[1]) != std::cmp::Ordering::Greater)
    }) {
        return false;
    }
    let total: usize = parts.iter().map(|p| p.len()).sum();
    out.reserve(total);

    let mut nonempty = [0usize; MAX_MERGE_PARTS];
    let mut nonempty_len = 0usize;
    for (i, part) in parts.iter().enumerate() {
        if !part.is_empty() {
            nonempty[nonempty_len] = i;
            nonempty_len += 1;
        }
    }
    let pairs = &nonempty[..nonempty_len];
    let pair_at = |w: &[usize]| {
        parts[w[0]]
            .last()
            .unwrap()
            .time_order(parts[w[1]].first().unwrap())
    };
    if pairs
        .windows(2)
        .all(|w| pair_at(w) != std::cmp::Ordering::Greater)
    {
        for p in parts {
            out.extend_from_slice(p);
        }
        return true;
    }
    if pairs.windows(2).all(|w| {
        parts[w[1]]
            .last()
            .unwrap()
            .time_order(parts[w[0]].first().unwrap())
            == std::cmp::Ordering::Less
    }) {
        for p in parts.iter().rev() {
            out.extend_from_slice(p);
        }
        return true;
    }

    if nonempty_len == 2 {
        let a = parts[nonempty[0]];
        let b = parts[nonempty[1]];
        let (mut i, mut j) = (0usize, 0usize);
        while i < a.len() && j < b.len() {
            if b[j].time_order(&a[i]) == std::cmp::Ordering::Less {
                out.push(b[j]);
                j += 1;
            } else {
                out.push(a[i]);
                i += 1;
            }
        }
        out.extend_from_slice(&a[i..]);
        out.extend_from_slice(&b[j..]);
        return true;
    }

    let mut active: [&[CompactChunkRef]; MAX_MERGE_PARTS] = [&[]; MAX_MERGE_PARTS];
    for (slot, &idx) in active.iter_mut().zip(pairs.iter()) {
        *slot = parts[idx];
    }
    let mut active_len = nonempty_len;
    while active_len > 1 {
        let mut best = 0usize;
        for i in 1..active_len {
            if active[i][0].time_order(&active[best][0]) == std::cmp::Ordering::Less {
                best = i;
            }
        }
        out.push(active[best][0]);
        active[best] = &active[best][1..];
        if active[best].is_empty() {
            for i in best..active_len - 1 {
                active[i] = active[i + 1];
            }
            active_len -= 1;
        }
    }
    if active_len == 1 {
        out.extend_from_slice(active[0]);
    }
    true
}

/// A chunk-ref arena position. Ranges stay `u32` for a compact 8-byte representation;
/// every conversion from a `usize` length is checked so truncation is impossible.
pub(crate) fn checked_arena_offset(len: usize) -> Result<u32, String> {
    u32::try_from(len).map_err(|_| "chunk ref arena exceeds u32::MAX entries".to_string())
}

/// Resolves a `(start, len)` arena range, rejecting wrapped or out-of-bounds arithmetic
/// instead of slicing with truncated `u32` offsets.
pub(crate) fn slice_arena<T>(arena: &[T], start: u32, len: u32) -> Result<&[T], String> {
    let end = start
        .checked_add(len)
        .ok_or_else(|| "chunk ref arena range overflow".to_string())?;
    arena
        .get(start as usize..end as usize)
        .ok_or_else(|| "chunk ref arena range out of bounds".to_string())
}

/// Fast byte-level Prometheus label set comparison matching Go `labels.Compare` / `Labels::cmp`.
#[inline]
fn cmp_labels_fast(a: &Labels, b: &Labels) -> std::cmp::Ordering {
    let ab = a.as_bytes();
    let bb = b.as_bytes();
    if ab == bb {
        return std::cmp::Ordering::Equal;
    }
    let mut p = 0usize;
    let min_len = ab.len().min(bb.len());
    while p < min_len {
        let ba = ab[p];
        let bb0 = bb[p];
        if ba == 255 || bb0 == 255 {
            return a.cmp(b);
        }
        let nstart = p + 1;
        let an_end = nstart + ba as usize;
        let bn_end = nstart + bb0 as usize;
        if ba == bb0 {
            let vba = ab[an_end];
            let vbb = bb[an_end];
            if vba == vbb && vba != 255 {
                let end = an_end + 1 + vba as usize;
                if ab[nstart..end] == bb[nstart..end] {
                    p = end;
                    continue;
                }
            }
        }
        let an = &ab[nstart..an_end];
        let bn = &bb[nstart..bn_end];
        if an != bn {
            return an.cmp(bn);
        }
        let vba = ab[an_end];
        let vbb = bb[bn_end];
        if vba == 255 || vbb == 255 {
            return a.cmp(b);
        }
        let vstart = an_end + 1;
        let av_end = vstart + vba as usize;
        let bv_end = vstart + vbb as usize;
        let av = &ab[vstart..av_end];
        let bv = &bb[vstart..bv_end];
        if av != bv {
            return av.cmp(bv);
        }
        p = av_end;
    }
    ab.len().cmp(&bb.len())
}

struct HeapEntry {
    lset: Labels,
    block_idx: usize,
    refs: (u32, u32),
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == std::cmp::Ordering::Equal
    }
}

impl Eq for HeapEntry {}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        cmp_labels_fast(&self.lset, &other.lset).then(self.block_idx.cmp(&other.block_idx))
    }
}

struct LocalStatsGuard<'a> {
    stats: QueryStats,
    sink: &'a crate::stats::SafeQueryStats,
}

impl Drop for LocalStatsGuard<'_> {
    fn drop(&mut self) {
        self.sink.merge(&self.stats);
    }
}

struct LoadCtx<'a> {
    min_time: i64,
    max_time: i64,
    matchers: &'a [LabelMatcher],
    shard: Option<&'a mimir_storage::sharding::ShardSelector>,
    batch_limit: usize,
    request_stats: &'a Arc<crate::stats::SafeQueryStats>,
}

struct LoadedBatch {
    next_offset: usize,
    series: Vec<(Labels, (u32, u32))>,
    refs: Vec<CompactChunkRef>,
    filter_duration: Duration,
    load_duration: Duration,
}

/// Loads the next non-empty batch of series of one block, starting at `start_offset` in
/// `postings`; the batch is empty only once the postings are exhausted.
#[allow(clippy::too_many_arguments)]
fn load_series_batch(
    block: &BucketBlock,
    index: &crate::bucket_index_reader::BucketIndexReader,
    hasher: Option<&crate::series_refs::cachedSeriesHasher>,
    postings: &[u64],
    pending: &[LabelMatcher],
    start_offset: usize,
    block_idx: u32,
    ctx: &LoadCtx<'_>,
    from_cache: bool,
    stop: &CancelFn,
) -> Result<LoadedBatch, String> {
    let mut local = LocalStatsGuard {
        stats: QueryStats::default(),
        sink: ctx.request_stats,
    };
    let mut offset = start_offset;
    let mut filter_duration = Duration::ZERO;
    let mut load_duration = Duration::ZERO;
    let mut batch_postings: Vec<u64> = Vec::new();
    let mut known_owned: Vec<bool> = Vec::new();
    let mut refs_arena: Vec<CompactChunkRef> = Vec::new();
    while offset < postings.len() {
        check_canceled(stop)?;
        let end = (offset + ctx.batch_limit).min(postings.len());
        batch_postings.clear();
        batch_postings.extend_from_slice(&postings[offset..end]);
        known_owned.clear();
        refs_arena.clear();
        offset = end;
        if let (Some(shard), Some(hasher)) = (ctx.shard, hasher) {
            let filter_start = std::time::Instant::now();
            crate::series_refs::filter_postings_by_cached_shard_hash_in_place_with_known_owned(
                &mut batch_postings,
                shard,
                hasher,
                &mut local.stats,
                &mut known_owned,
            );
            filter_duration += filter_start.elapsed();
            if batch_postings.is_empty() {
                continue;
            }
        }
        let load_start = std::time::Instant::now();
        let entries = index
            .preload_series_entries_arena_with_cancel(&batch_postings, stop)
            .map_err(|err| format!("fetch series for block {}: {err}", block.meta.ulid))?;
        let series = index
            .decode_series_batch_streaming(
                &batch_postings,
                &entries,
                block_idx,
                ctx.min_time,
                ctx.max_time,
                ctx.shard,
                hasher,
                (ctx.shard.is_some()
                    && hasher.is_some()
                    && known_owned.len() == batch_postings.len())
                .then_some(known_owned.as_slice()),
                true,
                ctx.matchers,
                pending,
                from_cache,
                &mut local.stats,
                &mut refs_arena,
            )
            .map_err(|err| format!("fetch series for block {}: {err}", block.meta.ulid))?;
        load_duration += load_start.elapsed();
        if series.is_empty() {
            continue;
        }
        debug_assert!(
            series
                .windows(2)
                .all(|w| cmp_labels_fast(&w[0].0, &w[1].0) != std::cmp::Ordering::Greater),
            "series batch of block {} is not label-sorted",
            block.meta.ulid
        );
        return Ok(LoadedBatch {
            next_offset: offset,
            series,
            refs: refs_arena,
            filter_duration,
            load_duration,
        });
    }
    Ok(LoadedBatch {
        next_offset: offset,
        series: Vec::new(),
        refs: Vec::new(),
        filter_duration,
        load_duration,
    })
}

/// Per-block cursor over the matching series, loaded one postings batch at a time.
struct BlockSeriesCursor<'a> {
    block_idx: usize,
    block: &'a Arc<BucketBlock>,
    index: crate::bucket_index_reader::BucketIndexReader,
    hasher: Option<crate::series_refs::cachedSeriesHasher>,
    postings: Vec<u64>,
    postings_len: usize,
    pending: Vec<LabelMatcher>,
    from_cache: bool,
    next_offset: usize,
    batch: Vec<(Labels, (u32, u32))>,
    batch_pos: usize,
    refs: Vec<CompactChunkRef>,
}

impl BlockSeriesCursor<'_> {
    fn apply(&mut self, loaded: LoadedBatch) {
        self.next_offset = loaded.next_offset;
        self.batch = loaded.series;
        self.batch_pos = 0;
        self.refs = loaded.refs;
        if self.next_offset >= self.postings.len() && !self.postings.is_empty() {
            self.postings = Vec::new();
            self.pending = Vec::new();
        }
    }

    fn exhausted(&self) -> bool {
        self.batch_pos >= self.batch.len() && self.next_offset >= self.postings_len
    }

    fn push_front(
        &mut self,
        heap: &mut std::collections::BinaryHeap<std::cmp::Reverse<HeapEntry>>,
    ) {
        if self.batch_pos >= self.batch.len() {
            return;
        }
        let (lset, refs) =
            std::mem::replace(&mut self.batch[self.batch_pos], (Labels::empty(), (0, 0)));
        self.batch_pos += 1;
        heap.push(std::cmp::Reverse(HeapEntry {
            lset,
            block_idx: self.block_idx,
            refs,
        }));
    }

    fn has_buffered_series(&self) -> bool {
        self.batch_pos < self.batch.len()
    }

    fn refs(&self, range: (u32, u32)) -> Result<&[CompactChunkRef], String> {
        slice_arena(&self.refs, range.0, range.1)
    }
}

/// A (start, len) range into either the owning cursor's batch arena or the query-level
/// stable scratch. Stable ranges are what make it safe to refill a cursor while popped
/// entries of its previous batch are still waiting to be merged.
#[derive(Clone, Copy, Debug)]
struct HeldRefs {
    start: u32,
    len: u32,
    stable: bool,
}

impl HeldRefs {
    fn cursor(range: (u32, u32)) -> Self {
        Self {
            start: range.0,
            len: range.1,
            stable: false,
        }
    }

    fn range(self) -> (u32, u32) {
        (self.start, self.len)
    }
}

/// Refills the (batch-exhausted) cursors `idxs` in parallel and pushes their new front onto `heap`.
/// Resolves a held chunk-ref range to bytes. Ranges flagged "stable" point into the
/// query-level snapshot scratch, so they survive refill_cursors replacing a batch.
fn held_refs<'a>(
    cursors: &'a [BlockSeriesCursor<'_>],
    stable: &'a [CompactChunkRef],
    block_idx: usize,
    held: HeldRefs,
) -> Result<&'a [CompactChunkRef], String> {
    if held.stable {
        slice_arena(stable, held.start, held.len)
    } else {
        cursors[block_idx].refs(held.range())
    }
}

/// Copies a cursor-owned range into stable scratch before a refill can drop its batch arena.
fn snapshot_held(
    cursors: &[BlockSeriesCursor<'_>],
    block_idx: usize,
    held: HeldRefs,
    stable: &mut Vec<CompactChunkRef>,
) -> Result<HeldRefs, String> {
    if held.stable || held.len == 0 {
        return Ok(held);
    }
    let start = checked_arena_offset(stable.len())?;
    stable.extend_from_slice(cursors[block_idx].refs(held.range())?);
    Ok(HeldRefs {
        start,
        len: held.len,
        stable: true,
    })
}

fn refill_cursors(
    cursors: &mut [BlockSeriesCursor<'_>],
    idxs: &[usize],
    ctx: &LoadCtx<'_>,
    is_canceled: &CancelFn,
    stats: &mut QueryStats,
    heap: &mut std::collections::BinaryHeap<std::cmp::Reverse<HeapEntry>>,
) -> Result<(), String> {
    let loaded = {
        let targets: Vec<&BlockSeriesCursor<'_>> = idxs.iter().map(|&i| &cursors[i]).collect();
        crate::runtime::run_bounded_parallel(&targets, is_canceled, |cursor, stop| {
            check_canceled(stop)?;
            load_series_batch(
                cursor.block,
                &cursor.index,
                cursor.hasher.as_ref(),
                &cursor.postings,
                &cursor.pending,
                cursor.next_offset,
                cursor.block_idx as u32,
                ctx,
                cursor.from_cache,
                stop,
            )
        })?
    };
    let mut max_filter = Duration::ZERO;
    let mut max_load = Duration::ZERO;
    for (&idx, batch) in idxs.iter().zip(loaded) {
        max_filter = max_filter.max(batch.filter_duration);
        max_load = max_load.max(batch.load_duration);
        cursors[idx].apply(batch);
        cursors[idx].push_front(heap);
    }
    stats.streaming_series_expand_postings_duration += max_filter;
    stats.streaming_series_batch_load_duration += max_load;
    Ok(())
}

/// One batch of chunk payloads: per-block arenas plus the spool position of every loaded chunk.
struct ChunkBatch {
    arenas: Vec<Option<crate::bucket_chunk_reader::ChunkArena>>,
    /// `at[i - start_ref] = (block_idx, view_idx)`.
    at: Vec<(u32, u32)>,
    start_ref: usize,
}

impl ChunkBatch {
    fn part<'a>(
        &'a self,
        r: &CompactChunkRef,
        i: usize,
    ) -> Result<mimir_proto::storepb_enc::ChunkPart<'a>, String> {
        let &(block_idx, view_idx) = self
            .at
            .get(i)
            .ok_or_else(|| "chunk view index out of range".to_string())?;
        let arena = self
            .arenas
            .get(block_idx as usize)
            .and_then(Option::as_ref)
            .ok_or_else(|| "chunk arena missing".to_string())?;
        let view = arena
            .views
            .get(view_idx as usize)
            .ok_or_else(|| "chunk view index out of range".to_string())?;
        Ok(mimir_proto::storepb_enc::ChunkPart {
            min_time: r.min_time,
            max_time: r.max_time,
            r#type: view.r#type,
            data: arena.payload(view),
        })
    }
}

/// Loads the chunks of the series `range` of the spool with one `BucketChunkReader` per block,
/// so the chunk partitioner coalesces range reads across all series of the batch. Payloads go
/// straight from the range buffer into one arena per block; the chunks of every series stay in
/// the merged (minTime, maxTime) order of the spool.
fn load_chunks_batched_arena(
    blocks: &[Arc<BucketBlock>],
    spool_refs: &[CompactChunkRef],
    spool_ends: &[u32],
    range: std::ops::Range<usize>,
    request_stats: &Arc<crate::stats::SafeQueryStats>,
    is_canceled: &CancelFn,
) -> Result<ChunkBatch, String> {
    use crate::bucket_chunk_reader::{ChunkArena, ChunkView};

    struct BlockLoad {
        arena: ChunkArena,
        reader: crate::bucket_chunk_reader::BucketChunkReader,
        len_hint: u64,
    }

    let start_ref = if range.start == 0 {
        0
    } else {
        spool_ends[range.start - 1] as usize
    };
    let end_ref = spool_ends[range.end - 1] as usize;
    let mut loads: Vec<Option<BlockLoad>> = Vec::with_capacity(blocks.len());
    loads.resize_with(blocks.len(), || None);
    let mut at = Vec::with_capacity(end_ref - start_ref);
    for series_idx in range.clone() {
        let start = if series_idx == 0 {
            0
        } else {
            spool_ends[series_idx - 1] as usize
        };
        let end = spool_ends[series_idx] as usize;
        for r in &spool_refs[start..end] {
            let block_idx = r.block_idx as usize;
            let load = loads[block_idx].get_or_insert_with(|| BlockLoad {
                arena: ChunkArena::default(),
                reader: blocks[block_idx].chunk_reader(),
                len_hint: 0,
            });
            let view_idx = load.arena.views.len();
            load.arena.views.push(ChunkView::default());
            load.reader.add_load(r.ref_id(), 0, view_idx, r.length)?;
            load.len_hint += r.length as u64;
            at.push((block_idx as u32, view_idx as u32));
        }
    }

    let cells: Vec<parking_lot::Mutex<Option<(usize, BlockLoad)>>> = loads
        .into_iter()
        .enumerate()
        .filter_map(|(block_idx, load)| {
            load.map(|load| parking_lot::Mutex::new(Some((block_idx, load))))
        })
        .collect();
    let loaded = crate::runtime::run_bounded_parallel(&cells, is_canceled, |cell, stop| {
        let Some((block_idx, mut load)) = cell.lock().take() else {
            return Err("block chunk load taken twice".to_string());
        };
        check_canceled(stop)?;
        load.arena
            .data
            .reserve(load.len_hint.min(256 * 1024) as usize);
        load.reader
            .load_arena_with_cancel(&mut load.arena, request_stats, stop)?;
        Ok((block_idx, load.arena))
    })?;
    let mut arenas: Vec<Option<ChunkArena>> = Vec::with_capacity(blocks.len());
    arenas.resize_with(blocks.len(), || None);
    for (block_idx, arena) in loaded {
        arenas[block_idx] = Some(arena);
    }
    Ok(ChunkBatch {
        arenas,
        at,
        start_ref,
    })
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BucketStoreStats {
    pub blocks_loaded_total: usize,
    pub blocks_loaded_size_bytes: i64,
}

/// Go: indexcache.IndexCache-compatible no-op cache.
#[derive(Clone, Debug, Default)]
pub struct NoopCache;

#[allow(non_snake_case)]
impl IndexCache for NoopCache {
    fn StorePostings(
        &self,
        _: &str,
        _: Ulid,
        _: mimir_storage::tsdb_blocks::indexcache::Label,
        _: Vec<u8>,
        _: Duration,
    ) {
    }
    fn FetchMultiPostings(
        &self,
        _: &(),
        _: &str,
        _: Ulid,
        keys: &[mimir_storage::tsdb_blocks::indexcache::Label],
    ) -> Box<dyn mimir_storage::tsdb_blocks::indexcache::BytesResult + Send> {
        Box::new(mimir_storage::tsdb_blocks::indexcache::MapIterator::new(
            Default::default(),
            keys.to_vec(),
        ))
    }
    fn StoreSeriesForRef(&self, _: &str, _: Ulid, _: SeriesRef, _: Vec<u8>, _: Duration) {}
    fn FetchMultiSeriesForRefs(
        &self,
        _: &(),
        _: &str,
        _: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        (HashMap::new(), ids.to_vec())
    }
    fn StoreExpandedPostings(&self, _: &str, _: Ulid, _: LabelMatchersKey, _: String, _: Vec<u8>) {}
    fn FetchExpandedPostings(
        &self,
        _: &(),
        _: &str,
        _: Ulid,
        _: LabelMatchersKey,
        _: String,
    ) -> (Option<Vec<u8>>, bool) {
        (None, false)
    }
    fn StoreSeriesForPostings(
        &self,
        _: &str,
        _: Ulid,
        _: Option<mimir_storage::tsdb_blocks::indexcache::ShardSelector>,
        _: String,
        _: Vec<u8>,
    ) {
    }
    fn FetchSeriesForPostings(
        &self,
        _: &(),
        _: &str,
        _: Ulid,
        _: Option<mimir_storage::tsdb_blocks::indexcache::ShardSelector>,
        _: String,
    ) -> (Option<Vec<u8>>, bool) {
        (None, false)
    }
    fn StoreLabelNames(&self, _: &str, _: Ulid, _: LabelMatchersKey, _: Vec<u8>) {}
    fn FetchLabelNames(
        &self,
        _: &(),
        _: &str,
        _: Ulid,
        _: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        (None, false)
    }
    fn StoreLabelValues(&self, _: &str, _: Ulid, _: String, _: LabelMatchersKey, _: Vec<u8>) {}
    fn FetchLabelValues(
        &self,
        _: &(),
        _: &str,
        _: Ulid,
        _: String,
        _: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        (None, false)
    }
}

pub fn new_noop_index_cache() -> Arc<dyn IndexCache> {
    Arc::new(NoopCache)
}

pub fn new_in_memory_index_cache() -> Arc<dyn IndexCache> {
    InMemoryIndexCache::new_with_config(
        mimir_storage::tsdb_blocks::indexcache::InMemoryIndexCacheConfig {
            max_cache_size_bytes: 1024 * 1024 * 1024,
            max_item_size_bytes: 128 * 1024 * 1024,
        },
        None,
    )
    .map(|c| c as Arc<dyn IndexCache>)
    .unwrap_or_else(|_| Arc::new(NoopCache))
}

pub fn new_reader_pool(
    config: &mimir_storage::indexheader::Config,
    metrics: Arc<mimir_storage::indexheader::ReaderPoolMetrics>,
) -> Arc<ReaderPool> {
    ReaderPool::new(
        config,
        mimir_storage::indexheader::LazyLoadingGate::from_config(config),
        metrics,
    )
}

/// A minimal object-reader abstraction used by the bucket paths.
pub trait BucketReader: Send + Sync {
    fn read_range(&self, name: &str, offset: u64, length: u64) -> io::Result<Vec<u8>>;

    fn read_range_data(&self, name: &str, offset: u64, length: u64) -> io::Result<BucketRangeData> {
        self.read_range(name, offset, length)
            .map(|v| BucketRangeData::Contiguous(bytes::Bytes::from(v)))
    }

    /// Returns the object size when the backing store can report it without
    /// downloading the object. Used to locate the index TOC for range reads.
    fn object_size(&self, name: &str) -> io::Result<Option<u64>> {
        let _ = name;
        Ok(None)
    }

    fn list(&self, prefix: &str) -> io::Result<Vec<String>> {
        let _ = prefix;
        Ok(Vec::new())
    }

    fn read_all(&self, name: &str) -> io::Result<Vec<u8>> {
        self.read_range(name, 0, u64::MAX)
    }
}

#[derive(Clone, Debug)]
pub struct ObjectBucketReader {
    pub objects: HashMap<String, Vec<u8>>,
}

impl ObjectBucketReader {
    pub fn new(objects: HashMap<String, Vec<u8>>) -> Self {
        Self { objects }
    }
}

impl BucketReader for ObjectBucketReader {
    fn read_range(&self, name: &str, offset: u64, length: u64) -> io::Result<Vec<u8>> {
        let data = self
            .objects
            .get(name)
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "object not found"))?;
        let start = (offset as usize).min(data.len());
        let end = ((offset.saturating_add(length)) as usize).min(data.len());
        Ok(data[start..end].to_vec())
    }
    fn object_size(&self, name: &str) -> io::Result<Option<u64>> {
        self.objects
            .get(name)
            .map(|data| Some(data.len() as u64))
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "object not found"))
    }
    fn list(&self, prefix: &str) -> io::Result<Vec<String>> {
        let mut out: Vec<_> = self
            .objects
            .keys()
            .filter(|k| k.starts_with(prefix))
            .cloned()
            .collect();
        out.sort();
        Ok(out)
    }
}

pub(crate) fn block_on_bucket<T, E, F>(future: F) -> Result<T, String>
where
    T: Send + 'static,
    E: std::fmt::Display + Send + 'static,
    F: std::future::Future<Output = Result<T, E>> + Send + 'static,
{
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(|| handle.block_on(future)).map_err(|e| e.to_string())
        }
        Ok(_) => std::thread::scope(|scope| {
            scope
                .spawn(move || {
                    crate::runtime::shared_runtime()
                        .block_on(future)
                        .map_err(|e| e.to_string())
                })
                .join()
                .map_err(|_| "bucket runtime thread panicked".to_string())?
        }),
        Err(_) => crate::runtime::shared_runtime()
            .block_on(future)
            .map_err(|e| e.to_string()),
    }
}

/// Wrapper around the async BucketClient that exposes synchronous range reads.
pub struct BucketClientReader {
    pub client: mimir_storage::BucketClient,
}

impl BucketClientReader {
    pub fn new(client: mimir_storage::BucketClient) -> Self {
        Self { client }
    }
}

impl BucketReader for BucketClientReader {
    fn read_range(&self, name: &str, offset: u64, length: u64) -> io::Result<Vec<u8>> {
        let client = self.client.clone();
        let name = name.to_string();
        let fut = async move {
            client
                .get_range(&name, offset, length)
                .await
                .map(|b| b.to_vec())
        };
        block_on_bucket(fut).map_err(io::Error::other)
    }

    fn read_range_data(&self, name: &str, offset: u64, length: u64) -> io::Result<BucketRangeData> {
        let client = self.client.clone();
        let name = name.to_string();
        let fut = async move {
            client
                .get_range(&name, offset, length)
                .await
                .map(BucketRangeData::Contiguous)
        };
        block_on_bucket(fut).map_err(io::Error::other)
    }

    fn object_size(&self, name: &str) -> io::Result<Option<u64>> {
        let client = self.client.clone();
        let name = name.to_string();
        let fut = async move { client.attributes(&name).await.map(|attrs| attrs.size) };
        block_on_bucket(fut).map(Some).map_err(io::Error::other)
    }

    fn list(&self, prefix: &str) -> io::Result<Vec<String>> {
        let client = self.client.clone();
        let prefix = prefix.to_string();
        let fut = async move { client.list_all(&prefix).await };
        block_on_bucket(fut).map_err(io::Error::other)
    }
}

/// Reads through Go's store caching bucket (chunks, index-header and metadata caches).
pub struct CachingBucketReader {
    pub bucket: mimir_storage::tsdb_blocks::bucketcache::caching_bucket::CachingBucket,
}

impl CachingBucketReader {
    pub fn new(
        bucket: mimir_storage::tsdb_blocks::bucketcache::caching_bucket::CachingBucket,
    ) -> Self {
        Self { bucket }
    }
}

impl BucketReader for CachingBucketReader {
    fn read_range(&self, name: &str, offset: u64, length: u64) -> io::Result<Vec<u8>> {
        let bucket = self.bucket.clone();
        let name = name.to_string();
        if length > i64::MAX as u64 || offset > i64::MAX as u64 {
            let client = bucket.clone_client();
            let fut = async move {
                client
                    .get_range(&name, offset, length)
                    .await
                    .map(|b| b.to_vec())
            };
            return block_on_bucket(fut).map_err(io::Error::other);
        }
        let fut = async move {
            bucket
                .get_range(&name, offset as i64, length as i64)
                .await
                .map(|b| b.to_vec())
        };
        block_on_bucket(fut).map_err(io::Error::other)
    }

    fn read_range_data(&self, name: &str, offset: u64, length: u64) -> io::Result<BucketRangeData> {
        let bucket = self.bucket.clone();
        let name = name.to_string();
        if length > i64::MAX as u64 || offset > i64::MAX as u64 {
            let client = bucket.clone_client();
            let fut = async move {
                client
                    .get_range(&name, offset, length)
                    .await
                    .map(BucketRangeData::Contiguous)
            };
            return block_on_bucket(fut).map_err(io::Error::other);
        }
        let fut = async move {
            bucket
                .get_range_data(&name, offset as i64, length as i64)
                .await
        };
        block_on_bucket(fut).map_err(io::Error::other)
    }

    fn object_size(&self, name: &str) -> io::Result<Option<u64>> {
        let bucket = self.bucket.clone();
        let name = name.to_string();
        let fut = async move { bucket.attributes(&name).await.map(|attrs| attrs.size) };
        block_on_bucket(fut).map(Some).map_err(io::Error::other)
    }

    fn list(&self, prefix: &str) -> io::Result<Vec<String>> {
        let client = self.bucket.clone_client();
        let prefix = prefix.to_string();
        let fut = async move { client.list_all(&prefix).await };
        block_on_bucket(fut).map_err(io::Error::other)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BucketBlockStats {
    pub files: Vec<(String, i64)>,
}

impl BucketBlockStats {
    pub fn size_bytes(&self) -> i64 {
        self.files.iter().map(|(_, size)| (*size).max(0)).sum()
    }
}

pub trait PostingsPromiseStore: Send + Sync {
    fn load_or_store(
        &self,
        key: String,
        f: Box<dyn FnOnce() -> (Vec<u64>, Vec<LabelMatcher>, bool, String) + Send>,
    ) -> (Vec<u64>, Vec<LabelMatcher>, bool, String);
}

/// Go `bucketBlock.closed` + `pendingReaders`: kept behind one lock so pinning a block and
/// closing it can never interleave.
#[derive(Debug, Default)]
pub struct BlockCloseState {
    pub closed: bool,
    pub pending_readers: usize,
}

/// Cooperative cancellation probe shared by every query phase.
pub type CancelFn<'a> = dyn Fn() -> bool + Sync + 'a;

/// Go `bucketBlock.pendingReaders.Add(1)` held for a whole query: the block cannot finish
/// closing (and its index-header reader cannot be closed) while a guard is alive.
pub struct BlockPinGuard {
    block: Arc<BucketBlock>,
}

impl BlockPinGuard {
    pub fn block(&self) -> &Arc<BucketBlock> {
        &self.block
    }
}

impl std::ops::Deref for BlockPinGuard {
    type Target = Arc<BucketBlock>;

    fn deref(&self) -> &Self::Target {
        &self.block
    }
}

impl Drop for BlockPinGuard {
    fn drop(&mut self) {
        self.block.release_reader();
    }
}

/// Returns `Err(ERR_CONTEXT_CANCELED)` once the request has been canceled.
pub(crate) fn check_canceled(is_canceled: &CancelFn) -> Result<(), String> {
    if is_canceled() {
        Err(crate::bucket_stores::ERR_CONTEXT_CANCELED.to_string())
    } else {
        Ok(())
    }
}

pub(crate) type ExpandedPostingsResult = Result<(Vec<u64>, Vec<LabelMatcher>, bool), String>;

/// Go `expandedPostingsPromise`: the first caller computes, concurrent callers wait for the
/// result but stop waiting as soon as their own request is canceled.
#[derive(Default)]
pub struct ExpandedPostingsPromise {
    state: parking_lot::Mutex<Option<ExpandedPostingsResult>>,
    done: parking_lot::Condvar,
}

impl ExpandedPostingsPromise {
    const WAIT_SLICE: std::time::Duration = std::time::Duration::from_millis(25);

    pub fn complete(&self, result: ExpandedPostingsResult) {
        let mut state = self.state.lock();
        if state.is_none() {
            *state = Some(result);
        }
        self.done.notify_all();
    }

    pub fn wait(&self, is_canceled: &CancelFn) -> ExpandedPostingsResult {
        let mut state = self.state.lock();
        loop {
            if let Some(result) = state.as_ref() {
                return result.clone();
            }
            check_canceled(is_canceled)?;
            self.done.wait_for(&mut state, Self::WAIT_SLICE);
        }
    }
}

pub struct BucketBlock {
    pub user_id: String,
    pub meta: BlockMeta,
    pub dir: String,
    pub bkt: Arc<dyn BucketReader>,
    pub index_cache: Arc<dyn IndexCache>,
    pub index_header_reader: Arc<dyn IndexHeaderReaderTrait>,
    /// True when `index_header_reader` can serve symbols/postings offsets.
    /// The full-index reader is only used as a fallback when this is false.
    pub has_index_header: bool,
    /// Cached size of `{block}/index`, used to locate the TOC without
    /// downloading the whole index. Zero means not resolved yet.
    pub index_size: Arc<AtomicU64>,
    pub chunk_objects: Vec<String>,
    pub partitioners: Arc<BlockPartitioners>,
    pub block_labels: Labels,
    pub block_stats: BucketBlockStats,
    pub pending_readers: Arc<std::sync::atomic::AtomicUsize>,
    pub closed: Arc<AtomicBool>,
    pub close_state: Arc<(parking_lot::Mutex<BlockCloseState>, parking_lot::Condvar)>,
    pub queried: Arc<AtomicBool>,
    pub expanded_postings_promises:
        Arc<parking_lot::Mutex<HashMap<String, Arc<ExpandedPostingsPromise>>>>,
}

impl BucketBlock {
    pub fn new(
        user_id: String,
        meta: BlockMeta,
        bkt: Arc<dyn BucketReader>,
        dir: String,
        index_cache: Arc<dyn IndexCache>,
        index_header_reader: Arc<dyn IndexHeaderReaderTrait>,
        partitioners: BlockPartitioners,
    ) -> Self {
        let block_labels = Labels::from_pairs([(BLOCK_ID_LABEL, meta.ulid.to_string().as_str())]);
        let chunk_objects = meta
            .thanos
            .segment_files
            .iter()
            .map(|s| format!("{}/chunks/{s}", meta.ulid))
            .collect();
        Self {
            user_id,
            meta,
            dir,
            bkt,
            index_cache,
            index_header_reader,
            has_index_header: true,
            index_size: Arc::new(AtomicU64::new(0)),
            chunk_objects,
            partitioners: Arc::new(partitioners),
            block_labels,
            block_stats: BucketBlockStats::default(),
            pending_readers: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            closed: Arc::new(AtomicBool::new(false)),
            close_state: Arc::new((
                parking_lot::Mutex::new(BlockCloseState::default()),
                parking_lot::Condvar::new(),
            )),
            queried: Arc::new(AtomicBool::new(false)),
            expanded_postings_promises: Arc::new(parking_lot::Mutex::new(HashMap::new())),
        }
    }

    pub fn index_filename(&self) -> String {
        format!("{}/index", self.meta.ulid)
    }

    /// Size of the block index object. Resolved from the bucket once and
    /// cached; never falls back to downloading the whole object.
    pub fn index_size(&self) -> io::Result<u64> {
        let cached = self.index_size.load(Ordering::Acquire);
        if cached != 0 {
            return Ok(cached);
        }
        let size = self
            .bkt
            .object_size(&self.index_filename())?
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::Unsupported,
                    "bucket reader cannot report index object size",
                )
            })?;
        self.index_size.store(size, Ordering::Release);
        Ok(size)
    }
    pub fn index_range_reader(&self, off: i64, length: i64) -> io::Result<Vec<u8>> {
        self.bkt
            .read_range(
                &self.index_filename(),
                off.max(0) as u64,
                length.max(0) as u64,
            )
            .map_err(|e| io::Error::new(e.kind(), format!("get index range reader: {e}")))
    }
    pub fn read_index_range(&self, off: i64, length: i64) -> io::Result<Vec<u8>> {
        self.index_range_reader(off, length)
    }

    pub fn chunk_range_reader(&self, seq: usize, off: i64, length: i64) -> io::Result<Vec<u8>> {
        let name = self.chunk_objects.get(seq).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("unknown segment file for index {seq}"),
            )
        })?;
        self.bkt
            .read_range(name, off.max(0) as u64, length.max(0) as u64)
    }

    pub fn chunk_object_paths(&self) -> Vec<String> {
        self.chunk_objects.clone()
    }

    pub fn match_labels(&self, matchers: &[LabelMatcher]) -> bool {
        self.block_labels.matches(matchers)
    }

    pub fn overlaps_closed_interval(&self, mint: i64, maxt: i64) -> bool {
        self.meta.min_time <= maxt && mint < self.meta.max_time
    }

    pub fn index_reader(
        &self,
        strategy: Arc<dyn PostingsSelectionStrategy>,
    ) -> crate::bucket_index_reader::BucketIndexReader {
        self.acquire_reader();
        crate::bucket_index_reader::BucketIndexReader::new(self.clone_ref(), strategy)
    }

    /// Index reader whose postings/series work is accounted in `stats`.
    pub fn index_reader_with_stats(
        &self,
        strategy: Arc<dyn PostingsSelectionStrategy>,
        stats: Arc<crate::stats::SafeQueryStats>,
    ) -> crate::bucket_index_reader::BucketIndexReader {
        let mut reader = self.index_reader(strategy);
        reader.stats = stats;
        reader
    }

    pub fn clone_ref(&self) -> Arc<Self> {
        Arc::new(Self {
            user_id: self.user_id.clone(),
            meta: self.meta.clone(),
            dir: self.dir.clone(),
            bkt: self.bkt.clone(),
            index_cache: self.index_cache.clone(),
            index_header_reader: self.index_header_reader.clone(),
            has_index_header: self.has_index_header,
            index_size: Arc::clone(&self.index_size),
            chunk_objects: self.chunk_objects.clone(),
            partitioners: self.partitioners.clone(),
            block_labels: self.block_labels.clone(),
            block_stats: self.block_stats.clone(),
            pending_readers: self.pending_readers.clone(),
            closed: self.closed.clone(),
            close_state: self.close_state.clone(),
            queried: self.queried.clone(),
            expanded_postings_promises: self.expanded_postings_promises.clone(),
        })
    }

    pub fn chunk_reader(&self) -> crate::bucket_chunk_reader::BucketChunkReader {
        self.acquire_reader();
        let mut r = crate::bucket_chunk_reader::BucketChunkReader::new(
            self.meta.ulid,
            self.chunk_object_paths(),
            self.bkt.clone(),
        );
        r.partitioners = Some(self.partitioners.clone());
        r.block = Some(self.clone_ref());
        r
    }

    /// Go `pendingReaders.Add(1)`. Does not refuse closed blocks: readers are created by
    /// queries that already pinned the block, or by internal callers that own the block.
    pub fn acquire_reader(&self) {
        let (lock, _) = &*self.close_state;
        let mut state = lock.lock();
        state.pending_readers += 1;
        self.pending_readers
            .store(state.pending_readers, Ordering::SeqCst);
    }

    /// Go `pendingReaders.Done()`.
    pub fn release_reader(&self) {
        let (lock, cv) = &*self.close_state;
        let mut state = lock.lock();
        state.pending_readers = state.pending_readers.saturating_sub(1);
        self.pending_readers
            .store(state.pending_readers, Ordering::SeqCst);
        if state.pending_readers == 0 {
            cv.notify_all();
        }
    }

    /// Pins the block for the duration of a query; `None` once the block started closing.
    pub fn try_pin(self: &Arc<Self>) -> Option<BlockPinGuard> {
        let (lock, _) = &*self.close_state;
        let mut state = lock.lock();
        if state.closed {
            return None;
        }
        state.pending_readers += 1;
        self.pending_readers
            .store(state.pending_readers, Ordering::SeqCst);
        Some(BlockPinGuard {
            block: Arc::clone(self),
        })
    }

    pub fn close(&self) {
        let (lock, _) = &*self.close_state;
        lock.lock().closed = true;
        self.closed.store(true, Ordering::SeqCst);
    }

    /// Go `bucketBlock.Close`: refuses new pins, waits for every pending reader, and only then
    /// closes the index-header reader.
    pub fn close_and_wait(&self) -> Result<(), String> {
        let wait = || {
            let (lock, cv) = &*self.close_state;
            let mut state = lock.lock();
            state.closed = true;
            self.closed.store(true, Ordering::SeqCst);
            let mut waited = Duration::ZERO;
            while state.pending_readers > 0 {
                let step = Duration::from_secs(30);
                if cv.wait_for(&mut state, step).timed_out() {
                    waited += step;
                    tracing::warn!(
                        block = %self.meta.ulid,
                        pending_readers = state.pending_readers,
                        waited_secs = waited.as_secs(),
                        "still waiting for pending readers before closing block"
                    );
                }
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(wait)
            }
            _ => wait(),
        }
        let reader = Arc::clone(&self.index_header_reader);
        block_on_bucket(async move { reader.close().await })
    }
}

#[derive(Default)]
pub struct BucketBlockSet {
    inner: parking_lot::RwLock<Vec<Arc<BucketBlock>>>,
}

impl BucketBlockSet {
    pub fn new() -> Self {
        Self {
            inner: parking_lot::RwLock::new(Vec::new()),
        }
    }

    pub fn add(&self, b: Arc<BucketBlock>) -> Result<(), String> {
        let mut blocks = self.inner.write();
        if blocks.iter().any(|x| x.meta.ulid == b.meta.ulid) {
            return Err(format!("block {} already exists in the set", b.meta.ulid));
        }
        blocks.push(b);
        blocks.sort_by(|a, b| {
            a.meta
                .min_time
                .cmp(&b.meta.min_time)
                .then_with(|| a.meta.max_time.cmp(&b.meta.max_time))
        });
        Ok(())
    }

    /// Like `filter`, but pins every selected block while the read lock is held, so a block
    /// removed afterwards waits for the returned guards before it is closed.
    pub fn filter_pinned(
        &self,
        mint: i64,
        maxt: i64,
        block_matchers: &[LabelMatcher],
    ) -> Vec<BlockPinGuard> {
        let mut pinned = Vec::new();
        if mint > maxt {
            return pinned;
        }
        let blocks = self.inner.read();
        for b in blocks.iter() {
            if b.meta.min_time > maxt {
                break;
            }
            if b.overlaps_closed_interval(mint, maxt)
                && (block_matchers.is_empty() || b.match_labels(block_matchers))
            {
                if let Some(guard) = b.try_pin() {
                    pinned.push(guard);
                }
            }
        }
        pinned
    }

    pub fn remove(&self, id: Ulid) -> Option<Arc<BucketBlock>> {
        let mut blocks = self.inner.write();
        let pos = blocks.iter().position(|b| b.meta.ulid == id)?;
        Some(blocks.remove(pos))
    }

    pub fn contains(&self, id: Ulid) -> bool {
        self.inner.read().iter().any(|b| b.meta.ulid == id)
    }
    pub fn len(&self) -> usize {
        self.inner.read().len()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
    pub fn filter(
        &self,
        mint: i64,
        maxt: i64,
        block_matchers: &[LabelMatcher],
        mut f: impl FnMut(&Arc<BucketBlock>),
    ) {
        if mint > maxt {
            return;
        }
        let blocks = self.inner.read().clone();
        for b in blocks {
            if b.meta.min_time > maxt {
                break;
            }
            if b.overlaps_closed_interval(mint, maxt)
                && (block_matchers.is_empty() || b.match_labels(block_matchers))
                && !b.closed.load(Ordering::SeqCst)
            {
                f(&b);
            }
        }
    }
    pub fn for_each(&self, mut f: impl FnMut(&Arc<BucketBlock>)) {
        for b in self.inner.read().clone() {
            if !b.closed.load(Ordering::SeqCst) {
                f(&b);
            }
        }
    }
    pub fn all_block_ulids(&self) -> Vec<Ulid> {
        self.inner.read().iter().map(|b| b.meta.ulid).collect()
    }
    pub fn open_blocks_ulids(&self) -> Vec<Ulid> {
        self.inner
            .read()
            .iter()
            .filter(|b| !b.closed.load(Ordering::SeqCst))
            .map(|b| b.meta.ulid)
            .collect()
    }
    pub fn timerange(&self) -> (i64, i64) {
        let blocks = self.inner.read();
        if blocks.is_empty() {
            return (i64::MAX, i64::MIN);
        }
        let mint = blocks
            .iter()
            .map(|b| b.meta.min_time)
            .min()
            .unwrap_or(i64::MAX);
        let maxt = blocks
            .iter()
            .map(|b| b.meta.max_time)
            .max()
            .unwrap_or(i64::MIN);
        (mint, maxt)
    }
    pub fn size_bytes(&self) -> i64 {
        self.inner
            .read()
            .iter()
            .filter(|b| !b.closed.load(Ordering::SeqCst))
            .map(|b| b.block_stats.size_bytes())
            .sum()
    }
    pub fn close_all(&self) -> Result<(), String> {
        for b in self.inner.read().iter() {
            b.close();
        }
        Ok(())
    }
}

#[cfg(test)]
#[derive(Clone, Debug)]
pub(crate) enum SyncTestEvent {
    LoadFinished,
    DropFinished(Ulid),
}

pub struct BucketStore {
    pub user_id: String,
    pub metrics: Arc<BucketStoreMetrics>,
    pub bkt: Arc<dyn BucketReader>,
    pub bucket_index_meta: BucketIndexMetadata,
    pub(crate) bucket_index_loader: Option<Arc<BucketIndexLoader>>,
    pub(crate) sync_shutdown: Arc<AtomicBool>,
    #[cfg(test)]
    pub(crate) index_bucket_override:
        Option<Arc<dyn mimir_storage::indexheader::encoding::BucketRead>>,
    #[cfg(test)]
    pub(crate) sync_test_hook: Option<Arc<dyn Fn(SyncTestEvent) + Send + Sync>>,
    pub dir: String,
    pub index_cache: Arc<dyn IndexCache>,
    pub series_hash_cache: Arc<crate::hashcache::SeriesHashCache>,
    pub block_set: BucketBlockSet,
    pub block_sync_concurrency: usize,
    pub max_series_per_batch: usize,
    /// Go `targetQueryStreamBatchMessageSize`: a streaming chunks message is flushed once
    /// its encoded series exceed this many bytes.
    pub streaming_chunks_batch_max_bytes: usize,
    pub chunks_limiter_factory: ChunksLimiterFactory,
    pub series_limiter_factory: SeriesLimiterFactory,
    pub partitioners: BlockPartitioners,
    /// Partitioners shared by every block of every tenant (Go `BucketStores.partitioners`).
    /// When unset, each block gets its own partitioners built from `partition_gaps`.
    pub shared_partitioners: Option<Arc<BlockPartitioners>>,
    pub partition_gaps: (u64, u64, u64),
    pub postings_strategy: Arc<dyn PostingsSelectionStrategy>,
    pub posting_offsets_in_mem_sampling: usize,
    pub index_header_cfg: mimir_storage::indexheader::Config,
    pub(crate) bucket_client: Option<BucketClient>,
    pub(crate) caching_bucket:
        Option<mimir_storage::tsdb_blocks::bucketcache::caching_bucket::CachingBucket>,
    pub(crate) metadata_fetcher: Option<Arc<BucketIndexBlockMetadataFetcher>>,
    pub(crate) index_reader_pool: Option<Arc<ReaderPool>>,
    pub(crate) query_gate: Arc<dyn crate::bucket_stores::Gate>,
    pub(crate) lazy_loading_gate: Arc<dyn crate::bucket_stores::Gate>,
    /// Go `BucketStore.snapshotter`: persists the lazily loaded index-headers; only present
    /// when lazy loading is enabled.
    pub(crate) snapshotter: Option<Arc<dyn mimir_common::services::Service>>,
    pub(crate) snapshotter_started: AtomicBool,
}

struct TracingLogger;

impl mimir_common::logging::Logger for TracingLogger {
    fn log(&self, level: mimir_common::logging::LogLevel, kvs: &[(&str, &str)]) {
        use mimir_common::logging::LogLevel;
        let fields = kvs
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(" ");
        match level {
            LogLevel::Debug => tracing::debug!("{fields}"),
            LogLevel::Info => tracing::info!("{fields}"),
            LogLevel::Warn => tracing::warn!("{fields}"),
            LogLevel::Error => tracing::error!("{fields}"),
        }
    }
}

/// Go `defer s.recordBucketIndexDiscoveryDiff(ctx)`: observes the store-gateway's
/// live bucket-index `updated_at` when the request finishes, not when it starts.
pub(crate) struct BucketIndexVersionDiffGuard<'a> {
    store: &'a BucketStore,
    request_updated_at_values: &'a [String],
}

impl Drop for BucketIndexVersionDiffGuard<'_> {
    fn drop(&mut self) {
        self.store
            .record_bucket_index_version_diff(self.request_updated_at_values);
    }
}

impl BucketStore {
    pub fn new(
        user_id: impl Into<String>,
        bkt: Arc<dyn BucketReader>,
        dir: impl Into<String>,
        metrics: Arc<BucketStoreMetrics>,
        bucket_index_meta: BucketIndexMetadata,
    ) -> Self {
        Self {
            user_id: user_id.into(),
            metrics,
            bkt,
            bucket_index_meta,
            bucket_index_loader: None,
            sync_shutdown: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            index_bucket_override: None,
            #[cfg(test)]
            sync_test_hook: None,
            dir: dir.into(),
            index_cache: new_noop_index_cache(),
            series_hash_cache: Arc::new(crate::hashcache::SeriesHashCache::new(
                mimir_config::BucketStoreConfig::default().series_hash_cache_max_size_bytes,
            )),
            block_set: BucketBlockSet::new(),
            block_sync_concurrency: 1,
            max_series_per_batch: 65_536,
            streaming_chunks_batch_max_bytes: TARGET_QUERY_STREAM_BATCH_MESSAGE_SIZE,
            chunks_limiter_factory: Arc::new(|_| {
                Arc::new(crate::limiter::Limiter::new(
                    0,
                    crate::must(prometheus::Counter::new("chunks", "test"), "chunks metric"),
                    None,
                )) as Arc<dyn ChunksLimiter>
            }),
            series_limiter_factory: Arc::new(|_| {
                Arc::new(crate::limiter::Limiter::new(
                    0,
                    crate::must(prometheus::Counter::new("series", "test"), "series metric"),
                    None,
                )) as Arc<dyn SeriesLimiter>
            }),
            partitioners: crate::partitioner::new_gap_based_partitioners(1, 1, 1, None),
            shared_partitioners: None,
            partition_gaps: (1, 1, 1),
            postings_strategy: Arc::new(
                crate::bucket_index_postings::WorstCaseFetchedDataStrategy {
                    posting_list_actual_size_factor: 1.0,
                },
            ),
            posting_offsets_in_mem_sampling: 32,
            index_header_cfg: Default::default(),
            bucket_client: None,
            caching_bucket: None,
            metadata_fetcher: None,
            index_reader_pool: None,
            query_gate: Arc::new(crate::bucket_stores::NopGate),
            lazy_loading_gate: Arc::new(crate::bucket_stores::NopGate),
            snapshotter: None,
            snapshotter_started: AtomicBool::new(false),
        }
    }

    pub fn attach_sync_machinery(
        &mut self,
        bucket: BucketClient,
        metadata_fetcher: Arc<BucketIndexBlockMetadataFetcher>,
        index_reader_pool: Arc<ReaderPool>,
        bucket_index_loader: Arc<BucketIndexLoader>,
    ) {
        if self.index_header_cfg.lazy_loading_enabled {
            if !self.dir.is_empty() {
                if let Err(err) = std::fs::create_dir_all(&self.dir) {
                    tracing::warn!(dir = %self.dir, %err, "failed to create the bucket store directory");
                }
            }
            let pool = Arc::clone(&index_reader_pool);
            let snapshotter = mimir_storage::indexheader::Snapshotter::new(
                Arc::new(TracingLogger),
                mimir_storage::indexheader::SnapshotterConfig {
                    persist_interval: self.index_header_cfg.eager_loading_persist_interval,
                    path: std::path::PathBuf::from(&self.dir),
                    user_id: self.user_id.clone(),
                },
                move || pool.loaded_blocks(),
            );
            self.snapshotter = Some(snapshotter);
        }
        self.bucket_client = Some(bucket);
        self.metadata_fetcher = Some(metadata_fetcher);
        self.index_reader_pool = Some(index_reader_pool);
        self.bucket_index_loader = Some(bucket_index_loader);
    }

    /// Go starts the snapshotter at the end of the first sync, once per store lifetime.
    pub(crate) fn start_snapshotter(&self) {
        let Some(snapshotter) = &self.snapshotter else {
            return;
        };
        if self.snapshotter_started.swap(true, Ordering::SeqCst) {
            return;
        }
        let snapshotter = Arc::clone(snapshotter);
        crate::runtime::shared_runtime().spawn(async move {
            let _ = snapshotter
                .start_async(mimir_common::services::ServiceContext::background())
                .await;
        });
    }

    /// The snapshotter depends on the reader pool, so it stops before the blocks close.
    fn stop_snapshotter(&self) {
        let Some(snapshotter) = &self.snapshotter else {
            return;
        };
        if !self.snapshotter_started.load(Ordering::SeqCst) {
            return;
        }
        snapshotter.stop_async();
        let snapshotter = Arc::clone(snapshotter);
        let _ = block_on_bucket(async move {
            snapshotter
                .await_terminated()
                .await
                .map_err(|err| err.to_string())
        });
    }

    pub fn bucket_index_updated_at(&self) -> i64 {
        self.bucket_index_loader
            .as_ref()
            .map_or(self.bucket_index_meta.updated_at, |loader| {
                loader.bucket_index_updated_at()
            })
    }

    /// Go `defer s.recordBucketIndexDiscoveryDiff(ctx)`: observes the store-gateway's
    /// live bucket-index `updated_at` when the request finishes, not when it starts.
    pub(crate) fn bucket_index_version_diff_guard<'a>(
        &'a self,
        request_updated_at_values: &'a [String],
    ) -> BucketIndexVersionDiffGuard<'a> {
        BucketIndexVersionDiffGuard {
            store: self,
            request_updated_at_values,
        }
    }

    /// Go `recordBucketIndexDiscoveryDiff`.
    pub fn record_bucket_index_version_diff(&self, request_updated_at_values: &[String]) {
        let request_updated_at =
            match crate::bucket_stores::get_bucket_index_updated_at_from_grpc_context(
                request_updated_at_values,
            ) {
                Ok(updated_at) => updated_at,
                Err(err) => {
                    tracing::warn!(
                        err = %err,
                        "can't get bucket index versions (updated_at) from request"
                    );
                    return;
                }
            };
        if request_updated_at <= 0 {
            return;
        }
        let diff = self.bucket_index_updated_at() - request_updated_at;
        self.metrics
            .bucket_index_version_diff_seconds
            .observe(diff as f64);
    }

    pub fn stats(&self) -> BucketStoreStats {
        BucketStoreStats {
            blocks_loaded_total: self.block_set.len(),
            blocks_loaded_size_bytes: self.block_set.size_bytes(),
        }
    }

    pub fn time_range(&self) -> (i64, i64) {
        self.block_set.timerange()
    }
    /// Go removeBlock: drops the block from the set and closes its index-header reader.
    pub fn remove_block(&self, id: Ulid) -> Result<(), String> {
        let Some(block) = self.block_set.remove(id) else {
            return Ok(());
        };
        self.metrics.block_drops.inc();
        let close_result = block.close_and_wait();
        self.series_hash_cache
            .evict_block(&block.user_id, &block.meta.ulid.to_string());
        if let Err(err) = close_result {
            self.metrics.block_drop_failures.inc();
            return Err(err);
        }
        Ok(())
    }
    pub fn close_all_blocks(&self) -> Result<(), String> {
        self.stop_snapshotter();
        let mut first_err = None;
        let blocks: Vec<Arc<BucketBlock>> = {
            let mut all = Vec::new();
            self.block_set.for_each(|block| all.push(Arc::clone(block)));
            all
        };
        // Stop admitting new pins on every block first, then wait for the running queries.
        self.block_set.close_all()?;
        for block in blocks {
            if let Err(err) = block.close_and_wait() {
                first_err.get_or_insert(err);
            }
            self.series_hash_cache
                .evict_block(&block.user_id, &block.meta.ulid.to_string());
        }
        self.series_hash_cache.evict_tenant(&self.user_id);
        first_err.map_or(Ok(()), Err)
    }

    pub fn label_names(
        &self,
        req: &mimir_proto::storepb::LabelNamesRequest,
    ) -> Result<mimir_proto::storepb::LabelNamesResponse, String> {
        self.label_names_inner(req, None)
    }

    pub fn label_names_with_metadata(
        &self,
        req: &mimir_proto::storepb::LabelNamesRequest,
        request_updated_at_values: &[String],
    ) -> Result<mimir_proto::storepb::LabelNamesResponse, String> {
        self.label_names_inner(req, Some(request_updated_at_values))
    }

    fn label_names_inner(
        &self,
        req: &mimir_proto::storepb::LabelNamesRequest,
        request_updated_at_values: Option<&[String]>,
    ) -> Result<mimir_proto::storepb::LabelNamesResponse, String> {
        let start = std::time::Instant::now();
        let mut stats = QueryStats::default();
        let shared_stats = Arc::new(crate::stats::SafeQueryStats::new());
        let matchers = crate::bucket_stores::matchers_to_tsdb(&req.matchers)
            .map_err(|err| format!("translate request labels matchers: {err}"))?;
        let block_matchers = match req.request_hints.as_ref() {
            Some(hints) => crate::bucket_stores::matchers_to_tsdb(&hints.block_matchers)
                .map_err(|err| format!("translate request hints labels matchers: {err}"))?,
            None => Vec::new(),
        };
        let _bucket_index_version_diff =
            request_updated_at_values.map(|values| self.bucket_index_version_diff_guard(values));

        let pins = self
            .block_set
            .filter_pinned(req.start, req.end, &block_matchers);
        let blocks: Vec<Arc<BucketBlock>> = pins.iter().map(|p| Arc::clone(p.block())).collect();
        let mut hints = mimir_proto::storepb::LabelNamesResponseHints::default();
        for block in &blocks {
            hints.add_queried_block(&block.meta.ulid.to_string());
        }
        stats.blocks_queried = blocks.len();

        let series_limiter = (self.series_limiter_factory)(
            self.metrics.queries_dropped.with_label_values(&["series"]),
        );
        let mut names = Vec::new();
        for block in &blocks {
            *stats
                .blocks_queried_by_block_meta
                .entry(crate::stats::new_block_queried_meta(
                    block.meta.thanos.source.clone(),
                    block.meta.compaction.level,
                    block.meta.is_out_of_order(),
                ))
                .or_insert(0) += 1;
            let mut block_names = block_label_names_with_matchers_and_stats(
                block.as_ref(),
                &self.postings_strategy,
                &matchers,
                self.max_series_per_batch,
                &series_limiter,
                &|| false,
                Arc::clone(&shared_stats),
            )
            .map_err(|err| format!("block {}: {err}", block.meta.ulid))?;
            names.append(&mut block_names);
        }
        names.sort();
        names.dedup();
        if req.limit > 0 {
            names.truncate(req.limit.max(0) as usize);
        }
        stats.streaming_series_ambient_time = start.elapsed();
        stats.merge(&shared_stats.export());
        self.metrics.observe_postings(&stats);
        self.metrics.observe_series(&stats);
        self.metrics.record_postings(&stats);
        self.metrics.record_blocks_queried(&stats);
        self.metrics
            .record_streaming("/gatewaypb.StoreGateway/LabelNames", &stats);
        Ok(mimir_proto::storepb::LabelNamesResponse {
            names,
            warnings: Vec::new(),
            response_hints: Some(hints),
        })
    }

    pub fn series(
        &self,
        req: &mimir_proto::storepb::SeriesRequest,
    ) -> Result<Vec<mimir_proto::storepb::SeriesResponse>, String> {
        let mut responses = Vec::new();
        self.series_with_sink(req, &mut |resp| {
            responses.push(resp);
            Ok(())
        })?;
        Ok(responses)
    }

    /// Go `BucketStore.Series`: streams every response message to `send` as soon as it is
    /// built, so at most one batch of series chunks is held in memory.
    pub fn series_with_sink(
        &self,
        req: &mimir_proto::storepb::SeriesRequest,
        send: &mut dyn FnMut(mimir_proto::storepb::SeriesResponse) -> Result<(), String>,
    ) -> Result<(), String> {
        self.series_with_sink_cancelable(req, send, &|| false)
    }

    /// `series_with_sink` that stops promptly (returning `ERR_CONTEXT_CANCELED`) once
    /// `is_canceled` turns true, releasing the query gate, the block pins and the symbols reader.
    pub fn series_with_sink_cancelable(
        &self,
        req: &mimir_proto::storepb::SeriesRequest,
        send: &mut dyn FnMut(mimir_proto::storepb::SeriesResponse) -> Result<(), String>,
        is_canceled: &CancelFn,
    ) -> Result<(), String> {
        self.series_with_out(
            req,
            &mut crate::series_sink::StructSeriesSink::new(send),
            is_canceled,
            None,
        )
    }

    pub fn series_with_sink_cancelable_and_metadata(
        &self,
        req: &mimir_proto::storepb::SeriesRequest,
        send: &mut dyn FnMut(mimir_proto::storepb::SeriesResponse) -> Result<(), String>,
        is_canceled: &CancelFn,
        request_updated_at_values: &[String],
    ) -> Result<(), String> {
        self.series_with_out(
            req,
            &mut crate::series_sink::StructSeriesSink::new(send),
            is_canceled,
            Some(request_updated_at_values),
        )
    }

    /// `series_with_sink_cancelable` that hands over each response as pre-encoded protobuf
    /// bytes, byte-identical to `prost::Message::encode` of the same `SeriesResponse`, without
    /// materialising per-label strings or per-series message structs.
    pub fn series_with_raw_sink_cancelable(
        &self,
        req: &mimir_proto::storepb::SeriesRequest,
        send: &mut dyn FnMut(bytes::Bytes) -> Result<(), String>,
        is_canceled: &CancelFn,
    ) -> Result<(), String> {
        self.series_with_raw_sink_cancelable_and_metadata(req, send, is_canceled, &[])
    }

    pub fn series_with_raw_sink_cancelable_and_metadata(
        &self,
        req: &mimir_proto::storepb::SeriesRequest,
        send: &mut dyn FnMut(bytes::Bytes) -> Result<(), String>,
        is_canceled: &CancelFn,
        request_updated_at_values: &[String],
    ) -> Result<(), String> {
        self.series_with_out(
            req,
            &mut crate::series_sink::RawSeriesSink::new(send),
            is_canceled,
            Some(request_updated_at_values),
        )
    }

    fn series_with_out(
        &self,
        req: &mimir_proto::storepb::SeriesRequest,
        sink: &mut dyn crate::series_sink::SeriesSink,
        is_canceled: &CancelFn,
        request_updated_at_values: Option<&[String]>,
    ) -> Result<(), String> {
        let start = std::time::Instant::now();
        let batch_size = if req.streaming_chunks_batch_size == 0 {
            FALLBACK_STREAMING_BATCH_SIZE
        } else {
            req.streaming_chunks_batch_size as usize
        };

        let matchers = crate::bucket_stores::matchers_to_tsdb(&req.matchers)
            .map_err(crate::bucket_stores::invalid_argument_error)?;
        let (shard, matchers) = remove_shard_from_matchers(&matchers).map_err(|err| {
            crate::bucket_stores::invalid_argument_error(format!(
                "parse query sharding label: {err}"
            ))
        })?;
        let block_matchers = match req.request_hints.as_ref() {
            Some(hints) => crate::bucket_stores::matchers_to_tsdb(&hints.block_matchers)
                .map_err(|err| format!("translate request hints labels matchers: {err}"))?,
            None => Vec::new(),
        };
        let _bucket_index_version_diff =
            request_updated_at_values.map(|values| self.bucket_index_version_diff_guard(values));
        check_canceled(is_canceled)?;

        let request_stats = Arc::new(crate::stats::SafeQueryStats::new());
        let mut stats = QueryStats::default();
        let pins = self
            .block_set
            .filter_pinned(req.min_time, req.max_time, &block_matchers);
        let blocks: Vec<Arc<BucketBlock>> = pins.iter().map(|p| Arc::clone(p.block())).collect();

        // Go waits for the query gate only after opening the blocks.
        let wait_start = std::time::Instant::now();
        self.query_gate
            .start_with_cancel(None, is_canceled)
            .map_err(|err| format!("failed to wait for turn: {err}"))?;
        let _query_gate_done = GateDone(&self.query_gate);
        stats.streaming_series_concurrency_limit_wait_duration = wait_start.elapsed();

        let result = self.series_streaming(
            req,
            &blocks,
            &matchers,
            shard.as_ref(),
            batch_size,
            &request_stats,
            &mut stats,
            sink,
            is_canceled,
        );
        drop(pins);
        let durations = sink.take_durations();
        stats.streaming_series_encode_response_duration += durations.encode;
        stats.streaming_series_send_response_duration += durations.send;

        stats.merge(&request_stats.export());
        stats.streaming_series_ambient_time = start.elapsed();
        self.metrics.observe_postings(&stats);
        self.metrics.observe_series(&stats);
        self.metrics.record_postings(&stats);
        self.metrics.record_blocks_queried(&stats);
        self.metrics
            .record_streaming("/gatewaypb.StoreGateway/Series", &stats);
        self.metrics
            .record_series_only("/gatewaypb.StoreGateway/Series", &stats);
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn series_streaming(
        &self,
        req: &mimir_proto::storepb::SeriesRequest,
        blocks: &[Arc<BucketBlock>],
        matchers: &[LabelMatcher],
        shard: Option<&mimir_storage::sharding::ShardSelector>,
        batch_size: usize,
        request_stats: &Arc<crate::stats::SafeQueryStats>,
        stats: &mut QueryStats,
        sink: &mut dyn crate::series_sink::SeriesSink,
        is_canceled: &CancelFn,
    ) -> Result<(), String> {
        use mimir_proto::storepb::{
            new_hints_series_response, new_stats_response, new_streaming_chunks_estimate,
        };

        let mut hints = mimir_proto::storepb::SeriesResponseHints::default();
        for block in blocks {
            hints.add_queried_block(&block.meta.ulid.to_string());
            block.queried.store(true, Ordering::SeqCst);
            *stats
                .blocks_queried_by_block_meta
                .entry(crate::stats::new_block_queried_meta(
                    block.meta.thanos.source.clone(),
                    block.meta.compaction.level,
                    block.meta.is_out_of_order(),
                ))
                .or_insert(0) += 1;
        }
        stats.blocks_queried = blocks.len();
        sink.send_response(new_hints_series_response(hints))?;

        // Labels phase. Go merges the per-block iterators, applies the request limit and
        // then charges the series and chunks limiters once per merged batch, so a series
        // present in multiple blocks is returned once and charged once. Blocks are consumed
        // through a k-way merge, one postings batch per block at a time.
        let postings_strategy = &self.postings_strategy;
        let series_per_batch = self.max_series_per_batch.max(1);

        let load_start = std::time::Instant::now();
        let warm_blocks: Vec<&Arc<BucketBlock>> = blocks
            .iter()
            .filter(|block| block.has_index_header)
            .collect();
        crate::runtime::run_bounded_parallel(&warm_blocks, is_canceled, |block, stop| {
            check_canceled(stop)?;
            let _ = block
                .index_reader_with_stats(postings_strategy.clone(), Arc::clone(request_stats))
                .index_version_with_cancel(stop);
            check_canceled(stop)
        })?;
        stats.streaming_series_index_header_load_duration += load_start.elapsed();

        let cursor_batch_limit = if blocks.len() <= 2 {
            series_per_batch
        } else {
            let target = (series_per_batch / blocks.len())
                .max(256)
                .min(series_per_batch);
            match shard {
                Some(s) if s.shard_count > 1 => target
                    .saturating_mul(s.shard_count as usize)
                    .min(series_per_batch),
                _ => target,
            }
        };
        let ctx = LoadCtx {
            min_time: req.min_time,
            max_time: req.max_time,
            matchers,
            shard,
            batch_limit: cursor_batch_limit,
            request_stats,
        };
        let mut cursors: Vec<BlockSeriesCursor<'_>> = blocks
            .iter()
            .enumerate()
            .map(|(block_idx, block)| BlockSeriesCursor {
                block_idx,
                block,
                index: block
                    .index_reader_with_stats(postings_strategy.clone(), Arc::clone(request_stats)),
                hasher: shard.map(|_| {
                    crate::series_refs::cachedSeriesHasher::from_block_cache(
                        self.series_hash_cache
                            .get_block_cache(&block.user_id, &block.meta.ulid.to_string()),
                    )
                }),
                postings: Vec::new(),
                postings_len: 0,
                pending: Vec::new(),
                from_cache: false,
                next_offset: 0,
                batch: Vec::new(),
                batch_pos: 0,
                refs: Vec::new(),
            })
            .collect();

        let initial =
            crate::runtime::run_bounded_parallel(&cursors, is_canceled, |cursor, stop| {
                check_canceled(stop)?;
                let expand_start = std::time::Instant::now();
                let (postings, pending, from_cache) = cursor
                    .index
                    .expanded_postings_promise_cancelable_inner(matchers, request_stats, stop)
                    .map_err(|err| {
                        format!("fetch series for block {}: {err}", cursor.block.meta.ulid)
                    })?;
                let expand_duration = expand_start.elapsed();
                let first = load_series_batch(
                    cursor.block,
                    &cursor.index,
                    cursor.hasher.as_ref(),
                    &postings,
                    &pending,
                    0,
                    cursor.block_idx as u32,
                    &ctx,
                    from_cache,
                    stop,
                )?;
                Ok((postings, pending, from_cache, expand_duration, first))
            })?;
        let mut max_expand = Duration::ZERO;
        let mut max_load = Duration::ZERO;
        let mut initial_refs = 0usize;
        let mut initial_series = 0usize;
        let mut heap: std::collections::BinaryHeap<std::cmp::Reverse<HeapEntry>> =
            std::collections::BinaryHeap::with_capacity(cursors.len());
        for (cursor, (postings, pending, from_cache, expand_duration, first)) in
            cursors.iter_mut().zip(initial)
        {
            max_expand = max_expand.max(expand_duration + first.filter_duration);
            max_load = max_load.max(first.load_duration);
            initial_refs += first
                .series
                .iter()
                .map(|(_, (_, len))| *len as usize)
                .sum::<usize>();
            initial_series += first.series.len();
            cursor.postings_len = postings.len();
            cursor.postings = postings;
            cursor.pending = pending;
            cursor.from_cache = from_cache;
            cursor.apply(first);
            cursor.push_front(&mut heap);
        }
        stats.streaming_series_expand_postings_duration += max_expand;
        stats.streaming_series_batch_load_duration += max_load;

        let limit = if req.limit > 0 {
            req.limit as usize
        } else {
            usize::MAX
        };
        let series_limiter = (self.series_limiter_factory)(
            self.metrics.queries_dropped.with_label_values(&["series"]),
        );
        let chunks_limiter = (self.chunks_limiter_factory)(
            self.metrics.queries_dropped.with_label_values(&["chunks"]),
        );
        let mut series_batch: Vec<Labels> = Vec::with_capacity(batch_size.min(1024));
        let mut spool_refs: Vec<CompactChunkRef> = Vec::new();
        let mut spool_ends: Vec<u32> = Vec::new();
        if !req.skip_chunks && req.limit <= 0 {
            spool_refs.reserve(initial_refs);
            spool_ends.reserve(initial_series);
        }
        let mut window_labels: Vec<Labels> = Vec::new();
        let mut held_tmp: Vec<CompactChunkRef> = Vec::new();
        let mut merged_tmp: Vec<CompactChunkRef> = Vec::new();
        let mut extra: Vec<(usize, HeldRefs)> = Vec::new();
        let mut popped: Vec<usize> = Vec::new();
        let mut needs_refill: Vec<usize> = Vec::new();
        let mut total_series = 0usize;

        while total_series < limit && !heap.is_empty() {
            check_canceled(is_canceled)?;
            let window_cap = series_per_batch.min(limit - total_series);
            window_labels.clear();
            let mut window_chunk_count = 0usize;
            while window_labels.len() < window_cap {
                let Some(std::cmp::Reverse(first)) = heap.pop() else {
                    break;
                };
                let HeapEntry {
                    lset,
                    block_idx,
                    refs,
                } = first;
                popped.clear();
                extra.clear();
                popped.push(block_idx);
                let mut first_refs = HeldRefs::cursor(refs);
                // Popped entries borrow their cursor's batch arena, which a refill below
                // replaces. Snapshot first/extra into the stable scratch before refilling.
                held_tmp.clear();
                let mut advanced = 0usize;
                loop {
                    loop {
                        let same = matches!(
                            heap.peek(),
                            Some(std::cmp::Reverse(entry)) if entry.lset == lset
                        );
                        if !same {
                            break;
                        }
                        let Some(std::cmp::Reverse(entry)) = heap.pop() else {
                            break;
                        };
                        popped.push(entry.block_idx);
                        let held = snapshot_held(
                            &cursors,
                            entry.block_idx,
                            HeldRefs::cursor(entry.refs),
                            &mut held_tmp,
                        )?;
                        extra.push((entry.block_idx, held));
                    }
                    if advanced == popped.len() {
                        break;
                    }
                    needs_refill.clear();
                    for &idx in &popped[advanced..] {
                        let cursor = &mut cursors[idx];
                        if !cursor.has_buffered_series() {
                            if !cursor.exhausted() {
                                needs_refill.push(idx);
                            }
                        } else {
                            cursor.push_front(&mut heap);
                        }
                    }
                    advanced = popped.len();
                    if !needs_refill.is_empty() {
                        first_refs = snapshot_held(&cursors, block_idx, first_refs, &mut held_tmp)?;
                        for held in extra.iter_mut() {
                            if needs_refill.contains(&held.0) {
                                held.1 = snapshot_held(&cursors, held.0, held.1, &mut held_tmp)?;
                            }
                        }
                        refill_cursors(
                            &mut cursors,
                            &needs_refill,
                            &ctx,
                            is_canceled,
                            stats,
                            &mut heap,
                        )?;
                    }
                }
                let charged_refs = |idx: usize, len: usize| {
                    if cursors[idx].postings_len <= series_per_batch {
                        len
                    } else {
                        0
                    }
                };
                let first_len = first_refs.len as usize;
                window_chunk_count += charged_refs(block_idx, first_len)
                    + extra
                        .iter()
                        .map(|(idx, r)| charged_refs(*idx, r.len as usize))
                        .sum::<usize>();
                if extra.is_empty() {
                    if !req.skip_chunks {
                        spool_refs.extend_from_slice(held_refs(
                            &cursors, &held_tmp, block_idx, first_refs,
                        )?);
                    }
                } else {
                    let merged_len =
                        first_len + extra.iter().map(|(_, r)| r.len as usize).sum::<usize>();
                    if !req.skip_chunks {
                        // Go `mergeSeriesChunkRefs` takes the later block first on equal
                        // (minTime, maxTime), so the parts are laid out in reverse block order
                        // before the stable sort. Snapshot any remaining cursor-owned ranges
                        // first: refills above already replaced their batch arenas.
                        let k = extra.len() + 1;
                        let mut merged = false;
                        if k <= MAX_MERGE_PARTS {
                            let mut parts: [&[CompactChunkRef]; MAX_MERGE_PARTS] =
                                [&[]; MAX_MERGE_PARTS];
                            for (slot, &(idx, held)) in parts.iter_mut().zip(extra.iter().rev()) {
                                *slot = held_refs(&cursors, &held_tmp, idx, held)?;
                            }
                            parts[k - 1] = held_refs(&cursors, &held_tmp, block_idx, first_refs)?;
                            merged = merge_time_ordered_parts(&parts[..k], &mut spool_refs);
                        }
                        if !merged {
                            merged_tmp.clear();
                            merged_tmp.reserve(merged_len);
                            for &(idx, held) in extra.iter().rev() {
                                merged_tmp
                                    .extend_from_slice(held_refs(&cursors, &held_tmp, idx, held)?);
                            }
                            merged_tmp.extend_from_slice(held_refs(
                                &cursors, &held_tmp, block_idx, first_refs,
                            )?);
                            merged_tmp.sort_by(|a, b| a.time_order(b));
                            spool_refs.extend_from_slice(&merged_tmp);
                        }
                    }
                }
                if !req.skip_chunks {
                    let end = u32::try_from(spool_refs.len())
                        .map_err(|_| "too many chunk refs in one query".to_string())?;
                    spool_ends.push(end);
                }
                window_labels.push(lset);
                if total_series + window_labels.len() >= limit {
                    break;
                }
            }
            if window_labels.is_empty() {
                break;
            }
            series_limiter
                .reserve(window_labels.len() as u64)
                .map_err(|err| format!("expand series set: {err}"))?;
            chunks_limiter
                .reserve(window_chunk_count as u64)
                .map_err(|err| format!("expand series set: {err}"))?;
            total_series += window_labels.len();
            for lset in window_labels.drain(..) {
                series_batch.push(lset);
                if series_batch.len() == batch_size {
                    sink.send_series_batch(&mut series_batch, false, is_canceled)?;
                }
            }
        }
        drop(heap);
        drop(cursors);
        drop(window_labels);
        drop(held_tmp);
        drop(merged_tmp);
        drop(extra);
        drop(popped);
        drop(needs_refill);

        // Go sends stats before the end-of-series-stream message, which carries the remainder.
        let index_stats = request_stats.export();
        sink.send_response(new_stats_response(
            index_stats.postings_touched_size_sum + index_stats.series_processed_size_sum,
        ))?;
        sink.send_series_batch(&mut series_batch, true, is_canceled)?;

        if total_series == 0 || req.skip_chunks {
            return Ok(());
        }

        // Chunks phase, with fresh limiters so series are not charged twice.
        let series_limiter = (self.series_limiter_factory)(
            self.metrics.queries_dropped.with_label_values(&["series"]),
        );
        let chunks_limiter = (self.chunks_limiter_factory)(
            self.metrics.queries_dropped.with_label_values(&["chunks"]),
        );
        let mut sent_estimate = false;
        let mut series_index = 0u64;
        let mut batch_size_bytes = 0usize;
        let mut series_count = 0usize;
        let mut chunks_count = 0usize;
        for series_start in (0..total_series).step_by(series_per_batch) {
            check_canceled(is_canceled)?;
            let series_end = (series_start + series_per_batch).min(total_series);
            let start_ref = if series_start == 0 {
                0
            } else {
                spool_ends[series_start - 1] as usize
            };
            let end_ref = spool_ends[series_end - 1] as usize;
            series_limiter
                .reserve((series_end - series_start) as u64)
                .map_err(|err| err.to_string())?;
            chunks_limiter
                .reserve((end_ref - start_ref) as u64)
                .map_err(|err| err.to_string())?;
            let load_start = std::time::Instant::now();
            let loaded = load_chunks_batched_arena(
                blocks,
                &spool_refs,
                &spool_ends,
                series_start..series_end,
                request_stats,
                is_canceled,
            );
            stats.streaming_series_batch_load_duration += load_start.elapsed();
            stats.streaming_series_batch_count += 1;
            let loaded = loaded?;
            let chunks_in_batch = end_ref - start_ref;
            if !sent_estimate {
                let estimate =
                    (total_series * chunks_in_batch / (series_end - series_start)) as u64;
                sink.send_response(new_streaming_chunks_estimate(estimate))?;
                sent_estimate = true;
            }
            let mut parts: Vec<mimir_proto::storepb_enc::ChunkPart<'_>> = Vec::with_capacity(64);
            for series_idx in series_start..series_end {
                parts.clear();
                let s = if series_idx == 0 {
                    0
                } else {
                    spool_ends[series_idx - 1] as usize
                };
                let e = spool_ends[series_idx] as usize;
                for (i, spool_ref) in spool_refs.iter().enumerate().take(e).skip(s) {
                    parts.push(loaded.part(spool_ref, i - loaded.start_ref)?);
                }
                series_count += 1;
                chunks_count += parts.len();
                let mut chunks_len = 0usize;
                let mut framed_len = 0usize;
                for part in &parts {
                    let len = part.encoded_len();
                    chunks_len += len;
                    framed_len += 1 + prost::encoding::encoded_len_varint(len as u64) + len;
                }
                self.metrics.chunk_size_bytes.observe(chunks_len as f64);
                let index_len = if series_index == 0 {
                    0
                } else {
                    1 + prost::encoding::encoded_len_varint(series_index)
                };
                debug_assert_eq!(
                    index_len + framed_len,
                    mimir_proto::storepb_enc::streaming_chunks_parts_payload_len(
                        series_index,
                        &parts
                    )
                );
                sink.push_chunk_parts(series_index, &parts);
                series_index += 1;
                batch_size_bytes += index_len + framed_len;
                if batch_size_bytes > self.streaming_chunks_batch_max_bytes
                    || sink.buffered_chunk_series() >= batch_size
                {
                    sink.flush_chunks()?;
                    batch_size_bytes = 0;
                }
            }
            if sink.buffered_chunk_series() > 0 {
                sink.flush_chunks()?;
                batch_size_bytes = 0;
            }
        }
        if !sent_estimate {
            sink.send_response(new_streaming_chunks_estimate(0))?;
        }
        stats.merged_series_count += series_count;
        stats.merged_chunks_count += chunks_count;
        Ok(())
    }

    pub fn search_label_names(
        &self,
        req: &mimir_proto::storepb::SearchLabelNamesRequest,
    ) -> Result<Vec<mimir_proto::storepb::SearchResultBatch>, String> {
        self.search_label_names_cancelable(req, &|| false)
    }

    pub fn search_label_names_cancelable(
        &self,
        req: &mimir_proto::storepb::SearchLabelNamesRequest,
        is_canceled: &CancelFn,
    ) -> Result<Vec<mimir_proto::storepb::SearchResultBatch>, String> {
        let matchers = crate::bucket_stores::matchers_to_tsdb(&req.matchers).map_err(|err| {
            crate::bucket_stores::invalid_argument_error(format!(
                "translate request matchers: {err}"
            ))
        })?;
        let block_matchers =
            crate::bucket_search::search_request_block_matchers(req.request_hints.as_ref())?;
        let params = storepb_to_params(req.filter.as_ref())
            .map_err(crate::bucket_stores::invalid_argument_error)?;
        let order = storepb_to_ordering(req.ordering);
        let series_limiter = (self.series_limiter_factory)(
            self.metrics.queries_dropped.with_label_values(&["series"]),
        );
        let pins = self
            .block_set
            .filter_pinned(req.start, req.end, &block_matchers);
        let blocks: Vec<Arc<BucketBlock>> = pins.iter().map(|p| Arc::clone(p.block())).collect();
        let mut sets = Vec::new();
        for block in &blocks {
            check_canceled(is_canceled)?;
            let values = block_label_names_with_matchers(
                block.as_ref(),
                &self.postings_strategy,
                &matchers,
                self.max_series_per_batch,
                &series_limiter,
                is_canceled,
            )
            .map_err(|err| format!("block {}: {err}", block.meta.ulid))?;
            sets.push(
                apply_per_block_search_hints(&values, &params, order, req.limit)
                    .map_err(|err| format!("block {}: {err}", block.meta.ulid))?,
            );
        }
        let merged = crate::bucket_search::merge_search_results(sets, order, req.limit);
        let ids: Vec<Ulid> = blocks.iter().map(|b| b.meta.ulid).collect();
        let mut results = VecSearchResultSet::from_slice(merged, Annotations::new());
        let mut batches = Vec::new();
        crate::bucket_search::stream_bucket_search_results(
            is_canceled,
            &mut results,
            &ids,
            |batch| {
                batches.push(batch);
                Ok(())
            },
        )?;
        Ok(batches)
    }

    pub fn search_label_values(
        &self,
        req: &mimir_proto::storepb::SearchLabelValuesRequest,
    ) -> Result<Vec<mimir_proto::storepb::SearchResultBatch>, String> {
        self.search_label_values_cancelable(req, &|| false)
    }

    pub fn search_label_values_cancelable(
        &self,
        req: &mimir_proto::storepb::SearchLabelValuesRequest,
        is_canceled: &CancelFn,
    ) -> Result<Vec<mimir_proto::storepb::SearchResultBatch>, String> {
        let matchers = crate::bucket_stores::matchers_to_tsdb(&req.matchers).map_err(|err| {
            crate::bucket_stores::invalid_argument_error(format!(
                "translate request matchers: {err}"
            ))
        })?;
        let block_matchers =
            crate::bucket_search::search_values_request_block_matchers(req.request_hints.as_ref())?;
        let params = storepb_to_params(req.filter.as_ref())
            .map_err(crate::bucket_stores::invalid_argument_error)?;
        let order = storepb_to_ordering(req.ordering);
        let pins = self
            .block_set
            .filter_pinned(req.start, req.end, &block_matchers);
        let blocks: Vec<Arc<BucketBlock>> = pins.iter().map(|p| Arc::clone(p.block())).collect();
        let mut sets = Vec::new();
        for block in &blocks {
            check_canceled(is_canceled)?;
            let values = block_label_values_cancelable(
                block.as_ref(),
                &self.postings_strategy,
                self.max_series_per_batch,
                &req.label,
                &matchers,
                is_canceled,
            )
            .map_err(|err| format!("block {}: {err}", block.meta.ulid))?;
            sets.push(
                apply_per_block_search_hints(&values, &params, order, req.limit)
                    .map_err(|err| format!("block {}: {err}", block.meta.ulid))?,
            );
        }
        let merged = crate::bucket_search::merge_search_results(sets, order, req.limit);
        let ids: Vec<Ulid> = blocks.iter().map(|b| b.meta.ulid).collect();
        let mut results = VecSearchResultSet::from_slice(merged, Annotations::new());
        let mut batches = Vec::new();
        crate::bucket_search::stream_bucket_search_results(
            is_canceled,
            &mut results,
            &ids,
            |batch| {
                batches.push(batch);
                Ok(())
            },
        )?;
        Ok(batches)
    }

    pub fn label_values(
        &self,
        req: &mimir_proto::storepb::LabelValuesRequest,
    ) -> Result<mimir_proto::storepb::LabelValuesResponse, String> {
        self.label_values_inner(req, None)
    }

    pub fn label_values_with_metadata(
        &self,
        req: &mimir_proto::storepb::LabelValuesRequest,
        request_updated_at_values: &[String],
    ) -> Result<mimir_proto::storepb::LabelValuesResponse, String> {
        self.label_values_inner(req, Some(request_updated_at_values))
    }

    fn label_values_inner(
        &self,
        req: &mimir_proto::storepb::LabelValuesRequest,
        request_updated_at_values: Option<&[String]>,
    ) -> Result<mimir_proto::storepb::LabelValuesResponse, String> {
        let start = std::time::Instant::now();
        let mut stats = QueryStats::default();
        let shared_stats = Arc::new(crate::stats::SafeQueryStats::new());
        let matchers = crate::bucket_stores::matchers_to_tsdb(&req.matchers)
            .map_err(|err| format!("translate request labels matchers: {err}"))?;
        let block_matchers = match req.request_hints.as_ref() {
            Some(hints) => crate::bucket_stores::matchers_to_tsdb(&hints.block_matchers)
                .map_err(|err| format!("translate request hints labels matchers: {err}"))?,
            None => Vec::new(),
        };
        let _bucket_index_version_diff =
            request_updated_at_values.map(|values| self.bucket_index_version_diff_guard(values));

        let pins = self
            .block_set
            .filter_pinned(req.start, req.end, &block_matchers);
        let blocks: Vec<Arc<BucketBlock>> = pins.iter().map(|p| Arc::clone(p.block())).collect();
        let mut hints = mimir_proto::storepb::LabelValuesResponseHints::default();
        for block in &blocks {
            hints.add_queried_block(&block.meta.ulid.to_string());
        }
        stats.blocks_queried = blocks.len();

        let mut values = Vec::new();
        for block in &blocks {
            *stats
                .blocks_queried_by_block_meta
                .entry(crate::stats::new_block_queried_meta(
                    block.meta.thanos.source.clone(),
                    block.meta.compaction.level,
                    block.meta.is_out_of_order(),
                ))
                .or_insert(0) += 1;
            let mut block_values = block_label_values_with_stats(
                block.as_ref(),
                &self.postings_strategy,
                self.max_series_per_batch,
                &req.label,
                &matchers,
                &|| false,
                Arc::clone(&shared_stats),
            )
            .map_err(|err| format!("block {}: {err}", block.meta.ulid))?;
            values.append(&mut block_values);
        }
        values.sort();
        values.dedup();
        if req.limit > 0 {
            values.truncate(req.limit.max(0) as usize);
        }
        stats.streaming_series_ambient_time = start.elapsed();
        stats.merge(&shared_stats.export());
        self.metrics.observe_postings(&stats);
        self.metrics.observe_series(&stats);
        self.metrics.record_postings(&stats);
        self.metrics
            .record_streaming("/gatewaypb.StoreGateway/LabelValues", &stats);
        Ok(mimir_proto::storepb::LabelValuesResponse {
            values,
            warnings: Vec::new(),
            response_hints: Some(hints),
        })
    }
}

pub fn block_label_names(
    block: &BucketBlock,
    strategy: &Arc<dyn PostingsSelectionStrategy>,
) -> Result<Vec<String>, String> {
    let limiter: Arc<dyn SeriesLimiter> = Arc::new(crate::limiter::Limiter::new(
        0,
        crate::must(prometheus::Counter::new("series", "test"), "series metric"),
        None,
    ));
    block_label_names_with_matchers(block, strategy, &[], 0, &limiter, &|| false)
}

pub(crate) fn block_label_names_with_matchers(
    block: &BucketBlock,
    strategy: &Arc<dyn PostingsSelectionStrategy>,
    matchers: &[LabelMatcher],
    series_per_batch: usize,
    series_limiter: &Arc<dyn SeriesLimiter>,
    is_canceled: &CancelFn,
) -> Result<Vec<String>, String> {
    block_label_names_with_matchers_and_stats(
        block,
        strategy,
        matchers,
        series_per_batch,
        series_limiter,
        is_canceled,
        Arc::new(crate::stats::SafeQueryStats::new()),
    )
}

pub(crate) fn block_label_names_with_matchers_and_stats(
    block: &BucketBlock,
    strategy: &Arc<dyn PostingsSelectionStrategy>,
    matchers: &[LabelMatcher],
    series_per_batch: usize,
    series_limiter: &Arc<dyn SeriesLimiter>,
    is_canceled: &CancelFn,
    stats: Arc<crate::stats::SafeQueryStats>,
) -> Result<Vec<String>, String> {
    check_canceled(is_canceled)?;
    if let Some(names) = fetch_cached_label_names(block, matchers) {
        return Ok(names);
    }
    let index = block.index_reader_with_stats(strategy.clone(), stats);
    if matchers.is_empty() {
        let names = index.label_names()?;
        store_cached_label_names(block, matchers, &names);
        return Ok(names);
    }

    let (postings, pending) =
        index.expanded_postings_with_pending_cancelable(matchers, is_canceled)?;
    let mut names = std::collections::BTreeSet::new();
    for_each_series_batch_without_chunks(
        block,
        &index,
        &postings,
        series_per_batch,
        &pending,
        is_canceled,
        &mut |batch| {
            let matched = batch
                .iter()
                .filter(|labels| labels.matches(matchers))
                .collect::<Vec<_>>();
            if !matched.is_empty() {
                series_limiter
                    .reserve(matched.len() as u64)
                    .map_err(|err| err.to_string())?;
            }
            for labels in matched {
                for (name, _) in labels.iter() {
                    names.insert(name.to_string());
                }
            }
            Ok(())
        },
    )?;
    let names: Vec<String> = names.into_iter().collect();
    store_cached_label_names(block, matchers, &names);
    Ok(names)
}

/// Go: fetchCachedLabelNames (snappy-gob `labelNamesCacheEntry`, checked against the matchers key).
fn fetch_cached_label_names(block: &BucketBlock, matchers: &[LabelMatcher]) -> Option<Vec<String>> {
    if crate::bucket_index_reader::matchers_key_is_ambiguous(matchers) {
        return None;
    }
    let key = crate::postings_codec::canonical_label_matchers_key(matchers);
    let (data, ok) =
        block
            .index_cache
            .FetchLabelNames(&(), &block.user_id, block.meta.ulid, key.clone());
    let data = data.filter(|_| ok)?;
    let mut entry = crate::snappy_gob_codec::LabelNamesCacheEntry::default();
    crate::snappy_gob_codec::decode_snappy_gob(&data, &mut entry).ok()?;
    (entry.matchers_key == key).then_some(entry.names)
}

/// Go: storeCachedLabelNames.
fn store_cached_label_names(block: &BucketBlock, matchers: &[LabelMatcher], names: &[String]) {
    if crate::bucket_index_reader::matchers_key_is_ambiguous(matchers) {
        return;
    }
    let entry = crate::snappy_gob_codec::LabelNamesCacheEntry {
        names: names.to_vec(),
        matchers_key: crate::postings_codec::canonical_label_matchers_key(matchers),
    };
    if let Ok(data) = crate::snappy_gob_codec::encode_snappy_gob(&entry) {
        block.index_cache.StoreLabelNames(
            &block.user_id,
            block.meta.ulid,
            entry.matchers_key,
            data,
        );
    }
}

/// Go: fetchCachedLabelValues (snappy-gob `labelValuesCacheEntry`, checked against the label
/// name and the matchers key).
fn fetch_cached_label_values(
    block: &BucketBlock,
    label_name: &str,
    matchers: &[LabelMatcher],
) -> Option<Vec<String>> {
    if crate::bucket_index_reader::matchers_key_is_ambiguous(matchers) {
        return None;
    }
    let key = crate::postings_codec::canonical_label_matchers_key(matchers);
    let (data, ok) = block.index_cache.FetchLabelValues(
        &(),
        &block.user_id,
        block.meta.ulid,
        label_name.to_string(),
        key.clone(),
    );
    let data = data.filter(|_| ok)?;
    let mut entry = crate::snappy_gob_codec::LabelValuesCacheEntry::default();
    crate::snappy_gob_codec::decode_snappy_gob(&data, &mut entry).ok()?;
    (entry.label_name == label_name && entry.matchers_key == key).then_some(entry.values)
}

/// Go: storeCachedLabelValues.
fn store_cached_label_values(
    block: &BucketBlock,
    label_name: &str,
    matchers: &[LabelMatcher],
    values: &[String],
) {
    if crate::bucket_index_reader::matchers_key_is_ambiguous(matchers) {
        return;
    }
    let entry = crate::snappy_gob_codec::LabelValuesCacheEntry {
        values: values.to_vec(),
        label_name: label_name.to_string(),
        matchers_key: crate::postings_codec::canonical_label_matchers_key(matchers),
    };
    if let Ok(data) = crate::snappy_gob_codec::encode_snappy_gob(&entry) {
        block.index_cache.StoreLabelValues(
            &block.user_id,
            block.meta.ulid,
            entry.label_name,
            entry.matchers_key,
            data,
        );
    }
}

/// Go: blockLabelValues. Unlike LabelNames, LabelValues is not subject to the
/// per-query series limiter.
pub fn block_label_values(
    block: &BucketBlock,
    strategy: &Arc<dyn PostingsSelectionStrategy>,
    max_series_per_batch: usize,
    label_name: &str,
    matchers: &[LabelMatcher],
) -> Result<Vec<String>, String> {
    block_label_values_cancelable(
        block,
        strategy,
        max_series_per_batch,
        label_name,
        matchers,
        &|| false,
    )
}

pub fn block_label_values_cancelable(
    block: &BucketBlock,
    strategy: &Arc<dyn PostingsSelectionStrategy>,
    max_series_per_batch: usize,
    label_name: &str,
    matchers: &[LabelMatcher],
    is_canceled: &CancelFn,
) -> Result<Vec<String>, String> {
    block_label_values_with_stats(
        block,
        strategy,
        max_series_per_batch,
        label_name,
        matchers,
        is_canceled,
        Arc::new(crate::stats::SafeQueryStats::new()),
    )
}

pub fn block_label_values_with_stats(
    block: &BucketBlock,
    strategy: &Arc<dyn PostingsSelectionStrategy>,
    max_series_per_batch: usize,
    label_name: &str,
    matchers: &[LabelMatcher],
    is_canceled: &CancelFn,
    stats: Arc<crate::stats::SafeQueryStats>,
) -> Result<Vec<String>, String> {
    check_canceled(is_canceled)?;
    if let Some(values) = fetch_cached_label_values(block, label_name, matchers) {
        return Ok(values);
    }
    if matchers.is_empty() {
        let index = block.index_reader_with_stats(strategy.clone(), stats);
        let values = index.label_values(label_name)?;
        store_cached_label_values(block, label_name, matchers, &values);
        return Ok(values);
    }

    let mut all_values: Vec<PostingListOffset> = Vec::new();
    let mut strategy = strategy.clone();
    if block.has_index_header {
        let probe = block.index_reader_with_stats(strategy.clone(), Arc::clone(&stats));
        let (match_str, is_exact) = exact_match_or_prefix_for_label_name(label_name, matchers);
        all_values = if is_exact {
            match probe.exact_postings_offset(label_name, &match_str)? {
                Some(off) => vec![PostingListOffset {
                    label_value: match_str,
                    off,
                }],
                None => {
                    store_cached_label_values(block, label_name, matchers, &[]);
                    return Ok(Vec::new());
                }
            }
        } else {
            probe.label_values_postings_offsets(label_name, &match_str)?
        };
        drop(probe);
        strategy = Arc::new(LabelValuesStrategy {
            matchers_strategy: strategy,
            all_label_values: all_values.clone(),
        });
    }

    let index = block.index_reader_with_stats(strategy.clone(), stats);
    let (postings, pending) =
        index.expanded_postings_promise_cancelable(matchers, &index.stats, is_canceled)?;
    let prefer_series = !block.has_index_header
        || !pending.is_empty()
        || (postings.len() as i64) * crate::bucket_index_postings::ESTIMATED_SERIES_P99_SIZE
            < crate::bucket_index_postings::postings_lists_total_size(&all_values);

    let values: Vec<String> = if prefer_series {
        let mut values = std::collections::BTreeSet::new();
        for_each_series_batch_without_chunks(
            block,
            &index,
            &postings,
            max_series_per_batch,
            &pending,
            is_canceled,
            &mut |batch| {
                for labels in batch {
                    if !labels.matches(matchers) {
                        continue;
                    }
                    let value = labels.get(label_name);
                    if !value.is_empty() {
                        values.insert(value.to_string());
                    }
                }
                Ok(())
            },
        )?;
        values.into_iter().collect()
    } else {
        let keys_offsets: Vec<crate::bucket_index_reader::LabelPostingOffset> = all_values
            .iter()
            .map(|v| {
                crate::bucket_index_reader::LabelPostingOffset::new(
                    Label::new(label_name, v.label_value.clone()),
                    v.off,
                )
            })
            .collect();
        let fetched = index
            .fetch_postings_index_v2(&keys_offsets, &index.stats)
            .map_err(|err| format!("get postings: {err}"))?;
        let wanted: std::collections::HashSet<u64> = postings.iter().copied().collect();
        // Go wraps an eventual postings-intersection failure with the value
        // being checked. Rust materializes and validates the posting lists in
        // fetch_postings_index_v2(), so the intersection itself is infallible.
        all_values
            .iter()
            .zip(fetched)
            .filter(|(_, refs)| refs.iter().any(|r| wanted.contains(r)))
            .map(|(v, _)| v.label_value.clone())
            .collect()
    };
    store_cached_label_values(block, label_name, matchers, &values);
    Ok(values)
}

/// Go: exactMatchOrPrefixForLabelName.
fn exact_match_or_prefix_for_label_name(
    label_name: &str,
    matchers: &[LabelMatcher],
) -> (String, bool) {
    use mimir_tsdb::matcher::MatchType;
    let mut match_string = String::new();
    for m in matchers {
        if m.name != label_name {
            continue;
        }
        match m.match_type {
            MatchType::Equal if !m.value.is_empty() => return (m.value.clone(), true),
            MatchType::RegexMatch => {
                let prefix = m.prefix();
                if prefix.len() > match_string.len() {
                    match_string = prefix.to_string();
                }
            }
            _ => {}
        }
    }
    (match_string, false)
}

/// Go: labelValuesPostingsStrategy.
struct LabelValuesStrategy {
    matchers_strategy: Arc<dyn PostingsSelectionStrategy>,
    all_label_values: Vec<PostingListOffset>,
}

impl PostingsSelectionStrategy for LabelValuesStrategy {
    fn name(&self) -> String {
        format!("lv-{}", self.matchers_strategy.name())
    }

    fn select_postings(
        &self,
        matchers_groups: &mut [PostingGroup],
    ) -> (Vec<PostingGroup>, Vec<PostingGroup>) {
        use crate::bucket_index_postings::{
            num_series_in_smallest_intersecting_posting_group, posting_groups_total_size,
            postings_lists_total_size, ESTIMATED_SERIES_P99_SIZE,
        };
        let (partial, omitted) = self.matchers_strategy.select_postings(matchers_groups);
        let max_possible_series_size =
            num_series_in_smallest_intersecting_posting_group(&partial) * ESTIMATED_SERIES_P99_SIZE;
        let complete_matchers_size = posting_groups_total_size(matchers_groups);
        let complete_plus_label_values =
            complete_matchers_size + postings_lists_total_size(&self.all_label_values);
        let complete_plus_series = complete_matchers_size + max_possible_series_size;
        let partial_plus_series = posting_groups_total_size(&partial) + max_possible_series_size;
        if complete_plus_series.min(complete_plus_label_values) < partial_plus_series {
            return (matchers_groups.to_vec(), Vec::new());
        }
        (partial, omitted)
    }
}

/// Go: loadingSeriesChunkRefsSetIterator with the `noChunkRefs` strategy over the entire block,
/// including the series-for-postings cache. Series without any chunk are skipped.
fn for_each_series_batch_without_chunks(
    block: &BucketBlock,
    index: &crate::bucket_index_reader::BucketIndexReader,
    postings: &[u64],
    series_per_batch: usize,
    pending: &[LabelMatcher],
    is_canceled: &CancelFn,
    on_batch: &mut dyn FnMut(&[Labels]) -> Result<(), String>,
) -> Result<(), String> {
    for batch in postings.chunks(series_per_batch.max(1)) {
        check_canceled(is_canceled)?;
        let key = mimir_storage::tsdb_blocks::indexcache::CanonicalPostingsKey(batch);
        let mut postings_iter = mimir_tsdb::postings::ListPostings::new(batch.to_vec());
        let encoded =
            crate::postings_codec::diff_varint_snappy_encode(&mut postings_iter, batch.len())
                .map_err(|err| format!("encode postings for series cache key: {err}"))?;
        let mut series = fetch_cached_series_for_postings(block, &key, &encoded);
        if series.is_none() {
            let entries = index.preload_series_entries_arena_with_cancel(batch, is_canceled)?;
            let decoded = index.series_batch_from_entries_arena(batch, &entries)?;
            let loaded: Vec<Labels> = decoded
                .into_iter()
                .filter(|(_, chunks)| !chunks.is_empty())
                .map(|(labels, _)| labels)
                .collect();
            store_cached_series_for_postings(block, &key, &encoded, &loaded);
            series = Some(loaded);
        }
        let series: Vec<Labels> = series
            .unwrap_or_default()
            .into_iter()
            .filter(|labels| {
                pending
                    .iter()
                    .all(|m| labels.matches(std::slice::from_ref(m)))
            })
            .collect();
        if series.is_empty() {
            continue;
        }
        on_batch(&series)?;
    }
    Ok(())
}

/// Go: fetchCachedSeriesForPostings.
fn fetch_cached_series_for_postings(
    block: &BucketBlock,
    key: &str,
    encoded_postings: &[u8],
) -> Option<Vec<Labels>> {
    let (data, ok) = block.index_cache.FetchSeriesForPostings(
        &(),
        &block.user_id,
        block.meta.ulid,
        None,
        key.to_string(),
    );
    let data = data.filter(|_| ok)?;
    decode_cached_series_for_postings(&data, encoded_postings)
}

/// Upper bound for the uncompressed size of a cached series-for-postings entry. The Snappy
/// header is untrusted, so it is checked before anything is allocated for it.
const MAX_CACHED_SERIES_FOR_POSTINGS_BYTES: usize = 64 * 1024 * 1024;

fn decode_cached_series_for_postings(data: &[u8], encoded_postings: &[u8]) -> Option<Vec<Labels>> {
    let decompressed_len = snap::raw::decompress_len(data).ok()?;
    if decompressed_len > MAX_CACHED_SERIES_FOR_POSTINGS_BYTES {
        return None;
    }
    let raw = snap::raw::Decoder::new().decompress_vec(data).ok()?;
    let entry =
        <mimir_proto::storepb::CachedSeries as prost::Message>::decode(raw.as_slice()).ok()?;
    if entry.diff_encoded_postings != encoded_postings {
        return None;
    }
    entry
        .series
        .into_iter()
        .map(|metric| {
            metric
                .labels
                .into_iter()
                .map(|pair| {
                    Some(Label::new(
                        String::from_utf8(pair.name.to_vec()).ok()?,
                        String::from_utf8(pair.value.to_vec()).ok()?,
                    ))
                })
                .collect::<Option<Vec<_>>>()
                .map(Labels::from_labels)
        })
        .collect()
}

/// Go: storeCachedSeriesForPostings.
fn store_cached_series_for_postings(
    block: &BucketBlock,
    key: &str,
    encoded_postings: &[u8],
    series: &[Labels],
) {
    let entry = mimir_proto::storepb::CachedSeries {
        series: series
            .iter()
            .map(|labels| mimir_proto::cortexpb::Metric {
                labels: labels
                    .iter()
                    .map(|(name, value)| mimir_proto::cortexpb::LabelPair::from_strs(name, value))
                    .collect(),
            })
            .collect(),
        diff_encoded_postings: encoded_postings.to_vec(),
    };
    let raw = prost::Message::encode_to_vec(&entry);
    if let Ok(data) = snap::raw::Encoder::new().compress_vec(&raw) {
        block.index_cache.StoreSeriesForPostings(
            &block.user_id,
            block.meta.ulid,
            None,
            key.to_string(),
            data,
        );
    }
}

struct GateDone<'a>(&'a Arc<dyn crate::bucket_stores::Gate>);

impl Drop for GateDone<'_> {
    fn drop(&mut self) {
        self.0.done();
    }
}

pub fn chunks_size(chunks: &[AggrChunk]) -> usize {
    chunks.iter().map(|c| c.raw.data.len()).sum()
}

pub fn encoding_from_chunk_data(encoding: ChunkEncoding) -> i32 {
    match encoding {
        ChunkEncoding::Xor => mimir_proto::storepb::chunk::Encoding::Chunk_XOR as i32,
        ChunkEncoding::Histogram => mimir_proto::storepb::chunk::Encoding::Chunk_Histogram as i32,
        ChunkEncoding::FloatHistogram => {
            mimir_proto::storepb::chunk::Encoding::Chunk_FloatHistogram as i32
        }
        ChunkEncoding::Xor2 => mimir_proto::storepb::chunk::Encoding::Chunk_XOR2 as i32,
        ChunkEncoding::HistogramSt => {
            mimir_proto::storepb::chunk::Encoding::Chunk_HistogramST as i32
        }
        ChunkEncoding::FloatHistogramSt => {
            mimir_proto::storepb::chunk::Encoding::Chunk_FloatHistogramST as i32
        }
    }
}

pub fn raw_chunk_from_data(data: &ChunkData) -> Chunk {
    Chunk {
        r#type: encoding_from_chunk_data(data.encoding),
        data: data.data.clone().into(),
    }
}

#[allow(dead_code)]
fn _labels_used(_: &Label, _: &Registry) {}
#[allow(dead_code)]
fn _raw_posting_group(_: RawPostingGroup, _: PostingGroup, _: QueryStats) {}

#[cfg(test)]
mod cached_series_for_postings_tests {
    use super::*;

    fn entry(postings: &[u8]) -> Vec<u8> {
        let entry = mimir_proto::storepb::CachedSeries {
            series: vec![mimir_proto::cortexpb::Metric {
                labels: vec![mimir_proto::cortexpb::LabelPair::from_strs("a", "b")],
            }],
            diff_encoded_postings: postings.to_vec(),
        };
        snap::raw::Encoder::new()
            .compress_vec(&prost::Message::encode_to_vec(&entry))
            .unwrap()
    }

    #[test]
    fn valid_entry_round_trips() {
        let data = entry(b"postings");
        let series = decode_cached_series_for_postings(&data, b"postings").unwrap();
        assert_eq!(1, series.len());
        assert!(decode_cached_series_for_postings(&data, b"other").is_none());
    }

    #[test]
    fn oversized_snappy_header_is_a_cache_miss_without_allocating() {
        // Snappy preamble: varint(1 GiB) followed by garbage.
        let mut data = vec![0x80, 0x80, 0x80, 0x80, 0x04];
        data.extend_from_slice(&[0u8; 16]);
        assert_eq!(1 << 30, snap::raw::decompress_len(&data).unwrap());
        assert!(decode_cached_series_for_postings(&data, b"postings").is_none());
    }

    #[test]
    fn corrupt_entry_is_a_cache_miss() {
        assert!(decode_cached_series_for_postings(&[0xff; 4], b"postings").is_none());
        assert!(decode_cached_series_for_postings(&[], b"postings").is_none());
    }
}

#[cfg(test)]
mod perf_w2_bucket_tests {
    use super::*;
    use std::time::Instant;

    #[test]
    fn cmp_labels_fast_matches_labels_cmp_exhaustively() {
        let long_name = "l".repeat(300);
        let long_val_a = "v".repeat(260) + "a";
        let long_val_b = "v".repeat(260) + "b";
        let med_val = "m".repeat(140);
        let samples = vec![
            Labels::empty(),
            Labels::from_sorted_slice(&[("a", "1")]),
            Labels::from_sorted_slice(&[("a", "1"), ("b", "2")]),
            Labels::from_sorted_slice(&[("a", "1"), ("b", "20")]),
            Labels::from_sorted_slice(&[("a", "1"), ("ba", "2")]),
            Labels::from_sorted_slice(&[("a", "10")]),
            Labels::from_sorted_slice(&[("a", &med_val)]),
            Labels::from_sorted_slice(&[("a", &long_val_a)]),
            Labels::from_sorted_slice(&[("a", &long_val_b)]),
            Labels::from_sorted_slice(&[(&long_name, "1")]),
            Labels::from_sorted_slice(&[(&long_name, "2")]),
            Labels::from_sorted_slice(&[("__name__", "m"), ("job", "αβγ")]),
            Labels::from_sorted_slice(&[("__name__", "m"), ("job", "αβδ")]),
            Labels::from_sorted_slice(&[("__name__", "m"), ("job", "a"), ("z", "1")]),
        ];
        for a in &samples {
            for b in &samples {
                assert_eq!(
                    cmp_labels_fast(a, b),
                    a.cmp(b),
                    "mismatch comparing {a} vs {b}"
                );
            }
        }
    }

    #[test]
    fn bench_heap_entry_cmp_labels() {
        let mut entries = Vec::with_capacity(2048);
        for i in 0..2048usize {
            let instance = format!("10.0.{}.{}:9090", (i / 256) % 256, i % 256);
            let pod = format!("app-worker-{:04}", i);
            let lset = Labels::from_sorted_slice(&[
                ("__name__", "http_requests_total"),
                ("cluster", "prod-us-east-1a"),
                ("container", "server"),
                ("env", "production"),
                ("handler", "/api/v1/query_range"),
                ("instance", &instance),
                ("job", "mimir-store-gateway"),
                ("method", "POST"),
                ("namespace", "observability-metrics"),
                ("pod", &pod),
                ("service", "store-gateway"),
                ("status", "200"),
            ]);
            entries.push(HeapEntry {
                lset,
                block_idx: i % 8,
                refs: (0, 0),
            });
        }
        // Verify HeapEntry tie-break on block_idx for identical label sets in both directions.
        let tie_lset = entries[0].lset.clone();
        let e_low = HeapEntry {
            lset: tie_lset.clone(),
            block_idx: 2,
            refs: (0, 0),
        };
        let e_high = HeapEntry {
            lset: tie_lset,
            block_idx: 5,
            refs: (0, 0),
        };
        assert_eq!(e_low.cmp(&e_high), std::cmp::Ordering::Less);
        assert_eq!(e_high.cmp(&e_low), std::cmp::Ordering::Greater);
        assert_eq!(e_low.cmp(&e_low), std::cmp::Ordering::Equal);

        let rounds: usize = std::env::var("PERF_W2_BENCH_ROUNDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(1);

        let t0 = Instant::now();
        let mut acc = 0isize;
        for _ in 0..rounds {
            for i in 0..entries.len() {
                // Mix of identical labels and common-prefix differing labels
                let ord_eq = entries[i].cmp(&entries[i]);
                let ord_diff = entries[i].cmp(&entries[(i + 1) % entries.len()]);
                acc += ord_eq as isize + ord_diff as isize;
            }
        }
        let elapsed = t0.elapsed();
        std::hint::black_box(acc);
        let cmps = (rounds * entries.len() * 2) as f64;
        eprintln!(
            "[BENCH heap_entry_cmp] {:.2}ms ({:.2} ns/cmp) rounds={rounds}",
            elapsed.as_secs_f64() * 1000.0,
            elapsed.as_nanos() as f64 / cmps,
        );
    }

    #[test]
    fn chunk_ref_arena_offsets_are_checked_at_u32_boundary() {
        assert_eq!(checked_arena_offset(0).unwrap(), 0);
        assert_eq!(checked_arena_offset(u32::MAX as usize).unwrap(), u32::MAX);
        assert!(checked_arena_offset(u32::MAX as usize + 1).is_err());
        assert!(checked_arena_offset(usize::MAX).is_err());

        let arena = [CompactChunkRef {
            block_idx: 0,
            segment_file: 0,
            seg_file_offset: 0,
            length: 0,
            min_time: 0,
            max_time: 0,
        }];
        assert_eq!(slice_arena(&arena, 0, 1).unwrap().len(), 1);
        assert_eq!(slice_arena(&arena, 1, 0).unwrap().len(), 0);
        assert!(slice_arena(&arena, 0, 2).is_err());
        assert!(slice_arena(&arena, u32::MAX, 1).is_err());
        assert!(slice_arena(&arena, u32::MAX, 2).is_err());
        assert!(slice_arena(&arena, u32::MAX, u32::MAX).is_err());
    }

    #[test]
    fn compact_chunk_ref_matches_series_chunk_ref_clamping_and_stats() {
        use mimir_tsdb::chunks_block::ChunkMeta;

        let metas = vec![
            ChunkMeta {
                ref_id: crate::series_refs::chunk_ref(1, 100),
                min_time: 10,
                max_time: 20,
                chunk: None,
            },
            ChunkMeta {
                ref_id: crate::series_refs::chunk_ref(1, 350),
                min_time: 21,
                max_time: 30,
                chunk: None,
            },
            ChunkMeta {
                ref_id: crate::series_refs::chunk_ref(2, 50),
                min_time: 31,
                max_time: 40,
                chunk: None,
            },
        ];
        let mut s_compact = QueryStats::default();
        let mut s_ref = QueryStats::default();
        let mut compact_arena = Vec::new();
        let compact_range = CompactChunkRef::append_from_metas(
            &metas,
            0,
            10,
            40,
            &mut s_compact,
            &mut compact_arena,
        )
        .unwrap();
        let mut compact = compact_arena.clone();
        let mut legacy =
            crate::series_refs::metas_to_chunk_refs(&metas, Ulid::new(), 10, 40, &mut s_ref);
        assert_eq!(
            s_compact.chunks_inferred_size_count,
            s_ref.chunks_inferred_size_count
        );
        assert_eq!(
            s_compact.chunks_fallback_size_count,
            s_ref.chunks_fallback_size_count
        );
        assert_eq!(compact_range.1 as usize, legacy.len());
        assert_eq!(compact.len(), legacy.len());
        for (c, l) in compact.iter().zip(legacy.iter()) {
            assert_eq!(c.segment_file, l.segmentFile);
            assert_eq!(c.seg_file_offset, l.segFileOffset);
            assert_eq!(c.length, l.length);
            assert_eq!(c.min_time, l.minTime);
            assert_eq!(c.max_time, l.maxTime);
        }

        // Edge cases for clamp_last_length: cross-segment, backwards offset, equal offset, tighter offset.
        for next_ref in [
            crate::series_refs::chunk_ref(3, 80), // different segment
            crate::series_refs::chunk_ref(2, 10), // backwards offset
            crate::series_refs::chunk_ref(2, 50), // equal offset
            crate::series_refs::chunk_ref(2, 90), // tighter positive diff
        ] {
            let next_metas = vec![ChunkMeta {
                ref_id: next_ref,
                min_time: 41,
                max_time: 50,
                chunk: None,
            }];
            let mut c_clone = compact.clone();
            let mut l_clone = legacy.clone();
            CompactChunkRef::clamp_last_length(&mut c_clone, &next_metas);
            crate::series_refs::clamp_last_chunk_length(&mut l_clone, &next_metas);
            assert_eq!(
                c_clone.last().unwrap().length,
                l_clone.last().unwrap().length
            );
        }
        // Final tighter clamp check on original vectors
        let tighten = vec![ChunkMeta {
            ref_id: crate::series_refs::chunk_ref(2, 90),
            min_time: 41,
            max_time: 50,
            chunk: None,
        }];
        CompactChunkRef::clamp_last_length(&mut compact, &tighten);
        crate::series_refs::clamp_last_chunk_length(&mut legacy, &tighten);
        assert_eq!(compact.last().unwrap().length, 40);
        assert_eq!(legacy.last().unwrap().length, 40);
    }
}

#[cfg(test)]
mod perf_w5c_load_series_bench {
    use super::*;

    fn median_ms(mut samples: Vec<f64>) -> f64 {
        samples.sort_by(|a, b| a.partial_cmp(b).unwrap());
        samples[samples.len() / 2]
    }

    fn test_meta(id: Ulid) -> BlockMeta {
        BlockMeta {
            ulid: id,
            min_time: 0,
            max_time: 10_000,
            stats: Default::default(),
            compaction: Default::default(),
            version: 1,
            out_of_order: false,
            thanos: mimir_storage::shipper::ThanosMeta {
                version: 1,
                labels: Default::default(),
                source: mimir_storage::shipper::SourceType::Test,
                segment_files: vec!["000001".to_string()],
                ..Default::default()
            },
        }
    }

    fn build_index(series: usize) -> (Ulid, Vec<u8>, BlockMeta) {
        let dir = tempfile::tempdir().unwrap();
        let id = Ulid::from_parts(42, 42);
        let path = dir.path().join("index");
        let mut writer = mimir_tsdb::index::IndexWriter::new(&path).unwrap();
        let mut all_labels = Vec::with_capacity(series);
        for i in 0..series {
            all_labels.push(Labels::from_pairs([
                ("__name__", "metric"),
                ("cluster", "prod-eu-west-1"),
                ("container", "app"),
                (
                    "instance",
                    format!("10.0.{}.{}:9100", i / 250, i % 250).as_str(),
                ),
                ("job", "kubernetes-pods"),
                ("namespace", "mimir-prod"),
                ("node", format!("node-{}", i % 97).as_str()),
                ("pod", format!("app-{i:05}-abcde").as_str()),
                ("version", "v1.2.3"),
                ("zone", ["a", "b", "c"][i % 3]),
            ]));
        }
        all_labels.sort();
        let mut symbols: Vec<String> = all_labels
            .iter()
            .flat_map(|l| l.iter().flat_map(|(n, v)| [n.to_string(), v.to_string()]))
            .collect();
        symbols.sort();
        symbols.dedup();
        for symbol in symbols {
            writer.add_symbol(&symbol).unwrap();
        }
        for (i, labels) in all_labels.iter().enumerate() {
            writer
                .add_series(
                    i as u64,
                    labels,
                    &[mimir_tsdb::chunks_block::ChunkMeta {
                        ref_id: 8 + i as u64,
                        min_time: 0,
                        max_time: 100,
                        chunk: None,
                    }],
                )
                .unwrap();
        }
        writer.close().unwrap();
        let index = std::fs::read(path).unwrap();
        (id, index, test_meta(id))
    }

    fn build_index_custom(
        series: &[(Labels, Vec<mimir_tsdb::chunks_block::ChunkMeta>)],
    ) -> (Ulid, Vec<u8>, BlockMeta) {
        let dir = tempfile::tempdir().unwrap();
        let id = Ulid::from_parts(7, 7);
        let path = dir.path().join("index");
        let mut writer = mimir_tsdb::index::IndexWriter::new(&path).unwrap();
        let mut sorted: Vec<&(Labels, Vec<mimir_tsdb::chunks_block::ChunkMeta>)> =
            series.iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        let mut symbols: Vec<String> = sorted
            .iter()
            .flat_map(|(l, _)| l.iter().flat_map(|(n, v)| [n.to_string(), v.to_string()]))
            .collect();
        symbols.sort();
        symbols.dedup();
        for symbol in symbols {
            writer.add_symbol(&symbol).unwrap();
        }
        for (i, (labels, metas)) in sorted.iter().enumerate() {
            // IndexWriter requires chunk refs to be non-decreasing in series order.
            let mut metas = (*metas).clone();
            for (chunk_idx, meta) in metas.iter_mut().enumerate() {
                meta.ref_id = 8 + (i as u64) * 4 + chunk_idx as u64;
            }
            writer.add_series(i as u64, labels, &metas).unwrap();
        }
        writer.close().unwrap();
        let index = std::fs::read(path).unwrap();
        (id, index, test_meta(id))
    }

    fn make_block_with_cache(
        id: Ulid,
        index: Vec<u8>,
        meta: BlockMeta,
        cache: Arc<dyn IndexCache>,
    ) -> Arc<BucketBlock> {
        let mut objects = HashMap::new();
        objects.insert(format!("{id}/index"), index.clone());
        objects.insert(format!("{id}/chunks/000001"), Vec::new());
        Arc::new(BucketBlock::new(
            "bench-user".to_string(),
            meta,
            Arc::new(crate::bucket::ObjectBucketReader::new(objects)),
            "unused".to_string(),
            cache,
            Arc::new(crate::bucket_index_reader::IndexBytesHeaderReader::new(index).unwrap()),
            crate::partitioner::new_gap_based_partitioners(1, 1, 1, None),
        ))
    }

    fn make_block(id: Ulid, index: Vec<u8>, meta: BlockMeta) -> Arc<BucketBlock> {
        make_block_with_cache(id, index, meta, crate::bucket::new_noop_index_cache())
    }

    fn run_all(
        block: &BucketBlock,
        index: &crate::bucket_index_reader::BucketIndexReader,
        hasher: Option<&crate::series_refs::cachedSeriesHasher>,
        postings: &[u64],
        pending: &[LabelMatcher],
        ctx: &LoadCtx<'_>,
        shard: Option<&mimir_storage::sharding::ShardSelector>,
    ) -> usize {
        let mut offset = 0usize;
        let mut total = 0usize;
        while offset < postings.len() {
            let batch = load_series_batch(
                block,
                index,
                hasher,
                postings,
                pending,
                offset,
                0,
                ctx,
                false,
                &|| false,
            )
            .unwrap();
            total += batch.series.len();
            if batch.next_offset == offset {
                break;
            }
            offset = batch.next_offset;
        }
        std::hint::black_box((total, shard));
        total
    }

    /// Selects only the metric-name group so every other matcher stays pending.
    #[derive(Clone)]
    struct SelectNameOnly;

    impl PostingsSelectionStrategy for SelectNameOnly {
        fn name(&self) -> String {
            "select-name-only".to_string()
        }

        fn select_postings(
            &self,
            groups: &mut [PostingGroup],
        ) -> (Vec<PostingGroup>, Vec<PostingGroup>) {
            let mut selected = Vec::new();
            let mut omitted = Vec::new();
            for group in groups.iter() {
                if group.keys.iter().any(|k| k.name == "__name__") {
                    selected.push(group.clone());
                } else {
                    omitted.push(group.clone());
                }
            }
            (selected, omitted)
        }
    }

    fn labels_of(pairs: &[(&str, &str)]) -> Labels {
        Labels::from_pairs(pairs.iter().map(|(n, v)| (*n, *v)))
    }

    fn chunk_meta(
        segment_file: u32,
        min_time: i64,
        max_time: i64,
    ) -> mimir_tsdb::chunks_block::ChunkMeta {
        mimir_tsdb::chunks_block::ChunkMeta {
            ref_id: crate::series_refs::chunk_ref(segment_file, 8),
            min_time,
            max_time,
            chunk: None,
        }
    }

    fn label_strings(labels: &Labels) -> Vec<(String, String)> {
        labels
            .iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn load_series_batch_filters_out_of_window_cached_owned_series_and_keeps_accounting() {
        let b = labels_of(&[("__name__", "metric"), ("instance", "b")]);
        let shard_index = (b.stable_hash() & 1) ^ 1;
        let mut suffix = 0usize;
        let mut pick = |prefix: &str| loop {
            let labels = labels_of(&[
                ("__name__", "metric"),
                ("instance", &format!("{prefix}{suffix}")),
            ]);
            suffix += 1;
            if labels.stable_hash() & 1 == shard_index {
                return labels;
            }
        };
        let a = pick("a");
        let c = pick("c");
        let series = vec![
            (a.clone(), vec![chunk_meta(1, 500, 600)]),
            (b.clone(), vec![chunk_meta(2, 0, 100)]),
            (c.clone(), vec![chunk_meta(3, 0, 100)]),
        ];
        let (id, index, meta) = build_index_custom(&series);
        let block = make_block(id, index, meta);
        let strategy: Arc<dyn PostingsSelectionStrategy> =
            Arc::new(crate::bucket_index_postings::WorstCaseFetchedDataStrategy {
                posting_list_actual_size_factor: 1.0,
            });
        let index_reader = block.index_reader(strategy);
        let matchers =
            vec![
                LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, "__name__", "metric")
                    .unwrap(),
            ];
        let (postings, pending) = index_reader
            .expanded_postings_with_pending(&matchers)
            .unwrap();
        assert_eq!(postings.len(), 3);

        let shard = mimir_storage::sharding::ShardSelector::new(shard_index, 2);
        let hasher = crate::series_refs::cachedSeriesHasher::with_capacity(1024);
        let mut warm_stats = QueryStats::default();
        for (&id, labels) in postings.iter().zip([&a, &b, &c]) {
            if labels != &b {
                use crate::series_refs::seriesHasher as _;
                hasher.Hash(id, labels, &mut warm_stats);
            }
        }
        assert_eq!(warm_stats.series_hash_cache_hits, 0);
        assert_eq!(warm_stats.series_hash_cache_requests, 2);

        let run = |request_stats: &Arc<crate::stats::SafeQueryStats>| {
            let ctx = LoadCtx {
                min_time: 0,
                max_time: 100,
                matchers: &matchers,
                shard: Some(&shard),
                batch_limit: 10,
                request_stats,
            };
            load_series_batch(
                &block,
                &index_reader,
                Some(&hasher),
                &postings,
                &pending,
                0,
                0,
                &ctx,
                false,
                &|| false,
            )
            .unwrap()
        };

        let first_stats = Arc::new(crate::stats::SafeQueryStats::new());
        let first = run(&first_stats);
        assert_eq!(
            first
                .series
                .iter()
                .map(|(labels, _)| label_strings(labels))
                .collect::<Vec<_>>(),
            vec![label_strings(&c)]
        );
        let first_stats = first_stats.export();
        assert_eq!(first_stats.series_hash_cache_requests, 5);
        assert_eq!(first_stats.series_hash_cache_hits, 3);

        let second_stats = Arc::new(crate::stats::SafeQueryStats::new());
        let second = run(&second_stats);
        assert_eq!(
            second
                .series
                .iter()
                .map(|(labels, _)| label_strings(labels))
                .collect::<Vec<_>>(),
            vec![label_strings(&c)]
        );
        let second_stats = second_stats.export();
        assert_eq!(second_stats.series_hash_cache_requests, 4);
        assert_eq!(second_stats.series_hash_cache_hits, 4);
        assert_eq!(first.series.len(), second.series.len());
    }

    fn assert_pending_matcher_filters_cached_and_uncached(
        block: &BucketBlock,
        strategy: Arc<dyn PostingsSelectionStrategy>,
    ) {
        let index_reader = block.index_reader(strategy);
        let matchers = vec![
            LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, "__name__", "metric").unwrap(),
            LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, "job", "keep").unwrap(),
        ];
        let (postings, pending, from_cache) = index_reader
            .expanded_postings_with_pending_cancelable_inner(&matchers, &|| false)
            .unwrap();
        assert!(!from_cache);
        assert_eq!(pending.len(), 1);
        let load = |reader: &crate::bucket_index_reader::BucketIndexReader,
                    postings: &[u64],
                    pending: &[LabelMatcher],
                    from_cache: bool| {
            let stats = Arc::new(crate::stats::SafeQueryStats::new());
            let ctx = LoadCtx {
                min_time: 0,
                max_time: 100,
                matchers: &matchers,
                shard: None,
                batch_limit: 10,
                request_stats: &stats,
            };
            let batch = load_series_batch(
                block,
                reader,
                None,
                postings,
                pending,
                0,
                0,
                &ctx,
                from_cache,
                &|| false,
            )
            .unwrap();
            batch
                .series
                .iter()
                .map(|(labels, _)| label_strings(labels))
                .collect::<Vec<_>>()
        };
        let expected = vec![label_strings(&labels_of(&[
            ("__name__", "metric"),
            ("instance", "a"),
            ("job", "keep"),
        ]))];
        assert_eq!(load(&index_reader, &postings, &pending, false), expected);

        // Second expansion is served from the shared cache (same key) with the same pending
        // matcher, and must return exactly the same series.
        let (cached_postings, cached_pending, from_cache) = index_reader
            .expanded_postings_with_pending_cancelable_inner(&matchers, &|| false)
            .unwrap();
        assert!(from_cache);
        assert_eq!(cached_pending, pending);
        assert_eq!(
            load(&index_reader, &cached_postings, &cached_pending, true),
            expected
        );
    }

    #[test]
    fn cursor_refs_survive_multi_batch_refill() {
        let series = vec![
            (
                labels_of(&[("__name__", "metric"), ("instance", "a")]),
                vec![chunk_meta(1, 0, 10)],
            ),
            (
                labels_of(&[("__name__", "metric"), ("instance", "b")]),
                vec![chunk_meta(2, 10, 20)],
            ),
        ];
        let (id, index, meta) = build_index_custom(&series);
        let block = make_block(id, index, meta);
        let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(SelectNameOnly);
        let matchers =
            vec![
                LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, "__name__", "metric")
                    .unwrap(),
            ];
        let mut cursor = BlockSeriesCursor {
            block_idx: 0,
            block: &block,
            index: block.index_reader(strategy),
            hasher: None,
            postings: Vec::new(),
            postings_len: 0,
            pending: Vec::new(),
            from_cache: false,
            next_offset: 0,
            batch: Vec::new(),
            batch_pos: 0,
            refs: Vec::new(),
        };
        let stats = Arc::new(crate::stats::SafeQueryStats::new());
        let ctx = LoadCtx {
            min_time: 0,
            max_time: 100,
            matchers: &matchers,
            shard: None,
            batch_limit: 1,
            request_stats: &stats,
        };
        let (postings, pending) = cursor
            .index
            .expanded_postings_with_pending(&matchers)
            .unwrap();
        assert_eq!(postings.len(), 2);
        let first = load_series_batch(
            &block,
            &cursor.index,
            None,
            &postings[..1],
            &pending,
            0,
            0,
            &ctx,
            false,
            &|| false,
        )
        .unwrap();
        let second = load_series_batch(
            &block,
            &cursor.index,
            None,
            &postings[1..],
            &pending,
            0,
            0,
            &ctx,
            false,
            &|| false,
        )
        .unwrap();

        let refs_first = first.refs.clone();
        let refs_second = second.refs.clone();
        assert_eq!(first.series[0].1, (0, 1));
        assert_eq!(second.series[0].1, (0, 1));
        let key = |refs: &[CompactChunkRef]| {
            refs.iter()
                .map(|r| (r.block_idx, r.segment_file, r.seg_file_offset, r.length))
                .collect::<Vec<_>>()
        };
        assert_ne!(key(&refs_first), key(&refs_second));

        cursor.apply(first);
        let mut heap = std::collections::BinaryHeap::new();
        cursor.push_front(&mut heap);
        let Some(std::cmp::Reverse(entry)) = heap.pop() else {
            panic!("first batch must have one series");
        };
        let held = HeldRefs::cursor(entry.refs);
        let mut stable = Vec::new();
        let held = snapshot_held(std::slice::from_ref(&cursor), 0, held, &mut stable).unwrap();
        assert!(held.stable);

        // refill_cursors replaces the batch arena; stable refs must keep pointing at the
        // first batch while cursor-owned refs would now resolve to the new arena.
        cursor.apply(second);
        let mut cursors = [cursor];
        assert_eq!(
            key(held_refs(&cursors, &stable, 0, held).unwrap()),
            key(&refs_first)
        );
        let cursor_owned = HeldRefs::cursor((0, 1));
        assert_eq!(
            key(held_refs(&cursors, &stable, 0, cursor_owned).unwrap()),
            key(&refs_second)
        );
        assert_eq!(key(&cursors[0].refs), key(&refs_second));
        cursors[0].refs.clear();
    }

    #[test]
    fn load_series_batch_applies_pending_matcher_with_index_header_and_full_index() {
        let series = vec![
            (
                labels_of(&[("__name__", "metric"), ("instance", "a"), ("job", "keep")]),
                vec![chunk_meta(1, 0, 100)],
            ),
            (
                labels_of(&[("__name__", "metric"), ("instance", "b"), ("job", "drop")]),
                vec![chunk_meta(2, 0, 100)],
            ),
            (
                labels_of(&[("__name__", "other"), ("instance", "c"), ("job", "keep")]),
                vec![chunk_meta(3, 0, 100)],
            ),
        ];
        let (id, index, meta) = build_index_custom(&series);
        let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(SelectNameOnly);
        let block = make_block_with_cache(
            id,
            index.clone(),
            meta.clone(),
            crate::bucket::new_in_memory_index_cache(),
        );
        assert!(block.has_index_header);
        assert_pending_matcher_filters_cached_and_uncached(&block, strategy.clone());

        let mut full_index_block =
            make_block_with_cache(id, index, meta, crate::bucket::new_in_memory_index_cache());
        Arc::get_mut(&mut full_index_block)
            .unwrap()
            .has_index_header = false;
        assert_pending_matcher_filters_cached_and_uncached(&full_index_block, strategy);
    }

    #[test]
    fn go_written_e2_equality_key_does_not_leak_into_regex_query() {
        let eq_labels = labels_of(&[("__name__", "metric"), ("env", "~prod")]);
        let prod_labels = labels_of(&[("__name__", "metric"), ("env", "prod")]);
        let series = vec![
            (eq_labels.clone(), vec![chunk_meta(1, 0, 100)]),
            (prod_labels.clone(), vec![chunk_meta(2, 0, 100)]),
        ];
        let (id, index, meta) = build_index_custom(&series);
        let block =
            make_block_with_cache(id, index, meta, crate::bucket::new_in_memory_index_cache());
        let strategy: Arc<dyn PostingsSelectionStrategy> =
            Arc::new(crate::bucket_index_postings::WorstCaseFetchedDataStrategy {
                posting_list_actual_size_factor: 1.0,
            });
        let index_reader = block.index_reader(strategy.clone());
        let load = |reader: &crate::bucket_index_reader::BucketIndexReader,
                    matchers: &[LabelMatcher],
                    refs: &[u64],
                    pending: &[LabelMatcher],
                    from_cache: bool| {
            let stats = Arc::new(crate::stats::SafeQueryStats::new());
            let ctx = LoadCtx {
                min_time: 0,
                max_time: 100,
                matchers,
                shard: None,
                batch_limit: 10,
                request_stats: &stats,
            };
            load_series_batch(
                &block,
                reader,
                None,
                refs,
                pending,
                0,
                0,
                &ctx,
                from_cache,
                &|| false,
            )
            .unwrap()
            .series
            .iter()
            .map(|(labels, _)| label_strings(labels))
            .collect::<Vec<_>>()
        };

        // Go's unescaped E2 key for env="~prod" is identical to the key for env=~"prod".
        // Simulate a Go-written cache entry: refs for env="~prod" stored under that key.
        let eq_matcher =
            LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, "env", "~prod").unwrap();
        let eq_refs = index_reader.expanded_postings(&[eq_matcher]).unwrap();
        assert_eq!(eq_refs.len(), 1);
        let go_key = format!("env=~prod{}", '\0');
        let mut postings_iter = mimir_tsdb::postings::ListPostings::new(eq_refs.clone());
        let pending: Vec<LabelMatcher> = Vec::new();
        let data = crate::postings_codec::diff_varint_snappy_with_matchers_encode(
            &mut postings_iter,
            eq_refs.len(),
            &go_key,
            &pending,
        )
        .unwrap();
        let fresh_reader = block.index_reader(strategy);
        block.index_cache.StoreExpandedPostings(
            &block.user_id,
            block.meta.ulid,
            go_key.clone(),
            "worst-case1.0".to_string(),
            data,
        );

        // The regex matcher uses the typed namespace, so it must miss the colliding Go E2
        // entry, expand cold, and return exactly env="prod".
        let regex_matchers =
            vec![
                LabelMatcher::new(mimir_tsdb::matcher::MatchType::RegexMatch, "env", "prod")
                    .unwrap(),
            ];
        let (refs, pending, from_cache) = fresh_reader
            .expanded_postings_with_pending_cancelable_inner(&regex_matchers, &|| false)
            .unwrap();
        assert!(!from_cache);
        assert!(pending.is_empty());
        assert_eq!(
            load(&fresh_reader, &regex_matchers, &refs, &pending, from_cache),
            vec![label_strings(&prod_labels)]
        );

        // The second regex query hits the typed cache and still returns exactly env="prod".
        let (refs, pending, from_cache) = fresh_reader
            .expanded_postings_with_pending_cancelable_inner(&regex_matchers, &|| false)
            .unwrap();
        assert!(from_cache);
        assert!(pending.is_empty());
        assert_eq!(
            load(&fresh_reader, &regex_matchers, &refs, &pending, from_cache),
            vec![label_strings(&prod_labels)]
        );

        // Pure equality matchers keep Go's shared E2 key and strategy name.
        let equality_matchers =
            vec![LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, "env", "prod").unwrap()];
        let first = fresh_reader
            .expanded_postings_with_pending_cancelable_inner(&equality_matchers, &|| false)
            .unwrap();
        assert!(!first.2);
        let shared_key = crate::postings_codec::canonical_label_matchers_key(&[
            mimir_storage::tsdb_blocks::indexcache::LabelMatcher::new(
                mimir_storage::tsdb_blocks::indexcache::MatchType::Equal,
                "env",
                "prod",
            ),
        ]);
        let (data, hit) = block.index_cache.FetchExpandedPostings(
            &(),
            &block.user_id,
            block.meta.ulid,
            shared_key,
            "worst-case1.0".to_string(),
        );
        assert!(
            hit && data.is_some(),
            "pure equality must use Go's E2 entry"
        );
        let (refs, pending, from_cache) = fresh_reader
            .expanded_postings_with_pending_cancelable_inner(&equality_matchers, &|| false)
            .unwrap();
        assert!(from_cache);
        assert_eq!(
            load(
                &fresh_reader,
                &equality_matchers,
                &refs,
                &pending,
                from_cache
            ),
            vec![label_strings(&prod_labels)]
        );
        assert_eq!(eq_labels.get("env"), "~prod");
    }

    #[test]
    fn perf_w5c_load_series_batch_40k() {
        if std::env::var("PERF_W5C_BENCH").is_err() {
            return;
        }
        let rounds = std::env::var("PERF_W5C_ROUNDS")
            .ok()
            .and_then(|v| v.parse().ok())
            .filter(|&v| v > 0)
            .unwrap_or(9);
        let series_count = 40_000;
        let (id, index, meta) = build_index(series_count);
        let block = make_block(id, index, meta);
        let strategy: Arc<dyn PostingsSelectionStrategy> =
            Arc::new(crate::bucket_index_postings::WorstCaseFetchedDataStrategy {
                posting_list_actual_size_factor: 1.0,
            });
        let index_reader = block.index_reader(strategy);
        let matcher =
            LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, "__name__", "metric").unwrap();
        let (postings, pending) = index_reader
            .expanded_postings_with_pending(std::slice::from_ref(&matcher))
            .unwrap();
        assert_eq!(series_count, postings.len());

        let stats = Arc::new(crate::stats::SafeQueryStats::new());
        let matchers =
            vec![
                LabelMatcher::new(mimir_tsdb::matcher::MatchType::Equal, "__name__", "metric")
                    .unwrap(),
            ];
        let unsharded_ctx = LoadCtx {
            min_time: 0,
            max_time: 10_000,
            matchers: &matchers,
            shard: None,
            batch_limit: series_count,
            request_stats: &stats,
        };
        let first = run_all(
            &block,
            &index_reader,
            None,
            &postings,
            &pending,
            &unsharded_ctx,
            None,
        );
        assert_eq!(series_count, first);
        let mut unsharded = Vec::with_capacity(rounds);
        for _ in 0..rounds {
            let start = std::time::Instant::now();
            let got = run_all(
                &block,
                &index_reader,
                None,
                &postings,
                &pending,
                &unsharded_ctx,
                None,
            );
            assert_eq!(series_count, got);
            unsharded.push(start.elapsed().as_secs_f64() * 1e3);
        }

        let shard = mimir_storage::sharding::ShardSelector::new(0, 16);
        // 40k entries must all fit in one generation so the warm run is a 100% prefilter hit.
        let cache_bytes = 16 * 1024 * 1024;
        assert!(
            cache_bytes
                >= series_count
                    * crate::hashcache::APPROX_BYTES_PER_ENTRY as usize
                    * crate::hashcache::NUM_GENERATIONS
        );
        let hasher = crate::series_refs::cachedSeriesHasher::with_capacity(cache_bytes);
        let sharded_ctx = LoadCtx {
            min_time: 0,
            max_time: 10_000,
            matchers: &matchers,
            shard: Some(&shard),
            batch_limit: series_count,
            request_stats: &stats,
        };
        let cold_start = std::time::Instant::now();
        let cold_count = run_all(
            &block,
            &index_reader,
            Some(&hasher),
            &postings,
            &pending,
            &sharded_ctx,
            Some(&shard),
        );
        let cold_ms = cold_start.elapsed().as_secs_f64() * 1e3;
        assert!(cold_count > 0 && cold_count < series_count);

        let mut prefilter_stats = QueryStats::default();
        let mut prefilter_postings = postings.clone();
        let mut known_owned = Vec::new();
        crate::series_refs::filter_postings_by_cached_shard_hash_in_place_with_known_owned(
            &mut prefilter_postings,
            &shard,
            &hasher,
            &mut prefilter_stats,
            &mut known_owned,
        );
        assert_eq!(prefilter_stats.series_hash_cache_requests, series_count);
        assert_eq!(prefilter_stats.series_hash_cache_hits, series_count);
        assert_eq!(known_owned.len(), cold_count);
        assert!(known_owned.iter().all(|&known| known));

        let mut sharded = Vec::with_capacity(rounds);
        for _ in 0..rounds {
            let start = std::time::Instant::now();
            let got = run_all(
                &block,
                &index_reader,
                Some(&hasher),
                &postings,
                &pending,
                &sharded_ctx,
                Some(&shard),
            );
            assert_eq!(cold_count, got);
            sharded.push(start.elapsed().as_secs_f64() * 1e3);
        }
        println!(
            "[BENCH load_series_batch 40k] unsharded_median={:.3}ms shard1of16_cold={:.3}ms shard1of16_warm_median={:.3}ms shard_series={cold_count}",
            median_ms(unsharded),
            cold_ms,
            median_ms(sharded),
        );
    }
}

#[cfg(test)]
#[path = "bucket_merge_w8_sg3_tests.rs"]
mod bucket_merge_w8_sg3_tests;

#[cfg(test)]
#[path = "bucket_version_diff_tests.rs"]
mod bucket_version_diff_tests;
