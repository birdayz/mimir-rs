//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_index_reader.go

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use bytes::Bytes;
use mimir_storage::indexheader::index::{PostingListOffset, Range};
use mimir_storage::indexheader::{
    IndexHeaderError, LabelFilter, Reader as IndexHeaderReader, SymbolsReader,
};
use mimir_storage::tsdb_blocks::indexcache::{
    Label as CacheLabel, LabelMatchersKey, SeriesForRefArena, SeriesRef,
};
use mimir_tsdb::chunks_block::ChunkMeta;
use mimir_tsdb::encoding::Decbuf;
use mimir_tsdb::index::IndexReader;
use mimir_tsdb::labels::{BatchLabelsBuilder, EncodedLabelStrings, Label, Labels};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use mimir_tsdb::postings::{ListPostings, PostingsSource};

use crate::bucket::{check_canceled, BucketBlock, CancelFn, ExpandedPostingsPromise};
use crate::bucket_index_postings::{
    all_postings_key, to_raw_posting_group, PostingGroup, PostingsSelectionStrategy,
    RawPostingGroup,
};
use crate::stats::{QueryStats, SafeQueryStats};

#[allow(non_camel_case_types)]
pub type bucketIndexLoadedSeries = BucketIndexLoadedSeries;
#[allow(non_camel_case_types)]
pub type labelPostingOffset = LabelPostingOffset;

const SERIES_BYTE_ALIGN: u64 = 16;
/// Go `tsdb.MaxSeriesSize`: estimated worst case for a series size in the index.
const MAX_SERIES_SIZE: u64 = 17 * 1024;
const MAX_VARINT_LEN64: u64 = 10;

/// Runs `work` over `items` through the shared bounded worker pool, checking `is_canceled`
/// before every item. `work` receives a probe that also trips once a sibling part failed.
/// Results come back in item order; the first error wins.
fn run_parts<I: Sync, T: Send + Sync>(
    items: &[I],
    is_canceled: &CancelFn,
    work: &(dyn Fn(&I, &CancelFn) -> Result<T, String> + Sync),
) -> Result<Vec<T>, String> {
    crate::runtime::run_bounded_parallel(items, is_canceled, |item, stop| work(item, stop))
}

const EMPTY_SLOT: u32 = u32::MAX;
/// Initial table for a thread without a spare: 4096 slots * 8 bytes = 32 KiB.
const SYMBOL_TABLE_INITIAL_SLOTS: usize = 4096;
/// Tables larger than 65,536 slots (512 KiB) are freed instead of kept as the thread's spare.
const SYMBOL_TABLE_MAX_SPARE_SLOTS: usize = 65_536;

thread_local! {
    /// All-empty slot array left by the last dropped `SymbolTable` on this thread, so steady
    /// state batches neither allocate nor fill a table.
    static SPARE_SYMBOL_SLOTS: RefCell<Vec<[u32; 2]>> = const { RefCell::new(Vec::new()) };
}

/// Symbol offset -> index into the sorted unique offsets of one batch, as an open-addressing
/// table of `[offset, index]` slots (O(1) probes instead of a binary search per label). The
/// table doubles at 50% load; on drop it clears only the slots it used and becomes the
/// thread's spare.
#[derive(Debug)]
struct SymbolTable {
    slots: Vec<[u32; 2]>,
    mask: usize,
    shift: u32,
    offsets: Vec<u32>,
    slot_indices: Vec<u32>,
    tmp_to_rank: Vec<u32>,
}

impl SymbolTable {
    fn empty() -> Self {
        Self {
            slots: Vec::new(),
            mask: 0,
            shift: 32,
            offsets: Vec::new(),
            slot_indices: Vec::new(),
            tmp_to_rank: Vec::new(),
        }
    }

    fn from_slots(slots: Vec<[u32; 2]>) -> Self {
        let cap = slots.len();
        Self {
            slots,
            mask: cap - 1,
            shift: 32 - cap.trailing_zeros(),
            offsets: Vec::new(),
            slot_indices: Vec::new(),
            tmp_to_rank: Vec::new(),
        }
    }

    /// The thread's spare if it holds at least `cap` slots, else a fresh table of `cap`.
    fn with_capacity(cap: usize) -> Self {
        let spare = SPARE_SYMBOL_SLOTS
            .try_with(|spare| std::mem::take(&mut *spare.borrow_mut()))
            .unwrap_or_default();
        if spare.len() >= cap {
            return Self::from_slots(spare);
        }
        Self::from_slots(vec![[EMPTY_SLOT, 0]; cap])
    }

    #[inline(always)]
    fn home(&self, offset: u32) -> usize {
        (offset.wrapping_mul(0x9E37_79B1) >> self.shift) as usize
    }

    #[cold]
    #[inline(never)]
    fn grow(&mut self) {
        let cap = self.slots.len() * 2;
        self.slots = vec![[EMPTY_SLOT, 0]; cap];
        self.mask = cap - 1;
        self.shift = 32 - cap.trailing_zeros();
        self.slot_indices.clear();
        for (tmp_id, &off) in self.offsets.iter().enumerate() {
            let mut at = self.home(off);
            while self.slots[at][0] != EMPTY_SLOT {
                at = (at + 1) & self.mask;
            }
            self.slots[at] = [off, tmp_id as u32];
            self.slot_indices.push(at as u32);
        }
    }

    /// Single-pass dedup + in-place remapping of `sym_pairs` to dense `tmp_id`s (`0..U`),
    /// then sorts the `U` unique offsets and populates `tmp_to_rank[tmp_id] = rank`.
    fn build_and_remap(sym_pairs: &mut [(u32, u32)]) -> Result<Self, String> {
        if sym_pairs.is_empty() {
            return Ok(Self::empty());
        }
        let cap = sym_pairs
            .len()
            .saturating_mul(4)
            .next_power_of_two()
            .clamp(16, SYMBOL_TABLE_INITIAL_SLOTS);
        let mut table = Self::with_capacity(cap);
        for (name_ref, value_ref) in sym_pairs.iter_mut() {
            for off_ref in [name_ref, value_ref] {
                let offset = *off_ref;
                if offset == EMPTY_SLOT {
                    return Err(format!("symbol {offset} was not resolved"));
                }
                let mut at = table.home(offset);
                loop {
                    let [key, existing_tmp] = table.slots[at];
                    if key == offset {
                        *off_ref = existing_tmp;
                        break;
                    }
                    if key == EMPTY_SLOT {
                        let tmp_id = table.offsets.len() as u32;
                        table.slots[at] = [offset, tmp_id];
                        table.offsets.push(offset);
                        table.slot_indices.push(at as u32);
                        *off_ref = tmp_id;
                        if table.offsets.len() * 2 >= table.slots.len() {
                            table.grow();
                        }
                        break;
                    }
                    at = (at + 1) & table.mask;
                }
            }
        }
        let u = table.offsets.len();
        let mut order: Vec<(u32, u32)> = table
            .offsets
            .iter()
            .enumerate()
            .map(|(tmp_id, &off)| (off, tmp_id as u32))
            .collect();
        order.sort_unstable_by_key(|&(off, _)| off);
        table.offsets.clear();
        table.tmp_to_rank.resize(u, 0);
        for (rank, &(off, tmp_id)) in order.iter().enumerate() {
            table.offsets.push(off);
            table.tmp_to_rank[tmp_id as usize] = rank as u32;
        }
        Ok(table)
    }

    #[cfg(test)]
    fn build(sym_pairs: &[(u32, u32)]) -> Result<Self, String> {
        let mut copy = sym_pairs.to_vec();
        Self::build_and_remap(&mut copy)
    }

    /// The unique offsets in ascending order; an offset's rank is its index here.
    #[inline]
    fn offsets(&self) -> &[u32] {
        &self.offsets
    }

    #[cfg(test)]
    #[inline(always)]
    fn tmp_id_of(&self, offset: u32) -> Option<u32> {
        if self.slots.is_empty() || offset == EMPTY_SLOT {
            return None;
        }
        let mut at = self.home(offset);
        loop {
            let [key, tmp_id] = self.slots[at];
            if key == offset {
                return Some(tmp_id);
            }
            if key == EMPTY_SLOT {
                return None;
            }
            at = (at + 1) & self.mask;
        }
    }

    #[cfg(test)]
    #[inline(always)]
    fn index_of(&self, offset: u32) -> Option<usize> {
        self.tmp_id_of(offset)
            .map(|tmp_id| self.tmp_to_rank[tmp_id as usize] as usize)
    }
}

impl Drop for SymbolTable {
    fn drop(&mut self) {
        if self.slots.is_empty() || self.slots.len() > SYMBOL_TABLE_MAX_SPARE_SLOTS {
            return;
        }
        for &at in &self.slot_indices {
            self.slots[at as usize] = [EMPTY_SLOT, 0];
        }
        let slots = std::mem::take(&mut self.slots);
        let _ = SPARE_SYMBOL_SLOTS.try_with(|spare| {
            let mut spare = spare.borrow_mut();
            if slots.len() > spare.len() {
                *spare = slots;
            }
        });
    }
}

struct PackedSymbols {
    data: String,
    bounds: Vec<usize>,
    encoded: EncodedLabelStrings,
}

impl PackedSymbols {
    fn empty() -> Self {
        Self {
            data: String::new(),
            bounds: Vec::new(),
            encoded: EncodedLabelStrings::default(),
        }
    }

    /// Pre-encodes every symbol once in the `stringlabels` framing.
    fn new(data: String, bounds: Vec<usize>) -> Self {
        let count = bounds.len().saturating_sub(1);
        let mut encoded = EncodedLabelStrings::with_capacity(count, data.len() + count);
        for w in bounds.windows(2) {
            encoded.push(&data[w[0]..w[1]]);
        }
        Self {
            data,
            bounds,
            encoded,
        }
    }

    #[inline(always)]
    fn get(&self, idx: usize) -> &str {
        &self.data[self.bounds[idx]..self.bounds[idx + 1]]
    }

    /// Every symbol as a string slice, so a label lookup is one indexed load.
    fn strs(&self) -> Vec<&str> {
        (0..self.bounds.len().saturating_sub(1))
            .map(|idx| self.get(idx))
            .collect()
    }
}

/// Removes the leader's promise from the block and wakes waiters even if the leader unwinds.
struct PromiseLeaderGuard<'a> {
    block: &'a BucketBlock,
    key: &'a str,
    entry: &'a Arc<ExpandedPostingsPromise>,
}

impl Drop for PromiseLeaderGuard<'_> {
    fn drop(&mut self) {
        let mut promises = self.block.expanded_postings_promises.lock();
        if promises
            .get(self.key)
            .is_some_and(|e| Arc::ptr_eq(e, self.entry))
        {
            promises.remove(self.key);
        }
        drop(promises);
        self.entry
            .complete(Err("expanded postings promise abandoned".to_string()));
    }
}

/// Closes the wrapped symbols reader when dropped.
pub struct SymbolsReaderGuard(pub Arc<dyn SymbolsReader>);

impl Drop for SymbolsReaderGuard {
    fn drop(&mut self) {
        let _ = self.0.close();
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LabelPostingOffset {
    pub label: Label,
    pub off: Range,
}

impl LabelPostingOffset {
    pub fn new(label: Label, off: Range) -> Self {
        Self { label, off }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BucketIndexLoadedSeries {
    pub series: HashMap<SeriesRef, Vec<u8>>,
}

impl BucketIndexLoadedSeries {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add_series(&mut self, id: SeriesRef, data: Vec<u8>) {
        self.series.insert(id, data);
    }

    pub fn unsafe_load_series(&self, id: SeriesRef) -> Option<&[u8]> {
        self.series.get(&id).map(Vec::as_slice)
    }
}

pub fn new_bucket_index_loaded_series() -> BucketIndexLoadedSeries {
    BucketIndexLoadedSeries::new()
}

pub struct BucketIndexReader {
    pub block: Arc<BucketBlock>,
    pub postings_strategy: Arc<dyn PostingsSelectionStrategy>,
    index: parking_lot::Mutex<Option<Arc<IndexReader>>>,
    optional_index: bool,
    /// Per-request stats (Go passes `*safeQueryStats` to every reader call).
    pub stats: Arc<SafeQueryStats>,
    /// Set once the reader released its pending-reader count, so `close()` followed by
    /// `Drop` never decrements twice.
    closed: AtomicBool,
}

impl BucketIndexReader {
    pub fn new(
        block: Arc<BucketBlock>,
        postings_strategy: Arc<dyn PostingsSelectionStrategy>,
    ) -> Self {
        Self {
            block,
            postings_strategy,
            index: parking_lot::Mutex::new(None),
            optional_index: false,
            stats: Arc::new(SafeQueryStats::new()),
            closed: AtomicBool::new(false),
        }
    }

    fn block_on<F: Future + Send>(future: F) -> F::Output
    where
        F::Output: Send,
    {
        match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| handle.block_on(future))
            }
            Ok(_) => std::thread::scope(|scope| {
                let task = scope.spawn(move || crate::runtime::shared_runtime().block_on(future));
                match task.join() {
                    Ok(output) => output,
                    Err(_) => panic!("index-header runtime thread panicked"),
                }
            }),
            Err(_) => crate::runtime::shared_runtime().block_on(future),
        }
    }

    /// Full-index fallback used only when the block has no index-header.
    ///
    /// Normal blocks are served from the index-header plus targeted range reads;
    /// they must never download the whole index.
    fn index(&self) -> Result<Arc<IndexReader>, String> {
        if let Some(index) = self.index.lock().as_ref() {
            return Ok(index.clone());
        }
        if self.optional_index || self.block.has_index_header {
            return Err("full index is not available for a block with an index-header".to_string());
        }
        let data = self
            .block
            .bkt
            .read_all(&self.block.index_filename())
            .map_err(|e| e.to_string())?;
        let index =
            Arc::new(IndexReader::from_bytes(Bytes::from(data)).map_err(|e| e.to_string())?);
        *self.index.lock() = Some(index.clone());
        Ok(index)
    }

    fn unscale_ref(&self, id: u64) -> Result<u64, String> {
        if self.header_index_version()? >= 2 {
            if !id.is_multiple_of(SERIES_BYTE_ALIGN) {
                return Err(format!("invalid padded series reference {id}"));
            }
            Ok(id / SERIES_BYTE_ALIGN)
        } else {
            Ok(id)
        }
    }

    fn header_index_version(&self) -> Result<u8, String> {
        if !self.block.has_index_header {
            return self.index().map(|i| i.version());
        }
        let version = Self::block_on(self.block.index_header_reader.index_version())
            .map_err(|e| e.to_string())?;
        u8::try_from(version).map_err(|_| format!("invalid index version {version}"))
    }

    fn read_series_entry(&self, id: SeriesRef) -> Result<(Labels, Vec<ChunkMeta>), String> {
        let entry = self.read_series_entry_bytes(id)?;
        self.series_from_entry(id, &entry)
    }

    /// Public benchmark entry point for the hot flat-arena decode path.
    /// It runs exactly the same code as the streaming chunk-refs loader.
    pub fn decode_series_batch_for_bench(
        &self,
        ids: &[SeriesRef],
        entries: &SeriesForRefArena,
        min_time: i64,
        max_time: i64,
    ) -> Result<usize, String> {
        let mut stats = QueryStats::default();
        let mut refs_arena = Vec::new();
        let decoded = self.decode_series_batch_streaming(
            ids,
            entries,
            0,
            min_time,
            max_time,
            None,
            None,
            None,
            false,
            &[],
            &[],
            false,
            &mut stats,
            &mut refs_arena,
        )?;
        Ok(decoded.len())
    }

    /// Go: bucketIndexReader.preloadSeries + loadSeries. Series entries are looked up in the
    /// index cache first (`FetchMultiSeriesForRefs`); every entry read from the bucket is stored
    /// back (`StoreSeriesForRef`) with `indexcache.BlockTTL`.
    pub fn preload_series_entries(
        &self,
        ids: &[SeriesRef],
    ) -> Result<HashMap<SeriesRef, Vec<u8>>, String> {
        self.preload_series_entries_with_cancel(ids, &|| false)
    }

    /// `preload_series_entries` that stops with `ERR_CONTEXT_CANCELED` once `is_canceled` is true.
    pub fn preload_series_entries_with_cancel(
        &self,
        ids: &[SeriesRef],
        is_canceled: &CancelFn,
    ) -> Result<HashMap<SeriesRef, Vec<u8>>, String> {
        Ok(self
            .preload_series_entries_arena_with_cancel(ids, is_canceled)?
            .into_map())
    }

    /// Flat-arena variant of `preload_series_entries_with_cancel` used by the
    /// SeriesForRef hot path. Cache hits and bucket reads share one value arena;
    /// the miss list is returned separately so callers can load missing entries.
    pub fn preload_series_entries_arena_with_cancel(
        &self,
        ids: &[SeriesRef],
        is_canceled: &CancelFn,
    ) -> Result<SeriesForRefArena, String> {
        if ids.is_empty() || !self.block.has_index_header {
            return Ok(SeriesForRefArena::new());
        }
        let (mut loaded, mut missing) = self.block.index_cache.FetchMultiSeriesForRefsArena(
            &(),
            &self.block.user_id,
            self.block.meta.ulid,
            ids,
        );
        if missing.is_empty() {
            return Ok(loaded);
        }
        missing.sort_unstable();
        missing.dedup();
        let ttl = mimir_storage::tsdb_blocks::indexcache::block_ttl(
            self.block.meta.min_time,
            self.block.meta.max_time,
        );
        let parts = self
            .block
            .partitioners
            .series
            .partition(missing.len(), &|i| {
                (missing[i], missing[i].saturating_add(MAX_SERIES_SIZE))
            });
        let fetched = run_parts(&parts, is_canceled, &|part, stop| {
            let part_ids = &missing[part.elem_rng[0]..part.elem_rng[1]];
            let mut out = SeriesForRefArena::new();
            out.reserve(part_ids.len(), 0);
            self.load_series_inner(
                part_ids,
                false,
                part.start,
                part.end,
                None,
                stop,
                &self.stats,
                &mut |id, entry| {
                    // One allocation for the async cache write and one copy
                    // into the batch arena. The old code allocated twice for
                    // the same entry and copied it into a HashMap a third time.
                    self.block.index_cache.StoreSeriesForRef(
                        &self.block.user_id,
                        self.block.meta.ulid,
                        id,
                        entry.to_vec(),
                        ttl,
                    );
                    out.push(id, entry);
                },
            )?;
            Ok(out)
        })?;
        for mut part in fetched {
            part.finish_last_wins();
            loaded.extend_arena(&part);
        }
        loaded.finish_last_wins();
        Ok(loaded)
    }

    /// Single `SymbolsReader` for the whole block (Go `indexHeaderReader.SymbolsReader`).
    /// `None` when the block has no index-header. The reader is forward-only: offsets must be
    /// read in ascending order.
    pub fn symbols_reader(&self) -> Result<Option<Arc<dyn SymbolsReader>>, String> {
        if !self.block.has_index_header {
            return Ok(None);
        }
        Self::block_on(self.block.index_header_reader.symbols_reader())
            .map(Some)
            .map_err(|e| e.to_string())
    }

    pub fn series_from_entry(
        &self,
        id: SeriesRef,
        entry: &[u8],
    ) -> Result<(Labels, Vec<ChunkMeta>), String> {
        self.stats.update(|s| {
            s.series_processed += 1;
            s.series_processed_size_sum += entry.len();
        });
        self.decode_series_entry(id, entry)
    }

    /// `series_from_entry` resolving symbols synchronously through `symbols` instead of one
    /// async index-header lookup per label. `symbols` may be forward-only, so callers must hand
    /// in a reader that can serve every offset of the entry (see `series_batch_from_entries`).
    pub fn series_from_entry_with_symbols(
        &self,
        id: SeriesRef,
        entry: &[u8],
        symbols: Option<&dyn SymbolsReader>,
    ) -> Result<(Labels, Vec<ChunkMeta>), String> {
        let Some(symbols) = symbols else {
            return self.series_from_entry(id, entry);
        };
        self.stats.update(|s| {
            s.series_processed += 1;
            s.series_processed_size_sum += entry.len();
        });
        self.decode_series_entry_with(id, entry, &|offset| {
            symbols.read(offset).map_err(|e| e.to_string())
        })
    }

    /// Go `singlePassStringify`: decodes a batch of series using one symbols reader, reading
    /// every distinct symbol exactly once in ascending order.
    pub fn series_batch_from_entries(
        &self,
        ids: &[SeriesRef],
        entries: &HashMap<SeriesRef, Vec<u8>>,
    ) -> Result<Vec<(Labels, Vec<ChunkMeta>)>, String> {
        let mut arena = SeriesForRefArena::new();
        arena.reserve(entries.len(), entries.values().map(Vec::len).sum());
        for (id, value) in entries {
            arena.push(*id, value);
        }
        arena.finish_last_wins();
        self.series_batch_from_entries_arena(ids, &arena)
    }

    /// Flat-arena variant used by the SeriesForRef hot path.
    pub fn series_batch_from_entries_arena(
        &self,
        ids: &[SeriesRef],
        entries: &SeriesForRefArena,
    ) -> Result<Vec<(Labels, Vec<ChunkMeta>)>, String> {
        let per_series = |id: SeriesRef| match entries.get(id) {
            Some(entry) => self.series_from_entry(id, entry),
            None => self.series(id),
        };
        if !self.block.has_index_header || ids.iter().any(|id| entries.get(*id).is_none()) {
            return ids.iter().map(|id| per_series(*id)).collect();
        }
        let mut sym_pairs: Vec<(u32, u32)> = Vec::new();
        let mut ranges: Vec<(usize, usize)> = Vec::with_capacity(ids.len());
        let mut all_metas: Vec<Vec<ChunkMeta>> = Vec::with_capacity(ids.len());
        let mut size_sum = 0usize;
        for id in ids {
            let entry = entries.get(*id).expect("preflighted series entry");
            size_sum += entry.len();
            let start = sym_pairs.len();
            let mut dec = Decbuf::new(entry);
            Self::decode_symbol_pairs(&mut dec, &mut sym_pairs)
                .map_err(|e| format!("series {id}: {e}"))?;
            let mut metas = Vec::new();
            Self::decode_chunk_metas(&mut dec, *id, &mut metas)?;
            ranges.push((start, sym_pairs.len()));
            all_metas.push(metas);
        }
        let table = SymbolTable::build_and_remap(&mut sym_pairs)?;
        let Some(resolved) = self.resolve_symbols_packed(table.offsets())? else {
            return ids.iter().map(|id| per_series(*id)).collect();
        };
        let strs = resolved.strs();
        let symbols_lex_sorted = strs.windows(2).all(|w| w[0] <= w[1]);
        let mut scratch: Vec<(&str, u32, u32)> = Vec::new();
        let mut labels_builder = if sym_pairs.is_empty() {
            BatchLabelsBuilder::new()
        } else {
            BatchLabelsBuilder::with_capacity(
                sym_pairs.len().saturating_mul(24).max(resolved.data.len()),
                ranges.len(),
            )
        };
        for &(start, end) in &ranges {
            Self::labels_from_symbols_into(
                &sym_pairs[start..end],
                &table.tmp_to_rank,
                &strs,
                &resolved.encoded,
                symbols_lex_sorted,
                &mut scratch,
                &mut labels_builder,
            )?;
        }
        let batch_labels = labels_builder.finish();
        let out: Vec<(Labels, Vec<ChunkMeta>)> = batch_labels.into_iter().zip(all_metas).collect();
        self.stats.update(|s| {
            s.series_processed += ids.len();
            s.series_processed_size_sum += size_sum;
        });
        Ok(out)
    }

    /// Streaming variant of the Go `loadingSeriesChunkRefsSetIterator.Next` for one batch of
    /// postings: decodes the entries, clamps the last chunk length of the previous series
    /// (Go `clampLastChunkLength`), converts the metas overlapping `[min_time, max_time]` to chunk
    /// refs, and only then resolves the symbols of the series that have such refs. Series that
    /// fail the shard, matcher or pending matcher filters are dropped.
    /// Decodes one batch into a flat per-batch chunk-ref arena plus (labels, (start, len))
    /// ranges. from_cache tells whether expanded postings came from the shared cache, whose
    /// key format may collide with other matchers; postings_are_expanded tells whether the
    /// selected matchers were already applied.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn decode_series_batch_streaming(
        &self,
        ids: &[SeriesRef],
        entries: &SeriesForRefArena,
        block_idx: u32,
        min_time: i64,
        max_time: i64,
        shard: Option<&mimir_storage::sharding::ShardSelector>,
        hasher: Option<&crate::series_refs::cachedSeriesHasher>,
        known_owned: Option<&[bool]>,
        postings_are_expanded: bool,
        matchers: &[LabelMatcher],
        pending: &[LabelMatcher],
        from_cache: bool,
        local_stats: &mut QueryStats,
        refs_arena: &mut Vec<crate::bucket::CompactChunkRef>,
    ) -> Result<Vec<(Labels, (u32, u32))>, String> {
        struct Slot {
            id: SeriesRef,
            refs: (u32, u32),
            sym_start: usize,
            sym_end: usize,
            labels: Option<Labels>,
            keep: bool,
        }

        // Resolve each id once. A single missing entry switches the whole batch to the
        // fallback path, matching the previous all-or-nothing preflight. Postings are
        // normally sorted, so the common case is one forward merge walk over the flat
        // arena instead of a SipHash lookup per id.
        let sorted_ids = ids.windows(2).all(|pair| pair[0] <= pair[1]);
        let mut cursor = 0usize;
        let mut fetched_entries: Vec<&[u8]> = Vec::with_capacity(ids.len());
        let mut from_entries = self.block.has_index_header;
        if from_entries {
            for id in ids {
                let found = if sorted_ids {
                    entries.get_sorted(*id, &mut cursor)
                } else {
                    entries.get(*id)
                };
                match found {
                    Some(entry) => fetched_entries.push(entry),
                    None => {
                        from_entries = false;
                        break;
                    }
                }
            }
        }
        let mut slots: Vec<Slot> = Vec::with_capacity(ids.len());
        let mut sym_pairs: Vec<(u32, u32)> = Vec::new();
        let mut metas: Vec<ChunkMeta> = Vec::new();
        let mut size_sum = 0usize;
        for (idx, &id) in ids.iter().enumerate() {
            let sym_start = sym_pairs.len();
            let mut labels = None;
            let has_labels;
            metas.clear();
            if from_entries {
                let entry = fetched_entries[idx];
                size_sum += entry.len();
                let mut dec = Decbuf::new(entry);
                Self::decode_symbol_pairs(&mut dec, &mut sym_pairs)
                    .map_err(|e| format!("series {id}: {e}"))?;
                Self::decode_chunk_metas(&mut dec, id, &mut metas)?;
                has_labels = sym_pairs.len() > sym_start;
            } else {
                let (series_labels, series_metas) = self.series(id)?;
                has_labels = !series_labels.is_empty();
                labels = Some(series_labels);
                metas = series_metas;
            }
            if let Some(prev) = slots.last_mut() {
                let start = prev.refs.0;
                let len = prev.refs.1;
                let end = start
                    .checked_add(len)
                    .ok_or_else(|| "chunk ref arena range overflow".to_string())?;
                let prev_refs = refs_arena
                    .get_mut(start as usize..end as usize)
                    .ok_or_else(|| "chunk ref arena range out of bounds".to_string())?;
                crate::bucket::CompactChunkRef::clamp_last_length(prev_refs, &metas);
            }
            let arena_start = crate::bucket::checked_arena_offset(refs_arena.len())?;
            let refs = crate::bucket::CompactChunkRef::append_from_metas(
                &metas,
                block_idx,
                min_time,
                max_time,
                local_stats,
                refs_arena,
            )?;
            let keep = has_labels && refs.1 > 0;
            let refs = if keep {
                refs
            } else {
                refs_arena.truncate(arena_start as usize);
                sym_pairs.truncate(sym_start);
                labels = None;
                (arena_start, 0)
            };
            slots.push(Slot {
                id,
                refs,
                sym_start,
                sym_end: sym_pairs.len(),
                labels,
                keep,
            });
        }
        if from_entries {
            self.stats.update(|s| {
                s.series_processed += ids.len();
                s.series_processed_size_sum += size_sum;
            });
        }

        let table = SymbolTable::build_and_remap(&mut sym_pairs)?;
        let resolved = if table.offsets().is_empty() {
            PackedSymbols::empty()
        } else {
            self.resolve_symbols_packed(table.offsets())?
                .ok_or_else(|| "symbols reader unavailable".to_string())?
        };
        let strs = resolved.strs();
        let symbols_lex_sorted = strs.windows(2).all(|w| w[0] <= w[1]);
        let mut scratch: Vec<(&str, u32, u32)> = Vec::new();
        let known_owned = known_owned.filter(|known| known.len() == ids.len());
        let mut labels_builder = if sym_pairs.is_empty() {
            BatchLabelsBuilder::new()
        } else {
            BatchLabelsBuilder::with_capacity(
                sym_pairs.len().saturating_mul(24).max(resolved.data.len()),
                slots.len(),
            )
        };
        let mut kept_slots: Vec<(SeriesRef, (u32, u32), Option<Labels>, usize)> =
            Vec::with_capacity(slots.len());
        let mut builder_count = 0usize;
        let mut kept_known = known_owned.map(|_| Vec::with_capacity(slots.len()));
        for (idx, slot) in slots.into_iter().enumerate() {
            if !slot.keep {
                continue;
            }
            match slot.labels {
                Some(labels) => {
                    kept_slots.push((slot.id, slot.refs, Some(labels), usize::MAX));
                }
                None => {
                    Self::labels_from_symbols_into(
                        &sym_pairs[slot.sym_start..slot.sym_end],
                        &table.tmp_to_rank,
                        &strs,
                        &resolved.encoded,
                        symbols_lex_sorted,
                        &mut scratch,
                        &mut labels_builder,
                    )?;
                    let ridx = builder_count;
                    builder_count += 1;
                    kept_slots.push((slot.id, slot.refs, None, ridx));
                }
            }
            if let (Some(kept_known), Some(known)) = (&mut kept_known, known_owned) {
                kept_known.push(known[idx]);
            }
        }
        let arena_cap = labels_builder.arena_capacity();
        let mut batch_labels = labels_builder.finish();
        let mut kept: Vec<(SeriesRef, (u32, u32), Labels)> = Vec::with_capacity(kept_slots.len());
        for (id, refs, pre_labels, ridx) in kept_slots {
            let labels = match pre_labels {
                Some(labels) => labels,
                None => std::mem::replace(&mut batch_labels[ridx], Labels::empty()),
            };
            kept.push((id, refs, labels));
        }
        let mut shard_hashes: Vec<u64> = Vec::new();
        let sharded = match (shard, hasher) {
            (Some(_), Some(hasher)) => {
                let ids: Vec<SeriesRef> = kept.iter().map(|(id, _, _)| *id).collect();
                match &kept_known {
                    Some(known) => hasher.hash_many_with_known_owned(
                        &ids,
                        known,
                        |i| &kept[i].2,
                        local_stats,
                        &mut shard_hashes,
                    ),
                    None => hasher.hash_many(&ids, |i| &kept[i].2, local_stats, &mut shard_hashes),
                }
                true
            }
            _ => false,
        };
        let mut out = Vec::with_capacity(kept.len());
        for (i, (_, refs, labels)) in kept.into_iter().enumerate() {
            let already_known_owned = kept_known.as_ref().is_some_and(|known| known[i]);
            if let (true, Some(shard)) = (sharded, shard) {
                if !already_known_owned {
                    let hash = shard_hashes[i];
                    let owned = if shard.shard_count.is_power_of_two() {
                        (hash & (shard.shard_count - 1)) == shard.shard_index
                    } else {
                        hash % shard.shard_count == shard.shard_index
                    };
                    if !owned {
                        continue;
                    }
                }
            }
            // ExpandedPostings already intersected/subtracted every matcher that is not
            // pending, exactly like Go's series iterator. Only omitted matchers need checking
            // here. The full-matcher path is kept for callers that provide raw postings.
            //
            // Only pure unambiguous equality matchers share Go's E2 cache key. A cache hit for
            // any other matcher set must re-verify every matcher against the labels.
            let cache_key_is_lossless = matchers_use_go_e2_key(matchers);
            let matches = if postings_are_expanded && (!from_cache || cache_key_is_lossless) {
                pending
                    .iter()
                    .all(|m| labels.matches(std::slice::from_ref(m)))
            } else {
                labels.matches(matchers)
                    && pending
                        .iter()
                        .all(|m| labels.matches(std::slice::from_ref(m)))
            };
            if !matches {
                continue;
            }
            out.push((labels, refs));
        }
        if !out.is_empty() {
            let surviving_bytes: usize = out.iter().map(|(l, _)| l.as_bytes().len()).sum();
            if surviving_bytes.saturating_mul(2) < arena_cap {
                Labels::repack_batch_tight(out.iter_mut().map(|(l, _)| l));
            }
        }
        Ok(out)
    }

    /// Reads every offset (sorted, unique) once through a single forward-only symbols reader
    /// into a contiguous packed string buffer (zero per-symbol heap allocations).
    /// `None` when the block has no index-header.
    fn resolve_symbols_packed(&self, offsets: &[u32]) -> Result<Option<PackedSymbols>, String> {
        let Some(reader) = self.symbols_reader()? else {
            return Ok(None);
        };
        let _close = SymbolsReaderGuard(Arc::clone(&reader));
        let mut data = String::with_capacity(offsets.len().saturating_mul(16));
        let mut bounds = Vec::with_capacity(offsets.len() + 1);
        reader
            .read_batch(offsets, &mut data, &mut bounds)
            .map_err(|e| e.to_string())?;
        Ok(Some(PackedSymbols::new(data, bounds)))
    }

    fn labels_from_symbols_into<'a>(
        remapped_pairs: &[(u32, u32)],
        tmp_to_rank: &[u32],
        strs: &[&'a str],
        encoded: &EncodedLabelStrings,
        symbols_lex_sorted: bool,
        scratch: &mut Vec<(&'a str, u32, u32)>,
        builder: &mut BatchLabelsBuilder,
    ) -> Result<(), String> {
        builder.begin_series();
        if symbols_lex_sorted {
            let mut prev_ni = 0u32;
            let mut sorted = true;
            for &(name_tmp, val_tmp) in remapped_pairs {
                let Some(&ni) = tmp_to_rank.get(name_tmp as usize) else {
                    builder.rollback();
                    return Err(format!("symbol {name_tmp} was not resolved"));
                };
                let Some(&vi) = tmp_to_rank.get(val_tmp as usize) else {
                    builder.rollback();
                    return Err(format!("symbol {val_tmp} was not resolved"));
                };
                if (ni as usize) >= encoded.len() || (vi as usize) >= encoded.len() {
                    let bad = if (ni as usize) >= encoded.len() {
                        name_tmp
                    } else {
                        val_tmp
                    };
                    builder.rollback();
                    return Err(format!("symbol {bad} was not resolved"));
                }
                sorted &= prev_ni <= ni;
                prev_ni = ni;
                builder.push_encoded_pair(encoded, ni as usize, vi as usize);
            }
            if sorted {
                builder.finish_series();
                return Ok(());
            }
            builder.rollback();
        }

        scratch.clear();
        scratch.reserve(remapped_pairs.len());
        let mut sorted = true;
        let mut prev: &str = "";
        for &(name_tmp, val_tmp) in remapped_pairs {
            let ni = *tmp_to_rank
                .get(name_tmp as usize)
                .ok_or_else(|| format!("symbol {name_tmp} was not resolved"))?;
            let vi = *tmp_to_rank
                .get(val_tmp as usize)
                .ok_or_else(|| format!("symbol {val_tmp} was not resolved"))?;
            if (ni as usize) >= strs.len() || (vi as usize) >= strs.len() {
                let bad = if (ni as usize) >= strs.len() {
                    name_tmp
                } else {
                    val_tmp
                };
                return Err(format!("symbol {bad} was not resolved"));
            }
            let name = strs[ni as usize];
            sorted &= prev <= name;
            prev = name;
            scratch.push((name, ni, vi));
        }
        if !sorted {
            scratch.sort_by(|a, b| a.0.cmp(b.0));
        }
        for &(_, ni, vi) in scratch.iter() {
            builder.push_encoded_pair(encoded, ni as usize, vi as usize);
        }
        builder.finish_series();
        Ok(())
    }

    #[cfg(test)]
    fn labels_from_symbols<'a>(
        sym_pairs: &[(u32, u32)],
        table: &SymbolTable,
        strs: &[&'a str],
        encoded: &EncodedLabelStrings,
        scratch: &mut Vec<(&'a str, u32, u32)>,
    ) -> Result<Labels, String> {
        let mut remapped = Vec::with_capacity(sym_pairs.len());
        for &(name_offset, value_offset) in sym_pairs {
            let n_tmp = table
                .tmp_id_of(name_offset)
                .ok_or_else(|| format!("symbol {name_offset} was not resolved"))?;
            let v_tmp = table
                .tmp_id_of(value_offset)
                .ok_or_else(|| format!("symbol {value_offset} was not resolved"))?;
            remapped.push((n_tmp, v_tmp));
        }
        let symbols_lex_sorted = strs.windows(2).all(|w| w[0] <= w[1]);
        let mut builder = BatchLabelsBuilder::new();
        Self::labels_from_symbols_into(
            &remapped,
            &table.tmp_to_rank,
            strs,
            encoded,
            symbols_lex_sorted,
            scratch,
            &mut builder,
        )?;
        Ok(builder.finish().into_iter().next().unwrap())
    }

    fn decode_symbol_pairs(dec: &mut Decbuf<'_>, out: &mut Vec<(u32, u32)>) -> Result<(), String> {
        let label_count = dec.uvarint().map_err(|e| e.to_string())?;
        out.reserve(label_count.min(1024));
        for _ in 0..label_count {
            let name_offset = dec.uvarint32().map_err(|e| e.to_string())?;
            let value_offset = dec.uvarint32().map_err(|e| e.to_string())?;
            out.push((name_offset, value_offset));
        }
        Ok(())
    }

    fn decode_chunk_metas(
        dec: &mut Decbuf<'_>,
        id: SeriesRef,
        chunks: &mut Vec<ChunkMeta>,
    ) -> Result<(), String> {
        let chunk_count = dec.uvarint().map_err(|e| e.to_string())?;
        chunks.reserve(chunk_count.min(65_536));
        if chunk_count > 0 {
            let mut mint = dec.varint64().map_err(|e| e.to_string())?;
            let mut maxt = mint.wrapping_add(dec.uvarint64().map_err(|e| e.to_string())? as i64);
            let mut chunk_ref = dec.uvarint64().map_err(|e| e.to_string())? as i64;
            chunks.push(ChunkMeta {
                ref_id: chunk_ref as u64,
                min_time: mint,
                max_time: maxt,
                chunk: None,
            });
            for _ in 1..chunk_count {
                mint = maxt.wrapping_add(dec.uvarint64().map_err(|e| e.to_string())? as i64);
                maxt = mint.wrapping_add(dec.uvarint64().map_err(|e| e.to_string())? as i64);
                chunk_ref = chunk_ref
                    .checked_add(dec.varint64().map_err(|e| e.to_string())?)
                    .ok_or_else(|| format!("invalid chunk ref for series {id}"))?;
                chunks.push(ChunkMeta {
                    ref_id: chunk_ref as u64,
                    min_time: mint,
                    max_time: maxt,
                    chunk: None,
                });
            }
        }
        Ok(())
    }

    fn read_series_entry_bytes(&self, id: SeriesRef) -> Result<Vec<u8>, String> {
        // Series refs returned by expanded_postings are byte offsets into the
        // index (padded for v2+). They already point at the series entry.
        let mut prefix = self
            .block
            .read_index_range(id as i64, MAX_VARINT_LEN64 as i64)
            .map_err(|e| format!("read series {id}: {e}"))?;
        let mut dec = Decbuf::new(&prefix);
        let entry_len = dec
            .uvarint()
            .map_err(|e| format!("read series {id}: {e}"))?;
        let header_len = prefix.len() - dec.len();
        let entry_end = header_len
            .checked_add(entry_len)
            .ok_or_else(|| format!("invalid series length for {id}"))?;
        if prefix.len() < entry_end {
            prefix = self
                .block
                .read_index_range(id as i64, entry_end as i64)
                .map_err(|e| format!("read series {id}: {e}"))?;
            if prefix.len() < entry_end {
                return Err(format!("read series {id}: unexpected EOF"));
            }
        }
        Ok(prefix[header_len..entry_end].to_vec())
    }
    fn decode_series_entry(
        &self,
        id: SeriesRef,
        data: &[u8],
    ) -> Result<(Labels, Vec<ChunkMeta>), String> {
        let index = if self.block.has_index_header {
            None
        } else {
            Some(self.index()?)
        };
        self.decode_series_entry_with(id, data, &|offset| match &index {
            Some(index) => index
                .lookup_symbol(offset)
                .map(str::to_string)
                .map_err(|e| e.to_string()),
            None => Self::block_on(self.block.index_header_reader.lookup_symbol(offset))
                .map_err(|e| e.to_string()),
        })
    }

    fn decode_series_entry_with(
        &self,
        id: SeriesRef,
        data: &[u8],
        lookup_symbol: &dyn Fn(u32) -> Result<String, String>,
    ) -> Result<(Labels, Vec<ChunkMeta>), String> {
        let mut dec = Decbuf::new(data);
        let label_count = dec.uvarint().map_err(|e| e.to_string())?;
        let mut labels = Vec::with_capacity(label_count);
        for _ in 0..label_count {
            let name_offset = dec.uvarint32().map_err(|e| e.to_string())?;
            let value_offset = dec.uvarint32().map_err(|e| e.to_string())?;
            labels.push(Label::new(
                lookup_symbol(name_offset)?,
                lookup_symbol(value_offset)?,
            ));
        }
        let labels = Labels::from_labels(labels);

        let mut chunks = Vec::new();
        Self::decode_chunk_metas(&mut dec, id, &mut chunks)?;
        Ok((labels, chunks))
    }

    fn scaled_refs(&self, refs: Vec<u64>) -> Result<Vec<u64>, String> {
        if self.header_index_version()? >= 2 {
            Ok(refs
                .into_iter()
                .map(|r| r.saturating_mul(SERIES_BYTE_ALIGN))
                .collect())
        } else {
            Ok(refs)
        }
    }

    pub fn index_version(&self) -> Result<i32, String> {
        Ok(i32::from(self.header_index_version()?))
    }

    /// `index_version` that stops waiting for a lazy index-header load, and for its gate slot,
    /// with `ERR_CONTEXT_CANCELED` once `is_canceled` is true. The load itself is shared with
    /// other queries and keeps running.
    pub fn index_version_with_cancel(&self, is_canceled: &CancelFn) -> Result<i32, String> {
        if !self.block.has_index_header {
            return self.index_version();
        }
        Self::block_on(async {
            let load = self.block.index_header_reader.index_version();
            tokio::pin!(load);
            let mut tick = tokio::time::interval(std::time::Duration::from_millis(5));
            loop {
                if is_canceled() {
                    return Err(crate::bucket_stores::ERR_CONTEXT_CANCELED.to_string());
                }
                tokio::select! {
                    result = &mut load => return result.map_err(|e| e.to_string()),
                    _ = tick.tick() => {}
                }
            }
        })
    }

    /// Go: bucketIndexReader.expandedPostings.
    pub fn new_optional_index(
        block: Arc<BucketBlock>,
        postings_strategy: Arc<dyn PostingsSelectionStrategy>,
    ) -> Self {
        Self {
            block,
            postings_strategy,
            index: parking_lot::Mutex::new(None),
            optional_index: true,
            stats: Arc::new(SafeQueryStats::new()),
            closed: AtomicBool::new(false),
        }
    }

    pub fn expanded_postings(&self, matchers: &[LabelMatcher]) -> Result<Vec<u64>, String> {
        self.expanded_postings_with_pending(matchers)
            .map(|(refs, _)| refs)
    }

    pub fn expanded_postings_with_pending(
        &self,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<u64>, Vec<LabelMatcher>), String> {
        self.expanded_postings_with_pending_cancelable(matchers, &|| false)
    }

    pub fn expanded_postings_with_pending_cancelable(
        &self,
        matchers: &[LabelMatcher],
        is_canceled: &CancelFn,
    ) -> Result<(Vec<u64>, Vec<LabelMatcher>), String> {
        self.expanded_postings_with_pending_cancelable_inner(matchers, is_canceled)
            .map(|(refs, pending, _)| (refs, pending))
    }

    /// Like `expanded_postings_with_pending_cancelable`, but also reports whether the
    /// postings came from the shared index cache.
    pub(crate) fn expanded_postings_with_pending_cancelable_inner(
        &self,
        matchers: &[LabelMatcher],
        is_canceled: &CancelFn,
    ) -> Result<(Vec<u64>, Vec<LabelMatcher>, bool), String> {
        check_canceled(is_canceled)?;
        let (key, strategy) = self.expanded_postings_cache_key(matchers);
        if let Some((refs, pending)) = self.fetch_cached_expanded_postings(&key, &strategy)? {
            return Ok((refs, pending, true));
        }

        let groups = self.to_posting_groups(matchers)?;
        if groups.is_empty() {
            self.cache_expanded_postings(&key, &strategy, &[], &[]);
            return Ok((Vec::new(), Vec::new(), false));
        }
        let (selected, omitted) = self.postings_strategy.select_postings(&mut groups.clone());
        let pending = omitted
            .iter()
            .filter_map(|g| g.matcher.clone())
            .collect::<Vec<_>>();
        let fetched = self.fetch_postings_for_groups(&selected, is_canceled)?;
        let refs = self.combine_postings(&selected, &fetched)?;
        let refs = self.scaled_refs(refs)?;
        self.cache_expanded_postings(&key, &strategy, &refs, &pending);
        Ok((refs, pending, false))
    }

    /// Cache key and strategy namespace for one matcher set.
    ///
    /// Pure, unambiguous equality matchers keep Go's unescaped E2 key and strategy name so a
    /// mixed Go/Rust cluster shares cache entries. Every other matcher set uses an injective
    /// typed key under a `:typed` strategy namespace: Go's key is ambiguous for names or
    /// values containing operator bytes or NUL, and even a plain equality value may start with
    /// `~`, making it collide with a regex matcher in Go's format.
    fn expanded_postings_cache_key(&self, matchers: &[LabelMatcher]) -> (LabelMatchersKey, String) {
        if matchers_use_go_e2_key(matchers) {
            (matcher_cache_key(matchers), self.postings_strategy.name())
        } else {
            (
                typed_matcher_cache_key(matchers),
                format!("{}:typed", self.postings_strategy.name()),
            )
        }
    }

    /// Go: bucketIndexReader.expandedPostingsPromise.
    pub fn expanded_postings_promise(
        &self,
        matchers: &[LabelMatcher],
        stats: &SafeQueryStats,
    ) -> Result<(Vec<u64>, Vec<LabelMatcher>), String> {
        self.expanded_postings_promise_cancelable(matchers, stats, &|| false)
    }

    /// Concurrent callers asking for the same matchers on the same block wait for the single
    /// in-flight expansion instead of running their own.
    pub fn expanded_postings_promise_cancelable(
        &self,
        matchers: &[LabelMatcher],
        stats: &SafeQueryStats,
        is_canceled: &CancelFn,
    ) -> Result<(Vec<u64>, Vec<LabelMatcher>), String> {
        self.expanded_postings_promise_cancelable_inner(matchers, stats, is_canceled)
            .map(|(refs, pending, _)| (refs, pending))
    }

    pub(crate) fn expanded_postings_promise_cancelable_inner(
        &self,
        matchers: &[LabelMatcher],
        stats: &SafeQueryStats,
        is_canceled: &CancelFn,
    ) -> Result<(Vec<u64>, Vec<LabelMatcher>, bool), String> {
        let _ = stats;
        let (key, strategy) = self.expanded_postings_cache_key(matchers);
        let key = format!("{key}\u{0}{strategy}");
        loop {
            check_canceled(is_canceled)?;
            let (entry, leader) = {
                let mut promises = self.block.expanded_postings_promises.lock();
                match promises.get(&key) {
                    Some(existing) => (existing.clone(), false),
                    None => {
                        let created = Arc::new(ExpandedPostingsPromise::default());
                        promises.insert(key.clone(), created.clone());
                        (created, true)
                    }
                }
            };
            if leader {
                let release = PromiseLeaderGuard {
                    block: &self.block,
                    key: &key,
                    entry: &entry,
                };
                let result =
                    self.expanded_postings_with_pending_cancelable_inner(matchers, is_canceled);
                {
                    let mut promises = self.block.expanded_postings_promises.lock();
                    if promises.get(&key).is_some_and(|e| Arc::ptr_eq(e, &entry)) {
                        promises.remove(&key);
                    }
                }
                entry.complete(result.clone());
                drop(release);
                return result;
            }
            return match entry.wait(is_canceled) {
                // The leader's own request was canceled; this caller's was not, so retry.
                Err(err)
                    if err.contains(crate::bucket_stores::ERR_CONTEXT_CANCELED)
                        && !is_canceled() =>
                {
                    continue;
                }
                other => other,
            };
        }
    }

    fn to_posting_groups(&self, matchers: &[LabelMatcher]) -> Result<Vec<PostingGroup>, String> {
        let mut raw: Vec<RawPostingGroup> = matchers.iter().map(to_raw_posting_group).collect();
        raw.sort_by(|a, b| {
            a.is_lazy
                .cmp(&b.is_lazy)
                .then_with(|| a.keys.len().cmp(&b.keys.len()))
                .then_with(|| a.label_name.cmp(&b.label_name))
        });

        let mut groups = Vec::with_capacity(raw.len() + 1);
        let mut all_requested = false;
        let mut has_adds = false;
        for raw in raw {
            let group = self.to_posting_group(&raw)?;
            if !group.is_subtract && group.keys.is_empty() {
                return Ok(Vec::new());
            }
            all_requested |= group.is_subtract;
            has_adds |= !group.is_subtract;
            groups.push(group);
        }

        if all_requested && !has_adds {
            let key = all_postings_key();
            match self.postings_offset(&key.name, &key.value) {
                Ok(off) => groups.push(PostingGroup {
                    is_subtract: false,
                    matcher: None,
                    keys: vec![key],
                    offsets: vec![off],
                    total_size: off.end - off.start,
                }),
                Err(err) if err == "not found" => return Ok(Vec::new()),
                Err(err) => return Err(err),
            }
        }
        if !all_requested && !has_adds {
            return Ok(Vec::new());
        }
        Ok(groups)
    }

    fn to_posting_group(&self, raw: &RawPostingGroup) -> Result<PostingGroup, String> {
        let mut keys = Vec::new();
        let mut offsets = Vec::new();
        let mut total_size = 0i64;
        if raw.is_lazy {
            let matcher = raw.matcher.clone();
            let subtract = raw.is_subtract;
            let filter: Option<Arc<dyn LabelFilter>> = matcher.map(|m| {
                Arc::new(move |value: &str| {
                    let matched = m.matches(value);
                    if subtract {
                        !matched
                    } else {
                        matched
                    }
                }) as Arc<dyn LabelFilter>
            });
            let values = Self::block_on(self.block.index_header_reader.label_values_offsets(
                &raw.label_name,
                &raw.prefix,
                filter,
            ))
            .map_err(|e| e.to_string())?;
            for value in values {
                keys.push(Label::new(raw.label_name.clone(), value.label_value));
                total_size += value.off.end - value.off.start;
                offsets.push(value.off);
            }
        } else {
            for key in &raw.keys {
                match self.postings_offset(&key.name, &key.value) {
                    Ok(off) => {
                        keys.push(key.clone());
                        total_size += off.end - off.start;
                        offsets.push(off);
                    }
                    Err(err) if err == "not found" => {}
                    Err(err) => return Err(format!("filter posting keys: {err}")),
                }
            }
        }
        Ok(PostingGroup {
            is_subtract: raw.is_subtract,
            matcher: raw.matcher.clone(),
            keys,
            offsets,
            total_size,
        })
    }

    fn postings_offset(&self, name: &str, value: &str) -> Result<Range, String> {
        match Self::block_on(self.block.index_header_reader.postings_offset(name, value)) {
            Ok(off) => Ok(Range::new(off.start, off.end)),
            Err(IndexHeaderError::NotFoundRange) => Err("not found".to_string()),
            Err(err) => Err(err.to_string()),
        }
    }

    fn fetch_postings_for_groups(
        &self,
        groups: &[PostingGroup],
        is_canceled: &CancelFn,
    ) -> Result<Vec<Vec<u64>>, String> {
        let mut keys = Vec::new();
        let mut offsets = Vec::new();
        for group in groups {
            for (i, key) in group.keys.iter().enumerate() {
                keys.push(key.clone());
                offsets.push(group.offsets.get(i).copied().unwrap_or_default());
            }
        }
        self.fetch_postings(&keys, &offsets, &self.stats, is_canceled)
    }

    /// Go: bucketIndexReader.FetchPostingsIndexV2.
    pub fn fetch_postings_index_v2(
        &self,
        keys_offsets: &[LabelPostingOffset],
        stats: &SafeQueryStats,
    ) -> Result<Vec<Vec<u64>>, String> {
        let keys: Vec<Label> = keys_offsets.iter().map(|k| k.label.clone()).collect();
        let offsets: Vec<Range> = keys_offsets.iter().map(|k| k.off).collect();
        let raw = self.fetch_postings(&keys, &offsets, stats, &|| false)?;
        let version = self.index_version()?;
        Ok(raw
            .into_iter()
            .map(|refs| {
                if version >= 2 {
                    refs.into_iter()
                        .map(|r| r.saturating_mul(SERIES_BYTE_ALIGN))
                        .collect()
                } else {
                    refs
                }
            })
            .collect())
    }

    /// Go: bucketIndexReader.fetchPostings. Cache misses are sorted by offset, coalesced by the
    /// postings partitioner and each coalesced range is read once.
    fn fetch_postings(
        &self,
        keys: &[Label],
        offsets: &[Range],
        stats: &SafeQueryStats,
        is_canceled: &CancelFn,
    ) -> Result<Vec<Vec<u64>>, String> {
        check_canceled(is_canceled)?;
        let mut output = vec![Vec::new(); keys.len()];
        let cache_keys: Vec<CacheLabel> = keys
            .iter()
            .map(|l| CacheLabel::new(&l.name, &l.value))
            .collect();
        let mut cache_result = self.block.index_cache.FetchMultiPostings(
            &(),
            &self.block.user_id,
            self.block.meta.ulid,
            &cache_keys,
        );
        let ttl = mimir_storage::tsdb_blocks::indexcache::block_ttl(
            self.block.meta.min_time,
            self.block.meta.max_time,
        );
        let mut local = QueryStats::default();
        let mut missing: Vec<(usize, Range)> = Vec::new();
        for (i, key) in keys.iter().enumerate() {
            if let (Some(bytes), true) = cache_result.next() {
                let started = Instant::now();
                let decoded = decode_cached_postings(&bytes, &postings_cache_key(key));
                local.cached_postings_decompressions += 1;
                local.cached_postings_decompression_time_sum += started.elapsed();
                match decoded {
                    Some(refs) => {
                        local.postings_touched += 1;
                        local.postings_touched_size_sum += bytes.len();
                        output[i] = refs;
                        continue;
                    }
                    None => local.cached_postings_decompression_errors += 1,
                }
            }

            let mut off = offsets.get(i).copied().unwrap_or_default();
            if off == Range::default() {
                match self.postings_offset(&key.name, &key.value) {
                    Ok(found) => off = found,
                    Err(err) if err == "not found" => {
                        output[i] = Vec::new();
                        continue;
                    }
                    Err(err) => return Err(format!("index header PostingsOffset: {err}")),
                }
            }
            local.postings_to_fetch += 1;
            if !self.block.has_index_header {
                let index = self.index()?;
                let refs = if key.name.is_empty() && key.value.is_empty() {
                    index.all_postings().map_err(|e| e.to_string())?
                } else {
                    index
                        .postings(&key.name, &[&key.value])
                        .map_err(|e| e.to_string())?
                };
                local.postings_fetch_count += 1;
                local.postings_fetched += 1;
                local.postings_fetched_size_sum += (off.end - off.start).max(0) as usize;
                local.postings_touched += 1;
                local.postings_touched_size_sum += refs.len() * 4;
                self.encode_and_store_postings(
                    key,
                    &cache_keys[i],
                    &refs,
                    refs.len() * 4,
                    ttl,
                    &mut local,
                );
                output[i] = refs;
                continue;
            }
            missing.push((i, off));
        }
        stats.merge(&local);

        missing.sort_by_key(|(_, off)| off.start);
        let parts = self
            .block
            .partitioners
            .postings
            .partition(missing.len(), &|i| {
                (
                    missing[i].1.start.max(0) as u64,
                    missing[i].1.end.max(0) as u64,
                )
            });
        let fetched = run_parts(&parts, is_canceled, &|part, stop| {
            check_canceled(stop)?;
            let begin = Instant::now();
            let length = part.end.saturating_sub(part.start);
            let data = self
                .block
                .read_index_range(part.start as i64, length as i64)
                .map_err(|e| format!("read postings range: {e}"))?;
            let wanted = &missing[part.elem_rng[0]..part.elem_rng[1]];
            let mut part_stats = QueryStats {
                postings_fetch_count: 1,
                postings_fetched: wanted.len(),
                postings_fetch_duration_sum: begin.elapsed(),
                postings_fetched_size_sum: length as usize,
                ..QueryStats::default()
            };
            let mut out = Vec::with_capacity(wanted.len());
            for (key_idx, off) in wanted {
                check_canceled(stop)?;
                let rel_start = (off.start.max(0) as u64).saturating_sub(part.start) as usize;
                let rel_end = (off.end.max(0) as u64).saturating_sub(part.start) as usize;
                let slice = data.get(rel_start..rel_end).ok_or_else(|| {
                    format!(
                        "postings range {}..{} out of bounds of the fetched {} bytes",
                        off.start,
                        off.end,
                        data.len()
                    )
                })?;
                let refs = decode_postings_slice(slice)?;
                part_stats.postings_touched += 1;
                part_stats.postings_touched_size_sum += slice.len();
                self.encode_and_store_postings(
                    &keys[*key_idx],
                    &cache_keys[*key_idx],
                    &refs,
                    slice.len(),
                    ttl,
                    &mut part_stats,
                );
                out.push((*key_idx, refs));
            }
            stats.merge(&part_stats);
            Ok(out)
        })?;
        for (key_idx, refs) in fetched.into_iter().flatten() {
            output[key_idx] = refs;
        }
        Ok(output)
    }

    /// Re-encodes fetched postings with the upstream snappy codec and stores them in the cache.
    fn encode_and_store_postings(
        &self,
        key: &Label,
        cache_key: &CacheLabel,
        refs: &[u64],
        original_size: usize,
        ttl: std::time::Duration,
        stats: &mut QueryStats,
    ) {
        let started = Instant::now();
        let mut postings = ListPostings::new(refs.to_vec());
        let encoded = crate::postings_codec::diff_varint_snappy_with_matchers_encode(
            &mut postings,
            refs.len(),
            &postings_cache_key(key),
            &[] as &[LabelMatcher],
        );
        stats.cached_postings_compressions += 1;
        stats.cached_postings_compression_time_sum += started.elapsed();
        match encoded {
            Ok(data) => {
                stats.cached_postings_original_size_sum += original_size;
                stats.cached_postings_compressed_size_sum += data.len();
                self.block.index_cache.StorePostings(
                    &self.block.user_id,
                    self.block.meta.ulid,
                    cache_key.clone(),
                    data,
                    ttl,
                );
            }
            Err(err) => {
                stats.cached_postings_compression_errors += 1;
                tracing::warn!(
                    block = %self.block.meta.ulid,
                    label = %format!("{}={}", key.name, key.value),
                    %err,
                    "couldn't encode postings for cache"
                );
            }
        }
    }

    fn combine_postings(
        &self,
        groups: &[PostingGroup],
        fetched: &[Vec<u64>],
    ) -> Result<Vec<u64>, String> {
        let mut index = 0usize;
        let mut adds: Vec<Vec<u64>> = Vec::new();
        let mut removals: Vec<Vec<u64>> = Vec::new();
        for group in groups {
            let mut group_lists = Vec::new();
            for _ in &group.keys {
                if let Some(list) = fetched.get(index) {
                    group_lists.push(list.clone());
                }
                index += 1;
            }
            if group.is_subtract {
                removals.extend(group_lists);
            } else if !group_lists.is_empty() {
                adds.push(union_postings(&group_lists));
            }
        }
        let mut result = if adds.is_empty() {
            Vec::new()
        } else {
            let mut iter = adds.into_iter();
            let first = iter.next().unwrap_or_default();
            iter.fold(first, |acc, next| intersect_postings(&acc, &next))
        };
        if !removals.is_empty() {
            let remove = union_postings(&removals);
            result = without_postings(&result, &remove);
        }
        Ok(result)
    }

    fn cache_expanded_postings(
        &self,
        key: &str,
        strategy: &str,
        refs: &[u64],
        pending: &[LabelMatcher],
    ) {
        let started = Instant::now();
        let mut postings = ListPostings::new(refs.to_vec());
        let encoded = crate::postings_codec::diff_varint_snappy_with_matchers_encode(
            &mut postings,
            refs.len(),
            &key.to_string(),
            pending,
        );
        self.stats.update(|s| {
            s.cached_postings_compressions += 1;
            s.cached_postings_compression_time_sum += started.elapsed();
            s.cached_postings_original_size_sum += refs.len() * 4;
            match &encoded {
                Ok(data) => s.cached_postings_compressed_size_sum += data.len(),
                Err(_) => s.cached_postings_compression_errors += 1,
            }
        });
        match encoded {
            Ok(data) => self.block.index_cache.StoreExpandedPostings(
                &self.block.user_id,
                self.block.meta.ulid,
                key.to_string(),
                strategy.to_string(),
                data,
            ),
            Err(err) => tracing::warn!(
                block = %self.block.meta.ulid,
                matchers_key = key,
                %err,
                "can't encode expanded postings cache"
            ),
        }
    }

    fn fetch_cached_expanded_postings(
        &self,
        key: &str,
        strategy: &str,
    ) -> Result<Option<(Vec<u64>, Vec<LabelMatcher>)>, String> {
        let (data, ok) = self.block.index_cache.FetchExpandedPostings(
            &(),
            &self.block.user_id,
            self.block.meta.ulid,
            key.to_string(),
            strategy.to_string(),
        );
        let Some(data) = data.filter(|_| ok) else {
            return Ok(None);
        };
        let started = Instant::now();
        let decoded = crate::postings_codec::diff_varint_snappy_matchers_decode(&data);
        self.stats.update(|s| {
            s.cached_postings_decompressions += 1;
            s.cached_postings_decompression_time_sum += started.elapsed();
            if decoded.is_err() {
                s.cached_postings_decompression_errors += 1;
            }
        });
        let Ok((mut postings, cached_key, pending)) = decoded else {
            return Ok(None);
        };
        if cached_key != key {
            return Ok(None);
        }
        match crate::postings_codec::expand_postings(&mut postings) {
            Ok(refs) => Ok(Some((refs, pending))),
            Err(_) => Ok(None),
        }
    }
    /// Go: bucketIndexReader.loadSeries.
    pub fn load_series(
        &self,
        ids: &[SeriesRef],
        refetch: bool,
        start: u64,
        end: u64,
        loaded: &mut BucketIndexLoadedSeries,
        stats: &SafeQueryStats,
    ) -> Result<(), String> {
        self.load_series_inner(
            ids,
            refetch,
            start,
            end,
            None,
            &|| false,
            stats,
            &mut |id, entry| {
                loaded.add_series(id, entry.to_vec());
            },
        )
    }

    /// Reads `[start, end)` once and hands every series entry of `ids` (sorted) to `sink`.
    /// Records the Go `recordLoadSeriesStats` counters. `index_size` clamps refetch ranges.
    #[allow(clippy::too_many_arguments)]
    fn load_series_inner(
        &self,
        ids: &[SeriesRef],
        refetch: bool,
        start: u64,
        end: u64,
        index_size: Option<u64>,
        is_canceled: &CancelFn,
        stats: &SafeQueryStats,
        sink: &mut dyn FnMut(SeriesRef, &[u8]),
    ) -> Result<(), String> {
        let started = Instant::now();
        let result = self.load_series_range(
            ids,
            refetch,
            start,
            end,
            index_size,
            is_canceled,
            stats,
            sink,
        );
        stats.update(|s| {
            if refetch {
                s.series_refetches += 1;
            } else {
                s.series_fetch_duration_sum += started.elapsed();
            }
            s.series_fetched += ids.len();
            s.series_fetched_size_sum += end.saturating_sub(start) as usize;
        });
        result
    }

    #[allow(clippy::too_many_arguments)]
    fn load_series_range(
        &self,
        ids: &[SeriesRef],
        refetch: bool,
        start: u64,
        end: u64,
        index_size: Option<u64>,
        is_canceled: &CancelFn,
        stats: &SafeQueryStats,
        sink: &mut dyn FnMut(SeriesRef, &[u8]),
    ) -> Result<(), String> {
        check_canceled(is_canceled)?;
        if ids.is_empty() {
            return Ok(());
        }
        let data = self
            .block
            .read_index_range(start as i64, end.saturating_sub(start) as i64)
            .map_err(|e| e.to_string())?;
        let mut pos = start;
        for (i, id) in ids.iter().copied().enumerate() {
            if id < pos || id < start {
                return Err(format!("cannot reverse reader: offset {pos}, at {id}"));
            }
            let rel = (id - start) as usize;
            let Some(slice) = data.get(rel..) else {
                return Err(format!(
                    "fetching series {id} from block {}: unexpected EOF",
                    self.block.meta.ulid
                ));
            };
            let (series_size, varint_len) = read_uvarint(slice).map_err(|e| {
                format!(
                    "fetching series {id} from block {}: {e}",
                    self.block.meta.ulid
                )
            })?;
            let body_start = varint_len;
            let body_end = body_start.saturating_add(series_size as usize);
            if body_end > slice.len() {
                if i == 0 && refetch {
                    return Err(format!(
                        "invalid remaining size, even after refetch, read {}, expected {series_size}",
                        slice.len().saturating_sub(body_start)
                    ));
                }
                let mut next_end = id
                    .saturating_add(MAX_VARINT_LEN64)
                    .saturating_add(series_size)
                    .saturating_add(1);
                if let Some(size) = index_size {
                    if next_end > size {
                        next_end = size.max(id.saturating_add(1));
                    }
                }
                return self.load_series_inner(
                    &ids[i..],
                    true,
                    id,
                    next_end,
                    index_size,
                    is_canceled,
                    stats,
                    sink,
                );
            }
            sink(id, &slice[body_start..body_end]);
            pos = id.saturating_add(body_end as u64);
        }
        Ok(())
    }

    pub fn preload_series(
        &self,
        ids: &[SeriesRef],
        stats: &SafeQueryStats,
    ) -> Result<BucketIndexLoadedSeries, String> {
        let mut loaded = BucketIndexLoadedSeries::new();
        if ids.is_empty() {
            return Ok(loaded);
        }
        self.load_series(
            ids,
            false,
            ids[0],
            ids[0] + MAX_SERIES_SIZE,
            &mut loaded,
            stats,
        )?;
        Ok(loaded)
    }

    pub fn label_names(&self) -> Result<Vec<String>, String> {
        Self::block_on(self.block.index_header_reader.label_names()).map_err(|e| e.to_string())
    }

    pub fn label_values(&self, label_name: &str) -> Result<Vec<String>, String> {
        let offsets = Self::block_on(
            self.block
                .index_header_reader
                .label_values_offsets(label_name, "", None),
        )
        .map_err(|e| e.to_string())?;
        Ok(offsets.into_iter().map(|o| o.label_value).collect())
    }

    /// Go: `indexHeaderReader.LabelValuesOffsets(ctx, name, prefix, nil)`.
    pub fn label_values_postings_offsets(
        &self,
        label_name: &str,
        prefix: &str,
    ) -> Result<Vec<PostingListOffset>, String> {
        Self::block_on(
            self.block
                .index_header_reader
                .label_values_offsets(label_name, prefix, None),
        )
        .map_err(|e| e.to_string())
    }

    /// Go: `indexHeaderReader.PostingsOffset`; `None` when the value is not in the block.
    pub fn exact_postings_offset(&self, name: &str, value: &str) -> Result<Option<Range>, String> {
        match self.postings_offset(name, value) {
            Ok(off) => Ok(Some(off)),
            Err(err) if err == "not found" => Ok(None),
            Err(err) => Err(err),
        }
    }

    pub fn series_labels(&self, id: SeriesRef) -> Result<Labels, String> {
        if self.block.has_index_header {
            return self.read_series_entry(id).map(|(labels, _)| labels);
        }
        let id = self.unscale_ref(id)?;
        self.index()
            .and_then(|index| index.series_labels(id).map_err(|e| e.to_string()))
    }

    pub fn series(&self, id: SeriesRef) -> Result<(Labels, Vec<ChunkMeta>), String> {
        if self.block.has_index_header {
            return self.read_series_entry(id);
        }
        let id = self.unscale_ref(id)?;
        self.index()
            .and_then(|index| index.series(id).map_err(|e| e.to_string()))
    }

    pub fn read_series_refs(
        &self,
        postings: &[u64],
    ) -> Result<Vec<(u64, Labels, Vec<crate::series_refs::seriesChunkRef>)>, String> {
        let mut out = Vec::with_capacity(postings.len());
        for id in postings {
            let (labels, chunks) = self.series(*id)?;
            let refs = chunks
                .into_iter()
                .map(|c| crate::series_refs::seriesChunkRef {
                    blockID: self.block.meta.ulid,
                    segmentFile: (c.ref_id >> 32) as u32,
                    segFileOffset: c.ref_id as u32,
                    length: 0,
                    minTime: c.min_time,
                    maxTime: c.max_time,
                })
                .collect();
            out.push((*id, labels, refs));
        }
        Ok(out)
    }

    pub fn close(&self) {
        if !self.closed.swap(true, Ordering::SeqCst) {
            self.block.release_reader();
        }
    }
}

impl Drop for BucketIndexReader {
    fn drop(&mut self) {
        self.close();
    }
}

/// The canonical matchers key is name + operator + value + NUL (pkg/storage/tsdb/indexcache),
/// which is ambiguous when a name or value contains operator characters or NUL: such matcher
/// sets must not share cache or in-flight entries with other matcher sets.
pub(crate) fn matchers_key_is_ambiguous(matchers: &[LabelMatcher]) -> bool {
    matchers.iter().any(|m| {
        m.name.contains(['=', '!', '~', '\0'])
            || m.value.contains('\0')
            || m.value.starts_with(['=', '~'])
    })
}

/// Whether a matcher set can use Go's shared unescaped E2 key: only plain equality matchers
/// whose canonical name + "=" + value + NUL encoding is unambiguous.
fn matchers_use_go_e2_key(matchers: &[LabelMatcher]) -> bool {
    matchers.iter().all(|m| m.match_type == MatchType::Equal)
        && !matchers_key_is_ambiguous(matchers)
}

/// Injective key for matcher sets that must not share Go's E2 namespace. Each matcher is
/// encoded as an operator byte followed by length-prefixed name and value, so any byte
/// sequence (including operators and NUL) maps to exactly one key.
fn typed_matcher_cache_key(matchers: &[LabelMatcher]) -> LabelMatchersKey {
    let mut sorted: Vec<&LabelMatcher> = matchers.iter().collect();
    sorted.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then_with(|| a.match_type.as_str().cmp(b.match_type.as_str()))
            .then_with(|| a.value.cmp(&b.value))
    });
    let mut out = String::new();
    for m in sorted {
        let op = match m.match_type {
            MatchType::Equal => b'=',
            MatchType::NotEqual => b'!',
            MatchType::RegexMatch => b'~',
            MatchType::RegexNotMatch => b'n',
        };
        out.push(op as char);
        out.push_str(&m.name.len().to_string());
        out.push(':');
        out.push_str(&m.name);
        out.push_str(&m.value.len().to_string());
        out.push(':');
        out.push_str(&m.value);
    }
    out
}

fn matcher_cache_key(matchers: &[LabelMatcher]) -> LabelMatchersKey {
    let converted: Vec<mimir_storage::tsdb_blocks::indexcache::LabelMatcher> = matchers
        .iter()
        .map(|m| {
            let ty = match m.match_type {
                MatchType::Equal => mimir_storage::tsdb_blocks::indexcache::MatchType::Equal,
                MatchType::NotEqual => mimir_storage::tsdb_blocks::indexcache::MatchType::NotEqual,
                MatchType::RegexMatch => {
                    mimir_storage::tsdb_blocks::indexcache::MatchType::RegexMatch
                }
                MatchType::RegexNotMatch => {
                    mimir_storage::tsdb_blocks::indexcache::MatchType::RegexNotMatch
                }
            };
            mimir_storage::tsdb_blocks::indexcache::LabelMatcher::new(ty, &m.name, &m.value)
        })
        .collect();
    mimir_storage::tsdb_blocks::indexcache::canonical_label_matchers_key(&converted)
}

fn postings_cache_key(label: &Label) -> LabelMatchersKey {
    format!("{}={}", label.name, label.value)
}

/// Go `decodePostings` + the key check of `fetchPostings`: only entries written with the
/// upstream snappy codec for exactly this label, and without pending matchers, are usable.
fn decode_cached_postings(data: &[u8], expected_key: &str) -> Option<Vec<u64>> {
    let (mut postings, key, pending) =
        crate::postings_codec::diff_varint_snappy_matchers_decode(data).ok()?;
    if !pending.is_empty() || key != expected_key {
        return None;
    }
    crate::postings_codec::expand_postings(&mut postings).ok()
}

/// Decodes one big-endian postings list: a 4-byte count followed by `count` 4-byte refs.
fn decode_postings_slice(data: &[u8]) -> Result<Vec<u64>, String> {
    let mut dec = Decbuf::new(data);
    let count = dec.be32().map_err(|e| e.to_string())? as usize;
    let expected = count
        .checked_mul(4)
        .ok_or_else(|| "postings length overflow".to_string())?;
    if dec.len() < expected {
        return Err(format!(
            "invalid postings list: expected {expected} bytes, got {}",
            dec.len()
        ));
    }
    let mut refs = Vec::with_capacity(count);
    for _ in 0..count {
        refs.push(u64::from(dec.be32().map_err(|e| e.to_string())?));
    }
    Ok(refs)
}

fn read_uvarint(mut data: &[u8]) -> Result<(u64, usize), String> {
    let mut value = 0u64;
    let mut shift = 0u32;
    for i in 0..10 {
        let Some((&byte, rest)) = data.split_first() else {
            return Err("unexpected EOF".to_string());
        };
        data = rest;
        if byte < 0x80 {
            if i == 9 && byte > 1 {
                return Err("varint overflow".to_string());
            }
            return Ok((value | ((byte as u64) << shift), i + 1));
        }
        value |= ((byte & 0x7f) as u64) << shift;
        shift += 7;
    }
    Err("varint overflow".to_string())
}

fn union_postings(lists: &[Vec<u64>]) -> Vec<u64> {
    let mut all: Vec<u64> = lists.iter().flatten().copied().collect();
    all.sort_unstable();
    all.dedup();
    all
}

fn intersect_postings(a: &[u64], b: &[u64]) -> Vec<u64> {
    let mut out = Vec::new();
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out
}

fn without_postings(full: &[u64], remove: &[u64]) -> Vec<u64> {
    let mut out = Vec::with_capacity(full.len());
    let mut j = 0usize;
    for &id in full {
        while j < remove.len() && remove[j] < id {
            j += 1;
        }
        if j == remove.len() || remove[j] != id {
            out.push(id);
        }
    }
    out
}
/// In-memory index-header reader used to exercise bucket paths without a
/// separate on-disk index-header writer.
pub struct IndexBytesHeaderReader {
    index: Arc<IndexReader>,
    postings_ranges: BTreeMap<(String, String), Range>,
}

impl IndexBytesHeaderReader {
    pub fn new(index_bytes: Vec<u8>) -> Result<Self, String> {
        let postings_ranges = parse_index_postings_ranges(&index_bytes)?;
        Ok(Self {
            index: Arc::new(
                IndexReader::from_bytes(Bytes::from(index_bytes)).map_err(|e| e.to_string())?,
            ),
            postings_ranges,
        })
    }

    pub fn index(&self) -> Arc<IndexReader> {
        self.index.clone()
    }
}

#[async_trait::async_trait]
impl IndexHeaderReader for IndexBytesHeaderReader {
    async fn close(&self) -> Result<(), IndexHeaderError> {
        Ok(())
    }

    async fn index_version(&self) -> Result<i32, IndexHeaderError> {
        Ok(self.index.version() as i32)
    }

    async fn postings_offset(
        &self,
        name: &str,
        value: &str,
    ) -> Result<mimir_storage::indexheader::Range, IndexHeaderError> {
        match self
            .postings_ranges
            .get(&(name.to_string(), value.to_string()))
        {
            Some(off) => Ok(mimir_storage::indexheader::Range::new(off.start, off.end)),
            None => Err(IndexHeaderError::NotFoundRange),
        }
    }

    async fn lookup_symbol(&self, offset: u32) -> Result<String, IndexHeaderError> {
        self.index
            .lookup_symbol(offset)
            .map(str::to_string)
            .map_err(|e| IndexHeaderError::Other(e.to_string()))
    }

    async fn symbols_reader(&self) -> Result<Arc<dyn SymbolsReader>, IndexHeaderError> {
        Ok(Arc::new(IndexBytesSymbolsReader {
            index: self.index.clone(),
        }))
    }

    async fn label_values_offsets(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<Arc<dyn LabelFilter>>,
    ) -> Result<Vec<PostingListOffset>, IndexHeaderError> {
        Ok(self
            .postings_ranges
            .range((name.to_string(), String::new())..)
            .take_while(|((entry_name, _), _)| entry_name == name)
            .filter(|((_, value), _)| value.starts_with(prefix))
            .filter(|((_, value), _)| filter.as_ref().is_none_or(|f| f.matches(value)))
            .map(|((_, value), off)| PostingListOffset {
                label_value: value.clone(),
                off: *off,
            })
            .collect())
    }

    async fn label_names(&self) -> Result<Vec<String>, IndexHeaderError> {
        Ok(self.index.label_names())
    }
}

/// Parses the postings offset table into exact per-label-value ranges.
/// `Range.start` points at the entry count and `Range.end` at the CRC, matching
/// the index-header reader contract.
fn parse_index_postings_ranges(
    index_bytes: &[u8],
) -> Result<BTreeMap<(String, String), Range>, String> {
    let toc = mimir_tsdb::index::IndexToc::parse(index_bytes).map_err(|e| e.to_string())?;
    let table_offset = usize::try_from(toc.postings_table).map_err(|_| "invalid TOC")?;
    let table = index_bytes
        .get(table_offset..)
        .ok_or_else(|| "postings offset table out of bounds".to_string())?;
    if table.len() < 8 {
        return Err("short postings offset table".to_string());
    }
    let payload_len =
        u32::from_be_bytes(table[..4].try_into().map_err(|_| "short table")?) as usize;
    let payload = table
        .get(4..4 + payload_len)
        .ok_or_else(|| "postings offset table payload out of bounds".to_string())?;
    let mut dec = Decbuf::new(payload);
    let count = dec.be32().map_err(|e| e.to_string())?;
    let mut entries: Vec<(String, String, u64)> = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let key_count = dec.uvarint().map_err(|e| e.to_string())?;
        if key_count != 2 {
            return Err(format!("unexpected postings offset key count {key_count}"));
        }
        let name = dec.uvarint_str().map_err(|e| e.to_string())?.to_string();
        let value = dec.uvarint_str().map_err(|e| e.to_string())?.to_string();
        let offset = dec.uvarint64().map_err(|e| e.to_string())?;
        entries.push((name, value, offset));
    }

    let mut out = BTreeMap::new();
    for (i, (name, value, offset)) in entries.iter().enumerate() {
        let start = (*offset as i64).saturating_add(4);
        let end = match entries.get(i + 1) {
            Some((_, _, next)) => (*next as i64).saturating_sub(4),
            // Go: the last posting list ends at the start of the label
            // indices table minus the CRC32.
            None => (toc.label_indices_table as i64).saturating_sub(4),
        };
        out.insert((name.clone(), value.clone()), Range::new(start, end));
    }
    Ok(out)
}

struct IndexBytesSymbolsReader {
    index: Arc<IndexReader>,
}

impl SymbolsReader for IndexBytesSymbolsReader {
    fn read(&self, offset: u32) -> Result<String, IndexHeaderError> {
        self.index
            .lookup_symbol(offset)
            .map(str::to_string)
            .map_err(|e| IndexHeaderError::Other(e.to_string()))
    }

    fn read_batch(
        &self,
        offsets: &[u32],
        out_data: &mut String,
        out_bounds: &mut Vec<usize>,
    ) -> Result<(), IndexHeaderError> {
        out_data.clear();
        out_bounds.clear();
        out_bounds.reserve(offsets.len() + 1);
        out_bounds.push(0);
        for &offset in offsets {
            let sym = self
                .index
                .lookup_symbol(offset)
                .map_err(|e| IndexHeaderError::Other(e.to_string()))?;
            out_data.push_str(sym);
            out_bounds.push(out_data.len());
        }
        Ok(())
    }
}

/// Convenience for constructing a BucketBlock backed by a raw TSDB index.
pub fn test_bucket_block(
    meta: mimir_storage::BlockMeta,
    index_bytes: Vec<u8>,
    bucket: Arc<dyn crate::bucket::BucketReader>,
) -> Result<BucketBlock, String> {
    let header = Arc::new(IndexBytesHeaderReader::new(index_bytes)?);
    Ok(BucketBlock::new(
        "test-user".to_string(),
        meta,
        bucket,
        "test-dir".to_string(),
        crate::bucket::new_noop_index_cache(),
        header,
        crate::partitioner::new_gap_based_partitioners(1, 1, 1, None),
    ))
}

#[cfg(test)]
mod perf_w3_symbol_table_tests {
    use super::*;

    #[test]
    fn symbol_table_dedupes_and_ranks_in_ascending_offset_order() {
        let pairs = [(40u32, 7u32), (7, 900), (40, 900), (100_000, 3), (3, 40)];
        let table = SymbolTable::build(&pairs).unwrap();
        let offsets = table.offsets().to_vec();
        assert_eq!(offsets, vec![3, 7, 40, 900, 100_000]);
        for (rank, offset) in offsets.iter().enumerate() {
            assert_eq!(Some(rank), table.index_of(*offset));
        }
        assert_eq!(None, table.index_of(8));
        assert_eq!(None, table.index_of(u32::MAX));
    }

    #[test]
    fn symbol_table_handles_empty_input_and_rejects_the_empty_slot_marker() {
        let table = SymbolTable::build(&[]).unwrap();
        let offsets = table.offsets().to_vec();
        assert!(offsets.is_empty());
        assert_eq!(None, table.index_of(0));
        assert!(SymbolTable::build(&[(1, u32::MAX)]).is_err());
    }

    #[test]
    fn symbol_table_matches_sort_dedup_for_collision_heavy_offsets() {
        let pairs: Vec<(u32, u32)> = (0..5_000u32)
            .map(|i| (i.wrapping_mul(2_654_435_761) % 70_001, (i * 17) % 311))
            .collect();
        let mut expected: Vec<u32> = pairs.iter().flat_map(|&(a, b)| [a, b]).collect();
        expected.sort_unstable();
        expected.dedup();
        let table = SymbolTable::build(&pairs).unwrap();
        let offsets = table.offsets().to_vec();
        assert_eq!(offsets, expected);
        for (rank, offset) in expected.iter().enumerate() {
            assert_eq!(Some(rank), table.index_of(*offset));
        }
    }

    #[test]
    fn labels_from_symbols_sorts_unsorted_names_and_reports_unresolved_symbols() {
        let data = "__name__jobmetricapi".to_string();
        let resolved = PackedSymbols::new(data, vec![0, 8, 11, 17, 20]);
        let strs = resolved.strs();
        assert_eq!(strs, vec!["__name__", "job", "metric", "api"]);
        let pairs = [(11u32, 33u32), (2, 20)];
        // offsets 2 -> "__name__", 11 -> "job"; values 20 -> "api"... map via a table built on these.
        let table = SymbolTable::build(&[(2, 20), (11, 33)]).unwrap();
        let offsets = table.offsets().to_vec();
        assert_eq!(offsets, vec![2, 11, 20, 33]);
        let mut scratch = Vec::new();
        let labels = BucketIndexReader::labels_from_symbols(
            &pairs,
            &table,
            &strs,
            &resolved.encoded,
            &mut scratch,
        )
        .unwrap();
        let collected: Vec<(String, String)> = labels
            .iter()
            .map(|(n, v)| (n.to_string(), v.to_string()))
            .collect();
        assert_eq!(
            collected,
            vec![
                ("__name__".to_string(), "metric".to_string()),
                ("job".to_string(), "api".to_string())
            ]
        );
        let err = BucketIndexReader::labels_from_symbols(
            &[(5, 6)],
            &table,
            &strs,
            &resolved.encoded,
            &mut scratch,
        )
        .unwrap_err();
        assert!(err.contains("was not resolved"), "{err}");
    }

    #[test]
    fn build_and_remap_unsorted_symbols_and_drop_reuse() {
        // Unsorted symbol table (symbols_lex_sorted == false): ["z_lbl", "a_lbl", "val"]
        let resolved = PackedSymbols::new("z_lbla_lblval".to_string(), vec![0, 5, 10, 13]);
        let strs = resolved.strs();
        assert!(!strs.windows(2).all(|w| w[0] <= w[1]));

        let mut sym_pairs = [(10u32, 30u32), (20, 30)];
        let table = SymbolTable::build_and_remap(&mut sym_pairs).unwrap();
        assert_eq!(table.offsets(), &[10, 20, 30]);
        let mut scratch = Vec::new();
        let mut builder = BatchLabelsBuilder::new();
        BucketIndexReader::labels_from_symbols_into(
            &sym_pairs,
            &table.tmp_to_rank,
            &strs,
            &resolved.encoded,
            false,
            &mut scratch,
            &mut builder,
        )
        .unwrap();
        let labels = builder.finish().into_iter().next().unwrap();
        assert_eq!(
            labels,
            Labels::from_sorted_slice(&[("a_lbl", "val"), ("z_lbl", "val")])
        );

        // Sorted symbol table + unsorted pairs triggers rollback and scratch sort.
        let sorted_res = PackedSymbols::new("a_lblvalz_lbl".to_string(), vec![0, 5, 8, 13]);
        let sorted_strs = sorted_res.strs();
        let mut unsorted_pairs = [(30u32, 20u32), (10, 20)];
        let table2 = SymbolTable::build_and_remap(&mut unsorted_pairs).unwrap();
        let mut builder2 = BatchLabelsBuilder::new();
        BucketIndexReader::labels_from_symbols_into(
            &unsorted_pairs,
            &table2.tmp_to_rank,
            &sorted_strs,
            &sorted_res.encoded,
            true,
            &mut scratch,
            &mut builder2,
        )
        .unwrap();
        let labels2 = builder2.finish().into_iter().next().unwrap();
        assert_eq!(
            labels2,
            Labels::from_sorted_slice(&[("a_lbl", "val"), ("z_lbl", "val")])
        );

        // u32::MAX returns exact error and Drop clears slots before TLS reuse.
        let err = SymbolTable::build_and_remap(&mut [(1, u32::MAX)]).unwrap_err();
        assert_eq!(err, format!("symbol {} was not resolved", u32::MAX));
        drop(table);
        drop(table2);
        let reused = SymbolTable::build_and_remap(&mut [(99, 100)]).unwrap();
        assert_eq!(reused.offsets(), &[99, 100]);
        assert_eq!(reused.index_of(10), None);
        assert_eq!(reused.index_of(99), Some(0));
    }

    #[test]
    fn labels_from_symbols_handles_duplicate_symbols_duplicate_names_and_empty_strings() {
        // Duplicate symbol strings at distinct offsets:
        // off 10 -> "", off 20 -> "dup", off 30 -> "dup", off 40 -> "val_a", off 50 -> "val_b", off 60 -> "z"
        let resolved = PackedSymbols::new(
            "dupdupval_aval_bz".to_string(),
            vec![0, 0, 3, 6, 11, 16, 17],
        );
        let strs = resolved.strs();
        assert_eq!(strs, vec!["", "dup", "dup", "val_a", "val_b", "z"]);
        let symbols_lex_sorted = strs.windows(2).all(|w| w[0] <= w[1]);
        assert!(symbols_lex_sorted);

        let mut scratch = Vec::new();
        let mut builder = BatchLabelsBuilder::new();

        // Series 0: empty name + empty value, empty name + value, duplicate label name "dup", non-empty + empty value (fast path).
        let mut s0 = [(10u32, 10u32), (10, 40), (20, 40), (30, 50), (60, 10)];
        let t0 = SymbolTable::build_and_remap(&mut s0).unwrap();
        BucketIndexReader::labels_from_symbols_into(
            &s0,
            &t0.tmp_to_rank,
            &strs,
            &resolved.encoded,
            symbols_lex_sorted,
            &mut scratch,
            &mut builder,
        )
        .unwrap();

        // Series 1: duplicate symbol string in reverse rank order (30 before 20) + empty name at end -> triggers rollback & sort.
        let mut s1 = [(60u32, 10u32), (30, 50), (20, 40), (10, 10)];
        let t1 = SymbolTable::build_and_remap(&mut s1).unwrap();
        BucketIndexReader::labels_from_symbols_into(
            &s1,
            &t1.tmp_to_rank,
            &strs,
            &resolved.encoded,
            symbols_lex_sorted,
            &mut scratch,
            &mut builder,
        )
        .unwrap();

        let out = builder.finish();
        assert_eq!(out.len(), 2);
        assert_eq!(
            out[0].as_bytes(),
            Labels::from_sorted_slice(&[
                ("", ""),
                ("", "val_a"),
                ("dup", "val_a"),
                ("dup", "val_b"),
                ("z", ""),
            ])
            .as_bytes()
        );
        assert_eq!(
            out[1].as_bytes(),
            Labels::from_sorted_slice(&[("", ""), ("dup", "val_b"), ("dup", "val_a"), ("z", ""),])
                .as_bytes()
        );
    }

    #[test]
    fn decode_series_batch_streaming_compacts_sparse_filtered_arena_and_keeps_dense_zero_copy() {
        use mimir_storage::shipper::{BlockMeta, BlockStats, SourceType, ThanosMeta};
        use mimir_tsdb::index::{IndexWriter, INDEX_FILENAME};

        const N: usize = 100;
        let mut all_labels: Vec<Labels> = (0..N)
            .map(|i| {
                let keep = if i == 0 || i == N - 1 { "yes" } else { "no" };
                let dense_keep = if i % 5 != 0 { "yes" } else { "no" };
                let pod = format!("pod-{i:04}-0123");
                Labels::from_pairs([
                    ("__name__", "http_requests_total"),
                    ("pod", pod.as_str()),
                    ("z_dense", dense_keep),
                    ("z_keep", keep),
                ])
            })
            .collect();
        all_labels.sort();

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(INDEX_FILENAME);
        let mut writer = IndexWriter::new(&path).unwrap();
        let mut symbols: Vec<String> = all_labels
            .iter()
            .flat_map(|l| l.iter().flat_map(|(n, v)| [n.to_string(), v.to_string()]))
            .collect();
        symbols.sort();
        symbols.dedup();
        for sym in &symbols {
            writer.add_symbol(sym).unwrap();
        }
        for (i, l) in all_labels.iter().enumerate() {
            writer
                .add_series(
                    i as u64,
                    l,
                    &[ChunkMeta {
                        ref_id: 8,
                        min_time: 0,
                        max_time: 100,
                        chunk: None,
                    }],
                )
                .unwrap();
        }
        writer.close().unwrap();
        let index_bytes = std::fs::read(&path).unwrap();

        let ulid = ulid::Ulid::from_parts(1, 99);
        let meta = BlockMeta {
            ulid,
            min_time: 0,
            max_time: 100,
            stats: BlockStats::default(),
            compaction: Default::default(),
            version: 1,
            out_of_order: false,
            thanos: ThanosMeta {
                version: 1,
                labels: BTreeMap::new(),
                source: SourceType::Test,
                segment_files: vec!["000001".to_string()],
                ..Default::default()
            },
        };
        let mut objects = HashMap::new();
        objects.insert(format!("{ulid}/{INDEX_FILENAME}"), index_bytes.clone());
        objects.insert(format!("{ulid}/chunks/000001"), Vec::new());
        let bucket = Arc::new(crate::bucket::ObjectBucketReader::new(objects));
        let block = test_bucket_block(meta, index_bytes, bucket).unwrap();
        let reader = block.index_reader(Arc::new(
            crate::bucket_index_postings::WorstCaseFetchedDataStrategy {
                posting_list_actual_size_factor: 1.0,
            },
        ));
        let all_matcher =
            LabelMatcher::new(MatchType::Equal, "__name__", "http_requests_total").unwrap();
        let ids = reader
            .expanded_postings(std::slice::from_ref(&all_matcher))
            .unwrap();
        assert_eq!(ids.len(), N);
        let entries = reader
            .preload_series_entries_arena_with_cancel(&ids, &|| false)
            .unwrap();

        // Sparse filter (>50% dropped): only 2 of 100 survive -> repacked tightly back-to-back.
        let sparse_pending = LabelMatcher::new(MatchType::Equal, "z_keep", "yes").unwrap();
        let mut stats = QueryStats::default();
        let mut refs_arena = Vec::new();
        let sparse_out = reader
            .decode_series_batch_streaming(
                &ids,
                &entries,
                0,
                0,
                100,
                None,
                None,
                None,
                true,
                std::slice::from_ref(&all_matcher),
                std::slice::from_ref(&sparse_pending),
                false,
                &mut stats,
                &mut refs_arena,
            )
            .unwrap();
        assert_eq!(sparse_out.len(), 2);
        let tight_end0 =
            sparse_out[0].0.as_bytes().as_ptr() as usize + sparse_out[0].0.as_bytes().len();
        assert_eq!(
            sparse_out[1].0.as_bytes().as_ptr() as usize,
            tight_end0,
            "sparse filtered batch must repack into a tight contiguous BytesMut"
        );

        // Dense filter (80 of 100 survive, surviving_bytes * 2 >= arena_cap): stays zero-copy
        // with arena gaps from the 20 dropped series preserved.
        let dense_pending = LabelMatcher::new(MatchType::Equal, "z_dense", "yes").unwrap();
        refs_arena.clear();
        let dense_out = reader
            .decode_series_batch_streaming(
                &ids,
                &entries,
                0,
                0,
                100,
                None,
                None,
                None,
                true,
                std::slice::from_ref(&all_matcher),
                std::slice::from_ref(&dense_pending),
                false,
                &mut stats,
                &mut refs_arena,
            )
            .unwrap();
        assert_eq!(dense_out.len(), 80);
        let span = dense_out.last().unwrap().0.as_bytes().as_ptr() as usize
            + dense_out.last().unwrap().0.as_bytes().len()
            - dense_out[0].0.as_bytes().as_ptr() as usize;
        let sum_bytes: usize = dense_out.iter().map(|(l, _)| l.as_bytes().len()).sum();
        assert!(
            span > sum_bytes,
            "dense batch should stay zero-copy in initial arena (span={span}, sum_bytes={sum_bytes})"
        );
    }
}

#[cfg(test)]
mod perf_w6e_symbol_tests;
