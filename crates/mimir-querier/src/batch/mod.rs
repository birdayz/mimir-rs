//! Ported from github.com/grafana/mimir/pkg/querier/batch/.
//!
//! Batch-oriented chunk iterators and deterministic merging of overlapping
//! store-gateway chunks.

use std::cmp::Ordering;
use std::collections::VecDeque;
#[cfg(test)]
use std::sync::Arc;

use mimir_storage::chunk::histogram_pool::HISTOGRAM_POOL_MAX;
#[cfg(test)]
use mimir_storage::chunk::EncodedChunk;
use mimir_storage::chunk::{
    Batch, ChunkError, ChunkRef, Encoding, Iterator as ChunkIterator, SamplePair, ValueType,
    BATCH_SIZE,
};
use mimir_storage::series::{Labels, SeriesIterator, StorageError};

/// Go `iteratorAdapter.Err`: wraps a chunk iterator error while retaining the
/// original typed error as the cause.
#[derive(Debug)]
struct ChunkReadError {
    labels: Labels,
    source: StorageError,
}

impl std::fmt::Display for ChunkReadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let text = self.source.to_string();
        let text = match text.as_str() {
            "unexpected end of chunk bitstream" => "EOF",
            other => other,
        };
        write!(f, "error reading chunks for series {}: {text}", self.labels)
    }
}

impl std::error::Error for ChunkReadError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

#[derive(Clone, Debug)]
pub struct ChunkSlice {
    pub from: i64,
    pub through: i64,
    pub data: ChunkRef,
}

impl ChunkSlice {
    pub fn new(from: i64, through: i64, data: impl Into<ChunkRef>) -> Self {
        Self {
            from,
            through,
            data: data.into(),
        }
    }

    pub fn from_encoding_id_and_bytes(
        from: i64,
        through: i64,
        id: u8,
        bytes: bytes::Bytes,
    ) -> Result<Self, ChunkError> {
        Ok(Self {
            from,
            through,
            data: ChunkRef::from_encoding_id_and_bytes(id, bytes)?,
        })
    }
}

mod go_merge;
mod go_merge_float;

use go_merge::GoMergeAdapter;
use go_merge_float::FloatGoMergeAdapter;

/// Go `partitionChunks`: chunks sorted by `From` with Go's exact (unstable) `slices.SortFunc`
/// pdqsort, then packed into the first group whose last chunk ends before they start. Equal starts
/// must keep Go's order because it decides which group wins a timestamp conflict.
pub fn partition_chunks(chunks: &mut [ChunkSlice]) -> Vec<Vec<ChunkSlice>> {
    match chunks.len() {
        0 => return Vec::new(),
        1 => return vec![vec![chunks[0].clone()]],
        _ => {}
    }
    mimir_common::gosort::sort_by(chunks, |a, b| a.from < b.from);
    partition_sorted_chunks(chunks.iter().cloned())
}

fn partition_chunks_owned(mut chunks: Vec<ChunkSlice>) -> Vec<Vec<ChunkSlice>> {
    if chunks.len() > 1 {
        mimir_common::gosort::sort_by(&mut chunks, |a, b| a.from < b.from);
    }
    partition_sorted_chunks(chunks.into_iter())
}

fn partition_sorted_chunks(chunks: impl Iterator<Item = ChunkSlice>) -> Vec<Vec<ChunkSlice>> {
    let mut groups: Vec<Vec<ChunkSlice>> = Vec::new();
    for chunk in chunks {
        match groups
            .iter_mut()
            .find(|group| group.last().is_some_and(|last| last.through < chunk.from))
        {
            Some(group) => group.push(chunk),
            None => groups.push(vec![chunk]),
        }
    }
    groups
}

fn is_non_overlapping(chunks: &[ChunkSlice]) -> bool {
    if !chunks.iter().all(|c| c.from <= c.through) {
        return false;
    }
    if chunks.is_sorted_by_key(|chunk| chunk.from) {
        return chunks.windows(2).all(|w| w[0].through < w[1].from);
    }
    let mut bounds: Vec<(i64, i64)> = chunks.iter().map(|c| (c.from, c.through)).collect();
    bounds.sort_unstable();
    bounds.windows(2).all(|w| w[0].1 < w[1].0)
}

#[derive(Clone)]
enum PendingValue {
    Float(f64),
    Histogram(Box<mimir_tsdb::chunkenc::Histogram>),
    FloatHistogram(Box<mimir_tsdb::chunkenc::FloatHistogram>),
}

#[derive(Clone)]
struct PendingSample {
    vt: ValueType,
    t: i64,
    value: PendingValue,
    chunk_through: i64,
}

#[derive(Clone, Default)]
struct PendingBatch {
    floats: [(i64, f64); BATCH_SIZE],
    start: usize,
    len: usize,
    chunk_through: i64,
    other: VecDeque<PendingSample>,
}

impl PendingBatch {
    fn new() -> Self {
        Self {
            floats: [(0, 0.0); BATCH_SIZE],
            start: 0,
            len: 0,
            chunk_through: i64::MIN,
            other: VecDeque::new(),
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.len == 0 && self.other.is_empty()
    }

    #[inline]
    fn total_len(&self) -> usize {
        self.len + self.other.len()
    }

    fn push(&mut self, sample: PendingSample) {
        debug_assert_eq!(self.len, 0, "flat and boxed lanes must stay disjoint");
        self.other.push_back(sample);
    }

    #[inline]
    fn migrate_floats_to_other(&mut self) {
        if self.len > 0 {
            self.other.reserve(self.len);
            for i in 0..self.len {
                let (t, v) = self.floats[self.start + i];
                self.other.push_back(PendingSample {
                    vt: ValueType::Float,
                    t,
                    value: PendingValue::Float(v),
                    chunk_through: self.chunk_through,
                });
            }
            self.start = 0;
            self.len = 0;
        }
    }

    fn position(&self, timestamp: i64) -> Option<usize> {
        if !self.other.is_empty() {
            return self.other.iter().position(|sample| sample.t >= timestamp);
        }
        (0..self.len).find(|&idx| self.floats[self.start + idx].0 >= timestamp)
    }

    fn take_at(&mut self, idx: usize) -> PendingSample {
        if !self.other.is_empty() {
            return self.other.remove(idx).expect("pending index");
        }
        let at = self.start + idx;
        let (t, value) = self.floats[at];
        self.floats.copy_within(at + 1..self.start + self.len, at);
        self.len -= 1;
        if self.len == 0 {
            self.start = 0;
        }
        PendingSample {
            vt: ValueType::Float,
            t,
            value: PendingValue::Float(value),
            chunk_through: self.chunk_through,
        }
    }

    fn split_off(&mut self, idx: usize) -> Self {
        let mut tail = Self::new();
        if !self.other.is_empty() {
            tail.other = self.other.split_off(idx);
            tail.chunk_through = self.chunk_through;
            return tail;
        }
        tail.floats[..self.len - idx]
            .copy_from_slice(&self.floats[self.start + idx..self.start + self.len]);
        tail.start = 0;
        tail.len = self.len - idx;
        tail.chunk_through = self.chunk_through;
        self.len = idx;
        if self.len == 0 {
            self.start = 0;
        }
        tail
    }
}

/// Go's nonOverlappingIterator sits under mergeIterator and iteratorAdapter. The adapter fetches
/// batches of 1, 2, 4, 8, 12 samples and the merge decodes one batch ahead, so a corrupt sample
/// can already be hit while the caller still consumes the previous batch. This fast path keeps
/// its historical bulk shape but mirrors that read-ahead schedule into pending, so Seek observes
/// decode errors at the same operation as Go.
struct NonOverlappingIterator {
    chunks: Vec<ChunkSlice>,
    next_chunk_idx: usize,
    cur_iter: Option<Box<dyn ChunkIterator>>,
    reuse_iter: Option<Box<dyn ChunkIterator>>,
    cur_chunk_through: i64,
    /// iteratorAdapter's current batch. Samples are consumed from the front.
    curr: PendingBatch,
    /// nonOverlappingIterator's current batch, decoded one merge call ahead of `curr`.
    read_ahead: PendingBatch,
    emitted: Option<PendingSample>,
    /// True once a Next/Seek advanced the adapter past the batch containing `emitted`.
    /// iteratorAdapter.Seek only reuses its current batch while Index < Length.
    batch_exhausted: bool,
    /// Error visible to the caller. Go only surfaces constructor and Seek errors here;
    /// mid-stream failures stay latent until a Seek.
    err: Option<mimir_storage::series::StorageError>,
    latent_err: Option<mimir_storage::series::StorageError>,
    /// iteratorAdapter batch-size ramp: 1, 2, 4, 8, 12.
    batch_size: usize,
    /// false once a scan fallback observed a non-float/terminal value; do not retry
    /// the optional bulk fill on this chunk.
    cur_fill_ok: bool,
    #[allow(clippy::vec_box)]
    hbox: Vec<Box<mimir_tsdb::chunkenc::Histogram>>,
    #[allow(clippy::vec_box)]
    fhbox: Vec<Box<mimir_tsdb::chunkenc::FloatHistogram>>,
}

impl NonOverlappingIterator {
    fn new(chunks: Vec<ChunkSlice>) -> Self {
        Self {
            chunks,
            next_chunk_idx: 0,
            cur_iter: None,
            reuse_iter: None,
            cur_chunk_through: i64::MIN,
            curr: PendingBatch::new(),
            read_ahead: PendingBatch::new(),
            emitted: None,
            batch_exhausted: false,
            err: None,
            latent_err: None,
            batch_size: 1,
            cur_fill_ok: true,
            hbox: Vec::new(),
            fhbox: Vec::new(),
        }
    }

    #[inline]
    fn recycle_value(&mut self, value: PendingValue) {
        match value {
            PendingValue::Histogram(b) => {
                if self.hbox.len() < HISTOGRAM_POOL_MAX {
                    self.hbox.push(b);
                }
            }
            PendingValue::FloatHistogram(b) => {
                if self.fhbox.len() < HISTOGRAM_POOL_MAX {
                    self.fhbox.push(b);
                }
            }
            PendingValue::Float(_) => {}
        }
    }

    #[allow(clippy::vec_box)]
    fn recycle_batch_values(
        batch: &mut PendingBatch,
        hbox: &mut Vec<Box<mimir_tsdb::chunkenc::Histogram>>,
        fhbox: &mut Vec<Box<mimir_tsdb::chunkenc::FloatHistogram>>,
    ) {
        batch.start = 0;
        batch.len = 0;
        for sample in batch.other.drain(..) {
            match sample.value {
                PendingValue::Histogram(b) => {
                    if hbox.len() < HISTOGRAM_POOL_MAX {
                        hbox.push(b);
                    }
                }
                PendingValue::FloatHistogram(b) => {
                    if fhbox.len() < HISTOGRAM_POOL_MAX {
                        fhbox.push(b);
                    }
                }
                PendingValue::Float(_) => {}
            }
        }
    }

    #[inline]
    fn set_emitted(&mut self, sample: PendingSample) {
        if let Some(old) = self.emitted.replace(sample) {
            self.recycle_value(old.value);
        }
    }

    #[inline]
    fn clear_emitted(&mut self) {
        if let Some(old) = self.emitted.take() {
            self.recycle_value(old.value);
        }
    }

    fn prime(&mut self) {
        // Go's newMergeIterator calls Next(1) on every partition before returning.
        if self.open_next_chunk(None, true) {
            self.decode_read_ahead(1, true);
        }
    }

    fn record_decode_error(&mut self, err: mimir_storage::series::StorageError, initial: bool) {
        if initial {
            self.err = Some(err);
        } else {
            self.latent_err = Some(err);
        }
    }

    fn open_next_chunk(&mut self, min_through: Option<i64>, initial: bool) -> bool {
        while self.next_chunk_idx < self.chunks.len() {
            let idx = self.next_chunk_idx;
            self.next_chunk_idx += 1;
            let chunk = &self.chunks[idx];
            if let Some(ts) = min_through {
                if chunk.through < ts {
                    continue;
                }
            }
            let iter = chunk.data.new_iterator(self.reuse_iter.take());
            if let Some(err) = iter.err() {
                self.record_decode_error(StorageError::new(err), initial);
                self.reuse_iter = None;
                self.cur_iter = None;
                return false;
            }
            self.cur_chunk_through = chunk.through;
            self.cur_iter = Some(iter);
            self.cur_fill_ok = true;
            return true;
        }
        self.reuse_iter = None;
        self.cur_iter = None;
        false
    }

    /// Decode up to `count` samples from the current chunk into `read_ahead`.
    ///
    /// Matches nonOverlappingIterator.Next(size): a batch never spans chunk boundaries; if the
    /// current chunk has samples, decoding stops when it ends, and the next call advances to the
    /// following chunk. If the current chunk is already exhausted, advancing happens in this
    /// same call, as Go's nonOverlappingIterator.next() loop does.
    fn decode_read_ahead(&mut self, count: usize, initial: bool) {
        let mut produced = 0;
        while produced < count {
            if self.cur_iter.is_none() && !self.open_next_chunk(None, initial) {
                break;
            }
            let chunk_through = self.cur_chunk_through;
            let iter = self.cur_iter.as_mut().expect("open chunk");

            // Preserve PendingBatch's one-lane invariant: once a non-float sample is
            // present, all remaining samples use the boxed lane.
            if self.cur_fill_ok && self.read_ahead.other.is_empty() && self.read_ahead.len == 0 {
                let ra = &mut self.read_ahead;
                let from = ra.start + ra.len;
                let n = iter
                    .fill_float_samples(&mut ra.floats[from..from + (count - produced)], i64::MAX);
                if n > 0 {
                    ra.len += n;
                    ra.chunk_through = chunk_through;
                    produced += n;
                    continue;
                }
            }

            let vt = iter.scan();
            match vt {
                ValueType::None => {
                    self.cur_fill_ok = false;
                    if let Some(err) = iter.err() {
                        self.record_decode_error(StorageError::new(err), initial);
                        break;
                    }
                    if produced > 0 || self.next_chunk_idx >= self.chunks.len() {
                        break;
                    }
                    self.reuse_iter = self.cur_iter.take();
                }
                ValueType::Float => {
                    self.cur_fill_ok = false;
                    let sp = iter.value();
                    let ra = &mut self.read_ahead;
                    if ra.other.is_empty() {
                        ra.migrate_floats_to_other();
                        ra.chunk_through = chunk_through;
                        ra.other.push_back(PendingSample {
                            vt,
                            t: sp.timestamp,
                            value: PendingValue::Float(sp.value),
                            chunk_through,
                        });
                    } else {
                        ra.push(PendingSample {
                            vt,
                            t: sp.timestamp,
                            value: PendingValue::Float(sp.value),
                            chunk_through,
                        });
                    }
                    produced += 1;
                }
                ValueType::Histogram => {
                    self.cur_fill_ok = false;
                    let mut h = self.hbox.pop().unwrap_or_default();
                    let t = iter.at_histogram_into(&mut h);
                    let ra = &mut self.read_ahead;
                    if ra.other.is_empty() {
                        ra.migrate_floats_to_other();
                    }
                    ra.chunk_through = chunk_through;
                    ra.other.push_back(PendingSample {
                        vt,
                        t,
                        value: PendingValue::Histogram(h),
                        chunk_through,
                    });
                    produced += 1;
                }
                ValueType::FloatHistogram => {
                    self.cur_fill_ok = false;
                    let mut h = self.fhbox.pop().unwrap_or_default();
                    let t = iter.at_float_histogram_into(&mut h);
                    let ra = &mut self.read_ahead;
                    if ra.other.is_empty() {
                        ra.migrate_floats_to_other();
                    }
                    ra.chunk_through = chunk_through;
                    ra.other.push_back(PendingSample {
                        vt,
                        t,
                        value: PendingValue::FloatHistogram(h),
                        chunk_through,
                    });
                    produced += 1;
                }
            }
        }
    }

    fn ensure_batch(&mut self) {
        if !self.curr.is_empty() {
            return;
        }
        // The caller is advancing past the adapter's current batch, so its last sample is no
        // longer the current sample for Seek's in-batch fast path.
        self.batch_exhausted = true;
        // mergeIterator merges the nonOverlappingIterator's current batch into its stream,
        // then the nonOverlappingIterator reads the next batch with the adapter's size.
        if self.curr.len == 0 && self.read_ahead.len == 0 {
            std::mem::swap(&mut self.curr.other, &mut self.read_ahead.other);
            std::mem::swap(
                &mut self.curr.chunk_through,
                &mut self.read_ahead.chunk_through,
            );
            std::mem::swap(&mut self.curr.start, &mut self.read_ahead.start);
            std::mem::swap(&mut self.curr.len, &mut self.read_ahead.len);
        } else {
            std::mem::swap(&mut self.curr, &mut self.read_ahead);
        }
        if self.curr.is_empty() {
            return;
        }
        let read_size = self.batch_size;
        self.batch_size = (self.batch_size * 2).min(BATCH_SIZE);
        self.decode_read_ahead(read_size, false);
    }

    fn next_sample(&mut self) -> ValueType {
        self.ensure_batch();
        if self.curr.is_empty() {
            return ValueType::None;
        }
        let sample = self.curr.take_at(0);
        let vt = sample.vt;
        self.set_emitted(sample);
        self.batch_exhausted = false;
        vt
    }

    fn advance(&mut self) -> ValueType {
        self.next_sample()
    }

    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        if dst.is_empty() {
            return (0, ValueType::Float);
        }
        let mut n = 0;
        let mut boundary = None;
        while n < dst.len() {
            self.ensure_batch();
            if self.curr.is_empty() {
                return if n == 0 {
                    (0, ValueType::None)
                } else {
                    (n, ValueType::Float)
                };
            }
            if let Some(through) = boundary {
                let curr_through = if self.curr.other.is_empty() {
                    self.curr.chunk_through
                } else {
                    self.curr.other.front().expect("other front").chunk_through
                };
                if curr_through != through {
                    return (n, ValueType::Float);
                }
            }
            if !self.curr.other.is_empty() {
                if self.curr.other.front().expect("other front").vt != ValueType::Float {
                    let sample = self.curr.take_at(0);
                    let vt = sample.vt;
                    self.set_emitted(sample);
                    self.batch_exhausted = false;
                    return (n, vt);
                }
                let sample = self.curr.take_at(0);
                let PendingValue::Float(value) = sample.value else {
                    unreachable!("float value type")
                };
                boundary = Some(sample.chunk_through);
                dst[n] = (sample.t, value);
                n += 1;
                self.set_emitted(sample);
                self.batch_exhausted = false;
                if dst[n - 1].0 >= stop_after_t {
                    return (n, ValueType::Float);
                }
                continue;
            }

            let available = self.curr.len;
            let limit = available.min(dst.len() - n);
            let stop_at = if stop_after_t == i64::MAX {
                None
            } else {
                (0..limit).find(|&idx| self.curr.floats[self.curr.start + idx].0 >= stop_after_t)
            };
            let take = stop_at.map_or(limit, |idx| idx + 1);
            let base = self.curr.start;
            dst[n..n + take].copy_from_slice(&self.curr.floats[base..base + take]);
            let last_t = dst[n + take - 1].0;
            boundary = Some(self.curr.chunk_through);
            n += take;
            self.set_emitted(PendingSample {
                vt: ValueType::Float,
                t: last_t,
                value: PendingValue::Float(dst[n - 1].1),
                chunk_through: self.curr.chunk_through,
            });
            self.curr.start += take;
            self.curr.len -= take;
            if self.curr.len == 0 {
                self.curr.start = 0;
            }
            self.batch_exhausted = false;
            if stop_at.is_some() || last_t >= stop_after_t {
                return (n, ValueType::Float);
            }
        }
        (n, ValueType::Float)
    }

    fn next_float_batch_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        // Go's iteratorAdapter.AtST is not implemented and always returns 0
        // (pkg/querier/batch/batch.go:175-179), so the ST lane must stay zeroed.
        let cap = dst.len().min(st_dst.len());
        if cap == 0 {
            return (0, ValueType::Float);
        }
        let (n, vt) = self.next_float_batch(&mut dst[..cap], stop_after_t);
        st_dst[..n].fill(0);
        (n, vt)
    }

    fn seek_decode(&mut self, timestamp: i64) -> Option<PendingSample> {
        loop {
            if self.cur_iter.is_none() || self.cur_chunk_through < timestamp {
                if self.cur_iter.is_some() {
                    self.reuse_iter = self.cur_iter.take();
                }
                if !self.open_next_chunk(Some(timestamp), false) {
                    if let Some(err) = self.latent_err.take() {
                        self.err = Some(err);
                    }
                    return None;
                }
            }
            let chunk_through = self.cur_chunk_through;
            let iter = self.cur_iter.as_mut().expect("open chunk");
            let vt = iter.find_at_or_after(timestamp);
            match vt {
                ValueType::None => {
                    if let Some(err) = iter.err() {
                        self.err = Some(StorageError::new(err));
                        return None;
                    }
                    self.reuse_iter = self.cur_iter.take();
                }
                ValueType::Float => {
                    let sp = iter.value();
                    return Some(PendingSample {
                        vt,
                        t: sp.timestamp,
                        value: PendingValue::Float(sp.value),
                        chunk_through,
                    });
                }
                ValueType::Histogram => {
                    let mut h = self.hbox.pop().unwrap_or_default();
                    let t = iter.at_histogram_into(&mut h);
                    return Some(PendingSample {
                        vt,
                        t,
                        value: PendingValue::Histogram(h),
                        chunk_through,
                    });
                }
                ValueType::FloatHistogram => {
                    let mut h = self.fhbox.pop().unwrap_or_default();
                    let t = iter.at_float_histogram_into(&mut h);
                    return Some(PendingSample {
                        vt,
                        t,
                        value: PendingValue::FloatHistogram(h),
                        chunk_through,
                    });
                }
            }
        }
    }

    fn seek_to(&mut self, timestamp: i64) -> ValueType {
        if self.err.is_some() {
            return ValueType::None;
        }
        // iteratorAdapter.Seek first tries its current batch without consulting the child.
        // Once a Next call has advanced past that batch, the last emitted sample is stale.
        if !self.batch_exhausted {
            if let Some(current) = &self.emitted {
                if current.t >= timestamp {
                    return current.vt;
                }
            }
        }
        if let Some(idx) = self.curr.position(timestamp) {
            for _ in 0..idx {
                let discarded = self.curr.take_at(0);
                self.recycle_value(discarded.value);
            }
            let sample = self.curr.take_at(0);
            let vt = sample.vt;
            self.set_emitted(sample);
            return vt;
        }
        // chunkIterator.Seek first reuses its read-ahead batch when the target leaves at
        // least size=1 sample after it. The raw cursor is already past the batch, so the
        // merge's next read-ahead starts immediately after it, just like Go.
        if let Some(idx) = self.read_ahead.position(timestamp) {
            if idx + 1 < self.read_ahead.total_len() {
                let mut batch = self.read_ahead.split_off(idx);
                Self::recycle_batch_values(&mut self.read_ahead, &mut self.hbox, &mut self.fhbox);
                Self::recycle_batch_values(&mut self.curr, &mut self.hbox, &mut self.fhbox);
                let sample = batch.take_at(0);
                let vt = sample.vt;
                self.curr = batch;
                self.set_emitted(sample);
                self.batch_exhausted = false;
                self.batch_size = 1;
                self.decode_read_ahead(1, false);
                return vt;
            }
        }

        // The current batch cannot satisfy the seek: Go's mergeIterator.Seek re-seeks every
        // partition, and nonOverlappingIterator.Err() reports the failed chunk.
        Self::recycle_batch_values(&mut self.curr, &mut self.hbox, &mut self.fhbox);
        Self::recycle_batch_values(&mut self.read_ahead, &mut self.hbox, &mut self.fhbox);
        if let Some(err) = self.latent_err.take() {
            // FindAtOrAfter starts a fresh chunk iterator only when AtT is past the seek
            // target; otherwise the latched decode error wins.
            let rewind = self.cur_chunk_through >= timestamp
                && self
                    .cur_iter
                    .as_ref()
                    .is_some_and(|iter| iter.timestamp() > timestamp);
            if !rewind {
                self.err = Some(err);
                self.clear_emitted();
                return ValueType::None;
            }
            let chunk_idx = self.next_chunk_idx - 1;
            let old_iter = self.cur_iter.take();
            self.cur_iter = Some(self.chunks[chunk_idx].data.new_iterator(old_iter));
        }
        let Some(sample) = self.seek_decode(timestamp) else {
            self.clear_emitted();
            return ValueType::None;
        };
        let vt = sample.vt;
        self.set_emitted(sample);
        self.batch_exhausted = false;
        // mergeIterator.Seek builds a one-sample batch and reads one sample ahead; the
        // adapter's batch-size ramp restarts at 1.
        self.batch_size = 1;
        self.decode_read_ahead(1, false);
        vt
    }

    fn at(&self) -> (i64, f64) {
        match self.emitted.as_ref().map(|s| (&s.value, s.t)) {
            Some((PendingValue::Float(v), t)) => (t, *v),
            _ => (0, 0.0),
        }
    }

    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        match self.emitted.as_ref().map(|s| (&s.value, s.t)) {
            Some((PendingValue::Histogram(h), t)) => {
                (t, super::block::integer_histogram_to_prom_for_batch(h))
            }
            _ => (0, Default::default()),
        }
    }

    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        match self.emitted.as_ref().map(|s| (&s.value, s.t)) {
            Some((PendingValue::FloatHistogram(h), t)) => {
                (t, super::block::float_histogram_to_prom_for_batch(h))
            }
            Some((PendingValue::Histogram(h), t)) => (
                t,
                super::block::float_histogram_to_prom_for_batch(&h.to_float()),
            ),
            _ => (0, Default::default()),
        }
    }

    fn at_tsdb_float_histogram(&self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        match self.emitted.as_ref().map(|s| (&s.value, s.t)) {
            Some((PendingValue::FloatHistogram(h), t)) => (t, (**h).clone()),
            Some((PendingValue::Histogram(h), t)) => (t, h.to_float()),
            _ => (0, Default::default()),
        }
    }

    fn at_tsdb_float_histogram_into(&self, dst: &mut mimir_tsdb::chunkenc::FloatHistogram) -> i64 {
        match self.emitted.as_ref().map(|s| (&s.value, s.t)) {
            Some((PendingValue::FloatHistogram(h), t)) => {
                mimir_storage::chunk::histogram_pool::copy_float_histogram_into(h, dst);
                t
            }
            Some((PendingValue::Histogram(h), t)) => {
                h.to_float_in_place(dst);
                t
            }
            _ => {
                *dst = Default::default();
                0
            }
        }
    }

    fn at_t(&self) -> i64 {
        self.emitted.as_ref().map_or(0, |sample| sample.t)
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.err.clone()
    }
}

enum BatchInner {
    NonOverlapping(Box<NonOverlappingIterator>),
    Merged(Box<GoMergeAdapter>),
    MergedFloat(Box<FloatGoMergeAdapter>),
}

/// Min-heap over group indices keyed by each group's next timestamp. A literal port of Go
/// `container/heap` (`Init`, `Fix(0)`, `Pop`) with `Less(i, j) = key(i) < key(j)`: which of several
/// groups holding the same timestamp is popped first depends on the exact swap sequence, and that
/// order decides `decideTimestampConflict` (`pkg/querier/batch/merge.go`).
#[derive(Default)]
struct GoTimestampHeap {
    items: Vec<usize>,
}

impl GoTimestampHeap {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            items: Vec::with_capacity(capacity),
        }
    }

    fn clear(&mut self) {
        self.items.clear();
    }

    fn push_unordered(&mut self, group: usize) {
        self.items.push(group);
    }

    fn init(&mut self, key: &impl Fn(usize) -> i64) {
        let n = self.items.len();
        for i in (0..n / 2).rev() {
            self.down(i, n, key);
        }
    }

    fn top(&self) -> Option<usize> {
        self.items.first().copied()
    }

    /// `heap.Fix(h, 0)`: the top's key changed.
    fn fix_top(&mut self, key: &impl Fn(usize) -> i64) {
        let n = self.items.len();
        self.down(0, n, key);
    }

    /// `heap.Pop(h)` discarding the popped group.
    fn pop_top(&mut self, key: &impl Fn(usize) -> i64) {
        let Some(last) = self.items.len().checked_sub(1) else {
            return;
        };
        self.items.swap(0, last);
        self.down(0, last, key);
        self.items.pop();
    }

    fn down(&mut self, i0: usize, n: usize, key: &impl Fn(usize) -> i64) -> bool {
        let mut i = i0;
        loop {
            let j1 = 2 * i + 1;
            if j1 >= n {
                break;
            }
            let mut j = j1;
            let j2 = j1 + 1;
            if j2 < n && key(self.items[j2]) < key(self.items[j1]) {
                j = j2;
            }
            if key(self.items[j]) >= key(self.items[i]) {
                break;
            }
            self.items.swap(i, j);
            i = j;
        }
        i > i0
    }
}

pub struct BatchIterator {
    inner: BatchInner,
    labels: Labels,
}

impl BatchIterator {
    pub fn new(labels: Labels, chunks: &[ChunkSlice]) -> Self {
        Self::from_chunks(labels, chunks.to_vec())
    }

    pub fn from_chunks(labels: Labels, mut chunks: Vec<ChunkSlice>) -> Self {
        let inner = if is_non_overlapping(&chunks) {
            if chunks.len() > 1 && !chunks.is_sorted_by_key(|chunk| chunk.from) {
                chunks.sort_by_key(|chunk| chunk.from);
            }
            BatchInner::NonOverlapping(Box::new({
                let mut iter = NonOverlappingIterator::new(chunks);
                iter.prime();
                iter
            }))
        } else {
            let all_xor = chunks
                .iter()
                .all(|c| c.data.encoding() == Encoding::PrometheusXorChunk);
            let groups = partition_chunks_owned(chunks);
            if all_xor {
                BatchInner::MergedFloat(Box::new(FloatGoMergeAdapter::new(groups)))
            } else {
                BatchInner::Merged(Box::new(GoMergeAdapter::new(groups)))
            }
        };
        Self { inner, labels }
    }
}

impl SeriesIterator for BatchIterator {
    fn supports_float_prefetch(&self) -> bool {
        true
    }

    fn next(&mut self) -> ValueType {
        match &mut self.inner {
            BatchInner::NonOverlapping(it) => it.advance(),
            BatchInner::Merged(it) => it.next(),
            BatchInner::MergedFloat(it) => it.next(),
        }
    }
    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        match &mut self.inner {
            BatchInner::NonOverlapping(it) => it.next_float_batch(dst, stop_after_t),
            BatchInner::Merged(it) => it.next_float_batch(dst, stop_after_t),
            BatchInner::MergedFloat(it) => it.next_float_batch(dst, stop_after_t),
        }
    }
    fn next_float_batch_with_st(
        &mut self,
        dst: &mut [(i64, f64)],
        st_dst: &mut [i64],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let cap = dst.len().min(st_dst.len());
        if cap == 0 {
            return (0, ValueType::Float);
        }
        let dst = &mut dst[..cap];
        let st_dst = &mut st_dst[..cap];
        match &mut self.inner {
            BatchInner::NonOverlapping(it) => {
                it.next_float_batch_with_st(dst, st_dst, stop_after_t)
            }
            BatchInner::Merged(it) => {
                // Go `iteratorAdapter.AtST` is explicitly unimplemented and returns 0 for
                // every path (pkg/querier/batch/batch.go:175-179). The merged batch may still
                // carry XOR2 start timestamps internally, so force the public ST lane to 0.
                let (n, vt) = it.next_float_batch(dst, stop_after_t);
                st_dst[..n].fill(0);
                (n, vt)
            }
            BatchInner::MergedFloat(it) => {
                let (n, vt) = it.next_float_batch(dst, stop_after_t);
                st_dst[..n].fill(0);
                (n, vt)
            }
        }
    }
    fn seek(&mut self, timestamp: i64) -> ValueType {
        match &mut self.inner {
            BatchInner::NonOverlapping(it) => it.seek_to(timestamp),
            BatchInner::Merged(it) => it.seek(timestamp),
            BatchInner::MergedFloat(it) => it.seek(timestamp),
        }
    }
    fn at(&self) -> (i64, f64) {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at(),
            BatchInner::Merged(it) => it.float(),
            BatchInner::MergedFloat(it) => it.float(),
        }
    }
    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_histogram(),
            BatchInner::Merged(it) => {
                let mut histogram = mimir_tsdb::chunkenc::Histogram::default();
                let t = it.histogram_into(&mut histogram);
                if t == 0 && histogram == Default::default() {
                    (0, Default::default())
                } else {
                    (
                        t,
                        super::block::integer_histogram_to_prom_for_batch(&histogram),
                    )
                }
            }
            BatchInner::MergedFloat(_) => (0, Default::default()),
        }
    }
    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_float_histogram(),
            BatchInner::Merged(it) => {
                if let Some((timestamp, histogram)) = it.float_histogram() {
                    (
                        timestamp,
                        super::block::float_histogram_to_prom_for_batch(histogram),
                    )
                } else if let Some((timestamp, histogram)) = it.histogram() {
                    (
                        timestamp,
                        super::block::float_histogram_to_prom_for_batch(&histogram.to_float()),
                    )
                } else {
                    (0, Default::default())
                }
            }
            BatchInner::MergedFloat(_) => (0, Default::default()),
        }
    }
    fn at_tsdb_float_histogram(&self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_tsdb_float_histogram(),
            BatchInner::Merged(it) => {
                if let Some((timestamp, histogram)) = it.float_histogram() {
                    (timestamp, histogram.clone())
                } else if let Some((timestamp, histogram)) = it.histogram() {
                    (timestamp, histogram.to_float())
                } else {
                    (0, Default::default())
                }
            }
            BatchInner::MergedFloat(_) => (0, Default::default()),
        }
    }

    fn at_tsdb_float_histogram_into(&self, dst: &mut mimir_tsdb::chunkenc::FloatHistogram) -> i64 {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_tsdb_float_histogram_into(dst),
            BatchInner::Merged(it) => it.float_histogram_into(dst),
            BatchInner::MergedFloat(_) => {
                *dst = Default::default();
                0
            }
        }
    }
    fn at_t(&self) -> i64 {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_t(),
            BatchInner::Merged(it) => it.timestamp(),
            BatchInner::MergedFloat(it) => it.timestamp(),
        }
    }
    fn at_st(&self) -> i64 {
        // Go iteratorAdapter.AtST is unimplemented and returns 0 for every path
        // (pkg/querier/batch/batch.go:175-179).
        0
    }
    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        let err = match &self.inner {
            BatchInner::NonOverlapping(it) => it.err(),
            BatchInner::Merged(it) => it.err(),
            BatchInner::MergedFloat(it) => it.err(),
        }?;
        if err
            .to_string()
            .starts_with("error reading chunks for series ")
        {
            return Some(err);
        }
        Some(StorageError::new(ChunkReadError {
            labels: self.labels.clone(),
            source: err,
        }))
    }
}

pub fn new_chunk_merge_iterator(labels: Labels, chunks: &[ChunkSlice]) -> Box<dyn SeriesIterator> {
    Box::new(BatchIterator::new(labels, chunks))
}

pub fn new_chunk_merge_iterator_owned(
    labels: Labels,
    chunks: Vec<ChunkSlice>,
) -> Box<dyn SeriesIterator> {
    Box::new(BatchIterator::from_chunks(labels, chunks))
}

pub fn decide_timestamp_conflict(left: &Batch, right: &Batch) -> bool {
    let left_type = left.has_next();
    let right_type = right.has_next();
    if left_type == right_type {
        return match left_type {
            ValueType::Float => {
                let (_, l) = left.at();
                let (_, r) = right.at();
                l > r
            }
            ValueType::Histogram => {
                let Some((_, l)) = left.at_histogram() else {
                    return true;
                };
                let Some((_, r)) = right.at_histogram() else {
                    return false;
                };
                if l.count == r.count {
                    l.sum > r.sum
                } else {
                    l.count > r.count
                }
            }
            ValueType::FloatHistogram => {
                let Some((_, l)) = left.at_float_histogram() else {
                    return true;
                };
                let Some((_, r)) = right.at_float_histogram() else {
                    return false;
                };
                if l.count == r.count {
                    l.sum > r.sum
                } else {
                    l.count > r.count
                }
            }
            _ => true,
        };
    }
    if left_type == ValueType::FloatHistogram || right_type == ValueType::FloatHistogram {
        return left_type == ValueType::FloatHistogram;
    }
    if left_type == ValueType::Histogram || right_type == ValueType::Histogram {
        return left_type == ValueType::Histogram;
    }
    true
}

pub fn batch_at_time(batch: &Batch) -> i64 {
    batch.at_time()
}
pub fn batch_has_next(batch: &Batch) -> ValueType {
    batch.has_next()
}
pub fn batch_next(batch: &mut Batch) {
    batch.next();
}

#[allow(dead_code)]
fn _ordering_is_used(_: Ordering) {}
#[allow(dead_code)]
fn _sample_pair_is_used(_: SamplePair) {}
#[allow(dead_code)]
fn _batch_size_is_used() -> usize {
    BATCH_SIZE
}
#[allow(dead_code)]
fn _chunk_iterator_is_used(_: Option<Box<dyn ChunkIterator>>) {}

#[cfg(test)]
mod next_float_batch_tests {
    use super::*;
    use mimir_storage::chunk::{new_for_encoding, Encoding};

    fn float_chunk(from: i64, count: usize) -> ChunkSlice {
        let mut data = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
        for i in 0..count {
            let ts = from + i as i64 * 1000;
            data.add(SamplePair {
                timestamp: ts,
                value: (ts as f64).sqrt(),
            })
            .unwrap();
        }
        ChunkSlice::new(from, from + (count as i64 - 1) * 1000, data)
    }

    fn histogram_chunk(from: i64, count: usize) -> ChunkSlice {
        let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).unwrap();
        for i in 0..count {
            let h = mimir_tsdb::chunkenc::Histogram {
                count: i as u64,
                sum: i as f64,
                zero_threshold: 0.001,
                positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                    offset: 0,
                    length: 1,
                }],
                positive_buckets: vec![1],
                ..Default::default()
            };
            data.add_histogram(from + i as i64 * 1000, &h).unwrap();
        }
        ChunkSlice::new(from, from + (count as i64 - 1) * 1000, data)
    }

    type Trace = Vec<(ValueType, i64, u64)>;

    fn reference(chunks: &[ChunkSlice], stop: i64, cap: usize) -> Vec<(usize, ValueType, Trace)> {
        let mut it = BatchIterator::new(Labels::default(), chunks);
        let mut out = Vec::new();
        loop {
            let mut trace = Vec::new();
            let mut vt = ValueType::Float;
            while trace.len() < cap {
                vt = it.next();
                if vt != ValueType::Float {
                    break;
                }
                let (t, v) = it.at();
                trace.push((vt, t, v.to_bits()));
                if t >= stop {
                    break;
                }
            }
            let done = vt != ValueType::Float;
            out.push((trace.len(), vt, trace));
            if done {
                return out;
            }
            if out.len() > 10_000 {
                panic!("runaway");
            }
        }
    }

    fn merge_float_call_boundaries(calls: Vec<(usize, ValueType, Trace)>) -> (Trace, ValueType) {
        let mut trace = Trace::new();
        let mut terminal = ValueType::None;
        for (_, vt, mut call_trace) in calls {
            trace.append(&mut call_trace);
            terminal = vt;
        }
        (trace, terminal)
    }

    fn batched(chunks: &[ChunkSlice], stop: i64, cap: usize) -> Vec<(usize, ValueType, Trace)> {
        let mut it = BatchIterator::new(Labels::default(), chunks);
        let mut out = Vec::new();
        let mut dst = vec![(0i64, 0f64); cap];
        let sample_budget = chunks.iter().map(|chunk| chunk.data.len()).sum::<usize>() + 1;
        for _ in 0..=sample_budget {
            let (n, vt) = it.next_float_batch(&mut dst, stop);
            assert!(
                n > 0 || vt != ValueType::Float,
                "non-terminal batch must consume a sample: stop={stop} cap={cap}"
            );
            let trace = dst[..n]
                .iter()
                .map(|&(t, v)| (ValueType::Float, t, v.to_bits()))
                .collect();
            out.push((n, vt, trace));
            if vt != ValueType::Float {
                return out;
            }
        }
        panic!("next_float_batch did not reach a terminal sample: stop={stop} cap={cap}");
    }

    #[test]
    fn next_float_batch_matches_next_at() {
        let layouts: Vec<Vec<ChunkSlice>> = vec![
            vec![float_chunk(0, 100)],
            vec![
                float_chunk(0, 100),
                float_chunk(100_000, 7),
                float_chunk(107_000, 130),
            ],
            vec![
                float_chunk(0, 30),
                histogram_chunk(30_000, 20),
                float_chunk(50_000, 30),
            ],
            vec![histogram_chunk(0, 5)],
            vec![float_chunk(0, 100), float_chunk(50_000, 100)],
        ];
        for chunks in &layouts {
            for cap in [1usize, 3, 12, 64, 256] {
                for stop in [i64::MIN, 0, 40_000, i64::MAX] {
                    let want = merge_float_call_boundaries(reference(chunks, stop, cap));
                    let got = merge_float_call_boundaries(batched(chunks, stop, cap));
                    assert_eq!(want, got, "cap={cap} stop={stop}");
                }
            }
        }
    }

    #[test]
    fn batch_iterators_handoff_and_reuse_boxed_iterators_for_non_overlapping_and_merge() {
        use mimir_storage::chunk::ChunkError;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;

        #[derive(Debug)]
        struct TrackingResetIter {
            inner: Box<dyn ChunkIterator>,
            accepted: Arc<AtomicUsize>,
            rejected: Arc<AtomicUsize>,
        }

        impl ChunkIterator for TrackingResetIter {
            fn scan(&mut self) -> ValueType {
                self.inner.scan()
            }
            fn find_at_or_after(&mut self, time: i64) -> ValueType {
                self.inner.find_at_or_after(time)
            }
            fn value(&self) -> SamplePair {
                self.inner.value()
            }
            fn at_histogram(&mut self) -> (i64, mimir_tsdb::chunkenc::Histogram) {
                self.inner.at_histogram()
            }
            fn at_float_histogram(&mut self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
                self.inner.at_float_histogram()
            }
            fn at_histogram_ref(&self) -> Option<(i64, &mimir_tsdb::chunkenc::Histogram)> {
                self.inner.at_histogram_ref()
            }
            fn at_float_histogram_ref(
                &self,
            ) -> Option<(i64, &mimir_tsdb::chunkenc::FloatHistogram)> {
                self.inner.at_float_histogram_ref()
            }
            fn timestamp(&self) -> i64 {
                self.inner.timestamp()
            }
            fn at_st(&self) -> i64 {
                self.inner.at_st()
            }
            fn batch(&mut self, size: usize, value_type: ValueType) -> Batch {
                self.inner.batch(size, value_type)
            }
            fn err(&self) -> Option<ChunkError> {
                self.inner.err()
            }
            fn fill_float_samples(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> usize {
                self.inner.fill_float_samples(dst, stop_after_t)
            }
            fn fill_float_samples_with_st(
                &mut self,
                dst: &mut [(i64, f64)],
                st_dst: &mut [i64],
                stop_after_t: i64,
            ) -> usize {
                self.inner
                    .fill_float_samples_with_st(dst, st_dst, stop_after_t)
            }
            fn reset_chunk(&mut self, chunk: &mimir_storage::chunk::ChunkData) -> bool {
                let ok = self.inner.reset_chunk(chunk);
                if ok {
                    self.accepted.fetch_add(1, Ordering::Relaxed);
                } else {
                    self.rejected.fetch_add(1, Ordering::Relaxed);
                }
                ok
            }
        }

        #[derive(Debug, Default)]
        struct ReuseCounters {
            total_calls: AtomicUsize,
            some_reuse_calls: AtomicUsize,
            same_box_reused: AtomicUsize,
            clone_calls: AtomicUsize,
            reset_accepted: Arc<AtomicUsize>,
            reset_rejected: Arc<AtomicUsize>,
        }

        #[derive(Debug)]
        struct RecordingEncodedChunk {
            inner: Arc<dyn EncodedChunk>,
            counters: Arc<ReuseCounters>,
        }

        impl RecordingEncodedChunk {
            fn inner_mut(&mut self) -> &mut dyn EncodedChunk {
                if Arc::get_mut(&mut self.inner).is_none() {
                    self.inner = Arc::from(self.inner.clone_box());
                }
                Arc::get_mut(&mut self.inner).expect("uniquely owned after clone")
            }
        }

        impl EncodedChunk for RecordingEncodedChunk {
            fn add(
                &mut self,
                sample: SamplePair,
            ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
                self.inner_mut().add(sample)
            }
            fn add_histogram(
                &mut self,
                timestamp: i64,
                histogram: &mimir_tsdb::chunkenc::Histogram,
            ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
                self.inner_mut().add_histogram(timestamp, histogram)
            }
            fn add_float_histogram(
                &mut self,
                timestamp: i64,
                histogram: &mimir_tsdb::chunkenc::FloatHistogram,
            ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
                self.inner_mut().add_float_histogram(timestamp, histogram)
            }
            fn new_iterator(
                &self,
                reuse: Option<Box<dyn ChunkIterator>>,
            ) -> Box<dyn ChunkIterator> {
                self.counters.total_calls.fetch_add(1, Ordering::Relaxed);
                let prev_addr = reuse.as_ref().map(|it| {
                    self.counters
                        .some_reuse_calls
                        .fetch_add(1, Ordering::Relaxed);
                    &**it as *const dyn ChunkIterator as *const () as usize
                });
                let accepted_before = self.counters.reset_accepted.load(Ordering::Relaxed);
                let out = self.inner.new_iterator(reuse);
                let accepted_after = self.counters.reset_accepted.load(Ordering::Relaxed);
                if let Some(prev) = prev_addr {
                    if accepted_after > accepted_before {
                        let next_addr = &*out as *const dyn ChunkIterator as *const () as usize;
                        if next_addr == prev {
                            self.counters
                                .same_box_reused
                                .fetch_add(1, Ordering::Relaxed);
                        }
                        return out;
                    }
                }
                Box::new(TrackingResetIter {
                    inner: out,
                    accepted: Arc::clone(&self.counters.reset_accepted),
                    rejected: Arc::clone(&self.counters.reset_rejected),
                })
            }
            fn marshal(&self) -> Result<Vec<u8>, ChunkError> {
                self.inner.marshal()
            }
            fn unmarshal_from_buf(&mut self, buf: &[u8]) -> Result<(), ChunkError> {
                self.inner_mut().unmarshal_from_buf(buf)
            }
            fn encoding(&self) -> Encoding {
                self.inner.encoding()
            }
            fn len(&self) -> usize {
                self.inner.len()
            }
            fn as_bytes(&self) -> &[u8] {
                self.inner.as_bytes()
            }
            fn clone_box(&self) -> Box<dyn EncodedChunk> {
                self.counters.clone_calls.fetch_add(1, Ordering::Relaxed);
                Box::new(Self {
                    inner: Arc::clone(&self.inner),
                    counters: Arc::clone(&self.counters),
                })
            }
        }

        let wrap = |slice: ChunkSlice, counters: &Arc<ReuseCounters>| -> ChunkSlice {
            ChunkSlice::new(
                slice.from,
                slice.through,
                Arc::new(RecordingEncodedChunk {
                    inner: slice.data.into_arc(),
                    counters: Arc::clone(counters),
                }) as Arc<dyn EncodedChunk>,
            )
        };

        // 1. NonOverlappingIterator full scan across 3 compatible float chunks.
        {
            let counters = Arc::new(ReuseCounters::default());
            let chunks = vec![
                wrap(float_chunk(0, 5), &counters),
                wrap(float_chunk(10_000, 5), &counters),
                wrap(float_chunk(20_000, 5), &counters),
            ];
            let mut it = BatchIterator::new(Labels::default(), &chunks);
            assert_eq!(
                counters.clone_calls.load(Ordering::Relaxed),
                0,
                "ChunkSlice::clone and borrowed BatchIterator::new must only clone Arcs"
            );
            let mut got = Vec::new();
            while it.next() == ValueType::Float {
                got.push(it.at());
            }
            assert!(it.err().is_none());
            assert_eq!(got.len(), 15);
            assert_eq!(counters.total_calls.load(Ordering::Relaxed), 3);
            assert_eq!(counters.some_reuse_calls.load(Ordering::Relaxed), 2);
            assert_eq!(counters.reset_accepted.load(Ordering::Relaxed), 2);
            assert_eq!(counters.same_box_reused.load(Ordering::Relaxed), 2);
            assert_eq!(counters.reset_rejected.load(Ordering::Relaxed), 0);
            assert_eq!(counters.clone_calls.load(Ordering::Relaxed), 0);
        }

        // 2. NonOverlappingIterator seek across 3 compatible float chunks.
        {
            let counters = Arc::new(ReuseCounters::default());
            let chunks = vec![
                wrap(float_chunk(0, 5), &counters),
                wrap(float_chunk(10_000, 5), &counters),
                wrap(float_chunk(20_000, 5), &counters),
            ];
            let mut it = BatchIterator::new(Labels::default(), &chunks);
            assert_eq!(it.seek(2_000), ValueType::Float);
            assert_eq!(it.at().0, 2_000);
            assert_eq!(it.seek(12_000), ValueType::Float);
            assert_eq!(it.at().0, 12_000);
            assert_eq!(it.seek(22_000), ValueType::Float);
            assert_eq!(it.at().0, 22_000);
            assert_eq!(counters.total_calls.load(Ordering::Relaxed), 3);
            assert_eq!(counters.some_reuse_calls.load(Ordering::Relaxed), 2);
            assert_eq!(counters.reset_accepted.load(Ordering::Relaxed), 2);
            assert_eq!(counters.same_box_reused.load(Ordering::Relaxed), 2);
        }

        // 3. NonOverlappingIterator encoding change (float -> histogram -> histogram) falls back
        //    cleanly on mismatch and reuses again on the subsequent compatible chunk.
        {
            let counters = Arc::new(ReuseCounters::default());
            let chunks = vec![
                wrap(float_chunk(0, 3), &counters),
                wrap(histogram_chunk(10_000, 3), &counters),
                wrap(histogram_chunk(20_000, 3), &counters),
            ];
            let mut it = BatchIterator::new(Labels::default(), &chunks);
            let mut types = Vec::new();
            loop {
                let vt = it.next();
                if vt == ValueType::None {
                    break;
                }
                types.push((vt, it.at_t()));
            }
            assert!(it.err().is_none());
            assert_eq!(
                types,
                vec![
                    (ValueType::Float, 0),
                    (ValueType::Float, 1_000),
                    (ValueType::Float, 2_000),
                    (ValueType::Histogram, 10_000),
                    (ValueType::Histogram, 11_000),
                    (ValueType::Histogram, 12_000),
                    (ValueType::Histogram, 20_000),
                    (ValueType::Histogram, 21_000),
                    (ValueType::Histogram, 22_000),
                ]
            );
            assert_eq!(counters.total_calls.load(Ordering::Relaxed), 3);
            assert_eq!(counters.some_reuse_calls.load(Ordering::Relaxed), 2);
            assert_eq!(counters.reset_rejected.load(Ordering::Relaxed), 1);
            assert_eq!(counters.reset_accepted.load(Ordering::Relaxed), 1);
            assert_eq!(counters.same_box_reused.load(Ordering::Relaxed), 1);
        }

        // 4. FloatMergeIterator (overlapping XOR chunks) decodes the groups lazily and interleaved:
        // each group opens its first chunk fresh and only reuses its own finished iterator.
        {
            let counters = Arc::new(ReuseCounters::default());
            let chunks = vec![
                wrap(float_chunk(0, 5), &counters),      // [0..4000]
                wrap(float_chunk(2_000, 5), &counters),  // [2000..6000] overlaps chunk 0
                wrap(float_chunk(10_000, 5), &counters), // [10000..14000]
            ];
            let mut it = BatchIterator::new(Labels::default(), &chunks);
            let mut ts = Vec::new();
            while it.next() == ValueType::Float {
                ts.push(it.at().0);
            }
            assert!(it.err().is_none());
            assert_eq!(
                ts,
                vec![
                    0, 1_000, 2_000, 3_000, 4_000, 5_000, 6_000, 10_000, 11_000, 12_000, 13_000,
                    14_000
                ]
            );
            assert_eq!(counters.total_calls.load(Ordering::Relaxed), 3);
            assert_eq!(counters.some_reuse_calls.load(Ordering::Relaxed), 1);
            assert_eq!(counters.reset_accepted.load(Ordering::Relaxed), 1);
            assert_eq!(counters.same_box_reused.load(Ordering::Relaxed), 1);
            assert_eq!(counters.reset_rejected.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn merge_chunk_iterator_matches_go_merge_test_different_values_at_same_timestamp() {
        // Exact port of .ref/mimir/pkg/querier/batch/merge_test.go:162-189
        // ("different values at same timestamp") for both integer and float histograms.
        use mimir_proto::compat::CounterResetHint as ProtoHint;
        use mimir_storage::chunk::{new_for_encoding, Encoding};
        use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, Histogram, HistogramSpan};

        let make_int_chunk = |points: &[(i64, u64)]| -> ChunkSlice {
            let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).unwrap();
            for &(t, v) in points {
                let h = Histogram {
                    counter_reset_hint: CounterResetHint::UnknownCounterReset,
                    count: v,
                    sum: v as f64,
                    zero_threshold: 0.001,
                    positive_spans: vec![HistogramSpan {
                        offset: 0,
                        length: 1,
                    }],
                    positive_buckets: vec![1],
                    ..Default::default()
                };
                data.add_histogram(t, &h).expect("add histogram");
            }
            ChunkSlice::new(points.first().unwrap().0, points.last().unwrap().0, data)
        };

        let make_float_chunk = |points: &[(i64, u64)]| -> ChunkSlice {
            let mut data = new_for_encoding(Encoding::PrometheusFloatHistogramChunk).unwrap();
            for &(t, v) in points {
                let fh = FloatHistogram {
                    counter_reset_hint: CounterResetHint::UnknownCounterReset,
                    count: v as f64,
                    sum: v as f64,
                    zero_threshold: 0.001,
                    positive_spans: vec![HistogramSpan {
                        offset: 0,
                        length: 1,
                    }],
                    positive_buckets: vec![1.0],
                    ..Default::default()
                };
                data.add_float_histogram(t, &fh)
                    .expect("add float histogram");
            }
            ChunkSlice::new(points.first().unwrap().0, points.last().unwrap().0, data)
        };

        let c1_pts = [(0, 0), (1, 1), (4, 2), (5, 3), (7, 4)];
        let c2_pts = [(0, 7), (1, 8), (2, 9), (3, 10), (4, 11)];
        let expected = vec![
            (0, 7, ProtoHint::UnknownCounterReset as i32),
            (1, 8, ProtoHint::NotCounterReset as i32),
            (2, 9, ProtoHint::NotCounterReset as i32),
            (3, 10, ProtoHint::NotCounterReset as i32),
            (4, 11, ProtoHint::NotCounterReset as i32),
            (5, 3, ProtoHint::UnknownCounterReset as i32),
            (7, 4, ProtoHint::NotCounterReset as i32),
        ];

        // Integer histogram chunks
        let mut it = new_chunk_merge_iterator(
            Labels::from_strings(&["__name__", "foo"]),
            &[make_int_chunk(&c1_pts), make_int_chunk(&c2_pts)],
        );
        let mut got_int = Vec::new();
        while it.next() != ValueType::None {
            let (t, h) = it.at_histogram();
            got_int.push((t, h.count, h.counter_reset_hint));
        }
        assert_eq!(got_int, expected);

        // Float histogram chunks
        let mut fit = new_chunk_merge_iterator(
            Labels::from_strings(&["__name__", "foo"]),
            &[make_float_chunk(&c1_pts), make_float_chunk(&c2_pts)],
        );
        let mut got_float = Vec::new();
        while fit.next() != ValueType::None {
            let (t, fh) = fit.at_float_histogram();
            got_float.push((t, fh.count as u64, fh.counter_reset_hint));
        }
        assert_eq!(got_float, expected);
    }
}

#[cfg(test)]
#[path = "batch_float_tests.rs"]
mod batch_float_tests;

#[cfg(test)]
mod legacy_batch;

#[cfg(test)]
#[path = "w8a_golden_tests.rs"]
mod w8a_golden_tests;

#[cfg(test)]
#[path = "go_merge_float_tests.rs"]
mod go_merge_float_tests;

#[cfg(test)]
mod go_merge_tests {
    use super::*;
    use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
    use mimir_storage::chunk::{new_for_encoding, Encoding};
    use mimir_tsdb::chunkenc::{stale_nan, CounterResetHint};

    fn xor_chunk(samples: &[(i64, f64)]) -> ChunkSlice {
        let mut data = new_for_encoding(Encoding::PrometheusXorChunk).expect("xor chunk");
        for &(timestamp, value) in samples {
            data.add(SamplePair { timestamp, value }).expect("add");
        }
        ChunkSlice::new(samples[0].0, samples[samples.len() - 1].0, data)
    }

    fn histogram_chunk(points: &[(i64, u64)]) -> ChunkSlice {
        let mut data =
            new_for_encoding(Encoding::PrometheusHistogramChunk).expect("histogram chunk");
        for &(timestamp, count) in points {
            let h = mimir_tsdb::chunkenc::Histogram {
                counter_reset_hint: CounterResetHint::UnknownCounterReset,
                count,
                sum: count as f64,
                zero_threshold: 0.001,
                positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                    offset: 0,
                    length: 1,
                }],
                positive_buckets: vec![1],
                ..Default::default()
            };
            data.add_histogram(timestamp, &h).expect("add histogram");
        }
        ChunkSlice::new(points[0].0, points[points.len() - 1].0, data)
    }

    fn bits(it: &mut BatchIterator) -> Vec<(i64, u64)> {
        let mut out = Vec::new();
        while it.next() == ValueType::Float {
            let (t, v) = it.at();
            out.push((t, v.to_bits()));
        }
        out
    }

    /// Go's adapter fetches batches of 1, 2, 4, ... samples on repeated \`Next\`: A[0,1,2,4] and
    /// B[0,1,3,4] fold A4 before B4, so the duplicate at t=4 resolves to B's StaleNaN. Folding one
    /// sample per heap update would pick A's 2.0.
    #[test]
    fn repeated_next_follows_go_adaptive_batch_ramp() {
        let a = xor_chunk(&[(0, 0.0), (1, 0.0), (2, 0.0), (4, 2.0)]);
        let b = xor_chunk(&[(0, 0.0), (1, 0.0), (3, 0.0), (4, stale_nan())]);
        let mut it = BatchIterator::from_chunks(Labels::default(), vec![a, b]);
        assert_eq!(
            bits(&mut it),
            vec![
                (0, 0.0_f64.to_bits()),
                (1, 0.0_f64.to_bits()),
                (2, 0.0_f64.to_bits()),
                (3, 0.0_f64.to_bits()),
                (4, stale_nan().to_bits()),
            ]
        );
        assert!(it.err().is_none());
    }

    /// A fresh \`Seek\` rebuilds from the sought heads (batch size 1): the t=4 duplicates fold A then
    /// B, on the all-float path and with a histogram chunk in the mix.
    #[test]
    fn first_seek_rebuilds_from_sought_heads_on_float_and_mixed_paths() {
        let floats = || {
            vec![
                xor_chunk(&[(0, 0.0), (4, 2.0)]),
                xor_chunk(&[(1, 0.0), (4, stale_nan())]),
            ]
        };
        let mut it = BatchIterator::from_chunks(Labels::default(), floats());
        assert_eq!(it.seek(4), ValueType::Float);
        assert_eq!((it.at_t(), it.at().1.to_bits()), (4, stale_nan().to_bits()));
        assert_eq!(it.next(), ValueType::None);

        let mut mixed_chunks = floats();
        mixed_chunks.push(histogram_chunk(&[(8, 8)]));
        let mut mixed = BatchIterator::from_chunks(Labels::default(), mixed_chunks);
        assert!(matches!(mixed.inner, BatchInner::Merged(_)));
        assert_eq!(mixed.seek(4), ValueType::Float);
        assert_eq!(
            (mixed.at_t(), mixed.at().1.to_bits()),
            (4, stale_nan().to_bits())
        );
        assert_eq!(mixed.next(), ValueType::Histogram);
        assert_eq!(mixed.at_t(), 8);
        assert_eq!(mixed.next(), ValueType::None);
    }

    /// 64 descending one-sample chunks plus two chunks starting at 0: Go's pdqsort swaps the equal
    /// starts, so the heap pops the StaleNaN group first and 2.0 wins (insertion-style stable sorting
    /// would keep input order and return StaleNaN).
    #[test]
    fn equal_start_chunks_are_ordered_like_go_pdqsort() {
        let mut chunks: Vec<ChunkSlice> = (1..=62).rev().map(|t| xor_chunk(&[(t, 0.0)])).collect();
        chunks.push(xor_chunk(&[(0, 2.0)]));
        chunks.push(xor_chunk(&[(0, stale_nan())]));
        assert_eq!(chunks.len(), 64);
        let mut it = BatchIterator::from_chunks(Labels::default(), chunks);
        assert_eq!(it.next(), ValueType::Float);
        assert_eq!((it.at_t(), it.at().1.to_bits()), (0, 2.0_f64.to_bits()));
    }

    /// Go tracks the source iterator per merged sample: the provisional B10 -> A10 switch clears
    /// A10's NotCounterReset hint even though A wins every timestamp.
    #[test]
    fn histogram_hint_is_cleared_by_provisional_source_switch() {
        let a = histogram_chunk(&[(0, 5), (10, 10)]);
        let b = histogram_chunk(&[(0, 1), (10, 2)]);
        let mut it = BatchIterator::from_chunks(Labels::default(), vec![a, b]);
        assert_eq!(it.next(), ValueType::Histogram);
        let (t, h) = it.at_histogram();
        assert_eq!(
            (t, h.count, h.counter_reset_hint),
            (0, 5, CounterResetHint::UnknownCounterReset as i32)
        );
        assert_eq!(it.next(), ValueType::Histogram);
        let (t, h) = it.at_histogram();
        assert_eq!(
            (t, h.count, h.counter_reset_hint),
            (10, 10, CounterResetHint::UnknownCounterReset as i32)
        );
        assert_eq!(it.next(), ValueType::None);
    }

    fn truncated_xor_chunk(
        from: i64,
        count: usize,
        step: i64,
        cut: usize,
    ) -> (ChunkSlice, Vec<i64>) {
        let samples: Vec<(i64, f64)> = (0..count)
            .map(|i| (from + i as i64 * step, (i * i) as f64 * 1.37 + 0.5))
            .collect();
        let full = xor_chunk(&samples);
        let bytes = full.data.marshal().expect("marshal");
        let data = new_from_encoding_id_and_bytes(
            Encoding::PrometheusXorChunk as u8,
            &bytes[..bytes.len() - cut],
        )
        .expect("truncated chunk still loads");
        let mut it = data.new_iterator(None);
        let mut valid = Vec::new();
        while it.scan() == ValueType::Float {
            valid.push(it.timestamp());
        }
        assert!(it.err().is_some(), "chunk must be truncated");
        assert!(!valid.is_empty() && valid.len() < count);
        (ChunkSlice::new(from, samples[count - 1].0, data), valid)
    }

    #[test]
    fn corrupt_sample_count_header_never_drives_allocation() {
        let corrupt = || {
            ChunkSlice::new(
                0,
                100,
                new_from_encoding_id_and_bytes(
                    Encoding::PrometheusXorChunk as u8,
                    &[0xFF, 0xFF, 0x01, 0x02, 0x03],
                )
                .expect("corrupt chunk loads"),
            )
        };
        assert_eq!(corrupt().data.len(), 65_535);
        let many: Vec<ChunkSlice> = (0..1_000).map(|_| corrupt()).collect();
        let mut it = BatchIterator::from_chunks(Labels::default(), many);
        // Go yields one sample from the corrupt chunk, then stops without an error. A seek
        // that reaches the failed chunk surfaces the deferred decode error.
        assert_eq!(it.next(), ValueType::Float);
        assert_eq!(it.next(), ValueType::None);
        assert!(it.err().is_none());
        assert_eq!(it.seek(i64::MAX), ValueType::None);
        assert!(it.err().is_some());
    }

    fn assert_prefix_then_error(chunks: Vec<ChunkSlice>, expected_ts: &[i64]) {
        let mut it = BatchIterator::from_chunks(Labels::default(), chunks.clone());
        let mut got = Vec::new();
        loop {
            let vt = it.next();
            if vt != ValueType::Float {
                assert_eq!(vt, ValueType::None);
                break;
            }
            let (t, v) = it.at();
            assert!(
                it.err().is_none(),
                "no error may be visible beside the float at {t}"
            );
            assert_eq!(
                it.seek(t),
                ValueType::Float,
                "seek(current_t) must keep {t}"
            );
            let (kept_t, kept_v) = it.at();
            assert_eq!((kept_t, kept_v.to_bits()), (t, v.to_bits()));
            assert!(it.err().is_none());
            got.push(t);
        }
        assert_eq!(got, expected_ts);
        // Go's merge iterator silently truncates a partition whose chunk fails mid-stream:
        // the error is not visible from Next(), only from a subsequent Seek() that reaches it.
        assert!(
            it.err().is_none(),
            "mid-stream decode error must stay latent"
        );
        if chunks.len() == 1 {
            assert_eq!(it.seek(i64::MAX), ValueType::None);
            assert!(
                it.err().is_some(),
                "seek reaching the failed chunk must surface its error"
            );
        }
    }

    #[test]
    fn truncated_xor_tail_keeps_valid_prefix_and_noop_seek_on_every_path() {
        let (cut, valid) = truncated_xor_chunk(0, 40, 1_000, 8);
        assert_prefix_then_error(vec![cut.clone()], &valid);

        let healthy: Vec<(i64, f64)> = (0..40).map(|i| (500 + i * 1_000, i as f64)).collect();
        let last_valid = *valid.last().expect("valid prefix");
        let overlapping = vec![cut.clone(), xor_chunk(&healthy)];
        let mut reference = BatchIterator::from_chunks(Labels::default(), overlapping.clone());
        let mut union = Vec::new();
        while reference.next() == ValueType::Float {
            union.push(reference.at_t());
        }
        assert!(reference.err().is_none());
        assert_prefix_then_error(overlapping.clone(), &union);

        let mut it = BatchIterator::from_chunks(Labels::default(), overlapping);
        let mut buf = [(0_i64, 0.0_f64); 128];
        let (n, vt) = it.next_float_batch(&mut buf, last_valid);
        assert_eq!(vt, ValueType::Float);
        assert_eq!(
            buf[..n].iter().map(|s| s.0).collect::<Vec<_>>(),
            union
                .iter()
                .copied()
                .filter(|&t| t <= last_valid)
                .collect::<Vec<_>>()
        );
        assert!(it.err().is_none());
        assert_eq!(it.seek(last_valid), ValueType::Float);
        assert_eq!(it.at_t(), last_valid);
        while it.next() != ValueType::None {}
        assert!(it.err().is_none(), "silent Next() truncation");

        let mut single = BatchIterator::from_chunks(Labels::default(), vec![cut]);
        let (n, vt) = single.next_float_batch(&mut buf, last_valid);
        assert_eq!((n, vt), (valid.len(), ValueType::Float));
        assert!(single.err().is_none());
        assert_eq!(single.next(), ValueType::None);
        assert!(single.err().is_none(), "silent Next() truncation");
        assert_eq!(single.seek(i64::MAX), ValueType::None);
        assert!(single.err().is_some());
    }

    #[test]
    fn non_overlapping_histogram_scan_reuses_other_capacity_and_preserves_rewind() {
        use mimir_storage::chunk::{new_for_encoding, Encoding};
        use mimir_tsdb::chunkenc::{Histogram, HistogramSpan};

        let make_hist_chunk = |base_t: i64, count: usize| -> ChunkSlice {
            let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).unwrap();
            for i in 0..count {
                let ts = base_t + i as i64 * 1_000;
                let h = Histogram {
                    schema: 1,
                    zero_threshold: 0.001,
                    zero_count: (i as u64 + 1) * 2,
                    count: (i as u64 + 1) * 4,
                    sum: (i as f64 + 1.0) * 10.0,
                    positive_spans: vec![HistogramSpan {
                        offset: 0,
                        length: 2,
                    }],
                    positive_buckets: vec![1, 1],
                    ..Default::default()
                };
                data.add_histogram(ts, &h).unwrap();
            }
            ChunkSlice::new(base_t, base_t + (count as i64 - 1) * 1_000, data)
        };

        let chunks = vec![
            make_hist_chunk(0, 30),
            make_hist_chunk(100_000, 30),
            make_hist_chunk(200_000, 30),
        ];
        let mut it = NonOverlappingIterator::new(chunks);
        it.prime();
        let mut seen = Vec::new();
        let mut cap_after_first_full_batch = 0usize;
        while it.advance() == ValueType::Histogram {
            seen.push(it.at_t());
            if seen.len() == 45 {
                cap_after_first_full_batch = it.read_ahead.other.capacity();
                assert!(cap_after_first_full_batch >= BATCH_SIZE);
            }
            if seen.len() > 45 {
                assert_eq!(
                    it.read_ahead.other.capacity(),
                    cap_after_first_full_batch,
                    "read_ahead.other capacity must be reused across histogram batches"
                );
            }
        }
        assert_eq!(seen.len(), 90);
        assert!(it.err().is_none());

        // Verify latent-error rewind path on NonOverlappingIterator when a corrupt chunk follows a valid one.
        let (cut, valid_ts) = truncated_xor_chunk(100_000, 20, 1_000, 6);
        let first = make_hist_chunk(0, 2);
        let mut err_it = NonOverlappingIterator::new(vec![first, cut]);
        err_it.prime();
        let mut got = Vec::new();
        while err_it.advance() != ValueType::None {
            got.push(err_it.at_t());
        }
        assert!(
            err_it.err().is_none(),
            "decode error stays latent during Next"
        );
        let expected_len = 2 + valid_ts.len();
        assert_eq!(got.len(), expected_len);
        assert_eq!(err_it.seek_to(i64::MAX), ValueType::None);
        assert!(
            err_it.err().is_some(),
            "Seek must surface latent decode error"
        );
    }
}
