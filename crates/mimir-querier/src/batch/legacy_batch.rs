#![allow(dead_code)]

//! Frozen pre-W8A `BatchIterator` from commit `f83de181`
//! (`crates/mimir-querier/src/batch/mod.rs`), kept as the golden oracle for W8A
//! batch/merge equivalence tests.
//!
//! This is intentionally the old allocation-heavy algorithm: `Batch::clone`,
//! boxed histogram samples, and the old adaptive batch-ramp merge. Only names and
//! import paths were changed so it can coexist with the W8A implementation.
//! The frozen merge implementation lives in `legacy_batch_merge`.

use std::collections::VecDeque;

use mimir_storage::chunk::{Encoding, Iterator as ChunkIterator, ValueType, BATCH_SIZE};
use mimir_storage::series::{Labels, SeriesIterator};

use super::go_merge_float::FloatGoMergeAdapter;
use super::{partition_chunks_owned, ChunkSlice};

#[path = "legacy_batch_merge.rs"]
mod legacy_batch_merge;

use legacy_batch_merge::FrozenGoMergeAdapter;

fn frozen_is_non_overlapping(chunks: &[ChunkSlice]) -> bool {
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
enum FrozenPendingValue {
    Float(f64),
    Histogram(Box<mimir_tsdb::chunkenc::Histogram>),
    FloatHistogram(Box<mimir_tsdb::chunkenc::FloatHistogram>),
}

#[derive(Clone)]
struct FrozenPendingSample {
    vt: ValueType,
    t: i64,
    value: FrozenPendingValue,
    chunk_through: i64,
}

#[derive(Clone, Default)]
struct FrozenPendingBatch {
    floats: [(i64, f64); BATCH_SIZE],
    start: usize,
    len: usize,
    chunk_through: i64,
    other: VecDeque<FrozenPendingSample>,
}

impl FrozenPendingBatch {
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

    #[inline]
    fn clear(&mut self) {
        self.start = 0;
        self.len = 0;
        self.chunk_through = i64::MIN;
        self.other.clear();
    }

    fn push(&mut self, sample: FrozenPendingSample) {
        debug_assert_eq!(self.len, 0, "flat and boxed lanes must stay disjoint");
        self.other.push_back(sample);
    }

    fn position(&self, timestamp: i64) -> Option<usize> {
        if !self.other.is_empty() {
            return self.other.iter().position(|sample| sample.t >= timestamp);
        }
        (0..self.len).find(|&idx| self.floats[self.start + idx].0 >= timestamp)
    }

    fn take_at(&mut self, idx: usize) -> FrozenPendingSample {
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
        FrozenPendingSample {
            vt: ValueType::Float,
            t,
            value: FrozenPendingValue::Float(value),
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
struct FrozenNonOverlappingIterator {
    chunks: Vec<ChunkSlice>,
    next_chunk_idx: usize,
    cur_iter: Option<Box<dyn ChunkIterator>>,
    reuse_iter: Option<Box<dyn ChunkIterator>>,
    cur_chunk_through: i64,
    /// iteratorAdapter's current batch. Samples are consumed from the front.
    curr: FrozenPendingBatch,
    /// nonOverlappingIterator's current batch, decoded one merge call ahead of `curr`.
    read_ahead: FrozenPendingBatch,
    emitted: Option<FrozenPendingSample>,
    /// True once a Next/Seek advanced the adapter past the batch containing `emitted`.
    /// iteratorAdapter.Seek only reuses its current batch while Index < Length.
    batch_exhausted: bool,
    /// Error visible to the caller. Go only surfaces constructor and Seek errors here;
    /// mid-stream failures stay latent until a Seek.
    err: Option<String>,
    latent_err: Option<String>,
    /// iteratorAdapter batch-size ramp: 1, 2, 4, 8, 12.
    batch_size: usize,
    /// false once a scan fallback observed a non-float/terminal value; do not retry
    /// the optional bulk fill on this chunk.
    cur_fill_ok: bool,
}

impl FrozenNonOverlappingIterator {
    fn new(chunks: Vec<ChunkSlice>) -> Self {
        Self {
            chunks,
            next_chunk_idx: 0,
            cur_iter: None,
            reuse_iter: None,
            cur_chunk_through: i64::MIN,
            curr: FrozenPendingBatch::new(),
            read_ahead: FrozenPendingBatch::new(),
            emitted: None,
            batch_exhausted: false,
            err: None,
            latent_err: None,
            batch_size: 1,
            cur_fill_ok: true,
        }
    }

    fn prime(&mut self) {
        // Go's newMergeIterator calls Next(1) on every partition before returning.
        if self.open_next_chunk(None, true) {
            self.decode_read_ahead(1, true);
        }
    }

    fn record_decode_error(&mut self, err: String, initial: bool) {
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
                self.record_decode_error(err.to_string(), initial);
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

            // Preserve FrozenPendingBatch's one-lane invariant: once a non-float sample is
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
                        self.record_decode_error(err.to_string(), initial);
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
                    if ra.other.is_empty() && ra.len == 0 {
                        ra.other.push_back(FrozenPendingSample {
                            vt,
                            t: sp.timestamp,
                            value: FrozenPendingValue::Float(sp.value),
                            chunk_through,
                        });
                        ra.chunk_through = chunk_through;
                    } else if !ra.other.is_empty() {
                        ra.push(FrozenPendingSample {
                            vt,
                            t: sp.timestamp,
                            value: FrozenPendingValue::Float(sp.value),
                            chunk_through,
                        });
                    } else {
                        // Keep the existing flat lane contiguous; never append
                        // into a full BATCH_SIZE array across read-aheads.
                        let mut other = VecDeque::new();
                        for i in 0..ra.len {
                            let (t, v) = ra.floats[ra.start + i];
                            other.push_back(FrozenPendingSample {
                                vt: ValueType::Float,
                                t,
                                value: FrozenPendingValue::Float(v),
                                chunk_through: ra.chunk_through,
                            });
                        }
                        other.push_back(FrozenPendingSample {
                            vt,
                            t: sp.timestamp,
                            value: FrozenPendingValue::Float(sp.value),
                            chunk_through,
                        });
                        ra.start = 0;
                        ra.len = 0;
                        ra.chunk_through = chunk_through;
                        ra.other = other;
                    }
                    produced += 1;
                }
                ValueType::Histogram => {
                    self.cur_fill_ok = false;
                    let (t, h) = iter.at_histogram();
                    let ra = &mut self.read_ahead;
                    if ra.other.is_empty() {
                        let mut other = VecDeque::new();
                        for i in 0..ra.len {
                            let (t, v) = ra.floats[ra.start + i];
                            other.push_back(FrozenPendingSample {
                                vt: ValueType::Float,
                                t,
                                value: FrozenPendingValue::Float(v),
                                chunk_through: ra.chunk_through,
                            });
                        }
                        ra.start = 0;
                        ra.len = 0;
                        ra.other = other;
                    }
                    ra.chunk_through = chunk_through;
                    ra.other.push_back(FrozenPendingSample {
                        vt,
                        t,
                        value: FrozenPendingValue::Histogram(Box::new(h)),
                        chunk_through,
                    });
                    produced += 1;
                }
                ValueType::FloatHistogram => {
                    self.cur_fill_ok = false;
                    let (t, h) = iter.at_float_histogram();
                    let ra = &mut self.read_ahead;
                    if ra.other.is_empty() {
                        let mut other = VecDeque::new();
                        for i in 0..ra.len {
                            let (t, v) = ra.floats[ra.start + i];
                            other.push_back(FrozenPendingSample {
                                vt: ValueType::Float,
                                t,
                                value: FrozenPendingValue::Float(v),
                                chunk_through: ra.chunk_through,
                            });
                        }
                        ra.start = 0;
                        ra.len = 0;
                        ra.other = other;
                    }
                    ra.chunk_through = chunk_through;
                    ra.other.push_back(FrozenPendingSample {
                        vt,
                        t,
                        value: FrozenPendingValue::FloatHistogram(Box::new(h)),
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
        std::mem::swap(&mut self.curr, &mut self.read_ahead);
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
        self.emitted = Some(sample);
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
                    self.emitted = Some(sample);
                    self.batch_exhausted = false;
                    return (n, vt);
                }
                let sample = self.curr.take_at(0);
                let FrozenPendingValue::Float(value) = sample.value else {
                    unreachable!("float value type")
                };
                boundary = Some(sample.chunk_through);
                dst[n] = (sample.t, value);
                n += 1;
                self.emitted = Some(sample);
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
            self.emitted = Some(FrozenPendingSample {
                vt: ValueType::Float,
                t: last_t,
                value: FrozenPendingValue::Float(dst[n - 1].1),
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

    fn seek_decode(&mut self, timestamp: i64) -> Option<FrozenPendingSample> {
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
                        self.err = Some(err.to_string());
                        return None;
                    }
                    self.reuse_iter = self.cur_iter.take();
                }
                ValueType::Float => {
                    let sp = iter.value();
                    return Some(FrozenPendingSample {
                        vt,
                        t: sp.timestamp,
                        value: FrozenPendingValue::Float(sp.value),
                        chunk_through,
                    });
                }
                ValueType::Histogram => {
                    let (t, h) = iter.at_histogram();
                    return Some(FrozenPendingSample {
                        vt,
                        t,
                        value: FrozenPendingValue::Histogram(Box::new(h)),
                        chunk_through,
                    });
                }
                ValueType::FloatHistogram => {
                    let (t, h) = iter.at_float_histogram();
                    return Some(FrozenPendingSample {
                        vt,
                        t,
                        value: FrozenPendingValue::FloatHistogram(Box::new(h)),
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
                self.curr.take_at(0);
            }
            let sample = self.curr.take_at(0);
            let vt = sample.vt;
            self.emitted = Some(sample);
            return vt;
        }
        // chunkIterator.Seek first reuses its read-ahead batch when the target leaves at
        // least size=1 sample after it. The raw cursor is already past the batch, so the
        // merge's next read-ahead starts immediately after it, just like Go.
        if let Some(idx) = self.read_ahead.position(timestamp) {
            if idx + 1 < self.read_ahead.total_len() {
                let mut batch = self.read_ahead.split_off(idx);
                self.read_ahead.clear();
                let sample = batch.take_at(0);
                let vt = sample.vt;
                self.curr = batch;
                self.emitted = Some(sample);
                self.batch_exhausted = false;
                self.batch_size = 1;
                self.decode_read_ahead(1, false);
                return vt;
            }
        }

        // The current batch cannot satisfy the seek: Go's mergeIterator.Seek re-seeks every
        // partition, and nonOverlappingIterator.Err() reports the failed chunk.
        self.curr.clear();
        self.read_ahead.clear();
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
                self.emitted = None;
                return ValueType::None;
            }
            let chunk_idx = self.next_chunk_idx - 1;
            let old_iter = self.cur_iter.take();
            self.cur_iter = Some(self.chunks[chunk_idx].data.new_iterator(old_iter));
        }
        let Some(sample) = self.seek_decode(timestamp) else {
            self.emitted = None;
            return ValueType::None;
        };
        let vt = sample.vt;
        self.emitted = Some(sample);
        self.batch_exhausted = false;
        // mergeIterator.Seek builds a one-sample batch and reads one sample ahead; the
        // adapter's batch-size ramp restarts at 1.
        self.batch_size = 1;
        self.decode_read_ahead(1, false);
        vt
    }

    fn at(&self) -> (i64, f64) {
        match self.emitted.as_ref().map(|s| (&s.value, s.t)) {
            Some((FrozenPendingValue::Float(v), t)) => (t, *v),
            _ => (0, 0.0),
        }
    }

    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        match self.emitted.as_ref().map(|s| (&s.value, s.t)) {
            Some((FrozenPendingValue::Histogram(h), t)) => (
                t,
                super::super::block::integer_histogram_to_prom_for_batch(h),
            ),
            _ => (0, Default::default()),
        }
    }

    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        match self.emitted.as_ref().map(|s| (&s.value, s.t)) {
            Some((FrozenPendingValue::FloatHistogram(h), t)) => {
                (t, super::super::block::float_histogram_to_prom_for_batch(h))
            }
            Some((FrozenPendingValue::Histogram(h), t)) => (
                t,
                super::super::block::float_histogram_to_prom_for_batch(&h.to_float()),
            ),
            _ => (0, Default::default()),
        }
    }

    fn at_tsdb_float_histogram(&self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        match self.emitted.as_ref().map(|s| (&s.value, s.t)) {
            Some((FrozenPendingValue::FloatHistogram(h), t)) => (t, (**h).clone()),
            Some((FrozenPendingValue::Histogram(h), t)) => (t, h.to_float()),
            _ => (0, Default::default()),
        }
    }

    fn at_t(&self) -> i64 {
        self.emitted.as_ref().map_or(0, |sample| sample.t)
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }
}

/// Min-heap over group indices keyed by each group's next timestamp. A literal port of Go
/// `container/heap` (`Init`, `Fix(0)`, `Pop`) with `Less(i, j) = key(i) < key(j)`: which of several
/// groups holding the same timestamp is popped first depends on the exact swap sequence, and that
/// order decides `decideTimestampConflict` (`pkg/querier/batch/merge.go`).
#[derive(Default)]
struct FrozenGoTimestampHeap {
    items: Vec<usize>,
}

impl FrozenGoTimestampHeap {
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

enum FrozenBatchInner {
    NonOverlapping(Box<FrozenNonOverlappingIterator>),
    Merged(Box<FrozenGoMergeAdapter>),
    MergedFloat(Box<FloatGoMergeAdapter>),
}

pub struct FrozenBatchIterator {
    inner: FrozenBatchInner,
    labels: Labels,
}

impl FrozenBatchIterator {
    fn from_chunks(labels: Labels, mut chunks: Vec<ChunkSlice>) -> Self {
        let inner = if frozen_is_non_overlapping(&chunks) {
            if chunks.len() > 1 && !chunks.is_sorted_by_key(|chunk| chunk.from) {
                chunks.sort_by_key(|chunk| chunk.from);
            }
            FrozenBatchInner::NonOverlapping(Box::new({
                let mut iter = FrozenNonOverlappingIterator::new(chunks);
                iter.prime();
                iter
            }))
        } else {
            let all_xor = chunks
                .iter()
                .all(|c| c.data.encoding() == Encoding::PrometheusXorChunk);
            let groups = partition_chunks_owned(chunks);
            if all_xor {
                FrozenBatchInner::MergedFloat(Box::new(FloatGoMergeAdapter::new(groups)))
            } else {
                FrozenBatchInner::Merged(Box::new(FrozenGoMergeAdapter::new(groups)))
            }
        };
        Self { inner, labels }
    }
}

impl SeriesIterator for FrozenBatchIterator {
    fn supports_float_prefetch(&self) -> bool {
        true
    }

    fn next(&mut self) -> ValueType {
        match &mut self.inner {
            FrozenBatchInner::NonOverlapping(it) => it.advance(),
            FrozenBatchInner::Merged(it) => it.next(),
            FrozenBatchInner::MergedFloat(it) => it.next(),
        }
    }
    fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        match &mut self.inner {
            FrozenBatchInner::NonOverlapping(it) => it.next_float_batch(dst, stop_after_t),
            FrozenBatchInner::Merged(it) => it.next_float_batch(dst, stop_after_t),
            FrozenBatchInner::MergedFloat(it) => it.next_float_batch(dst, stop_after_t),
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
            FrozenBatchInner::NonOverlapping(it) => {
                it.next_float_batch_with_st(dst, st_dst, stop_after_t)
            }
            FrozenBatchInner::Merged(it) => {
                // Go `iteratorAdapter.AtST` is explicitly unimplemented and returns 0 for
                // every path (pkg/querier/batch/batch.go:175-179). The merged batch may still
                // carry XOR2 start timestamps internally, so force the public ST lane to 0.
                let (n, vt) = it.next_float_batch(dst, stop_after_t);
                st_dst[..n].fill(0);
                (n, vt)
            }
            FrozenBatchInner::MergedFloat(it) => {
                let (n, vt) = it.next_float_batch(dst, stop_after_t);
                st_dst[..n].fill(0);
                (n, vt)
            }
        }
    }
    fn seek(&mut self, timestamp: i64) -> ValueType {
        match &mut self.inner {
            FrozenBatchInner::NonOverlapping(it) => it.seek_to(timestamp),
            FrozenBatchInner::Merged(it) => it.seek(timestamp),
            FrozenBatchInner::MergedFloat(it) => it.seek(timestamp),
        }
    }
    fn at(&self) -> (i64, f64) {
        match &self.inner {
            FrozenBatchInner::NonOverlapping(it) => it.at(),
            FrozenBatchInner::Merged(it) => it.float(),
            FrozenBatchInner::MergedFloat(it) => it.float(),
        }
    }
    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        match &self.inner {
            FrozenBatchInner::NonOverlapping(it) => it.at_histogram(),
            FrozenBatchInner::Merged(it) => match it.histogram() {
                Some((timestamp, histogram)) => (
                    timestamp,
                    super::super::block::integer_histogram_to_prom_for_batch(histogram),
                ),
                None => (0, Default::default()),
            },
            FrozenBatchInner::MergedFloat(_) => (0, Default::default()),
        }
    }
    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        match &self.inner {
            FrozenBatchInner::NonOverlapping(it) => it.at_float_histogram(),
            FrozenBatchInner::Merged(it) => {
                if let Some((timestamp, histogram)) = it.float_histogram() {
                    (
                        timestamp,
                        super::super::block::float_histogram_to_prom_for_batch(histogram),
                    )
                } else if let Some((timestamp, histogram)) = it.histogram() {
                    (
                        timestamp,
                        super::super::block::float_histogram_to_prom_for_batch(
                            &histogram.to_float(),
                        ),
                    )
                } else {
                    (0, Default::default())
                }
            }
            FrozenBatchInner::MergedFloat(_) => (0, Default::default()),
        }
    }
    fn at_tsdb_float_histogram(&self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        match &self.inner {
            FrozenBatchInner::NonOverlapping(it) => it.at_tsdb_float_histogram(),
            FrozenBatchInner::Merged(it) => {
                if let Some((timestamp, histogram)) = it.float_histogram() {
                    (timestamp, histogram.clone())
                } else if let Some((timestamp, histogram)) = it.histogram() {
                    (timestamp, histogram.to_float())
                } else {
                    (0, Default::default())
                }
            }
            FrozenBatchInner::MergedFloat(_) => (0, Default::default()),
        }
    }
    fn at_t(&self) -> i64 {
        match &self.inner {
            FrozenBatchInner::NonOverlapping(it) => it.at_t(),
            FrozenBatchInner::Merged(it) => it.timestamp(),
            FrozenBatchInner::MergedFloat(it) => it.timestamp(),
        }
    }
    fn at_st(&self) -> i64 {
        // Go iteratorAdapter.AtST is unimplemented and returns 0 for every path
        // (pkg/querier/batch/batch.go:175-179).
        0
    }
    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        let err = match &self.inner {
            FrozenBatchInner::NonOverlapping(it) => it.err(),
            FrozenBatchInner::Merged(it) => it.err(),
            FrozenBatchInner::MergedFloat(it) => it.err().map(|err| err.to_string()),
        }?;
        if err.starts_with("error reading chunks for series ") {
            return Some(mimir_storage::series::StorageError::msg(err));
        }
        let err = match err.as_str() {
            "unexpected end of chunk bitstream" => "EOF".to_string(),
            _ => err,
        };
        Some(mimir_storage::series::StorageError::msg(format!(
            "error reading chunks for series {}: {err}",
            self.labels
        )))
    }
}

/// Builds the frozen pre-W8A `BatchIterator` over `chunks`.
///
/// `chunks` may be passed in any order; the old constructor decides between the
/// non-overlapping fast path and the merged path exactly like `f83de181`.
pub(super) fn legacy_batch(labels: Labels, chunks: Vec<ChunkSlice>) -> Box<dyn SeriesIterator> {
    Box::new(FrozenBatchIterator::from_chunks(labels, chunks))
}
