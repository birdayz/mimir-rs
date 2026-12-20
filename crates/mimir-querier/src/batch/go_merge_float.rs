//! Ported from github.com/grafana/mimir/pkg/querier/batch/{batch,chunk,merge,non_overlapping,stream}.go
//!
//! Float-only specialisation of go_merge.rs, used when every chunk is PrometheusXorChunk. Same
//! algorithm as upstream; batches are (t, v) pairs and the merged batch stream is one flat buffer cut
//! into batches of the last merge's size.

use mimir_storage::chunk::{Iterator as ChunkIterator, ValueType, BATCH_SIZE};

use super::{ChunkSlice, GoTimestampHeap};

#[derive(Clone, Copy)]
struct FloatBatch {
    samples: [(i64, f64); BATCH_SIZE],
    index: usize,
    length: usize,
}

const EMPTY_FLOAT_BATCH: FloatBatch = FloatBatch {
    samples: [(0, 0.0); BATCH_SIZE],
    index: 0,
    length: 0,
};

/// Go `chunkIterator` restricted to float samples.
struct FloatChunkCursor {
    through: i64,
    it: Option<Box<dyn ChunkIterator>>,
    batch: FloatBatch,
}

impl FloatChunkCursor {
    fn reset(&mut self, chunk: &mut ChunkSlice) {
        self.through = chunk.through;
        self.it = Some(chunk.data.take_iterator(self.it.take()));
        self.batch.length = 0;
        self.batch.index = 0;
    }

    fn seek(&mut self, t: i64, size: usize) -> bool {
        if self.through < t {
            return false;
        }
        let b = &mut self.batch;
        if b.length > 0 && t <= b.samples[b.length - 1].0 {
            b.index = 0;
            while b.index < b.length && t > b.samples[b.index].0 {
                b.index += 1;
            }
            if b.index + size < b.length {
                return true;
            }
        }
        let Some(it) = self.it.as_mut() else {
            return false;
        };
        match it.find_at_or_after(t) {
            ValueType::None => false,
            ValueType::Float => {
                Self::fill(it.as_mut(), &mut self.batch, size);
                true
            }
            other => unreachable!("PrometheusXorChunk iterator yielded {other:?}"),
        }
    }

    fn next(&mut self, size: usize) -> bool {
        let Some(it) = self.it.as_mut() else {
            return false;
        };
        match it.scan() {
            ValueType::None => false,
            ValueType::Float => {
                Self::fill(it.as_mut(), &mut self.batch, size);
                true
            }
            other => unreachable!("PrometheusXorChunk iterator yielded {other:?}"),
        }
    }

    /// Go prometheusChunkIterator.Batch(size, ValFloat): the current sample, then at most
    /// size-1 further Next() calls.
    fn fill(it: &mut dyn ChunkIterator, batch: &mut FloatBatch, size: usize) {
        let sp = it.value();
        batch.samples[0] = (sp.timestamp, sp.value);
        let mut n = 1;
        while n < size {
            let k = it.fill_float_samples(&mut batch.samples[n..size], i64::MAX);
            if k > 0 {
                n += k;
                continue;
            }
            if it.scan() != ValueType::Float {
                break;
            }
            let sp = it.value();
            batch.samples[n] = (sp.timestamp, sp.value);
            n += 1;
        }
        batch.index = 0;
        batch.length = n;
    }

    #[inline]
    fn at_time(&self) -> i64 {
        self.batch.samples[0].0
    }

    #[inline]
    fn pending(&self) -> &[(i64, f64)] {
        &self.batch.samples[self.batch.index..self.batch.length]
    }

    fn has_err(&self) -> bool {
        self.it.as_ref().is_some_and(|it| it.err().is_some())
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.it
            .as_ref()
            .and_then(|it| it.err())
            .map(mimir_storage::series::StorageError::new)
    }
}

/// Go `nonOverlappingIterator` restricted to float samples.
struct FloatGroup {
    curr: usize,
    chunks: Vec<ChunkSlice>,
    cursor: FloatChunkCursor,
}

impl FloatGroup {
    fn new(chunks: Vec<ChunkSlice>) -> Self {
        let mut group = Self {
            curr: 0,
            chunks,
            cursor: FloatChunkCursor {
                through: 0,
                it: None,
                batch: EMPTY_FLOAT_BATCH,
            },
        };
        group.cursor.reset(&mut group.chunks[0]);
        group
    }

    fn seek(&mut self, t: i64, size: usize) -> bool {
        loop {
            if self.cursor.seek(t, size) {
                return true;
            }
            if self.cursor.has_err() || !self.advance_chunk() {
                return false;
            }
        }
    }

    fn next(&mut self, size: usize) -> bool {
        loop {
            if self.cursor.next(size) {
                return true;
            }
            if self.cursor.has_err() || !self.advance_chunk() {
                return false;
            }
        }
    }

    fn advance_chunk(&mut self) -> bool {
        self.curr += 1;
        if self.curr < self.chunks.len() {
            self.cursor.reset(&mut self.chunks[self.curr]);
        }
        self.curr < self.chunks.len()
    }

    fn at_time(&self) -> i64 {
        self.cursor.at_time()
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        if self.curr < self.chunks.len() {
            self.cursor.err()
        } else {
            None
        }
    }
}

/// Go `batchStream` restricted to floats. The batch list is implicit: batch k is
/// `buf[head + k*chunk .. min(head + (k+1)*chunk, len)]`.
struct FloatStream {
    buf: Vec<(i64, f64)>,
    scratch: Vec<(i64, f64)>,
    head: usize,
    index: usize,
    chunk: usize,
}

impl FloatStream {
    fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
            scratch: Vec::with_capacity(cap),
            head: 0,
            index: 0,
            chunk: 1,
        }
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.head >= self.buf.len()
    }

    #[inline]
    fn first_end(&self) -> usize {
        (self.head + self.chunk).min(self.buf.len())
    }

    #[inline]
    fn first_last_t(&self) -> i64 {
        self.buf[self.first_end() - 1].0
    }

    fn remove_first(&mut self) {
        self.head = self.first_end();
        self.index = 0;
    }

    /// Go batchStream.merge restricted to floats. Consumes the whole stream from head+index
    /// plus right.
    fn merge(&mut self, right: &[(i64, f64)], size: usize) {
        if self.is_empty() {
            self.buf.clear();
            self.buf.extend_from_slice(right);
        } else {
            let left = &self.buf[self.head + self.index..];
            let out = &mut self.scratch;
            out.clear();
            let (mut i, mut j) = (0, 0);
            while i < left.len() && j < right.len() {
                let (l, r) = (left[i], right[j]);
                if l.0 < r.0 {
                    out.push(l);
                    i += 1;
                } else if l.0 > r.0 {
                    out.push(r);
                    j += 1;
                } else {
                    out.push(if l.1 > r.1 { l } else { r });
                    i += 1;
                    j += 1;
                }
            }
            out.extend_from_slice(&left[i..]);
            out.extend_from_slice(&right[j..]);
            std::mem::swap(&mut self.buf, &mut self.scratch);
        }
        self.head = 0;
        self.index = 0;
        self.chunk = size;
    }
}

/// Go `mergeIterator` restricted to float samples.
pub(super) struct FloatGoMergeIterator {
    its: Vec<FloatGroup>,
    heap: GoTimestampHeap,
    stream: FloatStream,
    curr_err: Option<mimir_storage::series::StorageError>,
}

impl FloatGoMergeIterator {
    fn new(groups: Vec<Vec<ChunkSlice>>) -> Self {
        let mut merged = Self {
            heap: GoTimestampHeap::with_capacity(groups.len()),
            stream: FloatStream::with_capacity(BATCH_SIZE * (groups.len() + 1)),
            its: groups.into_iter().map(FloatGroup::new).collect(),
            curr_err: None,
        };
        for idx in 0..merged.its.len() {
            if merged.its[idx].next(1) {
                merged.heap.push_unordered(idx);
                continue;
            }
            if let Some(err) = merged.its[idx].err() {
                merged.curr_err = Some(err);
            }
        }
        let its = &merged.its;
        merged.heap.init(&|g| its[g].at_time());
        merged
    }

    fn seek(&mut self, t: i64, size: usize) -> bool {
        if self.curr_err.is_some() {
            return false;
        }

        while !self.stream.is_empty() {
            let (h, end) = (self.stream.head, self.stream.first_end());
            if self.stream.buf[end - 1].0 >= t {
                let mut k = 0;
                while h + k < end && self.stream.buf[h + k].0 < t {
                    k += 1;
                }
                self.stream.index = k;
                break;
            }
            self.stream.remove_first();
        }

        if self.stream.is_empty() {
            self.heap.clear();
            for idx in 0..self.its.len() {
                if self.its[idx].seek(t, size) {
                    self.heap.push_unordered(idx);
                    continue;
                }
                if let Some(err) = self.its[idx].err() {
                    self.curr_err = Some(err);
                    return false;
                }
            }
            let its = &self.its;
            self.heap.init(&|g| its[g].at_time());
        }

        self.build_next_batch(size)
    }

    fn next(&mut self, size: usize) -> bool {
        if self.curr_err.is_some() {
            return false;
        }
        if !self.stream.is_empty() {
            self.stream.remove_first();
        }
        self.build_next_batch(size)
    }

    fn build_next_batch(&mut self, size: usize) -> bool {
        let Self {
            its, heap, stream, ..
        } = self;
        while let Some(top) = heap.top() {
            if !stream.is_empty() && stream.first_last_t() < its[top].at_time() {
                break;
            }
            stream.merge(its[top].cursor.pending(), size);
            if its[top].next(size) {
                heap.fix_top(&|g| its[g].at_time());
            } else {
                heap.pop_top(&|g| its[g].at_time());
            }
        }
        !stream.is_empty()
    }
}

/// Go `iteratorAdapter` restricted to float samples.
///
/// View validity: the stream buffer is only mutated inside `underlying.next/seek`; the adapter
/// calls them only when `curr_index >= curr_len` (next) or after setting `curr_len = 0` (seek),
/// and re-syncs the view on success. Reads of `buf[curr_base + i]` therefore always see an
/// unmodified buffer with `i < curr_len`.
pub(super) struct FloatGoMergeAdapter {
    batch_size: usize,
    curr_base: usize,
    curr_len: usize,
    curr_index: usize,
    underlying: FloatGoMergeIterator,
}

impl FloatGoMergeAdapter {
    pub(super) fn new(groups: Vec<Vec<ChunkSlice>>) -> Self {
        Self {
            batch_size: 1,
            curr_base: 0,
            curr_len: 0,
            curr_index: 0,
            underlying: FloatGoMergeIterator::new(groups),
        }
    }

    pub(super) fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.underlying.curr_err.clone()
    }

    #[inline]
    fn position(&self) -> Option<usize> {
        (self.curr_index < self.curr_len).then_some(self.curr_index)
    }

    #[inline]
    fn curr(&self) -> &[(i64, f64)] {
        &self.underlying.stream.buf[self.curr_base..self.curr_base + self.curr_len]
    }

    fn sync_curr(&mut self) {
        self.curr_base = self.underlying.stream.head;
        self.curr_len = self.underlying.stream.first_end() - self.underlying.stream.head;
        self.curr_index = self.underlying.stream.index;
    }

    fn refill(&mut self) {
        while self.curr_index >= self.curr_len && self.underlying.next(self.batch_size) {
            self.sync_curr();
            self.batch_size = (self.batch_size * 2).min(BATCH_SIZE);
        }
    }

    pub(super) fn next(&mut self) -> ValueType {
        self.curr_index += 1;
        self.refill();
        if self.position().is_some() {
            ValueType::Float
        } else {
            ValueType::None
        }
    }

    pub(super) fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let mut n = 0;
        while n < dst.len() {
            self.curr_index += 1;
            self.refill();
            let Some(idx) = self.position() else {
                return (n, ValueType::None);
            };
            let take = (self.curr_len - idx).min(dst.len() - n);
            let src = &self.curr()[idx..idx + take];
            if let Some(k) = src.iter().position(|s| s.0 >= stop_after_t) {
                dst[n..n + k + 1].copy_from_slice(&src[..k + 1]);
                n += k + 1;
                self.curr_index = idx + k;
                return (n, ValueType::Float);
            }
            dst[n..n + take].copy_from_slice(src);
            n += take;
            self.curr_index = idx + take - 1;
        }
        (n, ValueType::Float)
    }

    pub(super) fn seek(&mut self, t: i64) -> ValueType {
        if let Some(idx) = self.position() {
            let curr = self.curr();
            if t <= curr[idx].0 {
                return ValueType::Float;
            }
            if t <= curr[self.curr_len - 1].0 {
                let mut i = idx;
                while i < self.curr_len && t > curr[i].0 {
                    i += 1;
                }
                self.curr_index = i;
                return ValueType::Float;
            }
        }
        self.curr_len = 0;
        self.batch_size = 1;
        if self.underlying.seek(t, self.batch_size) {
            self.sync_curr();
            if self.position().is_some() {
                return ValueType::Float;
            }
        }
        ValueType::None
    }

    pub(super) fn timestamp(&self) -> i64 {
        self.position().map_or(0, |idx| self.curr()[idx].0)
    }

    pub(super) fn float(&self) -> (i64, f64) {
        self.position().map_or((0, 0.0), |idx| self.curr()[idx])
    }

    #[cfg(test)]
    pub(super) fn ramp_state(&self) -> (usize, usize, isize) {
        (self.batch_size, self.curr_len, self.curr_index as isize)
    }

    #[cfg(test)]
    pub(super) fn stream_capacities(&self) -> (usize, usize) {
        (
            self.underlying.stream.buf.capacity(),
            self.underlying.stream.scratch.capacity(),
        )
    }
}
