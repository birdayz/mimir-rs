//! Ported from github.com/grafana/mimir/pkg/querier/batch/{batch,chunk,merge,non_overlapping,stream}.go
//!
//! Literal port of Go's batch-based merge of overlapping chunks: the same adaptive batch-size
//! ramp (1, 2, 4, ... up to `BATCH_SIZE`, reset to 1 on every seek), the same timestamp heap and
//! the same `batchStream.merge` fold, so equal timestamps and counter-reset hints resolve exactly
//! like upstream. Batches are fixed-size stack arrays and chunks are decoded on demand.

use std::collections::VecDeque;

use mimir_storage::chunk::histogram_pool::{
    copy_float_histogram_into, copy_histogram_into, HistogramPool,
};
use mimir_storage::chunk::{Batch, Iterator as ChunkIterator, ValueType, BATCH_SIZE};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, Histogram};

use super::{decide_timestamp_conflict, ChunkSlice, GoTimestampHeap};

/// Go `chunkIterator`.
struct ChunkBatchIterator {
    through: i64,
    it: Option<Box<dyn ChunkIterator>>,
    batch: Batch,
}

impl ChunkBatchIterator {
    fn reset(&mut self, chunk: &ChunkSlice) {
        self.through = chunk.through;
        self.it = Some(chunk.data.new_iterator(self.it.take()));
        self.batch.length = 0;
        self.batch.index = 0;
    }

    fn seek(&mut self, t: i64, size: usize, pool: &mut HistogramPool) -> ValueType {
        if self.through < t {
            return ValueType::None;
        }
        if self.batch.length > 0 && t <= self.batch.timestamps[self.batch.length - 1] {
            self.batch.index = 0;
            while (self.batch.index as usize) < self.batch.length
                && t > self.batch.timestamps[self.batch.index as usize]
            {
                self.batch.index += 1;
            }
            if (self.batch.index as usize) + size < self.batch.length {
                return self.batch.value_type;
            }
        }
        let Some(it) = self.it.as_mut() else {
            return ValueType::None;
        };
        let typ = it.find_at_or_after(t);
        if typ != ValueType::None {
            it.batch_into(size, typ, &mut self.batch, pool);
            if self.batch.length > 0 {
                return typ;
            }
        }
        ValueType::None
    }

    fn next(&mut self, size: usize, pool: &mut HistogramPool) -> ValueType {
        let Some(it) = self.it.as_mut() else {
            return ValueType::None;
        };
        let typ = it.scan();
        if typ != ValueType::None {
            it.batch_into(size, typ, &mut self.batch, pool);
            if self.batch.length > 0 {
                return typ;
            }
        }
        ValueType::None
    }

    fn at_time(&self) -> i64 {
        self.batch.timestamps[0]
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.it
            .as_ref()
            .and_then(|it| it.err())
            .map(mimir_storage::series::StorageError::new)
    }
}

/// Go `nonOverlappingIterator`.
struct NonOverlappingBatches {
    curr: usize,
    chunks: Vec<ChunkSlice>,
    iter: ChunkBatchIterator,
}

impl NonOverlappingBatches {
    fn new(chunks: Vec<ChunkSlice>) -> Self {
        let mut it = Self {
            curr: 0,
            chunks,
            iter: ChunkBatchIterator {
                through: 0,
                it: None,
                batch: Batch::default(),
            },
        };
        it.iter.reset(&it.chunks[0]);
        it
    }

    fn seek(&mut self, t: i64, size: usize, pool: &mut HistogramPool) -> ValueType {
        loop {
            let typ = self.iter.seek(t, size, pool);
            if typ != ValueType::None {
                return typ;
            }
            if self.iter.err().is_some() || !self.advance_chunk() {
                return ValueType::None;
            }
        }
    }

    fn next(&mut self, size: usize, pool: &mut HistogramPool) -> ValueType {
        loop {
            let typ = self.iter.next(size, pool);
            if typ != ValueType::None {
                return typ;
            }
            if self.iter.err().is_some() || !self.advance_chunk() {
                return ValueType::None;
            }
        }
    }

    fn advance_chunk(&mut self) -> bool {
        self.curr += 1;
        if self.curr < self.chunks.len() {
            self.iter.reset(&self.chunks[self.curr]);
        }
        self.curr < self.chunks.len()
    }

    fn at_time(&self) -> i64 {
        self.iter.at_time()
    }

    /// Hands the pending batch to the merge through pooled histogram objects. Go's Batch()
    /// returns the batch by value, so leave the chunk iterator's retained batch in place:
    /// a later Seek can rewind inside it.
    fn batch_snapshot_into(&self, out: &mut Batch, pool: &mut HistogramPool) {
        let src = &self.iter.batch;
        out.copy_fixed_from(src);
        match src.value_type {
            ValueType::Histogram => {
                out.histogram_values.clear();
                out.float_histogram_values.clear();
                for h in &src.histogram_values[..src.length] {
                    let mut dst = pool.get_h();
                    copy_histogram_into(h, &mut dst);
                    out.histogram_values.push(dst);
                }
            }
            ValueType::FloatHistogram => {
                out.histogram_values.clear();
                out.float_histogram_values.clear();
                for h in &src.float_histogram_values[..src.length] {
                    let mut dst = pool.get_fh();
                    copy_float_histogram_into(h, &mut dst);
                    out.float_histogram_values.push(dst);
                }
            }
            ValueType::Float | ValueType::None => {
                out.histogram_values.clear();
                out.float_histogram_values.clear();
            }
        }
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        if self.curr < self.chunks.len() {
            self.iter.err()
        } else {
            None
        }
    }
}

/// Go `batchStream`.
struct BatchStream {
    batches: VecDeque<Batch>,
    scratch: VecDeque<Batch>,
    prev_iterator_id: i32,
}

struct StreamBuilder {
    done: VecDeque<Batch>,
    b: Batch,
    size: usize,
    prev_iterator_id: i32,
}

impl StreamBuilder {
    fn next_batch(&mut self, value_type: ValueType, spare: &mut Vec<Batch>) {
        self.b.length = self.b.index as usize;
        let finished = std::mem::take(&mut self.b);
        self.done.push_back(finished);
        self.b = spare.pop().unwrap_or_default();
        self.b.reset_header(value_type);
    }

    fn populate(
        &mut self,
        src: &mut Batch,
        value_type: ValueType,
        iterator_id: i32,
        spare: &mut Vec<Batch>,
    ) {
        if self.b.index == 0 {
            self.b.value_type = value_type;
        } else if self.b.index as usize == self.size || self.b.value_type != value_type {
            self.next_batch(value_type, spare);
        }
        let at = self.b.index as usize;
        let from = src.index as usize;
        let mut iterator_id = iterator_id;
        match value_type {
            ValueType::Float => {
                let (t, v) = src.at();
                self.b.timestamps[at] = t;
                self.b.values[at] = v;
            }
            ValueType::Histogram => {
                self.b.timestamps[at] = src.timestamps[from];
                let mut h = std::mem::take(&mut src.histogram_values[from]);
                if iterator_id == -1 {
                    iterator_id = src.get_iterator_id();
                }
                if self.prev_iterator_id != iterator_id
                    && self.prev_iterator_id != -1
                    && h.counter_reset_hint != CounterResetHint::GaugeType
                    && h.counter_reset_hint != CounterResetHint::UnknownCounterReset
                {
                    h.counter_reset_hint = CounterResetHint::UnknownCounterReset;
                }
                self.b.histogram_values.push(h);
                self.b.set_iterator_id(iterator_id);
            }
            ValueType::FloatHistogram => {
                self.b.timestamps[at] = src.timestamps[from];
                let mut h = std::mem::take(&mut src.float_histogram_values[from]);
                if iterator_id == -1 {
                    iterator_id = src.get_iterator_id();
                }
                if self.prev_iterator_id != iterator_id
                    && self.prev_iterator_id != -1
                    && h.counter_reset_hint != CounterResetHint::GaugeType
                    && h.counter_reset_hint != CounterResetHint::UnknownCounterReset
                {
                    h.counter_reset_hint = CounterResetHint::UnknownCounterReset;
                }
                self.b.float_histogram_values.push(h);
                self.b.set_iterator_id(iterator_id);
            }
            ValueType::None => {}
        }
        self.prev_iterator_id = iterator_id;
        self.b.index += 1;
    }
}

impl BatchStream {
    fn len(&self) -> usize {
        self.batches.len()
    }

    fn remove_first(&mut self, pool: &mut HistogramPool, spare: &mut Vec<Batch>) {
        if let Some(mut b) = self.batches.pop_front() {
            pool.recycle_lanes(&mut b);
            if spare.len() < 8 {
                spare.push(b);
            }
        }
    }

    fn has_next(&self) -> ValueType {
        self.batches
            .front()
            .map_or(ValueType::None, |batch| batch.value_type)
    }

    fn curr(&self) -> &Batch {
        &self.batches[0]
    }

    fn curr_mut(&mut self) -> &mut Batch {
        &mut self.batches[0]
    }

    fn next(&mut self, pool: &mut HistogramPool, spare: &mut Vec<Batch>) {
        let Some(b) = self.batches.front_mut() else {
            return;
        };
        b.index += 1;
        if b.index as usize >= b.length {
            let mut b = self.batches.pop_front().expect("front batch");
            pool.recycle_lanes(&mut b);
            if spare.len() < 8 {
                spare.push(b);
            }
        }
    }

    /// Go `batchStream.merge`.
    fn merge(
        &mut self,
        batch: &mut Batch,
        size: usize,
        iterator_id: i32,
        pool: &mut HistogramPool,
        spare: &mut Vec<Batch>,
    ) {
        if self.batches.is_empty()
            && batch.value_type == ValueType::Float
            && batch.index == 0
            && batch.length > 0
            && batch.length <= size
        {
            batch.index = 0;
            self.batches.push_back(std::mem::take(batch));
            self.prev_iterator_id = iterator_id;
            return;
        }

        let mut builder = StreamBuilder {
            done: std::mem::take(&mut self.scratch),
            b: spare.pop().unwrap_or_default(),
            size,
            prev_iterator_id: self.prev_iterator_id,
        };
        builder.b.reset_header(ValueType::None);

        loop {
            let lt = self.has_next();
            let rt = batch.has_next();
            if lt == ValueType::None || rt == ValueType::None {
                break;
            }
            let t1 = self.curr().at_time();
            let t2 = batch.at_time();
            if t1 < t2 {
                builder.populate(self.curr_mut(), lt, -1, spare);
                self.next(pool, spare);
            } else if t1 > t2 {
                builder.populate(batch, rt, iterator_id, spare);
                batch.next();
            } else {
                if decide_timestamp_conflict(self.curr(), batch) {
                    builder.populate(self.curr_mut(), lt, -1, spare);
                } else {
                    builder.populate(batch, rt, iterator_id, spare);
                }
                self.next(pool, spare);
                batch.next();
            }
        }

        loop {
            let t = self.has_next();
            if t == ValueType::None {
                break;
            }
            builder.populate(self.curr_mut(), t, -1, spare);
            self.next(pool, spare);
        }

        loop {
            let t = batch.has_next();
            if t == ValueType::None {
                break;
            }
            builder.populate(batch, t, iterator_id, spare);
            batch.next();
        }

        builder.b.length = builder.b.index as usize;
        let last = std::mem::take(&mut builder.b);
        builder.done.push_back(last);
        self.prev_iterator_id = builder.prev_iterator_id;
        for b in builder.done.iter_mut() {
            b.index = 0;
        }
        self.scratch = std::mem::replace(&mut self.batches, builder.done);
        for mut b in self.scratch.drain(..) {
            // populate() moved the histogram objects into builder.done; only Default holes
            // remain here. Keep their lane capacity, but do not pollute the object pool.
            b.histogram_values.clear();
            b.float_histogram_values.clear();
            if spare.len() < 8 {
                spare.push(b);
            }
        }
    }
}

/// Go `mergeIterator`. Next() silently drops a partition whose chunk fails to decode
/// mid-stream: only the initial Next() in the constructor and Seek() consult child errors.
pub(super) struct GoMergeIterator {
    its: Vec<NonOverlappingBatches>,
    heap: GoTimestampHeap,
    batches: BatchStream,
    curr_err: Option<mimir_storage::series::StorageError>,
    pool: HistogramPool,
    spare: Vec<Batch>,
}

impl GoMergeIterator {
    pub(super) fn new(groups: Vec<Vec<ChunkSlice>>) -> Self {
        let mut merged = Self {
            heap: GoTimestampHeap::with_capacity(groups.len()),
            its: groups.into_iter().map(NonOverlappingBatches::new).collect(),
            batches: BatchStream {
                batches: VecDeque::new(),
                scratch: VecDeque::new(),
                prev_iterator_id: -1,
            },
            curr_err: None,
            pool: HistogramPool::default(),
            spare: Vec::new(),
        };
        for idx in 0..merged.its.len() {
            if merged.its[idx].next(1, &mut merged.pool) != ValueType::None {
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

    fn seek(&mut self, t: i64, size: usize) -> ValueType {
        if self.curr_err.is_some() {
            return ValueType::None;
        }

        while self.batches.len() > 0 {
            let batch = &mut self.batches.batches[0];
            if batch.timestamps[batch.length - 1] >= t {
                batch.index = 0;
                while (batch.index as usize) < batch.length
                    && batch.timestamps[batch.index as usize] < t
                {
                    batch.index += 1;
                }
                break;
            }
            self.batches.remove_first(&mut self.pool, &mut self.spare);
        }

        if self.batches.len() == 0 {
            self.heap.clear();
            for idx in 0..self.its.len() {
                if self.its[idx].seek(t, size, &mut self.pool) != ValueType::None {
                    self.heap.push_unordered(idx);
                    continue;
                }
                if let Some(err) = self.its[idx].err() {
                    self.curr_err = Some(err);
                    return ValueType::None;
                }
            }
            let its = &self.its;
            self.heap.init(&|g| its[g].at_time());
        }

        self.build_next_batch(size)
    }

    fn next(&mut self, size: usize) -> ValueType {
        if self.curr_err.is_some() {
            return ValueType::None;
        }
        if self.batches.len() > 0 {
            self.batches.remove_first(&mut self.pool, &mut self.spare);
        }
        self.build_next_batch(size)
    }

    fn build_next_batch(&mut self, size: usize) -> ValueType {
        while let Some(top) = self.heap.top() {
            if self.batches.len() > 0 {
                let batch = self.batches.curr();
                if batch.timestamps[batch.length - 1] < self.its[top].at_time() {
                    break;
                }
            }
            let mut batch = self.spare.pop().unwrap_or_default();
            self.its[top].batch_snapshot_into(&mut batch, &mut self.pool);
            self.batches.merge(
                &mut batch,
                size,
                top as i32,
                &mut self.pool,
                &mut self.spare,
            );
            // The merge moved this snapshot's histogram objects into the stream.
            batch.histogram_values.clear();
            batch.float_histogram_values.clear();
            if self.spare.len() < 8 {
                self.spare.push(batch);
            }

            if self.its[top].next(size, &mut self.pool) != ValueType::None {
                let its = &self.its;
                self.heap.fix_top(&|g| its[g].at_time());
            } else {
                let its = &self.its;
                self.heap.pop_top(&|g| its[g].at_time());
            }
        }

        if self.batches.len() > 0 {
            return self.batches.curr().value_type;
        }
        ValueType::None
    }
}

/// Go `iteratorAdapter`.
pub(super) struct GoMergeAdapter {
    batch_size: usize,
    curr: Batch,
    underlying: GoMergeIterator,
}

impl GoMergeAdapter {
    pub(super) fn new(groups: Vec<Vec<ChunkSlice>>) -> Self {
        Self {
            batch_size: 1,
            curr: Batch::default(),
            underlying: GoMergeIterator::new(groups),
        }
    }

    pub(super) fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.underlying.curr_err.clone()
    }

    fn position(&self) -> Option<usize> {
        let idx = self.curr.index;
        (idx >= 0 && (idx as usize) < self.curr.length).then_some(idx as usize)
    }

    fn copy_curr_from_underlying(&mut self) {
        self.underlying.pool.recycle_lanes(&mut self.curr);
        let src = self.underlying.batches.curr();
        let len = src.length;
        self.curr.copy_fixed_from(src);
        self.curr.histogram_values.clear();
        self.curr.float_histogram_values.clear();
        match src.value_type {
            ValueType::Histogram => {
                for h in &src.histogram_values[..len] {
                    let mut dst = self.underlying.pool.get_h();
                    copy_histogram_into(h, &mut dst);
                    self.curr.histogram_values.push(dst);
                }
            }
            ValueType::FloatHistogram => {
                for h in &src.float_histogram_values[..len] {
                    let mut dst = self.underlying.pool.get_fh();
                    copy_float_histogram_into(h, &mut dst);
                    self.curr.float_histogram_values.push(dst);
                }
            }
            ValueType::Float | ValueType::None => {}
        }
    }

    fn settle(&mut self) -> ValueType {
        if self.position().is_none() {
            return ValueType::None;
        }
        self.curr.value_type
    }

    pub(super) fn next(&mut self) -> ValueType {
        self.curr.index += 1;
        while self.curr.index >= self.curr.length as isize
            && self.underlying.next(self.batch_size) != ValueType::None
        {
            self.copy_curr_from_underlying();
            self.batch_size = (self.batch_size * 2).min(BATCH_SIZE);
        }
        self.settle()
    }

    pub(super) fn next_float_batch(
        &mut self,
        dst: &mut [(i64, f64)],
        stop_after_t: i64,
    ) -> (usize, ValueType) {
        let mut n = 0;
        while n < dst.len() {
            self.curr.index += 1;
            while self.curr.index >= self.curr.length as isize
                && self.underlying.next(self.batch_size) != ValueType::None
            {
                self.copy_curr_from_underlying();
                self.batch_size = (self.batch_size * 2).min(BATCH_SIZE);
            }
            let Some(idx) = self.position() else {
                return (n, ValueType::None);
            };
            if self.curr.value_type != ValueType::Float {
                return (n, self.curr.value_type);
            }
            let take = (self.curr.length - idx).min(dst.len() - n);
            let ts = &self.curr.timestamps[idx..idx + take];
            let vs = &self.curr.values[idx..idx + take];
            for k in 0..take {
                let t = ts[k];
                dst[n] = (t, vs[k]);
                n += 1;
                if t >= stop_after_t {
                    self.curr.index = (idx + k) as isize;
                    return (n, ValueType::Float);
                }
            }
            self.curr.index = (idx + take - 1) as isize;
        }
        (n, ValueType::Float)
    }

    pub(super) fn seek(&mut self, t: i64) -> ValueType {
        // Go's iteratorAdapter.Seek only uses the current batch while Index < Length.
        // Once the batch is exhausted the whole optimisation is skipped and the
        // underlying iterator is seeked afresh.
        if let Some(idx) = self.position() {
            if t <= self.curr.timestamps[idx] {
                return self.settle();
            }
            if t <= self.curr.timestamps[self.curr.length - 1] {
                let mut idx = idx;
                while idx < self.curr.length && t > self.curr.timestamps[idx] {
                    idx += 1;
                }
                self.curr.index = idx as isize;
                return self.settle();
            }
        }

        self.curr.length = 0;
        self.batch_size = 1;
        let typ = self.underlying.seek(t, self.batch_size);
        if typ != ValueType::None {
            self.copy_curr_from_underlying();
            if self.position().is_some() {
                return self.settle();
            }
        }
        ValueType::None
    }

    #[cfg(test)]
    pub(super) fn curr_batch(&self) -> &Batch {
        &self.curr
    }

    #[cfg(test)]
    pub(super) fn ramp_state(&self) -> (usize, usize, isize) {
        (self.batch_size, self.curr.length, self.curr.index)
    }

    pub(super) fn timestamp(&self) -> i64 {
        self.position().map_or(0, |idx| self.curr.timestamps[idx])
    }

    pub(super) fn float(&self) -> (i64, f64) {
        match self.position() {
            Some(idx) if self.curr.value_type == ValueType::Float => {
                (self.curr.timestamps[idx], self.curr.values[idx])
            }
            _ => (0, 0.0),
        }
    }

    pub(super) fn histogram(&self) -> Option<(i64, &mimir_tsdb::chunkenc::Histogram)> {
        match self.position() {
            Some(idx) if self.curr.value_type == ValueType::Histogram => self
                .curr
                .histogram_values
                .get(idx)
                .map(|h| (self.curr.timestamps[idx], h)),
            _ => None,
        }
    }

    pub(super) fn float_histogram(&self) -> Option<(i64, &mimir_tsdb::chunkenc::FloatHistogram)> {
        match self.position() {
            Some(idx) if self.curr.value_type == ValueType::FloatHistogram => self
                .curr
                .float_histogram_values
                .get(idx)
                .map(|h| (self.curr.timestamps[idx], h)),
            _ => None,
        }
    }

    pub(super) fn histogram_into(&self, dst: &mut Histogram) -> i64 {
        match self.histogram() {
            Some((t, h)) => {
                copy_histogram_into(h, dst);
                t
            }
            None => {
                *dst = Histogram::default();
                0
            }
        }
    }

    pub(super) fn float_histogram_into(&self, dst: &mut FloatHistogram) -> i64 {
        match self.position() {
            Some(idx) if self.curr.value_type == ValueType::Histogram => {
                if let Some(h) = self.curr.histogram_values.get(idx) {
                    h.to_float_in_place(dst);
                    return self.curr.timestamps[idx];
                }
                *dst = FloatHistogram::default();
                0
            }
            Some(idx) if self.curr.value_type == ValueType::FloatHistogram => {
                if let Some(h) = self.curr.float_histogram_values.get(idx) {
                    copy_float_histogram_into(h, dst);
                    return self.curr.timestamps[idx];
                }
                *dst = FloatHistogram::default();
                0
            }
            _ => {
                *dst = FloatHistogram::default();
                0
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair};

    use super::super::{partition_chunks_owned, ChunkSlice};
    use super::{GoMergeAdapter, ValueType};

    fn xor_chunk(samples: &[(i64, f64)]) -> ChunkSlice {
        let mut data = new_for_encoding(Encoding::PrometheusXorChunk).expect("xor chunk");
        for &(timestamp, value) in samples {
            data.add(SamplePair { timestamp, value }).expect("add");
        }
        ChunkSlice::new(samples[0].0, samples[samples.len() - 1].0, data)
    }

    #[test]
    fn within_batch_seek_after_next_float_batch_does_not_refill() {
        let chunks = vec![
            xor_chunk(&[
                (0, 0.5),
                (1, 1.5),
                (2, 2.5),
                (3, 3.5),
                (4, 4.5),
                (5, 5.5),
                (6, 6.5),
            ]),
            xor_chunk(&[
                (1, 10.5),
                (2, 20.5),
                (3, 30.5),
                (4, 40.5),
                (5, 50.5),
                (6, 60.5),
            ]),
        ];
        let mut it = GoMergeAdapter::new(partition_chunks_owned(chunks));
        let mut dst = [(0_i64, 0.0_f64); 1];
        for _ in 0..3 {
            let (n, vt) = it.next_float_batch(&mut dst, i64::MAX);
            assert_eq!((n, vt), (1, ValueType::Float));
        }
        assert!(
            (it.curr.index as usize) + 1 < it.curr.length,
            "expected unread samples in curr batch: index={} length={}",
            it.curr.index,
            it.curr.length
        );
        let target_t = it.curr.timestamps[it.curr.length - 1];
        let ramp_before = it.batch_size;
        assert_eq!(it.seek(target_t), ValueType::Float);
        assert_eq!(it.timestamp(), target_t);
        assert_eq!(
            it.batch_size, ramp_before,
            "in-batch seek must not reset batch_size to 1 via underlying refill"
        );
        // Subsequent next() must advance cleanly past the in-batch target.
        assert_eq!(it.next(), ValueType::Float);
        assert_eq!(it.timestamp(), target_t + 1);
    }

    #[test]
    fn batch_stream_moves_empty_float_batch_and_reuses_scratch_deque() {
        use super::{Batch, BatchStream};
        use mimir_storage::chunk::HistogramPool;
        use std::collections::VecDeque;

        let mut stream = BatchStream {
            batches: VecDeque::new(),
            scratch: VecDeque::new(),
            prev_iterator_id: -1,
        };
        let make_float_batch = |ts: &[i64], vs: &[f64]| {
            let mut b = Batch::default();
            b.value_type = ValueType::Float;
            b.index = 0;
            b.length = ts.len();
            b.timestamps[..ts.len()].copy_from_slice(ts);
            b.values[..vs.len()].copy_from_slice(vs);
            b
        };
        let mut b1 = make_float_batch(&[10, 20, 30], &[1.0, 2.0, 3.0]);
        stream.merge(
            &mut b1,
            4,
            0,
            &mut HistogramPool::default(),
            &mut Vec::new(),
        );
        // Empty-stream fast path moved b1 directly without populating scratch.
        assert_eq!(b1.length, 0);
        assert_eq!(stream.batches.len(), 1);
        assert_eq!(stream.scratch.capacity(), 0);

        // Warm overlapping merges populate scratch once and reuse both deque capacities.
        let mut b2 = make_float_batch(&[15, 25, 35], &[1.5, 2.5, 3.5]);
        stream.merge(
            &mut b2,
            4,
            1,
            &mut HistogramPool::default(),
            &mut Vec::new(),
        );
        let cap_batches = stream.batches.capacity();
        let cap_scratch = stream.scratch.capacity();
        assert!(cap_batches > 0 && cap_scratch > 0);

        for round in 0..10 {
            stream.batches.clear();
            let mut left = make_float_batch(&[100 + round, 102 + round], &[1.0, 2.0]);
            stream.merge(
                &mut left,
                4,
                0,
                &mut HistogramPool::default(),
                &mut Vec::new(),
            );

            let mut right = make_float_batch(&[101 + round, 103 + round], &[1.5, 2.5]);
            stream.merge(
                &mut right,
                4,
                1,
                &mut HistogramPool::default(),
                &mut Vec::new(),
            );
            assert_eq!(
                stream.batches.capacity().max(stream.scratch.capacity()),
                cap_batches.max(cap_scratch)
            );
        }
    }
}
#[test]
fn spare_batch_shell_capacity_never_exceeds_eight() {
    let mut pool = HistogramPool::default();
    let mut spare = Vec::new();
    let mut stream = BatchStream {
        batches: std::collections::VecDeque::new(),
        scratch: std::collections::VecDeque::new(),
        prev_iterator_id: -1,
    };
    for i in 0..64 {
        let mut b = Batch::default();
        b.value_type = ValueType::Histogram;
        b.length = 1;
        b.histogram_values.push(mimir_tsdb::chunkenc::Histogram {
            count: i,
            positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1],
            ..Default::default()
        });
        stream.merge(&mut b, 4, 0, &mut pool, &mut spare);
        while stream.batches.len() > 1 {
            stream.remove_first(&mut pool, &mut spare);
        }
        assert!(spare.len() <= 8, "spare shells: {}", spare.len());
    }
    assert!(spare.len() <= 8);
}
