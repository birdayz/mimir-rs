//! Ported from github.com/grafana/mimir/pkg/querier/batch/.
//!
//! Batch-oriented chunk iterators and deterministic merging of overlapping
//! store-gateway chunks.

use std::cmp::Ordering;

use mimir_storage::chunk::{
    Batch, EncodedChunk, Iterator as ChunkIterator, SamplePair, ValueType, BATCH_SIZE,
};
use mimir_storage::series::{Labels, SeriesIterator};

#[derive(Clone, Debug)]
pub struct ChunkSlice {
    pub from: i64,
    pub through: i64,
    pub data: Box<dyn EncodedChunk>,
}

impl ChunkSlice {
    pub fn new(from: i64, through: i64, data: Box<dyn EncodedChunk>) -> Self {
        Self {
            from,
            through,
            data,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Sample {
    Float {
        timestamp: i64,
        start_timestamp: i64,
        value: f64,
    },
    Histogram {
        timestamp: i64,
        start_timestamp: i64,
        histogram: Box<mimir_tsdb::chunkenc::Histogram>,
    },
    FloatHistogram {
        timestamp: i64,
        start_timestamp: i64,
        histogram: Box<mimir_tsdb::chunkenc::FloatHistogram>,
    },
}

impl Sample {
    fn timestamp(&self) -> i64 {
        match self {
            Self::Float { timestamp, .. }
            | Self::Histogram { timestamp, .. }
            | Self::FloatHistogram { timestamp, .. } => *timestamp,
        }
    }

    fn start_timestamp(&self) -> i64 {
        match self {
            Self::Float {
                start_timestamp, ..
            }
            | Self::Histogram {
                start_timestamp, ..
            }
            | Self::FloatHistogram {
                start_timestamp, ..
            } => *start_timestamp,
        }
    }

    fn value_type(&self) -> ValueType {
        match self {
            Self::Float { .. } => ValueType::Float,
            Self::Histogram { .. } => ValueType::Histogram,
            Self::FloatHistogram { .. } => ValueType::FloatHistogram,
        }
    }

    fn reset_counter_reset_hint_on_switch(&mut self) {
        use mimir_tsdb::chunkenc::CounterResetHint;
        match self {
            Self::Histogram { histogram, .. } => {
                if histogram.counter_reset_hint != CounterResetHint::GaugeType
                    && histogram.counter_reset_hint != CounterResetHint::UnknownCounterReset
                {
                    histogram.counter_reset_hint = CounterResetHint::UnknownCounterReset;
                }
            }
            Self::FloatHistogram { histogram, .. } => {
                if histogram.counter_reset_hint != CounterResetHint::GaugeType
                    && histogram.counter_reset_hint != CounterResetHint::UnknownCounterReset
                {
                    histogram.counter_reset_hint = CounterResetHint::UnknownCounterReset;
                }
            }
            Self::Float { .. } => {}
        }
    }

    /// Matches Go `decideTimestampConflict(left, right)`: returns true if `self` (left) wins over `other` (right).
    fn left_wins_over(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Float { value: left, .. }, Self::Float { value: right, .. }) => left > right,
            (
                Self::Histogram {
                    histogram: left, ..
                },
                Self::Histogram {
                    histogram: right, ..
                },
            ) => {
                if left.count == right.count {
                    left.sum > right.sum
                } else {
                    left.count > right.count
                }
            }
            (
                Self::FloatHistogram {
                    histogram: left, ..
                },
                Self::FloatHistogram {
                    histogram: right, ..
                },
            ) => {
                if left.count == right.count {
                    left.sum > right.sum
                } else {
                    left.count > right.count
                }
            }
            (Self::FloatHistogram { .. }, _) => true,
            (_, Self::FloatHistogram { .. }) => false,
            (Self::Histogram { .. }, _) => true,
            (_, Self::Histogram { .. }) => false,
        }
    }
}

/// Upper bound on the up-front reservation for a group's decoded samples. The sample count in a
/// chunk header is untrusted: a truncated or corrupt chunk can advertise up to 65535 samples while
/// carrying a handful of bytes, so the reservation is limited by the bits actually present (every
/// sample takes at least one) and by an absolute cap; the vector grows as samples really decode.
const MAX_INITIAL_RESERVE: usize = 4096;

fn initial_reserve(group: &[ChunkSlice]) -> usize {
    group
        .iter()
        .map(|chunk| chunk.data.len().min(chunk.data.as_bytes().len().saturating_mul(8)))
        .fold(0_usize, usize::saturating_add)
        .min(MAX_INITIAL_RESERVE)
}

fn decode_chunk_into(
    chunk: &ChunkSlice,
    reuse: &mut Option<Box<dyn ChunkIterator>>,
    out: &mut Vec<Sample>,
) -> Result<(), String> {
    let mut iter = chunk.data.new_iterator(reuse.take());
    let xor_floats = chunk.data.encoding() == mimir_storage::chunk::Encoding::PrometheusXorChunk;
    loop {
        match iter.scan() {
            ValueType::None => break,
            ValueType::Float => {
                let sample = iter.value();
                out.push(Sample::Float {
                    timestamp: sample.timestamp,
                    start_timestamp: iter.at_st(),
                    value: sample.value,
                });
                if xor_floats {
                    let mut run = [(0_i64, 0.0_f64); 32];
                    loop {
                        let n = iter.fill_float_samples(&mut run, i64::MAX);
                        if n == 0 {
                            break;
                        }
                        out.extend(run[..n].iter().map(|&(timestamp, value)| Sample::Float {
                            timestamp,
                            start_timestamp: 0,
                            value,
                        }));
                    }
                }
            }
            ValueType::Histogram => {
                let (timestamp, histogram) = iter.at_histogram();
                out.push(Sample::Histogram {
                    timestamp,
                    start_timestamp: iter.at_st(),
                    histogram: Box::new(histogram),
                });
            }
            ValueType::FloatHistogram => {
                let (timestamp, histogram) = iter.at_float_histogram();
                out.push(Sample::FloatHistogram {
                    timestamp,
                    start_timestamp: iter.at_st(),
                    histogram: Box::new(histogram),
                });
            }
        }
    }
    if let Some(err) = iter.err() {
        return Err(err.to_string());
    }
    *reuse = Some(iter);
    Ok(())
}

pub fn partition_chunks(chunks: &mut [ChunkSlice]) -> Vec<Vec<ChunkSlice>> {
    if chunks.is_empty() {
        return Vec::new();
    }
    if chunks.len() > 1 {
        chunks.sort_by_key(|chunk| chunk.from);
    }
    partition_sorted_chunks(chunks.iter().cloned())
}

fn partition_chunks_owned(mut chunks: Vec<ChunkSlice>) -> Vec<Vec<ChunkSlice>> {
    if chunks.len() > 1 && !chunks.is_sorted_by_key(|chunk| chunk.from) {
        chunks.sort_by_key(|chunk| chunk.from);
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

#[derive(Clone, Debug)]
struct MergeIterator {
    samples: Vec<Sample>,
    next_idx: usize,
    current_idx: Option<usize>,
    err: Option<String>,
}

impl MergeIterator {
    fn new(mut chunks: Vec<ChunkSlice>) -> Self {
        let mut merged = Self {
            samples: Vec::new(),
            next_idx: 0,
            current_idx: None,
            err: None,
        };
        let groups = partition_chunks_owned(std::mem::take(&mut chunks));
        let mut decoded_groups: Vec<Vec<Sample>> = Vec::with_capacity(groups.len());
        let mut reuse_iter: Option<Box<dyn ChunkIterator>> = None;
        for group in &groups {
            let mut values = Vec::with_capacity(initial_reserve(group));
            for chunk in group {
                if let Err(err) = decode_chunk_into(chunk, &mut reuse_iter, &mut values) {
                    merged.err = Some(err);
                    return merged;
                }
            }
            if !values.is_sorted_by_key(Sample::timestamp) {
                values.sort_by_key(Sample::timestamp);
            }
            decoded_groups.push(values);
        }
        merged.samples = merge_sample_vectors_owned(decoded_groups);
        merged
    }

    #[inline]
    fn current_sample(&self) -> Option<&Sample> {
        self.current_idx.and_then(|idx| self.samples.get(idx))
    }

    fn advance(&mut self) -> ValueType {
        if self.err.is_some() || self.next_idx >= self.samples.len() {
            self.current_idx = None;
            return ValueType::None;
        }
        let idx = self.next_idx;
        self.next_idx += 1;
        self.current_idx = Some(idx);
        self.samples[idx].value_type()
    }

    fn seek_to(&mut self, timestamp: i64) -> ValueType {
        if self.err.is_some() {
            self.current_idx = None;
            return ValueType::None;
        }
        if let Some(current) = self.current_sample() {
            if current.timestamp() >= timestamp {
                return current.value_type();
            }
        }
        let start = self.next_idx.min(self.samples.len());
        let offset = self.samples[start..]
            .partition_point(|sample| sample.timestamp() < timestamp);
        self.next_idx = start + offset;
        self.current_idx = None;
        self.advance()
    }
}

struct NonOverlappingIterator {
    chunks: Vec<ChunkSlice>,
    next_chunk_idx: usize,
    cur_iter: Option<Box<dyn ChunkIterator>>,
    reuse_iter: Option<Box<dyn ChunkIterator>>,
    cur_chunk_through: i64,
    cur_type: ValueType,
    fallback_hist: Option<(i64, Box<mimir_tsdb::chunkenc::Histogram>)>,
    fallback_fhist: Option<(i64, Box<mimir_tsdb::chunkenc::FloatHistogram>)>,
    err: Option<String>,
}

impl NonOverlappingIterator {
    fn new(chunks: Vec<ChunkSlice>) -> Self {
        Self {
            chunks,
            next_chunk_idx: 0,
            cur_iter: None,
            reuse_iter: None,
            cur_chunk_through: i64::MIN,
            cur_type: ValueType::None,
            fallback_hist: None,
            fallback_fhist: None,
            err: None,
        }
    }

    fn cache_fallback_if_needed(&mut self) {
        if self.fallback_hist.is_some() {
            self.fallback_hist = None;
        }
        if self.fallback_fhist.is_some() {
            self.fallback_fhist = None;
        }
        if self.cur_type == ValueType::Float {
            return;
        }
        let Some(iter) = self.cur_iter.as_mut() else {
            return;
        };
        match self.cur_type {
            ValueType::Histogram if iter.at_histogram_ref().is_none() => {
                let (t, h) = iter.at_histogram();
                self.fallback_hist = Some((t, Box::new(h)));
            }
            ValueType::FloatHistogram if iter.at_float_histogram_ref().is_none() => {
                let (t, h) = iter.at_float_histogram();
                self.fallback_fhist = Some((t, Box::new(h)));
            }
            _ => {}
        }
    }

    fn open_next_chunk(&mut self, min_through: Option<i64>) -> bool {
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
                self.err = Some(err.to_string());
                self.reuse_iter = None;
                self.cur_iter = None;
                self.cur_type = ValueType::None;
                return false;
            }
            self.cur_chunk_through = chunk.through;
            self.cur_iter = Some(iter);
            return true;
        }
        self.reuse_iter = None;
        self.cur_iter = None;
        self.cur_type = ValueType::None;
        false
    }

    fn advance(&mut self) -> ValueType {
        if self.err.is_some() {
            self.cur_type = ValueType::None;
            return ValueType::None;
        }
        loop {
            if let Some(iter) = self.cur_iter.as_mut() {
                let vt = iter.scan();
                if vt != ValueType::None {
                    self.cur_type = vt;
                    if vt != ValueType::Float
                        || self.fallback_hist.is_some()
                        || self.fallback_fhist.is_some()
                    {
                        self.cache_fallback_if_needed();
                    }
                    return vt;
                }
                if let Some(err) = iter.err() {
                    self.err = Some(err.to_string());
                    self.cur_iter = None;
                    self.cur_type = ValueType::None;
                    return ValueType::None;
                }
                self.reuse_iter = self.cur_iter.take();
            }
            if !self.open_next_chunk(None) {
                return ValueType::None;
            }
        }
    }

    fn next_float_batch(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> (usize, ValueType) {
        let mut n = 0;
        while n < dst.len() {
            if self.err.is_none() && self.cur_type == ValueType::Float {
                if let Some(iter) = self.cur_iter.as_mut() {
                    let k = iter.fill_float_samples(&mut dst[n..], stop_after_t);
                    if k > 0 {
                        n += k;
                        self.cache_fallback_if_needed();
                        if dst[n - 1].0 >= stop_after_t {
                            return (n, ValueType::Float);
                        }
                        continue;
                    }
                }
            }
            let vt = self.advance();
            if vt != ValueType::Float {
                return (n, vt);
            }
            let sample = self.at();
            dst[n] = sample;
            n += 1;
            if sample.0 >= stop_after_t {
                return (n, ValueType::Float);
            }
        }
        (n, ValueType::Float)
    }

    fn seek_to(&mut self, timestamp: i64) -> ValueType {
        if self.err.is_some() {
            self.cur_type = ValueType::None;
            return ValueType::None;
        }
        if self.cur_type != ValueType::None {
            if let Some(iter) = self.cur_iter.as_ref() {
                if iter.timestamp() >= timestamp {
                    return self.cur_type;
                }
            }
        }
        loop {
            if let Some(iter) = self.cur_iter.as_mut() {
                if self.cur_chunk_through >= timestamp {
                    let vt = iter.find_at_or_after(timestamp);
                    if vt != ValueType::None {
                        self.cur_type = vt;
                        self.cache_fallback_if_needed();
                        return vt;
                    }
                    if let Some(err) = iter.err() {
                        self.err = Some(err.to_string());
                        self.cur_iter = None;
                        self.cur_type = ValueType::None;
                        return ValueType::None;
                    }
                }
                self.reuse_iter = self.cur_iter.take();
            }
            if !self.open_next_chunk(Some(timestamp)) {
                return ValueType::None;
            }
        }
    }

    fn at(&self) -> (i64, f64) {
        if self.cur_type != ValueType::Float {
            return (0, 0.0);
        }
        let Some(iter) = self.cur_iter.as_ref() else {
            return (0, 0.0);
        };
        let sp = iter.value();
        (sp.timestamp, sp.value)
    }

    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        if self.cur_type != ValueType::Histogram {
            return (0, Default::default());
        }
        if let Some((t, h)) = self.cur_iter.as_ref().and_then(|it| it.at_histogram_ref()) {
            return (t, super::block::integer_histogram_to_prom_for_batch(h));
        }
        if let Some((t, h)) = &self.fallback_hist {
            return (*t, super::block::integer_histogram_to_prom_for_batch(h));
        }
        (0, Default::default())
    }

    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        match self.cur_type {
            ValueType::FloatHistogram => {
                if let Some((t, h)) = self.cur_iter.as_ref().and_then(|it| it.at_float_histogram_ref()) {
                    return (t, super::block::float_histogram_to_prom_for_batch(h));
                }
                if let Some((t, h)) = &self.fallback_fhist {
                    return (*t, super::block::float_histogram_to_prom_for_batch(h));
                }
                (0, Default::default())
            }
            ValueType::Histogram => {
                if let Some((t, h)) = self.cur_iter.as_ref().and_then(|it| it.at_histogram_ref()) {
                    return (t, super::block::float_histogram_to_prom_for_batch(&h.to_float()));
                }
                if let Some((t, h)) = &self.fallback_hist {
                    return (*t, super::block::float_histogram_to_prom_for_batch(&h.to_float()));
                }
                (0, Default::default())
            }
            _ => (0, Default::default()),
        }
    }

    fn at_tsdb_float_histogram(&self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        match self.cur_type {
            ValueType::FloatHistogram => {
                if let Some((t, h)) = self.cur_iter.as_ref().and_then(|it| it.at_float_histogram_ref()) {
                    return (t, h.clone());
                }
                if let Some((t, h)) = &self.fallback_fhist {
                    return (*t, (**h).clone());
                }
                (0, Default::default())
            }
            ValueType::Histogram => {
                if let Some((t, h)) = self.cur_iter.as_ref().and_then(|it| it.at_histogram_ref()) {
                    return (t, h.to_float());
                }
                if let Some((t, h)) = &self.fallback_hist {
                    return (*t, h.to_float());
                }
                (0, Default::default())
            }
            _ => (0, Default::default()),
        }
    }

    fn at_t(&self) -> i64 {
        if self.cur_type == ValueType::None {
            return 0;
        }
        self.cur_iter.as_ref().map_or(0, |it| it.timestamp())
    }

    fn at_st(&self) -> i64 {
        if self.cur_type == ValueType::None {
            return 0;
        }
        self.cur_iter.as_ref().map_or(0, |it| it.at_st())
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }
}

enum BatchInner {
    NonOverlapping(NonOverlappingIterator),
    Merged(MergeIterator),
    FloatMerged(FloatMergeIterator),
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

/// Lazy counterpart of `MergeIterator` for overlapping XOR (float-only) chunks: the same
/// timestamp-ordered merge of the non-overlapping chunk groups as Go's `mergeIterator`, decoding
/// on demand instead of materializing every sample. Equal timestamps are folded in the order Go's
/// timestamp heap pops them: each popped sample is the right operand against the already merged
/// left one, which wins only if strictly greater (`decideTimestampConflict`; a NaN right operand
/// always replaces it). Floats carry no counter-reset hints and no start timestamp.
///
/// Errors found while pulling the next head of a group are deferred to the following `advance`, so
/// the sample that was already resolved is still delivered and a no-op `seek(current_t)` keeps it.
struct FloatMergeIterator {
    groups: Vec<NonOverlappingIterator>,
    heads: Vec<Option<(i64, f64)>>,
    heap: GoTimestampHeap,
    current: Option<(i64, f64)>,
    deferred_err: Option<String>,
    err: Option<String>,
}

impl FloatMergeIterator {
    fn new(groups: Vec<Vec<ChunkSlice>>) -> Self {
        let mut merged = Self {
            heads: Vec::with_capacity(groups.len()),
            heap: GoTimestampHeap::with_capacity(groups.len()),
            groups: groups.into_iter().map(NonOverlappingIterator::new).collect(),
            current: None,
            deferred_err: None,
            err: None,
        };
        for idx in 0..merged.groups.len() {
            let group = &mut merged.groups[idx];
            if group.advance() == ValueType::Float {
                merged.heads.push(Some(group.at()));
            } else {
                if merged.err.is_none() {
                    merged.err = group.err();
                }
                merged.heads.push(None);
            }
        }
        merged.rebuild_heap();
        merged
    }

    fn rebuild_heap(&mut self) {
        self.heap.clear();
        for (idx, head) in self.heads.iter().enumerate() {
            if head.is_some() {
                self.heap.push_unordered(idx);
            }
        }
        let heads = &self.heads;
        self.heap.init(&|g| heads[g].map_or(i64::MAX, |head| head.0));
    }

    /// Moves group `idx` (the heap top) to its next sample, like Go's `Next` + `heap.Fix`/`heap.Pop`.
    fn pull_top(&mut self, idx: usize) {
        let group = &mut self.groups[idx];
        if group.advance() == ValueType::Float {
            self.heads[idx] = Some(group.at());
            let heads = &self.heads;
            self.heap.fix_top(&|g| heads[g].map_or(i64::MAX, |head| head.0));
        } else {
            if self.deferred_err.is_none() {
                self.deferred_err = group.err();
            }
            self.heads[idx] = None;
            let heads = &self.heads;
            self.heap.pop_top(&|g| heads[g].map_or(i64::MAX, |head| head.0));
        }
    }

    fn fail(&mut self, err: String) -> ValueType {
        self.err = Some(err);
        self.current = None;
        ValueType::None
    }

    fn advance(&mut self) -> ValueType {
        if self.err.is_some() {
            self.current = None;
            return ValueType::None;
        }
        if let Some(err) = self.deferred_err.take() {
            return self.fail(err);
        }
        let mut pending: Option<(i64, f64)> = None;
        loop {
            let top = self.heap.top();
            if let Some(resolved) = pending {
                let top_ts = top.and_then(|g| self.heads[g]).map(|head| head.0);
                if top_ts.is_none_or(|ts| ts > resolved.0) {
                    self.current = Some(resolved);
                    return ValueType::Float;
                }
            }
            let Some(idx) = top else {
                self.current = None;
                return ValueType::None;
            };
            let Some(sample) = self.heads[idx] else {
                self.current = None;
                return ValueType::None;
            };
            pending = match pending {
                Some(left) if left.1 > sample.1 => Some(left),
                _ => Some(sample),
            };
            self.pull_top(idx);
        }
    }

    fn seek_to(&mut self, timestamp: i64) -> ValueType {
        if self.err.is_some() {
            self.current = None;
            return ValueType::None;
        }
        if self.current.is_some_and(|(t, _)| t >= timestamp) {
            return ValueType::Float;
        }
        if let Some(err) = self.deferred_err.take() {
            return self.fail(err);
        }
        for idx in 0..self.heads.len() {
            if !self.heads[idx].is_some_and(|(t, _)| t < timestamp) {
                continue;
            }
            let group = &mut self.groups[idx];
            if group.seek_to(timestamp) == ValueType::Float {
                self.heads[idx] = Some(group.at());
            } else {
                self.heads[idx] = None;
                if let Some(err) = group.err() {
                    return self.fail(err);
                }
            }
        }
        self.rebuild_heap();
        self.advance()
    }
}

#[cfg(test)]
fn merge_sample_vectors(groups: &[Vec<Sample>]) -> Vec<Sample> {
    merge_sample_vectors_owned(groups.to_vec())
}

/// Moves the winning sample out of its group instead of cloning it. Samples are consumed in the
/// order Go's timestamp heap pops them and equal timestamps are folded left to right through
/// `decideTimestampConflict` (Go `pkg/querier/batch/merge.go`, `stream.go`).
fn merge_sample_vectors_owned(mut groups: Vec<Vec<Sample>>) -> Vec<Sample> {
    if groups.len() <= 1 {
        return groups.pop().unwrap_or_default();
    }
    let mut positions = vec![0_usize; groups.len()];
    let mut out: Vec<Sample> = Vec::with_capacity(groups.iter().map(Vec::len).sum());
    let mut prev_group_idx: Option<usize> = None;
    let mut heap = GoTimestampHeap::with_capacity(groups.len());
    for (idx, group) in groups.iter().enumerate() {
        if !group.is_empty() {
            heap.push_unordered(idx);
        }
    }
    {
        let (groups, positions) = (&groups, &positions);
        heap.init(&|g| groups[g][positions[g]].timestamp());
    }
    let mut pending: Option<(usize, Sample)> = None;
    loop {
        let top = heap.top();
        if let Some((_, resolved)) = &pending {
            let top_ts = top.map(|g| groups[g][positions[g]].timestamp());
            if top_ts.is_none_or(|ts| ts > resolved.timestamp()) {
                let Some((win_idx, mut chosen)) = pending.take() else {
                    break;
                };
                if prev_group_idx.is_some_and(|prev| prev != win_idx) {
                    chosen.reset_counter_reset_hint_on_switch();
                }
                prev_group_idx = Some(win_idx);
                out.push(chosen);
                continue;
            }
        }
        let Some(idx) = top else { break };
        let pos = positions[idx];
        let sample = std::mem::replace(
            &mut groups[idx][pos],
            Sample::Float {
                timestamp: 0,
                start_timestamp: 0,
                value: 0.0,
            },
        );
        positions[idx] += 1;
        pending = match pending.take() {
            Some((win_idx, left)) if left.left_wins_over(&sample) => Some((win_idx, left)),
            _ => Some((idx, sample)),
        };
        let (groups_ref, positions_ref) = (&groups, &positions);
        let key = |g: usize| groups_ref[g][positions_ref[g]].timestamp();
        if positions[idx] < groups[idx].len() {
            heap.fix_top(&key);
        } else {
            heap.pop_top(&key);
        }
    }
    out
}

pub struct BatchIterator {
    inner: BatchInner,
}

impl BatchIterator {
    pub fn new(labels: Labels, chunks: &[ChunkSlice]) -> Self {
        Self::from_chunks(labels, chunks.to_vec())
    }

    pub fn from_chunks(_labels: Labels, mut chunks: Vec<ChunkSlice>) -> Self {
        if chunks.len() > 1 && !chunks.is_sorted_by_key(|chunk| chunk.from) {
            chunks.sort_by_key(|chunk| chunk.from);
        }
        let non_overlapping = chunks.iter().all(|c| c.from <= c.through)
            && chunks.windows(2).all(|w| w[0].through < w[1].from);
        let inner = if non_overlapping {
            BatchInner::NonOverlapping(NonOverlappingIterator::new(chunks))
        } else if chunks.iter().all(|c| {
            c.from <= c.through
                && c.data.encoding() == mimir_storage::chunk::Encoding::PrometheusXorChunk
        }) {
            BatchInner::FloatMerged(FloatMergeIterator::new(partition_chunks_owned(chunks)))
        } else {
            BatchInner::Merged(MergeIterator::new(chunks))
        };
        Self { inner }
    }
}

impl SeriesIterator for BatchIterator {
    fn next(&mut self) -> ValueType {
        match &mut self.inner {
            BatchInner::NonOverlapping(it) => it.advance(),
            BatchInner::Merged(it) => it.advance(),
            BatchInner::FloatMerged(it) => it.advance(),
        }
    }
    fn next_float_batch(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> (usize, ValueType) {
        match &mut self.inner {
            BatchInner::NonOverlapping(it) => it.next_float_batch(dst, stop_after_t),
            BatchInner::Merged(_) | BatchInner::FloatMerged(_) => {
                let mut n = 0;
                while n < dst.len() {
                    let vt = self.next();
                    if vt != ValueType::Float {
                        return (n, vt);
                    }
                    let sample = self.at();
                    dst[n] = sample;
                    n += 1;
                    if sample.0 >= stop_after_t {
                        break;
                    }
                }
                (n, ValueType::Float)
            }
        }
    }
    fn seek(&mut self, timestamp: i64) -> ValueType {
        match &mut self.inner {
            BatchInner::NonOverlapping(it) => it.seek_to(timestamp),
            BatchInner::Merged(it) => it.seek_to(timestamp),
            BatchInner::FloatMerged(it) => it.seek_to(timestamp),
        }
    }
    fn at(&self) -> (i64, f64) {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at(),
            BatchInner::FloatMerged(it) => it.current.unwrap_or((0, 0.0)),
            BatchInner::Merged(it) => match it.current_sample() {
                Some(Sample::Float {
                    timestamp, value, ..
                }) => (*timestamp, *value),
                _ => (0, 0.0),
            },
        }
    }
    fn at_histogram(&self) -> (i64, mimir_proto::compat::PromHistogram) {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_histogram(),
            BatchInner::FloatMerged(_) => (0, Default::default()),
            BatchInner::Merged(it) => match it.current_sample() {
                Some(Sample::Histogram {
                    timestamp,
                    histogram,
                    ..
                }) => (
                    *timestamp,
                    super::block::integer_histogram_to_prom_for_batch(histogram),
                ),
                _ => (0, Default::default()),
            },
        }
    }
    fn at_float_histogram(&self) -> (i64, mimir_proto::compat::PromFloatHistogram) {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_float_histogram(),
            BatchInner::FloatMerged(_) => (0, Default::default()),
            BatchInner::Merged(it) => match it.current_sample() {
                Some(Sample::FloatHistogram {
                    timestamp,
                    histogram,
                    ..
                }) => (
                    *timestamp,
                    super::block::float_histogram_to_prom_for_batch(histogram),
                ),
                Some(Sample::Histogram {
                    timestamp,
                    histogram,
                    ..
                }) => (
                    *timestamp,
                    super::block::float_histogram_to_prom_for_batch(&histogram.to_float()),
                ),
                _ => (0, Default::default()),
            },
        }
    }
    fn at_tsdb_float_histogram(&self) -> (i64, mimir_tsdb::chunkenc::FloatHistogram) {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_tsdb_float_histogram(),
            BatchInner::FloatMerged(_) => (0, Default::default()),
            BatchInner::Merged(it) => match it.current_sample() {
                Some(Sample::FloatHistogram {
                    timestamp,
                    histogram,
                    ..
                }) => (*timestamp, (**histogram).clone()),
                Some(Sample::Histogram {
                    timestamp,
                    histogram,
                    ..
                }) => (*timestamp, histogram.to_float()),
                _ => (0, Default::default()),
            },
        }
    }
    fn at_t(&self) -> i64 {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_t(),
            BatchInner::FloatMerged(it) => it.current.map_or(0, |(t, _)| t),
            BatchInner::Merged(it) => it.current_sample().map_or(0, Sample::timestamp),
        }
    }
    fn at_st(&self) -> i64 {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_st(),
            BatchInner::FloatMerged(_) => 0,
            BatchInner::Merged(it) => it.current_sample().map_or(0, Sample::start_timestamp),
        }
    }
    fn err(&self) -> Option<String> {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.err(),
            BatchInner::Merged(it) => it.err.clone(),
            BatchInner::FloatMerged(it) => it.err.clone(),
        }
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

    fn batched(chunks: &[ChunkSlice], stop: i64, cap: usize) -> Vec<(usize, ValueType, Trace)> {
        let mut it = BatchIterator::new(Labels::default(), chunks);
        let mut out = Vec::new();
        let mut dst = vec![(0i64, 0f64); cap];
        loop {
            let (n, vt) = it.next_float_batch(&mut dst, stop);
            let trace = dst[..n]
                .iter()
                .map(|&(t, v)| (ValueType::Float, t, v.to_bits()))
                .collect();
            out.push((n, vt, trace));
            if vt != ValueType::Float {
                return out;
            }
        }
    }

    #[test]
    fn next_float_batch_matches_next_at() {
        let layouts: Vec<Vec<ChunkSlice>> = vec![
            vec![float_chunk(0, 100)],
            vec![float_chunk(0, 100), float_chunk(100_000, 7), float_chunk(107_000, 130)],
            vec![float_chunk(0, 30), histogram_chunk(30_000, 20), float_chunk(50_000, 30)],
            vec![histogram_chunk(0, 5)],
            vec![float_chunk(0, 100), float_chunk(50_000, 100)],
        ];
        for chunks in &layouts {
            for cap in [1usize, 5, 12, 64] {
                for stop in [i64::MIN, 40_000, i64::MAX] {
                    let want = reference(chunks, stop, cap);
                    let got = batched(chunks, stop, cap);
                    assert_eq!(want, got, "cap={cap} stop={stop}");
                }
            }
        }
    }

    #[test]
    fn batch_iterators_handoff_and_reuse_boxed_iterators_for_non_overlapping_and_merge() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use mimir_storage::chunk::ChunkError;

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
            fn at_float_histogram_ref(&self) -> Option<(i64, &mimir_tsdb::chunkenc::FloatHistogram)> {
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
            fn reset_chunk(&mut self, chunk: &Arc<mimir_tsdb::chunkenc::EncodedChunk>) -> bool {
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
            reset_accepted: Arc<AtomicUsize>,
            reset_rejected: Arc<AtomicUsize>,
        }

        #[derive(Debug)]
        struct RecordingEncodedChunk {
            inner: Box<dyn EncodedChunk>,
            counters: Arc<ReuseCounters>,
        }

        impl EncodedChunk for RecordingEncodedChunk {
            fn add(&mut self, sample: SamplePair) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
                self.inner.add(sample)
            }
            fn add_histogram(
                &mut self,
                timestamp: i64,
                histogram: &mimir_tsdb::chunkenc::Histogram,
            ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
                self.inner.add_histogram(timestamp, histogram)
            }
            fn add_float_histogram(
                &mut self,
                timestamp: i64,
                histogram: &mimir_tsdb::chunkenc::FloatHistogram,
            ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
                self.inner.add_float_histogram(timestamp, histogram)
            }
            fn new_iterator(&self, reuse: Option<Box<dyn ChunkIterator>>) -> Box<dyn ChunkIterator> {
                self.counters.total_calls.fetch_add(1, Ordering::Relaxed);
                let prev_addr = reuse.as_ref().map(|it| {
                    self.counters.some_reuse_calls.fetch_add(1, Ordering::Relaxed);
                    &**it as *const dyn ChunkIterator as *const () as usize
                });
                let accepted_before = self.counters.reset_accepted.load(Ordering::Relaxed);
                let out = self.inner.new_iterator(reuse);
                let accepted_after = self.counters.reset_accepted.load(Ordering::Relaxed);
                if let Some(prev) = prev_addr {
                    if accepted_after > accepted_before {
                        let next_addr = &*out as *const dyn ChunkIterator as *const () as usize;
                        if next_addr == prev {
                            self.counters.same_box_reused.fetch_add(1, Ordering::Relaxed);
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
                self.inner.unmarshal_from_buf(buf)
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
                Box::new(Self {
                    inner: self.inner.clone_box(),
                    counters: Arc::clone(&self.counters),
                })
            }
        }

        let wrap = |slice: ChunkSlice, counters: &Arc<ReuseCounters>| -> ChunkSlice {
            ChunkSlice::new(
                slice.from,
                slice.through,
                Box::new(RecordingEncodedChunk {
                    inner: slice.data,
                    counters: Arc::clone(counters),
                }),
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
                vec![0, 1_000, 2_000, 3_000, 4_000, 5_000, 6_000, 10_000, 11_000, 12_000, 13_000, 14_000]
            );
            assert_eq!(counters.total_calls.load(Ordering::Relaxed), 3);
            assert_eq!(counters.some_reuse_calls.load(Ordering::Relaxed), 1);
            assert_eq!(counters.reset_accepted.load(Ordering::Relaxed), 1);
            assert_eq!(counters.same_box_reused.load(Ordering::Relaxed), 1);
            assert_eq!(counters.reset_rejected.load(Ordering::Relaxed), 0);
        }
    }

    #[test]
    fn merge_sample_vectors_preserves_reset_hint_when_same_iterator_keeps_winning() {
        use mimir_tsdb::chunkenc::{CounterResetHint, Histogram};
        let mk = |timestamp: i64, count: u64, hint: CounterResetHint| Sample::Histogram {
            timestamp,
            start_timestamp: 0,
            histogram: Box::new(Histogram {
                counter_reset_hint: hint,
                count,
                sum: count as f64,
                ..Default::default()
            }),
        };
        let reset = CounterResetHint::CounterReset;
        let not_reset = CounterResetHint::NotCounterReset;
        let unknown = CounterResetHint::UnknownCounterReset;
        let gauge = CounterResetHint::GaugeType;

        // Left iterator A wins consecutive timestamps despite losing duplicate in B:
        // A's explicit CounterReset must NOT be erased.
        let a_left = vec![mk(0, 5, unknown), mk(10, 10, reset)];
        let b_left = vec![mk(10, 8, not_reset)];
        let merged_left = merge_sample_vectors(&[a_left, b_left]);
        let got_left: Vec<(i64, u64, CounterResetHint)> = merged_left
            .iter()
            .map(|s| match s {
                Sample::Histogram {
                    timestamp,
                    histogram,
                    ..
                } => (*timestamp, histogram.count, histogram.counter_reset_hint),
                _ => panic!("expected histogram"),
            })
            .collect();
        assert_eq!(got_left, vec![(0, 5, unknown), (10, 10, reset)]);

        // Right iterator B wins consecutive timestamps despite losing duplicates in A:
        // B's explicit CounterReset must NOT be erased, switching to A at t=20 resets counter to
        // Unknown, and switching onto a GaugeType histogram at t=30 preserves GaugeType.
        let a_right = vec![
            mk(0, 2, unknown),
            mk(10, 4, not_reset),
            mk(20, 6, not_reset),
            mk(30, 3, gauge),
        ];
        let b_right = vec![mk(0, 7, unknown), mk(10, 11, reset), mk(30, 9, gauge)];
        let merged_right = merge_sample_vectors(&[a_right, b_right]);
        let got_right: Vec<(i64, u64, CounterResetHint)> = merged_right
            .iter()
            .map(|s| match s {
                Sample::Histogram {
                    timestamp,
                    histogram,
                    ..
                } => (*timestamp, histogram.count, histogram.counter_reset_hint),
                _ => panic!("expected histogram"),
            })
            .collect();
        assert_eq!(
            got_right,
            vec![
                (0, 7, unknown),
                (10, 11, reset),
                (20, 6, unknown),
                (30, 9, gauge),
            ]
        );

        // Same GaugeType switch exemption for float histograms.
        let mk_f = |timestamp: i64, count: f64, hint: CounterResetHint| Sample::FloatHistogram {
            timestamp,
            start_timestamp: 0,
            histogram: Box::new(mimir_tsdb::chunkenc::FloatHistogram {
                counter_reset_hint: hint,
                count,
                sum: count,
                ..Default::default()
            }),
        };
        let fa = vec![mk_f(0, 5.0, unknown), mk_f(10, 2.0, gauge)];
        let fb = vec![mk_f(10, 9.0, gauge)];
        let got_f: Vec<(i64, u64, CounterResetHint)> = merge_sample_vectors(&[fa, fb])
            .iter()
            .map(|s| match s {
                Sample::FloatHistogram {
                    timestamp,
                    histogram,
                    ..
                } => (*timestamp, histogram.count as u64, histogram.counter_reset_hint),
                _ => panic!("expected float histogram"),
            })
            .collect();
        assert_eq!(got_f, vec![(0, 5, unknown), (10, 9, gauge)]);
    }

    #[test]
    fn merge_chunk_iterator_matches_go_merge_test_different_values_at_same_timestamp() {
        // Exact port of .ref/mimir/pkg/querier/batch/merge_test.go:162-189
        // ("different values at same timestamp") for both integer and float histograms.
        use mimir_storage::chunk::{new_for_encoding, Encoding};
        use mimir_proto::compat::CounterResetHint as ProtoHint;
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
mod merge_equivalence_tests {
    use super::*;
    use mimir_tsdb::chunkenc::{CounterResetHint, Histogram};

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    /// Cloning reference that consumes samples in the order of an independent literal port of Go's
    /// `container/heap` over the group heads and folds equal timestamps left to right.
    fn merge_sample_vectors_reference(groups: &[Vec<Sample>]) -> Vec<Sample> {
        let mut positions = vec![0_usize; groups.len()];
        let mut out: Vec<Sample> = Vec::new();
        let mut prev_group_idx: Option<usize> = None;
        let mut heap: Vec<usize> = (0..groups.len()).filter(|&g| !groups[g].is_empty()).collect();
        let mut winner: Option<(usize, Sample)> = None;
        let less = |a: usize, b: usize, positions: &[usize]| {
            groups[a][positions[a]].timestamp() < groups[b][positions[b]].timestamp()
        };
        go_heap_ref::init(&mut heap, &|a, b| less(a, b, &positions));
        loop {
            let top = heap.first().copied();
            if let Some((_, resolved)) = &winner {
                if top.is_none_or(|g| groups[g][positions[g]].timestamp() > resolved.timestamp()) {
                    let (win_idx, mut chosen) = winner.take().expect("winner");
                    if prev_group_idx.is_some_and(|prev| prev != win_idx) {
                        chosen.reset_counter_reset_hint_on_switch();
                    }
                    prev_group_idx = Some(win_idx);
                    out.push(chosen);
                    continue;
                }
            }
            let Some(g) = top else { break };
            let sample = groups[g][positions[g]].clone();
            winner = match winner.take() {
                Some((win_idx, left)) if left.left_wins_over(&sample) => Some((win_idx, left)),
                _ => Some((g, sample)),
            };
            positions[g] += 1;
            if positions[g] < groups[g].len() {
                go_heap_ref::fix0(&mut heap, &|a, b| less(a, b, &positions));
            } else {
                go_heap_ref::pop0(&mut heap, &|a, b| less(a, b, &positions));
            }
        }
        out
    }

    fn hint(rng: &mut Rng) -> CounterResetHint {
        [
            CounterResetHint::UnknownCounterReset,
            CounterResetHint::CounterReset,
            CounterResetHint::NotCounterReset,
            CounterResetHint::GaugeType,
        ][rng.below(4) as usize]
    }

    #[test]
    fn owned_merge_matches_cloning_reference() {
        let mut rng = Rng(0x2545_F491_4F6C_DD1D);
        for round in 0..5000 {
            let n_groups = rng.below(5) as usize;
            let groups: Vec<Vec<Sample>> = (0..n_groups)
                .map(|_| {
                    let mut t = rng.below(6) as i64;
                    (0..rng.below(25))
                        .map(|_| {
                            t += 1 + rng.below(3) as i64;
                            match if round % 2 == 0 { 0 } else { rng.below(3) } {
                                0 => Sample::Float {
                                    timestamp: t,
                                    start_timestamp: rng.below(3) as i64,
                                    value: rng.below(4) as f64 - 1.0,
                                },
                                1 => Sample::Histogram {
                                    timestamp: t,
                                    start_timestamp: 0,
                                    histogram: Box::new(Histogram {
                                        counter_reset_hint: hint(&mut rng),
                                        count: rng.below(4),
                                        sum: rng.below(4) as f64,
                                        ..Default::default()
                                    }),
                                },
                                _ => Sample::FloatHistogram {
                                    timestamp: t,
                                    start_timestamp: 0,
                                    histogram: Box::new(mimir_tsdb::chunkenc::FloatHistogram {
                                        counter_reset_hint: hint(&mut rng),
                                        count: rng.below(4) as f64,
                                        sum: rng.below(4) as f64,
                                        ..Default::default()
                                    }),
                                },
                            }
                        })
                        .collect()
                })
                .collect();
            assert_eq!(
                merge_sample_vectors_owned(groups.clone()),
                merge_sample_vectors_reference(&groups),
                "round {round}"
            );
        }
    }

    #[test]
    fn overlapping_xor_chunks_decode_to_sorted_union() {
        let mut rng = Rng(0xC2B2_AE3D_27D4_EB4F);
        let value = |t: i64| (t % 11) as f64 * 0.5 + (t / 7) as f64;
        for round in 0..300 {
            let mut chunks = Vec::new();
            let mut union = std::collections::BTreeSet::new();
            for _ in 0..(1 + rng.below(5)) {
                let mut t = rng.below(60) as i64;
                let mut samples = Vec::new();
                for _ in 0..(1 + rng.below(150)) {
                    t += 1 + rng.below(4) as i64;
                    samples.push(t);
                }
                for piece in samples.chunks(1 + rng.below(40) as usize) {
                    let mut data = mimir_storage::chunk::new_for_encoding(
                        mimir_storage::chunk::Encoding::PrometheusXorChunk,
                    )
                    .expect("xor chunk");
                    for &t in piece {
                        data.add(SamplePair {
                            timestamp: t,
                            value: value(t),
                        })
                        .expect("add");
                        union.insert(t);
                    }
                    chunks.push(ChunkSlice::new(piece[0], piece[piece.len() - 1], data));
                }
            }
            let expected: Vec<(i64, u64)> =
                union.iter().map(|&t| (t, value(t).to_bits())).collect();
            let mut by_next = BatchIterator::from_chunks(Labels::empty(), chunks.clone());
            let mut got = Vec::new();
            while by_next.next() == ValueType::Float {
                let (t, v) = by_next.at();
                got.push((t, v.to_bits()));
            }
            assert!(by_next.err().is_none());
            assert_eq!(got, expected, "round {round}: next/at");
            let mut by_batch = BatchIterator::from_chunks(Labels::empty(), chunks);
            let mut got = Vec::new();
            let mut buf = [(0_i64, 0.0_f64); 16];
            loop {
                let (n, vt) = by_batch.next_float_batch(&mut buf, i64::MAX);
                got.extend(buf[..n].iter().map(|&(t, v)| (t, v.to_bits())));
                if vt != ValueType::Float {
                    break;
                }
            }
            assert_eq!(got, expected, "round {round}: next_float_batch");
        }
    }

    #[test]
    fn lazy_float_merge_matches_eager_merge_under_random_next_seek_batch() {
        let mut rng = Rng(0x1656_67B1_9E37_79F9);
        for round in 0..600 {
            let mut chunks = Vec::new();
            for _ in 0..(1 + rng.below(5)) {
                let mut t = rng.below(60) as i64;
                let mut samples = Vec::new();
                for _ in 0..(1 + rng.below(120)) {
                    t += rng.below(4) as i64 + i64::from(round % 3 != 0);
                    samples.push((t, (t % 5) as f64 - 2.0));
                }
                for piece in samples.chunks(1 + rng.below(30) as usize) {
                    let mut data = mimir_storage::chunk::new_for_encoding(
                        mimir_storage::chunk::Encoding::PrometheusXorChunk,
                    )
                    .expect("xor chunk");
                    for &(timestamp, value) in piece {
                        data.add(SamplePair { timestamp, value }).expect("add");
                    }
                    chunks.push(ChunkSlice::new(piece[0].0, piece[piece.len() - 1].0, data));
                }
            }
            chunks.sort_by_key(|chunk| chunk.from);
            let mut lazy = BatchIterator::from_chunks(Labels::empty(), chunks.clone());
            let mut eager = BatchIterator {
                inner: BatchInner::Merged(MergeIterator::new(chunks)),
            };
            for step in 0..60 {
                let (a, b) = match rng.below(5) {
                    0 | 1 => {
                        let target = rng.below(300) as i64;
                        (lazy.seek(target), eager.seek(target))
                    }
                    2 => {
                        let len = 1 + rng.below(20) as usize;
                        let stop = rng.below(300) as i64;
                        let mut lazy_buf = vec![(0_i64, 0.0_f64); len];
                        let mut eager_buf = vec![(0_i64, 0.0_f64); len];
                        let (ln, lvt) = lazy.next_float_batch(&mut lazy_buf, stop);
                        let (en, evt) = eager.next_float_batch(&mut eager_buf, stop);
                        assert_eq!((ln, lvt), (en, evt), "round {round} step {step}");
                        assert_eq!(lazy_buf[..ln], eager_buf[..en], "round {round} step {step}");
                        (lvt, evt)
                    }
                    _ => (lazy.next(), eager.next()),
                };
                assert_eq!(a, b, "round {round} step {step}: value type");
                if a == ValueType::Float {
                    assert_eq!(lazy.at(), eager.at(), "round {round} step {step}");
                    assert_eq!(lazy.at_t(), eager.at_t());
                    assert_eq!(lazy.at_st(), eager.at_st());
                }
            }
            assert_eq!(lazy.err(), eager.err());
        }
    }

    #[test]
    fn owned_partition_matches_borrowed_partition() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        let mk = |from: i64, through: i64| {
            let mut data = mimir_storage::chunk::new_for_encoding(
                mimir_storage::chunk::Encoding::PrometheusXorChunk,
            )
            .expect("xor chunk");
            data.add(SamplePair {
                timestamp: from,
                value: 1.0,
            })
            .expect("add");
            ChunkSlice::new(from, through, data)
        };
        for round in 0..2000 {
            let chunks: Vec<ChunkSlice> = (0..rng.below(12))
                .map(|_| {
                    let from = rng.below(40) as i64;
                    mk(from, from + rng.below(12) as i64)
                })
                .collect();
            let mut borrowed_input = chunks.clone();
            let borrowed = partition_chunks(&mut borrowed_input);
            let owned = partition_chunks_owned(chunks);
            let shape = |groups: &[Vec<ChunkSlice>]| -> Vec<Vec<(i64, i64)>> {
                groups
                    .iter()
                    .map(|group| group.iter().map(|c| (c.from, c.through)).collect())
                    .collect()
            };
            assert_eq!(shape(&owned), shape(&borrowed), "round {round}");
        }
    }
}

/// Independent literal port of Go `container/heap` over group ids, ordered by a caller supplied
/// strict `Less`; the test oracles use it so they do not share code with `GoTimestampHeap`.
#[cfg(test)]
mod go_heap_ref {
    fn up(h: &mut [usize], mut j: usize, less: &dyn Fn(usize, usize) -> bool) {
        loop {
            if j == 0 {
                break;
            }
            let i = (j - 1) / 2;
            if !less(h[j], h[i]) {
                break;
            }
            h.swap(i, j);
            j = i;
        }
    }

    fn down(h: &mut [usize], i0: usize, n: usize, less: &dyn Fn(usize, usize) -> bool) -> bool {
        let mut i = i0;
        loop {
            let j1 = 2 * i + 1;
            if j1 >= n {
                break;
            }
            let mut j = j1;
            let j2 = j1 + 1;
            if j2 < n && less(h[j2], h[j1]) {
                j = j2;
            }
            if !less(h[j], h[i]) {
                break;
            }
            h.swap(i, j);
            i = j;
        }
        i > i0
    }

    pub fn init(h: &mut [usize], less: &dyn Fn(usize, usize) -> bool) {
        let n = h.len();
        for i in (0..n / 2).rev() {
            down(h, i, n, less);
        }
    }

    pub fn fix0(h: &mut [usize], less: &dyn Fn(usize, usize) -> bool) {
        let n = h.len();
        if !down(h, 0, n, less) {
            up(h, 0, less);
        }
    }

    pub fn pop0(h: &mut Vec<usize>, less: &dyn Fn(usize, usize) -> bool) -> usize {
        let n = h.len() - 1;
        h.swap(0, n);
        down(h, 0, n, less);
        h.pop().expect("non-empty heap")
    }
}

#[cfg(test)]
mod go_merge_order_tests {
    use super::*;
    use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
    use mimir_storage::chunk::{new_for_encoding, Encoding};

    struct Rng(u64);

    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
    }

    fn other_nan() -> f64 {
        f64::from_bits(0x7ff8_0000_0000_0001)
    }

    fn xor_chunk(samples: &[(i64, f64)]) -> ChunkSlice {
        let mut data = new_for_encoding(Encoding::PrometheusXorChunk).expect("xor chunk");
        for &(timestamp, value) in samples {
            data.add(SamplePair { timestamp, value }).expect("add");
        }
        ChunkSlice::new(samples[0].0, samples[samples.len() - 1].0, data)
    }

    fn histogram_chunk_at(timestamp: i64) -> ChunkSlice {
        let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).expect("histogram chunk");
        let h = mimir_tsdb::chunkenc::Histogram {
            count: 1,
            sum: 1.0,
            zero_threshold: 0.001,
            positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![1],
            ..Default::default()
        };
        data.add_histogram(timestamp, &h).expect("add histogram");
        ChunkSlice::new(timestamp, timestamp, data)
    }

    fn truncated_xor_chunk(from: i64, count: usize, step: i64, cut: usize) -> (ChunkSlice, Vec<i64>) {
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

    fn bits(it: &mut BatchIterator) -> Vec<(i64, u64)> {
        let mut out = Vec::new();
        while it.next() == ValueType::Float {
            let (t, v) = it.at();
            out.push((t, v.to_bits()));
        }
        out
    }

    fn eager(chunks: Vec<ChunkSlice>) -> BatchIterator {
        BatchIterator {
            inner: BatchInner::Merged(MergeIterator::new(chunks)),
        }
    }

    #[test]
    fn equal_timestamps_resolve_in_go_heap_pop_order_not_input_order() {
        let stale = mimir_tsdb::chunkenc::stale_nan();
        let nan2 = other_nan();
        // Go's heap pops equal-key groups A, C, B for three groups; the winner folds left to right.
        let fold = |order: &[f64]| -> u64 {
            let mut left = order[0];
            for &right in &order[1..] {
                let keeps_left = left > right;
                if !keeps_left {
                    left = right;
                }
            }
            left.to_bits()
        };
        let cases: Vec<(Vec<f64>, u64)> = vec![
            (vec![1.0, stale, 2.0], fold(&[1.0, 2.0, stale])),
            (vec![2.0, stale, 1.0], fold(&[2.0, 1.0, stale])),
            (vec![stale, 1.0, 2.0], fold(&[stale, 2.0, 1.0])),
            (vec![3.0, 1.0, 2.0], fold(&[3.0, 2.0, 1.0])),
            (vec![1.0, nan2, 2.0], fold(&[1.0, 2.0, nan2])),
            (vec![nan2, stale, 5.0], fold(&[nan2, 5.0, stale])),
            (vec![-0.0, 0.0], fold(&[-0.0, 0.0])),
            (vec![0.0, -0.0], fold(&[0.0, -0.0])),
        ];
        assert_eq!(cases[0].1, stale.to_bits());
        assert_eq!(cases[6].1, 0.0_f64.to_bits());
        assert_eq!(cases[7].1, (-0.0_f64).to_bits());
        for (values, expected) in cases {
            let singles: Vec<ChunkSlice> = values.iter().map(|&v| xor_chunk(&[(10, v)])).collect();
            let mut lazy = BatchIterator::from_chunks(Labels::empty(), singles.clone());
            assert!(matches!(lazy.inner, BatchInner::FloatMerged(_)));
            assert_eq!(bits(&mut lazy), vec![(10, expected)], "lazy {values:?}");

            let mut by_batch = BatchIterator::from_chunks(Labels::empty(), singles.clone());
            let mut buf = [(0_i64, 0.0_f64); 4];
            let (n, vt) = by_batch.next_float_batch(&mut buf, i64::MAX);
            assert_eq!((n, vt), (1, ValueType::None), "batch {values:?}");
            assert_eq!(buf[0].1.to_bits(), expected, "batch {values:?}");

            assert_eq!(bits(&mut eager(singles.clone())), vec![(10, expected)], "eager {values:?}");

            // Every float chunk but the last claims a long range, so the histogram chunk joins the
            // last group and the heap keeps the three-group shape of the pure float case.
            let mut mixed_chunks: Vec<ChunkSlice> = singles
                .into_iter()
                .enumerate()
                .map(|(i, mut chunk)| {
                    if i + 1 < values.len() {
                        chunk.through = 2_000;
                    }
                    chunk
                })
                .collect();
            mixed_chunks.push(histogram_chunk_at(1_000));
            let mut mixed = BatchIterator::from_chunks(Labels::empty(), mixed_chunks);
            assert!(matches!(mixed.inner, BatchInner::Merged(_)));
            assert_eq!(mixed.next(), ValueType::Float, "mixed {values:?}");
            assert_eq!(mixed.at().1.to_bits(), expected, "mixed {values:?}");
        }
    }

    struct OracleGroup {
        samples: Vec<(i64, f64)>,
        next: usize,
        cur: (i64, f64),
    }

    /// Literal port of Go `mergeIterator` + `batchStream.merge` for floats with size-1 batches
    /// (what Go's adapter uses for the first `Next` and for every `Seek`).
    struct GoOracle {
        its: Vec<OracleGroup>,
        h: Vec<usize>,
        stream: Vec<(i64, f64)>,
    }

    impl GoOracle {
        fn new(groups: Vec<Vec<(i64, f64)>>) -> Self {
            let mut oracle = Self {
                its: groups
                    .into_iter()
                    .map(|samples| OracleGroup {
                        samples,
                        next: 0,
                        cur: (0, 0.0),
                    })
                    .collect(),
                h: Vec::new(),
                stream: Vec::new(),
            };
            for g in 0..oracle.its.len() {
                if oracle.advance_group(g) {
                    oracle.h.push(g);
                }
            }
            oracle.init();
            oracle
        }

        fn advance_group(&mut self, g: usize) -> bool {
            let it = &mut self.its[g];
            if it.next < it.samples.len() {
                it.cur = it.samples[it.next];
                it.next += 1;
                true
            } else {
                false
            }
        }

        fn seek_group(&mut self, g: usize, t: i64) -> bool {
            let it = &mut self.its[g];
            let idx = it.samples.partition_point(|s| s.0 < t);
            if idx >= it.samples.len() {
                return false;
            }
            it.cur = it.samples[idx];
            it.next = idx + 1;
            true
        }

        fn init(&mut self) {
            let its = &self.its;
            go_heap_ref::init(&mut self.h, &|a, b| its[a].cur.0 < its[b].cur.0);
        }

        fn merge(&mut self, sample: (i64, f64)) {
            match self.stream.binary_search_by_key(&sample.0, |s| s.0) {
                Ok(idx) => {
                    let keeps_left = self.stream[idx].1 > sample.1;
                    if !keeps_left {
                        self.stream[idx] = sample;
                    }
                }
                Err(idx) => self.stream.insert(idx, sample),
            }
        }

        fn build(&mut self) {
            while !self.h.is_empty()
                && (self.stream.is_empty() || self.stream[0].0 >= self.its[self.h[0]].cur.0)
            {
                let g = self.h[0];
                let sample = self.its[g].cur;
                self.merge(sample);
                let more = self.advance_group(g);
                let its = &self.its;
                if more {
                    go_heap_ref::fix0(&mut self.h, &|a, b| its[a].cur.0 < its[b].cur.0);
                } else {
                    go_heap_ref::pop0(&mut self.h, &|a, b| its[a].cur.0 < its[b].cur.0);
                }
            }
        }

        fn current(&self) -> Option<(i64, u64)> {
            self.stream.first().map(|s| (s.0, s.1.to_bits()))
        }

        fn next(&mut self) -> Option<(i64, u64)> {
            if !self.stream.is_empty() {
                self.stream.remove(0);
            }
            self.build();
            self.current()
        }

        fn seek(&mut self, t: i64) -> Option<(i64, u64)> {
            if self.current().is_some_and(|c| c.0 >= t) {
                return self.current();
            }
            while let Some(first) = self.stream.first() {
                if first.0 >= t {
                    break;
                }
                self.stream.remove(0);
            }
            if self.stream.is_empty() {
                self.h.clear();
                for g in 0..self.its.len() {
                    if self.seek_group(g, t) {
                        self.h.push(g);
                    }
                }
                self.init();
            }
            self.build();
            self.current()
        }
    }

    fn random_overlapping_chunks(rng: &mut Rng) -> (Vec<ChunkSlice>, Vec<Vec<(i64, f64)>>) {
        let palette = [
            1.0,
            2.0,
            3.0,
            mimir_tsdb::chunkenc::stale_nan(),
            other_nan(),
            -0.0,
            0.0,
            f64::INFINITY,
        ];
        let mut raw: Vec<Vec<(i64, f64)>> = (0..2 + rng.below(5))
            .map(|_| {
                let mut t = rng.below(12) as i64;
                (0..1 + rng.below(9))
                    .map(|_| {
                        t += 1 + rng.below(3) as i64;
                        (t, palette[rng.below(palette.len() as u64) as usize])
                    })
                    .collect()
            })
            .collect();
        raw.sort_by_key(|samples| samples[0].0);
        let mut groups: Vec<(i64, Vec<(i64, f64)>)> = Vec::new();
        for samples in &raw {
            let from = samples[0].0;
            let through = samples[samples.len() - 1].0;
            match groups.iter_mut().find(|(last_through, _)| *last_through < from) {
                Some((last_through, group)) => {
                    *last_through = through;
                    group.extend_from_slice(samples);
                }
                None => groups.push((through, samples.clone())),
            }
        }
        let chunks = raw.iter().map(|samples| xor_chunk(samples)).collect();
        (chunks, groups.into_iter().map(|(_, samples)| samples).collect())
    }

    #[test]
    fn lazy_and_eager_merge_match_go_oracle_on_conflicting_duplicates() {
        let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
        for round in 0..4000 {
            let (chunks, groups) = random_overlapping_chunks(&mut rng);
            let mut oracle = GoOracle::new(groups.clone());
            let mut expected = Vec::new();
            while let Some(sample) = oracle.next() {
                expected.push(sample);
            }
            let mut lazy = BatchIterator::from_chunks(Labels::empty(), chunks.clone());
            assert_eq!(bits(&mut lazy), expected, "round {round}: lazy next");
            assert!(lazy.err().is_none());
            assert_eq!(
                bits(&mut eager(chunks.clone())),
                expected,
                "round {round}: eager next"
            );

            let mut oracle = GoOracle::new(groups);
            let mut lazy = BatchIterator::from_chunks(Labels::empty(), chunks);
            let mut last_t = i64::MIN;
            for step in 0..40 {
                let (got, want) = if rng.below(3) == 0 {
                    let target = last_t.max(-1) + 1 + rng.below(10) as i64;
                    let vt = lazy.seek(target);
                    (vt, oracle.seek(target))
                } else {
                    (lazy.next(), oracle.next())
                };
                match want {
                    None => {
                        assert_eq!(got, ValueType::None, "round {round} step {step}");
                        break;
                    }
                    Some((t, value)) => {
                        assert_eq!(got, ValueType::Float, "round {round} step {step}");
                        let (lt, lv) = lazy.at();
                        assert_eq!((lt, lv.to_bits()), (t, value), "round {round} step {step}");
                        last_t = t;
                    }
                }
            }
        }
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
        assert_eq!(initial_reserve(&[corrupt()]), 40);
        let many: Vec<ChunkSlice> = (0..1_000).map(|_| corrupt()).collect();
        assert_eq!(initial_reserve(&many), MAX_INITIAL_RESERVE);

        let mut it = eager(many);
        assert_eq!(it.next(), ValueType::None);
        assert!(it.err().is_some());

        // A real chunk that advertises far more samples than it holds yields its valid prefix.
        let (cut, valid) = truncated_xor_chunk(0, 30, 1_000, 4);
        assert!(initial_reserve(std::slice::from_ref(&cut)) <= cut.data.as_bytes().len() * 8);
        let mut it = eager(vec![cut]);
        assert_eq!(it.next(), ValueType::None);
        assert!(it.err().is_some());
        assert!(!valid.is_empty());
    }

    fn assert_prefix_then_error(chunks: Vec<ChunkSlice>, expected_ts: &[i64]) {
        let mut it = BatchIterator::from_chunks(Labels::empty(), chunks);
        let mut got = Vec::new();
        loop {
            let vt = it.next();
            if vt != ValueType::Float {
                assert_eq!(vt, ValueType::None);
                break;
            }
            let (t, v) = it.at();
            assert!(it.err().is_none(), "no error may be visible beside the float at {t}");
            assert_eq!(it.seek(t), ValueType::Float, "seek(current_t) must keep {t}");
            let (kept_t, kept_v) = it.at();
            assert_eq!((kept_t, kept_v.to_bits()), (t, v.to_bits()));
            assert!(it.err().is_none());
            got.push(t);
        }
        assert_eq!(got, expected_ts);
        assert!(it.err().is_some(), "terminal error must surface on the next advance");
        assert_eq!(it.seek(i64::MAX), ValueType::None);
    }

    #[test]
    fn truncated_xor_tail_keeps_valid_prefix_and_noop_seek_on_every_path() {
        let (cut, valid) = truncated_xor_chunk(0, 40, 1_000, 3);
        assert_prefix_then_error(vec![cut.clone()], &valid);

        let healthy: Vec<(i64, f64)> = (0..40).map(|i| (500 + i * 1_000, i as f64)).collect();
        let last_valid = *valid.last().expect("valid prefix");
        let mut union: Vec<i64> = valid
            .iter()
            .copied()
            .chain(healthy.iter().map(|s| s.0).filter(|&t| t <= last_valid))
            .collect();
        union.sort_unstable();
        union.dedup();
        let overlapping = vec![cut.clone(), xor_chunk(&healthy)];
        assert_prefix_then_error(overlapping.clone(), &union);

        // The query boundary sits on the last valid sample: batch returns it with no error and the
        // error only shows once the iterator is advanced past it.
        let mut it = BatchIterator::from_chunks(Labels::empty(), overlapping);
        let mut buf = [(0_i64, 0.0_f64); 128];
        let (n, vt) = it.next_float_batch(&mut buf, last_valid);
        assert_eq!(vt, ValueType::Float);
        assert_eq!(buf[..n].iter().map(|s| s.0).collect::<Vec<_>>(), union);
        assert!(it.err().is_none());
        assert_eq!(it.seek(last_valid), ValueType::Float);
        assert_eq!(it.at_t(), last_valid);
        assert_eq!(it.next(), ValueType::None);
        assert!(it.err().is_some());

        let mut single = BatchIterator::from_chunks(Labels::empty(), vec![cut]);
        let (n, vt) = single.next_float_batch(&mut buf, last_valid);
        assert_eq!((n, vt), (valid.len(), ValueType::Float));
        assert!(single.err().is_none());
        assert_eq!(single.next(), ValueType::None);
        assert!(single.err().is_some());
    }
}
