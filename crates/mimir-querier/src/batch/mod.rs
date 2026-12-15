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

fn decode_chunk_into(
    chunk: &ChunkSlice,
    reuse: &mut Option<Box<dyn ChunkIterator>>,
    out: &mut Vec<Sample>,
) -> Result<(), String> {
    let mut iter = chunk.data.new_iterator(reuse.take());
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
    if chunks.len() == 1 {
        return vec![chunks.to_vec()];
    }
    chunks.sort_by_key(|chunk| chunk.from);
    let mut groups: Vec<Vec<ChunkSlice>> = Vec::new();
    for chunk in chunks.iter() {
        let mut placed = false;
        for group in &mut groups {
            if let Some(last) = group.last() {
                if last.through < chunk.from {
                    group.push(chunk.clone());
                    placed = true;
                    break;
                }
            }
        }
        if !placed {
            groups.push(vec![chunk.clone()]);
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
        let groups = partition_chunks(&mut chunks);
        let mut decoded_groups: Vec<Vec<Sample>> = Vec::with_capacity(groups.len());
        let mut reuse_iter: Option<Box<dyn ChunkIterator>> = None;
        for group in &groups {
            let mut values = Vec::new();
            for chunk in group {
                if let Err(err) = decode_chunk_into(chunk, &mut reuse_iter, &mut values) {
                    merged.err = Some(err);
                    return merged;
                }
            }
            values.sort_by_key(Sample::timestamp);
            decoded_groups.push(values);
        }
        merged.samples = merge_sample_vectors(&decoded_groups);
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
                    self.cache_fallback_if_needed();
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
}

fn merge_sample_vectors(groups: &[Vec<Sample>]) -> Vec<Sample> {
    let mut positions = vec![0_usize; groups.len()];
    let mut out: Vec<Sample> = Vec::new();
    let mut prev_group_idx: Option<usize> = None;
    loop {
        let mut min_ts: Option<i64> = None;
        for (idx, group) in groups.iter().enumerate() {
            let Some(sample) = group.get(positions[idx]) else {
                continue;
            };
            min_ts = Some(match min_ts {
                None => sample.timestamp(),
                Some(cur) => cur.min(sample.timestamp()),
            });
        }
        let Some(ts) = min_ts else { break };

        // Resolve all candidates at timestamp `ts` left-to-right via decideTimestampConflict
        // before comparing the final winner's iterator ID against the previous emitted output
        // (Go pkg/querier/batch/stream.go:203-270).
        let mut winner: Option<(usize, &Sample)> = None;
        for (idx, group) in groups.iter().enumerate() {
            let Some(sample) = group.get(positions[idx]) else {
                continue;
            };
            if sample.timestamp() != ts {
                continue;
            }
            positions[idx] += 1;
            winner = match winner {
                None => Some((idx, sample)),
                Some((win_idx, win_sample)) => {
                    if win_sample.left_wins_over(sample) {
                        Some((win_idx, win_sample))
                    } else {
                        Some((idx, sample))
                    }
                }
            };
        }
        let Some((win_idx, win_sample)) = winner else {
            continue;
        };
        let mut chosen = win_sample.clone();
        if prev_group_idx.is_some_and(|prev| prev != win_idx) {
            chosen.reset_counter_reset_hint_on_switch();
        }
        prev_group_idx = Some(win_idx);
        out.push(chosen);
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
        if chunks.len() > 1 {
            chunks.sort_by_key(|chunk| chunk.from);
        }
        let non_overlapping = chunks.iter().all(|c| c.from <= c.through)
            && chunks.windows(2).all(|w| w[0].through < w[1].from);
        let inner = if non_overlapping {
            BatchInner::NonOverlapping(NonOverlappingIterator::new(chunks))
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
        }
    }
    fn next_float_batch(&mut self, dst: &mut [(i64, f64)], stop_after_t: i64) -> (usize, ValueType) {
        match &mut self.inner {
            BatchInner::NonOverlapping(it) => it.next_float_batch(dst, stop_after_t),
            BatchInner::Merged(_) => {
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
        }
    }
    fn at(&self) -> (i64, f64) {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at(),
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
            BatchInner::Merged(it) => it.current_sample().map_or(0, Sample::timestamp),
        }
    }
    fn at_st(&self) -> i64 {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.at_st(),
            BatchInner::Merged(it) => it.current_sample().map_or(0, Sample::start_timestamp),
        }
    }
    fn err(&self) -> Option<String> {
        match &self.inner {
            BatchInner::NonOverlapping(it) => it.err(),
            BatchInner::Merged(it) => it.err.clone(),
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

        // 4. MergeIterator (overlapping chunks) hands off Some(reuse) across groups/chunks.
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
            assert_eq!(counters.some_reuse_calls.load(Ordering::Relaxed), 2);
            assert_eq!(counters.reset_accepted.load(Ordering::Relaxed), 2);
            assert_eq!(counters.same_box_reused.load(Ordering::Relaxed), 2);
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
