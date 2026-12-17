use std::sync::Arc;

use mimir_promql::engine::storage::{ChunkIterator, Sample, SampleValueKind, Series, SeriesSet};
use mimir_tsdb::labels::{Label, Labels};

use crate::tenantfederation::{labels_to_string, set_labels_retain_existing};

pub struct ErrorSeriesSet {
    err: String,
}

impl ErrorSeriesSet {
    pub fn new(err: impl Into<String>) -> Self {
        Self { err: err.into() }
    }
}

impl SeriesSet for ErrorSeriesSet {
    fn next(&mut self) -> bool {
        false
    }

    fn at(&self) -> &dyn Series {
        &EMPTY_SERIES
    }

    fn err(&self) -> Option<String> {
        Some(self.err.clone())
    }
}

struct EmptySeries {
    labels: Labels,
}

static EMPTY_SERIES: EmptySeries = EmptySeries {
    labels: Labels::empty(),
};

impl Series for EmptySeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        Box::new(VecChunkIterator::new(Vec::new()))
    }
}

pub(crate) struct OwnedSeries {
    labels: Labels,
    samples: Vec<Sample>,
    drop_name: bool,
    err: Option<String>,
}

struct ErrorChunkIterator(String);

impl ChunkIterator for ErrorChunkIterator {
    fn next(&mut self) -> SampleValueKind {
        SampleValueKind::None
    }

    fn seek(&mut self, _t: i64) -> SampleValueKind {
        SampleValueKind::None
    }

    fn at(&self) -> Sample {
        Sample {
            t: 0,
            st: 0,
            f: 0.0,
            h: None,
            fh: None,
        }
    }

    fn err(&self) -> Option<String> {
        Some(self.0.clone())
    }
}

impl OwnedSeries {
    fn snapshot(series: &dyn Series) -> Self {
        let mut iter = series.iterator();
        let mut samples = Vec::new();
        while iter.next() != SampleValueKind::None {
            samples.push(iter.at());
        }
        let err = iter.err();
        if err.is_some() {
            samples.clear();
        }
        Self {
            labels: series.labels().clone(),
            samples,
            drop_name: series.drop_name(),
            err,
        }
    }
}

impl Series for OwnedSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        if let Some(err) = &self.err {
            return Box::new(ErrorChunkIterator(err.clone()));
        }
        Box::new(VecChunkIterator::new(self.samples.clone()))
    }

    fn drop_name(&self) -> bool {
        self.drop_name
    }
}

pub(crate) fn collect_series(set: &mut dyn SeriesSet) -> Vec<Arc<dyn Series>> {
    let mut out = Vec::new();
    while set.next() {
        if let Some(series) = set.at_arc() {
            out.push(series);
        } else {
            out.push(Arc::new(OwnedSeries::snapshot(set.at())));
        }
    }
    out
}

/// Adds the federation tenant label to every series of the wrapped set.
pub struct AddLabelsSeriesSet {
    series: Vec<Arc<dyn Series>>,
    index: isize,
    err: Option<String>,
    warnings: Vec<String>,
}

impl AddLabelsSeriesSet {
    pub fn new(mut upstream: Box<dyn SeriesSet>, labels: Vec<Label>) -> Self {
        let raw_series = collect_series(upstream.as_mut());
        let err = upstream
            .err()
            .map(|err| format!("error querying {}: {}", labels_to_string(&labels), err));
        let warnings = upstream
            .warnings()
            .into_iter()
            .map(|warning| {
                format!(
                    "warning querying {}: {}",
                    labels_to_string(&labels),
                    warning
                )
            })
            .collect();
        let series = raw_series
            .into_iter()
            .map(|series| {
                let new_labels = set_labels_retain_existing(series.labels(), &labels);
                Arc::new(RelabeledSeries {
                    inner: series,
                    labels: new_labels,
                }) as Arc<dyn Series>
            })
            .collect();
        Self {
            series,
            index: -1,
            err,
            warnings,
        }
    }
}

struct RelabeledSeries {
    inner: Arc<dyn Series>,
    labels: Labels,
}

impl Series for RelabeledSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        self.inner.iterator()
    }

    fn drop_name(&self) -> bool {
        self.inner.drop_name()
    }
}

impl SeriesSet for AddLabelsSeriesSet {
    fn next(&mut self) -> bool {
        self.index += 1;
        self.index < self.series.len() as isize
    }

    fn at(&self) -> &dyn Series {
        self.series[self.index.max(0) as usize].as_ref()
    }

    fn at_arc(&self) -> Option<Arc<dyn Series>> {
        self.series.get(self.index.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }

    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }
}

/// Merges already sorted series sets, deduplicating equal label sets by
/// chaining their samples, matching storage.NewMergeSeriesSet with
/// ChainedSeriesMerge.
pub struct MergeSeriesSet {
    series: Vec<Arc<dyn Series>>,
    index: isize,
    err: Option<String>,
    warnings: Vec<String>,
}

impl MergeSeriesSet {
    pub fn new(mut sets: Vec<Box<dyn SeriesSet>>, limit: usize) -> Self {
        let mut err = None;
        let mut warnings = Vec::new();
        let mut per_set: Vec<Vec<CachedSeries>> = Vec::with_capacity(sets.len());
        let mut all_sorted = true;
        for set in &mut sets {
            let mut entries: Vec<CachedSeries> = Vec::new();
            while set.next() {
                let series: Arc<dyn Series> = match set.at_arc() {
                    Some(series) => series,
                    None => Arc::new(OwnedSeries::snapshot(set.at())),
                };
                let labels = series.labels().clone();
                if entries
                    .last()
                    .is_some_and(|previous| labels < previous.labels)
                {
                    all_sorted = false;
                }
                entries.push(CachedSeries { labels, series });
            }
            if err.is_none() {
                err = set.err();
            }
            warnings.extend(set.warnings());
            per_set.push(entries);
        }
        let mut merged = if all_sorted {
            merge_sorted_series(per_set)
        } else {
            merge_unsorted_series(per_set)
        };
        if limit > 0 {
            merged.truncate(limit);
        }

        Self {
            series: merged,
            index: -1,
            err,
            warnings,
        }
    }
}

/// A series whose labels were read exactly once while draining its source set.
struct CachedSeries {
    labels: Labels,
    series: Arc<dyn Series>,
}

struct SeriesHeapEntry {
    labels: Labels,
    set_idx: usize,
    series: Arc<dyn Series>,
}

#[inline]
fn series_heap_entry_less(a: &SeriesHeapEntry, b: &SeriesHeapEntry) -> bool {
    match a.labels.cmp(&b.labels) {
        std::cmp::Ordering::Less => true,
        std::cmp::Ordering::Greater => false,
        std::cmp::Ordering::Equal => a.set_idx < b.set_idx,
    }
}

fn series_heap_push(heap: &mut Vec<SeriesHeapEntry>, entry: SeriesHeapEntry) {
    heap.push(entry);
    let mut j = heap.len() - 1;
    while j > 0 {
        let i = (j - 1) / 2;
        if !series_heap_entry_less(&heap[j], &heap[i]) {
            break;
        }
        heap.swap(i, j);
        j = i;
    }
}

fn series_heap_pop(heap: &mut Vec<SeriesHeapEntry>) -> SeriesHeapEntry {
    let last = heap.len() - 1;
    heap.swap(0, last);
    let popped = heap.pop().expect("non-empty heap");
    let n = heap.len();
    let mut i = 0;
    loop {
        let j1 = 2 * i + 1;
        if j1 >= n {
            break;
        }
        let mut j = j1;
        let j2 = j1 + 1;
        if j2 < n && series_heap_entry_less(&heap[j2], &heap[j1]) {
            j = j2;
        }
        if !series_heap_entry_less(&heap[j], &heap[i]) {
            break;
        }
        heap.swap(i, j);
        i = j;
    }
    popped
}

/// K-way merge over per-set vectors that are each sorted by labels. Ties are ordered by
/// input set index, matching the stable label sort this replaces.
fn merge_sorted_series(per_set: Vec<Vec<CachedSeries>>) -> Vec<Arc<dyn Series>> {
    let mut out = Vec::new();
    let mut sets: Vec<std::vec::IntoIter<CachedSeries>> =
        per_set.into_iter().map(Vec::into_iter).collect();
    if sets.len() == 1 {
        let entries = sets.pop().expect("one set");
        let mut group: Vec<Arc<dyn Series>> = Vec::new();
        let mut group_labels: Option<Labels> = None;
        for entry in entries {
            if let Some(current) = &group_labels {
                if entry.labels != *current {
                    out.push(chain_group(
                        group_labels.take().expect("group labels present"),
                        std::mem::take(&mut group),
                    ));
                }
            }
            if group.is_empty() {
                group_labels = Some(entry.labels);
            }
            group.push(entry.series);
        }
        if let Some(labels) = group_labels {
            out.push(chain_group(labels, group));
        }
        return out;
    }

    let mut heap: Vec<SeriesHeapEntry> = Vec::with_capacity(sets.len());
    for (set_idx, entries) in sets.iter_mut().enumerate() {
        if let Some(entry) = entries.next() {
            series_heap_push(
                &mut heap,
                SeriesHeapEntry {
                    labels: entry.labels,
                    set_idx,
                    series: entry.series,
                },
            );
        }
    }
    while !heap.is_empty() {
        let first = series_heap_pop(&mut heap);
        let set_idx = first.set_idx;
        let group_labels = first.labels;
        let mut group = vec![first.series];
        if let Some(entry) = sets[set_idx].next() {
            series_heap_push(
                &mut heap,
                SeriesHeapEntry {
                    labels: entry.labels,
                    set_idx,
                    series: entry.series,
                },
            );
        }
        while !heap.is_empty() && heap[0].labels == group_labels {
            let entry = series_heap_pop(&mut heap);
            let next_set_idx = entry.set_idx;
            group.push(entry.series);
            if let Some(next) = sets[next_set_idx].next() {
                series_heap_push(
                    &mut heap,
                    SeriesHeapEntry {
                        labels: next.labels,
                        set_idx: next_set_idx,
                        series: next.series,
                    },
                );
            }
        }
        out.push(chain_group(group_labels, group));
    }
    out
}

/// Fallback for an input set that is not sorted by labels. The flattened order plus the
/// explicit key reproduces the old stable label sort exactly.
fn merge_unsorted_series(per_set: Vec<Vec<CachedSeries>>) -> Vec<Arc<dyn Series>> {
    let total: usize = per_set.iter().map(Vec::len).sum();
    let mut all: Vec<(usize, usize, CachedSeries)> = Vec::with_capacity(total);
    for (set_idx, entries) in per_set.into_iter().enumerate() {
        for (seq, entry) in entries.into_iter().enumerate() {
            all.push((set_idx, seq, entry));
        }
    }
    all.sort_by(|a, b| {
        a.2.labels
            .cmp(&b.2.labels)
            .then_with(|| a.0.cmp(&b.0))
            .then_with(|| a.1.cmp(&b.1))
    });
    let mut out = Vec::new();
    let mut group: Vec<Arc<dyn Series>> = Vec::new();
    let mut group_labels: Option<Labels> = None;
    for (_, _, entry) in all {
        if let Some(current) = &group_labels {
            if entry.labels != *current {
                out.push(chain_group(
                    group_labels.take().expect("group labels present"),
                    std::mem::take(&mut group),
                ));
            }
        }
        if group.is_empty() {
            group_labels = Some(entry.labels);
        }
        group.push(entry.series);
    }
    if let Some(labels) = group_labels {
        out.push(chain_group(labels, group));
    }
    out
}

fn chain_group(labels: Labels, group: Vec<Arc<dyn Series>>) -> Arc<dyn Series> {
    let drop_name = group.first().is_some_and(|series| series.drop_name());
    Arc::new(ChainedSeries {
        labels,
        sources: group,
        drop_name,
    })
}

struct ChainedSeries {
    labels: Labels,
    sources: Vec<Arc<dyn Series>>,
    drop_name: bool,
}

impl Series for ChainedSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        let mut samples = Vec::new();
        let mut err = None;
        for source in &self.sources {
            let mut iter = source.iterator();
            while iter.next() != SampleValueKind::None {
                samples.push(iter.at());
            }
            if err.is_none() {
                err = iter.err();
            }
            if err.is_some() {
                break;
            }
        }
        if let Some(err) = err {
            return Box::new(VecChunkIterator::with_err(Vec::new(), Some(err)));
        }
        samples.sort_by_key(|sample| sample.t);
        samples.dedup_by_key(|sample| sample.t);
        Box::new(VecChunkIterator::new(samples))
    }

    fn drop_name(&self) -> bool {
        self.drop_name
    }
}

impl SeriesSet for MergeSeriesSet {
    fn next(&mut self) -> bool {
        self.index += 1;
        self.index < self.series.len() as isize
    }

    fn at(&self) -> &dyn Series {
        self.series[self.index.max(0) as usize].as_ref()
    }

    fn at_arc(&self) -> Option<Arc<dyn Series>> {
        self.series.get(self.index.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }

    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }
}

pub(crate) struct VecChunkIterator {
    samples: Vec<Sample>,
    idx: isize,
    current_kind: SampleValueKind,
    err: Option<String>,
}

impl VecChunkIterator {
    pub(crate) fn new(samples: Vec<Sample>) -> Self {
        Self::with_err(samples, None)
    }

    pub(crate) fn with_err(samples: Vec<Sample>, err: Option<String>) -> Self {
        Self {
            samples,
            idx: -1,
            current_kind: SampleValueKind::None,
            err,
        }
    }

    fn load(&mut self, idx: usize) {
        if idx >= self.samples.len() {
            self.current_kind = SampleValueKind::None;
            return;
        }
        self.current_kind = self.samples[idx].kind();
    }
}

impl ChunkIterator for VecChunkIterator {
    fn next(&mut self) -> SampleValueKind {
        if self.err.is_some() {
            self.current_kind = SampleValueKind::None;
            return SampleValueKind::None;
        }
        let next = self.idx + 1;
        if next < 0 || next as usize >= self.samples.len() {
            self.idx = self.samples.len() as isize;
            self.current_kind = SampleValueKind::None;
            return SampleValueKind::None;
        }
        self.idx = next;
        self.load(next as usize);
        self.current_kind
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        if self.err.is_some() {
            self.current_kind = SampleValueKind::None;
            return SampleValueKind::None;
        }
        let mut idx = 0;
        while idx < self.samples.len() && self.samples[idx].t < t {
            idx += 1;
        }
        self.idx = idx as isize;
        self.load(idx);
        self.current_kind
    }

    fn at(&self) -> Sample {
        if self.idx < 0 || self.idx as usize >= self.samples.len() {
            return Sample::default();
        }
        self.samples[self.idx as usize].clone()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }
}
