//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/sort_by_label.go.

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::labels::Labels;

use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, SeriesMetadata};
use crate::types::operator::{InstantVectorOperator, Matcher, Operator, PrepareParams, EOS};
use crate::types::stats::{finalize_and_combine, OperatorEvaluationStats};

pub struct SortByLabel {
    inner: Box<dyn InstantVectorOperator>,
    descending: bool,
    labels: Vec<String>,
    expression_position: PositionRange,
    series_index: usize,
    original_indexes: Vec<usize>,
    buffered: Vec<Option<InstantVectorSeriesData>>,
    next_inner: usize,
}

impl SortByLabel {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        descending: bool,
        labels: Vec<String>,
        _memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            inner,
            descending,
            labels,
            expression_position,
            series_index: 0,
            original_indexes: Vec::new(),
            buffered: Vec::new(),
            next_inner: 0,
        }
    }

    fn less(&self, a: &Labels, b: &Labels) -> bool {
        self.less_inner(a, b) != self.descending
    }

    fn less_inner(&self, a: &Labels, b: &Labels) -> bool {
        for label in &self.labels {
            let (v1, v2) = (a.get(label), b.get(label));
            if v1 != v2 {
                return natsort_compare(v1, v2);
            }
        }
        Labels::compare(a, b) < 0
    }
}

fn chunkify(s: &str) -> Vec<&str> {
    s.as_bytes()
        .chunk_by(|a, b| a.is_ascii_digit() == b.is_ascii_digit())
        .scan(0, |start, chunk| {
            let end = *start + chunk.len();
            let chunk = &s[*start..end];
            *start = end;
            Some(chunk)
        })
        .collect()
}

/// `natsort.Compare` from github.com/facette/natsort. This is not a strict weak order (an empty
/// string precedes nothing and nothing precedes it), so results depend on Go's sort algorithm.
fn natsort_compare(a: &str, b: &str) -> bool {
    let chunks_a = chunkify(a);
    let chunks_b = chunkify(b);
    for (i, chunk_a) in chunks_a.iter().enumerate() {
        let Some(chunk_b) = chunks_b.get(i) else {
            return false;
        };
        let equal = match (chunk_a.parse::<i64>(), chunk_b.parse::<i64>()) {
            (Ok(a), Ok(b)) if a != b => return a < b,
            (Ok(_), Ok(_)) => true,
            _ => chunk_a == chunk_b,
        };
        if !equal {
            return chunk_a < chunk_b;
        }
        if i == chunks_a.len() - 1 {
            return true;
        }
        if i == chunks_b.len() - 1 {
            return false;
        }
    }
    false
}

impl Operator for SortByLabel {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.inner.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.buffered.clear();
        self.original_indexes.clear();
        self.inner.finished_reading()
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        finalize_and_combine(vec![self.inner.as_mut()])
    }
}

impl crate::types::operator::SeriesOperator for SortByLabel {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut metadata = self.inner.series_metadata(matchers, tracker)?;
        let mut indexes: Vec<usize> = (0..metadata.len()).collect();
        mimir_common::gosort::sort_by(&mut indexes, |&i, &j| {
            self.less(&metadata[i].labels, &metadata[j].labels)
        });
        let mut sorted_metadata: Vec<SeriesMetadata> = Vec::with_capacity(metadata.len());
        for &i in &indexes {
            sorted_metadata.push(std::mem::take(&mut metadata[i]));
        }
        self.buffered = vec![None; indexes.len()];
        self.original_indexes = indexes;
        self.series_index = 0;
        self.next_inner = 0;
        Ok(sorted_metadata)
    }
}

impl InstantVectorOperator for SortByLabel {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.series_index >= self.original_indexes.len() {
            return Err(EOS);
        }
        let original_index = self.original_indexes[self.series_index];
        self.series_index += 1;
        while self.next_inner <= original_index {
            let data = self.inner.next_series()?;
            self.buffered[self.next_inner] = Some(data);
            self.next_inner += 1;
        }
        self.buffered[original_index]
            .take()
            .ok_or_else(|| Error::Message("series returned more than once".into()))
    }
}
