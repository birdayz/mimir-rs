//! Series-set wrapper that releases tracked label memory as series are consumed.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/series/memory_tracking_series_set.go

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::compat::{PromLabel, PromLabels};
use mimir_tsdb::labels::Labels;

use super::annotations::Annotations;
use super::series_set::{Series, SeriesSet};

fn prom_labels(labels: &Labels) -> PromLabels {
    PromLabels {
        labels: labels
            .iter()
            .map(|(name, value)| PromLabel {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect(),
    }
}

/// A `storage.SeriesSet` wrapper that decreases memory consumption as series are
/// consumed from the wrapped set.
///
/// The memory for each series' labels must be increased beforehand (typically
/// via `SeriesLabelsDeduplicator` or directly through
/// `MemoryConsumptionTracker::increase_memory_consumption_for_labels`).
pub struct MemoryTrackingSeriesSet {
    inner: Box<dyn SeriesSet>,
    tracker: Arc<MemoryConsumptionTracker>,
    memory_decreased: bool,
}

impl MemoryTrackingSeriesSet {
    pub fn new(inner: Box<dyn SeriesSet>, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            inner,
            tracker,
            memory_decreased: false,
        }
    }

    /// Returns the wrapped set.
    pub fn into_inner(self) -> Box<dyn SeriesSet> {
        self.inner
    }
}

impl SeriesSet for MemoryTrackingSeriesSet {
    fn next(&mut self) -> bool {
        self.memory_decreased = false;
        self.inner.next()
    }

    fn at(&mut self) -> Option<Arc<dyn Series>> {
        let series = self.inner.at()?;
        if !self.memory_decreased {
            self.memory_decreased = true;
            let labels = series.labels();
            self.tracker
                .decrease_memory_consumption_for_labels(&prom_labels(&labels));
        }
        Some(series)
    }

    fn err(&self) -> Option<String> {
        self.inner.err()
    }

    fn warnings(&self) -> Annotations {
        self.inner.warnings()
    }
}

pub fn new_memory_tracking_series_set(
    inner: Box<dyn SeriesSet>,
    tracker: Arc<MemoryConsumptionTracker>,
) -> Box<dyn SeriesSet> {
    Box::new(MemoryTrackingSeriesSet::new(inner, tracker))
}
