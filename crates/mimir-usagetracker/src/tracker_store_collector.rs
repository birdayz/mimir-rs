//! Prometheus collector for the tracker store.\n//!\n//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker_store_collector.go

use std::sync::Arc;

use prometheus::core::{Collector, Desc};

use crate::tracker_store::TrackerStore;

/// Wraps a tracker store as a Prometheus collector.
pub struct TrackerStoreCollector(pub Arc<TrackerStore>);

impl Collector for TrackerStoreCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.0.desc()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        self.0.collect()
    }
}
