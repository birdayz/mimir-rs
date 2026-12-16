//! Prometheus collector for the tracker store.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker_store_collector.go

use std::collections::HashMap;
use std::sync::Arc;

use prometheus::core::{Collector, Desc};
use prometheus::proto::{LabelPair, MetricFamily};

use crate::tracker_store::TrackerStore;

/// Wraps a tracker store as a Prometheus collector.
pub struct TrackerStoreCollector(pub Arc<TrackerStore>);

impl Collector for TrackerStoreCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.0.desc()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        self.0.collect()
    }
}

/// The tracker store collector with the constant `partition` label the partition handler gets from
/// Go's `prometheus.WrapRegistererWith(partitionLabels, ...)`.
pub struct PartitionTrackerStoreCollector {
    store: Arc<TrackerStore>,
    partition: String,
    descs: Vec<Desc>,
}

impl PartitionTrackerStoreCollector {
    pub fn for_partition(store: Arc<TrackerStore>, partition_id: i32) -> Self {
        let partition = partition_id.to_string();
        let const_labels: HashMap<String, String> =
            HashMap::from([("partition".to_string(), partition.clone())]);
        let desc = |name: &str, help: &str, variable: &[&str]| {
            Desc::new(
                name.to_string(),
                help.to_string(),
                variable.iter().map(|s| s.to_string()).collect(),
                const_labels.clone(),
            )
        };
        let mut descs = vec![desc(
            "cortex_usage_tracker_active_series",
            "Number of active series tracker for each user.",
            &["user"],
        )];
        if store.enable_verbose_series_metrics() {
            descs.push(desc(
                "cortex_usage_tracker_series_created_total",
                "Total number of series created per user.",
                &["user"],
            ));
            descs.push(desc(
                "cortex_usage_tracker_series_removed_total",
                "Total number of series removed per user.",
                &["user"],
            ));
        }
        descs.push(desc(
            "cortex_usage_tracker_shard_cleanup_duration_seconds",
            "Time spent cleaning up idle series from a single shard of a single tenant, while holding the shard lock.",
            &[],
        ));
        Self {
            store,
            partition,
            descs: descs.into_iter().flatten().collect(),
        }
    }
}

impl Collector for PartitionTrackerStoreCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut families = self.store.collect();
        for family in &mut families {
            for metric in family.mut_metric().iter_mut() {
                let mut pairs: Vec<LabelPair> = metric.take_label().into_vec();
                let mut partition = LabelPair::default();
                partition.set_name("partition".to_string());
                partition.set_value(self.partition.clone());
                pairs.push(partition);
                pairs.sort_by(|a, b| a.get_name().cmp(b.get_name()));
                metric.set_label(pairs.into());
            }
        }
        families
    }
}
