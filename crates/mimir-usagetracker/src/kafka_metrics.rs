//! Kafka client metric registration for the usage-tracker.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker.go (writerMetricsPrefix,
//! readerMetricsPrefix and the `component` registerer wrapping).

use std::collections::HashMap;

use mimir_storage::ingest::labeled_registry::register_labeled_child;
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::Registry;

pub const WRITER_METRICS_PREFIX: &str = "cortex_usage_tracker_kafka_writer_";
pub const READER_METRICS_PREFIX: &str = "cortex_usage_tracker_kafka_reader_";
pub const EVENTS_KAFKA_WRITER_COMPONENT: &str = "usage-tracker-events-writer";
pub const EVENTS_KAFKA_READER_COMPONENT: &str = "usage-tracker-events-reader";
pub const SNAPSHOTS_KAFKA_WRITER_COMPONENT: &str = "usage-tracker-snapshots-metadata-writer";
pub const SNAPSHOTS_KAFKA_READER_COMPONENT: &str = "usage-tracker-snapshots-metadata-reader";

/// Exposes the writer client metrics collected in `child` through `parent` with the `component`
/// label (`WrapRegistererWithPrefix(writerMetricsPrefix, WrapRegistererWith(component, reg))`).
pub fn register_writer_metrics(
    parent: &Registry,
    child: Registry,
    component: &str,
) -> prometheus::Result<()> {
    register_labeled_child(parent, child, &[("component", component)])
}

/// Go hands `readerMetricsPrefix` (which ends in `_`) to kprom as the namespace, which joins it to
/// the metric name with another `_`; mirror the resulting double underscore.
pub fn register_reader_metrics(parent: &Registry, child: Registry) -> prometheus::Result<()> {
    let mut descs = Vec::new();
    for mf in child.gather() {
        let mut variable_labels: Vec<String> = mf
            .get_metric()
            .first()
            .map(|m| m.get_label().iter().map(|l| l.get_name().to_string()).collect())
            .unwrap_or_default();
        variable_labels.sort();
        if let Ok(d) = Desc::new(
            double_underscore(mf.get_name()),
            mf.get_help().to_string(),
            variable_labels,
            HashMap::new(),
        ) {
            descs.push(d);
        }
    }
    parent.register(Box::new(ReaderMetricsCollector { child, descs }))
}

fn double_underscore(name: &str) -> String {
    match name.strip_prefix(READER_METRICS_PREFIX) {
        Some(rest) => format!("{READER_METRICS_PREFIX}_{rest}"),
        None => name.to_string(),
    }
}

struct ReaderMetricsCollector {
    child: Registry,
    descs: Vec<Desc>,
}

impl Collector for ReaderMetricsCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut families = self.child.gather();
        for family in &mut families {
            let renamed = double_underscore(family.get_name());
            family.set_name(renamed);
        }
        families
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use prometheus::{Counter, Opts};

    #[test]
    fn reader_metrics_keep_the_double_underscore_of_the_go_kprom_namespace() {
        let parent = Registry::new();
        let child = Registry::new();
        let c = Counter::with_opts(
            Opts::new("cortex_usage_tracker_kafka_reader_connects_total", "help")
                .const_label("component", "usage-tracker-events-reader"),
        )
        .unwrap();
        c.inc();
        child.register(Box::new(c)).unwrap();
        register_reader_metrics(&parent, child).unwrap();
        let names: Vec<String> = parent
            .gather()
            .iter()
            .map(|f| f.get_name().to_string())
            .collect();
        assert_eq!(
            vec!["cortex_usage_tracker_kafka_reader__connects_total".to_string()],
            names
        );
    }
}
