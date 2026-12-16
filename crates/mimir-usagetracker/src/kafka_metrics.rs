//! Kafka client metric registration for the usage-tracker.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker.go (writerMetricsPrefix,
//! readerMetricsPrefix and the `component` registerer wrapping) and
//! github.com/grafana/mimir/pkg/usagetracker/partition_handler.go (per-partition reader metrics).

use mimir_storage::ingest::labeled_registry::register_labeled_child;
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
pub fn double_underscore(name: &str) -> String {
    match name.strip_prefix(READER_METRICS_PREFIX) {
        Some(rest) => format!("{READER_METRICS_PREFIX}_{rest}"),
        None => name.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mimir_storage::ingest::labeled_registry::register_labeled_children;
    use mimir_storage::ingest::kprom::KpromMetrics;

    fn names_and_labels(parent: &Registry) -> Vec<(String, Vec<(String, String)>)> {
        let mut out = Vec::new();
        for family in parent.gather() {
            for metric in family.get_metric() {
                let mut labels: Vec<(String, String)> = metric
                    .get_label()
                    .iter()
                    .map(|l| (l.get_name().to_string(), l.get_value().to_string()))
                    .collect();
                labels.sort();
                out.push((family.get_name().to_string(), labels));
            }
        }
        out
    }

    #[test]
    fn idle_readers_and_writers_of_every_partition_register_in_one_parent() {
        let parent = Registry::new();
        for writer_component in [EVENTS_KAFKA_WRITER_COMPONENT, SNAPSHOTS_KAFKA_WRITER_COMPONENT] {
            let reg = Registry::new();
            let _ = KpromMetrics::new_with_optional_component(WRITER_METRICS_PREFIX, None, Some(&reg));
            register_writer_metrics(&parent, reg, writer_component).unwrap();
        }

        let mut handles = Vec::new();
        for partition in ["0", "1"] {
            let own = Registry::new();
            let events = Registry::new();
            let snapshots = Registry::new();
            let _ = KpromMetrics::new(READER_METRICS_PREFIX, EVENTS_KAFKA_READER_COMPONENT, Some(&events));
            let _ = KpromMetrics::new(
                READER_METRICS_PREFIX,
                SNAPSHOTS_KAFKA_READER_COMPONENT,
                Some(&snapshots),
            );
            handles.push(
                register_labeled_children(
                    &parent,
                    vec![own, events, snapshots],
                    &[("partition", partition)],
                    Some(double_underscore),
                )
                .unwrap_or_else(|e| panic!("partition {partition}: {e}")),
            );
        }

        let series = names_and_labels(&parent);
        let readers: Vec<_> = series
            .iter()
            .filter(|(name, _)| name.starts_with("cortex_usage_tracker_kafka_reader__"))
            .collect();
        assert!(!readers.is_empty(), "idle reader gauges must be exposed: {series:?}");
        for partition in ["0", "1"] {
            for component in [EVENTS_KAFKA_READER_COMPONENT, SNAPSHOTS_KAFKA_READER_COMPONENT] {
                assert!(
                    readers.iter().any(|(_, labels)| {
                        labels.contains(&("partition".to_string(), partition.to_string()))
                            && labels.contains(&("component".to_string(), component.to_string()))
                    }),
                    "missing partition={partition} component={component}: {readers:?}"
                );
            }
        }
        assert!(series
            .iter()
            .any(|(name, labels)| name.starts_with("cortex_usage_tracker_kafka_writer_")
                && labels.contains(&("component".to_string(), EVENTS_KAFKA_WRITER_COMPONENT.to_string()))));

        assert!(handles[1].unregister(&parent));
        let after = names_and_labels(&parent);
        assert!(after
            .iter()
            .all(|(_, labels)| !labels.contains(&("partition".to_string(), "1".to_string()))));
        assert!(after
            .iter()
            .any(|(_, labels)| labels.contains(&("partition".to_string(), "0".to_string()))));
        let events = Registry::new();
        let _ = KpromMetrics::new(READER_METRICS_PREFIX, EVENTS_KAFKA_READER_COMPONENT, Some(&events));
        register_labeled_children(
            &parent,
            vec![Registry::new(), events],
            &[("partition", "1")],
            Some(double_underscore),
        )
        .expect("a released partition can register again");
    }
}
