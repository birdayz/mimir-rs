//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler/metrics_test.go

use mimir_blockbuilder::scheduler::new_cluster_metrics;
use prometheus::Registry;

fn gather(reg: &Registry, names: &[&str]) -> String {
    let mut out = String::new();
    for mf in reg.gather() {
        if names.contains(&mf.get_name()) {
            out.push_str(&format!("{}\n", mf.get_name()));
            for m in mf.get_metric() {
                let labels: Vec<String> = m
                    .get_label()
                    .iter()
                    .map(|l| format!("{}={}", l.get_name(), l.get_value()))
                    .collect();
                let value = if mf.get_field_type() == prometheus::proto::MetricType::COUNTER {
                    m.get_counter().get_value()
                } else {
                    m.get_gauge().get_value()
                };
                out.push_str(&format!("{{{}}} {}\n", labels.join(","), value));
            }
        }
    }
    out
}

// Upstream: pkg/blockbuilder/scheduler/metrics_test.go::TestClusterMetrics_PerCluster
#[test]
fn test_cluster_metrics_per_cluster() {
    let reg = Registry::new();
    let metrics = new_cluster_metrics(Some(&reg), false, 1);
    assert_eq!(metrics.len(), 1);
    metrics[0].start_offset.with_label_values(&["1"]).set(42.0);
    metrics[0].flush_failed.inc();
    metrics[0].end_offset_probe_failed.inc_by(2.0);
    let out = gather(
        &reg,
        &[
            "cortex_blockbuilder_scheduler_partition_start_offset",
            "cortex_blockbuilder_scheduler_flush_failed_total",
            "cortex_blockbuilder_scheduler_end_offset_probe_failed_total",
        ],
    );
    assert!(
        out.contains("cortex_blockbuilder_scheduler_partition_start_offset\n{partition=1} 42\n"),
        "{out}"
    );
    assert!(
        out.contains("cortex_blockbuilder_scheduler_flush_failed_total\n{} 1\n"),
        "{out}"
    );
    assert!(
        out.contains("cortex_blockbuilder_scheduler_end_offset_probe_failed_total\n{} 2\n"),
        "{out}"
    );

    let reg = Registry::new();
    let metrics = new_cluster_metrics(Some(&reg), true, 2);
    assert_eq!(metrics.len(), 2);
    metrics[0].start_offset.with_label_values(&["1"]).set(42.0);
    metrics[1].start_offset.with_label_values(&["1"]).set(99.0);
    metrics[1].flush_failed.inc();
    metrics[0].end_offset_probe_failed.inc_by(2.0);
    let out = gather(
        &reg,
        &[
            "cortex_blockbuilder_scheduler_partition_start_offset",
            "cortex_blockbuilder_scheduler_flush_failed_total",
            "cortex_blockbuilder_scheduler_end_offset_probe_failed_total",
        ],
    );
    assert!(
        out.contains("{partition=1,write_compartment=0} 42\n"),
        "{out}"
    );
    assert!(
        out.contains("{partition=1,write_compartment=1} 99\n"),
        "{out}"
    );
    assert!(out.contains("{write_compartment=0} 0\n"), "{out}");
    assert!(out.contains("{write_compartment=1} 1\n"), "{out}");
    assert!(out.contains("{write_compartment=0} 2\n"), "{out}");
    assert!(out.contains("{write_compartment=1} 0\n"), "{out}");
}
