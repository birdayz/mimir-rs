//! Block-builder-scheduler Prometheus metrics.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler/metrics.go

use prometheus::{Counter, Gauge, GaugeVec, Histogram, HistogramOpts, Opts, Registry};

use crate::config::CompartmentsConfig;

fn register<C: prometheus::core::Collector + Clone + 'static>(reg: Option<&Registry>, c: C) -> C {
    if let Some(reg) = reg {
        // Ignore AlreadyReg errors: metrics can be created more than once per registry in tests.
        let _ = reg.register(Box::new(c.clone()));
    }
    c
}

#[derive(Clone)]
pub struct SingleClusterMetrics {
    pub start_offset: GaugeVec,
    pub end_offset: GaugeVec,
    pub committed_offset: GaugeVec,
    pub planned_offset: GaugeVec,
    pub end_offset_probe_failed: Counter,
    pub flush_failed: Counter,
}

fn gauge_vec(name: &str, help: &str, label: &str, compartment: Option<usize>) -> GaugeVec {
    let mut opts = Opts::new(name, help);
    if let Some(id) = compartment {
        opts = opts.const_label("write_compartment", id.to_string());
    }
    GaugeVec::new(opts, &[label]).unwrap_or_else(|_| panic!("valid metric {name}"))
}

fn counter(name: &str, help: &str, compartment: Option<usize>) -> Counter {
    let mut opts = Opts::new(name, help);
    if let Some(id) = compartment {
        opts = opts.const_label("write_compartment", id.to_string());
    }
    Counter::with_opts(opts).unwrap_or_else(|_| panic!("valid metric {name}"))
}

pub fn new_single_cluster_metrics(
    reg: Option<&Registry>,
    compartment: Option<usize>,
) -> SingleClusterMetrics {
    let m = SingleClusterMetrics {
        start_offset: gauge_vec(
            "cortex_blockbuilder_scheduler_partition_start_offset",
            "The observed start offset of each partition.",
            "partition",
            compartment,
        ),
        end_offset: gauge_vec(
            "cortex_blockbuilder_scheduler_partition_end_offset",
            "The observed end offset of each partition.",
            "partition",
            compartment,
        ),
        committed_offset: gauge_vec(
            "cortex_blockbuilder_scheduler_partition_committed_offset",
            "The observed committed offset of each partition.",
            "partition",
            compartment,
        ),
        planned_offset: gauge_vec(
            "cortex_blockbuilder_scheduler_partition_planned_offset",
            "The planned offset of each partition.",
            "partition",
            compartment,
        ),
        end_offset_probe_failed: counter(
            "cortex_blockbuilder_scheduler_end_offset_probe_failed_total",
            "The total number of times probing the cluster's end offsets failed.",
            compartment,
        ),
        flush_failed: counter(
            "cortex_blockbuilder_scheduler_flush_failed_total",
            "The total number of times flushing the cluster's committed offsets to Kafka failed.",
            compartment,
        ),
    };
    register(reg, m.start_offset.clone());
    register(reg, m.end_offset.clone());
    register(reg, m.committed_offset.clone());
    register(reg, m.planned_offset.clone());
    register(reg, m.end_offset_probe_failed.clone());
    register(reg, m.flush_failed.clone());
    m
}

pub fn new_cluster_metrics(
    reg: Option<&Registry>,
    compartments_enabled: bool,
    num_clusters: usize,
) -> Vec<SingleClusterMetrics> {
    (0..num_clusters)
        .map(|cluster_id| {
            let compartment = compartments_enabled.then_some(cluster_id);
            new_single_cluster_metrics(reg, compartment)
        })
        .collect()
}

#[derive(Clone)]
pub struct SchedulerMetrics {
    pub update_schedule_duration: Histogram,
    pub probe_record_time_delta: Histogram,
    pub fetch_offsets_failed: Counter,
    pub outstanding_jobs: Gauge,
    pub assigned_jobs: Gauge,
    pub pending_jobs: GaugeVec,
    pub persistent_job_failures: Counter,
    pub job_gap_detected: prometheus::CounterVec,
    pub startup_jobs_skipped: Counter,
    pub per_cluster_metrics: Vec<SingleClusterMetrics>,
}

pub fn new_scheduler_metrics(
    reg: Option<&Registry>,
    compartments_enabled: bool,
    num_clusters: usize,
) -> SchedulerMetrics {
    let update_schedule_duration = register(
        reg,
        Histogram::with_opts(HistogramOpts::new(
            "cortex_blockbuilder_scheduler_schedule_update_seconds",
            "Time spent updating the schedule.",
        ))
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let probe_record_time_delta = register(
        reg,
        Histogram::with_opts(HistogramOpts::new(
            "cortex_blockbuilder_scheduler_initial_probe_record_time_delta_seconds",
            "Delta between a probe's requested time and the timestamp of the record at the returned offset, during initial offset probing.",
        ))
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let fetch_offsets_failed = register(
        reg,
        Counter::with_opts(Opts::new(
            "cortex_blockbuilder_scheduler_fetch_offsets_failed_total",
            "The number of times we've persistently failed to fetch committed offsets.",
        ))
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let persistent_job_failures = register(
        reg,
        Counter::with_opts(Opts::new(
            "cortex_blockbuilder_scheduler_persistent_job_failures_total",
            "The number of times a job failed persistently beyond the allowed max fail count.",
        ))
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let outstanding_jobs = register(
        reg,
        Gauge::with_opts(Opts::new(
            "cortex_blockbuilder_scheduler_outstanding_jobs",
            "The number of outstanding jobs.",
        ))
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let assigned_jobs = register(
        reg,
        Gauge::with_opts(Opts::new(
            "cortex_blockbuilder_scheduler_assigned_jobs",
            "The number of jobs assigned to workers.",
        ))
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let pending_jobs = register(
        reg,
        GaugeVec::new(
            Opts::new(
                "cortex_blockbuilder_scheduler_pending_jobs",
                "The number of jobs in the pending queues.",
            ),
            &["partition"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let job_gap_detected = register(
        reg,
        prometheus::CounterVec::new(
            Opts::new(
                "cortex_blockbuilder_scheduler_job_gap_detected",
                "The number of times an unexpected gap was detected between jobs.",
            ),
            &["offset_type"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let startup_jobs_skipped = register(
        reg,
        Counter::with_opts(Opts::new(
            "cortex_blockbuilder_scheduler_startup_jobs_skipped_total",
            "The total number of observed jobs skipped during startup recovery for unexpected reasons (excludes jobs skipped because they were already committed).",
        ))
        .unwrap_or_else(|_| panic!("valid metric")),
    );

    // Pre-initialize gap detection counters to avoid misleading blanks on restart.
    job_gap_detected.with_label_values(&["planned"]);
    job_gap_detected.with_label_values(&["committed"]);

    SchedulerMetrics {
        update_schedule_duration,
        probe_record_time_delta,
        fetch_offsets_failed,
        outstanding_jobs,
        assigned_jobs,
        pending_jobs,
        persistent_job_failures,
        job_gap_detected,
        startup_jobs_skipped,
        per_cluster_metrics: new_cluster_metrics(reg, compartments_enabled, num_clusters),
    }
}

pub fn compartment_count(cfg: &CompartmentsConfig) -> usize {
    if cfg.enabled {
        cfg.num_write_compartments()
    } else {
        1
    }
}
