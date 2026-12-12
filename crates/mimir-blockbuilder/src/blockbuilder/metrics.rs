//! Block-builder Prometheus metrics.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/metrics.go

use prometheus::{Counter, CounterVec, GaugeVec, HistogramOpts, HistogramVec, Opts, Registry};

fn register<C: prometheus::core::Collector + Clone + 'static>(reg: Option<&Registry>, c: C) -> C {
    if let Some(reg) = reg {
        let _ = reg.register(Box::new(c.clone()));
    }
    c
}

#[derive(Clone)]
pub struct BlockBuilderMetrics {
    pub consume_job_duration: HistogramVec,
    pub fetch_errors: CounterVec,
    pub block_counts: CounterVec,
    pub invalid_cluster_validation: CounterVec,
}

pub fn new_block_builder_metrics(reg: Option<&Registry>) -> BlockBuilderMetrics {
    let consume_job_duration = register(
        reg,
        HistogramVec::new(
            HistogramOpts::new(
                "cortex_blockbuilder_consume_job_duration_seconds",
                "Time spent consuming a job.",
            ),
            &["success"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let fetch_errors = register(
        reg,
        CounterVec::new(
            Opts::new(
                "cortex_blockbuilder_fetch_errors_total",
                "Total number of errors while fetching by the consumer.",
            ),
            &["partition"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let block_counts = register(
        reg,
        CounterVec::new(
            Opts::new(
                "cortex_blockbuilder_blocks_produced_total",
                "Total number of blocks produced for specific block ranges (next, current, previous).",
            ),
            &["block_time"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let invalid_cluster_validation = register(
        reg,
        CounterVec::new(
            Opts::new(
                "cortex_client_invalid_cluster_validation_label_requests_total",
                "Number of requests with invalid cluster validation label.",
            )
            .const_label("client", "block-builder")
            .const_label("protocol", "grpc"),
            &["method"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    BlockBuilderMetrics {
        consume_job_duration,
        fetch_errors,
        block_counts,
        invalid_cluster_validation,
    }
}

#[derive(Clone)]
pub struct TsdbBuilderMetrics {
    pub process_samples_discarded: CounterVec,
    pub compact_and_upload_duration: HistogramVec,
    pub compact_and_upload_failed: CounterVec,
    pub early_compactions_triggered: CounterVec,
    pub last_successful_compact_and_upload_time: GaugeVec,
    pub block_verification_duration: HistogramVec,
    pub block_verification_failed: CounterVec,
}

pub fn new_tsdb_builder_metrics(reg: Option<&Registry>) -> TsdbBuilderMetrics {
    let process_samples_discarded = register(
        reg,
        CounterVec::new(
            Opts::new(
                "cortex_blockbuilder_tsdb_process_samples_discarded_total",
                "The total number of samples that were discarded while processing records in one partition.",
            ),
            &["partition"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let compact_and_upload_duration = register(
        reg,
        HistogramVec::new(
            HistogramOpts::new(
                "cortex_blockbuilder_tsdb_compact_and_upload_duration_seconds",
                "Time spent compacting and uploading a tsdb of one partition.",
            ),
            &["partition"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let compact_and_upload_failed = register(
        reg,
        CounterVec::new(
            Opts::new(
                "cortex_blockbuilder_tsdb_compact_and_upload_failed_total",
                "Total number of failures compacting and uploading a tsdb of one partition.",
            ),
            &["partition"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let early_compactions_triggered = register(
        reg,
        CounterVec::new(
            Opts::new(
                "cortex_blockbuilder_tsdb_early_compactions_triggered_total",
                "Total number of triggered early compactions.",
            ),
            &["partition"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let last_successful_compact_and_upload_time = register(
        reg,
        GaugeVec::new(
            Opts::new(
                "cortex_blockbuilder_tsdb_last_successful_compact_and_upload_timestamp_seconds",
                "Unix timestamp (in seconds) of the last successful tsdb block compacted and uploaded to the object storage on a partition.",
            ),
            &["partition"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let block_verification_duration = register(
        reg,
        HistogramVec::new(
            HistogramOpts::new(
                "cortex_blockbuilder_tsdb_block_verification_duration_seconds",
                "Time spent verifying the blocks of one partition before upload.",
            ),
            &["partition"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    let block_verification_failed = register(
        reg,
        CounterVec::new(
            Opts::new(
                "cortex_blockbuilder_tsdb_block_verification_failed_total",
                "Total number of blocks that failed verification before upload.",
            ),
            &["partition"],
        )
        .unwrap_or_else(|_| panic!("valid metric")),
    );
    TsdbBuilderMetrics {
        process_samples_discarded,
        compact_and_upload_duration,
        compact_and_upload_failed,
        early_compactions_triggered,
        last_successful_compact_and_upload_time,
        block_verification_duration,
        block_verification_failed,
    }
}

#[allow(dead_code)]
fn _counter_type_check(_: &Counter) {}

impl Default for TsdbBuilderMetrics {
    fn default() -> Self {
        new_tsdb_builder_metrics(None)
    }
}

impl Default for BlockBuilderMetrics {
    fn default() -> Self {
        new_block_builder_metrics(None)
    }
}
