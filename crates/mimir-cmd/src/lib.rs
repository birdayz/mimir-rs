//! Mimir binary entrypoint, module DAG manager, HTTP + gRPC server, and admin endpoints.
//!
//! Ported from:
//! - github.com/grafana/mimir/cmd/mimir/main.go
//! - github.com/grafana/mimir/pkg/mimir/mimir.go
//! - github.com/grafana/mimir/pkg/mimir/modules.go
//! - github.com/grafana/mimir/pkg/api/*
//! - github.com/grafana/dskit/server/*

pub mod activity_tracking;
pub mod api_error;
pub mod app;
pub mod cli;
pub mod dskit_log;
mod file_server;
pub mod grpc_call_check;
pub mod ingester_query_client;
pub mod protobuf_codec;
pub mod server_service;
pub use mimir_ingester::expfmt;
pub mod grpc;
pub mod http;
pub use mimir_distributor;
pub mod memberlist_status;
pub mod metrics;
pub mod modules;
pub mod pprof;
pub mod process_collector;
pub mod runtime_config_metrics;
pub mod rust_metrics;
pub mod sanity_check;
pub mod server;
pub mod targets;
pub mod targets_alertmanager;
pub mod targets_blockbuilder;
pub mod targets_compactor;
pub mod targets_continuous_test;
pub mod targets_distributor;
pub mod targets_frontend;
pub mod targets_frontend_rings;
pub mod targets_overrides;
pub mod targets_querier;
pub mod targets_ruler;
pub mod targets_runtime;
pub mod targets_scheduler;
pub mod targets_storegateway;
pub mod targets_usage_tracker;
pub mod usagestats;

/// Serialises unit tests in this crate that mutate process environment variables
/// (`OTEL_*`, `JAEGER_*`, `NOTIFY_SOCKET`): they all run in the same test binary, so an
/// unguarded set/restore in one module can clobber another module's values mid-test.
#[cfg(test)]
pub(crate) static TEST_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub use app::{init_logging, run_mimir};
pub use cli::{
    diff_yaml_values, dump_yaml, effective_config_yaml, parse_cli_for_run, run_cli_test_mode,
    CliOutcome,
};
