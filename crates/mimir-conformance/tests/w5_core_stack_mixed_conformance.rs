//! W5 core-stack mixed Go <-> Rust conformance: real target/go-mimir (v3.2.5) and
//! target/release/mimir processes combined in one cluster.
//!
//! 1. MQE remote-execution matrix (query-frontend / query-scheduler / querier, snappy + s2).
//! 2. All four memcached caches (results, chunks, index, metadata) live against memcached.
//! 3. Split-and-merge compaction cross-engine (bucket index, shard labels, query results).
//! 4. Kafka ingest storage with strong read consistency, zone-aware mixed ingesters and
//!    hot-reloaded runtime overrides.
//!
//! Upstream: pkg/querier/dispatcher.go, pkg/frontend/v2/remoteexec.go,
//! pkg/querier/worker/scheduler_processor.go, pkg/storage/tsdb/caching_config.go,
//! pkg/compactor/split_merge_compactor.go, pkg/storage/ingest/reader.go.

#[path = "w5_core_stack_mixed_conformance/blocks.rs"]
mod blocks;
#[path = "w5_core_stack_mixed_conformance/caches.rs"]
mod caches;
#[path = "w5_core_stack_mixed_conformance/common.rs"]
mod common;
#[path = "w5_core_stack_mixed_conformance/compaction.rs"]
mod compaction;
#[path = "w5_core_stack_mixed_conformance/kafka.rs"]
mod kafka;
#[path = "w5_core_stack_mixed_conformance/mqe.rs"]
mod mqe;
#[path = "w5_core_stack_mixed_conformance/panics.rs"]
mod panics;

use mimir_conformance::twin::Impl;

#[test]
fn t1a_mqe_go_frontend_rust_scheduler_go_querier() {
    mqe::run_matrix(Impl::Go, Impl::Rust, Impl::Go, false);
}

#[test]
fn t1b_mqe_rust_frontend_go_scheduler_go_querier() {
    mqe::run_matrix(Impl::Rust, Impl::Go, Impl::Go, false);
}

#[test]
fn t1c_mqe_go_frontend_go_scheduler_rust_querier() {
    mqe::run_matrix(Impl::Go, Impl::Go, Impl::Rust, false);
}

#[test]
fn t1d_mqe_all_rust_vs_all_go() {
    mqe::run_matrix(Impl::Rust, Impl::Rust, Impl::Rust, true);
}

#[test]
fn t1e_panicking_query_fails_only_its_request() {
    panics::queries();
}

#[test]
fn t1f_panicking_rule_does_not_stop_its_group() {
    panics::rules();
}

#[test]
fn t2_memcached_results_chunks_index_metadata_caches() {
    caches::run();
}

#[test]
fn t3_split_and_merge_compaction_cross_engine() {
    compaction::run();
}

#[test]
fn t4_kafka_strong_consistency_zone_aware_mixed_ingesters_runtime_overrides() {
    kafka::run();
}
