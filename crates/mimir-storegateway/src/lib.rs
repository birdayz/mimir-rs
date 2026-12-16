#![allow(clippy::arc_with_non_send_sync)]
#![allow(clippy::type_complexity)]
//! Mimir Store Gateway.
//!
//! Ported from github.com/grafana/mimir/pkg/storegateway/.

pub mod bucket;
pub mod bucket_chunk_reader;
pub mod bucket_index_metadata;
pub mod bucket_index_postings;
pub mod bucket_index_reader;
pub mod bucket_search;
pub mod bucket_sync;
pub mod caches;
pub mod bucket_store_metrics;
pub mod bucket_stores;
pub mod dynamic_replication;
pub mod error;
pub mod gateway;
pub mod gateway_blocks_http;
pub mod gateway_prepare_shutdown_http;
pub mod gateway_ring;
pub mod gateway_ring_http;
pub mod gateway_tenants_http;
pub mod gate_metrics;
pub mod hashcache;
pub mod io;
pub mod limiter;
pub mod metadata_fetcher_filters;
pub mod metadata_fetcher_metrics;
pub mod partitioner;
pub mod postings_codec;
pub(crate) mod runtime;
pub mod series_chunks;
pub mod series_refs;
pub mod series_refs_streaming;
pub(crate) mod series_sink;
pub mod sharding_strategy;
pub mod snappy_gob_codec;
pub mod stats;
pub mod summary;

pub(crate) fn must<T, E: std::fmt::Display>(result: Result<T, E>, context: &str) -> T {
    match result {
        Ok(value) => value,
        Err(err) => panic!("{context}: {err}"),
    }
}
