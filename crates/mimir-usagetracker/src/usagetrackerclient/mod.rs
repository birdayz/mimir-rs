//! Distributor-side client for the usage tracker service.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/usagetrackerclient

pub mod client;
pub mod grpc_client_pool;

pub use client::{
    ClientConfig, Config, UsageTrackerClient, UsageTrackerRejectionObserver, UserSeries,
    DEFAULT_BATCH_DELAY, DEFAULT_MAX_BATCH_SERIES, DEFAULT_REQUESTS_HEDGING_DELAY,
    DEFAULT_REUSABLE_WORKERS, DEFAULT_SYNC_BATCH_DELAY, DEFAULT_TRACK_SERIES_BATCH_TIMEOUT,
    DEFAULT_USERS_CLOSE_TO_LIMIT_POLL_INTERVAL,
};
pub use grpc_client_pool::{
    grpc_client_settings, new_usage_tracker_client_pool, ChannelClientFactory, FnClientFactory,
    GrpcClientPool, UsageTrackerClientFactory, UsageTrackerRpcClient,
};
