//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_stores.go

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_common::terminating_stream::{TerminalSlot, TerminatingReceiverStream};
use mimir_proto::storepb::label_matcher::Type as WireMatchType;
use mimir_proto::storepb::{
    LabelMatcher, LabelNamesRequest, LabelNamesResponse, LabelValuesRequest, LabelValuesResponse,
};

/// Text of a Go `httpgrpc.Error(http.StatusUnprocessableEntity, msg)` rendered by `err.Error()`.
pub const LIMIT_ERROR_STATUS_PREFIX: &str = "rpc error: code = Code(422) desc = ";
pub const ERR_CONTEXT_CANCELED: &str = "context canceled";
const INVALID_ARGUMENT_MARKER: &str = "\u{0}invalid-argument\u{0}";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreGatewayErrorCode {
    InvalidArgument,
    Canceled,
    Unavailable,
    Internal,
}

/// Coarse classification of store-gateway errors.
///
/// Only the concurrency-gate timeout (Go `errGateTimeout`, cause INSTANCE_LIMIT) is
/// `Unavailable`. Per-query limit errors are HTTP 422 on the Series path, which a
/// `tonic::Code` cannot express: use [`map_series_error`] / [`map_label_error`] to
/// build the exact Go status.
pub fn classify_store_gateway_error(err: &str) -> StoreGatewayErrorCode {
    if is_invalid_argument_error(err) {
        return StoreGatewayErrorCode::InvalidArgument;
    }
    if is_gate_timeout_error(err) {
        return StoreGatewayErrorCode::Unavailable;
    }
    if err.contains(ERR_CONTEXT_CANCELED) {
        return StoreGatewayErrorCode::Canceled;
    }
    StoreGatewayErrorCode::Internal
}

fn is_invalid_argument_error(err: &str) -> bool {
    err.starts_with(INVALID_ARGUMENT_MARKER)
        || err.starts_with("unrecognized label matcher type ")
        || err.starts_with("parse query sharding label:")
        || err.starts_with("translate request labels matchers:")
        || err.starts_with("translate request hints labels matchers:")
}

fn strip_invalid_argument_marker(err: &str) -> &str {
    err.strip_prefix(INVALID_ARGUMENT_MARKER).unwrap_or(err)
}

/// Marks a request-validation error as `codes.InvalidArgument` while keeping Go's raw text.
pub fn invalid_argument_error(msg: impl std::fmt::Display) -> String {
    format!("{INVALID_ARGUMENT_MARKER}{msg}")
}

/// Go `errors.As(err, &errGateTimeout)`: the gate timeout may be wrapped
/// (e.g. "failed to wait for turn: ...").
pub fn is_gate_timeout_error(err: &str) -> bool {
    err.contains(ERR_GATE_TIMEOUT)
}

/// Go: limiter errors are `httpgrpc.Error(422, ...)`.
pub fn is_limiter_error(err: &str) -> bool {
    err.contains(LIMIT_ERROR_STATUS_PREFIX)
}

fn status_with_raw_code(code: i32, tonic_code: tonic::Code, message: String) -> tonic::Status {
    use prost::Message as _;
    let rpc_status = mimir_proto::google_rpc::Status {
        code,
        message: message.clone(),
        details: Vec::new(),
    };
    let mut status =
        tonic::Status::with_details(tonic_code, message, rpc_status.encode_to_vec().into());
    if let Ok(val) = tonic::metadata::MetadataValue::try_from(code.to_string()) {
        status
            .metadata_mut()
            .insert("x-mimir-httpgrpc-raw-code", val);
    }
    status
}

/// Go `mapSeriesError` (bucket.go) applied to a Series failure.
///
/// - Gate timeout: `Unavailable` + `ErrorDetails{Cause: INSTANCE_LIMIT}`, message of the
///   unwrapped static error.
/// - Per-query limits: `status.Error(422, err.Error())`. The raw 422 is carried in
///   `grpc-status-details-bin` and `x-mimir-httpgrpc-raw-code`, which the gRPC status
///   rewrite layer turns into `grpc-status: 422`.
/// - Canceled context: `Canceled`; everything else `Internal`.
pub fn map_series_error(err: &str) -> tonic::Status {
    if is_invalid_argument_error(err) {
        return tonic::Status::invalid_argument(strip_invalid_argument_marker(err));
    }
    if is_gate_timeout_error(err) {
        let details = mimir_proto::cortexpb::ErrorDetails {
            cause: mimir_proto::cortexpb::ErrorCause::InstanceLimit as i32,
            ..Default::default()
        };
        return mimir_proto::grpcutilpb::status_with_cortex_error_details(
            tonic::Code::Unavailable,
            ERR_GATE_TIMEOUT,
            &details,
        );
    }
    if is_limiter_error(err) {
        return status_with_raw_code(422, tonic::Code::Unknown, err.to_string());
    }
    if err.contains(ERR_CONTEXT_CANCELED) {
        return tonic::Status::cancelled(err);
    }
    tonic::Status::internal(err)
}

/// Go LabelNames/LabelValues error mapping (bucket.go): InvalidArgument for request
/// translation, Canceled for a canceled context, Internal for everything else
/// (including per-query limit errors).
pub fn map_label_error(err: &str) -> tonic::Status {
    if is_invalid_argument_error(err) {
        return tonic::Status::invalid_argument(strip_invalid_argument_marker(err));
    }
    if err.contains(ERR_CONTEXT_CANCELED) {
        return tonic::Status::cancelled(err);
    }
    tonic::Status::internal(err)
}

/// Validates LabelNames/LabelValues matchers like Go: both prefixed and InvalidArgument.
pub fn validate_request_matchers(
    matchers: &[LabelMatcher],
    hints: Option<&[LabelMatcher]>,
) -> Result<(), String> {
    matchers_to_tsdb(matchers)
        .map_err(|err| format!("translate request labels matchers: {err}"))?;
    if let Some(hints) = hints {
        matchers_to_tsdb(hints)
            .map_err(|err| format!("translate request hints labels matchers: {err}"))?;
    }
    Ok(())
}

/// Validates Series matchers like Go `BucketStore.Series`: the request matchers error is
/// returned verbatim (InvalidArgument), hints are prefixed.
pub fn validate_series_request_matchers(
    matchers: &[LabelMatcher],
    hints: Option<&[LabelMatcher]>,
) -> Result<(), String> {
    let parsed = matchers_to_tsdb(matchers).map_err(invalid_argument_error)?;
    mimir_storage::sharding::remove_shard_from_matchers(&parsed)
        .map_err(|err| invalid_argument_error(format!("parse query sharding label: {err}")))?;
    if let Some(hints) = hints {
        matchers_to_tsdb(hints)
            .map_err(|err| format!("translate request hints labels matchers: {err}"))?;
    }
    Ok(())
}
use mimir_ring::kv::Registerer;
use mimir_storage::tsdb_blocks::bucketindex::Index;
use mimir_tsdb::matcher::{LabelMatcher as TsdbMatcher, MatchType};
use prometheus::{Counter, Gauge, Histogram, HistogramOpts, Opts, Registry};
use ulid::Ulid;

use crate::bucket::{BucketStore, BucketStoreStats};
use crate::bucket_index_metadata::{
    BucketIndexBlockMetadataFetcher, BucketIndexBlockMetadataFetcherMetrics, BucketIndexLoader,
};
use crate::metadata_fetcher_filters::{IgnoreDeletionMarkFilter, MinTimeMetaFilter};
use crate::metadata_fetcher_metrics::MetadataFetcherMetrics;
use crate::sharding_strategy::ShardingMetadataFilter;
use crate::sharding_strategy::ShardingStrategy;

pub const GRPC_CONTEXT_METADATA_TENANT_ID: &str = "__org_id__";
const SERIES_STREAM_BUFFER: usize = 4;

/// Blocks on a full response channel but gives up as soon as the store-gateway shuts down, so a
/// client that stopped reading cannot pin block readers and stall `BucketStores::close_all`.
fn send_series_unless_shutdown<T>(
    tx: &tokio::sync::mpsc::Sender<Result<T, tonic::Status>>,
    resp: T,
    shutdown: &std::sync::atomic::AtomicBool,
    notify: &tokio::sync::Notify,
) -> Result<(), ()> {
    futures::executor::block_on(async {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if shutdown.load(std::sync::atomic::Ordering::Acquire) {
            return Err(());
        }
        tokio::select! {
            biased;
            _ = &mut notified => Err(()),
            res = tx.send(Ok(resp)) => res.map_err(|_| ()),
        }
    })
}

pub type SeriesResponseStream = std::pin::Pin<
    Box<
        dyn tokio_stream::Stream<Item = Result<mimir_proto::storepb::SeriesResponse, tonic::Status>>
            + Send
            + 'static,
    >,
>;
/// Series response stream whose messages are already protobuf-encoded `SeriesResponse` frames.
pub type RawSeriesResponseStream = std::pin::Pin<
    Box<dyn tokio_stream::Stream<Item = Result<bytes::Bytes, tonic::Status>> + Send + 'static>,
>;
pub const GRPC_CONTEXT_METADATA_BUCKET_INDEX_UPDATED_AT: &str = "__bktidx_updated_at__";
pub const ERR_BUCKET_STORE_NOT_FOUND: &str = "bucket store not found";
pub const ERR_GATE_TIMEOUT: &str = "timeout waiting for concurrency gate";

pub fn matchers_to_tsdb(matchers: &[LabelMatcher]) -> Result<Vec<TsdbMatcher>, String> {
    matchers
        .iter()
        .map(|m| {
            let ty = match WireMatchType::try_from(m.r#type) {
                Ok(WireMatchType::LabelMatcher_EQ) => MatchType::Equal,
                Ok(WireMatchType::LabelMatcher_NEQ) => MatchType::NotEqual,
                Ok(WireMatchType::LabelMatcher_RE) => MatchType::RegexMatch,
                Ok(WireMatchType::LabelMatcher_NRE) => MatchType::RegexNotMatch,
                Err(_) => return Err(format!("unrecognized label matcher type {}", m.r#type)),
            };
            TsdbMatcher::new(ty, m.name.clone(), m.value.clone()).map_err(|e| e.to_string())
        })
        .collect()
}

#[derive(Clone, Debug, Default)]
pub struct AllowList {
    enabled: HashSet<String>,
    disabled: HashSet<String>,
}

impl AllowList {
    pub fn new(enabled: &[String], disabled: &[String]) -> Self {
        Self {
            enabled: enabled.iter().cloned().collect(),
            disabled: disabled.iter().cloned().collect(),
        }
    }

    pub fn is_allowed(&self, user: &str) -> bool {
        if self.disabled.contains(user) {
            return false;
        }
        self.enabled.is_empty() || self.enabled.contains(user)
    }
}

/// Go `gate.Gate`. `start_until` is `Start(ctx)` with the context deadline.
pub trait Gate: Send + Sync {
    fn start(&self) -> Result<(), String>;
    fn done(&self);

    fn start_until(&self, deadline: Option<Instant>) -> Result<(), String> {
        let _ = deadline;
        self.start()
    }

    /// Go `gate.Start(ctx)` with a cancelable context: waits for a slot until `deadline`,
    /// returning `ERR_CONTEXT_CANCELED` as soon as `is_canceled` turns true.
    fn start_with_cancel(
        &self,
        deadline: Option<Instant>,
        is_canceled: &dyn Fn() -> bool,
    ) -> Result<(), String> {
        const POLL: Duration = Duration::from_millis(25);
        loop {
            if is_canceled() {
                return Err(ERR_CONTEXT_CANCELED.to_string());
            }
            let now = Instant::now();
            let slice = match deadline {
                Some(d) if d <= now => {
                    return Err(crate::gate_metrics::ERR_CONTEXT_DEADLINE_EXCEEDED.to_string())
                }
                Some(d) => (now + POLL).min(d),
                None => now + POLL,
            };
            match self.start_until(Some(slice)) {
                Ok(()) => return Ok(()),
                Err(err) if err == crate::gate_metrics::ERR_CONTEXT_DEADLINE_EXCEEDED => {
                    continue;
                }
                Err(err) => return Err(err),
            }
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct NopGate;

impl Gate for NopGate {
    fn start(&self) -> Result<(), String> {
        Ok(())
    }
    fn done(&self) {}
}

/// Go `timeoutGate` (bucket_stores.go): returns `errGateTimeout` only when the delegate
/// failed because this gate's own deadline expired.
#[derive(Clone, Debug)]
pub struct TimeoutGate<G: Gate> {
    pub delegate: G,
    pub timeout: Duration,
}

impl<G: Gate> Gate for TimeoutGate<G> {
    fn start(&self) -> Result<(), String> {
        self.start_until(None)
    }

    fn start_until(&self, deadline: Option<Instant>) -> Result<(), String> {
        if self.timeout.is_zero() {
            return self.delegate.start_until(deadline);
        }
        let own = Instant::now() + self.timeout;
        let effective = match deadline {
            Some(d) if d < own => d,
            _ => own,
        };
        let result = self.delegate.start_until(Some(effective));
        if result.is_err() && effective == own && Instant::now() >= own {
            return Err(ERR_GATE_TIMEOUT.to_string());
        }
        result
    }

    fn start_with_cancel(
        &self,
        deadline: Option<Instant>,
        is_canceled: &dyn Fn() -> bool,
    ) -> Result<(), String> {
        if self.timeout.is_zero() {
            return self.delegate.start_with_cancel(deadline, is_canceled);
        }
        let own = Instant::now() + self.timeout;
        let effective = match deadline {
            Some(d) if d < own => d,
            _ => own,
        };
        let result = self
            .delegate
            .start_with_cancel(Some(effective), is_canceled);
        if result.is_err() && effective == own && Instant::now() >= own {
            return Err(ERR_GATE_TIMEOUT.to_string());
        }
        result
    }

    fn done(&self) {
        self.delegate.done();
    }
}

/// Go `indexheader.NewReaderPool(..., s.lazyLoadingGate, ...)`: lazy index-header loads
/// wait on the store-gateway's instrumented `lazyLoadingGate`.
pub struct LazyLoadingGateDelegate(pub Arc<dyn Gate>);

struct GateSlot(Arc<dyn Gate>);

impl Drop for GateSlot {
    fn drop(&mut self) {
        self.0.done();
    }
}

#[async_trait::async_trait]
impl mimir_storage::indexheader::lazy_binary_reader::LazyGateDelegate for LazyLoadingGateDelegate {
    async fn acquire(
        &self,
    ) -> Result<Box<dyn Send + Sync>, mimir_storage::indexheader::IndexHeaderError> {
        use mimir_storage::indexheader::IndexHeaderError;
        let gate = Arc::clone(&self.0);
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::task::spawn_blocking(move || {
            let result = gate.start().map(|()| GateSlot(Arc::clone(&gate)));
            // A caller that stopped waiting never receives its slot; dropping it releases it.
            let _ = tx.send(result);
        });
        match rx.await {
            Ok(Ok(slot)) => Ok(Box::new(slot)),
            Ok(Err(err)) if is_gate_timeout_error(&err) => Err(IndexHeaderError::GateTimeout),
            Ok(Err(err)) => Err(IndexHeaderError::Other(err)),
            Err(err) => Err(IndexHeaderError::Other(err.to_string())),
        }
    }
}

/// The reader-pool gate for `lazy_loading_gate`; a concurrency of 0 is Go's noop gate.
pub fn lazy_loading_reader_gate(
    lazy_loading_gate: &Arc<dyn Gate>,
    concurrency: i64,
) -> mimir_storage::indexheader::LazyLoadingGate {
    if concurrency <= 0 {
        return mimir_storage::indexheader::LazyLoadingGate::noop();
    }
    mimir_storage::indexheader::LazyLoadingGate::with_delegate(Arc::new(LazyLoadingGateDelegate(
        Arc::clone(lazy_loading_gate),
    )))
}

pub struct BucketStoresMetrics {
    pub sync_times: Histogram,
    pub sync_last_success: Gauge,
    pub tenants_discovered: Gauge,
    pub tenants_synced: Gauge,
    pub blocks_loaded: Gauge,
    pub blocks_loaded_size_bytes: prometheus::GaugeVec,
    pub fetcher_metrics: Arc<BucketIndexBlockMetadataFetcherMetrics>,
    pub metadata_fetcher_metrics: Arc<MetadataFetcherMetrics>,
}

impl BucketStoresMetrics {
    pub fn new(
        registry: Option<&Registry>,
        bucket_store_metrics: &crate::bucket_store_metrics::BucketStoreMetrics,
    ) -> Self {
        // Go NewStoreGateway passes reg already wrapped with component="store-gateway"
        // (gateway.go). These metrics are already named with the cortex_ prefix.
        let component =
            registry.map(|r| Registerer::new(r).wrap_with([("component", "store-gateway")]));
        let component = component.as_ref();
        let mut out = Self {
            sync_times: Histogram::with_opts(
                HistogramOpts::new(
                    "cortex_bucket_stores_blocks_sync_seconds",
                    "The total time it takes to perform a sync stores",
                )
                .buckets(vec![0.1, 1.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 900.0]),
            )
            .unwrap_or_else(|_| {
                Histogram::with_opts(HistogramOpts::new("sync_times", "sync")).unwrap_or_else(
                    |_| {
                        crate::must(
                            Histogram::with_opts(HistogramOpts::new("sync_times_fallback", "sync")),
                            "sync times fallback",
                        )
                    },
                )
            }),
            sync_last_success: Gauge::with_opts(Opts::new(
                "cortex_bucket_stores_blocks_last_successful_sync_timestamp_seconds",
                "Unix timestamp of the last successful blocks sync.",
            ))
            .unwrap_or_else(|_| {
                Gauge::with_opts(Opts::new("sync_last_success_fallback", "sync")).unwrap_or_else(
                    |_| {
                        crate::must(
                            Gauge::with_opts(Opts::new("sync_last_success_fallback2", "sync")),
                            "sync last success fallback",
                        )
                    },
                )
            }),
            tenants_discovered: Gauge::with_opts(Opts::new(
                "cortex_bucket_stores_tenants_discovered",
                "Number of tenants discovered in the bucket.",
            ))
            .unwrap_or_else(|_| {
                Gauge::with_opts(Opts::new("tenants_discovered_fallback", "tenants"))
                    .unwrap_or_else(|_| {
                        crate::must(
                            Gauge::with_opts(Opts::new("tenants_discovered_fallback2", "tenants")),
                            "tenants discovered fallback",
                        )
                    })
            }),
            tenants_synced: Gauge::with_opts(Opts::new(
                "cortex_bucket_stores_tenants_synced",
                "Number of tenants synced.",
            ))
            .unwrap_or_else(|_| {
                Gauge::with_opts(Opts::new("tenants_synced_fallback", "tenants")).unwrap_or_else(
                    |_| {
                        crate::must(
                            Gauge::with_opts(Opts::new("tenants_synced_fallback2", "tenants")),
                            "tenants synced fallback",
                        )
                    },
                )
            }),
            blocks_loaded: Gauge::with_opts(Opts::new(
                "cortex_bucket_store_blocks_loaded",
                "Number of currently loaded blocks.",
            ))
            .unwrap_or_else(|_| {
                crate::must(
                    Gauge::with_opts(Opts::new("blocks_loaded_fallback", "blocks")),
                    "blocks loaded fallback",
                )
            }),
            blocks_loaded_size_bytes: prometheus::GaugeVec::new(
                Opts::new(
                    "cortex_bucket_store_blocks_loaded_size_bytes",
                    "Size in bytes used by loaded blocks of discovered tenants.",
                ),
                &["user"],
            )
            .unwrap_or_else(|_| {
                crate::must(
                    prometheus::GaugeVec::new(
                        Opts::new("blocks_loaded_size_bytes_fallback", "fallback"),
                        &["user"],
                    ),
                    "blocks loaded size fallback",
                )
            }),
            fetcher_metrics: Arc::new(BucketIndexBlockMetadataFetcherMetrics::new(None)),
            metadata_fetcher_metrics: Arc::new(MetadataFetcherMetrics::new_without_logger()),
        };
        if let Some(reg) = component {
            let _ = reg.register(Box::new(out.sync_times.clone()));
            let _ = reg.register(Box::new(out.sync_last_success.clone()));
            let _ = reg.register(Box::new(out.tenants_discovered.clone()));
            let _ = reg.register(Box::new(out.tenants_synced.clone()));
            let _ = reg.register(Box::new((*out.metadata_fetcher_metrics).clone()));
        }
        out.fetcher_metrics = Arc::new(
            BucketIndexBlockMetadataFetcherMetrics::new_with_bucket_store_metrics(
                None,
                Some(bucket_store_metrics),
            ),
        );
        out
    }
}

/// Go `BucketStores.Collect`: an unchecked collector that reports the total
/// loaded blocks across all tenants and per-tenant block sizes.
struct BucketStoresCollector {
    blocks_loaded: prometheus::core::Desc,
    blocks_loaded_size_bytes: prometheus::core::Desc,
    stores: Arc<parking_lot::RwLock<HashMap<String, Arc<BucketStore>>>>,
}

impl BucketStoresCollector {
    fn new(stores: Arc<parking_lot::RwLock<HashMap<String, Arc<BucketStore>>>>) -> Self {
        let desc = |name: &str, help: &str, labels: &[&str]| {
            crate::must(
                prometheus::core::Desc::new(
                    name.to_string(),
                    help.to_string(),
                    labels.iter().map(|s| s.to_string()).collect(),
                    HashMap::new(),
                ),
                "bucket stores collector desc",
            )
        };
        Self {
            blocks_loaded: desc(
                "cortex_bucket_store_blocks_loaded",
                "Number of currently loaded blocks.",
                &[],
            ),
            blocks_loaded_size_bytes: desc(
                "cortex_bucket_store_blocks_loaded_size_bytes",
                "Size in bytes used by loaded blocks of discovered tenants.",
                &["user"],
            ),
            stores,
        }
    }
}

impl prometheus::core::Collector for BucketStoresCollector {
    fn desc(&self) -> Vec<&prometheus::core::Desc> {
        vec![&self.blocks_loaded, &self.blocks_loaded_size_bytes]
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let stores = self.stores.read();
        let mut loaded_total = 0usize;
        let mut sizes = Vec::with_capacity(stores.len());
        for (user, store) in stores.iter() {
            let stats = store.stats();
            loaded_total += stats.blocks_loaded_total;
            sizes.push((user.clone(), stats.blocks_loaded_size_bytes));
        }
        let mut out = Vec::with_capacity(2);
        out.push(crate::metadata_fetcher_metrics::metric_family(
            "cortex_bucket_store_blocks_loaded",
            "Number of currently loaded blocks.",
            prometheus::proto::MetricType::GAUGE,
            vec![crate::metadata_fetcher_metrics::single_metric(
                &[],
                prometheus::proto::MetricType::GAUGE,
                loaded_total as f64,
            )],
        ));
        out.push(crate::metadata_fetcher_metrics::metric_family(
            "cortex_bucket_store_blocks_loaded_size_bytes",
            "Size in bytes used by loaded blocks of discovered tenants.",
            prometheus::proto::MetricType::GAUGE,
            sizes
                .iter()
                .map(|(user, size)| {
                    crate::metadata_fetcher_metrics::single_metric(
                        &[("user", user.as_str())],
                        prometheus::proto::MetricType::GAUGE,
                        *size as f64,
                    )
                })
                .collect(),
        ));
        out
    }
}

pub struct BucketStores {
    pub bucket: mimir_storage::BucketClient,
    pub stores: Arc<parking_lot::RwLock<HashMap<String, Arc<BucketStore>>>>,
    pub allowed_tenants: AllowList,
    pub sharding_strategy: Arc<dyn ShardingStrategy>,
    pub metrics: BucketStoresMetrics,
    /// Shared by all per-tenant bucket stores (Go `BucketStores.bucketStoreMetrics`).
    pub bucket_store_metrics: Arc<crate::bucket_store_metrics::BucketStoreMetrics>,
    pub index_cache: Arc<dyn mimir_storage::tsdb_blocks::indexcache::IndexCache>,
    pub sync_dir: String,
    pub tenant_sync_concurrency: usize,
    pub max_concurrent: usize,
    pub max_concurrent_queue_timeout: Duration,
    pub index_header_lazy_loading_concurrency: i64,
    pub index_header_lazy_loading_queue_timeout: Duration,
    pub partition_max_gap_chunks: u64,
    pub partition_max_gap_series: u64,
    pub partition_max_gap_postings: u64,
    pub partitioners: Arc<crate::partitioner::BlockPartitioners>,
    pub sync_backoff_min: Duration,
    pub sync_backoff_max: Duration,
    pub sync_backoff_retries: usize,
    /// Go `IndexHeader.EagerLoadingPersistInterval`.
    pub eager_loading_persist_interval: Duration,
    pub bucket_store_config: mimir_config::BucketStoreConfig,
    pub series_hash_cache: Arc<crate::hashcache::SeriesHashCache>,
    pub registry: Option<prometheus::Registry>,
    pub query_gate: Arc<dyn Gate>,
    pub lazy_loading_gate: Arc<dyn Gate>,
    /// Shared by every tenant's index-header reader pool, so lazy loading is limited per
    /// store-gateway (Go shares one lazyLoadingGate across all BucketStores).
    pub lazy_loading_reader_gate: mimir_storage::indexheader::LazyLoadingGate,
    pub partitioner_metrics: crate::partitioner::BlockPartitionersMetrics,
    /// Go `NewStoreCachingBucket`; `None` when no bucket cache is configured.
    pub caching_bucket:
        Option<mimir_storage::tsdb_blocks::bucketcache::caching_bucket::CachingBucket>,
    /// Go `NewBucketStores(cfg, cacheBucketID, ...)`: prefix of the caching-bucket keys.
    pub cache_bucket_id: String,
    pub limits: Arc<mimir_config::Overrides>,
    sync_lock: parking_lot::Mutex<()>,
    /// Set when the store-gateway stops: in-flight `Series` requests are canceled.
    pub shutdown: Arc<std::sync::atomic::AtomicBool>,
    /// Wakes `Series` producers blocked on a full response channel; see [`Self::signal_shutdown`].
    shutdown_notify: Arc<tokio::sync::Notify>,
}

impl BucketStores {
    pub fn new(bucket: mimir_storage::BucketClient) -> Self {
        Self::with_registry(bucket, None)
    }

    pub fn with_registry(bucket: mimir_storage::BucketClient, registry: Option<&Registry>) -> Self {
        Self::with_limits(
            Self::with_registry_inner(bucket, registry),
            Arc::new(mimir_config::Overrides::new(
                mimir_config::LimitsConfig::default(),
            )),
        )
    }

    fn with_registry_inner(
        bucket: mimir_storage::BucketClient,
        registry: Option<&Registry>,
    ) -> Self {
        let bucket_store_metrics = Arc::new(crate::bucket_store_metrics::BucketStoreMetrics::new(
            registry,
        ));
        let metrics = BucketStoresMetrics::new(registry, &bucket_store_metrics);
        let defaults = mimir_config::BucketStoreConfig::default();
        let max_concurrent = defaults.max_concurrent.max(0) as usize;
        let max_concurrent_queue_timeout = defaults
            .max_concurrent_queue_timeout
            .as_std()
            .unwrap_or_default();
        // Gates are only instrumented once the bucket-store config is applied, so the
        // registered gauges always describe the gates actually in use.
        let query_gate = crate::gate_metrics::instrumented_gate(
            None,
            "query",
            max_concurrent,
            max_concurrent_queue_timeout,
        );
        let lazy_loading_gate = crate::gate_metrics::lazy_loading_gate(
            None,
            defaults.index_header.lazy_loading_concurrency.max(0) as usize,
            defaults
                .index_header
                .lazy_loading_concurrency_queue_timeout
                .as_std()
                .unwrap_or_default(),
        );
        let lazy_loading_reader_gate = lazy_loading_reader_gate(
            &lazy_loading_gate,
            defaults.index_header.lazy_loading_concurrency,
        );
        let component =
            registry.map(|r| Registerer::new(r).wrap_with([("component", "store-gateway")]));
        let partitioner_metrics =
            crate::partitioner::BlockPartitionersMetrics::new(component.as_ref());
        let max_gap_bytes_chunks = if defaults.partitioner_max_gap_bytes_chunks > 0 {
            defaults.partitioner_max_gap_bytes_chunks
        } else {
            defaults.partitioner_max_gap_bytes
        };
        let partitioners = Arc::new(crate::partitioner::new_gap_based_partitioners_with_metrics(
            max_gap_bytes_chunks,
            defaults.partitioner_max_gap_bytes,
            defaults.partitioner_max_gap_bytes,
            &partitioner_metrics,
        ));
        let stores = Arc::new(parking_lot::RwLock::new(HashMap::new()));
        if let Some(reg) = registry {
            let reg = Registerer::new(reg).wrap_with([("component", "store-gateway")]);
            let _ = reg.register(Box::new(BucketStoresCollector::new(Arc::clone(&stores))));
        }
        Self {
            bucket,
            stores,
            allowed_tenants: AllowList::default(),
            sharding_strategy: Arc::new(NopShardingStrategy),
            metrics,
            index_cache: crate::bucket::new_in_memory_index_cache(),
            sync_dir: String::new(),
            tenant_sync_concurrency: defaults.tenant_sync_concurrency.max(1) as usize,
            max_concurrent,
            max_concurrent_queue_timeout,
            index_header_lazy_loading_concurrency: defaults.index_header.lazy_loading_concurrency,
            index_header_lazy_loading_queue_timeout: defaults
                .index_header
                .lazy_loading_concurrency_queue_timeout
                .as_std()
                .unwrap_or_default(),
            partition_max_gap_chunks: max_gap_bytes_chunks,
            partition_max_gap_series: defaults.partitioner_max_gap_bytes,
            partition_max_gap_postings: defaults.partitioner_max_gap_bytes,
            partitioners,
            partitioner_metrics,
            lazy_loading_reader_gate,
            caching_bucket: None,
            cache_bucket_id: String::new(),
            sync_lock: parking_lot::Mutex::new(()),
            shutdown: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            shutdown_notify: Arc::new(tokio::sync::Notify::new()),
            bucket_store_metrics,
            sync_backoff_min: Duration::from_secs(1),
            sync_backoff_max: Duration::from_secs(10),
            sync_backoff_retries: 3,
            eager_loading_persist_interval: Duration::from_secs(60),
            series_hash_cache: Arc::new(crate::hashcache::SeriesHashCache::new(
                defaults.series_hash_cache_max_size_bytes,
            )),
            bucket_store_config: defaults,
            registry: registry.cloned(),
            query_gate,
            lazy_loading_gate,
            limits: Arc::new(mimir_config::Overrides::new(
                mimir_config::LimitsConfig::default(),
            )),
        }
    }

    /// Go NewBucketStores: gates, partitioners and caches are all built from the
    /// bucket-store config. Fails like Go when a configured cache cannot be created.
    pub fn with_cache_bucket_id(mut self, cache_bucket_id: impl Into<String>) -> Self {
        self.cache_bucket_id = cache_bucket_id.into();
        self
    }

    pub fn try_with_bucket_store_config(
        mut self,
        cfg: mimir_config::BucketStoreConfig,
    ) -> Result<Self, String> {
        self.tenant_sync_concurrency = cfg.tenant_sync_concurrency.max(1) as usize;
        self.max_concurrent = cfg.max_concurrent.max(0) as usize;
        self.max_concurrent_queue_timeout = cfg
            .max_concurrent_queue_timeout
            .as_std()
            .unwrap_or_default();
        self.index_header_lazy_loading_concurrency = cfg.index_header.lazy_loading_concurrency;
        self.index_header_lazy_loading_queue_timeout = cfg
            .index_header
            .lazy_loading_concurrency_queue_timeout
            .as_std()
            .unwrap_or_default();
        let registry = self.registry.clone();
        self.query_gate = crate::gate_metrics::instrumented_gate(
            registry.as_ref(),
            "query",
            self.max_concurrent,
            self.max_concurrent_queue_timeout,
        );
        self.lazy_loading_gate = crate::gate_metrics::lazy_loading_gate(
            registry.as_ref(),
            self.index_header_lazy_loading_concurrency.max(0) as usize,
            self.index_header_lazy_loading_queue_timeout,
        );
        self.lazy_loading_reader_gate = lazy_loading_reader_gate(
            &self.lazy_loading_gate,
            self.index_header_lazy_loading_concurrency,
        );
        let max_gap_bytes_chunks = if cfg.partitioner_max_gap_bytes_chunks > 0 {
            cfg.partitioner_max_gap_bytes_chunks
        } else {
            cfg.partitioner_max_gap_bytes
        };
        self.partition_max_gap_chunks = max_gap_bytes_chunks;
        self.partition_max_gap_series = cfg.partitioner_max_gap_bytes;
        self.partition_max_gap_postings = cfg.partitioner_max_gap_bytes;
        self.partitioners = Arc::new(crate::partitioner::new_gap_based_partitioners_with_metrics(
            max_gap_bytes_chunks,
            cfg.partitioner_max_gap_bytes,
            cfg.partitioner_max_gap_bytes,
            &self.partitioner_metrics,
        ));
        let cache_registries = crate::caches::CacheRegistries::new()?;
        self.index_cache = crate::caches::new_index_cache(&cfg.index_cache, &cache_registries)?;
        self.caching_bucket = crate::caches::new_store_caching_bucket(
            &self.bucket,
            &self.cache_bucket_id,
            &cfg,
            &cache_registries,
        )?;
        cache_registries.register(registry.as_ref())?;
        self.series_hash_cache = Arc::new(crate::hashcache::SeriesHashCache::new(
            cfg.series_hash_cache_max_size_bytes,
        ));
        self.bucket_store_config = cfg;
        Ok(self)
    }

    /// Infallible variant of [`Self::try_with_bucket_store_config`] for callers that only use
    /// the in-memory index cache and no remote caches.
    pub fn with_bucket_store_config(self, cfg: mimir_config::BucketStoreConfig) -> Self {
        match self.try_with_bucket_store_config(cfg) {
            Ok(stores) => stores,
            Err(err) => panic!("invalid bucket store config: {err}"),
        }
    }

    fn index_header_config(&self) -> mimir_storage::indexheader::Config {
        index_header_config_from(&self.bucket_store_config)
    }
}

fn index_header_config_from(
    bucket_store: &mimir_config::BucketStoreConfig,
) -> mimir_storage::indexheader::Config {
    {
        let cfg = &bucket_store.index_header;
        mimir_storage::indexheader::Config {
            max_idle_file_handles: usize::try_from(cfg.max_idle_file_handles).unwrap_or(usize::MAX),
            lazy_loading_enabled: cfg.lazy_loading_enabled,
            lazy_loading_idle_timeout: cfg.lazy_loading_idle_timeout.as_std().unwrap_or_default(),
            lazy_loading_concurrency: cfg.lazy_loading_concurrency.max(0) as i32,
            lazy_loading_concurrency_queue_timeout: cfg
                .lazy_loading_concurrency_queue_timeout
                .as_std()
                .unwrap_or_default(),
            eager_loading_persist_interval: Duration::from_secs(60),
            verify_on_load: cfg.verify_on_load,
            version: cfg.version.max(1) as i32,
        }
    }
}

impl BucketStores {
    pub fn with_sharding_strategy(mut self, strategy: Arc<dyn ShardingStrategy>) -> Self {
        self.sharding_strategy = strategy;
        self
    }

    /// Go: NewBucketStores receives the validation overrides and builds
    /// per-tenant limiter factories for each BucketStore.
    pub fn with_limits(mut self, limits: Arc<mimir_config::Overrides>) -> Self {
        self.limits = limits;
        self
    }

    pub fn with_allowed_tenants(mut self, allowed: AllowList) -> Self {
        self.allowed_tenants = allowed;
        self
    }

    pub fn with_sync_dir(mut self, dir: impl Into<String>) -> Self {
        self.sync_dir = dir.into();
        self
    }

    pub fn get_store(&self, user_id: &str) -> Option<Arc<BucketStore>> {
        self.stores.read().get(user_id).cloned()
    }

    pub fn close_bucket_store(&self, user_id: &str) -> Result<(), String> {
        let store = self
            .stores
            .write()
            .remove(user_id)
            .ok_or_else(|| ERR_BUCKET_STORE_NOT_FOUND.to_string())?;
        self.metrics
            .metadata_fetcher_metrics
            .remove_user_registry(user_id);
        store.close_all_blocks()
    }

    pub fn sync_dir_for_user(&self, user_id: &str) -> String {
        if self.sync_dir.is_empty() {
            user_id.to_string()
        } else {
            format!("{}/{user_id}", self.sync_dir.trim_end_matches('/'))
        }
    }

    pub fn owned_users(&self) -> Result<Vec<String>, String> {
        let users = self.scan_users()?;
        self.metrics.tenants_discovered.set(users.len() as f64);
        self.sharding_strategy.filter_users(&users)
    }

    /// Go `tsdb.ListUsers(ctx, u.bucket)` over the caching bucket (`tenants-iter` metadata cache).
    pub fn scan_users(&self) -> Result<Vec<String>, String> {
        let bucket = self.bucket.clone();
        let caching = self.caching_bucket.clone();
        let list = async move {
            match caching {
                Some(caching) => caching.iter_dir("").await.map(|entries| {
                    entries
                        .into_iter()
                        .map(|e| e.trim_end_matches('/').to_string())
                        .filter(|u| {
                            !u.is_empty() && !mimir_storage::tsdb_storage::is_user_id_reserved(u)
                        })
                        .collect::<Vec<_>>()
                }),
                None => mimir_storage::tsdb_storage::list_users(&bucket).await,
            }
        };
        let entries = match tokio::runtime::Handle::try_current() {
            Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| handle.block_on(list))
            }
            _ => tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .map_err(|e| e.to_string())?
                .block_on(list),
        }
        .map_err(|e| e.to_string())?;
        Ok(entries
            .into_iter()
            .filter(|u| self.allowed_tenants.is_allowed(u))
            .collect())
    }

    pub fn get_or_create_store(&self, user_id: &str) -> Result<Arc<BucketStore>, String> {
        if let Some(store) = self.get_store(user_id) {
            return Ok(store);
        }
        let mut stores = self.stores.write();
        if let Some(store) = stores.get(user_id).cloned() {
            return Ok(store);
        }
        let user_bucket = self.bucket.for_user(user_id);
        let fetcher_registry = Registry::new();
        let fetcher_metrics = Arc::new(
            BucketIndexBlockMetadataFetcherMetrics::new_with_bucket_store_metrics(
                Some(&fetcher_registry),
                Some(&self.bucket_store_metrics),
            ),
        );
        let loader = Arc::new(match &self.caching_bucket {
            Some(caching) => BucketIndexLoader::new(user_id, caching.clone()),
            None => BucketIndexLoader::new(user_id, self.bucket.clone()),
        });
        let filters: Vec<Arc<dyn crate::metadata_fetcher_filters::MetadataFilter>> = vec![
            Arc::new(ShardingMetadataFilter::new(
                user_id,
                Arc::clone(&self.sharding_strategy),
            )),
            Arc::new(MinTimeMetaFilter::new(
                self.bucket_store_config
                    .ignore_blocks_within
                    .as_std()
                    .unwrap_or_default(),
            )),
            Arc::new(IgnoreDeletionMarkFilter::new(
                user_bucket.clone(),
                self.bucket_store_config
                    .ignore_deletion_mark_delay
                    .as_std()
                    .unwrap_or_default(),
                self.bucket_store_config.meta_sync_concurrency.max(1) as usize,
            )),
        ];
        let fetcher = Arc::new(BucketIndexBlockMetadataFetcher::new(
            user_id,
            Arc::clone(&loader),
            fetcher_metrics,
            filters,
        ));
        let mut index_header_cfg = self.index_header_config();
        index_header_cfg.eager_loading_persist_interval = self.eager_loading_persist_interval;
        let index_reader_pool = mimir_storage::indexheader::ReaderPool::new(
            &index_header_cfg,
            self.lazy_loading_reader_gate.clone(),
            Arc::clone(&self.bucket_store_metrics.index_header_reader_metrics),
        );
        let user_caching_bucket = self.caching_bucket.as_ref().map(|c| c.for_user(user_id));
        let reader: Arc<dyn crate::bucket::BucketReader> = match &user_caching_bucket {
            Some(caching) => Arc::new(crate::bucket::CachingBucketReader::new(caching.clone())),
            None => Arc::new(crate::bucket::BucketClientReader::new(user_bucket.clone())),
        };
        let mut bucket_store = BucketStore::new(
            user_id,
            reader,
            self.sync_dir_for_user(user_id),
            Arc::clone(&self.bucket_store_metrics),
            Default::default(),
        );
        bucket_store.series_hash_cache = Arc::clone(&self.series_hash_cache);
        let limits_for_chunks = Arc::clone(&self.limits);
        let user_for_chunks = user_id.to_string();
        bucket_store.chunks_limiter_factory =
            crate::limiter::new_chunks_limiter_factory(Arc::new(move || {
                limits_for_chunks
                    .for_tenant(&user_for_chunks)
                    .max_fetched_chunks_per_query
                    .max(0) as u64
            }));
        let limits_for_series = Arc::clone(&self.limits);
        let user_for_series = user_id.to_string();
        bucket_store.series_limiter_factory =
            crate::limiter::new_series_limiter_factory(Arc::new(move || {
                limits_for_series
                    .for_tenant(&user_for_series)
                    .max_fetched_series_per_query
                    .max(0) as u64
            }));
        bucket_store.block_sync_concurrency =
            self.bucket_store_config.block_sync_concurrency.max(1) as usize;
        bucket_store.sync_shutdown = Arc::clone(&self.shutdown);
        bucket_store.max_series_per_batch =
            self.bucket_store_config.streaming_series_batch_size.max(1) as usize;
        bucket_store.postings_strategy =
            Arc::new(crate::bucket_index_postings::WorstCaseFetchedDataStrategy {
                posting_list_actual_size_factor: self.bucket_store_config.series_fetch_preference,
            });
        bucket_store.posting_offsets_in_mem_sampling = self
            .bucket_store_config
            .postings_offsets_in_mem_sampling
            .max(1) as usize;
        bucket_store.index_header_cfg = index_header_cfg;
        bucket_store.partition_gaps = (
            if self.bucket_store_config.partitioner_max_gap_bytes_chunks > 0 {
                self.bucket_store_config.partitioner_max_gap_bytes_chunks
            } else {
                self.bucket_store_config.partitioner_max_gap_bytes
            },
            self.bucket_store_config.partitioner_max_gap_bytes,
            self.bucket_store_config.partitioner_max_gap_bytes,
        );
        bucket_store.shared_partitioners = Some(Arc::clone(&self.partitioners));
        bucket_store.index_cache = Arc::clone(&self.index_cache);
        bucket_store.query_gate = Arc::clone(&self.query_gate);
        bucket_store.lazy_loading_gate = Arc::clone(&self.lazy_loading_gate);
        bucket_store.caching_bucket = user_caching_bucket;
        bucket_store.attach_sync_machinery(
            user_bucket,
            fetcher,
            index_reader_pool,
            Arc::clone(&loader),
        );
        let store = Arc::new(bucket_store);
        stores.insert(user_id.to_string(), store.clone());
        self.metrics
            .metadata_fetcher_metrics
            .add_user_registry(user_id, fetcher_registry);
        Ok(store)
    }

    pub fn sync_users_blocks<F>(&self, include_user_ids: &[String], f: F) -> Result<(), String>
    where
        F: Fn(&BucketStore) -> Result<(), String> + Send + Sync,
    {
        self.metrics
            .tenants_synced
            .set(include_user_ids.len() as f64);
        let start = Instant::now();

        let workers = self
            .tenant_sync_concurrency
            .max(1)
            .min(include_user_ids.len().max(1));
        let next_user = AtomicUsize::new(0);
        let first_err = std::sync::Mutex::new(None::<String>);

        let f = &f;
        std::thread::scope(|scope| {
            for _ in 0..workers {
                let next_user = &next_user;
                let first_err = &first_err;
                scope.spawn(move || loop {
                    let index = next_user.fetch_add(1, Ordering::Relaxed);
                    let Some(user_id) = include_user_ids.get(index) else {
                        break;
                    };
                    let result = match self.get_or_create_store(user_id) {
                        Ok(store) => f(&store),
                        Err(err) => Err(err),
                    };
                    if let Err(err) = result {
                        let mut first_err = match first_err.lock() {
                            Ok(guard) => guard,
                            Err(poisoned) => poisoned.into_inner(),
                        };
                        if first_err.is_none() {
                            *first_err = Some(format!(
                                "failed to synchronize TSDB blocks for user {user_id}: {err}"
                            ));
                        }
                    }
                });
            }
        });

        self.metrics
            .sync_times
            .observe(start.elapsed().as_secs_f64());
        let first_err = first_err.into_inner().unwrap_or(None);
        if first_err.is_none() {
            self.metrics.sync_last_success.set(
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs_f64(),
            );
        }
        self.close_bucket_store_and_delete_local_files_for_excluded_tenants(include_user_ids);
        match first_err {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
    pub fn sync_users_blocks_with_retries<F>(&self, f: F) -> Result<(), String>
    where
        F: Fn(&BucketStore) -> Result<(), String> + Send + Sync,
    {
        let mut last_err = None;
        let attempts = self.sync_backoff_retries.max(1);
        for attempt in 0..attempts {
            if attempt > 0 {
                let backoff = self
                    .sync_backoff_min
                    .saturating_mul(1u32 << (attempt - 1).min(31))
                    .min(self.sync_backoff_max);
                std::thread::sleep(backoff);
            }
            match self.owned_users() {
                Ok(users) => match self.sync_users_blocks(&users, &f) {
                    Ok(()) => return Ok(()),
                    Err(err) => last_err = Some(err),
                },
                Err(err) => last_err = Some(format!("list owned users: {err}")),
            }
        }
        last_err.map_or(Ok(()), Err)
    }
    pub fn initial_sync(&self) -> Result<(), String> {
        // Go: BucketStores.initialSync calls os.MkdirAll(cfg.BucketStore.SyncDir).
        if !self.sync_dir.is_empty() {
            std::fs::create_dir_all(&self.sync_dir).map_err(|e| format!("create sync-dir: {e}"))?;
        }
        let _in_flight = self.sync_lock.lock();
        self.sync_users_blocks_with_retries(BucketStore::initial_sync)
    }

    /// Go runs syncs inline in the store-gateway loop, so at most one is ever in flight.
    pub fn sync_blocks(&self) -> Result<(), String> {
        let _in_flight = self.sync_lock.lock();
        self.sync_users_blocks_with_retries(BucketStore::sync_blocks)
    }

    /// Cancels in-flight `Series` requests, including producers blocked sending to a client that
    /// stopped reading, so they release their block pins before the stores are closed.
    pub fn signal_shutdown(&self) {
        self.shutdown
            .store(true, std::sync::atomic::Ordering::Release);
        self.shutdown_notify.notify_waiters();
    }

    /// Go BucketStores.stopping: closes every tenant store and its index-header readers.
    pub fn close_all(&self) -> Result<(), String> {
        self.signal_shutdown();
        let users: Vec<String> = self.stores.read().keys().cloned().collect();
        let mut first_err = None;
        for user in users {
            if let Err(err) = self.close_bucket_store(&user) {
                first_err.get_or_insert(err);
            }
        }
        first_err.map_or(Ok(()), Err)
    }

    pub fn close_bucket_store_and_delete_local_files_for_excluded_tenants(
        &self,
        included_user_ids: &[String],
    ) {
        let included: HashSet<&str> = included_user_ids.iter().map(String::as_str).collect();

        let excluded_loaded: Vec<String> = self
            .stores
            .read()
            .keys()
            .filter(|user| !included.contains(user.as_str()))
            .cloned()
            .collect();
        for user in excluded_loaded {
            let _ = self.close_bucket_store(&user);
        }

        let Ok(entries) = std::fs::read_dir(&self.sync_dir) else {
            return;
        };
        for entry in entries.flatten() {
            if !entry.file_type().is_ok_and(|t| t.is_dir()) {
                continue;
            }
            let user = entry.file_name().to_string_lossy().to_string();
            if included.contains(user.as_str()) {
                continue;
            }
            let _ = self.close_bucket_store(&user);
            let _ = std::fs::remove_dir_all(entry.path());
        }
    }
    pub fn label_names(
        &self,
        user_id: &str,
        req: &LabelNamesRequest,
    ) -> Result<LabelNamesResponse, String> {
        self.label_names_with_metadata(user_id, req, &[])
    }

    pub fn label_names_with_metadata(
        &self,
        user_id: &str,
        req: &LabelNamesRequest,
        request_updated_at_values: &[String],
    ) -> Result<LabelNamesResponse, String> {
        let Some(store) = self.get_store(user_id) else {
            return Ok(LabelNamesResponse {
                names: Vec::new(),
                warnings: Vec::new(),
                response_hints: None,
            });
        };
        store.label_names_with_metadata(req, request_updated_at_values)
    }

    pub fn label_values(
        &self,
        user_id: &str,
        req: &LabelValuesRequest,
    ) -> Result<LabelValuesResponse, String> {
        self.label_values_with_metadata(user_id, req, &[])
    }

    pub fn label_values_with_metadata(
        &self,
        user_id: &str,
        req: &LabelValuesRequest,
        request_updated_at_values: &[String],
    ) -> Result<LabelValuesResponse, String> {
        let Some(store) = self.get_store(user_id) else {
            return Ok(LabelValuesResponse {
                values: Vec::new(),
                warnings: Vec::new(),
                response_hints: None,
            });
        };
        store.label_values_with_metadata(req, request_updated_at_values)
    }

    pub fn series(
        &self,
        user_id: &str,
        req: &mimir_proto::storepb::SeriesRequest,
    ) -> Result<Vec<mimir_proto::storepb::SeriesResponse>, String> {
        let Some(store) = self.get_store(user_id) else {
            return Ok(Vec::new());
        };
        store.series(req)
    }

    /// Go `BucketStores.Series` as a gRPC response stream: messages are produced by a
    /// blocking worker and handed over through a bounded channel, so memory stays bounded
    /// by one batch and errors are mapped exactly like Go `mapSeriesError`.
    pub fn series_stream(
        &self,
        user_id: &str,
        req: mimir_proto::storepb::SeriesRequest,
    ) -> SeriesResponseStream {
        self.series_stream_with_metadata(user_id, req, &[])
    }

    pub fn series_stream_with_metadata(
        &self,
        user_id: &str,
        req: mimir_proto::storepb::SeriesRequest,
        request_updated_at_values: &[String],
    ) -> SeriesResponseStream {
        self.series_stream_with(
            user_id,
            req,
            request_updated_at_values,
            |store, req, send, is_canceled, updated_at| {
                store.series_with_sink_cancelable_and_metadata(req, send, is_canceled, updated_at)
            },
        )
    }

    /// `series_stream` yielding pre-encoded `SeriesResponse` frames, byte-identical to the
    /// protobuf encoding of the struct stream's messages.
    pub fn series_stream_raw(
        &self,
        user_id: &str,
        req: mimir_proto::storepb::SeriesRequest,
    ) -> RawSeriesResponseStream {
        self.series_stream_raw_with_metadata(user_id, req, &[])
    }

    pub fn series_stream_raw_with_metadata(
        &self,
        user_id: &str,
        req: mimir_proto::storepb::SeriesRequest,
        request_updated_at_values: &[String],
    ) -> RawSeriesResponseStream {
        self.series_stream_with(
            user_id,
            req,
            request_updated_at_values,
            |store, req, send, is_canceled, updated_at| {
                store.series_with_raw_sink_cancelable_and_metadata(
                    req,
                    send,
                    is_canceled,
                    updated_at,
                )
            },
        )
    }

    fn series_stream_with<T, F>(
        &self,
        user_id: &str,
        req: mimir_proto::storepb::SeriesRequest,
        request_updated_at_values: &[String],
        run_store: F,
    ) -> std::pin::Pin<
        Box<dyn tokio_stream::Stream<Item = Result<T, tonic::Status>> + Send + 'static>,
    >
    where
        T: Send + 'static,
        F: Fn(
                &BucketStore,
                &mimir_proto::storepb::SeriesRequest,
                &mut dyn FnMut(T) -> Result<(), String>,
                &crate::bucket::CancelFn,
                &[String],
            ) -> Result<(), String>
            + Send
            + Sync
            + 'static,
    {
        let (tx, rx) = tokio::sync::mpsc::channel(SERIES_STREAM_BUFFER);
        let terminal = TerminalSlot::default();
        let stream = TerminatingReceiverStream::new(rx, Arc::clone(&terminal));
        // Go: a tenant without a bucket store answers with an empty stream before any
        // request validation.
        let Some(store) = self.get_store(user_id) else {
            return Box::pin(stream);
        };
        if let Err(err) = validate_series_request_matchers(
            &req.matchers,
            req.request_hints
                .as_ref()
                .map(|h| h.block_matchers.as_slice()),
        ) {
            *terminal.lock() = Some(map_series_error(&err));
            return Box::pin(stream);
        }
        let shutdown = Arc::clone(&self.shutdown);
        let shutdown_notify = Arc::clone(&self.shutdown_notify);
        let request_updated_at_values = request_updated_at_values.to_vec();
        let run = move || {
            let result = run_store(
                &store,
                &req,
                &mut |resp| {
                    send_series_unless_shutdown(&tx, resp, &shutdown, &shutdown_notify)
                        .map_err(|_| ERR_CONTEXT_CANCELED.to_string())
                },
                &|| tx.is_closed() || shutdown.load(std::sync::atomic::Ordering::Acquire),
                &request_updated_at_values,
            );
            if let Err(err) = result {
                // The channel can be full, so the terminal error goes through the slot the
                // stream reads once the buffered responses are drained.
                *terminal.lock() = Some(if shutdown.load(std::sync::atomic::Ordering::Acquire) {
                    tonic::Status::unavailable("store-gateway is shutting down")
                } else {
                    map_series_error(&err)
                });
            }
        };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                handle.spawn_blocking(run);
            }
            Err(_) => {
                std::thread::spawn(run);
            }
        }
        Box::pin(stream)
    }

    pub fn search_label_names(
        &self,
        user_id: &str,
        req: &mimir_proto::storepb::SearchLabelNamesRequest,
    ) -> Result<Vec<mimir_proto::storepb::SearchResultBatch>, String> {
        let Some(store) = self.get_store(user_id) else {
            return Ok(Vec::new());
        };
        store.search_label_names(req)
    }

    pub fn search_label_names_cancelable(
        &self,
        user_id: &str,
        req: &mimir_proto::storepb::SearchLabelNamesRequest,
        is_canceled: &crate::bucket::CancelFn,
    ) -> Result<Vec<mimir_proto::storepb::SearchResultBatch>, String> {
        let Some(store) = self.get_store(user_id) else {
            return Ok(Vec::new());
        };
        store.search_label_names_cancelable(req, is_canceled)
    }

    pub fn search_label_values(
        &self,
        user_id: &str,
        req: &mimir_proto::storepb::SearchLabelValuesRequest,
    ) -> Result<Vec<mimir_proto::storepb::SearchResultBatch>, String> {
        let Some(store) = self.get_store(user_id) else {
            return Ok(Vec::new());
        };
        store.search_label_values(req)
    }

    pub fn search_label_values_cancelable(
        &self,
        user_id: &str,
        req: &mimir_proto::storepb::SearchLabelValuesRequest,
        is_canceled: &crate::bucket::CancelFn,
    ) -> Result<Vec<mimir_proto::storepb::SearchResultBatch>, String> {
        let Some(store) = self.get_store(user_id) else {
            return Ok(Vec::new());
        };
        store.search_label_values_cancelable(req, is_canceled)
    }

    pub fn stats(&self) -> BucketStoreStats {
        let stores = self.stores.read();
        let mut stats = BucketStoreStats::default();
        for store in stores.values() {
            stats.blocks_loaded_total += store.stats().blocks_loaded_total;
            stats.blocks_loaded_size_bytes += store.stats().blocks_loaded_size_bytes;
        }
        stats
    }
}

pub struct NopShardingStrategy;

impl ShardingStrategy for NopShardingStrategy {
    fn filter_users(&self, user_ids: &[String]) -> Result<Vec<String>, String> {
        Ok(user_ids.to_vec())
    }

    fn filter_blocks(
        &self,
        _user_id: &str,
        _metas: &mut HashMap<Ulid, mimir_storage::BlockMeta>,
        _loaded: &HashSet<Ulid>,
        _synced: &prometheus::GaugeVec,
    ) -> Result<(), String> {
        Ok(())
    }
}

pub fn get_user_id_from_grpc_context(values: &[String]) -> String {
    if values.len() == 1 {
        values[0].clone()
    } else {
        String::new()
    }
}

pub fn get_bucket_index_updated_at_from_grpc_context(values: &[String]) -> Result<i64, String> {
    if values.len() != 1 {
        return Err("no bucket index updated at".to_string());
    }
    values[0].parse::<i64>().map_err(|err| {
        use std::num::IntErrorKind;

        let quoted = go_quote(&values[0]);
        let reason = match err.kind() {
            IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => "value out of range",
            _ => "invalid syntax",
        };
        format!(
            "parse bucket index updated at value {quoted}: strconv.ParseInt: parsing {quoted}: {reason}"
        )
    })
}

/// Go `strconv.Quote` for the metadata value echo in parse errors.
fn go_quote(value: &str) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(value.len() + 2);
    out.push('"');
    for c in value.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{07}' => out.push_str("\\a"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0c}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\u{0b}' => out.push_str("\\v"),
            c if c.is_ascii_graphic() || c == ' ' => out.push(c),
            c if !c.is_control() && !c.is_whitespace() && c != '\u{ad}' => out.push(c),
            c if (c as u32) < 0x100 => {
                let _ = write!(out, "\\x{:02x}", c as u32);
            }
            c if (c as u32) < 0x10000 => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => {
                let _ = write!(out, "\\U{:08x}", c as u32);
            }
        }
    }
    out.push('"');
    out
}

pub fn value_from_metadata(values: &[String], key: &str) -> Vec<String> {
    let _ = key;
    values.to_vec()
}

#[allow(dead_code)]
fn _assert_index(_: &Index) {}
#[allow(dead_code)]
fn _assert_counter(_: &Counter) {}

#[cfg(test)]
mod tests {
    use super::index_header_config_from;

    #[test]
    fn index_header_max_idle_file_handles_honors_zero_and_defaults_to_one() {
        let mut cfg = mimir_config::BucketStoreConfig::default();
        assert_eq!(index_header_config_from(&cfg).max_idle_file_handles, 1);

        cfg.index_header.max_idle_file_handles = 0;
        assert_eq!(index_header_config_from(&cfg).max_idle_file_handles, 0);

        // Go passes the native uint through unchanged; no u32 clamp.
        cfg.index_header.max_idle_file_handles = u64::MAX;
        assert_eq!(
            index_header_config_from(&cfg).max_idle_file_handles,
            usize::MAX
        );
        cfg.index_header.max_idle_file_handles = u32::MAX as u64 + 1;
        #[cfg(target_pointer_width = "64")]
        assert_eq!(
            index_header_config_from(&cfg).max_idle_file_handles,
            u32::MAX as usize + 1
        );
        #[cfg(target_pointer_width = "32")]
        assert_eq!(
            index_header_config_from(&cfg).max_idle_file_handles,
            usize::MAX
        );
    }
}
