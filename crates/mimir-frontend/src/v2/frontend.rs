//! Ported from github.com/grafana/mimir/pkg/frontend/v2/frontend.go.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::task::{Context as TaskContext, Poll};
use std::time::{Duration, Instant};

use mimir_common::services::{ManagedBasicService, ServiceError};
use mimir_common::tenant;
use mimir_proto::cortexpb::QueryErrorType;
use mimir_proto::frontendv2pb::{
    query_result_stream_request::Data, QueryResultRequest, QueryResultResponse,
    QueryResultStreamRequest,
};
use mimir_proto::httpgrpcpb::{HttpRequest, HttpResponse};
use mimir_proto::querierpb::EvaluateQueryRequest;
use mimir_proto::schedulerpb::{FrontendToScheduler, SchedulerToFrontend};
use mimir_proto::statspb::{should_track_http_grpc_response, SafeStats};
use parking_lot::Mutex;
use prometheus::{CounterVec, Gauge, Opts, Registry};
use tokio::sync::{mpsc, Notify};

pub use crate::v2::frontend_scheduler_adapter::FrontendToSchedulerAdapter;
pub use crate::v2::frontend_scheduler_worker::{FrontendSchedulerWorker, FrontendSchedulerWorkers};
pub use crate::v2::queue_reservation::{
    reservation_member_from_context, reservation_scope_from_context, QueueReservation,
    QueueReservationScope, QueueReservationScopeMember, ReserveRequest, ScopeReservation,
};
pub use crate::v2::remoteexec::{ProtobufFrontend, ResponseStream};

pub const STATUS_CLIENT_CLOSED_REQUEST: i32 = 499;
pub const SCHEDULER_ADDRESS_LABEL: &str = "scheduler_address";
pub const SCHEDULER_WORKER_CANCEL_CHAN_CAPACITY: usize = 1000;
const CANCEL_SEND_TIMEOUT: Duration = Duration::from_secs(5);

pub(crate) async fn send_cancel_bounded(cancel_ch: &mpsc::Sender<CancelRequest>, query_id: u64) {
    let cancel = CancelRequest {
        query_id,
        ..CancelRequest::default()
    };
    match cancel_ch.try_send(cancel) {
        Ok(()) | Err(mpsc::error::TrySendError::Closed(_)) => {}
        Err(mpsc::error::TrySendError::Full(cancel)) => {
            let _ = tokio::time::timeout(CANCEL_SEND_TIMEOUT, cancel_ch.send(cancel)).await;
        }
    }
}

pub const ENQUEUE_OUTCOME_ENQUEUED: &str = "enqueued";
pub const ENQUEUE_OUTCOME_CANCELLED: &str = "cancelled";
pub const ENQUEUE_OUTCOME_INVALID_REQUEST: &str = "invalid_request";
pub const ENQUEUE_OUTCOME_RESERVATION_LOST: &str = "reservation_lost";
pub const ENQUEUE_OUTCOME_RESERVATION_TIMED_OUT: &str = "reservation_timed_out";
pub const ENQUEUE_OUTCOME_RETRIES_EXHAUSTED: &str = "retries_exhausted";
pub const ENQUEUE_OUTCOME_SCHEDULER_ERROR: &str = "scheduler_error";
pub const ENQUEUE_OUTCOME_TOO_MANY_REQUESTS: &str = "too_many_requests";

pub const QUERY_SCHEDULER_MODE_DNS: &str = "dns";
pub const QUERY_SCHEDULER_MODE_RING: &str = "ring";

#[derive(Clone, Debug, PartialEq)]
pub struct QuerySchedulerDiscoveryConfig {
    pub mode: String,
    pub ring: Option<mimir_scheduler::schedulerdiscovery::ring::RingConfig>,
    pub max_used_instances: i64,
}

impl Default for QuerySchedulerDiscoveryConfig {
    fn default() -> Self {
        Self {
            mode: QUERY_SCHEDULER_MODE_DNS.to_string(),
            ring: None,
            max_used_instances: 0,
        }
    }
}

impl QuerySchedulerDiscoveryConfig {
    pub fn to_scheduler_discovery_config(
        &self,
    ) -> mimir_scheduler::schedulerdiscovery::Config {
        mimir_scheduler::schedulerdiscovery::Config {
            service_discovery_mode: self.mode.clone(),
            ring: self.ring.clone().unwrap_or_default(),
            max_used_instances: self.max_used_instances,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GrpcClientConfig {
    pub cluster_validation_label: String,
    pub max_recv_msg_size: usize,
    pub max_send_msg_size: usize,
    pub grpc_compression: String,
    pub initial_stream_window_size: u32,
    pub initial_connection_window_size: u32,
    pub tls_enabled: bool,
    pub tls_cert_path: String,
    pub tls_key_path: String,
    pub tls_ca_path: String,
    pub tls_server_name: String,
    pub tls_insecure_skip_verify: bool,
    pub tls_cipher_suites: String,
    pub tls_min_version: String,
    pub connect_timeout: Duration,
    pub keepalive_time: Duration,
    pub keepalive_timeout: Duration,
}

impl Default for GrpcClientConfig {
    fn default() -> Self {
        Self {
            cluster_validation_label: String::new(),
            max_recv_msg_size: 100 << 20,
            max_send_msg_size: 100 << 20,
            grpc_compression: String::new(),
            initial_stream_window_size: 65535,
            initial_connection_window_size: 65535,
            tls_enabled: false,
            tls_cert_path: String::new(),
            tls_key_path: String::new(),
            tls_ca_path: String::new(),
            tls_server_name: String::new(),
            tls_insecure_skip_verify: false,
            tls_cipher_suites: String::new(),
            tls_min_version: String::new(),
            connect_timeout: Duration::from_secs(5),
            keepalive_time: Duration::from_secs(20),
            keepalive_timeout: Duration::from_secs(10),
        }
    }
}

impl From<&GrpcClientConfig> for mimir_common::grpc::GrpcClientSettings {
    fn from(config: &GrpcClientConfig) -> Self {
        Self {
            max_recv_msg_size: config.max_recv_msg_size,
            max_send_msg_size: config.max_send_msg_size,
            grpc_compression: config.grpc_compression.clone(),
            initial_stream_window_size: config.initial_stream_window_size,
            initial_connection_window_size: config.initial_connection_window_size,
            tls_enabled: config.tls_enabled,
            tls_cert_path: config.tls_cert_path.clone(),
            tls_key_path: config.tls_key_path.clone(),
            tls_ca_path: config.tls_ca_path.clone(),
            tls_server_name: config.tls_server_name.clone(),
            tls_insecure_skip_verify: config.tls_insecure_skip_verify,
            tls_cipher_suites: config.tls_cipher_suites.clone(),
            tls_min_version: config.tls_min_version.clone(),
            connect_timeout: config.connect_timeout,
            keepalive_time: config.keepalive_time,
            keepalive_timeout: config.keepalive_timeout,
        }
    }
}

impl GrpcClientConfig {
    pub fn validate(&self) -> Result<(), String> {
        if !matches!(
            self.grpc_compression.as_str(),
            "" | "gzip" | "snappy" | "s2"
        ) {
            return Err(format!(
                "unsupported compression type: {:?}",
                self.grpc_compression
            ));
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct Config {
    pub scheduler_address: String,
    pub dns_lookup_period: Duration,
    pub worker_concurrency: usize,
    pub grpc_client_config: GrpcClientConfig,
    pub memberlist_kv: Option<Arc<mimir_ring::kv::memberlist::MemberlistKv>>,
    pub inf_names: Vec<String>,
    pub enable_ipv6: bool,
    pub addr: String,
    pub port: i64,
    pub remote_execution_batch_size: u64,
    pub remote_execution_series_metadata_batch_size: u64,
    pub queue_reservation_enabled: bool,
    pub query_scheduler_discovery: QuerySchedulerDiscoveryConfig,
    pub look_back_delta: Duration,
    pub max_inflight_metrics_enabled: bool,
    pub query_store_after: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            scheduler_address: String::new(),
            dns_lookup_period: Duration::from_secs(10),
            worker_concurrency: 5,
            grpc_client_config: GrpcClientConfig::default(),
            memberlist_kv: None,
            inf_names: mimir_common::netutil::private_network_interfaces_with_fallback(&[
                "eth0".to_string(),
                "en0".to_string(),
            ]),
            enable_ipv6: false,
            addr: String::new(),
            port: 0,
            remote_execution_batch_size: 128,
            remote_execution_series_metadata_batch_size: 128,
            queue_reservation_enabled: false,
            query_scheduler_discovery: QuerySchedulerDiscoveryConfig::default(),
            look_back_delta: Duration::ZERO,
            max_inflight_metrics_enabled: false,
            query_store_after: Duration::ZERO,
        }
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("scheduler_address", &self.scheduler_address)
            .field("worker_concurrency", &self.worker_concurrency)
            .field("grpc_client_config", &self.grpc_client_config)
            .field("addr", &self.addr)
            .field("port", &self.port)
            .field("query_scheduler_discovery", &self.query_scheduler_discovery)
            .finish_non_exhaustive()
    }
}

impl Config {
    pub fn validate(&self) -> Result<(), String> {
        if self.query_scheduler_discovery.mode == QUERY_SCHEDULER_MODE_RING
            && !self.scheduler_address.is_empty()
        {
            return Err(format!(
                "scheduler address cannot be specified when query-scheduler service discovery mode is set to '{}'",
                self.query_scheduler_discovery.mode
            ));
        }
        if self.remote_execution_batch_size == 0 {
            return Err("remote execution batch size must be greater than 0".to_string());
        }
        if self.remote_execution_series_metadata_batch_size == 0 {
            return Err(
                "remote execution series metadata batch size must be greater than 0".to_string(),
            );
        }
        self.grpc_client_config.validate()?;
        if self.query_scheduler_discovery.mode == QUERY_SCHEDULER_MODE_RING {
            let discovery = self.query_scheduler_discovery.to_scheduler_discovery_config();
            discovery.validate()?;
        }
        Ok(())
    }

    pub fn is_scheduler_configured(&self) -> bool {
        !self.scheduler_address.is_empty()
            || self.query_scheduler_discovery.mode == QUERY_SCHEDULER_MODE_RING
    }

    /// Go modules.go:1061-1067: when query-scheduler runs in the same process and
    /// no scheduler address was configured, connect to loopback gRPC.
    pub fn apply_local_scheduler_default(&mut self, query_scheduler_enabled: bool) {
        if query_scheduler_enabled && !self.is_scheduler_configured() {
            self.scheduler_address = format!("127.0.0.1:{}", self.port);
        }
    }

    pub fn frontend_address(&self) -> String {
        if self.addr.contains(':') {
            return format!("[{}]:{}", self.addr, self.port);
        }
        format!("{}:{}", self.addr, self.port)
    }
}

pub type FrontendConfig = Config;

pub trait Limits: Send + Sync {
    fn query_ingesters_within(&self, user: &str) -> Duration;
}

impl<F> Limits for F
where
    F: Fn(&str) -> Duration + Send + Sync,
{
    fn query_ingesters_within(&self, user: &str) -> Duration {
        self(user)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ApiErrorKind {
    None,
    Timeout,
    Canceled,
    Exec,
    BadData,
    Internal,
    Unavailable,
    NotFound,
    TooManyRequests,
    TooLargeEntry,
    NotAcceptable,
    CostLimit,
}

impl ApiErrorKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::None => "",
            Self::Timeout => "timeout",
            Self::Canceled => "canceled",
            Self::Exec => "execution",
            Self::BadData => "bad_data",
            Self::Internal => "internal",
            Self::Unavailable => "unavailable",
            Self::NotFound => "not_found",
            Self::TooManyRequests => "too_many_requests",
            Self::TooLargeEntry => "too_large_entry",
            Self::NotAcceptable => "not_acceptable",
            Self::CostLimit => "cost_limit",
        }
    }

    pub fn status_code(&self) -> u16 {
        match self {
            Self::BadData => 400,
            Self::Exec | Self::CostLimit => 422,
            Self::Canceled => 499,
            Self::Timeout | Self::Unavailable => 503,
            Self::NotFound => 404,
            Self::TooManyRequests => 429,
            Self::TooLargeEntry => 413,
            Self::NotAcceptable => 406,
            _ => 500,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ApiError {
    pub error_type: ApiErrorKind,
    pub message: String,
}

impl ApiError {
    pub fn new(error_type: ApiErrorKind, message: impl Into<String>) -> Self {
        Self {
            error_type,
            message: message.into(),
        }
    }
}

impl fmt::Display for ApiError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FrontendError {
    Api(ApiError),
    HttpGrpc { code: i32, message: String },
    Canceled(String),
    DeadlineExceeded,
    StreamClosed,
    EndOfStream,
    NoReservationStreams,
    Message(String),
}

impl FrontendError {
    pub fn message(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::Api(ApiError::new(ApiErrorKind::Internal, message))
    }

    pub fn too_many_requests(message: impl Into<String>) -> Self {
        Self::Api(ApiError::new(ApiErrorKind::TooManyRequests, message))
    }

    pub fn as_api(&self) -> Option<&ApiError> {
        match self {
            Self::Api(api) => Some(api),
            _ => None,
        }
    }

    pub fn is_cancelled(&self) -> bool {
        matches!(self, Self::Canceled(_))
    }

    pub fn is_context_cancelled(&self) -> bool {
        matches!(self, Self::Canceled(message) if message == "context canceled")
    }

    pub fn httpgrpc(code: i32, message: impl Into<String>) -> Self {
        Self::HttpGrpc {
            code,
            message: message.into(),
        }
    }

    pub fn into_http_response(self) -> HttpResponse {
        match self {
            Self::HttpGrpc { code, message } => HttpResponse {
                code,
                body: message.into_bytes().into(),
                headers: Vec::new(),
            },
            Self::Api(api) => HttpResponse {
                code: i32::from(api.error_type.status_code()),
                body: api.message.into_bytes().into(),
                headers: Vec::new(),
            },
            Self::Canceled(_) | Self::DeadlineExceeded => HttpResponse {
                code: STATUS_CLIENT_CLOSED_REQUEST,
                body: self.to_string().into_bytes().into(),
                headers: Vec::new(),
            },
            other => HttpResponse {
                code: 500,
                body: other.to_string().into_bytes().into(),
                headers: Vec::new(),
            },
        }
    }
}

impl fmt::Display for FrontendError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Api(api) => write!(f, "{}", api.message),
            Self::HttpGrpc { message, .. } => write!(f, "{message}"),
            Self::Canceled(message) => write!(f, "{message}"),
            Self::DeadlineExceeded => f.write_str("context deadline exceeded"),
            Self::StreamClosed => f.write_str("stream closed"),
            Self::EndOfStream => f.write_str("end of stream reached"),
            Self::NoReservationStreams => {
                f.write_str("no query-scheduler stream supports queue reservation")
            }
            Self::Message(message) => f.write_str(message),
        }
    }
}

impl std::error::Error for FrontendError {}

impl From<mimir_common::tenant::TenantError> for FrontendError {
    fn from(value: mimir_common::tenant::TenantError) -> Self {
        Self::Message(value.to_string())
    }
}

impl From<ServiceError> for FrontendError {
    fn from(value: ServiceError) -> Self {
        Self::Message(value.to_string())
    }
}

type CancelCause = FrontendError;

#[derive(Clone)]
struct ContextValue {
    type_id: TypeId,
    value: Arc<dyn Any + Send + Sync>,
}

impl Default for RequestContextInner {
    fn default() -> Self {
        Self {
            values: Mutex::new(HashMap::new()),
            canceled: AtomicBool::new(false),
            cause: Mutex::new(None),
            deadline: Mutex::new(None),
            notify: Notify::new(),
            children: Mutex::new(Vec::new()),
        }
    }
}

struct RequestContextInner {
    values: Mutex<HashMap<String, ContextValue>>,
    canceled: AtomicBool,
    cause: Mutex<Option<CancelCause>>,
    deadline: Mutex<Option<Instant>>,
    notify: Notify,
    children: Mutex<Vec<Weak<RequestContextInner>>>,
}

/// A cancellation-aware request context carrying the values the frontend and remote execution
/// layers attach to a request.
#[derive(Clone, Default)]
pub struct RequestContext(Arc<RequestContextInner>);

impl fmt::Debug for RequestContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RequestContext")
            .field("canceled", &self.is_cancelled())
            .finish()
    }
}

impl RequestContext {
    pub fn background() -> Self {
        Self(Arc::new(RequestContextInner {
            values: Mutex::new(HashMap::new()),
            canceled: AtomicBool::new(false),
            cause: Mutex::new(None),
            deadline: Mutex::new(None),
            notify: Notify::new(),
            children: Mutex::new(Vec::new()),
        }))
    }

    pub fn with_value<T: Send + Sync + 'static>(&self, key: &str, value: T) -> Self {
        let next = self.clone();
        next.0.values.lock().insert(
            key.to_string(),
            ContextValue {
                type_id: TypeId::of::<T>(),
                value: Arc::new(value),
            },
        );
        next
    }

    pub fn value<T: Send + Sync + 'static>(&self, key: &str) -> Option<Arc<T>> {
        let values = self.0.values.lock();
        let entry = values.get(key)?;
        if entry.type_id != TypeId::of::<T>() {
            return None;
        }
        entry.value.clone().downcast::<T>().ok()
    }

    pub fn child(&self) -> Self {
        let deadline = *self.0.deadline.lock();
        self.child_with_deadline(deadline)
    }

    pub fn with_deadline(&self, deadline: Instant) -> Self {
        self.child_with_deadline(Some(deadline))
    }

    pub fn set_deadline(&self, deadline: Instant) {
        let mut slot = self.0.deadline.lock();
        if slot.is_none_or(|existing| deadline < existing) {
            *slot = Some(deadline);
            drop(slot);
            self.0.notify.notify_waiters();
        }
    }

    fn child_with_deadline(&self, deadline: Option<Instant>) -> Self {
        let child = Self(Arc::new(RequestContextInner {
            values: Mutex::new(self.0.values.lock().clone()),
            canceled: AtomicBool::new(false),
            cause: Mutex::new(None),
            deadline: Mutex::new(deadline),
            notify: Notify::new(),
            children: Mutex::new(Vec::new()),
        }));
        let mut children = self.0.children.lock();
        children.retain(|child| child.strong_count() > 0);
        if self.is_cancelled() {
            child.cancel(self.cause());
        } else {
            children.push(Arc::downgrade(&child.0));
        }
        child
    }

    pub fn cancel(&self, cause: impl Into<CancelCause>) {
        self.cancel_inner(cause.into());
    }

    fn cancel_inner(&self, cause: CancelCause) {
        if !self.0.canceled.swap(true, Ordering::AcqRel) {
            *self.0.cause.lock() = Some(cause);
            self.0.notify.notify_waiters();
            let children = std::mem::take(&mut *self.0.children.lock());
            for child in children {
                if let Some(child) = child.upgrade() {
                    let ctx = Self(child);
                    ctx.cancel_inner(self.cause());
                }
            }
        }
    }

    pub fn is_cancelled(&self) -> bool {
        self.0.canceled.load(Ordering::Acquire)
            || (*self.0.deadline.lock()).is_some_and(|deadline| Instant::now() >= deadline)
    }

    pub fn cause(&self) -> CancelCause {
        if let Some(cause) = self.0.cause.lock().clone() {
            return cause;
        }
        if (*self.0.deadline.lock()).is_some_and(|deadline| Instant::now() >= deadline) {
            return FrontendError::DeadlineExceeded;
        }
        FrontendError::Canceled("context canceled".to_string())
    }

    pub async fn cancelled(&self) {
        loop {
            if self.is_cancelled() {
                return;
            }
            let notified = self.0.notify.notified();
            if self.is_cancelled() {
                return;
            }
            let deadline = *self.0.deadline.lock();
            match deadline {
                Some(deadline) => {
                    tokio::select! {
                        _ = notified => {}
                        _ = tokio::time::sleep_until(tokio::time::Instant::from_std(deadline)) => return,
                    }
                }
                None => notified.await,
            }
        }
    }

    pub fn tenant_ids(&self) -> Option<Arc<Vec<String>>> {
        self.value::<Vec<String>>(tenant_ids_key())
    }

    pub fn with_tenant_ids(&self, tenant_ids: Vec<String>) -> Self {
        self.with_value(tenant_ids_key(), tenant_ids)
    }

    pub fn stats(&self) -> Option<SafeStats> {
        self.value::<SafeStats>(stats_key()).map(|s| (*s).clone())
    }

    pub fn with_stats(&self, stats: SafeStats) -> Self {
        self.with_value(stats_key(), stats)
    }

    pub fn root_query_id(&self) -> String {
        self.value::<String>(root_query_id_key())
            .map(|s| (*s).clone())
            .unwrap_or_default()
    }

    pub fn with_root_query_id(&self, root_query_id: impl Into<String>) -> Self {
        self.with_value(root_query_id_key(), root_query_id.into())
    }

    pub fn headers_to_propagate(&self) -> HashMap<String, Vec<String>> {
        self.value::<HashMap<String, Vec<String>>>(headers_key())
            .map(|headers| (*headers).clone())
            .unwrap_or_default()
    }

    pub fn with_headers_to_propagate(&self, headers: HashMap<String, Vec<String>>) -> Self {
        self.with_value(headers_key(), headers)
    }

    pub fn propagation_context(&self) -> Option<mimir_common::propagation::Context> {
        self.value::<mimir_common::propagation::Context>(propagation_key())
            .map(|ctx| (*ctx).clone())
    }

    pub fn with_propagation_context(&self, context: mimir_common::propagation::Context) -> Self {
        self.with_value(propagation_key(), context)
    }

    pub fn record_queue_time(&self, elapsed: Duration) {
        if let Some(stats) = self.stats() {
            stats.add_queue_time(elapsed.as_nanos().min(i64::MAX as u128) as i64);
        }
    }
}

pub fn tenant_ids_key() -> &'static str {
    "tenant_ids"
}
pub fn stats_key() -> &'static str {
    "stats"
}
pub fn root_query_id_key() -> &'static str {
    "root_query_id"
}
pub fn headers_key() -> &'static str {
    "headers_to_propagate"
}
pub fn propagation_key() -> &'static str {
    "propagation"
}
pub fn parallelism_limiter_key() -> &'static str {
    "parallelism_limiter"
}
pub fn reservation_scope_key() -> &'static str {
    "remote_execution_reservation_scope"
}
pub fn reservation_member_key() -> &'static str {
    "remote_execution_reservation_member"
}

pub fn context_with_id(ctx: &RequestContext, root_query_id: &str) -> RequestContext {
    ctx.with_root_query_id(root_query_id)
}

pub fn extract_tenant_ids(ctx: &RequestContext) -> Result<Vec<String>, FrontendError> {
    match ctx.tenant_ids() {
        Some(ids) if !ids.is_empty() => Ok((*ids).clone()),
        _ => Err(FrontendError::message("no org id")),
    }
}

pub fn context_with_user(ctx: &RequestContext, user_id: &str) -> RequestContext {
    ctx.with_tenant_ids(vec![user_id.to_string()])
}

pub fn join_tenant_ids(ids: &[String]) -> String {
    tenant::join_tenant_ids(ids)
}

// The protobuf variant is kept inline to preserve the public payload shape.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug)]
pub enum FrontendRequestPayload {
    Empty,
    Http(Arc<HttpRequest>),
    Protobuf {
        request: EvaluateQueryRequest,
        headers: HashMap<String, Vec<String>>,
    },
}

pub struct FrontendRequest {
    pub query_id: u64,
    pub root_query_id: String,
    pub user_id: String,
    pub stats_enabled: bool,
    pub touched_query_components: Vec<String>,
    pub reservation_id: String,
    pub ctx: RequestContext,
    pub payload: FrontendRequestPayload,
    pub enqueue: mpsc::Sender<EnqueueResult>,
    pub enqueue_receiver: Arc<tokio::sync::Mutex<mpsc::Receiver<EnqueueResult>>>,
    pub max_inflight_id: u64,
    pub enqueued_at: Mutex<Option<Instant>>,
    pub http_response: Option<mpsc::Sender<QueryResultWithBody>>,
    pub http_response_receiver: Arc<tokio::sync::Mutex<mpsc::Receiver<QueryResultWithBody>>>,
    pub protobuf_response_stream: Option<Arc<ProtobufResponseStream>>,
    pub protobuf_response_done: Arc<Notify>,
}

impl FrontendRequest {
    pub fn new(
        query_id: u64,
        root_query_id: String,
        user_id: String,
        stats_enabled: bool,
        ctx: RequestContext,
    ) -> Self {
        let (enqueue, enqueue_rx) = mpsc::channel(1);
        let (http_tx, http_rx) = mpsc::channel(1);
        Self {
            query_id,
            root_query_id,
            user_id,
            stats_enabled,
            touched_query_components: Vec::new(),
            reservation_id: String::new(),
            ctx,
            payload: FrontendRequestPayload::Empty,
            enqueue,
            enqueue_receiver: Arc::new(tokio::sync::Mutex::new(enqueue_rx)),
            max_inflight_id: 0,
            enqueued_at: Mutex::new(None),
            http_response: Some(http_tx),
            http_response_receiver: Arc::new(tokio::sync::Mutex::new(http_rx)),
            protobuf_response_stream: None,
            protobuf_response_done: Arc::new(Notify::new()),
        }
    }

    pub async fn recv_enqueue(&self) -> Option<EnqueueResult> {
        self.enqueue_receiver.lock().await.recv().await
    }

    pub async fn recv_http_response(&self) -> Option<QueryResultWithBody> {
        self.http_response_receiver.lock().await.recv().await
    }

    pub fn try_recv_http_response(&self) -> Option<QueryResultWithBody> {
        match self.http_response_receiver.try_lock() {
            Ok(mut receiver) => receiver.try_recv().ok(),
            Err(_) => None,
        }
    }
}

#[derive(Clone)]
pub struct QueryResultWithBody {
    pub query_result: QueryResultRequest,
    pub body_stream: Option<Arc<Mutex<Box<dyn std::io::Read + Send>>>>,
}

impl fmt::Debug for QueryResultWithBody {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueryResultWithBody")
            .field("query_result", &self.query_result)
            .field("has_body_stream", &self.body_stream.is_some())
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EnqueueStatus {
    WaitForResponse,
    Failed,
    TooManyRequests,
    SchedulerReturnedError,
    ReservationNotFound,
}

#[derive(Clone, Debug)]
pub struct EnqueueResult {
    pub status: EnqueueStatus,
    pub client_err: Option<FrontendError>,
    pub scheduler_err: String,
    pub cancel_ch: Option<mpsc::Sender<CancelRequest>>,
}

impl EnqueueResult {
    pub fn new(status: EnqueueStatus) -> Self {
        Self {
            status,
            client_err: None,
            scheduler_err: String::new(),
            cancel_ch: None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct CancelRequest {
    pub query_id: u64,
    pub reservation_id: String,
    pub root_query_id: String,
    pub complete: bool,
}

pub fn new_request_id() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(1);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

pub fn take_last_query_id(seed: u64) -> u64 {
    static LAST: AtomicU64 = AtomicU64::new(0);
    let _ = LAST.fetch_max(seed, Ordering::Relaxed);
    LAST.fetch_add(1, Ordering::Relaxed)
}

pub fn enqueue_outcome_values() -> &'static [&'static str] {
    &[
        ENQUEUE_OUTCOME_ENQUEUED,
        ENQUEUE_OUTCOME_TOO_MANY_REQUESTS,
        ENQUEUE_OUTCOME_SCHEDULER_ERROR,
        ENQUEUE_OUTCOME_INVALID_REQUEST,
        ENQUEUE_OUTCOME_RETRIES_EXHAUSTED,
        ENQUEUE_OUTCOME_CANCELLED,
        ENQUEUE_OUTCOME_RESERVATION_LOST,
        ENQUEUE_OUTCOME_RESERVATION_TIMED_OUT,
    ]
}

pub fn queue_reservation_outcome_values() -> &'static [&'static str] {
    &[
        "ok",
        "too_many_requests",
        "shutting_down",
        "scheduler_error",
        "send_failed",
    ]
}

pub fn adapter_message_type(message: &FrontendToScheduler) -> String {
    format!("{:?}", message.r#type)
}

pub fn scheduler_message_status(message: &SchedulerToFrontend) -> i32 {
    message.status
}

pub fn query_result_response() -> QueryResultResponse {
    QueryResultResponse {}
}

pub fn encode_query_result_request(req: &QueryResultRequest) -> Result<Vec<u8>, FrontendError> {
    use prost::Message;
    let mut out = Vec::new();
    req.encode(&mut out)
        .map_err(|err| FrontendError::message(err.to_string()))?;
    Ok(out)
}

pub fn decode_query_result_stream_request(
    bytes: &[u8],
) -> Result<QueryResultStreamRequest, FrontendError> {
    use prost::Message;
    QueryResultStreamRequest::decode(bytes).map_err(|err| FrontendError::message(err.to_string()))
}

// ---------------------------------------------------------------------------
// Shared multi-consumer queues used by the scheduler workers.
// ---------------------------------------------------------------------------

use std::collections::VecDeque;

struct SharedQueueInner<T> {
    queue: Mutex<VecDeque<T>>,
    notify: Notify,
    closed: AtomicBool,
}

pub struct SharedSender<T> {
    inner: Arc<SharedQueueInner<T>>,
}

impl<T> Clone for SharedSender<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> fmt::Debug for SharedSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedSender").finish()
    }
}

pub struct SharedReceiver<T> {
    inner: Arc<SharedQueueInner<T>>,
}

impl<T> Clone for SharedReceiver<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T> fmt::Debug for SharedReceiver<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedReceiver").finish()
    }
}

pub struct SharedQueue<T> {
    sender: SharedSender<T>,
    receiver: SharedReceiver<T>,
}

impl<T> SharedQueue<T> {
    pub fn new() -> Self {
        let inner = Arc::new(SharedQueueInner {
            queue: Mutex::new(VecDeque::new()),
            notify: Notify::new(),
            closed: AtomicBool::new(false),
        });
        Self {
            sender: SharedSender {
                inner: inner.clone(),
            },
            receiver: SharedReceiver { inner },
        }
    }

    pub fn sender(&self) -> SharedSender<T> {
        self.sender.clone()
    }

    pub fn receiver(&self) -> SharedReceiver<T> {
        self.receiver.clone()
    }
}

impl<T> Default for SharedQueue<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> SharedSender<T> {
    #[doc(hidden)]
    pub fn subscribe(&self) -> SharedReceiver<T> {
        SharedReceiver {
            inner: self.inner.clone(),
        }
    }

    pub fn send(&self, value: T) -> Result<(), T> {
        if self.inner.closed.load(Ordering::Acquire) {
            return Err(value);
        }
        self.inner.queue.lock().push_back(value);
        self.inner.notify.notify_waiters();
        Ok(())
    }

    pub async fn send_async(&self, value: T) -> Result<(), T> {
        self.send(value)
    }

    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.notify.notify_waiters();
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }
}

// A worker popping this request and its sender withdrawing the offer are mutually
// exclusive. Dropping the caller's future also withdraws an unclaimed offer.
struct PendingEnqueue<'a> {
    sender: &'a SharedSender<Arc<FrontendRequest>>,
    request: Option<&'a Arc<FrontendRequest>>,
}

impl PendingEnqueue<'_> {
    fn withdraw(&mut self) -> bool {
        let Some(request) = self.request.take() else {
            return false;
        };
        let mut pending = self.sender.inner.queue.lock();
        pending.iter().position(|req| Arc::ptr_eq(req, request))
            .and_then(|index| pending.remove(index)).is_some()
    }
}

impl Drop for PendingEnqueue<'_> {
    fn drop(&mut self) {
        self.withdraw();
    }
}

impl<T> SharedReceiver<T> {
    pub fn try_recv(&self) -> Option<T> {
        self.inner.queue.lock().pop_front()
    }

    pub fn len(&self) -> usize {
        self.inner.queue.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub async fn recv(&self) -> Option<T> {
        loop {
            let mut notified = std::pin::pin!(self.inner.notify.notified());
            notified.as_mut().enable();
            if let Some(value) = self.inner.queue.lock().pop_front() {
                return Some(value);
            }
            if self.inner.closed.load(Ordering::Acquire) {
                return None;
            }
            notified.await;
        }
    }

    pub fn close(&self) {
        self.inner.closed.store(true, Ordering::Release);
        self.inner.notify.notify_waiters();
    }

    pub fn is_closed(&self) -> bool {
        self.inner.closed.load(Ordering::Acquire)
    }
}

pub fn select_now_or_never<F: std::future::Future>(future: F) -> Option<F::Output> {
    let mut future = std::pin::pin!(future);
    let waker = futures::task::noop_waker();
    let mut cx = std::task::Context::from_waker(&waker);
    match future.as_mut().poll(&mut cx) {
        std::task::Poll::Ready(value) => Some(value),
        std::task::Poll::Pending => None,
    }
}

// ---------------------------------------------------------------------------
// Frontend request lifecycle.
// ---------------------------------------------------------------------------

use std::io::{Read, Write};
use std::sync::Weak as StdWeak;

use mimir_proto::httpgrpcpb::Header;

/// Maximum number of additional queue dimension names.
pub const INGESTER_QUERY_COMPONENT: &str = "ingester";
pub const STORE_GATEWAY_QUERY_COMPONENT: &str = "store-gateway";
pub const INGESTER_AND_STORE_GATEWAY_QUERY_COMPONENT: &str = "ingester-and-store-gateway";

pub const RESERVATION_SCOPE_CONTEXT_KEY: &str = "remote_execution_reservation_scope";
pub const RESERVATION_MEMBER_CONTEXT_KEY: &str = "remote_execution_reservation_member";

pub struct Frontend {
    pub(crate) cfg: Config,
    pub(crate) limits: Arc<dyn Limits>,
    pub(crate) requests_in_progress: RequestsInProgress,
    pub(crate) requests: SharedSender<Arc<FrontendRequest>>,
    pub(crate) reserve_requests: SharedSender<ReserveRequest>,
    pub(crate) scheduler_workers: Arc<FrontendSchedulerWorkers>,
    pub(crate) inflight_request_count: Gauge,
    pub(crate) enqueue_requests: CounterVec,
    pub(crate) queue_reservations: CounterVec,
    pub(crate) max_inflight: Option<crate::inflight::MaxInflightCollector>,
    pub(crate) last_query_id: AtomicU64,
    pub(crate) service: Arc<ManagedBasicService>,
    pub(crate) self_weak: Mutex<Option<StdWeak<Frontend>>>,
}

impl Frontend {
    pub fn new(
        cfg: Config,
        limits: Arc<dyn Limits>,
        registry: Option<&Registry>,
    ) -> Result<Arc<Self>, FrontendError> {
        cfg.validate().map_err(FrontendError::message)?;

        let requests = SharedQueue::new();
        let reserve_requests = SharedQueue::new();
        let scheduler_workers = Arc::new(FrontendSchedulerWorkers::new_with_queues(
            cfg.clone(),
            cfg.frontend_address(),
            requests.receiver(),
            reserve_requests.receiver(),
            registry,
        ));
        let enqueue_requests = counter_vec(
            "cortex_query_frontend_enqueue_requests_total",
            "Total number of requests that the query-frontend tried to enqueue to a query-scheduler, by outcome.",
            &["outcome"],
        );
        let queue_reservations = counter_vec(
            "cortex_query_frontend_queue_reservations_total",
            "Total number of queue reservation attempts that the query-frontend sent to a query-scheduler, by outcome. An attempt that the query cancels before the reply does not count.",
            &["outcome"],
        );
        for outcome in enqueue_outcome_values() {
            enqueue_requests.with_label_values(&[outcome]);
        }
        for outcome in queue_reservation_outcome_values() {
            queue_reservations.with_label_values(&[outcome]);
        }
        let inflight_request_count = Gauge::with_opts(Opts::new(
            "cortex_query_frontend_queries_in_progress",
            "Number of queries in progress handled by this frontend.",
        ))
        .map_err(|err| FrontendError::message(err.to_string()))?;
        let max_inflight = if cfg.max_inflight_metrics_enabled {
            Some(crate::inflight::MaxInflightCollector::new("dispatched"))
        } else {
            None
        };
        let frontend = Arc::new(Self {
            cfg,
            limits,
            requests_in_progress: RequestsInProgress::default(),
            requests: requests.sender(),
            reserve_requests: reserve_requests.sender(),
            scheduler_workers,
            inflight_request_count,
            enqueue_requests,
            queue_reservations,
            max_inflight,
            last_query_id: AtomicU64::new(rand::random()),
            service: mimir_common::services::basic_service(None, None, None),
            self_weak: Mutex::new(None),
        });
        *frontend.self_weak.lock() = Some(Arc::downgrade(&frontend));
        frontend.scheduler_workers.attach_frontend(frontend.clone());
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(frontend.inflight_request_count.clone()));
            let _ = registry.register(Box::new(frontend.enqueue_requests.clone()));
            let _ = registry.register(Box::new(frontend.queue_reservations.clone()));
            if let Some(max_inflight) = &frontend.max_inflight {
                let _ = max_inflight.register(registry);
            }
        }
        if let Some(registry) = registry {
            let workers = Arc::downgrade(&frontend.scheduler_workers);
            let gauge = mimir_scheduler::metrics::GaugeFunc::new(
                "cortex_query_frontend_connected_schedulers",
                "Number of schedulers this frontend is connected to.",
                move || workers.upgrade().map_or(0.0, |w| w.get_workers_count() as f64),
            )
            .map_err(FrontendError::message)?;
            let _ = registry.register(Box::new(gauge));
        }
        Ok(frontend)
    }

    pub fn cfg(&self) -> &Config {
        &self.cfg
    }

    pub fn scheduler_workers(&self) -> &Arc<FrontendSchedulerWorkers> {
        &self.scheduler_workers
    }

    pub fn enqueue_requests(&self) -> &CounterVec {
        &self.enqueue_requests
    }

    pub fn queue_reservations(&self) -> &CounterVec {
        &self.queue_reservations
    }

    pub fn inflight_request_count(&self) -> &Gauge {
        &self.inflight_request_count
    }

    pub fn max_inflight(&self) -> Option<&crate::inflight::MaxInflightCollector> {
        self.max_inflight.as_ref()
    }

    pub fn requests_in_progress(&self) -> &RequestsInProgress {
        &self.requests_in_progress
    }

    #[doc(hidden)]
    pub fn requests_receiver(&self) -> SharedReceiver<Arc<FrontendRequest>> {
        self.requests.subscribe()
    }

    #[doc(hidden)]
    pub fn reserve_requests_receiver(&self) -> SharedReceiver<ReserveRequest> {
        self.reserve_requests.subscribe()
    }

    pub fn last_query_id(&self) -> u64 {
        self.last_query_id.load(Ordering::Acquire)
    }

    pub fn service(&self) -> Arc<ManagedBasicService> {
        self.service.clone()
    }

    pub fn start(self: &Arc<Self>) -> Result<(), FrontendError> {
        let memberlist = self.cfg.memberlist_kv.clone();
        self.scheduler_workers
            .start_discovery(memberlist)
            .map_err(FrontendError::message)?;
        Ok(())
    }

    pub async fn start_and_await_running(self: &Arc<Self>) -> Result<(), FrontendError> {
        let memberlist = self.cfg.memberlist_kv.clone();
        self.scheduler_workers
            .start_discovery(memberlist)
            .map_err(FrontendError::message)?;
        for _ in 0..200 {
            if self.scheduler_workers.get_workers_count() > 0 {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Err(FrontendError::message(
            "failed to start frontend scheduler workers",
        ))
    }

    pub async fn stop_and_await_terminated(self: &Arc<Self>) {
        self.scheduler_workers.stop_all();
    }

    pub fn check_ready(&self) -> Result<(), FrontendError> {
        let workers = self.scheduler_workers.get_workers_count();
        if workers > 0 {
            return Ok(());
        }
        Err(FrontendError::message(format!(
            "not ready: number of schedulers this worker is connected to is {workers}"
        )))
    }

    pub fn create_new_request(
        self: &Arc<Self>,
        ctx: &RequestContext,
    ) -> Result<(Arc<FrontendRequest>, RequestContext, RequestContext), FrontendError> {
        let tenant_ids = extract_tenant_ids(ctx)?;
        let user_id = tenant::join_tenant_ids(&tenant_ids);
        let request_ctx = ctx.child();
        let query_id = self
            .last_query_id
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_add(1);
        let freq = Arc::new(FrontendRequest::new(
            query_id,
            ctx.root_query_id(),
            user_id,
            ctx.stats().is_some(),
            request_ctx.clone(),
        ));
        Ok((freq, request_ctx.clone(), request_ctx))
    }

    pub fn queue_reservation_for_request(
        self: &Arc<Self>,
        ctx: &RequestContext,
        user_id: &str,
    ) -> Option<Arc<QueueReservation>> {
        if !self.cfg.queue_reservation_enabled {
            return None;
        }
        let member = reservation_member_from_context(ctx)?;
        let reservation = member.seal_and_reserve(|groups| {
            let reservation =
                self.new_queue_reservation(ctx, user_id, groups, max_parallelism(ctx))?;
            Some(reservation as Arc<dyn ScopeReservation>)
        })?;
        reservation.as_any().downcast::<QueueReservation>().ok()
    }

    pub fn new_queue_reservation(
        self: &Arc<Self>,
        ctx: &RequestContext,
        user_id: &str,
        groups: usize,
        max_parallelism: usize,
    ) -> Option<Arc<QueueReservation>> {
        let slots = groups.min(max_parallelism);
        if slots == 0 {
            return None;
        }
        let all_streams_gone = self.scheduler_workers.reservation_streams.gone();
        if all_streams_gone.is_closed() {
            return None;
        }
        let reservation = Arc::new(QueueReservation::new(
            self.clone(),
            user_id.to_string(),
            ctx.root_query_id(),
            slots,
            all_streams_gone,
        ));
        let ctx = ctx.clone();
        let reservation_for_run = reservation.clone();
        tokio::spawn(async move {
            reservation_for_run.run(ctx).await;
        });
        Some(reservation)
    }

    pub async fn do_protobuf_request(
        self: &Arc<Self>,
        ctx: &RequestContext,
        request: EvaluateQueryRequest,
        min_t: std::time::SystemTime,
        max_t: std::time::SystemTime,
    ) -> Result<Arc<ProtobufResponseStream>, FrontendError> {
        let (freq, stream_ctx, _cancel) = self.create_new_request(ctx)?;
        let mut freq_inner = (*freq).clone_request_shell();
        freq_inner.touched_query_components = self
            .query_component_queue_dimension_from_time_params(
                std::slice::from_ref(&freq.user_id),
                time_to_millis(min_t),
                time_to_millis(max_t),
                std::time::SystemTime::now(),
            );
        freq_inner.payload = FrontendRequestPayload::Protobuf {
            request,
            headers: stream_ctx.headers_to_propagate(),
        };
        freq_inner.http_response = None;
        let response_stream = Arc::new(ProtobufResponseStream::new(
            ctx.clone(),
            stream_ctx.clone(),
            freq.query_id,
            freq.user_id.clone(),
            self.clone(),
        ));
        freq_inner.protobuf_response_stream = Some(response_stream.clone());
        let freq = Arc::new(freq_inner);

        let reservation = self.queue_reservation_for_request(ctx, &freq.user_id);
        self.requests_in_progress.put(freq.clone());
        self.inflight_request_count.inc();
        let max_inflight_id = self.track_inflight(&freq.user_id);
        let worker = self.clone();
        let cancellation_ctx = stream_ctx.clone();
        let request_for_worker = freq.clone();
        let response_stream_for_worker = response_stream.clone();
        tokio::spawn(async move {
            let _cleanup = RequestCleanup {
                frontend: worker.clone(),
                query_id: request_for_worker.query_id,
                max_inflight_id,
                ctx: cancellation_ctx.clone(),
            };
            let limiter = parallelism_limiter(&cancellation_ctx);
            let permit = tokio::select! {
                biased;
                () = cancellation_ctx.cancelled() => {
                    let cause = cancellation_ctx.cause();
                    response_stream_for_worker
                        .write_enqueue_error(FrontendError::message(format!(
                            "could not acquire work: {cause}"
                        )))
                        .await;
                    return;
                }
                res = limiter.begin_request() => match res {
                    Ok(permit) => permit,
                    Err(err) => {
                        response_stream_for_worker
                            .write_enqueue_error(FrontendError::message(err.to_string()))
                            .await;
                        return;
                    }
                },
            };
            let _permit = permit;
            let cancel_ch = match reservation {
                Some(reservation) => {
                    reservation
                        .enqueue(cancellation_ctx.clone(), request_for_worker.clone())
                        .await
                }
                None => {
                    worker
                        .enqueue_request_with_retries(&cancellation_ctx, request_for_worker.clone())
                        .await
                }
            };
            let cancel_ch = match cancel_ch {
                Ok(cancel_ch) => cancel_ch,
                Err(err) => {
                    response_stream_for_worker.write_enqueue_error(err).await;
                    return;
                }
            };
            *request_for_worker.enqueued_at.lock() = Some(Instant::now());
            cancellation_ctx.cancelled().await;
            response_stream_for_worker
                .notify_cancelled_context(cancel_ch)
                .await;
        });
        Ok(response_stream)
    }

    pub async fn enqueue_request_with_retries(
        self: &Arc<Self>,
        ctx: &RequestContext,
        freq: Arc<FrontendRequest>,
    ) -> Result<mpsc::Sender<CancelRequest>, FrontendError> {
        let max_attempts = self.cfg.worker_concurrency + 1;
        let mut outcome = ENQUEUE_OUTCOME_RETRIES_EXHAUSTED.to_string();
        for attempt in 0..max_attempts {
            if ctx.is_cancelled() {
                outcome = ENQUEUE_OUTCOME_CANCELLED.to_string();
                break;
            }
            if self.requests.send(freq.clone()).is_err() {
                break;
            }
            let mut offer = PendingEnqueue { sender: &self.requests, request: Some(&freq) };
            let enq = tokio::select! {
                _ = ctx.cancelled() => {
                    if offer.withdraw() {
                        outcome = ENQUEUE_OUTCOME_CANCELLED.to_string();
                        break;
                    }
                    freq.recv_enqueue().await
                }
                enq = freq.recv_enqueue() => enq,
            };
            offer.request = None;
            let Some(enq) = enq else {
                break;
            };
            match enq.status {
                EnqueueStatus::WaitForResponse => {
                    outcome = ENQUEUE_OUTCOME_ENQUEUED.to_string();
                    self.enqueue_requests.with_label_values(&[&outcome]).inc();
                    return Ok(enq.cancel_ch.unwrap_or_else(|| self.cancel_sender_stub()));
                }
                EnqueueStatus::Failed => {
                    if let Some(client_err) = enq.client_err {
                        outcome = ENQUEUE_OUTCOME_INVALID_REQUEST.to_string();
                        self.enqueue_requests.with_label_values(&[&outcome]).inc();
                        return Err(FrontendError::httpgrpc(
                            400,
                            format!("failed to enqueue request: {client_err}"),
                        ));
                    }
                }
                EnqueueStatus::SchedulerReturnedError => {
                    outcome = ENQUEUE_OUTCOME_SCHEDULER_ERROR.to_string();
                    self.enqueue_requests.with_label_values(&[&outcome]).inc();
                    if let FrontendRequestPayload::Http(_) = &freq.payload {
                        let response = QueryResultWithBody {
                            query_result: QueryResultRequest {
                                query_id: freq.query_id,
                                http_response: Some(HttpResponse {
                                    code: 500,
                                    body: enq.scheduler_err.into_bytes().into(),
                                    headers: Vec::new(),
                                }),
                                stats: None,
                            },
                            body_stream: None,
                        };
                        if let Some(tx) = &freq.http_response {
                            let _ = tx.send(response).await;
                        }
                        return Ok(self.cancel_sender_stub());
                    }
                    return Err(FrontendError::internal(enq.scheduler_err));
                }
                EnqueueStatus::TooManyRequests => {
                    outcome = ENQUEUE_OUTCOME_TOO_MANY_REQUESTS.to_string();
                    self.enqueue_requests.with_label_values(&[&outcome]).inc();
                    if let FrontendRequestPayload::Http(_) = &freq.payload {
                        let response = QueryResultWithBody {
                            query_result: QueryResultRequest {
                                query_id: freq.query_id,
                                http_response: Some(HttpResponse {
                                    code: 429,
                                    body: b"too many outstanding requests".to_vec().into(),
                                    headers: Vec::new(),
                                }),
                                stats: None,
                            },
                            body_stream: None,
                        };
                        if let Some(tx) = &freq.http_response {
                            let _ = tx.send(response).await;
                        }
                        return Ok(self.cancel_sender_stub());
                    }
                    return Err(FrontendError::too_many_requests(
                        "too many outstanding requests",
                    ));
                }
                EnqueueStatus::ReservationNotFound => {
                    outcome = ENQUEUE_OUTCOME_RESERVATION_LOST.to_string();
                }
            }
            let _ = attempt;
        }
        self.enqueue_requests.with_label_values(&[&outcome]).inc();
        if outcome == ENQUEUE_OUTCOME_CANCELLED {
            return Err(ctx.cause());
        }
        Err(FrontendError::internal("failed to enqueue request"))
    }

    #[doc(hidden)]
    pub fn cancel_sender_stub(&self) -> mpsc::Sender<CancelRequest> {
        let (tx, _rx) = mpsc::channel(1);
        tx
    }

    fn track_inflight(&self, user_id: &str) -> u64 {
        self.max_inflight
            .as_ref()
            .map(|collector| collector.add(user_id))
            .unwrap_or(0)
    }

    pub fn untrack_inflight(&self, max_inflight_id: u64) {
        if let Some(collector) = &self.max_inflight {
            collector.remove(max_inflight_id);
        }
    }

    pub async fn round_trip_grpc(
        self: &Arc<Self>,
        ctx: &RequestContext,
        request: HttpRequest,
        now: std::time::SystemTime,
    ) -> Result<(HttpResponse, Option<Box<dyn Read + Send>>), FrontendError> {
        let (freq, stream_ctx, _cancel) = self.create_new_request(ctx)?;
        let touched =
            self.extract_touched_query_components_for_http_request(ctx, &request, now)?;
        let payload = Arc::new(request);
        let mut freq = freq;
        if let Some(unique) = Arc::get_mut(&mut freq) {
            unique.payload = FrontendRequestPayload::Http(payload);
            unique.touched_query_components = touched;
        } else {
            let mut shell = (*freq).clone_request_shell();
            shell.payload = FrontendRequestPayload::Http(payload);
            shell.touched_query_components = touched;
            freq = Arc::new(shell);
        }
        self.requests_in_progress.put(freq.clone());
        self.inflight_request_count.inc();
        let max_inflight_id = self.track_inflight(&freq.user_id);

        let cleanup = RequestCleanup {
            frontend: self.clone(),
            query_id: freq.query_id,
            max_inflight_id,
            ctx: stream_ctx.clone(),
        };
        let cancel_ch = match self
            .enqueue_request_with_retries(&stream_ctx, freq.clone())
            .await
        {
            Ok(cancel_ch) => cancel_ch,
            Err(err) => {
                if let FrontendError::HttpGrpc { code, message } = &err {
                    let response = HttpResponse {
                        code: *code,
                        body: message.clone().into_bytes().into(),
                        headers: Vec::new(),
                    };
                    drop(cleanup);
                    return Ok((response, None));
                }
                drop(cleanup);
                return Err(err);
            }
        };
        *freq.enqueued_at.lock() = Some(Instant::now());

        let wait_cancel_ch = cancel_ch.clone();
        let wait = async {
            let response = freq.recv_http_response().await;
            (response, wait_cancel_ch)
        };
        tokio::select! {
            _ = stream_ctx.cancelled() => {
                send_cancel_bounded(&cancel_ch, freq.query_id).await;
                if let Some(resp) = freq.try_recv_http_response() {
                    if resp.query_result.http_response.as_ref().is_some_and(|resp| should_track_http_grpc_response(resp.code)) {
                        if let Some(stats) = stream_ctx.stats() {
                            stats.merge(&resp.query_result.stats.unwrap_or_default());
                        }
                    }
                } else {
                    stream_ctx.record_queue_time(freq.enqueued_at.lock().map(|start| start.elapsed()).unwrap_or_default());
                }
                let cause = stream_ctx.cause();
                drop(cleanup);
                Err(cause)
            }
            result = wait => {
                let Some(mut resp) = result.0 else {
                    drop(cleanup);
                    return Err(FrontendError::EndOfStream);
                };
                let Some(http_response) = resp.query_result.http_response.take() else {
                    drop(cleanup);
                    return Err(FrontendError::Message("missing HTTP response".to_string()));
                };
                if http_response.code == STATUS_CLIENT_CLOSED_REQUEST && !stream_ctx.is_cancelled() {
                    drop(cleanup);
                    return Err(FrontendError::httpgrpc(
                        500,
                        format!("query cancelled in the querier, although the caller did not cancel it: {}", String::from_utf8_lossy(&http_response.body)),
                    ));
                }
                if should_track_http_grpc_response(http_response.code) {
                    if let Some(stats) = stream_ctx.stats() {
                        stats.merge(&resp.query_result.stats.unwrap_or_default());
                    }
                }
                let body: Box<dyn Read + Send> = if let Some(body) = resp.body_stream {
                    Box::new(SharedReader(body))
                } else {
                    Box::new(std::io::Cursor::new(http_response.body.to_vec()))
                };
                // The caller owns cleanup from here and runs it when the body
                // is closed, matching Go's cleanupReadCloser.
                let body = CleanupReadCloser::new(body, move || drop(cleanup));
                Ok((http_response, Some(Box::new(body))))
            }
        }
    }

    pub fn extract_touched_query_components_for_http_request(
        &self,
        ctx: &RequestContext,
        request: &HttpRequest,
        now: std::time::SystemTime,
    ) -> Result<Vec<String>, FrontendError> {
        use crate::querymiddleware::{codec, roundtrip};

        let request = http_request_from_bytes(request)?;
        let tenant_ids = extract_tenant_ids(ctx)?;
        let path = request.uri().path();
        let (start, end) = if roundtrip::is_range_query(path) || roundtrip::is_instant_query(path) {
            let decoded = codec::decode_metrics_query_request(
                &request,
                duration_millis(self.cfg.look_back_delta),
            )
            .map_err(|err| FrontendError::api_bad_data(err.to_string()))?;
            (decoded.get_min_t(), decoded.get_max_t())
        } else if roundtrip::is_labels_query(path) {
            let decoded = codec::decode_labels_series_query_request(&request)
                .map_err(|err| FrontendError::api_bad_data(err.to_string()))?;
            (decoded.get_start(), decoded.get_end())
        } else if roundtrip::is_cardinality_query(path)
            || roundtrip::is_active_series_query(path)
            || roundtrip::is_active_native_histogram_metrics_query(path)
        {
            return Ok(vec![INGESTER_QUERY_COMPONENT.to_string()]);
        } else {
            return Ok(Vec::new());
        };
        Ok(self.query_component_queue_dimension_from_time_params(&tenant_ids, start, end, now))
    }

    pub fn query_component_queue_dimension_from_time_params(
        &self,
        tenant_ids: &[String],
        query_start_unix_ms: i64,
        query_end_unix_ms: i64,
        now: std::time::SystemTime,
    ) -> Vec<String> {
        let now_ms = time_to_millis(now);
        let query_ingesters_within = max_duration_per_tenant(tenant_ids, |tenant| {
            self.limits.query_ingesters_within(tenant)
        });
        let should_query_ingesters = query_ingesters_within == Duration::ZERO
            || now_ms - duration_millis(query_ingesters_within) < query_end_unix_ms;
        let should_query_block_store = self.cfg.query_store_after == Duration::ZERO
            || query_start_unix_ms < now_ms - duration_millis(self.cfg.query_store_after);
        match (should_query_ingesters, should_query_block_store) {
            (true, false) => vec![INGESTER_QUERY_COMPONENT.to_string()],
            (false, true) => vec![STORE_GATEWAY_QUERY_COMPONENT.to_string()],
            _ => vec![INGESTER_AND_STORE_GATEWAY_QUERY_COMPONENT.to_string()],
        }
    }
}

fn counter_vec(name: &str, help: &str, labels: &[&str]) -> CounterVec {
    CounterVec::new(Opts::new(name, help), labels).unwrap_or_else(|_| {
        CounterVec::new(Opts::new("mimir_frontend_unused", "unused"), &[])
            .unwrap_or_else(|_| std::process::abort())
    })
}

pub fn max_duration_per_tenant(tenant_ids: &[String], f: impl Fn(&str) -> Duration) -> Duration {
    let mut max = Duration::ZERO;
    for tenant_id in tenant_ids {
        let value = f(tenant_id);
        if value > max {
            max = value;
        }
    }
    max
}

fn duration_millis(duration: Duration) -> i64 {
    duration.as_millis().min(i64::MAX as u128) as i64
}

pub fn time_to_millis(time: std::time::SystemTime) -> i64 {
    match time.duration_since(std::time::UNIX_EPOCH) {
        Ok(duration) => duration.as_millis().min(i64::MAX as u128) as i64,
        Err(err) => -(err.duration().as_millis().min(i64::MAX as u128) as i64),
    }
}

pub fn max_parallelism(ctx: &RequestContext) -> usize {
    ctx.value::<Arc<crate::querymiddleware::limits::ParallelismLimiter>>(
        crate::v2::frontend::parallelism_limiter_key(),
    )
    .map(|limiter| limiter.max_parallelism())
    .unwrap_or(usize::MAX)
}

pub fn parallelism_limiter(
    ctx: &RequestContext,
) -> Arc<crate::querymiddleware::limits::ParallelismLimiter> {
    ctx.value::<Arc<crate::querymiddleware::limits::ParallelismLimiter>>(
        crate::v2::frontend::parallelism_limiter_key(),
    )
    .map(|limiter| (*limiter).clone())
    .unwrap_or_else(|| {
        Arc::new(crate::querymiddleware::limits::ParallelismLimiter::new(
            usize::MAX,
        ))
    })
}

pub fn context_with_parallelism_limiter(
    ctx: &RequestContext,
    limiter: Arc<crate::querymiddleware::limits::ParallelismLimiter>,
) -> RequestContext {
    ctx.with_value(parallelism_limiter_key(), limiter)
}

/// In-memory pipe used to stream an HTTP response body from the querier-facing
/// receive path to the caller. The writer never blocks on unread data, and both
/// ends observe request-context cancellation.
struct StreamPipe {
    state: Mutex<StreamPipeState>,
    notify: Notify,
}

struct StreamPipeState {
    data: std::collections::VecDeque<u8>,
    writer_closed: bool,
    reader_closed: bool,
    error: Option<String>,
}

impl StreamPipe {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(StreamPipeState {
                data: std::collections::VecDeque::new(),
                writer_closed: false,
                reader_closed: false,
                error: None,
            }),
            notify: Notify::new(),
        })
    }

    fn read(&self, ctx: &RequestContext, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let mut state = self.state.lock();
            if state.reader_closed {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::BrokenPipe,
                    "response body reader closed",
                ));
            }
            if ctx.is_cancelled() {
                return Err(std::io::Error::other(ctx.cause().to_string()));
            }
            if !state.data.is_empty() {
                let count = buf.len().min(state.data.len());
                let (front, _) = state.data.as_slices();
                let copied = count.min(front.len());
                buf[..copied].copy_from_slice(&front[..copied]);
                if copied < count {
                    let rest = &state.data.as_slices().1;
                    buf[copied..count].copy_from_slice(&rest[..count - copied]);
                }
                state.data.drain(..count);
                return Ok(count);
            }
            if let Some(err) = &state.error {
                return Err(std::io::Error::other(err.clone()));
            }
            if state.writer_closed {
                return Ok(0);
            }
            let mut notified = std::pin::pin!(self.notify.notified());
            notified.as_mut().enable();
            drop(state);
            match tokio::runtime::Handle::try_current() {
                Ok(handle)
                    if handle.runtime_flavor()
                        == tokio::runtime::RuntimeFlavor::MultiThread =>
                {
                    tokio::task::block_in_place(|| {
                        handle.block_on(async {
                            tokio::select! {
                                _ = notified => {}
                                _ = ctx.cancelled() => {}
                            }
                        })
                    });
                }
                _ => {
                    std::thread::park_timeout(Duration::from_millis(10));
                }
            }
        }
    }

    fn write(&self, ctx: &RequestContext, chunk: &[u8]) -> std::io::Result<usize> {
        let mut state = self.state.lock();
        if state.reader_closed {
            return Err(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "response body reader closed",
            ));
        }
        if ctx.is_cancelled() {
            return Err(std::io::Error::other(ctx.cause().to_string()));
        }
        state.data.extend(chunk);
        drop(state);
        self.notify.notify_waiters();
        Ok(chunk.len())
    }

    fn close_writer(&self, error: Option<String>) {
        let mut state = self.state.lock();
        if let Some(error) = error {
            state.error = Some(error);
        }
        state.writer_closed = true;
        drop(state);
        self.notify.notify_waiters();
    }

    fn close_reader(&self) {
        let mut state = self.state.lock();
        state.reader_closed = true;
        drop(state);
        self.notify.notify_waiters();
    }
}

struct StreamPipeReader {
    pipe: Arc<StreamPipe>,
    ctx: RequestContext,
}

impl Read for StreamPipeReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.pipe.read(&self.ctx, buf)
    }
}

impl Drop for StreamPipeReader {
    fn drop(&mut self) {
        self.pipe.close_reader();
    }
}

pub struct SharedReader(pub Arc<Mutex<Box<dyn Read + Send>>>);

impl Read for SharedReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.0.lock().read(buf)
    }
}

pub struct CleanupReadCloser<R: Read> {
    cleanup: Option<Box<dyn FnOnce() + Send>>,
    reader: R,
}

impl<R: Read> CleanupReadCloser<R> {
    pub fn new(reader: R, cleanup: impl FnOnce() + Send + 'static) -> Self {
        Self {
            cleanup: Some(Box::new(cleanup)),
            reader,
        }
    }
}

impl<R: Read> Read for CleanupReadCloser<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        self.reader.read(buf)
    }
}

impl<R: Read> Drop for CleanupReadCloser<R> {
    fn drop(&mut self) {
        if let Some(cleanup) = self.cleanup.take() {
            cleanup();
        }
    }
}

pub struct RequestCleanup {
    frontend: Arc<Frontend>,
    query_id: u64,
    max_inflight_id: u64,
    ctx: RequestContext,
}

impl Drop for RequestCleanup {
    fn drop(&mut self) {
        self.frontend.requests_in_progress.delete(self.query_id);
        self.frontend.inflight_request_count.dec();
        self.frontend.untrack_inflight(self.max_inflight_id);
        self.ctx.cancel(FrontendError::StreamClosed);
    }
}

pub struct RequestsInProgress {
    inner: Mutex<HashMap<u64, Arc<FrontendRequest>>>,
}

impl Default for RequestsInProgress {
    fn default() -> Self {
        Self {
            inner: Mutex::new(HashMap::new()),
        }
    }
}

impl RequestsInProgress {
    pub fn put(&self, request: Arc<FrontendRequest>) {
        self.inner.lock().insert(request.query_id, request);
    }

    pub fn delete(&self, query_id: u64) {
        self.inner.lock().remove(&query_id);
    }

    pub fn get_and_delete(&self, query_id: u64) -> Option<Arc<FrontendRequest>> {
        self.inner.lock().remove(&query_id)
    }

    pub fn get(&self, query_id: u64) -> Option<Arc<FrontendRequest>> {
        self.inner.lock().get(&query_id).cloned()
    }
}

impl FrontendRequest {
    pub fn with_reservation(&self, reservation_id: String) -> Arc<FrontendRequest> {
        let mut request = self.clone_request_shell();
        request.reservation_id = reservation_id;
        Arc::new(request)
    }

    pub fn clone_request_shell(&self) -> Self {
        let (enqueue, rx) = mpsc::channel(1);
        let (http_tx, http_rx) = mpsc::channel(1);
        Self {
            query_id: self.query_id,
            root_query_id: self.root_query_id.clone(),
            user_id: self.user_id.clone(),
            stats_enabled: self.stats_enabled,
            touched_query_components: self.touched_query_components.clone(),
            reservation_id: self.reservation_id.clone(),
            ctx: self.ctx.clone(),
            payload: clone_payload_value(&self.payload),
            enqueue,
            enqueue_receiver: Arc::new(tokio::sync::Mutex::new(rx)),
            max_inflight_id: self.max_inflight_id,
            enqueued_at: Mutex::new(None),
            http_response: Some(http_tx),
            http_response_receiver: Arc::new(tokio::sync::Mutex::new(http_rx)),
            protobuf_response_stream: self.protobuf_response_stream.clone(),
            protobuf_response_done: self.protobuf_response_done.clone(),
        }
    }

    pub async fn send_enqueue_result(&self, result: EnqueueResult) {
        let _ = self.enqueue.send(result).await;
    }
}

fn clone_payload_value(payload: &FrontendRequestPayload) -> FrontendRequestPayload {
    match payload {
        FrontendRequestPayload::Empty => FrontendRequestPayload::Empty,
        FrontendRequestPayload::Http(request) => FrontendRequestPayload::Http(request.clone()),
        FrontendRequestPayload::Protobuf { request, headers } => FrontendRequestPayload::Protobuf {
            request: request.clone(),
            headers: headers.clone(),
        },
    }
}

pub async fn receive_http_response(request: &FrontendRequest) -> Option<QueryResultWithBody> {
    request.recv_http_response().await
}

pub async fn send_query_result(request: &FrontendRequest, result: QueryResultWithBody) -> bool {
    match &request.http_response {
        Some(sender) => sender.send(result).await.is_ok(),
        None => false,
    }
}

pub fn query_result_error(code: i32, message: impl Into<String>) -> HttpResponse {
    HttpResponse {
        code,
        body: message.into().into_bytes().into(),
        headers: Vec::new(),
    }
}

pub fn status_client_closed_request() -> i32 {
    STATUS_CLIENT_CLOSED_REQUEST
}

pub fn make_http_response_headers(headers: Vec<Header>) -> Vec<Header> {
    headers
}

pub async fn send_response_once(
    sender: &mpsc::Sender<QueryResultWithBody>,
    result: QueryResultWithBody,
) -> bool {
    sender.send(result).await.is_ok()
}

pub fn response_from_error(err: &FrontendError) -> HttpResponse {
    err.clone().into_http_response()
}

pub fn api_bad_data(message: impl Into<String>) -> FrontendError {
    FrontendError::Api(ApiError::new(ApiErrorKind::BadData, message))
}

impl FrontendError {
    pub fn api_bad_data(message: impl Into<String>) -> Self {
        Self::Api(ApiError::new(ApiErrorKind::BadData, message))
    }
}

pub fn spawn_with_cleanup<F>(future: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    tokio::spawn(future);
}

pub fn block_on_notify(notify: &Notify) -> bool {
    let mut future = std::pin::pin!(notify.notified());
    let waker = futures::task::noop_waker();
    let mut cx = TaskContext::from_waker(&waker);
    matches!(Future::poll(future.as_mut(), &mut cx), Poll::Ready(()))
}

pub fn write_all<W: Write>(writer: &mut W, data: &[u8]) -> std::io::Result<()> {
    writer.write_all(data)
}

pub fn reserve_request_channel() -> (SharedSender<ReserveRequest>, SharedReceiver<ReserveRequest>) {
    let queue = SharedQueue::new();
    (queue.sender(), queue.receiver())
}

pub fn metadata_to_map(
    items: &[mimir_proto::schedulerpb::MetadataItem],
) -> HashMap<String, Vec<String>> {
    mimir_proto::schedulerpb::metadata_slice_to_map(items)
}

pub fn map_to_metadata(
    map: &HashMap<String, Vec<String>>,
) -> Vec<mimir_proto::schedulerpb::MetadataItem> {
    mimir_proto::schedulerpb::map_to_metadata_slice(map)
}

pub fn http_request_from_bytes(
    request: &HttpRequest,
) -> Result<http::Request<Vec<u8>>, FrontendError> {
    let (mut builder, body) = crate::querymiddleware::codec::http_request_builder_from_url(
        request.method.as_str(),
        request.url.as_str(),
        request.body.to_vec(),
    );
    for header in &request.headers {
        for value in &header.values {
            builder = builder.header(header.key.as_str(), value.as_str());
        }
    }
    builder
        .body(body)
        .map_err(|err| FrontendError::message(err.to_string()))
}

pub fn response_body_bytes(response: &HttpResponse) -> Vec<u8> {
    response.body.to_vec()
}

pub fn make_cleanup<F>(cleanup: F) -> impl FnOnce()
where
    F: FnOnce(),
{
    cleanup
}

pub fn default_parallelism_limiter() -> Arc<crate::querymiddleware::limits::ParallelismLimiter> {
    Arc::new(crate::querymiddleware::limits::ParallelismLimiter::new(
        usize::MAX,
    ))
}

pub fn empty_query_result_response() -> QueryResultResponse {
    QueryResultResponse {}
}

// ---------------------------------------------------------------------------
// Frontend protobuf response stream.
// ---------------------------------------------------------------------------

pub struct ProtobufResponseStream {
    request_context: RequestContext,
    stream_context: RequestContext,
    cancel_stream: RequestContext,
    frontend: Arc<Frontend>,
    query_id: u64,
    user_id: String,
    state: Mutex<ProtobufStreamState>,
    notify: Arc<Notify>,
    response_started: Arc<Notify>,
    notify_closed: Arc<Notify>,
    is_closed: Arc<AtomicBool>,
    close_stream: Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CloseReason {
    Closed,
    Completed,
}

struct ProtobufStreamState {
    response_started: bool,
    message: Option<Result<QueryResultStreamRequest, FrontendError>>,
    enqueue_error: Option<FrontendError>,
    messages_closed: bool,
    enqueue_consumed: bool,
    delivered_count: u64,
    close_reason: Option<CloseReason>,
}

impl ProtobufResponseStream {
    pub fn new(
        request_context: RequestContext,
        stream_context: RequestContext,
        query_id: u64,
        user_id: String,
        frontend: Arc<Frontend>,
    ) -> Self {
        Self {
            request_context,
            stream_context: stream_context.clone(),
            cancel_stream: stream_context,
            frontend,
            query_id,
            user_id,
            state: Mutex::new(ProtobufStreamState {
                response_started: false,
                message: None,
                enqueue_error: None,
                messages_closed: false,
                enqueue_consumed: false,
                delivered_count: 0,
                close_reason: None,
            }),
            notify: Arc::new(Notify::new()),
            response_started: Arc::new(Notify::new()),
            notify_closed: Arc::new(Notify::new()),
            is_closed: Arc::new(AtomicBool::new(false)),
            close_stream: Mutex::new(None),
        }
    }

    pub fn request_context(&self) -> &RequestContext {
        &self.request_context
    }

    pub fn stream_context(&self) -> &RequestContext {
        &self.stream_context
    }

    pub fn query_id(&self) -> u64 {
        self.query_id
    }

    pub fn user_id(&self) -> &str {
        &self.user_id
    }

    pub fn response_started_notify(&self) -> Arc<Notify> {
        self.response_started.clone()
    }

    pub fn notify_closed(&self) -> Arc<Notify> {
        self.notify_closed.clone()
    }

    pub fn is_closed(&self) -> bool {
        self.is_closed.load(Ordering::Acquire)
    }

    pub fn set_close_stream(&self, close: Arc<dyn Fn() + Send + Sync>) {
        *self.close_stream.lock() = Some(close);
    }

    pub fn mark_response_started(&self) {
        let mut state = self.state.lock();
        if state.response_started {
            return;
        }
        state.response_started = true;
        self.response_started.notify_waiters();
    }

    pub async fn write(
        &self,
        message: Option<QueryResultStreamRequest>,
        err: Option<FrontendError>,
    ) -> Result<(), FrontendError> {
        let item = match err.or_else(|| message.as_ref().and_then(|msg| self.error_from_message(msg))) {
            Some(err) => Err(err),
            None => match message {
                Some(msg) => Ok(msg),
                None => return Ok(()),
            },
        };
        loop {
            let mut ready = std::pin::pin!(self.notify.notified());
            ready.as_mut().enable();
            {
                let mut state = self.state.lock();
                if self.is_closed() || state.messages_closed {
                    return Err(FrontendError::StreamClosed);
                }
                if self.stream_context.is_cancelled() {
                    return Err(self.stream_context.cause());
                }
                if state.message.is_none() {
                    state.message = Some(item);
                    self.notify.notify_waiters();
                    return Ok(());
                }
            }
            tokio::select! {
                _ = ready => {},
                _ = self.stream_context.cancelled() => return Err(self.stream_context.cause()),
            }
        }
    }

    pub async fn write_enqueue_error(&self, err: FrontendError) {
        let mut state = self.state.lock();
        if state.enqueue_consumed {
            return;
        }
        state.enqueue_consumed = true;
        // A response supersedes the enqueue outcome: receiving one proves the
        // request was enqueued, so a late error from the enqueue worker is stale.
        if state.response_started || state.messages_closed || err == FrontendError::EndOfStream {
            return;
        }
        state.enqueue_error = Some(err);
        self.notify.notify_waiters();
    }

    pub fn error_from_message(&self, message: &QueryResultStreamRequest) -> Option<FrontendError> {
        let Some(Data::Error(error)) = &message.data else {
            return None;
        };
        let error_type = QueryErrorType::try_from(error.r#type).unwrap_or(QueryErrorType::None);
        if error_type == QueryErrorType::Canceled && !self.request_context.is_cancelled() {
            return Some(FrontendError::Api(ApiError::new(
                ApiErrorKind::Internal,
                format!(
                    "query cancelled in the querier, although the caller did not cancel it: {}",
                    error.message
                ),
            )));
        }
        let error_type = error_type
            .to_prometheus_string()
            .ok()
            .and_then(|name| match name {
                "" => Some(ApiErrorKind::None),
                "timeout" => Some(ApiErrorKind::Timeout),
                "canceled" => Some(ApiErrorKind::Canceled),
                "execution" => Some(ApiErrorKind::Exec),
                "bad_data" => Some(ApiErrorKind::BadData),
                "internal" => Some(ApiErrorKind::Internal),
                "unavailable" => Some(ApiErrorKind::Unavailable),
                "not_found" => Some(ApiErrorKind::NotFound),
                "not_acceptable" => Some(ApiErrorKind::NotAcceptable),
                "too_many_requests" => Some(ApiErrorKind::TooManyRequests),
                "too_large_entry" => Some(ApiErrorKind::TooLargeEntry),
                "cost_limit" => Some(ApiErrorKind::CostLimit),
                _ => None,
            })?;
        Some(FrontendError::Api(ApiError::new(
            error_type,
            error.message.clone(),
        )))
    }

    fn should_abort_reading(&self, ctx: &RequestContext) -> Option<FrontendError> {
        if self.request_context.is_cancelled() {
            return Some(self.request_context.cause());
        }
        if ctx.is_cancelled() {
            return Some(ctx.cause());
        }
        if self.is_closed() {
            return Some(FrontendError::StreamClosed);
        }
        None
    }

    fn try_next(&self, ctx: &RequestContext) -> Option<Result<QueryResultStreamRequest, FrontendError>> {
        let mut state = self.state.lock();
        if let Some(err) = self.should_abort_reading(ctx) {
            return Some(Err(err));
        }
        if let Some(message) = state.message.take() {
            state.delivered_count = state.delivered_count.saturating_add(1);
            self.notify.notify_waiters();
            return Some(message);
        }
        if state.messages_closed {
            return Some(Err(FrontendError::EndOfStream));
        }
        if !state.response_started {
            return state.enqueue_error.take().map(Err);
        }
        None
    }

    pub fn next_message(
        &self,
        ctx: &RequestContext,
    ) -> Result<QueryResultStreamRequest, FrontendError> {
        loop {
            if let Some(result) = self.try_next(ctx) {
                return result;
            }
            match tokio::runtime::Handle::try_current() {
                Ok(handle)
                    if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread =>
                {
                    return tokio::task::block_in_place(|| handle.block_on(self.next_async(ctx)));
                }
                _ => std::thread::yield_now(),
            }
        }
    }

    pub async fn next_async(
        &self,
        ctx: &RequestContext,
    ) -> Result<QueryResultStreamRequest, FrontendError> {
        loop {
            let mut ready = std::pin::pin!(self.notify.notified());
            ready.as_mut().enable();
            if let Some(result) = self.try_next(ctx) {
                return result;
            }
            tokio::select! {
                _ = ready => {},
                _ = self.request_context.cancelled() => return Err(self.request_context.cause()),
                _ = ctx.cancelled() => return Err(ctx.cause()),
            }
        }
    }

    async fn closed(&self) {
        let mut closed = std::pin::pin!(self.notify_closed.notified());
        closed.as_mut().enable();
        if !self.is_closed() {
            closed.await;
        }
    }

    pub fn close_messages(&self) {
        let mut state = self.state.lock();
        state.messages_closed = true;
        drop(state);
        self.notify.notify_waiters();
    }

    pub async fn notify_cancelled_context(&self, cancel_ch: mpsc::Sender<CancelRequest>) {
        let response_done = self.state.lock().messages_closed;
        if response_done {
            return;
        }
        if self.state.lock().response_started {
            self.close();
        } else {
            self.stream_context.record_queue_time(
                self.frontend
                    .requests_in_progress
                    .get(self.query_id)
                    .and_then(|request| request.enqueued_at.lock().map(|start| start.elapsed()))
                    .unwrap_or_default(),
            );
        }
        send_cancel_bounded(&cancel_ch, self.query_id).await;
    }

    /// Marks the stream as cleanly completed by the consumer after reading the final frame,
    /// distinguishing normal post-delivery completion from caller cancellation. The first close
    /// reason is immutable so an earlier abandonment cannot later be reclassified as completed.
    pub fn close_completed(&self) {
        self.close_with_reason(CloseReason::Completed);
    }

    pub fn is_cleanly_completed(&self) -> bool {
        let state = self.state.lock();
        state.close_reason == Some(CloseReason::Completed)
            && state.delivered_count > 0
            && state.message.is_none()
    }

    /// True if the stream was already closed while an unread frame remained buffered or before
    /// any frame was delivered to the consumer.
    pub fn has_buffered_message(&self) -> bool {
        self.state.lock().message.is_some()
    }

    pub fn has_undelivered_closed(&self) -> bool {
        if !self.is_closed() {
            return false;
        }
        let state = self.state.lock();
        state.message.is_some() || state.delivered_count == 0
    }

    pub fn close(&self) {
        self.close_with_reason(CloseReason::Closed);
    }

    fn close_with_reason(&self, reason: CloseReason) {
        let started = {
            let mut state = self.state.lock();
            if state.close_reason.is_none() {
                state.close_reason = Some(reason);
            }
            state.response_started
        };
        let already_closed = self.is_closed.swap(true, Ordering::AcqRel);
        if !already_closed {
            self.notify_closed.notify_waiters();
            self.notify.notify_waiters();
        }
        if started {
            if let Some(close) = self.close_stream.lock().clone() {
                close();
            }
        } else {
            self.cancel_stream.cancel(FrontendError::StreamClosed);
        }
    }

    pub fn free_messages(&self) {
        self.state.lock().message.take();
        self.notify.notify_waiters();
    }
}

pub fn next_response_message(
    stream: &ProtobufResponseStream,
    ctx: &RequestContext,
) -> Result<QueryResultStreamRequest, FrontendError> {
    stream.next_message(ctx)
}

pub async fn next_response_message_async(
    stream: &ProtobufResponseStream,
    ctx: &RequestContext,
) -> Result<QueryResultStreamRequest, FrontendError> {
    stream.next_async(ctx).await
}

// ---------------------------------------------------------------------------
// Querier-facing FrontendForQuerier implementation.
// ---------------------------------------------------------------------------

use mimir_proto::frontendv2pb::query_result_stream_request::Data as QueryResultData;
use mimir_proto::frontendv2pb::QueryResultMetadata;

impl Frontend {
    pub fn query_result(
        &self,
        ctx: &RequestContext,
        request: QueryResultRequest,
    ) -> Result<QueryResultResponse, FrontendError> {
        let tenant_ids = extract_tenant_ids(ctx)?;
        let user_id = tenant::join_tenant_ids(&tenant_ids);
        let Some(req) = self.requests_in_progress.get_and_delete(request.query_id) else {
            return Err(FrontendError::failed_precondition(format!(
                "query {} not found, cancelled or response already received",
                request.query_id
            )));
        };
        if req.user_id != user_id {
            return Err(FrontendError::failed_precondition(format!(
                "got response for query ID {}, expected user {:?}, but response had {:?}",
                request.query_id, req.user_id, user_id
            )));
        }
        if req.http_response.is_none() {
            if let FrontendRequestPayload::Http(http_request) = &req.payload {
                return Err(FrontendError::message(format!(
                    "unexpected HTTP response to non-HTTP request: QueryResult called for HTTP {} to {}, but httpResponse channel is nil (this is a bug)",
                    http_request.method, http_request.url
                )));
            }
            return Err(FrontendError::message(
                "unexpected HTTP response to non-HTTP request: QueryResult called for Protobuf request (this is a bug)",
            ));
        }
        let response = QueryResultWithBody {
            query_result: request,
            body_stream: None,
        };
        if let Some(sender) = &req.http_response {
            if sender.try_send(response).is_err() {
                // The response has already been delivered.
            }
        }
        Ok(QueryResultResponse {})
    }

    pub async fn receive_first_stream_message(
        &self,
        ctx: &RequestContext,
        message: Option<QueryResultStreamRequest>,
    ) -> Result<Arc<FrontendRequest>, FrontendError> {
        let tenant_ids = extract_tenant_ids(ctx)?;
        let user_id = tenant::join_tenant_ids(&tenant_ids);
        let Some(message) = message else {
            return Err(FrontendError::message("received EOF at start of stream"));
        };
        let Some(req) = self.requests_in_progress.get_and_delete(message.query_id) else {
            return Err(FrontendError::failed_precondition(format!(
                "query {} not found, cancelled or response already received",
                message.query_id
            )));
        };
        if req.user_id != user_id {
            return Err(FrontendError::failed_precondition(format!(
                "got response for query ID {}, expected user {:?}, but response had {:?}",
                message.query_id, req.user_id, user_id
            )));
        }
        match &message.data {
            Some(QueryResultData::Metadata(_)) if req.http_response.is_some() => Ok(req),
            Some(QueryResultData::Metadata(_)) => Err(FrontendError::message(
                "unexpected first message type: metadata for protobuf request",
            )),
            Some(QueryResultData::Body(_)) => Err(FrontendError::message(
                "unexpected first message type: body",
            )),
            Some(data) => {
                if req.protobuf_response_stream.is_none() {
                    return Err(FrontendError::message(format!(
                        "unexpected first message type: {data:?}"
                    )));
                }
                if let Some(stream) = &req.protobuf_response_stream {
                    stream.mark_response_started();
                }
                Ok(req)
            }
            None => Err(FrontendError::message(
                "unexpected first message type: none",
            )),
        }
    }

    pub fn write_http_metadata(
        &self,
        req: &Arc<FrontendRequest>,
        metadata: QueryResultMetadata,
        body: Option<Arc<Mutex<Box<dyn Read + Send>>>>,
    ) -> Result<(), FrontendError> {
        let response = QueryResultWithBody {
            query_result: QueryResultRequest {
                query_id: req.query_id,
                http_response: Some(HttpResponse {
                    code: metadata.code,
                    headers: metadata.headers,
                    body: Vec::new().into(),
                }),
                stats: metadata.stats,
            },
            body_stream: body,
        };
        if let Some(sender) = &req.http_response {
            sender.try_send(response).map_err(|_| {
                FrontendError::message("failed to write query result to response channel")
            })?;
        }
        Ok(())
    }

    pub async fn write_body_chunk(
        &self,
        writer: &Arc<Mutex<Box<dyn Write + Send>>>,
        chunk: &[u8],
    ) -> Result<(), FrontendError> {
        writer
            .lock()
            .write_all(chunk)
            .map_err(|err| FrontendError::message(err.to_string()))
    }

    pub async fn receive_result_for_http_request(
        &self,
        req: &Arc<FrontendRequest>,
        first_message: QueryResultStreamRequest,
        mut next: impl FnMut() -> Result<Option<QueryResultStreamRequest>, FrontendError>,
    ) -> Result<(), FrontendError> {
        let Some(QueryResultData::Metadata(metadata)) = first_message.data else {
            return Err(FrontendError::message(format!(
                "unexpected first message type: {:?}",
                first_message.data
            )));
        };
        let Some(sender) = &req.http_response else {
            return Err(FrontendError::message(
                "unexpected first message type: QueryResultStream called with metadata, but httpResponse channel is nil (this is a bug)",
            ));
        };
        let pipe = StreamPipe::new();
        let reader = StreamPipeReader {
            pipe: pipe.clone(),
            ctx: req.ctx.clone(),
        };
        let response = QueryResultWithBody {
            query_result: QueryResultRequest {
                query_id: first_message.query_id,
                http_response: Some(HttpResponse {
                    code: metadata.code,
                    headers: metadata.headers,
                    body: Vec::new().into(),
                }),
                stats: metadata.stats,
            },
            body_stream: Some(Arc::new(Mutex::new(Box::new(reader)))),
        };
        if sender.try_send(response).is_err() {
            return Err(FrontendError::message(format!(
                "failed to write query result to the response channel for query ID {} for user {:?}",
                first_message.query_id, req.user_id
            )));
        }
        loop {
            match next() {
                Ok(Some(message)) => {
                    let Some(QueryResultData::Body(body)) = message.data else {
                        let err = FrontendError::message(format!(
                            "unexpected query result stream message type after first message: {:?}",
                            message.data
                        ));
                        pipe.close_writer(Some(err.to_string()));
                        return Err(err);
                    };
                    if let Err(err) = pipe.write(&req.ctx, &body.chunk) {
                        let err = FrontendError::message(format!(
                            "failed to write query result body chunk: {err}"
                        ));
                        pipe.close_writer(Some(err.to_string()));
                        return Err(err);
                    }
                }
                Ok(None) => {
                    pipe.close_writer(None);
                    return Ok(());
                }
                Err(err) => {
                    let message = format!("failed to receive query result stream message: {err}");
                    pipe.close_writer(Some(message.clone()));
                    return Err(FrontendError::message(message));
                }
            }
        }
    }

    pub async fn receive_result_for_http_request_async(
        &self,
        req: &Arc<FrontendRequest>,
        first_message: QueryResultStreamRequest,
        mut messages: impl futures::Stream<Item = Result<QueryResultStreamRequest, FrontendError>> + Unpin,
    ) -> Result<(), FrontendError> {
        use futures::StreamExt;
        let Some(QueryResultData::Metadata(metadata)) = first_message.data else {
            return Err(FrontendError::message(format!(
                "unexpected first message type: {:?}",
                first_message.data
            )));
        };
        let Some(sender) = &req.http_response else {
            return Err(FrontendError::message(
                "unexpected first message type: QueryResultStream called with metadata, but httpResponse channel is nil (this is a bug)",
            ));
        };
        let pipe = StreamPipe::new();
        let reader = StreamPipeReader {
            pipe: pipe.clone(),
            ctx: req.ctx.clone(),
        };
        let response = QueryResultWithBody {
            query_result: QueryResultRequest {
                query_id: first_message.query_id,
                http_response: Some(HttpResponse {
                    code: metadata.code,
                    headers: metadata.headers,
                    body: Vec::new().into(),
                }),
                stats: metadata.stats,
            },
            body_stream: Some(Arc::new(Mutex::new(Box::new(reader)))),
        };
        if sender.try_send(response).is_err() {
            return Err(FrontendError::message(format!(
                "failed to write query result to the response channel for query ID {} for user {:?}",
                first_message.query_id, req.user_id
            )));
        }
        struct CloseOnDrop<'a>(&'a StreamPipe);
        impl Drop for CloseOnDrop<'_> {
            fn drop(&mut self) {
                if !self.0.state.lock().writer_closed {
                    self.0
                        .close_writer(Some("response stream cancelled".into()));
                }
            }
        }
        let _guard = CloseOnDrop(&pipe);
        while let Some(message) = messages.next().await {
            let message = message.map_err(|err| {
                let message = format!("failed to receive query result stream message: {err}");
                pipe.close_writer(Some(message.clone()));
                FrontendError::message(message)
            })?;
            let Some(QueryResultData::Body(body)) = message.data else {
                let err = FrontendError::message(format!(
                    "unexpected query result stream message type after first message: {:?}",
                    message.data
                ));
                pipe.close_writer(Some(err.to_string()));
                return Err(err);
            };
            if let Err(err) = pipe.write(&req.ctx, &body.chunk) {
                let err = FrontendError::message(format!(
                    "failed to write query result body chunk: {err}"
                ));
                pipe.close_writer(Some(err.to_string()));
                return Err(err);
            }
        }
        pipe.close_writer(None);
        Ok(())
    }

    pub async fn receive_result_for_protobuf_request_async(
        &self,
        req: &Arc<FrontendRequest>,
        first_message: QueryResultStreamRequest,
        mut messages: impl futures::Stream<Item = Result<QueryResultStreamRequest, FrontendError>> + Unpin,
    ) -> Result<(), FrontendError> {
        use futures::StreamExt;
        let Some(stream) = req.protobuf_response_stream.clone() else {
            return Err(FrontendError::message("unexpected first message type"));
        };
        struct Finish<'a>(&'a ProtobufResponseStream, &'a Notify);
        impl Drop for Finish<'_> {
            fn drop(&mut self) {
                self.0.close_messages();
                self.1.notify_waiters();
                self.0.stream_context.cancel(FrontendError::EndOfStream);
            }
        }
        let _finish = Finish(&stream, &req.protobuf_response_done);
        stream.mark_response_started();
        stream.write(Some(first_message), None).await?;
        loop {
            let msg = tokio::select! {
                biased;
                msg = messages.next() => msg,
                _ = stream.closed() => {
                    if stream.is_cleanly_completed() {
                        return Ok(());
                    }
                    return Err(FrontendError::StreamClosed);
                }
                _ = stream.stream_context.cancelled() => return Err(stream.stream_context.cause()),
            };
            match msg {
                Some(Ok(message)) => stream.write(Some(message), None).await?,
                None => {
                    if stream.has_undelivered_closed() {
                        return Err(FrontendError::StreamClosed);
                    }
                    return Ok(());
                }
                Some(Err(err)) => {
                    let _ = stream.write(None, Some(err.clone())).await;
                    return Err(err);
                }
            }
        }
    }

    pub async fn receive_result_for_protobuf_request(
        &self,
        req: &Arc<FrontendRequest>,
        first_message: QueryResultStreamRequest,
        mut next: impl FnMut() -> Result<Option<QueryResultStreamRequest>, FrontendError>,
    ) -> Result<(), FrontendError> {
        let messages = futures::stream::iter(std::iter::from_fn(move || next().transpose()));
        self.receive_result_for_protobuf_request_async(req, first_message, messages).await
    }
}

impl FrontendError {
    pub fn failed_precondition(message: impl Into<String>) -> Self {
        Self::Message(message.into())
    }
}

pub fn query_result_metadata(
    query_id: u64,
    code: i32,
    headers: Vec<Header>,
    stats: Option<SafeStats>,
) -> QueryResultStreamRequest {
    QueryResultStreamRequest {
        query_id,
        data: Some(QueryResultData::Metadata(QueryResultMetadata {
            code,
            headers,
            stats,
        })),
    }
}

pub fn query_result_body(query_id: u64, chunk: Vec<u8>) -> QueryResultStreamRequest {
    QueryResultStreamRequest {
        query_id,
        data: Some(QueryResultData::Body(
            mimir_proto::frontendv2pb::QueryResultBody { chunk },
        )),
    }
}

pub fn query_result_evaluate_response(
    query_id: u64,
    response: mimir_proto::querierpb::EvaluateQueryResponse,
) -> QueryResultStreamRequest {
    QueryResultStreamRequest {
        query_id,
        data: Some(QueryResultData::EvaluateQueryResponse(response)),
    }
}

pub fn query_result_error_message(
    query_id: u64,
    error: mimir_proto::querierpb::Error,
) -> QueryResultStreamRequest {
    QueryResultStreamRequest {
        query_id,
        data: Some(QueryResultData::Error(error)),
    }
}

pub fn is_metadata_message(message: &QueryResultStreamRequest) -> bool {
    matches!(message.data, Some(QueryResultData::Metadata(_)))
}

pub fn metadata_of(message: &QueryResultStreamRequest) -> Option<&QueryResultMetadata> {
    match &message.data {
        Some(QueryResultData::Metadata(metadata)) => Some(metadata),
        _ => None,
    }
}

pub fn body_of(message: &QueryResultStreamRequest) -> Option<&[u8]> {
    match &message.data {
        Some(QueryResultData::Body(body)) => Some(body.chunk.as_slice()),
        _ => None,
    }
}

pub fn is_error_message(message: &QueryResultStreamRequest) -> bool {
    matches!(message.data, Some(QueryResultData::Error(_)))
}

#[cfg(test)]
mod cancel_send_tests {
    use super::*;

    #[tokio::test]
    async fn send_cancel_bounded_waits_for_capacity_instead_of_dropping() {
        let (tx, mut rx) = mpsc::channel(1);
        send_cancel_bounded(&tx, 1).await;
        let sender = tokio::spawn({
            let tx = tx.clone();
            async move { send_cancel_bounded(&tx, 2).await }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!sender.is_finished());
        assert_eq!(rx.recv().await.unwrap().query_id, 1);
        sender.await.unwrap();
        assert_eq!(rx.recv().await.unwrap().query_id, 2);
    }

    #[tokio::test]
    async fn send_cancel_bounded_returns_when_worker_gone() {
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        send_cancel_bounded(&tx, 1).await;
    }
}
