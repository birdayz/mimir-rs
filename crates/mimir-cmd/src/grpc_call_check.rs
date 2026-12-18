//! gRPC inflight method limiter (`TapHandle` + `stats.Handler` lifecycle).
//!
//! Ported from github.com/grafana/mimir/pkg/mimir/grpc_call_check.go

use std::sync::Arc;

use mimir_distributor::distributor::{Distributor, RequestState, SharedRequestState};
use parking_lot::Mutex;
use tonic::metadata::MetadataMap;
use tonic::Status;

pub const METADATA_MESSAGE_SIZE: &str = "message-size";
pub const HTTPGRPC_METADATA_METHOD: &str = "httpgrpc-method";
pub const HTTPGRPC_METADATA_URL: &str = "httpgrpc-url";

pub const INGESTER_METHOD_PREFIX: &str = "/cortex.Ingester";
pub const INGESTER_PUSH_METHOD: &str = "/cortex.Ingester/Push";
pub const HTTPGRPC_HANDLE_METHOD: &str = "/httpgrpc.HTTP/Handle";

pub const PROMETHEUS_PUSH_ENDPOINT: &str = "/api/v1/push";
pub const OTLP_PUSH_ENDPOINT: &str = "/otlp/v1/metrics";

/// Ported from `github.com/grafana/dskit/httpgrpc/httpgrpc.go` (`AppendRequestMetadataToContext`).
pub fn append_request_metadata_to_context(
    md: &mut MetadataMap,
    req: &mimir_proto::httpgrpcpb::HttpRequest,
) {
    if let Ok(val) = tonic::metadata::MetadataValue::try_from(req.method.as_str()) {
        md.append(HTTPGRPC_METADATA_METHOD, val);
    }
    if let Ok(val) = tonic::metadata::MetadataValue::try_from(req.url.as_str()) {
        md.append(HTTPGRPC_METADATA_URL, val);
    }
}

pub type FinishFn = Box<dyn FnOnce(Option<&Status>) + Send>;

pub trait PushReceiver: Send + Sync {
    fn start_push_request(&self, request_size: i64) -> Result<(), String>;
    fn prepare_push_request(&self) -> Result<Option<FinishFn>, String>;
    fn finish_push_request(&self);
}

pub trait IngesterReceiver: PushReceiver {
    fn start_read_request(&self, md: &MetadataMap) -> Result<(), String>;
    fn prepare_read_request(&self) -> Result<Option<FinishFn>, String>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RpcCallKind {
    IngesterPush,
    IngesterRead,
    DistributorPush,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct CallContext {
    pub kind: Option<RpcCallKind>,
}

pub type GetIngesterFn = Arc<dyn Fn() -> Option<Arc<dyn IngesterReceiver>> + Send + Sync>;
pub type GetDistributorFn = Arc<dyn Fn() -> Option<Arc<dyn PushReceiver>> + Send + Sync>;

pub struct GrpcInflightMethodLimiter {
    get_ingester: Option<GetIngesterFn>,
    get_distributor: Option<GetDistributorFn>,
}

impl GrpcInflightMethodLimiter {
    pub fn new(
        get_ingester: Option<GetIngesterFn>,
        get_distributor: Option<GetDistributorFn>,
    ) -> Self {
        Self {
            get_ingester,
            get_distributor,
        }
    }

    #[allow(clippy::result_large_err)]
    pub fn rpc_call_starting(
        &self,
        method_name: &str,
        md: Option<&MetadataMap>,
    ) -> Result<CallContext, Status> {
        if let Some(ref get_ing) = self.get_ingester {
            if method_name.starts_with(INGESTER_METHOD_PREFIX) {
                let Some(ing) = get_ing() else {
                    return Err(Status::unavailable("no ingester"));
                };
                let (res, kind) = if method_name == INGESTER_PUSH_METHOD {
                    let size = md.map_or(0, |m| get_message_size(m, METADATA_MESSAGE_SIZE));
                    (ing.start_push_request(size), RpcCallKind::IngesterPush)
                } else {
                    (
                        match md {
                            Some(md) => ing.start_read_request(md),
                            None => ing.start_read_request(&MetadataMap::new()),
                        },
                        RpcCallKind::IngesterRead,
                    )
                };
                if let Err(err) = res {
                    return Err(Status::unavailable(err));
                }
                return Ok(CallContext { kind: Some(kind) });
            }
        }

        if let Some(ref get_dist) = self.get_distributor {
            if method_name == HTTPGRPC_HANDLE_METHOD {
                let http_method = md
                    .map(|m| get_single_metadata(m, HTTPGRPC_METADATA_METHOD))
                    .unwrap_or_default();
                let http_url = md
                    .map(|m| get_single_metadata(m, HTTPGRPC_METADATA_URL))
                    .unwrap_or_default();

                if http_method == "POST"
                    && (http_url.ends_with(PROMETHEUS_PUSH_ENDPOINT)
                        || http_url.ends_with(OTLP_PUSH_ENDPOINT))
                {
                    let Some(dist) = get_dist() else {
                        return Err(Status::unavailable("no distributor"));
                    };
                    let size = md.map_or(0, |m| get_message_size(m, METADATA_MESSAGE_SIZE));
                    if let Err(err) = dist.start_push_request(size) {
                        return Err(Status::unavailable(err));
                    }
                    return Ok(CallContext {
                        kind: Some(RpcCallKind::DistributorPush),
                    });
                }
            }
        }

        Ok(CallContext { kind: None })
    }

    #[allow(clippy::result_large_err)]
    pub fn rpc_call_processing(
        &self,
        ctx: CallContext,
        _method_name: &str,
    ) -> Result<Option<FinishFn>, Status> {
        match ctx.kind {
            Some(RpcCallKind::IngesterPush) => {
                if let Some(ing) = self.get_ingester.as_ref().and_then(|f| f()) {
                    return ing.prepare_push_request().map_err(Status::unavailable);
                }
            }
            Some(RpcCallKind::IngesterRead) => {
                if let Some(ing) = self.get_ingester.as_ref().and_then(|f| f()) {
                    return ing.prepare_read_request().map_err(Status::unavailable);
                }
            }
            _ => {}
        }
        Ok(None)
    }

    pub fn rpc_call_finished(&self, ctx: CallContext) {
        match ctx.kind {
            Some(RpcCallKind::IngesterPush) => {
                // Upstream pkg/mimir/grpc_call_check.go panics on nil receiver in RPCCallFinished,
                // asserted directly by TestGrpcInflightMethodLimiter.
                let ing = self
                    .get_ingester
                    .as_ref()
                    .and_then(|f| f())
                    .expect("ingester receiver missing on RPCCallFinished");
                ing.finish_push_request();
            }
            Some(RpcCallKind::DistributorPush) => {
                // Upstream pkg/mimir/grpc_call_check.go panics on nil receiver in RPCCallFinished,
                // asserted directly by TestGrpcInflightMethodLimiter.
                let dist = self
                    .get_distributor
                    .as_ref()
                    .and_then(|f| f())
                    .expect("distributor receiver missing on RPCCallFinished");
                dist.finish_push_request();
            }
            _ => {}
        }
    }
}

fn get_single_metadata(md: &MetadataMap, key: &str) -> String {
    let values: Vec<_> = md.get_all(key).iter().collect();
    if values.len() != 1 {
        return String::new();
    }
    values[0].to_str().unwrap_or_default().to_string()
}

fn get_message_size(md: &MetadataMap, key: &str) -> i64 {
    let val = get_single_metadata(md, key);
    if val.is_empty() {
        return 0;
    }
    val.parse::<i64>().unwrap_or(0)
}

// ============================================================================
// github.com/grafana/dskit/server/limits.go (GrpcInflightLimitCheck)
// ============================================================================

pub const UNPROCESSED_REQUEST_CHECK_TIMEOUT: std::time::Duration =
    std::time::Duration::from_secs(10);

/// Ported from `dskit/server/limits.go` (`GrpcInflightMethodLimiter`).
pub trait DskitGrpcMethodLimiter: Send + Sync + 'static {
    type CallCtx: Clone + Send + Sync + 'static;

    #[allow(clippy::result_large_err)]
    fn rpc_call_starting(
        &self,
        method_name: &str,
        md: &MetadataMap,
    ) -> Result<Self::CallCtx, Status>;

    #[allow(clippy::result_large_err)]
    fn rpc_call_processing(
        &self,
        ctx: &Self::CallCtx,
        method_name: &str,
    ) -> Result<Option<FinishFn>, Status>;

    fn rpc_call_finished(&self, ctx: &Self::CallCtx);

    /// Whether this call needs the early-abort timer. Untracked methods must
    /// not allocate a timer per RPC.
    fn tracks_call(_ctx: &Self::CallCtx) -> bool {
        true
    }
}

/// Ported from `dskit/server/limits.go` (`isMethodNameValid`).
pub fn is_method_name_valid(mut method: &str) -> bool {
    if let Some(stripped) = method.strip_prefix('/') {
        method = stripped;
    }
    method.rfind('/').is_some()
}

/// Mockable timer handle matching `dskit/server/limits.go` (`testableTimer`).
pub struct TestableTimer {
    stop_fn: Box<dyn FnOnce() -> bool + Send + Sync>,
}

impl TestableTimer {
    pub fn new(stop_fn: impl FnOnce() -> bool + Send + Sync + 'static) -> Self {
        Self {
            stop_fn: Box::new(stop_fn),
        }
    }

    pub fn stop(self) -> bool {
        (self.stop_fn)()
    }
}

pub type TimeAfterFuncMock = Arc<
    dyn Fn(std::time::Duration, Box<dyn FnOnce() + Send + Sync>) -> TestableTimer + Send + Sync,
>;

/// Per-RPC state tracked between `TapHandle`, `HandleRPC(InHeader)`, and `HandleRPC(End)`.
pub struct LimitCheckerState<C> {
    pub call_ctx: C,
    pub full_method: String,
    headers_processed: std::sync::atomic::AtomicBool,
    rpc_call_finished_once: std::sync::Once,
    non_processed_timer: parking_lot::Mutex<Option<TestableTimer>>,
}

impl<C> LimitCheckerState<C> {
    pub fn mark_headers_processed(&self) {
        self.headers_processed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    pub fn headers_were_processed(&self) -> bool {
        self.headers_processed
            .load(std::sync::atomic::Ordering::Acquire)
    }
}

/// Runs the `HandleRPC(End)` cleanup exactly once when the response future completes or is
/// dropped (client disconnect / server shutdown).
pub struct InflightGuard<L: DskitGrpcMethodLimiter> {
    check: Arc<GrpcInflightLimitCheck<L>>,
    state: Arc<LimitCheckerState<L::CallCtx>>,
    is_done: Arc<std::sync::atomic::AtomicBool>,
}

impl<L: DskitGrpcMethodLimiter> InflightGuard<L> {
    pub fn new(
        check: Arc<GrpcInflightLimitCheck<L>>,
        state: Arc<LimitCheckerState<L::CallCtx>>,
        is_done: Arc<std::sync::atomic::AtomicBool>,
    ) -> Self {
        Self {
            check,
            state,
            is_done,
        }
    }

    pub fn finish(self) {
        self.is_done
            .store(true, std::sync::atomic::Ordering::Release);
        self.check.handle_rpc_end(&self.state);
        self.state.mark_headers_processed();
    }
}

impl<L: DskitGrpcMethodLimiter> Drop for InflightGuard<L> {
    fn drop(&mut self) {
        self.is_done
            .store(true, std::sync::atomic::Ordering::Release);
        self.check.handle_rpc_end(&self.state);
    }
}

struct ActiveTimerGuard {
    active: Arc<std::sync::atomic::AtomicUsize>,
    released: Arc<std::sync::atomic::AtomicBool>,
}

impl ActiveTimerGuard {
    fn release(&mut self) {
        if !self
            .released
            .swap(true, std::sync::atomic::Ordering::AcqRel)
        {
            self.active
                .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
}

impl Drop for ActiveTimerGuard {
    fn drop(&mut self) {
        self.release();
    }
}

/// Ported from `github.com/grafana/dskit/server/limits.go` (`grpcInflightLimitCheck`).
pub struct GrpcInflightLimitCheck<L: DskitGrpcMethodLimiter> {
    limiter: Arc<L>,
    pub time_after_func_mock: Option<TimeAfterFuncMock>,
    timeout: std::time::Duration,
    active_timers: Arc<std::sync::atomic::AtomicUsize>,
}

impl<L: DskitGrpcMethodLimiter> GrpcInflightLimitCheck<L> {
    pub fn new(limiter: Arc<L>) -> Self {
        Self {
            limiter,
            time_after_func_mock: None,
            timeout: UNPROCESSED_REQUEST_CHECK_TIMEOUT,
            active_timers: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }

    pub fn with_time_after_mock(mut self, mock: TimeAfterFuncMock) -> Self {
        self.time_after_func_mock = Some(mock);
        self
    }

    pub fn with_timeout(mut self, timeout: std::time::Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Timers that have been scheduled but have neither fired nor been aborted.
    pub fn active_timer_count(&self) -> usize {
        self.active_timers
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub fn has_timer_for_test(state: &LimitCheckerState<L::CallCtx>) -> bool {
        state.non_processed_timer.lock().is_some()
    }

    #[allow(clippy::result_large_err)]
    pub fn tap_handle(
        &self,
        full_method_name: &str,
        md: &MetadataMap,
        is_ctx_done: Arc<dyn Fn() -> bool + Send + Sync>,
    ) -> Result<Option<Arc<LimitCheckerState<L::CallCtx>>>, Status> {
        if !is_method_name_valid(full_method_name) {
            return Ok(None);
        }
        let call_ctx = self.limiter.rpc_call_starting(full_method_name, md)?;
        let tracked = L::tracks_call(&call_ctx);
        let state = Arc::new(LimitCheckerState {
            call_ctx,
            full_method: full_method_name.to_string(),
            headers_processed: std::sync::atomic::AtomicBool::new(false),
            rpc_call_finished_once: std::sync::Once::new(),
            non_processed_timer: parking_lot::Mutex::new(None),
        });

        let limiter_cb = Arc::clone(&self.limiter);
        let state_cb = Arc::clone(&state);
        let is_done_cb = Arc::clone(&is_ctx_done);
        let check_cb: Box<dyn FnOnce() + Send + Sync> = Box::new(move || {
            if state_cb.headers_were_processed() {
                return;
            }
            if is_done_cb() {
                state_cb.rpc_call_finished_once.call_once(|| {
                    limiter_cb.rpc_call_finished(&state_cb.call_ctx);
                });
            }
        });

        if !tracked {
            return Ok(Some(state));
        }

        let timer = if let Some(ref mock) = self.time_after_func_mock {
            mock(self.timeout, check_cb)
        } else {
            // Go uses time.AfterFunc; Rust must not burn an OS thread per RPC.
            // A Tokio timer is aborted as soon as HandleRPC(InHeader) arrives.
            let Ok(runtime) = tokio::runtime::Handle::try_current() else {
                return Ok(Some(state));
            };
            let active = Arc::clone(&self.active_timers);
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let fired_in_task = Arc::clone(&fired);
            let timeout = self.timeout;
            // Publish the timer synchronously. The shared release flag makes
            // abort-before-first-poll and normal completion exactly-once.
            active.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let task_guard = ActiveTimerGuard {
                active: Arc::clone(&active),
                released: Arc::clone(&released),
            };
            let mut abort_guard = ActiveTimerGuard { active, released };
            let task = runtime.spawn(async move {
                let _active = task_guard;
                tokio::time::sleep(timeout).await;
                if !fired_in_task.swap(true, std::sync::atomic::Ordering::AcqRel) {
                    check_cb();
                }
            });
            TestableTimer::new(move || {
                if fired.load(std::sync::atomic::Ordering::Acquire) {
                    return false;
                }
                task.abort();
                abort_guard.release();
                true
            })
        };
        *state.non_processed_timer.lock() = Some(timer);
        Ok(Some(state))
    }

    pub fn handle_rpc_in_header(&self, state: &LimitCheckerState<L::CallCtx>) {
        if let Some(timer) = state.non_processed_timer.lock().take() {
            if !timer.stop() {
                state.mark_headers_processed();
            }
        }
    }

    pub fn handle_rpc_end(&self, state: &LimitCheckerState<L::CallCtx>) {
        state.rpc_call_finished_once.call_once(|| {
            self.limiter.rpc_call_finished(&state.call_ctx);
        });
    }

    #[allow(clippy::result_large_err)]
    pub fn rpc_call_processing(
        &self,
        state: &LimitCheckerState<L::CallCtx>,
        method_name: &str,
    ) -> Result<Option<FinishFn>, Status> {
        self.limiter
            .rpc_call_processing(&state.call_ctx, method_name)
    }
}

impl DskitGrpcMethodLimiter for GrpcInflightMethodLimiter {
    type CallCtx = CallContext;

    #[allow(clippy::result_large_err)]
    fn rpc_call_starting(
        &self,
        method_name: &str,
        md: &MetadataMap,
    ) -> Result<Self::CallCtx, Status> {
        GrpcInflightMethodLimiter::rpc_call_starting(self, method_name, Some(md))
    }

    #[allow(clippy::result_large_err)]
    fn rpc_call_processing(
        &self,
        ctx: &Self::CallCtx,
        method_name: &str,
    ) -> Result<Option<FinishFn>, Status> {
        GrpcInflightMethodLimiter::rpc_call_processing(self, *ctx, method_name)
    }

    fn rpc_call_finished(&self, ctx: &Self::CallCtx) {
        GrpcInflightMethodLimiter::rpc_call_finished(self, *ctx)
    }

    fn tracks_call(ctx: &Self::CallCtx) -> bool {
        ctx.kind.is_some()
    }
}

// ============================================================================
// Production adapters: Distributor and Ingester receiver implementations.
// ============================================================================

/// Per-RPC context of the production gRPC method limiter. Unlike `CallContext`, it carries
/// the request state that `start_push_request` admitted, matching Go's context value.
#[derive(Clone)]
pub enum MimirCallCtx {
    None,
    Distributor(SharedRequestState),
    IngesterPush(Arc<Mutex<Option<mimir_ingester::push::PushTapPermit>>>),
    IngesterRead(Arc<Mutex<Option<mimir_ingester::query::ReadTapPermit>>>),
}

/// Production implementation of dskit's `GrpcInflightMethodLimiter`, wiring the Distributor
/// and Ingester receivers into the gRPC server's TapHandle/stats lifecycle.
pub struct MimirGrpcMethodLimiter {
    pub ingester: Option<Arc<mimir_ingester::Ingester>>,
    pub distributor: Option<Arc<Distributor>>,
}

impl MimirGrpcMethodLimiter {
    pub fn new(
        ingester: Option<Arc<mimir_ingester::Ingester>>,
        distributor: Option<Arc<Distributor>>,
    ) -> Self {
        Self {
            ingester,
            distributor,
        }
    }

    fn ingester_headers(md: &MetadataMap) -> http::HeaderMap {
        md.iter()
            .filter_map(|kv| match kv {
                tonic::metadata::KeyAndValueRef::Ascii(k, v) => {
                    v.to_str().ok().map(|v| (k.as_str(), v))
                }
                _ => None,
            })
            .filter_map(|(k, v)| {
                let name = http::HeaderName::from_bytes(k.as_bytes()).ok()?;
                let value = http::HeaderValue::from_str(v).ok()?;
                Some((name, value))
            })
            .collect()
    }
}

impl DskitGrpcMethodLimiter for MimirGrpcMethodLimiter {
    type CallCtx = MimirCallCtx;

    #[allow(clippy::result_large_err)]
    fn rpc_call_starting(
        &self,
        method_name: &str,
        md: &MetadataMap,
    ) -> Result<Self::CallCtx, Status> {
        if let Some(ing) = self.ingester.as_ref() {
            if method_name.starts_with(INGESTER_METHOD_PREFIX) {
                if method_name == INGESTER_PUSH_METHOD {
                    let size = get_message_size(md, METADATA_MESSAGE_SIZE);
                    let permit = ing
                        .try_start_push_tap(size)
                        .map_err(|e| Status::unavailable(e.to_string()))?;
                    return Ok(MimirCallCtx::IngesterPush(Arc::new(Mutex::new(Some(
                        permit,
                    )))));
                }
                let headers = Self::ingester_headers(md);
                let permit = ing
                    .try_start_read_tap(&headers)
                    .map_err(|e| Status::unavailable(e.to_string()))?;
                return Ok(MimirCallCtx::IngesterRead(Arc::new(Mutex::new(Some(
                    permit,
                )))));
            }
        }

        if let Some(dist) = self.distributor.as_ref() {
            if method_name == HTTPGRPC_HANDLE_METHOD {
                let http_method = get_single_metadata(md, HTTPGRPC_METADATA_METHOD);
                let http_url = get_single_metadata(md, HTTPGRPC_METADATA_URL);
                if http_method == "POST"
                    && (http_url.ends_with(PROMETHEUS_PUSH_ENDPOINT)
                        || http_url.ends_with(OTLP_PUSH_ENDPOINT))
                {
                    let size = get_message_size(md, METADATA_MESSAGE_SIZE);
                    let state = SharedRequestState::new(RequestState::default());
                    {
                        let mut guard = state.lock();
                        if let Err(err) = dist.start_push_request(&mut guard, size) {
                            return Err(Status::unavailable(err.to_string()));
                        }
                    }
                    return Ok(MimirCallCtx::Distributor(state));
                }
            }
        }

        Ok(MimirCallCtx::None)
    }

    #[allow(clippy::result_large_err)]
    fn rpc_call_processing(
        &self,
        _ctx: &Self::CallCtx,
        _method_name: &str,
    ) -> Result<Option<FinishFn>, Status> {
        // The blocking reactive-limiter permits are acquired inside the ingester's existing
        // push/read handler entrypoints.
        Ok(None)
    }

    fn rpc_call_finished(&self, ctx: &Self::CallCtx) {
        match ctx {
            MimirCallCtx::Distributor(state) => {
                if let Some(dist) = self.distributor.as_ref() {
                    let guard = state.lock();
                    dist.finish_push_request(&guard);
                }
            }
            MimirCallCtx::IngesterPush(slot) => {
                if let Some(p) = slot.lock().take() {
                    p.finish(None);
                }
            }
            MimirCallCtx::IngesterRead(slot) => {
                if let Some(p) = slot.lock().take() {
                    if p.is_prepared() {
                        p.finish(false);
                    } else {
                        p.abort();
                    }
                }
            }
            MimirCallCtx::None => {}
        }
    }

    fn tracks_call(ctx: &Self::CallCtx) -> bool {
        !matches!(ctx, MimirCallCtx::None)
    }
}

#[cfg(test)]
mod pr131_timer_tests {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    use tonic::metadata::MetadataMap;

    use super::{DskitGrpcMethodLimiter, FinishFn, GrpcInflightLimitCheck};

    struct NoopLimiter;

    impl DskitGrpcMethodLimiter for NoopLimiter {
        type CallCtx = ();

        fn rpc_call_starting(&self, _: &str, _: &MetadataMap) -> Result<(), tonic::Status> {
            Ok(())
        }

        fn rpc_call_processing(&self, _: &(), _: &str) -> Result<Option<FinishFn>, tonic::Status> {
            Ok(None)
        }

        fn rpc_call_finished(&self, _: &()) {}

        fn tracks_call(_: &()) -> bool {
            false
        }
    }

    struct TrackedLimiter(Arc<AtomicUsize>);

    impl DskitGrpcMethodLimiter for TrackedLimiter {
        type CallCtx = ();

        fn rpc_call_starting(&self, _: &str, _: &MetadataMap) -> Result<(), tonic::Status> {
            Ok(())
        }

        fn rpc_call_processing(&self, _: &(), _: &str) -> Result<Option<FinishFn>, tonic::Status> {
            Ok(None)
        }

        fn rpc_call_finished(&self, _: &()) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn untracked_rpcs_complete_without_timer_or_threads() {
        let check = GrpcInflightLimitCheck::new(Arc::new(NoopLimiter));
        for _ in 0..200 {
            let state = check
                .tap_handle(
                    "/test.Service/Unary",
                    &MetadataMap::new(),
                    Arc::new(|| false),
                )
                .unwrap()
                .unwrap();
            assert!(!GrpcInflightLimitCheck::<NoopLimiter>::has_timer_for_test(
                &state
            ));
            check.handle_rpc_in_header(&state);
            check.handle_rpc_end(&state);
        }
        assert_eq!(check.active_timer_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tracked_rpcs_cancel_timers_without_leaking() {
        let check =
            GrpcInflightLimitCheck::new(Arc::new(TrackedLimiter(Arc::new(AtomicUsize::new(0)))))
                .with_timeout(Duration::from_secs(60));
        for _ in 0..200 {
            let state = check
                .tap_handle(
                    "/test.Service/Tracked",
                    &MetadataMap::new(),
                    Arc::new(|| false),
                )
                .unwrap()
                .unwrap();
            assert!(GrpcInflightLimitCheck::<TrackedLimiter>::has_timer_for_test(&state));
            check.handle_rpc_in_header(&state);
            check.handle_rpc_end(&state);
        }
        for _ in 0..1000 {
            if check.active_timer_count() == 0 {
                break;
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(check.active_timer_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn tracked_timeout_still_fires_when_exceeded() {
        let finished = Arc::new(AtomicUsize::new(0));
        let done = Arc::new(AtomicBool::new(true));
        let check = GrpcInflightLimitCheck::new(Arc::new(TrackedLimiter(Arc::clone(&finished))))
            .with_timeout(Duration::from_millis(10));
        let state = check
            .tap_handle(
                "/test.Service/Slow",
                &MetadataMap::new(),
                Arc::new(move || done.load(Ordering::SeqCst)),
            )
            .unwrap()
            .unwrap();
        assert!(GrpcInflightLimitCheck::<TrackedLimiter>::has_timer_for_test(&state));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(finished.load(Ordering::SeqCst), 1, "timeout did not fire");
        assert_eq!(check.active_timer_count(), 0);
    }
}
