//! Replication set result, context, and inflight instance trackers.
//!
//! Ported from:
//! - github.com/grafana/dskit/ring/replication_set_tracker.go
//! - github.com/grafana/dskit/cancellation (error wrapping for context cancellation causes)

use std::any::{Any, TypeId};
use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

use mimir_proto::ringpb::InstanceDesc;
use parking_lot::Mutex;
use rand::seq::SliceRandom;
use tokio::sync::{watch, Notify};

use super::replication_strategy::ReplicationSet;

pub type BoxDynError = Arc<dyn std::error::Error + Send + Sync>;
type ReleaseChannel = (watch::Sender<Option<bool>>, watch::Receiver<Option<bool>>);
pub type ZoneSorter = Arc<dyn Fn(Vec<String>) -> Vec<String> + Send + Sync>;

/// Structured logger hook matching `go-kit/log` assertions in `replication_set_test.go` and
/// `replication_set_tracker_test.go`.
pub trait TrackerLogger: Send + Sync {
    fn log(&self, level: &str, msg: &str, fields: &[(&str, String)]);
}

#[derive(Default)]
pub struct NoopTrackerLogger;

impl TrackerLogger for NoopTrackerLogger {
    #[inline]
    fn log(&self, _level: &str, _msg: &str, _fields: &[(&str, String)]) {}
}

/// Standard context cancellation / deadline error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ContextError {
    Canceled,
    DeadlineExceeded,
}

impl fmt::Display for ContextError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Canceled => f.write_str("context canceled"),
            Self::DeadlineExceeded => f.write_str("context deadline exceeded"),
        }
    }
}

impl std::error::Error for ContextError {}

/// Cancellation error matching `dskit/cancellation.NewErrorf`, whose `Display` formats as
/// `"context canceled: <cause>"` and `source()` exposes `ContextError::Canceled` (or wraps cause).
#[derive(Debug, Clone)]
pub struct CancellationError {
    pub msg: String,
}

impl CancellationError {
    pub fn new(msg: impl Into<String>) -> Self {
        Self { msg: msg.into() }
    }
}

impl fmt::Display for CancellationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "context canceled: {}", self.msg)
    }
}

impl std::error::Error for CancellationError {}

/// Error returned by `await_start` when an instance's request is no longer needed because quorum
/// has already been reached.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrResultNotNeeded;

impl fmt::Display for ErrResultNotNeeded {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("result from this instance is not needed")
    }
}

impl std::error::Error for ErrResultNotNeeded {}

// ---------------------------------------------------------------------------
// RingContext (Go context.Context with WithCancelCause / WithTimeoutCause / WithValue)
// ---------------------------------------------------------------------------

type OnCancelHook = Box<dyn FnOnce(Option<BoxDynError>) + Send + Sync>;

#[derive(Default)]
struct CancelPayload {
    canceled: bool,
    base_err: Option<ContextError>,
    cause: Option<BoxDynError>,
}

struct CancelState {
    canceled: AtomicBool,
    payload: Mutex<CancelPayload>,
    deadline: Option<tokio::time::Instant>,
    deadline_cause: Option<BoxDynError>,
    notify: Notify,
    children: Mutex<Vec<Weak<CancelState>>>,
    parent: Option<Arc<CancelState>>,
    on_cancel: Mutex<Option<OnCancelHook>>,
}

impl fmt::Debug for CancelState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancelState")
            .field("canceled", &self.canceled.load(Ordering::Relaxed))
            .field("deadline", &self.deadline)
            .finish()
    }
}

impl CancelState {
    fn snapshot_payload(&self) -> (Option<ContextError>, Option<BoxDynError>) {
        let p = self.payload.lock();
        (p.base_err.clone(), p.cause.clone())
    }

    fn check_deadline_expired(&self) {
        if let Some(dl) = self.deadline {
            if tokio::time::Instant::now() >= dl && !self.canceled.load(Ordering::Acquire) {
                let cause = self
                    .deadline_cause
                    .clone()
                    .unwrap_or_else(|| Arc::new(ContextError::DeadlineExceeded));
                self.cancel_with(Some(ContextError::DeadlineExceeded), Some(cause));
            }
        }
    }

    fn propagate_cancel(&self) {
        let children = {
            let mut g = self.children.lock();
            std::mem::take(&mut *g)
        };
        let (parent_base, parent_cause) = self.snapshot_payload();
        for weak in children {
            if let Some(child) = weak.upgrade() {
                child.cancel_with(parent_base.clone(), parent_cause.clone());
            }
        }
    }

    fn cancel_with(&self, base: Option<ContextError>, cause: Option<BoxDynError>) {
        let committed_cause = {
            let mut p = self.payload.lock();
            if p.canceled {
                return;
            }
            p.base_err = Some(base.unwrap_or(ContextError::Canceled));
            let c = cause.unwrap_or_else(|| Arc::new(ContextError::Canceled));
            p.cause = Some(Arc::clone(&c));
            p.canceled = true;
            // Publish done AFTER base_err and cause are stored so any observer seeing
            // canceled == true immediately sees the exact cause.
            self.canceled.store(true, Ordering::Release);
            c
        };
        if let Some(cb) = self.on_cancel.lock().take() {
            cb(Some(committed_cause));
        }
        self.notify.notify_waiters();
        self.propagate_cancel();
    }

    fn is_done(&self) -> bool {
        if let Some(p) = &self.parent {
            p.check_deadline_expired();
            if p.canceled.load(Ordering::Acquire) {
                let (base, cause) = p.snapshot_payload();
                self.cancel_with(base, cause);
            }
        }
        self.check_deadline_expired();
        self.canceled.load(Ordering::Acquire)
    }
}

/// Hierarchical cancellation & value context matching Go `context.Context`.
#[derive(Clone, Debug)]
pub struct RingContext {
    state: Arc<CancelState>,
    values: HashMap<TypeId, Arc<dyn Any + Send + Sync>>,
}

#[derive(Clone)]
pub struct CancelCauseFunc {
    state: Arc<CancelState>,
}

impl CancelCauseFunc {
    pub fn cancel(&self, cause: Option<BoxDynError>) {
        self.state.cancel_with(Some(ContextError::Canceled), cause);
    }
}

impl Default for RingContext {
    fn default() -> Self {
        Self::background()
    }
}

impl RingContext {
    pub fn background() -> Self {
        Self {
            state: Arc::new(CancelState {
                canceled: AtomicBool::new(false),
                payload: Mutex::new(CancelPayload::default()),
                deadline: None,
                deadline_cause: None,
                notify: Notify::new(),
                children: Mutex::new(Vec::new()),
                parent: None,
                on_cancel: Mutex::new(None),
            }),
            values: HashMap::new(),
        }
    }

    pub fn with_cancel(&self) -> (Self, CancelCauseFunc) {
        self.with_cancel_cause()
    }

    pub fn with_cancel_cause(&self) -> (Self, CancelCauseFunc) {
        self.with_cancel_cause_inner(None)
    }

    pub fn with_cancel_cause_hook<F>(&self, on_cancel: F) -> (Self, CancelCauseFunc)
    where
        F: FnOnce(Option<BoxDynError>) + Send + Sync + 'static,
    {
        self.with_cancel_cause_inner(Some(Box::new(on_cancel)))
    }

    fn with_cancel_cause_inner(
        &self,
        on_cancel: Option<OnCancelHook>,
    ) -> (Self, CancelCauseFunc) {
        let child_state = Arc::new(CancelState {
            canceled: AtomicBool::new(false),
            payload: Mutex::new(CancelPayload::default()),
            deadline: self.state.deadline,
            deadline_cause: self.state.deadline_cause.clone(),
            notify: Notify::new(),
            children: Mutex::new(Vec::new()),
            parent: Some(Arc::clone(&self.state)),
            on_cancel: Mutex::new(on_cancel),
        });
        // Check deadline/parent cancellation BEFORE locking `self.state.children` to avoid
        // re-entrantly locking `self.state.children` inside `propagate_cancel`.
        let mut parent_done = self.state.is_done();
        if !parent_done {
            let mut children = self.state.children.lock();
            if self.state.canceled.load(Ordering::Acquire) {
                parent_done = true;
            } else {
                children.retain(|w| w.strong_count() > 0);
                children.push(Arc::downgrade(&child_state));
            }
        }
        if parent_done {
            let (base, cause) = self.state.snapshot_payload();
            child_state.cancel_with(base, cause);
        }
        let cancel = CancelCauseFunc {
            state: Arc::clone(&child_state),
        };
        (
            Self {
                state: child_state,
                values: self.values.clone(),
            },
            cancel,
        )
    }

    pub fn with_timeout(&self, timeout: Duration) -> (Self, CancelCauseFunc) {
        self.with_deadline_inner(tokio::time::Instant::now() + timeout, None)
    }

    pub fn with_timeout_cause(&self, timeout: Duration, cause: BoxDynError) -> (Self, CancelCauseFunc) {
        self.with_deadline_inner(tokio::time::Instant::now() + timeout, Some(cause))
    }

    pub fn with_deadline(&self, deadline: tokio::time::Instant) -> (Self, CancelCauseFunc) {
        self.with_deadline_inner(deadline, None)
    }

    pub fn with_deadline_cause(
        &self,
        deadline: tokio::time::Instant,
        cause: BoxDynError,
    ) -> (Self, CancelCauseFunc) {
        self.with_deadline_inner(deadline, Some(cause))
    }

    fn with_deadline_inner(
        &self,
        dl: tokio::time::Instant,
        deadline_cause: Option<BoxDynError>,
    ) -> (Self, CancelCauseFunc) {
        let (effective_dl, effective_cause) = match self.state.deadline {
            Some(pdl) if pdl < dl => (pdl, self.state.deadline_cause.clone()),
            _ => (dl, deadline_cause),
        };
        let child_state = Arc::new(CancelState {
            canceled: AtomicBool::new(false),
            payload: Mutex::new(CancelPayload::default()),
            deadline: Some(effective_dl),
            deadline_cause: effective_cause,
            notify: Notify::new(),
            children: Mutex::new(Vec::new()),
            parent: Some(Arc::clone(&self.state)),
            on_cancel: Mutex::new(None),
        });
        let mut parent_done = self.state.is_done();
        if !parent_done {
            let mut children = self.state.children.lock();
            if self.state.canceled.load(Ordering::Acquire) {
                parent_done = true;
            } else {
                children.retain(|w| w.strong_count() > 0);
                children.push(Arc::downgrade(&child_state));
            }
        }
        if parent_done {
            let (base, cause) = self.state.snapshot_payload();
            child_state.cancel_with(base, cause);
        }
        child_state.check_deadline_expired();
        let cancel = CancelCauseFunc {
            state: Arc::clone(&child_state),
        };
        (
            Self {
                state: child_state,
                values: self.values.clone(),
            },
            cancel,
        )
    }

    pub fn with_value<K: 'static, V: Send + Sync + 'static>(&self, val: V) -> Self {
        let mut next = self.clone();
        next.values.insert(TypeId::of::<K>(), Arc::new(val));
        next
    }

    pub fn value<K: 'static, V: Send + Sync + 'static>(&self) -> Option<Arc<V>> {
        self.values
            .get(&TypeId::of::<K>())
            .and_then(|v| Arc::clone(v).downcast::<V>().ok())
    }

    pub fn err(&self) -> Option<ContextError> {
        if self.state.is_done() {
            self.state
                .payload
                .lock()
                .base_err
                .clone()
                .or(Some(ContextError::Canceled))
        } else {
            None
        }
    }

    pub fn cause(&self) -> Option<BoxDynError> {
        if self.state.is_done() {
            self.state
                .payload
                .lock()
                .cause
                .clone()
                .or_else(|| Some(Arc::new(ContextError::Canceled)))
        } else {
            None
        }
    }

    pub fn is_canceled(&self) -> bool {
        self.state.is_done()
    }

    pub fn deadline(&self) -> Option<tokio::time::Instant> {
        self.state.deadline
    }

    pub async fn done(&self) {
        loop {
            if self.state.is_done() {
                return;
            }
            let notified = self.state.notify.notified();
            tokio::pin!(notified);
            // Register in the waiter list BEFORE re-checking state so a concurrent
            // cancel_with() -> notify_waiters() can never lose the wakeup.
            notified.as_mut().enable();
            if self.state.is_done() {
                return;
            }
            match self.state.deadline {
                Some(dl) => {
                    tokio::select! {
                        _ = notified.as_mut() => {}
                        _ = tokio::time::sleep_until(dl) => {
                            self.state.check_deadline_expired();
                            return;
                        }
                    }
                }
                None => {
                    notified.await;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tracker traits
// ---------------------------------------------------------------------------

pub trait ReplicationSetResultTracker: Send + Sync {
    fn done(&self, instance_idx: Option<usize>, err: Option<&dyn std::error::Error>);
    fn succeeded(&self) -> bool;
    fn failed(&self) -> bool;
    fn should_include_result_from(&self, instance_idx: usize) -> bool;
    fn start_minimum_requests(&self);
    fn start_additional_requests(&self);
    fn start_all_requests(&self);
    fn await_start(
        &self,
        ctx: &RingContext,
        instance_idx: usize,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), BoxDynError>> + Send + '_>>;
}

pub trait ReplicationSetContextTracker: Send + Sync {
    fn context_for(&self, instance_idx: usize) -> (RingContext, CancelCauseFunc);
    fn cancel_context_for(&self, instance_idx: usize, cause: Option<BoxDynError>);
    fn cancel_all_contexts(&self, cause: Option<BoxDynError>);
}

// ---------------------------------------------------------------------------
// DefaultResultTracker
// ---------------------------------------------------------------------------

struct DefaultResultInner {
    min_succeeded: usize,
    num_succeeded: usize,
    num_errors: usize,
    max_errors: usize,
    pending_instances: Vec<usize>,
}

pub struct DefaultResultTracker {
    instances: Vec<InstanceDesc>,
    release_txs: Vec<ReleaseChannel>,
    inner: Mutex<DefaultResultInner>,
    logger: Arc<dyn TrackerLogger>,
}

impl DefaultResultTracker {
    pub fn new(
        instances: Vec<InstanceDesc>,
        max_errors: usize,
        logger: Option<Arc<dyn TrackerLogger>>,
    ) -> Self {
        let min_succeeded = instances.len().saturating_sub(max_errors);
        let release_txs = (0..instances.len())
            .map(|_| watch::channel(None))
            .collect();
        Self {
            instances,
            release_txs,
            inner: Mutex::new(DefaultResultInner {
                min_succeeded,
                num_succeeded: 0,
                num_errors: 0,
                max_errors,
                pending_instances: Vec::new(),
            }),
            logger: logger.unwrap_or_else(|| Arc::new(NoopTrackerLogger)),
        }
    }

    fn on_succeeded_locked(&self, inner: &mut DefaultResultInner) {
        for idx in inner.pending_instances.drain(..) {
            if let Some((tx, _)) = self.release_txs.get(idx) {
                let _ = tx.send_replace(Some(false));
            }
        }
    }

    fn start_additional_requests_due_to_locked(&self, inner: &mut DefaultResultInner, reason: &str) {
        if !inner.pending_instances.is_empty() {
            let idx = inner.pending_instances.remove(0);
            let inst = &self.instances[idx];
            self.logger.log(
                "debug",
                "starting request to instance",
                &[
                    ("reason", reason.to_string()),
                    ("instanceAddr", inst.addr.clone()),
                    ("instanceID", inst.id.clone()),
                ],
            );
            let _ = self.release_txs[idx].0.send_replace(Some(true));
        }
    }
}

impl ReplicationSetResultTracker for DefaultResultTracker {
    fn done(&self, instance_idx: Option<usize>, err: Option<&dyn std::error::Error>) {
        let mut inner = self.inner.lock();
        if let Some(e) = err {
            let (addr, id) = instance_idx
                .and_then(|idx| self.instances.get(idx))
                .map(|i| (i.addr.clone(), i.id.clone()))
                .unwrap_or_default();
            self.logger.log(
                "warn",
                "instance failed",
                &[
                    ("instanceAddr", addr),
                    ("instanceID", id),
                    ("err", e.to_string()),
                ],
            );
            inner.num_errors += 1;
            self.start_additional_requests_due_to_locked(&mut inner, "failure of other instance");
        } else {
            inner.num_succeeded += 1;
            if inner.num_succeeded >= inner.min_succeeded {
                self.on_succeeded_locked(&mut inner);
            }
        }
    }

    fn succeeded(&self) -> bool {
        let inner = self.inner.lock();
        inner.num_succeeded >= inner.min_succeeded
    }

    fn failed(&self) -> bool {
        let inner = self.inner.lock();
        inner.num_errors > inner.max_errors
    }

    fn should_include_result_from(&self, _instance_idx: usize) -> bool {
        true
    }

    fn start_minimum_requests(&self) {
        let mut inner = self.inner.lock();
        let mut order: Vec<usize> = (0..self.instances.len()).collect();
        order.shuffle(&mut rand::thread_rng());
        inner.pending_instances = Vec::with_capacity(inner.max_errors);

        for idx in order {
            if inner.pending_instances.len() < inner.max_errors {
                inner.pending_instances.push(idx);
            } else {
                let inst = &self.instances[idx];
                self.logger.log(
                    "debug",
                    "starting request to instance",
                    &[
                        ("reason", "initial requests".to_string()),
                        ("instanceAddr", inst.addr.clone()),
                        ("instanceID", inst.id.clone()),
                    ],
                );
                let _ = self.release_txs[idx].0.send_replace(Some(true));
            }
        }

        if inner.num_succeeded >= inner.min_succeeded {
            self.on_succeeded_locked(&mut inner);
        }
    }

    fn start_additional_requests(&self) {
        let mut inner = self.inner.lock();
        self.start_additional_requests_due_to_locked(&mut inner, "hedging");
    }

    fn start_all_requests(&self) {
        for (idx, inst) in self.instances.iter().enumerate() {
            self.logger.log(
                "debug",
                "starting request to instance",
                &[
                    ("reason", "initial requests".to_string()),
                    ("instanceAddr", inst.addr.clone()),
                    ("instanceID", inst.id.clone()),
                ],
            );
            let _ = self.release_txs[idx].0.send_replace(Some(true));
        }
    }

    fn await_start(
        &self,
        ctx: &RingContext,
        instance_idx: usize,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), BoxDynError>> + Send + '_>> {
        let Some((_, rx)) = self.release_txs.get(instance_idx) else {
            return Box::pin(async { Err(Arc::new(ErrResultNotNeeded) as BoxDynError) });
        };
        let mut rx = rx.clone();
        let ctx = ctx.clone();
        Box::pin(async move {
            loop {
                if let Some(should_start) = *rx.borrow() {
                    return if should_start {
                        Ok(())
                    } else {
                        Err(Arc::new(ErrResultNotNeeded) as BoxDynError)
                    };
                }
                if ctx.is_canceled() {
                    return Err(ctx
                        .cause()
                        .unwrap_or_else(|| Arc::new(ContextError::Canceled)));
                }
                tokio::select! {
                    biased;
                    _ = ctx.done() => {
                        return Err(ctx.cause().unwrap_or_else(|| Arc::new(ContextError::Canceled)));
                    }
                    res = rx.changed() => {
                        if res.is_err() {
                            return Err(Arc::new(ErrResultNotNeeded) as BoxDynError);
                        }
                    }
                }
            }
        })
    }
}

// ---------------------------------------------------------------------------
// DefaultContextTracker
// ---------------------------------------------------------------------------

pub struct DefaultContextTracker {
    parent_ctx: RingContext,
    cancel_funcs: Mutex<HashMap<usize, CancelCauseFunc>>,
}

impl DefaultContextTracker {
    pub fn new(ctx: RingContext, num_instances: usize) -> Self {
        Self {
            parent_ctx: ctx,
            cancel_funcs: Mutex::new(HashMap::with_capacity(num_instances)),
        }
    }
}

impl ReplicationSetContextTracker for DefaultContextTracker {
    fn context_for(&self, instance_idx: usize) -> (RingContext, CancelCauseFunc) {
        let (ctx, cancel) = self.parent_ctx.with_cancel_cause();
        self.cancel_funcs.lock().insert(instance_idx, cancel.clone());
        (ctx, cancel)
    }

    fn cancel_context_for(&self, instance_idx: usize, cause: Option<BoxDynError>) {
        if let Some(cancel) = self.cancel_funcs.lock().remove(&instance_idx) {
            cancel.cancel(cause);
        }
    }

    fn cancel_all_contexts(&self, cause: Option<BoxDynError>) {
        let funcs: Vec<CancelCauseFunc> = self
            .cancel_funcs
            .lock()
            .drain()
            .map(|(_, c)| c)
            .collect();
        for cancel in funcs {
            cancel.cancel(cause.clone());
        }
    }
}

// ---------------------------------------------------------------------------
// ZoneAwareResultTracker
// ---------------------------------------------------------------------------

struct ZoneAwareResultInner {
    waiting_by_zone: HashMap<String, usize>,
    failures_by_zone: HashMap<String, usize>,
    min_successful_zones: usize,
    max_unavailable_zones: usize,
    pending_zones: Vec<String>,
}

pub struct ZoneAwareResultTracker {
    instances: Vec<InstanceDesc>,
    zone_release_txs: HashMap<String, ReleaseChannel>,
    inner: Mutex<ZoneAwareResultInner>,
    zone_sorter: Option<ZoneSorter>,
    logger: Arc<dyn TrackerLogger>,
}

impl ZoneAwareResultTracker {
    pub fn new(
        instances: Vec<InstanceDesc>,
        max_unavailable_zones: usize,
        zone_sorter: Option<ZoneSorter>,
        logger: Option<Arc<dyn TrackerLogger>>,
    ) -> Self {
        let mut waiting_by_zone: HashMap<String, usize> = HashMap::new();
        for inst in &instances {
            *waiting_by_zone.entry(inst.zone.clone()).or_insert(0) += 1;
        }
        let min_successful_zones = waiting_by_zone.len().saturating_sub(max_unavailable_zones);
        let zone_release_txs = waiting_by_zone
            .keys()
            .map(|z| (z.clone(), watch::channel(None)))
            .collect();

        Self {
            instances,
            zone_release_txs,
            inner: Mutex::new(ZoneAwareResultInner {
                waiting_by_zone,
                failures_by_zone: HashMap::new(),
                min_successful_zones,
                max_unavailable_zones,
                pending_zones: Vec::new(),
            }),
            zone_sorter,
            logger: logger.unwrap_or_else(|| Arc::new(NoopTrackerLogger)),
        }
    }

    fn succeeded_locked(inner: &ZoneAwareResultInner) -> bool {
        let mut successful_zones = 0usize;
        for (zone, &num_waiting) in &inner.waiting_by_zone {
            if num_waiting == 0 && inner.failures_by_zone.get(zone).copied().unwrap_or(0) == 0 {
                successful_zones += 1;
            }
        }
        successful_zones >= inner.min_successful_zones
    }

    fn release_zone(&self, zone: &str, should_start: bool) {
        if let Some((tx, _)) = self.zone_release_txs.get(zone) {
            let _ = tx.send_replace(Some(should_start));
        }
    }

    fn on_succeeded_locked(&self, inner: &mut ZoneAwareResultInner) {
        for zone in inner.pending_zones.drain(..) {
            self.release_zone(&zone, false);
        }
    }

    fn start_additional_requests_due_to_locked(
        &self,
        inner: &mut ZoneAwareResultInner,
        reason: &str,
    ) {
        if !inner.pending_zones.is_empty() {
            let zone = inner.pending_zones.remove(0);
            self.logger.log(
                "debug",
                "starting requests to zone",
                &[("reason", reason.to_string()), ("zone", zone.clone())],
            );
            self.release_zone(&zone, true);
        }
    }
}

impl ReplicationSetResultTracker for ZoneAwareResultTracker {
    fn done(&self, instance_idx: Option<usize>, err: Option<&dyn std::error::Error>) {
        let Some(inst) = instance_idx.and_then(|idx| self.instances.get(idx)) else {
            return;
        };
        let mut inner = self.inner.lock();
        if let Some(w) = inner.waiting_by_zone.get_mut(&inst.zone) {
            *w = w.saturating_sub(1);
        }
        if let Some(e) = err {
            let fails = inner.failures_by_zone.entry(inst.zone.clone()).or_insert(0);
            *fails += 1;
            if *fails == 1 {
                self.logger.log(
                    "warn",
                    "request to instance has failed, zone cannot contribute to quorum",
                    &[
                        ("zone", inst.zone.clone()),
                        ("failingInstanceAddr", inst.addr.clone()),
                        ("failingInstanceID", inst.id.clone()),
                        ("err", e.to_string()),
                    ],
                );
                self.start_additional_requests_due_to_locked(&mut inner, "failure of other zone");
            }
        } else if Self::succeeded_locked(&inner) {
            self.on_succeeded_locked(&mut inner);
        }
    }

    fn succeeded(&self) -> bool {
        let inner = self.inner.lock();
        Self::succeeded_locked(&inner)
    }

    fn failed(&self) -> bool {
        let inner = self.inner.lock();
        inner.failures_by_zone.len() > inner.max_unavailable_zones
    }

    fn should_include_result_from(&self, instance_idx: usize) -> bool {
        let Some(inst) = self.instances.get(instance_idx) else {
            return false;
        };
        let inner = self.inner.lock();
        inner.failures_by_zone.get(&inst.zone).copied().unwrap_or(0) == 0
            && inner.waiting_by_zone.get(&inst.zone).copied().unwrap_or(0) == 0
    }

    fn start_minimum_requests(&self) {
        let mut inner = self.inner.lock();
        let mut all_zones: Vec<String> = inner.waiting_by_zone.keys().cloned().collect();
        all_zones = match &self.zone_sorter {
            Some(sorter) => sorter(all_zones),
            None => {
                all_zones.shuffle(&mut rand::thread_rng());
                all_zones
            }
        };

        let min_zones = inner.min_successful_zones.min(all_zones.len());
        for zone in &all_zones[..min_zones] {
            self.logger.log(
                "debug",
                "starting requests to zone",
                &[
                    ("reason", "initial requests".to_string()),
                    ("zone", zone.clone()),
                ],
            );
            self.release_zone(zone, true);
        }
        inner.pending_zones = all_zones[min_zones..].to_vec();

        if Self::succeeded_locked(&inner) {
            self.on_succeeded_locked(&mut inner);
        }
    }

    fn start_additional_requests(&self) {
        let mut inner = self.inner.lock();
        self.start_additional_requests_due_to_locked(&mut inner, "hedging");
    }

    fn start_all_requests(&self) {
        let inner = self.inner.lock();
        let zones: Vec<String> = inner.waiting_by_zone.keys().cloned().collect();
        drop(inner);
        for zone in zones {
            self.logger.log(
                "debug",
                "starting requests to zone",
                &[
                    ("reason", "initial requests".to_string()),
                    ("zone", zone.clone()),
                ],
            );
            self.release_zone(&zone, true);
        }
    }

    fn await_start(
        &self,
        ctx: &RingContext,
        instance_idx: usize,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), BoxDynError>> + Send + '_>> {
        let Some(inst) = self.instances.get(instance_idx) else {
            return Box::pin(async { Err(Arc::new(ErrResultNotNeeded) as BoxDynError) });
        };
        let Some((_, rx)) = self.zone_release_txs.get(&inst.zone) else {
            return Box::pin(async { Err(Arc::new(ErrResultNotNeeded) as BoxDynError) });
        };
        let mut rx = rx.clone();
        let ctx = ctx.clone();
        Box::pin(async move {
            loop {
                if let Some(should_start) = *rx.borrow() {
                    return if should_start {
                        Ok(())
                    } else {
                        Err(Arc::new(ErrResultNotNeeded) as BoxDynError)
                    };
                }
                if ctx.is_canceled() {
                    return Err(ctx
                        .cause()
                        .unwrap_or_else(|| Arc::new(ContextError::Canceled)));
                }
                tokio::select! {
                    biased;
                    _ = ctx.done() => {
                        return Err(ctx.cause().unwrap_or_else(|| Arc::new(ContextError::Canceled)));
                    }
                    res = rx.changed() => {
                        if res.is_err() {
                            return Err(Arc::new(ErrResultNotNeeded) as BoxDynError);
                        }
                    }
                }
            }
        })
    }
}

// ---------------------------------------------------------------------------
// ZoneAwareContextTracker
// ---------------------------------------------------------------------------

struct ZoneAwareContextInner {
    contexts: HashMap<usize, RingContext>,
    cancel_funcs: HashMap<usize, CancelCauseFunc>,
}

pub struct ZoneAwareContextTracker {
    instances: Vec<InstanceDesc>,
    inner: Mutex<ZoneAwareContextInner>,
}

impl ZoneAwareContextTracker {
    pub fn new(ctx: RingContext, instances: Vec<InstanceDesc>) -> Self {
        let mut contexts = HashMap::with_capacity(instances.len());
        let mut cancel_funcs = HashMap::with_capacity(instances.len());
        for i in 0..instances.len() {
            let (ictx, cancel) = ctx.with_cancel_cause();
            contexts.insert(i, ictx);
            cancel_funcs.insert(i, cancel);
        }
        Self {
            instances,
            inner: Mutex::new(ZoneAwareContextInner {
                contexts,
                cancel_funcs,
            }),
        }
    }
}

impl ReplicationSetContextTracker for ZoneAwareContextTracker {
    fn context_for(&self, instance_idx: usize) -> (RingContext, CancelCauseFunc) {
        let inner = self.inner.lock();
        if let (Some(c), Some(cf)) = (
            inner.contexts.get(&instance_idx),
            inner.cancel_funcs.get(&instance_idx),
        ) {
            return (c.clone(), cf.clone());
        }
        RingContext::background().with_cancel_cause()
    }

    fn cancel_context_for(&self, instance_idx: usize, cause: Option<BoxDynError>) {
        let target_zone = &self.instances[instance_idx].zone;
        let mut inner = self.inner.lock();
        let matching_indices: Vec<usize> = inner
            .cancel_funcs
            .keys()
            .copied()
            .filter(|&i| self.instances[i].zone == *target_zone)
            .collect();
        for idx in matching_indices {
            if let Some(cancel) = inner.cancel_funcs.remove(&idx) {
                cancel.cancel(cause.clone());
            }
            inner.contexts.remove(&idx);
        }
    }

    fn cancel_all_contexts(&self, cause: Option<BoxDynError>) {
        let mut inner = self.inner.lock();
        let funcs: Vec<CancelCauseFunc> = inner.cancel_funcs.drain().map(|(_, c)| c).collect();
        inner.contexts.clear();
        for cancel in funcs {
            cancel.cancel(cause.clone());
        }
    }
}

// ---------------------------------------------------------------------------
// InflightInstanceTracker
// ---------------------------------------------------------------------------

struct InflightInner {
    inflight: Vec<Vec<usize>>,
    expect_more_instances: bool,
}

pub struct InflightInstanceTracker {
    inner: Mutex<InflightInner>,
}

impl InflightInstanceTracker {
    pub fn new(sets: &[ReplicationSet]) -> Self {
        let inflight = sets
            .iter()
            .map(|s| Vec::with_capacity(s.instances.len()))
            .collect();
        Self {
            inner: Mutex::new(InflightInner {
                inflight,
                expect_more_instances: true,
            }),
        }
    }

    pub fn add_instance(&self, replication_set_idx: usize, instance_idx: usize) {
        let mut inner = self.inner.lock();
        let list = &mut inner.inflight[replication_set_idx];
        if !list.contains(&instance_idx) {
            list.push(instance_idx);
        }
    }

    pub fn remove_instance(&self, replication_set_idx: usize, instance_idx: usize) {
        let mut inner = self.inner.lock();
        let list = &mut inner.inflight[replication_set_idx];
        if let Some(pos) = list.iter().position(|&x| x == instance_idx) {
            list.remove(pos);
        }
    }

    pub fn all_instances_added(&self) {
        self.inner.lock().expect_more_instances = false;
    }

    pub fn all_instances_completed(&self) -> bool {
        let inner = self.inner.lock();
        if inner.expect_more_instances {
            return false;
        }
        inner.inflight.iter().all(Vec::is_empty)
    }
}

/// Helper used by tests to count unique zones in a list of instances.
pub fn unique_zone_count(instances: &[InstanceDesc]) -> usize {
    let zones: HashSet<&str> = instances.iter().map(|i| i.zone.as_str()).collect();
    zones.len()
}

#[cfg(test)]
mod cancel_publish_order_tests {
    use super::*;

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn ring_context_publishes_cause_before_done_is_observable() {
        for _ in 0..100 {
            let custom: BoxDynError = Arc::new(CancellationError::new(
                "context deadline exceeded: query timed out",
            ));
            let (ctx, _cancel) = RingContext::background()
                .with_timeout_cause(Duration::from_millis(1), Arc::clone(&custom));
            let barrier = Arc::new(std::sync::Barrier::new(5));
            let mut handles = Vec::with_capacity(4);
            for _ in 0..4 {
                let c = ctx.clone();
                let b = Arc::clone(&barrier);
                handles.push(std::thread::spawn(move || {
                    b.wait();
                    while !c.is_canceled() {
                        std::hint::spin_loop();
                    }
                    assert_eq!(c.err(), Some(ContextError::DeadlineExceeded));
                    let cause_msg = c.cause().expect("cause must be set").to_string();
                    assert!(
                        cause_msg.contains("query timed out"),
                        "observer saw fallback cause instead of deadline cause: {cause_msg}"
                    );
                    let (child, _cc) = c.with_cancel();
                    assert!(child.is_canceled());
                    assert_eq!(child.err(), Some(ContextError::DeadlineExceeded));
                    assert!(
                        child.cause().unwrap().to_string().contains("query timed out"),
                        "derived child must inherit exact deadline cause"
                    );
                }));
            }
            barrier.wait();
            for h in handles {
                h.join().unwrap();
            }
        }
    }
}
