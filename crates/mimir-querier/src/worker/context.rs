//! Worker execution context and logging helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/worker/util.go.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use mimir_common::errors::{CancellationError, ContextError, PlainError};

use mimir_common::logging::{LogLevel, Logger};
use parking_lot::{Condvar, Mutex};
use tokio::sync::Notify;

use crate::stats::SafeStats;

#[derive(Clone, Default)]
struct ContextValues {
    org_id: Option<String>,
    root_query_id: Option<String>,
    stats: Option<Arc<SafeStats>>,
    trace_context: Option<mimir_common::tracing::TraceContext>,
    deadline: Option<Instant>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WorkerEndReason {
    Canceled,
    Deadline,
}

struct CancelState {
    canceled: AtomicBool,
    cause: Mutex<Option<Arc<dyn std::error::Error + Send + Sync>>>,
    reason: Mutex<WorkerEndReason>,
    condvar: Condvar,
    lock: Mutex<()>,
    notify: Arc<Notify>,
    children: Mutex<Vec<std::sync::Weak<CancelState>>>,
}

impl CancelState {
    fn new() -> Self {
        Self {
            canceled: AtomicBool::new(false),
            cause: Mutex::new(None),
            reason: Mutex::new(WorkerEndReason::Canceled),
            condvar: Condvar::new(),
            lock: Mutex::new(()),
            notify: Arc::new(Notify::new()),
            children: Mutex::new(Vec::new()),
        }
    }

    /// context.WithCancelCause + propagateCancel: canceling a context cancels its children
    /// with the same cause, so their waiters wake up too.
    fn cancel(
        &self,
        cause: Arc<dyn std::error::Error + Send + Sync>,
        reason: WorkerEndReason,
    ) {
        {
            let mut state = self.cause.lock();
            if self.canceled.load(Ordering::Acquire) {
                drop(state);
                self.notify.notify_waiters();
                return;
            }
            *self.reason.lock() = reason;
            *state = Some(Arc::clone(&cause));
            // Publish the cause before the flag so observers never see a
            // default-reason cancellation with no cause.
            self.canceled.store(true, Ordering::Release);
        }
        {
            let _guard = self.lock.lock();
            self.condvar.notify_all();
        }
        self.notify.notify_waiters();
        let children = std::mem::take(&mut *self.children.lock());
        for child in children.iter().filter_map(std::sync::Weak::upgrade) {
            child.cancel(Arc::clone(&cause), reason);
        }
    }

    fn snapshot(&self) -> Option<(Arc<dyn std::error::Error + Send + Sync>, WorkerEndReason)> {
        let cause = self.cause.lock().clone()?;
        Some((cause, *self.reason.lock()))
    }

    fn err(&self) -> Option<ContextError> {
        match *self.reason.lock() {
            WorkerEndReason::Canceled => Some(ContextError::Canceled),
            WorkerEndReason::Deadline => Some(ContextError::DeadlineExceeded),
        }
        .filter(|_| self.canceled.load(Ordering::Acquire))
    }

    fn cause_error(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        if !self.canceled.load(Ordering::Acquire) {
            return None;
        }
        if let Some(cause) = self.cause.lock().clone() {
            return Some(cause);
        }
        Some(Arc::new(match *self.reason.lock() {
            WorkerEndReason::Canceled => ContextError::Canceled,
            WorkerEndReason::Deadline => ContextError::DeadlineExceeded,
        }))
    }
}

#[derive(Clone)]
pub struct WorkerContext {
    state: Arc<CancelState>,
    parents: Arc<Vec<Arc<CancelState>>>,
    values: Arc<ContextValues>,
}

impl Default for WorkerContext {
    fn default() -> Self {
        Self::background()
    }
}
impl WorkerContext {
    pub fn background() -> Self {
        Self {
            state: Arc::new(CancelState::new()),
            parents: Arc::new(Vec::new()),
            values: Arc::new(ContextValues::default()),
        }
    }

    pub fn child(&self) -> Self {
        let mut parents = (*self.parents).clone();
        parents.push(self.state.clone());
        let state = Arc::new(CancelState::new());
        {
            let mut children = self.state.children.lock();
            children.retain(|child| child.strong_count() > 0);
            children.push(Arc::downgrade(&state));
        }
        if let Some((cause, reason)) = self.state.snapshot() {
            state.cancel(cause, reason);
        } else if self.is_canceled() {
            state.cancel(Arc::new(ContextError::Canceled), WorkerEndReason::Canceled);
        }
        Self {
            state,
            parents: Arc::new(parents),
            values: self.values.clone(),
        }
    }

    pub fn without_cancel(&self) -> Self {
        let mut values = (*self.values).clone();
        values.deadline = None;
        Self {
            state: Arc::new(CancelState::new()),
            parents: Arc::new(Vec::new()),
            values: Arc::new(values),
        }
    }

    pub fn with_org_id(&self, org_id: impl Into<String>) -> Self {
        let mut next = self.clone();
        let mut values = (*self.values).clone();
        values.org_id = Some(org_id.into());
        next.values = Arc::new(values);
        next
    }

    pub fn with_root_query_id(&self, id: impl Into<String>) -> Self {
        let mut next = self.clone();
        let mut values = (*self.values).clone();
        values.root_query_id = Some(id.into());
        next.values = Arc::new(values);
        next
    }

    pub fn with_stats(&self, stats: Arc<SafeStats>) -> Self {
        let mut next = self.clone();
        let mut values = (*self.values).clone();
        values.stats = Some(stats);
        next.values = Arc::new(values);
        next
    }

    pub fn with_trace_context(&self, trace_context: mimir_common::tracing::TraceContext) -> Self {
        let mut next = self.clone();
        let mut values = (*self.values).clone();
        values.trace_context = Some(trace_context);
        next.values = Arc::new(values);
        next
    }

    pub fn with_deadline(&self, deadline: Instant) -> Self {
        let mut next = self.child();
        let mut values = (*next.values).clone();
        values.deadline = Some(match values.deadline {
            Some(existing) if existing < deadline => existing,
            _ => deadline,
        });
        next.values = Arc::new(values);
        next.check_deadline();
        next
    }

    pub fn with_timeout(&self, timeout: Duration) -> Self {
        self.with_deadline(Instant::now() + timeout)
    }

    pub fn org_id(&self) -> Option<&str> {
        self.values.org_id.as_deref()
    }
    pub fn root_query_id(&self) -> Option<&str> {
        self.values.root_query_id.as_deref()
    }
    pub fn stats(&self) -> Option<Arc<SafeStats>> {
        self.values.stats.clone()
    }
    pub fn trace_context(&self) -> Option<&mimir_common::tracing::TraceContext> {
        self.values.trace_context.as_ref()
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.values.deadline
    }
    pub fn remaining_timeout(&self) -> Option<Duration> {
        self.values
            .deadline
            .map(|dl| dl.saturating_duration_since(Instant::now()))
    }

    fn deadline_expired(&self) -> bool {
        self.values.deadline.is_some_and(|dl| Instant::now() >= dl)
    }

    fn check_deadline(&self) {
        if self.state.canceled.load(Ordering::Acquire) {
            return;
        }
        if let Some(parent) = self
            .parents
            .iter()
            .find(|p| p.canceled.load(Ordering::Acquire))
        {
            let (cause, reason) = parent.snapshot().unwrap_or_else(|| {
                (
                    Arc::new(ContextError::Canceled),
                    WorkerEndReason::Canceled,
                )
            });
            self.state.cancel(cause, reason);
            return;
        }
        if self.deadline_expired() {
            self.state.cancel(
                Arc::new(ContextError::DeadlineExceeded),
                WorkerEndReason::Deadline,
            );
        }
    }

    /// Go `cancel(cause)` for a caller-provided cause error.
    pub fn cancel(&self, cause: impl Into<String>) {
        self.state.cancel(
            Arc::new(PlainError::new(cause)),
            WorkerEndReason::Canceled,
        );
    }

    /// Go `cancel(cancellation.NewErrorf(msg))`.
    pub fn cancel_with(&self, msg: impl Into<String>) {
        self.state.cancel(
            Arc::new(CancellationError::msg(msg)),
            WorkerEndReason::Canceled,
        );
    }

    /// Go `cancel(err)` with an explicit typed cause.
    pub fn cancel_with_error(
        &self,
        cause: Arc<dyn std::error::Error + Send + Sync>,
        reason: WorkerEndReason,
    ) {
        self.state.cancel(cause, reason);
    }
    pub fn is_canceled(&self) -> bool {
        self.check_deadline();
        self.state.canceled.load(Ordering::Acquire)
    }
    pub fn cause_error(&self) -> Option<Arc<dyn std::error::Error + Send + Sync>> {
        self.check_deadline();
        self.state.cause_error()
    }
    pub fn cause(&self) -> Option<String> {
        self.cause_error().map(|cause| cause.to_string())
    }
    pub fn is_deadline_exceeded(&self) -> bool {
        self.err() == Some(ContextError::DeadlineExceeded)
    }
    pub fn err(&self) -> Option<ContextError> {
        self.check_deadline();
        self.state.err()
    }
    fn is_canceled_raw(&self) -> bool {
        self.state.canceled.load(Ordering::Acquire)
            || self
                .parents
                .iter()
                .any(|p| p.canceled.load(Ordering::Acquire))
            || self.deadline_expired()
    }

    pub fn wait_canceled_blocking(&self) {
        if self.is_canceled() {
            return;
        }
        {
            let mut guard = self.state.lock.lock();
            while !self.is_canceled_raw() {
                if let Some(dl) = self.values.deadline {
                    let remaining = dl.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        break;
                    }
                    self.state.condvar.wait_for(&mut guard, remaining);
                } else {
                    self.state.condvar.wait(&mut guard);
                }
            }
        }
        self.check_deadline();
    }
    pub async fn canceled(&self) {
        loop {
            let notified = self.state.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if self.is_canceled() {
                return;
            }
            if let Some(dl) = self.values.deadline {
                tokio::select! {
                    _ = notified => {}
                    _ = tokio::time::sleep_until(tokio::time::Instant::from_std(dl)) => {
                        self.check_deadline();
                        return;
                    }
                }
            } else {
                notified.await;
            }
        }
    }
    pub fn canceled_within(&self, timeout: Duration) -> bool {
        if self.is_canceled() {
            return true;
        }
        let wait_until = Instant::now() + timeout;
        let effective = match self.values.deadline {
            Some(dl) if dl < wait_until => dl,
            _ => wait_until,
        };
        {
            let mut guard = self.state.lock.lock();
            while !self.is_canceled_raw() {
                let remaining = effective.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                self.state.condvar.wait_for(&mut guard, remaining);
            }
        }
        self.is_canceled()
    }
}

pub struct NopLogger;
impl Logger for NopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}
pub fn nop_logger() -> Arc<dyn Logger> {
    Arc::new(NopLogger)
}

pub fn log_kv(logger: &Arc<dyn Logger>, level: LogLevel, kvs: &[(&str, &str)]) {
    logger.log(level, kvs);
}
pub fn log_debug(logger: &Arc<dyn Logger>, kvs: &[(&str, &str)]) {
    log_kv(logger, LogLevel::Debug, kvs);
}
pub fn log_info(logger: &Arc<dyn Logger>, kvs: &[(&str, &str)]) {
    log_kv(logger, LogLevel::Info, kvs);
}
pub fn log_warn(logger: &Arc<dyn Logger>, kvs: &[(&str, &str)]) {
    log_kv(logger, LogLevel::Warn, kvs);
}
pub fn log_error(logger: &Arc<dyn Logger>, kvs: &[(&str, &str)]) {
    log_kv(logger, LogLevel::Error, kvs);
}

struct FieldLogger {
    inner: Arc<dyn Logger>,
    fields: Vec<(String, String)>,
}
impl Logger for FieldLogger {
    fn log(&self, level: LogLevel, kvs: &[(&str, &str)]) {
        let mut all: Vec<(String, String)> = self.fields.clone();
        all.extend(
            kvs.iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string())),
        );
        let refs: Vec<(&str, &str)> = all.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        self.inner.log(level, &refs);
    }
}

pub fn logger_with_fields(logger: &Arc<dyn Logger>, fields: &[(&str, &str)]) -> Arc<dyn Logger> {
    Arc::new(FieldLogger {
        inner: logger.clone(),
        fields: fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn canceling_a_parent_wakes_waiters_on_descendants() {
        let parent = WorkerContext::background();
        let child = parent.child();
        let grandchild = child.child();
        let waiter = tokio::spawn({
            let grandchild = grandchild.clone();
            async move { grandchild.canceled().await }
        });
        let blocking = std::thread::spawn({
            let child = child.clone();
            move || child.wait_canceled_blocking()
        });
        tokio::task::yield_now().await;
        parent.cancel("stopping");
        tokio::time::timeout(Duration::from_secs(5), waiter)
            .await
            .unwrap()
            .unwrap();
        blocking.join().unwrap();
        assert_eq!(grandchild.cause().as_deref(), Some("stopping"));
        assert!(child.canceled_within(Duration::ZERO));
    }

    #[test]
    fn child_of_canceled_context_starts_canceled() {
        let parent = WorkerContext::background();
        parent.cancel("gone");
        let child = parent.child();
        assert!(child.is_canceled());
        assert_eq!(child.cause().as_deref(), Some("gone"));
    }

    #[tokio::test]
    async fn deadline_signals_cancellation_and_without_cancel_clears_deadline() {
        let tc = mimir_common::tracing::TraceContext {
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("vendor=ctx".to_string()),
            baggage: Some("k=v".to_string()),
        };
        let ctx = WorkerContext::background()
            .with_org_id("tenant-1")
            .with_trace_context(tc.clone())
            .with_timeout(Duration::from_millis(30));
        let child = ctx.child();
        let detached = ctx.without_cancel();
        assert!(detached.deadline().is_none());
        assert!(detached.remaining_timeout().is_none());
        assert_eq!(detached.org_id(), Some("tenant-1"));
        assert_eq!(detached.trace_context(), Some(&tc));

        tokio::time::timeout(Duration::from_secs(2), child.canceled())
            .await
            .expect("child deadline must wake async canceled()");
        assert!(child.is_canceled());
        assert_eq!(child.err(), Some(ContextError::DeadlineExceeded));
        assert!(ctx.canceled_within(Duration::ZERO));

        // First terminal cause is latched: canceling after expiry must NOT overwrite deadline cause.
        ctx.cancel("done");
        assert_eq!(
            ctx.err(),
            Some(ContextError::DeadlineExceeded),
            "later cancel must not overwrite observed deadline cause"
        );
        assert_eq!(
            child.err(),
            Some(ContextError::DeadlineExceeded),
            "child must retain latched deadline cause"
        );
        assert!(!detached.is_canceled());
        assert!(detached.err().is_none());
        assert!(detached.deadline().is_none());

        // Independent child cancellation state: canceling deadline child must NOT cancel live parent;
        // canceling parent BEFORE deadline latches parent cause even after deadline passes.
        let live_parent = WorkerContext::background();
        let dl_child = live_parent.with_timeout(Duration::from_secs(60));
        dl_child.cancel("child-only");
        assert!(dl_child.is_canceled());
        assert!(
            !live_parent.is_canceled(),
            "with_deadline must create independent child state"
        );

        let parent2 = WorkerContext::background();
        let child2 = parent2.with_timeout(Duration::from_millis(25));
        parent2.cancel("query cancelled");
        tokio::time::sleep(Duration::from_millis(40)).await;
        assert_eq!(
            child2.cause().as_deref(),
            Some("query cancelled"),
            "parent cancel before expiry must stay latched after deadline passes"
        );

        // Blocking wait observes deadline expiry with synchronized startup and bounded wait.
        let blocking_ctx = WorkerContext::background().with_timeout(Duration::from_millis(40));
        let blocking_for_thread = blocking_ctx.clone();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        let t = std::thread::spawn(move || {
            let _ = started_tx.send(());
            blocking_for_thread.wait_canceled_blocking();
            let _ = done_tx.send(blocking_for_thread.err());
        });
        started_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("waiter thread must start");
        match done_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(err) => {
                t.join().unwrap();
                assert_eq!(err.map(|e| e.to_string()).as_deref(), Some("context deadline exceeded"));
            }
            Err(_) => {
                blocking_ctx.cancel("test watchdog");
                let _ = t.join();
                panic!("wait_canceled_blocking hung past deadline");
            }
        }
    }
}
