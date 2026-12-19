//! Worker cancellation and error-classification helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/querier/worker/util.go.

use std::error::Error as StdError;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_common::logging::{LogLevel, Logger};
use mimir_proto::grpcutil;
use tonic::Code;

use super::context::{log_kv, WorkerContext};

pub type CancelFn = Arc<dyn Fn(String) + Send + Sync>;

pub struct ExecutionContext {
    pub context: WorkerContext,
    pub cancel: CancelFn,
    pub inflight: Arc<AtomicBool>,
}

pub fn new_execution_context(
    worker_ctx: &WorkerContext,
    logger: &Arc<dyn Logger>,
) -> ExecutionContext {
    let exec_ctx = WorkerContext::background();
    let exec_cancel = {
        let ctx = exec_ctx.clone();
        Arc::new(move |cause: String| ctx.cancel_with(cause)) as Arc<dyn Fn(String) + Send + Sync>
    };
    let inflight = Arc::new(AtomicBool::new(false));
    let monitor_ctx = exec_ctx.clone();
    let worker_ctx = worker_ctx.clone();
    let inflight_monitor = inflight.clone();
    let logger = logger.clone();
    tokio::spawn(async move {
        worker_ctx.canceled().await;
        log_kv(
            &logger,
            LogLevel::Debug,
            &[(
                "msg",
                "querier worker context has been canceled, waiting until there's no inflight query",
            )],
        );
        loop {
            if monitor_ctx.is_canceled() {
                return;
            }
            if !inflight_monitor.load(Ordering::Acquire) {
                log_kv(&logger, LogLevel::Debug, &[("msg", "querier worker context has been canceled and there's no inflight query, canceling the execution context too")]);
                let cause = worker_ctx
                    .cause()
                    .unwrap_or_else(|| "context canceled".to_string());
                monitor_ctx.cancel_with(format!("querier worker context cancelled: {cause}"));
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    ExecutionContext {
        context: exec_ctx,
        cancel: exec_cancel,
        inflight,
    }
}

pub fn is_err_cancel(err: &(dyn StdError + 'static), logger: &Arc<dyn Logger>) -> bool {
    if grpcutil::is_canceled(Some(err)) {
        return true;
    }
    if let Some(status) = grpcutil::error_to_status(Some(err)) {
        if status.code == Code::Unavailable as i32 && status.message.contains("\"max_age\"") {
            log_kv(
                logger,
                LogLevel::Debug,
                &[
                    ("msg", "server reset stream due to max age"),
                    ("err", &err.to_string()),
                ],
            );
            return true;
        }
    }
    false
}

pub fn is_scheduler_not_running_error(err: &(dyn StdError + 'static)) -> bool {
    grpcutil::error_to_status(Some(err))
        .map(|s| s.message.contains("scheduler is not running"))
        .unwrap_or(false)
}

pub fn is_stream_canceled_error(err: &(dyn StdError + 'static)) -> bool {
    grpcutil::is_canceled(Some(err))
}

pub fn wait_for_query_completion(deadline: Duration) -> bool {
    std::thread::park_timeout(deadline);
    false
}
