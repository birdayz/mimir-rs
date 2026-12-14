//! Distributor reactive (adaptive concurrency) limiter wiring and metrics.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/reactivelimiter.go

use std::sync::Arc;

use mimir_common::errors::ErrorCause;
use mimir_common::limiter::{
    ReactiveLimitError, ReactiveLimiter, ReactiveLimiterConfig as CommonReactiveLimiterConfig,
};
use mimir_config::ReactiveLimiterConfig;
use prometheus::core::{Collector, Desc};
use prometheus::proto::MetricFamily;
use prometheus::Registry;
use thiserror::Error;

pub const REACTIVE_LIMIT_INFLIGHT_LIMIT_METRIC: &str =
    "cortex_distributor_reactive_limiter_inflight_limit";
pub const REACTIVE_LIMIT_INFLIGHT_REQUESTS_METRIC: &str =
    "cortex_distributor_reactive_limiter_inflight_requests";
pub const REACTIVE_LIMIT_QUEUED_REQUESTS_METRIC: &str =
    "cortex_distributor_reactive_limiter_queued_requests";

pub const ERR_REACTIVE_LIMITER_LIMIT_EXCEEDED: &str = "limit exceeded";

/// Reactive-limiter rejection, mapped to `ErrorCause::InstanceLimit` like
/// `newReactiveLimiterExceededError`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[error("{message}")]
pub struct ReactiveLimiterExceededError {
    pub message: String,
}

impl ReactiveLimiterExceededError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn from_limit_error(err: ReactiveLimitError) -> Self {
        Self {
            message: err.to_string(),
        }
    }

    pub fn error_cause(&self) -> ErrorCause {
        ErrorCause::InstanceLimit
    }
}

impl Default for ReactiveLimiterExceededError {
    fn default() -> Self {
        Self::new(ERR_REACTIVE_LIMITER_LIMIT_EXCEEDED)
    }
}

pub fn err_reactive_limiter_limit_exceeded() -> ReactiveLimiterExceededError {
    ReactiveLimiterExceededError::default()
}

/// Distributor-owned reactive limiter.
pub struct DistributorReactiveLimiter {
    limiter: Arc<ReactiveLimiter>,
    enabled: bool,
}

impl DistributorReactiveLimiter {
    pub fn new(cfg: &ReactiveLimiterConfig) -> Result<Option<Arc<Self>>, String> {
        if !cfg.enabled {
            return Ok(None);
        }
        let limiter = ReactiveLimiter::new(to_common_config(cfg))?;
        Ok(Some(Arc::new(Self {
            limiter,
            enabled: cfg.enabled,
        })))
    }

    pub fn enabled(&self) -> bool {
        self.enabled
    }

    pub fn can_acquire_permit(&self) -> bool {
        self.limiter.can_acquire_permit()
    }

    pub async fn acquire_permit(
        self: &Arc<Self>,
    ) -> Result<ReactivePermitGuard, ReactiveLimitError> {
        let permit = self.limiter.acquire_permit().await?;
        Ok(ReactivePermitGuard {
            permit: Some(permit),
        })
    }

    pub fn try_acquire_permit(self: &Arc<Self>) -> Option<ReactivePermitGuard> {
        self.limiter
            .try_acquire_permit()
            .map(|permit| ReactivePermitGuard {
                permit: Some(permit),
            })
    }

    pub fn metrics(&self) -> ReactiveLimiterMetrics {
        ReactiveLimiterMetrics {
            inflight_limit: self.limiter.limit(),
            inflight_requests: self.limiter.max_inflight(),
            queued_requests: self.limiter.queued(),
        }
    }

    pub fn reset(&self) {
        self.limiter.reset();
    }

    pub fn inner(&self) -> &Arc<ReactiveLimiter> {
        &self.limiter
    }
}

/// Owns a reactive permit until explicitly recorded/dropped.
pub struct ReactivePermitGuard {
    permit: Option<mimir_common::limiter::ReactivePermit>,
}

impl ReactivePermitGuard {
    pub fn record(mut self) {
        if let Some(permit) = self.permit.take() {
            permit.record();
        }
    }

    pub fn drop_permit(mut self) {
        if let Some(permit) = self.permit.take() {
            permit.drop_permit();
        }
    }
}

impl Drop for ReactivePermitGuard {
    fn drop(&mut self) {
        if let Some(permit) = self.permit.take() {
            permit.drop_permit();
        }
    }
}

/// Snapshot used by the three gauge callbacks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReactiveLimiterMetrics {
    pub inflight_limit: usize,
    pub inflight_requests: usize,
    pub queued_requests: usize,
}

fn to_common_config(cfg: &ReactiveLimiterConfig) -> CommonReactiveLimiterConfig {
    CommonReactiveLimiterConfig {
        enabled: cfg.enabled,
        min_limit: cfg.min_limit as usize,
        max_limit: cfg.max_limit as usize,
        initial_limit: cfg.initial_limit as usize,
        max_limit_factor: cfg.max_limit_factor,
        max_limit_factor_decay: cfg.max_limit_factor_decay,
        min_limit_factor: cfg.min_limit_factor,
        recent_window_min_duration: cfg.recent_window_min_duration.as_std().unwrap_or_default(),
        recent_window_max_duration: cfg.recent_window_max_duration.as_std().unwrap_or_default(),
        recent_window_min_samples: cfg.recent_window_min_samples as usize,
        recent_quantile: cfg.recent_quantile,
        baseline_window_age: cfg.baseline_window_age as usize,
        correlation_window: cfg.correlation_window as usize,
        initial_rejection_factor: cfg.initial_rejection_factor,
        max_rejection_factor: cfg.max_rejection_factor,
    }
}

pub fn validate_config(cfg: &ReactiveLimiterConfig) -> Result<(), String> {
    if !cfg.enabled {
        return Ok(());
    }
    to_common_config(cfg).validate()
}

/// Builds and registers the distributor reactive limiter, returning `None`
/// when disabled.
pub fn new_distributor_reactive_limiter(
    cfg: &ReactiveLimiterConfig,
    registry: Option<&Registry>,
) -> Result<Option<Arc<DistributorReactiveLimiter>>, String> {
    let limiter = DistributorReactiveLimiter::new(cfg)?;
    if let (Some(limiter), Some(registry)) = (&limiter, registry) {
        register_reactive_limiter_metrics(limiter, registry);
    }
    Ok(limiter)
}

pub fn register_reactive_limiter_metrics(
    limiter: &Arc<DistributorReactiveLimiter>,
    registry: &Registry,
) {
    let l = Arc::clone(limiter);
    let _ = registry.register(Box::new(FnGauge::new(
        REACTIVE_LIMIT_INFLIGHT_LIMIT_METRIC,
        "Distributor reactive limiter inflight request limit.",
        move || l.metrics().inflight_limit as f64,
    )));
    let l = Arc::clone(limiter);
    let _ = registry.register(Box::new(FnGauge::new(
        REACTIVE_LIMIT_INFLIGHT_REQUESTS_METRIC,
        "Distributor reactive limiter inflight requests.",
        move || l.metrics().inflight_requests as f64,
    )));
    let l = Arc::clone(limiter);
    let _ = registry.register(Box::new(FnGauge::new(
        REACTIVE_LIMIT_QUEUED_REQUESTS_METRIC,
        "Distributor reactive limiter queued requests.",
        move || l.metrics().queued_requests as f64,
    )));
}

/// `prometheus.NewGaugeFunc` equivalent backed by a closure.
struct FnGauge {
    desc: Desc,
    f: Box<dyn Fn() -> f64 + Send + Sync>,
}

impl FnGauge {
    fn new(name: &str, help: &str, f: impl Fn() -> f64 + Send + Sync + 'static) -> Self {
        Self {
            desc: Desc::new(
                name.to_string(),
                help.to_string(),
                vec![],
                Default::default(),
            )
            .unwrap_or_else(|err| panic!("valid gauge desc: {err}")),
            f: Box::new(f),
        }
    }
}

impl Collector for FnGauge {
    fn desc(&self) -> Vec<&Desc> {
        vec![&self.desc]
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let mut gauge = prometheus::proto::Gauge::default();
        gauge.set_value((self.f)());
        let mut metric = prometheus::proto::Metric::default();
        metric.set_gauge(gauge);
        let mut family = MetricFamily::default();
        family.set_name(self.desc.fq_name.clone());
        family.set_help(self.desc.help.clone());
        family.set_field_type(prometheus::proto::MetricType::GAUGE);
        family.set_metric(vec![metric].into());
        vec![family]
    }
}
