//! Distributor per-instance limits.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/instance_limits.go

use std::sync::RwLock;

use mimir_common::errors::{
    DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS, DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS_BYTES,
    DISTRIBUTOR_MAX_INGESTION_RATE,
};
use mimir_config::{ConfigError, DistributorInstanceLimits, FlagSet};
use serde::Deserialize;
use thiserror::Error;

pub const MAX_INGESTION_RATE_FLAG: &str = "distributor.instance-limits.max-ingestion-rate";
pub const MAX_INFLIGHT_PUSH_REQUESTS_FLAG: &str =
    "distributor.instance-limits.max-inflight-push-requests";
pub const MAX_INFLIGHT_PUSH_REQUESTS_BYTES_FLAG: &str =
    "distributor.instance-limits.max-inflight-push-requests-bytes";

/// Distributor instance limits (same shape as upstream `InstanceLimits`).
pub type InstanceLimits = DistributorInstanceLimits;

/// Errors caused by distributor instance limits.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InstanceLimitsError {
    #[error("{0}")]
    MaxInflightRequestsReached(String),
    #[error("{0}")]
    MaxIngestionRateReached(String),
    #[error("{0}")]
    MaxInflightRequestsBytesReached(String),
}

impl InstanceLimitsError {
    pub fn message(&self) -> &str {
        match self {
            Self::MaxInflightRequestsReached(message)
            | Self::MaxIngestionRateReached(message)
            | Self::MaxInflightRequestsBytesReached(message) => message,
        }
    }
}

pub fn err_max_inflight_requests_reached() -> InstanceLimitsError {
    InstanceLimitsError::MaxInflightRequestsReached(
        DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS.message_with_per_instance_limit_config(
            "the write request has been rejected because the distributor exceeded the allowed number of inflight push requests",
            MAX_INFLIGHT_PUSH_REQUESTS_FLAG,
            &[],
        ),
    )
}

pub fn err_max_ingestion_rate_reached() -> InstanceLimitsError {
    InstanceLimitsError::MaxIngestionRateReached(
        DISTRIBUTOR_MAX_INGESTION_RATE.message_with_per_instance_limit_config(
            "the write request has been rejected because the distributor exceeded the ingestion rate limit",
            MAX_INGESTION_RATE_FLAG,
            &[],
        ),
    )
}

pub fn err_max_inflight_requests_bytes_reached() -> InstanceLimitsError {
    InstanceLimitsError::MaxInflightRequestsBytesReached(
        DISTRIBUTOR_MAX_INFLIGHT_PUSH_REQUESTS_BYTES.message_with_per_instance_limit_config(
            "the write request has been rejected because the distributor exceeded the allowed total size in bytes of inflight push requests",
            MAX_INFLIGHT_PUSH_REQUESTS_BYTES_FLAG,
            &[],
        ),
    )
}

/// Resolves the active instance limits, falling back to defaults when the
/// runtime-config supplier returns no value (Go: `getInstanceLimits`).
pub fn effective_instance_limits(
    limits: Option<&DistributorInstanceLimits>,
) -> DistributorInstanceLimits {
    limits.cloned().unwrap_or_default()
}

static DEFAULT_INSTANCE_LIMITS: RwLock<Option<DistributorInstanceLimits>> = RwLock::new(None);

/// Sets defaults used by YAML/mapstructure unmarshalling.
pub fn set_default_instance_limits_for_yaml_unmarshalling(limits: DistributorInstanceLimits) {
    if let Ok(mut defaults) = DEFAULT_INSTANCE_LIMITS.write() {
        *defaults = Some(limits);
    }
}

pub fn default_instance_limits_for_yaml_unmarshalling() -> Option<DistributorInstanceLimits> {
    DEFAULT_INSTANCE_LIMITS
        .read()
        .ok()
        .and_then(|defaults| defaults.clone())
}

#[derive(Debug, Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct PartialInstanceLimits {
    max_ingestion_rate: Option<f64>,
    max_inflight_push_requests: Option<i64>,
    max_inflight_push_requests_bytes: Option<i64>,
}

impl PartialInstanceLimits {
    fn apply_to(self, mut limits: DistributorInstanceLimits) -> DistributorInstanceLimits {
        if let Some(value) = self.max_ingestion_rate {
            limits.max_ingestion_rate = value;
        }
        if let Some(value) = self.max_inflight_push_requests {
            limits.max_inflight_push_requests = value;
        }
        if let Some(value) = self.max_inflight_push_requests_bytes {
            limits.max_inflight_push_requests_bytes = value;
        }
        limits
    }
}

/// Decodes YAML while preserving values set by
/// `set_default_instance_limits_for_yaml_unmarshalling`, matching
/// `UnmarshalYAML` in instance_limits.go.
pub fn unmarshal_instance_limits_yaml(input: &str) -> Result<InstanceLimits, ConfigError> {
    let partial: PartialInstanceLimits = serde_yaml::from_str(input).map_err(|err| {
        ConfigError::Validation(format!("invalid distributor.instance_limits: {err}"))
    })?;
    let defaults = default_instance_limits_for_yaml_unmarshalling().unwrap_or_default();
    Ok(partial.apply_to(defaults))
}

/// Mapstructure-equivalent decode used by the runtime-config map loader.
pub fn unmarshal_instance_limits_value(
    value: &serde_yaml::Value,
) -> Result<InstanceLimits, ConfigError> {
    let partial: PartialInstanceLimits = serde_yaml::from_value(value.clone()).map_err(|err| {
        ConfigError::Validation(format!("invalid distributor.instance_limits: {err}"))
    })?;
    let defaults = default_instance_limits_for_yaml_unmarshalling().unwrap_or_default();
    Ok(partial.apply_to(defaults))
}

/// Registers the three `distributor.instance-limits.*` CLI flags.
pub fn register_instance_limits_flags<T: 'static>(
    limits: &DistributorInstanceLimits,
    f: &mut FlagSet<T>,
    get: impl Fn(&T) -> &DistributorInstanceLimits + Copy + 'static,
    get_mut: impl Fn(&mut T) -> &mut DistributorInstanceLimits + Copy + 'static,
) {
    f.f64_var(
        MAX_INGESTION_RATE_FLAG,
        limits.max_ingestion_rate,
        "Max ingestion rate (samples/sec) that this distributor will accept. This limit is per-distributor, not per-tenant. Additional push requests will be rejected. Current ingestion rate is computed as exponentially weighted moving average, updated every second. 0 = unlimited.",
        move |t| &get(t).max_ingestion_rate,
        move |t| &mut get_mut(t).max_ingestion_rate,
    );
    f.i64_var(
        MAX_INFLIGHT_PUSH_REQUESTS_FLAG,
        limits.max_inflight_push_requests,
        "Max inflight push requests that this distributor can handle. This limit is per-distributor, not per-tenant. Additional requests will be rejected. 0 = unlimited.",
        move |t| &get(t).max_inflight_push_requests,
        move |t| &mut get_mut(t).max_inflight_push_requests,
    );
    f.i64_var(
        MAX_INFLIGHT_PUSH_REQUESTS_BYTES_FLAG,
        limits.max_inflight_push_requests_bytes,
        "The sum of the request sizes in bytes of inflight push requests that this distributor can handle. This limit is per-distributor, not per-tenant. Additional requests will be rejected. 0 = unlimited.",
        move |t| &get(t).max_inflight_push_requests_bytes,
        move |t| &mut get_mut(t).max_inflight_push_requests_bytes,
    );
}
