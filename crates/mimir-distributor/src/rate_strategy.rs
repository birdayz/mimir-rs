//! Per-tenant and per-instance ingestion/request rate strategies.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/rate_strategy.go

use std::sync::Arc;

use mimir_common::limiter::{RateLimiterStrategy, RATE_INF};
use mimir_config::Overrides;

/// Read interface to the distributor lifecycler.
pub trait ReadLifecycler: Send + Sync {
    /// Total number of healthy instances in the ring.
    fn healthy_instances_count(&self) -> usize;
    /// Number of healthy instances in this instance's zone, or total if not zone-aware.
    fn healthy_instances_in_zone_count(&self) -> usize;
    /// Number of zones in the ring, or 1 if not zone-aware.
    fn zones_count(&self) -> usize;
}

/// Per-instance limit = `maxRate / healthyInstances` (or
/// `maxRate / healthyInstancesInZone / ringZones` when zone-aware). Burst is
/// either the configured burst size or `IngestionBurstFactor * Limit`.
pub struct GlobalIngestionStrategyWithBurstFactor {
    limits: Arc<Overrides>,
    ring: Arc<dyn ReadLifecycler>,
    zone_aware: bool,
}

impl GlobalIngestionStrategyWithBurstFactor {
    pub fn new(limits: Arc<Overrides>, ring: Arc<dyn ReadLifecycler>, zone_aware: bool) -> Self {
        Self {
            limits,
            ring,
            zone_aware,
        }
    }
}

impl RateLimiterStrategy for GlobalIngestionStrategyWithBurstFactor {
    fn limit(&self, limits_key: &str) -> f64 {
        let limit = self.limits.ingestion_rate(limits_key);
        let (num_distributors_in_zone, ring_zones) = if self.zone_aware {
            (
                self.ring.healthy_instances_in_zone_count(),
                self.ring.zones_count(),
            )
        } else {
            (self.ring.healthy_instances_count(), 1)
        };
        if num_distributors_in_zone == 0 || ring_zones == 0 || limit == RATE_INF {
            return limit;
        }
        limit / (num_distributors_in_zone * ring_zones) as f64
    }

    fn burst(&self, limits_key: &str) -> usize {
        let burst_factor = self.limits.ingestion_burst_factor(limits_key);
        if burst_factor > 0.0 {
            let burst_by_factor = burst_factor * self.limit(limits_key);
            // If the ingestion rate * burst factor is too large, use max int.
            if burst_by_factor >= i64::MAX as f64 {
                return i64::MAX as usize;
            }
            return burst_by_factor.ceil() as usize;
        }
        self.limits.ingestion_burst_size(limits_key).max(0) as usize
    }
}

pub fn new_global_rate_strategy_with_burst_factor(
    limits: Arc<Overrides>,
    ring: Arc<dyn ReadLifecycler>,
    zone_aware: bool,
) -> Arc<dyn RateLimiterStrategy> {
    Arc::new(GlobalIngestionStrategyWithBurstFactor::new(
        limits, ring, zone_aware,
    ))
}

/// Wraps a base strategy and divides its limit by the number of healthy
/// distributors; burst is left unchanged.
pub struct GlobalStrategy {
    base_strategy: Arc<dyn RateLimiterStrategy>,
    ring: Arc<dyn ReadLifecycler>,
}

impl GlobalStrategy {
    pub fn new(base_strategy: Arc<dyn RateLimiterStrategy>, ring: Arc<dyn ReadLifecycler>) -> Self {
        Self {
            base_strategy,
            ring,
        }
    }
}

impl RateLimiterStrategy for GlobalStrategy {
    fn limit(&self, tenant_id: &str) -> f64 {
        let num_distributors = self.ring.healthy_instances_count();
        let limit = self.base_strategy.limit(tenant_id);
        if num_distributors == 0 || limit == RATE_INF {
            return limit;
        }
        limit / num_distributors as f64
    }

    fn burst(&self, tenant_id: &str) -> usize {
        self.base_strategy.burst(tenant_id)
    }
}

pub fn new_global_rate_strategy(
    base_strategy: Arc<dyn RateLimiterStrategy>,
    ring: Arc<dyn ReadLifecycler>,
) -> Arc<dyn RateLimiterStrategy> {
    Arc::new(GlobalStrategy::new(base_strategy, ring))
}

/// Per-tenant request-rate strategy.
pub struct RequestRateStrategy {
    limits: Arc<Overrides>,
}

impl RequestRateStrategy {
    pub fn new(limits: Arc<Overrides>) -> Self {
        Self { limits }
    }
}

impl RateLimiterStrategy for RequestRateStrategy {
    fn limit(&self, tenant_id: &str) -> f64 {
        let limits = self.limits.for_tenant(tenant_id);
        if limits.request_rate > 0.0 {
            return limits.request_rate;
        }
        RATE_INF
    }

    fn burst(&self, tenant_id: &str) -> usize {
        let limits = self.limits.for_tenant(tenant_id);
        if limits.request_rate <= 0.0 {
            // Burst is ignored when limit = rate.Inf
            return 0;
        }
        if limits.request_burst_size > 0 {
            return limits.request_burst_size as usize;
        }
        i64::MAX as usize
    }
}

pub fn new_request_rate_strategy(limits: Arc<Overrides>) -> Arc<dyn RateLimiterStrategy> {
    Arc::new(RequestRateStrategy::new(limits))
}

/// Strategy whose limit is always infinite and whose burst is ignored.
pub struct InfiniteStrategy;

impl RateLimiterStrategy for InfiniteStrategy {
    fn limit(&self, _tenant_id: &str) -> f64 {
        RATE_INF
    }

    fn burst(&self, _tenant_id: &str) -> usize {
        0
    }
}

pub fn new_infinite_rate_strategy() -> Arc<dyn RateLimiterStrategy> {
    Arc::new(InfiniteStrategy)
}
