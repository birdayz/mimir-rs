//! Ported from github.com/grafana/mimir/pkg/distributor/rate_strategy_test.go

use std::sync::Arc;

use mimir_common::limiter::RATE_INF;
use mimir_config::{LimitsConfig, Overrides};
use mimir_distributor::rate_strategy::{
    new_global_rate_strategy_with_burst_factor, new_infinite_rate_strategy, ReadLifecycler,
};

struct ReadLifecyclerMock {
    healthy_instances: usize,
    healthy_in_zone: usize,
    zones_count: usize,
}

impl ReadLifecycler for ReadLifecyclerMock {
    fn healthy_instances_count(&self) -> usize {
        self.healthy_instances
    }

    fn healthy_instances_in_zone_count(&self) -> usize {
        self.healthy_in_zone
    }

    fn zones_count(&self) -> usize {
        self.zones_count
    }
}

fn overrides(limits: LimitsConfig) -> Arc<Overrides> {
    Arc::new(Overrides::new(limits))
}

// Upstream: pkg/distributor/rate_strategy_test.go::TestIngestionRateStrategy
#[test]
fn test_ingestion_rate_strategy() {
    // rate limiter should share the limit across the number of distributors
    let limits = overrides(LimitsConfig {
        ingestion_rate: 1000.0,
        ingestion_burst_size: 10000,
        ..LimitsConfig::default()
    });
    let ring = Arc::new(ReadLifecyclerMock {
        healthy_instances: 2,
        healthy_in_zone: 0,
        zones_count: 1,
    });
    let strategy = new_global_rate_strategy_with_burst_factor(limits, ring, false);
    assert_eq!(strategy.limit("test"), 500.0);
    assert_eq!(strategy.burst("test"), 10000);

    // infinite rate limiter should return unlimited settings
    let strategy = new_infinite_rate_strategy();
    assert_eq!(strategy.limit("test"), RATE_INF);
    assert_eq!(strategy.burst("test"), 0);

    // Burst factor should be 3x the per distributor limit
    let limits = overrides(LimitsConfig {
        ingestion_rate: 1000.0,
        ingestion_burst_factor: 3.0,
        ..LimitsConfig::default()
    });
    let ring = Arc::new(ReadLifecyclerMock {
        healthy_instances: 2,
        healthy_in_zone: 0,
        zones_count: 1,
    });
    let strategy = new_global_rate_strategy_with_burst_factor(limits, ring, false);
    assert_eq!(strategy.limit("test"), 500.0);
    assert_eq!(strategy.burst("test"), 1500);

    // Burst factor should be set to max int if limit is too large
    let limits = overrides(LimitsConfig {
        ingestion_rate: i64::MAX as f64,
        ingestion_burst_factor: 3.0,
        ..LimitsConfig::default()
    });
    let ring = Arc::new(ReadLifecyclerMock {
        healthy_instances: 2,
        healthy_in_zone: 0,
        zones_count: 1,
    });
    let strategy = new_global_rate_strategy_with_burst_factor(limits, ring, false);
    assert_eq!(strategy.limit("test"), i64::MAX as f64 / 2.0);
    assert_eq!(strategy.burst("test"), i64::MAX as usize);

    // Burst factor should be set to max int if limit is rate.inf
    let limits = overrides(LimitsConfig {
        ingestion_rate: f64::MAX,
        ingestion_burst_factor: 3.0,
        ..LimitsConfig::default()
    });
    let ring = Arc::new(ReadLifecyclerMock {
        healthy_instances: 2,
        healthy_in_zone: 0,
        zones_count: 1,
    });
    let strategy = new_global_rate_strategy_with_burst_factor(limits, ring, false);
    assert_eq!(strategy.limit("test"), f64::MAX);
    assert_eq!(strategy.burst("test"), i64::MAX as usize);

    // zone-aware: limit is divided by zone count and distributors in zone
    let limits = overrides(LimitsConfig {
        ingestion_rate: 100000.0,
        ingestion_burst_size: 200000,
        ..LimitsConfig::default()
    });
    let ring = Arc::new(ReadLifecyclerMock {
        healthy_instances: 0,
        healthy_in_zone: 35,
        zones_count: 2,
    });
    let strategy = new_global_rate_strategy_with_burst_factor(limits, ring, true);
    assert!((strategy.limit("test") - 100000.0 / 35.0 / 2.0).abs() < 0.01);

    let ring = Arc::new(ReadLifecyclerMock {
        healthy_instances: 0,
        healthy_in_zone: 5,
        zones_count: 2,
    });
    let strategy = new_global_rate_strategy_with_burst_factor(
        overrides(LimitsConfig {
            ingestion_rate: 100000.0,
            ingestion_burst_size: 200000,
            ..LimitsConfig::default()
        }),
        ring,
        true,
    );
    assert_eq!(strategy.limit("test"), 100000.0 / 5.0 / 2.0);

    // zone-aware: 3 zones with burst factor
    let limits = overrides(LimitsConfig {
        ingestion_rate: 9000.0,
        ingestion_burst_factor: 2.0,
        ..LimitsConfig::default()
    });
    let ring = Arc::new(ReadLifecyclerMock {
        healthy_instances: 0,
        healthy_in_zone: 10,
        zones_count: 3,
    });
    let strategy = new_global_rate_strategy_with_burst_factor(limits, ring, true);
    assert_eq!(strategy.limit("test"), 300.0);
    assert_eq!(strategy.burst("test"), 600);

    // zone-aware: no healthy distributors returns global limit
    let limits = overrides(LimitsConfig {
        ingestion_rate: 1000.0,
        ingestion_burst_size: 10000,
        ..LimitsConfig::default()
    });
    let ring = Arc::new(ReadLifecyclerMock {
        healthy_instances: 0,
        healthy_in_zone: 0,
        zones_count: 2,
    });
    let strategy = new_global_rate_strategy_with_burst_factor(limits, ring, true);
    assert_eq!(strategy.limit("test"), 1000.0);
}
