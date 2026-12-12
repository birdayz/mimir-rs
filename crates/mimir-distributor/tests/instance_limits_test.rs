//! Ported from github.com/grafana/mimir/pkg/distributor/instance_limits_test.go

use mimir_config::DistributorInstanceLimits;
use mimir_distributor::instance_limits::{
    set_default_instance_limits_for_yaml_unmarshalling, unmarshal_instance_limits_yaml,
};

// Upstream: pkg/distributor/instance_limits_test.go::TestInstanceLimitsUnmarshal
#[test]
fn test_instance_limits_unmarshal() {
    set_default_instance_limits_for_yaml_unmarshalling(DistributorInstanceLimits {
        max_ingestion_rate: 10.0,
        max_inflight_push_requests: 40,
        max_inflight_push_requests_bytes: 1024 * 1024,
    });

    let input = "
max_ingestion_rate: 125.678
max_inflight_push_requests: 50
";
    let limits = unmarshal_instance_limits_yaml(input).unwrap();

    assert_eq!(limits.max_ingestion_rate, 125.678);
    assert_eq!(limits.max_inflight_push_requests, 50);
    assert_eq!(limits.max_inflight_push_requests_bytes, 1024 * 1024);
}
