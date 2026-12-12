//! Ported from github.com/grafana/mimir/cmd/query-tee/main_test.go

use mimir_query_tee::config::ProxyConfig;
use mimir_query_tee::mimir_read_routes;

// Upstream: cmd/query-tee/main_test.go::TestMimirReadRoutes
#[test]
fn test_mimir_read_routes() {
    let mut cfg = ProxyConfig::default();
    cfg.server.server.http_path_prefix = String::new();
    for route in mimir_read_routes(&cfg) {
        assert!(
            route.path.starts_with("/api/v1/") || route.path.starts_with("/prometheus/"),
            "{}",
            route.path
        );
    }

    cfg.server.server.http_path_prefix = "/some/random/prefix///".to_string();
    for route in mimir_read_routes(&cfg) {
        assert!(
            route.path.starts_with("/api/v1/") || route.path.starts_with("/prometheus/"),
            "{}",
            route.path
        );
    }
}

// Upstream: cmd/query-tee/main_test.go::TestMimirReadRoutes_CardinalityRoutesNotRegistered
#[test]
fn test_mimir_read_routes_cardinality_routes_not_registered() {
    for route in mimir_read_routes(&ProxyConfig::default()) {
        assert!(
            !route.path.starts_with("/api/v1/cardinality/"),
            "route {} must not be registered",
            route.path
        );
    }
}
