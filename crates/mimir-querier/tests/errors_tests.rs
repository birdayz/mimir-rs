#![allow(warnings)]

//! Tests for pkg/querier/errors.go.

use mimir_querier::querier::{
    new_max_query_length_error, Config, Limits, QUERY_INGESTERS_WITHIN_FLAG, QUERY_STORE_AFTER_FLAG,
};

// Upstream: pkg/querier/errors_test.go::TestQuerier_Errors
#[test]
fn test_querier_errors() {
    let err = Config::default()
        .validate_limits(&Limits {
            query_ingesters_within: std::time::Duration::from_secs(60),
            ..Limits::default()
        })
        .unwrap_err();
    assert_eq!(
        err,
        format!("the -{QUERY_INGESTERS_WITHIN_FLAG} setting must be greater than -{QUERY_STORE_AFTER_FLAG} otherwise queries might return partial results")
    );

    assert_eq!(
        mimir_querier::querier::validate_query_time_range(10, 5, 10, 0).unwrap_err(),
        "empty time range"
    );

    assert_eq!(
        new_max_query_length_error(3_600_000, 60_000).to_string(),
        "the query time range exceeds the limit (query length: 1h0m0s, limit: 1m0s) (err-mimir-max-query-length). To adjust the related per-tenant limit, configure -querier.max-partial-query-length, or contact your service administrator."
    );
}
