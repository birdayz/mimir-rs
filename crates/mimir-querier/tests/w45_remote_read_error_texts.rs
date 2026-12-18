//! W45 remote-read error text conformance.
//!
//! Go source of truth: .ref/mimir/vendor/github.com/prometheus/prometheus/storage/remote/codec.go
//! (FromLabelMatchers) and .ref/mimir/pkg/querier/remote_read.go (response type negotiation).

use mimir_querier::remote_read::{query_from_remote_read_query, Query, RemoteLabelMatcher};

#[test]
fn invalid_label_matcher_type_matches_go() {
    let err = query_from_remote_read_query(&Query {
        start_timestamp_ms: 0,
        end_timestamp_ms: 1,
        matchers: vec![RemoteLabelMatcher {
            r#type: 7,
            name: "foo".to_string(),
            value: "bar".to_string(),
        }],
        hints: None,
    })
    .unwrap_err();
    assert_eq!(err, "invalid matcher type");
}

#[test]
fn unsupported_response_type_matches_go() {
    let err = mimir_querier::remote_read::negotiate_response_type(&[99]).unwrap_err();
    assert_eq!(
        err,
        "server does not support any of the requested response types: [99]; supported: map[SAMPLES:{} STREAMED_XOR_CHUNKS:{}]"
    );
}
