//! W42: Go-oracle differential conformance for querier batch/chain iterators and
//! streaming PromQL instant/range vector selectors.
//!
//! Upstream Go references:
//! - pkg/querier/batch/{batch,merge,non_overlapping}.go
//! - vendor/github.com/prometheus/prometheus/storage/merge.go
//! - pkg/streamingpromql/operators/selectors/{instant,range}_vector_selector.go
//! - pkg/streamingpromql/operators/functions/{function_over_range_vector,rate_increase,range_vectors}.go

mod w42_iterator_oracle;

use mimir_conformance::oracle::ensure_go_oracle_built;
use serde_json::{json, Value};

#[test]
fn w42_go_oracle_subcommands_are_available() {
    ensure_go_oracle_built().expect("go-oracle");
    for command in [
        "querier-batch-merge",
        "chain-sample-iterator",
        "instant-vector-selector",
        "range-vector-function",
    ] {
        let value: Value = mimir_conformance::oracle::invoke_oracle(command, &json!({"cases": []}))
            .unwrap_or_else(|err| panic!("{command} unavailable: {err}"));
        assert!(value.get("results").is_some(), "{command}: {value}");
    }
}
