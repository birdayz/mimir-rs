//! Query-shard label encoding and matcher extraction.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/sharding/label.go

pub mod label;

pub use label::{
    format_shard_id_label_value, parse_shard_id_label_value, remove_shard_from_matchers,
    shard_from_matchers, ParseShardError, ShardLabel, ShardSelector, SHARD_LABEL,
};
