//! Core metaconvert implementation, shared by the binary and its conformance tests.
//!
//! Ported from github.com/grafana/mimir/cmd/metaconvert/main.go (all logic) and
//! github.com/grafana/mimir/pkg/storage/tsdb/block/meta.go (Meta.Write).

pub mod cli;
pub mod convert;
pub mod logging;
pub mod meta_json;

pub use cli::Config;
pub use convert::{convert_tenant_blocks, run};
pub use meta_json::{
    encode_meta_json, encode_meta_json_with_source, COMPACTOR_SHARD_ID_EXTERNAL_LABEL,
    META_FILENAME,
};
