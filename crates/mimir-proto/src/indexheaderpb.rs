//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb/sparse.proto

#![allow(
    unused_imports,
    non_camel_case_types,
    non_snake_case,
    clippy::derive_partial_eq_without_eq,
    clippy::large_enum_variant,
    clippy::upper_case_acronyms
)]

use prost::Message as _;

#[derive(Clone, PartialEq, prost::Message)]
pub struct Sparse {
    #[prost(message, optional, tag = "1")]
    pub symbols: Option<crate::indexheaderpb::Symbols>,
    #[prost(message, optional, tag = "2")]
    pub postings_offset_table: Option<crate::indexheaderpb::PostingOffsetTable>,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Symbols {
    #[prost(int64, repeated, tag = "1")]
    pub offsets: Vec<i64>,
    #[prost(int64, tag = "2")]
    pub symbols_count: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PostingOffsetTable {
    #[prost(map = "string, message", tag = "1")]
    pub postings: std::collections::HashMap<String, crate::indexheaderpb::PostingValueOffsets>,
    #[prost(int64, tag = "2")]
    pub posting_offset_in_memory_sampling: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PostingValueOffsets {
    #[prost(message, repeated, tag = "1")]
    pub offsets: Vec<crate::indexheaderpb::PostingOffset>,
    #[prost(int64, tag = "2")]
    pub last_val_offset: i64,
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct PostingOffset {
    #[prost(string, tag = "1")]
    pub value: String,
    #[prost(int64, tag = "2")]
    pub table_off: i64,
}
