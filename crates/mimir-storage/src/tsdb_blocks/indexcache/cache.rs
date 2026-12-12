//! Index cache core types, canonical keys and constructors.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/tsdb/indexcache/cache.go
//! - github.com/grafana/mimir/pkg/storage/sharding/label.go
//!
//! Provenance-includes-location: https://github.com/thanos-io/thanos/blob/main/pkg/store/cache/cache.go
//! Provenance-includes-license: Apache-2.0
//! Provenance-includes-copyright: The Thanos Authors.
#![allow(non_snake_case, non_camel_case_types, non_upper_case_globals)]

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use prometheus::Registry;
use ulid::Ulid;

use super::blake2b;
use super::config::IndexCacheConfig;
use super::inmemory::InMemoryIndexCache;

pub const DEFAULT_TTL: Duration = Duration::from_secs(7 * 24 * 60 * 60);
#[allow(non_upper_case_globals)]
pub const defaultTTL: Duration = DEFAULT_TTL;

pub const CACHE_TYPE_POSTINGS: &str = "Postings";
pub const CACHE_TYPE_SERIES_FOR_REF: &str = "SeriesForRef";
pub const CACHE_TYPE_EXPANDED_POSTINGS: &str = "ExpandedPostings";
pub const CACHE_TYPE_SERIES_FOR_POSTINGS: &str = "SeriesForPostings";
pub const CACHE_TYPE_LABEL_NAMES: &str = "LabelNames";
pub const CACHE_TYPE_LABEL_VALUES: &str = "LabelValues";

#[allow(non_upper_case_globals)]
pub const cacheTypePostings: &str = CACHE_TYPE_POSTINGS;
#[allow(non_upper_case_globals)]
pub const cacheTypeSeriesForRef: &str = CACHE_TYPE_SERIES_FOR_REF;
#[allow(non_upper_case_globals)]
pub const cacheTypeExpandedPostings: &str = CACHE_TYPE_EXPANDED_POSTINGS;
#[allow(non_upper_case_globals)]
pub const cacheTypeSeriesForPostings: &str = CACHE_TYPE_SERIES_FOR_POSTINGS;
#[allow(non_upper_case_globals)]
pub const cacheTypeLabelNames: &str = CACHE_TYPE_LABEL_NAMES;
#[allow(non_upper_case_globals)]
pub const cacheTypeLabelValues: &str = CACHE_TYPE_LABEL_VALUES;

pub const ALL_CACHE_TYPES: [&str; 6] = [
    CACHE_TYPE_POSTINGS,
    CACHE_TYPE_SERIES_FOR_REF,
    CACHE_TYPE_EXPANDED_POSTINGS,
    CACHE_TYPE_SERIES_FOR_POSTINGS,
    CACHE_TYPE_LABEL_NAMES,
    CACHE_TYPE_LABEL_VALUES,
];

#[allow(non_upper_case_globals)]
pub static allCacheTypes: [&str; 6] = ALL_CACHE_TYPES;

pub type SeriesRef = u64;

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Label {
    pub name: String,
    pub value: String,
}

impl Label {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }

    #[allow(non_snake_case)]
    pub fn Name(&self) -> &str {
        &self.name
    }

    #[allow(non_snake_case)]
    pub fn Value(&self) -> &str {
        &self.value
    }
}

impl From<(&str, &str)> for Label {
    fn from(value: (&str, &str)) -> Self {
        Self::new(value.0, value.1)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[repr(u8)]
pub enum MatchType {
    Equal = 0,
    NotEqual = 1,
    RegexMatch = 2,
    RegexNotMatch = 3,
}

impl MatchType {
    pub const MatchEqual: Self = Self::Equal;
    pub const MatchNotEqual: Self = Self::NotEqual;
    pub const MatchRegexp: Self = Self::RegexMatch;
    pub const MatchNotRegexp: Self = Self::RegexNotMatch;

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Equal => "=",
            Self::NotEqual => "!=",
            Self::RegexMatch => "=~",
            Self::RegexNotMatch => "!~",
        }
    }

    #[allow(non_snake_case)]
    pub fn String(self) -> &'static str {
        self.as_str()
    }
}

impl fmt::Display for MatchType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[allow(non_upper_case_globals)]
pub const MatchEqual: MatchType = MatchType::Equal;
#[allow(non_upper_case_globals)]
pub const MatchNotEqual: MatchType = MatchType::NotEqual;
#[allow(non_upper_case_globals)]
pub const MatchRegexp: MatchType = MatchType::RegexMatch;
#[allow(non_upper_case_globals)]
pub const MatchNotRegexp: MatchType = MatchType::RegexNotMatch;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LabelMatcher {
    pub match_type: MatchType,
    pub name: String,
    pub value: String,
}

impl LabelMatcher {
    pub fn new(match_type: MatchType, name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            match_type,
            name: name.into(),
            value: value.into(),
        }
    }

    #[allow(non_snake_case)]
    pub fn MustNewMatcher(
        match_type: MatchType,
        name: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        Self::new(match_type, name, value)
    }

    #[allow(non_snake_case)]
    pub fn Type(&self) -> MatchType {
        self.match_type
    }

    #[allow(non_snake_case)]
    pub fn Name(&self) -> &str {
        &self.name
    }

    #[allow(non_snake_case)]
    pub fn Value(&self) -> &str {
        &self.value
    }
}

pub type Matcher = LabelMatcher;

#[allow(non_snake_case)]
pub fn MustNewMatcher(
    match_type: MatchType,
    name: impl Into<String>,
    value: impl Into<String>,
) -> LabelMatcher {
    LabelMatcher::new(match_type, name, value)
}

pub trait MatcherRef {
    fn matcher(&self) -> &LabelMatcher;
}

impl MatcherRef for LabelMatcher {
    fn matcher(&self) -> &LabelMatcher {
        self
    }
}

impl MatcherRef for &LabelMatcher {
    fn matcher(&self) -> &LabelMatcher {
        self
    }
}

pub type LabelMatchersKey = String;
pub type PostingsKey = String;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct ShardSelector {
    pub shard_index: u64,
    pub shard_count: u64,
}

impl ShardSelector {
    pub const fn new(shard_index: u64, shard_count: u64) -> Self {
        Self {
            shard_index,
            shard_count,
        }
    }

    #[allow(non_snake_case)]
    pub fn LabelValue(&self) -> String {
        FormatShardIDLabelValue(self.shard_index, self.shard_count)
    }
}

pub const SHARD_LABEL: &str = "__query_shard__";
#[allow(non_upper_case_globals)]
pub const ShardLabel: &str = SHARD_LABEL;

#[allow(non_snake_case)]
pub fn FormatShardIDLabelValue(shard_id: u64, shard_count: u64) -> String {
    format!("{}_of_{}", shard_id + 1, shard_count)
}

pub fn ParseShardIDLabelValue(value: &str) -> Result<(u64, u64), String> {
    let parts: Vec<&str> = value.split('_').collect();
    if parts.len() != 3 || parts[1] != "of" {
        return Err(format!("invalid shard ID: {value:?}"));
    }
    let one_based = parts[0]
        .parse::<u64>()
        .map_err(|_| format!("invalid shard ID: {value:?}: invalid shard index"))?;
    let count = parts[2]
        .parse::<u64>()
        .map_err(|e| format!("invalid shard ID: {value:?}: {e}"))?;
    if one_based == 0 {
        return Err(format!(
            "invalid shard ID: {value:?}: shard index starts at 1"
        ));
    }
    Ok((one_based - 1, count))
}

pub trait BlockIdArg {
    fn block_id_string(&self) -> String;
}

impl BlockIdArg for Ulid {
    fn block_id_string(&self) -> String {
        self.to_string()
    }
}

impl BlockIdArg for &Ulid {
    fn block_id_string(&self) -> String {
        (*self).to_string()
    }
}

impl BlockIdArg for str {
    fn block_id_string(&self) -> String {
        self.to_string()
    }
}

impl BlockIdArg for &str {
    fn block_id_string(&self) -> String {
        (*self).to_string()
    }
}

impl BlockIdArg for String {
    fn block_id_string(&self) -> String {
        self.clone()
    }
}

impl BlockIdArg for &String {
    fn block_id_string(&self) -> String {
        (*self).clone()
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockMeta {
    pub min_time: i64,
    pub max_time: i64,
}

impl BlockMeta {
    pub const fn new(min_time: i64, max_time: i64) -> Self {
        Self { min_time, max_time }
    }
}

#[allow(non_snake_case)]
pub fn BlockTTL(meta: &BlockMeta) -> Duration {
    block_ttl_from_min_max(meta.min_time, meta.max_time)
}

#[allow(non_snake_case)]
pub fn block_ttl(min_time_ms: i64, max_time_ms: i64) -> Duration {
    block_ttl_from_min_max(min_time_ms, max_time_ms)
}

fn block_ttl_from_min_max(min_time_ms: i64, max_time_ms: i64) -> Duration {
    let mut duration_ms = max_time_ms.saturating_sub(min_time_ms);
    let hour_ms = 60 * 60 * 1000;
    if duration_ms % hour_ms != 0 {
        duration_ms += hour_ms - duration_ms % hour_ms;
    }
    let duration = Duration::from_millis(duration_ms.max(hour_ms) as u64);
    if duration < Duration::from_secs(24 * 60 * 60) {
        return duration;
    }
    DEFAULT_TTL
}

/// Returns the native-endian bytes backing `postings`. On the supported
/// little-endian targets this is exactly Go's unsafe cast of []SeriesRef.
#[allow(non_snake_case)]
pub fn unsafeCastPostingsToBytes(postings: &[SeriesRef]) -> Vec<u8> {
    let mut out = Vec::with_capacity(std::mem::size_of_val(postings));
    for posting in postings {
        out.extend_from_slice(&posting.to_le_bytes());
    }
    out
}

#[allow(non_snake_case)]
pub fn unsafe_cast_postings_to_bytes(postings: &[SeriesRef]) -> Vec<u8> {
    unsafeCastPostingsToBytes(postings)
}

#[allow(non_snake_case)]
pub fn CanonicalPostingsKey(postings: &[SeriesRef]) -> PostingsKey {
    let bytes = unsafeCastPostingsToBytes(postings);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(blake2b::sum256(&bytes))
}

#[allow(non_snake_case)]
pub fn canonical_postings_key(postings: &[SeriesRef]) -> PostingsKey {
    CanonicalPostingsKey(postings)
}

#[allow(non_snake_case)]
pub fn CanonicalLabelMatchersKey<M: MatcherRef>(matchers: &[M]) -> LabelMatchersKey {
    let mut sorted: Vec<&LabelMatcher> = matchers.iter().map(MatcherRef::matcher).collect();
    sorted.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then_with(|| a.match_type.cmp(&b.match_type))
            .then_with(|| a.value.cmp(&b.value))
    });

    let mut size = 0usize;
    for m in &sorted {
        size += m.name.len() + m.value.len() + 2 + 1;
    }
    let mut out = Vec::with_capacity(size);
    for m in sorted {
        out.extend_from_slice(m.name.as_bytes());
        out.extend_from_slice(m.match_type.as_str().as_bytes());
        out.extend_from_slice(m.value.as_bytes());
        out.push(0);
    }
    String::from_utf8(out).expect("matcher key built from valid UTF-8 strings")
}

#[allow(non_snake_case)]
pub fn canonical_label_matchers_key<M: MatcherRef>(matchers: &[M]) -> LabelMatchersKey {
    CanonicalLabelMatchersKey(matchers)
}

pub fn shardKey(shard: Option<&ShardSelector>) -> String {
    match shard {
        None => "all".to_string(),
        Some(s) => s.LabelValue(),
    }
}

#[allow(non_snake_case)]
pub fn shard_key(shard: Option<&ShardSelector>) -> String {
    shardKey(shard)
}

pub trait BytesResult {
    fn next(&mut self) -> (Option<Vec<u8>>, bool);
    fn remaining(&self) -> usize;
    fn size(&self) -> usize;

    #[allow(non_snake_case)]
    fn Next(&mut self) -> (Option<Vec<u8>>, bool) {
        self.next()
    }

    #[allow(non_snake_case)]
    fn Remaining(&self) -> usize {
        self.remaining()
    }

    #[allow(non_snake_case)]
    fn Size(&self) -> usize {
        self.size()
    }
}

impl BytesResult for Box<dyn BytesResult> {
    fn next(&mut self) -> (Option<Vec<u8>>, bool) {
        (**self).next()
    }
    fn remaining(&self) -> usize {
        (**self).remaining()
    }
    fn size(&self) -> usize {
        (**self).size()
    }
}

#[derive(Clone, Debug)]
pub struct MapIterator<K> {
    #[allow(non_snake_case)]
    pub M: HashMap<K, Vec<u8>>,
    #[allow(non_snake_case)]
    pub Keys: Vec<K>,
    #[doc(hidden)]
    pub pos: usize,
}

impl<K> MapIterator<K> {
    pub fn new(m: HashMap<K, Vec<u8>>, keys: Vec<K>) -> Self {
        Self {
            M: m,
            Keys: keys,
            pos: 0,
        }
    }
}

impl<K: std::hash::Hash + Eq + Clone> BytesResult for MapIterator<K> {
    fn next(&mut self) -> (Option<Vec<u8>>, bool) {
        if self.pos >= self.Keys.len() {
            return (None, false);
        }
        let key = &self.Keys[self.pos];
        self.pos += 1;
        (self.M.get(key).cloned(), true)
    }

    fn remaining(&self) -> usize {
        self.Keys.len().saturating_sub(self.pos)
    }

    fn size(&self) -> usize {
        self.M.values().map(Vec::len).sum()
    }
}

impl<K: std::hash::Hash + Eq + Clone> MapIterator<K> {
    #[allow(non_snake_case)]
    pub fn Next(&mut self) -> (Option<Vec<u8>>, bool) {
        self.next()
    }
    #[allow(non_snake_case)]
    pub fn Remaining(&self) -> usize {
        self.remaining()
    }
    #[allow(non_snake_case)]
    pub fn Size(&self) -> usize {
        self.size()
    }
}

#[allow(non_snake_case)]
pub trait IndexCache: Send + Sync {
    fn StorePostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        label: Label,
        value: Vec<u8>,
        ttl: Duration,
    );
    fn FetchMultiPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        keys: &[Label],
    ) -> Box<dyn BytesResult + Send>;
    fn StoreSeriesForRef(
        &self,
        user_id: &str,
        block_id: Ulid,
        id: SeriesRef,
        value: Vec<u8>,
        ttl: Duration,
    );
    fn FetchMultiSeriesForRefs(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>);
    fn StoreExpandedPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    );
    fn FetchExpandedPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool);
    fn StoreSeriesForPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
        value: Vec<u8>,
    );
    fn FetchSeriesForPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool);
    fn StoreLabelNames(
        &self,
        user_id: &str,
        block_id: Ulid,
        matchers_key: LabelMatchersKey,
        value: Vec<u8>,
    );
    fn FetchLabelNames(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool);
    fn StoreLabelValues(
        &self,
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        matchers_key: LabelMatchersKey,
        value: Vec<u8>,
    );
    fn FetchLabelValues(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        matchers_key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool);
}

#[allow(non_snake_case)]
impl<T: IndexCache + ?Sized> IndexCache for Box<T> {
    fn StorePostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        label: Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        (**self).StorePostings(user_id, block_id, label, value, ttl)
    }
    fn FetchMultiPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        keys: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        (**self).FetchMultiPostings(ctx, user_id, block_id, keys)
    }
    fn StoreSeriesForRef(
        &self,
        user_id: &str,
        block_id: Ulid,
        id: SeriesRef,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        (**self).StoreSeriesForRef(user_id, block_id, id, value, ttl)
    }
    fn FetchMultiSeriesForRefs(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        (**self).FetchMultiSeriesForRefs(ctx, user_id, block_id, ids)
    }
    fn StoreExpandedPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    ) {
        (**self).StoreExpandedPostings(user_id, block_id, key, strategy, value)
    }
    fn FetchExpandedPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        (**self).FetchExpandedPostings(ctx, user_id, block_id, key, strategy)
    }
    fn StoreSeriesForPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
        value: Vec<u8>,
    ) {
        (**self).StoreSeriesForPostings(user_id, block_id, shard, postings_key, value)
    }
    fn FetchSeriesForPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        (**self).FetchSeriesForPostings(ctx, user_id, block_id, shard, postings_key)
    }
    fn StoreLabelNames(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        (**self).StoreLabelNames(user_id, block_id, key, value)
    }
    fn FetchLabelNames(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        (**self).FetchLabelNames(ctx, user_id, block_id, key)
    }
    fn StoreLabelValues(
        &self,
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        (**self).StoreLabelValues(user_id, block_id, label_name, key, value)
    }
    fn FetchLabelValues(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        (**self).FetchLabelValues(ctx, user_id, block_id, label_name, key)
    }
}

#[allow(non_snake_case)]
impl<T: IndexCache + ?Sized> IndexCache for Arc<T> {
    fn StorePostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        label: Label,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        (**self).StorePostings(user_id, block_id, label, value, ttl)
    }
    fn FetchMultiPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        keys: &[Label],
    ) -> Box<dyn BytesResult + Send> {
        (**self).FetchMultiPostings(ctx, user_id, block_id, keys)
    }
    fn StoreSeriesForRef(
        &self,
        user_id: &str,
        block_id: Ulid,
        id: SeriesRef,
        value: Vec<u8>,
        ttl: Duration,
    ) {
        (**self).StoreSeriesForRef(user_id, block_id, id, value, ttl)
    }
    fn FetchMultiSeriesForRefs(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (HashMap<SeriesRef, Vec<u8>>, Vec<SeriesRef>) {
        (**self).FetchMultiSeriesForRefs(ctx, user_id, block_id, ids)
    }
    fn StoreExpandedPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
        value: Vec<u8>,
    ) {
        (**self).StoreExpandedPostings(user_id, block_id, key, strategy, value)
    }
    fn FetchExpandedPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        strategy: String,
    ) -> (Option<Vec<u8>>, bool) {
        (**self).FetchExpandedPostings(ctx, user_id, block_id, key, strategy)
    }
    fn StoreSeriesForPostings(
        &self,
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
        value: Vec<u8>,
    ) {
        (**self).StoreSeriesForPostings(user_id, block_id, shard, postings_key, value)
    }
    fn FetchSeriesForPostings(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        shard: Option<ShardSelector>,
        postings_key: PostingsKey,
    ) -> (Option<Vec<u8>>, bool) {
        (**self).FetchSeriesForPostings(ctx, user_id, block_id, shard, postings_key)
    }
    fn StoreLabelNames(
        &self,
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        (**self).StoreLabelNames(user_id, block_id, key, value)
    }
    fn FetchLabelNames(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        (**self).FetchLabelNames(ctx, user_id, block_id, key)
    }
    fn StoreLabelValues(
        &self,
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
        value: Vec<u8>,
    ) {
        (**self).StoreLabelValues(user_id, block_id, label_name, key, value)
    }
    fn FetchLabelValues(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        label_name: String,
        key: LabelMatchersKey,
    ) -> (Option<Vec<u8>>, bool) {
        (**self).FetchLabelValues(ctx, user_id, block_id, label_name, key)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexCacheError {
    message: String,
}

impl IndexCacheError {
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    pub fn message(&self) -> &str {
        &self.message
    }
}

impl fmt::Display for IndexCacheError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for IndexCacheError {}

impl From<super::config::ConfigError> for IndexCacheError {
    fn from(value: super::config::ConfigError) -> Self {
        Self::new(value.to_string())
    }
}

pub const ERR_UNSUPPORTED_INDEX_CACHE_BACKEND: &str = "unsupported index cache backend";
pub const ERR_NO_MEMCACHED_ADDRESSES: &str = "no memcached addresses provided";

#[allow(non_snake_case)]
pub fn NewIndexCache(
    cfg: IndexCacheConfig,
    registry: Option<&Registry>,
) -> Result<Arc<dyn IndexCache>, IndexCacheError> {
    match cfg.backend.as_str() {
        super::config::BackendInMemory => {
            let cache = InMemoryIndexCache::new_with_config(cfg.in_memory, registry)?;
            Ok(cache)
        }
        super::config::BackendMemcached => {
            let mut cfg = cfg;
            cfg.validate()?;
            Err(IndexCacheError::new(
                "memcached index cache client is not available in this crate",
            ))
        }
        _ => Err(IndexCacheError::new(ERR_UNSUPPORTED_INDEX_CACHE_BACKEND)),
    }
}

pub fn new_index_cache(
    cfg: &IndexCacheConfig,
    registry: Option<&Registry>,
) -> Result<Arc<dyn IndexCache>, IndexCacheError> {
    NewIndexCache(cfg.clone(), registry)
}

pub fn initLabelValuesForAllCacheTypes<M: prometheus::core::MetricVecBuilder>(
    vec: &prometheus::core::MetricVec<M>,
) {
    for typ in allCacheTypes {
        vec.get_metric_with_label_values(&[typ])
            .expect("initialized index cache metric label");
    }
}

pub fn sumBytes<T: std::hash::Hash + Eq>(values: &HashMap<T, Vec<u8>>) -> usize {
    values.values().map(Vec::len).sum()
}
