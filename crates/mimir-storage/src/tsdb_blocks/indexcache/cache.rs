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

/// Flat, per-fetch-batch index-cache result for series entries.
///
/// Values live in one contiguous byte arena and `entries` is sorted by
/// `SeriesRef`, so a batch needs no per-series `Vec`, no key `String`, and no
/// hash lookup. Duplicate response keys are collapsed last-value-wins before
/// the arena is built.
#[derive(Clone, Debug, Default)]
pub struct SeriesForRefArena {
    pub data: Vec<u8>,
    pub entries: Vec<(SeriesRef, u32, u32)>,
}

impl SeriesForRefArena {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn reserve(&mut self, entries: usize, bytes: usize) {
        self.entries.reserve(entries);
        self.data.reserve(bytes);
    }

    /// Returns the `(offset, len)` pair for an append to `data`, or `None`
    /// when the arena would outgrow its `u32` offsets. An unrepresentable
    /// entry is a cache miss, not a value that may alias or panic later.
    fn append_range(data: &[u8], len: usize) -> Option<(u32, u32)> {
        let off = u32::try_from(data.len()).ok()?;
        let len = u32::try_from(len).ok()?;
        let end = data.len().checked_add(len as usize)?;
        u32::try_from(end).ok()?;
        Some((off, len))
    }

    /// Appends one entry without normalizing. Call `finish_last_wins` after
    /// appending a batch.
    pub fn push(&mut self, id: SeriesRef, value: &[u8]) {
        let Some((off, len)) = Self::append_range(&self.data, value.len()) else {
            return;
        };
        self.data.extend_from_slice(value);
        self.entries.push((id, off, len));
    }

    /// Appends an owned entry. The value is copied into the arena and the
    /// temporary allocation is released.
    pub fn push_owned(&mut self, id: SeriesRef, value: Vec<u8>) {
        self.push(id, &value);
    }

    /// Sorts by `SeriesRef` and collapses duplicate response IDs, keeping the
    /// last appended value (dskit `hits[key] = item` semantics).
    pub fn finish_last_wins(&mut self) {
        if self.entries.len() < 2 {
            return;
        }
        // Stable by id, preserving append order for equal ids so the last
        // record wins, matching dskit's `hits[key] = item`.
        self.entries.sort_by_key(|&(id, _, _)| id);
        let mut write = 0usize;
        let mut start = 0usize;
        while start < self.entries.len() {
            let mut end = start + 1;
            while end < self.entries.len() && self.entries[end].0 == self.entries[start].0 {
                end += 1;
            }
            self.entries[write] = self.entries[end - 1];
            write += 1;
            start = end;
        }
        self.entries.truncate(write);
    }

    /// Sum of the retained values, matching `sumBytes` on the hits map.
    pub fn value_bytes(&self) -> usize {
        self.entries
            .iter()
            .map(|&(_, _, len)| usize::try_from(len).unwrap_or(usize::MAX))
            .sum()
    }

    #[inline]
    fn slice(&self, off: u32, len: u32) -> &[u8] {
        let off = off as usize;
        &self.data[off..off + len as usize]
    }

    /// Binary-search lookup for an unsorted query batch.
    #[inline]
    pub fn get(&self, id: SeriesRef) -> Option<&[u8]> {
        let at = self
            .entries
            .partition_point(|&(entry_id, _, _)| entry_id < id);
        let &(entry_id, off, len) = self.entries.get(at)?;
        (entry_id == id).then(|| self.slice(off, len))
    }

    /// Merge-walk lookup for a sorted query batch. `cursor` only moves forward.
    #[inline]
    pub fn get_sorted(&self, id: SeriesRef, cursor: &mut usize) -> Option<&[u8]> {
        while *cursor < self.entries.len() && self.entries[*cursor].0 < id {
            *cursor += 1;
        }
        let &(entry_id, off, len) = self.entries.get(*cursor)?;
        (entry_id == id).then(|| self.slice(off, len))
    }

    pub fn contains_id(&self, id: SeriesRef) -> bool {
        self.get(id).is_some()
    }

    pub fn from_map(map: HashMap<SeriesRef, Vec<u8>>) -> Self {
        let mut values: Vec<(SeriesRef, Vec<u8>)> = map.into_iter().collect();
        values.sort_unstable_by_key(|(id, _)| *id);
        let data_len = values.iter().map(|(_, value)| value.len()).sum();
        let mut data = Vec::with_capacity(data_len);
        let mut entries = Vec::with_capacity(values.len());
        for (id, value) in values {
            let Some((off, len)) = Self::append_range(&data, value.len()) else {
                continue;
            };
            data.extend_from_slice(&value);
            entries.push((id, off, len));
        }
        Self { data, entries }
    }

    /// Appends another flat arena, rebasing its value offsets. A combined
    /// arena larger than `u32::MAX` bytes is skipped so no offset saturates.
    pub fn extend_arena(&mut self, other: &SeriesForRefArena) {
        let Some(base) = u32::try_from(self.data.len()).ok() else {
            return;
        };
        if self
            .data
            .len()
            .checked_add(other.data.len())
            .is_none_or(|end| end > u32::MAX as usize)
        {
            return;
        }
        self.data.extend_from_slice(&other.data);
        let data_len = self.data.len();
        self.entries
            .extend(other.entries.iter().filter_map(|&(id, off, len)| {
                let off = off.checked_add(base)?;
                let end = off.checked_add(len)? as usize;
                (end <= data_len).then_some((id, off, len))
            }));
    }

    pub fn into_map(self) -> HashMap<SeriesRef, Vec<u8>> {
        let mut map = HashMap::with_capacity(self.entries.len());
        for (id, off, len) in self.entries {
            let start = off as usize;
            let end = start + len as usize;
            map.insert(id, self.data[start..end].to_vec());
        }
        map
    }
}

impl std::ops::Index<SeriesRef> for SeriesForRefArena {
    type Output = [u8];

    fn index(&self, id: SeriesRef) -> &Self::Output {
        self.get(id).expect("series ref missing from arena")
    }
}

impl PartialEq for SeriesForRefArena {
    fn eq(&self, other: &Self) -> bool {
        self.entries.len() == other.entries.len()
            && self.entries.iter().zip(&other.entries).all(
                |(&(id, off, len), &(other_id, other_off, other_len))| {
                    id == other_id && self.slice(off, len) == other.slice(other_off, other_len)
                },
            )
    }
}

impl Eq for SeriesForRefArena {}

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
    /// Allocation-free variant for fixed-shape series keys. The default
    /// implementation preserves compatibility for in-memory/mock/custom
    /// caches; `RemoteIndexCache` overrides it with the flat wire path.
    fn FetchMultiSeriesForRefsArena(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (SeriesForRefArena, Vec<SeriesRef>) {
        let (hits, misses) = self.FetchMultiSeriesForRefs(ctx, user_id, block_id, ids);
        (SeriesForRefArena::from_map(hits), misses)
    }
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
    fn FetchMultiSeriesForRefsArena(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (SeriesForRefArena, Vec<SeriesRef>) {
        (**self).FetchMultiSeriesForRefsArena(ctx, user_id, block_id, ids)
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
    fn FetchMultiSeriesForRefsArena(
        &self,
        ctx: &(),
        user_id: &str,
        block_id: Ulid,
        ids: &[SeriesRef],
    ) -> (SeriesForRefArena, Vec<SeriesRef>) {
        (**self).FetchMultiSeriesForRefsArena(ctx, user_id, block_id, ids)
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
            cfg.memcached.validate()?;
            super::memcached::new_cache(
                mimir_cache::MemcachedClientConfig {
                    addresses: cfg.memcached.addresses.join(","),
                    ..Default::default()
                },
                registry,
            )
        }
        _ => Err(IndexCacheError::new(ERR_UNSUPPORTED_INDEX_CACHE_BACKEND)),
    }
}

/// Constructs the gateway cache without discarding any Memcached client settings.
pub fn new_index_cache_from_config(
    cfg: &mimir_config::IndexCacheConfig,
    registry: Option<&Registry>,
) -> Result<Arc<dyn IndexCache>, IndexCacheError> {
    match cfg.backend.as_str() {
        super::config::BackendMemcached => super::memcached::new_cache(
            mimir_cache::MemcachedClientConfig::from_mimir_config(&cfg.memcached),
            registry,
        ),
        super::config::BackendInMemory => {
            let mut config =
                super::config::InMemoryIndexCacheConfig::new(cfg.inmemory.max_size_bytes, 0);
            config.validate()?;
            Ok(InMemoryIndexCache::new_with_config(config, registry)?)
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
