#![allow(non_snake_case, non_camel_case_types)]

//! Ports of Mimir pkg/storage/tsdb/indexcache/*_test.go.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use ulid::Ulid;

use mimir_storage::tsdb_blocks::indexcache::{
    blake2b, block_ttl, cacheTypeExpandedPostings, cacheTypeLabelNames, cacheTypeLabelValues,
    cacheTypePostings, cacheTypeSeriesForPostings, cacheTypeSeriesForRef,
    canonical_label_matchers_key, sliceHeaderSize, unsafe_cast_postings_to_bytes, BackendInMemory,
    BackendMemcached, BlockMeta, BlockTTL, CacheKeyPostings, CacheKeySeriesForRef,
    CanonicalPostingsKey, ConfigError, InMemoryIndexCache, InMemoryIndexCacheConfig, IndexCache,
    IndexCacheConfig, Label, LabelMatcher, LabelMatchersKey, MatchType, ShardSelector,
    CACHE_TYPE_EXPANDED_POSTINGS, CACHE_TYPE_LABEL_NAMES, CACHE_TYPE_LABEL_VALUES,
    CACHE_TYPE_POSTINGS, CACHE_TYPE_SERIES_FOR_POSTINGS, CACHE_TYPE_SERIES_FOR_REF,
};

const HOUR: Duration = Duration::from_secs(3600);

fn new_inmemory_logged(
    config: InMemoryIndexCacheConfig,
    logs: Arc<Mutex<Vec<String>>>,
) -> Arc<InMemoryIndexCache> {
    let logger = Arc::new(move |line: &str| logs.lock().expect("log lock").push(line.to_string()));
    InMemoryIndexCache::new_with_config_and_logger(config, None, Some(logger)).expect("cache")
}

fn assert_other_inmemory_metrics_zero(cache: &InMemoryIndexCache, except: &str) {
    for typ in [
        CACHE_TYPE_POSTINGS,
        CACHE_TYPE_SERIES_FOR_REF,
        CACHE_TYPE_EXPANDED_POSTINGS,
        CACHE_TYPE_SERIES_FOR_POSTINGS,
        CACHE_TYPE_LABEL_NAMES,
        CACHE_TYPE_LABEL_VALUES,
    ] {
        if typ == except {
            continue;
        }
        assert_eq!(0.0, counter(&cache.overflow, typ), "overflow {typ}");
        assert_eq!(0.0, counter(&cache.evicted, typ), "evicted {typ}");
        assert_eq!(0.0, counter(&cache.added, typ), "added {typ}");
        assert_eq!(0.0, counter(&cache.requests, typ), "requests {typ}");
        assert_eq!(0.0, counter(&cache.hits, typ), "hits {typ}");
    }
}

fn block(n: u64) -> Ulid {
    Ulid::from_parts(n, 0)
}

fn label(name: &str, value: &str) -> Label {
    Label::new(name, value)
}

fn matcher(match_type: MatchType, name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(match_type, name, value)
}

fn matchers_key(matchers: &[LabelMatcher]) -> LabelMatchersKey {
    canonical_label_matchers_key(matchers)
}

fn new_inmemory(
    config: InMemoryIndexCacheConfig,
) -> (Arc<InMemoryIndexCache>, Option<prometheus::Registry>) {
    let registry = prometheus::Registry::new();
    let cache = InMemoryIndexCache::new_with_config(config, Some(&registry)).expect("cache");
    (cache, Some(registry))
}

fn counter(vec: &prometheus::CounterVec, typ: &str) -> f64 {
    vec.with_label_values(&[typ]).get()
}

fn gauge(vec: &prometheus::GaugeVec, typ: &str) -> f64 {
    vec.with_label_values(&[typ]).get()
}

fn test_fetch_multi_postings(
    cache: &dyn IndexCache,
    user: &str,
    id: Ulid,
    keys: &[Label],
    expected: &HashMap<Label, Vec<u8>>,
) {
    let mut result = cache.FetchMultiPostings(&(), user, id, keys);
    assert_eq!(keys.len(), result.remaining());
    for key in keys {
        let (actual, ok) = result.next();
        assert!(ok);
        assert_eq!(expected.get(key), actual.as_ref(), "key={key:?}");
    }
    assert_eq!((None, false), result.next());
}

// Upstream: pkg/storage/tsdb/indexcache/cache_test.go::TestCanonicalLabelMatchersKey
#[test]
fn test_canonical_label_matchers_key() {
    let m1 = matcher(MatchType::Equal, "foo", "bar");
    let m2 = matcher(MatchType::Equal, "bar", "foo");
    let m3 = matcher(MatchType::NotEqual, "foo", "bar");
    let m4 = matcher(MatchType::RegexMatch, "foo", "bar");
    let m5 = matcher(MatchType::RegexNotMatch, "foo", "bar");
    let separator = char::from(0).to_string();
    let expected = ["bar=foo", "foo=bar", "foo!=bar", "foo=~bar", "foo!~bar", ""].join(&separator);
    let all = vec![m1, m2, m3, m4, m5];

    for shift in 0..all.len() {
        let mut shuffled = all.clone();
        shuffled.rotate_left(shift);
        assert_eq!(expected, canonical_label_matchers_key(&shuffled));
        shuffled.reverse();
        assert_eq!(expected, canonical_label_matchers_key(&shuffled));
    }
}

// Upstream: pkg/storage/tsdb/indexcache/cache_test.go::TestUnsafeCastPostingsToBytes
#[test]
fn test_unsafe_cast_postings_to_bytes() {
    fn slow(postings: &[u64]) -> Vec<u8> {
        let mut out = vec![0; postings.len() * 8];
        for (i, posting) in postings.iter().enumerate() {
            for octet in 0..8 {
                out[i * 8 + octet] = (posting >> (octet * 8)) as u8;
            }
        }
        out
    }

    let base = [1, 2];
    assert_eq!(slow(&base), unsafe_cast_postings_to_bytes(&base));
    let empty: [u64; 0] = [];
    assert_eq!(slow(&empty), unsafe_cast_postings_to_bytes(&empty));
    let nil: &[u64] = &[];
    assert!(unsafe_cast_postings_to_bytes(nil).is_empty());

    let many: Vec<u64> = (1..=300).collect();
    assert_eq!(slow(&many), unsafe_cast_postings_to_bytes(&many));
}

// Upstream: pkg/storage/tsdb/indexcache/cache_test.go::TestCanonicalPostingsKey
#[test]
fn test_canonical_postings_key() {
    let p1 = [1, 2, 3, 4];
    let p2 = [5, 6, 7, 8];
    assert_ne!(CanonicalPostingsKey(&p1), CanonicalPostingsKey(&p2));

    let prefix = [1, 2, 3, 4, 5];
    assert_ne!(CanonicalPostingsKey(&p1), CanonicalPostingsKey(&prefix));

    let mut capacity = Vec::with_capacity(8);
    capacity.extend_from_slice(&p1);
    assert_eq!(CanonicalPostingsKey(&p1), CanonicalPostingsKey(&capacity));

    let key = CanonicalPostingsKey(&p1);
    let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(key.as_bytes())
        .unwrap();
    assert_eq!(32, decoded.len());
    let expected = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(blake2b::sum256(
        &[1u64, 2, 3, 4]
            .iter()
            .flat_map(|v| v.to_le_bytes())
            .collect::<Vec<_>>(),
    ));
    assert_eq!(expected, key);
}

// Upstream: pkg/storage/tsdb/indexcache/cache_test.go::TestBlockTTL
#[test]
fn test_block_ttl() {
    let cases = [
        ("30m block", 1_700_000_000_000, 1_700_001_800_000, 1),
        ("1h block", 1_700_000_000_000, 1_700_003_600_000, 1),
        ("65m block", 1_700_000_000_000, 1_700_003_900_000, 2),
        ("2h block", 1_700_000_000_000, 1_700_007_200_000, 2),
        ("3h block", 1_700_000_000_000, 1_700_010_800_000, 3),
        ("185m block", 1_700_000_000_000, 1_700_011_100_000, 4),
        ("10h block", 1_700_000_000_000, 1_700_036_000_000, 10),
        ("12h block", 1_700_000_000_000, 1_700_043_200_000, 12),
        ("20h block", 1_700_000_000_000, 1_700_072_000_000, 20),
        ("24h block", 1_700_000_000_000, 1_700_086_400_000, 168),
    ];
    for (name, min_time, max_time, hours) in cases {
        let meta = BlockMeta::new(min_time, max_time);
        assert_eq!(Duration::from_secs(hours * 3600), BlockTTL(&meta), "{name}");
        assert_eq!(
            Duration::from_secs(hours * 3600),
            block_ttl(min_time, max_time)
        );
    }
}

// Upstream: pkg/storage/tsdb/indexcache/config_test.go::TestIndexCacheConfig_Validate
#[test]
fn test_index_cache_config_validate() {
    let mut default_cfg = IndexCacheConfig::default();
    assert_eq!(Ok(()), default_cfg.validate());
    assert_eq!(BackendInMemory, default_cfg.backend);
    assert_eq!(
        1024 * 1024 * 1024,
        default_cfg.in_memory.max_cache_size_bytes
    );
    assert_eq!(128 * 1024 * 1024, default_cfg.in_memory.max_item_size_bytes);

    let mut unsupported = IndexCacheConfig {
        backend: "xxx".to_string(),
        ..IndexCacheConfig::default()
    };
    assert_eq!(
        Err(ConfigError::new("unsupported index cache backend")),
        unsupported.validate()
    );

    let mut memcached = IndexCacheConfig {
        backend: BackendMemcached.to_string(),
        ..IndexCacheConfig::default()
    };
    assert_eq!(
        Err(ConfigError::new("no memcached addresses provided")),
        memcached.validate()
    );

    memcached.memcached.addresses = vec!["dns+localhost:11211".to_string()];
    assert_eq!(Ok(()), memcached.validate());

    let mut inmemory = IndexCacheConfig {
        backend: BackendInMemory.to_string(),
        ..IndexCacheConfig::default()
    };
    assert_eq!(Ok(()), inmemory.validate());

    let mut custom = InMemoryIndexCacheConfig {
        max_cache_size_bytes: 100,
        max_item_size_bytes: 0,
    };
    custom.validate().unwrap();
    assert_eq!(100, custom.max_item_size_bytes);
    let mut custom = InMemoryIndexCacheConfig {
        max_cache_size_bytes: 10,
        max_item_size_bytes: 100,
    };
    custom.validate().unwrap();
    assert_eq!(10, custom.max_item_size_bytes);
}

// Upstream: pkg/storage/tsdb/indexcache/inmemory_test.go::TestInMemoryIndexCache_AvoidsDeadlock
#[test]
fn test_in_memory_index_cache_avoids_deadlock() {
    let user = "tenant";
    let config = InMemoryIndexCacheConfig {
        max_item_size_bytes: sliceHeaderSize + 5,
        max_cache_size_bytes: sliceHeaderSize + 5,
    };
    let (cache, _registry) = new_inmemory(config);

    // Model the upstream test's broken LRU accounting: eviction callbacks do
    // not reduce cur_size, forcing the allocation-reset safety path.
    cache.set_on_evict_preserves_cur_size(true);
    cache.StorePostings(
        user,
        block(0),
        label("test2", "1"),
        vec![42, 33, 14, 67, 11],
        HOUR,
    );

    assert_eq!(sliceHeaderSize + 5, cache.cur_size());
    assert_eq!(
        cache.cur_size() as f64,
        gauge(&cache.current_size, cacheTypePostings)
    );
    assert_eq!(1.0, gauge(&cache.current, cacheTypePostings));

    cache.StorePostings(user, block(0), label("test1", "1"), vec![42], HOUR);

    assert_eq!(sliceHeaderSize + 1, cache.cur_size());
    assert_eq!(
        cache.cur_size() as f64,
        gauge(&cache.current_size, cacheTypePostings)
    );
    assert_eq!(1.0, gauge(&cache.current, cacheTypePostings));
}

#[derive(Clone, Copy)]
enum CacheKind {
    Postings,
    SeriesForRef,
    ExpandedPostings,
    SeriesForPostings,
    LabelNames,
    LabelValues,
}

impl CacheKind {
    fn typ(self) -> &'static str {
        match self {
            Self::Postings => cacheTypePostings,
            Self::SeriesForRef => cacheTypeSeriesForRef,
            Self::ExpandedPostings => cacheTypeExpandedPostings,
            Self::SeriesForPostings => cacheTypeSeriesForPostings,
            Self::LabelNames => cacheTypeLabelNames,
            Self::LabelValues => cacheTypeLabelValues,
        }
    }

    fn set(self, cache: &InMemoryIndexCache, id: u64, value: Vec<u8>) {
        let user = "tenant";
        let bid = block(id);
        let lbl = label("foo", "bar");
        let matchers = [
            matcher(MatchType::Equal, "foo", "bar"),
            matcher(MatchType::RegexNotMatch, "baz", ".*"),
        ];
        let shard = Some(ShardSelector::new(1, 16));
        match self {
            Self::Postings => cache.StorePostings(user, bid, lbl, value, HOUR),
            Self::SeriesForRef => cache.StoreSeriesForRef(user, bid, id, value, HOUR),
            Self::ExpandedPostings => cache.StoreExpandedPostings(
                user,
                bid,
                matchers_key(&matchers),
                "strategy".to_string(),
                value,
            ),
            Self::SeriesForPostings => {
                cache.StoreSeriesForPostings(user, bid, shard, CanonicalPostingsKey(&[1]), value)
            }
            Self::LabelNames => cache.StoreLabelNames(user, bid, matchers_key(&matchers), value),
            Self::LabelValues => cache.StoreLabelValues(
                user,
                bid,
                format!("lbl_{id}"),
                matchers_key(&matchers),
                value,
            ),
        }
    }

    fn get(self, cache: &InMemoryIndexCache, id: u64) -> (Option<Vec<u8>>, bool) {
        let user = "tenant";
        let bid = block(id);
        let lbl = label("foo", "bar");
        let matchers = [
            matcher(MatchType::Equal, "foo", "bar"),
            matcher(MatchType::RegexNotMatch, "baz", ".*"),
        ];
        let shard = Some(ShardSelector::new(1, 16));
        match self {
            Self::Postings => {
                let mut hits = cache.FetchMultiPostings(&(), user, bid, &[lbl]);
                hits.next()
            }
            Self::SeriesForRef => {
                let (mut hits, _) = cache.FetchMultiSeriesForRefs(&(), user, bid, &[id]);
                let value = hits.remove(&id);
                let found = value.is_some();
                (value, found)
            }
            Self::ExpandedPostings => cache.FetchExpandedPostings(
                &(),
                user,
                bid,
                matchers_key(&matchers),
                "strategy".into(),
            ),
            Self::SeriesForPostings => {
                cache.FetchSeriesForPostings(&(), user, bid, shard, CanonicalPostingsKey(&[1]))
            }
            Self::LabelNames => cache.FetchLabelNames(&(), user, bid, matchers_key(&matchers)),
            Self::LabelValues => {
                cache.FetchLabelValues(&(), user, bid, format!("lbl_{id}"), matchers_key(&matchers))
            }
        }
    }
}

// Upstream: pkg/storage/tsdb/indexcache/inmemory_test.go::TestInMemoryIndexCache_UpdateItem
#[test]
fn test_in_memory_index_cache_update_item() {
    let max_size = 2 * (sliceHeaderSize + 1);
    let logs = Arc::new(Mutex::new(Vec::new()));
    let cache = new_inmemory_logged(
        InMemoryIndexCacheConfig {
            max_item_size_bytes: max_size,
            max_cache_size_bytes: max_size,
        },
        Arc::clone(&logs),
    );

    for kind in [
        CacheKind::Postings,
        CacheKind::SeriesForRef,
        CacheKind::ExpandedPostings,
        CacheKind::SeriesForPostings,
        CacheKind::LabelNames,
        CacheKind::LabelValues,
    ] {
        logs.lock().unwrap().clear();
        let typ = kind.typ();

        kind.set(&cache, 0, vec![0]);
        assert_eq!((Some(vec![0]), true), kind.get(&cache, 0), "{typ}");
        assert_eq!(
            sliceHeaderSize as f64 + 1.0,
            gauge(&cache.current_size, typ)
        );
        assert_eq!(1.0, gauge(&cache.current, typ));
        assert!(logs.lock().unwrap().is_empty());

        kind.set(&cache, 0, vec![0]);
        assert_eq!((Some(vec![0]), true), kind.get(&cache, 0), "{typ}");
        assert_eq!(
            sliceHeaderSize as f64 + 1.0,
            gauge(&cache.current_size, typ)
        );
        assert_eq!(1.0, gauge(&cache.current, typ));
        assert!(logs.lock().unwrap().is_empty());

        kind.set(&cache, 1, vec![0, 1]);
        assert_eq!((Some(vec![0, 1]), true), kind.get(&cache, 1), "{typ}");
        assert_eq!(
            sliceHeaderSize as f64 + 2.0,
            gauge(&cache.current_size, typ)
        );
        assert_eq!(1.0, gauge(&cache.current, typ));
        assert!(logs.lock().unwrap().is_empty());

        kind.set(&cache, 1, vec![1, 2]);
        assert_eq!((Some(vec![0, 1]), true), kind.get(&cache, 1), "{typ}");
        assert_eq!(
            sliceHeaderSize as f64 + 2.0,
            gauge(&cache.current_size, typ)
        );
        assert_eq!(1.0, gauge(&cache.current, typ));
        assert!(logs.lock().unwrap().is_empty());
    }
}

// Upstream: pkg/storage/tsdb/indexcache/inmemory_test.go::TestInMemoryIndexCache_MaxNumberOfItemsHit
#[test]
fn test_in_memory_index_cache_max_number_of_items_hit() {
    let user = "tenant";
    let (cache, _registry) = new_inmemory(InMemoryIndexCacheConfig {
        max_item_size_bytes: 2 * sliceHeaderSize + 10,
        max_cache_size_bytes: 2 * sliceHeaderSize + 10,
    });
    cache.lru_set_max_items(2);

    let id = block(0);
    for value in ["123", "124", "125"] {
        cache.StorePostings(user, id, label("test", value), vec![42, 33], HOUR);
    }

    assert_eq!(2 * sliceHeaderSize + 4, cache.cur_size());
    assert_eq!(0.0, counter(&cache.overflow, cacheTypePostings));
    assert_eq!(1.0, counter(&cache.evicted, cacheTypePostings));
    assert_eq!(3.0, counter(&cache.added, cacheTypePostings));
    assert_eq!(0.0, counter(&cache.requests, cacheTypePostings));
    assert_eq!(0.0, counter(&cache.hits, cacheTypePostings));
    assert_other_inmemory_metrics_zero(&cache, cacheTypePostings);
}
// Upstream: pkg/storage/tsdb/indexcache/inmemory_test.go::TestInMemoryIndexCache_Eviction_WithMetrics
#[test]
fn test_in_memory_index_cache_eviction_with_metrics() {
    let user = "tenant";
    let (cache, _registry) = new_inmemory(InMemoryIndexCacheConfig {
        max_item_size_bytes: 2 * sliceHeaderSize + 5,
        max_cache_size_bytes: 2 * sliceHeaderSize + 5,
    });

    let id = block(0);
    let lbls = label("test", "123");
    let empty = HashMap::new();

    test_fetch_multi_postings(&*cache, user, id, std::slice::from_ref(&lbls), &empty);

    cache.StorePostings(user, id, lbls.clone(), vec![42, 33], HOUR);
    assert_eq!(sliceHeaderSize + 2, cache.cur_size());
    assert_eq!(1.0, gauge(&cache.current, cacheTypePostings));
    assert_eq!(
        (sliceHeaderSize + 2) as f64,
        gauge(&cache.current_size, cacheTypePostings)
    );
    let key_postings = CacheKeyPostings::new(user, id, lbls.clone());
    assert_eq!(
        (sliceHeaderSize + 2 + key_postings.size()) as f64,
        gauge(&cache.total_current_size, cacheTypePostings)
    );
    assert_eq!(0.0, gauge(&cache.current, cacheTypeSeriesForRef));
    assert_eq!(0.0, gauge(&cache.current_size, cacheTypeSeriesForRef));
    assert_eq!(0.0, gauge(&cache.total_current_size, cacheTypeSeriesForRef));
    assert_eq!(0.0, counter(&cache.overflow, cacheTypePostings));
    assert_eq!(0.0, counter(&cache.overflow, cacheTypeSeriesForRef));
    assert_eq!(0.0, counter(&cache.evicted, cacheTypePostings));
    assert_eq!(0.0, counter(&cache.evicted, cacheTypeSeriesForRef));

    let hits = HashMap::from([(lbls.clone(), vec![42, 33])]);
    test_fetch_multi_postings(&*cache, user, id, std::slice::from_ref(&lbls), &hits);
    test_fetch_multi_postings(&*cache, user, block(1), std::slice::from_ref(&lbls), &empty);
    test_fetch_multi_postings(&*cache, user, id, &[label("test", "124")], &empty);

    cache.StoreSeriesForRef(user, id, 1234, vec![222, 223, 224], HOUR);
    assert_eq!(2 * sliceHeaderSize + 5, cache.cur_size());
    assert_eq!(1.0, gauge(&cache.current, cacheTypePostings));
    assert_eq!(
        (sliceHeaderSize + 2) as f64,
        gauge(&cache.current_size, cacheTypePostings)
    );
    assert_eq!(1.0, gauge(&cache.current, cacheTypeSeriesForRef));
    assert_eq!(
        (sliceHeaderSize + 3) as f64,
        gauge(&cache.current_size, cacheTypeSeriesForRef)
    );
    let key_series = CacheKeySeriesForRef::new(user, id, 1234);
    assert_eq!(
        (sliceHeaderSize + 3 + key_series.size()) as f64,
        gauge(&cache.total_current_size, cacheTypeSeriesForRef)
    );
    assert_eq!(0.0, counter(&cache.overflow, cacheTypePostings));
    assert_eq!(0.0, counter(&cache.overflow, cacheTypeSeriesForRef));
    assert_eq!(0.0, counter(&cache.evicted, cacheTypePostings));
    assert_eq!(0.0, counter(&cache.evicted, cacheTypeSeriesForRef));

    let (series_hits, series_misses) = cache.FetchMultiSeriesForRefs(&(), user, id, &[1234]);
    assert_eq!(HashMap::from([(1234, vec![222, 223, 224])]), series_hits);
    assert!(series_misses.is_empty());

    let lbls2 = label("test", "124");
    let mut v = vec![42, 33, 14, 67, 11];
    v.extend(std::iter::repeat_n(3, sliceHeaderSize as usize));
    cache.StorePostings(user, id, lbls2.clone(), v.clone(), HOUR);

    assert_eq!(2 * sliceHeaderSize + 5, cache.cur_size());
    assert_eq!(1.0, gauge(&cache.current, cacheTypePostings));
    assert_eq!(
        (2 * sliceHeaderSize + 5) as f64,
        gauge(&cache.current_size, cacheTypePostings)
    );
    assert_eq!(0.0, gauge(&cache.current, cacheTypeSeriesForRef));
    assert_eq!(0.0, gauge(&cache.current_size, cacheTypeSeriesForRef));
    assert_eq!(0.0, gauge(&cache.total_current_size, cacheTypeSeriesForRef));
    assert_eq!(0.0, counter(&cache.overflow, cacheTypePostings));
    assert_eq!(0.0, counter(&cache.overflow, cacheTypeSeriesForRef));
    assert_eq!(1.0, counter(&cache.evicted, cacheTypePostings));
    assert_eq!(1.0, counter(&cache.evicted, cacheTypeSeriesForRef));

    test_fetch_multi_postings(&*cache, user, id, std::slice::from_ref(&lbls), &empty);
    let (series_hits, series_misses) = cache.FetchMultiSeriesForRefs(&(), user, id, &[1234]);
    assert!(series_hits.is_empty());
    assert_eq!(vec![1234], series_misses);

    let hits = HashMap::from([(lbls2.clone(), v.clone())]);
    test_fetch_multi_postings(&*cache, user, id, std::slice::from_ref(&lbls2), &hits);

    cache.StorePostings(user, id, lbls2.clone(), v.clone(), HOUR);
    assert_eq!(2 * sliceHeaderSize + 5, cache.cur_size());
    assert_eq!(1.0, counter(&cache.evicted, cacheTypePostings));
    assert_eq!(1.0, counter(&cache.evicted, cacheTypeSeriesForRef));
    test_fetch_multi_postings(&*cache, user, id, std::slice::from_ref(&lbls2), &hits);

    let mut too_big = v.clone();
    too_big.push(5);
    cache.StorePostings(user, id, label("test", "toobig"), too_big, HOUR);
    assert_eq!(2 * sliceHeaderSize + 5, cache.cur_size());
    assert_eq!(1.0, counter(&cache.overflow, cacheTypePostings));
    assert_eq!(0.0, counter(&cache.overflow, cacheTypeSeriesForRef));
    assert_eq!(1.0, counter(&cache.evicted, cacheTypePostings));
    assert_eq!(1.0, counter(&cache.evicted, cacheTypeSeriesForRef));

    assert!(cache.lru_remove_oldest().is_some());
    assert_eq!(0, cache.cur_size());
    assert_eq!(0.0, gauge(&cache.current, cacheTypePostings));
    assert_eq!(0.0, gauge(&cache.current_size, cacheTypePostings));
    assert_eq!(0.0, gauge(&cache.total_current_size, cacheTypePostings));
    assert_eq!(0.0, gauge(&cache.current, cacheTypeSeriesForRef));
    assert_eq!(0.0, gauge(&cache.current_size, cacheTypeSeriesForRef));
    assert_eq!(0.0, gauge(&cache.total_current_size, cacheTypeSeriesForRef));
    assert_eq!(1.0, counter(&cache.overflow, cacheTypePostings));
    assert_eq!(0.0, counter(&cache.overflow, cacheTypeSeriesForRef));
    assert_eq!(2.0, counter(&cache.evicted, cacheTypePostings));
    assert_eq!(1.0, counter(&cache.evicted, cacheTypeSeriesForRef));
    assert!(cache.lru_remove_oldest().is_none());

    let lbls3 = label("test", "124");
    cache.StorePostings(user, id, lbls3.clone(), vec![], HOUR);
    assert_eq!(sliceHeaderSize, cache.cur_size());
    assert_eq!(1.0, gauge(&cache.current, cacheTypePostings));
    assert_eq!(
        sliceHeaderSize as f64,
        gauge(&cache.current_size, cacheTypePostings)
    );
    let key_postings3 = CacheKeyPostings::new(user, id, lbls3.clone());
    assert_eq!(
        (sliceHeaderSize + key_postings3.size()) as f64,
        gauge(&cache.total_current_size, cacheTypePostings)
    );

    let hits = HashMap::from([(lbls3, vec![])]);
    test_fetch_multi_postings(&*cache, user, id, &[label("test", "124")], &hits);

    let lbls4 = label("test", "125");
    cache.StorePostings(user, id, lbls4.clone(), Vec::new(), HOUR);
    assert_eq!(2 * sliceHeaderSize, cache.cur_size());
    assert_eq!(2.0, gauge(&cache.current, cacheTypePostings));
    assert_eq!(
        2.0 * sliceHeaderSize as f64,
        gauge(&cache.current_size, cacheTypePostings)
    );
    let key_postings4 = CacheKeyPostings::new(user, id, lbls4.clone());
    assert_eq!(
        2.0 * (sliceHeaderSize + key_postings4.size()) as f64,
        gauge(&cache.total_current_size, cacheTypePostings)
    );

    let hits = HashMap::from([(lbls4, vec![])]);
    test_fetch_multi_postings(&*cache, user, id, &[label("test", "125")], &hits);

    assert_eq!(4.0, counter(&cache.added, cacheTypePostings));
    assert_eq!(1.0, counter(&cache.added, cacheTypeSeriesForRef));
    assert_eq!(9.0, counter(&cache.requests, cacheTypePostings));
    assert_eq!(2.0, counter(&cache.requests, cacheTypeSeriesForRef));
    assert_eq!(5.0, counter(&cache.hits, cacheTypePostings));
    assert_eq!(1.0, counter(&cache.hits, cacheTypeSeriesForRef));
}
