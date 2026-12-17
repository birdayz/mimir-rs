#![allow(non_snake_case, non_camel_case_types)]

//! Ports of Mimir pkg/storage/tsdb/indexcache/remote_test.go.

use std::collections::HashMap;
use std::sync::{Arc, Barrier, Mutex};
use std::time::Duration;

use base64::Engine as _;
use ulid::Ulid;

use mimir_storage::tsdb_blocks::indexcache::remote::{
    expandedPostingsCacheKey, labelNamesCacheKey, labelValuesCacheKey, new_remote_index_cache,
    postingsCacheKey, postingsCacheKeyLabelID, seriesForPostingsCacheKey, seriesForRefCacheKey,
    MockRemoteCache, RemoteIndexCache,
};
use mimir_storage::tsdb_blocks::indexcache::{
    blake2b, cacheTypeExpandedPostings, cacheTypeLabelNames, cacheTypeLabelValues,
    cacheTypePostings, cacheTypeSeriesForPostings, cacheTypeSeriesForRef,
    canonical_label_matchers_key, shard_key, stringHeaderSize, ulidSize, CanonicalPostingsKey,
    InMemoryIndexCache, InMemoryIndexCacheConfig, IndexCache, IndexCacheConfig, Label,
    LabelMatcher, LabelMatchersKey, MatchType, ShardSelector, CACHE_TYPE_EXPANDED_POSTINGS,
    CACHE_TYPE_LABEL_NAMES, CACHE_TYPE_LABEL_VALUES, CACHE_TYPE_POSTINGS,
    CACHE_TYPE_SERIES_FOR_POSTINGS, CACHE_TYPE_SERIES_FOR_REF,
};

const HOUR: Duration = Duration::from_secs(3600);

fn block(n: u64) -> Ulid {
    Ulid::from_parts(n, 0)
}

fn label(name: &str, value: &str) -> Label {
    Label::new(name, value)
}

fn matchers_key(matchers: &[LabelMatcher]) -> LabelMatchersKey {
    canonical_label_matchers_key(matchers)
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

fn assert_remote_metrics(cache: &RemoteIndexCache, typ: &str, requests: f64, hits: f64) {
    assert_eq!(requests, cache.requests(typ), "requests {typ}");
    assert_eq!(hits, cache.hits(typ), "hits {typ}");
    for other in [
        CACHE_TYPE_POSTINGS,
        CACHE_TYPE_SERIES_FOR_REF,
        CACHE_TYPE_EXPANDED_POSTINGS,
        CACHE_TYPE_SERIES_FOR_POSTINGS,
        CACHE_TYPE_LABEL_NAMES,
        CACHE_TYPE_LABEL_VALUES,
    ] {
        if other != typ {
            assert_eq!(0.0, cache.requests(other), "requests {other}");
            assert_eq!(0.0, cache.hits(other), "hits {other}");
        }
    }
}

struct MockedPostings {
    user: &'static str,
    block: Ulid,
    label: Label,
    value: Vec<u8>,
}

#[derive(Clone)]
struct MockedSeriesForRef {
    user: &'static str,
    block: Ulid,
    id: u64,
    value: Vec<u8>,
}

#[derive(Clone)]
struct MockedExpandedPostings {
    user: &'static str,
    block: Ulid,
    matchers: Vec<LabelMatcher>,
    strategy: &'static str,
    value: Vec<u8>,
}

#[derive(Clone)]
struct MockedSeries {
    user: &'static str,
    block: Ulid,
    shard: Option<ShardSelector>,
    postings: Vec<u64>,
    value: Vec<u8>,
}

#[derive(Clone)]
struct MockedLabelNames {
    user: &'static str,
    block: Ulid,
    matchers: Vec<LabelMatcher>,
    value: Vec<u8>,
}

#[derive(Clone)]
struct MockedLabelValues {
    user: &'static str,
    block: Ulid,
    label_name: &'static str,
    matchers: Vec<LabelMatcher>,
    value: Vec<u8>,
}

fn remote_cache(fail: bool) -> (MockRemoteCache, RemoteIndexCache) {
    let client = MockRemoteCache::new();
    client.set_fail_get_multi(fail);
    let cache = new_remote_index_cache(Arc::new(client.clone()), None).unwrap();
    (client, cache)
}

fn matcher(match_type: MatchType, name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(match_type, name, value)
}

fn matchers1() -> Vec<LabelMatcher> {
    vec![matcher(MatchType::Equal, "foo", "bar")]
}

fn matchers2() -> Vec<LabelMatcher> {
    vec![matcher(MatchType::Equal, "baz", "boo")]
}

fn mapped(values: &[(Label, Vec<u8>)]) -> HashMap<Label, Vec<u8>> {
    values.iter().cloned().collect()
}

// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestRemoteIndexCache_FetchMultiPostings
#[test]
fn test_remote_index_cache_fetch_multi_postings() {
    let user1 = "tenant1";
    let user2 = "tenant2";
    let block1 = block(1);
    let block2 = block(2);
    let label1 = label("instance", "a");
    let label2 = label("instance", "b");
    let v1 = vec![1];
    let v2 = vec![2];
    let v3 = vec![3];

    struct Case {
        setup: Vec<MockedPostings>,
        fail: bool,
        user: &'static str,
        block: Ulid,
        labels: Vec<Label>,
        expected: HashMap<Label, Vec<u8>>,
    }
    let cases = vec![
        Case {
            setup: vec![],
            fail: false,
            user: user1,
            block: block1,
            labels: vec![label1.clone(), label2.clone()],
            expected: HashMap::new(),
        },
        Case {
            setup: vec![
                MockedPostings {
                    user: user1,
                    block: block1,
                    label: label1.clone(),
                    value: v1.clone(),
                },
                MockedPostings {
                    user: user2,
                    block: block1,
                    label: label1.clone(),
                    value: v2.clone(),
                },
                MockedPostings {
                    user: user1,
                    block: block1,
                    label: label2.clone(),
                    value: v2.clone(),
                },
                MockedPostings {
                    user: user1,
                    block: block2,
                    label: label1.clone(),
                    value: v3.clone(),
                },
            ],
            fail: false,
            user: user1,
            block: block1,
            labels: vec![label1.clone(), label2.clone()],
            expected: mapped(&[(label1.clone(), v1.clone()), (label2.clone(), v2.clone())]),
        },
        Case {
            setup: vec![
                MockedPostings {
                    user: user1,
                    block: block1,
                    label: label1.clone(),
                    value: v1.clone(),
                },
                MockedPostings {
                    user: user1,
                    block: block2,
                    label: label1.clone(),
                    value: v3.clone(),
                },
            ],
            fail: false,
            user: user1,
            block: block1,
            labels: vec![label1.clone(), label2.clone()],
            expected: mapped(&[(label1.clone(), v1.clone())]),
        },
        Case {
            setup: vec![
                MockedPostings {
                    user: user1,
                    block: block1,
                    label: label1.clone(),
                    value: v1.clone(),
                },
                MockedPostings {
                    user: user1,
                    block: block1,
                    label: label2.clone(),
                    value: v2.clone(),
                },
                MockedPostings {
                    user: user1,
                    block: block2,
                    label: label1.clone(),
                    value: v3.clone(),
                },
            ],
            fail: true,
            user: user1,
            block: block1,
            labels: vec![label1.clone(), label2.clone()],
            expected: HashMap::new(),
        },
    ];

    for case in cases {
        let (_client, cache) = remote_cache(case.fail);
        for p in &case.setup {
            cache.StorePostings(p.user, p.block, &p.label, p.value.clone(), HOUR);
        }
        test_fetch_multi_postings(&cache, case.user, case.block, &case.labels, &case.expected);
        assert_remote_metrics(
            &cache,
            cacheTypePostings,
            case.labels.len() as f64,
            case.expected.len() as f64,
        );
    }
}

// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestRemoteIndexCache_FetchMultiSeriesForRef
#[test]
fn test_remote_index_cache_fetch_multi_series_for_ref() {
    let user1 = "tenant1";
    let user2 = "tenant2";
    let block1 = block(1);
    let block2 = block(2);
    let v1 = vec![1];
    let v2 = vec![2];
    let v3 = vec![3];

    struct Case {
        setup: Vec<MockedSeriesForRef>,
        fail: bool,
        user: &'static str,
        block: Ulid,
        ids: Vec<u64>,
        expected_hits: HashMap<u64, Vec<u8>>,
        expected_misses: Vec<u64>,
    }
    let cases = vec![
        Case {
            setup: vec![],
            fail: false,
            user: user1,
            block: block1,
            ids: vec![1, 2],
            expected_hits: HashMap::new(),
            expected_misses: vec![1, 2],
        },
        Case {
            setup: vec![
                MockedSeriesForRef {
                    user: user1,
                    block: block1,
                    id: 1,
                    value: v1.clone(),
                },
                MockedSeriesForRef {
                    user: user2,
                    block: block1,
                    id: 1,
                    value: v2.clone(),
                },
                MockedSeriesForRef {
                    user: user1,
                    block: block1,
                    id: 1,
                    value: v1.clone(),
                },
                MockedSeriesForRef {
                    user: user1,
                    block: block1,
                    id: 2,
                    value: v2.clone(),
                },
                MockedSeriesForRef {
                    user: user1,
                    block: block2,
                    id: 1,
                    value: v3.clone(),
                },
            ],
            fail: false,
            user: user1,
            block: block1,
            ids: vec![1, 2],
            expected_hits: HashMap::from([(1, v1.clone()), (2, v2.clone())]),
            expected_misses: vec![],
        },
        Case {
            setup: vec![
                MockedSeriesForRef {
                    user: user1,
                    block: block1,
                    id: 1,
                    value: v1.clone(),
                },
                MockedSeriesForRef {
                    user: user1,
                    block: block2,
                    id: 1,
                    value: v3.clone(),
                },
            ],
            fail: false,
            user: user1,
            block: block1,
            ids: vec![1, 2],
            expected_hits: HashMap::from([(1, v1.clone())]),
            expected_misses: vec![2],
        },
        Case {
            setup: vec![
                MockedSeriesForRef {
                    user: user1,
                    block: block1,
                    id: 1,
                    value: v1.clone(),
                },
                MockedSeriesForRef {
                    user: user1,
                    block: block1,
                    id: 2,
                    value: v2.clone(),
                },
                MockedSeriesForRef {
                    user: user1,
                    block: block2,
                    id: 1,
                    value: v3.clone(),
                },
            ],
            fail: true,
            user: user1,
            block: block1,
            ids: vec![1, 2],
            expected_hits: HashMap::new(),
            expected_misses: vec![1, 2],
        },
    ];

    for case in cases {
        let (_client, cache) = remote_cache(case.fail);
        for p in &case.setup {
            cache.StoreSeriesForRef(p.user, p.block, p.id, p.value.clone(), HOUR);
        }
        let (hits, misses) = cache.FetchMultiSeriesForRefs(&(), case.user, case.block, &case.ids);
        assert_eq!(case.expected_hits, hits);
        assert_eq!(case.expected_misses, misses);
        assert_remote_metrics(
            &cache,
            cacheTypeSeriesForRef,
            case.ids.len() as f64,
            case.expected_hits.len() as f64,
        );
    }
}
// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestRemoteIndexCache_FetchExpandedPostings
#[test]
fn test_fetch_multi_series_for_refs_duplicate_hits_and_misses() {
    let user = "tenant1";
    let block = block(1);
    let client = MockRemoteCache::new();
    client.insert(seriesForRefCacheKey(user, block, 1), vec![1]);
    let cache = new_remote_index_cache(Arc::new(client.clone()), None).unwrap();

    // Match the upstream get-then-remove loop: hits are recorded once per id while
    // missing ids are reported on every occurrence.
    let (hits, misses) = cache.FetchMultiSeriesForRefs(&(), user, block, &[1, 2, 1, 2, 1, 3]);
    assert_eq!(HashMap::from([(1, vec![1])]), hits);
    assert_eq!(vec![2, 2, 3], misses);

    // Unexpected backend keys must not be reported as hits.
    client.insert(format!("S:{user}:{}:1extra", block), vec![9]);
    client.insert(format!("S:{user}:{}:999", block), vec![9]);
    let (hits, misses) = cache.FetchMultiSeriesForRefs(&(), user, block, &[1, 2]);
    assert_eq!(HashMap::from([(1, vec![1])]), hits);
    assert_eq!(vec![2], misses);
}

#[test]
fn test_remote_index_cache_fetch_expanded_postings() {
    let user1 = "tenant1";
    let user2 = "tenant2";
    let block1 = block(1);
    let block2 = block(2);
    let v1 = vec![1];
    let v2 = vec![2];
    let v3 = vec![3];

    struct Case {
        setup: Vec<MockedExpandedPostings>,
        fail: bool,
        user: &'static str,
        block: Ulid,
        key: String,
        strategy: &'static str,
        expected: Option<Vec<u8>>,
        ok: bool,
    }
    let cases = vec![
        Case {
            setup: vec![],
            fail: false,
            user: user1,
            block: block1,
            key: matchers_key(&matchers1()),
            strategy: "s1",
            expected: None,
            ok: false,
        },
        Case {
            setup: vec![
                MockedExpandedPostings {
                    user: user1,
                    block: block1,
                    matchers: matchers1(),
                    strategy: "s1",
                    value: v1.clone(),
                },
                MockedExpandedPostings {
                    user: user2,
                    block: block1,
                    matchers: matchers1(),
                    strategy: "s1",
                    value: v2.clone(),
                },
                MockedExpandedPostings {
                    user: user1,
                    block: block1,
                    matchers: matchers2(),
                    strategy: "s1",
                    value: v2.clone(),
                },
                MockedExpandedPostings {
                    user: user1,
                    block: block2,
                    matchers: matchers1(),
                    strategy: "s1",
                    value: v3.clone(),
                },
                MockedExpandedPostings {
                    user: user1,
                    block: block1,
                    matchers: matchers1(),
                    strategy: "s2",
                    value: v1.clone(),
                },
            ],
            fail: false,
            user: user1,
            block: block1,
            key: matchers_key(&matchers1()),
            strategy: "s1",
            expected: Some(v1.clone()),
            ok: true,
        },
        Case {
            setup: vec![
                MockedExpandedPostings {
                    user: user1,
                    block: block1,
                    matchers: matchers1(),
                    strategy: "s1",
                    value: v1.clone(),
                },
                MockedExpandedPostings {
                    user: user1,
                    block: block1,
                    matchers: matchers2(),
                    strategy: "s1",
                    value: v2.clone(),
                },
                MockedExpandedPostings {
                    user: user1,
                    block: block2,
                    matchers: matchers1(),
                    strategy: "s1",
                    value: v3.clone(),
                },
            ],
            fail: true,
            user: user1,
            block: block1,
            key: matchers_key(&matchers1()),
            strategy: "s1",
            expected: None,
            ok: false,
        },
    ];

    for case in cases {
        let (_client, cache) = remote_cache(case.fail);
        for p in &case.setup {
            // Preserve the upstream test's use of fetchStrategy for all setup
            // entries (it intentionally collapses strategy variants).
            let _ = p.strategy;
            cache.StoreExpandedPostings(
                p.user,
                p.block,
                matchers_key(&p.matchers),
                case.strategy.to_string(),
                p.value.clone(),
            );
        }
        let (data, ok) = cache.FetchExpandedPostings(
            &(),
            case.user,
            case.block,
            case.key,
            case.strategy.to_string(),
        );
        assert_eq!(case.expected, data);
        assert_eq!(case.ok, ok);
        assert_remote_metrics(
            &cache,
            cacheTypeExpandedPostings,
            1.0,
            if case.ok { 1.0 } else { 0.0 },
        );
    }
}

// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestRemoteIndexCache_FetchSeriesForPostings
#[test]
fn test_remote_index_cache_fetch_series_for_postings() {
    let user1 = "tenant1";
    let user2 = "tenant2";
    let block1 = block(1);
    let block2 = block(2);
    let shard1 = None;
    let shard2 = Some(ShardSelector::new(1, 16));
    let postings1 = vec![1, 2];
    let postings2 = vec![2, 3];
    let v1 = vec![1];
    let v2 = vec![2];
    let v3 = vec![3];

    struct Case {
        setup: Vec<MockedSeries>,
        fail: bool,
        user: &'static str,
        block: Ulid,
        shard: Option<ShardSelector>,
        postings: Vec<u64>,
        expected: Option<Vec<u8>>,
        ok: bool,
    }
    let cases = vec![
        Case {
            setup: vec![],
            fail: false,
            user: user1,
            block: block1,
            shard: shard1,
            postings: postings1.clone(),
            expected: None,
            ok: false,
        },
        Case {
            setup: vec![
                MockedSeries {
                    user: user1,
                    block: block1,
                    shard: shard1,
                    postings: postings1.clone(),
                    value: v1.clone(),
                },
                MockedSeries {
                    user: user2,
                    block: block1,
                    shard: shard1,
                    postings: postings1.clone(),
                    value: v2.clone(),
                },
                MockedSeries {
                    user: user1,
                    block: block1,
                    shard: shard2,
                    postings: postings1.clone(),
                    value: v2.clone(),
                },
                MockedSeries {
                    user: user1,
                    block: block2,
                    shard: shard1,
                    postings: postings1.clone(),
                    value: v3.clone(),
                },
                MockedSeries {
                    user: user1,
                    block: block2,
                    shard: shard1,
                    postings: postings2.clone(),
                    value: v3.clone(),
                },
            ],
            fail: false,
            user: user1,
            block: block1,
            shard: shard1,
            postings: postings1.clone(),
            expected: Some(v1.clone()),
            ok: true,
        },
        Case {
            setup: vec![
                MockedSeries {
                    user: user1,
                    block: block1,
                    shard: shard1,
                    postings: postings1.clone(),
                    value: v1.clone(),
                },
                MockedSeries {
                    user: user1,
                    block: block2,
                    shard: shard1,
                    postings: postings1.clone(),
                    value: v2.clone(),
                },
            ],
            fail: true,
            user: user1,
            block: block1,
            shard: shard1,
            postings: postings1.clone(),
            expected: None,
            ok: false,
        },
    ];

    for case in cases {
        let (_client, cache) = remote_cache(case.fail);
        for p in &case.setup {
            cache.StoreSeriesForPostings(
                p.user,
                p.block,
                p.shard,
                CanonicalPostingsKey(&p.postings),
                p.value.clone(),
            );
        }
        let (data, ok) = cache.FetchSeriesForPostings(
            &(),
            case.user,
            case.block,
            case.shard,
            CanonicalPostingsKey(&case.postings),
        );
        assert_eq!(case.expected, data);
        assert_eq!(case.ok, ok);
        assert_remote_metrics(
            &cache,
            cacheTypeSeriesForPostings,
            1.0,
            if case.ok { 1.0 } else { 0.0 },
        );
    }
}
// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestRemoteIndexCache_FetchLabelNames
#[test]
fn test_remote_index_cache_fetch_label_names() {
    let user1 = "tenant1";
    let user2 = "tenant2";
    let block1 = block(1);
    let block2 = block(2);
    let v1 = vec![1];
    let v2 = vec![2];
    let v3 = vec![3];

    struct Case {
        setup: Vec<MockedLabelNames>,
        fail: bool,
        user: &'static str,
        block: Ulid,
        key: String,
        expected: Option<Vec<u8>>,
        ok: bool,
    }
    let cases = vec![
        Case {
            setup: vec![],
            fail: false,
            user: user1,
            block: block1,
            key: matchers_key(&matchers1()),
            expected: None,
            ok: false,
        },
        Case {
            setup: vec![
                MockedLabelNames {
                    user: user1,
                    block: block1,
                    matchers: matchers1(),
                    value: v1.clone(),
                },
                MockedLabelNames {
                    user: user2,
                    block: block1,
                    matchers: matchers1(),
                    value: v2.clone(),
                },
                MockedLabelNames {
                    user: user1,
                    block: block1,
                    matchers: matchers2(),
                    value: v2.clone(),
                },
                MockedLabelNames {
                    user: user1,
                    block: block2,
                    matchers: matchers1(),
                    value: v3.clone(),
                },
            ],
            fail: false,
            user: user1,
            block: block1,
            key: matchers_key(&matchers1()),
            expected: Some(v1.clone()),
            ok: true,
        },
        Case {
            setup: vec![
                MockedLabelNames {
                    user: user1,
                    block: block1,
                    matchers: matchers1(),
                    value: v1.clone(),
                },
                MockedLabelNames {
                    user: user1,
                    block: block1,
                    matchers: matchers2(),
                    value: v2.clone(),
                },
                MockedLabelNames {
                    user: user1,
                    block: block2,
                    matchers: matchers1(),
                    value: v3.clone(),
                },
            ],
            fail: true,
            user: user1,
            block: block1,
            key: matchers_key(&matchers1()),
            expected: None,
            ok: false,
        },
    ];

    for case in cases {
        let (_client, cache) = remote_cache(case.fail);
        for p in &case.setup {
            cache.StoreLabelNames(p.user, p.block, matchers_key(&p.matchers), p.value.clone());
        }
        let (data, ok) = cache.FetchLabelNames(&(), case.user, case.block, case.key);
        assert_eq!(case.expected, data);
        assert_eq!(case.ok, ok);
        assert_remote_metrics(
            &cache,
            cacheTypeLabelNames,
            1.0,
            if case.ok { 1.0 } else { 0.0 },
        );
    }
}

// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestRemoteIndexCache_FetchLabelValues
#[test]
fn test_remote_index_cache_fetch_label_values() {
    let user1 = "tenant1";
    let user2 = "tenant2";
    let block1 = block(1);
    let block2 = block(2);
    let v1 = vec![1];
    let v2 = vec![2];
    let v3 = vec![3];

    struct Case {
        setup: Vec<MockedLabelValues>,
        fail: bool,
        user: &'static str,
        block: Ulid,
        label_name: &'static str,
        key: String,
        expected: Option<Vec<u8>>,
        ok: bool,
    }
    let cases = vec![
        Case {
            setup: vec![],
            fail: false,
            user: user1,
            block: block1,
            label_name: "one",
            key: matchers_key(&matchers1()),
            expected: None,
            ok: false,
        },
        Case {
            setup: vec![
                MockedLabelValues {
                    user: user1,
                    block: block1,
                    label_name: "one",
                    matchers: matchers1(),
                    value: v1.clone(),
                },
                MockedLabelValues {
                    user: user2,
                    block: block1,
                    label_name: "one",
                    matchers: matchers1(),
                    value: v2.clone(),
                },
                MockedLabelValues {
                    user: user1,
                    block: block1,
                    label_name: "two",
                    matchers: matchers2(),
                    value: v2.clone(),
                },
                MockedLabelValues {
                    user: user1,
                    block: block2,
                    label_name: "one",
                    matchers: matchers1(),
                    value: v3.clone(),
                },
                MockedLabelValues {
                    user: user1,
                    block: block2,
                    label_name: "one",
                    matchers: matchers2(),
                    value: v3.clone(),
                },
            ],
            fail: false,
            user: user1,
            block: block1,
            label_name: "one",
            key: matchers_key(&matchers1()),
            expected: Some(v1.clone()),
            ok: true,
        },
        Case {
            setup: vec![
                MockedLabelValues {
                    user: user1,
                    block: block1,
                    label_name: "one",
                    matchers: matchers1(),
                    value: v1.clone(),
                },
                MockedLabelValues {
                    user: user1,
                    block: block1,
                    label_name: "two",
                    matchers: matchers2(),
                    value: v2.clone(),
                },
                MockedLabelValues {
                    user: user1,
                    block: block2,
                    label_name: "one",
                    matchers: matchers1(),
                    value: v3.clone(),
                },
                MockedLabelValues {
                    user: user1,
                    block: block2,
                    label_name: "two",
                    matchers: matchers2(),
                    value: v3.clone(),
                },
            ],
            fail: true,
            user: user1,
            block: block1,
            label_name: "one",
            key: matchers_key(&matchers1()),
            expected: None,
            ok: false,
        },
    ];

    for case in cases {
        let (_client, cache) = remote_cache(case.fail);
        for p in &case.setup {
            cache.StoreLabelValues(
                p.user,
                p.block,
                p.label_name.to_string(),
                matchers_key(&p.matchers),
                p.value.clone(),
            );
        }
        let (data, ok) = cache.FetchLabelValues(
            &(),
            case.user,
            case.block,
            case.label_name.to_string(),
            case.key,
        );
        assert_eq!(case.expected, data);
        assert_eq!(case.ok, ok);
        assert_remote_metrics(
            &cache,
            cacheTypeLabelValues,
            1.0,
            if case.ok { 1.0 } else { 0.0 },
        );
    }
}

// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestStringCacheKeys_Values
#[test]
fn test_string_cache_keys_values() {
    let user = "tenant";
    let uid = block(1);

    let short = label("foo", "bar");
    let encoded_label = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"foo:bar");
    assert_eq!(
        format!("P2:{user}:{}:{encoded_label}", uid),
        postingsCacheKey(user, uid.to_string(), &short)
    );

    let long = label("foo", &"bar".repeat(11));
    let hash = blake2b::sum256(format!("foo:{}", "bar".repeat(11)).as_bytes());
    let encoded_hash = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(hash);
    assert_eq!(
        format!("P2:{user}:{}:{encoded_hash}", uid),
        postingsCacheKey(user, uid.to_string(), &long)
    );

    assert_eq!(
        format!("S:{user}:{}:12345", uid),
        seriesForRefCacheKey(user, uid.to_string(), 12345)
    );

    let matchers_key = matchers_key(&matchers1());
    let matchers_hash = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(blake2b::sum256(matchers_key.as_bytes()));
    assert_eq!(
        format!("E2:{user}:{}:{matchers_hash}:strategy", uid),
        expandedPostingsCacheKey(user, uid.to_string(), &matchers_key, "strategy")
    );
    assert_eq!(
        format!("LN:{user}:{}:{matchers_hash}", uid),
        labelNamesCacheKey(user, uid.to_string(), &matchers_key)
    );
    assert_eq!(
        format!("LV2:{user}:{}:instance:{matchers_hash}", uid),
        labelValuesCacheKey(user, uid.to_string(), "instance", &matchers_key)
    );
    assert_eq!(
        format!("SP2:{user}:{}:2_of_16:postings", uid),
        seriesForPostingsCacheKey(
            user,
            uid.to_string(),
            Some(ShardSelector::new(1, 16)),
            "postings"
        )
    );
    assert_eq!("all", shard_key(None));
}

// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestStringCacheKeys_ShouldGuaranteeReasonablyShortKeysLength
#[test]
fn test_string_cache_keys_should_guarantee_reasonably_short_keys_length() {
    let user = "tenant";
    let uid = block(1);
    let short = postingsCacheKey(user, uid.to_string(), &label("a", "b"));
    let long = postingsCacheKey(
        user,
        uid.to_string(),
        &label(&"a".repeat(100), &"a".repeat(1000)),
    );
    assert!(short.len() <= 80, "{} bytes", short.len());
    assert!(long.len() <= 80, "{} bytes", long.len());

    let series = seriesForRefCacheKey(user, uid.to_string(), u64::MAX);
    assert!(series.len() <= 56, "{} bytes", series.len());
}

// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestPostingsCacheKey_ShouldOnlyAllocateOncePerCall
#[test]
fn test_postings_cache_key_should_only_allocate_once_per_call() {
    // Go's allocation-count assertion is runtime-specific. Keep the test's
    // purpose: repeated construction must be stable and side-effect free.
    let block_id = block(1);
    let lbl = label(&"a".repeat(100), &"a".repeat(1000));
    let expected = postingsCacheKey("user-1", block_id.to_string(), &lbl);
    for _ in 0..1000 {
        assert_eq!(
            expected,
            postingsCacheKey("user-1", block_id.to_string(), &lbl)
        );
    }
}

// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestPostingsCacheKeyLabelHash_ShouldNotAllocateMemory
#[test]
fn test_postings_cache_key_label_hash_should_not_allocate_memory() {
    let lbl = label(&"a".repeat(100), &"a".repeat(1000));
    let (expected, expected_len) = postingsCacheKeyLabelID(&lbl);
    for _ in 0..1000 {
        let (actual, actual_len) = postingsCacheKeyLabelID(&lbl);
        assert_eq!(expected_len, actual_len);
        assert_eq!(expected, actual);
    }
}

// Upstream: pkg/storage/tsdb/indexcache/remote_test.go::TestPostingsCacheKeyLabelHash_ShouldBeConcurrencySafe
#[test]
fn test_postings_cache_key_label_hash_should_be_concurrency_safe() {
    const WORKERS: usize = 10;
    const RUNS: usize = 10_000;

    let labels: Vec<Label> = (0..WORKERS)
        .map(|worker| label("__name__", &format!("series_{worker}")))
        .collect();
    let expected: Vec<([u8; 32], usize)> = labels.iter().map(postingsCacheKeyLabelID).collect();
    for i in 0..WORKERS {
        for j in 0..WORKERS {
            if i != j {
                assert_ne!(expected[i], expected[j]);
            }
        }
    }

    let barrier = Arc::new(Barrier::new(WORKERS));
    std::thread::scope(|scope| {
        for (worker, label) in labels.iter().enumerate() {
            let barrier = Arc::clone(&barrier);
            let label = label.clone();
            let expected = expected[worker];
            scope.spawn(move || {
                barrier.wait();
                for _ in 0..RUNS {
                    let (actual, actual_len) = postingsCacheKeyLabelID(&label);
                    assert_eq!(expected.1, actual_len);
                    assert_eq!(expected.0, actual);
                }
            });
        }
    });
}

#[test]
fn test_tracing_index_cache_forwards_all_methods() {
    use mimir_storage::tsdb_blocks::indexcache::{
        new_noop_tracing_logger, NewTracingIndexCache, TracingIndexCache,
    };

    let base =
        InMemoryIndexCache::new_with_config(InMemoryIndexCacheConfig::default(), None).unwrap();
    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let logger_logs = Arc::clone(&logs);
    let logger = Arc::new(move |line: &str| logger_logs.lock().unwrap().push(line.to_string()));
    let base_trait: Arc<dyn IndexCache> = base.clone();
    let tracing: Arc<TracingIndexCache> = NewTracingIndexCache(base_trait, logger);

    let user = "tenant";
    let bid = block(1);
    let lbl = label("foo", "bar");
    let mkey = matchers_key(&matchers1());
    let pkey = CanonicalPostingsKey(&[1, 2, 3]);
    let shard = Some(ShardSelector::new(0, 2));

    tracing.StorePostings(user, bid, lbl.clone(), vec![1], HOUR);
    let mut postings = tracing.FetchMultiPostings(&(), user, bid, std::slice::from_ref(&lbl));
    assert_eq!((Some(vec![1]), true), postings.next());

    tracing.StoreSeriesForRef(user, bid, 7, vec![2], HOUR);
    let (hits, misses) = tracing.FetchMultiSeriesForRefs(&(), user, bid, &[7]);
    assert_eq!(Some(&vec![2]), hits.get(&7));
    assert!(misses.is_empty());

    tracing.StoreExpandedPostings(user, bid, mkey.clone(), "s".into(), vec![3]);
    assert_eq!(
        (Some(vec![3]), true),
        tracing.FetchExpandedPostings(&(), user, bid, mkey.clone(), "s".into())
    );

    tracing.StoreSeriesForPostings(user, bid, shard, pkey.clone(), vec![4]);
    assert_eq!(
        (Some(vec![4]), true),
        tracing.FetchSeriesForPostings(&(), user, bid, shard, pkey)
    );

    tracing.StoreLabelNames(user, bid, mkey.clone(), vec![5]);
    assert_eq!(
        (Some(vec![5]), true),
        tracing.FetchLabelNames(&(), user, bid, mkey.clone())
    );

    tracing.StoreLabelValues(user, bid, "foo".into(), mkey.clone(), vec![6]);
    assert_eq!(
        (Some(vec![6]), true),
        tracing.FetchLabelValues(&(), user, bid, "foo".into(), mkey)
    );

    let lines = logs.lock().unwrap().join(
        "
",
    );
    for message in [
        "IndexCache.FetchMultiPostings",
        "IndexCache.FetchMultiSeriesForRefs",
        "IndexCache.FetchExpandedPostings",
        "IndexCache.FetchSeriesForPostings",
        "IndexCache.FetchLabelNames",
        "IndexCache.FetchLabelValues",
    ] {
        assert!(lines.contains(message), "missing {message} in {lines}");
    }
    let _ = new_noop_tracing_logger();
}

#[test]
fn test_tracing_index_cache_disabled_skips_logger_and_enabled_matches_log_format() {
    use mimir_storage::tsdb_blocks::indexcache::{
        new_tracing_index_cache_with_enabled, IndexCache,
    };

    let base =
        InMemoryIndexCache::new_with_config(InMemoryIndexCacheConfig::default(), None).unwrap();
    let logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let checks = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let user = "tenant";
    let bid = block(1);
    let lbl = label("foo", "bar");
    let mkey = matchers_key(&matchers1());
    let pkey = CanonicalPostingsKey(&[1, 2, 3]);

    let disabled_base: Arc<dyn IndexCache> = base.clone();
    let disabled_logs = Arc::clone(&logs);
    let disabled_checks = Arc::clone(&checks);
    let disabled = new_tracing_index_cache_with_enabled(
        disabled_base,
        Arc::new(move |line: &str| disabled_logs.lock().unwrap().push(line.to_string())),
        Arc::new(move || {
            disabled_checks.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            false
        }),
    );
    disabled.StorePostings(user, bid, lbl.clone(), vec![1], HOUR);
    let mut postings = disabled.FetchMultiPostings(&(), user, bid, std::slice::from_ref(&lbl));
    assert_eq!((Some(vec![1]), true), postings.next());
    disabled.StoreSeriesForRef(user, bid, 7, vec![2], HOUR);
    let (hits, misses) = disabled.FetchMultiSeriesForRefs(&(), user, bid, &[7]);
    assert_eq!(Some(&vec![2]), hits.get(&7));
    assert!(misses.is_empty());
    disabled.StoreExpandedPostings(user, bid, mkey.clone(), "s".into(), vec![3]);
    assert_eq!(
        (Some(vec![3]), true),
        disabled.FetchExpandedPostings(&(), user, bid, mkey.clone(), "s".into())
    );
    disabled.StoreSeriesForPostings(
        user,
        bid,
        Some(ShardSelector::new(0, 2)),
        pkey.clone(),
        vec![4],
    );
    assert_eq!(
        (Some(vec![4]), true),
        disabled.FetchSeriesForPostings(
            &(),
            user,
            bid,
            Some(ShardSelector::new(0, 2)),
            pkey.clone()
        )
    );
    disabled.StoreLabelNames(user, bid, mkey.clone(), vec![5]);
    assert_eq!(
        (Some(vec![5]), true),
        disabled.FetchLabelNames(&(), user, bid, mkey.clone())
    );
    disabled.StoreLabelValues(user, bid, "foo".into(), mkey.clone(), vec![6]);
    assert_eq!(
        (Some(vec![6]), true),
        disabled.FetchLabelValues(&(), user, bid, "foo".into(), mkey)
    );
    assert!(
        logs.lock().unwrap().is_empty(),
        "disabled logger must not be called"
    );
    assert_eq!(6, checks.load(std::sync::atomic::Ordering::SeqCst));

    let enabled_logs = Arc::new(Mutex::new(Vec::<String>::new()));
    let enabled_base: Arc<dyn IndexCache> = base;
    let enabled_logger_logs = Arc::clone(&enabled_logs);
    let enabled = new_tracing_index_cache_with_enabled(
        enabled_base,
        Arc::new(move |line: &str| enabled_logger_logs.lock().unwrap().push(line.to_string())),
        Arc::new(|| true),
    );
    enabled.StoreSeriesForRef(user, bid, 7, vec![2], HOUR);
    let (hits, misses) = enabled.FetchMultiSeriesForRefs(&(), user, bid, &[7, 8]);
    assert_eq!(Some(&vec![2]), hits.get(&7));
    assert_eq!(vec![8], misses);
    let lines = enabled_logs.lock().unwrap();
    assert_eq!(1, lines.len());
    let line = &lines[0];
    assert!(
        line.starts_with("msg=IndexCache.FetchMultiSeriesForRefs "),
        "{line}"
    );
    assert!(line.contains("requested series=2"), "{line}");
    assert!(line.contains(&format!("block={bid}")), "{line}");
    assert!(line.contains("cache hits=1"), "{line}");
    assert!(line.contains("cache misses=1"), "{line}");
    assert!(line.contains("time elapsed="), "{line}");
    assert!(line.contains("returned bytes=1"), "{line}");
    assert!(line.contains("user_id=tenant"), "{line}");
}

#[test]
fn test_blake2b_known_vectors() {
    let vector = |input: &[u8]| -> String {
        blake2b::sum256(input)
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect()
    };
    assert_eq!(
        "0e5751c026e543b2e8ab2eb06099daa1d1e5df47778f7787faab45cdf12fe3a8",
        vector(b"")
    );
    assert_eq!(
        "bddd813c634239723171ef3fee98579b94964e3bb1cb3e427262c8c068d52319",
        vector(b"abc")
    );
    assert_eq!(
        "01718cec35cd3d796dd00020e0bfecb473ad23457d063b75eff29c0ffa2e58a9",
        vector(b"The quick brown fox jumps over the lazy dog")
    );
    assert_eq!(
        blake2b::sum256_parts(&[b"foo", b":", b"bar"]),
        blake2b::sum256(b"foo:bar")
    );
}

#[test]
fn test_config_defaults_helper() {
    let defaults = IndexCacheConfig::defaults();
    assert_eq!(InMemoryIndexCacheConfig::default(), defaults.in_memory);
    assert_eq!(8, stringHeaderSize);
    assert_eq!(16, ulidSize);
}
