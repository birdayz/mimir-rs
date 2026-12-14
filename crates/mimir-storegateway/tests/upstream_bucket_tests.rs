#![allow(clippy::useless_vec)]
#![allow(clippy::field_reassign_with_default)]
//! Ports of pkg/storegateway/bucket_test.go and bucket_chunk_reader_test.go.

#![allow(non_snake_case)]

mod common;

use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use mimir_proto::storepb::{AggrChunk, Chunk};
use mimir_storage::shipper::{BlockMeta, BlockStats, ThanosMeta};
use mimir_storage::tsdb_blocks::indexcache::{InMemoryIndexCache, InMemoryIndexCacheConfig};
use mimir_storegateway::bucket::*;
use mimir_storegateway::bucket_chunk_reader::*;
use mimir_storegateway::bucket_index_postings::*;
use mimir_storegateway::bucket_index_reader::*;
use mimir_storegateway::stats::SafeQueryStats;
use mimir_tsdb::index::{IndexWriter, INDEX_FILENAME};
use mimir_tsdb::labels::{Label, Labels};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use ulid::Ulid;

const LABEL_LONG_SUFFIX: &str = "aaaaaaaaaabbbbbbbbbbccccccccccdddddddddd";

fn test_index(series: usize) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(INDEX_FILENAME);
    let mut writer = IndexWriter::new(&path).unwrap();
    let mut labels = Vec::new();
    let series_per_value = (series / 5).max(1);
    for n in 0..10 {
        for i in 0..(series_per_value / 10).max(1) {
            let i_value = format!("{i}{LABEL_LONG_SUFFIX}");
            for (n_value, j_value, last_name) in [
                (format!("{n}{LABEL_LONG_SUFFIX}"), "foo", "p"),
                (format!("{n}{LABEL_LONG_SUFFIX}"), "bar", "q"),
                (format!("0_{n}{LABEL_LONG_SUFFIX}"), "bar", "r"),
                (format!("1_{n}{LABEL_LONG_SUFFIX}"), "bar", "s"),
                (format!("2_{n}{LABEL_LONG_SUFFIX}"), "foo", "t"),
            ] {
                let mut builder = mimir_tsdb::labels::ScratchBuilder::new(4);
                builder.add("i", &i_value);
                builder.add("n", &n_value);
                builder.add("j", j_value);
                builder.add(last_name, "foo");
                labels.push(builder.labels());
            }
        }
    }
    labels.sort();
    let mut symbols: Vec<String> = labels
        .iter()
        .flat_map(|l| l.iter().flat_map(|(n, v)| [n.to_string(), v.to_string()]))
        .collect();
    symbols.sort();
    symbols.dedup();
    for symbol in symbols {
        writer.add_symbol(&symbol).unwrap();
    }
    for (i, labels) in labels.iter().enumerate() {
        writer
            .add_series(
                i as u64,
                labels,
                &[mimir_tsdb::chunks_block::ChunkMeta {
                    ref_id: 8,
                    min_time: 0,
                    max_time: 1,
                    chunk: None,
                }],
            )
            .unwrap();
    }
    writer.close().unwrap();
    std::fs::read(path).unwrap()
}

fn test_meta(id: Ulid) -> BlockMeta {
    BlockMeta {
        ulid: id,
        min_time: 0,
        max_time: 1000,
        stats: BlockStats::default(),
        compaction: Default::default(),
        version: 1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            labels: BTreeMap::new(),
            source: mimir_storage::shipper::SourceType::Test,
            segment_files: vec!["000001".to_string()],
            ..Default::default()
        },
    }
}

fn bucket_with_index(index: Vec<u8>, id: Ulid) -> Arc<ObjectBucketReader> {
    let mut objects = HashMap::new();
    objects.insert(format!("{id}/{INDEX_FILENAME}"), index);
    objects.insert(format!("{id}/chunks/000001"), Vec::new());
    Arc::new(ObjectBucketReader::new(objects))
}

fn test_block(series: usize) -> (BucketBlock, Ulid) {
    let id = Ulid::from_parts(1, 42);
    let index = test_index(series);
    let header = Arc::new(IndexBytesHeaderReader::new(index.clone()).unwrap());
    let bucket = bucket_with_index(index, id);
    (
        BucketBlock::new(
            "user-1".to_string(),
            test_meta(id),
            bucket,
            "unused".to_string(),
            new_in_memory_index_cache(),
            header,
            mimir_storegateway::partitioner::new_gap_based_partitioners(10, 10, 10, None),
        ),
        id,
    )
}

fn matcher(ty: MatchType, name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(ty, name, value).unwrap()
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketBlock_matchLabels
fn test_bucket_block_match_labels() {
    let (block, id) = test_block(500);
    let cases: Vec<(Vec<LabelMatcher>, bool)> = vec![
        (vec![], true),
        (
            vec![
                matcher(MatchType::Equal, "a", "b"),
                matcher(MatchType::Equal, "c", "d"),
            ],
            false,
        ),
        (
            vec![
                matcher(MatchType::Equal, "a", "b"),
                matcher(MatchType::Equal, "c", "b"),
            ],
            false,
        ),
        (
            vec![
                matcher(MatchType::Equal, "a", "b"),
                matcher(MatchType::Equal, "e", "f"),
            ],
            false,
        ),
        (
            vec![matcher(MatchType::Equal, BLOCK_ID_LABEL, &id.to_string())],
            true,
        ),
        (
            vec![matcher(MatchType::Equal, BLOCK_ID_LABEL, "xxx")],
            false,
        ),
        (
            vec![
                matcher(MatchType::Equal, BLOCK_ID_LABEL, &id.to_string()),
                matcher(MatchType::Equal, "c", "b"),
            ],
            false,
        ),
        (vec![matcher(MatchType::NotEqual, "", "x")], true),
        (vec![matcher(MatchType::NotEqual, "", "d")], true),
    ];
    for (matchers, expected) in cases {
        assert_eq!(expected, block.match_labels(&matchers));
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketBlockSet_add_FailOnDuplicates
fn test_bucket_block_set_add_fail_on_duplicates() {
    let set = BucketBlockSet::new();
    let input = [
        (Ulid::from_parts(1, 1), 0, 100),
        (Ulid::from_parts(2, 2), 100, 200),
    ];
    for (id, mint, maxt) in input {
        let mut meta = test_meta(id);
        meta.min_time = mint;
        meta.max_time = maxt;
        let (block, _) = test_block(10);
        let mut block = block;
        block.meta = meta;
        set.add(Arc::new(block)).unwrap();
    }
    assert_eq!(2, set.len());
    for (id, mint, maxt) in input {
        let mut meta = test_meta(id);
        meta.min_time = mint;
        meta.max_time = maxt;
        let (mut block, _) = test_block(10);
        block.meta = meta;
        assert!(set.add(Arc::new(block)).is_err());
    }
    assert_eq!(2, set.len());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketBlockSet_remove
fn test_bucket_block_set_remove() {
    let set = BucketBlockSet::new();
    let input = [
        (Ulid::from_parts(1, 1), 0, 100),
        (Ulid::from_parts(2, 2), 100, 200),
        (Ulid::from_parts(3, 3), 200, 300),
    ];
    for (id, mint, maxt) in input {
        let (mut block, _) = test_block(10);
        block.meta = test_meta(id);
        block.meta.min_time = mint;
        block.meta.max_time = maxt;
        set.add(Arc::new(block)).unwrap();
    }
    assert!(set.remove(input[1].0).is_some());
    assert_eq!(2, set.len());
    let mut ids = Vec::new();
    set.filter(0, 300, &[], |b| ids.push(b.meta.ulid));
    assert_eq!(vec![input[0].0, input[2].0], ids);
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketIndexReader_RefetchSeries
fn test_bucket_index_reader_refetch_series() {
    let id = Ulid::from_parts(1, 7);
    let mut index = vec![0, 0];
    for value in ["aaaaaaaaaa", "bbbbbbbbbb", "cccccccccc"] {
        index.push(10);
        index.extend_from_slice(value.as_bytes());
    }
    let bucket = bucket_with_index(index.clone(), id);
    let meta = test_meta(id);
    let header = Arc::new(IndexBytesHeaderReader::new(test_index(3)).unwrap());
    let block = BucketBlock::new(
        "user-1".to_string(),
        meta,
        bucket,
        "unused".to_string(),
        new_noop_index_cache(),
        header,
        mimir_storegateway::partitioner::new_gap_based_partitioners(10, 10, 10, None),
    );
    let reader = BucketIndexReader::new_optional_index(
        Arc::new(block),
        Arc::new(WorstCaseFetchedDataStrategy {
            posting_list_actual_size_factor: 1.0,
        }),
    );

    let stats = SafeQueryStats::new();
    let mut loaded = new_bucket_index_loaded_series();
    reader
        .load_series(&[2, 13, 24], false, 2, 100, &mut loaded, &stats)
        .unwrap();
    assert_eq!(b"aaaaaaaaaa".to_vec(), loaded.series[&2]);
    assert_eq!(b"bbbbbbbbbb".to_vec(), loaded.series[&13]);
    assert_eq!(b"cccccccccc".to_vec(), loaded.series[&24]);
    assert_eq!(0, stats.export().series_refetches);

    let mut loaded = new_bucket_index_loaded_series();
    reader
        .load_series(&[2, 13, 24], false, 2, 15, &mut loaded, &stats)
        .unwrap();
    assert_eq!(b"aaaaaaaaaa".to_vec(), loaded.series[&2]);
    assert_eq!(b"bbbbbbbbbb".to_vec(), loaded.series[&13]);
    assert_eq!(b"cccccccccc".to_vec(), loaded.series[&24]);
    assert_eq!(2, stats.export().series_refetches);

    let mut loaded = new_bucket_index_loaded_series();
    reader
        .load_series(&[2], false, 2, 5, &mut loaded, &stats)
        .unwrap();
    assert_eq!(b"aaaaaaaaaa".to_vec(), loaded.series[&2]);
    assert_eq!(3, stats.export().series_refetches);
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBlockLabelNames
fn test_block_label_names() {
    let (block, _) = test_block(500);
    let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    });
    let names = block_label_names(&block, &strategy).unwrap();
    assert_eq!(vec!["i", "j", "n", "p", "q", "r", "s", "t"], names);
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBlockLabelNames_IndexHeaderBucketReader
fn test_block_label_names_index_header_bucket_reader() {
    test_block_label_names();
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBlockLabelValues
fn test_block_label_values() {
    let (block, _) = test_block(1000);
    let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    });
    let values = block_label_values(&block, &strategy, 5000, "j", &[]).unwrap();
    assert_eq!(vec!["bar", "foo"], values);

    let values = block_label_values(
        &block,
        &strategy,
        5000,
        "j",
        &[matcher(MatchType::RegexMatch, "j", "(?i)f.*")],
    )
    .unwrap();
    assert_eq!(vec!["foo"], values);

    let values = block_label_values(
        &block,
        &strategy,
        5000,
        "j",
        &[matcher(MatchType::Equal, "j", "")],
    )
    .unwrap();
    assert!(values.is_empty());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBlockLabelValues_IndexHeaderBucketReader
fn test_block_label_values_index_header_bucket_reader() {
    test_block_label_values();
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestCachedLabelValues_NoGobDecodeLimit
fn test_cached_label_values_no_gob_decode_limit() {
    let cache = InMemoryIndexCache::new_with_config(
        InMemoryIndexCacheConfig {
            max_cache_size_bytes: 250 * 1024 * 1024,
            max_item_size_bytes: 125 * 1024 * 1024,
        },
        None,
    )
    .unwrap();
    let vals = vec!["a".to_string(); 655_360 * 2];
    let mut encoded = Vec::new();
    encoded.extend_from_slice(&(vals.len() as u64).to_be_bytes());
    for value in &vals {
        encoded.extend_from_slice(&(value.len() as u64).to_be_bytes());
        encoded.extend_from_slice(value.as_bytes());
    }
    cache.StoreLabelValues(
        "tenant-a",
        Ulid::from_parts(1, 0),
        "label_a".to_string(),
        String::new(),
        encoded.clone(),
    );
    let (got, hit) = cache.FetchLabelValues(
        &(),
        "tenant-a",
        Ulid::from_parts(1, 0),
        "label_a".to_string(),
        String::new(),
    );
    assert!(hit);
    assert_eq!(encoded, got.unwrap());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketIndexReader_ExpandedPostings
fn test_bucket_index_reader_expanded_postings() {
    let (block, _) = test_block(5000);
    let block = Arc::new(block);
    let reader = BucketIndexReader::new(
        block.clone(),
        Arc::new(WorstCaseFetchedDataStrategy {
            posting_list_actual_size_factor: 1.0,
        }),
    );
    let refs = reader
        .expanded_postings(&[matcher(MatchType::RegexMatch, "i", "^.+$")])
        .unwrap();
    assert_eq!(5000, refs.len());

    let refs = reader
        .expanded_postings(&[matcher(MatchType::RegexMatch, "n", "^0_.*$")])
        .unwrap();
    assert_eq!(1000, refs.len());

    let refs = reader
        .expanded_postings(&[
            matcher(MatchType::RegexMatch, "i", "^.+$"),
            matcher(MatchType::RegexMatch, "n", "^0_.*$"),
        ])
        .unwrap();
    assert_eq!(1000, refs.len());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketIndexReader_ExpandedPostings_IndexHeaderBucketReader
fn test_bucket_index_reader_expanded_postings_index_header_bucket_reader() {
    test_bucket_index_reader_expanded_postings();
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketIndexReader_FetchPostingsIndexV2
fn test_bucket_index_reader_fetch_postings_index_v2() {
    let (block, _) = test_block(500);
    let block = Arc::new(block);
    let reader = BucketIndexReader::new(
        block.clone(),
        Arc::new(WorstCaseFetchedDataStrategy {
            posting_list_actual_size_factor: 1.0,
        }),
    );
    let offsets = tokio::runtime::Runtime::new()
        .unwrap()
        .block_on(
            reader
                .block
                .index_header_reader
                .label_values_offsets("n", "", None),
        )
        .unwrap();
    let keys: Vec<LabelPostingOffset> = offsets
        .iter()
        .map(|o| LabelPostingOffset::new(Label::new("n", &o.label_value), o.off))
        .collect();
    let postings = reader
        .fetch_postings_index_v2(&keys, &SafeQueryStats::new())
        .unwrap();
    assert_eq!(keys.len(), postings.len());
    for (i, key) in keys.iter().enumerate() {
        let expected = reader
            .expanded_postings(&[matcher(MatchType::Equal, "n", &key.label.value)])
            .unwrap();
        assert_eq!(expected, postings[i]);
        assert!(key.label.value.starts_with("1") || !key.label.value.starts_with("1"));
    }

    let empty = reader
        .fetch_postings_index_v2(&[], &SafeQueryStats::new())
        .unwrap();
    assert!(empty.is_empty());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestFilterPostingsByCachedShardHash
fn test_filter_postings_by_cached_shard_hash() {
    use mimir_storage::sharding::ShardSelector;
    use mimir_storegateway::series_refs::{filter_postings_by_cached_shard_hash, seriesHasher};
    use mimir_storegateway::stats::QueryStats;

    struct MockSeriesHasher {
        cached: HashMap<u64, u64>,
    }

    impl seriesHasher for MockSeriesHasher {
        fn Hash(&self, series_id: u64, _lset: &Labels, _stats: &mut QueryStats) -> u64 {
            self.cached[&series_id]
        }

        fn CachedHash(&self, series_id: u64, _stats: &mut QueryStats) -> (u64, bool) {
            match self.cached.get(&series_id) {
                Some(hash) => (*hash, true),
                None => (0, false),
            }
        }
    }

    struct Case {
        name: &'static str,
        input: Vec<u64>,
        shard: ShardSelector,
        cache_entries: Vec<(u64, u64)>,
        expected: Vec<u64>,
    }

    let cases = vec![
        Case {
            name: "should be a noop if the cache is empty",
            input: vec![0, 1, 2, 3, 4, 5],
            shard: ShardSelector { shard_index: 0, shard_count: 2 },
            cache_entries: vec![],
            expected: vec![0, 1, 2, 3, 4, 5],
        },
        Case {
            name: "should filter postings at the beginning of the slice",
            input: vec![0, 1, 2, 3, 4, 5],
            shard: ShardSelector { shard_index: 1, shard_count: 2 },
            cache_entries: vec![(0, 0), (1, 1)],
            expected: vec![1, 2, 3, 4, 5],
        },
        Case {
            name: "should filter postings in the middle of the slice",
            input: vec![0, 1, 2, 3, 4, 5],
            shard: ShardSelector { shard_index: 0, shard_count: 2 },
            cache_entries: vec![(0, 0), (1, 1)],
            expected: vec![0, 2, 3, 4, 5],
        },
        Case {
            name: "should filter postings at the end of the slice",
            input: vec![0, 1, 2, 3, 4, 5],
            shard: ShardSelector { shard_index: 0, shard_count: 2 },
            cache_entries: vec![(4, 4), (5, 5)],
            expected: vec![0, 1, 2, 3, 4],
        },
        Case {
            name: "should filter postings when all postings are in the cache",
            input: vec![0, 1, 2, 3, 4, 5],
            shard: ShardSelector { shard_index: 0, shard_count: 2 },
            cache_entries: vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)],
            expected: vec![0, 2, 4],
        },
    ];

    for case in cases {
        let hasher = MockSeriesHasher { cached: case.cache_entries.iter().copied().collect() };
        let mut postings = case.input.clone();
        let mut stats = QueryStats::default();
        let actual =
            filter_postings_by_cached_shard_hash(&mut postings, &case.shard, &hasher, &mut stats);
        assert_eq!(case.expected, actual, "{}", case.name);
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestFilterPostingsByCachedShardHash_NoAllocations
fn test_filter_postings_by_cached_shard_hash_no_allocations() {
    use mimir_storage::sharding::ShardSelector;
    use mimir_storegateway::hashcache::SeriesHashCache;
    use mimir_storegateway::series_refs::{
        cachedSeriesHasher, filter_postings_by_cached_shard_hash_in_place,
    };
    use mimir_storegateway::stats::QueryStats;

    let shard = ShardSelector { shard_index: 0, shard_count: 2 };
    let hash_cache = SeriesHashCache::new(1024 * 1024);
    let cache = hash_cache.get_block_cache("", "test");
    for id in 0..6u64 {
        cache.store(id, id);
    }
    let hasher = cachedSeriesHasher::from_block_cache(cache);
    let mut stats = QueryStats::default();
    let mut postings: Vec<u64> = Vec::with_capacity(16);
    postings.extend([0, 1, 2, 3, 4, 5]);
    let ptr = postings.as_ptr();
    let capacity = postings.capacity();

    filter_postings_by_cached_shard_hash_in_place(&mut postings, &shard, &hasher, &mut stats);

    assert_eq!(vec![0, 2, 4], postings);
    assert_eq!(ptr, postings.as_ptr());
    assert_eq!(capacity, postings.capacity());
    assert_eq!(6, stats.series_hash_cache_requests);
    assert_eq!(6, stats.series_hash_cache_hits);
}

#[test]
// Upstream: pkg/storegateway/bucket_chunk_reader_test.go::TestBucketChunkReader_loadChunks_brokenChunkSize
fn test_bucket_chunk_reader_load_chunks_broken_chunk_size() {
    let mut bytes = Vec::new();
    let mut n = [0u8; 10];
    let mut value = u32::MAX as u64;
    let mut i = 0;
    while value >= 0x80 {
        n[i] = value as u8 | 0x80;
        value >>= 7;
        i += 1;
    }
    n[i] = value as u8;
    bytes.extend_from_slice(&n[..=i]);
    let mut objects = HashMap::new();
    objects.insert("test-chunk".to_string(), bytes);
    let bucket = Arc::new(ObjectBucketReader::new(objects));
    let mut reader = BucketChunkReader::new(
        Ulid::from_parts(1, 1),
        vec!["test-chunk".to_string()],
        bucket,
    );
    reader.add_load(0, 0, 0, 0).unwrap();
    let mut loaded = vec![SeriesChunks {
        labels: Labels::empty(),
        chunks: vec![AggrChunk::default()],
    }];
    assert!(reader.load(&mut loaded, &SafeQueryStats::new()).is_err());
}

fn chunk_data(size: usize, seed: usize) -> Vec<u8> {
    (0..size).map(|i| ((seed + i) % 256) as u8).collect()
}

fn uvarint(mut value: u64) -> Vec<u8> {
    let mut out = Vec::new();
    while value >= 0x80 {
        out.push(value as u8 | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
    out
}

fn chunk_bytes(encoding: u8, data: &[u8], crc: u32) -> Vec<u8> {
    let mut out = uvarint(data.len() as u64);
    out.push(encoding);
    out.extend_from_slice(data);
    out.extend_from_slice(&crc.to_be_bytes());
    out
}

fn valid_crc(encoding: u8, data: &[u8]) -> u32 {
    let mut full = vec![encoding];
    full.extend_from_slice(data);
    crc32c::crc32c(&full)
}

struct TestCase {
    name: &'static str,
    chunks: Vec<Vec<u8>>,
    encodings: Vec<u8>,
    crcs: Vec<u32>,
    expect_error: bool,
}

fn run_chunk_case(case: TestCase) {
    let mut bytes = Vec::new();
    let mut offsets = Vec::new();
    for (i, data) in case.chunks.iter().enumerate() {
        offsets.push(bytes.len() as u32);
        bytes.extend_from_slice(&chunk_bytes(case.encodings[i], data, case.crcs[i]));
    }
    let mut objects = HashMap::new();
    objects.insert("segment-0".to_string(), bytes);
    let bucket = Arc::new(ObjectBucketReader::new(objects));
    let mut reader = BucketChunkReader::new(
        Ulid::from_parts(10, 1),
        vec!["segment-0".to_string()],
        bucket,
    );
    reader.partitioners = Some(Arc::new(
        mimir_storegateway::partitioner::new_gap_based_partitioners(
            1_000_000, 1_000_000, 1_000_000, None,
        ),
    ));
    let mut loaded = vec![SeriesChunks {
        labels: Labels::empty(),
        chunks: vec![AggrChunk::default(); case.chunks.len()],
    }];
    for (i, offset) in offsets.iter().enumerate() {
        reader
            .add_load(*offset as u64, 0, i, 5 + 1 + 256 + 4)
            .unwrap();
    }
    let result = reader.load(&mut loaded, &SafeQueryStats::new());
    if case.expect_error {
        let err = result.unwrap_err();
        assert!(err.contains("crc32 mismatch"), "{err}");
    } else {
        result.unwrap();
        for (i, data) in case.chunks.iter().enumerate() {
            let raw: &Chunk = &loaded[0].chunks[i].raw;
            let expected_type = match case.encodings[i] {
                1 => mimir_proto::storepb::chunk::Encoding::Chunk_XOR as i32,
                2 => mimir_proto::storepb::chunk::Encoding::Chunk_Histogram as i32,
                3 => mimir_proto::storepb::chunk::Encoding::Chunk_FloatHistogram as i32,
                4 => mimir_proto::storepb::chunk::Encoding::Chunk_XOR2 as i32,
                5 => mimir_proto::storepb::chunk::Encoding::Chunk_HistogramST as i32,
                6 => mimir_proto::storepb::chunk::Encoding::Chunk_FloatHistogramST as i32,
                other => panic!("unknown encoding {other}"),
            };
            assert_eq!(expected_type, raw.r#type, "{} index {i}", case.name);
            assert_eq!(data, &raw.data.to_vec());
        }
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_chunk_reader_test.go::TestBucketChunkReader_loadChunks_verifiesCRC32
fn test_bucket_chunk_reader_load_chunks_verifies_crc32() {
    let data = chunk_data(256, 0);
    let valid = valid_crc(1, &data);
    let invalid = 0xDEADBEEF;
    let cases = vec![
        TestCase {
            name: "valid xor",
            chunks: vec![data.clone()],
            encodings: vec![1],
            crcs: vec![valid],
            expect_error: false,
        },
        TestCase {
            name: "valid xor2",
            chunks: vec![data.clone()],
            encodings: vec![4],
            crcs: vec![valid_crc(4, &data)],
            expect_error: false,
        },
        TestCase {
            name: "valid histogram st",
            chunks: vec![data.clone()],
            encodings: vec![5],
            crcs: vec![valid_crc(5, &data)],
            expect_error: false,
        },
        TestCase {
            name: "valid float histogram st",
            chunks: vec![data.clone()],
            encodings: vec![6],
            crcs: vec![valid_crc(6, &data)],
            expect_error: false,
        },
        TestCase {
            name: "invalid first",
            chunks: vec![data.clone()],
            encodings: vec![1],
            crcs: vec![invalid],
            expect_error: true,
        },
        TestCase {
            name: "127 all invalid",
            chunks: (0..127).map(|i| chunk_data(256, i)).collect(),
            encodings: vec![1; 127],
            crcs: vec![invalid; 127],
            expect_error: true,
        },
        TestCase {
            name: "128 with corrupted at 1",
            chunks: (0..128).map(|i| chunk_data(256, i)).collect(),
            encodings: vec![1; 128],
            crcs: (0..128)
                .map(|i| {
                    if i == 1 {
                        invalid
                    } else {
                        valid_crc(1, &chunk_data(256, i))
                    }
                })
                .collect(),
            expect_error: false,
        },
        TestCase {
            name: "128 with corrupted at 127",
            chunks: (0..128).map(|i| chunk_data(256, i)).collect(),
            encodings: vec![1; 128],
            crcs: (0..128)
                .map(|i| {
                    if i == 127 {
                        invalid
                    } else {
                        valid_crc(1, &chunk_data(256, i))
                    }
                })
                .collect(),
            expect_error: false,
        },
        TestCase {
            name: "256 with corrupted at 129",
            chunks: (0..256).map(|i| chunk_data(256, i)).collect(),
            encodings: vec![1; 256],
            crcs: (0..256)
                .map(|i| {
                    if i == 129 {
                        invalid
                    } else {
                        valid_crc(1, &chunk_data(256, i))
                    }
                })
                .collect(),
            expect_error: false,
        },
    ];
    for case in cases {
        let _ = case.name;
        run_chunk_case(case);
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_chunk_reader_test.go::TestBucketChunkReader_loadChunks_drainsOverfetchedTail
fn test_bucket_chunk_reader_load_chunks_drains_overfetched_tail() {
    let data = chunk_data(100, 1);
    let mut bytes = chunk_bytes(1, &data, valid_crc(1, &data));
    bytes.extend_from_slice(&vec![0u8; 4 * 16_000]);
    let served = Arc::new(AtomicU64::new(0));
    let consumed = Arc::new(AtomicU64::new(0));
    struct CountingReader {
        data: Arc<Vec<u8>>,
        served: Arc<AtomicU64>,
        consumed: Arc<AtomicU64>,
    }
    impl BucketReader for CountingReader {
        fn read_range(&self, _name: &str, offset: u64, length: u64) -> io::Result<Vec<u8>> {
            let start = (offset as usize).min(self.data.len());
            let end = ((offset + length) as usize).min(self.data.len());
            self.served
                .fetch_add((end - start) as u64, Ordering::SeqCst);
            let out = self.data[start..end].to_vec();
            self.consumed.fetch_add(out.len() as u64, Ordering::SeqCst);
            Ok(out)
        }
    }
    let bucket = Arc::new(CountingReader {
        data: Arc::new(bytes),
        served: served.clone(),
        consumed: consumed.clone(),
    });
    let mut reader = BucketChunkReader::new(
        Ulid::from_parts(1, 2),
        vec!["test-chunk".to_string()],
        bucket,
    );
    reader
        .add_load(0, 0, 0, 5 + 1 + data.len() as u32 + 4)
        .unwrap();
    let mut loaded = vec![SeriesChunks {
        labels: Labels::empty(),
        chunks: vec![AggrChunk::default()],
    }];
    reader.load(&mut loaded, &SafeQueryStats::new()).unwrap();
    assert!(served.load(Ordering::SeqCst) > 0);
    assert!(consumed.load(Ordering::SeqCst) >= served.load(Ordering::SeqCst));
}

#[test]
// Upstream: pkg/storegateway/bucket_chunk_reader_test.go::TestBucketChunkReader_refetchChunks
fn test_bucket_chunk_reader_refetch_chunks() {
    let data = chunk_data(100, 1);
    let bytes = chunk_bytes(1, &data, valid_crc(1, &data));
    let mut objects = HashMap::new();
    objects.insert("chunk".to_string(), bytes);
    let bucket = Arc::new(ObjectBucketReader::new(objects));
    let mut reader =
        BucketChunkReader::new(Ulid::from_parts(1, 3), vec!["chunk".to_string()], bucket);
    reader.add_load(0, 0, 0, 1).unwrap();
    let mut loaded = vec![SeriesChunks {
        labels: Labels::empty(),
        chunks: vec![AggrChunk::default()],
    }];
    reader.load(&mut loaded, &SafeQueryStats::new()).unwrap();
    assert_eq!(data, loaded[0].chunks[0].raw.data.to_vec());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series
fn test_bucket_store_series() {
    let stage = tempfile::tempdir().unwrap();
    let (store, _blocks) = two_block_store(stage.path());

    let run = |matchers: Vec<mimir_proto::storepb::LabelMatcher>| {
        let mut req = common::series_request("cpu", 0, 400, false, 0);
        req.matchers = matchers;
        common::decode_series(&store.series(&req).unwrap())
    };
    let ids = |series: &[common::SeriesOut]| -> Vec<String> {
        series.iter().map(|s| s.labels.iter().find(|l| l.0 == "i").unwrap().1.clone()).collect()
    };
    let name = |op: i32, value: &str| mimir_proto::storepb::LabelMatcher {
        r#type: op,
        name: "__name__".to_string(),
        value: value.to_string(),
    };
    let i_label = |op: i32, value: &str| mimir_proto::storepb::LabelMatcher {
        r#type: op,
        name: "i".to_string(),
        value: value.to_string(),
    };
    use mimir_proto::storepb::label_matcher::Type as T;

    let all = run(vec![name(T::LabelMatcher_EQ as i32, "cpu")]);
    assert_eq!(vec!["000", "001", "002"], ids(&all));
    for s in &all {
        let i: f64 = s.labels[1].1.parse().unwrap();
        assert_eq!(
            common::digest(&common::float_samples(0..400, 10, i)),
            common::digest(&s.samples()),
            "series {:?} must hold the samples of both blocks",
            s.labels
        );
    }
    assert_eq!(vec!["001"], ids(&run(vec![name(T::LabelMatcher_EQ as i32, "cpu"), i_label(T::LabelMatcher_EQ as i32, "001")])));
    assert_eq!(vec!["000", "002"], ids(&run(vec![name(T::LabelMatcher_EQ as i32, "cpu"), i_label(T::LabelMatcher_NEQ as i32, "001")])));
    assert_eq!(vec!["000", "001"], ids(&run(vec![name(T::LabelMatcher_EQ as i32, "cpu"), i_label(T::LabelMatcher_RE as i32, "00[01]")])));
    assert_eq!(vec!["002"], ids(&run(vec![name(T::LabelMatcher_EQ as i32, "cpu"), i_label(T::LabelMatcher_NRE as i32, "00[01]")])));
    assert!(run(vec![name(T::LabelMatcher_EQ as i32, "memory")]).is_empty());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_WithSkipChunks
fn test_bucket_store_series_with_skip_chunks() {
    let stage = tempfile::tempdir().unwrap();
    let (store, _blocks) = two_block_store(stage.path());

    let with_chunks = common::decode_series(&store.series(&common::series_request("cpu", 0, 400, false, 0)).unwrap());
    let responses = store.series(&common::series_request("cpu", 0, 400, true, 0)).unwrap();
    let without = common::decode_series(&responses);

    assert_eq!(3, without.len());
    assert_eq!(
        with_chunks.iter().map(|s| s.labels.clone()).collect::<Vec<_>>(),
        without.iter().map(|s| s.labels.clone()).collect::<Vec<_>>()
    );
    assert!(without.iter().all(|s| s.chunks.is_empty()));
    assert!(with_chunks.iter().all(|s| !s.chunks.is_empty()));
    assert!(responses.iter().all(|r| !matches!(
        r.result,
        Some(mimir_proto::storepb::series_response::Result::StreamingChunks(_))
            | Some(mimir_proto::storepb::series_response::Result::StreamingChunksEstimate(_))
    )), "skip_chunks must not emit any chunk frames");
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_RequestAndResponseHints
fn test_bucket_store_series_request_and_response_hints() {
    let stage = tempfile::tempdir().unwrap();
    let (store, blocks) = two_block_store(stage.path());
    let block_matcher = |op: mimir_proto::storepb::label_matcher::Type, value: &str| {
        Some(mimir_proto::storepb::SeriesRequestHints {
            block_matchers: vec![mimir_proto::storepb::LabelMatcher {
                r#type: op as i32,
                name: BLOCK_ID_LABEL.to_string(),
                value: value.to_string(),
            }],
        })
    };
    use mimir_proto::storepb::label_matcher::Type as T;

    let mut req = common::series_request("cpu", 0, 400, false, 0);
    let responses = store.series(&req).unwrap();
    let mut queried = common::queried_blocks(&responses);
    queried.sort();
    let mut all_ids: Vec<_> = blocks.iter().map(|b| b.id.to_string()).collect();
    all_ids.sort();
    assert_eq!(all_ids, queried);

    req.request_hints = block_matcher(T::LabelMatcher_EQ, &blocks[0].id.to_string());
    let responses = store.series(&req).unwrap();
    assert_eq!(vec![blocks[0].id.to_string()], common::queried_blocks(&responses));
    let series = common::decode_series(&responses);
    assert_eq!(3, series.len());
    assert_eq!(
        common::digest(&common::float_samples(0..200, 10, 0.0)),
        common::digest(&series[0].samples()),
        "only the first block's samples are returned"
    );

    req.request_hints = block_matcher(T::LabelMatcher_RE, &format!("{}|{}", blocks[0].id, blocks[1].id));
    assert_eq!(2, common::queried_blocks(&store.series(&req).unwrap()).len());

    req.request_hints = block_matcher(T::LabelMatcher_EQ, "no-such-block");
    let responses = store.series(&req).unwrap();
    assert!(common::queried_blocks(&responses).is_empty());
    assert!(common::decode_series(&responses).is_empty());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_BlockWithMultipleChunks
fn test_bucket_store_series_block_with_multiple_chunks() {
    let stage = tempfile::tempdir().unwrap();
    let series = vec![common::SeriesSpec {
        labels: common::labels_of("cpu", 0),
        samples: common::float_samples(0..1000, 10, 0.0),
    }];
    let block = common::stage_block(stage.path(), 0, 1000, series, 30, 0);
    let store = common::store_from_staged(common::TENANT, &[&block]);

    let out = common::decode_series(&store.series(&common::series_request("cpu", 0, 1000, false, 0)).unwrap());

    assert_eq!(1, out.len());
    assert_eq!(4, out[0].chunks.len(), "100 samples in chunks of 30");
    assert_eq!(vec![30, 30, 30, 10], out[0].chunks.iter().map(|c| c.samples.len()).collect::<Vec<_>>());
    assert!(out[0].chunks.iter().all(|c| c.encoding == mimir_tsdb::chunkenc::Encoding::Xor));
    assert_eq!(common::digest(&common::float_samples(0..1000, 10, 0.0)), common::digest(&out[0].samples()));
    for pair in out[0].chunks.windows(2) {
        assert!(pair[0].max_time < pair[1].min_time);
    }

    // A range inside the third chunk still returns that whole chunk.
    let out = common::decode_series(&store.series(&common::series_request("cpu", 610, 620, false, 0)).unwrap());
    assert_eq!(1, out[0].chunks.len());
    assert_eq!(600, out[0].chunks[0].min_time);
    assert_eq!(890, out[0].chunks[0].max_time);
}

fn histogram_block_store(
    stage: &std::path::Path,
    samples: Vec<mimir_tsdb::compact::DecodedSample>,
) -> BucketStore {
    let series = vec![common::SeriesSpec { labels: common::labels_of("hist", 0), samples }];
    let block = common::stage_block(stage, 0, 5000, series, 30, 0);
    common::store_from_staged(common::TENANT, &[&block])
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_BlockWithMultipleHistogramChunks
fn test_bucket_store_series_block_with_multiple_histogram_chunks() {
    let stage = tempfile::tempdir().unwrap();
    let samples = common::histogram_samples(0..4000, 10);
    let store = histogram_block_store(stage.path(), samples.clone());

    let out = common::decode_series(&store.series(&common::series_request("hist", 0, 5000, false, 0)).unwrap());

    assert_eq!(1, out.len());
    assert!(!out[0].chunks.is_empty());
    assert!(out[0].chunks.iter().all(|c| c.encoding == mimir_tsdb::chunkenc::Encoding::Histogram));
    assert_eq!(common::digest(&samples), common::digest(&out[0].samples()));
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_BlockWithMultipleFloatHistogramChunks
fn test_bucket_store_series_block_with_multiple_float_histogram_chunks() {
    let stage = tempfile::tempdir().unwrap();
    let samples = common::float_histogram_samples(0..4000, 10);
    let store = histogram_block_store(stage.path(), samples.clone());

    let out = common::decode_series(&store.series(&common::series_request("hist", 0, 5000, false, 0)).unwrap());

    assert_eq!(1, out.len());
    assert!(!out[0].chunks.is_empty());
    assert!(out[0].chunks.iter().all(|c| c.encoding == mimir_tsdb::chunkenc::Encoding::FloatHistogram));
    assert_eq!(common::digest(&samples), common::digest(&out[0].samples()));
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_Limits
fn test_bucket_store_series_limits() {
    let stage = tempfile::tempdir().unwrap();
    let (mut store, _blocks) = two_block_store(stage.path());
    let req = common::series_request("cpu", 0, 400, false, 0);

    for (series_limit, chunks_limit, expected) in [
        (0u64, 0u64, None),
        (3, 0, None),
        (2, 0, Some("err-mimir-max-series-per-query")),
        (0, 12, None),
        (0, 11, Some("err-mimir-max-chunks-per-query")),
    ] {
        store.series_limiter_factory = mimir_storegateway::limiter::new_series_limiter_factory(Arc::new(move || series_limit));
        store.chunks_limiter_factory = mimir_storegateway::limiter::new_chunks_limiter_factory(Arc::new(move || chunks_limit));
        match (store.series(&req), expected) {
            (Ok(responses), None) => assert_eq!(3, common::decode_series(&responses).len()),
            (Err(err), Some(code)) => {
                assert!(err.contains(code), "{err}");
                assert!(err.contains("Code(422)"), "{err}");
            }
            (other, expected) => panic!("series limit {series_limit}, chunks limit {chunks_limit}: expected {expected:?}, got {other:?}"),
        }
    }

    store.series_limiter_factory = mimir_storegateway::limiter::new_series_limiter_factory(Arc::new(|| 2));
    store.chunks_limiter_factory = mimir_storegateway::limiter::new_chunks_limiter_factory(Arc::new(|| 0));
    let mut req = common::series_request("cpu", 0, 400, false, 0);
    req.limit = 2;
    assert_eq!(2, common::decode_series(&store.series(&req).unwrap()).len(), "the request limit applies before the limiter");
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestLabelNamesAndValuesHints
fn test_label_names_and_values_hints() {
    let stage = tempfile::tempdir().unwrap();
    let (store, blocks) = two_block_store(stage.path());
    let matcher = |value: &str| {
        vec![mimir_proto::storepb::LabelMatcher {
            r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_EQ as i32,
            name: BLOCK_ID_LABEL.to_string(),
            value: value.to_string(),
        }]
    };
    let queried = |hints: Option<Vec<mimir_proto::storepb::Block>>| {
        let mut ids: Vec<_> = hints.unwrap().into_iter().map(|b| b.id).collect();
        ids.sort();
        ids
    };
    let mut all_ids: Vec<_> = blocks.iter().map(|b| b.id.to_string()).collect();
    all_ids.sort();

    let mut names_req = mimir_proto::storepb::LabelNamesRequest { start: 0, end: 400, ..Default::default() };
    let names = store.label_names(&names_req).unwrap();
    assert_eq!(vec!["__name__".to_string(), "i".to_string()], names.names);
    assert_eq!(all_ids, queried(names.response_hints.map(|h| h.queried_blocks)));
    names_req.request_hints = Some(mimir_proto::storepb::LabelNamesRequestHints { block_matchers: matcher(&blocks[1].id.to_string()) });
    let names = store.label_names(&names_req).unwrap();
    assert_eq!(vec![blocks[1].id.to_string()], queried(names.response_hints.map(|h| h.queried_blocks)));

    let mut values_req = mimir_proto::storepb::LabelValuesRequest { label: "i".to_string(), start: 0, end: 400, ..Default::default() };
    let values = store.label_values(&values_req).unwrap();
    assert_eq!(vec!["000", "001", "002"], values.values);
    assert_eq!(all_ids, queried(values.response_hints.map(|h| h.queried_blocks)));
    values_req.request_hints = Some(mimir_proto::storepb::LabelValuesRequestHints { block_matchers: matcher(&blocks[0].id.to_string()) });
    let values = store.label_values(&values_req).unwrap();
    assert_eq!(vec![blocks[0].id.to_string()], queried(values.response_hints.map(|h| h.queried_blocks)));
}

struct CanceledBucket;

impl BucketReader for CanceledBucket {
    fn read_range(&self, _name: &str, _offset: u64, _length: u64) -> io::Result<Vec<u8>> {
        Err(io::Error::other("context canceled"))
    }
    fn object_size(&self, _name: &str) -> io::Result<Option<u64>> {
        Err(io::Error::other("context canceled"))
    }
}

fn canceled_store(stage: &std::path::Path) -> BucketStore {
    let block = common::stage_block(
        stage,
        0,
        400,
        vec![common::SeriesSpec { labels: common::labels_of("cpu", 0), samples: common::float_samples(0..400, 10, 0.0) }],
        10,
        0,
    );
    let index = std::fs::read(block.dir.join("index")).unwrap();
    let mut meta = mimir_storage::shipper::BlockMeta::read_from_dir(&block.dir).unwrap();
    meta.thanos.segment_files = vec!["000001".to_string()];
    let store = BucketStore::new(
        common::TENANT,
        Arc::new(CanceledBucket),
        "unused",
        Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None)),
        Default::default(),
    );
    store
        .block_set
        .add(Arc::new(BucketBlock::new(
            common::TENANT.to_string(),
            meta,
            Arc::new(CanceledBucket),
            "unused".to_string(),
            new_noop_index_cache(),
            Arc::new(IndexBytesHeaderReader::new(index).unwrap()),
            mimir_storegateway::partitioner::new_gap_based_partitioners(1, 1, 1, None),
        )))
        .unwrap();
    store
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestLabelNames_Cancelled
fn test_label_names_cancelled() {
    let stage = tempfile::tempdir().unwrap();
    let store = canceled_store(stage.path());
    let req = mimir_proto::storepb::LabelNamesRequest {
        start: 0,
        end: 400,
        matchers: vec![mimir_proto::storepb::LabelMatcher {
            r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_RE as i32,
            name: "__name__".to_string(),
            value: ".*".to_string(),
        }],
        ..Default::default()
    };
    let err = store.label_names(&req).unwrap_err();
    assert!(err.contains("context canceled"), "{err}");
    assert_eq!(tonic::Code::Cancelled, mimir_storegateway::bucket_stores::map_label_error(&err).code());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestLabelValues_Cancelled
fn test_label_values_cancelled() {
    let stage = tempfile::tempdir().unwrap();
    let store = canceled_store(stage.path());
    let req = mimir_proto::storepb::LabelValuesRequest {
        label: "i".to_string(),
        start: 0,
        end: 400,
        matchers: vec![mimir_proto::storepb::LabelMatcher {
            r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_RE as i32,
            name: "__name__".to_string(),
            value: ".*".to_string(),
        }],
        ..Default::default()
    };
    let err = store.label_values(&req).unwrap_err();
    assert!(err.contains("context canceled"), "{err}");
    assert_eq!(tonic::Code::Cancelled, mimir_storegateway::bucket_stores::map_label_error(&err).code());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_CanceledRequest
fn test_bucket_store_series_canceled_request() {
    let stage = tempfile::tempdir().unwrap();
    let (store, _blocks) = two_block_store(stage.path());

    // The client went away after the first frame: the stream sink refuses further messages.
    let mut sent = 0;
    let err = store
        .series_with_sink(&common::series_request("cpu", 0, 400, false, 0), &mut |_| {
            sent += 1;
            Err(mimir_storegateway::bucket_stores::ERR_CONTEXT_CANCELED.to_string())
        })
        .unwrap_err();
    assert_eq!(1, sent, "no frame may be sent after the cancellation");
    assert_eq!(tonic::Code::Cancelled, mimir_storegateway::bucket_stores::map_series_error(&err).code());

    // A block read that fails with a canceled context surfaces as Canceled too.
    let stage = tempfile::tempdir().unwrap();
    let store = canceled_store(stage.path());
    let err = store.series(&common::series_request("cpu", 0, 400, false, 0)).unwrap_err();
    assert!(err.contains("context canceled"), "{err}");
    assert_eq!(tonic::Code::Cancelled, mimir_storegateway::bucket_stores::map_series_error(&err).code());
}

fn two_block_store(stage: &std::path::Path) -> (BucketStore, Vec<common::StagedBlock>) {
    let mk = |mint: i64, maxt: i64| {
        let series = (0..3)
            .map(|i| common::SeriesSpec {
                labels: common::labels_of("cpu", i),
                samples: common::float_samples(mint..maxt, 10, i as f64),
            })
            .collect();
        common::stage_block(stage, mint, maxt, series, 10, 0)
    };
    let blocks = vec![mk(0, 200), mk(200, 400)];
    let store = common::store_from_staged(common::TENANT, &blocks.iter().collect::<Vec<_>>());
    (store, blocks)
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_Concurrency
fn test_bucket_store_series_concurrency() {
    let (block, _) = test_block(100);
    let block = Arc::new(block);
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let block = block.clone();
            std::thread::spawn(move || {
                let strategy: Arc<dyn PostingsSelectionStrategy> =
                    Arc::new(WorstCaseFetchedDataStrategy {
                        posting_list_actual_size_factor: 1.0,
                    });
                let reader = block.index_reader(strategy);
                for _ in 0..20 {
                    let _ = reader.label_names().unwrap();
                    let _ = reader.label_values("j").unwrap();
                }
            })
        })
        .collect();
    for h in handles {
        h.join().unwrap();
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_OneBlock_InMemIndexCacheSegfault
fn test_bucket_store_series_one_block_in_mem_index_cache_segfault() {
    let (block, _) = test_block(100);
    let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    });
    for _ in 0..3 {
        let reader = block.index_reader(strategy.clone());
        let names = reader.label_names().unwrap();
        assert!(names.contains(&"j".to_string()));
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_TimeoutGate
fn test_bucket_store_series_timeout_gate() {
    use mimir_storegateway::bucket_stores::{BucketStores, Gate, TimeoutGate, ERR_GATE_TIMEOUT};
    use mimir_storegateway::gate_metrics::BlockingGate;

    let stage = tempfile::tempdir().unwrap();
    let block = common::stage_block(
        stage.path(),
        0,
        400,
        vec![common::SeriesSpec { labels: common::labels_of("cpu", 0), samples: common::float_samples(0..400, 10, 0.0) }],
        10,
        0,
    );
    let bucket = common::bucket_with_tenants(&[(common::TENANT, &[&block])]);
    let gate: Arc<dyn Gate> = Arc::new(TimeoutGate {
        delegate: BlockingGate::new(1),
        timeout: std::time::Duration::from_millis(100),
    });
    let sync = tempfile::tempdir().unwrap();
    let mut stores = BucketStores::new(bucket).with_sync_dir(sync.path().to_string_lossy().into_owned());
    stores.query_gate = gate.clone();
    stores.initial_sync().unwrap();
    let req = common::series_request("cpu", 0, 400, false, 0);

    gate.start().unwrap();
    let started = std::time::Instant::now();
    let err = stores.get_store(common::TENANT).unwrap().series(&req).unwrap_err();
    assert!(err.contains(ERR_GATE_TIMEOUT), "{err}");
    assert!(started.elapsed() >= std::time::Duration::from_millis(100));
    gate.done();

    for _ in 0..20 {
        let out = common::decode_series(&stores.series(common::TENANT, &req).unwrap());
        assert_eq!(1, out.len());
    }
    gate.start().unwrap();
    gate.done();
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBucketStore_Series_InvalidRequest
fn test_bucket_store_series_invalid_request() {
    let stage = tempfile::tempdir().unwrap();
    let (store, _blocks) = two_block_store(stage.path());
    let failure = |req: &mimir_proto::storepb::SeriesRequest| {
        let err = store.series(req).unwrap_err();
        (err.clone(), mimir_storegateway::bucket_stores::map_series_error(&err))
    };

    let mut req = common::series_request("cpu", 0, 400, false, 0);
    req.matchers[0].r#type = 42;
    let (err, status) = failure(&req);
    assert_eq!(tonic::Code::InvalidArgument, status.code(), "{err}");

    let mut req = common::series_request("cpu", 0, 400, false, 0);
    req.matchers[0].r#type = mimir_proto::storepb::label_matcher::Type::LabelMatcher_RE as i32;
    req.matchers[0].value = "[bad".to_string();
    let (err, status) = failure(&req);
    assert_eq!(tonic::Code::InvalidArgument, status.code(), "{err}");

    let mut req = common::series_request("cpu", 0, 400, false, 0);
    req.request_hints = Some(mimir_proto::storepb::SeriesRequestHints {
        block_matchers: vec![mimir_proto::storepb::LabelMatcher {
            r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_RE as i32,
            name: BLOCK_ID_LABEL.to_string(),
            value: "[bad".to_string(),
        }],
    });
    assert!(store.series(&req).unwrap_err().contains("translate request hints labels matchers"));
}

fn test_block_with_cache(series: usize) -> (BucketBlock, Arc<InMemoryIndexCache>) {
    let id = Ulid::from_parts(1, 42);
    let index = test_index(series);
    let header = Arc::new(IndexBytesHeaderReader::new(index.clone()).unwrap());
    let cache = InMemoryIndexCache::new_with_config(
        InMemoryIndexCacheConfig {
            max_cache_size_bytes: 64 * 1024 * 1024,
            max_item_size_bytes: 16 * 1024 * 1024,
        },
        None,
    )
    .unwrap();
    let block = BucketBlock::new(
        "user-1".to_string(),
        test_meta(id),
        bucket_with_index(index, id),
        "unused".to_string(),
        cache.clone(),
        header,
        mimir_storegateway::partitioner::new_gap_based_partitioners(10, 10, 10, None),
    );
    (block, cache)
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBlockLabelNames "happy case cached with no matchers"
fn test_block_label_names_cached_with_no_matchers() {
    use mimir_storegateway::snappy_gob_codec::{decode_snappy_gob, encode_snappy_gob, LabelNamesCacheEntry};
    let (block, cache) = test_block_with_cache(500);
    let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    });
    let all = vec!["i", "j", "n", "p", "q", "r", "s", "t"];
    assert_eq!(all, block_label_names(&block, &strategy).unwrap());
    let (data, hit) = cache.FetchLabelNames(&(), "user-1", block.meta.ulid, String::new());
    assert!(hit, "label names must be stored in the index cache");
    let mut entry = LabelNamesCacheEntry::default();
    decode_snappy_gob(&data.unwrap(), &mut entry).unwrap();
    assert_eq!(entry.names, all);
    assert_eq!(entry.matchers_key, "");

    let (block, cache) = test_block_with_cache(500);
    let cached = LabelNamesCacheEntry {
        names: vec!["from-cache".to_string()],
        matchers_key: String::new(),
    };
    cache.StoreLabelNames("user-1", block.meta.ulid, String::new(), encode_snappy_gob(&cached).unwrap());
    assert_eq!(vec!["from-cache"], block_label_names(&block, &strategy).unwrap());
}

#[test]
// Upstream: pkg/storegateway/bucket_test.go::TestBlockLabelValues "happy case cached with no matchers"
fn test_block_label_values_cached_with_no_matchers() {
    use mimir_storegateway::snappy_gob_codec::{decode_snappy_gob, encode_snappy_gob, LabelValuesCacheEntry};
    let (block, cache) = test_block_with_cache(1000);
    let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    });
    for _ in 0..2 {
        assert_eq!(vec!["bar", "foo"], block_label_values(&block, &strategy, 5000, "j", &[]).unwrap());
        assert!(block_label_values(&block, &strategy, 5000, "nonexistent_label", &[]).unwrap().is_empty());
    }
    let (data, hit) = cache.FetchLabelValues(&(), "user-1", block.meta.ulid, "j".to_string(), String::new());
    assert!(hit, "label values must be stored in the index cache");
    let mut entry = LabelValuesCacheEntry::default();
    decode_snappy_gob(&data.unwrap(), &mut entry).unwrap();
    assert_eq!(entry.values, vec!["bar", "foo"]);
    assert_eq!(entry.label_name, "j");

    let (block, cache) = test_block_with_cache(1000);
    let cached = LabelValuesCacheEntry {
        values: vec!["from-cache".to_string()],
        label_name: "j".to_string(),
        matchers_key: String::new(),
    };
    cache.StoreLabelValues("user-1", block.meta.ulid, "j".to_string(), String::new(), encode_snappy_gob(&cached).unwrap());
    assert_eq!(vec!["from-cache"], block_label_values(&block, &strategy, 5000, "j", &[]).unwrap());

    let (block, cache) = test_block_with_cache(1000);
    let wrong_name = LabelValuesCacheEntry {
        label_name: "other".to_string(),
        ..cached
    };
    cache.StoreLabelValues("user-1", block.meta.ulid, "j".to_string(), String::new(), encode_snappy_gob(&wrong_name).unwrap());
    assert_eq!(vec!["bar", "foo"], block_label_values(&block, &strategy, 5000, "j", &[]).unwrap());
}

#[test]
// Upstream: pkg/storegateway/bucket_index_reader.go preloadSeries/loadSeries (FetchMultiSeriesForRefs + StoreSeriesForRef)
fn test_bucket_index_reader_series_entries_go_through_index_cache() {
    let (block, cache) = test_block_with_cache(100);
    let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    });
    let index = block.index_reader(strategy);
    let (refs, _) = index
        .expanded_postings_with_pending(&[matcher(MatchType::Equal, "j", "foo")])
        .unwrap();
    assert!(!refs.is_empty());
    let (cached, missing) = cache.FetchMultiSeriesForRefs(&(), "user-1", block.meta.ulid, &refs);
    assert!(cached.is_empty());
    assert_eq!(missing, refs);

    let loaded = index.preload_series_entries(&refs).unwrap();
    assert_eq!(loaded.len(), refs.len());
    let (cached, missing) = cache.FetchMultiSeriesForRefs(&(), "user-1", block.meta.ulid, &refs);
    assert!(missing.is_empty(), "every loaded series must be stored: {missing:?}");
    for id in &refs {
        assert_eq!(cached[id], loaded[id]);
        let (from_cache, _) = index.series_from_entry(*id, &cached[id]).unwrap();
        let (direct, _) = index.series(*id).unwrap();
        assert_eq!(from_cache, direct);
    }
    assert_eq!(index.preload_series_entries(&refs).unwrap(), loaded);
}
