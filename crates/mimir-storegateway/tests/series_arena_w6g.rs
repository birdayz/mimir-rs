//! Wave 6G-1: flat-arena SeriesForRef preload path in the store-gateway.
//!
//! Upstream: pkg/storegateway/bucket_index_reader.go
//! (`preloadSeries` / `loadSeries` over FetchMultiSeriesForRefs).

use std::collections::HashMap;
use std::sync::Arc;

use mimir_storage::shipper::{BlockMeta, BlockStats, SourceType, ThanosMeta};
use mimir_storage::tsdb_blocks::indexcache::SeriesForRefArena;
use mimir_storage::tsdb_blocks::indexcache::{
    InMemoryIndexCache, InMemoryIndexCacheConfig, IndexCache,
};
use mimir_storegateway::bucket::{BucketBlock, ObjectBucketReader};
use mimir_storegateway::bucket_index_postings::{
    PostingsSelectionStrategy, WorstCaseFetchedDataStrategy,
};
use mimir_storegateway::bucket_index_reader::BucketIndexReader;
use mimir_storegateway::bucket_index_reader::IndexBytesHeaderReader;
use mimir_tsdb::index::IndexWriter;
use mimir_tsdb::matcher::MatchType;
use ulid::Ulid;

fn block_with_cache(series: usize) -> (BucketBlock, Arc<InMemoryIndexCache>) {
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
            labels: Default::default(),
            source: SourceType::Test,
            segment_files: vec!["000001".to_string()],
            ..Default::default()
        },
    }
}

fn bucket_with_index(index: Vec<u8>, id: Ulid) -> Arc<ObjectBucketReader> {
    let mut objects = HashMap::new();
    objects.insert(format!("{id}/index"), index);
    Arc::new(ObjectBucketReader::new(objects))
}

fn test_index(series: usize) -> Vec<u8> {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join(mimir_tsdb::index::INDEX_FILENAME);
    let mut writer = IndexWriter::new(&path).unwrap();
    let mut labels = Vec::new();
    for i in 0..series {
        labels.push(mimir_tsdb::labels::Labels::from_pairs([
            ("__name__", "metric"),
            ("instance", &format!("i-{i}")),
            ("job", &format!("job-{}", i % 7)),
        ]));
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

fn index_for(block: &BucketBlock) -> BucketIndexReader {
    let strategy: Arc<dyn PostingsSelectionStrategy> = Arc::new(WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    });
    block.index_reader(strategy)
}

#[test]
fn arena_preload_matches_map_for_hits_misses_and_decoded_series() {
    let (block, cache) = block_with_cache(500);
    let index = index_for(&block);
    let (refs, _) = index
        .expanded_postings_with_pending(&[mimir_tsdb::matcher::LabelMatcher::new(
            MatchType::Equal,
            "job",
            "job-3",
        )
        .unwrap()])
        .unwrap();
    assert!(!refs.is_empty());

    let from_arena = index
        .preload_series_entries_arena_with_cancel(&refs, &|| false)
        .unwrap();
    let from_map = index.preload_series_entries(&refs).unwrap();
    assert_eq!(from_arena.len(), from_map.len());
    for id in &refs {
        assert_eq!(
            from_arena.get(*id),
            Some(from_map[id].as_slice()),
            "id {id}"
        );
    }
    let mut cursor = 0;
    for id in &refs {
        assert_eq!(
            from_arena.get_sorted(*id, &mut cursor),
            Some(from_map[id].as_slice()),
            "sorted merge mismatch at {id}"
        );
    }

    let decoded_arena = index
        .series_batch_from_entries_arena(&refs, &from_arena)
        .unwrap();
    let decoded_map = {
        let mut arena = SeriesForRefArena::new();
        for (id, value) in from_map.clone() {
            arena.push(id, &value);
        }
        arena.finish_last_wins();
        index
            .series_batch_from_entries_arena(&refs, &arena)
            .unwrap()
    };
    assert_eq!(decoded_arena, decoded_map);

    let (cached, missing) = cache.FetchMultiSeriesForRefs(&(), "user-1", block.meta.ulid, &refs);
    assert!(missing.is_empty());
    for id in &refs {
        assert_eq!(cached[id], from_arena.get(*id).unwrap().to_vec());
    }
}

#[test]
fn arena_preload_on_empty_ids_is_empty() {
    let (block, _) = block_with_cache(10);
    let index = index_for(&block);
    let arena = index
        .preload_series_entries_arena_with_cancel(&[], &|| false)
        .unwrap();
    assert!(arena.is_empty());
}
