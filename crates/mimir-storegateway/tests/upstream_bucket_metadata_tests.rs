//! Ports of bucket_index_metadata_test.go.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use mimir_storage::tsdb_blocks::bucketindex::{
    write_index, Block, BlockDeletionMark, BlockDeletionMarks, Index, INDEX_VERSION_1,
};
use mimir_storage::BucketClient;
use mimir_storegateway::bucket_index_metadata::{
    BucketIndexBlockMetadataFetcher, BucketIndexBlockMetadataFetcherMetrics, BucketIndexLoader,
    CORRUPTED_BUCKET_INDEX, LOADED, MARKED_FOR_DELETION, NO_BUCKET_INDEX,
};
use mimir_storegateway::metadata_fetcher_filters::{IgnoreDeletionMarkFilter, MinTimeMetaFilter};

fn bucket_for_filter(bucket: &BucketClient) -> BucketClient {
    bucket.clone()
}

fn now_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

fn block(id: u8, min_time: i64) -> Block {
    Block {
        id: ulid::Ulid::from_bytes([id; 16]),
        min_time,
        ..Default::default()
    }
}

#[test]
// Upstream: pkg/storegateway/bucket_index_metadata_test.go::TestBucketIndexBlockMetadataFetcher_Fetch
fn test_bucket_index_block_metadata_fetcher_fetch() {
    let bucket = BucketClient::new_in_memory("test");
    let now = now_secs();
    let blocks = vec![
        block(1, now * 1000 - 7_200_000),
        block(2, now * 1000 - 7_200_000),
        block(3, now * 1000 - 7_200_000),
        block(4, now * 1000 - 1_800_000),
    ];
    let marks = BlockDeletionMarks(vec![
        BlockDeletionMark {
            id: blocks[0].id,
            deletion_time: now - 3600,
        },
        BlockDeletionMark {
            id: blocks[1].id,
            deletion_time: now - 3 * 3600,
        },
    ]);
    let idx = Index {
        version: INDEX_VERSION_1,
        blocks: mimir_storage::tsdb_blocks::bucketindex::Blocks(blocks.clone()),
        block_deletion_marks: marks,
        updated_at: now,
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime
        .block_on(write_index(&bucket, "user-1", &idx))
        .unwrap();

    let metrics = Arc::new(BucketIndexBlockMetadataFetcherMetrics::new(None));
    let loader = Arc::new(BucketIndexLoader::new("user-1", bucket.clone()));
    let fetcher = BucketIndexBlockMetadataFetcher::new(
        "user-1",
        loader,
        metrics.clone(),
        vec![
            Arc::new(IgnoreDeletionMarkFilter::new(
                bucket_for_filter(&bucket),
                std::time::Duration::from_secs(2 * 3600),
                1,
            )),
            Arc::new(MinTimeMetaFilter::new(std::time::Duration::from_secs(3600))),
        ],
    );
    let (metas, partials) = runtime.block_on(fetcher.fetch()).unwrap();
    assert!(partials.is_empty());
    assert_eq!(2, metas.len());
    assert!(metas.contains_key(&blocks[0].id));
    assert!(metas.contains_key(&blocks[2].id));
    assert_eq!(1, metrics.synced_value(MARKED_FOR_DELETION) as u64);
    assert_eq!(1, metrics.synced_value("min-time-excluded") as u64);
    assert_eq!(2, metrics.synced_value(LOADED) as u64);
    assert_eq!(1, metrics.syncs());
}

#[test]
// Upstream: pkg/storegateway/bucket_index_metadata_test.go::TestBucketIndexBlockMetadataFetcher_Fetch_NoBucketIndex
fn test_bucket_index_block_metadata_fetcher_fetch_no_bucket_index() {
    let bucket = BucketClient::new_in_memory("test");
    let metrics = Arc::new(BucketIndexBlockMetadataFetcherMetrics::new(None));
    let loader = Arc::new(BucketIndexLoader::new("user-1", bucket));
    let fetcher = BucketIndexBlockMetadataFetcher::new("user-1", loader, metrics.clone(), vec![]);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (metas, partials) = runtime.block_on(fetcher.fetch()).unwrap();
    assert!(metas.is_empty());
    assert!(partials.is_empty());
    assert_eq!(1, metrics.synced_value(NO_BUCKET_INDEX) as u64);
}

#[test]
// Upstream: pkg/storegateway/bucket_index_metadata_test.go::TestBucketIndexBlockMetadataFetcher_Fetch_CorruptedBucketIndex
fn test_bucket_index_block_metadata_fetcher_fetch_corrupted_bucket_index() {
    let bucket = BucketClient::new_in_memory("test");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime
        .block_on(bucket.upload("user-1/bucket-index.json.gz", "invalid}!"))
        .unwrap();
    let metrics = Arc::new(BucketIndexBlockMetadataFetcherMetrics::new(None));
    let loader = Arc::new(BucketIndexLoader::new("user-1", bucket));
    let fetcher = BucketIndexBlockMetadataFetcher::new("user-1", loader, metrics.clone(), vec![]);
    let (metas, partials) = runtime.block_on(fetcher.fetch()).unwrap();
    assert!(metas.is_empty());
    assert!(partials.is_empty());
    assert_eq!(1, metrics.synced_value(CORRUPTED_BUCKET_INDEX) as u64);
}

#[test]
// Upstream: pkg/storegateway/bucket_index_metadata_test.go::TestBucketIndexLoader
fn test_bucket_index_loader() {
    let bucket = BucketClient::new_in_memory("test");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let now = now_secs();
    let idx = Index {
        version: INDEX_VERSION_1,
        updated_at: now,
        ..Default::default()
    };
    runtime
        .block_on(write_index(&bucket, "user-1", &idx))
        .unwrap();
    let loader = BucketIndexLoader::new("user-1", bucket.clone());
    assert!(loader.index().is_none());
    assert_eq!(0, loader.bucket_index_updated_at());
    let got = runtime.block_on(loader.fetch_index()).unwrap();
    assert_eq!(now, got.updated_at);
    assert_eq!(Some(got.clone()), loader.index());
    assert_eq!(now, loader.bucket_index_updated_at());

    let idx2 = Index {
        version: INDEX_VERSION_1,
        updated_at: now + 3600,
        ..Default::default()
    };
    runtime
        .block_on(write_index(&bucket, "user-1", &idx2))
        .unwrap();
    let got2 = runtime.block_on(loader.fetch_index()).unwrap();
    assert_eq!(now + 3600, got2.updated_at);
    assert_eq!(Some(got2), loader.index());
    assert_eq!(now + 3600, loader.bucket_index_updated_at());
}
