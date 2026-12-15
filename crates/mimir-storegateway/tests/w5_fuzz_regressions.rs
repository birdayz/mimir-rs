//! Regression tests for bugs found by the w5 compactor / store-gateway differential fuzzer
//! (crates/mimir-conformance/tests/w5_fuzz_compactor_storegateway.rs).

use std::sync::Arc;
use std::time::Duration;

use mimir_proto::storepb::series_response::Result as SeriesResult;
use mimir_proto::storepb::{label_matcher, LabelMatcher, SeriesRequest};
use mimir_storage::shipper::{BlockMeta as ShipperBlockMeta, SourceType};
use mimir_storage::tsdb_blocks::bucketcache::{CachingBucket, CachingBucketConfig, MockRemoteCache};
use mimir_storage::tsdb_blocks::bucketindex::{write_index, Updater};
use mimir_storage::BucketClient;
use mimir_storegateway::bucket_stores::BucketStores;
use mimir_tsdb::block::BlockMetaCompaction;
use mimir_tsdb::chunkenc::EncodedChunk;
use mimir_tsdb::compact::{
    decode_chunk_samples, encode_samples_into_chunks, write_block_from_series, CompactionSeries, DecodedSample,
    SampleValue,
};
use mimir_tsdb::labels::Labels;

const TENANT: &str = "tenant-a";

/// Uploads one block with a single float series (10 samples) and publishes the bucket index.
async fn bucket_with_one_block() -> BucketClient {
    let bucket = BucketClient::new_in_memory("test");
    let user_bucket = bucket.for_user(TENANT);
    let stage = tempfile::tempdir().unwrap();
    let samples: Vec<DecodedSample> =
        (0..10).map(|i| DecodedSample { st: 0, t: 1_000 * i, value: SampleValue::Float(i as f64) }).collect();
    let series = CompactionSeries {
        labels: Labels::from_pairs([("__name__", "metric"), ("job", "api")]),
        chunks: encode_samples_into_chunks(&samples, 120).unwrap(),
        tombstones: Vec::new(),
    };
    let meta = write_block_from_series(
        stage.path(),
        0,
        10_000,
        vec![series],
        BlockMetaCompaction { level: 1, ..Default::default() },
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let dir = stage.path().join(meta.ulid.to_string());
    let mut shipped = ShipperBlockMeta::read_from_dir(&dir).unwrap();
    shipped.compaction.sources = vec![meta.ulid];
    shipped.thanos.source = SourceType::Receive;
    mimir_storage::shipper::upload_block(&user_bucket, &dir, Some(shipped)).await.unwrap();
    let (idx, partials) = Updater::new(&user_bucket, "", 1, 1).update_index(None).await.unwrap();
    assert!(partials.is_empty());
    assert_eq!(idx.blocks.len(), 1);
    write_index(&user_bucket, "", &idx).await.unwrap();
    bucket
}

fn all_series_request() -> SeriesRequest {
    SeriesRequest {
        min_time: i64::MIN,
        max_time: i64::MAX,
        matchers: vec![LabelMatcher {
            r#type: label_matcher::Type::LabelMatcher_RE as i32,
            name: "__name__".into(),
            value: ".+".into(),
        }],
        streaming_chunks_batch_size: 10,
        ..Default::default()
    }
}

fn sample_count(responses: Vec<mimir_proto::storepb::SeriesResponse>) -> usize {
    let mut samples = 0;
    for r in responses {
        if let Some(SeriesResult::StreamingChunks(batch)) = r.result {
            for series in batch.series {
                for chunk in series.chunks {
                    let encoding = match mimir_proto::storepb::chunk::Encoding::try_from(chunk.raw.r#type).unwrap() {
                        mimir_proto::storepb::chunk::Encoding::Chunk_XOR => mimir_tsdb::chunkenc::Encoding::Xor,
                        other => panic!("unexpected chunk encoding {other:?}"),
                    };
                    let chunk = EncodedChunk::from_bytes(encoding, chunk.raw.data.to_vec()).unwrap();
                    samples += decode_chunk_samples(&chunk).unwrap().len();
                }
            }
        }
    }
    samples
}

/// BucketStores syncs blocks on plain worker threads. The lazily loaded index-header reader
/// spawns its control loop on the ambient runtime; on a throw-away runtime the loop died with
/// it and every later query failed with "lazy reader is closed; this shouldn't happen".
#[test]
fn lazy_index_header_reader_survives_sync_and_query_from_plain_threads() {
    let setup = tokio::runtime::Runtime::new().unwrap();
    let bucket = setup.block_on(bucket_with_one_block());
    drop(setup);

    let sync_dir = tempfile::tempdir().unwrap();
    let mut cfg = mimir_config::BucketStoreConfig::default();
    cfg.index_header.lazy_loading_enabled = true;
    let stores = Arc::new(
        BucketStores::new(bucket)
            .try_with_bucket_store_config(cfg)
            .unwrap()
            .with_sync_dir(sync_dir.path().to_string_lossy().into_owned()),
    );
    stores.initial_sync().unwrap();

    // Query from several plain threads, none of which has a runtime context.
    let handles: Vec<_> = (0..4)
        .map(|_| {
            let stores = stores.clone();
            std::thread::spawn(move || stores.series(TENANT, &all_series_request()).unwrap())
        })
        .collect();
    for h in handles {
        assert_eq!(sample_count(h.join().unwrap()), 10);
    }
}

#[test]
fn bucket_index_is_read_through_the_metadata_cache() {
    let setup = tokio::runtime::Runtime::new().unwrap();
    let bucket = setup.block_on(bucket_with_one_block());

    let mock = MockRemoteCache::new();
    let cache: mimir_storage::tsdb_blocks::bucketcache::CacheHandle = Arc::new(mock.clone());
    let mut caching_cfg = CachingBucketConfig::new();
    caching_cfg.cache_get(
        "bucket-index",
        cache,
        mimir_storage::tsdb_blocks::caching_config::is_bucket_index_file,
        1024 * 1024,
        Duration::from_secs(300),
        Duration::ZERO,
        Duration::ZERO,
    );
    let caching = CachingBucket::new("store-gateway", "test", bucket.clone(), caching_cfg, &prometheus::Registry::new()).unwrap();

    let sync_dir = tempfile::tempdir().unwrap();
    let mut stores = BucketStores::new(bucket.clone())
        .try_with_bucket_store_config(mimir_config::BucketStoreConfig::default())
        .unwrap()
        .with_sync_dir(sync_dir.path().to_string_lossy().into_owned());
    stores.caching_bucket = Some(caching);
    stores.initial_sync().unwrap();

    assert!(
        mock.get_items().keys().any(|k| k.contains(":content:") && k.contains("bucket-index") && !k.ends_with(":lock")),
        "bucket index content was not cached: {:?}",
        mock.get_items().keys().collect::<Vec<_>>()
    );
    // Cache keys are tenant specific: another tenant's bucket index must never be served from them.
    assert!(
        mock.get_items().keys().all(|k| !k.contains("bucket-index") || k.contains(TENANT)),
        "bucket index cache key without the tenant: {:?}",
        mock.get_items().keys().collect::<Vec<_>>()
    );

    // The cached content keeps serving while the object is gone, as it does with Go's metadata cache.
    setup.block_on(bucket.for_user(TENANT).delete("bucket-index.json.gz")).unwrap();
    stores.sync_blocks().unwrap();
    let samples = sample_count(stores.series(TENANT, &all_series_request()).unwrap());
    assert_eq!(samples, 10);
}

#[test]
fn block_index_attributes_are_read_through_the_metadata_cache() {
    let setup = tokio::runtime::Runtime::new().unwrap();
    let (bucket, ulid) = setup.block_on(async {
        let bucket = bucket_with_one_block().await;
        let idx = mimir_storage::tsdb_blocks::bucketindex::read_index(&bucket.for_user(TENANT), "")
            .await
            .unwrap();
        (bucket, idx.blocks[0].id)
    });

    let mock = MockRemoteCache::new();
    let cache: mimir_storage::tsdb_blocks::bucketcache::CacheHandle = Arc::new(mock.clone());
    let mut caching_cfg = CachingBucketConfig::new();
    caching_cfg.cache_attributes(
        "block-index",
        cache,
        mimir_storage::tsdb_blocks::caching_config::is_block_index_file,
        Duration::from_secs(300),
    );
    let registry = prometheus::Registry::new();
    let caching = CachingBucket::new("store-gateway", "test", bucket.clone(), caching_cfg, &registry).unwrap();

    let sync_dir = tempfile::tempdir().unwrap();
    let mut stores = BucketStores::new(bucket.clone())
        .try_with_bucket_store_config(mimir_config::BucketStoreConfig::default())
        .unwrap()
        .with_sync_dir(sync_dir.path().to_string_lossy().into_owned());
    stores.caching_bucket = Some(caching);
    stores.initial_sync().unwrap();

    // Trigger lazy index-header load via a series query so stream_binary_reader calls bkt.attributes(".../index").
    let samples = sample_count(stores.series(TENANT, &all_series_request()).unwrap());
    assert_eq!(samples, 10);

    let mut attr_requests = 0.0;
    for mf in registry.gather() {
        if mf.get_name() == "thanos_store_bucket_cache_operation_requests_total" {
            for metric in mf.get_metric() {
                let mut config = "";
                let mut operation = "";
                for lp in metric.get_label() {
                    if lp.get_name() == "config" {
                        config = lp.get_value();
                    } else if lp.get_name() == "operation" {
                        operation = lp.get_value();
                    }
                }
                if config == "block-index" && operation == "attributes" {
                    attr_requests += metric.get_counter().get_value();
                }
            }
        }
    }
    assert!(
        attr_requests >= 1.0,
        "expected thanos_store_bucket_cache_operation_requests_total(config=block-index, operation=attributes) >= 1, got {attr_requests}"
    );
    let expected_attrs_key = mimir_storage::tsdb_blocks::bucketcache::new_cache_key_builder(
        "store-gateway",
        &format!("{TENANT}/{ulid}/index"),
    )
    .attributes();
    assert!(
        mock.get_items().contains_key(&expected_attrs_key),
        "expected exact tenant-scoped attributes key {expected_attrs_key}, got {:?}",
        mock.get_items().keys().collect::<Vec<_>>()
    );
}

#[test]
fn chunks_iter_cache_is_used_when_segment_files_is_empty() {
    use mimir_storage::tsdb_blocks::bucketcache::{
        new_cache_key_builder, IterCodec, IterOptions, RemoteCache, SnappyIterCodec,
    };

    let setup = tokio::runtime::Runtime::new().unwrap();
    let (bucket, ulid) = setup.block_on(async {
        let bucket = bucket_with_one_block().await;
        let user_bucket = bucket.for_user(TENANT);
        let idx = mimir_storage::tsdb_blocks::bucketindex::read_index(&user_bucket, "")
            .await
            .unwrap();
        let ulid = idx.blocks[0].id;
        // Strip segment_files from meta.json and bucket index so chunk discovery must list chunks/.
        let meta_path = format!("{ulid}/meta.json");
        let meta_bytes = user_bucket.download(&meta_path).await.unwrap();
        let mut meta_json: serde_json::Value = serde_json::from_slice(&meta_bytes).unwrap();
        if let Some(thanos) = meta_json.get_mut("thanos").and_then(|v| v.as_object_mut()) {
            thanos.remove("segment_files");
            thanos.remove("files");
        }
        user_bucket
            .upload(&meta_path, serde_json::to_vec(&meta_json).unwrap())
            .await
            .unwrap();
        // Add a nested object under chunks/sub/nested to verify non-recursive listing parity.
        user_bucket
            .upload(&format!("{ulid}/chunks/sub/nested"), b"ignored".to_vec())
            .await
            .unwrap();
        let (new_idx, _) = Updater::new(&user_bucket, "", 1, 1)
            .update_index(None)
            .await
            .unwrap();
        write_index(&user_bucket, "", &new_idx).await.unwrap();
        (bucket, ulid)
    });

    // 1. Compare immediate non-recursive chunks/ listing with cache disabled vs enabled:
    // neither must include the nested object chunks/sub/nested.
    let uncached_list = setup
        .block_on(bucket.for_user(TENANT).iter_dir(&format!("{ulid}/chunks")))
        .unwrap();
    assert!(
        uncached_list.iter().all(|p| !p.contains("sub/nested")),
        "uncached iter_dir must exclude nested entries, got {uncached_list:?}"
    );
    assert!(
        uncached_list.contains(&format!("{ulid}/chunks/000001")),
        "expected {ulid}/chunks/000001 in uncached listing, got {uncached_list:?}"
    );

    let mock_cold = MockRemoteCache::new();
    let mut caching_cfg_cold = CachingBucketConfig::new();
    caching_cfg_cold.cache_iter(
        "chunks-iter",
        Arc::new(mock_cold.clone()),
        mimir_storage::tsdb_blocks::caching_config::is_chunks_dir,
        Duration::from_secs(300),
        Arc::new(SnappyIterCodec::default()),
    );
    let reg_cold = prometheus::Registry::new();
    let caching_cold =
        CachingBucket::new("store-gateway", "test", bucket.clone(), caching_cfg_cold, &reg_cold)
            .unwrap();
    let cached_list = setup
        .block_on(caching_cold.for_user(TENANT).iter_dir(&format!("{ulid}/chunks")))
        .unwrap();
    assert_eq!(cached_list, uncached_list);

    // Also sync uncached BucketStores against the nested-entry block and verify query succeeds.
    let uncached_sync_dir = tempfile::tempdir().unwrap();
    let uncached_stores = BucketStores::new(bucket.clone())
        .try_with_bucket_store_config(mimir_config::BucketStoreConfig::default())
        .unwrap()
        .with_sync_dir(uncached_sync_dir.path().to_string_lossy().into_owned());
    uncached_stores.initial_sync().unwrap();
    assert_eq!(
        sample_count(uncached_stores.series(TENANT, &all_series_request()).unwrap()),
        10
    );

    // 2. Warm cache hit test: pre-seed the exact tenant/block chunks-iter cache key with
    // only the real chunk file while placing an extra decoy file in chunks/ in the backing bucket.
    // A warm hit must consume the seeded entry without overwriting it from the backing bucket.
    setup
        .block_on(
            bucket
                .for_user(TENANT)
                .upload(&format!("{ulid}/chunks/999999"), b"decoy".to_vec()),
        )
        .unwrap();

    let exact_chunks_iter_key =
        new_cache_key_builder("store-gateway", &format!("{TENANT}/{ulid}/chunks"))
            .iter(IterOptions::default());
    let seeded_entries = vec![format!("{TENANT}/{ulid}/chunks/000001")];
    let seeded_bytes = SnappyIterCodec::default().encode(&seeded_entries).unwrap();
    let mock_warm = MockRemoteCache::new();
    mock_warm.set_async(
        exact_chunks_iter_key.clone(),
        seeded_bytes.clone(),
        Duration::from_secs(300),
    );

    let mut caching_cfg_warm = CachingBucketConfig::new();
    caching_cfg_warm.cache_iter(
        "chunks-iter",
        Arc::new(mock_warm.clone()),
        mimir_storage::tsdb_blocks::caching_config::is_chunks_dir,
        Duration::from_secs(300),
        Arc::new(SnappyIterCodec::default()),
    );
    let registry = prometheus::Registry::new();
    let caching =
        CachingBucket::new("store-gateway", "test", bucket.clone(), caching_cfg_warm, &registry)
            .unwrap();

    let sync_dir = tempfile::tempdir().unwrap();
    let mut stores = BucketStores::new(bucket.clone())
        .try_with_bucket_store_config(mimir_config::BucketStoreConfig::default())
        .unwrap()
        .with_sync_dir(sync_dir.path().to_string_lossy().into_owned());
    stores.caching_bucket = Some(caching);
    stores.initial_sync().unwrap();

    let samples = sample_count(stores.series(TENANT, &all_series_request()).unwrap());
    assert_eq!(samples, 10);

    let mut iter_requests = 0.0;
    let mut iter_hits = 0.0;
    for mf in registry.gather() {
        for metric in mf.get_metric() {
            let mut config = "";
            let mut operation = "";
            for lp in metric.get_label() {
                if lp.get_name() == "config" {
                    config = lp.get_value();
                } else if lp.get_name() == "operation" {
                    operation = lp.get_value();
                }
            }
            if config == "chunks-iter" && operation == "iter" {
                if mf.get_name() == "thanos_store_bucket_cache_operation_requests_total" {
                    iter_requests += metric.get_counter().get_value();
                } else if mf.get_name() == "thanos_store_bucket_cache_operation_hits_total" {
                    iter_hits += metric.get_counter().get_value();
                }
            }
        }
    }
    assert!(
        iter_requests >= 1.0,
        "expected chunks-iter cache requests >= 1, got {iter_requests}"
    );
    assert!(
        iter_hits >= 1.0,
        "expected chunks-iter warm cache hit >= 1, got {iter_hits}"
    );
    // Verify cache entry was NOT overwritten by a backing bucket listing (decoy 999999 absent).
    let stored = mock_warm
        .get_items()
        .get(&exact_chunks_iter_key)
        .cloned()
        .expect("seeded chunks-iter key must remain present");
    assert_eq!(
        SnappyIterCodec::default().decode(&stored.data).unwrap(),
        seeded_entries
    );
}
