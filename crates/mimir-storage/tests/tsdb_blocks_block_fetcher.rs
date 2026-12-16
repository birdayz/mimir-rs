//! Ports of Mimir pkg/storage/tsdb/block/fetcher_test.go.

use std::path::Path;
use std::time::Duration;

use mimir_storage::bucket::BucketClient;
use mimir_storage::shipper::{
    upload_block, BlockMeta, BlockMetaCompaction, BlockStats, ThanosMeta, META_FILENAME,
    TSDB_VERSION_1,
};
use mimir_storage::tsdb_blocks::block::fetcher::{self, MetaFetcher};
use mimir_storage::tsdb_blocks::block::index::{
    write_block, ChunkData, ChunkEncoding, ChunkMeta, SeriesEntry,
};
use prometheus::Registry;
use ulid::Ulid;

fn temp_bucket() -> (BucketClient, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let bucket = BucketClient::new_filesystem(dir.path()).expect("bucket");
    (bucket, dir)
}

fn create_test_block(parent: &Path, id: Ulid) -> (Ulid, std::path::PathBuf) {
    let dir = parent.join(id.to_string());
    let meta = BlockMeta {
        ulid: id,
        min_time: 0,
        max_time: 1000,
        stats: BlockStats {
            num_samples: 300,
            num_series: 3,
            ..Default::default()
        },
        compaction: BlockMetaCompaction {
            level: 1,
            sources: vec![id],
            ..Default::default()
        },
        version: TSDB_VERSION_1,
        out_of_order: false,
        thanos: ThanosMeta {
            version: 1,
            source: mimir_storage::shipper::SourceType::Test,
            ..Default::default()
        },
    };
    let mut series = vec![
        SeriesEntry {
            labels: vec![("__name__".into(), "series_1".into())],
            chunks: vec![ChunkMeta {
                ref_id: 0,
                min_time: 0,
                max_time: 999,
                chunk: ChunkData::for_test(ChunkEncoding::Xor, 100),
            }],
        },
        SeriesEntry {
            labels: vec![("__name__".into(), "series_2".into())],
            chunks: vec![ChunkMeta {
                ref_id: 0,
                min_time: 0,
                max_time: 999,
                chunk: ChunkData::for_test(ChunkEncoding::Xor, 100),
            }],
        },
        SeriesEntry {
            labels: vec![("__name__".into(), "series_3".into())],
            chunks: vec![ChunkMeta {
                ref_id: 0,
                min_time: 0,
                max_time: 999,
                chunk: ChunkData::for_test(ChunkEncoding::Xor, 100),
            }],
        },
    ];
    write_block(&dir, &meta, &mut series).expect("write block");
    (id, dir)
}

async fn upload_test_block(bucket: &BucketClient, dir: &Path) -> BlockMeta {
    upload_block(bucket, dir, None).await.expect("upload block")
}

async fn upload_mock_block(bucket: &BucketClient, id: Ulid) {
    let parent = tempfile::tempdir().expect("tempdir");
    let (_, dir) = create_test_block(parent.path(), id);
    upload_test_block(bucket, &dir).await;
}

fn metric_value(reg: &Registry, family: &str, labels: &[(&str, &str)]) -> f64 {
    for mf in reg.gather() {
        if mf.get_name() != family {
            continue;
        }
        for m in mf.get_metric() {
            if labels.iter().all(|(k, v)| {
                m.get_label()
                    .iter()
                    .any(|lp| lp.get_name() == *k && lp.get_value() == *v)
            }) {
                if mf.get_field_type() == prometheus::proto::MetricType::COUNTER {
                    return m.get_counter().get_value();
                }
                if mf.get_field_type() == prometheus::proto::MetricType::GAUGE {
                    return m.get_gauge().get_value();
                }
                if mf.get_field_type() == prometheus::proto::MetricType::HISTOGRAM {
                    return m.get_histogram().get_sample_count() as f64;
                }
            }
        }
    }
    0.0
}

fn synced(reg: &Registry, state: &str) -> f64 {
    metric_value(reg, "blocks_meta_synced", &[("state", state)])
}

fn bucket_op(reg: &Registry, operation: &str) -> f64 {
    metric_value(
        reg,
        "thanos_objstore_bucket_operations_total",
        &[("operation", operation)],
    )
}

// Upstream: pkg/storage/tsdb/block/fetcher_test.go::TestMetaFetcher_Fetch_ShouldReturnDiscoveredBlocksIncludingMarkedForDeletion
#[tokio::test]
async fn test_meta_fetcher_fetch_includes_marked_for_deletion() {
    let reg = Registry::new();
    let (bucket, _dir) = temp_bucket();
    let fetcher_dir = tempfile::tempdir().expect("tempdir");
    let f = MetaFetcher::new(
        bucket.clone(),
        10,
        fetcher_dir.path(),
        Some(&reg),
        vec![],
        Duration::ZERO,
    )
    .expect("fetcher");

    let (metas, partials) = f.fetch().await.expect("fetch");
    assert!(metas.is_empty());
    assert!(partials.is_empty());
    assert_eq!(1.0, metric_value(&reg, "blocks_meta_syncs_total", &[]));
    assert_eq!(
        0.0,
        metric_value(&reg, "blocks_meta_sync_failures_total", &[])
    );
    for state in [
        "corrupted-meta-json",
        "duplicate",
        "failed",
        "label-excluded",
        "loaded",
        "lookback-excluded",
        "marked-for-deletion",
        "marked-for-no-compact",
        "no-meta-json",
        "time-excluded",
    ] {
        assert_eq!(0.0, synced(&reg, state), "{state}");
    }

    let block1 = Ulid::from_parts(10_000, 1);
    let block2 = Ulid::from_parts(20_000, 2);
    upload_mock_block(&bucket, block1).await;
    upload_mock_block(&bucket, block2).await;
    bucket
        .delete(&format!("{block2}/{META_FILENAME}"))
        .await
        .expect("delete meta");

    let (metas, partials) = f.fetch().await.expect("fetch");
    assert_eq!(1, metas.len());
    assert!(metas.contains_key(&block1));
    assert_eq!(1, partials.len());
    assert!(partials.contains_key(&block2));
    assert_eq!(2.0, metric_value(&reg, "blocks_meta_syncs_total", &[]));
    assert_eq!(1.0, synced(&reg, "loaded"));
    assert_eq!(1.0, synced(&reg, "no-meta-json"));

    let block3 = Ulid::from_parts(30_000, 3);
    upload_mock_block(&bucket, block3).await;
    let mark = mimir_storage::shipper::DeletionMark {
        id: block3,
        version: mimir_storage::shipper::DELETION_MARK_VERSION_1,
        details: String::new(),
        deletion_time: 0,
    };
    let content = serde_json::to_vec(&mark).expect("mark");
    bucket
        .upload(&format!("{block3}/deletion-mark.json"), content.clone())
        .await
        .expect("upload mark");
    bucket
        .upload(&fetcher::deletion_mark_filepath(block3), content)
        .await
        .expect("upload global mark");

    let (metas, partials) = f.fetch().await.expect("fetch");
    assert_eq!(2, metas.len());
    assert!(metas.contains_key(&block1));
    assert!(metas.contains_key(&block3));
    assert_eq!(1, partials.len());
    assert!(partials.contains_key(&block2));
    assert_eq!(3.0, metric_value(&reg, "blocks_meta_syncs_total", &[]));
    assert_eq!(2.0, synced(&reg, "loaded"));
    assert_eq!(1.0, synced(&reg, "no-meta-json"));
}

// Upstream: pkg/storage/tsdb/block/fetcher_test.go::TestMetaFetcher_FetchWithoutMarkedForDeletion_ShouldReturnDiscoveredBlocksExcludingMarkedForDeletion
#[tokio::test]
async fn test_meta_fetcher_without_marked_for_deletion() {
    let reg = Registry::new();
    let (bucket, _dir) = temp_bucket();
    let fetcher_dir = tempfile::tempdir().expect("tempdir");
    let f = MetaFetcher::new(
        bucket.clone(),
        10,
        fetcher_dir.path(),
        Some(&reg),
        vec![],
        Duration::ZERO,
    )
    .expect("fetcher");

    let (metas, partials) = f.fetch_without_marked_for_deletion().await.expect("fetch");
    assert!(metas.is_empty());
    assert!(partials.is_empty());

    let block1 = Ulid::from_parts(10_000, 1);
    let block2 = Ulid::from_parts(20_000, 2);
    upload_mock_block(&bucket, block1).await;
    upload_mock_block(&bucket, block2).await;
    bucket
        .delete(&format!("{block2}/{META_FILENAME}"))
        .await
        .expect("delete meta");

    let (metas, partials) = f.fetch_without_marked_for_deletion().await.expect("fetch");
    assert_eq!(1, metas.len());
    assert!(metas.contains_key(&block1));
    assert_eq!(1, partials.len());
    assert!(partials.contains_key(&block2));
    assert_eq!(1.0, synced(&reg, "loaded"));
    assert_eq!(1.0, synced(&reg, "no-meta-json"));

    let block3 = Ulid::from_parts(30_000, 3);
    upload_mock_block(&bucket, block3).await;
    let mark = mimir_storage::shipper::DeletionMark {
        id: block3,
        version: mimir_storage::shipper::DELETION_MARK_VERSION_1,
        details: String::new(),
        deletion_time: 0,
    };
    let content = serde_json::to_vec(&mark).expect("mark");
    bucket
        .upload(&format!("{block3}/deletion-mark.json"), content.clone())
        .await
        .expect("mark");
    bucket
        .upload(&fetcher::deletion_mark_filepath(block3), content)
        .await
        .expect("global mark");

    let (metas, partials) = f.fetch_without_marked_for_deletion().await.expect("fetch");
    assert_eq!(1, metas.len());
    assert!(metas.contains_key(&block1));
    assert_eq!(1, partials.len());
    assert!(partials.contains_key(&block2));
    assert_eq!(3.0, metric_value(&reg, "blocks_meta_syncs_total", &[]));
    assert_eq!(1.0, synced(&reg, "loaded"));
    assert_eq!(1.0, synced(&reg, "marked-for-deletion"));
    assert_eq!(1.0, synced(&reg, "no-meta-json"));
}

// Upstream: pkg/storage/tsdb/block/fetcher_test.go::TestMetaFetcher_ShouldNotIssueAnyAPICallToObjectStorageIfAllBlockMetasAreCached
#[tokio::test]
async fn test_meta_fetcher_uses_disk_cache_without_storage_calls() {
    let fetcher_dir = tempfile::tempdir().expect("tempdir");
    let (bucket, _dir) = temp_bucket();
    let block1 = Ulid::from_parts(10_000, 1);
    let block2 = Ulid::from_parts(20_000, 2);
    upload_mock_block(&bucket, block1).await;
    upload_mock_block(&bucket, block2).await;

    let reg1 = Registry::new();
    let bkt1 = bucket.clone().with_metrics(&reg1, "test").expect("metrics");
    let f1 = MetaFetcher::new(bkt1, 10, fetcher_dir.path(), None, vec![], Duration::ZERO)
        .expect("fetcher");
    let (metas, _) = f1.fetch().await.expect("fetch");
    assert_eq!(2, metas.len());
    assert!(metas.contains_key(&block1));
    assert!(metas.contains_key(&block2));
    assert_eq!(2.0, bucket_op(&reg1, "get"));
    assert_eq!(1.0, bucket_op(&reg1, "iter"));

    let reg2 = Registry::new();
    let bkt2 = bucket.clone().with_metrics(&reg2, "test").expect("metrics");
    let f2 = MetaFetcher::new(bkt2, 10, fetcher_dir.path(), None, vec![], Duration::ZERO)
        .expect("fetcher");
    let (metas, _) = f2.fetch().await.expect("fetch");
    assert_eq!(2, metas.len());
    assert!(metas.contains_key(&block1));
    assert!(metas.contains_key(&block2));
    assert_eq!(0.0, bucket_op(&reg2, "get"));
    assert_eq!(1.0, bucket_op(&reg2, "iter"));
}

// Upstream: pkg/storage/tsdb/block/fetcher_test.go::TestMetaFetcher_Fetch_ShouldReturnDiscoveredBlocksWithinCompactorLookback
#[tokio::test]
async fn test_meta_fetcher_compactor_lookback() {
    let (bucket, _dir) = temp_bucket();
    let fetcher_dir = tempfile::tempdir().expect("tempdir");
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("time")
        .as_millis() as u64;
    let block1 = Ulid::from_parts(now - 1000, 1);
    let block2 = Ulid::from_parts(now - 900, 2);
    let block3 = Ulid::from_parts(now - 800, 3);
    upload_mock_block(&bucket, block1).await;
    upload_mock_block(&bucket, block2).await;
    upload_mock_block(&bucket, block3).await;
    bucket
        .delete(&format!("{block3}/{META_FILENAME}"))
        .await
        .expect("delete meta");

    let old = Ulid::from_parts(now - 336 * 3600 * 1000, 9);
    upload_mock_block(&bucket, old).await;

    let reg = Registry::new();
    let f = MetaFetcher::new(
        bucket.clone(),
        10,
        fetcher_dir.path(),
        Some(&reg),
        vec![],
        Duration::ZERO,
    )
    .expect("fetcher");
    let (metas, _) = f.fetch().await.expect("fetch");
    assert_eq!(3, metas.len());
    assert!(metas.contains_key(&block1));
    assert!(metas.contains_key(&block2));
    assert!(metas.contains_key(&old));
    assert_eq!(3.0, synced(&reg, "loaded"));
    assert_eq!(0.0, synced(&reg, "lookback-excluded"));

    let reg = Registry::new();
    let f = MetaFetcher::new(
        bucket.clone(),
        10,
        fetcher_dir.path(),
        Some(&reg),
        vec![],
        Duration::from_secs(168 * 3600),
    )
    .expect("fetcher");
    let (metas, partials) = f.fetch().await.expect("fetch");
    assert_eq!(2, metas.len());
    assert!(metas.contains_key(&block1));
    assert!(metas.contains_key(&block2));
    assert_eq!(1, partials.len());
    assert!(partials.contains_key(&block3));
    assert_eq!(2.0, synced(&reg, "loaded"));
    assert_eq!(1.0, synced(&reg, "lookback-excluded"));
    assert_eq!(1.0, synced(&reg, "no-meta-json"));

    let just_old = Ulid::from_parts(now - 15_000, 10);
    upload_mock_block(&bucket, just_old).await;
    let f = MetaFetcher::new(
        bucket.clone(),
        10,
        fetcher_dir.path(),
        None,
        vec![],
        Duration::from_secs(15),
    )
    .expect("fetcher");
    let (metas, _) = f.fetch().await.expect("fetch");
    assert!(!metas.contains_key(&just_old));

    let f = MetaFetcher::new(
        bucket.clone(),
        10,
        fetcher_dir.path(),
        None,
        vec![],
        Duration::from_secs(1000 * 3600),
    )
    .expect("fetcher");
    let (metas, _) = f.fetch().await.expect("fetch");
    assert!(metas.contains_key(&block1));
    assert!(metas.contains_key(&block2));
    assert!(metas.contains_key(&old));

    tokio::time::sleep(Duration::from_millis(5)).await;
    let f = MetaFetcher::new(
        bucket.clone(),
        10,
        fetcher_dir.path(),
        None,
        vec![],
        Duration::from_millis(1),
    )
    .expect("fetcher");
    let (metas, _) = f.fetch().await.expect("fetch");
    assert!(metas.is_empty());

    let future = Ulid::from_parts(now + 30_000, 11);
    upload_mock_block(&bucket, future).await;
    let f = MetaFetcher::new(bucket, 10, fetcher_dir.path(), None, vec![], Duration::ZERO)
        .expect("fetcher");
    let (metas, _) = f.fetch().await.expect("fetch");
    assert!(metas.contains_key(&future));
}

// Upstream: pkg/storage/tsdb/block/fetcher_test.go::TestMetaFetcher_CacheMetrics
#[tokio::test]
async fn test_meta_fetcher_cache_metrics() {
    let (bucket, _dir) = temp_bucket();
    let block = Ulid::from_parts(10_000, 1);
    upload_mock_block(&bucket, block).await;

    // First fetch hits object storage.
    {
        let reg = Registry::new();
        let f = MetaFetcher::new(
            bucket.clone(),
            10,
            tempfile::tempdir().expect("d").path(),
            Some(&reg),
            vec![],
            Duration::ZERO,
        )
        .expect("fetcher");
        let (metas, _) = f.fetch().await.expect("fetch");
        assert_eq!(1, metas.len());
        assert_eq!(1.0, metric_value(&reg, "blocks_meta_loads_total", &[]));
        assert_eq!(0.0, metric_value(&reg, "blocks_meta_cached_loads", &[]));
        assert_eq!(0.0, metric_value(&reg, "blocks_meta_disk_loads", &[]));
    }

    // Second fetch with the same fetcher hits the in-memory cache.
    {
        let reg = Registry::new();
        let f = MetaFetcher::new(
            bucket.clone(),
            10,
            tempfile::tempdir().expect("d").path(),
            Some(&reg),
            vec![],
            Duration::ZERO,
        )
        .expect("fetcher");
        f.fetch().await.expect("first");
        let (metas, _) = f.fetch().await.expect("second");
        assert_eq!(1, metas.len());
        assert_eq!(2.0, metric_value(&reg, "blocks_meta_loads_total", &[]));
        assert_eq!(1.0, metric_value(&reg, "blocks_meta_cached_loads", &[]));
        assert_eq!(0.0, metric_value(&reg, "blocks_meta_disk_loads", &[]));
    }

    // A new fetcher hits the disk cache.
    {
        let fetcher_dir = tempfile::tempdir().expect("d");
        let f1 = MetaFetcher::new(
            bucket.clone(),
            10,
            fetcher_dir.path(),
            None,
            vec![],
            Duration::ZERO,
        )
        .expect("fetcher");
        f1.fetch().await.expect("first");
        let reg = Registry::new();
        let f2 = MetaFetcher::new(
            bucket.clone(),
            10,
            fetcher_dir.path(),
            Some(&reg),
            vec![],
            Duration::ZERO,
        )
        .expect("fetcher");
        let (metas, _) = f2.fetch().await.expect("second");
        assert_eq!(1, metas.len());
        assert_eq!(1.0, metric_value(&reg, "blocks_meta_loads_total", &[]));
        assert_eq!(0.0, metric_value(&reg, "blocks_meta_cached_loads", &[]));
        assert_eq!(1.0, metric_value(&reg, "blocks_meta_disk_loads", &[]));
    }

    // No disk cache directory does not increment disk metrics.
    {
        let reg = Registry::new();
        let f = MetaFetcher::new(bucket.clone(), 10, "", Some(&reg), vec![], Duration::ZERO)
            .expect("fetcher");
        let (metas, _) = f.fetch().await.expect("fetch");
        assert_eq!(1, metas.len());
        assert_eq!(1.0, metric_value(&reg, "blocks_meta_loads_total", &[]));
        assert_eq!(0.0, metric_value(&reg, "blocks_meta_disk_loads", &[]));
    }
}

#[tokio::test]
async fn test_meta_fetcher_missing_meta_json_is_not_an_object_store_failure() {
    let dir = tempfile::tempdir().expect("tempdir");
    let cfg = mimir_config::BucketConfig {
        backend_cfg: mimir_config::StorageBackendConfig {
            backend: "filesystem".to_string(),
            filesystem: mimir_config::FilesystemConfig {
                dir: dir.path().to_string_lossy().into_owned(),
            },
            ..Default::default()
        },
        ..Default::default()
    };
    let bucket_reg = Registry::new();
    let bucket = BucketClient::new_client(&cfg, "compactor", Some(&bucket_reg)).expect("bucket");
    let fetcher_reg = Registry::new();
    let fetcher_dir = tempfile::tempdir().expect("tempdir");
    let f = MetaFetcher::new(
        bucket.clone(),
        4,
        fetcher_dir.path(),
        Some(&fetcher_reg),
        vec![],
        Duration::ZERO,
    )
    .expect("fetcher");

    let with_meta = Ulid::from_parts(10_000, 1);
    let without_meta = Ulid::from_parts(20_000, 2);
    upload_mock_block(&bucket, with_meta).await;
    upload_mock_block(&bucket, without_meta).await;
    bucket
        .delete(&format!("{without_meta}/{META_FILENAME}"))
        .await
        .expect("delete meta");

    let (metas, partials) = f.fetch().await.expect("fetch");
    assert_eq!(1, metas.len());
    assert_eq!(1, partials.len());
    assert_eq!(1.0, synced(&fetcher_reg, "no-meta-json"));
    assert_eq!(
        0.0,
        metric_value(
            &bucket_reg,
            "thanos_objstore_bucket_operation_failures_total",
            &[("operation", "get")],
        ),
        "a missing meta.json is an expected error"
    );
}
