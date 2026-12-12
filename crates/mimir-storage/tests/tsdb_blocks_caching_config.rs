//! Upstream test ports for pkg/storage/tsdb/caching_config_test.go.

use mimir_config::GoDuration;
use mimir_storage::tsdb_blocks::bucketcache::{
    validate_config, CacheHandle, CachingBucketConfig, MockRemoteCache, OP_ATTRIBUTES, OP_EXISTS,
    OP_GET, OP_GET_RANGE, OP_ITER,
};
use mimir_storage::tsdb_blocks::caching_config::{
    configure_metadata_caching, is_block_index_file, is_bucket_index_file, is_meta_file,
    is_tenant_blocks_dir, is_tenants_dir, is_tsdb_chunk_file, new_store_caching_bucket,
    BlocksStorageConfig, MetadataCacheConfig, StoreCachingBucket, SUBRANGE_SIZE,
};
use mimir_storage::BucketClient;
use prometheus::Registry;
use std::sync::Arc;
use ulid::Ulid;

fn new_cache() -> (MockRemoteCache, CacheHandle) {
    let mock = MockRemoteCache::new();
    (mock.clone(), Arc::new(mock))
}

#[test]
fn test_is_tenant_dir() {
    // Upstream: pkg/storage/tsdb/caching_config_test.go::TestIsTenantDir
    assert!(!is_tenant_blocks_dir(""));
    assert!(is_tenant_blocks_dir("test"));
    assert!(is_tenant_blocks_dir("test/"));
    assert!(!is_tenant_blocks_dir("test/block"));
    assert!(!is_tenant_blocks_dir("test/block/chunks"));

    assert!(is_tenants_dir(""));
    assert!(!is_tenants_dir("test"));
}

#[test]
fn test_is_bucket_index_file() {
    // Upstream: pkg/storage/tsdb/caching_config_test.go::TestIsBucketIndexFile
    assert!(!is_bucket_index_file(""));
    assert!(!is_bucket_index_file("test"));
    assert!(!is_bucket_index_file("test/block"));
    assert!(!is_bucket_index_file("test/block/chunks"));
    assert!(is_bucket_index_file("test/bucket-index.json.gz"));
}

#[test]
fn test_is_block_index_file() {
    // Upstream: pkg/storage/tsdb/caching_config_test.go::TestIsBlockIndexFile
    let block_id = Ulid::from_parts(1, 0);
    assert!(!is_block_index_file(""));
    assert!(!is_block_index_file("/index"));
    assert!(!is_block_index_file("test/index"));
    assert!(!is_block_index_file("/test/index"));
    assert!(is_block_index_file(&format!("{block_id}/index")));
    assert!(is_block_index_file(&format!("/{block_id}/index")));
}

#[test]
fn test_object_matchers() {
    assert!(is_tsdb_chunk_file("tenant/block/chunks/000001"));
    assert!(!is_tsdb_chunk_file("tenant/block/chunks/abc"));
    assert!(!is_tsdb_chunk_file("chunks/000001"));
    assert!(is_meta_file("tenant/block/meta.json"));
    assert!(is_meta_file("tenant/block/deletion-mark.json"));
    assert!(is_meta_file("tenant/markers/tenant-deletion-mark.json"));
    assert!(!is_meta_file("tenant/block/index"));
}

#[tokio::test]
async fn test_metadata_caching_bucket_cache_keys_are_isolated_by_bucket_id() {
    // Upstream: pkg/storage/tsdb/caching_config_test.go::TestMetadataCachingBucket_CacheKeysAreIsolatedByBucketID
    const PATH: &str = "user-1/bucket-index.json.gz";
    let metadata_cfg = MetadataCacheConfig {
        bucket_index_content_ttl: GoDuration::from_secs(3600),
        bucket_index_max_size: 1024 * 1024,
        ..MetadataCacheConfig::default()
    };

    async fn make_bucket(
        bucket_id: &str,
        content: String,
        shared_cache: CacheHandle,
        metadata_cfg: &MetadataCacheConfig,
    ) -> mimir_storage::tsdb_blocks::bucketcache::CachingBucket {
        let bucket = BucketClient::new_in_memory("test");
        bucket.upload(PATH, content).await.unwrap();
        let mut cfg = CachingBucketConfig::new();
        configure_metadata_caching(&shared_cache, metadata_cfg, &mut cfg);
        mimir_storage::tsdb_blocks::bucketcache::CachingBucket::new(
            bucket_id,
            bucket_id,
            bucket,
            cfg,
            &Registry::new(),
        )
        .unwrap()
    }

    let (_, shared) = new_cache();
    let first = make_bucket(
        "blocks-rc-0",
        "compartment-0".to_string(),
        shared.clone(),
        &metadata_cfg,
    )
    .await;
    let second = make_bucket(
        "blocks-rc-1",
        "compartment-1".to_string(),
        shared.clone(),
        &metadata_cfg,
    )
    .await;
    assert_eq!("compartment-0", first.get(PATH).await.unwrap());
    assert_eq!("compartment-0", first.get(PATH).await.unwrap());
    assert_eq!("compartment-1", second.get(PATH).await.unwrap());

    let items = shared.get_multi(&[
        mimir_storage::tsdb_blocks::bucketcache::ContentKey("blocks-rc-0", PATH),
        mimir_storage::tsdb_blocks::bucketcache::ContentKey("blocks-rc-1", PATH),
    ]);
    assert_eq!(2, items.len());

    let (_, shared) = new_cache();
    let first = make_bucket(
        "",
        "compartment-0".to_string(),
        shared.clone(),
        &metadata_cfg,
    )
    .await;
    let second = make_bucket(
        "",
        "compartment-1".to_string(),
        shared.clone(),
        &metadata_cfg,
    )
    .await;
    assert_eq!("compartment-0", first.get(PATH).await.unwrap());
    assert_eq!("compartment-0", second.get(PATH).await.unwrap());
}

fn check_cache(
    cfg: &CachingBucketConfig,
    op: &str,
    config_name: &str,
    expected_cache: Option<&CacheHandle>,
    expected_attrs: Option<&CacheHandle>,
) {
    let result = validate_config(cfg, op, config_name, |cache, attrs| {
        if let Some(expected) = expected_cache {
            assert!(Arc::ptr_eq(cache, expected), "{op}/{config_name} op cache");
        }
        match expected_attrs {
            Some(expected) => {
                let attrs = attrs.expect("attributes cache");
                assert!(
                    Arc::ptr_eq(attrs, expected),
                    "{op}/{config_name} attrs cache"
                );
            }
            None => assert!(attrs.is_none()),
        }
        Ok(())
    });
    result.unwrap();
}

fn check_missing(cfg: &CachingBucketConfig, op: &str, config_name: &str) {
    let err = validate_config(cfg, op, config_name, |_, _| Ok(())).unwrap_err();
    assert_eq!("operation config not found", err.to_string());
}

#[test]
fn test_new_store_caching_bucket() {
    // Upstream: pkg/storage/tsdb/caching_config_test.go::Test_NewStoreCachingBucket
    const METADATA_CASES: &[(&str, &str)] = &[
        (OP_EXISTS, "metafile"),
        (OP_GET, "metafile"),
        (OP_ATTRIBUTES, "metafile"),
        (OP_ATTRIBUTES, "block-index"),
        (OP_GET, "bucket-index"),
        (OP_ITER, "tenants-iter"),
        (OP_ITER, "tenant-blocks-iter"),
        (OP_ITER, "chunks-iter"),
    ];
    const INDEX_HEADER_CASES: &[(&str, &str)] = &[(OP_GET_RANGE, "block-index-header")];
    const CHUNKS_CASES: &[(&str, &str)] = &[(OP_GET_RANGE, "chunks")];

    let validate_metadata = |cfg: &CachingBucketConfig, cache: Option<&CacheHandle>| {
        for (op, name) in METADATA_CASES {
            match cache {
                Some(cache) => check_cache(cfg, op, name, Some(cache), None),
                None => check_missing(cfg, op, name),
            }
        }
    };
    let validate_store = |cfg: &CachingBucketConfig,
                          cases: &[(&str, &str)],
                          op_cache: Option<&CacheHandle>,
                          attrs_cache: Option<&CacheHandle>| {
        for (op, name) in cases {
            match op_cache {
                Some(cache) => check_cache(cfg, op, name, Some(cache), attrs_cache),
                None => check_missing(cfg, op, name),
            }
        }
    };

    let cfg = BlocksStorageConfig::default();
    assert_eq!(SUBRANGE_SIZE, 16000);

    let bucket = BucketClient::new_in_memory("test");
    let mut cache_cfg = CachingBucketConfig::new();
    let result = new_store_caching_bucket(
        &mut cache_cfg,
        "",
        &cfg,
        None,
        None,
        None,
        bucket,
        &Registry::new(),
    )
    .unwrap();
    assert!(matches!(result, StoreCachingBucket::Plain(_)));

    let (_, metadata) = new_cache();
    let (_, index_header) = new_cache();
    let (_, chunks) = new_cache();
    let mut cache_cfg = CachingBucketConfig::new();
    let result = new_store_caching_bucket(
        &mut cache_cfg,
        "",
        &cfg,
        Some(metadata.clone()),
        Some(index_header.clone()),
        Some(chunks.clone()),
        BucketClient::new_in_memory("test"),
        &Registry::new(),
    )
    .unwrap();
    assert!(matches!(result, StoreCachingBucket::Caching(_)));
    validate_metadata(&cache_cfg, Some(&metadata));
    validate_store(
        &cache_cfg,
        INDEX_HEADER_CASES,
        Some(&index_header),
        Some(&metadata),
    );
    validate_store(&cache_cfg, CHUNKS_CASES, Some(&chunks), Some(&metadata));

    let (_, index_header) = new_cache();
    let (_, chunks) = new_cache();
    let mut cache_cfg = CachingBucketConfig::new();
    let result = new_store_caching_bucket(
        &mut cache_cfg,
        "",
        &cfg,
        None,
        Some(index_header.clone()),
        Some(chunks.clone()),
        BucketClient::new_in_memory("test"),
        &Registry::new(),
    )
    .unwrap();
    assert!(matches!(result, StoreCachingBucket::Caching(_)));
    validate_metadata(&cache_cfg, None);
    validate_store(
        &cache_cfg,
        INDEX_HEADER_CASES,
        Some(&index_header),
        Some(&index_header),
    );
    validate_store(&cache_cfg, CHUNKS_CASES, Some(&chunks), Some(&chunks));

    let (_, metadata) = new_cache();
    let (_, chunks) = new_cache();
    let mut cache_cfg = CachingBucketConfig::new();
    let result = new_store_caching_bucket(
        &mut cache_cfg,
        "",
        &cfg,
        Some(metadata.clone()),
        None,
        Some(chunks.clone()),
        BucketClient::new_in_memory("test"),
        &Registry::new(),
    )
    .unwrap();
    assert!(matches!(result, StoreCachingBucket::Caching(_)));
    validate_metadata(&cache_cfg, Some(&metadata));
    validate_store(&cache_cfg, INDEX_HEADER_CASES, None, None);
    validate_store(&cache_cfg, CHUNKS_CASES, Some(&chunks), Some(&metadata));

    let (_, metadata) = new_cache();
    let (_, index_header) = new_cache();
    let mut cache_cfg = CachingBucketConfig::new();
    let result = new_store_caching_bucket(
        &mut cache_cfg,
        "",
        &cfg,
        Some(metadata.clone()),
        Some(index_header.clone()),
        None,
        BucketClient::new_in_memory("test"),
        &Registry::new(),
    )
    .unwrap();
    assert!(matches!(result, StoreCachingBucket::Caching(_)));
    validate_metadata(&cache_cfg, Some(&metadata));
    validate_store(
        &cache_cfg,
        INDEX_HEADER_CASES,
        Some(&index_header),
        Some(&metadata),
    );
    validate_store(&cache_cfg, CHUNKS_CASES, None, None);
}

#[test]
fn test_cache_configs_defaults_and_validate() {
    use mimir_storage::tsdb_blocks::caching_config::{
        BackendConfig, ChunksCacheConfig, IndexHeaderCacheConfig, MemcachedClientConfig,
    };

    let metadata = MetadataCacheConfig::default();
    assert_eq!(
        mimir_config::GoDuration::from_secs(15 * 60),
        metadata.tenants_list_ttl
    );
    assert_eq!(
        mimir_config::GoDuration::from_secs(5 * 60),
        metadata.tenant_blocks_list_ttl
    );
    assert_eq!(
        mimir_config::GoDuration::from_secs(24 * 3600),
        metadata.chunks_list_ttl
    );
    assert_eq!(1024 * 1024, metadata.metafile_max_size);
    assert_eq!(1024 * 1024, metadata.bucket_index_max_size);
    assert!(metadata.validate().is_ok());

    let index = IndexHeaderCacheConfig::default();
    assert_eq!(10000, index.attributes_in_memory_max_items);
    assert_eq!(100000, index.subrange_in_memory_max_items);
    assert_eq!(3, index.max_get_range_requests);
    assert!(index.validate().is_ok());

    let chunks = ChunksCacheConfig::default();
    assert_eq!(50000, chunks.attributes_in_memory_max_items);
    assert_eq!(3, chunks.max_get_range_requests);
    assert!(chunks.validate().is_ok());

    let bad = BackendConfig {
        backend: "unknown".into(),
        memcached: MemcachedClientConfig::default(),
    };
    assert_eq!(
        "unsupported cache backend: unknown",
        bad.validate().unwrap_err().to_string()
    );
    let memcached = BackendConfig {
        backend: "memcached".into(),
        memcached: MemcachedClientConfig::default(),
    };
    assert_eq!(
        "no memcached addresses provided",
        memcached.validate().unwrap_err().to_string()
    );
}

#[test]
fn test_cache_config_flags_registration() {
    use mimir_config::FlagSet;
    use mimir_storage::tsdb_blocks::caching_config::{ChunksCacheConfig, IndexHeaderCacheConfig};

    #[derive(Default)]
    struct Config {
        metadata: MetadataCacheConfig,
        index_header: IndexHeaderCacheConfig,
        chunks: ChunksCacheConfig,
    }

    let cfg = Config::default();
    let mut flags: FlagSet<Config> = FlagSet::new();
    cfg.metadata.register_flags_with_prefix(
        "blocks-storage.bucket-store.metadata-cache.",
        &mut flags,
        |c| &c.metadata,
        |c| &mut c.metadata,
    );
    cfg.index_header.register_flags_with_prefix(
        "blocks-storage.bucket-store.index-header-cache.",
        &mut flags,
        |c| &c.index_header,
        |c| &mut c.index_header,
    );
    cfg.chunks.register_flags_with_prefix(
        "blocks-storage.bucket-store.chunks-cache.",
        &mut flags,
        |c| &c.chunks,
        |c| &mut c.chunks,
    );

    let names: Vec<String> = flags.flag_names().map(str::to_string).collect();
    assert!(names.contains(&"blocks-storage.bucket-store.metadata-cache.backend".to_string()));
    assert!(names
        .contains(&"blocks-storage.bucket-store.metadata-cache.memcached.addresses".to_string()));
    assert!(
        names.contains(&"blocks-storage.bucket-store.index-header-cache.subrange-ttl".to_string())
    );
    assert!(names.contains(
        &"blocks-storage.bucket-store.chunks-cache.attributes-in-memory-max-items".to_string()
    ));
    assert_eq!(
        "15m0s",
        flags
            .get_value(
                &cfg,
                "blocks-storage.bucket-store.metadata-cache.tenants-list-ttl"
            )
            .unwrap()
    );
    assert_eq!(
        "3",
        flags
            .get_value(
                &cfg,
                "blocks-storage.bucket-store.chunks-cache.max-get-range-requests"
            )
            .unwrap()
    );
}
