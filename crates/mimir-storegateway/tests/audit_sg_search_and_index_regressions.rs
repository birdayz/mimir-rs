#![allow(clippy::arc_with_non_send_sync, clippy::field_reassign_with_default)]
//! Regression tests for SearchLabelNames/SearchLabelValues request matchers and series
//! limiter, and for typed bucket index error classification in the metadata fetcher.

mod common;

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use common::{
    bucket_with_tenants, eq_matcher, run, stage_block, store_from_staged,
    store_from_staged_with_cache, SeriesSpec,
};
use mimir_proto::storepb::{
    label_matcher, search_filter::FuzzAlg, LabelMatcher, SearchFilter, SearchLabelNamesRequest,
    SearchLabelValuesRequest,
};
use mimir_storage::tsdb_blocks::bucketindex::{BucketIndexError, BucketIndexStore};
use mimir_storage::{BucketClient, ObjectAttributes};
use mimir_storegateway::bucket::{BucketClientReader, BucketStore};
use mimir_storegateway::bucket_index_metadata::{
    BucketIndexBlockMetadataFetcher, BucketIndexBlockMetadataFetcherMetrics, BucketIndexLoader,
    CORRUPTED_BUCKET_INDEX, NO_BUCKET_INDEX,
};
use mimir_storegateway::bucket_search::collect_search_names;
use mimir_storegateway::bucket_stores::{map_label_error, ERR_CONTEXT_CANCELED};
use mimir_storegateway::limiter::new_series_limiter_factory;
use mimir_tsdb::labels::Labels;
use parking_lot::Mutex;

const INDEX_OBJECT: &str = "bucket-index.json.gz";

fn search_store() -> (tempfile::TempDir, BucketStore) {
    let stage = tempfile::tempdir().unwrap();
    let samples = || common::float_samples(0..100, 10, 0.0);
    let series = vec![
        SeriesSpec {
            labels: Labels::from_pairs([
                ("__name__", "m"),
                ("apionly", "x"),
                ("job", "api"),
                ("pod", "api-1"),
            ]),
            samples: samples(),
        },
        SeriesSpec {
            labels: Labels::from_pairs([("__name__", "m"), ("job", "api"), ("pod", "api-2")]),
            samples: samples(),
        },
        SeriesSpec {
            labels: Labels::from_pairs([
                ("__name__", "m"),
                ("dbonly", "y"),
                ("job", "db"),
                ("pod", "db-1"),
            ]),
            samples: samples(),
        },
    ];
    let block = stage_block(stage.path(), 0, 1000, series, 120, 0);
    let store = store_from_staged("user-1", &[&block]);
    (stage, store)
}

fn names_request(matchers: Vec<LabelMatcher>) -> SearchLabelNamesRequest {
    SearchLabelNamesRequest {
        start: 0,
        end: 1000,
        matchers,
        ..Default::default()
    }
}

fn values_request(label: &str, matchers: Vec<LabelMatcher>) -> SearchLabelValuesRequest {
    SearchLabelValuesRequest {
        start: 0,
        end: 1000,
        label: label.to_string(),
        matchers,
        ..Default::default()
    }
}

fn bad_matchers() -> Vec<Vec<LabelMatcher>> {
    vec![
        vec![LabelMatcher {
            r#type: 99,
            name: "job".to_string(),
            value: "api".to_string(),
        }],
        vec![LabelMatcher {
            r#type: label_matcher::Type::LabelMatcher_RE as i32,
            name: "job".to_string(),
            value: "(".to_string(),
        }],
    ]
}

#[test]
fn search_label_values_filters_by_request_matchers() {
    let (_stage, store) = search_store();
    let batches = store
        .search_label_values(&values_request("pod", vec![eq_matcher("job", "api")]))
        .unwrap();
    assert_eq!(vec!["api-1", "api-2"], collect_search_names(&batches));

    let batches = store
        .search_label_values(&values_request("pod", Vec::new()))
        .unwrap();
    assert_eq!(
        vec!["api-1", "api-2", "db-1"],
        collect_search_names(&batches)
    );
}

#[test]
fn search_label_names_filters_by_request_matchers() {
    let (_stage, store) = search_store();
    let batches = store
        .search_label_names(&names_request(vec![eq_matcher("job", "api")]))
        .unwrap();
    assert_eq!(
        vec!["__name__", "apionly", "job", "pod"],
        collect_search_names(&batches)
    );
}

#[test]
fn search_label_names_charges_series_limiter() {
    let (_stage, mut store) = search_store();
    store.series_limiter_factory = new_series_limiter_factory(Arc::new(|| 1));
    let err = store
        .search_label_names(&names_request(vec![eq_matcher("job", "api")]))
        .unwrap_err();
    assert!(err.contains("Code(422)"), "{err}");
    assert!(err.contains("(limit: 1 series)"), "{err}");
    assert!(
        store
            .metrics
            .queries_dropped
            .with_label_values(&["series"])
            .get()
            >= 1.0,
        "{err}"
    );
}

#[test]
fn search_requests_reject_invalid_matchers_as_invalid_argument() {
    let (_stage, store) = search_store();
    for matchers in bad_matchers() {
        let err = store
            .search_label_names(&names_request(matchers.clone()))
            .unwrap_err();
        assert_eq!(
            tonic::Code::InvalidArgument,
            map_label_error(&err).code(),
            "{err}"
        );
        let err = store
            .search_label_values(&values_request("pod", matchers))
            .unwrap_err();
        assert_eq!(
            tonic::Code::InvalidArgument,
            map_label_error(&err).code(),
            "{err}"
        );
    }
}

fn invalid_filters() -> Vec<(SearchFilter, &'static str)> {
    let base = SearchFilter {
        fuzz_alg: FuzzAlg::FUZZ_ALG_SUBSEQUENCE as i32,
        ..Default::default()
    };
    vec![
        (
            SearchFilter {
                fuzz_threshold: 101,
                ..base.clone()
            },
            "fuzz threshold 101 out of [0,100]",
        ),
        (
            SearchFilter {
                fuzz_threshold: -1,
                ..base.clone()
            },
            "fuzz threshold -1 out of [0,100]",
        ),
        (
            SearchFilter {
                terms: vec!["api".to_string(), String::new()],
                ..base
            },
            "search term 1 is empty",
        ),
        (
            SearchFilter {
                fuzz_alg: 42,
                ..Default::default()
            },
            "unknown fuzz algorithm 42",
        ),
    ]
}

#[test]
fn search_requests_reject_invalid_filters_with_and_without_candidate_blocks() {
    let (_stage, store) = search_store();
    for (filter, message) in invalid_filters() {
        for (start, end) in [(0, 1000), (5000, 6000)] {
            let mut names = names_request(vec![eq_matcher("job", "api")]);
            names.start = start;
            names.end = end;
            names.filter = Some(filter.clone());
            let err = store.search_label_names(&names).unwrap_err();
            let status = map_label_error(&err);
            assert_eq!(tonic::Code::InvalidArgument, status.code(), "{err}");
            assert_eq!(message, status.message());

            let mut values = values_request("pod", vec![eq_matcher("job", "api")]);
            values.start = start;
            values.end = end;
            values.filter = Some(filter.clone());
            let err = store.search_label_values(&values).unwrap_err();
            let status = map_label_error(&err);
            assert_eq!(tonic::Code::InvalidArgument, status.code(), "{err}");
            assert_eq!(message, status.message());
        }
    }
}

fn tilde_store() -> (tempfile::TempDir, BucketStore) {
    let stage = tempfile::tempdir().unwrap();
    let samples = || common::float_samples(0..100, 10, 0.0);
    let series = vec![
        SeriesSpec {
            labels: Labels::from_pairs([
                ("__name__", "m"),
                ("job", "api"),
                ("plainonly", "x"),
                ("pod", "plain-1"),
            ]),
            samples: samples(),
        },
        SeriesSpec {
            labels: Labels::from_pairs([
                ("__name__", "m"),
                ("job", "~api"),
                ("pod", "tilde-1"),
                ("tildeonly", "y"),
            ]),
            samples: samples(),
        },
    ];
    let block = stage_block(stage.path(), 0, 1000, series, 120, 0);
    let store = store_from_staged_with_cache(
        "user-1",
        &[&block],
        mimir_storegateway::bucket::new_in_memory_index_cache(),
    );
    (stage, store)
}

fn re_matcher(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher {
        r#type: label_matcher::Type::LabelMatcher_RE as i32,
        name: name.to_string(),
        value: value.to_string(),
    }
}

#[test]
fn search_label_values_cache_distinguishes_colliding_matcher_keys() {
    let (_stage, store) = tilde_store();
    for _ in 0..2 {
        let batches = store
            .search_label_values(&values_request("pod", vec![eq_matcher("job", "~api")]))
            .unwrap();
        assert_eq!(vec!["tilde-1"], collect_search_names(&batches));
        let batches = store
            .search_label_values(&values_request("pod", vec![re_matcher("job", "api")]))
            .unwrap();
        assert_eq!(vec!["plain-1"], collect_search_names(&batches));
    }
}

#[test]
fn search_label_names_cache_distinguishes_colliding_matcher_keys() {
    let (_stage, store) = tilde_store();
    for _ in 0..2 {
        let batches = store
            .search_label_names(&names_request(vec![eq_matcher("job", "~api")]))
            .unwrap();
        assert_eq!(
            vec!["__name__", "job", "pod", "tildeonly"],
            collect_search_names(&batches)
        );
        let batches = store
            .search_label_names(&names_request(vec![re_matcher("job", "api")]))
            .unwrap();
        assert_eq!(
            vec!["__name__", "job", "plainonly", "pod"],
            collect_search_names(&batches)
        );
    }
}

fn cancel_after(
    checks: usize,
) -> (
    Arc<std::sync::atomic::AtomicUsize>,
    impl Fn() -> bool + Sync,
) {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let seen = Arc::clone(&calls);
    (calls, move || {
        seen.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= checks
    })
}

#[test]
fn searches_stop_when_canceled_inside_a_block() {
    let (_stage, store) = search_store();
    for matchers in [
        vec![eq_matcher("job", "api")],
        vec![re_matcher("job", "a.*")],
    ] {
        let (calls, canceled) = cancel_after(2);
        let err = store
            .search_label_names_cancelable(&names_request(matchers.clone()), &canceled)
            .unwrap_err();
        assert!(err.contains(ERR_CONTEXT_CANCELED), "{err}");
        assert_eq!(tonic::Code::Cancelled, map_label_error(&err).code());
        assert!(calls.load(std::sync::atomic::Ordering::SeqCst) >= 3);

        let (calls, canceled) = cancel_after(2);
        let err = store
            .search_label_values_cancelable(&values_request("pod", matchers), &canceled)
            .unwrap_err();
        assert!(err.contains(ERR_CONTEXT_CANCELED), "{err}");
        assert!(calls.load(std::sync::atomic::Ordering::SeqCst) >= 3);
    }

    let batches = store
        .search_label_values_cancelable(
            &values_request("pod", vec![eq_matcher("job", "api")]),
            &|| false,
        )
        .unwrap();
    assert_eq!(vec!["api-1", "api-2"], collect_search_names(&batches));
}

struct ToggleStore {
    inner: Arc<dyn BucketIndexStore>,
    failure: Arc<Mutex<Option<BucketIndexError>>>,
}

#[async_trait]
impl BucketIndexStore for ToggleStore {
    async fn upload(&self, name: &str, data: Bytes) -> Result<(), BucketIndexError> {
        self.inner.upload(name, data).await
    }

    async fn download(&self, name: &str) -> Result<Bytes, BucketIndexError> {
        if name.ends_with(INDEX_OBJECT) {
            if let Some(err) = self.failure.lock().clone() {
                return Err(err);
            }
        }
        self.inner.download(name).await
    }

    async fn delete(&self, name: &str) -> Result<(), BucketIndexError> {
        self.inner.delete(name).await
    }

    async fn exists(&self, name: &str) -> Result<bool, BucketIndexError> {
        self.inner.exists(name).await
    }

    async fn iter_dir(&self, dir: &str) -> Result<Vec<String>, BucketIndexError> {
        self.inner.iter_dir(dir).await
    }

    async fn list_all(&self, prefix: &str) -> Result<Vec<String>, BucketIndexError> {
        self.inner.list_all(prefix).await
    }

    async fn attributes(&self, name: &str) -> Result<ObjectAttributes, BucketIndexError> {
        self.inner.attributes(name).await
    }

    fn for_user(&self, user_id: &str) -> Arc<dyn BucketIndexStore> {
        Arc::new(ToggleStore {
            inner: self.inner.for_user(user_id),
            failure: Arc::clone(&self.failure),
        })
    }
}

fn toggle_store(
    bucket: &BucketClient,
    failure: Option<BucketIndexError>,
) -> (
    Arc<dyn BucketIndexStore>,
    Arc<Mutex<Option<BucketIndexError>>>,
) {
    let failure = Arc::new(Mutex::new(failure));
    let inner: Arc<dyn BucketIndexStore> = Arc::new(bucket.clone());
    let store: Arc<dyn BucketIndexStore> = Arc::new(ToggleStore {
        inner,
        failure: Arc::clone(&failure),
    });
    (store, failure)
}

fn fetcher_for(
    store: Arc<dyn BucketIndexStore>,
) -> (
    BucketIndexBlockMetadataFetcher,
    Arc<BucketIndexBlockMetadataFetcherMetrics>,
) {
    let metrics = Arc::new(BucketIndexBlockMetadataFetcherMetrics::new(None));
    let loader = Arc::new(BucketIndexLoader::new("user-1", store));
    (
        BucketIndexBlockMetadataFetcher::new("user-1", loader, metrics.clone(), vec![]),
        metrics,
    )
}

#[test]
fn fetch_treats_untyped_errors_as_sync_failures() {
    for message in [
        "error sending request for url (https://s3/user-1/bucket-index.json.gz): 503 SlowDown",
        "gzip: invalid header",
        "bucket index corrupted",
        "object not found",
        "invalid json",
    ] {
        let bucket = BucketClient::new_in_memory("test");
        let (store, _) = toggle_store(&bucket, Some(BucketIndexError::Other(message.to_string())));
        let (fetcher, metrics) = fetcher_for(store);
        let err = run(fetcher.fetch()).unwrap_err();
        assert!(err.contains(message), "{err}");
        assert_eq!(1, metrics.sync_failures(), "{message}");
        assert_eq!(
            1.0,
            metrics.synced_value(mimir_storage::tsdb_blocks::block::fetcher::FAILED_META)
        );
        assert_eq!(0.0, metrics.synced_value(CORRUPTED_BUCKET_INDEX));
        assert_eq!(0.0, metrics.synced_value(NO_BUCKET_INDEX));
    }
}

#[test]
fn fetch_keeps_typed_not_found_and_corrupted_semantics() {
    let bucket = BucketClient::new_in_memory("test");
    let (store, _) = toggle_store(&bucket, None);
    let (fetcher, metrics) = fetcher_for(store);
    let (metas, partials) = run(fetcher.fetch()).unwrap();
    assert!(metas.is_empty() && partials.is_empty());
    assert_eq!(1.0, metrics.synced_value(NO_BUCKET_INDEX));
    assert_eq!(0.0, metrics.synced_value(CORRUPTED_BUCKET_INDEX));
    assert_eq!(0, metrics.sync_failures());

    let bucket = BucketClient::new_in_memory("test");
    run(bucket.upload("user-1/bucket-index.json.gz", "invalid}!")).unwrap();
    let (store, _) = toggle_store(&bucket, None);
    let (fetcher, metrics) = fetcher_for(store);
    let (metas, partials) = run(fetcher.fetch()).unwrap();
    assert!(metas.is_empty() && partials.is_empty());
    assert_eq!(1.0, metrics.synced_value(CORRUPTED_BUCKET_INDEX));
    assert_eq!(0.0, metrics.synced_value(NO_BUCKET_INDEX));
    assert_eq!(0, metrics.sync_failures());
}

#[test]
fn transient_bucket_index_error_keeps_loaded_blocks() {
    let stage = tempfile::tempdir().unwrap();
    let series = vec![SeriesSpec {
        labels: Labels::from_pairs([("__name__", "m"), ("job", "api")]),
        samples: common::float_samples(0..100, 10, 0.0),
    }];
    let block = stage_block(stage.path(), 0, 1000, series, 120, 0);
    let bucket = bucket_with_tenants(&[("user-1", &[&block])]);
    let (store, failure) = toggle_store(&bucket, None);
    let loader = Arc::new(BucketIndexLoader::new("user-1", store));
    let fetcher = BucketIndexBlockMetadataFetcher::new(
        "user-1",
        Arc::clone(&loader),
        Arc::new(BucketIndexBlockMetadataFetcherMetrics::new(None)),
        vec![],
    );

    let user_bucket = bucket.for_user("user-1");
    let sync_dir = tempfile::tempdir().unwrap();
    let dir = sync_dir.path().to_string_lossy().into_owned();
    let metrics = Arc::new(mimir_storegateway::bucket_store_metrics::BucketStoreMetrics::new(None));
    let mut cfg = mimir_storage::indexheader::Config::default();
    cfg.lazy_loading_enabled = false;
    let pool = mimir_storage::indexheader::ReaderPool::new(
        &cfg,
        mimir_storage::indexheader::LazyLoadingGate::noop(),
        Arc::clone(&metrics.index_header_reader_metrics),
    );
    let mut bucket_store = BucketStore::new(
        "user-1",
        Arc::new(BucketClientReader::new(user_bucket.clone())),
        dir.clone(),
        metrics,
        Default::default(),
    );
    bucket_store.index_header_cfg = cfg;
    bucket_store.attach_sync_machinery(user_bucket, Arc::new(fetcher), pool, loader);

    bucket_store.sync_blocks().unwrap();
    assert_eq!(1, bucket_store.block_set.len());
    let block_dir = sync_dir.path().join(block.id.to_string());
    assert!(block_dir.exists());

    *failure.lock() = Some(BucketIndexError::Other(
        "error sending request for url (https://s3/user-1/bucket-index.json.gz): 503 SlowDown"
            .to_string(),
    ));
    let err = bucket_store.sync_blocks().unwrap_err();
    assert!(err.contains("user-1/bucket-index.json.gz"), "{err}");
    assert_eq!(1, bucket_store.block_set.len());
    assert!(bucket_store.block_set.contains(block.id));
    assert!(block_dir.exists());
}
