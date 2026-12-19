use std::sync::Arc;

use mimir_storage::tsdb_blocks::bucketindex::{write_index, Index, INDEX_VERSION_1};
use mimir_storage::BucketClient;
use prometheus::core::Collector;

use super::*;

fn histogram_sample(store: &BucketStore) -> (u64, f64) {
    let families = store.metrics.bucket_index_version_diff_seconds.collect();
    let family = families
        .iter()
        .find(|family| family.get_name() == "cortex_bucket_store_bucket_index_version_diff_seconds")
        .expect("bucket index version diff metric family");
    let histogram = family.get_metric()[0].get_histogram();
    (histogram.get_sample_count(), histogram.get_sample_sum())
}

#[derive(Clone, Default)]
struct Capture(Arc<std::sync::Mutex<Vec<String>>>);

impl tracing::Subscriber for Capture {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }

    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        self.0.lock().unwrap().push(format!("{event:?}"));
    }

    fn enter(&self, _: &tracing::span::Id) {}

    fn exit(&self, _: &tracing::span::Id) {}
}

fn write_bucket_index(bucket: &BucketClient, updated_at: i64) {
    let index = Index {
        version: INDEX_VERSION_1,
        updated_at,
        ..Default::default()
    };
    let bucket = bucket.clone();
    crate::bucket::block_on_bucket(async move {
        write_index(&bucket, "user-1", &index)
            .await
            .map_err(|err| err.to_string())
    })
    .unwrap();
}

fn fetch_bucket_index(loader: &Arc<BucketIndexLoader>) {
    let loader = Arc::clone(loader);
    crate::bucket::block_on_bucket(async move { loader.fetch_index().await }).unwrap();
}

fn store_with_index_updated_at(
    updated_at: i64,
) -> (BucketStore, Arc<BucketIndexLoader>, BucketClient) {
    let bucket = BucketClient::new_in_memory("test");
    write_bucket_index(&bucket, updated_at);

    let loader = Arc::new(BucketIndexLoader::new("user-1", bucket.clone()));
    let mut store = BucketStore::new(
        "user-1",
        Arc::new(ObjectBucketReader::new(Default::default())),
        "/tmp/unused-w8-e0",
        Arc::new(BucketStoreMetrics::new(None)),
        Default::default(),
    );
    fetch_bucket_index(&loader);
    store.bucket_index_loader = Some(Arc::clone(&loader));
    (store, loader, bucket)
}

fn request_updated_at(updated_at: i64) -> Vec<String> {
    vec![updated_at.to_string()]
}

fn series_request() -> mimir_proto::storepb::SeriesRequest {
    mimir_proto::storepb::SeriesRequest {
        min_time: 0,
        max_time: 1,
        matchers: vec![mimir_proto::storepb::LabelMatcher {
            r#type: mimir_proto::storepb::label_matcher::Type::LabelMatcher_EQ as i32,
            name: "__name__".to_string(),
            value: "metric".to_string(),
        }],
        ..Default::default()
    }
}

#[test]
fn series_records_bucket_index_version_diff() {
    let (store, _loader, _bucket) = store_with_index_updated_at(130);
    let request = series_request();
    store
        .series_with_sink_cancelable_and_metadata(
            &request,
            &mut |_| Ok(()),
            &|| false,
            &request_updated_at(100),
        )
        .unwrap();
    assert_eq!((1, 30.0), histogram_sample(&store));
}

#[test]
fn label_names_records_bucket_index_version_diff() {
    let (store, _loader, _bucket) = store_with_index_updated_at(130);
    store
        .label_names_with_metadata(
            &mimir_proto::storepb::LabelNamesRequest::default(),
            &request_updated_at(100),
        )
        .unwrap();
    assert_eq!((1, 30.0), histogram_sample(&store));
}

#[test]
fn label_values_records_bucket_index_version_diff() {
    let (store, _loader, _bucket) = store_with_index_updated_at(130);
    store
        .label_values_with_metadata(
            &mimir_proto::storepb::LabelValuesRequest {
                label: "__name__".to_string(),
                ..Default::default()
            },
            &request_updated_at(100),
        )
        .unwrap();
    assert_eq!((1, 30.0), histogram_sample(&store));
}

#[test]
fn bucket_index_updated_at_is_read_when_the_guard_drops() {
    let (store, loader, bucket) = store_with_index_updated_at(130);
    let request_updated_at = request_updated_at(100);
    {
        let _guard = store.bucket_index_version_diff_guard(&request_updated_at);
        write_bucket_index(&bucket, 260);
        fetch_bucket_index(&loader);
    }
    assert_eq!((1, 160.0), histogram_sample(&store));
}

#[test]
fn series_observes_bucket_index_refreshed_during_the_request() {
    let (store, loader, bucket) = store_with_index_updated_at(130);
    let request = series_request();
    let mut refreshed = false;
    store
        .series_with_sink_cancelable_and_metadata(
            &request,
            &mut |_| {
                if !refreshed {
                    refreshed = true;
                    write_bucket_index(&bucket, 250);
                    fetch_bucket_index(&loader);
                }
                Ok(())
            },
            &|| false,
            &request_updated_at(100),
        )
        .unwrap();
    assert_eq!((1, 150.0), histogram_sample(&store));
}

#[test]
fn malformed_bucket_index_updated_at_warns_with_go_quoted_value() {
    let (store, _loader, _bucket) = store_with_index_updated_at(130);
    let capture = Capture::default();
    let value = "é\u{2028}";
    tracing::subscriber::with_default(capture.clone(), || {
        store.record_bucket_index_version_diff(&[value.to_string()]);
    });
    assert_eq!((0, 0.0), histogram_sample(&store));

    let expected = "parse bucket index updated at value \"é\\u2028\": strconv.ParseInt: parsing \"é\\u2028\": invalid syntax";
    let err =
        crate::bucket_stores::get_bucket_index_updated_at_from_grpc_context(&[value.to_string()])
            .unwrap_err();
    assert_eq!(expected, err);

    let logs = capture.0.lock().unwrap().join("\n");
    assert!(
        logs.contains("can't get bucket index versions (updated_at) from request"),
        "{logs}"
    );
    assert!(logs.contains(expected), "{logs}");
}

#[test]
fn non_positive_request_updated_at_does_not_observe() {
    for updated_at in [0, -5] {
        let (store, _loader, _bucket) = store_with_index_updated_at(130);
        let values = request_updated_at(updated_at);
        store
            .label_names_with_metadata(&mimir_proto::storepb::LabelNamesRequest::default(), &values)
            .unwrap();
        store
            .label_values_with_metadata(
                &mimir_proto::storepb::LabelValuesRequest::default(),
                &values,
            )
            .unwrap();
        store
            .series_with_sink_cancelable_and_metadata(
                &series_request(),
                &mut |_| Ok(()),
                &|| false,
                &values,
            )
            .unwrap();
        assert_eq!((0, 0.0), histogram_sample(&store));
    }
}
