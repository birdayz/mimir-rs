#![allow(clippy::arc_with_non_send_sync, clippy::field_reassign_with_default)]
//! Regression tests for store-gateway conformance fixes (limits, gates, Series framing,
//! stats, caches and metrics labels) against pkg/storegateway in Mimir 3.2.5.

use std::sync::Arc;
use std::time::Duration;

use mimir_proto::storepb::series_response::Result as SeriesResult;
use mimir_proto::storepb::{LabelMatcher, LabelValuesRequest, LabelNamesRequest, SeriesRequest, SeriesResponse};
use mimir_storegateway::bucket_stores::{
    map_label_error, map_series_error, BucketStores, Gate, TimeoutGate, ERR_GATE_TIMEOUT,
};
use mimir_storegateway::gate_metrics::BlockingGate;
use mimir_storegateway::limiter::{new_chunks_limiter_factory, new_series_limiter_factory};
use prometheus::Encoder;
use prost::Message;
use ulid::Ulid;

#[path = "support/series_fixture.rs"]
mod series_fixture;
use series_fixture::store_with_series;

fn metric_matcher() -> Vec<LabelMatcher> {
    vec![LabelMatcher {
        name: "__name__".to_string(),
        value: "metric".to_string(),
        ..Default::default()
    }]
}

fn series_request(skip_chunks: bool, batch: u64) -> SeriesRequest {
    SeriesRequest {
        min_time: 0,
        max_time: 1000,
        matchers: metric_matcher(),
        skip_chunks,
        streaming_chunks_batch_size: batch,
        ..Default::default()
    }
}

#[derive(Debug, PartialEq)]
enum Frame {
    Hints,
    Series(usize, bool),
    Stats(u64),
    Estimate(u64),
    Chunks(Vec<u64>),
}

fn frames(responses: &[SeriesResponse]) -> Vec<Frame> {
    responses
        .iter()
        .map(|r| match r.result.as_ref().unwrap() {
            SeriesResult::ResponseHints(_) => Frame::Hints,
            SeriesResult::StreamingSeries(b) => Frame::Series(b.series.len(), b.is_end_of_series_stream),
            SeriesResult::Stats(s) => Frame::Stats(s.fetched_index_bytes),
            SeriesResult::StreamingChunksEstimate(e) => Frame::Estimate(e.estimated_chunk_count),
            SeriesResult::StreamingChunks(b) => {
                Frame::Chunks(b.series.iter().map(|s| s.series_index).collect())
            }
            other => panic!("unexpected frame {other:?}"),
        })
        .collect()
}

#[test]
// Go limiter.go: httpgrpc.Error(422, NewMaxSeriesHitLimitError(..)); bucket.go mapSeriesError keeps 422.
fn series_limit_is_http_422_with_go_message() {
    let mut store = store_with_series(3, 16);
    store.series_limiter_factory = new_series_limiter_factory(Arc::new(|| 1));
    let err = store.series(&series_request(true, 0)).unwrap_err();
    assert_eq!(
        "expand series set: rpc error: code = Code(422) desc = the query exceeded the maximum number of series (limit: 1 series) (err-mimir-max-series-per-query). Consider reducing the time range and/or number of series selected by the query. One way to reduce the number of selected series is to add more label matchers to the query. Otherwise, to adjust the related per-tenant limit, configure -querier.max-fetched-series-per-query, or contact your service administrator.",
        err
    );
    let status = map_series_error(&err);
    assert_ne!(tonic::Code::Unavailable, status.code());
    let rpc = mimir_proto::google_rpc::Status::decode(status.details()).unwrap();
    assert_eq!(422, rpc.code);
    assert_eq!(err, rpc.message);
    assert!(mimir_proto::grpcutilpb::extract_cortex_error_details(&status).is_none());

    let label_status = map_label_error(&format!("block x: {}", err.trim_start_matches("expand series set: ")));
    assert_eq!(tonic::Code::Internal, label_status.code());
}

#[test]
// Go charges the chunks limiter in the labels phase too (overlapMintMaxt refs), even for SkipChunks.
fn chunks_limit_applies_with_skip_chunks() {
    let mut store = store_with_series(3, 16);
    store.chunks_limiter_factory = new_chunks_limiter_factory(Arc::new(|| 2));
    let err = store.series(&series_request(true, 0)).unwrap_err();
    assert!(err.contains("Code(422)"), "{err}");
    assert!(err.contains("(limit: 2 chunks) (err-mimir-max-chunks-per-query)"), "{err}");
    assert!(err.contains("-querier.max-fetched-chunks-per-query"), "{err}");
}

#[test]
// Go BucketStore.LabelNames/LabelValues: status.Error(codes.InvalidArgument,
// errors.Wrap(err, "translate request labels matchers")).
fn label_request_matcher_errors_are_invalid_argument_with_go_prefix() {
    let store = store_with_series(3, 16);
    let mut matchers = metric_matcher();
    matchers[0].r#type = 42;
    let names = store
        .label_names(&LabelNamesRequest {
            start: 0,
            end: 1000,
            matchers: matchers.clone(),
            ..Default::default()
        })
        .unwrap_err();
    let values = store
        .label_values(&LabelValuesRequest {
            label: "i".to_string(),
            start: 0,
            end: 1000,
            matchers,
            ..Default::default()
        })
        .unwrap_err();
    for err in [names, values] {
        let status = map_label_error(&err);
        assert_eq!(tonic::Code::InvalidArgument, status.code());
        assert_eq!(
            "translate request labels matchers: unrecognized label matcher type 42",
            status.message()
        );
    }
}

#[test]
// Go blockLabelValues takes no series limiter; only LabelNames is limited.
fn label_values_ignores_series_limit_but_label_names_does_not() {
    let mut store = store_with_series(3, 16);
    store.series_limiter_factory = new_series_limiter_factory(Arc::new(|| 1));
    store.max_series_per_batch = 1;
    let values = store
        .label_values(&LabelValuesRequest {
            label: "i".to_string(),
            start: 0,
            end: 1000,
            matchers: metric_matcher(),
            ..Default::default()
        })
        .unwrap();
    assert_eq!(vec!["0000", "0001", "0002"], values.values);

    let err = store
        .label_names(&LabelNamesRequest {
            start: 0,
            end: 1000,
            matchers: metric_matcher(),
            ..Default::default()
        })
        .unwrap_err();
    assert!(err.starts_with("block "), "{err}");
    assert!(err.contains("err-mimir-max-series-per-query"), "{err}");
    assert_eq!(tonic::Code::Internal, map_label_error(&err).code());
}

#[test]
// Go sendStreamingSeriesLabelsAndStats: full batches, stats, then the remainder with IsEndOfSeriesStream.
fn series_framing_and_stats_match_go() {
    let store = store_with_series(3, 16);
    let responses = store.series(&series_request(true, 2)).unwrap();
    let got = frames(&responses);
    assert_eq!(Frame::Hints, got[0]);
    assert_eq!(Frame::Series(2, false), got[1]);
    let Frame::Stats(index_bytes) = got[2] else {
        panic!("expected stats, got {got:?}");
    };
    // postingsTouchedSizeSum + seriesProcessedSizeSum, not the chunk count (3).
    assert!(index_bytes > 3, "fetched_index_bytes={index_bytes}");
    assert_eq!(Frame::Series(1, true), got[3]);
    assert_eq!(4, got.len());
}

#[test]
// Go sendStreamingChunks: estimate before the first chunks, flush on batch size, per set and
// when the message exceeds targetQueryStreamBatchMessageSize.
fn streaming_chunks_batches_by_count_and_bytes() {
    let store = store_with_series(3, 64);
    let got = frames(&store.series(&series_request(false, 2)).unwrap());
    assert_eq!(
        vec![
            Frame::Hints,
            Frame::Series(2, false),
            got[2].clone_stats(),
            Frame::Series(1, true),
            Frame::Estimate(3),
            Frame::Chunks(vec![0, 1]),
            Frame::Chunks(vec![2]),
        ],
        got
    );

    let mut store = store_with_series(3, 64);
    store.streaming_chunks_batch_max_bytes = 10;
    let got = frames(&store.series(&series_request(false, 100)).unwrap());
    let chunk_frames: Vec<_> = got.iter().filter(|f| matches!(f, Frame::Chunks(_))).collect();
    assert_eq!(
        vec![&Frame::Chunks(vec![0]), &Frame::Chunks(vec![1]), &Frame::Chunks(vec![2])],
        chunk_frames
    );
}

impl Frame {
    fn clone_stats(&self) -> Frame {
        match self {
            Frame::Stats(v) => Frame::Stats(*v),
            other => panic!("expected stats, got {other:?}"),
        }
    }
}

#[test]
// Go fallbackStreamingBatchSize = 256.
fn zero_batch_size_falls_back_to_256() {
    let store = store_with_series(300, 8);
    let got = frames(&store.series(&series_request(true, 0)).unwrap());
    assert_eq!(Frame::Series(256, false), got[1]);
    assert_eq!(Frame::Series(44, true), got[3]);
}

#[test]
// Go timeoutGate: errGateTimeout once the queue timeout passes; mapSeriesError makes it
// Unavailable with ErrorDetails{INSTANCE_LIMIT} and the static error's message.
fn gate_timeout_is_unavailable_instance_limit() {
    let gate = TimeoutGate {
        delegate: BlockingGate::new(1),
        timeout: Duration::from_millis(50),
    };
    gate.start().unwrap();
    let started = std::time::Instant::now();
    assert_eq!(Err(ERR_GATE_TIMEOUT.to_string()), gate.start());
    assert!(started.elapsed() >= Duration::from_millis(50));
    gate.done();
    gate.start().unwrap();
    gate.done();

    let status = map_series_error(&format!("failed to wait for turn: {ERR_GATE_TIMEOUT}"));
    assert_eq!(tonic::Code::Unavailable, status.code());
    assert_eq!(ERR_GATE_TIMEOUT, status.message());
    let details = mimir_proto::grpcutilpb::extract_cortex_error_details(&status).unwrap();
    assert_eq!(mimir_proto::cortexpb::ErrorCause::InstanceLimit as i32, details.cause);
}

fn gather_text(registry: &prometheus::Registry) -> String {
    let mut buf = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&registry.gather(), &mut buf)
        .unwrap();
    String::from_utf8(buf).unwrap()
}

#[test]
// Go NewBucketStores: gates built from max_concurrent / max_concurrent_queue_timeout and
// registered under component="store-gateway".
fn query_gate_honours_config_and_component_label() {
    let registry = prometheus::Registry::new();
    let mut cfg = mimir_config::BucketStoreConfig::default();
    cfg.max_concurrent = 1;
    cfg.max_concurrent_queue_timeout = mimir_config::GoDuration::from_millis(30);
    let stores = BucketStores::with_registry(mimir_storage::BucketClient::new_in_memory("b"), Some(&registry))
        .try_with_bucket_store_config(cfg)
        .unwrap();
    stores.query_gate.start().unwrap();
    assert_eq!(Err(ERR_GATE_TIMEOUT.to_string()), stores.query_gate.start());
    stores.query_gate.done();

    let text = gather_text(&registry);
    assert!(
        text.contains(r#"cortex_bucket_stores_gate_queries_concurrent_max{component="store-gateway",gate="query"} 1"#),
        "{text}"
    );
    assert!(
        text.contains(r#"cortex_bucket_stores_gate_duration_seconds_count{component="store-gateway",gate="query",outcome="rejected_deadline_exceeded"} 1"#),
        "{text}"
    );
}

#[test]
// Go newGapBasedPartitioners wraps each partitioner with data_type, under component.
fn partitioner_metrics_carry_data_type_and_component() {
    let registry = prometheus::Registry::new();
    let _stores =
        BucketStores::with_registry(mimir_storage::BucketClient::new_in_memory("b"), Some(&registry));
    let text = gather_text(&registry);
    for data_type in ["chunks", "postings", "series"] {
        let line = format!(
            r#"cortex_bucket_store_partitioner_requested_ranges_total{{component="store-gateway",data_type="{data_type}"}} 0"#
        );
        assert!(text.contains(&line), "missing {line}\n{text}");
    }
    assert!(!text.contains("cortex_bucket_store_partitioner_requested_ranges_total 0"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// Go NewBucketStores: index-header lazy loads wait on the instrumented
// timeoutGate{gate="index_header"} and time out with errGateTimeout.
async fn lazy_loading_reader_gate_is_the_instrumented_index_header_gate() {
    let registry = prometheus::Registry::new();
    let mut cfg = mimir_config::BucketStoreConfig::default();
    cfg.index_header.lazy_loading_concurrency = 1;
    cfg.index_header.lazy_loading_concurrency_queue_timeout = mimir_config::GoDuration::from_millis(20);
    let stores = BucketStores::with_registry(mimir_storage::BucketClient::new_in_memory("b"), Some(&registry))
        .try_with_bucket_store_config(cfg)
        .unwrap();
    let gate = stores.lazy_loading_reader_gate.clone();
    let held = gate.acquire().await.unwrap();
    let text = gather_text(&registry);
    assert!(
        text.contains(r#"cortex_bucket_stores_gate_queries_in_flight{component="store-gateway",gate="index_header"} 1"#),
        "{text}"
    );
    assert!(matches!(
        gate.acquire().await.err(),
        Some(mimir_storage::indexheader::IndexHeaderError::GateTimeout)
    ));

    // A waiter that gives up must not leak its slot once the gate frees up.
    assert!(tokio::time::timeout(Duration::from_millis(1), gate.acquire()).await.is_err());
    drop(held);
    tokio::time::sleep(Duration::from_millis(50)).await;
    let again = gate.acquire().await.unwrap();
    drop(again);
    let text = gather_text(&registry);
    assert!(
        text.contains(r#"cortex_bucket_stores_gate_queries_in_flight{component="store-gateway",gate="index_header"} 0"#),
        "{text}"
    );
}

#[test]
// Go lazyLoadingGate is one gate shared by all tenants' reader pools.
fn lazy_loading_gate_is_shared_across_tenants() {
    let mut cfg = mimir_config::BucketStoreConfig::default();
    cfg.index_header.lazy_loading_concurrency = 1;
    cfg.index_header.lazy_loading_concurrency_queue_timeout = mimir_config::GoDuration::from_millis(20);
    let stores = BucketStores::new(mimir_storage::BucketClient::new_in_memory("b"))
        .try_with_bucket_store_config(cfg)
        .unwrap();
    let a = stores.lazy_loading_reader_gate.clone();
    let b = stores.lazy_loading_reader_gate.clone();
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    rt.block_on(async {
        let _held = a.acquire().await.unwrap();
        assert!(b.acquire().await.is_err());
    });
}

#[test]
// Go NewIndexCache: unsupported backends fail store-gateway construction.
fn unsupported_index_cache_backend_fails() {
    let mut cfg = mimir_config::BucketStoreConfig::default();
    cfg.index_cache.backend = "redis".to_string();
    let err = BucketStores::new(mimir_storage::BucketClient::new_in_memory("b"))
        .try_with_bucket_store_config(cfg)
        .err()
        .unwrap();
    assert!(err.contains("unsupported"), "{err}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// Go: memcached index/chunks caches are real memcached clients registered under thanos_*.
// The store-gateway must build them (or fail construction), never fall back to in-memory.
async fn memcached_caches_are_wired() {
    let registry = prometheus::Registry::new();
    let mut cfg = mimir_config::BucketStoreConfig::default();
    cfg.index_cache.backend = "memcached".to_string();
    cfg.index_cache.memcached.addresses = "127.0.0.1:1".to_string();
    cfg.chunks_cache.backend = "memcached".to_string();
    cfg.chunks_cache.memcached.addresses = "127.0.0.1:1".to_string();
    let stores = BucketStores::with_registry(mimir_storage::BucketClient::new_in_memory("b"), Some(&registry))
        .try_with_bucket_store_config(cfg)
        .unwrap();
    assert!(stores.caching_bucket.is_some());
    let text = gather_text(&registry);
    // dskit newMemcachedClient: WrapRegistererWithPrefix(cacheMetricNamePrefix = "cache_").
    for name in ["index-cache", "chunks-cache"] {
        assert!(
            text.contains(&format!(
                r#"thanos_cache_client_info{{backend="memcached",component="store-gateway",max_async_buffer_size="25000",max_async_concurrency="50",max_get_multi_batch_size="100",max_get_multi_concurrency="100",max_idle_connections="100",max_item_size="1048576",min_idle_connections_headroom_percentage="-1.000000.2",name="{name}",timeout="200ms"}} 1"#
            )),
            "{text}"
        );
    }
    assert!(text.contains("thanos_store_index_cache_requests_total"), "{text}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// Go streams Series messages as they are produced; errors surface in-stream as mapSeriesError.
async fn series_stream_streams_and_maps_errors() {
    use tokio_stream::StreamExt;
    let stores = BucketStores::new(mimir_storage::BucketClient::new_in_memory("b"));
    let mut store = store_with_series(3, 16);
    store.series_limiter_factory = new_series_limiter_factory(Arc::new(|| 1));
    stores.stores.write().insert("user-1".to_string(), Arc::new(store));

    let items: Vec<_> = stores
        .series_stream("user-1", series_request(true, 0))
        .collect()
        .await;
    assert_eq!(2, items.len(), "{items:?}");
    assert!(matches!(
        items[0].as_ref().unwrap().result,
        Some(SeriesResult::ResponseHints(_))
    ));
    let status = items[1].as_ref().unwrap_err();
    let rpc = mimir_proto::google_rpc::Status::decode(status.details()).unwrap();
    assert_eq!(422, rpc.code);

    let mut bad = series_request(true, 0);
    bad.matchers[0].r#type = 42;
    let items: Vec<_> = stores.series_stream("user-1", bad).collect().await;
    let status = items[0].as_ref().unwrap_err();
    assert_eq!(tonic::Code::InvalidArgument, status.code());
    assert_eq!("unrecognized label matcher type 42", status.message());

    stores.stores.write().insert("user-2".to_string(), Arc::new(store_with_series(3, 16)));
    let streamed: Vec<_> = stores
        .series_stream("user-2", series_request(false, 2))
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect();
    let direct = stores.get_store("user-2").unwrap().series(&series_request(false, 2)).unwrap();
    assert_eq!(frames(&direct), frames(&streamed));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
// Go BucketStores.Series returns nil for a tenant without a bucket store, before the
// store validates the request.
async fn series_stream_unknown_tenant_is_empty_without_validation() {
    use tokio_stream::StreamExt;
    let stores = BucketStores::new(mimir_storage::BucketClient::new_in_memory("b"));
    let mut bad = series_request(true, 0);
    bad.matchers[0].r#type = 42;
    let items: Vec<_> = stores.series_stream("nobody", bad).collect().await;
    assert!(items.is_empty(), "{items:?}");
}

#[test]
// Go BucketStore.InitialSync -> cleanUpUnownedBlocks: block dirs not in the block set are removed.
fn initial_sync_removes_unowned_block_dirs() {
    let tmp = tempfile::tempdir().unwrap();
    let mut store = store_with_series(1, 8);
    store.dir = tmp.path().to_string_lossy().into_owned();
    let owned = Ulid::from_parts(7, 7);
    let unowned = Ulid::from_parts(9, 9);
    std::fs::create_dir_all(tmp.path().join(owned.to_string())).unwrap();
    std::fs::create_dir_all(tmp.path().join(unowned.to_string())).unwrap();
    std::fs::create_dir_all(tmp.path().join("not-a-block")).unwrap();
    store.initial_sync().unwrap();
    assert!(tmp.path().join(owned.to_string()).exists());
    assert!(!tmp.path().join(unowned.to_string()).exists());
    assert!(tmp.path().join("not-a-block").exists());
}
