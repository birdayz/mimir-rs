//! Regression tests for P0/P1/P2/A3 audit findings in mimir-querier.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_common::activitytracker::{ActivityTracker, ActivityTrackerConfig};
use mimir_config::limits::LimitError as ConfigLimitError;
use mimir_distributor::query::{CombinedQueryStreamResponse, QueryError as DistQueryError};
use mimir_promql::engine::storage::{
    ChunkIterator as PromqlChunkIterator, Sample as PromqlSample, SampleValueKind,
    Series as PromqlSeries, SeriesSet as PromqlSeriesSet,
};
use mimir_proto::client::compat::PromLabelMatcher;
use mimir_proto::client::streaming::{LimitError as StreamingLimitError, QueryMetrics};
use mimir_proto::compat::{
    CounterResetHint, PromFloatHistogram, PromHistogram, PromLabels, PromSpan,
};
use mimir_proto::cortexpb;
use mimir_proto::grpcutilpb;
use mimir_proto::httpgrpcpb::HttpResponse;
use mimir_querier::api::{
    consistency_extract, consistency_inject, context_with_read_consistency_level,
    format_go_duration, parse_go_duration, read_consistency_level_from_context,
    read_consistency_max_delay_from_context, ReadConsistencyContext,
    READ_CONSISTENCY_MAX_DELAY_HEADER, READ_CONSISTENCY_STRONG,
};
use mimir_querier::batch::{new_chunk_merge_iterator, ChunkSlice};
use mimir_querier::blocks_finder_bucket_index::{
    BucketIndexBlocksFinder, BucketIndexBlocksFinderConfig,
};
use mimir_querier::blocks_store_queryable::{
    should_retry, ChainedSeries, EmptySeriesSet, QueryError,
};
use mimir_querier::cardinality_analysis_handler::{
    active_series_accepts_framed, active_series_framed_response, active_series_response_json,
    decode_active_series_framed_labels,
};
use mimir_querier::dispatcher::RequestMetrics;
use mimir_querier::distributor_queryable::{
    Distributor, DistributorConfigProvider, DistributorExemplarQueryable, DistributorQueryable,
};
use mimir_querier::engine::{Config as EngineConfig, MimirQueryEngineConfig, QueryTracker};
use mimir_querier::error_translate_queryable::{
    translate_to_promql_api_error_typed, ErrorTranslateTypedQueryable, PromqlApiError,
    TypedQuerier, TypedQueryable,
};
use mimir_querier::labelaccess::queryable::LabelAccessQueryable;
use mimir_querier::labelaccess::{LabelPolicy, LabelPolicySet};
use mimir_querier::memory_tracking_queryable::{
    InnerQuerier, InnerQueryable, MemoryTrackingQueryable,
};
use mimir_querier::metadata_handler::{
    metadata_handler, MetadataResponse, MetadataSupplier, MetricMetadata as HandlerMetricMetadata,
};
use mimir_querier::multi_searcher::{
    clamp_search_hints_limit, metadata_for_metric, metric_type_name,
};
use mimir_querier::search_handler::{
    parse_search_request, parse_search_time_ms, render_search_success, HandlerSearchResult,
    SearchOrdering, SearchRequest,
};
use mimir_querier::stats::SafeStats;
use mimir_querier::tenantfederation::merge_queryable::{
    merge_distinct_string_slice_with_tenants, AddLabelsSeriesSet, FederatedMergeQueryable,
};
use mimir_storage::chunk::{
    new_for_encoding, ChunkError, EncodedChunk, Encoding, Iterator as ChunkIterator, SamplePair,
};
use mimir_storage::lazyquery::{
    Context, LabelHints, Querier, Queryable, SearchHints, SearchParams, SearchQuerier,
    SearchResult, SearchResultSet, SelectHints, VecSearchResultSet,
};
use mimir_storage::series::{Annotations, Labels, Series, SeriesIterator, SeriesSet, ValueType};
use mimir_storage::BucketClient;
use mimir_tsdb::chunkenc::{
    CounterResetHint as TsdbResetHint, FloatHistogram, Histogram, HistogramSpan,
    ValueType as TsdbValueType,
};
use mimir_tsdb::labels::Label;
use mimir_tsdb::matcher::{LabelMatcher as TsdbMatcher, MatchType};
use prometheus::Registry;

fn ctx_with_tenant(tenant: &str) -> Context {
    Context {
        tenant_id: Some(tenant.to_string()),
        ..Context::default()
    }
}

// --- P0-10 & P0-11: ChainedSeries histogram delta preservation + monotonic ordering ---

struct SingleHistSeries {
    labels: Labels,
    ts: i64,
    st: i64,
    hist: PromHistogram,
}

impl Series for SingleHistSeries {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }

    fn iterator(&self) -> Box<dyn SeriesIterator> {
        Box::new(SingleHistIter {
            ts: self.ts,
            st: self.st,
            hist: self.hist.clone(),
            done: false,
        })
    }
}

struct SingleHistIter {
    ts: i64,
    st: i64,
    hist: PromHistogram,
    done: bool,
}

impl SeriesIterator for SingleHistIter {
    fn next(&mut self) -> ValueType {
        if self.done {
            return ValueType::None;
        }
        self.done = true;
        ValueType::Histogram
    }

    fn seek(&mut self, t: i64) -> ValueType {
        if self.done || t > self.ts {
            self.done = true;
            return ValueType::None;
        }
        self.done = true;
        ValueType::Histogram
    }

    fn at(&self) -> (i64, f64) {
        (self.ts, f64::NAN)
    }

    fn at_histogram(&self) -> (i64, PromHistogram) {
        (self.ts, self.hist.clone())
    }

    fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
        (self.ts, PromFloatHistogram::default())
    }

    fn at_t(&self) -> i64 {
        self.ts
    }

    fn at_st(&self) -> i64 {
        self.st
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        None
    }
}

#[test]
fn p0_10_p0_11_chained_series_preserves_histogram_st_and_monotonic_seek() {
    let labels = Labels::from_pairs([("__name__", "req_dur")]);
    // Deltas [2, 3, -1] => counts [2, 5, 4]
    let hist = PromHistogram {
        counter_reset_hint: CounterResetHint::NotCounterReset as i32,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 1,
        count: 12,
        sum: 42.5,
        positive_spans: vec![PromSpan {
            offset: 0,
            length: 3,
        }],
        negative_spans: Vec::new(),
        positive_buckets: vec![2, 3, -1],
        negative_buckets: Vec::new(),
        custom_values: Vec::new(),
    };
    let s1: Arc<dyn Series> = Arc::new(SingleHistSeries {
        labels: labels.clone(),
        ts: 2000,
        st: 1500,
        hist: hist.clone(),
    });
    let s2: Arc<dyn Series> = Arc::new(SingleHistSeries {
        labels: labels.clone(),
        ts: 1000,
        st: 500,
        hist: hist.clone(),
    });
    let chained = ChainedSeries::new(labels, vec![s1, s2]);
    let mut it = chained.iterator();
    assert_eq!(it.next(), ValueType::Histogram);
    assert_eq!(it.at_t(), 1000);
    assert_eq!(it.at_st(), 500);
    let (ts, h) = it.at_histogram();
    assert_eq!(ts, 1000);
    assert_eq!(h.positive_buckets, vec![2, 3, -1]);
    let (_, fh) = it.at_float_histogram();
    assert_eq!(fh.positive_buckets, vec![2.0, 5.0, 4.0]);

    // Seek backwards must stay at current monotonic sample (1000), not rewind.
    assert_eq!(it.seek(500), ValueType::Histogram);
    assert_eq!(it.at_t(), 1000);

    // Advance to 2000.
    assert_eq!(it.seek(1500), ValueType::Histogram);
    assert_eq!(it.at_t(), 2000);
    assert_eq!(it.at_st(), 1500);
    assert_eq!(it.next(), ValueType::None);
}

// --- P0-12 & P0-13: batch merge iterator propagates errors & resets counter hint ---

#[derive(Debug)]
struct FailingChunk;

#[derive(Debug)]
struct FailingChunkIter;

impl ChunkIterator for FailingChunkIter {
    fn scan(&mut self) -> TsdbValueType {
        TsdbValueType::None
    }
    fn find_at_or_after(&mut self, _timestamp: i64) -> TsdbValueType {
        TsdbValueType::None
    }
    fn value(&self) -> SamplePair {
        SamplePair {
            timestamp: 0,
            value: 0.0,
        }
    }
    fn at_histogram(&mut self) -> (i64, Histogram) {
        (0, Histogram::default())
    }
    fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
        (0, FloatHistogram::default())
    }
    fn timestamp(&self) -> i64 {
        0
    }
    fn at_st(&self) -> i64 {
        0
    }
    fn batch(&mut self, _size: usize, _vt: TsdbValueType) -> mimir_storage::chunk::Batch {
        mimir_storage::chunk::Batch::default()
    }
    fn err(&self) -> Option<ChunkError> {
        Some(ChunkError::Iterator("corrupt chunk payload".into()))
    }
}

impl EncodedChunk for FailingChunk {
    fn add(&mut self, _sample: SamplePair) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
        Ok(None)
    }
    fn add_histogram(
        &mut self,
        _timestamp: i64,
        _histogram: &Histogram,
    ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
        Ok(None)
    }
    fn add_float_histogram(
        &mut self,
        _timestamp: i64,
        _histogram: &FloatHistogram,
    ) -> Result<Option<Box<dyn EncodedChunk>>, ChunkError> {
        Ok(None)
    }
    fn new_iterator(&self, _reuse: Option<Box<dyn ChunkIterator>>) -> Box<dyn ChunkIterator> {
        Box::new(FailingChunkIter)
    }
    fn marshal(&self) -> Result<Vec<u8>, ChunkError> {
        Ok(Vec::new())
    }
    fn unmarshal_from_buf(&mut self, _buf: &[u8]) -> Result<(), ChunkError> {
        Ok(())
    }
    fn encoding(&self) -> Encoding {
        Encoding::PrometheusXorChunk
    }
    fn len(&self) -> usize {
        0
    }
    fn as_bytes(&self) -> &[u8] {
        &[]
    }
    fn clone_box(&self) -> Box<dyn EncodedChunk> {
        Box::new(FailingChunk)
    }
}

#[test]
fn p0_13_batch_merge_iterator_propagates_err_and_resets_histogram_hint_across_chunks() {
    let bad_chunk = ChunkSlice::new(100, 200, Arc::new(FailingChunk) as Arc<dyn EncodedChunk>);
    let mut it = new_chunk_merge_iterator(Labels::from_pairs([("__name__", "m")]), &[bad_chunk]);
    assert_eq!(it.next(), ValueType::None);
    assert!(
        it.err()
            .map(|e| e.to_string())
            .unwrap_or_default()
            .contains("corrupt chunk payload"),
        "expected iterator error propagation, got {:?}",
        it.err()
    );

    let make_hist_chunk = |t: i64, hint: TsdbResetHint| {
        let mut data = new_for_encoding(Encoding::PrometheusHistogramChunk).unwrap();
        let h = Histogram {
            counter_reset_hint: hint,
            count: 5,
            sum: 10.0,
            zero_threshold: 0.001,
            positive_spans: vec![HistogramSpan {
                offset: 0,
                length: 1,
            }],
            positive_buckets: vec![2],
            ..Default::default()
        };
        data.add_histogram(t, &h).unwrap();
        ChunkSlice::new(t, t, data)
    };
    let c1 = make_hist_chunk(1000, TsdbResetHint::NotCounterReset);
    let c2 = make_hist_chunk(2000, TsdbResetHint::NotCounterReset);
    let mut it = new_chunk_merge_iterator(Labels::from_pairs([("__name__", "h")]), &[c1, c2]);
    assert_eq!(it.next(), ValueType::Histogram);
    assert_eq!(it.at_t(), 1000);

    assert_eq!(it.next(), ValueType::Histogram);
    assert_eq!(it.at_t(), 2000);
    assert_eq!(
        it.at_histogram().1.counter_reset_hint,
        CounterResetHint::UnknownCounterReset as i32
    );
    // Monotonic seek backwards must not rewind past 2000.
    assert_eq!(it.seek(500), ValueType::Histogram);
    assert_eq!(it.at_t(), 2000);
    assert_eq!(it.next(), ValueType::None);
}

// --- P0-14: ErrorTranslateTypedQueryable + typed error classification ---

#[test]
fn p0_14_error_translate_typed_queryable_classifies_without_thread_local() {
    struct FailTypedQueryable(Arc<dyn std::error::Error + Send + Sync>);
    impl TypedQueryable for FailTypedQueryable {
        fn querier(
            &self,
            _mint: i64,
            _maxt: i64,
        ) -> Result<Box<dyn TypedQuerier>, Arc<dyn std::error::Error + Send + Sync>> {
            Err(Arc::clone(&self.0))
        }
    }

    let limit_err: Arc<dyn std::error::Error + Send + Sync> =
        Arc::new(ConfigLimitError("max series per query exceeded".into()));
    let q = ErrorTranslateTypedQueryable::new(Arc::new(FailTypedQueryable(limit_err)));
    let err = q.querier(0, 100).err().expect("expected translated error");
    assert_eq!(err.error_type(), "execution");
    assert_eq!(err.status_code(), 422);

    let http_422 = mimir_proto::grpcutilpb::status_with_http_response(
        &mimir_proto::httpgrpcpb::HttpResponse {
            code: 422,
            ..Default::default()
        },
        "bad query",
    );
    assert_eq!(
        PromqlApiError::from_typed(&translate_to_promql_api_error_typed(
            mimir_storage::series::StorageError::new(http_422)
        ))
        .error_type(),
        "execution"
    );
    assert!(matches!(
        PromqlApiError::from_typed(&translate_to_promql_api_error_typed(
            mimir_storage::series::StorageError::new(mimir_common::errors::ContextError::Canceled)
        )),
        PromqlApiError::QueryCanceled(_)
    ));
    assert_eq!(
        PromqlApiError::from_typed(&translate_to_promql_api_error_typed(
            mimir_storage::series::StorageError::new(ConfigLimitError(
                "the query exceeded the maximum number of chunks".into()
            ))
        ))
        .error_type(),
        "execution"
    );
    assert!(matches!(
        PromqlApiError::from_typed(&translate_to_promql_api_error_typed(
            mimir_storage::series::StorageError::msg("internal store-gateway unavailable")
        )),
        PromqlApiError::Storage(_)
    ));
}

// --- P0-15 & P1-18: active_series JSON object + framed round-trip + float q= ---

#[test]
fn p0_15_p1_18_active_series_json_objects_and_q_weights() {
    let series = vec![
        Labels::from_pairs([("__name__", "up"), ("env", "prod")]),
        Labels::from_pairs([("__name__", "http_requests_total"), ("code", "200")]),
    ];
    let json = active_series_response_json(&series);
    let parsed: serde_json::Value = serde_json::from_str(&json).expect("valid JSON");
    assert_eq!(parsed["data"][0]["__name__"], "up");
    assert_eq!(parsed["data"][0]["env"], "prod");
    assert_eq!(parsed["data"][1]["code"], "200");

    let framed = active_series_framed_response(&series).expect("framed encode");
    let decoded = decode_active_series_framed_labels(&framed).expect("framed decode");
    assert_eq!(decoded.len(), 2);
    assert_eq!(decoded[0].get("__name__").map(String::as_str), Some("up"));
    assert_eq!(decoded[0].get("env").map(String::as_str), Some("prod"));

    assert!(active_series_accepts_framed(
        "application/vnd.mimir.active-series-framed;q=0.5"
    ));
    assert!(!active_series_accepts_framed(
        "application/vnd.mimir.active-series-framed;q=0"
    ));
    assert!(!active_series_accepts_framed(
        "application/vnd.mimir.active-series-framed;q=0.0"
    ));
    assert!(active_series_accepts_framed(
        "application/json;q=0.8, application/vnd.mimir.active-series-framed;q=0.9"
    ));
}

// --- P0-16: should_retry decodes grpcutilpb status details and rejects 422 ---

#[test]
fn p0_16_should_retry_decodes_httpgrpc_status_and_uses_go_fallthrough() {
    let err_422 = grpcutilpb::status_with_http_response(
        &HttpResponse {
            code: 422,
            ..Default::default()
        },
        "unprocessable query",
    );
    assert!(!should_retry(&err_422));

    let err_500 = grpcutilpb::status_with_http_response(
        &HttpResponse {
            code: 500,
            ..Default::default()
        },
        "transient store failure",
    );
    assert!(should_retry(&err_500));

    // Go has no special LimitError branch: an opaque error without a status retries.
    let limit_err = StreamingLimitError("max chunks per query".into());
    assert!(should_retry(&limit_err));

    // Go's shouldRetry has no LimitError branch: only context errors and status 422
    // are non-retryable. Receive paths return limiter errors directly instead.
    let q_limit = QueryError::limit("limit hit");
    assert!(should_retry(&q_limit));

    let q_canceled = QueryError::canceled("canceled");
    assert!(!should_retry(&q_canceled));
}

// --- P0-17 & P2-10: search time parsing, empty value JSON, metadata gating ---

#[test]
fn p0_17_p2_10_search_time_and_json_rendering() {
    assert_eq!(
        parse_search_time_ms("1700000000.5").unwrap(),
        1_700_000_000_500
    );
    assert_eq!(
        parse_search_time_ms("2024-01-02T03:04:05.250Z").unwrap(),
        1_704_164_645_250
    );

    let mut params = BTreeMap::new();
    params.insert("start".into(), vec!["1700000000.25".into()]);
    params.insert("end".into(), vec!["1700000001.75".into()]);
    let req = parse_search_request(&params, false, 10_000_000_000).expect("parse search request");
    assert_eq!(req.start_ms, 1_700_000_000_250);
    assert_eq!(req.end_ms, 1_700_000_001_750);

    let rows = vec![HandlerSearchResult {
        value: String::new(),
        score: 1.0,
        metric_type: "counter".into(),
        help: "help text".into(),
        unit: "seconds".into(),
    }];
    let make_req = |include_metadata: bool| SearchRequest {
        terms: Vec::new(),
        case_sensitive: false,
        fuzz_alg: 0,
        fuzz_threshold: 0,
        order_by: SearchOrdering::ValueAsc,
        limit: 0,
        batch_size: 100,
        include_score: false,
        include_metadata,
        label_name: "env".into(),
        matchers: Vec::new(),
        hints_limit: 0,
        start_ms: 0,
        end_ms: 1000,
    };
    let resp_no_meta = render_search_success(&make_req(false), &rows, &[], None);
    assert!(
        resp_no_meta.body.contains("\"value\":\"\""),
        "body: {}",
        resp_no_meta.body
    );
    assert!(
        !resp_no_meta.body.contains("help text"),
        "body: {}",
        resp_no_meta.body
    );

    let resp_with_meta = render_search_success(&make_req(true), &rows, &[], None);
    assert!(
        resp_with_meta.body.contains("help text"),
        "body: {}",
        resp_with_meta.body
    );
}

// --- P0-18 & P1-24: DistributorQueryable rejects invalid regex matchers & exposes exemplars ---

struct StubDistributor {
    exemplar_called: Arc<AtomicBool>,
}

impl Distributor for StubDistributor {
    fn query_stream(
        &self,
        _ctx: &Context,
        _query_metrics: &QueryMetrics,
        _from: i64,
        _to: i64,
        _matchers: &[PromLabelMatcher],
    ) -> Result<CombinedQueryStreamResponse, DistQueryError> {
        Ok(CombinedQueryStreamResponse {
            streaming_series: Vec::new(),
            stream_readers: Vec::new(),
        })
    }

    fn metrics_for_label_matchers(
        &self,
        _ctx: &Context,
        _from: i64,
        _through: i64,
        _hints: Option<&SelectHints>,
        _matchers: &[PromLabelMatcher],
    ) -> Result<Vec<PromLabels>, DistQueryError> {
        Ok(Vec::new())
    }

    fn label_values(
        &self,
        _ctx: &Context,
        _from: i64,
        _to: i64,
        _label_name: &str,
        _hints: Option<&LabelHints>,
        _matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, DistQueryError> {
        Ok(Vec::new())
    }

    fn label_names(
        &self,
        _ctx: &Context,
        _from: i64,
        _to: i64,
        _hints: Option<&LabelHints>,
        _matchers: &[PromLabelMatcher],
    ) -> Result<Vec<String>, DistQueryError> {
        Ok(Vec::new())
    }

    fn query_exemplars(
        &self,
        _ctx: &Context,
        _from: i64,
        _to: i64,
        _matchers: &[Vec<PromLabelMatcher>],
    ) -> Result<Vec<mimir_querier::labelaccess::QueryResult>, DistQueryError> {
        self.exemplar_called.store(true, Ordering::SeqCst);
        Ok(Vec::new())
    }
}

struct StubDistCfg;
impl DistributorConfigProvider for StubDistCfg {
    fn query_ingesters_within(&self, _user_id: &str) -> Duration {
        Duration::ZERO
    }
}

#[test]
fn p0_18_p1_24_distributor_rejects_bad_regex_and_delegates_exemplars() {
    let called = Arc::new(AtomicBool::new(false));
    let dq = DistributorQueryable::new(
        StubDistributor {
            exemplar_called: Arc::clone(&called),
        },
        Arc::new(StubDistCfg),
        Arc::new(QueryMetrics::new(None)),
        Arc::new(SafeStats::default()),
    );
    let querier = dq.querier(0, 1000).unwrap();

    let mut bad = TsdbMatcher::new(MatchType::Equal, "job", "ok").unwrap();
    bad.match_type = MatchType::RegexMatch;
    bad.value = "[unclosed".to_string();

    let ctx = ctx_with_tenant("t1");
    let set = querier.select(&ctx, false, None, &[bad]);
    assert!(
        set.err().is_some(),
        "expected invalid regex matcher to return SeriesSet error"
    );

    let ex_q = DistributorExemplarQueryable::new(Arc::new(StubDistributor {
        exemplar_called: Arc::clone(&called),
    }));
    let ex_querier = ex_q.exemplar_querier(ctx);
    let valid = TsdbMatcher::new(MatchType::Equal, "__name__", "up").unwrap();
    let res = ex_querier.select(0, 1000, &[vec![valid]]);
    assert!(res.is_ok());
    assert!(called.load(Ordering::SeqCst));
}

// --- P1-15: EngineConfig max_concurrent < 4 + MimirQueryEngineConfig + QueryTracker ---

#[test]
fn p1_15_engine_config_and_activity_tracker() {
    let cfg = EngineConfig {
        max_concurrent: 1,
        ..EngineConfig::default()
    };
    assert!(cfg.validate().is_ok());
    assert_eq!(cfg.effective_max_concurrent(), 4);

    let bad_mqe = MimirQueryEngineConfig {
        enable_common_subexpression_elimination: false,
        enable_subset_selector_elimination: true,
        ..MimirQueryEngineConfig::default()
    };
    assert!(bad_mqe.validate().is_err());

    let dir = tempfile::tempdir().unwrap();
    let act_cfg = ActivityTrackerConfig {
        filepath: dir.path().join("activity.log"),
        max_entries: 16,
    };
    let act = Arc::new(ActivityTracker::new(act_cfg, None).unwrap().unwrap());
    let qt = QueryTracker::with_activity_tracker(Arc::clone(&act));
    let id = qt.insert("sum(up)");
    assert_eq!(qt.active_count(), 1);
    qt.delete(id);
    assert_eq!(qt.active_count(), 0);
}

// --- P1-16: Dispatcher nodes_per_query_evaluation_request native histogram ---

#[test]
fn p1_16_dispatcher_nodes_histogram_uses_go_native_buckets() {
    let reg = Registry::new();
    let metrics = RequestMetrics::new(Some(&reg));
    metrics
        .nodes_per_query_evaluation_request
        .as_ref()
        .unwrap()
        .observe(5.0);
    let families = reg.gather();
    let fam = families
        .iter()
        .find(|f| f.get_name() == "cortex_querier_nodes_per_query_evaluation_request")
        .expect("nodes histogram registered");
    let histogram = fam.get_metric()[0].get_histogram();
    // Go sets NativeHistogramBucketFactor to 1.1 and leaves classic buckets empty.
    assert!(histogram.get_bucket().is_empty());
    assert_eq!(histogram.get_sample_count(), 1);
    assert_eq!(histogram.get_sample_sum(), 5.0);
}

// --- P1-17: multi_searcher metadata MetricType mapping + clamp warning ---

#[test]
fn p1_17_multi_searcher_metric_type_enum_and_clamp_warning() {
    let typed = |t: cortexpb::metric_metadata::MetricType| cortexpb::MetricMetadata {
        r#type: t as i32,
        ..cortexpb::MetricMetadata::default()
    };
    let mut meta = BTreeMap::new();
    meta.insert(
        "http_requests_total".to_string(),
        typed(cortexpb::metric_metadata::MetricType::Counter),
    );
    meta.insert(
        "latency".to_string(),
        typed(cortexpb::metric_metadata::MetricType::Histogram),
    );
    assert_eq!(
        metadata_for_metric(&meta, "http_requests_total")
            .unwrap()
            .r#type,
        cortexpb::metric_metadata::MetricType::Counter as i32
    );
    assert_eq!(
        metadata_for_metric(&meta, "latency_bucket").unwrap().r#type,
        cortexpb::metric_metadata::MetricType::Histogram as i32
    );
    assert_eq!(
        metric_type_name(cortexpb::metric_metadata::MetricType::Gaugehistogram as i32),
        "gaugehistogram"
    );

    let hints = SearchHints {
        limit: 500,
        ..SearchHints::default()
    };
    let (clamped, warn) =
        clamp_search_hints_limit(Some(&hints), 100, "querier.max-label-values-limit");
    assert_eq!(clamped.limit, 100);
    assert!(warn.as_strings()[0].contains("querier.max-label-values-limit"));
}

// --- P1-20: metadata_handler URL decoding, empty limit -> -1, first param wins ---

struct EchoMetadataSupplier;
impl MetadataSupplier for EchoMetadataSupplier {
    fn metrics_metadata(
        &self,
        limit: i32,
        limit_per_metric: i32,
        metric: &str,
    ) -> Result<Vec<HandlerMetricMetadata>, String> {
        Ok(vec![HandlerMetricMetadata {
            metric_family: metric.to_string(),
            metadata_type: format!("limit={limit},lpm={limit_per_metric}"),
            help: String::new(),
            unit: String::new(),
        }])
    }
}

#[test]
fn p1_20_metadata_handler_url_decode_empty_limit_and_first_param_wins() {
    let resp = metadata_handler(
        &EchoMetadataSupplier,
        "metric=foo%20bar+baz&metric=ignored&limit=&limit=99&limit_per_metric=",
    );
    match resp {
        MetadataResponse::Success(ok) => {
            let entries = ok
                .data
                .get("foo bar baz")
                .expect("decoded first metric param");
            assert_eq!(entries[0].metadata_type, "limit=-1,lpm=-1");
        }
        MetadataResponse::Error(err) => panic!("unexpected error: {err:?}"),
    }
}

// --- P1-21: MemoryTrackingQueryable preserves InnerQuerier search & scoped deduplicator ---

struct SearchCapableInner;
impl Querier for SearchCapableInner {
    fn select(
        &self,
        _ctx: &Context,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        _matchers: &[TsdbMatcher],
    ) -> Box<dyn SeriesSet> {
        Box::new(EmptySeriesSet)
    }

    fn label_values(
        &self,
        _ctx: &Context,
        _name: &str,
        _hints: Option<&LabelHints>,
        _matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }

    fn label_names(
        &self,
        _ctx: &Context,
        _hints: Option<&LabelHints>,
        _matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((Vec::new(), Annotations::new()))
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

impl InnerQuerier for SearchCapableInner {
    fn search_label_names(
        &self,
        _ctx: &Context,
        _params: Option<&SearchParams>,
        _hints: Option<&SearchHints>,
        _matchers: &[TsdbMatcher],
    ) -> Box<dyn SearchResultSet> {
        Box::new(VecSearchResultSet::new(
            vec![SearchResult {
                value: "env".into(),
                score: 1.0,
                metadata: None,
            }],
            Annotations::new(),
            None,
        ))
    }
}

struct SearchCapableQueryable;
impl InnerQueryable for SearchCapableQueryable {
    fn inner_querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn InnerQuerier>, mimir_storage::series::StorageError> {
        Ok(Box::new(SearchCapableInner))
    }
}

#[test]
fn p1_21_memory_tracking_queryable_preserves_search_capabilities() {
    let mtq = MemoryTrackingQueryable::with_inner_queryable(Arc::new(SearchCapableQueryable), None);
    let q = mtq.inner_querier(0, 1000).unwrap();
    let rs = q.search_label_names(&ctx_with_tenant("t1"), None, None, &[]);
    assert!(rs.next());
    assert_eq!(rs.at().value, "env");
}

// --- P1-23: LabelAccessQueryable, AddLabelsSeriesSet error propagation, FederatedMergeQueryable ---

struct MemSeries {
    labels: Labels,
    samples: Vec<(i64, f64)>,
}

impl Series for MemSeries {
    fn labels(&self) -> Labels {
        self.labels.clone()
    }
    fn iterator(&self) -> Box<dyn SeriesIterator> {
        Box::new(MemIter {
            samples: self.samples.clone(),
            idx: None,
        })
    }
}

struct MemIter {
    samples: Vec<(i64, f64)>,
    idx: Option<usize>,
}

impl SeriesIterator for MemIter {
    fn next(&mut self) -> ValueType {
        let next_idx = self.idx.map_or(0, |i| i + 1);
        if next_idx < self.samples.len() {
            self.idx = Some(next_idx);
            ValueType::Float
        } else {
            ValueType::None
        }
    }
    fn seek(&mut self, t: i64) -> ValueType {
        while self.next() != ValueType::None {
            if self.at_t() >= t {
                return ValueType::Float;
            }
        }
        ValueType::None
    }
    fn at(&self) -> (i64, f64) {
        self.samples[self.idx.unwrap()]
    }
    fn at_histogram(&self) -> (i64, PromHistogram) {
        (0, PromHistogram::default())
    }
    fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
        (0, PromFloatHistogram::default())
    }
    fn at_t(&self) -> i64 {
        self.samples[self.idx.unwrap()].0
    }
    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        None
    }
}

struct VecSet {
    series: Vec<Arc<dyn Series>>,
    pos: Option<usize>,
}

impl SeriesSet for VecSet {
    fn next(&mut self) -> bool {
        let next = self.pos.map_or(0, |i| i + 1);
        if next < self.series.len() {
            self.pos = Some(next);
            true
        } else {
            false
        }
    }
    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.pos.and_then(|i| self.series.get(i).cloned())
    }
    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        None
    }
    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

struct ErrPromqlIter {
    emitted: bool,
}
impl PromqlChunkIterator for ErrPromqlIter {
    fn next(&mut self) -> SampleValueKind {
        if !self.emitted {
            self.emitted = true;
            SampleValueKind::Float
        } else {
            SampleValueKind::None
        }
    }
    fn seek(&mut self, _t: i64) -> SampleValueKind {
        PromqlChunkIterator::next(self)
    }
    fn at(&self) -> PromqlSample {
        PromqlSample {
            t: 1000,
            f: 1.0,
            st: 0,
            h: None,
            fh: None,
        }
    }
    fn err(&self) -> Option<String> {
        Some("decode failed".into())
    }
}

struct ErrPromqlSeries(Labels);
impl PromqlSeries for ErrPromqlSeries {
    fn labels(&self) -> &Labels {
        &self.0
    }
    fn iterator(&self) -> Box<dyn PromqlChunkIterator + '_> {
        Box::new(ErrPromqlIter { emitted: false })
    }
}

struct ErrPromqlSet {
    series: ErrPromqlSeries,
    pos: u8,
}
impl PromqlSeriesSet for ErrPromqlSet {
    fn next(&mut self) -> bool {
        if self.pos == 0 {
            self.pos = 1;
            true
        } else {
            false
        }
    }
    fn at(&self) -> &dyn PromqlSeries {
        &self.series
    }
    fn err(&self) -> Option<String> {
        None
    }
}

struct TenantStubQueryable;
impl Queryable for TenantStubQueryable {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn Querier>, mimir_storage::series::StorageError> {
        Ok(Box::new(TenantStubQuerier))
    }
}
struct TenantStubQuerier;
impl Querier for TenantStubQuerier {
    fn select(
        &self,
        ctx: &Context,
        _sort_series: bool,
        _hints: Option<&SelectHints>,
        matchers: &[TsdbMatcher],
    ) -> Box<dyn SeriesSet> {
        let tenant = ctx.tenant_id.clone().unwrap_or_default();
        let all = vec![
            Arc::new(MemSeries {
                labels: Labels::from_pairs([("__name__", "up"), ("env", "prod"), ("src", &tenant)]),
                samples: vec![(1000, 1.0)],
            }) as Arc<dyn Series>,
            Arc::new(MemSeries {
                labels: Labels::from_pairs([
                    ("__name__", "up"),
                    ("env", "secret"),
                    ("src", &tenant),
                ]),
                samples: vec![(1000, 2.0)],
            }) as Arc<dyn Series>,
        ];
        let filtered: Vec<Arc<dyn Series>> = all
            .into_iter()
            .filter(|s| {
                let lbls = s.labels();
                matchers.iter().all(|m| m.matches(lbls.get(&m.name)))
            })
            .collect();
        Box::new(VecSet {
            series: filtered,
            pos: None,
        })
    }
    fn label_values(
        &self,
        _ctx: &Context,
        _name: &str,
        _hints: Option<&LabelHints>,
        _matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((vec!["prod".into()], Annotations::new()))
    }
    fn label_names(
        &self,
        _ctx: &Context,
        _hints: Option<&LabelHints>,
        _matchers: &[TsdbMatcher],
    ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
        Ok((vec!["__name__".into(), "env".into()], Annotations::new()))
    }
    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

#[test]
fn p1_23_lbac_and_federation_and_error_propagation() {
    let mut policies = LabelPolicySet::default();
    policies.insert(
        "t1",
        vec![LabelPolicy {
            selector: vec![TsdbMatcher::new(MatchType::Equal, "env", "prod").unwrap()],
        }],
    );
    let lbac = LabelAccessQueryable::new(Arc::new(TenantStubQueryable));
    let q = lbac.querier(0, 2000).unwrap();
    let lbac_ctx = Context {
        propagation: mimir_querier::labelaccess::inject_label_matchers_propagation(
            &mimir_common::propagation::Context::background(),
            policies,
        ),
        ..ctx_with_tenant("t1")
    };
    let mut set = q.select(&lbac_ctx, true, None, &[]);
    let mut envs = Vec::new();
    while set.next() {
        envs.push(set.at().unwrap().labels().get("env").to_string());
    }
    assert_eq!(envs, vec!["prod"]);

    let bad_set = Box::new(ErrPromqlSet {
        series: ErrPromqlSeries(Labels::from_pairs([("__name__", "up")])),
        pos: 0,
    });
    let mut wrapped = AddLabelsSeriesSet::new(bad_set, vec![Label::new("__tenant_id__", "t1")]);
    assert!(PromqlSeriesSet::next(&mut wrapped));
    let mut it = PromqlSeriesSet::at(&wrapped).iterator();
    while it.next() != SampleValueKind::None {}
    assert_eq!(
        it.err().map(|e| e.to_string()).as_deref(),
        Some("decode failed")
    );

    let err = merge_distinct_string_slice_with_tenants(
        &["tenant-alpha".to_string(), "tenant-beta".to_string()],
        |id| {
            if id == "tenant-beta" {
                Err("backend timeout".to_string())
            } else {
                Ok((vec!["a".to_string()], Vec::new()))
            }
        },
    )
    .unwrap_err();
    assert!(
        err.contains("tenant-beta"),
        "expected tenant ID in error: {err}"
    );

    let fed = FederatedMergeQueryable::new(Arc::new(TenantStubQueryable), "__tenant_id__", 0);
    let fq = fed.querier(0, 2000).unwrap();
    let mut fset = fq.select(
        &ctx_with_tenant("t1|t2"),
        true,
        None,
        &[TsdbMatcher::new(MatchType::Equal, "env", "prod").unwrap()],
    );
    let mut tenants = Vec::new();
    while fset.next() {
        tenants.push(fset.at().unwrap().labels().get("__tenant_id__").to_string());
    }
    tenants.sort();
    assert_eq!(tenants, vec!["t1", "t2"]);
}

// --- Live A3: BucketIndexBlocksFinder stamps bucket and component="querier" labels ---

#[test]
fn live_a3_bucket_index_finder_stamps_bucket_and_component_labels() {
    let dir = tempfile::tempdir().unwrap();
    let reg = Registry::new();
    let bucket = BucketClient::new_filesystem(dir.path()).unwrap();
    let expected_bucket_name = bucket.name().to_string();
    let _finder = BucketIndexBlocksFinder::new(
        BucketIndexBlocksFinderConfig::default(),
        bucket,
        None,
        Some(&reg),
    )
    .expect("create BucketIndexBlocksFinder");
    let families = reg.gather();
    assert!(!families.is_empty(), "expected bucket index loader metrics");
    for fam in &families {
        for m in fam.get_metric() {
            let labels: HashMap<&str, &str> = m
                .get_label()
                .iter()
                .map(|lp| (lp.get_name(), lp.get_value()))
                .collect();
            assert_eq!(
                labels.get("bucket").copied(),
                Some(expected_bucket_name.as_str()),
                "metric {} missing bucket label",
                fam.get_name()
            );
            assert_eq!(
                labels.get("component").copied(),
                Some("querier"),
                "metric {} missing component label",
                fam.get_name()
            );
        }
    }
}

// --- P2-9: Case-insensitive consistency headers + Go duration parsing/formatting ---

#[test]
fn p2_9_consistency_headers_and_go_durations() {
    let mut headers = HashMap::new();
    headers.insert("x-read-consistency".into(), READ_CONSISTENCY_STRONG.into());
    headers.insert("x-read-consistency-max-delay".into(), "+1m30s".into());
    let mut ctx = ReadConsistencyContext::default();
    consistency_extract(&mut ctx, &headers);
    assert_eq!(
        read_consistency_level_from_context(&ctx),
        (READ_CONSISTENCY_STRONG.to_string(), true)
    );
    assert_eq!(
        read_consistency_max_delay_from_context(&ctx),
        (Duration::from_secs(90), true)
    );

    assert_eq!(
        parse_go_duration("+250μs").unwrap(),
        Duration::from_micros(250)
    );
    assert_eq!(format_go_duration(Duration::from_secs(60)), "1m0s");
    assert_eq!(format_go_duration(Duration::from_secs(3600)), "1h0m0s");
    assert_eq!(format_go_duration(Duration::from_millis(1500)), "1.5s");

    let mut out_headers = HashMap::new();
    let mut inj = context_with_read_consistency_level(READ_CONSISTENCY_STRONG);
    inj.max_delay = Some(Duration::from_secs(60));
    consistency_inject(&inj, &mut out_headers);
    assert_eq!(
        out_headers
            .get(READ_CONSISTENCY_MAX_DELAY_HEADER)
            .map(String::as_str),
        Some("1m0s")
    );
}

#[test]
fn test_chained_series_overlapping_float_and_nan_conflict_resolution() {
    struct FloatSeries {
        labels: Labels,
        samples: Vec<(i64, f64)>,
    }

    struct FloatIter {
        samples: Vec<(i64, f64)>,
        idx: isize,
    }

    impl SeriesIterator for FloatIter {
        fn next(&mut self) -> ValueType {
            self.idx += 1;
            if (self.idx as usize) < self.samples.len() {
                ValueType::Float
            } else {
                ValueType::None
            }
        }
        fn seek(&mut self, t: i64) -> ValueType {
            while self.next() != ValueType::None {
                if self.at_t() >= t {
                    return ValueType::Float;
                }
            }
            ValueType::None
        }
        fn at(&self) -> (i64, f64) {
            self.samples[self.idx as usize]
        }
        fn at_histogram(&self) -> (i64, PromHistogram) {
            (0, Default::default())
        }
        fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
            (0, Default::default())
        }
        fn at_t(&self) -> i64 {
            self.samples[self.idx as usize].0
        }
        fn at_st(&self) -> i64 {
            0
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
    }

    impl Series for FloatSeries {
        fn labels(&self) -> Labels {
            self.labels.clone()
        }
        fn iterator(&self) -> Box<dyn SeriesIterator> {
            Box::new(FloatIter {
                samples: self.samples.clone(),
                idx: -1,
            })
        }
    }

    let lbls = Labels::from_pairs([("__name__", "overlap_metric")]);
    let stale_nan = f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS);
    let plain_nan = f64::NAN;

    let s1: Arc<dyn Series> = Arc::new(FloatSeries {
        labels: lbls.clone(),
        samples: vec![
            (100, 5.0),
            (200, stale_nan),
            (300, -10.0),
            (400, plain_nan),
            (500, stale_nan),
        ],
    });
    let s2: Arc<dyn Series> = Arc::new(FloatSeries {
        labels: lbls.clone(),
        samples: vec![
            (100, 12.0),
            (200, 7.5),
            (300, stale_nan),
            (400, -1.0),
            (500, plain_nan),
        ],
    });

    // Match Go Prometheus storage.ChainedSeriesMerge (prometheus/storage/merge.go:621-689,707-709):
    // compares timestamps only, pushing curr on equal timestamp and popping the heap top.
    // With two series sharing identical timestamps, the heap iterator (second series) wins each timestamp.
    let chained_12 = ChainedSeries::new(lbls.clone(), vec![Arc::clone(&s1), Arc::clone(&s2)]);
    let mut iter = chained_12.iterator();
    let mut got = Vec::new();
    while iter.next() == ValueType::Float {
        got.push(iter.at());
    }
    assert_eq!(iter.err(), None);
    assert_eq!(got.len(), 5);
    assert_eq!(got[0], (100, 12.0));
    assert_eq!(got[1], (200, 7.5));
    assert_eq!(got[2].0, 300);
    assert!(mimir_tsdb::chunkenc::is_stale_nan(got[2].1));
    assert_eq!(got[3], (400, -1.0));
    assert_eq!(got[4].0, 500);
    assert!(got[4].1.is_nan() && !mimir_tsdb::chunkenc::is_stale_nan(got[4].1));

    let chained_21 = ChainedSeries::new(lbls.clone(), vec![Arc::clone(&s2), Arc::clone(&s1)]);
    let mut iter = chained_21.iterator();
    let mut got = Vec::new();
    while iter.next() == ValueType::Float {
        got.push(iter.at());
    }
    assert_eq!(iter.err(), None);
    assert_eq!(got.len(), 5);
    assert_eq!(got[0], (100, 5.0));
    assert_eq!(got[1].0, 200);
    assert!(mimir_tsdb::chunkenc::is_stale_nan(got[1].1));
    assert_eq!(got[2], (300, -10.0));
    assert_eq!(got[3].0, 400);
    assert!(got[3].1.is_nan() && !mimir_tsdb::chunkenc::is_stale_nan(got[3].1));
    assert_eq!(got[4].0, 500);
    assert!(mimir_tsdb::chunkenc::is_stale_nan(got[4].1));
}

#[test]
fn test_chained_series_histogram_conflict_and_counter_reset_hints() {
    struct MultiHistSeries {
        labels: Labels,
        samples: Vec<(i64, PromHistogram)>,
    }

    struct MultiHistIter {
        samples: Vec<(i64, PromHistogram)>,
        idx: isize,
    }

    impl SeriesIterator for MultiHistIter {
        fn next(&mut self) -> ValueType {
            self.idx += 1;
            if (self.idx as usize) < self.samples.len() {
                ValueType::Histogram
            } else {
                ValueType::None
            }
        }
        fn seek(&mut self, t: i64) -> ValueType {
            while self.next() != ValueType::None {
                if self.at_t() >= t {
                    return ValueType::Histogram;
                }
            }
            ValueType::None
        }
        fn at(&self) -> (i64, f64) {
            (0, f64::NAN)
        }
        fn at_histogram(&self) -> (i64, PromHistogram) {
            self.samples[self.idx as usize].clone()
        }
        fn at_float_histogram(&self) -> (i64, PromFloatHistogram) {
            (0, Default::default())
        }
        fn at_t(&self) -> i64 {
            self.samples[self.idx as usize].0
        }
        fn at_st(&self) -> i64 {
            0
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            None
        }
    }

    impl Series for MultiHistSeries {
        fn labels(&self) -> Labels {
            self.labels.clone()
        }
        fn iterator(&self) -> Box<dyn SeriesIterator> {
            Box::new(MultiHistIter {
                samples: self.samples.clone(),
                idx: -1,
            })
        }
    }

    let mk_hist = |count: u64, sum: f64, hint: CounterResetHint| PromHistogram {
        counter_reset_hint: hint as i32,
        count,
        sum,
        ..Default::default()
    };
    let stale_nan = f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS);
    let lbls = Labels::from_pairs([("__name__", "hist_overlap")]);

    let s0: Arc<dyn Series> = Arc::new(MultiHistSeries {
        labels: lbls.clone(),
        samples: vec![
            (100, mk_hist(3, 10.0, CounterResetHint::NotCounterReset)),
            (200, mk_hist(5, 20.0, CounterResetHint::NotCounterReset)),
            (400, mk_hist(11, 40.0, CounterResetHint::NotCounterReset)),
            (500, mk_hist(12, 50.0, CounterResetHint::GaugeType)),
            (600, mk_hist(15, 60.0, CounterResetHint::NotCounterReset)),
        ],
    });
    let s1: Arc<dyn Series> = Arc::new(MultiHistSeries {
        labels: lbls.clone(),
        samples: vec![
            (200, mk_hist(9, 30.0, CounterResetHint::NotCounterReset)),
            (300, mk_hist(10, 35.0, CounterResetHint::NotCounterReset)),
            (
                600,
                mk_hist(99, stale_nan, CounterResetHint::NotCounterReset),
            ),
        ],
    });

    let chained = ChainedSeries::new(lbls.clone(), vec![Arc::clone(&s0), Arc::clone(&s1)]);
    let mut iter = chained.iterator();
    let mut out = Vec::new();
    while iter.next() == ValueType::Histogram {
        out.push(iter.at_histogram());
    }
    assert_eq!(iter.err(), None);
    assert_eq!(out.len(), 6);

    assert_eq!(out[0].0, 100);
    assert_eq!(out[0].1.count, 3);
    assert_eq!(out[1].0, 200);
    assert_eq!(out[1].1.count, 9);
    assert_eq!(
        out[1].1.counter_reset_hint,
        CounterResetHint::UnknownCounterReset as i32
    );
    // Advancing s1 from 200->300 pops and skips s0's duplicate at 200 before returning to s1,
    // setting iteratorChanged=true (prometheus/storage/merge.go:659-689) -> UnknownCounterReset.
    assert_eq!(out[2].0, 300);
    assert_eq!(out[2].1.count, 10);
    assert_eq!(
        out[2].1.counter_reset_hint,
        CounterResetHint::UnknownCounterReset as i32
    );
    assert_eq!(out[3].0, 400);
    assert_eq!(out[3].1.count, 11);
    assert_eq!(
        out[3].1.counter_reset_hint,
        CounterResetHint::UnknownCounterReset as i32
    );
    assert_eq!(out[4].0, 500);
    assert_eq!(
        out[4].1.counter_reset_hint,
        CounterResetHint::GaugeType as i32
    );
    // At t=600, s0 advances to 600 == heap top s1(600), pushes s0, and pops s1 (count=99, Unknown).
    assert_eq!(out[5].0, 600);
    assert_eq!(out[5].1.count, 99);
    assert!(mimir_tsdb::chunkenc::is_stale_nan(out[5].1.sum));
    assert_eq!(
        out[5].1.counter_reset_hint,
        CounterResetHint::UnknownCounterReset as i32
    );

    let g0: Arc<dyn Series> = Arc::new(MultiHistSeries {
        labels: lbls.clone(),
        samples: vec![(100, mk_hist(1, 1.0, CounterResetHint::GaugeType))],
    });
    let g1: Arc<dyn Series> = Arc::new(MultiHistSeries {
        labels: lbls.clone(),
        samples: vec![(200, mk_hist(2, 2.0, CounterResetHint::GaugeType))],
    });
    let gauge_chained = ChainedSeries::new(lbls, vec![g0, g1]);
    let mut giter = gauge_chained.iterator();
    assert_eq!(giter.next(), ValueType::Histogram);
    assert_eq!(giter.next(), ValueType::Histogram);
    assert_eq!(
        giter.at_histogram().1.counter_reset_hint,
        CounterResetHint::GaugeType as i32
    );
}
