#![allow(warnings)]

//! Tests for pkg/querier/dispatcher_test.go.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use mimir_common::logging::{LogLevel, Logger};
use mimir_common::propagation::{
    Carrier, Context, ContextKey, Extractor, NoopExtractor, Result as PropagationResult,
};
use mimir_frontend::querymiddleware::{APIError, APIErrorType};
use mimir_frontend::v2::frontendv2pb::{QueryResultStream, QueryResultStreamError};
use mimir_proto::compat::{from_fpoints_to_float_samples, PromFPoint};
use mimir_proto::cortexpb::{FloatSample, QueryErrorType};
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::QueryResultStreamRequest;
use mimir_proto::querierpb::evaluate_query_response::Message as ResponseMessage;
use mimir_proto::querierpb::{
    Annotations, Error as QueryError, EvaluateQueryRequest, EvaluateQueryResponse,
    EvaluateQueryResponseEvaluationCompleted, EvaluateQueryResponseInstantVectorSeriesData,
    EvaluateQueryResponseRangeVectorStepData, EvaluateQueryResponseScalarValue,
    EvaluateQueryResponseSeriesMetadata, EvaluateQueryResponseStringValue, InstantVectorSeriesData,
    SeriesMetadata,
};
use mimir_proto::statspb;
use mimir_querier::dispatcher::{Dispatcher, RequestMetrics, ServerMetrics, ERR_MQE_NOT_ENABLED};
use mimir_querier::stats::SafeStats;
use mimir_querier::worker::context::WorkerContext;
use mimir_streamingpromql::planning::{
    core::register_core_nodes, default_query_plan_encoding_options, Node,
};
use mimir_streamingpromql::types::QueryTimeRange;
use mimir_streamingpromql::{Engine, EngineOptions, QueryLimits, QueryPlanner};
use mimir_tsdb::labels::Labels;
use prometheus::Registry;
use prost::Message;

fn test_engine() -> (Engine, QueryPlanner, EngineOptions) {
    static INIT: std::sync::Once = std::sync::Once::new();
    INIT.call_once(|| {
        let _ = register_core_nodes();
    });
    let options = EngineOptions {
        pedantic: true,
        enable_common_subexpression_elimination: true,
        enable_subset_selector_elimination: true,
        enable_narrow_binary_selectors: true,
        enable_eliminate_deduplicate_and_merge: true,
        enable_propagate_matchers: true,
        enable_reduce_matchers: true,
        enable_multi_aggregation: true,
        enable_remove_statically_empty_expressions: true,
        enable_range_query_range_vector_cse: true,
        ..EngineOptions::default()
    };
    let limits = QueryLimits {
        enable_delayed_name_removal: true,
        ..QueryLimits::default()
    };
    let engine = Engine::new(options.clone(), limits).expect("engine");
    (engine.clone(), engine.planner().clone(), options)
}

fn encode_any(body: &EvaluateQueryRequest) -> mimir_proto::prost_types::Any {
    mimir_proto::prost_types::Any {
        type_url: format!("type.googleapis.com/querierpb.EvaluateQueryRequest"),
        value: body.encode_to_vec(),
    }
}

fn query_request(
    planner: &QueryPlanner,
    expr: &str,
    time_range: QueryTimeRange,
    enable_delayed_name_removal: bool,
    enable_per_node_annotations: bool,
    batch_size: u64,
    node_paths: &[&[&str]],
) -> mimir_proto::prost_types::Any {
    let plan = planner
        .new_query_plan(
            expr,
            time_range,
            300_000,
            enable_delayed_name_removal,
            Vec::new(),
        )
        .expect("plan");
    let root = plan.root.as_deref().expect("root");
    let mut nodes = Vec::new();
    for path in node_paths {
        nodes.push(find_node(root, path));
    }
    let refs: Vec<&dyn Node> = nodes.iter().map(|node| node.as_ref()).collect();
    let (encoded, indices) = plan
        .to_encoded_plan(default_query_plan_encoding_options(), &refs)
        .expect("encoded plan");
    encode_any(&EvaluateQueryRequest {
        plan: encoded.clone(),
        nodes: indices
            .into_iter()
            .map(|node_index| mimir_proto::querierpb::EvaluationNode {
                node_index,
                time_range: encoded.time_range.clone(),
            })
            .collect(),
        batch_size,
        series_metadata_batch_size: 0,
        enable_per_node_annotations,
    })
}

fn find_node(root: &dyn Node, path: &[&str]) -> Box<dyn Node> {
    if path.is_empty() {
        return root.clone_box();
    }
    let mut current = root.clone_box();
    let mut description = describe_node(current.as_ref(), "");
    assert_eq!(path[0], description, "root path mismatch");
    for segment in &path[1..] {
        let labels = current.children_labels();
        let mut found = None;
        let mut candidates = Vec::new();
        for (idx, label) in labels.iter().enumerate() {
            let child = current.child(idx).expect("child");
            let desc = describe_node(child, label);
            if desc == *segment {
                found = Some(child.clone_box());
                break;
            }
            candidates.push(desc);
        }
        current = found.unwrap_or_else(|| {
            panic!("could not find {segment:?} in {candidates:?} below {description}")
        });
        description = describe_node(current.as_ref(), "");
    }
    current
}

fn describe_node(node: &dyn Node, label: &str) -> String {
    let mut out = String::new();
    if !label.is_empty() {
        out.push_str(label);
        out.push_str(": ");
    }
    out.push_str(node.type_name());
    let description = node.describe();
    if !description.is_empty() {
        out.push_str(": ");
        out.push_str(&description);
    }
    out
}

fn query_request_with_metadata_batch(
    planner: &QueryPlanner,
    expr: &str,
    time_range: QueryTimeRange,
    batch_size: u64,
    metadata_batch_size: u64,
) -> mimir_proto::prost_types::Any {
    let any = query_request(planner, expr, time_range, false, true, batch_size, &[&[]]);
    let mut req = EvaluateQueryRequest::decode(any.value.as_slice()).expect("decode");
    req.series_metadata_batch_size = metadata_batch_size;
    encode_any(&req)
}

fn error_message(error_type: QueryErrorType, message: &str) -> QueryResultStreamRequest {
    QueryResultStreamRequest {
        query_id: 0,
        data: Some(Data::Error(QueryError {
            r#type: error_type as i32,
            message: message.to_string(),
        })),
    }
}

fn series_metadata_message(
    node_index: i64,
    series: Vec<SeriesMetadata>,
) -> QueryResultStreamRequest {
    batched_series_metadata_message(node_index, series.len() as i64, series)
}

fn batched_series_metadata_message(
    node_index: i64,
    total: i64,
    series: Vec<SeriesMetadata>,
) -> QueryResultStreamRequest {
    QueryResultStreamRequest {
        query_id: 0,
        data: Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
            message: Some(ResponseMessage::SeriesMetadata(
                EvaluateQueryResponseSeriesMetadata {
                    node_index,
                    series,
                    total_series_count_for_node: total,
                },
            )),
        })),
    }
}

fn metadata(labels: Labels) -> SeriesMetadata {
    SeriesMetadata {
        labels: labels
            .iter()
            .map(|(name, value)| mimir_proto::compat::LabelAdapter {
                name: name.to_string(),
                value: value.to_string(),
            })
            .collect(),
        drop_name: false,
    }
}

fn float_series(points: &[(i64, f64)]) -> InstantVectorSeriesData {
    InstantVectorSeriesData {
        floats: from_fpoints_to_float_samples(
            &points
                .iter()
                .map(|(t, f)| PromFPoint { t: *t, f: *f })
                .collect::<Vec<_>>(),
        ),
        histograms: Vec::new(),
    }
}

fn sample(t: i64, value: f64) -> FloatSample {
    FloatSample {
        timestamp_ms: t,
        value,
    }
}

struct MockStream {
    messages: Mutex<Vec<QueryResultStreamRequest>>,
    registry: Registry,
}

impl MockStream {
    fn new(registry: Registry) -> Self {
        Self {
            messages: Mutex::new(Vec::new()),
            registry,
        }
    }

    fn messages(&self) -> Vec<QueryResultStreamRequest> {
        self.messages
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .clone()
    }
}

impl QueryResultStream for MockStream {
    fn write(
        &self,
        _ctx: &Context,
        request: &QueryResultStreamRequest,
    ) -> Result<(), QueryResultStreamError> {
        let encoded = request.encode_to_vec();
        let decoded = QueryResultStreamRequest::decode(encoded.as_slice())
            .map_err(|err| QueryResultStreamError::transport(err.to_string()))?;
        self.messages
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .push(decoded);
        Ok(())
    }

    fn context(&self) -> Context {
        Context::background()
    }

    fn send_and_close(&self) -> Result<(), QueryResultStreamError> {
        Ok(())
    }
}

fn new_metrics() -> (Registry, Arc<RequestMetrics>, Arc<ServerMetrics>) {
    let registry = Registry::new();
    let request = Arc::new(RequestMetrics::new(Some(&registry)));
    let server = Arc::new(ServerMetrics::new(Some(&registry), "cortex"));
    (registry, request, server)
}

fn tenant_context(tenant: &str) -> WorkerContext {
    WorkerContext::background().with_org_id(tenant)
}

fn stats_context(stats: Arc<SafeStats>) -> WorkerContext {
    WorkerContext::background()
        .with_org_id("tenant-1")
        .with_stats(stats)
}

struct TestExtractor;

impl Extractor for TestExtractor {
    fn extract_from_carrier(
        &self,
        ctx: &Context,
        carrier: &dyn Carrier,
    ) -> PropagationResult<Context> {
        Ok(ctx.with_value(
            ContextKey::<String>::new("test-extractor"),
            carrier.get("The-Test-Header"),
        ))
    }
}

struct MemoryStorageQueryable {
    storage: mimir_streamingpromql::MemoryStorage,
}

impl mimir_storage::lazyquery::Queryable for MemoryStorageQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
    {
        let storage = self.storage.clone();
        let series = storage
            .series
            .iter()
            .map(|series| {
                let mut samples = Vec::new();
                let mut histograms = Vec::new();
                for sample in series.samples() {
                    match sample {
                        mimir_streamingpromql::operators::selectors::StorageSample::Float(
                            point,
                        ) => samples.push(mimir_storage::series::SamplePair {
                            timestamp: point.t,
                            value: point.f,
                        }),
                        mimir_streamingpromql::operators::selectors::StorageSample::Histogram(
                            point,
                        ) => {
                            if let Some(histogram) = &point.h {
                                let proto = encode_histogram_proto(point.t, histogram.as_ref());
                                histograms.push(proto);
                            }
                        }
                    }
                }
                Arc::new(mimir_storage::series::ConcreteSeries::new(
                    series.labels().clone(),
                    samples,
                    histograms,
                )) as Arc<dyn mimir_storage::series::Series>
            })
            .collect();
        let _ = (mint, maxt);
        Ok(Box::new(MemoryStorageQuerier { series }))
    }
}

fn encode_histogram_proto(
    timestamp: i64,
    histogram: &mimir_tsdb::chunkenc::FloatHistogram,
) -> mimir_proto::cortexpb::Histogram {
    mimir_proto::compat::from_float_histogram_to_histogram_proto(
        timestamp,
        &mimir_proto::compat::PromFloatHistogram {
            counter_reset_hint: histogram.counter_reset_hint as i32,
            schema: histogram.schema,
            zero_threshold: histogram.zero_threshold,
            zero_count: histogram.zero_count,
            count: histogram.count,
            sum: histogram.sum,
            positive_spans: histogram
                .positive_spans
                .iter()
                .map(|span| mimir_proto::compat::PromSpan {
                    offset: span.offset,
                    length: span.length,
                })
                .collect(),
            negative_spans: histogram
                .negative_spans
                .iter()
                .map(|span| mimir_proto::compat::PromSpan {
                    offset: span.offset,
                    length: span.length,
                })
                .collect(),
            positive_buckets: histogram.positive_buckets.clone(),
            negative_buckets: histogram.negative_buckets.clone(),
            custom_values: histogram.custom_values.clone(),
        },
    )
}

struct MemoryStorageQuerier {
    series: Vec<Arc<dyn mimir_storage::series::Series>>,
}

impl mimir_storage::lazyquery::Querier for MemoryStorageQuerier {
    fn select(
        &self,
        _ctx: &mimir_storage::lazyquery::Context,
        _sort_series: bool,
        _hints: Option<&mimir_storage::lazyquery::SelectHints>,
        matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Box<dyn mimir_storage::series::SeriesSet> {
        let series = self
            .series
            .iter()
            .filter(|series| {
                let labels = series.labels();
                matchers
                    .iter()
                    .all(|matcher| matcher.matches(labels.get(&matcher.name)))
            })
            .cloned()
            .collect();
        Box::new(mimir_storage::series::ConcreteSeriesSet::from_sorted_series(series))
    }

    fn label_values(
        &self,
        _ctx: &mimir_storage::lazyquery::Context,
        _name: &str,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<
        (Vec<String>, mimir_storage::series::Annotations),
        mimir_storage::series::StorageError,
    > {
        Ok((Vec::new(), mimir_storage::series::Annotations::new()))
    }

    fn label_names(
        &self,
        _ctx: &mimir_storage::lazyquery::Context,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<
        (Vec<String>, mimir_storage::series::Annotations),
        mimir_storage::series::StorageError,
    > {
        Ok((Vec::new(), mimir_storage::series::Annotations::new()))
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

// Upstream: pkg/querier/dispatcher_test.go::TestDispatcher_HandleProtobuf
#[test]
fn test_dispatcher_handle_protobuf() {
    let storage = mimir_streamingpromql::test_engine::load(
        r#"
load 10s
  my_series{idx="0"} 0+1x10
  my_series{idx="1"} 1+2x10
  my_other_series{idx="0"} 2+3x10
  my_three_item_series{idx="0"} 3+4x10
  my_three_item_series{idx="1"} 4+5x10
  my_three_item_series{idx="2"} 5+6x10
"#,
    )
    .expect("storage");
    let queryable: Arc<dyn mimir_storage::lazyquery::Queryable> =
        Arc::new(MemoryStorageQueryable { storage });
    let (engine, planner, _) = test_engine();
    let range = QueryTimeRange::new_range(0, 20_000, 10_000);
    let instant = QueryTimeRange::new_instant(0);

    let cases: Vec<(&str, mimir_proto::prost_types::Any)> = vec![
        (
            "unknown payload type",
            mimir_proto::prost_types::Any {
                type_url: "grafana.com/something/unknown".into(),
                value: Vec::new(),
            },
        ),
        (
            "malformed payload type",
            mimir_proto::prost_types::Any {
                type_url: "unknown".into(),
                value: Vec::new(),
            },
        ),
        (
            "request with no nodes",
            encode_any(&EvaluateQueryRequest {
                batch_size: 1,
                ..EvaluateQueryRequest::default()
            }),
        ),
        (
            "query that returns an instant vector",
            query_request(&planner, "my_series + 0.123", range, false, true, 1, &[&[]]),
        ),
        (
            "query that returns a range vector",
            query_request(&planner, "my_series[20s]", instant, false, true, 1, &[&[]]),
        ),
        (
            "query that returns a scalar",
            query_request(&planner, "time() + 0.123", range, false, true, 1, &[&[]]),
        ),
        (
            "query that returns a string",
            query_request(&planner, "\"the string\"", instant, false, true, 1, &[&[]]),
        ),
        (
            "query that returns an instant vector with no series",
            query_request(
                &planner,
                "my_non_existent_series + 0.123",
                range,
                false,
                true,
                1,
                &[&[]],
            ),
        ),
        (
            "series metadata batching",
            query_request_with_metadata_batch(
                &planner,
                "my_three_item_series + 0.123",
                range,
                128,
                2,
            ),
        ),
    ];

    for (name, req) in cases {
        let (registry, request_metrics, server_metrics) = new_metrics();
        let stream = Arc::new(MockStream::new(registry));
        let dispatcher = Dispatcher::new(
            Some(Arc::new(engine.clone())),
            Some(Arc::clone(&queryable)),
            request_metrics,
            server_metrics,
            Arc::new(NoopExtractor),
            Arc::new(NopLogger),
        );
        dispatcher.handle_protobuf(
            &tenant_context("tenant-1"),
            Some(&req),
            None,
            stream.clone(),
        );
        let actual = stream.messages();
        match name {
            "unknown payload type" => assert_eq!(
                vec![error_message(
                    QueryErrorType::BadData,
                    "unknown query request type \"grafana.com/something/unknown\"",
                )],
                actual
            ),
            "malformed payload type" => assert_eq!(
                vec![error_message(
                    QueryErrorType::BadData,
                    "malformed query request type \"unknown\": message type url \"unknown\" is invalid",
                )],
                actual
            ),
            "request with no nodes" => assert_eq!(
                vec![error_message(
                    QueryErrorType::BadData,
                    "request contains no nodes to evaluate",
                )],
                actual
            ),
            "query that returns an instant vector" => {
                assert_eq!(
                    Some(&series_metadata_message(
                        3,
                        vec![
                            metadata(Labels::from_pairs([("idx", "0")])),
                            metadata(Labels::from_pairs([("idx", "1")])),
                        ],
                    )),
                    actual.first()
                );
                let batches: Vec<Vec<Vec<FloatSample>>> = actual
                    .iter()
                    .filter_map(|message| match &message.data {
                        Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                            message: Some(ResponseMessage::InstantVectorSeriesData(data)),
                        })) => Some(
                            data.series
                                .iter()
                                .map(|series| series.floats.clone())
                                .collect(),
                        ),
                        _ => None,
                    })
                    .collect();
                assert_eq!(
                    vec![
                        vec![vec![
                            sample(0, 0.123),
                            sample(10_000, 1.123),
                            sample(20_000, 2.123)
                        ]],
                        vec![vec![
                            sample(0, 1.123),
                            sample(10_000, 3.123),
                            sample(20_000, 5.123)
                        ]],
                    ],
                    batches
                );
            }
            "query that returns an instant vector with no series" => assert_eq!(
                Some(&batched_series_metadata_message(3, 0, Vec::new())),
                actual.first()
            ),
            "series metadata batching" => {
                let metadata_batches: Vec<usize> = actual
                    .iter()
                    .filter_map(|message| match &message.data {
                        Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                            message: Some(ResponseMessage::SeriesMetadata(data)),
                        })) => Some(data.series.len()),
                        _ => None,
                    })
                    .collect();
                assert_eq!(vec![2, 1], metadata_batches);
                let data_batches: Vec<usize> = actual
                    .iter()
                    .filter_map(|message| match &message.data {
                        Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                            message: Some(ResponseMessage::InstantVectorSeriesData(data)),
                        })) => Some(data.series.len()),
                        _ => None,
                    })
                    .collect();
                assert_eq!(vec![3], data_batches);
            }
            _ => {}
        }
        if !name.starts_with("unknown")
            && !name.starts_with("malformed")
            && name != "request with no nodes"
        {
            assert!(actual.iter().any(|message| matches!(
                &message.data,
                Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                    message: Some(ResponseMessage::EvaluationCompleted(_))
                }))
            )));
        }
    }
}

// Upstream: pkg/querier/dispatcher_test.go::TestDispatcher_HandleProtobuf_WithDelayedNameRemovalEnabled
#[test]
fn test_dispatcher_handle_protobuf_with_delayed_name_removal_enabled() {
    let storage =
        mimir_streamingpromql::test_engine::load("load 1s\n  some_total{idx=\"0\"} 0+1x10\n")
            .expect("storage");
    let queryable: Arc<dyn mimir_storage::lazyquery::Queryable> =
        Arc::new(MemoryStorageQueryable { storage });
    let options = EngineOptions {
        enable_delayed_name_removal: true,
        enable_eliminate_deduplicate_and_merge: false,
        ..EngineOptions::default()
    };
    let engine = Engine::new(
        options.clone(),
        QueryLimits {
            enable_delayed_name_removal: true,
            ..QueryLimits::default()
        },
    )
    .expect("engine");
    let planner = engine.planner().clone();
    let time_range = QueryTimeRange::new_instant(9_000);
    for path in [
        &[][..],
        &["DeduplicateAndMerge", "DropName", "FunctionCall: rate(...)"][..],
    ] {
        let req = query_request(
            &planner,
            "rate(some_total[5s])",
            time_range,
            true,
            true,
            1,
            &[path],
        );
        let (_registry, request_metrics, server_metrics) = new_metrics();
        let stream = Arc::new(MockStream::new(Registry::new()));
        let dispatcher = Dispatcher::new(
            Some(Arc::new(engine.clone())),
            Some(Arc::clone(&queryable)),
            request_metrics,
            server_metrics,
            Arc::new(NoopExtractor),
            Arc::new(NopLogger),
        );
        dispatcher.handle_protobuf(
            &tenant_context("tenant-1"),
            Some(&req),
            None,
            stream.clone(),
        );
        let actual = stream.messages();
        assert!(
            actual.iter().any(|message| matches!(
                &message.data,
                Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                    message: Some(ResponseMessage::InstantVectorSeriesData(_))
                }))
            )),
            "{path:?}: {actual:#?}"
        );
    }
}

// Upstream: pkg/querier/dispatcher_test.go::TestDispatcher_MQEDisabled
#[test]
fn test_dispatcher_mqe_disabled() {
    let (_registry, request_metrics, server_metrics) = new_metrics();
    let dispatcher = Dispatcher::new(
        None,
        None,
        request_metrics,
        server_metrics,
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    );
    let req = encode_any(&EvaluateQueryRequest::default());
    let stream = Arc::new(MockStream::new(Registry::new()));
    dispatcher.handle_protobuf(&tenant_context("test"), Some(&req), None, stream.clone());
    assert_eq!(
        vec![error_message(QueryErrorType::NotFound, ERR_MQE_NOT_ENABLED)],
        stream.messages()
    );
}

struct NopLogger;
impl Logger for NopLogger {
    fn log(&self, _level: LogLevel, _kvs: &[(&str, &str)]) {}
}

// Upstream: pkg/querier/dispatcher_test.go::TestQueryResponseWriter_WriteError
#[test]
fn test_query_response_writer_write_error() {
    let cases = [
        (
            "generic error",
            APIErrorType::NotFound,
            "error with no type",
            QueryErrorType::NotFound,
            "error with no type",
        ),
        (
            "APIError instance",
            APIErrorType::NotFound,
            "error with 'too many requests' type",
            QueryErrorType::TooManyRequests,
            "error with 'too many requests' type",
        ),
        (
            "wrapped APIError instance",
            APIErrorType::NotFound,
            "wrapped: error with 'too large entry' type",
            QueryErrorType::TooLargeEntry,
            "wrapped: error with 'too large entry' type",
        ),
    ];
    for (name, fallback, message, expected_type, expected_message) in cases {
        let (_registry, request_metrics, server_metrics) = new_metrics();
        let stream = Arc::new(MockStream::new(Registry::new()));
        let mut writer = mimir_querier::dispatcher::QueryResponseWriter::new(
            stream.clone(),
            request_metrics,
            server_metrics,
            Arc::new(NopLogger),
        );
        writer.start("test-route", 123);
        let err: Box<dyn std::error::Error> = match name {
            "generic error" => Box::new(std::io::Error::new(std::io::ErrorKind::Other, message)),
            "APIError instance" => Box::new(APIError::new(
                if expected_type == QueryErrorType::TooManyRequests {
                    APIErrorType::TooManyRequests
                } else {
                    APIErrorType::TooLargeEntry
                },
                message,
            )),
            _ => Box::new(WrappedError {
                message: "wrapped".to_string(),
                inner: APIError::new(
                    APIErrorType::TooLargeEntry,
                    message.trim_start_matches("wrapped: "),
                ),
            }),
        };
        writer.write_error(fallback, err.as_ref());
        assert_eq!(
            vec![error_message(expected_type, expected_message)],
            stream.messages(),
            "{name}"
        );
    }
}

#[derive(Debug)]
struct WrappedError {
    message: String,
    inner: APIError,
}

impl std::fmt::Display for WrappedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.message, self.inner)
    }
}

impl std::error::Error for WrappedError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.inner)
    }
}

struct ErrorQueryable {
    err: String,
}

impl mimir_storage::lazyquery::Queryable for ErrorQueryable {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
    {
        Ok(Box::new(ErrorQuerier {
            err: self.err.clone(),
        }))
    }
}

struct ErrorQuerier {
    err: String,
}

impl mimir_storage::lazyquery::Querier for ErrorQuerier {
    fn select(
        &self,
        _ctx: &mimir_storage::lazyquery::Context,
        _sort_series: bool,
        _hints: Option<&mimir_storage::lazyquery::SelectHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Box<dyn mimir_storage::series::SeriesSet> {
        struct ErrSeriesSet(mimir_storage::series::StorageError);
        impl mimir_storage::series::SeriesSet for ErrSeriesSet {
            fn next(&mut self) -> bool {
                false
            }
            fn at(&mut self) -> Option<Arc<dyn mimir_storage::series::Series>> {
                None
            }
            fn err(&self) -> Option<mimir_storage::series::StorageError> {
                Some(self.0.clone().into())
            }
            fn warnings(&self) -> mimir_storage::series::Annotations {
                mimir_storage::series::Annotations::new()
            }
        }
        Box::new(ErrSeriesSet(self.err.clone().into()))
    }

    fn label_values(
        &self,
        _ctx: &mimir_storage::lazyquery::Context,
        _name: &str,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<
        (Vec<String>, mimir_storage::series::Annotations),
        mimir_storage::series::StorageError,
    > {
        Err(self.err.clone().into())
    }

    fn label_names(
        &self,
        _ctx: &mimir_storage::lazyquery::Context,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<
        (Vec<String>, mimir_storage::series::Annotations),
        mimir_storage::series::StorageError,
    > {
        Err(self.err.clone().into())
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

// Upstream: pkg/querier/dispatcher_test.go::TestDispatcher_RingErrorTranslation
#[test]
fn test_dispatcher_ring_error_translation() {
    let cases = [
        (
            "ring error - too many unhealthy instances",
            "too many unhealthy instances in the ring",
        ),
        (
            "ring error - too many unhealthy instances (wrapped)",
            "partition 1: too many unhealthy instances in the ring",
        ),
        ("ring error - empty ring", "empty ring"),
    ];
    let (engine, planner, _) = test_engine();
    for (name, storage_error) in cases {
        let req = query_request(
            &planner,
            "my_series",
            QueryTimeRange::new_instant(0),
            false,
            true,
            1,
            &[&[]],
        );
        let (_registry, request_metrics, server_metrics) = new_metrics();
        let stream = Arc::new(MockStream::new(Registry::new()));
        let dispatcher = Dispatcher::new(
            Some(Arc::new(engine.clone())),
            Some(Arc::new(ErrorQueryable {
                err: storage_error.to_string(),
            })),
            request_metrics,
            server_metrics,
            Arc::new(NoopExtractor),
            Arc::new(NopLogger),
        );
        dispatcher.handle_protobuf(
            &tenant_context("tenant-1"),
            Some(&req),
            None,
            stream.clone(),
        );
        let messages = stream.messages();
        assert_eq!(1, messages.len(), "{name}: {messages:#?}");
        let Some(Data::Error(error)) = &messages[0].data else {
            panic!("{name}: expected error, got {messages:#?}");
        };
        assert_eq!(QueryErrorType::Internal as i32, error.r#type, "{name}");
        assert!(error.message.contains(storage_error), "{name}: {error:?}");
    }
}

struct CountingQueryable {
    inner: MemoryStorageQueryable,
    queriers: std::sync::atomic::AtomicUsize,
}

impl mimir_storage::lazyquery::Queryable for CountingQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
    {
        self.queriers
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.inner.querier(mint, maxt)
    }
}

// Upstream: pkg/streamingpromql/engine.go materializeAndCreateEvaluator uses one Materializer for
// every node of an EvaluateQueryRequest, so nodes sharing a Duplicate share its buffer.
#[test]
fn test_dispatcher_nodes_share_duplicate_from_go_encoded_plan() {
    let fixture: serde_json::Value = serde_json::from_str(
        &std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../mimir-streamingpromql/tests/testdata/ours/go_encoded_plans/go_encoded_plans.json"
        ))
        .expect("fixture"),
    )
    .expect("fixture json");
    let plan = fixture["plans"]
        .as_array()
        .expect("plans")
        .iter()
        .find(|plan| plan["expr"] == "foo{a=\"1\"} * on (a) foo" && plan["instant"] == true)
        .expect("plan");
    let hex = plan["plan_hex"].as_str().expect("plan hex");
    let bytes: Vec<u8> = (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
        .collect();
    let encoded =
        mimir_proto::streamingpromqlpb::planning::EncodedQueryPlan::decode(bytes.as_slice())
            .expect("encoded plan");
    let children = encoded.nodes[encoded.root_node as usize].children.clone();
    assert_eq!(2, children.len());
    let request = encode_any(&EvaluateQueryRequest {
        plan: encoded.clone(),
        nodes: children
            .iter()
            .map(|node_index| mimir_proto::querierpb::EvaluationNode {
                node_index: *node_index,
                time_range: encoded.time_range.clone(),
            })
            .collect(),
        batch_size: 128,
        series_metadata_batch_size: 0,
        enable_per_node_annotations: false,
    });

    let storage = mimir_streamingpromql::test_engine::load(fixture["data"].as_str().expect("data"))
        .expect("storage");
    let queryable = Arc::new(CountingQueryable {
        inner: MemoryStorageQueryable { storage },
        queriers: std::sync::atomic::AtomicUsize::new(0),
    });
    let (engine, _, _) = test_engine();
    let (registry, request_metrics, server_metrics) = new_metrics();
    let stream = Arc::new(MockStream::new(registry));
    let dispatcher = Dispatcher::new(
        Some(Arc::new(engine)),
        Some(queryable.clone() as Arc<dyn mimir_storage::lazyquery::Queryable>),
        request_metrics,
        server_metrics,
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    );
    dispatcher.handle_protobuf(
        &tenant_context("tenant-1"),
        Some(&request),
        None,
        stream.clone(),
    );

    let actual = stream.messages();
    assert!(
        !actual
            .iter()
            .any(|message| matches!(message.data, Some(Data::Error(_)))),
        "{actual:?}"
    );
    let series_per_node: Vec<(i64, i64)> = actual
        .iter()
        .filter_map(|message| match &message.data {
            Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::SeriesMetadata(data)),
            })) => Some((data.node_index, data.total_series_count_for_node)),
            _ => None,
        })
        .collect();
    assert_eq!(vec![(children[0], 1), (children[1], 4)], series_per_node);
    assert!(actual.iter().any(|message| matches!(
        &message.data,
        Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
            message: Some(ResponseMessage::EvaluationCompleted(_))
        }))
    )));
    assert_eq!(
        1,
        queryable.queriers.load(std::sync::atomic::Ordering::SeqCst)
    );
}

#[test]
fn test_dispatcher_storage_error_type_by_error_id() {
    let cases = [
        (
            "failed to fetch some blocks (err-mimir-store-consistency-check-failed). The failed blocks are: x",
            QueryErrorType::Internal,
        ),
        (
            "the bucket index is too old (err-mimir-bucket-index-too-old)",
            QueryErrorType::Internal,
        ),
        (
            "the query exceeded the maximum number of chunks (err-mimir-max-chunks-per-query)",
            QueryErrorType::Internal,
        ),
    ];
    let (engine, planner, _) = test_engine();
    for (storage_error, expected) in cases {
        let req = query_request(
            &planner,
            "my_series",
            QueryTimeRange::new_instant(0),
            false,
            true,
            1,
            &[&[]],
        );
        let (_registry, request_metrics, server_metrics) = new_metrics();
        let stream = Arc::new(MockStream::new(Registry::new()));
        let dispatcher = Dispatcher::new(
            Some(Arc::new(engine.clone())),
            Some(Arc::new(ErrorQueryable {
                err: storage_error.to_string(),
            })),
            request_metrics,
            server_metrics,
            Arc::new(NoopExtractor),
            Arc::new(NopLogger),
        );
        dispatcher.handle_protobuf(
            &tenant_context("tenant-1"),
            Some(&req),
            None,
            stream.clone(),
        );
        let messages = stream.messages();
        assert_eq!(1, messages.len(), "{storage_error}: {messages:#?}");
        let Some(Data::Error(error)) = &messages[0].data else {
            panic!("{storage_error}: expected error, got {messages:#?}");
        };
        assert_eq!(expected as i32, error.r#type, "{storage_error}");
    }
}

struct StalledQueryable {
    entered: Arc<std::sync::atomic::AtomicUsize>,
    exited: Arc<std::sync::atomic::AtomicUsize>,
    entered_notify: Arc<tokio::sync::Notify>,
}

impl mimir_storage::lazyquery::Queryable for StalledQueryable {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
    {
        Ok(Box::new(StalledQuerier {
            entered: Arc::clone(&self.entered),
            exited: Arc::clone(&self.exited),
            entered_notify: Arc::clone(&self.entered_notify),
        }))
    }
}

/// Models a store-gateway stream that never delivers: it only returns once the query's
/// cancellation fires, like the real stream reader does.
struct StalledQuerier {
    entered: Arc<std::sync::atomic::AtomicUsize>,
    exited: Arc<std::sync::atomic::AtomicUsize>,
    entered_notify: Arc<tokio::sync::Notify>,
}

impl mimir_storage::lazyquery::Querier for StalledQuerier {
    fn select(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        _sort_series: bool,
        _hints: Option<&mimir_storage::lazyquery::SelectHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Box<dyn mimir_storage::series::SeriesSet> {
        use std::sync::atomic::Ordering;
        struct ErrSeriesSet(mimir_storage::series::StorageError);
        impl mimir_storage::series::SeriesSet for ErrSeriesSet {
            fn next(&mut self) -> bool {
                false
            }
            fn at(&mut self) -> Option<Arc<dyn mimir_storage::series::Series>> {
                None
            }
            fn err(&self) -> Option<mimir_storage::series::StorageError> {
                Some(self.0.clone())
            }
            fn warnings(&self) -> mimir_storage::series::Annotations {
                mimir_storage::series::Annotations::new()
            }
        }
        self.entered.fetch_add(1, Ordering::SeqCst);
        self.entered_notify.notify_waiters();
        let cancel = mimir_querier::query_context::query_cancellation(&ctx.propagation)
            .expect("the dispatcher attaches the query cancellation");
        let started = std::time::Instant::now();
        while !cancel.is_cancelled() && started.elapsed() < Duration::from_secs(20) {
            std::thread::sleep(Duration::from_millis(2));
        }
        self.exited.fetch_add(1, Ordering::SeqCst);
        let err = match cancel.err() {
            Some(mimir_common::errors::ContextError::Canceled) => {
                let cause = cancel
                    .cause_error()
                    .unwrap_or_else(|| Arc::new(mimir_common::errors::ContextError::Canceled));
                mimir_storage::series::StorageError::new(
                    mimir_common::errors::ErrorWithStatus::new(
                        "context canceled",
                        tonic::Code::Cancelled,
                        None,
                    )
                    .with_underlying_arc(cause)
                    .with_ctx_err(mimir_common::errors::ContextError::Canceled),
                )
            }
            Some(mimir_common::errors::ContextError::DeadlineExceeded) => {
                let cause = cancel.cause_error().unwrap_or_else(|| {
                    Arc::new(mimir_common::errors::ContextError::DeadlineExceeded)
                });
                mimir_storage::series::StorageError::new(
                    mimir_common::errors::ErrorWithStatus::new(
                        "context deadline exceeded",
                        tonic::Code::DeadlineExceeded,
                        None,
                    )
                    .with_underlying_arc(cause)
                    .with_ctx_err(mimir_common::errors::ContextError::DeadlineExceeded),
                )
            }
            None => mimir_storage::series::StorageError::msg("stalled stream was never cancelled"),
        };
        Box::new(ErrSeriesSet(err))
    }

    fn label_values(
        &self,
        _ctx: &mimir_storage::lazyquery::Context,
        _name: &str,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<
        (Vec<String>, mimir_storage::series::Annotations),
        mimir_storage::series::StorageError,
    > {
        Err("unsupported".into())
    }

    fn label_names(
        &self,
        _ctx: &mimir_storage::lazyquery::Context,
        _hints: Option<&mimir_storage::lazyquery::LabelHints>,
        _matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<
        (Vec<String>, mimir_storage::series::Annotations),
        mimir_storage::series::StorageError,
    > {
        Err("unsupported".into())
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        Ok(())
    }
}

struct StalledRun {
    messages: Vec<QueryResultStreamRequest>,
    entered: usize,
    exited: usize,
}

enum WorkerCancelCause {
    Canceled(&'static str),
    DeadlineExceeded,
}

async fn run_stalled_query_with_cause(
    query_timeout: Option<Duration>,
    cancel_worker: Option<(Duration, WorkerCancelCause)>,
) -> StalledRun {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (engine, planner, _) = test_engine();
    let req = query_request(
        &planner,
        "my_series",
        QueryTimeRange::new_instant(0),
        false,
        true,
        1,
        &[&[]],
    );
    let entered = Arc::new(AtomicUsize::new(0));
    let exited = Arc::new(AtomicUsize::new(0));
    let entered_notify = Arc::new(tokio::sync::Notify::new());
    let (_registry, request_metrics, server_metrics) = new_metrics();
    let stream = Arc::new(MockStream::new(Registry::new()));
    let mut dispatcher = Dispatcher::new(
        Some(Arc::new(engine)),
        Some(Arc::new(StalledQueryable {
            entered: Arc::clone(&entered),
            exited: Arc::clone(&exited),
            entered_notify: Arc::clone(&entered_notify),
        })),
        request_metrics,
        server_metrics,
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    );
    if let Some(timeout) = query_timeout {
        dispatcher = dispatcher.with_query_timeout(timeout);
    }
    let worker_ctx = tenant_context("tenant-1");
    if let Some((after, cause)) = cancel_worker {
        let worker_ctx = worker_ctx.clone();
        let entered_flag = Arc::clone(&entered);
        let notify = Arc::clone(&entered_notify);
        tokio::spawn(async move {
            let mut waiter = std::pin::pin!(notify.notified());
            waiter.as_mut().enable();
            if entered_flag.load(Ordering::SeqCst) == 0 {
                waiter.await;
            }
            if !after.is_zero() {
                tokio::time::sleep(after).await;
            }
            match cause {
                WorkerCancelCause::Canceled(cause) => worker_ctx.cancel(cause),
                WorkerCancelCause::DeadlineExceeded => worker_ctx.cancel_with_error(
                    Arc::new(mimir_common::errors::ContextError::DeadlineExceeded),
                    mimir_querier::worker::context::WorkerEndReason::Deadline,
                ),
            }
        });
    }
    let handler_stream = stream.clone();
    let handler = tokio::task::spawn_blocking(move || {
        dispatcher.handle_protobuf(&worker_ctx, Some(&req), None, handler_stream);
    });
    tokio::time::timeout(Duration::from_secs(10), handler)
        .await
        .expect("the evaluation must unwind instead of wedging")
        .expect("handler");
    StalledRun {
        messages: stream.messages(),
        entered: entered.load(Ordering::SeqCst),
        exited: exited.load(Ordering::SeqCst),
    }
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_dispatcher_query_timeout_aborts_a_stalled_storage_stream() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let (engine, planner, _) = test_engine();
    let req = query_request(
        &planner,
        "my_series",
        QueryTimeRange::new_instant(0),
        false,
        true,
        1,
        &[&[]],
    );
    let entered = Arc::new(AtomicUsize::new(0));
    let exited = Arc::new(AtomicUsize::new(0));
    let entered_notify = Arc::new(tokio::sync::Notify::new());
    let (_registry, request_metrics, server_metrics) = new_metrics();
    let stream = Arc::new(MockStream::new(Registry::new()));
    let dispatcher = Dispatcher::new(
        Some(Arc::new(engine)),
        Some(Arc::new(StalledQueryable {
            entered: Arc::clone(&entered),
            exited: Arc::clone(&exited),
            entered_notify: Arc::clone(&entered_notify),
        })),
        request_metrics,
        server_metrics,
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    )
    .with_query_timeout(Duration::from_secs(5));
    let worker_ctx = tenant_context("tenant-1");
    let handler_stream = stream.clone();
    let mut entered_wait = std::pin::pin!(entered_notify.notified());
    entered_wait.as_mut().enable();
    let handler = tokio::task::spawn_blocking(move || {
        dispatcher.handle_protobuf(&worker_ctx, Some(&req), None, handler_stream);
    });
    if entered.load(Ordering::SeqCst) == 0 {
        entered_wait.await;
    }
    assert_eq!(
        1,
        entered.load(Ordering::SeqCst),
        "must enter stalled storage before deadline"
    );
    // Advance paused runtime clock past the 5s local deadline only after storage entry.
    let wall_before_advance = std::time::Instant::now();
    tokio::time::advance(Duration::from_secs(6)).await;
    handler.await.expect("handler");
    assert!(
        wall_before_advance.elapsed() < Duration::from_secs(2),
        "paused virtual clock advance must cancel immediately without waiting for 5s real wall clock (took {:?})",
        wall_before_advance.elapsed()
    );
    assert_eq!(1, entered.load(Ordering::SeqCst));
    assert_eq!(
        1,
        exited.load(Ordering::SeqCst),
        "stalled storage stream must unwind cleanly"
    );
    let messages = stream.messages();
    assert_eq!(1, messages.len(), "{messages:#?}");
    let Some(Data::Error(error)) = &messages[0].data else {
        panic!("expected a timeout error, got {messages:#?}");
    };
    assert_eq!(QueryErrorType::Internal as i32, error.r#type, "{error:?}");
    assert_eq!(error.message, "context deadline exceeded");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_dispatcher_already_canceled_parent_beats_ready_local_timer() {
    let (engine, planner, _) = test_engine();
    let req = query_request(
        &planner,
        "my_series",
        QueryTimeRange::new_instant(0),
        false,
        true,
        1,
        &[&[]],
    );
    let (_registry, request_metrics, server_metrics) = new_metrics();
    let stream = Arc::new(MockStream::new(Registry::new()));
    let dispatcher = Dispatcher::new(
        Some(Arc::new(engine)),
        Some(Arc::new(StalledQueryable {
            entered: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            exited: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            entered_notify: Arc::new(tokio::sync::Notify::new()),
        })),
        request_metrics,
        server_metrics,
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    )
    .with_query_timeout(Duration::from_nanos(1));
    let worker_ctx = tenant_context("tenant-1");
    worker_ctx.cancel_with_error(
        Arc::new(mimir_common::errors::ContextError::DeadlineExceeded),
        mimir_querier::worker::context::WorkerEndReason::Deadline,
    );
    let handler_stream = stream.clone();
    tokio::task::spawn_blocking(move || {
        dispatcher.handle_protobuf(&worker_ctx, Some(&req), None, handler_stream);
    })
    .await
    .expect("handler");
    let messages = stream.messages();
    assert_eq!(1, messages.len(), "{messages:#?}");
    let Some(Data::Error(error)) = &messages[0].data else {
        panic!("expected a timeout error, got {messages:#?}");
    };
    assert_eq!(QueryErrorType::Internal as i32, error.r#type, "{error:?}");
    assert_eq!(error.message, "context deadline exceeded");
}

#[tokio::test(flavor = "current_thread", start_paused = true)]
async fn test_dispatcher_storage_error_not_overwritten_when_local_timer_fires_during_unwind() {
    struct RacingErrorQueryable {
        returned_notify: Arc<tokio::sync::Notify>,
        allow_finish: Arc<tokio::sync::Notify>,
    }
    struct RacingErrorQuerier {
        returned_notify: Arc<tokio::sync::Notify>,
        allow_finish: Arc<tokio::sync::Notify>,
    }
    struct RacingErrSeriesSet(mimir_storage::series::StorageError);
    impl mimir_storage::series::SeriesSet for RacingErrSeriesSet {
        fn next(&mut self) -> bool {
            false
        }
        fn at(&mut self) -> Option<Arc<dyn mimir_storage::series::Series>> {
            None
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            Some(self.0.clone().into())
        }
        fn warnings(&self) -> mimir_storage::series::Annotations {
            mimir_storage::series::Annotations::new()
        }
    }
    impl mimir_storage::lazyquery::Queryable for RacingErrorQueryable {
        fn querier(
            &self,
            _: i64,
            _: i64,
        ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
        {
            Ok(Box::new(RacingErrorQuerier {
                returned_notify: Arc::clone(&self.returned_notify),
                allow_finish: Arc::clone(&self.allow_finish),
            }))
        }
    }
    impl mimir_storage::lazyquery::Querier for RacingErrorQuerier {
        fn select(
            &self,
            _: &mimir_storage::lazyquery::Context,
            _: bool,
            _: Option<&mimir_storage::lazyquery::SelectHints>,
            _: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Box<dyn mimir_storage::series::SeriesSet> {
            self.returned_notify.notify_one();
            tokio::runtime::Handle::current().block_on(self.allow_finish.notified());
            // Return an independent storage timeout error AFTER the local timer has fired.
            Box::new(RacingErrSeriesSet(
                mimir_storage::series::StorageError::new(
                    mimir_common::errors::promql::ErrQueryTimeout("storage select".to_string()),
                ),
            ))
        }
        fn label_values(
            &self,
            _: &mimir_storage::lazyquery::Context,
            _: &str,
            _: Option<&mimir_storage::lazyquery::LabelHints>,
            _: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<
            (Vec<String>, mimir_storage::series::Annotations),
            mimir_storage::series::StorageError,
        > {
            Ok((Vec::new(), mimir_storage::series::Annotations::new()))
        }
        fn label_names(
            &self,
            _: &mimir_storage::lazyquery::Context,
            _: Option<&mimir_storage::lazyquery::LabelHints>,
            _: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<
            (Vec<String>, mimir_storage::series::Annotations),
            mimir_storage::series::StorageError,
        > {
            Ok((Vec::new(), mimir_storage::series::Annotations::new()))
        }
        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    let (engine, planner, _) = test_engine();
    let req = query_request(
        &planner,
        "my_series",
        QueryTimeRange::new_instant(0),
        false,
        true,
        1,
        &[&[]],
    );
    let returned_notify = Arc::new(tokio::sync::Notify::new());
    let allow_finish = Arc::new(tokio::sync::Notify::new());
    let (_registry, request_metrics, server_metrics) = new_metrics();
    let stream = Arc::new(MockStream::new(Registry::new()));
    let dispatcher = Dispatcher::new(
        Some(Arc::new(engine)),
        Some(Arc::new(RacingErrorQueryable {
            returned_notify: Arc::clone(&returned_notify),
            allow_finish: Arc::clone(&allow_finish),
        })),
        request_metrics,
        server_metrics,
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    )
    .with_query_timeout(Duration::from_secs(5));
    let worker_ctx = tenant_context("tenant-1");
    let handler_stream = stream.clone();
    let handler = tokio::task::spawn_blocking(move || {
        dispatcher.handle_protobuf(&worker_ctx, Some(&req), None, handler_stream);
    });
    returned_notify.notified().await;
    // Fire local timer while storage select is unwinding with its own error.
    tokio::time::advance(Duration::from_secs(6)).await;
    tokio::task::yield_now().await;
    allow_finish.notify_one();
    handler.await.expect("handler");
    let messages = stream.messages();
    assert_eq!(1, messages.len(), "{messages:#?}");
    let Some(Data::Error(error)) = &messages[0].data else {
        panic!("expected a timeout error, got {messages:#?}");
    };
    assert_eq!(QueryErrorType::Timeout as i32, error.r#type, "{error:?}");
    assert_eq!(error.message, "query timed out in storage select");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_dispatcher_inherited_deadline_returns_storage_internal_not_local_timeout() {
    let run = run_stalled_query_with_cause(
        Some(Duration::from_secs(60)),
        Some((Duration::ZERO, WorkerCancelCause::DeadlineExceeded)),
    )
    .await;
    assert_eq!(1, run.entered);
    assert_eq!(run.entered, run.exited, "a storage stream is still stuck");
    assert_eq!(1, run.messages.len(), "{:#?}", run.messages);
    let Some(Data::Error(error)) = &run.messages[0].data else {
        panic!("expected a timeout error, got {:#?}", run.messages);
    };
    assert_eq!(QueryErrorType::Internal as i32, error.r#type, "{error:?}");
    assert_eq!(error.message, "context deadline exceeded");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_dispatcher_storage_query_timeout_remains_timeout() {
    struct TimeoutStorageQueryable;
    struct TimeoutStorageQuerier;
    struct TimeoutSeriesSet;
    impl mimir_storage::series::SeriesSet for TimeoutSeriesSet {
        fn next(&mut self) -> bool {
            false
        }
        fn at(&mut self) -> Option<Arc<dyn mimir_storage::series::Series>> {
            None
        }
        fn err(&self) -> Option<mimir_storage::series::StorageError> {
            Some(mimir_storage::series::StorageError::new(
                mimir_common::errors::promql::ErrQueryTimeout("storage select".to_string()),
            ))
        }
        fn warnings(&self) -> mimir_storage::series::Annotations {
            mimir_storage::series::Annotations::new()
        }
    }
    impl mimir_storage::lazyquery::Queryable for TimeoutStorageQueryable {
        fn querier(
            &self,
            _: i64,
            _: i64,
        ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
        {
            Ok(Box::new(TimeoutStorageQuerier))
        }
    }
    impl mimir_storage::lazyquery::Querier for TimeoutStorageQuerier {
        fn select(
            &self,
            _: &mimir_storage::lazyquery::Context,
            _: bool,
            _: Option<&mimir_storage::lazyquery::SelectHints>,
            _: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Box<dyn mimir_storage::series::SeriesSet> {
            Box::new(TimeoutSeriesSet)
        }
        fn label_values(
            &self,
            _: &mimir_storage::lazyquery::Context,
            _: &str,
            _: Option<&mimir_storage::lazyquery::LabelHints>,
            _: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<
            (Vec<String>, mimir_storage::series::Annotations),
            mimir_storage::series::StorageError,
        > {
            Ok((Vec::new(), mimir_storage::series::Annotations::new()))
        }
        fn label_names(
            &self,
            _: &mimir_storage::lazyquery::Context,
            _: Option<&mimir_storage::lazyquery::LabelHints>,
            _: &[mimir_tsdb::matcher::LabelMatcher],
        ) -> Result<
            (Vec<String>, mimir_storage::series::Annotations),
            mimir_storage::series::StorageError,
        > {
            Ok((Vec::new(), mimir_storage::series::Annotations::new()))
        }
        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    let (engine, planner, _) = test_engine();
    let req = query_request(
        &planner,
        "my_series",
        QueryTimeRange::new_instant(0),
        false,
        true,
        1,
        &[&[]],
    );
    let (_registry, request_metrics, server_metrics) = new_metrics();
    let stream = Arc::new(MockStream::new(Registry::new()));
    let dispatcher = Dispatcher::new(
        Some(Arc::new(engine)),
        Some(Arc::new(TimeoutStorageQueryable)),
        request_metrics,
        server_metrics,
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    )
    .with_query_timeout(Duration::from_secs(60));
    let worker_ctx = tenant_context("tenant-1");
    let handler_stream = stream.clone();
    tokio::task::spawn_blocking(move || {
        dispatcher.handle_protobuf(&worker_ctx, Some(&req), None, handler_stream);
    })
    .await
    .expect("handler");
    let messages = stream.messages();
    assert_eq!(1, messages.len(), "{messages:#?}");
    let Some(Data::Error(error)) = &messages[0].data else {
        panic!("expected a timeout error, got {messages:#?}");
    };
    assert_eq!(QueryErrorType::Timeout as i32, error.r#type, "{error:?}");
    assert_eq!(error.message, "query timed out in storage select");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_dispatcher_worker_cancellation_aborts_a_stalled_storage_stream() {
    let run = run_stalled_query_with_cause(
        Some(Duration::from_secs(60)),
        Some((
            Duration::ZERO,
            WorkerCancelCause::Canceled("query cancelled by the frontend"),
        )),
    )
    .await;
    assert_eq!(1, run.entered);
    assert_eq!(run.entered, run.exited, "a storage stream is still stuck");
    assert_eq!(1, run.messages.len(), "{:#?}", run.messages);
    let Some(Data::Error(error)) = &run.messages[0].data else {
        panic!("expected a canceled error, got {:#?}", run.messages);
    };
    assert_eq!(QueryErrorType::Canceled as i32, error.r#type, "{error:?}");
    assert_eq!(error.message, "context canceled");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_dispatcher_zero_query_timeout_disables_the_deadline() {
    let run = run_stalled_query_with_cause(
        Some(Duration::ZERO),
        Some((
            Duration::from_millis(50),
            WorkerCancelCause::Canceled("query cancelled by the frontend"),
        )),
    )
    .await;
    assert_eq!(1, run.entered);
    assert_eq!(run.entered, run.exited);
    let Some(Data::Error(error)) = &run.messages[0].data else {
        panic!("expected a canceled error, got {:#?}", run.messages);
    };
    assert_eq!(QueryErrorType::Canceled as i32, error.r#type, "{error:?}");
    assert_eq!(error.message, "context canceled");
}

struct CancelOnIterateSeries {
    inner: Arc<dyn mimir_storage::series::Series>,
    cancel: mimir_querier::block_streaming::StreamContext,
}

impl mimir_storage::series::Series for CancelOnIterateSeries {
    fn labels(&self) -> Labels {
        self.inner.labels()
    }

    fn iterator(&self) -> Box<dyn mimir_storage::series::SeriesIterator> {
        self.cancel.cancel_with_error(
            std::sync::Arc::new(mimir_common::errors::ContextError::Canceled),
            mimir_querier::block_streaming::EndReason::Canceled,
        );
        self.inner.iterator()
    }
}

struct CancelOnLastSeriesQueryable {
    inner: MemoryStorageQueryable,
    last_idx: &'static str,
}

impl mimir_storage::lazyquery::Queryable for CancelOnLastSeriesQueryable {
    fn querier(
        &self,
        mint: i64,
        maxt: i64,
    ) -> Result<Box<dyn mimir_storage::lazyquery::Querier>, mimir_storage::series::StorageError>
    {
        Ok(Box::new(CancelOnLastSeriesQuerier {
            inner: self.inner.querier(mint, maxt)?,
            last_idx: self.last_idx,
        }))
    }
}

struct CancelOnLastSeriesQuerier {
    inner: Box<dyn mimir_storage::lazyquery::Querier>,
    last_idx: &'static str,
}

impl mimir_storage::lazyquery::Querier for CancelOnLastSeriesQuerier {
    fn select(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        sort_series: bool,
        hints: Option<&mimir_storage::lazyquery::SelectHints>,
        matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Box<dyn mimir_storage::series::SeriesSet> {
        let cancel = mimir_querier::query_context::query_cancellation(&ctx.propagation)
            .expect("the dispatcher attaches the query cancellation");
        let mut set = self.inner.select(ctx, sort_series, hints, matchers);
        let mut series: Vec<Arc<dyn mimir_storage::series::Series>> = Vec::new();
        while set.next() {
            let Some(item) = set.at() else { continue };
            if item.labels().get("idx") == self.last_idx {
                series.push(Arc::new(CancelOnIterateSeries {
                    inner: item,
                    cancel: cancel.clone(),
                }));
            } else {
                series.push(item);
            }
        }
        Box::new(mimir_storage::series::ConcreteSeriesSet::from_sorted_series(series))
    }

    fn label_values(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        name: &str,
        hints: Option<&mimir_storage::lazyquery::LabelHints>,
        matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<
        (Vec<String>, mimir_storage::series::Annotations),
        mimir_storage::series::StorageError,
    > {
        self.inner.label_values(ctx, name, hints, matchers)
    }

    fn label_names(
        &self,
        ctx: &mimir_storage::lazyquery::Context,
        hints: Option<&mimir_storage::lazyquery::LabelHints>,
        matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<
        (Vec<String>, mimir_storage::series::Annotations),
        mimir_storage::series::StorageError,
    > {
        self.inner.label_names(ctx, hints, matchers)
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        self.inner.close()
    }
}

#[test]
fn test_dispatcher_range_vector_cancelled_during_last_series_drain_reports_error() {
    let storage = mimir_streamingpromql::test_engine::load(
        r#"
load 10s
  my_series{idx="0"} 0+1x10
  my_series{idx="1"} 1+2x10
"#,
    )
    .expect("storage");
    let queryable: Arc<dyn mimir_storage::lazyquery::Queryable> =
        Arc::new(CancelOnLastSeriesQueryable {
            inner: MemoryStorageQueryable { storage },
            last_idx: "1",
        });
    let (engine, planner, _) = test_engine();
    let req = query_request(
        &planner,
        "my_series[20s]",
        QueryTimeRange::new_instant(0),
        false,
        true,
        1,
        &[&[]],
    );
    let (_registry, request_metrics, server_metrics) = new_metrics();
    let stream = Arc::new(MockStream::new(Registry::new()));
    let dispatcher = Dispatcher::new(
        Some(Arc::new(engine)),
        Some(queryable),
        request_metrics,
        server_metrics,
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    );
    dispatcher.handle_protobuf(
        &tenant_context("tenant-1"),
        Some(&req),
        None,
        stream.clone(),
    );

    let messages = stream.messages();
    let last = messages.last().expect("messages");
    let Some(Data::Error(error)) = &last.data else {
        panic!("expected a terminal timeout error, got {messages:#?}");
    };
    assert_eq!(QueryErrorType::Canceled as i32, error.r#type, "{error:?}");
    assert_eq!(error.message, "context canceled");
    assert!(
        !messages.iter().any(|message| matches!(
            message.data,
            Some(Data::EvaluateQueryResponse(EvaluateQueryResponse {
                message: Some(ResponseMessage::EvaluationCompleted(_))
            }))
        )),
        "a query cancelled mid-drain must not report success: {messages:#?}"
    );
}

#[test]
fn test_dispatcher_selector_stats_reach_worker_stats() {
    let storage = mimir_streamingpromql::test_engine::load(
        r#"
load 10s
  my_series{idx="0"} 0+1x10
  my_series{idx="1"} 1+2x10
"#,
    )
    .expect("storage");
    let queryable: Arc<dyn mimir_storage::lazyquery::Queryable> =
        Arc::new(MemoryStorageQueryable { storage });
    let (engine, planner, _) = test_engine();
    let req = query_request(
        &planner,
        "my_series",
        QueryTimeRange::new_instant(0),
        false,
        true,
        1,
        &[&[]],
    );
    let (registry, request_metrics, server_metrics) = new_metrics();
    let stream = Arc::new(MockStream::new(registry));
    let dispatcher = Dispatcher::new(
        Some(Arc::new(engine)),
        Some(queryable),
        request_metrics,
        server_metrics,
        Arc::new(NoopExtractor),
        Arc::new(NopLogger),
    );
    let stats = Arc::new(SafeStats::default());
    dispatcher.handle_protobuf(&stats_context(Arc::clone(&stats)), Some(&req), None, stream);

    assert!(
        stats.load_physical_samples_read() > 0,
        "physical samples read"
    );
    let seen = stats
        .load_seen_selector_cardinalities()
        .expect("the selector's cardinality must reach the worker stats");
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].series_count, 2);
    assert!(seen[0]
        .matchers
        .iter()
        .any(|matcher| matcher.name == "__name__" && matcher.value == "my_series"));
}
