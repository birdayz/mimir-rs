#![allow(warnings)]

//! Tests for pkg/querier/worker/scheduler_processor.go.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use bytes::Bytes;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::propagation::MapCarrier;
use mimir_proto::cortexpb::QueryErrorType;
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::{
    QueryResultMetadata, QueryResultRequest, QueryResultResponse, QueryResultStreamRequest,
};
use mimir_proto::httpgrpcpb::{Header, HttpRequest, HttpResponse};
use mimir_proto::querierpb;
use mimir_proto::schedulerpb::{scheduler_to_querier, QuerierToScheduler, SchedulerToQuerier};
use mimir_querier::stats::SafeStats;
use mimir_querier::worker::config::Config;
use mimir_querier::worker::context::{nop_logger, WorkerContext};
use mimir_querier::worker::processor::{BoxError, ProtobufRequestHandler, RequestHandler};
use mimir_querier::worker::scheduler_processor::{
    remove_streaming_header, response_size, run_http_request, SchedulerProcessor,
    RESPONSE_STREAMING_BODY_CHUNK_SIZE_BYTES, RESPONSE_STREAMING_ENABLED_HEADER,
};
use mimir_querier::worker::stream_writer::{
    is_already_failed, FrontendClient, FrontendClientPool, FrontendResultStream, GrpcStreamWriter,
    QueryResultWriter, MAX_NOTIFY_FRONTEND_RETRIES,
};

struct MockHttpHandler {
    response: StdMutex<HttpResponse>,
}

#[async_trait]
impl RequestHandler for MockHttpHandler {
    async fn handle(
        &self,
        _ctx: &WorkerContext,
        _request: &HttpRequest,
    ) -> Result<HttpResponse, BoxError> {
        Ok(self.response.lock().unwrap().clone())
    }
}

struct MockProtobufHandler;

#[async_trait]
impl ProtobufRequestHandler for MockProtobufHandler {
    async fn handle_protobuf(
        &self,
        _ctx: &WorkerContext,
        _payload: Option<&mimir_proto::prost_types::Any>,
        _metadata: MapCarrier,
        _stream: Arc<dyn QueryResultWriter>,
    ) {
    }
}

fn processor_with_response(response: HttpResponse) -> Arc<SchedulerProcessor> {
    let http_handler = Arc::new(MockHttpHandler {
        response: StdMutex::new(response),
    });
    SchedulerProcessor::new(
        &Config::default(),
        http_handler,
        Arc::new(MockProtobufHandler),
        nop_logger(),
        None,
    )
}

struct MockFrontendClient {
    inner: Arc<MockFrontendInner>,
    stream_fail_remaining: Arc<AtomicUsize>,
    send_fail_remaining: Arc<AtomicUsize>,
    stream: Arc<MockFrontendResultStream>,
}

#[derive(Default)]
struct MockFrontendInner {
    queried: AtomicUsize,
    sent_messages: StdMutex<Vec<QueryResultStreamRequest>>,
    closed: AtomicBool,
    retrieved: AtomicUsize,
    responses: StdMutex<Vec<(u64, HttpResponse)>>,
}

struct MockFrontendResultStream {
    inner: Arc<MockFrontendInner>,
    send_fail_remaining: Arc<AtomicUsize>,
    closed: AtomicBool,
}

#[async_trait]
impl FrontendResultStream for MockFrontendResultStream {
    async fn send(&self, message: QueryResultStreamRequest) -> Result<(), BoxError> {
        if self.send_fail_remaining.load(Ordering::Acquire) > 0 {
            self.send_fail_remaining.fetch_sub(1, Ordering::AcqRel);
            return Err("calling Send failed".into());
        }
        self.inner.sent_messages.lock().unwrap().push(message);
        Ok(())
    }

    async fn close_and_recv(&self) -> Result<QueryResultResponse, BoxError> {
        self.closed.store(true, Ordering::Release);
        Ok(QueryResultResponse {})
    }
}

#[async_trait]
impl FrontendClient for MockFrontendClient {
    async fn query_result(
        &self,
        request: QueryResultRequest,
    ) -> Result<QueryResultResponse, BoxError> {
        self.inner.queried.fetch_add(1, Ordering::AcqRel);
        let response = request.http_response.unwrap_or_default();
        self.inner
            .sent_messages
            .lock()
            .unwrap()
            .push(QueryResultStreamRequest {
                query_id: request.query_id,
                data: Some(Data::Metadata(QueryResultMetadata {
                    code: response.code,
                    headers: response.headers.clone(),
                    stats: request.stats,
                })),
            });
        self.inner
            .responses
            .lock()
            .unwrap()
            .push((request.query_id, response));
        Ok(QueryResultResponse {})
    }

    async fn query_result_stream(
        &self,
        _ctx: &WorkerContext,
    ) -> Result<Arc<dyn FrontendResultStream>, BoxError> {
        if self.stream_fail_remaining.load(Ordering::Acquire) > 0 {
            self.stream_fail_remaining.fetch_sub(1, Ordering::AcqRel);
            return Err("calling QueryResultStream failed".into());
        }
        Ok(self.stream.clone())
    }

    fn close(&self) {}
}

struct MockFrontendClientPool {
    client_fail_remaining: Arc<AtomicUsize>,
    stream_fail_remaining: Arc<AtomicUsize>,
    send_fail_remaining: Arc<AtomicUsize>,
    retrieved: AtomicUsize,
    inner: Arc<MockFrontendInner>,
    stream: Arc<MockFrontendResultStream>,
}

impl MockFrontendClientPool {
    fn new() -> Self {
        let inner = Arc::new(MockFrontendInner::default());
        let send_fail_remaining = Arc::new(AtomicUsize::new(0));
        let stream = Arc::new(MockFrontendResultStream {
            inner: inner.clone(),
            send_fail_remaining: send_fail_remaining.clone(),
            closed: AtomicBool::new(false),
        });
        Self {
            client_fail_remaining: Arc::new(AtomicUsize::new(0)),
            stream_fail_remaining: Arc::new(AtomicUsize::new(0)),
            send_fail_remaining,
            retrieved: AtomicUsize::new(0),
            inner,
            stream,
        }
    }
}

#[async_trait]
impl FrontendClientPool for MockFrontendClientPool {
    async fn get_client_for(&self, _address: &str) -> Result<Arc<dyn FrontendClient>, BoxError> {
        self.retrieved.fetch_add(1, Ordering::AcqRel);
        if self.client_fail_remaining.load(Ordering::Acquire) > 0 {
            self.client_fail_remaining.fetch_sub(1, Ordering::AcqRel);
            return Err("calling GetClientFor failed".into());
        }
        Ok(Arc::new(MockFrontendClient {
            inner: self.inner.clone(),
            stream_fail_remaining: self.stream_fail_remaining.clone(),
            send_fail_remaining: self.send_fail_remaining.clone(),
            stream: self.stream.clone(),
        }))
    }
}

fn test_streaming_message(value: &str) -> QueryResultStreamRequest {
    QueryResultStreamRequest {
        query_id: 0,
        data: Some(Data::EvaluateQueryResponse(
            querierpb::EvaluateQueryResponse {
                message: Some(querierpb::evaluate_query_response::Message::StringValue(
                    querierpb::EvaluateQueryResponseStringValue {
                        node_index: 0,
                        value: value.to_string(),
                    },
                )),
            },
        )),
    }
}

fn test_error_message(message: &str) -> QueryResultStreamRequest {
    QueryResultStreamRequest {
        query_id: 0,
        data: Some(Data::Error(querierpb::Error {
            r#type: QueryErrorType::NotAcceptable as i32,
            message: message.to_string(),
        })),
    }
}

fn writer_with_pool(pool: Arc<MockFrontendClientPool>) -> GrpcStreamWriter {
    GrpcStreamWriter::new(
        1234,
        "the-query-frontend:1234".to_string(),
        pool,
        nop_logger(),
    )
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestGrpcStreamWriter_HappyPath
#[tokio::test]
async fn test_grpc_stream_writer_happy_path() {
    let pool = Arc::new(MockFrontendClientPool::new());
    let writer = writer_with_pool(pool.clone());
    let ctx = WorkerContext::background();

    let msg1 = test_streaming_message("first message");
    writer.write(&ctx, msg1.clone()).await.unwrap();
    let msg2 = test_streaming_message("second message");
    writer.write(&ctx, msg2.clone()).await.unwrap();
    writer.close(&ctx).await;

    let sent = pool.inner.sent_messages.lock().unwrap();
    assert_eq!(sent.len(), 2);
    assert_eq!(
        sent[0],
        QueryResultStreamRequest {
            query_id: 1234,
            ..msg1
        }
    );
    assert_eq!(
        sent[1],
        QueryResultStreamRequest {
            query_id: 1234,
            ..msg2
        }
    );
    assert!(pool.stream.closed.load(Ordering::Acquire));
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestGrpcStreamWriter_InitialSendSucceedsAfterRetry
#[tokio::test]
async fn test_grpc_stream_writer_initial_send_succeeds_after_retry() {
    let cases = [
        (1, 0, 0),
        (0, 1, 0),
        (0, 0, 1),
        (MAX_NOTIFY_FRONTEND_RETRIES - 1, 0, 0),
        (0, MAX_NOTIFY_FRONTEND_RETRIES - 1, 0),
        (0, 0, MAX_NOTIFY_FRONTEND_RETRIES - 1),
        (1, 1, 1),
    ];

    for (client_failures, stream_failures, send_failures) in cases {
        let pool = Arc::new(MockFrontendClientPool::new());
        pool.client_fail_remaining
            .store(client_failures, Ordering::Release);
        pool.stream_fail_remaining
            .store(stream_failures, Ordering::Release);
        pool.send_fail_remaining
            .store(send_failures, Ordering::Release);
        let writer = writer_with_pool(pool.clone());
        let ctx = WorkerContext::background();

        let msg1 = test_streaming_message("first message");
        writer.write(&ctx, msg1.clone()).await.unwrap();
        let expected_attempts = client_failures + stream_failures + send_failures + 1;
        assert_eq!(pool.retrieved.load(Ordering::Acquire), expected_attempts);
        assert_eq!(
            pool.inner.sent_messages.lock().unwrap().as_slice(),
            &[QueryResultStreamRequest {
                query_id: 1234,
                ..msg1
            }]
        );

        let msg2 = test_streaming_message("second message");
        writer.write(&ctx, msg2.clone()).await.unwrap();
        let msg3 = test_streaming_message("third message");
        writer.write(&ctx, msg3.clone()).await.unwrap();
        writer.close(&ctx).await;
        assert_eq!(pool.retrieved.load(Ordering::Acquire), expected_attempts);
        assert!(pool.stream.closed.load(Ordering::Acquire));
    }
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestGrpcStreamWriter_InitialSendFails_SendingSubsequentNonErrorMessage
#[tokio::test]
async fn test_grpc_stream_writer_initial_send_fails_subsequent_non_error() {
    let cases = [
        (MAX_NOTIFY_FRONTEND_RETRIES, 0, 0),
        (0, MAX_NOTIFY_FRONTEND_RETRIES, 0),
        (0, 0, MAX_NOTIFY_FRONTEND_RETRIES),
        (1, 1, MAX_NOTIFY_FRONTEND_RETRIES - 2),
    ];

    for (client_failures, stream_failures, send_failures) in cases {
        let pool = Arc::new(MockFrontendClientPool::new());
        pool.client_fail_remaining
            .store(client_failures, Ordering::Release);
        pool.stream_fail_remaining
            .store(stream_failures, Ordering::Release);
        pool.send_fail_remaining
            .store(send_failures, Ordering::Release);
        let writer = writer_with_pool(pool.clone());
        let ctx = WorkerContext::background();

        assert!(writer
            .write(&ctx, test_streaming_message("first"))
            .await
            .is_err());
        let attempts = client_failures + stream_failures + send_failures;
        assert_eq!(pool.retrieved.load(Ordering::Acquire), attempts);
        assert!(pool.inner.sent_messages.lock().unwrap().is_empty());

        let err = writer
            .write(&ctx, test_streaming_message("second"))
            .await
            .unwrap_err();
        assert!(is_already_failed(err.as_ref()));
        assert_eq!(pool.retrieved.load(Ordering::Acquire), attempts);

        writer.close(&ctx).await;
        assert!(pool.inner.sent_messages.lock().unwrap().is_empty());
    }
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestGrpcStreamWriter_InitialSendFails_SendingSubsequentErrorMessage
#[tokio::test]
async fn test_grpc_stream_writer_initial_send_fails_subsequent_error() {
    let cases = [
        (MAX_NOTIFY_FRONTEND_RETRIES, 0, 0),
        (0, MAX_NOTIFY_FRONTEND_RETRIES, 0),
        (0, 0, MAX_NOTIFY_FRONTEND_RETRIES),
        (1, 1, MAX_NOTIFY_FRONTEND_RETRIES - 2),
    ];

    for (client_failures, stream_failures, send_failures) in cases {
        let pool = Arc::new(MockFrontendClientPool::new());
        pool.client_fail_remaining
            .store(client_failures, Ordering::Release);
        pool.stream_fail_remaining
            .store(stream_failures, Ordering::Release);
        pool.send_fail_remaining
            .store(send_failures, Ordering::Release);
        let writer = writer_with_pool(pool.clone());
        let ctx = WorkerContext::background();

        assert!(writer
            .write(&ctx, test_streaming_message("first"))
            .await
            .is_err());
        let attempts = client_failures + stream_failures + send_failures;
        assert_eq!(pool.retrieved.load(Ordering::Acquire), attempts);
        assert!(pool.inner.sent_messages.lock().unwrap().is_empty());

        let msg = test_error_message("something went wrong");
        writer.write(&ctx, msg.clone()).await.unwrap();
        writer.close(&ctx).await;
        assert_eq!(
            pool.inner.sent_messages.lock().unwrap().as_slice(),
            &[QueryResultStreamRequest {
                query_id: 1234,
                ..msg
            }]
        );
    }
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestGrpcStreamWriter_SubsequentSendFails
#[tokio::test]
async fn test_grpc_stream_writer_subsequent_send_fails() {
    let pool = Arc::new(MockFrontendClientPool::new());
    let writer = writer_with_pool(pool.clone());
    let ctx = WorkerContext::background();

    let msg1 = test_streaming_message("first message");
    writer.write(&ctx, msg1.clone()).await.unwrap();
    pool.send_fail_remaining.store(1, Ordering::Release);
    let err = writer
        .write(&ctx, test_streaming_message("second message"))
        .await
        .unwrap_err();
    assert_eq!(err.to_string(), "calling Send failed");
    assert_eq!(pool.retrieved.load(Ordering::Acquire), 1);

    let err = writer
        .write(&ctx, test_streaming_message("third message"))
        .await
        .unwrap_err();
    assert!(is_already_failed(err.as_ref()));
    assert_eq!(pool.retrieved.load(Ordering::Acquire), 1);

    writer.close(&ctx).await;
    assert!(pool.stream.closed.load(Ordering::Acquire));
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestGrpcStreamWriter_SubsequentSendFails_SendingSubsequentErrorMessage
#[tokio::test]
async fn test_grpc_stream_writer_subsequent_send_fails_sending_error() {
    let pool = Arc::new(MockFrontendClientPool::new());
    let writer = writer_with_pool(pool.clone());
    let ctx = WorkerContext::background();

    writer
        .write(&ctx, test_streaming_message("first message"))
        .await
        .unwrap();
    pool.send_fail_remaining.store(1, Ordering::Release);
    assert!(writer
        .write(&ctx, test_streaming_message("second message"))
        .await
        .is_err());
    let msg = test_error_message("something went wrong");
    writer.write(&ctx, msg.clone()).await.unwrap();

    writer.close(&ctx).await;
    assert!(pool
        .inner
        .sent_messages
        .lock()
        .unwrap()
        .contains(&QueryResultStreamRequest {
            query_id: 1234,
            ..msg
        }));
    assert!(pool.stream.closed.load(Ordering::Acquire));
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestGrpcStreamWriter_ClosedWithNoMessagesSent_HappyPath
#[tokio::test]
async fn test_grpc_stream_writer_closed_with_no_messages_happy_path() {
    let pool = Arc::new(MockFrontendClientPool::new());
    let writer = writer_with_pool(pool.clone());
    let ctx = WorkerContext::background();
    writer.close(&ctx).await;

    let expected = QueryResultStreamRequest {
        query_id: 1234,
        data: Some(Data::Error(querierpb::Error {
            r#type: QueryErrorType::Internal as i32,
            message: "query execution completed without sending any messages (this is a bug)"
                .to_string(),
        })),
    };
    assert_eq!(
        pool.inner.sent_messages.lock().unwrap().as_slice(),
        &[expected]
    );
    assert_eq!(pool.retrieved.load(Ordering::Acquire), 1);
    assert!(pool.stream.closed.load(Ordering::Acquire));
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestGrpcStreamWriter_ClosedWithNoMessageSent_SendingMessageFails
#[tokio::test]
async fn test_grpc_stream_writer_closed_with_no_messages_sending_fails() {
    let cases = [
        (MAX_NOTIFY_FRONTEND_RETRIES, 0, 0),
        (0, MAX_NOTIFY_FRONTEND_RETRIES, 0),
        (0, 0, MAX_NOTIFY_FRONTEND_RETRIES),
        (1, 1, MAX_NOTIFY_FRONTEND_RETRIES - 2),
    ];

    for (client_failures, stream_failures, send_failures) in cases {
        let pool = Arc::new(MockFrontendClientPool::new());
        pool.client_fail_remaining
            .store(client_failures, Ordering::Release);
        pool.stream_fail_remaining
            .store(stream_failures, Ordering::Release);
        pool.send_fail_remaining
            .store(send_failures, Ordering::Release);
        let writer = writer_with_pool(pool.clone());
        let ctx = WorkerContext::background();
        writer.close(&ctx).await;

        assert_eq!(
            pool.retrieved.load(Ordering::Acquire),
            client_failures + stream_failures + send_failures
        );
        assert!(pool.inner.sent_messages.lock().unwrap().is_empty());
    }
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestGrpcStreamWriter_CancelledRequestContext
#[tokio::test]
async fn test_grpc_stream_writer_cancelled_request_context() {
    let pool = Arc::new(MockFrontendClientPool::new());
    let writer = writer_with_pool(pool.clone());
    let ctx = WorkerContext::background();
    ctx.cancel("canceled");

    for text in ["first message", "second message", "third message"] {
        writer
            .write(&ctx, test_streaming_message(text))
            .await
            .unwrap();
    }
    writer.close(&ctx).await;

    assert_eq!(pool.inner.sent_messages.lock().unwrap().len(), 3);
    assert_eq!(pool.retrieved.load(Ordering::Acquire), 1);
    assert!(pool.stream.closed.load(Ordering::Acquire));
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestSchedulerProcessor_responseSize
#[test]
fn test_scheduler_processor_response_size() {
    let response = HttpResponse {
        code: 200,
        headers: vec![Header {
            key: "Header1".to_string(),
            values: vec!["x".repeat(500)],
        }],
        body: Bytes::from(vec![b'x'; 500]),
    };
    assert_eq!(response_size(&response), 1021);

    let mut headers = vec![
        Header {
            key: RESPONSE_STREAMING_ENABLED_HEADER.to_string(),
            values: vec!["true".to_string()],
        },
        Header {
            key: "other".to_string(),
            values: vec!["keep".to_string()],
        },
    ];
    assert!(remove_streaming_header(&mut headers));
    assert_eq!(headers.len(), 1);
    assert_eq!(headers[0].key, "other");
    assert!(!remove_streaming_header(&mut headers));
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestCreateSchedulerProcessor
#[tokio::test]
async fn test_create_scheduler_processor() {
    let mut cfg = Config::default();
    cfg.querier_id = "test".to_string();
    cfg.query_frontend_grpc_client_config
        .config
        .max_send_msg_size = 1024 * 1024;
    cfg.query_scheduler_grpc_client_config.max_send_msg_size = 5 * 1024;
    let processor = SchedulerProcessor::new(
        &cfg,
        Arc::new(MockHttpHandler {
            response: StdMutex::new(HttpResponse::default()),
        }),
        Arc::new(MockProtobufHandler),
        nop_logger(),
        None,
    );
    assert_eq!(processor.max_message_size(), 1024 * 1024);
    assert_eq!(
        processor.grpc_config.max_send_msg_size,
        cfg.query_frontend_grpc_client_config
            .config
            .max_send_msg_size
    );
}

struct RecordingLog {
    lines: StdMutex<Vec<String>>,
}

impl RecordingLog {
    fn new() -> Self {
        Self {
            lines: StdMutex::new(Vec::new()),
        }
    }
}

impl Logger for RecordingLog {
    fn log(&self, _level: LogLevel, kvs: &[(&str, &str)]) {
        let line = kvs
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join(" ");
        self.lines.lock().unwrap().push(line);
    }
}

struct MockQuerierLoopClient {
    messages: StdMutex<Vec<QuerierToScheduler>>,
    send_fail: AtomicBool,
    cancel_after: AtomicBool,
    first_response: AtomicBool,
    wait_for_recv: AtomicBool,
    stats_enabled: AtomicBool,
}

impl MockQuerierLoopClient {
    fn new() -> Self {
        Self {
            messages: StdMutex::new(Vec::new()),
            send_fail: AtomicBool::new(false),
            cancel_after: AtomicBool::new(false),
            first_response: AtomicBool::new(false),
            wait_for_recv: AtomicBool::new(false),
            stats_enabled: AtomicBool::new(true),
        }
    }
}

#[async_trait]
impl mimir_querier::worker::scheduler_processor::QuerierLoopClient for MockQuerierLoopClient {
    async fn send(&self, message: QuerierToScheduler) -> Result<(), BoxError> {
        self.messages.lock().unwrap().push(message);
        if self.send_fail.load(Ordering::Acquire) {
            return Err("send failed".into());
        }
        Ok(())
    }

    async fn recv(&self) -> Result<SchedulerToQuerier, BoxError> {
        if self.wait_for_recv.swap(false, Ordering::AcqRel) {
            return Ok(SchedulerToQuerier {
                query_id: 1,
                frontend_address: "frontend:1234".to_string(),
                user_id: "user-1".to_string(),
                stats_enabled: self.stats_enabled.load(Ordering::Acquire),
                queue_time_nanos: Duration::from_secs(3).as_nanos() as i64,
                root_query_id: String::new(),
                payload: Some(scheduler_to_querier::Payload::HttpRequest(
                    HttpRequest::default(),
                )),
            });
        }
        if self.first_response.swap(false, Ordering::AcqRel) {
            return Err(tonic::Status::cancelled("done").into());
        }
        Err("unused".into())
    }

    fn context(&self) -> WorkerContext {
        WorkerContext::background()
    }
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestSchedulerProcessor_QueryTime
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_scheduler_processor_query_time() {
    for stats_enabled in [true, false] {
        let (http_handler, seen) = RecordingHttpHandler::new();
        let mut processor = SchedulerProcessor::new(
            &Config {
                querier_id: "test-querier-id".to_string(),
                ..Config::default()
            },
            http_handler,
            Arc::new(MockProtobufHandler),
            nop_logger(),
            None,
        );
        let pool = Arc::new(MockFrontendClientPool::new());
        Arc::get_mut(&mut processor).unwrap().frontend_pool = pool;
        let processor = processor;
        let ctx = WorkerContext::background();
        let loop_client = Arc::new(MockQuerierLoopClient::new());
        loop_client
            .stats_enabled
            .store(stats_enabled, Ordering::Release);
        loop_client.cancel_after.store(true, Ordering::Release);
        loop_client.wait_for_recv.store(true, Ordering::Release);
        let worker = processor.clone();
        let loop_client_for_task = loop_client.clone();
        let ctx_for_task = ctx.clone();
        let handle = tokio::spawn(async move {
            let _ = worker
                .querier_loop(
                    &ctx_for_task,
                    loop_client_for_task,
                    "127.0.0.1",
                    &Arc::new(AtomicBool::new(false)),
                )
                .await;
        });
        let stats = seen.wait().await;
        ctx.cancel("done");
        let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
        assert_eq!(stats.is_some(), stats_enabled);
        if stats_enabled {
            assert_eq!(stats.unwrap().load_queue_time(), Duration::from_secs(3));
        } else {
            assert!(stats.is_none());
        }
    }
}

struct RecordingHttpHandler {
    seen: Arc<Recorded>,
}

/// The stats of the first handled request, like the Go test's handler running in lock step
/// with the worker.
#[derive(Default)]
struct Recorded {
    stats: StdMutex<Option<Option<Arc<SafeStats>>>>,
    called: tokio::sync::Notify,
}

impl Recorded {
    /// Waits for the handler to run. The deadline only bounds a hung test.
    async fn wait(&self) -> Option<Arc<SafeStats>> {
        let wait = async {
            loop {
                if let Some(stats) = self.stats.lock().unwrap().clone() {
                    return stats;
                }
                self.called.notified().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(60), wait)
            .await
            .expect("request handler never ran")
    }
}

impl RecordingHttpHandler {
    fn new() -> (Arc<Self>, Arc<Recorded>) {
        let seen = Arc::new(Recorded::default());
        (Arc::new(Self { seen: seen.clone() }), seen)
    }
}

#[async_trait]
impl RequestHandler for RecordingHttpHandler {
    async fn handle(
        &self,
        ctx: &WorkerContext,
        _request: &HttpRequest,
    ) -> Result<HttpResponse, BoxError> {
        self.seen.stats.lock().unwrap().get_or_insert(ctx.stats());
        self.seen.called.notify_one();
        Ok(HttpResponse::default())
    }
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestSchedulerProcessor_ResponseStream
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_scheduler_processor_response_stream() {
    let response = HttpResponse {
        code: 200,
        headers: vec![Header {
            key: RESPONSE_STREAMING_ENABLED_HEADER.to_string(),
            values: vec!["true".to_string()],
        }],
        body: Bytes::from(vec![b'a'; RESPONSE_STREAMING_BODY_CHUNK_SIZE_BYTES + 1]),
    };
    let mut processor = processor_with_response(response);
    processor.set_max_message_size(5 * RESPONSE_STREAMING_BODY_CHUNK_SIZE_BYTES);
    let pool = Arc::new(MockFrontendClientPool::new());
    Arc::get_mut(&mut processor).unwrap().frontend_pool = pool.clone();
    let logger: Arc<dyn Logger> = Arc::new(RecordingLog::new());
    run_http_request(
        &processor,
        &WorkerContext::background(),
        &logger,
        1,
        "frontend:1234",
        None,
        &HttpRequest::default(),
    )
    .await;

    let sent = pool.inner.sent_messages.lock().unwrap();
    assert_eq!(sent.len(), 3);
    assert!(matches!(sent[0].data, Some(Data::Metadata(_))));
    assert!(matches!(sent[1].data, Some(Data::Body(_))));
    assert!(matches!(sent[2].data, Some(Data::Body(_))));
    assert!(pool.stream.closed.load(Ordering::Acquire));
    let body = sent
        .iter()
        .filter_map(|message| match &message.data {
            Some(Data::Body(body)) => Some(body.chunk.as_slice()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .concat();
    assert_eq!(body.len(), RESPONSE_STREAMING_BODY_CHUNK_SIZE_BYTES + 1);
}

// Upstream: pkg/querier/worker/scheduler_processor_test.go::TestSchedulerProcessor_processQueriesOnSingleStream
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_scheduler_processor_process_queries_on_single_stream() {
    let (http_handler, seen) = RecordingHttpHandler::new();
    let mut processor = SchedulerProcessor::new(
        &Config {
            querier_id: "test-querier-id".to_string(),
            ..Config::default()
        },
        http_handler,
        Arc::new(MockProtobufHandler),
        nop_logger(),
        None,
    );
    let pool = Arc::new(MockFrontendClientPool::new());
    Arc::get_mut(&mut processor).unwrap().frontend_pool = pool;
    let processor = processor;
    let ctx = WorkerContext::background();
    let loop_client = Arc::new(MockQuerierLoopClient::new());
    loop_client.first_response.store(true, Ordering::Release);
    loop_client.wait_for_recv.store(true, Ordering::Release);
    let worker = processor.clone();
    let loop_client_for_task = loop_client.clone();
    let ctx_for_task = ctx.clone();
    let handle = tokio::spawn(async move {
        let _ = worker
            .querier_loop(
                &ctx_for_task,
                loop_client_for_task,
                "127.0.0.1",
                &Arc::new(AtomicBool::new(false)),
            )
            .await;
    });
    assert!(seen.wait().await.is_some());
    // The query's own task reports its completion to the scheduler, as the goroutine in Go's
    // querierLoop does; wait for that message rather than for the loop.
    let reported = async {
        while loop_client.messages.lock().unwrap().is_empty() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(60), reported)
        .await
        .expect("query completion was never reported to the scheduler");
    ctx.cancel("done");
    let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
    assert_eq!(loop_client.messages.lock().unwrap().len(), 1);
    assert_eq!(loop_client.messages.lock().unwrap()[0].querier_id, "");
}

struct GatedHttpHandler {
    entered: AtomicBool,
    release: tokio::sync::Notify,
}

#[async_trait]
impl RequestHandler for GatedHttpHandler {
    async fn handle(
        &self,
        ctx: &WorkerContext,
        _request: &HttpRequest,
    ) -> Result<HttpResponse, BoxError> {
        self.entered.store(true, Ordering::Release);
        tokio::select! {
            _ = self.release.notified() => {}
            _ = ctx.canceled() => {}
        }
        Ok(HttpResponse::default())
    }
}

/// Delivers one request, then fails the scheduler stream with a non-cancellation error.
struct FailingStreamLoopClient {
    recvs: AtomicUsize,
    messages: StdMutex<Vec<QuerierToScheduler>>,
}

#[async_trait]
impl mimir_querier::worker::scheduler_processor::QuerierLoopClient for FailingStreamLoopClient {
    async fn send(&self, message: QuerierToScheduler) -> Result<(), BoxError> {
        self.messages.lock().unwrap().push(message);
        Err("scheduler stream is gone".into())
    }

    async fn recv(&self) -> Result<SchedulerToQuerier, BoxError> {
        if self.recvs.fetch_add(1, Ordering::AcqRel) == 0 {
            return Ok(SchedulerToQuerier {
                query_id: 1,
                frontend_address: "frontend:1234".to_string(),
                user_id: "user-1".to_string(),
                payload: Some(scheduler_to_querier::Payload::HttpRequest(
                    HttpRequest::default(),
                )),
                ..SchedulerToQuerier::default()
            });
        }
        Err("scheduler restarted".into())
    }

    fn context(&self) -> WorkerContext {
        WorkerContext::background()
    }
}

// Canceling exec_ctx propagates through loop_ctx to request_ctx so an in-flight query finishes
// and unblocks waitForQuery while still logging the scheduler stream error.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_querier_loop_unblocks_on_cancellation_after_a_scheduler_stream_failure() {
    let handler = Arc::new(GatedHttpHandler {
        entered: AtomicBool::new(false),
        release: tokio::sync::Notify::new(),
    });
    let log = Arc::new(RecordingLog::new());
    let mut processor = SchedulerProcessor::new(
        &Config::default(),
        handler.clone(),
        Arc::new(MockProtobufHandler),
        log.clone(),
        None,
    );
    Arc::get_mut(&mut processor).unwrap().frontend_pool = Arc::new(MockFrontendClientPool::new());
    let ctx = WorkerContext::background();
    let client = Arc::new(FailingStreamLoopClient {
        recvs: AtomicUsize::new(0),
        messages: StdMutex::new(Vec::new()),
    });
    let worker = processor.clone();
    let loop_ctx = ctx.clone();
    let loop_client = client.clone();
    let looped = tokio::spawn(async move {
        worker
            .querier_loop(
                &loop_ctx,
                loop_client,
                "127.0.0.1",
                &Arc::new(AtomicBool::new(false)),
            )
            .await
    });
    while !handler.entered.load(Ordering::Acquire) {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !looped.is_finished(),
        "the loop must wait for the in-flight query"
    );

    ctx.cancel("worker shutting down");
    let result = tokio::time::timeout(Duration::from_secs(2), looped)
        .await
        .expect("the loop stayed pinned behind the in-flight query")
        .expect("loop task");
    assert!(result.is_err());

    handler.release.notify_one();
    let logged = async {
        loop {
            let lines = log.lines.lock().unwrap().clone();
            if let Some(line) = lines
                .iter()
                .find(|line| line.contains("after the scheduler stream failed"))
            {
                return line.clone();
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let line = tokio::time::timeout(Duration::from_secs(5), logged)
        .await
        .expect("the query never reported the failed notification");
    assert!(
        line.contains("schedulerStreamError=scheduler restarted"),
        "stream error was lost: {line}"
    );
}
