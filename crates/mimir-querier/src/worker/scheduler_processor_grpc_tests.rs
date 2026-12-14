//! Ported from github.com/grafana/mimir/pkg/querier/worker/scheduler_processor.go: the querier
//! loop against a grpc-go query-scheduler, which sends no response headers before it received
//! the first `QuerierToScheduler`.

use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use mimir_common::grpc_compression::{GrpcCompressionChannel, GrpcCompressionEchoService};
use mimir_proto::schedulerpb::scheduler_for_querier_server::{
    SchedulerForQuerier, SchedulerForQuerierServer,
};
use mimir_proto::schedulerpb::{
    NotifyQuerierShutdownRequest, NotifyQuerierShutdownResponse, QuerierToScheduler,
    SchedulerToQuerier,
};
use parking_lot::Mutex;
use tokio::sync::mpsc;

use super::{Connection, RealFrontendPool, SchedulerClient, TonicSchedulerClient};
use crate::worker::context::{nop_logger, WorkerContext};
use crate::worker::stream_writer::{FrontendClientPool, GrpcStreamWriter, QueryResultWriter};
use mimir_proto::frontendv2pb::frontend_for_querier_server::{
    FrontendForQuerier, FrontendForQuerierServer,
};
use mimir_proto::frontendv2pb::query_result_stream_request::Data;
use mimir_proto::frontendv2pb::{
    QueryResultBody, QueryResultRequest, QueryResultResponse, QueryResultStreamRequest,
};

struct HeaderWithholdingScheduler {
    querier_ids: mpsc::UnboundedSender<String>,
}

type QuerierLoopStream =
    Pin<Box<dyn futures::Stream<Item = Result<SchedulerToQuerier, tonic::Status>> + Send>>;

#[tonic::async_trait]
impl SchedulerForQuerier for HeaderWithholdingScheduler {
    type QuerierLoopStream = QuerierLoopStream;

    async fn querier_loop(
        &self,
        request: tonic::Request<tonic::Streaming<QuerierToScheduler>>,
    ) -> Result<tonic::Response<QuerierLoopStream>, tonic::Status> {
        let mut inbound = request.into_inner();
        let first = inbound
            .message()
            .await?
            .ok_or_else(|| tonic::Status::internal("EOF"))?;
        let _ = self.querier_ids.send(first.querier_id);
        let out = futures::stream::once(async {
            Ok(SchedulerToQuerier {
                query_id: 7,
                user_id: "tenant-a".to_string(),
                ..Default::default()
            })
        })
        .chain(futures::stream::pending());
        Ok(tonic::Response::new(Box::pin(out)))
    }

    async fn notify_querier_shutdown(
        &self,
        _request: tonic::Request<NotifyQuerierShutdownRequest>,
    ) -> Result<tonic::Response<NotifyQuerierShutdownResponse>, tonic::Status> {
        Ok(tonic::Response::new(NotifyQuerierShutdownResponse {}))
    }
}

#[derive(Clone)]
struct RecordEncoding<S> {
    inner: S,
    seen: Arc<Mutex<Vec<Option<String>>>>,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for RecordEncoding<S> {
    const NAME: &'static str = S::NAME;
}

impl<S> tower::Service<http::Request<tonic::body::BoxBody>> for RecordEncoding<S>
where
    S: tower::Service<http::Request<tonic::body::BoxBody>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(
        &mut self,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        self.seen.lock().push(
            req.headers()
                .get("grpc-encoding")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string),
        );
        self.inner.call(req)
    }
}

async fn serve(
    querier_ids: mpsc::UnboundedSender<String>,
    seen: Arc<Mutex<Vec<Option<String>>>>,
) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let svc = RecordEncoding {
        inner: GrpcCompressionEchoService::new_with_limits(
            SchedulerForQuerierServer::new(HeaderWithholdingScheduler { querier_ids })
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
            100 << 20,
            100 << 20,
        )
        .with_client_streaming_methods(&["/schedulerpb.SchedulerForQuerier/QuerierLoop"]),
        seen,
    };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    format!("http://{addr}")
}

#[tokio::test]
async fn querier_loop_does_not_wait_for_response_headers_before_first_send() {
    for compression in ["", "gzip", "snappy", "s2"] {
        let (ids_tx, mut ids_rx) = mpsc::unbounded_channel();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let url = serve(ids_tx, Arc::clone(&seen)).await;
        let channel = tonic::transport::Endpoint::from_shared(url)
            .unwrap()
            .connect_lazy();
        let conn = Connection::new(GrpcCompressionChannel::new(
            channel,
            compression,
            100 << 20,
            100 << 20,
        ));
        let client = TonicSchedulerClient::new(&conn);
        let ctx = WorkerContext::background();
        let stream = tokio::time::timeout(Duration::from_secs(5), client.querier_loop(&ctx))
            .await
            .unwrap_or_else(|_| panic!("{compression:?}: QuerierLoop waited for response headers"))
            .unwrap();
        stream
            .send(QuerierToScheduler {
                querier_id: "querier-1".to_string(),
            })
            .await
            .unwrap();
        let id = tokio::time::timeout(Duration::from_secs(5), ids_rx.recv())
            .await
            .unwrap();
        assert_eq!(id.as_deref(), Some("querier-1"), "{compression:?}");
        let msg = tokio::time::timeout(Duration::from_secs(5), stream.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(msg.query_id, 7, "{compression:?}");
        assert_eq!(msg.user_id, "tenant-a", "{compression:?}");
        let want = (!compression.is_empty()).then(|| compression.to_string());
        assert_eq!(seen.lock().clone(), vec![want], "{compression:?}");
    }
}

#[tokio::test]
async fn querier_loop_reports_connection_errors_from_the_call() {
    let channel = tonic::transport::Endpoint::from_shared("http://127.0.0.1:1")
        .unwrap()
        .connect_lazy();
    let conn = Connection::new(GrpcCompressionChannel::new(channel, "", 100 << 20, 100 << 20));
    let client = TonicSchedulerClient::new(&conn);
    let err = tokio::time::timeout(
        Duration::from_secs(10),
        client.querier_loop(&WorkerContext::background()),
    )
    .await
    .unwrap()
    .err()
    .expect("connection refused");
    let status = err.downcast_ref::<tonic::Status>().expect("tonic status");
    assert_eq!(status.code(), tonic::Code::Unavailable, "{status:?}");
}

type Received = Arc<Mutex<Vec<(String, u64, usize)>>>;

/// Frontend that, like Go's `Frontend.QueryResultStream`/`QueryResult`, rejects calls without a
/// tenant in the gRPC metadata.
struct TenantCheckingFrontend {
    received: Received,
}

#[allow(clippy::result_large_err)]
fn tenant(metadata: &tonic::metadata::MetadataMap) -> Result<String, tonic::Status> {
    metadata
        .get("x-scope-orgid")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .ok_or_else(|| tonic::Status::unknown("no org id"))
}

#[tonic::async_trait]
impl FrontendForQuerier for TenantCheckingFrontend {
    async fn query_result(
        &self,
        request: tonic::Request<QueryResultRequest>,
    ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
        let tenant = tenant(request.metadata())?;
        let req = request.into_inner();
        let size = req.http_response.map(|r| r.body.len()).unwrap_or_default();
        self.received.lock().push((tenant, req.query_id, size));
        Ok(tonic::Response::new(QueryResultResponse {}))
    }

    async fn query_result_stream(
        &self,
        request: tonic::Request<tonic::Streaming<QueryResultStreamRequest>>,
    ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
        let tenant = tenant(request.metadata())?;
        let mut inbound = request.into_inner();
        while let Some(msg) = inbound.message().await? {
            let size = match msg.data {
                Some(Data::Body(body)) => body.chunk.len(),
                _ => 0,
            };
            self.received.lock().push((tenant.clone(), msg.query_id, size));
        }
        Ok(tonic::Response::new(QueryResultResponse {}))
    }
}

async fn serve_frontend(received: Received, seen: Arc<Mutex<Vec<Option<String>>>>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let svc = RecordEncoding {
        inner: GrpcCompressionEchoService::new_with_limits(
            FrontendForQuerierServer::new(TenantCheckingFrontend { received })
                .max_decoding_message_size(usize::MAX)
                .max_encoding_message_size(usize::MAX),
            400 << 20,
            400 << 20,
        )
        .with_client_streaming_methods(&["/frontendv2pb.FrontendForQuerier/QueryResultStream"]),
        seen,
    };
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(svc)
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    addr.to_string()
}

fn frontend_client_config(compression: &str) -> mimir_proto::grpcclient::Config {
    mimir_proto::grpcclient::Config {
        grpc_compression: compression.to_string(),
        max_recv_msg_size: 400 << 20,
        max_send_msg_size: 400 << 20,
        ..Default::default()
    }
}

#[tokio::test]
async fn protobuf_result_stream_carries_the_request_tenant_and_compression() {
    for compression in ["", "gzip", "snappy", "s2"] {
        let received = Received::default();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let addr = serve_frontend(Arc::clone(&received), Arc::clone(&seen)).await;
        let pool: Arc<dyn FrontendClientPool> =
            Arc::new(RealFrontendPool::new(frontend_client_config(compression)));
        let writer = GrpcStreamWriter::new(7, addr, pool, nop_logger()).with_org_id(Some("tenant-a"));
        let handler_ctx = WorkerContext::background();
        for _ in 0..2 {
            writer
                .write(
                    &handler_ctx,
                    QueryResultStreamRequest {
                        query_id: 0,
                        data: Some(Data::Body(QueryResultBody {
                            chunk: vec![b'x'; 6 << 20],
                        })),
                    },
                )
                .await
                .unwrap_or_else(|e| panic!("{compression:?}: {e}"));
        }
        tokio::time::timeout(Duration::from_secs(10), writer.close(&handler_ctx))
            .await
            .unwrap();
        assert_eq!(
            *received.lock(),
            vec![
                ("tenant-a".to_string(), 7, 6 << 20),
                ("tenant-a".to_string(), 7, 6 << 20)
            ],
            "{compression:?}"
        );
        let want = (!compression.is_empty()).then(|| compression.to_string());
        assert_eq!(*seen.lock(), vec![want], "{compression:?}");
    }
}

#[tokio::test]
async fn query_result_above_4_mib_uses_configured_limits_and_compression() {
    for compression in ["", "gzip", "snappy", "s2"] {
        let received = Received::default();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let addr = serve_frontend(Arc::clone(&received), Arc::clone(&seen)).await;
        let pool = RealFrontendPool::new(frontend_client_config(compression));
        let client = pool.get_client_for(&addr).await.unwrap();
        let ctx = WorkerContext::background().with_org_id("tenant-a");
        client
            .query_result_for_context(
                &ctx,
                QueryResultRequest {
                    query_id: 9,
                    http_response: Some(mimir_proto::httpgrpcpb::HttpResponse {
                        code: 200,
                        headers: Vec::new(),
                        body: vec![b'y'; 6 << 20].into(),
                    }),
                    stats: None,
                },
            )
            .await
            .unwrap_or_else(|e| panic!("{compression:?}: {e}"));
        assert_eq!(
            *received.lock(),
            vec![("tenant-a".to_string(), 9, 6 << 20)],
            "{compression:?}"
        );
        let want = (!compression.is_empty()).then(|| compression.to_string());
        assert_eq!(*seen.lock(), vec![want], "{compression:?}");
    }
}

#[derive(Clone, Copy)]
enum StreamBehavior {
    NeverRead,
    ReadThenNeverReply,
}

#[derive(Default)]
struct StallStats {
    in_flight: std::sync::atomic::AtomicUsize,
    max_in_flight: std::sync::atomic::AtomicUsize,
    streams_ended: std::sync::atomic::AtomicUsize,
}

struct StallingFrontend {
    query_result_delay: Duration,
    behavior: StreamBehavior,
    stats: Arc<StallStats>,
}

struct StreamEndGuard(Arc<StallStats>);

impl Drop for StreamEndGuard {
    fn drop(&mut self) {
        self.0
            .streams_ended
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[tonic::async_trait]
impl FrontendForQuerier for StallingFrontend {
    async fn query_result(
        &self,
        _request: tonic::Request<QueryResultRequest>,
    ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
        use std::sync::atomic::Ordering;
        let now = self.stats.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.stats.max_in_flight.fetch_max(now, Ordering::SeqCst);
        tokio::time::sleep(self.query_result_delay).await;
        self.stats.in_flight.fetch_sub(1, Ordering::SeqCst);
        Ok(tonic::Response::new(QueryResultResponse {}))
    }

    async fn query_result_stream(
        &self,
        request: tonic::Request<tonic::Streaming<QueryResultStreamRequest>>,
    ) -> Result<tonic::Response<QueryResultResponse>, tonic::Status> {
        let _guard = StreamEndGuard(Arc::clone(&self.stats));
        let mut inbound = request.into_inner();
        if matches!(self.behavior, StreamBehavior::ReadThenNeverReply) {
            while inbound.message().await?.is_some() {}
        }
        std::future::pending::<()>().await;
        Ok(tonic::Response::new(QueryResultResponse {}))
    }
}

async fn serve_stalling_frontend(
    query_result_delay: Duration,
    behavior: StreamBehavior,
) -> (crate::worker::stream_writer::TonicFrontendClient, Arc<StallStats>) {
    let stats = Arc::new(StallStats::default());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(FrontendForQuerierServer::new(StallingFrontend {
                query_result_delay,
                behavior,
                stats: Arc::clone(&stats),
            }))
            .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
    );
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy();
    let client = crate::worker::stream_writer::TonicFrontendClient::new(
        GrpcCompressionChannel::new(channel, "", 400 << 20, 400 << 20),
    );
    (client, stats)
}

fn body_message(size: usize) -> QueryResultStreamRequest {
    QueryResultStreamRequest {
        query_id: 1,
        data: Some(Data::Body(QueryResultBody {
            chunk: vec![b'x'; size],
        })),
    }
}

#[tokio::test]
async fn concurrent_query_results_are_not_serialized_behind_a_client_lock() {
    use crate::worker::stream_writer::FrontendClient;
    let (client, stats) =
        serve_stalling_frontend(Duration::from_millis(300), StreamBehavior::NeverRead).await;
    let client = Arc::new(client);
    let ctx = WorkerContext::background().with_org_id("tenant-a");
    let started = std::time::Instant::now();
    let calls = (0..4).map(|id| {
        let client = Arc::clone(&client);
        let ctx = ctx.clone();
        tokio::spawn(async move {
            client
                .query_result_for_context(
                    &ctx,
                    QueryResultRequest {
                        query_id: id,
                        http_response: None,
                        stats: None,
                    },
                )
                .await
        })
    });
    for call in calls.collect::<Vec<_>>() {
        call.await.unwrap().unwrap();
    }
    assert!(
        stats.max_in_flight.load(std::sync::atomic::Ordering::SeqCst) >= 2,
        "calls were serialized"
    );
    assert!(started.elapsed() < Duration::from_millis(1100), "{:?}", started.elapsed());
}

#[tokio::test]
async fn stalled_frontend_stream_fails_sends_instead_of_hanging() {
    use crate::worker::stream_writer::FrontendClient;
    let (client, stats) = serve_stalling_frontend(Duration::ZERO, StreamBehavior::NeverRead).await;
    let client = client.with_stall_timeout(Duration::from_millis(200));
    let ctx = WorkerContext::background().with_org_id("tenant-a");
    let stream = client.query_result_stream(&ctx).await.unwrap();
    let started = std::time::Instant::now();
    let outcome = tokio::time::timeout(Duration::from_secs(20), async {
        for _ in 0..4096 {
            stream.send(body_message(1 << 20)).await?;
        }
        Ok::<(), crate::worker::processor::BoxError>(())
    })
    .await
    .expect("a stalled frontend must not block the writer forever");
    let err = outcome.expect_err("the stream must fail once the frontend stops reading");
    assert!(started.elapsed() < Duration::from_secs(15), "{:?}", started.elapsed());
    assert!(!err.to_string().is_empty());
    tokio::time::timeout(Duration::from_secs(5), stream.close_and_recv())
        .await
        .expect("closing a failed stream must not hang")
        .ok();
    wait_for_ended(&stats, 1).await;
}

#[tokio::test]
async fn frontend_that_never_acknowledges_the_stream_does_not_hang_close() {
    use crate::worker::stream_writer::FrontendClient;
    let (client, stats) =
        serve_stalling_frontend(Duration::ZERO, StreamBehavior::ReadThenNeverReply).await;
    let client = client.with_stall_timeout(Duration::from_millis(200));
    let ctx = WorkerContext::background().with_org_id("tenant-a");
    let stream = client.query_result_stream(&ctx).await.unwrap();
    stream.send(body_message(1024)).await.unwrap();
    let started = std::time::Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(10), stream.close_and_recv())
        .await
        .expect("close_and_recv hung on a frontend that never replies");
    assert!(result.is_err());
    assert!(started.elapsed() < Duration::from_secs(5), "{:?}", started.elapsed());
    wait_for_ended(&stats, 1).await;
}

#[tokio::test]
async fn dropping_the_result_stream_aborts_the_background_call() {
    use crate::worker::stream_writer::FrontendClient;
    let (client, stats) = serve_stalling_frontend(Duration::ZERO, StreamBehavior::NeverRead).await;
    let ctx = WorkerContext::background().with_org_id("tenant-a");
    let stream = client.query_result_stream(&ctx).await.unwrap();
    stream.send(body_message(16)).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(0, stats.streams_ended.load(std::sync::atomic::Ordering::SeqCst));
    drop(stream);
    wait_for_ended(&stats, 1).await;
}

async fn wait_for_ended(stats: &StallStats, want: usize) {
    let wait = async {
        while stats.streams_ended.load(std::sync::atomic::Ordering::SeqCst) < want {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(5), wait)
        .await
        .expect("the frontend still sees the stream as open (leaked background call)");
}
