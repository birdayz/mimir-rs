use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::HeaderMap;
use http_body_util::BodyExt;
use mimir_cmd::grpc::HttpGrpcStatusFixService;
use mimir_proto::grpcutilpb::decode_status_details;
use mimir_proto::prost::Message as _;
use mimir_proto::storegatewaypb::store_gateway_server::{StoreGateway, StoreGatewayServer};
use mimir_proto::storepb;
use mimir_storegateway::bucket_stores::{map_series_error, ERR_GATE_TIMEOUT, LIMIT_ERROR_STATUS_PREFIX};
use tower::ServiceExt;

const LIMIT_MSG: &str = "the query exceeded the maximum number of chunks";

#[derive(Clone)]
enum Mode {
    LimitAfterHints,
    LimitImmediately,
    Status(fn() -> tonic::Status),
}

struct MockGateway(Mode);

type SeriesStream = futures::stream::Iter<std::vec::IntoIter<Result<storepb::SeriesResponse, tonic::Status>>>;
type SearchStream = futures::stream::Iter<std::vec::IntoIter<Result<storepb::SearchResultBatch, tonic::Status>>>;

fn limit_status() -> tonic::Status {
    map_series_error(&format!("{LIMIT_ERROR_STATUS_PREFIX}{LIMIT_MSG}"))
}

#[tonic::async_trait]
impl StoreGateway for MockGateway {
    type SeriesStream = SeriesStream;
    type SearchLabelNamesStream = SearchStream;
    type SearchLabelValuesStream = SearchStream;

    async fn series(
        &self,
        _request: tonic::Request<storepb::SeriesRequest>,
    ) -> Result<tonic::Response<Self::SeriesStream>, tonic::Status> {
        match &self.0 {
            Mode::LimitAfterHints => {
                let hints = storepb::new_hints_series_response(storepb::SeriesResponseHints {
                    queried_blocks: vec![],
                });
                Ok(tonic::Response::new(futures::stream::iter(vec![
                    Ok(hints),
                    Err(limit_status()),
                ])))
            }
            Mode::LimitImmediately => Err(limit_status()),
            Mode::Status(f) => Err(f()),
        }
    }

    async fn label_names(
        &self,
        _request: tonic::Request<storepb::LabelNamesRequest>,
    ) -> Result<tonic::Response<storepb::LabelNamesResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("label_names"))
    }

    async fn label_values(
        &self,
        _request: tonic::Request<storepb::LabelValuesRequest>,
    ) -> Result<tonic::Response<storepb::LabelValuesResponse>, tonic::Status> {
        Err(tonic::Status::unimplemented("label_values"))
    }

    async fn search_label_names(
        &self,
        _request: tonic::Request<storepb::SearchLabelNamesRequest>,
    ) -> Result<tonic::Response<Self::SearchLabelNamesStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("search_label_names"))
    }

    async fn search_label_values(
        &self,
        _request: tonic::Request<storepb::SearchLabelValuesRequest>,
    ) -> Result<tonic::Response<Self::SearchLabelValuesStream>, tonic::Status> {
        Err(tonic::Status::unimplemented("search_label_values"))
    }
}

struct SingleChunkBody(Option<Bytes>);

impl hyper::body::Body for SingleChunkBody {
    type Data = Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        match self.0.take() {
            Some(b) => Poll::Ready(Some(Ok(hyper::body::Frame::data(b)))),
            None => Poll::Ready(None),
        }
    }
}

struct Wire {
    headers: HeaderMap,
    trailers: HeaderMap,
}

impl Wire {
    fn merged(&self) -> HeaderMap {
        let mut m = self.headers.clone();
        m.extend(self.trailers.clone());
        m
    }
}

async fn call_series(mode: Mode) -> Wire {
    let svc = HttpGrpcStatusFixService::new(StoreGatewayServer::new(MockGateway(mode)));
    let payload = storepb::SeriesRequest::default().encode_to_vec();
    let mut frame = Vec::with_capacity(5 + payload.len());
    frame.push(0);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(&payload);
    let req = http::Request::builder()
        .method("POST")
        .uri("/gatewaypb.StoreGateway/Series")
        .header("content-type", "application/grpc")
        .body(tonic::body::BoxBody::new(SingleChunkBody(Some(Bytes::from(
            frame,
        )))))
        .unwrap();
    let resp = svc.oneshot(req).await.unwrap();
    let headers = resp.headers().clone();
    let collected = resp.into_body().collect().await.unwrap();
    let trailers = collected.trailers().cloned().unwrap_or_default();
    Wire { headers, trailers }
}

fn assert_422_details(map: &HeaderMap) {
    let status = tonic::Status::from_header_map(map).expect("status in headers");
    let rpc = decode_status_details(&status).expect("google.rpc.Status details");
    assert_eq!(rpc.code, 422);
    assert!(rpc.message.contains(LIMIT_MSG), "message: {}", rpc.message);
}

#[tokio::test]
async fn streaming_series_limit_error_emits_grpc_status_422_in_trailers() {
    let wire = call_series(Mode::LimitAfterHints).await;
    assert!(!wire.headers.contains_key("x-mimir-httpgrpc-raw-code"));
    assert!(!wire.trailers.contains_key("x-mimir-httpgrpc-raw-code"));
    assert_eq!(wire.trailers.get("grpc-status").unwrap(), "422");
    assert!(wire.trailers.contains_key("grpc-status-details-bin"));
    assert_422_details(&wire.trailers);
}

#[tokio::test]
async fn trailers_only_series_limit_error_emits_grpc_status_422_in_headers() {
    let wire = call_series(Mode::LimitImmediately).await;
    assert!(!wire.merged().contains_key("x-mimir-httpgrpc-raw-code"));
    assert_eq!(wire.merged().get("grpc-status").unwrap(), "422");
    assert!(wire.headers.contains_key("grpc-status-details-bin"));
    assert_422_details(&wire.merged());
}

#[tokio::test]
async fn details_only_422_without_raw_code_header_rewrites_grpc_status() {
    let wire = call_series(Mode::Status(|| {
        let rpc = mimir_proto::google_rpc::Status {
            code: 422,
            message: LIMIT_MSG.to_string(),
            details: Vec::new(),
        };
        tonic::Status::with_details(
            tonic::Code::Unknown,
            LIMIT_MSG,
            rpc.encode_to_vec().into(),
        )
    }))
    .await;
    let merged = wire.merged();
    assert_eq!(merged.get("grpc-status").unwrap(), "422");
    assert!(!merged.contains_key("x-mimir-httpgrpc-raw-code"));
}

#[tokio::test]
async fn non_422_errors_keep_standard_grpc_status() {
    let wire = call_series(Mode::Status(|| {
        map_series_error("invalid_argument: bad matcher")
    }))
    .await;
    let status = wire.merged().get("grpc-status").cloned().unwrap();
    assert!(status == "3" || status == "13", "got {status:?}");

    let wire = call_series(Mode::Status(|| {
        tonic::Status::invalid_argument("bad request")
    }))
    .await;
    assert_eq!(wire.merged().get("grpc-status").unwrap(), "3");

    let wire = call_series(Mode::Status(|| {
        map_series_error(ERR_GATE_TIMEOUT)
    }))
    .await;
    assert_eq!(wire.merged().get("grpc-status").unwrap(), "14");
    assert!(wire.merged().contains_key("grpc-status-details-bin"));

    let wire = call_series(Mode::Status(|| tonic::Status::internal("boom"))).await;
    assert_eq!(wire.merged().get("grpc-status").unwrap(), "13");
}
