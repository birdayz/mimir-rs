//! Local Distributor.Push gRPC service contract.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/distributorpb/distributor.proto.
//! Kept local to this crate so the in-flight mimir-proto port can merge independently.

use std::sync::Arc;

use mimir_proto::cortexpb::{WriteRequest, WriteResponse};
use tonic::codegen::BoxFuture;

pub const SERVICE_NAME: &str = "distributor.Distributor";
pub const PUSH_PATH: &str = "/distributor.Distributor/Push";

#[async_trait::async_trait]
pub trait Distributor: Send + Sync + 'static {
    async fn push(
        &self,
        request: tonic::Request<WriteRequest>,
    ) -> Result<tonic::Response<WriteResponse>, tonic::Status>;
}

#[derive(Debug)]
pub struct DistributorServer<T: Distributor> {
    inner: Arc<T>,
}

impl<T: Distributor> DistributorServer<T> {
    pub fn new(inner: T) -> Self {
        Self {
            inner: Arc::new(inner),
        }
    }

    pub fn from_arc(inner: Arc<T>) -> Self {
        Self { inner }
    }
}

impl<T: Distributor> Clone for DistributorServer<T> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<T, B> tonic::codegen::Service<tonic::codegen::http::Request<B>> for DistributorServer<T>
where
    T: Distributor,
    B: tonic::codegen::Body + Send + 'static,
    B::Error: Into<tonic::codegen::StdError> + Send + 'static,
{
    type Response = tonic::codegen::http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = tonic::codegen::BoxFuture<Self::Response, Self::Error>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: tonic::codegen::http::Request<B>) -> Self::Future {
        if req.uri().path() != PUSH_PATH {
            return Box::pin(async move {
                let response = tonic::codegen::http::Response::builder()
                    .status(200)
                    .header("grpc-status", "12")
                    .body(tonic::body::empty_body())
                    .unwrap_or_else(|_| {
                        tonic::codegen::http::Response::new(tonic::body::empty_body())
                    });
                Ok(response)
            });
        }
        let inner = self.inner.clone();
        Box::pin(async move {
            let method = DistributorPushMethod { inner };
            let codec = tonic::codec::ProstCodec::default();
            let mut grpc = tonic::server::Grpc::new(codec);
            Ok(grpc.unary(method, req).await)
        })
    }
}

impl<T: Distributor> tonic::server::NamedService for DistributorServer<T> {
    const NAME: &'static str = SERVICE_NAME;
}

struct DistributorPushMethod<T> {
    inner: Arc<T>,
}

impl<T: Distributor> tonic::server::UnaryService<WriteRequest> for DistributorPushMethod<T> {
    type Response = WriteResponse;
    type Future = BoxFuture<tonic::Response<Self::Response>, tonic::Status>;

    fn call(&mut self, request: tonic::Request<WriteRequest>) -> Self::Future {
        let inner = self.inner.clone();
        Box::pin(async move { inner.push(request).await })
    }
}
