//! Utilities for carrying and adapting httpgrpc requests.
//!
//! Ported from github.com/grafana/mimir/pkg/util/httpgrpcutil/carrier.go and
//! github.com/grafana/mimir/pkg/util/httpgrpcutil/grpc_roundtripper.go

pub mod carrier;
pub mod grpc_roundtripper;

pub use crate::propagation::{Carrier, Context, ContextKey, Extractor, Injector, Result};

pub use carrier::{
    context_with_span_from_request, extract_from_httpgrpc_request, inject_into_httpgrpc_request,
    trace_context_from_context, ContextWithSpanFromRequest, HttpgrpcHeadersCarrier,
};
pub use grpc_roundtripper::{
    adapt_grpc_round_tripper_to_http_round_tripper, adapt_http_grpc_client_to_http_round_tripper,
    read_all, read_all_reader, Buffer, BytesBuffer, GrpcRoundTripper, GrpcRoundTripperAdapter,
    HttpClientAdapter, HttpGrpcClient, HttpRoundTripResponse, HttpRoundTripper, ReadCloser,
};
