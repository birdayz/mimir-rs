//! Ported from github.com/grafana/mimir/pkg/frontend/v2/frontend_scheduler_adapter.go.

use std::collections::HashMap;

use mimir_common::propagation::{Context as PropagationContext, ContextKey};
use mimir_common::tracing::TraceContext;
use mimir_proto::httpgrpcpb::{Header, HttpRequest};
use mimir_proto::prost_types::Any;
use mimir_proto::querierpb::EvaluateQueryRequest;
use mimir_proto::schedulerpb::{self, frontend_to_scheduler, FrontendToScheduler, ProtobufRequest};
use prost::Message;

use crate::v2::frontend::{FrontendError, FrontendRequest, FrontendRequestPayload};

fn trace_context_key() -> ContextKey<TraceContext> {
    ContextKey::new("tracing.TraceContext")
}

/// Converts frontend requests into the messages sent on the frontend-to-scheduler stream.
pub trait ToSchedulerAdapter: Send + Sync {
    fn frontend_to_scheduler_enqueue_request(
        &self,
        req: &FrontendRequest,
        frontend_addr: &str,
    ) -> Result<FrontendToScheduler, FrontendError>;
}

#[derive(Clone, Debug, Default)]
pub struct FrontendToSchedulerAdapter;

impl FrontendToSchedulerAdapter {
    pub fn frontend_to_scheduler_enqueue_request(
        &self,
        req: &FrontendRequest,
        frontend_addr: &str,
    ) -> Result<FrontendToScheduler, FrontendError> {
        let mut msg = FrontendToScheduler {
            r#type: schedulerpb::FrontendToSchedulerType::ENQUEUE as i32,
            frontend_address: frontend_addr.to_string(),
            query_id: req.query_id,
            user_id: req.user_id.clone(),
            stats_enabled: req.stats_enabled,
            additional_queue_dimensions: req.touched_query_components.clone(),
            root_query_id: req.root_query_id.clone(),
            reservation_id: req.reservation_id.clone(),
            ..FrontendToScheduler::default()
        };

        match &req.payload {
            FrontendRequestPayload::Http(request) => {
                let mut request: HttpRequest = (**request).clone();
                inject_http_trace_headers(&req.ctx, &mut request);
                msg.payload = Some(frontend_to_scheduler::Payload::HttpRequest(request));
            }
            FrontendRequestPayload::Protobuf { request, headers } => {
                let encoded = encode_any(request)?;
                let mut metadata = headers.clone();
                inject_metadata_trace_headers(&req.ctx, &mut metadata);
                msg.payload = Some(frontend_to_scheduler::Payload::ProtobufRequest(
                    ProtobufRequest {
                        payload: Some(encoded),
                        metadata: schedulerpb::map_to_metadata_slice(&metadata),
                    },
                ));
            }
            FrontendRequestPayload::Empty => {
                return Err(FrontendError::message(
                    "got neither a HTTP nor a Protobuf request payload",
                ));
            }
        }

        Ok(msg)
    }
}

impl ToSchedulerAdapter for FrontendToSchedulerAdapter {
    fn frontend_to_scheduler_enqueue_request(
        &self,
        req: &FrontendRequest,
        frontend_addr: &str,
    ) -> Result<FrontendToScheduler, FrontendError> {
        FrontendToSchedulerAdapter::frontend_to_scheduler_enqueue_request(self, req, frontend_addr)
    }
}

pub fn encode_any(request: &EvaluateQueryRequest) -> Result<Any, FrontendError> {
    let mut value = Vec::new();
    request
        .encode(&mut value)
        .map_err(|err| FrontendError::message(err.to_string()))?;
    Ok(Any {
        type_url: "type.googleapis.com/querierpb.EvaluateQueryRequest".to_string(),
        value,
    })
}

pub fn decode_any(any: &Any) -> Result<EvaluateQueryRequest, FrontendError> {
    EvaluateQueryRequest::decode(any.value.as_slice())
        .map_err(|err| FrontendError::message(err.to_string()))
}

fn trace_headers(ctx: &crate::v2::frontend::RequestContext) -> Vec<(&'static str, String)> {
    let Some(propagation) = ctx.propagation_context() else {
        return Vec::new();
    };
    let Some(trace) = propagation.value::<TraceContext, TraceContext>(&trace_context_key()) else {
        return Vec::new();
    };
    if !trace.is_valid() {
        return Vec::new();
    }
    let mut headers = vec![("traceparent", trace.to_traceparent())];
    if let Some(tracestate) = &trace.tracestate {
        headers.push(("tracestate", tracestate.clone()));
    }
    if trace.jaeger_debug_id.is_some() {
        headers.push(("uber-trace-id", trace.to_uber_trace_id()));
    }
    headers
}

fn inject_http_trace_headers(ctx: &crate::v2::frontend::RequestContext, request: &mut HttpRequest) {
    // Go HttpgrpcHeadersCarrier stores and looks up trace carrier keys verbatim
    // (case-sensitive h.Key == key).
    for (key, value) in trace_headers(ctx) {
        if let Some(existing) = request.headers.iter_mut().find(|h| h.key == key) {
            existing.values = vec![value];
        } else {
            request.headers.push(Header {
                key: key.to_string(),
                values: vec![value],
            });
        }
    }
}

fn inject_metadata_trace_headers(
    ctx: &crate::v2::frontend::RequestContext,
    metadata: &mut HashMap<String, Vec<String>>,
) {
    for (key, value) in trace_headers(ctx) {
        metadata.insert(key.to_string(), vec![value]);
    }
}

pub fn propagation_context_from_trace_context(trace: TraceContext) -> PropagationContext {
    PropagationContext::background().with_value(trace_context_key(), trace)
}

pub fn trace_context_from_propagation(context: &PropagationContext) -> Option<&TraceContext> {
    context.value::<TraceContext, TraceContext>(&trace_context_key())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn encode_any_uses_querier_message_name() {
        let Ok(any) = encode_any(&EvaluateQueryRequest::default()) else {
            panic!("encoding an empty request cannot fail");
        };
        assert_eq!(
            any.type_url,
            "type.googleapis.com/querierpb.EvaluateQueryRequest"
        );
    }

    fn go_carrier_get<'a>(headers: &'a [Header], key: &str) -> Option<&'a str> {
        headers
            .iter()
            .find(|h| h.key == key)
            .and_then(|h| h.values.first())
            .map(String::as_str)
    }

    #[test]
    fn enqueue_http_request_injects_verbatim_lowercase_trace_carrier_keys() {
        let trace = TraceContext {
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            sampled: true,
            tracestate: Some("vendor=1".to_string()),
            jaeger_debug_id: Some("dbg-1".to_string()),
            ..Default::default()
        };
        let ctx = crate::v2::frontend::RequestContext::background()
            .with_propagation_context(propagation_context_from_trace_context(trace.clone()));
        let http_req = HttpRequest {
            method: "GET".to_string(),
            url: "/prometheus/api/v1/metadata".to_string(),
            headers: vec![
                Header {
                    key: "Content-Type".to_string(),
                    values: vec!["application/json".to_string()],
                },
                Header {
                    key: "traceparent".to_string(),
                    values: vec![
                        "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01".to_string(),
                    ],
                },
            ],
            body: Default::default(),
        };
        let mut req = FrontendRequest::new(7, String::new(), "tenant-1".to_string(), false, ctx);
        req.payload = FrontendRequestPayload::Http(Arc::new(http_req));

        let msg = FrontendToSchedulerAdapter
            .frontend_to_scheduler_enqueue_request(&req, "127.0.0.1:9095")
            .unwrap();
        let Some(frontend_to_scheduler::Payload::HttpRequest(out)) = msg.payload else {
            panic!("expected HttpRequest payload");
        };

        assert_eq!(
            go_carrier_get(&out.headers, "traceparent"),
            Some(trace.to_traceparent().as_str())
        );
        assert_eq!(go_carrier_get(&out.headers, "tracestate"), Some("vendor=1"));
        assert_eq!(
            go_carrier_get(&out.headers, "uber-trace-id"),
            Some(trace.to_uber_trace_id().as_str())
        );
        assert_eq!(go_carrier_get(&out.headers, "Traceparent"), None);
        assert_eq!(
            out.headers.iter().filter(|h| h.key == "traceparent").count(),
            1
        );
    }

    #[test]
    fn enqueue_http_request_preserves_passthrough_lowercase_traceparent() {
        let incoming = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let http_req = HttpRequest {
            method: "GET".to_string(),
            url: "/prometheus/api/v1/metadata".to_string(),
            headers: vec![Header {
                key: "traceparent".to_string(),
                values: vec![incoming.to_string()],
            }],
            body: Default::default(),
        };
        let mut req = FrontendRequest::new(
            8,
            String::new(),
            "tenant-1".to_string(),
            false,
            crate::v2::frontend::RequestContext::background(),
        );
        req.payload = FrontendRequestPayload::Http(Arc::new(http_req));

        let msg = FrontendToSchedulerAdapter
            .frontend_to_scheduler_enqueue_request(&req, "127.0.0.1:9095")
            .unwrap();
        let Some(frontend_to_scheduler::Payload::HttpRequest(out)) = msg.payload else {
            panic!("expected HttpRequest payload");
        };
        assert_eq!(go_carrier_get(&out.headers, "traceparent"), Some(incoming));
    }
}
