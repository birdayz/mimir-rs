//! Ported from github.com/grafana/mimir/pkg/frontend/v2/frontend_scheduler_adapter.go.

use std::collections::HashMap;

use mimir_common::propagation::{Context as PropagationContext, ContextKey};
use mimir_common::tracing::{PropagatorKind, PropagatorSet, TraceContext};
use mimir_proto::httpgrpcpb::{Header, HttpRequest};
use mimir_proto::prost_types::Any;
use mimir_proto::querierpb::EvaluateQueryRequest;
use mimir_proto::schedulerpb::{self, frontend_to_scheduler, FrontendToScheduler, ProtobufRequest};
use prost::Message;

use crate::v2::frontend::{FrontendError, FrontendRequest, FrontendRequestPayload};

fn trace_context_key() -> ContextKey<TraceContext> {
    ContextKey::new("tracing.TraceContext")
}

fn propagators_key() -> ContextKey<PropagatorSet> {
    ContextKey::new("tracing.PropagatorSet")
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

fn effective_propagators(propagation: &PropagationContext) -> PropagatorSet {
    if let Some(explicit) = propagation.value::<PropagatorSet, PropagatorSet>(&propagators_key()) {
        return explicit.clone();
    }
    match mimir_common::tracing::global_tracing() {
        Some(rt) if rt.enabled => rt.propagators.clone(),
        Some(_) => PropagatorSet::none(),
        None => PropagatorSet::default(),
    }
}

fn trace_headers_for_propagators(
    trace: &TraceContext,
    propagators: &PropagatorSet,
) -> Vec<(&'static str, String)> {
    let mut headers = Vec::new();
    // Matches Go dskit/tracing.OTelPropagatorsFromEnv() configured composite order
    // (JaegerDebuggingPropagator.Inject is a no-op).
    for kind in propagators.ordered() {
        match kind {
            PropagatorKind::TraceContext => {
                if trace.is_valid() {
                    // Matches Go go.opentelemetry.io/otel/propagation.TraceContext.Inject order:
                    // tracestate (when non-empty) then traceparent.
                    if let Some(tracestate) = trace.tracestate.as_deref().filter(|s| !s.is_empty())
                    {
                        headers.push(("tracestate", tracestate.to_string()));
                    }
                    headers.push(("traceparent", trace.to_traceparent()));
                }
            }
            PropagatorKind::Baggage => {
                if let Some(baggage) = trace.baggage.as_deref().filter(|s| !s.is_empty()) {
                    headers.push(("baggage", baggage.to_string()));
                }
            }
            PropagatorKind::Jaeger => {
                if trace.is_valid() {
                    headers.push(("uber-trace-id", trace.to_uber_trace_id()));
                }
            }
        }
    }
    headers
}

fn trace_headers(ctx: &crate::v2::frontend::RequestContext) -> Vec<(&'static str, String)> {
    let Some(propagation) = ctx.propagation_context() else {
        return Vec::new();
    };
    let Some(trace) = propagation.value::<TraceContext, TraceContext>(&trace_context_key()) else {
        return Vec::new();
    };
    let propagators = effective_propagators(&propagation);
    trace_headers_for_propagators(trace, &propagators)
}

fn inject_http_trace_headers(ctx: &crate::v2::frontend::RequestContext, request: &mut HttpRequest) {
    // Go HttpgrpcHeadersCarrier.Set appends a verbatim Header entry without replacing existing headers.
    for (key, value) in trace_headers(ctx) {
        request.headers.push(Header {
            key: key.to_string(),
            values: vec![value],
        });
    }
}

fn inject_metadata_trace_headers(
    ctx: &crate::v2::frontend::RequestContext,
    metadata: &mut HashMap<String, Vec<String>>,
) {
    // Go schedulerpb.MetadataMapTracingCarrier.Set assigns m[key] = []string{value}.
    for (key, value) in trace_headers(ctx) {
        metadata.insert(key.to_string(), vec![value]);
    }
}

pub fn propagation_context_from_trace_context(trace: TraceContext) -> PropagationContext {
    PropagationContext::background().with_value(trace_context_key(), trace)
}

pub fn propagation_context_with_propagators(
    trace: TraceContext,
    propagators: PropagatorSet,
) -> PropagationContext {
    PropagationContext::background()
        .with_value(trace_context_key(), trace)
        .with_value(propagators_key(), propagators)
}

pub fn trace_context_from_propagation(context: &PropagationContext) -> Option<&TraceContext> {
    context.value::<TraceContext, TraceContext>(&trace_context_key())
}

pub fn propagators_from_propagation(context: &PropagationContext) -> Option<&PropagatorSet> {
    context.value::<PropagatorSet, PropagatorSet>(&propagators_key())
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
    fn enqueue_http_request_appends_verbatim_carrier_headers_under_default_propagators() {
        let trace = TraceContext {
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            sampled: true,
            tracestate: Some("vendor=1".to_string()),
            baggage: Some("region=west".to_string()),
            ..Default::default()
        };
        let ctx = crate::v2::frontend::RequestContext::background().with_propagation_context(
            propagation_context_with_propagators(trace.clone(), PropagatorSet::default()),
        );
        let http_req = HttpRequest {
            method: "GET".to_string(),
            url: "/prometheus/api/v1/metadata".to_string(),
            headers: vec![
                Header {
                    key: "Content-Type".to_string(),
                    values: vec!["application/json".to_string()],
                },
                Header {
                    key: "Traceparent".to_string(),
                    values: vec![
                        "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01".to_string(),
                    ],
                },
                Header {
                    key: "Uber-Trace-Id".to_string(),
                    values: vec![
                        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa:bbbbbbbbbbbbbbbb:0:1".to_string(),
                    ],
                },
                Header {
                    key: "Baggage".to_string(),
                    values: vec!["region=west".to_string()],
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

        // Incoming canonical HTTP headers remain intact; carrier appends lowercase keys.
        assert_eq!(
            go_carrier_get(&out.headers, "Traceparent"),
            Some("00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01")
        );
        assert_eq!(
            go_carrier_get(&out.headers, "traceparent"),
            Some(trace.to_traceparent().as_str())
        );
        assert_eq!(go_carrier_get(&out.headers, "tracestate"), Some("vendor=1"));
        assert_eq!(go_carrier_get(&out.headers, "baggage"), Some("region=west"));
        assert_eq!(
            go_carrier_get(&out.headers, "uber-trace-id"),
            Some(trace.to_uber_trace_id().as_str())
        );
    }

    #[test]
    fn enqueue_http_request_appends_when_lowercase_header_already_exists() {
        let existing = "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01";
        let trace = TraceContext {
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            sampled: true,
            ..Default::default()
        };
        let ctx = crate::v2::frontend::RequestContext::background().with_propagation_context(
            propagation_context_with_propagators(
                trace.clone(),
                PropagatorSet::from_spec("tracecontext"),
            ),
        );
        let http_req = HttpRequest {
            method: "GET".to_string(),
            url: "/prometheus/api/v1/metadata".to_string(),
            headers: vec![Header {
                key: "traceparent".to_string(),
                values: vec![existing.to_string()],
            }],
            body: Default::default(),
        };
        let mut req = FrontendRequest::new(8, String::new(), "tenant-1".to_string(), false, ctx);
        req.payload = FrontendRequestPayload::Http(Arc::new(http_req));

        let msg = FrontendToSchedulerAdapter
            .frontend_to_scheduler_enqueue_request(&req, "127.0.0.1:9095")
            .unwrap();
        let Some(frontend_to_scheduler::Payload::HttpRequest(out)) = msg.payload else {
            panic!("expected HttpRequest payload");
        };
        let tps: Vec<&str> = out
            .headers
            .iter()
            .filter(|h| h.key == "traceparent")
            .flat_map(|h| h.values.iter().map(String::as_str))
            .collect();
        assert_eq!(tps, vec![existing, trace.to_traceparent().as_str()]);
        // Go HttpgrpcHeadersCarrier.Get returns the first matching entry.
        assert_eq!(go_carrier_get(&out.headers, "traceparent"), Some(existing));
    }

    #[test]
    fn enqueue_http_request_honors_jaeger_only_and_none_propagators() {
        let ordinary_span = TraceContext {
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            sampled: true,
            tracestate: Some("vendor=1".to_string()),
            baggage: Some("region=west".to_string()),
            jaeger_debug_id: None,
            ..Default::default()
        };

        // OTEL_PROPAGATORS=jaeger: ordinary non-debug span emits uber-trace-id and NO traceparent/baggage.
        let jaeger_only = PropagatorSet::from_spec("jaeger");
        let ctx_jaeger = crate::v2::frontend::RequestContext::background()
            .with_propagation_context(propagation_context_with_propagators(
                ordinary_span.clone(),
                jaeger_only,
            ));
        let incoming_http = HttpRequest {
            method: "GET".to_string(),
            url: "/prometheus/api/v1/metadata".to_string(),
            headers: vec![Header {
                key: "Uber-Trace-Id".to_string(),
                values: vec!["11111111111111111111111111111111:9999999999999999:0:1".to_string()],
            }],
            body: Default::default(),
        };
        let mut req_jaeger =
            FrontendRequest::new(9, String::new(), "tenant-1".to_string(), false, ctx_jaeger);
        req_jaeger.payload = FrontendRequestPayload::Http(Arc::new(incoming_http.clone()));
        let msg = FrontendToSchedulerAdapter
            .frontend_to_scheduler_enqueue_request(&req_jaeger, "127.0.0.1:9095")
            .unwrap();
        let Some(frontend_to_scheduler::Payload::HttpRequest(out)) = msg.payload else {
            panic!("expected HttpRequest payload");
        };
        assert_eq!(
            go_carrier_get(&out.headers, "uber-trace-id"),
            Some("11111111111111111111111111111111:2222222222222222:0:1")
        );
        assert_eq!(go_carrier_get(&out.headers, "traceparent"), None);
        assert_eq!(go_carrier_get(&out.headers, "tracestate"), None);
        assert_eq!(go_carrier_get(&out.headers, "baggage"), None);

        // OTEL_PROPAGATORS=none: emits NO carrier headers even with an active span.
        let ctx_none = crate::v2::frontend::RequestContext::background().with_propagation_context(
            propagation_context_with_propagators(ordinary_span, PropagatorSet::none()),
        );
        let mut req_none =
            FrontendRequest::new(10, String::new(), "tenant-1".to_string(), false, ctx_none);
        req_none.payload = FrontendRequestPayload::Http(Arc::new(incoming_http));
        let msg = FrontendToSchedulerAdapter
            .frontend_to_scheduler_enqueue_request(&req_none, "127.0.0.1:9095")
            .unwrap();
        let Some(frontend_to_scheduler::Payload::HttpRequest(out)) = msg.payload else {
            panic!("expected HttpRequest payload");
        };
        assert_eq!(go_carrier_get(&out.headers, "traceparent"), None);
        assert_eq!(go_carrier_get(&out.headers, "tracestate"), None);
        assert_eq!(go_carrier_get(&out.headers, "baggage"), None);
        assert_eq!(go_carrier_get(&out.headers, "uber-trace-id"), None);
        assert_eq!(out.headers.len(), 1);
        assert_eq!(out.headers[0].key, "Uber-Trace-Id");
    }

    #[test]
    fn enqueue_http_request_preserves_configured_propagator_injection_order() {
        let trace = TraceContext {
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            sampled: true,
            tracestate: Some("vendor=1".to_string()),
            baggage: Some("region=west".to_string()),
            ..Default::default()
        };
        let ctx = crate::v2::frontend::RequestContext::background().with_propagation_context(
            propagation_context_with_propagators(
                trace.clone(),
                PropagatorSet::from_spec("jaeger,tracecontext"),
            ),
        );
        let http_req = HttpRequest {
            method: "GET".to_string(),
            url: "/prometheus/api/v1/metadata".to_string(),
            headers: Vec::new(),
            body: Default::default(),
        };
        let mut req = FrontendRequest::new(11, String::new(), "tenant-1".to_string(), false, ctx);
        req.payload = FrontendRequestPayload::Http(Arc::new(http_req));
        let msg = FrontendToSchedulerAdapter
            .frontend_to_scheduler_enqueue_request(&req, "127.0.0.1:9095")
            .unwrap();
        let Some(frontend_to_scheduler::Payload::HttpRequest(out)) = msg.payload else {
            panic!("expected HttpRequest payload");
        };
        let keys: Vec<&str> = out.headers.iter().map(|h| h.key.as_str()).collect();
        assert_eq!(keys, vec!["uber-trace-id", "tracestate", "traceparent"]);
    }
}
