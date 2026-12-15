//! HTTP headers carried in an httpgrpc request.
//!
//! Ported from github.com/grafana/mimir/pkg/util/httpgrpcutil/carrier.go

use mimir_proto::httpgrpcpb::{Header, HttpRequest};

use crate::propagation::{Context, ContextKey};
use crate::tracing::{extract_from_exact_headers, global_tracing, PropagatorSet, TraceContext};

fn trace_context_key() -> ContextKey<TraceContext> {
    ContextKey::new("tracing.TraceContext")
}

/// Injects `trace_context` headers into an `httpgrpc::HttpRequest` in configured
/// `PropagatorSet` order, matching Go's `otel.GetTextMapPropagator().Inject(ctx, (*HttpgrpcHeadersCarrier)(req))`.
pub fn inject_into_httpgrpc_request(
    request: &mut HttpRequest,
    trace_context: &TraceContext,
    propagators: &PropagatorSet,
) {
    for (key, value) in trace_context.inject_headers(propagators) {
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

/// Extracts TraceContext from an httpgrpc request using exact key, first non-empty value
/// semantics matching Go's `HttpgrpcHeadersCarrier.Get`.
pub fn extract_from_httpgrpc_request(
    request: &HttpRequest,
    propagators: &PropagatorSet,
) -> TraceContext {
    let headers = request.headers.iter().filter_map(|header| {
        header
            .values
            .first()
            .map(|value| (header.key.as_str(), value.as_str()))
    });
    extract_from_exact_headers(headers, propagators)
}

/// Extracts the current tracing span context from an httpgrpc request using the globally
/// configured propagators.
///
/// Returns the derived context and whether the extracted span context is valid, matching
/// ContextWithSpanFromRequest.
pub fn context_with_span_from_request(ctx: &Context, request: &HttpRequest) -> (Context, bool) {
    let trace_context = match global_tracing().filter(|runtime| runtime.enabled) {
        Some(runtime) => extract_from_httpgrpc_request(request, &runtime.propagators),
        None => TraceContext::default(),
    };
    let valid = trace_context.is_valid();
    (ctx.with_value(trace_context_key(), trace_context), valid)
}

/// Returns the trace context stored by context_with_span_from_request.
pub fn trace_context_from_context(ctx: &Context) -> Option<&TraceContext> {
    ctx.value::<TraceContext, TraceContext>(&trace_context_key())
}

/// Go-style alias for context_with_span_from_request.
#[allow(non_snake_case)]
pub fn ContextWithSpanFromRequest(ctx: &Context, request: &HttpRequest) -> (Context, bool) {
    context_with_span_from_request(ctx, request)
}

/// A carrier over the headers of an httpgrpc HTTPRequest.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HttpgrpcHeadersCarrier(pub HttpRequest);

impl HttpgrpcHeadersCarrier {
    pub fn new(request: HttpRequest) -> Self {
        Self(request)
    }

    pub fn get(&self, key: &str) -> String {
        for header in &self.0.headers {
            if header.key == key && !header.values.is_empty() {
                return header.values[0].clone();
            }
        }
        String::new()
    }

    pub fn keys(&self) -> Vec<String> {
        let mut keys = Vec::with_capacity(self.0.headers.len());
        for header in &self.0.headers {
            keys.push(header.key.clone());
        }
        keys
    }

    pub fn set(&mut self, key: &str, value: &str) {
        self.0.headers.push(Header {
            key: key.to_string(),
            values: vec![value.to_string()],
        });
    }

    pub fn foreach_key<F>(&self, mut handler: F) -> crate::propagation::Result<()>
    where
        F: FnMut(&str, &str) -> crate::propagation::Result<()>,
    {
        for header in &self.0.headers {
            for value in &header.values {
                handler(&header.key, value)?;
            }
        }
        Ok(())
    }
}

#[allow(non_snake_case)]
impl HttpgrpcHeadersCarrier {
    pub fn Get(&self, key: &str) -> String {
        self.get(key)
    }

    pub fn Keys(&self) -> Vec<String> {
        self.keys()
    }

    pub fn Set(&mut self, key: &str, value: &str) {
        self.set(key, value);
    }

    pub fn ForeachKey<F>(&self, handler: F) -> crate::propagation::Result<()>
    where
        F: FnMut(&str, &str) -> crate::propagation::Result<()>,
    {
        self.foreach_key(handler)
    }
}

impl From<HttpRequest> for HttpgrpcHeadersCarrier {
    fn from(request: HttpRequest) -> Self {
        Self(request)
    }
}

impl From<HttpgrpcHeadersCarrier> for HttpRequest {
    fn from(carrier: HttpgrpcHeadersCarrier) -> Self {
        carrier.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn carrier_get_skips_empty_values_and_matches_exact_key() {
        let req = HttpRequest {
            headers: vec![
                Header {
                    key: "Traceparent".to_string(),
                    values: vec![
                        "00-11111111111111111111111111111111-9999999999999999-01".to_string(),
                    ],
                },
                Header {
                    key: "traceparent".to_string(),
                    values: vec![],
                },
                Header {
                    key: "traceparent".to_string(),
                    values: vec![
                        "00-11111111111111111111111111111111-2222222222222222-01".to_string(),
                        "00-11111111111111111111111111111111-3333333333333333-01".to_string(),
                    ],
                },
                Header {
                    key: "Baggage".to_string(),
                    values: vec!["caller=old".to_string()],
                },
                Header {
                    key: "baggage".to_string(),
                    values: vec!["frontend=new".to_string(), "second=ignored".to_string()],
                },
            ],
            ..Default::default()
        };

        let carrier = HttpgrpcHeadersCarrier::new(req.clone());
        assert_eq!(
            carrier.get("traceparent"),
            "00-11111111111111111111111111111111-2222222222222222-01"
        );
        assert_eq!(carrier.get("baggage"), "frontend=new");

        let extracted = extract_from_httpgrpc_request(&req, &PropagatorSet::default());
        assert_eq!(extracted.span_id_hex(), "2222222222222222");
        assert_eq!(extracted.baggage.as_deref(), Some("frontend=new"));
    }
}
