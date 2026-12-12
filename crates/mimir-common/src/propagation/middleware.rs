//! HTTP middleware for extracting propagated values into the request context.
//!
//! Ported from github.com/grafana/mimir/pkg/util/propagation/middleware.go

use hyper::header::HeaderValue;
use hyper::{Request, Response, StatusCode};

use super::{Context, Extractor, HttpHeaderCarrier};

/// Creates an HTTP middleware that extracts propagation values from request headers.
///
/// The next handler receives the request with the derived Context stored in its extensions.
/// Extraction failures produce a 400 Bad Request response with the error text as body, matching
/// Go's http.Error.
pub fn middleware<E, B, F>(extractor: E, next: F) -> impl Fn(Request<B>) -> Response<String>
where
    E: Extractor,
    F: Fn(Request<B>) -> Response<String>,
{
    move |request| extract_into_request(&extractor, request, &next)
}

fn extract_into_request<E, B, F>(extractor: &E, request: Request<B>, next: F) -> Response<String>
where
    E: Extractor + ?Sized,
    F: FnOnce(Request<B>) -> Response<String>,
{
    let mut request = request;
    let parent = request
        .extensions()
        .get::<Context>()
        .cloned()
        .unwrap_or_else(Context::background);
    let carrier = HttpHeaderCarrier(request.headers().clone());
    match extractor.extract_from_carrier(&parent, &carrier) {
        Ok(ctx) => {
            request.extensions_mut().insert(ctx);
            next(request)
        }
        Err(err) => error_response(&err.to_string()),
    }
}

/// Builder-style wrapper matching dskit middleware.Interface.
pub struct Middleware<E> {
    extractor: E,
}

impl<E> Middleware<E>
where
    E: Extractor,
{
    pub fn new(extractor: E) -> Self {
        Self { extractor }
    }

    pub fn wrap<B, F>(&self, next: F) -> impl Fn(Request<B>) -> Response<String> + use<'_, B, F, E>
    where
        F: Fn(Request<B>) -> Response<String>,
    {
        move |request| extract_into_request(&self.extractor, request, &next)
    }
}

fn error_response(err: &str) -> Response<String> {
    let mut response = Response::new(format!("{err}\n"));
    *response.status_mut() = StatusCode::BAD_REQUEST;
    response.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    response.headers_mut().insert(
        hyper::header::HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    response
}

impl<E> Extractor for &E
where
    E: Extractor + ?Sized,
{
    fn extract_from_carrier(
        &self,
        ctx: &Context,
        carrier: &dyn super::Carrier,
    ) -> super::Result<Context> {
        (*self).extract_from_carrier(ctx, carrier)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::propagation::{BoxError, Carrier, ContextKey, Extractor, Result};

    #[derive(Clone, Debug)]
    struct TestContextKey;

    struct TestExtractor {
        key: String,
    }

    impl Extractor for TestExtractor {
        fn extract_from_carrier(&self, ctx: &Context, carrier: &dyn Carrier) -> Result<Context> {
            Ok(ctx.with_value(
                ContextKey::<TestContextKey>::new(&self.key),
                carrier.get(&self.key),
            ))
        }
    }

    // Upstream: pkg/util/propagation/middleware_test.go::TestMiddleware_HappyPath
    #[test]
    fn test_middleware_happy_path() {
        let extractor = TestExtractor {
            key: "X-Header".to_string(),
        };

        let middleware = Middleware::new(extractor);
        let handler = middleware.wrap(|request: Request<String>| {
            let ctx = request.extensions().get::<Context>().cloned().unwrap();
            assert_eq!(
                Some(&"header-value".to_string()),
                ctx.value::<TestContextKey, String>(&ContextKey::new("X-Header"))
            );
            assert_eq!(
                Some(&"existing-value".to_string()),
                ctx.value::<TestContextKey, String>(&ContextKey::new("existing-key"))
            );
            let mut response = Response::new(String::new());
            *response.status_mut() = StatusCode::IM_A_TEAPOT;
            response
        });

        let ctx = Context::background().with_value(
            ContextKey::<TestContextKey>::new("existing-key"),
            "existing-value".to_string(),
        );
        let mut request = Request::builder()
            .method("GET")
            .uri("/")
            .body(String::new())
            .unwrap();
        request
            .headers_mut()
            .insert("X-Header", HeaderValue::from_static("header-value"));
        request.extensions_mut().insert(ctx);

        let response = handler(request);
        assert_eq!(StatusCode::IM_A_TEAPOT, response.status());
    }

    #[test]
    fn test_middleware_error_response() {
        struct Failing;
        impl Extractor for Failing {
            fn extract_from_carrier(
                &self,
                _ctx: &Context,
                _carrier: &dyn Carrier,
            ) -> Result<Context> {
                let err: BoxError = "something went wrong".into();
                Err(err)
            }
        }

        let handler = middleware(Failing, |_request: Request<String>| {
            Response::new("should not be called".to_string())
        });
        let response = handler(Request::new(String::new()));
        assert_eq!(StatusCode::BAD_REQUEST, response.status());
        assert_eq!("something went wrong\n", response.body());
    }
}
