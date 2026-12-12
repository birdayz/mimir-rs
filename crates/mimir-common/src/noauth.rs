//! Ported from github.com/grafana/mimir/pkg/util/noauth/no_auth.go.

use hyper::{HeaderMap, Request};

use crate::tenant::ORG_ID_HEADER_NAME;

/// Injects the configured tenant ID into a request context when multitenancy is disabled.
#[derive(Debug, Clone)]
pub struct NoAuthTenant {
    tenant_id: String,
}

impl NoAuthTenant {
    pub fn new(tenant_id: impl Into<String>) -> Self {
        Self {
            tenant_id: tenant_id.into(),
        }
    }

    pub fn tenant_id(&self) -> &str {
        &self.tenant_id
    }

    pub fn inject_headers(&self, headers: &mut HeaderMap) {
        if let Ok(value) = self.tenant_id.parse() {
            headers.insert(ORG_ID_HEADER_NAME, value);
        }
    }

    pub fn wrap_request<B>(&self, request: &mut Request<B>) {
        self.inject_headers(request.headers_mut());
    }
}

/// HTTP middleware that injects `no_multitenancy_tenant` unless auth is enabled.
#[derive(Debug, Clone)]
pub struct NoAuthMiddleware {
    pub multitenancy_enabled: bool,
    pub no_multitenancy_tenant: String,
    pub no_grpc_auth_on: Vec<String>,
}

impl NoAuthMiddleware {
    pub fn new(
        multitenancy_enabled: bool,
        no_multitenancy_tenant: impl Into<String>,
        no_grpc_auth_on: Vec<String>,
    ) -> Self {
        Self {
            multitenancy_enabled,
            no_multitenancy_tenant: no_multitenancy_tenant.into(),
            no_grpc_auth_on,
        }
    }

    /// Returns true when the gRPC method bypasses the user-header auth interceptor.
    pub fn grpc_method_is_ignored(&self, full_method: &str) -> bool {
        self.multitenancy_enabled
            && self
                .no_grpc_auth_on
                .iter()
                .any(|method| method == full_method)
    }

    pub fn apply_http<B>(&self, request: &mut Request<B>) {
        if !self.multitenancy_enabled {
            NoAuthTenant::new(self.no_multitenancy_tenant.clone()).wrap_request(request);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_disabled_multitenancy_injects_tenant_header() {
        let mw = NoAuthMiddleware::new(false, "anonymous", vec![]);
        let mut req = Request::builder().body(()).unwrap();
        mw.apply_http(&mut req);
        assert_eq!(
            "anonymous",
            req.headers()
                .get(ORG_ID_HEADER_NAME)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default()
        );
    }

    #[test]
    fn test_enabled_multitenancy_leaves_headers_untouched() {
        let mw = NoAuthMiddleware::new(true, "anonymous", vec!["/ignored".to_string()]);
        let mut req = Request::builder().body(()).unwrap();
        mw.apply_http(&mut req);
        assert!(req.headers().is_empty());
        assert!(mw.grpc_method_is_ignored("/ignored"));
        assert!(!mw.grpc_method_is_ignored("/authenticated"));
    }
}
