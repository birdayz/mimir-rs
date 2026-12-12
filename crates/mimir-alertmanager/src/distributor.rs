//! Alertmanager distributor: tenant sharding and quorum fanout.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/distributor.go

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use http::{HeaderMap, Method, StatusCode};

use crate::alertmanagerpb::{HttpHeader, HttpRequest, HttpResponse};
use crate::merger::{Merger, Noop, V2AlertGroups, V2Alerts, V2SilenceId, V2Silences};

pub const ROUTE_NOT_SUPPORTED: &str = "route not supported by distributor";
pub const REQUEST_TOO_LARGE: &str = "Request body too large";
pub const FAILED_TO_PROCESS: &str = "Failed to process the request to the alertmanager";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    pub remote_timeout_ms: u64,
    pub health_check_grace_period_ms: u64,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            remote_timeout_ms: 2_000,
            health_check_grace_period_ms: 0,
        }
    }
}

#[async_trait]
pub trait AlertmanagerClient: Send + Sync {
    async fn handle_request(&self, req: &HttpRequest) -> Result<HttpResponse, String>;
    fn remote_address(&self) -> &str;
    fn close(&self) -> Result<(), String> {
        Ok(())
    }
}

#[async_trait]
pub trait ClientsPool: Send + Sync {
    async fn get_client_for(&self, addr: &str) -> Result<Arc<dyn AlertmanagerClient>, String>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RingInstance {
    pub addr: String,
    pub id: String,
    pub state: RingInstanceState,
    pub timestamp: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingInstanceState {
    Active,
    Joining,
    Leaving,
    Pending,
    Left,
    Unhealthy,
}

impl RingInstanceState {
    pub fn is_healthy_for_read_write(self) -> bool {
        self == Self::Active
    }
}

#[async_trait]
pub trait AlertmanagerRing: Send + Sync {
    async fn get(&self, token: u32) -> Result<Vec<RingInstance>, String>;
    async fn replication_factor(&self) -> usize;
    async fn instances_count(&self) -> usize;
}

#[derive(Debug, Clone)]
pub struct Request {
    pub method: Method,
    pub path: String,
    pub headers: HeaderMap,
    pub body: Bytes,
}

#[derive(Debug, Clone)]
pub struct Response {
    pub status: StatusCode,
    pub headers: HeaderMap,
    pub body: Bytes,
}

pub struct Distributor {
    pub cfg: ClientConfig,
    pub max_recv_msg_size: i64,
    pub ring: Arc<dyn AlertmanagerRing>,
    pub clients: Arc<dyn ClientsPool>,
}

impl Distributor {
    pub fn new(
        cfg: ClientConfig,
        max_recv_msg_size: i64,
        ring: Arc<dyn AlertmanagerRing>,
        clients: Arc<dyn ClientsPool>,
    ) -> Self {
        Self {
            cfg,
            max_recv_msg_size,
            ring,
            clients,
        }
    }

    pub fn is_quorum_write_path(path: &str) -> bool {
        path.ends_with("/alerts")
    }

    pub fn is_unary_write_path(path: &str) -> bool {
        path.ends_with("/silences")
    }

    pub fn is_unary_delete_path(path: &str) -> bool {
        path.rsplit_once('/')
            .is_some_and(|(dir, _)| dir.ends_with("/silence"))
    }

    pub fn is_quorum_read_path(path: &str) -> Option<Arc<dyn Merger>> {
        if path.ends_with("/v2/alerts") {
            return Some(Arc::new(V2Alerts));
        }
        if path.ends_with("/v2/alerts/groups") {
            return Some(Arc::new(V2AlertGroups));
        }
        if path.ends_with("/v2/silences") {
            return Some(Arc::new(V2Silences));
        }
        if path
            .rsplit_once('/')
            .is_some_and(|(dir, _)| dir.ends_with("/v2/silence"))
        {
            return Some(Arc::new(V2SilenceId));
        }
        None
    }

    pub async fn distribute_request(&self, user_id: Option<&str>, req: Request) -> Response {
        let Some(user_id) = user_id else {
            return error_response(StatusCode::UNAUTHORIZED, "no org id");
        };
        match req.method {
            Method::POST if Self::is_quorum_write_path(&req.path) => {
                self.do_quorum(user_id, req, Arc::new(Noop)).await
            }
            Method::POST if Self::is_unary_write_path(&req.path) => {
                self.do_unary(user_id, req).await
            }
            Method::DELETE if Self::is_unary_delete_path(&req.path) => {
                self.do_unary(user_id, req).await
            }
            Method::GET | Method::HEAD => {
                if let Some(merger) = Self::is_quorum_read_path(&req.path) {
                    self.do_quorum(user_id, req, merger).await
                } else {
                    self.do_unary(user_id, req).await
                }
            }
            _ => error_response(StatusCode::NOT_FOUND, ROUTE_NOT_SUPPORTED),
        }
    }

    #[allow(clippy::result_large_err)]
    fn read_body(&self, req: &Request) -> Result<Bytes, Response> {
        if self.max_recv_msg_size > 0 && req.body.len() as i64 > self.max_recv_msg_size {
            return Err(error_response(
                StatusCode::PAYLOAD_TOO_LARGE,
                REQUEST_TOO_LARGE,
            ));
        }
        Ok(req.body.clone())
    }

    fn headers_to_grpc(headers: &HeaderMap) -> Vec<HttpHeader> {
        let mut grouped: Vec<HttpHeader> = Vec::new();
        for (name, value) in headers {
            let value = value.to_str().unwrap_or("").to_string();
            if let Some(header) = grouped
                .iter_mut()
                .find(|h| h.key.eq_ignore_ascii_case(name.as_str()))
            {
                header.values.push(value);
            } else {
                grouped.push(HttpHeader {
                    key: name.as_str().to_string(),
                    values: vec![value],
                });
            }
        }
        grouped
    }

    fn grpc_to_headers(headers: &[HttpHeader]) -> HeaderMap {
        let mut out = HeaderMap::new();
        for h in headers {
            for v in &h.values {
                if let (Ok(name), Ok(value)) = (
                    http::header::HeaderName::from_bytes(h.key.as_bytes()),
                    http::header::HeaderValue::from_str(v),
                ) {
                    out.append(name, value);
                }
            }
        }
        out
    }

    fn to_grpc_request(&self, req: &Request, body: Bytes) -> HttpRequest {
        HttpRequest {
            method: req.method.as_str().to_string(),
            url: req.path.clone(),
            headers: Self::headers_to_grpc(&req.headers),
            body: body.to_vec(),
        }
    }

    async fn do_quorum(&self, user_id: &str, req: Request, merger: Arc<dyn Merger>) -> Response {
        let body = match self.read_body(&req) {
            Ok(b) => b,
            Err(resp) => return resp,
        };
        let grpc_req = self.to_grpc_request(&req, body);
        let instances = match self.ring.get(shard_by_user(user_id)).await {
            Ok(i) => i
                .into_iter()
                .filter(|i| i.state.is_healthy_for_read_write())
                .collect::<Vec<_>>(),
            Err(_) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, ""),
        };
        if instances.is_empty() {
            return error_response(StatusCode::INTERNAL_SERVER_ERROR, "");
        }
        let rf = self.ring.replication_factor().await.max(1);
        let quorum = rf / 2 + 1;
        let mut responses = Vec::new();
        let mut last_error = None;
        for instance in instances.iter().take(rf) {
            let client = match self.clients.get_client_for(&instance.addr).await {
                Ok(c) => c,
                Err(e) => {
                    last_error = Some(e);
                    continue;
                }
            };
            match client.handle_request(&grpc_req).await {
                Ok(resp) if resp.code / 100 == 2 => responses.push(resp),
                Ok(resp) => return self.respond_from_grpc(resp),
                Err(e) => last_error = Some(e),
            }
        }
        if responses.len() < quorum {
            return error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &last_error.unwrap_or_default(),
            );
        }
        let bodies: Vec<Vec<u8>> = responses.iter().map(|r| r.body.clone()).collect();
        match merger.merge_responses(&bodies) {
            Ok(body) => Response {
                status: StatusCode::from_u16(responses[0].code as u16).unwrap_or(StatusCode::OK),
                headers: Self::grpc_to_headers(&responses[0].headers),
                body: Bytes::from(body),
            },
            Err(_) => error_response(StatusCode::INTERNAL_SERVER_ERROR, ""),
        }
    }

    async fn do_unary(&self, user_id: &str, req: Request) -> Response {
        let body = match self.read_body(&req) {
            Ok(b) => b,
            Err(resp) => return resp,
        };
        let grpc_req = self.to_grpc_request(&req, body);
        let instances = match self.ring.get(shard_by_user(user_id)).await {
            Ok(i) => i
                .into_iter()
                .filter(|i| i.state.is_healthy_for_read_write())
                .collect::<Vec<_>>(),
            Err(_) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, ""),
        };
        let Some(instance) = instances.first() else {
            return error_response(StatusCode::INTERNAL_SERVER_ERROR, "");
        };
        let client = match self.clients.get_client_for(&instance.addr).await {
            Ok(c) => c,
            Err(e) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, &e),
        };
        match client.handle_request(&grpc_req).await {
            Ok(resp) => self.respond_from_grpc(resp),
            Err(e) => error_response(StatusCode::INTERNAL_SERVER_ERROR, &e),
        }
    }

    fn respond_from_grpc(&self, resp: HttpResponse) -> Response {
        Response {
            status: StatusCode::from_u16(resp.code as u16).unwrap_or(StatusCode::OK),
            headers: Self::grpc_to_headers(&resp.headers),
            body: Bytes::from(resp.body),
        }
    }
}

pub fn shard_by_user(user_id: &str) -> u32 {
    let mut h: u32 = 0x811c9dc5;
    for b in user_id.as_bytes() {
        h ^= u32::from(*b);
        h = h.wrapping_mul(0x01000193);
    }
    h
}

fn error_response(status: StatusCode, message: &str) -> Response {
    let body = if message.is_empty() {
        Bytes::new()
    } else {
        Bytes::from(format!("{message}\n"))
    };
    Response {
        status,
        headers: HeaderMap::new(),
        body,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Mutex;

    struct FakeClient {
        addr: String,
        response: Mutex<HttpResponse>,
        calls: AtomicUsize,
    }

    #[async_trait]
    impl AlertmanagerClient for FakeClient {
        async fn handle_request(&self, _req: &HttpRequest) -> Result<HttpResponse, String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(self.response.lock().await.clone())
        }
        fn remote_address(&self) -> &str {
            &self.addr
        }
    }

    struct FakePool {
        clients: BTreeMap<String, Arc<FakeClient>>,
    }

    #[async_trait]
    impl ClientsPool for FakePool {
        async fn get_client_for(&self, addr: &str) -> Result<Arc<dyn AlertmanagerClient>, String> {
            self.clients
                .get(addr)
                .cloned()
                .map(|c| c as Arc<dyn AlertmanagerClient>)
                .ok_or_else(|| "no client".to_string())
        }
    }

    struct FakeRing {
        instances: Vec<String>,
    }

    #[async_trait]
    impl AlertmanagerRing for FakeRing {
        async fn get(&self, _token: u32) -> Result<Vec<RingInstance>, String> {
            Ok(self
                .instances
                .iter()
                .map(|addr| RingInstance {
                    addr: addr.clone(),
                    id: addr.clone(),
                    state: RingInstanceState::Active,
                    timestamp: 0,
                })
                .collect())
        }
        async fn replication_factor(&self) -> usize {
            self.instances.len()
        }
        async fn instances_count(&self) -> usize {
            self.instances.len()
        }
    }

    fn client(addr: &str, code: i32, body: &[u8]) -> Arc<FakeClient> {
        Arc::new(FakeClient {
            addr: addr.into(),
            response: Mutex::new(HttpResponse {
                code,
                headers: vec![],
                body: body.to_vec(),
            }),
            calls: AtomicUsize::new(0),
        })
    }

    // Upstream: pkg/alertmanager/distributor_test.go::TestDistributor_DistributeRequest
    #[tokio::test]
    async fn test_distributor_distribute_request() {
        let happy = client("a", 200, b"[]");
        let clients = BTreeMap::from([
            ("a".to_string(), happy.clone()),
            ("b".to_string(), client("b", 200, b"[]")),
            ("c".to_string(), client("c", 200, b"[]")),
        ]);
        let ring = Arc::new(FakeRing {
            instances: clients.keys().cloned().collect(),
        });
        let pool = Arc::new(FakePool { clients });
        let d = Distributor::new(ClientConfig::default(), 1 << 20, ring, pool);

        let req = Request {
            method: Method::POST,
            path: "/api/v1/alerts".into(),
            headers: HeaderMap::new(),
            body: Bytes::from_static(b"alert"),
        };
        let resp = d.distribute_request(Some("user"), req).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(happy.calls.load(Ordering::SeqCst), 1);

        let req = Request {
            method: Method::GET,
            path: "/api/v2/alerts".into(),
            headers: HeaderMap::new(),
            body: Bytes::new(),
        };
        let resp = d.distribute_request(Some("user"), req).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(resp.body, Bytes::from_static(b"[]"));

        let req = Request {
            method: Method::GET,
            path: "/api/v2/alerts/groups".into(),
            headers: HeaderMap::new(),
            body: Bytes::new(),
        };
        let resp = d.distribute_request(Some("user"), req).await;
        assert_eq!(resp.status, StatusCode::OK);

        let req = Request {
            method: Method::POST,
            path: "/api/v2/alerts/groups".into(),
            headers: HeaderMap::new(),
            body: Bytes::new(),
        };
        let resp = d.distribute_request(Some("user"), req).await;
        assert_eq!(resp.status, StatusCode::NOT_FOUND);

        let req = Request {
            method: Method::POST,
            path: "/api/v2/silences".into(),
            headers: HeaderMap::new(),
            body: Bytes::new(),
        };
        let resp = d.distribute_request(Some("user"), req).await;
        assert_eq!(resp.status, StatusCode::OK);

        let req = Request {
            method: Method::DELETE,
            path: "/api/v2/silence/abc".into(),
            headers: HeaderMap::new(),
            body: Bytes::new(),
        };
        let resp = d.distribute_request(Some("user"), req).await;
        assert_eq!(resp.status, StatusCode::OK);

        let resp = d
            .distribute_request(
                None,
                Request {
                    method: Method::GET,
                    path: "/".into(),
                    headers: HeaderMap::new(),
                    body: Bytes::new(),
                },
            )
            .await;
        assert_eq!(resp.status, StatusCode::UNAUTHORIZED);

        assert_eq!(shard_by_user("user"), shard_by_user("user"));
        assert_ne!(shard_by_user("user"), shard_by_user("other"));
    }
}
