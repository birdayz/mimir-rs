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

pub use crate::alertmanager_client::{AlertmanagerClient, ClientError, ClientsPool};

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

    fn path_without_query(path: &str) -> &str {
        path.split_once('?').map_or(path, |(p, _)| p)
    }

    pub fn is_quorum_write_path(path: &str) -> bool {
        Self::path_without_query(path).ends_with("/alerts")
    }

    pub fn is_unary_write_path(path: &str) -> bool {
        Self::path_without_query(path).ends_with("/silences")
    }

    pub fn is_unary_delete_path(path: &str) -> bool {
        Self::path_without_query(path)
            .rsplit_once('/')
            .is_some_and(|(dir, _)| dir.ends_with("/silence"))
    }

    pub fn is_quorum_read_path(path: &str) -> Option<Arc<dyn Merger>> {
        let path = Self::path_without_query(path);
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
            let key = mimir_proto::httpgrpcpb::canonical_header_key(name.as_str());
            let value = value.to_str().unwrap_or("").to_string();
            if let Some(header) = grouped.iter_mut().find(|h| h.key == key) {
                header.values.push(value);
            } else {
                grouped.push(HttpHeader {
                    key,
                    values: vec![value],
                });
            }
        }
        grouped
    }

    fn grpc_to_headers(headers: &[HttpHeader]) -> HeaderMap {
        let mut out = HeaderMap::new();
        for h in headers {
            if h.key.eq_ignore_ascii_case("content-length") {
                continue;
            }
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

    /// Go `doQuorum`: `ring.DoBatchWithOptions(RingOp, ...)` over the user's
    /// replication set. With the ignore-unhealthy strategy one successful
    /// replica is enough; the first error beyond that (every replica failed)
    /// is returned. Each replica gets the request on its own task so all of
    /// them receive it even after the batch returned.
    async fn do_quorum(&self, user_id: &str, req: Request, merger: Arc<dyn Merger>) -> Response {
        let body = match self.read_body(&req) {
            Ok(b) => b,
            Err(resp) => return resp,
        };
        let grpc_req = Arc::new(self.to_grpc_request(&req, body));
        let instances = match self.healthy_instances(user_id).await {
            Ok(i) => i,
            Err(e) => return respond_from_error(&ClientError::Other(e)),
        };
        let max_errors = instances.len() - 1;
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        for instance in instances {
            let tx = tx.clone();
            let clients = Arc::clone(&self.clients);
            let grpc_req = Arc::clone(&grpc_req);
            let timeout = self.remote_timeout();
            tokio::spawn(async move {
                let result = do_request(clients.as_ref(), &instance.addr, &grpc_req, timeout)
                    .await
                    .and_then(|resp| {
                        if resp.code / 100 != 2 {
                            Err(ClientError::Http(resp))
                        } else {
                            Ok(resp)
                        }
                    });
                let _ = tx.send(result);
            });
        }
        drop(tx);
        let mut responses = Vec::new();
        let mut errors = 0usize;
        while let Some(result) = rx.recv().await {
            match result {
                Ok(resp) => {
                    responses.push(resp);
                    break;
                }
                Err(err) => {
                    errors += 1;
                    if errors > max_errors {
                        return respond_from_error(&err);
                    }
                }
            }
        }
        while let Ok(Ok(resp)) = rx.try_recv() {
            responses.push(resp);
        }
        if responses.is_empty() {
            return error_response(StatusCode::INTERNAL_SERVER_ERROR, "");
        }
        let bodies: Vec<Vec<u8>> = responses.iter().map(|r| r.body.clone()).collect();
        match merger.merge_responses(&bodies) {
            Ok(body) => self.respond_from_grpc(HttpResponse {
                code: responses[0].code,
                headers: responses[0].headers.clone(),
                body,
            }),
            Err(_) => error_response(StatusCode::INTERNAL_SERVER_ERROR, ""),
        }
    }

    /// Go `doUnary`: one random replica of the user's replication set.
    async fn do_unary(&self, user_id: &str, req: Request) -> Response {
        let instances = match self.healthy_instances(user_id).await {
            Ok(i) => i,
            Err(_) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, ""),
        };
        let body = match self.read_body(&req) {
            Ok(b) => b,
            Err(resp) => return resp,
        };
        let grpc_req = self.to_grpc_request(&req, body);
        let instance = &instances[rand::random::<usize>() % instances.len()];
        match do_request(
            self.clients.as_ref(),
            &instance.addr,
            &grpc_req,
            self.remote_timeout(),
        )
        .await
        {
            Ok(resp) => self.respond_from_grpc(resp),
            Err(err) => respond_from_error(&err),
        }
    }

    /// `ring.Get(shardByUser(userID), RingOp, ...)`: the healthy replicas,
    /// an error when there are none.
    async fn healthy_instances(&self, user_id: &str) -> Result<Vec<RingInstance>, String> {
        let instances: Vec<_> = self
            .ring
            .get(shard_by_user(user_id))
            .await?
            .into_iter()
            .filter(|i| i.state.is_healthy_for_read_write())
            .collect();
        if instances.is_empty() {
            return Err("at least 1 healthy replica required, could only find 0".into());
        }
        Ok(instances)
    }

    fn remote_timeout(&self) -> std::time::Duration {
        std::time::Duration::from_millis(self.cfg.remote_timeout_ms)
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

/// Go `Distributor.doRequest`: the RPC under the client remote timeout.
async fn do_request(
    clients: &dyn ClientsPool,
    addr: &str,
    req: &HttpRequest,
    timeout: std::time::Duration,
) -> Result<HttpResponse, ClientError> {
    let client = clients.get_client_for(addr).await.map_err(|e| {
        ClientError::Other(format!(
            "failed to get alertmanager client from pool (alertmanager address: {addr}): {e}"
        ))
    })?;
    match tokio::time::timeout(timeout, client.handle_request_httpgrpc(req)).await {
        Ok(result) => result,
        Err(_) => Err(ClientError::Other("context deadline exceeded".into())),
    }
}

/// Go `respondFromError`: an httpgrpc error carries the response to send.
fn respond_from_error(err: &ClientError) -> Response {
    match err {
        ClientError::Http(resp) => Response {
            status: StatusCode::from_u16(resp.code as u16).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
            headers: Distributor::grpc_to_headers(&resp.headers),
            body: Bytes::from(resp.body.clone()),
        },
        ClientError::Other(e) => {
            tracing::error!(err = %e, "failed to process the request to the alertmanager");
            error_response(StatusCode::INTERNAL_SERVER_ERROR, FAILED_TO_PROCESS)
        }
    }
}

fn error_response(status: StatusCode, message: &str) -> Response {
    let mut headers = HeaderMap::new();
    let body = if message.is_empty() {
        Bytes::new()
    } else {
        headers.insert(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("text/plain; charset=utf-8"),
        );
        headers.insert(
            axum::http::header::X_CONTENT_TYPE_OPTIONS,
            axum::http::HeaderValue::from_static("nosniff"),
        );
        Bytes::from(format!("{message}\n"))
    };
    Response {
        status,
        headers,
        body,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Go `mockAlertmanager`: happy replicas answer 200, the others return
    /// an httpgrpc 500 error; requests are counted per path.
    struct MockAlertmanager {
        addr: String,
        happy: bool,
        response_body: Vec<u8>,
        received: parking_lot::Mutex<BTreeMap<String, usize>>,
        urls: parking_lot::Mutex<Vec<String>>,
    }

    impl MockAlertmanager {
        fn requests_count(&self, route: &str) -> usize {
            self.received.lock().get(route).copied().unwrap_or(0)
        }
    }

    fn header(key: &str, values: &[&str]) -> HttpHeader {
        HttpHeader {
            key: key.into(),
            values: values.iter().map(|v| v.to_string()).collect(),
        }
    }

    #[async_trait]
    impl AlertmanagerClient for MockAlertmanager {
        async fn handle_request(&self, req: &HttpRequest) -> Result<HttpResponse, String> {
            self.handle_request_httpgrpc(req).await.map_err(|e| e.to_string())
        }
        async fn handle_request_httpgrpc(&self, req: &HttpRequest) -> Result<HttpResponse, ClientError> {
            let path = req.url.split('?').next().unwrap_or_default().to_string();
            *self.received.lock().entry(path).or_default() += 1;
            self.urls.lock().push(req.url.clone());
            if self.happy {
                return Ok(HttpResponse {
                    code: 200,
                    headers: vec![
                        header("Content-Type", &["it-is-ok"]),
                        header("X-Content-Type-Options", &["ok-option-1", "ok-option-2"]),
                    ],
                    body: self.response_body.clone(),
                });
            }
            Err(ClientError::Http(HttpResponse {
                code: 500,
                headers: vec![
                    header("Content-Type", &["it-is-not-ok"]),
                    header("X-Content-Type-Options", &["not-ok-option-1", "not-ok-option-2"]),
                ],
                body: Vec::new(),
            }))
        }
        async fn update_state(
            &self,
            _user: &str,
            _part: &crate::clusterpb::Part,
        ) -> Result<crate::alertmanagerpb::UpdateStateResponse, String> {
            Err("unused".into())
        }
        async fn read_state(
            &self,
            _user: &str,
            _req: &crate::alertmanagerpb::ReadStateRequest,
        ) -> Result<crate::alertmanagerpb::ReadStateResponse, String> {
            Err("unused".into())
        }
        fn remote_address(&self) -> &str {
            &self.addr
        }
    }

    struct MockPool(BTreeMap<String, Arc<MockAlertmanager>>);

    #[async_trait]
    impl ClientsPool for MockPool {
        async fn get_client_for(&self, addr: &str) -> Result<Arc<dyn AlertmanagerClient>, String> {
            self.0
                .get(addr)
                .cloned()
                .map(|c| c as Arc<dyn AlertmanagerClient>)
                .ok_or_else(|| "no client".to_string())
        }
    }

    /// A ring whose replication set is the first `rf` ACTIVE instances.
    struct MockRing {
        addrs: Vec<String>,
        rf: usize,
    }

    #[async_trait]
    impl AlertmanagerRing for MockRing {
        async fn get(&self, _token: u32) -> Result<Vec<RingInstance>, String> {
            Ok(self
                .addrs
                .iter()
                .take(self.rf)
                .map(|addr| RingInstance {
                    addr: addr.clone(),
                    id: addr.clone(),
                    state: RingInstanceState::Active,
                    timestamp: 0,
                })
                .collect())
        }
        async fn replication_factor(&self) -> usize {
            self.rf
        }
        async fn instances_count(&self) -> usize {
            self.addrs.len()
        }
    }

    struct Case {
        name: &'static str,
        num_am: usize,
        num_happy_am: usize,
        replication_factor: usize,
        method: Method,
        exp_status_code: u16,
        expected_total_calls: usize,
        headers_not_preserved: bool,
        route: &'static str,
        response_body: &'static [u8],
    }

    fn case(name: &'static str, num_am: usize, num_happy_am: usize, method: Method, route: &'static str, exp_status_code: u16, expected_total_calls: usize) -> Case {
        Case {
            name,
            num_am,
            num_happy_am,
            replication_factor: 3,
            method,
            exp_status_code,
            expected_total_calls,
            headers_not_preserved: exp_status_code == 404,
            route,
            response_body: b"",
        }
    }

    // Upstream: pkg/alertmanager/distributor_test.go::TestDistributor_DistributeRequest
    #[tokio::test]
    async fn test_distributor_distribute_request() {
        let read_body = |mut c: Case, body: &'static [u8]| {
            c.response_body = body;
            c
        };
        let cases = vec![
            case("Write /alerts, Simple AM request, all AM healthy", 4, 4, Method::POST, "/alerts", 200, 3),
            case("Write /alerts, no healthy Alertmanagers", 3, 0, Method::POST, "/alerts", 500, 3),
            case("Write /alerts, 1 healthy Alertmanager out of 3", 3, 1, Method::POST, "/alerts", 200, 3),
            case("Write /alerts, 3 healthy Alertmanagers out of 5", 5, 3, Method::POST, "/alerts", 200, 3),
            read_body(case("Read /v2/alerts is sent to 3 AMs", 5, 5, Method::GET, "/v2/alerts", 200, 3), b"[]"),
            read_body(case("Read /v2/alerts/groups is sent to 3 AMs", 5, 5, Method::GET, "/v2/alerts/groups", 200, 3), b"[]"),
            case("Write /alerts/groups not supported", 5, 5, Method::POST, "/alerts/groups", 404, 0),
            read_body(case("Read /v2/silences is sent to 3 AMs", 5, 5, Method::GET, "/v2/silences", 200, 3), b"[]"),
            case("Write /silences is sent to only 1 AM", 5, 5, Method::POST, "/silences", 200, 1),
            read_body(
                case("Read /v2/silence/id is sent to 3 AMs", 5, 5, Method::GET, "/v2/silence/id", 200, 3),
                br#"{"id":"aaa","updatedAt":"2020-01-01T00:00:00Z"}"#,
            ),
            case("Write /silence/id not supported", 5, 5, Method::POST, "/silence/id", 404, 0),
            case("Delete /silence/id is sent to only 1 AM", 5, 5, Method::DELETE, "/silence/id", 200, 1),
            case("Read /status is sent to only 1 AM", 5, 5, Method::GET, "/status", 200, 1),
            case("Write /status not supported", 5, 5, Method::POST, "/status", 404, 0),
            case("Read /some/place/arbitrary is sent to only 1 AM", 5, 5, Method::GET, "/some/place/arbitrary", 200, 1),
            case("Read /receivers is sent to only 1 AM", 5, 5, Method::GET, "/receivers", 200, 1),
            case("Write /receivers not supported", 5, 5, Method::POST, "/receivers", 404, 0),
        ];
        for c in cases {
            let route = format!("/alertmanager/api/v1{}", c.route);
            let ams: Vec<Arc<MockAlertmanager>> = (0..c.num_am)
                .map(|i| {
                    Arc::new(MockAlertmanager {
                        addr: format!("127.0.0.1:{:05}", 10000 + i),
                        happy: i < c.num_happy_am,
                        response_body: c.response_body.to_vec(),
                        received: parking_lot::Mutex::new(BTreeMap::new()),
                        urls: parking_lot::Mutex::new(Vec::new()),
                    })
                })
                .collect();
            let ring = Arc::new(MockRing {
                addrs: ams.iter().map(|a| a.addr.clone()).collect(),
                rf: c.replication_factor,
            });
            let pool = Arc::new(MockPool(
                ams.iter().map(|a| (a.addr.clone(), Arc::clone(a))).collect(),
            ));
            let d = Distributor::new(ClientConfig::default(), 100 << 20, ring, pool);
            let resp = d
                .distribute_request(
                    Some("1"),
                    Request {
                        method: c.method.clone(),
                        path: route.clone(),
                        headers: HeaderMap::new(),
                        body: Bytes::from_static(&[1, 2, 3, 4]),
                    },
                )
                .await;
            assert_eq!(resp.status.as_u16(), c.exp_status_code, "{}", c.name);
            if !c.headers_not_preserved {
                let (ct, opts): (&[&str], &[&str]) = if resp.status == StatusCode::OK {
                    (&["it-is-ok"], &["ok-option-1", "ok-option-2"])
                } else {
                    (&["it-is-not-ok"], &["not-ok-option-1", "not-ok-option-2"])
                };
                let values = |name: &str| -> Vec<String> {
                    resp.headers
                        .get_all(name)
                        .iter()
                        .map(|v| v.to_str().unwrap().to_string())
                        .collect()
                };
                assert_eq!(values("Content-Type"), ct, "{}", c.name);
                assert_eq!(values("X-Content-Type-Options"), opts, "{}", c.name);
            }
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
            loop {
                let total: usize = ams
                    .iter()
                    .map(|a| {
                        let n = a.requests_count(&route);
                        assert!(n <= 1, "{}: duplicate requests {n}", c.name);
                        n
                    })
                    .sum();
                if total == c.expected_total_calls {
                    break;
                }
                assert!(tokio::time::Instant::now() < deadline, "{}: {total} calls", c.name);
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }
        assert_eq!(shard_by_user("user"), shard_by_user("user"));
        assert_ne!(shard_by_user("user"), shard_by_user("other"));
    }

    fn query_ams(happy: &[bool], body: &[u8]) -> Vec<Arc<MockAlertmanager>> {
        happy
            .iter()
            .enumerate()
            .map(|(i, h)| {
                Arc::new(MockAlertmanager {
                    addr: format!("127.0.0.1:{:05}", 20000 + i),
                    happy: *h,
                    response_body: body.to_vec(),
                    received: parking_lot::Mutex::new(BTreeMap::new()),
                    urls: parking_lot::Mutex::new(Vec::new()),
                })
            })
            .collect()
    }

    fn query_distributor(ams: &[Arc<MockAlertmanager>]) -> Distributor {
        let ring = Arc::new(MockRing {
            addrs: ams.iter().map(|a| a.addr.clone()).collect(),
            rf: 3,
        });
        let pool = Arc::new(MockPool(
            ams.iter().map(|a| (a.addr.clone(), Arc::clone(a))).collect(),
        ));
        Distributor::new(ClientConfig::default(), 100 << 20, ring, pool)
    }

    async fn run_with_query(
        method: Method,
        url: &str,
        happy: &[bool],
        body: &[u8],
        expected_calls: usize,
    ) -> (Response, Vec<String>) {
        let ams = query_ams(happy, body);
        let d = query_distributor(&ams);
        let resp = d
            .distribute_request(
                Some("1"),
                Request {
                    method,
                    path: url.to_string(),
                    headers: HeaderMap::new(),
                    body: Bytes::from_static(&[1, 2, 3, 4]),
                },
            )
            .await;
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(1);
        loop {
            let urls: Vec<String> = ams.iter().flat_map(|a| a.urls.lock().clone()).collect();
            if urls.len() >= expected_calls {
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                let urls: Vec<String> = ams.iter().flat_map(|a| a.urls.lock().clone()).collect();
                assert_eq!(urls.len(), expected_calls, "{urls:?}");
                return (resp, urls);
            }
            assert!(tokio::time::Instant::now() < deadline, "only {} calls", urls.len());
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    }

    #[test]
    fn path_classification_ignores_query_string() {
        assert!(Distributor::is_quorum_write_path("/am/api/v2/alerts?x=y"));
        assert!(!Distributor::is_quorum_write_path("/am/api/v2/silences?x=/alerts"));
        assert!(Distributor::is_unary_write_path("/am/api/v2/silences?x=y"));
        assert!(Distributor::is_unary_delete_path("/am/api/v2/silence/abc-123?x=y"));
        assert!(Distributor::is_quorum_read_path("/am/api/v2/alerts?filter=a%3Db&active=true").is_some());
        assert!(Distributor::is_quorum_read_path("/am/api/v2/alerts/groups?silenced=false").is_some());
        assert!(Distributor::is_quorum_read_path("/am/api/v2/silences?filter=foo%3Dbar").is_some());
        assert!(Distributor::is_quorum_read_path("/am/api/v2/silence/abc-123?foo=bar").is_some());
        assert!(Distributor::is_quorum_read_path("/am/api/v2/status?x=/v2/alerts").is_none());
    }

    #[tokio::test]
    async fn get_alerts_with_query_is_quorum_read_with_failover() {
        let url = "/alertmanager/api/v2/alerts?filter=a%3Db&active=true";
        let (resp, urls) = run_with_query(Method::GET, url, &[false, true, true, true], b"[]", 3).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert!(urls.iter().all(|u| u == url), "{urls:?}");
    }

    #[tokio::test]
    async fn get_alert_groups_with_query_is_quorum_read() {
        let url = "/alertmanager/api/v2/alerts/groups?silenced=false";
        let (resp, urls) = run_with_query(Method::GET, url, &[true; 5], b"[]", 3).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert!(urls.iter().all(|u| u == url), "{urls:?}");
    }

    #[tokio::test]
    async fn get_silences_with_query_is_quorum_read() {
        let url = "/alertmanager/api/v2/silences?filter=foo%3Dbar";
        let (resp, urls) = run_with_query(Method::GET, url, &[true; 5], b"[]", 3).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert!(urls.iter().all(|u| u == url), "{urls:?}");
    }

    #[tokio::test]
    async fn get_silence_by_id_with_query_is_quorum_read() {
        let url = "/alertmanager/api/v2/silence/abc-123?foo=bar";
        let body = br#"{"id":"aaa","updatedAt":"2020-01-01T00:00:00Z"}"#;
        let (resp, urls) = run_with_query(Method::GET, url, &[true; 5], body, 3).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert!(urls.iter().all(|u| u == url), "{urls:?}");
    }

    #[tokio::test]
    async fn post_alerts_with_query_reaches_all_replicas() {
        let url = "/alertmanager/api/v2/alerts?x=y";
        let (resp, urls) = run_with_query(Method::POST, url, &[true; 5], b"", 3).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert!(urls.iter().all(|u| u == url), "{urls:?}");
    }

    #[tokio::test]
    async fn post_silences_and_delete_silence_with_query_are_unary() {
        let url = "/alertmanager/api/v2/silences?x=y";
        let (resp, urls) = run_with_query(Method::POST, url, &[true; 5], b"", 1).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(urls, vec![url.to_string()]);

        let url = "/alertmanager/api/v2/silence/abc-123?x=y";
        let (resp, urls) = run_with_query(Method::DELETE, url, &[true; 5], b"", 1).await;
        assert_eq!(resp.status, StatusCode::OK);
        assert_eq!(urls, vec![url.to_string()]);
    }

    #[test]
    fn headers_to_grpc_canonicalizes_and_groups_repeated_values() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/json".parse().unwrap());
        headers.insert("x-scope-orgid", "tenant-1".parse().unwrap());
        headers.append("accept", "application/json".parse().unwrap());
        headers.append("accept", "text/plain".parse().unwrap());

        let grpc = Distributor::headers_to_grpc(&headers);
        let by_key = |key: &str| {
            grpc.iter()
                .filter(|h| h.key == key)
                .collect::<Vec<&HttpHeader>>()
        };
        assert_eq!(by_key("Content-Type").len(), 1);
        assert_eq!(by_key("Content-Type")[0].values, vec!["application/json"]);
        assert_eq!(by_key("X-Scope-Orgid").len(), 1);
        assert_eq!(by_key("X-Scope-Orgid")[0].values, vec!["tenant-1"]);
        assert_eq!(by_key("Accept").len(), 1);
        assert_eq!(
            by_key("Accept")[0].values,
            vec!["application/json", "text/plain"]
        );
        assert!(by_key("content-type").is_empty());
        assert!(by_key("x-scope-orgid").is_empty());
    }
}
