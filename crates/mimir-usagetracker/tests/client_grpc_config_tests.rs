//! The usage-tracker gRPC client honours the configured TLS and message size limits.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/usagetrackerclient/grpc_client_pool.go
//! (dialUsageTracker applies grpcclient.Config.DialOption). Fixtures are shared with
//! mimir-common: `ca_a` signs the server certificate (SAN: localhost, 127.0.0.1), `ca_b` is
//! unrelated.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_config::{GRPCClientConfig, GoDuration};
use mimir_proto::ringpb::InstanceDesc;
use mimir_usagetracker::usagetrackerclient::grpc_client_pool::{
    ChannelClientFactory, UsageTrackerClientFactory, UsageTrackerRpcClient,
};
use mimir_usagetracker::usagetrackerpb::usage_tracker_server::{UsageTracker, UsageTrackerServer};
use mimir_usagetracker::usagetrackerpb::{
    GetUsersCloseToLimitRequest, GetUsersCloseToLimitResponse, TrackSeriesBatchPartition,
    TrackSeriesBatchRequest, TrackSeriesBatchResponse, TrackSeriesBatchUser,
};
use tonic::transport::{Identity, Server, ServerTlsConfig};
use tonic::{Request, Response, Status};

const CALL_TIMEOUT: Duration = Duration::from_secs(5);
const USERS: usize = 64;

fn fixture(name: &str) -> String {
    format!(
        "{}/../mimir-common/tests/testdata/grpc_tls/{name}",
        env!("CARGO_MANIFEST_DIR")
    )
}

struct Tracker {
    track_calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl UsageTracker for Tracker {
    async fn track_series_batch(
        &self,
        _request: Request<TrackSeriesBatchRequest>,
    ) -> Result<Response<TrackSeriesBatchResponse>, Status> {
        self.track_calls.fetch_add(1, Ordering::SeqCst);
        Ok(Response::new(TrackSeriesBatchResponse::default()))
    }

    async fn get_users_close_to_limit(
        &self,
        request: Request<GetUsersCloseToLimitRequest>,
    ) -> Result<Response<GetUsersCloseToLimitResponse>, Status> {
        Ok(Response::new(GetUsersCloseToLimitResponse {
            sorted_user_ids: (0..USERS).map(|i| format!("tenant-{i:040}")).collect(),
            partition: request.into_inner().partition,
        }))
    }
}

async fn serve(tls: bool) -> (InstanceDesc, Arc<AtomicUsize>) {
    let track_calls = Arc::new(AtomicUsize::new(0));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let mut builder = Server::builder();
    if tls {
        let identity = Identity::from_pem(
            std::fs::read(fixture("srv.pem")).unwrap(),
            std::fs::read(fixture("srv.key")).unwrap(),
        );
        builder = builder
            .tls_config(ServerTlsConfig::new().identity(identity))
            .unwrap();
    }
    let svc = UsageTrackerServer::new(Tracker {
        track_calls: Arc::clone(&track_calls),
    });
    tokio::spawn(async move {
        builder
            .add_service(svc)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });
    let instance = InstanceDesc {
        id: "usage-tracker-zone-a-0".to_string(),
        addr: addr.to_string(),
        ..Default::default()
    };
    (instance, track_calls)
}

fn tls_config(ca: &str) -> GRPCClientConfig {
    GRPCClientConfig {
        tls_enabled: true,
        tls_ca_path: fixture(ca),
        connect_timeout: GoDuration::from_secs(2),
        ..Default::default()
    }
}

fn client(cfg: &GRPCClientConfig, instance: &InstanceDesc) -> Arc<dyn UsageTrackerRpcClient> {
    ChannelClientFactory::new(cfg)
        .unwrap()
        .get_client(instance)
        .unwrap()
}

async fn close_to_limit(client: &Arc<dyn UsageTrackerRpcClient>) -> Result<usize, String> {
    client
        .get_users_close_to_limit(GetUsersCloseToLimitRequest { partition: 1 }, CALL_TIMEOUT)
        .await
        .map(|r| r.sorted_user_ids.len())
}

fn big_request() -> TrackSeriesBatchRequest {
    TrackSeriesBatchRequest {
        partitions: vec![TrackSeriesBatchPartition {
            partition: 1,
            users: vec![TrackSeriesBatchUser {
                user_id: "tenant".to_string(),
                series_hashes: (0..1000).collect(),
            }],
        }],
    }
}

#[tokio::test]
async fn tls_only_tracker_is_served_with_the_configured_ca() {
    let (instance, _) = serve(true).await;
    let c = client(&tls_config("ca_a.pem"), &instance);
    assert_eq!(Ok(USERS), close_to_limit(&c).await);
}

#[tokio::test]
async fn tls_client_rejects_a_server_signed_by_another_ca() {
    let (instance, _) = serve(true).await;
    let c = client(&tls_config("ca_b.pem"), &instance);
    close_to_limit(&c)
        .await
        .expect_err("server cert not signed by the configured CA");
}

#[tokio::test]
async fn plaintext_client_cannot_use_a_tls_only_tracker() {
    let (instance, _) = serve(true).await;
    let cfg = GRPCClientConfig {
        connect_timeout: GoDuration::from_secs(2),
        ..Default::default()
    };
    let c = client(&cfg, &instance);
    close_to_limit(&c).await.expect_err("plaintext against TLS");
}

#[tokio::test]
async fn tls_client_cannot_use_a_plaintext_tracker() {
    let (instance, calls) = serve(false).await;
    let c = client(&tls_config("ca_a.pem"), &instance);
    close_to_limit(&c).await.expect_err("TLS against plaintext");
    c.track_series_batch(big_request(), CALL_TIMEOUT)
        .await
        .expect_err("TLS against plaintext");
    assert_eq!(0, calls.load(Ordering::SeqCst));
}

#[tokio::test]
async fn max_recv_msg_size_is_enforced() {
    let (instance, _) = serve(true).await;
    let mut cfg = tls_config("ca_a.pem");
    cfg.max_recv_msg_size = 128;
    let c = client(&cfg, &instance);
    let err = close_to_limit(&c).await.expect_err("response above the limit");
    assert!(err.contains("received message larger than max"), "{err}");

    cfg.max_recv_msg_size = 1 << 20;
    let c = client(&cfg, &instance);
    assert_eq!(Ok(USERS), close_to_limit(&c).await);
}

#[tokio::test]
async fn max_send_msg_size_is_enforced() {
    let (instance, calls) = serve(true).await;
    let mut cfg = tls_config("ca_a.pem");
    cfg.max_send_msg_size = 128;
    let c = client(&cfg, &instance);
    let err = c
        .track_series_batch(big_request(), CALL_TIMEOUT)
        .await
        .expect_err("request above the limit");
    assert!(err.contains("trying to send message larger than max"), "{err}");
    assert_eq!(0, calls.load(Ordering::SeqCst));

    cfg.max_send_msg_size = 1 << 20;
    let c = client(&cfg, &instance);
    c.track_series_batch(big_request(), CALL_TIMEOUT)
        .await
        .unwrap();
    assert_eq!(1, calls.load(Ordering::SeqCst));
}

#[test]
fn unusable_tls_config_fails_closed() {
    let mut cfg = tls_config("ca_a.pem");
    cfg.tls_ca_path = "/nonexistent/ca.pem".to_string();
    assert!(ChannelClientFactory::new(&cfg).is_err());
    cfg.tls_ca_path = fixture("ca_a.pem");
    cfg.tls_cert_path = fixture("srv.pem");
    cfg.tls_key_path = String::new();
    assert!(ChannelClientFactory::new(&cfg).is_err());
}
