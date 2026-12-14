//! gRPC client and connection pool used by the distributor.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/usagetrackerclient/grpc_client_pool.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_common::grpc::GrpcClientSettings;
use mimir_common::grpc_compression::GrpcCompressionChannel;
use mimir_config::GRPCClientConfig;
use mimir_proto::ringpb::InstanceDesc;
use mimir_ring::partition_ring::InstanceRingReader;
use parking_lot::Mutex;
use prometheus::{Gauge, Opts, Registry};
use tonic::transport::Channel;

use crate::usagetrackerpb::usage_tracker_client::UsageTrackerClient;
use crate::usagetrackerpb::{
    GetUsersCloseToLimitRequest, GetUsersCloseToLimitResponse, TrackSeriesBatchRequest,
    TrackSeriesBatchResponse,
};

#[async_trait]
pub trait UsageTrackerRpcClient: Send + Sync {
    async fn track_series_batch(
        &self,
        request: TrackSeriesBatchRequest,
        timeout: Duration,
    ) -> Result<TrackSeriesBatchResponse, String>;

    async fn get_users_close_to_limit(
        &self,
        request: GetUsersCloseToLimitRequest,
        timeout: Duration,
    ) -> Result<GetUsersCloseToLimitResponse, String>;

    fn remote_address(&self) -> String;
}

pub trait UsageTrackerClientFactory: Send + Sync {
    fn get_client(&self, instance: &InstanceDesc)
        -> Result<Arc<dyn UsageTrackerRpcClient>, String>;
}

pub struct FnClientFactory<F>(pub F);

impl<F> UsageTrackerClientFactory for FnClientFactory<F>
where
    F: Fn(&InstanceDesc) -> Result<Arc<dyn UsageTrackerRpcClient>, String> + Send + Sync,
{
    fn get_client(
        &self,
        instance: &InstanceDesc,
    ) -> Result<Arc<dyn UsageTrackerRpcClient>, String> {
        (self.0)(instance)
    }
}

pub struct ChannelClient {
    inner: UsageTrackerClient<GrpcCompressionChannel<Channel>>,
    addr: String,
    cluster_label: String,
}

impl ChannelClient {
    fn request<T>(&self, message: T) -> tonic::Request<T> {
        let mut request = tonic::Request::new(message);
        if !self.cluster_label.is_empty() {
            if let Ok(value) = self.cluster_label.parse() {
                request.metadata_mut().insert("x-cluster", value);
            }
        }
        request
    }
}

#[async_trait]
impl UsageTrackerRpcClient for ChannelClient {
    async fn track_series_batch(
        &self,
        request: TrackSeriesBatchRequest,
        timeout: Duration,
    ) -> Result<TrackSeriesBatchResponse, String> {
        let mut client = self.inner.clone();
        let call = client.track_series_batch(self.request(request));
        match tokio::time::timeout(timeout, call).await {
            Ok(Ok(resp)) => Ok(resp.into_inner()),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("context deadline exceeded".to_string()),
        }
    }

    async fn get_users_close_to_limit(
        &self,
        request: GetUsersCloseToLimitRequest,
        timeout: Duration,
    ) -> Result<GetUsersCloseToLimitResponse, String> {
        let mut client = self.inner.clone();
        let call = client.get_users_close_to_limit(self.request(request));
        match tokio::time::timeout(timeout, call).await {
            Ok(Ok(resp)) => Ok(resp.into_inner()),
            Ok(Err(e)) => Err(e.to_string()),
            Err(_) => Err("context deadline exceeded".to_string()),
        }
    }

    fn remote_address(&self) -> String {
        self.addr.clone()
    }
}

/// Effective dskit `grpcclient.Config` for the usage-tracker client. Fails on an invalid
/// compression or an unusable TLS configuration instead of falling back to plaintext.
pub fn grpc_client_settings(cfg: &GRPCClientConfig) -> Result<GrpcClientSettings, String> {
    cfg.validate().map_err(|e| e.to_string())?;
    let d = GrpcClientSettings::default();
    let settings = GrpcClientSettings {
        max_recv_msg_size: cfg.max_recv_msg_size.max(0) as usize,
        max_send_msg_size: cfg.max_send_msg_size.max(0) as usize,
        grpc_compression: cfg.grpc_compression.clone(),
        initial_stream_window_size: cfg.initial_stream_window_size.0.min(u32::MAX as u64) as u32,
        initial_connection_window_size: cfg.initial_connection_window_size.0.min(u32::MAX as u64)
            as u32,
        tls_enabled: cfg.tls_enabled,
        tls_cert_path: cfg.tls_cert_path.clone(),
        tls_key_path: cfg.tls_key_path.clone(),
        tls_ca_path: cfg.tls_ca_path.clone(),
        tls_server_name: cfg.tls_server_name.clone(),
        tls_insecure_skip_verify: cfg.tls_insecure_skip_verify,
        tls_cipher_suites: cfg.tls_cipher_suites.clone(),
        tls_min_version: cfg.tls_min_version.clone(),
        connect_timeout: cfg.connect_timeout.as_std().unwrap_or(d.connect_timeout),
        keepalive_time: cfg.keepalive_time.as_std().unwrap_or(d.keepalive_time),
        keepalive_timeout: cfg.keepalive_timeout.as_std().unwrap_or(d.keepalive_timeout),
    };
    if settings.tls_enabled {
        settings.connector()?;
    }
    Ok(settings)
}

/// Default factory creating real gRPC channels to usage-tracker instances.
pub struct ChannelClientFactory {
    settings: GrpcClientSettings,
    cluster_label: String,
}

impl ChannelClientFactory {
    pub fn new(cfg: &GRPCClientConfig) -> Result<Self, String> {
        Ok(Self {
            settings: grpc_client_settings(cfg)?,
            cluster_label: cfg.cluster_validation.label.clone(),
        })
    }
}

impl UsageTrackerClientFactory for ChannelClientFactory {
    fn get_client(
        &self,
        instance: &InstanceDesc,
    ) -> Result<Arc<dyn UsageTrackerRpcClient>, String> {
        let channel = self
            .settings
            .connect(&instance.addr)
            .map_err(|e| format!("failed to dial usage-tracker {} {}: {e}", instance.id, instance.addr))?
            .connect_lazy();
        let client = UsageTrackerClient::new(self.settings.compression_channel(channel))
            .max_decoding_message_size(usize::MAX)
            .max_encoding_message_size(usize::MAX);
        Ok(Arc::new(ChannelClient {
            inner: client,
            addr: instance.addr.clone(),
            cluster_label: self.cluster_label.clone(),
        }))
    }
}

pub(crate) struct FailingClientFactory(pub(crate) String);

impl UsageTrackerClientFactory for FailingClientFactory {
    fn get_client(
        &self,
        _instance: &InstanceDesc,
    ) -> Result<Arc<dyn UsageTrackerRpcClient>, String> {
        Err(self.0.clone())
    }
}

struct PooledClient {
    instance_id: String,
    client: Arc<dyn UsageTrackerRpcClient>,
}

pub struct GrpcClientPool {
    factory: Arc<dyn UsageTrackerClientFactory>,
    clients: Mutex<HashMap<String, PooledClient>>,
    clients_count: Option<Gauge>,
}

impl GrpcClientPool {
    pub fn new(
        factory: Arc<dyn UsageTrackerClientFactory>,
        client_name: &str,
        registry: Option<&Registry>,
    ) -> Self {
        let clients_count = Gauge::with_opts(
            Opts::new(
                "cortex_usage_tracker_clients",
                "The current number of usage-tracker clients in the pool.",
            )
            .const_label("client", client_name),
        )
        .ok();
        if let (Some(gauge), Some(reg)) = (&clients_count, registry) {
            let _ = reg.register(Box::new(gauge.clone()));
        }
        Self {
            factory,
            clients: Mutex::new(HashMap::new()),
            clients_count,
        }
    }

    pub fn get_client_for_instance(
        &self,
        instance: &InstanceDesc,
    ) -> Result<Arc<dyn UsageTrackerRpcClient>, String> {
        if let Some(pooled) = self.clients.lock().get(&instance.addr) {
            return Ok(Arc::clone(&pooled.client));
        }
        let client = self.factory.get_client(instance)?;
        let mut clients = self.clients.lock();
        if let Some(existing) = clients.get(&instance.addr) {
            return Ok(Arc::clone(&existing.client));
        }
        clients.insert(
            instance.addr.clone(),
            PooledClient {
                instance_id: instance.id.clone(),
                client: Arc::clone(&client),
            },
        );
        if let Some(gauge) = &self.clients_count {
            gauge.set(clients.len() as f64);
        }
        Ok(client)
    }

    pub fn remove(&self, addr: &str) {
        let mut clients = self.clients.lock();
        clients.remove(addr);
        if let Some(gauge) = &self.clients_count {
            gauge.set(clients.len() as f64);
        }
    }

    /// Drops the clients whose instance is gone from the ring or now lives at another address
    /// (dskit `ring/client.Pool.removeStaleClients`).
    pub fn remove_stale_clients(&self, instances: &dyn InstanceRingReader) {
        let mut clients = self.clients.lock();
        clients.retain(|addr, pooled| {
            instances
                .get_instance(&pooled.instance_id)
                .is_ok_and(|current| current.addr == *addr)
        });
        if let Some(gauge) = &self.clients_count {
            gauge.set(clients.len() as f64);
        }
    }

    pub fn len(&self) -> usize {
        self.clients.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

pub fn new_usage_tracker_client_pool(
    factory: Arc<dyn UsageTrackerClientFactory>,
    client_name: &str,
    registry: Option<&Registry>,
) -> GrpcClientPool {
    GrpcClientPool::new(factory, client_name, registry)
}

pub fn request_duration_histogram(
    client_name: &str,
    registry: Option<&Registry>,
) -> Option<prometheus::HistogramVec> {
    let hist = prometheus::HistogramVec::new(
        prometheus::HistogramOpts::new(
            "cortex_usage_tracker_client_request_duration_seconds",
            "Time spent executing  a single request to a usage-tracker instance.",
        )
        .const_label("client", client_name),
        &["operation", "status_code"],
    )
    .ok()?;
    if let Some(reg) = registry {
        reg.register(Box::new(hist.clone())).ok()?;
    }
    Some(hist)
}
