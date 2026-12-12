//! gRPC client and connection pool used by the distributor.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/usagetrackerclient/grpc_client_pool.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_proto::ringpb::InstanceDesc;
use parking_lot::Mutex;
use prometheus::{Gauge, Opts, Registry};
use tonic::transport::{Channel, Endpoint};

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
    inner: UsageTrackerClient<Channel>,
    addr: String,
}

#[async_trait]
impl UsageTrackerRpcClient for ChannelClient {
    async fn track_series_batch(
        &self,
        request: TrackSeriesBatchRequest,
        timeout: Duration,
    ) -> Result<TrackSeriesBatchResponse, String> {
        let mut client = self.inner.clone();
        let call = client.track_series_batch(request);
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
        let call = client.get_users_close_to_limit(request);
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

/// Default factory creating real gRPC channels to usage-tracker instances.
pub struct ChannelClientFactory {
    pub connect_timeout: Duration,
    pub max_recv_msg_size: usize,
    pub max_send_msg_size: usize,
    pub request_duration: Option<prometheus::HistogramVec>,
}

impl UsageTrackerClientFactory for ChannelClientFactory {
    fn get_client(
        &self,
        instance: &InstanceDesc,
    ) -> Result<Arc<dyn UsageTrackerRpcClient>, String> {
        let endpoint = Endpoint::from_shared(format!("http://{}", instance.addr))
            .map_err(|e| format!("invalid usage-tracker address {}: {e}", instance.addr))?
            .connect_timeout(self.connect_timeout);
        let channel = endpoint.connect_lazy();
        let client = UsageTrackerClient::new(channel);
        let _ = (&client, self.max_recv_msg_size, self.max_send_msg_size);
        Ok(Arc::new(ChannelClient {
            inner: client,
            addr: instance.addr.clone(),
        }))
    }
}

pub struct GrpcClientPool {
    factory: Arc<dyn UsageTrackerClientFactory>,
    clients: Mutex<HashMap<String, Arc<dyn UsageTrackerRpcClient>>>,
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
        if let Some(client) = self.clients.lock().get(&instance.id) {
            return Ok(Arc::clone(client));
        }
        let client = self.factory.get_client(instance)?;
        let mut clients = self.clients.lock();
        if let Some(existing) = clients.get(&instance.id) {
            return Ok(Arc::clone(existing));
        }
        clients.insert(instance.id.clone(), Arc::clone(&client));
        if let Some(gauge) = &self.clients_count {
            gauge.set(clients.len() as f64);
        }
        Ok(client)
    }

    pub fn remove(&self, instance_id: &str) {
        let mut clients = self.clients.lock();
        clients.remove(instance_id);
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
