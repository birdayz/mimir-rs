//! gRPC client and pool abstractions for Alertmanager replicas.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertmanager_client.go

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;

use crate::alertmanagerpb::{
    HttpRequest, HttpResponse, ReadStateRequest, ReadStateResponse, UpdateStateResponse,
};
use crate::clusterpb::Part;

pub const DISTRIBUTOR_CLIENT_REQUEST_DURATION: &str =
    "cortex_alertmanager_distributor_client_request_duration_seconds";
pub const DISTRIBUTOR_CLIENTS: &str = "cortex_alertmanager_distributor_clients";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HealthCheckResponse {
    pub status: String,
}

impl Default for HealthCheckResponse {
    fn default() -> Self {
        Self {
            status: "SERVING".into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientConfig {
    pub remote_timeout: Duration,
    pub health_check_grace_period: Duration,
    pub grpc_client: GrpcClientConfig,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            remote_timeout: Duration::from_secs(2),
            health_check_grace_period: Duration::ZERO,
            grpc_client: GrpcClientConfig::default(),
        }
    }
}

impl ClientConfig {
    pub fn register_flags_with_prefix(&self, prefix: &str, flags: &mut Vec<String>) {
        flags.push(format!("{prefix}.remote-timeout"));
        flags.push(format!("{prefix}.health-check-grace-period"));
        self.grpc_client.register_flags_with_prefix(prefix, flags);
    }

    pub fn request_duration_buckets() -> Vec<f64> {
        (0..7).map(|i| 0.008 * 4f64.powi(i)).collect()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GrpcClientConfig {
    pub custom_compressors: Vec<String>,
    pub cluster_validation_label: String,
}

impl GrpcClientConfig {
    pub fn register_flags_with_prefix(&self, prefix: &str, flags: &mut Vec<String>) {
        flags.push(format!("{prefix}.grpc-client"));
    }
}

#[async_trait]
pub trait AlertmanagerClient: Send + Sync {
    async fn handle_request(&self, req: &HttpRequest) -> Result<HttpResponse, String>;
    /// `UpdateState` RPC, with `user` injected as the org ID.
    async fn update_state(&self, user: &str, part: &Part) -> Result<UpdateStateResponse, String>;
    /// `ReadState` RPC, with `user` injected as the org ID.
    async fn read_state(
        &self,
        user: &str,
        req: &ReadStateRequest,
    ) -> Result<ReadStateResponse, String>;
    fn remote_address(&self) -> &str;
    fn close(&self) -> Result<(), String> {
        Ok(())
    }
    async fn health_check(&self) -> Result<HealthCheckResponse, String> {
        Ok(HealthCheckResponse::default())
    }
}

#[async_trait]
pub trait ClientsPool: Send + Sync {
    async fn get_client_for(&self, addr: &str) -> Result<Arc<dyn AlertmanagerClient>, String>;
}

/// A simple pool which creates clients through a factory. It keeps one client
/// per remote address, matching dskit's client pool semantics.
pub type ClientFactory =
    Arc<dyn Fn(&str) -> Result<Arc<dyn AlertmanagerClient>, String> + Send + Sync>;

pub struct AlertmanagerClientsPool {
    factory: ClientFactory,
    clients: parking_lot::Mutex<std::collections::BTreeMap<String, Arc<dyn AlertmanagerClient>>>,
}

impl AlertmanagerClientsPool {
    pub fn new(factory: ClientFactory) -> Self {
        Self {
            factory,
            clients: parking_lot::Mutex::new(std::collections::BTreeMap::new()),
        }
    }

    pub fn clients_count(&self) -> usize {
        self.clients.lock().len()
    }
}

#[async_trait]
impl ClientsPool for AlertmanagerClientsPool {
    async fn get_client_for(&self, addr: &str) -> Result<Arc<dyn AlertmanagerClient>, String> {
        if let Some(client) = self.clients.lock().get(addr).cloned() {
            return Ok(client);
        }
        let client = (self.factory)(addr)?;
        self.clients.lock().insert(addr.to_string(), client.clone());
        Ok(client)
    }
}
