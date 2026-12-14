//! gRPC stream helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/util/grpc.go

use std::sync::{mpsc, Arc, Mutex};
use std::time::Duration;

pub const DEFAULT_HTTP2_INITIAL_WINDOW_SIZE: u32 = 65_535;
pub const EFFECTIVE_DEFAULT_STREAM_WINDOW_SIZE: u32 = 256 * 1024;
pub const EFFECTIVE_DEFAULT_CONNECTION_WINDOW_SIZE: u32 = 256 * 1024 * 1024;
pub const MAX_HTTP2_WINDOW_SIZE: u32 = (1 << 31) - 1;

/// Resolves the HTTP/2 stream and connection windows for a client. h2 ties the connection
/// window to per-stream application reads, so a few paused streams exhaust a default
/// 64 KiB connection window and stall every other RPC on it; values at or below the
/// HTTP/2 default are therefore raised.
pub fn effective_http2_window_sizes(configured_stream: u64, configured_connection: u64) -> (u32, u32) {
    let stream = if configured_stream > DEFAULT_HTTP2_INITIAL_WINDOW_SIZE as u64 {
        configured_stream.min(MAX_HTTP2_WINDOW_SIZE as u64) as u32
    } else {
        EFFECTIVE_DEFAULT_STREAM_WINDOW_SIZE
    };
    let conn = if configured_connection > DEFAULT_HTTP2_INITIAL_WINDOW_SIZE as u64 {
        configured_connection.min(MAX_HTTP2_WINDOW_SIZE as u64) as u32
    } else {
        ((EFFECTIVE_DEFAULT_CONNECTION_WINDOW_SIZE as u64)
            .max((stream as u64).saturating_mul(64))
            .min(1 << 30) as u32)
            .max(stream)
    };
    (stream, conn)
}

pub const ERR_CLOSE_AND_EXHAUST_TIMED_OUT: &str =
    "timed out waiting to exhaust stream after calling CloseSend, will continue exhausting stream in background";

pub trait Stream<T>: Send + 'static {
    fn close_send(&mut self) -> Result<(), String>;
    fn recv(&mut self) -> Result<T, String>;
}

pub trait MessageWithBufferRef {
    fn free_buffer(&mut self);
}

pub type SharedStream<T> = Arc<Mutex<dyn Stream<T>>>;

/// Closes the send side, then drains the stream so gRPC can release resources.
pub fn close_and_exhaust<T: Send + 'static>(stream: SharedStream<T>) -> Result<(), String> {
    stream
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .close_send()?;
    let (tx, rx) = mpsc::channel();
    std::thread::spawn(move || {
        loop {
            let next = {
                let mut guard = stream.lock().unwrap_or_else(|e| e.into_inner());
                guard.recv()
            };
            match next {
                Ok(mut msg) => {
                    if let Some(buffer) = (&mut msg as &mut dyn std::any::Any)
                        .downcast_mut::<Box<dyn MessageWithBufferRef>>()
                    {
                        buffer.free_buffer();
                    }
                }
                Err(_) => break,
            }
        }
        let _ = tx.send(());
    });
    match rx.recv_timeout(Duration::from_millis(200)) {
        Ok(()) => Ok(()),
        Err(_) => Err(ERR_CLOSE_AND_EXHAUST_TIMED_OUT.to_string()),
    }
}

/// Client-side settings for an internal gRPC channel, mirroring the relevant parts of
/// dskit grpcclient.Config / Mimir GRPCClientConfig.
#[derive(Clone, Debug)]
pub struct GrpcClientSettings {
    pub max_recv_msg_size: usize,
    pub max_send_msg_size: usize,
    pub grpc_compression: String,
    pub initial_stream_window_size: u32,
    pub initial_connection_window_size: u32,
    pub tls_enabled: bool,
    pub tls_cert_path: String,
    pub tls_key_path: String,
    pub tls_ca_path: String,
    pub tls_server_name: String,
    pub tls_insecure_skip_verify: bool,
    pub tls_cipher_suites: String,
    pub tls_min_version: String,
    pub connect_timeout: Duration,
    pub keepalive_time: Duration,
    pub keepalive_timeout: Duration,
}

impl Default for GrpcClientSettings {
    fn default() -> Self {
        Self {
            max_recv_msg_size: 100 << 20,
            max_send_msg_size: 100 << 20,
            grpc_compression: String::new(),
            initial_stream_window_size: 65535,
            initial_connection_window_size: 65535,
            tls_enabled: false,
            tls_cert_path: String::new(),
            tls_key_path: String::new(),
            tls_ca_path: String::new(),
            tls_server_name: String::new(),
            tls_insecure_skip_verify: false,
            tls_cipher_suites: String::new(),
            tls_min_version: String::new(),
            connect_timeout: Duration::from_secs(5),
            keepalive_time: Duration::from_secs(20),
            keepalive_timeout: Duration::from_secs(10),
        }
    }
}

/// Go's `defaultKeepaliveTime` / `defaultKeepaliveTimeout` from dskit grpcclient.
pub const DEFAULT_KEEPALIVE_TIME: Duration = Duration::from_secs(20);
pub const DEFAULT_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(10);

/// A tonic endpoint paired with the connector that terminates TLS, so the resolved
/// `rustls::ClientConfig` (CA roots, min version, cipher suites, skip-verify, client
/// identity, server name) is what actually runs the handshake.
pub struct GrpcEndpoint {
    endpoint: tonic::transport::Endpoint,
    connector: crate::grpc_connector::GrpcConnector,
}

impl GrpcEndpoint {
    pub fn uri(&self) -> &tonic::transport::Uri {
        self.endpoint.uri()
    }

    pub fn tls_enabled(&self) -> bool {
        self.connector.tls_enabled()
    }

    pub fn connect_lazy(self) -> tonic::transport::Channel {
        self.endpoint.connect_with_connector_lazy(self.connector)
    }

    pub async fn connect(self) -> Result<tonic::transport::Channel, tonic::transport::Error> {
        self.endpoint.connect_with_connector(self.connector).await
    }
}

impl GrpcClientSettings {
    /// Keepalive parameters with Go's fallback for non-positive values
    /// (dskit `grpcclient.Config.keepaliveParams`).
    pub fn keepalive_params(&self) -> (Duration, Duration) {
        let time = if self.keepalive_time.is_zero() {
            DEFAULT_KEEPALIVE_TIME
        } else {
            self.keepalive_time
        };
        let timeout = if self.keepalive_timeout.is_zero() {
            DEFAULT_KEEPALIVE_TIMEOUT
        } else {
            self.keepalive_timeout
        };
        (time, timeout)
    }

    /// Builds the TLS-aware connector from the resolved dskit TLS settings.
    pub fn connector(&self) -> Result<crate::grpc_connector::GrpcConnector, String> {
        let tls = crate::tls::ClientConfig {
            cert_path: self.tls_cert_path.clone(),
            key_path: self.tls_key_path.clone(),
            ca_path: self.tls_ca_path.clone(),
            server_name: self.tls_server_name.clone(),
            insecure_skip_verify: self.tls_insecure_skip_verify,
            cipher_suites: self.tls_cipher_suites.clone(),
            min_version: self.tls_min_version.clone(),
        };
        crate::grpc_connector::connector_for(tls, self.tls_enabled, self.connect_timeout)
    }

    /// Applies these settings to a tonic endpoint (connect timeout, keepalive and HTTP/2
    /// windows). TLS is terminated by the connector from [`Self::connector`].
    pub fn apply_to_endpoint(
        &self,
        endpoint: tonic::transport::Endpoint,
    ) -> tonic::transport::Endpoint {
        let (keepalive_time, keepalive_timeout) = self.keepalive_params();
        let (stream_window, conn_window) = effective_http2_window_sizes(
            u64::from(self.initial_stream_window_size),
            u64::from(self.initial_connection_window_size),
        );
        endpoint
            .connect_timeout(self.connect_timeout)
            .tcp_keepalive(Some(keepalive_time))
            .http2_keep_alive_interval(keepalive_time)
            .keep_alive_timeout(keepalive_timeout)
            .keep_alive_while_idle(true)
            .initial_stream_window_size(Some(stream_window))
            .initial_connection_window_size(Some(conn_window))
    }

    pub fn connect(&self, address: &str) -> Result<GrpcEndpoint, String> {
        if address.starts_with("https://") && !self.tls_enabled {
            return Err(format!(
                "invalid TLS configuration for {address}: https target requires TLS to be enabled; refusing plaintext connection"
            ));
        }
        let address = address
            .strip_prefix("http://")
            .or_else(|| address.strip_prefix("https://"))
            .unwrap_or(address);
        let endpoint = tonic::transport::Endpoint::from_shared(format!("http://{address}"))
            .map_err(|e| format!("invalid gRPC endpoint {address}: {e}"))?;
        let connector = self
            .connector()
            .map_err(|e| format!("invalid TLS configuration for {address}: {e}"))?;
        Ok(GrpcEndpoint {
            endpoint: self.apply_to_endpoint(endpoint),
            connector,
        })
    }

    /// Wraps `inner` so calls use `grpc_compression` and the message size limits like
    /// dskit `grpcclient.Config.CallOptions`.
    pub fn compression_channel<S>(
        &self,
        inner: S,
    ) -> crate::grpc_compression::GrpcCompressionChannel<S> {
        crate::grpc_compression::GrpcCompressionChannel::new(
            inner,
            &self.grpc_compression,
            self.max_recv_msg_size,
            self.max_send_msg_size,
        )
    }
}

#[cfg(test)]
mod window_tests {
    use super::*;

    const MIB: u64 = 1024 * 1024;

    #[test]
    fn defaults_are_raised() {
        let want = (EFFECTIVE_DEFAULT_STREAM_WINDOW_SIZE, EFFECTIVE_DEFAULT_CONNECTION_WINDOW_SIZE);
        assert_eq!(effective_http2_window_sizes(65535, 65535), want);
        assert_eq!(effective_http2_window_sizes(0, 0), want);
        assert_eq!(want, (256 * 1024, 256 * 1024 * 1024));
    }

    #[test]
    fn explicit_stream_only_scales_connection() {
        assert_eq!(
            effective_http2_window_sizes(8 * MIB, 65535),
            ((8 * MIB) as u32, (512 * MIB) as u32)
        );
    }

    #[test]
    fn explicit_both_are_kept() {
        assert_eq!(
            effective_http2_window_sizes(MIB, 2 * MIB),
            (MIB as u32, (2 * MIB) as u32)
        );
    }

    #[test]
    fn explicit_connection_smaller_than_stream_is_kept() {
        assert_eq!(
            effective_http2_window_sizes(4 * MIB, MIB),
            ((4 * MIB) as u32, MIB as u32)
        );
    }

    #[test]
    fn overflow_is_clamped() {
        assert_eq!(
            effective_http2_window_sizes(u64::MAX, u64::MAX),
            (MAX_HTTP2_WINDOW_SIZE, MAX_HTTP2_WINDOW_SIZE)
        );
        assert_eq!(
            effective_http2_window_sizes(u64::MAX, 65535),
            (MAX_HTTP2_WINDOW_SIZE, MAX_HTTP2_WINDOW_SIZE)
        );
    }
}
