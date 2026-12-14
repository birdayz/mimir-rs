//! gRPC channel construction for querier clients.
//!
//! Ported from github.com/grafana/dskit/grpcclient/grpcclient.go (DialOption).

use std::time::Duration;

use mimir_proto::grpcclient::Config;
use tonic::transport::{Channel, Endpoint};

/// Builds an endpoint carrying the keepalive, window-size and connect-timeout settings.
/// TLS is not configured here: the connector from [`channel`] terminates it.
pub fn endpoint(address: &str, cfg: &Config) -> Result<Endpoint, String> {
    let keepalive = cfg.keepalive_params();
    let mut endpoint = Endpoint::from_shared(format!("http://{address}"))
        .map_err(|err| format!("invalid gRPC address {address}: {err}"))?
        .tcp_keepalive(Some(keepalive.time))
        .http2_keep_alive_interval(keepalive.time)
        .keep_alive_timeout(keepalive.timeout)
        .keep_alive_while_idle(true);
    if cfg.connect_timeout > Duration::ZERO {
        endpoint = endpoint.connect_timeout(cfg.connect_timeout);
    }
    let (stream_window, conn_window) = mimir_common::grpc::effective_http2_window_sizes(
        cfg.initial_stream_window_size,
        cfg.initial_connection_window_size,
    );
    endpoint = endpoint
        .initial_stream_window_size(Some(stream_window))
        .initial_connection_window_size(Some(conn_window));
    Ok(endpoint)
}

/// TLS-aware lazy channel honoring the full dskit client TLS settings.
pub fn channel(address: &str, cfg: &Config) -> Result<Channel, String> {
    let endpoint = endpoint(address, cfg)?;
    let tls = mimir_common::tls::ClientConfig {
        cert_path: cfg.tls_cert_path.clone(),
        key_path: cfg.tls_key_path.clone(),
        ca_path: cfg.tls_ca_path.clone(),
        server_name: cfg.tls_server_name.clone(),
        insecure_skip_verify: cfg.tls_insecure_skip_verify,
        cipher_suites: cfg.tls_cipher_suites.clone(),
        min_version: cfg.tls_min_version.clone(),
    };
    let connector = mimir_scheduler::grpc_client::connector_for(
        tls,
        cfg.tls_enabled,
        cfg.connect_timeout,
    )
    .map_err(|err| format!("invalid TLS configuration for {address}: {err}"))?;
    Ok(endpoint.connect_with_connector_lazy(connector))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn tls_options_build_a_channel() {
        let cfg = Config {
            tls_enabled: true,
            tls_insecure_skip_verify: true,
            tls_server_name: "example.com".to_string(),
            tls_min_version: "VersionTLS12".to_string(),
            keepalive_time: Duration::from_secs(30),
            keepalive_timeout: Duration::from_secs(7),
            initial_stream_window_size: 1 << 20,
            initial_connection_window_size: 1 << 21,
            connect_timeout: Duration::from_secs(3),
            ..Config::default()
        };
        channel("127.0.0.1:1", &cfg).expect("channel");
    }

    #[tokio::test]
    async fn bad_tls_config_is_an_error() {
        let cfg = Config {
            tls_enabled: true,
            tls_ca_path: "/nonexistent/ca.pem".to_string(),
            ..Config::default()
        };
        let err = channel("127.0.0.1:1", &cfg).unwrap_err();
        assert!(err.contains("invalid TLS configuration"), "{err}");
    }

    #[test]
    fn zero_keepalive_falls_back_to_go_defaults() {
        let cfg = Config {
            keepalive_time: Duration::ZERO,
            keepalive_timeout: Duration::ZERO,
            ..Config::default()
        };
        let keepalive = cfg.keepalive_params();
        assert_eq!(keepalive.time, Duration::from_secs(20));
        assert_eq!(keepalive.timeout, Duration::from_secs(10));
        endpoint("127.0.0.1:1", &cfg).expect("endpoint with zero keepalive");
    }

    const FRAMES_PER_STREAM: usize = 5;
    const FRAME_BYTES: usize = 64 * 1024;
    const PARKED_STREAMS: usize = 24;

    #[derive(Clone)]
    struct BigStream;

    impl tonic::server::NamedService for BigStream {
        const NAME: &'static str = "test.Svc";
    }

    impl tower::Service<http::Request<tonic::body::BoxBody>> for BigStream {
        type Response = http::Response<tonic::body::BoxBody>;
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(
            &mut self,
            _: &mut std::task::Context<'_>,
        ) -> std::task::Poll<Result<(), Self::Error>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn call(&mut self, _: http::Request<tonic::body::BoxBody>) -> Self::Future {
            use http_body_util::BodyExt;
            let mut frames: Vec<Result<http_body::Frame<bytes::Bytes>, std::convert::Infallible>> = (0..FRAMES_PER_STREAM)
                .map(|_| Ok(http_body::Frame::data(bytes::Bytes::from(vec![7u8; FRAME_BYTES]))))
                .collect();
            let mut trailers = http::HeaderMap::new();
            trailers.insert("grpc-status", http::HeaderValue::from_static("0"));
            frames.push(Ok(http_body::Frame::trailers(trailers)));
            let body = http_body_util::StreamBody::new(futures::stream::iter(frames))
                .map_err(|never| match never {})
                .boxed_unsync();
            let resp = http::Response::builder()
                .header("content-type", "application/grpc")
                .body(body)
                .expect("response");
            std::future::ready(Ok(resp))
        }
    }

    #[tokio::test]
    async fn unread_streams_do_not_starve_connection_window() {
        use http_body_util::BodyExt;
        use tower::{Service, ServiceExt};

        const {
            assert!(
                PARKED_STREAMS * FRAMES_PER_STREAM * FRAME_BYTES > 6 * 1024 * 1024,
                "parked streams must exceed the old 5 MiB connection window"
            );
        }
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let server = tokio::spawn(
            tonic::transport::Server::builder()
                .add_service(BigStream)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(listener)),
        );
        let chan = channel(&addr.to_string(), &Config::default()).expect("channel");

        let mut parked = Vec::new();
        for _ in 0..PARKED_STREAMS {
            let mut c = chan.clone();
            let req = http::Request::builder()
                .method("POST")
                .uri("/test.Svc/Stream")
                .header("content-type", "application/grpc")
                .body(tonic::body::empty_body())
                .expect("request");
            let resp = tokio::time::timeout(
                Duration::from_secs(5),
                async move { c.ready().await.expect("ready").call(req).await },
            )
            .await
            .expect("headers timed out")
            .expect("call");
            parked.push(resp);
        }

        let mut c = chan.clone();
        let req = http::Request::builder()
            .method("POST")
            .uri("/test.Svc/Stream")
            .header("content-type", "application/grpc")
            .body(tonic::body::empty_body())
            .expect("request");
        let resp = c.ready().await.expect("ready").call(req).await.expect("call");
        let collected = tokio::time::timeout(Duration::from_secs(2), resp.into_body().collect())
            .await
            .expect("stream after parked streams starved by unread streams")
            .expect("collect");
        assert!(collected.to_bytes().len() >= FRAMES_PER_STREAM * FRAME_BYTES);
        drop(parked);
        server.abort();
    }

    #[test]
    fn endpoint_rejects_bad_address() {
        assert!(endpoint("bad host", &Config::default()).is_err());
    }
}
