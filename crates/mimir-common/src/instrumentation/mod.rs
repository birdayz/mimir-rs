//! Ported from github.com/grafana/mimir/pkg/util/instrumentation/instrumentation.go.

use std::net::{SocketAddr, TcpListener};
use std::thread;
use std::time::Duration;

use prometheus::Registry;

/// HTTP server exposing Prometheus metrics and pprof-style endpoints.
#[derive(Debug)]
pub struct InstrumentationServer {
    pub port: u16,
    pub registry: Registry,
    listener: Option<TcpListener>,
}

impl InstrumentationServer {
    pub fn new(port: u16, registry: Registry) -> Self {
        Self {
            port,
            registry,
            listener: None,
        }
    }

    /// Binds the listener first so callers fail early when the port is in use.
    pub fn start(&mut self) -> std::io::Result<SocketAddr> {
        let listener = TcpListener::bind(("0.0.0.0", self.port))?;
        let addr = listener.local_addr()?;
        self.listener = Some(listener);
        Ok(addr)
    }

    pub fn serve_blocking(&self) -> std::io::Result<()> {
        let listener = self.listener.as_ref().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::NotConnected, "server not started")
        })?;
        let body = prometheus::TextEncoder::new()
            .encode_to_string(&self.registry.gather())
            .unwrap_or_default();
        let metrics = format!(
            "HTTP/1.1 200 OK
Content-Type: text/plain; version=0.0.4
Content-Length: {}

{}",
            body.len(),
            body
        );
        let pprof = "HTTP/1.1 200 OK
Content-Type: text/plain
Content-Length: 2

ok";
        for stream in listener.incoming() {
            let mut stream = stream?;
            let mut buf = [0u8; 4096];
            use std::io::{Read, Write};
            let n = stream.read(&mut buf).unwrap_or(0);
            let request = String::from_utf8_lossy(&buf[..n]);
            let response = if request.starts_with("GET /metrics ") {
                metrics.as_str()
            } else if request.starts_with("GET /debug/pprof") {
                pprof
            } else {
                "HTTP/1.1 404 Not Found
Content-Length: 0

"
            };
            let _ = stream.write_all(response.as_bytes());
            let _ = stream.flush();
            thread::sleep(Duration::from_millis(1));
        }
        Ok(())
    }

    pub fn stop(&mut self) {
        self.listener = None;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_binds_requested_port_and_stop_releases_it() {
        let mut server = InstrumentationServer::new(0, Registry::new());
        let addr = server.start().unwrap();
        assert_ne!(0, addr.port());
        let port = addr.port();
        server.stop();
        assert!(TcpListener::bind(("0.0.0.0", port)).is_ok());
    }

    #[test]
    fn start_fails_when_port_is_already_used() {
        let first = TcpListener::bind(("127.0.0.1", 0)).unwrap();
        let port = first.local_addr().unwrap().port();
        let mut server = InstrumentationServer::new(port, Registry::new());
        assert!(server.start().is_err());
    }
}
