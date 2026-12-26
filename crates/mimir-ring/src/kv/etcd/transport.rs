//! Ported from go.etcd.io/etcd/client/v3/internal/endpoint/endpoint.go and client.go.
use std::pin::Pin;
use std::task::{ready, Context, Poll};
use std::{io, path::Path, sync::Arc, time::Duration};

use hyper_util::rt::TokioIo;
use mimir_config::ingester::EtcdConfig;
use parking_lot::Mutex;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::sync::watch;
use tokio_rustls::{rustls, TlsConnector};
use tonic::transport::{Channel, Endpoint, Uri};

use super::super::{etcd_tls, KvError};

trait Io: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Io for T {}

const FRAME_HEADER: usize = 9;
const SETTINGS_FRAME: u8 = 4;
/// How long a request may stay without an outcome once its connection is gone.
const LOST_AFTER: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq)]
enum State {
    Connecting,
    /// The server sent its first SETTINGS frame. Only then is a grpc-go connection READY and gets
    /// RPCs: internal/transport/http2_client.go, NewHTTP2Client and readServerPreface. tonic uses a
    /// connection earlier, with TLS 1.3 even before the server verified the client certificate.
    Ready,
    Closed,
}

/// The state of a channel's current connection, and the number of that connection.
#[derive(Clone)]
pub(super) struct Link(watch::Receiver<(u64, State)>);

impl Link {
    fn is_closed(&self) -> bool {
        self.0.borrow().1 == State::Closed
    }

    /// Waits until the connection is ready; false if it closed before.
    pub async fn ready(&mut self) -> bool {
        self.0
            .wait_for(|(_, state)| *state != State::Connecting)
            .await
            .is_ok_and(|link| link.1 == State::Ready)
    }

    /// Resolves if the connection is gone for so long that a request on it is lost. hyper fails the
    /// requests of a closed connection at once, except one that was queued while the connection
    /// task ended: tokio's unbounded channel keeps it until the channel is used again.
    pub async fn lost(&mut self) {
        while self.0.wait_for(|(_, s)| *s != State::Ready).await.is_ok() {
            let ready = self.0.wait_for(|(_, s)| *s == State::Ready);
            if !matches!(tokio::time::timeout(LOST_AFTER, ready).await, Ok(Ok(_))) {
                return;
            }
        }
        tokio::time::sleep(LOST_AFTER).await;
    }

    #[cfg(test)]
    pub fn manual() -> (impl Fn(bool), Self) {
        let (tx, rx) = watch::channel((1, State::Ready));
        let set_open = move |open| {
            let state = if open { State::Ready } else { State::Closed };
            tx.send_replace((1, state));
        };
        (set_open, Self(rx))
    }
}

/// A connection that keeps its channel's `Link` up to date.
struct Connection {
    io: Box<dyn Io>,
    attempt: Attempt,
    header: [u8; FRAME_HEADER],
    header_len: usize,
}

/// Marks the link closed when the connection, or the attempt to open it, is dropped.
struct Attempt {
    link: Arc<watch::Sender<(u64, State)>>,
    number: u64,
}

impl Attempt {
    fn new(link: &Arc<watch::Sender<(u64, State)>>) -> Self {
        let mut number = 0;
        link.send_modify(|current| {
            number = current.0 + 1;
            *current = (number, State::Connecting);
        });
        Self {
            link: Arc::clone(link),
            number,
        }
    }

    fn set(&self, state: State) {
        self.link.send_if_modified(|current| {
            let modified = current.0 == self.number;
            if modified {
                current.1 = state;
            }
            modified
        });
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        self.set(State::Closed);
    }
}

impl AsyncRead for Connection {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let start = buf.filled().len();
        ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
        let this = &mut *self;
        if this.header_len < FRAME_HEADER {
            let read = &buf.filled()[start..];
            let n = read.len().min(FRAME_HEADER - this.header_len);
            this.header[this.header_len..][..n].copy_from_slice(&read[..n]);
            this.header_len += n;
            if this.header_len == FRAME_HEADER && this.header[3] == SETTINGS_FRAME {
                this.attempt.set(State::Ready);
            }
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Connection {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
}

#[derive(Clone)]
enum Target {
    Tcp(String, u16),
    Unix(String),
}

pub(super) struct Peer {
    endpoint: Endpoint,
    target: Target,
    tls: Option<(TlsConnector, rustls::pki_types::ServerName<'static>)>,
    channel: Mutex<ChannelSlot>,
}

/// The cached channel and the generation it was installed as. Never locked across an await.
#[derive(Default)]
struct ChannelSlot {
    generation: u64,
    channel: Option<(Channel, Link)>,
}

impl Peer {
    pub fn from_config(cfg: &EtcdConfig) -> Result<Vec<Self>, KvError> {
        let first = cfg
            .endpoints
            .first()
            .ok_or_else(|| KvError::InvalidConfig("etcd endpoints cannot be empty".into()))?;
        // clientv3 selects credentials once, from the first endpoint, not per dial.
        let secure = if first.starts_with("http://") {
            false
        } else {
            cfg.tls_enabled || first.starts_with("https://") || first.starts_with("unixs:")
        };
        let tls = if cfg.tls_enabled {
            Some(etcd_tls::client_config(cfg))
        } else if secure {
            Some(etcd_tls::default_client_config())
        } else {
            None
        };
        let tls = tls
            .transpose()
            .map_err(|e| KvError::Other(format!("{}: {e}", etcd_tls::TLS_INIT_ERROR_PREFIX)))?
            .filter(|_| secure)
            .map(|mut tls| {
                tls.alpn_protocols = vec![b"h2".to_vec()];
                TlsConnector::from(Arc::new(tls))
            });
        let dial = cfg.dial_timeout.as_std().unwrap_or_default();
        cfg.endpoints
            .iter()
            .map(|address| {
                let (target, name, authority) = if let Some(path) = address
                    .strip_prefix("unix:")
                    .or_else(|| address.strip_prefix("unixs:"))
                {
                    let path = path.strip_prefix("//").unwrap_or(path);
                    let name = Path::new(path)
                        .file_name()
                        .and_then(|s| s.to_str())
                        .ok_or_else(|| {
                            KvError::InvalidConfig("empty etcd unix socket name".into())
                        })?;
                    (
                        Target::Unix(path.into()),
                        name.split_once(':')
                            .map_or(name, |(host, _)| host)
                            .to_owned(),
                        name.to_owned(),
                    )
                } else {
                    let uri: Uri = if address.contains("://") {
                        address.clone()
                    } else {
                        format!("http://{address}")
                    }
                    .parse()
                    .map_err(|e| KvError::InvalidConfig(format!("invalid etcd endpoint: {e}")))?;
                    if !matches!(uri.scheme_str(), Some("http" | "https")) {
                        return Err(KvError::InvalidConfig(
                            "unsupported etcd endpoint scheme".into(),
                        ));
                    }
                    let authority = uri
                        .authority()
                        .ok_or_else(|| KvError::InvalidConfig("missing etcd host".into()))?;
                    let host = authority
                        .host()
                        .trim_start_matches('[')
                        .trim_end_matches(']')
                        .to_owned();
                    (
                        Target::Tcp(
                            host.clone(),
                            authority.port_u16().ok_or_else(|| {
                                KvError::InvalidConfig(
                                    "etcd TCP endpoint requires a numeric port".into(),
                                )
                            })?,
                        ),
                        host,
                        authority.to_string(),
                    )
                };
                let tls = tls
                    .clone()
                    .map(|config| {
                        let name = rustls::pki_types::ServerName::try_from(name).map_err(|e| {
                            KvError::InvalidConfig(format!("invalid etcd TLS name: {e}"))
                        })?;
                        Ok::<_, KvError>((config, name))
                    })
                    .transpose()?;
                // The connector negotiates TLS itself so that the existing etcd-specific root and
                // client-certificate reload rules apply. Set the on-wire origin independently.
                let mut endpoint = Endpoint::from_shared(format!("http://{authority}"))
                    .map_err(|e| KvError::InvalidConfig(e.to_string()))?
                    .http2_keep_alive_interval(Duration::from_secs(10))
                    .keep_alive_while_idle(true);
                if secure {
                    endpoint =
                        endpoint.origin(format!("https://{authority}").parse().map_err(|e| {
                            KvError::InvalidConfig(format!("invalid etcd origin: {e}"))
                        })?);
                }
                if !dial.is_zero() {
                    endpoint = endpoint
                        .connect_timeout(dial)
                        .keep_alive_timeout(dial.saturating_mul(2));
                }
                Ok(Self {
                    endpoint,
                    target,
                    tls,
                    channel: Mutex::default(),
                })
            })
            .collect()
    }

    pub fn clear_channel(&mut self) {
        self.channel.get_mut().channel = None;
    }

    #[cfg(test)]
    pub fn set_keep_alive(&mut self, interval: Duration, timeout: Duration) {
        self.endpoint = self
            .endpoint
            .clone()
            .http2_keep_alive_interval(interval)
            .keep_alive_timeout(timeout);
    }

    #[cfg(test)]
    pub fn install_channel(&self, channel: Channel, link: Link) -> u64 {
        let mut slot = self.channel.lock();
        slot.generation += 1;
        slot.channel = Some((channel, link));
        slot.generation
    }

    /// Drops the cached channel only if it is still the one handed out as `generation`, so a
    /// late failure on an old channel cannot evict its replacement.
    pub fn invalidate_channel(&self, generation: u64) {
        let mut slot = self.channel.lock();
        if slot.generation == generation {
            slot.channel = None;
        }
    }

    /// Drops the cached channel if its connection closed, so that the next one is dialed.
    pub fn drop_closed_channel(&self) {
        let mut slot = self.channel.lock();
        if slot.channel.as_ref().is_some_and(|(_, l)| l.is_closed()) {
            slot.channel = None;
        }
    }

    /// Returns the cached channel with its generation, dialing outside the lock when empty.
    pub async fn channel(&self) -> Result<(u64, Channel, Link), tonic::transport::Error> {
        if let Some(cached) = self.cached() {
            return Ok(cached);
        }
        let (channel, link) = self.connect().await?;
        let mut slot = self.channel.lock();
        if let Some((channel, link)) = &slot.channel {
            return Ok((slot.generation, channel.clone(), link.clone()));
        }
        slot.generation += 1;
        slot.channel = Some((channel.clone(), link.clone()));
        Ok((slot.generation, channel, link))
    }

    fn cached(&self) -> Option<(u64, Channel, Link)> {
        let slot = self.channel.lock();
        let (channel, link) = slot.channel.clone()?;
        Some((slot.generation, channel, link))
    }

    async fn connect(&self) -> Result<(Channel, Link), tonic::transport::Error> {
        let target = self.target.clone();
        let tls = self.tls.clone();
        let (link, receiver) = watch::channel((0, State::Connecting));
        let link = Arc::new(link);
        self.endpoint
            .connect_with_connector(tower::service_fn(move |_: Uri| {
                let target = target.clone();
                let tls = tls.clone();
                let attempt = Attempt::new(&link);
                async move {
                    let mut stream: Box<dyn Io> = match target {
                        Target::Tcp(host, port) => {
                            let s = tokio::net::TcpStream::connect((host.as_str(), port)).await?;
                            s.set_nodelay(true)?;
                            Box::new(s)
                        }
                        Target::Unix(path) => {
                            Box::new(tokio::net::UnixStream::connect(path).await?)
                        }
                    };
                    if let Some((tls, name)) = tls {
                        let secured = tls.connect(name, stream).await?;
                        if secured.get_ref().1.alpn_protocol() != Some(b"h2") {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidData,
                                "etcd TLS connection did not negotiate h2",
                            ));
                        }
                        stream = Box::new(secured);
                    }
                    Ok::<_, io::Error>(TokioIo::new(Connection {
                        io: stream,
                        attempt,
                        header: [0; FRAME_HEADER],
                        header_len: 0,
                    }))
                }
            }))
            .await
            .map(|channel| (channel, Link(receiver)))
    }
}
