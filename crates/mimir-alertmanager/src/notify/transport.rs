//! Receiver HTTP transport: proxy selection, TLS, HTTP/2 and the tenant
//! firewall.
//!
//! Ported from github.com/prometheus/common/config.NewRoundTripperFromConfig
//! and the Mimir firewall dialer.

use std::collections::BTreeMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use reqwest::Client;
use url::Url;

use super::{NotifyError, Result};
use crate::config::{Secret, TlsConfig};
use crate::firewall::{FirewallPolicyProvider, FirewallResolver};
use crate::proxy::ProxySelector;

pub(super) struct ClientParams<'a> {
    pub tls: &'a TlsConfig,
    pub proxy_url: Option<&'a str>,
    pub no_proxy: &'a str,
    pub proxy_from_environment: bool,
    pub proxy_connect_header: &'a BTreeMap<String, Vec<Secret>>,
    pub follow_redirects: bool,
    pub enable_http2: bool,
}

pub(super) fn client_build_error(what: &str, e: impl std::fmt::Display) -> NotifyError {
    NotifyError::Failed(format!("{what}: {e}"))
}

struct State {
    files: Vec<Vec<u8>>,
    clients: BTreeMap<String, Client>,
}

/// A receiver's HTTP client. TLS files are re-read on every request and the
/// client (with its pooled connections) is rebuilt when they change; a file
/// that cannot be read fails the request.
pub(super) struct BaseClient {
    tls: TlsConfig,
    follow_redirects: bool,
    enable_http2: bool,
    firewall: Option<FirewallPolicyProvider>,
    selector: Arc<ProxySelector>,
    connect_headers: reqwest::header::HeaderMap,
    state: parking_lot::Mutex<State>,
}

fn proxy_headers(headers: &BTreeMap<String, Vec<Secret>>) -> Result<reqwest::header::HeaderMap> {
    let mut map = reqwest::header::HeaderMap::new();
    for (name, values) in headers {
        let header_name = reqwest::header::HeaderName::from_bytes(name.as_bytes())
            .map_err(|e| client_build_error("invalid proxy_connect_header name", e))?;
        for value in values {
            let mut header_value = reqwest::header::HeaderValue::from_str(value.expose())
                .map_err(|e| client_build_error("invalid proxy_connect_header value", e))?;
            header_value.set_sensitive(true);
            map.append(header_name.clone(), header_value);
        }
    }
    Ok(map)
}

fn tls_version(version: &str) -> Option<reqwest::tls::Version> {
    match version {
        "TLS10" => Some(reqwest::tls::Version::TLS_1_0),
        "TLS11" => Some(reqwest::tls::Version::TLS_1_1),
        "TLS12" => Some(reqwest::tls::Version::TLS_1_2),
        "TLS13" => Some(reqwest::tls::Version::TLS_1_3),
        _ => None,
    }
}

fn tls_rank(version: &str) -> Option<u8> {
    crate::config::TLS_VERSIONS
        .iter()
        .position(|v| *v == version)
        .map(|p| p as u8)
}

fn tls_pem(inline: &str, file: &str) -> Result<Option<Vec<u8>>> {
    if !inline.is_empty() {
        Ok(Some(inline.as_bytes().to_vec()))
    } else if !file.is_empty() {
        std::fs::read(file)
            .map(Some)
            .map_err(|e| client_build_error(&format!("unable to read TLS file {file}"), e))
    } else {
        Ok(None)
    }
}

/// Resolves the configured `server_name` (the name the TLS handshake and the
/// certificate check use) to the receiver's real host, leaving every other
/// name to the firewall resolver or the system.
struct ServerNameResolver {
    server_name: String,
    target: String,
    firewall: Option<FirewallResolver>,
}

impl reqwest::dns::Resolve for ServerNameResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let asked = name.as_str().to_ascii_lowercase();
        let host = if asked == self.server_name.to_ascii_lowercase() {
            self.target.clone()
        } else {
            asked
        };
        if let Ok(ip) = host.trim_matches(['[', ']']).parse::<IpAddr>() {
            return Box::pin(async move {
                let addrs: reqwest::dns::Addrs = Box::new(vec![SocketAddr::new(ip, 0)].into_iter());
                Ok(addrs)
            });
        }
        if let Some(firewall) = &self.firewall {
            return match host.parse::<reqwest::dns::Name>() {
                Ok(name) => firewall.resolve(name),
                Err(e) => Box::pin(async move { Err(Box::new(e) as Box<dyn std::error::Error + Send + Sync>) }),
            };
        }
        Box::pin(async move {
            let addrs = tokio::net::lookup_host((host.as_str(), 0))
                .await
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?
                .collect::<Vec<_>>();
            let addrs: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(addrs)
        })
    }
}

impl BaseClient {
    pub(super) fn build(
        params: &ClientParams<'_>,
        firewall: Option<&FirewallPolicyProvider>,
    ) -> Result<Self> {
        let tls = params.tls.clone();
        if !tls.ca_ref.is_empty() || !tls.cert_ref.is_empty() || !tls.key_ref.is_empty() {
            return Err(NotifyError::Failed(
                "cannot use secret ref without manager".into(),
            ));
        }
        if !tls.server_name.is_empty() {
            rustls::pki_types::ServerName::try_from(tls.server_name.clone())
                .map_err(|e| client_build_error("invalid tls_config.server_name", e))?;
        }
        if let (Some(min), Some(max)) = (tls_rank(&tls.min_version), tls_rank(&tls.max_version)) {
            if min > max {
                return Err(NotifyError::Failed(
                    "tls_config.min_version cannot be greater than max_version".into(),
                ));
            }
        }
        let selector = ProxySelector::new(
            params.proxy_url,
            params.no_proxy,
            params.proxy_from_environment,
        )
        .map_err(NotifyError::Failed)?;
        let base = Self {
            tls,
            follow_redirects: params.follow_redirects,
            enable_http2: params.enable_http2,
            firewall: firewall.cloned(),
            selector: Arc::new(selector),
            connect_headers: proxy_headers(params.proxy_connect_header)?,
            state: parking_lot::Mutex::new(State {
                files: Vec::new(),
                clients: BTreeMap::new(),
            }),
        };
        let files = base.read_tls_files_sync()?;
        let client = base.build_client(None)?;
        {
            let mut state = base.state.lock();
            state.files = files;
            state.clients.insert(String::new(), client);
        }
        Ok(base)
    }

    fn tls_files(&self) -> Vec<&str> {
        [
            (self.tls.ca.as_str(), self.tls.ca_file.as_str()),
            (self.tls.cert.as_str(), self.tls.cert_file.as_str()),
            (self.tls.key.expose(), self.tls.key_file.as_str()),
        ]
        .into_iter()
        .filter(|(inline, file)| inline.is_empty() && !file.is_empty())
        .map(|(_, file)| file)
        .collect()
    }

    fn read_tls_files_sync(&self) -> Result<Vec<Vec<u8>>> {
        self.tls_files()
            .into_iter()
            .map(|file| {
                std::fs::read(file)
                    .map_err(|e| client_build_error(&format!("unable to read TLS file {file}"), e))
            })
            .collect()
    }

    async fn read_tls_files(&self) -> Result<Vec<Vec<u8>>> {
        let mut out = Vec::new();
        for file in self.tls_files() {
            out.push(
                tokio::fs::read(file)
                    .await
                    .map_err(|e| client_build_error(&format!("unable to read TLS file {file}"), e))?,
            );
        }
        Ok(out)
    }

    /// `origin` is set when the TLS handshake must use `server_name` while
    /// the connection still goes to the receiver's own host.
    fn build_client(&self, origin: Option<&str>) -> Result<Client> {
        let mut builder = Client::builder().no_proxy();
        if !self.selector.is_direct() {
            let all = self.selector.clone();
            if self.connect_headers.is_empty() {
                builder = builder.proxy(reqwest::Proxy::custom(move |url| all.proxy_for(url)));
            } else {
                let tunnels = self.selector.clone();
                let forwards = self.selector.clone();
                builder = builder
                    .proxy(
                        reqwest::Proxy::custom(move |url| {
                            (url.scheme() == "https")
                                .then(|| tunnels.proxy_for(url))
                                .flatten()
                        })
                        .headers(self.connect_headers.clone()),
                    )
                    .proxy(reqwest::Proxy::custom(move |url| {
                        (url.scheme() != "https")
                            .then(|| forwards.proxy_for(url))
                            .flatten()
                    }));
            }
        }
        builder = apply_tls(builder, &self.tls)?;
        if !self.enable_http2 || origin.is_some() {
            builder = builder.http1_only();
        }
        if !self.follow_redirects {
            builder = builder.redirect(reqwest::redirect::Policy::none());
        } else if let Some(provider) = &self.firewall {
            builder = builder.redirect(crate::firewall::firewall_redirect_policy(provider.clone()));
        }
        let firewall_resolver = self.firewall.clone().map(FirewallResolver::new);
        if let Some(origin) = origin {
            builder = builder.dns_resolver(Arc::new(ServerNameResolver {
                server_name: self.tls.server_name.clone(),
                target: origin.to_string(),
                firewall: firewall_resolver,
            }));
        } else if let Some(resolver) = firewall_resolver {
            builder = builder.dns_resolver(Arc::new(resolver));
        }
        builder
            .build()
            .map_err(|e| client_build_error("build receiver HTTP client", e))
    }

    pub(super) async fn request(
        &self,
        method: reqwest::Method,
        url: &str,
    ) -> Result<reqwest::RequestBuilder> {
        let parsed = Url::parse(url)
            .map_err(|e| NotifyError::Failed(format!("invalid receiver URL: {e}")))?;
        let proxy = self.selector.proxy_for(&parsed);
        if let Some(provider) = &self.firewall {
            let policy = provider();
            policy.check_url(&parsed)?;
            if let Some(proxy) = &proxy {
                policy.check_url(proxy)?;
                if let Some(url::Host::Domain(host)) = parsed.host() {
                    let port = parsed.port_or_known_default().unwrap_or(0);
                    policy.resolve_allowed(host, port).await?;
                }
            }
        }
        let files = self.read_tls_files().await?;
        let rewrite = !self.tls.server_name.is_empty() && parsed.scheme() == "https";
        if rewrite && proxy.is_some() {
            return Err(NotifyError::Failed(
                "tls_config.server_name cannot be combined with a proxy".into(),
            ));
        }
        let origin = rewrite
            .then(|| match parsed.host() {
                Some(url::Host::Domain(d)) => Ok(d.to_string()),
                Some(url::Host::Ipv4(ip)) => Ok(ip.to_string()),
                Some(url::Host::Ipv6(ip)) => Ok(ip.to_string()),
                None => Err(NotifyError::Failed("receiver URL has no host".into())),
            })
            .transpose()?;
        let key = origin.clone().unwrap_or_default();
        let client = {
            let mut state = self.state.lock();
            if state.files != files {
                state.clients.clear();
                state.files = files;
            }
            match state.clients.get(&key) {
                Some(client) => client.clone(),
                None => {
                    let client = self.build_client(origin.as_deref())?;
                    state.clients.insert(key, client.clone());
                    client
                }
            }
        };
        if !rewrite {
            return Ok(client.request(method, parsed));
        }
        let host_header = parsed.host_str().map(|host| match parsed.port() {
            Some(port) => format!("{host}:{port}"),
            None => host.to_string(),
        });
        let mut target = parsed;
        target
            .set_host(Some(&self.tls.server_name))
            .map_err(|e| client_build_error("invalid tls_config.server_name", e))?;
        let mut request = client.request(method, target);
        if let Some(host) = host_header {
            request = request.header(reqwest::header::HOST, host);
        }
        Ok(request)
    }
}

fn apply_tls(mut builder: reqwest::ClientBuilder, tls: &TlsConfig) -> Result<reqwest::ClientBuilder> {
    if tls.insecure_skip_verify {
        builder = builder.danger_accept_invalid_certs(true);
    }
    if let Some(pem) = tls_pem(&tls.ca, &tls.ca_file)? {
        let certs = reqwest::Certificate::from_pem_bundle(&pem)
            .map_err(|e| client_build_error("unable to use specified CA cert", e))?;
        if certs.is_empty() {
            return Err(NotifyError::Failed("unable to use specified CA cert".into()));
        }
        builder = builder.tls_built_in_root_certs(false);
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    let cert = tls_pem(&tls.cert, &tls.cert_file)?;
    let key = tls_pem(tls.key.expose(), &tls.key_file)?;
    if let (Some(mut identity), Some(key)) = (cert, key) {
        identity.push(b'\n');
        identity.extend_from_slice(&key);
        let identity = reqwest::Identity::from_pem(&identity)
            .map_err(|e| client_build_error("unable to use client certificate", e))?;
        builder = builder.identity(identity);
    }
    if let Some(version) = tls_version(&tls.min_version) {
        builder = builder.min_tls_version(version);
    }
    if let Some(version) = tls_version(&tls.max_version) {
        builder = builder.max_tls_version(version);
    }
    Ok(builder)
}

#[derive(Debug)]
struct AcceptAnyServerCert(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for AcceptAnyServerCert {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// The TLS client configuration of an SMTP connection: every `tls_config`
/// setting the transport cannot honor is an error, none is dropped.
pub(super) fn smtp_client_config(tls: &TlsConfig) -> Result<rustls::ClientConfig> {
    use rustls::pki_types::pem::PemObject as _;
    if !tls.ca_ref.is_empty() || !tls.cert_ref.is_empty() || !tls.key_ref.is_empty() {
        return Err(NotifyError::Failed(
            "cannot use secret ref without manager".into(),
        ));
    }
    let min = tls_rank(&tls.min_version).unwrap_or(0);
    let max = tls_rank(&tls.max_version).unwrap_or(3);
    if min > max {
        return Err(NotifyError::Failed(
            "tls_config.min_version cannot be greater than max_version".into(),
        ));
    }
    let mut versions: Vec<&'static rustls::SupportedProtocolVersion> = Vec::new();
    if min <= 3 && max >= 3 {
        versions.push(&rustls::version::TLS13);
    }
    if min <= 2 && max >= 2 {
        versions.push(&rustls::version::TLS12);
    }
    if versions.is_empty() {
        return Err(NotifyError::Failed(
            "tls_config version range allows no TLS version this client supports".into(),
        ));
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&versions)
        .map_err(|e| client_build_error("configure TLS versions", e))?;
    let builder = if tls.insecure_skip_verify {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(AcceptAnyServerCert(provider)))
    } else {
        let mut roots = rustls::RootCertStore::empty();
        if let Some(pem) = tls_pem(&tls.ca, &tls.ca_file)? {
            let mut added = 0usize;
            for cert in rustls::pki_types::CertificateDer::pem_slice_iter(&pem) {
                let cert =
                    cert.map_err(|e| client_build_error("unable to use specified CA cert", e))?;
                roots
                    .add(cert)
                    .map_err(|e| client_build_error("unable to use specified CA cert", e))?;
                added += 1;
            }
            if added == 0 {
                return Err(NotifyError::Failed("unable to use specified CA cert".into()));
            }
        } else {
            for cert in rustls_native_certs::load_native_certs().certs {
                let _ = roots.add(cert);
            }
        }
        builder.with_root_certificates(roots)
    };
    let cert_pem = tls_pem(&tls.cert, &tls.cert_file)?;
    let key_pem = tls_pem(tls.key.expose(), &tls.key_file)?;
    match (cert_pem, key_pem) {
        (Some(cert_pem), Some(key_pem)) => {
            let certs: Vec<_> = rustls::pki_types::CertificateDer::pem_slice_iter(&cert_pem)
                .collect::<std::result::Result<_, _>>()
                .map_err(|e| client_build_error("unable to use client certificate", e))?;
            let key = rustls::pki_types::PrivateKeyDer::from_pem_slice(&key_pem)
                .map_err(|e| client_build_error("unable to use client certificate", e))?;
            builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| client_build_error("unable to use client certificate", e))
        }
        _ => Ok(builder.with_no_client_auth()),
    }
}
