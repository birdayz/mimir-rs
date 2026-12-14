//! Outbound receiver firewall: URL/DNS checks plus a per-request DNS pin.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use mimir_common::firewall_dialer::Cidr;

use crate::notify::{NotifyError, Result};

pub const BLOCKED_ADDRESS_ERROR: &str = "blocked address";

/// Live source of a tenant's receiver firewall policy. It is consulted on
/// every request, redirect and DNS dial (Go: `firewallDialerConfigProvider`
/// reading `Limits` on each `Control` call), so limit changes apply to
/// already-built notifiers.
pub type FirewallPolicyProvider = Arc<dyn Fn() -> ReceiverFirewallPolicy + Send + Sync>;

pub fn static_policy(policy: ReceiverFirewallPolicy) -> FirewallPolicyProvider {
    Arc::new(move || policy.clone())
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReceiverFirewallPolicy {
    pub block_cidr_networks: Vec<String>,
    pub block_private_addresses: bool,
}

impl ReceiverFirewallPolicy {
    pub fn disabled(&self) -> bool {
        self.block_cidr_networks.is_empty() && !self.block_private_addresses
    }

    fn cidrs(&self) -> Vec<Cidr> {
        self.block_cidr_networks
            .iter()
            .filter_map(|cidr| Cidr::parse(cidr).ok())
            .collect()
    }

    pub fn allows(&self, ip: IpAddr) -> bool {
        let ip = normalize_mapped(ip);
        if self.block_private_addresses && is_private_or_local(ip) {
            return false;
        }
        !self.cidrs().iter().any(|cidr| cidr.contains(ip))
    }

    pub fn check_ip(&self, ip: IpAddr) -> Result<()> {
        self.allows(ip)
            .then_some(())
            .ok_or_else(|| NotifyError::Failed(format!("{BLOCKED_ADDRESS_ERROR}: {ip}")))
    }

    pub fn check_url(&self, url: &reqwest::Url) -> Result<()> {
        if self.disabled() {
            return Ok(());
        }
        match url.host() {
            Some(url::Host::Ipv4(v4)) => self.check_ip(IpAddr::V4(v4)),
            Some(url::Host::Ipv6(v6)) => self.check_ip(IpAddr::V6(v6)),
            Some(url::Host::Domain(_)) => Ok(()),
            None => Err(NotifyError::Failed("receiver URL has no host".into())),
        }
    }

    pub async fn resolve_allowed(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>> {
        let bare = host
            .strip_prefix('[')
            .and_then(|h| h.strip_suffix(']'))
            .unwrap_or(host);
        let addrs = if let Ok(ip) = bare.parse::<IpAddr>() {
            vec![SocketAddr::new(ip, port)]
        } else {
            tokio::net::lookup_host((host, port))
                .await
                .map_err(|e| NotifyError::Failed(format!("resolve receiver host {host}: {e}")))?
                .collect::<Vec<_>>()
        };
        if addrs.is_empty() {
            return Err(NotifyError::Failed(format!(
                "resolve receiver host {host}: no addresses"
            )));
        }
        if let Some(blocked) = addrs.iter().find(|addr| !self.allows(addr.ip())) {
            return Err(NotifyError::Failed(format!(
                "{BLOCKED_ADDRESS_ERROR}: {} resolves to {}",
                host, blocked.ip()
            )));
        }
        Ok(addrs)
    }
}

/// Host lookup used by [`FirewallResolver`]; injectable for tests.
pub type HostLookup = Arc<
    dyn Fn(
            String,
        ) -> std::pin::Pin<
            Box<dyn std::future::Future<Output = std::io::Result<Vec<SocketAddr>>> + Send>,
        > + Send
        + Sync,
>;

fn system_lookup() -> HostLookup {
    Arc::new(|host: String| {
        Box::pin(async move {
            if tokio::runtime::Handle::try_current().is_ok() {
                tokio::net::lookup_host((host.as_str(), 0))
                    .await
                    .map(|addrs| addrs.collect())
            } else {
                tokio::task::spawn_blocking(move || {
                    std::net::ToSocketAddrs::to_socket_addrs(&(host.as_str(), 0))
                        .map(|addrs| addrs.collect())
                })
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?
            }
        })
    })
}

#[derive(Clone)]
pub struct FirewallResolver {
    provider: FirewallPolicyProvider,
    lookup: HostLookup,
}

impl FirewallResolver {
    pub fn new(provider: FirewallPolicyProvider) -> Self {
        Self::with_lookup(provider, system_lookup())
    }

    pub fn with_lookup(provider: FirewallPolicyProvider, lookup: HostLookup) -> Self {
        Self { provider, lookup }
    }
}

impl reqwest::dns::Resolve for FirewallResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_ascii_lowercase();
        let provider = self.provider.clone();
        let lookup = self.lookup.clone();
        Box::pin(async move {
            let resolved = lookup(host.clone()).await;
            // Go checks the live policy in the dialer's Control hook, i.e.
            // when the socket is dialed: read it after the lookup so a
            // policy tightened while DNS was in flight still applies.
            let policy = provider();
            let addrs = resolved
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?
                .into_iter()
                .filter(|addr| policy.disabled() || policy.allows(addr.ip()))
                .collect::<Vec<_>>();
            if addrs.is_empty() && !policy.disabled() {
                return Err(format!("{BLOCKED_ADDRESS_ERROR}: {host}").into());
            }
            let addrs: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(addrs)
        })
    }
}

/// Redirect policy that re-checks every hop against the live firewall policy.
pub fn firewall_redirect_policy(provider: FirewallPolicyProvider) -> reqwest::redirect::Policy {
    reqwest::redirect::Policy::custom(move |attempt| {
        if attempt.previous().len() >= 10 {
            return attempt.error("too many redirects");
        }
        match provider().check_url(attempt.url()) {
            Ok(()) => attempt.follow(),
            Err(err) => attempt.error(err),
        }
    })
}

#[derive(Clone)]
pub struct FirewallClient {
    provider: FirewallPolicyProvider,
    client: reqwest::Client,
}

impl std::fmt::Debug for FirewallClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FirewallClient").finish()
    }
}

impl FirewallClient {
    pub fn new(policy: ReceiverFirewallPolicy) -> Result<Self> {
        Self::with_provider(static_policy(policy))
    }

    pub fn with_provider(provider: FirewallPolicyProvider) -> Result<Self> {
        Self::with_resolver(provider.clone(), FirewallResolver::new(provider))
    }

    pub fn with_resolver(provider: FirewallPolicyProvider, resolver: FirewallResolver) -> Result<Self> {
        let resolver = Arc::new(resolver);
        let client = reqwest::Client::builder()
            .dns_resolver(resolver)
            .redirect(firewall_redirect_policy(provider.clone()))
            .build()
            .map_err(|e| NotifyError::Failed(format!("build receiver HTTP client: {e}")))?;
        Ok(Self { provider, client })
    }

    /// Wrap a client the caller built with [`FirewallResolver`] and
    /// [`firewall_redirect_policy`] already installed.
    pub fn from_client(provider: FirewallPolicyProvider, client: reqwest::Client) -> Self {
        Self { provider, client }
    }

    pub fn policy(&self) -> ReceiverFirewallPolicy {
        (self.provider)()
    }

    /// Resolve and authorize the URL before reqwest sees it. Literal IPs are
    /// checked here because reqwest bypasses DNS for them. Hostnames are
    /// resolved and filtered by the client's DNS resolver, preserving the
    /// original hostname for SNI and certificate verification.
    pub async fn request(
        &self,
        method: reqwest::Method,
        url: &str,
    ) -> Result<reqwest::RequestBuilder> {
        let parsed = reqwest::Url::parse(url)
            .map_err(|e| NotifyError::Failed(format!("invalid receiver URL: {e}")))?;
        (self.provider)().check_url(&parsed)?;
        Ok(self.client.request(method, parsed))
    }

    pub async fn post(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::POST, url).await
    }

    pub async fn get(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::GET, url).await
    }

    pub async fn put(&self, url: &str) -> Result<reqwest::RequestBuilder> {
        self.request(reqwest::Method::PUT, url).await
    }
}

fn normalize_mapped(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6
            .to_ipv4_mapped()
            .map(IpAddr::V4)
            .unwrap_or(IpAddr::V6(v6)),
        _ => ip,
    }
}

fn is_private_or_local(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_multicast()
                || ip.is_unspecified()
                || ip.is_broadcast()
        }
        IpAddr::V6(ip) => {
            ip.is_unique_local()
                || ip.is_loopback()
                || ip.is_unicast_link_local()
                || ip.is_multicast()
                || ip.is_unspecified()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn private_and_cidr_policy() {
        let private = ReceiverFirewallPolicy {
            block_cidr_networks: vec![],
            block_private_addresses: true,
        };
        assert!(!private.allows("127.0.0.1".parse().unwrap()));
        assert!(!private.allows("::1".parse().unwrap()));
        assert!(!private.allows("10.1.2.3".parse().unwrap()));
        assert!(private.allows("8.8.8.8".parse().unwrap()));

        let cidr = ReceiverFirewallPolicy {
            block_cidr_networks: vec!["172.217.168.64/28".into()],
            block_private_addresses: false,
        };
        assert!(!cidr.allows("172.217.168.78".parse().unwrap()));
        assert!(cidr.allows("172.217.168.90".parse().unwrap()));
    }

    #[test]
    fn empty_policy_is_disabled() {
        assert!(ReceiverFirewallPolicy::default().disabled());
    }

    #[tokio::test]
    async fn blocked_request_never_contacts_target() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let firewall = FirewallClient::new(ReceiverFirewallPolicy {
            block_cidr_networks: vec![],
            block_private_addresses: true,
        })
        .unwrap();
        let contacted = match firewall.post(&format!("http://{addr}/")).await {
            Ok(request) => request.send().await.is_ok(),
            Err(_) => false,
        };
        assert!(!contacted);
        let accepted = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            listener.accept(),
        )
        .await;
        assert!(accepted.is_err(), "blocked receiver was contacted");
    }

    fn private_policy() -> ReceiverFirewallPolicy {
        ReceiverFirewallPolicy {
            block_cidr_networks: vec![],
            block_private_addresses: true,
        }
    }

    #[tokio::test]
    async fn literal_ipv6_hosts_are_blocked_on_initial_request() {
        let firewall = FirewallClient::new(private_policy()).unwrap();
        for url in ["http://[::1]:8080/", "http://[fe80::1]/", "http://[fc00::1]/"] {
            let err = match firewall.post(url).await {
                Ok(_) => panic!("{url} was not blocked"),
                Err(err) => err.to_string(),
            };
            assert!(err.contains(BLOCKED_ADDRESS_ERROR), "{url}: {err}");
        }
        let cidr = FirewallClient::new(ReceiverFirewallPolicy {
            block_cidr_networks: vec!["2001:db8::/32".into()],
            block_private_addresses: false,
        })
        .unwrap();
        assert!(cidr.post("http://[2001:db8::5]:9093/").await.is_err());
        assert!(cidr.post("http://[2001:4860::8888]/").await.is_ok());
        assert!(cidr.post("http://[::ffff:10.0.0.1]/").await.is_ok());
        assert!(firewall.post("http://[::ffff:10.0.0.1]/").await.is_err());
    }

    #[test]
    fn check_url_inspects_parsed_host_kind() {
        let policy = private_policy();
        for url in ["http://[::1]/", "http://[fe80::1]/", "http://[fc00::1]/", "http://127.0.0.1/"] {
            assert!(policy.check_url(&reqwest::Url::parse(url).unwrap()).is_err(), "{url}");
        }
        assert!(policy
            .check_url(&reqwest::Url::parse("http://[2001:4860::8888]/").unwrap())
            .is_ok());
        assert!(policy
            .check_url(&reqwest::Url::parse("http://example.com/").unwrap())
            .is_ok());
    }

    async fn redirecting_server(location: String) -> SocketAddr {
        let app = axum::Router::new().route(
            "/",
            axum::routing::any(move || {
                let location = location.clone();
                async move {
                    (
                        axum::http::StatusCode::FOUND,
                        [(axum::http::header::LOCATION, location)],
                    )
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
    }

    #[tokio::test]
    async fn literal_ipv6_hosts_are_blocked_on_redirect() {
        let v6_target = tokio::net::TcpListener::bind("[::1]:0").await.ok();
        let v6_port = v6_target
            .as_ref()
            .map(|l| l.local_addr().unwrap().port())
            .unwrap_or(8080);
        let policy = ReceiverFirewallPolicy {
            block_cidr_networks: vec!["::1/128".into(), "fe80::/10".into(), "fc00::/7".into()],
            block_private_addresses: false,
        };
        let firewall = FirewallClient::new(policy).unwrap();
        for target in [
            format!("http://[::1]:{v6_port}/"),
            "http://[fe80::1]/".to_string(),
            "http://[fc00::1]/".to_string(),
        ] {
            let addr = redirecting_server(target.clone()).await;
            let request = firewall.get(&format!("http://{addr}/")).await.unwrap();
            let err = request.send().await.expect_err(&target);
            let chain = format!("{err:?}");
            assert!(chain.contains(BLOCKED_ADDRESS_ERROR), "{target}: {chain}");
        }
        if let Some(listener) = v6_target {
            let accepted =
                tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept()).await;
            assert!(accepted.is_err(), "blocked IPv6 redirect target was contacted");
        }
    }

    #[tokio::test]
    async fn live_provider_tightening_blocks_existing_client_immediately() {
        let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = hits.clone();
        let app = axum::Router::new().route(
            "/",
            axum::routing::post(move || {
                let counter = counter.clone();
                async move {
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    ([(axum::http::header::CONNECTION, "close")], "ok")
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let live = Arc::new(parking_lot::RwLock::new(ReceiverFirewallPolicy::default()));
        let source = live.clone();
        let firewall =
            FirewallClient::with_provider(Arc::new(move || source.read().clone())).unwrap();
        for url in [format!("http://{addr}/"), format!("http://localhost:{}/", addr.port())] {
            firewall.post(&url).await.unwrap().send().await.unwrap();
        }
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 2);

        *live.write() = private_policy();
        for url in [format!("http://{addr}/"), format!("http://localhost:{}/", addr.port())] {
            let blocked = match firewall.post(&url).await {
                Err(err) => err.to_string(),
                Ok(request) => format!("{:?}", request.send().await.expect_err(&url)),
            };
            assert!(blocked.contains(BLOCKED_ADDRESS_ERROR), "{url}: {blocked}");
        }
        assert_eq!(hits.load(std::sync::atomic::Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn policy_tightened_during_dns_lookup_blocks_the_new_socket() {
        use reqwest::dns::Resolve as _;
        let live = Arc::new(parking_lot::RwLock::new(ReceiverFirewallPolicy::default()));
        let source = live.clone();
        let provider: FirewallPolicyProvider = Arc::new(move || source.read().clone());
        let (looking_up_tx, looking_up_rx) = tokio::sync::oneshot::channel::<()>();
        let (tightened_tx, tightened_rx) = tokio::sync::oneshot::channel::<()>();
        let gate = Arc::new(parking_lot::Mutex::new(Some((looking_up_tx, tightened_rx))));
        let lookup: HostLookup = Arc::new(move |_host: String| {
            let gate = gate.lock().take();
            Box::pin(async move {
                if let Some((looking_up, tightened)) = gate {
                    let _ = looking_up.send(());
                    let _ = tightened.await;
                }
                Ok(vec!["93.184.216.34:0".parse().unwrap()])
            })
        });
        let resolver = FirewallResolver::with_lookup(provider, lookup);
        let resolving = resolver.resolve("receiver.example.com".parse().unwrap());
        let resolve = tokio::spawn(resolving);
        looking_up_rx.await.unwrap();
        *live.write() = ReceiverFirewallPolicy {
            block_cidr_networks: vec!["93.184.216.0/24".into()],
            block_private_addresses: false,
        };
        tightened_tx.send(()).unwrap();
        let err = match resolve.await.unwrap() {
            Ok(addrs) => panic!("resolved {:?} despite tightened policy", addrs.collect::<Vec<_>>()),
            Err(err) => err.to_string(),
        };
        assert!(err.contains(BLOCKED_ADDRESS_ERROR), "{err}");

        let allowed = resolver
            .resolve("receiver.example.com".parse().unwrap())
            .await
            .map(|addrs| addrs.collect::<Vec<_>>());
        assert!(allowed.is_err(), "policy stays tightened for later dials");
        *live.write() = ReceiverFirewallPolicy::default();
        let addrs: Vec<_> = resolver
            .resolve("receiver.example.com".parse().unwrap())
            .await
            .unwrap()
            .collect();
        assert_eq!(addrs, vec!["93.184.216.34:0".parse::<SocketAddr>().unwrap()]);
    }
}
