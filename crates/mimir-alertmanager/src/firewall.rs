//! Outbound receiver firewall: URL/DNS checks plus a per-request DNS pin.

use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;

use mimir_common::firewall_dialer::Cidr;

use crate::notify::{NotifyError, Result};

pub const BLOCKED_ADDRESS_ERROR: &str = "blocked address";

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
        let host = url
            .host_str()
            .ok_or_else(|| NotifyError::Failed("receiver URL has no host".into()))?;
        if let Ok(ip) = host.parse::<IpAddr>() {
            return self.check_ip(ip);
        }
        Ok(())
    }

    pub async fn resolve_allowed(&self, host: &str, port: u16) -> Result<Vec<SocketAddr>> {
        let addrs = if let Ok(ip) = host.parse::<IpAddr>() {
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

#[derive(Clone, Debug)]
pub struct FirewallResolver {
    policy: Arc<ReceiverFirewallPolicy>,
}

impl FirewallResolver {
    pub fn new(policy: Arc<ReceiverFirewallPolicy>) -> Self {
        Self { policy }
    }
}

impl reqwest::dns::Resolve for FirewallResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let host = name.as_str().to_ascii_lowercase();
        let policy = self.policy.clone();
        Box::pin(async move {
            let resolved: std::io::Result<Vec<_>> = if tokio::runtime::Handle::try_current().is_ok() {
                tokio::net::lookup_host((host.as_str(), 0))
                    .await
                    .map(|addrs| addrs.collect())
            } else {
                let host = host.clone();
                tokio::task::spawn_blocking(move || {
                    std::net::ToSocketAddrs::to_socket_addrs(&(host.as_str(), 0))
                        .map(|addrs| addrs.collect())
                })
                .await
                .map_err(|e| std::io::Error::other(e.to_string()))?
            };
            let addrs = resolved
                .map_err(|e| Box::new(e) as Box<dyn std::error::Error + Send + Sync>)?
                .into_iter()
                .filter(|addr| policy.allows(addr.ip()))
                .collect::<Vec<_>>();
            if addrs.is_empty() && !policy.disabled() {
                return Err(format!("{BLOCKED_ADDRESS_ERROR}: {host}").into());
            }
            let addrs: reqwest::dns::Addrs = Box::new(addrs.into_iter());
            Ok(addrs)
        })
    }
}

#[derive(Clone)]
pub struct FirewallClient {
    policy: Arc<ReceiverFirewallPolicy>,
    client: reqwest::Client,
}

impl std::fmt::Debug for FirewallClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FirewallClient").finish()
    }
}

impl FirewallClient {
    pub fn new(policy: ReceiverFirewallPolicy) -> Result<Self> {
        let policy = Arc::new(policy);
        let resolver = Arc::new(FirewallResolver::new(policy.clone()));
        let redirect_policy = policy.clone();
        let mut builder = reqwest::Client::builder();
        if !policy.disabled() {
            builder = builder
                .dns_resolver(resolver)
                .redirect(reqwest::redirect::Policy::custom(move |attempt| {
                    if attempt.previous().len() >= 10 {
                        return attempt.error("too many redirects");
                    }
                    match redirect_policy.check_url(attempt.url()) {
                        Ok(()) => attempt.follow(),
                        Err(err) => attempt.error(err),
                    }
                }));
        }
        let client = builder
            .build()
            .map_err(|e| NotifyError::Failed(format!("build receiver HTTP client: {e}")))?;
        Ok(Self { policy, client })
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
        if !self.policy.disabled() {
            self.policy.check_url(&parsed)?;
        }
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
}