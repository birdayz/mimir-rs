//! Outbound proxy selection.
//!
//! Ported from golang.org/x/net/http/httpproxy/proxy.go and
//! github.com/prometheus/common/config.ProxyConfig.Proxy.

use std::net::IpAddr;

use url::Url;

#[derive(Clone, Debug)]
enum Matcher {
    All,
    Cidr(IpAddr, u8),
    Ip { ip: IpAddr, port: String },
    Domain { host: String, port: String, match_host: bool },
}

impl Matcher {
    fn matches(&self, host: &str, port: &str, ip: Option<IpAddr>) -> bool {
        match self {
            Self::All => true,
            Self::Cidr(net, prefix) => ip.is_some_and(|ip| cidr_contains(*net, *prefix, ip)),
            Self::Ip { ip: m, port: p } => {
                ip.is_some_and(|ip| &ip == m) && (p.is_empty() || p == port)
            }
            Self::Domain { host: h, port: p, match_host } => {
                ip.is_none()
                    && (host.ends_with(h.as_str()) || (*match_host && host == &h[1..]))
                    && (p.is_empty() || p == port)
            }
        }
    }
}

fn cidr_contains(net: IpAddr, prefix: u8, ip: IpAddr) -> bool {
    fn bits(ip: IpAddr) -> (u128, u8) {
        match ip {
            IpAddr::V4(v4) => (u128::from(u32::from(v4)), 32),
            IpAddr::V6(v6) => (u128::from(v6), 128),
        }
    }
    let (net_bits, width) = bits(net);
    let (ip_bits, ip_width) = bits(ip);
    if width != ip_width || prefix > width {
        return false;
    }
    if prefix == 0 {
        return true;
    }
    let shift = width - prefix;
    (net_bits >> shift) == (ip_bits >> shift)
}

fn parse_cidr(entry: &str) -> Option<(IpAddr, u8)> {
    let (ip, prefix) = entry.split_once('/')?;
    let ip: IpAddr = ip.parse().ok()?;
    let prefix: u8 = prefix.parse().ok()?;
    let max = if ip.is_ipv4() { 32 } else { 128 };
    (prefix <= max).then_some((ip, prefix))
}

/// Go `net.SplitHostPort` for the shapes `no_proxy` entries take.
fn split_host_port(s: &str) -> Option<(String, String)> {
    if let Some(rest) = s.strip_prefix('[') {
        let end = rest.find(']')?;
        let after = &rest[end + 1..];
        let port = after.strip_prefix(':')?;
        if port.contains(':') {
            return None;
        }
        return Some((rest[..end].to_string(), port.to_string()));
    }
    if s.matches(':').count() != 1 {
        return None;
    }
    let (host, port) = s.split_once(':')?;
    Some((host.to_string(), port.to_string()))
}

fn idna_ascii(host: &str) -> String {
    if host.is_ascii() {
        return host.to_string();
    }
    match url::Host::parse(host) {
        Ok(url::Host::Domain(d)) => d,
        _ => host.to_string(),
    }
}

#[derive(Clone, Debug, Default)]
struct NoProxy {
    ip_matchers: Vec<Matcher>,
    domain_matchers: Vec<Matcher>,
}

impl NoProxy {
    fn parse(no_proxy: &str) -> Self {
        let mut out = Self::default();
        for entry in no_proxy.split(',') {
            let p = entry.trim().to_lowercase();
            if p.is_empty() {
                continue;
            }
            if p == "*" {
                return Self {
                    ip_matchers: vec![Matcher::All],
                    domain_matchers: vec![Matcher::All],
                };
            }
            if let Some((net, prefix)) = parse_cidr(&p) {
                out.ip_matchers.push(Matcher::Cidr(net, prefix));
                continue;
            }
            let (host, port) = match split_host_port(&p) {
                Some((host, port)) => {
                    if host.is_empty() {
                        continue;
                    }
                    (host, port)
                }
                None => (p.clone(), String::new()),
            };
            if let Ok(ip) = host.parse::<IpAddr>() {
                out.ip_matchers.push(Matcher::Ip { ip, port });
                continue;
            }
            if host.is_empty() {
                continue;
            }
            let host = host.strip_prefix("*.").map_or(host.clone(), |h| format!(".{h}"));
            let (host, match_host) = if host.starts_with('.') {
                (host, false)
            } else {
                (format!(".{host}"), true)
            };
            out.domain_matchers.push(Matcher::Domain {
                host: idna_ascii(&host),
                port,
                match_host,
            });
        }
        out
    }

    fn use_proxy(&self, host: &str, port: &str) -> bool {
        if host == "localhost" {
            return false;
        }
        let ip = host.parse::<IpAddr>().ok();
        if ip.is_some_and(|ip| ip.is_loopback()) {
            return false;
        }
        let host = host.trim().to_lowercase();
        if ip.is_some() && self.ip_matchers.iter().any(|m| m.matches(&host, port, ip)) {
            return false;
        }
        !self
            .domain_matchers
            .iter()
            .any(|m| m.matches(&host, port, ip))
    }
}

fn parse_proxy(proxy: &str) -> Option<Url> {
    if proxy.is_empty() {
        return None;
    }
    match Url::parse(proxy) {
        Ok(url) if url.has_host() => Some(url),
        _ => Url::parse(&format!("http://{proxy}")).ok(),
    }
}

#[derive(Clone, Debug)]
enum Mode {
    Direct,
    Always(Url),
    Rules {
        http: Option<Url>,
        https: Option<Url>,
        no_proxy: NoProxy,
    },
}

/// Which proxy, if any, a request to a URL goes through.
#[derive(Clone, Debug)]
pub struct ProxySelector {
    mode: Mode,
}

impl ProxySelector {
    /// Go `ProxyConfig.Proxy`: `proxy_from_environment` reads the
    /// `HTTP_PROXY`/`HTTPS_PROXY`/`NO_PROXY` variables once, an explicit
    /// `proxy_url` without `no_proxy` is used for every request, with
    /// `no_proxy` it follows the `httpproxy` rules.
    pub fn new(
        proxy_url: Option<&str>,
        no_proxy: &str,
        from_environment: bool,
    ) -> Result<Self, String> {
        Self::with_environment(proxy_url, no_proxy, from_environment, &|name| {
            std::env::var(name).ok()
        })
    }

    fn with_environment(
        proxy_url: Option<&str>,
        no_proxy: &str,
        from_environment: bool,
        getenv: &dyn Fn(&str) -> Option<String>,
    ) -> Result<Self, String> {
        if from_environment {
            let env = |lower: &str, upper: &str| {
                [lower, upper]
                    .iter()
                    .find_map(|name| getenv(name).filter(|v| !v.is_empty()))
                    .unwrap_or_default()
            };
            return Ok(Self {
                mode: Mode::Rules {
                    http: parse_proxy(&env("http_proxy", "HTTP_PROXY")),
                    https: parse_proxy(&env("https_proxy", "HTTPS_PROXY")),
                    no_proxy: NoProxy::parse(&env("no_proxy", "NO_PROXY")),
                },
            });
        }
        let Some(proxy_url) = proxy_url.filter(|u| !u.is_empty()) else {
            return Ok(Self { mode: Mode::Direct });
        };
        let proxy = Url::parse(proxy_url).map_err(|e| format!("invalid proxy_url: {e}"))?;
        if !matches!(proxy.scheme(), "http" | "https") || !proxy.has_host() {
            return Err(format!("invalid proxy_url: unsupported proxy {proxy_url:?}"));
        }
        if no_proxy.is_empty() {
            return Ok(Self {
                mode: Mode::Always(proxy),
            });
        }
        Ok(Self {
            mode: Mode::Rules {
                http: Some(proxy.clone()),
                https: Some(proxy),
                no_proxy: NoProxy::parse(no_proxy),
            },
        })
    }

    pub fn is_direct(&self) -> bool {
        matches!(self.mode, Mode::Direct)
    }

    pub fn proxy_for(&self, url: &Url) -> Option<Url> {
        match &self.mode {
            Mode::Direct => None,
            Mode::Always(proxy) => Some(proxy.clone()),
            Mode::Rules {
                http,
                https,
                no_proxy,
            } => {
                let proxy = match url.scheme() {
                    "https" => https.as_ref()?,
                    "http" => http.as_ref()?,
                    _ => return None,
                };
                let host = match url.host()? {
                    url::Host::Domain(d) => d.to_string(),
                    url::Host::Ipv4(ip) => ip.to_string(),
                    url::Host::Ipv6(ip) => ip.to_string(),
                };
                let port = url
                    .port_or_known_default()
                    .map(|p| p.to_string())
                    .unwrap_or_default();
                no_proxy.use_proxy(&host, &port).then(|| proxy.clone())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pick(selector: &ProxySelector, url: &str) -> Option<String> {
        selector
            .proxy_for(&Url::parse(url).unwrap())
            .map(|u| u.to_string())
    }

    #[test]
    fn explicit_proxy_without_no_proxy_is_used_for_everything() {
        let s = ProxySelector::new(Some("http://proxy:3128"), "", false).unwrap();
        assert_eq!(pick(&s, "http://127.0.0.1:9/").as_deref(), Some("http://proxy:3128/"));
        assert_eq!(pick(&s, "https://example.com/").as_deref(), Some("http://proxy:3128/"));
    }

    #[test]
    fn no_proxy_rules_match_httpproxy() {
        let s = ProxySelector::new(
            Some("http://proxy:3128"),
            "receiver.example:8443, .internal.test, 10.0.0.0/8, 192.168.1.5:80, [::1]:9",
            false,
        )
        .unwrap();
        assert_eq!(pick(&s, "https://receiver.example:8443/x"), None);
        assert!(pick(&s, "https://receiver.example:443/x").is_some());
        assert!(pick(&s, "https://receiver.example/x").is_some());
        assert_eq!(pick(&s, "https://sub.receiver.example:8443/x"), None);
        assert_eq!(pick(&s, "http://a.internal.test/"), None);
        assert!(pick(&s, "http://internal.test/").is_some());
        assert_eq!(pick(&s, "http://10.1.2.3/"), None);
        assert_eq!(pick(&s, "http://192.168.1.5/"), None);
        assert!(pick(&s, "http://192.168.1.5:81/").is_some());
        assert!(pick(&s, "http://8.8.8.8/").is_some());
    }

    #[test]
    fn loopback_bypasses_rule_based_selection_but_not_a_plain_proxy_url() {
        let s = ProxySelector::new(Some("http://proxy:3128"), "example.org", false).unwrap();
        assert_eq!(pick(&s, "http://127.0.0.1:8080/"), None);
        assert_eq!(pick(&s, "http://localhost/"), None);
        assert_eq!(pick(&s, "http://[::1]:8080/"), None);
    }

    #[test]
    fn wildcard_disables_proxying() {
        let s = ProxySelector::new(Some("http://proxy:3128"), "*", false).unwrap();
        assert_eq!(pick(&s, "http://example.com/"), None);
    }

    #[test]
    fn environment_selects_per_scheme_and_always_bypasses_loopback() {
        let vars: std::collections::BTreeMap<&str, &str> = [
            ("HTTP_PROXY", "plain:3128"),
            ("HTTPS_PROXY", "https://secure:3129"),
        ]
        .into();
        let s = ProxySelector::with_environment(None, "", true, &|name| {
            vars.get(name).map(|v| v.to_string())
        })
        .unwrap();
        assert_eq!(pick(&s, "http://example.com/").as_deref(), Some("http://plain:3128/"));
        assert_eq!(pick(&s, "https://example.com/").as_deref(), Some("https://secure:3129/"));
        assert_eq!(pick(&s, "http://127.0.0.1:1234/"), None);
        assert_eq!(pick(&s, "ftp://example.com/"), None);
    }

    #[test]
    fn direct_when_nothing_is_configured() {
        let s = ProxySelector::new(None, "", false).unwrap();
        assert!(s.is_direct());
        assert_eq!(pick(&s, "http://example.com/"), None);
    }
}
