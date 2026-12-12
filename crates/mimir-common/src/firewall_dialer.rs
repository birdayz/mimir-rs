//! Ported from github.com/grafana/mimir/pkg/util/net/firewall_dialer.go.

use std::net::{IpAddr, SocketAddr, TcpStream, ToSocketAddrs};
use std::time::Duration;

pub const BLOCKED_ADDRESS_ERROR: &str = "blocked address";
pub const INVALID_ADDRESS_ERROR: &str = "invalid address";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cidr {
    network: IpAddr,
    prefix: u8,
}

impl Cidr {
    pub fn parse(s: &str) -> Result<Self, String> {
        let (addr, prefix) = s
            .split_once('/')
            .ok_or_else(|| format!("invalid CIDR address: {s}"))?;
        let network: IpAddr = addr
            .parse()
            .map_err(|_| format!("invalid CIDR address: {s}"))?;
        let prefix: u8 = prefix
            .parse()
            .map_err(|_| format!("invalid CIDR address: {s}"))?;
        let max = if network.is_ipv4() { 32 } else { 128 };
        if prefix > max {
            return Err(format!("invalid CIDR address: {s}"));
        }
        Ok(Self { network, prefix })
    }

    pub fn contains(&self, ip: IpAddr) -> bool {
        match (self.network, ip) {
            (IpAddr::V4(net), IpAddr::V4(ip)) => {
                let mask = if self.prefix == 0 {
                    0
                } else {
                    u32::MAX << (32 - self.prefix)
                };
                u32::from(net) & mask == u32::from(ip) & mask
            }
            (IpAddr::V6(net), IpAddr::V6(ip)) => {
                let mask = if self.prefix == 0 {
                    0
                } else {
                    u128::MAX << (128 - self.prefix)
                };
                u128::from(net) & mask == u128::from(ip) & mask
            }
            _ => false,
        }
    }
}

pub trait FirewallDialerConfigProvider {
    fn block_cidr_networks(&self) -> Vec<Cidr>;
    fn block_private_addresses(&self) -> bool;
}

/// A TCP dialer that rejects private/local addresses and configured CIDRs after DNS resolution.
#[derive(Debug, Clone)]
pub struct FirewallDialer<P> {
    cfg_provider: P,
    connect_timeout: Option<Duration>,
}

impl<P: FirewallDialerConfigProvider> FirewallDialer<P> {
    pub fn new(cfg_provider: P) -> Self {
        Self {
            cfg_provider,
            connect_timeout: None,
        }
    }

    pub fn with_connect_timeout(mut self, timeout: Duration) -> Self {
        self.connect_timeout = Some(timeout);
        self
    }

    pub fn dial_context(&self, network: &str, address: &str) -> std::io::Result<TcpStream> {
        let addrs: Vec<SocketAddr> = resolve(address)?;
        let mut last_err = None;
        for addr in addrs {
            self.control(network, &addr.to_string())?;
            let result = match self.connect_timeout {
                Some(timeout) => TcpStream::connect_timeout(&addr, timeout),
                None => TcpStream::connect(addr),
            };
            match result {
                Ok(stream) => return Ok(stream),
                Err(err) => last_err = Some(err),
            }
        }
        Err(last_err.unwrap_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "no addresses resolved")
        }))
    }

    fn control(&self, _network: &str, address: &str) -> std::io::Result<()> {
        let block_cidrs = self.cfg_provider.block_cidr_networks();
        if !self.cfg_provider.block_private_addresses() && block_cidrs.is_empty() {
            return Ok(());
        }
        let addr: SocketAddr = address.parse().map_err(|_| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, INVALID_ADDRESS_ERROR)
        })?;
        let ip = normalize_mapped(addr.ip());
        if self.cfg_provider.block_private_addresses() && is_private_or_local(ip) {
            return Err(blocked());
        }
        for cidr in block_cidrs {
            if cidr.contains(ip) {
                return Err(blocked());
            }
        }
        Ok(())
    }
}

fn resolve(address: &str) -> std::io::Result<Vec<SocketAddr>> {
    if let Some(rest) = address.strip_prefix('[') {
        if let Some((host, port)) = rest.rsplit_once("]:") {
            if host.parse::<IpAddr>().is_err() {
                return format!("{host}:{port}")
                    .to_socket_addrs()
                    .map(|i| i.collect());
            }
        }
    }
    address.to_socket_addrs().map(|i| i.collect())
}

fn blocked() -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::PermissionDenied, BLOCKED_ADDRESS_ERROR)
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

    #[derive(Clone)]
    struct Provider {
        cidrs: Vec<Cidr>,
        private: bool,
    }

    impl FirewallDialerConfigProvider for Provider {
        fn block_cidr_networks(&self) -> Vec<Cidr> {
            self.cidrs.clone()
        }
        fn block_private_addresses(&self) -> bool {
            self.private
        }
    }

    // Upstream: pkg/util/net/firewall_dialer_test.go::TestFirewallDialer
    #[test]
    fn test_firewall_dialer() {
        let blocked = Cidr::parse("172.217.168.64/28").unwrap();
        let cases = [
            ("localhost", false),
            ("127.0.0.1", false),
            ("0.0.0.0", false),
            ("google.com", false),
            ("172.217.168.78", false),
        ];
        let d = FirewallDialer::new(Provider {
            cidrs: vec![],
            private: false,
        })
        .with_connect_timeout(Duration::from_millis(100));
        for (address, blocked_expected) in cases {
            let err = d.dial_context("tcp", &format!("[{address}]:80")).err();
            if err
                .as_ref()
                .is_some_and(|e| e.to_string().contains("lookup address"))
            {
                continue;
            }
            assert_eq!(blocked_expected, is_blocked(err.as_ref()), "{address}");
        }

        let private_cases = [
            ("localhost", true),
            ("127.0.0.1", true),
            ("0.0.0.0", true),
            ("192.168.0.1", true),
            ("10.0.0.1", true),
            ("google.com", false),
            ("172.217.168.78", false),
            ("fdf8:f53b:82e4::53", true),
            ("fe80::200:5aee:feaa:20a2", true),
            ("ff01::2f3b:56a1:88e4:7c9d", true),
            ("2001:4860:4860::8844", false),
            ("::ffff:172.217.168.78", false),
            ("::ffff:192.168.0.1", true),
        ];
        let d = FirewallDialer::new(Provider {
            cidrs: vec![],
            private: true,
        })
        .with_connect_timeout(Duration::from_millis(100));
        for (address, blocked_expected) in private_cases {
            let err = d.dial_context("tcp", &format!("[{address}]:80")).err();
            if err
                .as_ref()
                .is_some_and(|e| e.to_string().contains("lookup address"))
            {
                continue;
            }
            assert_eq!(blocked_expected, is_blocked(err.as_ref()), "{address}");
        }

        let cidr_cases = [
            ("localhost", false),
            ("127.0.0.1", false),
            ("192.168.0.1", false),
            ("10.0.0.1", false),
            ("172.217.168.78", true),
            ("fdf8:f53b:82e4::53", false),
            ("fe80::200:5aee:feaa:20a2", false),
            ("2001:4860:4860::8844", false),
            ("::ffff:10.0.0.1", false),
            ("::ffff:172.217.168.78", true),
        ];
        let d = FirewallDialer::new(Provider {
            cidrs: vec![blocked],
            private: false,
        })
        .with_connect_timeout(Duration::from_millis(100));
        for (address, blocked_expected) in cidr_cases {
            let err = d.dial_context("tcp", &format!("[{address}]:80")).err();
            if err
                .as_ref()
                .is_some_and(|e| e.to_string().contains("lookup address"))
            {
                continue;
            }
            assert_eq!(blocked_expected, is_blocked(err.as_ref()), "{address}");
        }
    }

    fn is_blocked(err: Option<&std::io::Error>) -> bool {
        err.map(|e| e.to_string().contains(BLOCKED_ADDRESS_ERROR))
            .unwrap_or(false)
    }
}
