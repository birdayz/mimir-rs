//! Usage-tracker instance ring configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/tracker_instance_ring.go

use std::time::Duration;

use mimir_config::{GoDuration, KVStoreConfig};
use serde::{Deserialize, Serialize};

pub const INSTANCE_RING_KEY: &str = "usage-tracker-instances";
pub const INSTANCE_RING_NAME: &str = "usage-tracker-instances";

/// Minimal instance ring configuration, stripping options the usage-tracker
/// doesn't need.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct InstanceRingConfig {
    pub kvstore: KVStoreConfig,
    #[serde(with = "crate::usagetrackerclient::client::duration_serde")]
    pub heartbeat_period: Duration,
    #[serde(with = "crate::usagetrackerclient::client::duration_serde")]
    pub heartbeat_timeout: Duration,
    pub auto_forget_unhealthy_periods: i64,
    pub instance_id: String,
    pub instance_interface_names: Vec<String>,
    pub instance_port: i64,
    pub instance_addr: String,
    pub instance_availability_zone: String,
    pub instance_enable_ipv6: bool,
    #[serde(skip)]
    pub listen_port: i64,
}

impl Default for InstanceRingConfig {
    fn default() -> Self {
        Self {
            kvstore: KVStoreConfig::default(),
            heartbeat_period: Duration::from_secs(15),
            heartbeat_timeout: Duration::from_secs(60),
            auto_forget_unhealthy_periods: 4,
            instance_id: mimir_config::ingester::default_hostname(),
            instance_interface_names: vec!["eth0".to_string(), "en0".to_string()],
            instance_port: 0,
            instance_addr: String::new(),
            instance_availability_zone: String::new(),
            instance_enable_ipv6: false,
            listen_port: 0,
        }
    }
}

impl InstanceRingConfig {
    pub fn to_basic_lifecycler_config(
        &self,
        listen_port: u16,
    ) -> Result<BasicLifecyclerParams, String> {
        let host = if !self.instance_addr.is_empty() {
            self.instance_addr.clone()
        } else {
            detect_instance_addr(&self.instance_interface_names, self.instance_enable_ipv6)?
        };
        let port = if self.instance_port == 0 {
            i64::from(listen_port)
        } else {
            self.instance_port
        };
        Ok(BasicLifecyclerParams {
            id: self.instance_id.clone(),
            addr: join_host_port(&host, port),
            zone: self.instance_availability_zone.clone(),
            heartbeat_period: self.heartbeat_period,
            heartbeat_timeout: self.heartbeat_timeout,
            tokens_observe_period: Duration::ZERO,
            num_tokens: 1,
            keep_instance_in_the_ring_on_shutdown: true,
        })
    }
}

#[derive(Clone, Debug)]
pub struct BasicLifecyclerParams {
    pub id: String,
    pub addr: String,
    pub zone: String,
    pub heartbeat_period: Duration,
    pub heartbeat_timeout: Duration,
    pub tokens_observe_period: Duration,
    pub num_tokens: usize,
    pub keep_instance_in_the_ring_on_shutdown: bool,
}

pub fn join_host_port(host: &str, port: i64) -> String {
    if host.contains(':') && !host.starts_with('[') {
        format!("[{host}]:{port}")
    } else {
        format!("{host}:{port}")
    }
}

pub fn detect_instance_addr(_interfaces: &[String], _ipv6: bool) -> Result<String, String> {
    if let Ok(addr) = std::env::var("MIMIR_INSTANCE_ADDR") {
        if !addr.is_empty() {
            return Ok(addr);
        }
    }
    for iface in _interfaces {
        if let Some(addr) = interface_ipv4(iface) {
            return Ok(addr);
        }
    }
    interface_ipv4("lo").ok_or_else(|| "failed to find an instance address".to_string())
}

fn interface_ipv4(name: &str) -> Option<String> {
    use std::ffi::CString;
    let _cname = CString::new(name).ok()?;
    unsafe {
        let mut ifap: *mut libc::ifaddrs = std::ptr::null_mut();
        if libc::getifaddrs(&mut ifap) != 0 {
            return None;
        }
        let mut cur = ifap;
        let mut found = None;
        while !cur.is_null() {
            let ifa = &*cur;
            if !ifa.ifa_name.is_null() {
                let ifname = std::ffi::CStr::from_ptr(ifa.ifa_name).to_string_lossy();
                if ifname == name && !ifa.ifa_addr.is_null() {
                    let family = (*ifa.ifa_addr).sa_family as i32;
                    if family == libc::AF_INET {
                        let addr = ifa.ifa_addr as *const libc::sockaddr_in;
                        let ip = std::net::Ipv4Addr::from(u32::from_be((*addr).sin_addr.s_addr));
                        found = Some(ip.to_string());
                        break;
                    }
                }
            }
            cur = ifa.ifa_next;
        }
        libc::freeifaddrs(ifap);
        found
    }
}

#[allow(dead_code)]
fn _go_duration_type(_v: GoDuration) {}
