//! Alertmanager sharding ring configuration.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertmanager_ring.go

use std::time::Duration;

pub const RING_KEY: &str = "alertmanager";
pub const RING_NAME_FOR_SERVER: &str = "alertmanager";
pub const RING_NUM_TOKENS: usize = 128;
pub const RING_AUTO_FORGET_UNHEALTHY_PERIODS: u32 = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InstanceState {
    Pending,
    Joining,
    Active,
    Leaving,
    Unhealthy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RingOp {
    ReadWrite,
    Sync,
}

impl RingOp {
    pub fn states(self) -> &'static [InstanceState] {
        match self {
            RingOp::ReadWrite => &[InstanceState::Active],
            RingOp::Sync => &[InstanceState::Active, InstanceState::Joining],
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InstanceDesc {
    pub state: InstanceState,
    pub timestamp_secs: i64,
}

impl InstanceDesc {
    pub fn is_healthy(&self, op: RingOp, timeout_secs: i64, now_secs: i64) -> bool {
        if !op.states().contains(&self.state) {
            return false;
        }
        let age = now_secs.saturating_sub(self.timestamp_secs);
        age <= timeout_secs
    }
}

#[derive(Debug, Clone)]
pub struct RingConfig {
    pub replication_factor: usize,
    pub zone_awareness_enabled: bool,
    pub instance_zone: String,
    pub instance_id: String,
    pub instance_addr: String,
    pub instance_port: u16,
    pub listen_port: u16,
    pub heartbeat_period: Duration,
    pub heartbeat_timeout: Duration,
    pub ring_check_period: Duration,
    pub skip_unregister: bool,
}

impl Default for RingConfig {
    fn default() -> Self {
        Self {
            replication_factor: 3,
            zone_awareness_enabled: false,
            instance_zone: String::new(),
            instance_id: String::new(),
            instance_addr: String::new(),
            instance_port: 0,
            listen_port: 0,
            heartbeat_period: Duration::from_secs(5),
            heartbeat_timeout: Duration::from_secs(60),
            ring_check_period: Duration::from_secs(5),
            skip_unregister: false,
        }
    }
}

impl RingConfig {
    pub fn register_flags(&mut self, flags: &mut std::collections::BTreeMap<String, String>) {
        self.ring_check_period = Duration::from_secs(5);
        flags.insert(
            "alertmanager.sharding-ring.replication-factor".into(),
            self.replication_factor.to_string(),
        );
        flags.insert(
            "alertmanager.sharding-ring.zone-awareness-enabled".into(),
            self.zone_awareness_enabled.to_string(),
        );
        flags.insert(
            "alertmanager.sharding-ring.instance-availability-zone".into(),
            self.instance_zone.clone(),
        );
    }

    pub fn to_lifecycler_config(&self) -> Result<LifecyclerConfig, String> {
        let addr = if self.instance_addr.is_empty() {
            "127.0.0.1".to_string()
        } else {
            self.instance_addr.clone()
        };
        let port = if self.instance_port == 0 {
            self.listen_port
        } else {
            self.instance_port
        };
        Ok(LifecyclerConfig {
            id: self.instance_id.clone(),
            addr: format!("{addr}:{port}"),
            heartbeat_period: self.heartbeat_period,
            heartbeat_timeout: self.heartbeat_timeout,
            tokens_observe_period: Duration::ZERO,
            zone: self.instance_zone.clone(),
            num_tokens: RING_NUM_TOKENS,
        })
    }

    pub fn to_ring_config(&self) -> mimir_config::ingester::RingConfig {
        mimir_config::ingester::RingConfig {
            replication_factor: self.replication_factor as i64,
            zone_awareness_enabled: self.zone_awareness_enabled,
            instance_id: self.instance_id.clone(),
            instance_addr: self.instance_addr.clone(),
            instance_port: i64::from(self.instance_port),
            instance_availability_zone: self.instance_zone.clone(),
            heartbeat_period: mimir_config::GoDuration::from_nanos(
                self.heartbeat_period.as_nanos() as i64,
            ),
            heartbeat_timeout: mimir_config::GoDuration::from_nanos(
                self.heartbeat_timeout.as_nanos() as i64,
            ),
            ..mimir_config::ingester::RingConfig::default()
        }
    }
}

#[derive(Debug, Clone)]
pub struct LifecyclerConfig {
    pub id: String,
    pub addr: String,
    pub heartbeat_period: Duration,
    pub heartbeat_timeout: Duration,
    pub tokens_observe_period: Duration,
    pub zone: String,
    pub num_tokens: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    // Upstream: pkg/alertmanager/alertmanager_ring_test.go::TestIsHealthyForAlertmanagerOperations
    #[test]
    fn test_is_healthy_for_alertmanager_operations() {
        let now = 1_000_000;
        let tests = [
            (
                "ACTIVE instance with last keepalive newer than timeout",
                InstanceState::Active,
                now - 30,
                60,
                true,
            ),
            (
                "ACTIVE instance with last keepalive older than timeout",
                InstanceState::Active,
                now - 90,
                60,
                false,
            ),
            (
                "JOINING instance with last keepalive newer than timeout",
                InstanceState::Joining,
                now - 30,
                60,
                false,
            ),
            (
                "LEAVING instance with last keepalive newer than timeout",
                InstanceState::Leaving,
                now - 30,
                60,
                false,
            ),
            (
                "PENDING instance with last keepalive newer than timeout",
                InstanceState::Pending,
                now - 30,
                60,
                false,
            ),
        ];
        for (name, state, ts, timeout, expected) in tests {
            let instance = InstanceDesc {
                state,
                timestamp_secs: ts,
            };
            assert_eq!(
                instance.is_healthy(RingOp::ReadWrite, timeout, now),
                expected,
                "{name}"
            );
        }
    }

    #[test]
    fn sync_ring_op_accepts_joining_instances() {
        let now = 100;
        let instance = InstanceDesc {
            state: InstanceState::Joining,
            timestamp_secs: now - 1,
        };
        assert!(instance.is_healthy(RingOp::Sync, 60, now));
    }
}
