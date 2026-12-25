//! Ring operations, replication set, and replication filtering strategies.
//!
//! Ported from:
//! - github.com/grafana/dskit/ring/ring.go (Operation)
//! - github.com/grafana/dskit/ring/replication_set.go
//! - github.com/grafana/dskit/ring/replication_strategy.go

use std::time::{Duration, SystemTime};

use mimir_proto::ringpb::{InstanceDesc, InstanceState};

use super::model::InstanceDescExt;
use super::RingError;

/// Operation describes which instance states are healthy and which extend the replica set.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Operation(u32);

impl Operation {
    pub const fn new(healthy_states: &[InstanceState], extend_states: &[InstanceState]) -> Self {
        let mut op = 0u32;
        let mut i = 0;
        while i < healthy_states.len() {
            op |= 1u32 << (healthy_states[i] as u32);
            i += 1;
        }
        let mut j = 0;
        while j < extend_states.len() {
            op |= 0x10000u32 << (extend_states[j] as u32);
            j += 1;
        }
        Self(op)
    }

    #[inline]
    pub fn is_instance_in_state_healthy(self, s: InstanceState) -> bool {
        self.is_raw_state_healthy(s as i32)
    }

    #[inline]
    pub fn is_raw_state_healthy(self, s: i32) -> bool {
        if !(0..16).contains(&s) {
            return false;
        }
        (self.0 & (1u32 << (s as u32))) != 0
    }

    #[inline]
    pub fn should_extend_replica_set_on_state(self, s: InstanceState) -> bool {
        self.should_extend_raw_state(s as i32)
    }

    #[inline]
    pub fn should_extend_raw_state(self, s: i32) -> bool {
        if !(0..16).contains(&s) {
            return false;
        }
        (self.0 & (0x10000u32 << (s as u32))) != 0
    }
}

pub const WRITE: Operation = Operation::new(
    &[InstanceState::Active],
    &[
        InstanceState::Leaving,
        InstanceState::Pending,
        InstanceState::Joining,
        InstanceState::Left,
    ],
);

pub const WRITE_NO_EXTEND: Operation = Operation::new(&[InstanceState::Active], &[]);

pub const READ: Operation = Operation::new(
    &[
        InstanceState::Active,
        InstanceState::Pending,
        InstanceState::Leaving,
    ],
    &[
        InstanceState::Pending,
        InstanceState::Joining,
        InstanceState::Left,
    ],
);

pub const REPORTING: Operation = Operation(0x0000_ffff);

#[derive(Clone, Debug, PartialEq)]
pub struct ReplicationSet {
    pub instances: Vec<InstanceDesc>,
    pub max_errors: usize,
    pub max_unavailable_zones: usize,
    pub zone_awareness_enabled: bool,
    pub partition_id: i32,
}

impl Default for ReplicationSet {
    fn default() -> Self {
        Self {
            instances: Vec::new(),
            max_errors: 0,
            max_unavailable_zones: 0,
            zone_awareness_enabled: false,
            partition_id: -1,
        }
    }
}

/// Health filtering of a key's candidate replicas.
///
/// Implementors provide at least one of [`Self::filter_indexes`] or [`Self::filter`]; each has a
/// default written in terms of the other. Built-in strategies implement `filter_indexes`, so the
/// owned `filter` (used by `Ring::get`) and the borrowed batch lookup (`Ring::get_batch`) share
/// one decision.
pub trait ReplicationStrategy: Send + Sync {
    /// Borrowed form of [`Self::filter`]: decides over `instances` without taking ownership and
    /// pushes the positions to keep, in order, onto `keep` (which the caller clears). Returns the
    /// tolerated number of failures (`max_failures`).
    #[allow(clippy::too_many_arguments)]
    fn filter_indexes(
        &self,
        instances: &[&InstanceDesc],
        keep: &mut Vec<usize>,
        op: Operation,
        replication_factor: usize,
        heartbeat_timeout: Duration,
        zone_awareness_enabled: bool,
        now: SystemTime,
    ) -> Result<usize, RingError> {
        let owned: Vec<InstanceDesc> = instances.iter().map(|d| (*d).clone()).collect();
        let (kept, max_failures) = self.filter(
            owned,
            op,
            replication_factor,
            heartbeat_timeout,
            zone_awareness_enabled,
            now,
        )?;
        // `filter` returns an order-preserving subset of its input.
        let mut pos = 0;
        for k in &kept {
            while pos < instances.len() && instances[pos] != k {
                pos += 1;
            }
            if pos < instances.len() {
                keep.push(pos);
                pos += 1;
            }
        }
        Ok(max_failures)
    }

    fn filter(
        &self,
        instances: Vec<InstanceDesc>,
        op: Operation,
        replication_factor: usize,
        heartbeat_timeout: Duration,
        zone_awareness_enabled: bool,
        now: SystemTime,
    ) -> Result<(Vec<InstanceDesc>, usize), RingError> {
        let mut keep = Vec::with_capacity(instances.len());
        let max_failures = {
            let refs: Vec<&InstanceDesc> = instances.iter().collect();
            self.filter_indexes(
                &refs,
                &mut keep,
                op,
                replication_factor,
                heartbeat_timeout,
                zone_awareness_enabled,
                now,
            )?
        };
        if keep.len() == instances.len() {
            return Ok((instances, max_failures));
        }
        let mut next = keep.into_iter().peekable();
        let kept = instances
            .into_iter()
            .enumerate()
            .filter_map(|(i, inst)| {
                if next.peek() == Some(&i) {
                    next.next();
                    Some(inst)
                } else {
                    None
                }
            })
            .collect();
        Ok((kept, max_failures))
    }

    fn supports_expanded_replication(&self) -> bool;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct DefaultReplicationStrategy;

impl ReplicationStrategy for DefaultReplicationStrategy {
    fn filter_indexes(
        &self,
        instances: &[&InstanceDesc],
        keep: &mut Vec<usize>,
        op: Operation,
        mut replication_factor: usize,
        heartbeat_timeout: Duration,
        zone_awareness_enabled: bool,
        now: SystemTime,
    ) -> Result<usize, RingError> {
        if instances.len() > replication_factor {
            replication_factor = instances.len();
        }
        let min_success = (replication_factor / 2) + 1;

        let start = keep.len();
        let mut any_unhealthy = false;
        for (i, inst) in instances.iter().enumerate() {
            if inst.is_healthy(op, heartbeat_timeout, now) {
                keep.push(i);
            } else {
                any_unhealthy = true;
            }
        }
        let healthy = keep.len() - start;

        if healthy < min_success {
            let unhealthy_str = if any_unhealthy {
                let unhealthy: Vec<&str> = instances
                    .iter()
                    .filter(|inst| !inst.is_healthy(op, heartbeat_timeout, now))
                    .map(|inst| inst.addr.as_str())
                    .collect();
                format!(" - unhealthy instances: {}", unhealthy.join(","))
            } else {
                String::new()
            };
            let msg = if zone_awareness_enabled {
                format!(
                    "at least {} live replicas required across different availability zones, could only find {}{}",
                    min_success, healthy, unhealthy_str
                )
            } else {
                format!(
                    "at least {} live replicas required, could only find {}{}",
                    min_success, healthy, unhealthy_str
                )
            };
            return Err(RingError::TooFewReplicas(msg));
        }

        Ok(healthy - min_success)
    }

    fn supports_expanded_replication(&self) -> bool {
        false
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub struct IgnoreUnhealthyInstancesReplicationStrategy;

impl ReplicationStrategy for IgnoreUnhealthyInstancesReplicationStrategy {
    fn filter_indexes(
        &self,
        instances: &[&InstanceDesc],
        keep: &mut Vec<usize>,
        op: Operation,
        _replication_factor: usize,
        heartbeat_timeout: Duration,
        _zone_awareness_enabled: bool,
        now: SystemTime,
    ) -> Result<usize, RingError> {
        let start = keep.len();
        let mut any_unhealthy = false;
        for (i, inst) in instances.iter().enumerate() {
            if inst.is_healthy(op, heartbeat_timeout, now) {
                keep.push(i);
            } else {
                any_unhealthy = true;
            }
        }
        let healthy = keep.len() - start;

        if healthy == 0 {
            let unhealthy_str = if any_unhealthy {
                let unhealthy: Vec<&str> = instances
                    .iter()
                    .filter(|inst| !inst.is_healthy(op, heartbeat_timeout, now))
                    .map(|inst| inst.addr.as_str())
                    .collect();
                format!(" - unhealthy instances: {}", unhealthy.join(","))
            } else {
                String::new()
            };
            return Err(RingError::TooFewReplicas(format!(
                "at least 1 healthy replica required, could only find 0{unhealthy_str}"
            )));
        }

        Ok(healthy - 1)
    }

    fn supports_expanded_replication(&self) -> bool {
        true
    }
}
