//! Ring delegate that counts healthy distributor instances.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/instance_count.go

use std::collections::HashMap;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_proto::ringpb::{Desc, InstanceDesc, InstanceState};
use mimir_ring::kv::BoxFuture;
use mimir_ring::lifecycler::{BasicLifecycler, BasicLifecyclerDelegate};
use mimir_ring::ring::model::InstanceDescExt;

/// Shared atomic counters maintained by `HealthyInstanceDelegate`.
#[derive(Debug, Clone)]
pub struct HealthCounts {
    pub healthy_instances_count: Arc<AtomicU32>,
    pub healthy_instances_in_zone_count: Arc<AtomicU32>,
    pub ring_zones_count: Arc<AtomicU32>,
}

impl Default for HealthCounts {
    fn default() -> Self {
        Self {
            healthy_instances_count: Arc::new(AtomicU32::new(0)),
            healthy_instances_in_zone_count: Arc::new(AtomicU32::new(0)),
            ring_zones_count: Arc::new(AtomicU32::new(1)),
        }
    }
}

/// Counts healthy instances in the ring and, when zone-aware, in this
/// instance's zone and the number of non-empty zones.
pub struct HealthyInstanceDelegate {
    healthy_instances_count: Arc<AtomicU32>,
    healthy_instances_in_zone_count: Arc<AtomicU32>,
    ring_zones_count: Arc<AtomicU32>,
    heartbeat_timeout: Duration,
    next: Arc<dyn BasicLifecyclerDelegate>,
}

impl HealthyInstanceDelegate {
    pub fn new(
        instance_count: Arc<AtomicU32>,
        instance_in_zone_count: Arc<AtomicU32>,
        zone_count: Arc<AtomicU32>,
        heartbeat_timeout: Duration,
        next: Arc<dyn BasicLifecyclerDelegate>,
    ) -> Self {
        Self {
            healthy_instances_count: instance_count,
            healthy_instances_in_zone_count: instance_in_zone_count,
            ring_zones_count: zone_count,
            heartbeat_timeout,
            next,
        }
    }

    pub fn from_counts(
        counts: &HealthCounts,
        heartbeat_timeout: Duration,
        next: Arc<dyn BasicLifecyclerDelegate>,
    ) -> Self {
        Self::new(
            Arc::clone(&counts.healthy_instances_count),
            Arc::clone(&counts.healthy_instances_in_zone_count),
            Arc::clone(&counts.ring_zones_count),
            heartbeat_timeout,
            next,
        )
    }

    /// Updates counters from a ring snapshot. `zone` is the local
    /// lifecycler's configured zone; an empty zone disables zone-aware counting.
    pub fn update_counts(&self, zone: &str, ring_desc: &Desc, now: SystemTime) {
        let mut active_members = 0u32;
        let mut active_members_in_zone = 0u32;
        let mut zone_count = 1u32;
        let mut zones: HashMap<&str, ()> = HashMap::with_capacity(5);
        zones.insert(zone, ());

        for instance in ring_desc.ingesters.values() {
            if instance.state == InstanceState::Active as i32
                && instance.is_heartbeat_healthy(self.heartbeat_timeout, now)
            {
                active_members += 1;
                if !zone.is_empty() && instance.zone == zone {
                    active_members_in_zone += 1;
                }
            }
            if !zone.is_empty() && !zones.contains_key(instance.zone.as_str()) {
                zones.insert(instance.zone.as_str(), ());
                zone_count += 1;
            }
        }

        self.ring_zones_count.store(zone_count, Ordering::Relaxed);
        self.healthy_instances_count
            .store(active_members, Ordering::Relaxed);
        self.healthy_instances_in_zone_count
            .store(active_members_in_zone, Ordering::Relaxed);
    }

    pub fn healthy_instances_count(&self) -> u32 {
        self.healthy_instances_count.load(Ordering::Relaxed)
    }

    pub fn healthy_instances_in_zone_count(&self) -> u32 {
        self.healthy_instances_in_zone_count.load(Ordering::Relaxed)
    }

    pub fn zones_count(&self) -> u32 {
        self.ring_zones_count.load(Ordering::Relaxed)
    }
}

impl BasicLifecyclerDelegate for HealthyInstanceDelegate {
    fn on_ring_instance_register(
        &self,
        lifecycler: &BasicLifecycler,
        ring_desc: &Desc,
        instance_exists: bool,
        instance_id: &str,
        instance_desc: Option<&InstanceDesc>,
    ) -> (InstanceState, Vec<u32>) {
        self.next.on_ring_instance_register(
            lifecycler,
            ring_desc,
            instance_exists,
            instance_id,
            instance_desc,
        )
    }

    fn on_ring_instance_tokens(&self, lifecycler: &BasicLifecycler, tokens: &[u32]) {
        self.next.on_ring_instance_tokens(lifecycler, tokens);
    }

    fn on_ring_instance_stopping<'a>(
        &'a self,
        lifecycler: &'a BasicLifecycler,
    ) -> BoxFuture<'a, ()> {
        self.next.on_ring_instance_stopping(lifecycler)
    }

    fn on_ring_instance_heartbeat(
        &self,
        lifecycler: &BasicLifecycler,
        ring_desc: &mut Desc,
        instance_desc: &mut InstanceDesc,
    ) {
        self.update_counts(lifecycler.instance_zone(), ring_desc, SystemTime::now());
        self.next
            .on_ring_instance_heartbeat(lifecycler, ring_desc, instance_desc);
    }
}
