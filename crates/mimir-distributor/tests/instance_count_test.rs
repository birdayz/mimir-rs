//! Ported from github.com/grafana/mimir/pkg/distributor/instance_count_test.go

use std::collections::HashMap;
use std::sync::atomic::AtomicU32;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_proto::ringpb::{Desc, InstanceDesc, InstanceState};
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::kv::BoxFuture;
use mimir_ring::lifecycler::{BasicLifecycler, BasicLifecyclerConfig, BasicLifecyclerDelegate};
use mimir_ring::ring::model::ring_desc_codec;

use mimir_distributor::instance_count::HealthyInstanceDelegate;

struct NoopDelegate;

impl BasicLifecyclerDelegate for NoopDelegate {
    fn on_ring_instance_register(
        &self,
        _lifecycler: &BasicLifecycler,
        _ring_desc: &Desc,
        _instance_exists: bool,
        _instance_id: &str,
        instance_desc: Option<&InstanceDesc>,
    ) -> (InstanceState, Vec<u32>) {
        let state = instance_desc
            .and_then(|instance| InstanceState::try_from(instance.state).ok())
            .unwrap_or(InstanceState::Active);
        let tokens = instance_desc
            .map(|instance| instance.tokens.clone())
            .unwrap_or_default();
        (state, tokens)
    }

    fn on_ring_instance_tokens(&self, _lifecycler: &BasicLifecycler, _tokens: &[u32]) {}

    fn on_ring_instance_stopping<'a>(
        &'a self,
        _lifecycler: &'a BasicLifecycler,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async {})
    }

    fn on_ring_instance_heartbeat(
        &self,
        _lifecycler: &BasicLifecycler,
        _ring_desc: &mut Desc,
        _instance_desc: &mut InstanceDesc,
    ) {
    }
}

fn unix_seconds(time: SystemTime) -> i64 {
    time.duration_since(UNIX_EPOCH).unwrap().as_secs() as i64
}

fn add_instance(desc: &mut Desc, id: &str, zone: &str, state: InstanceState, timestamp: i64) {
    desc.ingesters.insert(
        id.to_string(),
        InstanceDesc {
            id: id.to_string(),
            addr: "127.0.0.1".to_string(),
            zone: zone.to_string(),
            timestamp,
            state: state as i32,
            tokens: vec![1],
            registered_timestamp: 0,
            read_only_updated_timestamp: 0,
            read_only: false,
            versions: HashMap::new(),
        },
    );
}

fn lifecycler(zone: &str) -> Arc<BasicLifecycler> {
    let kv = Arc::new(InMemoryKv::new(ring_desc_codec()));
    BasicLifecycler::new(
        BasicLifecyclerConfig {
            id: "distributor-1".to_string(),
            addr: "127.0.0.1:9095".to_string(),
            zone: zone.to_string(),
            heartbeat_period: Duration::from_secs(5),
            heartbeat_timeout: Duration::from_secs(60),
            tokens_observe_period: Duration::ZERO,
            num_tokens: 0,
            keep_instance_in_the_ring_on_shutdown: false,
            token_generator: None,
            versions: HashMap::new(),
        },
        "distributor",
        "distributor-ring",
        kv,
        Arc::new(NoopDelegate),
        None,
    )
}

struct TestCase {
    name: &'static str,
    ring_setup: fn(&mut Desc, SystemTime),
    zone: &'static str,
    expected_instances: u32,
    expected_in_zone: u32,
    expected_ring_zones: u32,
}

// Upstream: pkg/distributor/instance_count_test.go::TestHealthyInstanceDelegate_OnRingInstanceHeartbeat
#[test]
fn test_healthy_instance_delegate_on_ring_instance_heartbeat() {
    let tests = [
        TestCase {
            name: "all instances healthy and active",
            ring_setup: |desc, now| {
                let now = unix_seconds(now);
                add_instance(desc, "distributor-1", "", InstanceState::Active, now);
                add_instance(desc, "distributor-2", "", InstanceState::Active, now);
                add_instance(desc, "distributor-3", "", InstanceState::Active, now);
            },
            zone: "",
            expected_instances: 3,
            expected_in_zone: 0,
            expected_ring_zones: 1,
        },
        TestCase {
            name: "all instances healthy not all instances active",
            ring_setup: |desc, now| {
                let now = unix_seconds(now);
                add_instance(desc, "distributor-1", "", InstanceState::Active, now);
                add_instance(desc, "distributor-2", "", InstanceState::Leaving, now);
                add_instance(desc, "distributor-3", "", InstanceState::Active, now);
            },
            zone: "",
            expected_instances: 2,
            expected_in_zone: 0,
            expected_ring_zones: 1,
        },
        TestCase {
            name: "some instances healthy all instances active",
            ring_setup: |desc, now| {
                let now_secs = unix_seconds(now);
                add_instance(
                    desc,
                    "distributor-1",
                    "",
                    InstanceState::Active,
                    now_secs,
                );
                add_instance(
                    desc,
                    "distributor-2",
                    "",
                    InstanceState::Active,
                    now_secs,
                );
                add_instance(
                    desc,
                    "distributor-3",
                    "",
                    InstanceState::Active,
                    now_secs - 300,
                );
            },
            zone: "",
            expected_instances: 2,
            expected_in_zone: 0,
            expected_ring_zones: 1,
        },
        TestCase {
            name: "all instances healthy across multiple zones",
            ring_setup: |desc, now| {
                let now = unix_seconds(now);
                add_instance(desc, "distributor-1", "zone-a", InstanceState::Active, now);
                add_instance(desc, "distributor-2", "zone-b", InstanceState::Active, now);
                add_instance(desc, "distributor-3", "zone-c", InstanceState::Active, now);
            },
            zone: "zone-a",
            expected_instances: 3,
            expected_in_zone: 1,
            expected_ring_zones: 3,
        },
        TestCase {
            name: "all instances healthy across multiple zones, but ring not configured to use zone",
            ring_setup: |desc, now| {
                let now = unix_seconds(now);
                add_instance(desc, "distributor-1", "zone-a", InstanceState::Active, now);
                add_instance(desc, "distributor-2", "zone-b", InstanceState::Active, now);
                add_instance(desc, "distributor-3", "zone-c", InstanceState::Active, now);
            },
            zone: "",
            expected_instances: 3,
            expected_in_zone: 0,
            expected_ring_zones: 1,
        },
        TestCase {
            name: "uneven distribution across 2 zones, distributor is placed in the zone with higher number of instances",
            ring_setup: |desc, now| {
                let now = unix_seconds(now);
                for i in 0..35 {
                    add_instance(
                        desc,
                        &format!("distributor-a-{i}"),
                        "zone-a",
                        InstanceState::Active,
                        now,
                    );
                }
                for i in 0..5 {
                    add_instance(
                        desc,
                        &format!("distributor-b-{i}"),
                        "zone-b",
                        InstanceState::Active,
                        now,
                    );
                }
            },
            zone: "zone-a",
            expected_instances: 40,
            expected_in_zone: 35,
            expected_ring_zones: 2,
        },
        TestCase {
            name: "uneven distribution across 2 zones, distributor is placed in the zone with lower number of instances",
            ring_setup: |desc, now| {
                let now = unix_seconds(now);
                for i in 0..35 {
                    add_instance(
                        desc,
                        &format!("distributor-a-{i}"),
                        "zone-a",
                        InstanceState::Active,
                        now,
                    );
                }
                for i in 0..5 {
                    add_instance(
                        desc,
                        &format!("distributor-b-{i}"),
                        "zone-b",
                        InstanceState::Active,
                        now,
                    );
                }
            },
            zone: "zone-b",
            expected_instances: 40,
            expected_in_zone: 5,
            expected_ring_zones: 2,
        },
        TestCase {
            name: "zone-aware with some unhealthy in own zone",
            ring_setup: |desc, now| {
                let now = unix_seconds(now);
                add_instance(
                    desc,
                    "distributor-a-1",
                    "zone-a",
                    InstanceState::Active,
                    now,
                );
                add_instance(
                    desc,
                    "distributor-a-2",
                    "zone-a",
                    InstanceState::Active,
                    now - 300,
                );
                add_instance(
                    desc,
                    "distributor-a-3",
                    "zone-a",
                    InstanceState::Active,
                    now,
                );
                add_instance(
                    desc,
                    "distributor-b-1",
                    "zone-b",
                    InstanceState::Active,
                    now,
                );
            },
            zone: "zone-a",
            expected_instances: 3,
            expected_in_zone: 2,
            expected_ring_zones: 2,
        },
        TestCase {
            name: "zone-aware with non-active instances in own zone",
            ring_setup: |desc, now| {
                let now = unix_seconds(now);
                add_instance(
                    desc,
                    "distributor-a-1",
                    "zone-a",
                    InstanceState::Active,
                    now,
                );
                add_instance(
                    desc,
                    "distributor-a-2",
                    "zone-a",
                    InstanceState::Leaving,
                    now,
                );
                add_instance(
                    desc,
                    "distributor-b-1",
                    "zone-b",
                    InstanceState::Active,
                    now,
                );
                add_instance(
                    desc,
                    "distributor-b-2",
                    "zone-b",
                    InstanceState::Active,
                    now,
                );
            },
            zone: "zone-a",
            expected_instances: 3,
            expected_in_zone: 1,
            expected_ring_zones: 2,
        },
        TestCase {
            name: "zone-aware with unhealthy instances in other zone",
            ring_setup: |desc, now| {
                let now = unix_seconds(now);
                add_instance(
                    desc,
                    "distributor-a-1",
                    "zone-a",
                    InstanceState::Active,
                    now,
                );
                add_instance(
                    desc,
                    "distributor-a-2",
                    "zone-a",
                    InstanceState::Active,
                    now,
                );
                add_instance(
                    desc,
                    "distributor-b-1",
                    "zone-b",
                    InstanceState::Active,
                    now - 300,
                );
            },
            zone: "zone-a",
            expected_instances: 2,
            expected_in_zone: 2,
            expected_ring_zones: 2,
        },
        TestCase {
            name: "zone-aware single zone",
            ring_setup: |desc, now| {
                let now = unix_seconds(now);
                add_instance(desc, "distributor-1", "zone-a", InstanceState::Active, now);
                add_instance(desc, "distributor-2", "zone-a", InstanceState::Active, now);
                add_instance(desc, "distributor-3", "zone-a", InstanceState::Active, now);
            },
            zone: "zone-a",
            expected_instances: 3,
            expected_in_zone: 3,
            expected_ring_zones: 1,
        },
        TestCase {
            name: "zone-aware empty ring",
            ring_setup: |_desc, _now| {},
            zone: "zone-a",
            expected_instances: 0,
            expected_in_zone: 0,
            expected_ring_zones: 1,
        },
    ];

    for test in tests {
        let instance_count = Arc::new(AtomicU32::new(0));
        let instance_in_zone_count = Arc::new(AtomicU32::new(0));
        let zone_count = Arc::new(AtomicU32::new(0));
        let mut ring_desc = Desc::default();
        let lifecycler = lifecycler(test.zone);

        (test.ring_setup)(&mut ring_desc, SystemTime::now());
        let mut instance = ring_desc
            .ingesters
            .get("distributor-1")
            .cloned()
            .unwrap_or_default();

        let delegate = HealthyInstanceDelegate::new(
            Arc::clone(&instance_count),
            Arc::clone(&instance_in_zone_count),
            Arc::clone(&zone_count),
            Duration::from_secs(60),
            Arc::new(NoopDelegate),
        );
        delegate.on_ring_instance_heartbeat(&lifecycler, &mut ring_desc, &mut instance);

        assert_eq!(
            instance_count.load(std::sync::atomic::Ordering::Relaxed),
            test.expected_instances,
            "{}",
            test.name
        );
        assert_eq!(
            instance_in_zone_count.load(std::sync::atomic::Ordering::Relaxed),
            test.expected_in_zone,
            "{}",
            test.name
        );
        assert_eq!(
            zone_count.load(std::sync::atomic::Ordering::Relaxed),
            test.expected_ring_zones,
            "{}",
            test.name
        );
    }
}
