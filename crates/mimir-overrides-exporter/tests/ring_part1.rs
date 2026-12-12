//! Upstream tests for pkg/util/validation/exporter ring support.
//!
//! Ported from github.com/grafana/mimir/pkg/util/validation/exporter/ring_test.go

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_common::services::{start_and_await_running, stop_and_await_terminated, ServiceContext};
use mimir_overrides_exporter::ring::{
    ring_op, unix_seconds, OverridesExporterRing, LEADER_TOKEN, RING_KEY,
};
use mimir_overrides_exporter::RingConfig;
use mimir_proto::ringpb::{Desc, InstanceDesc, InstanceState};
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::kv::{cas_typed, KvClient};
use mimir_ring::ring::model::{ring_desc_codec, DescExt};

mod common;
use common::nop_logger;

fn ring_store() -> Arc<InMemoryKv> {
    Arc::new(InMemoryKv::new(ring_desc_codec()))
}

async fn write_desc(kv: &Arc<dyn KvClient>, desc: Desc) {
    cas_typed(kv.as_ref(), RING_KEY, move |_| {
        Ok(Some((desc.clone(), true)))
    })
    .await
    .expect("write ring desc");
}

fn test_ring_config(instance_id: &str, instance_addr: &str) -> RingConfig {
    RingConfig {
        enabled: true,
        common: mimir_overrides_exporter::CommonRingConfig {
            instance_id: instance_id.to_string(),
            instance_addr: instance_addr.to_string(),
            instance_port: 1234,
            heartbeat_period: mimir_config::GoDuration::from_secs(1),
            heartbeat_timeout: mimir_config::GoDuration::from_secs(15),
            ..mimir_overrides_exporter::CommonRingConfig::default()
        },
        auto_forget_unhealthy_periods: 10,
        ..RingConfig::default()
    }
}

// Upstream: pkg/util/validation/exporter/ring_test.go::TestOverridesExporter_emptyRing
#[tokio::test]
async fn test_overrides_exporter_empty_ring() {
    let ring_store = ring_store();
    let kv: Arc<dyn KvClient> = ring_store;

    // Create an empty ring.
    let ctx = ServiceContext::background();
    write_desc(&kv, Desc::default()).await;

    let cfg = test_ring_config("instance-1", "127.0.0.1");
    let i1 = OverridesExporterRing::new_with_kv(cfg, nop_logger(), None, kv).expect("create ring");
    // Upstream starts only the ring client (not the lifecycler), so the instance
    // never registers and the ring stays empty.
    let ring_client_service = i1.ring_client_service();
    start_and_await_running(ctx.clone(), ring_client_service.as_ref())
        .await
        .expect("start ring client");
    let err = i1.is_leader().expect_err("empty ring must fail");
    assert!(err.is_empty_ring(), "unexpected error: {err:?}");
    assert_eq!(
        err.to_string(),
        "failed to get a healthy instance for token 0: empty ring"
    );

    drop(i1);
    stop_and_await_terminated(ctx, ring_client_service.as_ref())
        .await
        .expect("stop ring client");
}

// Upstream: pkg/util/validation/exporter/ring_test.go::TestOverridesExporterRing_scaleDown
#[tokio::test]
async fn test_overrides_exporter_ring_scale_down() {
    let ring_store = ring_store();
    let kv: Arc<dyn KvClient> = ring_store;

    let cfg1 = test_ring_config("instance-1", "127.0.0.1");
    let i1 = OverridesExporterRing::new_with_kv(cfg1.clone(), nop_logger(), None, kv.clone())
        .expect("create instance 1");
    let l1 = i1.lifecycler().clone();

    let cfg2 = test_ring_config("instance-2", "127.0.0.2");
    let i2 = OverridesExporterRing::new_with_kv(cfg2, nop_logger(), None, kv.clone())
        .expect("create instance 2");
    let l2 = i2.lifecycler().clone();

    // Register instances in the ring (manually, to be able to assign tokens).
    let mut desc = Desc::default();
    desc.add_ingester(
        l1.instance_id(),
        l1.instance_addr(),
        "",
        vec![LEADER_TOKEN + 1],
        InstanceState::Active,
        Some(SystemTime::now()),
        false,
        None,
        Default::default(),
    );
    desc.add_ingester(
        l2.instance_id(),
        l2.instance_addr(),
        "",
        vec![LEADER_TOKEN + 2],
        InstanceState::Active,
        Some(SystemTime::now()),
        false,
        None,
        Default::default(),
    );
    write_desc(&kv, desc).await;

    let ctx = ServiceContext::background();
    start_and_await_running(ctx.clone(), i1.service().as_ref())
        .await
        .expect("start i1");
    start_and_await_running(ctx.clone(), i2.service().as_ref())
        .await
        .expect("start i2");

    // Wait until the clients have received the ring update.
    poll_until(Duration::from_secs(5), || {
        let rs1 = i1.client().get_all_healthy(ring_op());
        let rs2 = i2.client().get_all_healthy(ring_op());
        matches!((rs1, rs2), (Ok(a), Ok(b)) if a.instances.len() == 2 && b.instances.len() == 2)
    })
    .await;

    // instance-1 should be the leader
    assert!(i1.is_leader().expect("i1 leader check"));
    assert!(!i2.is_leader().expect("i2 leader check"));

    // --- Scale down ---

    // Stop instance-1.
    stop_and_await_terminated(ctx.clone(), i1.service().as_ref())
        .await
        .expect("stop i1");

    // Wait for the leader to have advertised its leaving state to the ring.
    poll_until(Duration::from_secs(5), || {
        let Ok(rs) = i2.client().get_all_healthy(ring_op()) else {
            return false;
        };
        rs.instances
            .iter()
            .find(|i| i.addr == l1.instance_addr())
            .map(|i| i.state == InstanceState::Leaving as i32)
            .unwrap_or(false)
    })
    .await;

    // Since the previous leader is still in the ring but in state LEAVING,
    // no other instance should be the leader now.
    assert!(!i2.is_leader().expect("i2 leader check after leaving"));

    // After AutoForgetUnhealthyPeriods * HeartbeatTimeout the instance's heartbeat
    // expires. Expire it manually.
    let l1_id = l1.instance_id().to_string();
    cas_typed::<Desc, _>(kv.as_ref(), RING_KEY, move |current| {
        let mut desc = current.cloned().unwrap_or_default();
        if let Some(instance) = desc.ingesters.get_mut(&l1_id) {
            let heartbeat_timeout = cfg1
                .common
                .heartbeat_timeout
                .as_std()
                .unwrap_or(Duration::ZERO);
            instance.timestamp = unix_seconds(
                SystemTime::now()
                    - heartbeat_timeout * (cfg1.auto_forget_unhealthy_periods as u32 + 1),
            );
        }
        Ok(Some((desc, true)))
    })
    .await
    .expect("expire heartbeat");

    // Once the previous leader has been removed from the ring, instance-2 should
    // become the new leader.
    poll_until(Duration::from_secs(5), || i2.is_leader().unwrap_or(false)).await;

    stop_and_await_terminated(ctx, i2.service().as_ref())
        .await
        .expect("stop i2");
}

async fn poll_until(timeout: Duration, mut condition: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if condition() {
            return;
        }
        if tokio::time::Instant::now() >= deadline {
            panic!("condition not met within {timeout:?}");
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[allow(dead_code)]
fn _assert_instance_desc_fields(i: &InstanceDesc) -> i32 {
    i.state
}
