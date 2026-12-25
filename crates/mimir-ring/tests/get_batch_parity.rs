//! `Ring::get_batch` / `DoBatchRing::get_replication_sets` must resolve exactly what per-key
//! `Ring::get` resolves (dskit `Ring.Get`, `ring/ring.go`): same instances in the same order, same
//! `max_errors`, same errors and messages, for both replication strategies, zone awareness on and
//! off, extending states and unhealthy instances.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_proto::ringpb::{Desc, InstanceState};
use mimir_ring::prng::GoRand;
use mimir_ring::ring::batch::{BatchReplicationSets, DoBatchRing};
use mimir_ring::ring::model::DescExt;
use mimir_ring::ring::replication_strategy::{
    DefaultReplicationStrategy, IgnoreUnhealthyInstancesReplicationStrategy, Operation,
    ReplicationStrategy, READ, WRITE, WRITE_NO_EXTEND,
};
use mimir_ring::ring::{Ring, RingSettings};
use mimir_ring::token_gen::{RandomTokenGenerator, TokenGenerator};

fn settings(rf: usize, za: bool) -> RingSettings {
    RingSettings {
        heartbeat_timeout: Duration::from_secs(60),
        replication_factor: rf,
        zone_awareness_enabled: za,
        excluded_zones: Vec::new(),
        subring_cache_disabled: false,
    }
}

/// `(id, addr, zone, state, heartbeat age in seconds)`; age > 60 makes the instance unhealthy.
type Def = (&'static str, &'static str, &'static str, InstanceState, u64);

fn ring(defs: &[Def], rf: usize, za: bool, strategy: Arc<dyn ReplicationStrategy>) -> Arc<Ring> {
    let gen = RandomTokenGenerator::with_seed(42);
    let mut desc = Desc::default();
    let mut prev = Vec::new();
    let now = SystemTime::now();
    for &(id, addr, zone, state, age) in defs {
        let toks = gen.generate_tokens(64, &prev);
        prev.extend_from_slice(&toks);
        desc.add_ingester(
            id,
            addr,
            zone,
            toks,
            state,
            Some(now - Duration::from_secs(age)),
            false,
            None,
            HashMap::new(),
        );
    }
    let ring = Ring::new_for_testing(settings(rf, za), strategy);
    ring.set_ring_state_from_desc(desc, false, false, false);
    ring
}

fn assert_parity(ring: &Ring, op: Operation, keys: &[u32], what: &str) {
    let now = SystemTime::now();
    // Per key, so errors are compared key by key (the batch stops at the first error).
    for &key in keys {
        let want = ring.get_at(key, op, 0, now);
        let mut sets = BatchReplicationSets::default();
        let got = ring.get_batch_at(&[key], op, now, &mut sets);
        match (want, got) {
            (Ok(want), Ok(())) => {
                let instances: Vec<_> = sets
                    .key_replicas(0)
                    .iter()
                    .map(|&s| sets.instances[s as usize].clone())
                    .collect();
                let addrs: Vec<&str> = instances.iter().map(|d| d.addr.as_str()).collect();
                let want_addrs: Vec<&str> =
                    want.instances.iter().map(|d| d.addr.as_str()).collect();
                assert_eq!(addrs, want_addrs, "{what} key={key}");
                // Instances sharing an address collapse to the first descriptor seen, exactly as
                // DoBatch groups them (by addr); otherwise the descriptors are identical.
                let mut unique = want_addrs.clone();
                unique.sort_unstable();
                unique.dedup();
                if unique.len() == want_addrs.len() {
                    assert_eq!(instances, want.instances, "{what} key={key}");
                }
                assert_eq!(
                    sets.max_errors[0] as usize, want.max_errors,
                    "{what} key={key}"
                );
            }
            (Err(want), Err(got)) => {
                assert_eq!(got.to_string(), want.to_string(), "{what} key={key}")
            }
            (want, got) => panic!("{what} key={key}: get={want:?} get_batch={got:?}"),
        }
    }
    // Whole batch at once: slots map back to the per-key sets, and the default trait
    // implementation (per-key `get`) agrees with the `Ring` override.
    let mut batch = BatchReplicationSets::default();
    let mut fallback = BatchReplicationSets::default();
    let r1 = ring.get_batch_at(keys, op, now, &mut batch);
    let r2 = keys.iter().try_for_each(|&k| {
        let rs = ring.get_at(k, op, 0, now)?;
        for d in &rs.instances {
            let s = fallback.intern(d);
            fallback.replicas.push(s);
        }
        fallback.end_key(rs.max_errors);
        Ok::<(), mimir_ring::ring::RingError>(())
    });
    assert_eq!(r1.is_ok(), r2.is_ok(), "{what}");
    assert_eq!(batch.len(), fallback.len(), "{what}");
    for k in 0..batch.len() {
        let a: Vec<&str> = batch
            .key_replicas(k)
            .iter()
            .map(|&s| batch.instances[s as usize].addr.as_str())
            .collect();
        let b: Vec<&str> = fallback
            .key_replicas(k)
            .iter()
            .map(|&s| fallback.instances[s as usize].addr.as_str())
            .collect();
        assert_eq!(a, b, "{what} batch key {k}");
        assert_eq!(
            batch.max_errors[k], fallback.max_errors[k],
            "{what} batch key {k}"
        );
    }
    // Each distinct replica is materialized once.
    let mut addrs: Vec<&str> = batch.instances.iter().map(|d| d.addr.as_str()).collect();
    addrs.sort_unstable();
    addrs.dedup();
    assert_eq!(addrs.len(), batch.instances.len(), "{what}");
}

const A: InstanceState = InstanceState::Active;

fn scenarios() -> Vec<(&'static str, Vec<Def>)> {
    vec![
        (
            "three-zones",
            vec![
                ("ing-a", "10.0.0.1:9095", "zone-a", A, 0),
                ("ing-b", "10.0.0.2:9095", "zone-b", A, 0),
                ("ing-c", "10.0.0.3:9095", "zone-c", A, 0),
            ],
        ),
        (
            "six-mixed-states",
            vec![
                ("i1", "10.0.1.1:9095", "zone-a", A, 0),
                ("i2", "10.0.1.2:9095", "zone-a", InstanceState::Joining, 0),
                ("i3", "10.0.1.3:9095", "zone-b", A, 0),
                ("i4", "10.0.1.4:9095", "zone-b", InstanceState::Leaving, 0),
                ("i5", "10.0.1.5:9095", "zone-c", A, 0),
                ("i6", "10.0.1.6:9095", "zone-c", A, 0),
            ],
        ),
        (
            "one-unhealthy",
            vec![
                ("u1", "10.0.2.1:9095", "zone-a", A, 0),
                ("u2", "10.0.2.2:9095", "zone-b", A, 600),
                ("u3", "10.0.2.3:9095", "zone-c", A, 0),
                ("u4", "10.0.2.4:9095", "zone-a", A, 0),
            ],
        ),
        (
            "two-unhealthy",
            vec![
                ("x1", "10.0.3.1:9095", "zone-a", A, 600),
                ("x2", "10.0.3.2:9095", "zone-b", A, 600),
                ("x3", "10.0.3.3:9095", "zone-c", A, 0),
            ],
        ),
        (
            "shared-addr",
            vec![
                ("s1", "10.0.4.1:9095", "zone-a", A, 0),
                ("s2", "10.0.4.1:9095", "zone-b", A, 0),
                ("s3", "10.0.4.3:9095", "zone-c", A, 0),
                ("s4", "10.0.4.4:9095", "zone-a", A, 0),
            ],
        ),
    ]
}

#[test]
fn get_batch_matches_get() {
    let mut rng = GoRand::new(7);
    let keys: Vec<u32> = (0..2_000).map(|_| rng.uint32()).collect();
    let strategies: [(&str, Arc<dyn ReplicationStrategy>); 2] = [
        ("default", Arc::new(DefaultReplicationStrategy)),
        (
            "ignore-unhealthy",
            Arc::new(IgnoreUnhealthyInstancesReplicationStrategy),
        ),
    ];
    for (name, defs) in scenarios() {
        for (sname, strategy) in &strategies {
            for rf in [1usize, 2, 3] {
                for za in [false, true] {
                    let r = ring(&defs, rf, za, Arc::clone(strategy));
                    for (oname, op) in [
                        ("write", WRITE),
                        ("write-no-extend", WRITE_NO_EXTEND),
                        ("read", READ),
                    ] {
                        assert_parity(
                            &r,
                            op,
                            &keys,
                            &format!("{name}/{sname}/rf={rf}/za={za}/{oname}"),
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn get_replication_sets_dispatches_to_get_batch_for_ring() {
    let defs = &scenarios()[1].1;
    let r = ring(defs, 3, true, Arc::new(DefaultReplicationStrategy));
    let keys: Vec<u32> = (0..500u32).map(|i| i.wrapping_mul(2_654_435_761)).collect();
    let mut via_trait = BatchReplicationSets::default();
    DoBatchRing::get_replication_sets(r.as_ref(), &keys, WRITE, &mut via_trait).unwrap();
    assert_eq!(via_trait.len(), keys.len());
    for (k, &key) in keys.iter().enumerate() {
        let want = r.get(key, WRITE).unwrap();
        let got: Vec<&str> = via_trait
            .key_replicas(k)
            .iter()
            .map(|&s| via_trait.instances[s as usize].addr.as_str())
            .collect();
        let want_addrs: Vec<&str> = want.instances.iter().map(|d| d.addr.as_str()).collect();
        assert_eq!(got, want_addrs);
    }
}
