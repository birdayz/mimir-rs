//! Ported from github.com/grafana/mimir/pkg/distributor/query.go
//! (`getIngesterReplicationSetsForQuery`, ingest storage enabled, compartments disabled) and
//! github.com/grafana/dskit/ring/partition_instance_ring.go (`"partition %d: %w"`).

#![allow(dead_code, unused_imports, unused_variables)]

include!("../src/query_test_support.rs");

fn single_partition_distributor(owner_state: InstanceState) -> DistributorQuery {
    let owner = instance("ingester-zone-a-0", "zone-a", owner_state, vec![1000]);
    let desc = partition_ring_with(
        vec![(0, PartitionState::PartitionActive, 0)],
        vec![("ingester-zone-a-0", 0)],
    );
    let heartbeat_timeout = Duration::from_secs(60);
    let ring: Arc<dyn QueryPartitionRing> =
        Arc::new(mimir_distributor::query::MimirPartitionRing::new(
            PartitionInstanceRing::new(
                Arc::new(StaticPartitionRingReader::new(
                    PartitionRing::new(desc).expect("partition ring"),
                )),
                test_ring(vec![owner], 1),
                heartbeat_timeout,
            ),
            heartbeat_timeout,
        ));
    DistributorQuery::new(
        QueryConfig {
            ingest_storage_enabled: true,
            ..Default::default()
        },
        Arc::new(Limits::default()),
        Arc::new(TestRing {
            replication_sets: vec![ReplicationSet::default()],
            replication_factor: 1,
            instances: 0,
            shard_size: 0,
            lookback: Duration::ZERO,
        }),
        Arc::new(Pool {
            ingesters: HashMap::new(),
        }),
    )
    .with_partition_rings(Arc::new(StaticPartitionRings::new(vec![ring])))
}

// Regression: with read compartments disabled, Go returns the partition ring error unwrapped
// ("partition 0: too many unhealthy instances in the ring"); the "read compartment N: " prefix
// is only added on the compartments path. A mixed Go + Rust soak showed the Rust querier
// returning "read compartment 0: partition 1: ..." where the Go querier returned "partition 1: ...".
#[test]
fn unhealthy_partition_error_has_no_compartment_prefix_when_compartments_disabled() {
    let d = single_partition_distributor(InstanceState::Leaving);
    let err = d
        .get_ingester_replication_sets_for_query("user", &[])
        .expect_err("expected unhealthy partition error");
    assert_eq!(
        err.to_string(),
        "partition 0: too many unhealthy instances in the ring"
    );
    assert!(err.is_too_many_unhealthy(), "got: {err}");

    let healthy = single_partition_distributor(InstanceState::Active);
    let sets = healthy
        .get_ingester_replication_sets_for_query("user", &[])
        .expect("healthy partition");
    assert_eq!(sets.len(), 1);
    assert_eq!(sets[0].partition_id, 0);
}
