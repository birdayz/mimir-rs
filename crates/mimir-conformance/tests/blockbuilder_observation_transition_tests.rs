//! Observation-mode transition behaviour of the block-builder scheduler against a kfake broker.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use mimir_blockbuilder::scheduler::{job_id_for_spec, ObservationState};
use mimir_blockbuilder::schedulerpb::{
    BlockBuilderSchedulerServer, JobKey, JobSpec, UpdateJobRequest,
};
use mimir_common::services::ServiceContext;

fn spec() -> JobSpec {
    JobSpec {
        topic: "ingest".into(),
        partition: 0,
        start_offset: 0,
        end_offset: 5,
        offset_ranges: HashMap::new(),
    }
}

fn observed_key() -> JobKey {
    JobKey {
        id: job_id_for_spec(false, &spec()),
        epoch: 3,
    }
}

fn configure(sched: &mimir_blockbuilder::scheduler::BlockBuilderScheduler) {
    let mut cfg = sched.cfg.write().unwrap();
    cfg.max_jobs_per_partition = 0;
    cfg.max_scan_age = mimir_config::GoDuration::from_hours(24);
    cfg.lookback_on_no_commit = mimir_config::GoDuration::from_hours(24);
}

async fn produce_records(client: &Arc<mimir_storage::ingest::KafkaClient>, n: usize) {
    let record_time = chrono::Utc::now() - chrono::Duration::hours(2);
    for _ in 0..n {
        produce_async(client, "ingest", 0, record_time.timestamp_millis(), b"v").await;
    }
}

async fn gated_proxy(upstream: String, gate: tokio::sync::watch::Receiver<bool>) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        loop {
            let Ok((mut inbound, _)) = listener.accept().await else {
                return;
            };
            let upstream = upstream.clone();
            let mut gate = gate.clone();
            tokio::spawn(async move {
                if gate.wait_for(|open| *open).await.is_err() {
                    return;
                }
                let Ok(mut outbound) = tokio::net::TcpStream::connect(&upstream).await else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
            });
        }
    });
    addr
}

#[test]
fn test_failed_transition_rolls_back_queue_and_partition_state_so_retry_keeps_imported_job() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    configure(&sched);
    set_admin_client(&sched, broker.broker_addr());
    mimir_common::block_on_for_tests(async {
        produce_records(&sched.admin_client(0).unwrap(), 10).await;
        let key = observed_key();
        sched.update_job(key.clone(), "w0", false, spec()).unwrap();

        set_admin_client(&sched, "127.0.0.1:1");
        let err = sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap_err();
        assert!(err.contains("init consumption offsets"), "{err}");
        assert_eq!(*sched.observation_state.lock(), ObservationState::Observing);
        assert!(sched.jobs_queue().is_none());
        assert!(sched.get_partition_state("ingest", 0).planned_empty(0));
        assert_eq!(sched.observations.lock().len(), 1);

        set_admin_client(&sched, broker.broker_addr());
        sched
            .complete_observation_mode(&ServiceContext::background())
            .await
            .unwrap();
        let queue = sched.jobs_queue().unwrap();
        let imported = queue.job(&key.id).expect("the observed job must be imported");
        assert_eq!(imported.assignee, "w0");
        assert_eq!(sched.get_partition_state("ingest", 0).planned_offset(0), 5);

        tokio::time::sleep(Duration::from_millis(20)).await;
        sched.update_job(key.clone(), "w0", false, spec()).unwrap();
        assert!(queue.job(&key.id).unwrap().lease_expiry > imported.lease_expiry);
    });
}

#[test]
fn test_worker_update_job_rpc_waits_for_transition_then_renews_lease() {
    let broker = SpawnedKfakeBroker::spawn(&kfake_request(1, vec![]));
    let (sched, _reg) = new_test_scheduler(broker.broker_addr());
    configure(&sched);
    set_admin_client(&sched, broker.broker_addr());
    mimir_common::block_on_for_tests(async {
        produce_records(&sched.admin_client(0).unwrap(), 10).await;
        let key = observed_key();
        sched.update_job(key.clone(), "w0", false, spec()).unwrap();

        let (open_gate, gate) = tokio::sync::watch::channel(false);
        let proxy = gated_proxy(broker.broker_addr().to_string(), gate).await;
        set_admin_client(&sched, &proxy);

        let transition = {
            let sched = sched.clone();
            tokio::spawn(async move {
                sched
                    .complete_observation_mode(&ServiceContext::background())
                    .await
            })
        };
        let started = std::time::Instant::now();
        while *sched.observation_state.lock() != ObservationState::Transitioning
            || sched
                .jobs_queue()
                .is_none_or(|queue| queue.job(&key.id).is_none())
        {
            assert!(started.elapsed() < Duration::from_secs(10));
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let queue = sched.jobs_queue().unwrap();
        let imported_lease = queue.job(&key.id).unwrap().lease_expiry;

        let rpc = {
            let sched = sched.clone();
            let request = tonic::Request::new(UpdateJobRequest {
                key: Some(key.clone()),
                worker_id: "w0".into(),
                spec: Some(spec()),
                complete: false,
            });
            tokio::spawn(async move {
                BlockBuilderSchedulerServer::update_job(sched.as_ref(), request).await
            })
        };
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!rpc.is_finished(), "the worker RPC must wait out the transition");
        assert!(!transition.is_finished());

        open_gate.send(true).unwrap();
        tokio::time::timeout(Duration::from_secs(30), transition)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), rpc)
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        assert_eq!(*sched.observation_state.lock(), ObservationState::Complete);
        assert!(sched.observations.lock().is_empty());
        assert!(queue.job(&key.id).unwrap().lease_expiry > imported_lease);
    });
}
