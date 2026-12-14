//! Ported from github.com/grafana/mimir/pkg/ruler/ruler_sync_queue_test.go and
//! tenant_federation_test.go.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_proto::rulespb::RuleGroupDesc;
use crate::manager::{DefaultMultiTenantManager, RuleGroupsByUser};
use crate::query::NoopRuleQueryStats;
use crate::query_utils::ruler_sync_queue::{
    RulerSyncQueue, RulerSyncQueueProcessor, ServiceState,
};
use crate::test_support::{ScriptedQueryable, TestLimits};
use crate::Config;

// Upstream: pkg/ruler/ruler_sync_queue_test.go::TestRulerSyncQueue_EnqueueAndPoll
#[test]
fn test_ruler_sync_queue_enqueue_and_poll() {
    let queue = RulerSyncQueue::new(Duration::from_millis(5));
    queue.enqueue(&["user-1".into(), "user-2".into(), "user-3".into()]);
    queue.enqueue(&["user-2".into(), "user-1".into()]);
    assert_eq!(queue.poll_interval(), Duration::from_millis(5));
    assert_eq!(queue.state(), ServiceState::New);
    assert!(queue.start().is_ok());
    let mut users = queue.poll_timeout(Duration::from_secs(1)).unwrap();
    users.sort();
    assert_eq!(users, vec!["user-1", "user-2", "user-3"]);
    assert!(queue.is_running());
    assert!(queue.stop().is_ok());
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while queue.state() != ServiceState::Terminated {
        assert!(
            std::time::Instant::now() < deadline,
            "queue stuck in {:?} after stop",
            queue.state()
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(!queue.is_running());
}

// Upstream: pkg/ruler/ruler_sync_queue_test.go::TestRulerSyncQueue_ShouldNotNotifyChannelMoreFrequentlyThanPollFrequency
#[test]
fn test_ruler_sync_queue_should_not_notify_channel_more_frequently_than_poll_frequency() {
    let queue = RulerSyncQueue::new(Duration::from_millis(20));
    queue.start().unwrap();
    queue.enqueue(&["user-1".into()]);
    let first = queue.poll_timeout(Duration::from_secs(1));
    assert_eq!(first.unwrap(), vec!["user-1"]);
    let start = std::time::Instant::now();
    assert!(queue.poll_timeout(Duration::from_millis(5)).is_none());
    assert!(start.elapsed() < Duration::from_millis(500));
    queue.stop().unwrap();
}

// Upstream: pkg/ruler/ruler_sync_queue_test.go::TestRulerSyncQueue_Concurrency
#[test]
fn test_ruler_sync_queue_concurrency() {
    let queue = Arc::new(RulerSyncQueue::new(Duration::from_millis(2)));
    queue.start().unwrap();
    let mut workers = Vec::new();
    for _ in 0..4 {
        let queue = queue.clone();
        workers.push(std::thread::spawn(move || {
            for _ in 0..20 {
                queue.enqueue(&["input".into()]);
                std::thread::sleep(Duration::from_millis(1));
            }
        }));
    }
    for _ in 0..4 {
        let queue = queue.clone();
        workers.push(std::thread::spawn(move || {
            for _ in 0..20 {
                if let Some(values) = queue.poll_timeout(Duration::from_millis(20)) {
                    assert!(values.iter().all(|value| value == "input"));
                }
            }
        }));
    }
    for worker in workers {
        worker.join().unwrap();
    }
    queue.stop().unwrap();
}

// Upstream: pkg/ruler/ruler_sync_queue_test.go::TestRulerSyncQueueProcessor
#[test]
fn test_ruler_sync_queue_processor() {
    let queue = Arc::new(RulerSyncQueue::new(Duration::from_millis(5)));
    let calls = Arc::new(Mutex::new(Vec::<Vec<String>>::new()));
    let recorded = calls.clone();
    let processor = RulerSyncQueueProcessor::new(queue.clone(), move |mut users| {
        users.sort();
        recorded.lock().unwrap().push(users);
    });
    queue.start().unwrap();
    processor.start().unwrap();
    queue.enqueue(&["user-2".into(), "user-1".into()]);
    let deadline = std::time::Instant::now() + Duration::from_secs(1);
    loop {
        if !calls.lock().unwrap().is_empty() {
            break;
        }
        assert!(std::time::Instant::now() < deadline, "processor did not receive users");
        std::thread::sleep(Duration::from_millis(2));
    }
    assert_eq!(calls.lock().unwrap()[0], vec!["user-1", "user-2"]);
    processor.stop().unwrap();
    queue.stop().unwrap();
}

fn manager(rule_path: String, federation_enabled: bool) -> DefaultMultiTenantManager {
    let mut cfg = Config {
        rule_path,
        ..Config::default()
    };
    cfg.tenant_federation.enabled = federation_enabled;
    DefaultMultiTenantManager::new(
        cfg,
        Arc::new(TestLimits::new()),
        Arc::new(ScriptedQueryable::new(Vec::new())),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    )
}

fn group(name: &str, source_tenants: Vec<String>) -> RuleGroupDesc {
    RuleGroupDesc {
        user: "tenant-1".into(),
        namespace: "ns".into(),
        name: name.into(),
        source_tenants,
        ..Default::default()
    }
}

// Upstream: pkg/ruler/tenant_federation_test.go::TestRuler_TenantFederationFlag
#[test]
fn test_ruler_tenant_federation_flag() {
    let regular = group("non-federated", Vec::new());
    let federated_one = group("federated-1", vec!["tenant-2".into()]);
    let federated_many = group(
        "federated-2",
        vec!["tenant-2".into(), "tenant-3".into()],
    );
    for (enabled, groups, expected) in [
        (false, vec![federated_one.clone(), federated_many.clone()], Vec::<&str>::new()),
        (false, vec![federated_one.clone(), regular.clone()], vec!["non-federated"]),
        (true, vec![federated_one.clone(), federated_many.clone()], vec!["federated-1", "federated-2"]),
        (true, vec![regular.clone(), federated_one.clone(), federated_many.clone()], vec!["non-federated", "federated-1", "federated-2"]),
    ] {
        let path = std::env::temp_dir()
            .join(format!("ruler-federation-{}", uuid::Uuid::new_v4()))
            .to_string_lossy()
            .into_owned();
        let manager = manager(path, enabled);
        let mut groups = groups;
        for group in &mut groups {
            group.namespace = format!("ns-{}", group.name);
        }
        let mut configs = RuleGroupsByUser::new();
        configs.insert("tenant-1".into(), groups);
        manager.sync_full_rule_groups(&configs);
        manager.start();
        let mut actual: Vec<String> = manager
            .get_rules("tenant-1")
            .into_iter()
            .map(|group| group.name)
            .collect();
        actual.sort();
        let mut expected: Vec<String> = expected.into_iter().map(str::to_string).collect();
        expected.sort();
        assert_eq!(actual, expected);
        manager.stop();
    }
    let _ = HashMap::<String, RuleGroupDesc>::new();
}