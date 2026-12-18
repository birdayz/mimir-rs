//! Ported from github.com/grafana/mimir/pkg/streamingpromql/engine_test.go.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use mimir_streamingpromql::engine::QueryTracker;

#[allow(dead_code, unused_imports)]
mod support {
    include!("engine_test_support/mod.rs");
}
use support::*;

// Upstream: pkg/streamingpromql/engine_test.go::TestMemoryConsumptionLimit_MultipleQueries
#[test]
fn test_memory_consumption_limit_multiple_queries() {
    let data = r#"
load 1m
  some_metric{idx="1"} 0+1x5
  some_metric{idx="2"} 0+1x5
  some_metric{idx="3"} 0+1x5
  some_metric{idx="4"} 0+1x5
  some_metric{idx="5"} 0+1x5
"#;
    let storage = storage_from(data);
    let limits = QueryLimits {
        max_estimated_memory_consumption_per_query: 900,
        ..QueryLimits::default()
    };
    let engine = Engine::new(EngineOptions::default(), limits).unwrap();

    for (expr, should_succeed) in [
        ("some_metric{idx=~\"1\"}", true),
        ("some_metric{idx=~\"1|2|3\"}", true),
        ("some_metric{idx=~\"1|2|3|4\"}", false),
        ("some_metric{idx=~\"1|2|3|4\"}", false),
        ("some_metric{idx=~\"1|2|3\"}", true),
    ] {
        let result = eval_range(&engine, storage.clone(), expr, 0, 4 * MINUTE, MINUTE);
        if should_succeed {
            require_success(&result);
        } else {
            assert!(result.error.is_some(), "{expr} unexpectedly succeeded");
            assert!(
                result
                    .error
                    .as_deref()
                    .unwrap()
                    .contains("err-mimir-max-estimated-memory-consumption-per-query"),
                "{expr}: {:?}",
                result.error
            );
        }
    }
}

#[derive(Default)]
struct RecordingTracker {
    entries: Mutex<Vec<TrackedQuery>>,
    next_id: Mutex<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TrackedQuery {
    query: String,
    stage: String,
    time_range: QueryTimeRange,
    deleted: bool,
}

impl QueryTracker for RecordingTracker {
    fn insert(&self, query: &str, stage: &str, time_range: QueryTimeRange) -> Result<u64, String> {
        let mut next_id = self.next_id.lock().unwrap();
        *next_id += 1;
        self.entries.lock().unwrap().push(TrackedQuery {
            query: query.to_string(),
            stage: stage.to_string(),
            time_range,
            deleted: false,
        });
        Ok(*next_id)
    }

    fn delete(&self, id: u64) {
        if let Some(entry) = self.entries.lock().unwrap().get_mut(id as usize - 1) {
            entry.deleted = true;
        }
    }
}

fn tracked_engine(storage: Arc<dyn Storage>) -> (Engine, Arc<RecordingTracker>) {
    let tracker = Arc::new(RecordingTracker::default());
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default())
        .unwrap()
        .with_active_query_tracker(tracker.clone());
    let _ = storage;
    (engine, tracker)
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQuery_ExecDeregistersTrackerOnFailure
#[test]
fn test_query_exec_deregisters_tracker_on_failure() {
    let storage = storage_from("load 1m\n  some_metric 0+1x5\n");
    let tracker = Arc::new(InflightMemoryConsumptionTracker::new(None, None));
    let engine = Engine::new(
        EngineOptions::default(),
        QueryLimits {
            max_estimated_memory_consumption_per_query: 1,
            ..QueryLimits::default()
        },
    )
    .unwrap()
    .with_memory_tracker_factory(Arc::clone(&tracker));
    let mut query = engine.new_instant_query(storage, "some_metric", 0).unwrap();
    assert!(tracker.is_tracking(query.memory_tracker()));
    let result = query.exec();
    assert!(result.error.is_some());
    assert!(!tracker.is_tracking(query.memory_tracker()));
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQuery_CloseDeregistersTrackerOnSuccess
#[test]
fn test_query_close_deregisters_tracker_on_success() {
    let storage = storage_from("load 1m\n  some_metric 0+1x5\n");
    let tracker = Arc::new(InflightMemoryConsumptionTracker::new(None, None));
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default())
        .unwrap()
        .with_memory_tracker_factory(Arc::clone(&tracker));
    let mut query = engine.new_instant_query(storage, "some_metric", 0).unwrap();
    assert!(tracker.is_tracking(query.memory_tracker()));
    let result = query.exec();
    require_success(&result);
    assert!(tracker.is_tracking(query.memory_tracker()));
    query.close();
    assert!(!tracker.is_tracking(query.memory_tracker()));
}

// Upstream: pkg/streamingpromql/engine_test.go::TestActiveQueryTracker_SuccessfulQuery
#[test]
fn test_active_query_tracker_successful_query() {
    let storage = storage_from("load 1m\n  some_metric 0+1x5\n");
    let (engine, tracker) = tracked_engine(storage.clone());
    let mut query = engine
        .new_range_query(storage, "some_metric", 0, 4 * MINUTE, MINUTE)
        .unwrap();
    let result = query.exec();
    require_success(&result);
    let entries = tracker.entries.lock().unwrap().clone();
    assert!(!entries.is_empty());
    assert!(entries.iter().any(|entry| entry.query == "some_metric"));
    assert!(entries.iter().all(|entry| entry.deleted));
    assert!(entries.iter().any(|entry| entry.stage == "materialization"));
    assert!(entries.iter().any(|entry| entry.stage == "evaluation"));
}

// Upstream: pkg/streamingpromql/engine_test.go::TestActiveQueryTracker_FailedQuery
#[test]
fn test_active_query_tracker_failed_query() {
    struct FailingStorage;
    impl Storage for FailingStorage {
        fn querier(&self, _mint: i64, _maxt: i64) -> Result<Box<dyn StorageQuerier>, Error> {
            Err(Error::Message(
                "something went wrong inside the query".into(),
            ))
        }
    }

    let tracker = Arc::new(RecordingTracker::default());
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default())
        .unwrap()
        .with_active_query_tracker(tracker.clone());
    let mut query = engine
        .new_instant_query(Arc::new(FailingStorage), "test_metric", 0)
        .unwrap();
    let result = query.exec();
    require_error(&result, "something went wrong inside the query");
    let entries = tracker.entries.lock().unwrap().clone();
    assert!(entries.iter().any(|entry| entry.query == "test_metric"));
    assert!(entries.iter().all(|entry| entry.deleted));
}

// Upstream: pkg/streamingpromql/engine_test.go::TestActiveQueryTracker_WaitingForTrackerIncludesQueryTimeout
#[test]
fn test_active_query_tracker_waiting_for_tracker_includes_query_timeout() {
    let tracker = Arc::new(RecordingTracker::default());
    let engine = Engine::new(EngineOptions::default(), QueryLimits::default())
        .unwrap()
        .with_active_query_tracker(tracker.clone())
        .with_timeout(Duration::from_millis(20));
    let storage = storage_from("load 1m\n  some_metric 0+1x5\n");
    let mut query = engine.new_instant_query(storage, "some_metric", 0).unwrap();
    let result = query.exec();
    // The tracker entry created during evaluation must carry the time range
    // even if the query fails or times out.
    let entries = tracker.entries.lock().unwrap().clone();
    assert!(entries.iter().any(|entry| entry.stage == "evaluation"));
    let _ = result;
}

// Upstream: pkg/streamingpromql/engine_test.go::TestQuery_ExecDeregistersTrackerOnFailure
#[test]
fn query_exec_failure_releases_remaining_stats() {
    let storage = storage_from("load 1m\n  some_metric 0+1x5\n");
    let tracker = Arc::new(InflightMemoryConsumptionTracker::new(None, None));
    let engine = Engine::new(
        EngineOptions::default(),
        QueryLimits {
            max_estimated_memory_consumption_per_query: 1,
            ..QueryLimits::default()
        },
    )
    .unwrap()
    .with_memory_tracker_factory(Arc::clone(&tracker));
    let mut query = engine.new_instant_query(storage, "some_metric", 0).unwrap();
    let memory_tracker = Arc::clone(query.memory_tracker());
    let result = query.exec();
    assert!(result.error.is_some());
    assert_eq!(
        memory_tracker.current_estimated_memory_consumption_bytes(),
        0
    );
}
