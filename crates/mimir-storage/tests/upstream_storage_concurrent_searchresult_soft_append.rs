//! Upstream tests for pkg/storage/concurrent_searchresult.go and soft_append_error_processor.go.

use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use mimir_proto::compat::LabelAdapter;
use mimir_storage::concurrent_searchresult::ConcurrentSearchResultSet;
use mimir_storage::lazyquery::{Annotations, SearchResult, SearchResultSet, StorageError};
use mimir_storage::soft_append_error_processor::{AppendError, SoftAppendErrorProcessor};
use mimir_tsdb::chunkenc::{HistogramErrorKind, HistogramValidationError};

struct StaticResultSet {
    results: Vec<SearchResult>,
    idx: Mutex<usize>,
    closed: Arc<Mutex<bool>>,
    warnings: Annotations,
    err: Option<StorageError>,
}

impl StaticResultSet {
    fn new(results: Vec<SearchResult>) -> Self {
        Self {
            results,
            idx: Mutex::new(0),
            closed: Arc::new(Mutex::new(false)),
            warnings: Annotations::new(),
            err: None,
        }
    }
}

impl SearchResultSet for StaticResultSet {
    fn next(&self) -> bool {
        let mut idx = self.idx.lock().unwrap();
        if *idx >= self.results.len() {
            return false;
        }
        *idx += 1;
        true
    }

    fn at(&self) -> SearchResult {
        let idx = *self.idx.lock().unwrap();
        self.results[idx - 1].clone()
    }

    fn warnings(&self) -> Annotations {
        self.warnings.clone()
    }

    fn err(&self) -> Option<StorageError> {
        self.err.clone()
    }

    fn close(&self) -> Result<(), StorageError> {
        *self.closed.lock().unwrap() = true;
        Ok(())
    }
}

fn result(value: &str, score: f64) -> SearchResult {
    SearchResult {
        value: value.to_string(),
        score,
        metadata: None,
    }
}

fn warnings_text(w: &Annotations) -> Vec<String> {
    w.iter().map(str::to_string).collect()
}

// Upstream: pkg/storage/concurrent_searchresult_test.go::TestConcurrentSearchResultSet_ForwardsInOrder
#[test]
fn test_concurrent_search_result_set_forwards_in_order() {
    let src = StaticResultSet::new(vec![result("a", 1.0), result("b", 0.9), result("c", 0.5)]);
    let set = ConcurrentSearchResultSet::new(Box::new(src), 4);
    let mut got = Vec::new();
    while set.next() {
        got.push(set.at());
    }
    assert_eq!(set.err(), None);
    assert_eq!(
        got,
        vec![result("a", 1.0), result("b", 0.9), result("c", 0.5)]
    );
    assert!(set.close().is_ok());
}

// Upstream: pkg/storage/concurrent_searchresult_test.go::TestConcurrentSearchResultSet_ClosesChild
#[test]
fn test_concurrent_search_result_set_closes_child() {
    let src = StaticResultSet::new(vec![result("x", 1.0)]);
    let closed = Arc::clone(&src.closed);
    let set = ConcurrentSearchResultSet::new(Box::new(src), 4);
    while set.next() {}
    assert!(set.close().is_ok());
    assert!(*closed.lock().unwrap());
}

// Upstream: pkg/storage/concurrent_searchresult_test.go::TestConcurrentSearchResultSet_CancellationUnblocks
#[test]
fn test_concurrent_search_result_set_cancellation_unblocks() {
    let src = StaticResultSet::new(vec![result("x", 1.0); 1000]);
    let set = Arc::new(ConcurrentSearchResultSet::new(Box::new(src), 4));
    let reader = Arc::clone(&set);
    let done = std::thread::spawn(move || while reader.next() {});
    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if done.is_finished() {
            break;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(done.is_finished(), "next did not unblock within 2s");
    let _ = done.join();
    assert!(set.close().is_ok());
}

// Upstream: pkg/storage/concurrent_searchresult_test.go::TestConcurrentSearchResultSet_PropagatesError
#[test]
fn test_concurrent_search_result_set_propagates_error() {
    let mut src = StaticResultSet::new(vec![]);
    src.err = Some(StorageError::msg("boom"));
    let set = ConcurrentSearchResultSet::new(Box::new(src), 4);
    while set.next() {}
    assert_eq!(set.err().map(|e| e.to_string()).as_deref(), Some("boom"));
    assert!(set.close().is_ok());
}

// Upstream: pkg/storage/concurrent_searchresult_test.go::TestConcurrentSearchResultSet_PropagatesWarnings
#[test]
fn test_concurrent_search_result_set_propagates_warnings() {
    let mut src = StaticResultSet::new(vec![result("a", 1.0)]);
    src.warnings = Annotations::from("child-warn");
    let set = ConcurrentSearchResultSet::new(Box::new(src), 4);
    while set.next() {}
    assert_eq!(set.err(), None);
    assert_eq!(warnings_text(&set.warnings()), vec!["child-warn"]);
    assert!(set.close().is_ok());
}

// Upstream: pkg/storage/concurrent_searchresult_test.go::TestConcurrentSearchResultSet_CloseIsIdempotent
#[test]
fn test_concurrent_search_result_set_close_is_idempotent() {
    let src = StaticResultSet::new(vec![result("x", 1.0)]);
    let set = ConcurrentSearchResultSet::new(Box::new(src), 4);
    while set.next() {}
    assert!(set.close().is_ok());
    assert!(set.close().is_ok());
}

// Upstream: pkg/storage/concurrent_searchresult_test.go::TestConcurrentSearchResultSet_PreservesWarningsAcrossEarlyClose
#[test]
fn test_concurrent_search_result_set_preserves_warnings_across_early_close() {
    let mut src = StaticResultSet::new(vec![result("a", 0.0), result("b", 0.0)]);
    src.warnings = Annotations::from("child-warn");
    let set = ConcurrentSearchResultSet::new(Box::new(src), 1);
    std::thread::sleep(Duration::from_millis(100));
    assert!(set.close().is_ok());
    assert_eq!(warnings_text(&set.warnings()), vec!["child-warn"]);
}

struct BlockingResultSet {
    state: Mutex<bool>,
    cv: Condvar,
    closed: Arc<Mutex<bool>>,
}

impl SearchResultSet for BlockingResultSet {
    fn next(&self) -> bool {
        let mut closed = self.state.lock().unwrap();
        while !*closed {
            closed = self.cv.wait(closed).unwrap();
        }
        false
    }

    fn at(&self) -> SearchResult {
        SearchResult::default()
    }

    fn warnings(&self) -> Annotations {
        Annotations::new()
    }

    fn err(&self) -> Option<StorageError> {
        None
    }

    fn close(&self) -> Result<(), StorageError> {
        *self.closed.lock().unwrap() = true;
        let mut closed = self.state.lock().unwrap();
        *closed = true;
        self.cv.notify_all();
        Ok(())
    }
}

// Upstream: pkg/storage/concurrent_searchresult_test.go::TestConcurrentSearchResultSet_CloseUnblocksProducerBlockedInChildNext
#[test]
fn test_concurrent_search_result_set_close_unblocks_producer_blocked_in_child_next() {
    let src = BlockingResultSet {
        state: Mutex::new(false),
        cv: Condvar::new(),
        closed: Arc::new(Mutex::new(false)),
    };
    let closed = Arc::clone(&src.closed);
    let set = Arc::new(ConcurrentSearchResultSet::new(Box::new(src), 4));
    let closer = Arc::clone(&set);
    let done = std::thread::spawn(move || closer.close());
    let deadline = Instant::now() + Duration::from_secs(2);
    while !done.is_finished() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(1));
    }
    assert!(done.is_finished(), "Close hung waiting for producer");
    assert!(done.join().unwrap().is_ok());
    assert!(*closed.lock().unwrap());
}

#[derive(Default)]
struct HistogramCalls {
    kinds: Mutex<Vec<HistogramErrorKind>>,
    other: Mutex<usize>,
}

fn processor(calls: Arc<HistogramCalls>) -> SoftAppendErrorProcessor {
    let hist_calls = Arc::clone(&calls);
    SoftAppendErrorProcessor::new(
        Box::new(|| {}),
        Box::new(|_, _| {}),
        Box::new(|_, _| {}),
        Box::new(|_, _| {}),
        Box::new(|_, _| {}),
        Box::new(|_, _, _| {}),
        Box::new(|_| {}),
        Box::new(|_| {}),
        Box::new(move |err, _, _| {
            if let AppendError::Histogram(h) = err {
                let mut kinds = hist_calls.kinds.lock().unwrap();
                kinds.push(h.kind);
                h.kind == HistogramErrorKind::CountNotBigEnough
            } else {
                *hist_calls.other.lock().unwrap() += 1;
                false
            }
        }),
        Box::new(|_| {}),
    )
}

// Upstream: pkg/storage/soft_append_error_processor_test.go::TestUnknownHistogramErrors
#[test]
fn test_unknown_histogram_errors() {
    let calls = Arc::new(HistogramCalls::default());
    let mut processor = processor(Arc::clone(&calls));
    let labels: Vec<LabelAdapter> = Vec::new();
    assert!(processor.process_err(
        &AppendError::Histogram(HistogramValidationError::sentinel(
            HistogramErrorKind::CountNotBigEnough
        )),
        0,
        &labels
    ));
    assert!(!processor.process_err(
        &AppendError::Histogram(HistogramValidationError::sentinel(
            HistogramErrorKind::CountMismatch
        )),
        0,
        &labels
    ));
    assert_eq!(
        *calls.kinds.lock().unwrap(),
        vec![
            HistogramErrorKind::CountNotBigEnough,
            HistogramErrorKind::CountMismatch
        ]
    );
}
