//! Ported from github.com/grafana/mimir/pkg/distributor/request_test.go

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use mimir_distributor::request::Request;
use mimir_proto::cortexpb::WriteRequest;

// Upstream: pkg/distributor/request_test.go::TestRequest_CleanUpOrder
#[test]
fn test_request_clean_up_order() {
    let cleanup_order = Arc::new(Mutex::new(Vec::new()));
    let order_one = Arc::clone(&cleanup_order);
    let cleanup_one = move || order_one.lock().unwrap().push(1);
    let order_two = Arc::clone(&cleanup_order);
    let cleanup_two = move || order_two.lock().unwrap().push(2);

    let mut request = Request::new(Box::new(|| (Some(WriteRequest::default()), None, 0, None)));

    request.add_cleanup(cleanup_one);
    request.add_cleanup(cleanup_two);
    request.clean_up();

    assert_eq!(*cleanup_order.lock().unwrap(), vec![2, 1]);
}

// Upstream: pkg/distributor/request_test.go::TestRequest_CleanUpDoubleCalling
#[test]
fn test_request_clean_up_double_calling() {
    let invocations = Arc::new(AtomicUsize::new(0));
    let invocations_clone = Arc::clone(&invocations);

    let mut request = Request::new(Box::new(|| (Some(WriteRequest::default()), None, 0, None)));

    request.add_cleanup(move || {
        invocations_clone.fetch_add(1, Ordering::SeqCst);
    });
    request.clean_up();
    request.clean_up();

    assert_eq!(invocations.load(Ordering::SeqCst), 1);
}

// Upstream: pkg/distributor/request_test.go::TestRequest_WriteRequestIsParsedOnlyOnce
#[test]
fn test_request_write_request_is_parsed_only_once() {
    let parse_count = Arc::new(AtomicUsize::new(0));
    let supplier_parse_count = Arc::clone(&parse_count);
    let supplier = move || {
        supplier_parse_count.fetch_add(1, Ordering::SeqCst);
        (Some(WriteRequest::default()), None, 0, None)
    };

    let mut request = Request::new(Box::new(supplier));
    let _ = request.write_request();
    let _ = request.write_request();

    assert_eq!(parse_count.load(Ordering::SeqCst), 1);
}
