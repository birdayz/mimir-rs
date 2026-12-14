#![allow(dead_code, unused_imports)]

include!("common/v2_frontend_helpers.rs");

// Upstream: pkg/frontend/v2/frontend_test.go::TestMain
#[test]
fn test_main() {
    assert_eq!(
        mimir_frontend::v2::frontend::STATUS_CLIENT_CLOSED_REQUEST,
        499
    );
    assert!(!mimir_frontend::v2::frontend::enqueue_outcome_values().is_empty());
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestConfig_Validate
#[test]
fn test_config_validate_v2() {
    let mut cfg = Config::default();
    assert!(cfg.validate().is_ok());
    cfg.scheduler_address = "localhost:9095".to_string();
    assert!(cfg.validate().is_ok());
    cfg.query_scheduler_discovery.mode =
        mimir_frontend::v2::frontend::QUERY_SCHEDULER_MODE_RING.to_string();
    assert_eq!(
        cfg.validate().expect_err("ring plus address must fail"),
        "scheduler address cannot be specified when query-scheduler service discovery mode is set to 'ring'"
    );
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestExtractAdditionalQueueDimensions
#[test]
fn test_extract_additional_queue_dimensions() {
    let f = Frontend::new(
        Config {
            query_store_after: Duration::from_secs(12 * 3600),
            ..Config::default()
        },
        Arc::new(test_limits),
        None,
    )
    .expect("frontend");
    let now = SystemTime::now();
    let now_ms = now
        .duration_since(SystemTime::UNIX_EPOCH)
        .expect("time")
        .as_millis() as i64;
    let query_store_after = 12 * 3600 * 1000;
    let query_ingesters_within = 13 * 3600 * 1000;
    let cases = [
        ("ingester only", now_ms - query_store_after + 60_000, now_ms),
        (
            "store gateway only",
            now_ms - query_ingesters_within - 3_600_000,
            now_ms - query_ingesters_within - 60_000,
        ),
        (
            "both sides",
            now_ms - query_ingesters_within - 60_000,
            now_ms - query_store_after + 60_000,
        ),
    ];
    for (name, start, end) in cases {
        let got = f.query_component_queue_dimension_from_time_params(
            &["tenant-0".into()],
            start,
            end,
            now,
        );
        assert_eq!(got.len(), 1, "{name}");
        let expected = match name {
            "ingester only" => "ingester",
            "store gateway only" => "store-gateway",
            _ => "ingester-and-store-gateway",
        };
        assert_eq!(got[0], expected, "{name}");
    }

    let ctx = context_with_user(&RequestContext::background(), "tenant-0");
    let url = format!(
        "/api/v1/query_range?start={}&end={}&step=60&query=up{{}}",
        (now_ms - query_ingesters_within) / 1000,
        (now_ms - query_store_after + 60_000) / 1000
    );
    let dims = f
        .extract_touched_query_components_for_http_request(
            &ctx,
            &HttpRequest {
                url,
                ..http_request()
            },
            now,
        )
        .expect("range query dimensions");
    assert_eq!(dims, vec!["ingester-and-store-gateway"]);

    let labels = HttpRequest {
        url: "/prometheus/api/v1/label/__name__/values".to_string(),
        ..http_request()
    };
    let dims = f
        .extract_touched_query_components_for_http_request(&ctx, &labels, now)
        .expect("optional label time params");
    assert_eq!(dims.len(), 1);

    let err = f
        .extract_touched_query_components_for_http_request(
            &ctx,
            &HttpRequest {
                url: "http://[::1".to_string(),
                ..http_request()
            },
            now,
        )
        .expect_err("malformed URL");
    assert!(err.to_string().contains("invalid"));
}

#[test]
fn queue_dimensions_use_decoded_request_bounds() {
    let frontend = Frontend::new(
        Config {
            query_store_after: Duration::from_secs(12 * 3600),
            ..Config::default()
        },
        Arc::new(test_limits),
        None,
    )
    .unwrap();
    let now = SystemTime::now();
    let ctx = context_with_user(&RequestContext::background(), "tenant-0");
    let dimensions = |request: HttpRequest| {
        frontend
            .extract_touched_query_components_for_http_request(&ctx, &request, now)
            .unwrap()
    };
    assert_eq!(
        dimensions(HttpRequest {
            method: "POST".into(),
            url: "/api/v1/query_range?step=0".into(),
            headers: vec![mimir_proto::httpgrpcpb::Header {
                key: "Content-Type".into(),
                values: vec!["application/x-www-form-urlencoded".into()],
            }],
            body: b"query=up&start=0&end=60&step=1m&step=0".to_vec().into(),
        }),
        ["store-gateway"]
    );
    for (url, expected) in [
        ("/api/v1/query?query=up", vec!["ingester"]),
        ("/api/v1/query?query=up+%40+0", vec!["store-gateway"]),
        (
            "/api/v1/query?query=up&lookback_delta=24h",
            vec!["ingester-and-store-gateway"],
        ),
        ("/api/v1/series?match%5B%5D=up", vec![]),
    ] {
        assert_eq!(
            dimensions(HttpRequest { url: url.into(), ..http_request() }),
            expected,
            "{url}"
        );
    }
}

#[tokio::test]
async fn cancellation_at_worker_handoff() {
    use mimir_frontend::v2::frontend::{EnqueueResult, EnqueueStatus};
    let frontend = Frontend::new(Config::default(), Arc::new(test_limits), None).unwrap();
    let queue = frontend.requests_receiver();
    for claimed in [false, true] {
        let (request, ctx, _) = frontend.create_new_request(&request_ctx()).unwrap();
        let mut enqueue = Box::pin(frontend.enqueue_request_with_retries(&ctx, request.clone()));
        assert!(futures::poll!(&mut enqueue).is_pending());
        assert_eq!(queue.len(), 1);
        if claimed {
            assert!(Arc::ptr_eq(&queue.try_recv().unwrap(), &request));
        }
        ctx.cancel(FrontendError::StreamClosed);
        if claimed {
            assert!(futures::poll!(&mut enqueue).is_pending());
            let (cancel, _rx) = tokio::sync::mpsc::channel(1);
            let mut ack = EnqueueResult::new(EnqueueStatus::WaitForResponse);
            ack.cancel_ch = Some(cancel.clone());
            request.send_enqueue_result(ack).await;
            assert!(enqueue.await.unwrap().same_channel(&cancel));
        } else {
            assert_eq!(enqueue.await.unwrap_err(), FrontendError::StreamClosed);
            assert!(queue.try_recv().is_none(), "a resumed worker saw the cancelled request");
        }
    }
}

#[tokio::test]
async fn protobuf_stream_backpressures_and_close_releases_rpc() {
    use mimir_frontend::v2::frontend::ProtobufResponseStream;
    let frontend = Frontend::new(Config::default(), Arc::new(test_limits), None).unwrap();
    let ctx = request_ctx();
    let (request, stream_ctx, _) = frontend.create_new_request(&ctx).unwrap();
    let mut request = request.clone_request_shell();
    let stream = Arc::new(ProtobufResponseStream::new(
        ctx.clone(), stream_ctx, request.query_id, USER.into(), frontend.clone(),
    ));
    request.protobuf_response_stream = Some(stream.clone());
    let request = Arc::new(request);
    let first = remoteexec::new_string_message("first");
    let second = remoteexec::new_string_message("second");
    let mut rpc = Box::pin(frontend.receive_result_for_protobuf_request_async(
        &request, first.clone(), futures::stream::pending(),
    ));
    assert!(futures::poll!(&mut rpc).is_pending());
    let mut write = Box::pin(stream.write(Some(second.clone()), None));
    assert!(futures::poll!(&mut write).is_pending());
    assert_eq!(stream.next_async(&ctx).await.unwrap(), first);
    write.await.unwrap();
    let mut blocked = Box::pin(stream.write(Some(first.clone()), None));
    assert!(futures::poll!(&mut blocked).is_pending());
    stream.close();
    assert_eq!(blocked.await.unwrap_err(), FrontendError::StreamClosed);
    assert_eq!(rpc.await.unwrap_err(), FrontendError::StreamClosed);
    assert_eq!(stream.write(Some(second), None).await.unwrap_err(), FrontendError::StreamClosed);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_HTTPGRPC_HappyPath
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_httpgrpc_happy_path() {
    let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
        if msg.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
            spawn_http_response(
                frontend,
                USER,
                msg.query_id,
                HttpResponse {
                    code: 200,
                    body: b"all fine here".to_vec().into(),
                    headers: Vec::new(),
                },
                None,
                Duration::from_millis(10),
            );
        }
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let (response, body) = tf
        .frontend
        .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
        .await
        .expect("round trip");
    assert_eq!(response.code, 200);
    assert_eq!(read_body(body), b"all fine here");
    assert_eq!(tf.frontend.inflight_request_count().get(), 0.0);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_HTTPGRPC_QuerierCancelled
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_httpgrpc_querier_cancelled() {
    for (code, expected_code, expect_error, fetched_series) in
        [(499, 500, true, 0), (422, 422, false, 7)]
    {
        let request_stats = SafeStats::new();
        let stats_for_reply = request_stats.clone();
        let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
            let ctx = context_with_user(&RequestContext::background(), USER);
            let stats = SafeStats::new();
            stats.add_fetched_series(7);
            let result = frontend.query_result(
                &ctx,
                QueryResultRequest {
                    query_id: msg.query_id,
                    http_response: Some(HttpResponse {
                        code,
                        body: b"querier reply".to_vec().into(),
                        headers: Vec::new(),
                    }),
                    stats: Some(stats),
                },
            );
            assert!(result.is_ok());
            SchedulerToFrontend {
                status: SchedulerToFrontendStatus::OK as i32,
                ..Default::default()
            }
        });
        let tf = setup(false, reply, None).await;
        let ctx = response_ctx().with_stats(request_stats.clone());
        let result = tf
            .frontend
            .round_trip_grpc(&ctx, http_request(), SystemTime::now())
            .await;
        if expect_error {
            let err = expect_err_without_debug(result, "499 must become an error");
            assert_eq!(
                err.into_http_response().code,
                expected_code,
                "unexpected HTTP status"
            );
        } else {
            let (response, body) = result.expect("422 is returned to the caller");
            assert_eq!(response.code, expected_code);
            assert_eq!(read_body(body), b"querier reply");
        }
        assert_eq!(request_stats.load_fetched_series(), fetched_series);
        assert_eq!(tf.frontend.inflight_request_count().get(), 0.0);
        drop(stats_for_reply);
    }
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_HTTPGRPC_QuerierCancelledWhileCallerCancels
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_httpgrpc_querier_cancelled_while_caller_cancels() {
    for _ in 0..20 {
        let caller = response_ctx();
        let caller_in_reply = caller.clone();
        let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
            let ctx = context_with_user(&RequestContext::background(), USER);
            let _ = frontend.query_result(
                &ctx,
                QueryResultRequest {
                    query_id: msg.query_id,
                    http_response: Some(HttpResponse {
                        code: 499,
                        body: b"cancelled in querier".to_vec().into(),
                        headers: Vec::new(),
                    }),
                    stats: Some(SafeStats::new()),
                },
            );
            caller_in_reply.cancel(FrontendError::Canceled("context canceled".into()));
            SchedulerToFrontend {
                status: SchedulerToFrontendStatus::OK as i32,
                ..Default::default()
            }
        });
        let tf = setup(false, reply, None).await;
        match tf
            .frontend
            .round_trip_grpc(&caller, http_request(), SystemTime::now())
            .await
        {
            Err(err) => assert!(err.is_context_cancelled(), "unexpected error: {err}"),
            Ok((response, body)) => {
                assert_eq!(response.code, 499);
                assert_eq!(read_body(body), b"cancelled in querier");
            }
        }
    }
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_HTTPGRPC_ClosingResponseBodyMoreThanOnceDoesNotSkewInflightRequests
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_httpgrpc_closing_response_body_more_than_once_does_not_skew_inflight() {
    let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
        spawn_http_response(
            frontend,
            USER,
            msg.query_id,
            HttpResponse {
                code: 200,
                body: b"body".to_vec().into(),
                headers: Vec::new(),
            },
            None,
            Duration::ZERO,
        );
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let registry = prometheus::Registry::new();
    let tf = setup(false, reply, Some(&registry)).await;
    let (_, body) = tf
        .frontend
        .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
        .await
        .expect("round trip");
    let mut body = body.expect("body");
    let mut first = Vec::new();
    body.read_to_end(&mut first).expect("first read");
    drop(body);
    let families = registry.gather();
    let gauge = families
        .iter()
        .find(|family| family.get_name() == "cortex_query_frontend_queries_in_progress")
        .expect("in-progress metric");
    assert!(gauge.get_metric()[0].get_gauge().get_value() >= 0.0);
    assert_eq!(gauge.get_metric()[0].get_gauge().get_value(), 0.0);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_HTTPGRPC_TooManyRequests
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_httpgrpc_too_many_requests() {
    let attempts = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let attempts_reply = attempts.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |_, _| {
        attempts_reply.fetch_add(1, Ordering::SeqCst);
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let (response, body) = tf
        .frontend
        .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
        .await
        .expect("synthetic 429 response");
    assert_eq!(response.code, 429);
    assert!(body.is_some());
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_HTTPGRPC_SchedulerError
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_httpgrpc_scheduler_error() {
    let attempts = Arc::new(std::sync::atomic::AtomicU64::new(0));
    let attempts_reply = attempts.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |_, _| {
        attempts_reply.fetch_add(1, Ordering::SeqCst);
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::ERROR as i32,
            error: "something went wrong inside the scheduler".to_string(),
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let (response, body) = tf
        .frontend
        .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
        .await
        .expect("synthetic 500 response");
    assert_eq!(response.code, 500);
    assert_eq!(
        read_body(body),
        b"something went wrong inside the scheduler"
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_HappyPath
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_happy_path() {
    let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
        assert_eq!(
            msg.additional_queue_dimensions,
            vec!["ingester".to_string()]
        );
        if let Some(mimir_proto::schedulerpb::frontend_to_scheduler::Payload::ProtobufRequest(
            payload,
        )) = &msg.payload
        {
            assert_eq!(payload.metadata.len(), 1);
            assert_eq!(payload.metadata[0].key, "Some-Extra-Header");
            assert_eq!(
                payload.metadata[0].value,
                vec!["some-value".to_string(), "some-other-value".to_string()]
            );
        }
        spawn_protobuf_response(
            frontend,
            USER,
            msg.query_id,
            vec![
                remoteexec::new_string_message("first message"),
                remoteexec::new_string_message("second message"),
            ],
        );
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let ctx = request_ctx().with_headers_to_propagate(std::collections::HashMap::from([(
        "Some-Extra-Header".to_string(),
        vec!["some-value".to_string(), "some-other-value".to_string()],
    )]));
    let stream = tf
        .frontend
        .do_protobuf_request(
            &ctx,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    assert_eq!(
        first_string(&stream.next_message(&ctx).expect("first")),
        "first message"
    );
    assert_eq!(
        first_string(&stream.next_message(&ctx).expect("second")),
        "second message"
    );
    assert_eq!(
        stream.next_message(&ctx).expect_err("end of stream"),
        FrontendError::EndOfStream
    );
    stream.close();
    stream.close();
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_ShouldNotCancelRequestAfterSuccess
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_protobuf_should_not_cancel_request_after_success() {
    for exhaust in [true, false] {
        let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
            if msg.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
                spawn_protobuf_response(
                    frontend,
                    USER,
                    msg.query_id,
                    vec![remoteexec::new_string_message("first message")],
                );
            }
            SchedulerToFrontend {
                status: SchedulerToFrontendStatus::OK as i32,
                ..Default::default()
            }
        });
        let tf = setup(false, reply, None).await;
        for _ in 0..200 {
            let ctx = request_ctx();
            let stream = tf
                .frontend
                .do_protobuf_request(
                    &ctx,
                    EvaluateQueryRequest::default(),
                    SystemTime::now(),
                    SystemTime::now(),
                )
                .await
                .expect("do protobuf");
            assert_eq!(
                first_string(&stream.next_message(&ctx).expect("first")),
                "first message"
            );
            if exhaust {
                assert!(matches!(stream.next_message(&ctx), Err(FrontendError::EndOfStream)));
            }
            stream.close();
        }
        wait_for({
            let state = tf.states[0].clone();
            move || {
                !state
                    .messages
                    .lock()
                    .iter()
                    .any(|msg| msg.r#type == FrontendToSchedulerType::CANCEL as i32)
            }
        })
        .await;
        assert!(
            messages(&tf.states[0], FrontendToSchedulerType::CANCEL).is_empty(),
            "no cancellations expected"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn protobuf_cancel_after_stalled_querier_started_response_still_notifies_scheduler() {
    let (stall_tx, stall_rx) = std::sync::mpsc::channel::<()>();
    let stall_rx = Arc::new(parking_lot::Mutex::new(Some(stall_rx)));
    let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
        let frontend = frontend.clone();
        let query_id = msg.query_id;
        let stall_rx = Arc::new(parking_lot::Mutex::new(stall_rx.lock().take().expect("single request")));
        tokio::spawn(async move {
            let ctx = context_with_user(&RequestContext::background(), USER);
            let first = with_query_id(remoteexec::new_string_message("first"), query_id);
            let req = frontend
                .receive_first_stream_message(&ctx, Some(first.clone()))
                .await
                .expect("register response");
            let _ = frontend
                .receive_result_for_protobuf_request(&req, first, || {
                    let _ = tokio::task::block_in_place(|| stall_rx.lock().recv());
                    Ok(None)
                })
                .await;
        });
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let caller = response_ctx();
    let ctx = context_with_parallelism_limiter(
        &caller,
        Arc::new(mimir_frontend::querymiddleware::limits::ParallelismLimiter::new(usize::MAX)),
    );
    let stream = tf
        .frontend
        .do_protobuf_request(
            &ctx,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    assert_eq!(first_string(&stream.next_message(&ctx).expect("first")), "first");
    caller.cancel(FrontendError::Canceled("context canceled".into()));
    wait_for({
        let state = tf.states[0].clone();
        move || !messages(&state, FrontendToSchedulerType::CANCEL).is_empty()
    })
    .await;
    drop(stall_tx);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_QuerierResponseReceivedBeforeSchedulerResponse
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_querier_response_received_before_scheduler_response() {
    let release = Arc::new(tokio::sync::Notify::new());
    let reply_release = release.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
        let frontend = frontend.clone();
        let query_id = msg.query_id;
        let messages = vec![
            remoteexec::new_string_message("first"),
            remoteexec::new_string_message("second"),
        ];
        let release = reply_release.clone();
        tokio::spawn(async move {
            let ctx = context_with_user(&RequestContext::background(), USER);
            let mut messages: VecDeque<_> = messages
                .into_iter()
                .map(|message| with_query_id(message, query_id))
                .collect();
            let first = messages.pop_front().expect("first");
            let req = frontend
                .receive_first_stream_message(&ctx, Some(first.clone()))
                .await
                .expect("register response");
            let mut rest = messages;
            frontend
                .receive_result_for_protobuf_request(&req, first, || Ok(rest.pop_front()))
                .await
                .expect("stream response");
            release.notify_one();
        });
        tokio::task::block_in_place(|| futures::executor::block_on(reply_release.notified()));
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let ctx = request_ctx();
    let stream = tf
        .frontend
        .do_protobuf_request(
            &ctx,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    assert_eq!(first_string(&stream.next_message(&ctx).expect("first")), "first");
    assert_eq!(first_string(&stream.next_message(&ctx).expect("second")), "second");
    assert_eq!(
        stream.next_message(&ctx).expect_err("end"),
        FrontendError::EndOfStream
    );
    release.notify_waiters();
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_ResponseClosedBeforeStreamExhausted
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_response_closed_before_stream_exhausted() {
    let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
        spawn_protobuf_response(
            frontend,
            USER,
            msg.query_id,
            vec![
                remoteexec::new_string_message("one"),
                remoteexec::new_string_message("two"),
                remoteexec::new_string_message("three"),
            ],
        );
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let ctx = request_ctx();
    let stream = tf
        .frontend
        .do_protobuf_request(
            &ctx,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    assert_eq!(first_string(&stream.next_message(&ctx).expect("first")), "one");
    stream.close();
    assert_eq!(
        stream.next_message(&ctx).expect_err("closed"),
        FrontendError::StreamClosed
    );
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_ResponseClosedBeforeResponseReceived
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_response_closed_before_response_received() {
    let release = Arc::new(tokio::sync::Notify::new());
    let wait = release.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |_, _| {
        tokio::task::block_in_place(|| futures::executor::block_on(wait.notified()));
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let ctx = request_ctx();
    let stream = tf
        .frontend
        .do_protobuf_request(
            &ctx,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    tokio::time::sleep(Duration::from_millis(10)).await;
    stream.close();
    assert_eq!(
        stream.next_message(&ctx).expect_err("closed"),
        FrontendError::StreamClosed
    );
    assert_eq!(
        stream.next_message(&ctx).expect_err("closed again"),
        FrontendError::StreamClosed
    );
    release.notify_waiters();
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_ErrorReturnedByQuerier
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_error_returned_by_querier() {
    let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
        spawn_protobuf_response(
            frontend,
            USER,
            msg.query_id,
            vec![remoteexec::new_error_message(
                mimir_proto::cortexpb::QueryErrorType::BadData,
                "something went wrong",
            )],
        );
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let ctx = request_ctx();
    let stream = tf
        .frontend
        .do_protobuf_request(
            &ctx,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    let err = stream.next_message(&ctx).expect_err("bad data");
    assert_eq!(
        err,
        FrontendError::Api(mimir_frontend::v2::frontend::ApiError::new(
            mimir_frontend::v2::frontend::ApiErrorKind::BadData,
            "something went wrong"
        ))
    );
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_QuerierCancelledWhileStreaming
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_querier_cancelled_while_streaming() {
    let reply: Arc<ReplyFn> = Arc::new(|frontend, msg| {
        spawn_protobuf_response(
            frontend,
            USER,
            msg.query_id,
            vec![
                remoteexec::new_string_message("first message"),
                remoteexec::new_error_message(
                    mimir_proto::cortexpb::QueryErrorType::Canceled,
                    "context canceled: query cancelled",
                ),
            ],
        );
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let ctx = request_ctx();
    let stream = tf
        .frontend
        .do_protobuf_request(
            &ctx,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    assert_eq!(
        first_string(&stream.next_message(&ctx).expect("first")),
        "first message"
    );
    let err = stream.next_message(&ctx).expect_err("converted error");
    assert_eq!(
        err,
        FrontendError::Api(mimir_frontend::v2::frontend::ApiError::new(
            mimir_frontend::v2::frontend::ApiErrorKind::Internal,
            "query cancelled in the querier, although the caller did not cancel it: context canceled: query cancelled"
        ))
    );
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestProtobufResponseStream_ErrorFromMessage
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_response_stream_error_from_message() {
    let tf = setup(false, ok_reply(), None).await;
    let ctx = request_ctx();
    for (cancel_request, error_type, expected_kind, expected_message) in [
        (
            false,
            mimir_proto::cortexpb::QueryErrorType::Canceled,
            mimir_frontend::v2::frontend::ApiErrorKind::Internal,
            "query cancelled in the querier, although the caller did not cancel it: something went wrong",
        ),
        (true, mimir_proto::cortexpb::QueryErrorType::Canceled, mimir_frontend::v2::frontend::ApiErrorKind::Canceled, "something went wrong"),
        (false, mimir_proto::cortexpb::QueryErrorType::Execution, mimir_frontend::v2::frontend::ApiErrorKind::Exec, "something went wrong"),
    ] {
        let request_context = response_ctx();
        if cancel_request {
            request_context.cancel(FrontendError::Canceled("context canceled".into()));
        }
        let stream = mimir_frontend::v2::frontend::ProtobufResponseStream::new(request_context, ctx.clone(), 1, USER.to_string(), tf.frontend.clone());
        let err = stream
            .error_from_message(&remoteexec::new_error_message(error_type, "something went wrong"))
            .expect("error");
        assert_eq!(err, FrontendError::Api(mimir_frontend::v2::frontend::ApiError::new(expected_kind, expected_message)));
    }
}
