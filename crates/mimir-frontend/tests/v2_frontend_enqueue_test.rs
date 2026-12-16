#![allow(dead_code, unused_imports)]

include!("common/v2_frontend_helpers.rs");

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_EnqueueRetriesExhausted
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_enqueue_retries_exhausted() {
    let tf = setup(
        false,
        status_reply(SchedulerToFrontendStatus::SHUTTING_DOWN),
        None,
    )
    .await;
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
    let err = stream.next_message(&ctx).expect_err("retry exhausted");
    assert_eq!(
        err,
        FrontendError::Api(mimir_frontend::v2::frontend::ApiError::new(
            mimir_frontend::v2::frontend::ApiErrorKind::Internal,
            "failed to enqueue request"
        ))
    );
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_TooManyRequests
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_too_many_requests() {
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
        stream.next_message(&ctx).expect_err("too many requests"),
        FrontendError::too_many_requests("too many outstanding requests")
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_SchedulerError
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_scheduler_error() {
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
        stream.next_message(&ctx).expect_err("scheduler error"),
        FrontendError::internal("something went wrong inside the scheduler")
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_ReadingResponseAfterAllMessagesReceived
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_reading_response_after_all_messages_received() {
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
    assert_eq!(first_string(&stream.next_message(&ctx).expect("one")), "one");
    assert_eq!(first_string(&stream.next_message(&ctx).expect("two")), "two");
    wait_for(|| stream.stream_context().is_cancelled()).await;
    assert_eq!(first_string(&stream.next_message(&ctx).expect("three")), "three");
    assert_eq!(
        stream.next_message(&ctx).expect_err("end"),
        FrontendError::EndOfStream
    );
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_RetryEnqueue
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_retry_enqueue() {
    let failures = Arc::new(std::sync::atomic::AtomicUsize::new(4));
    let failures_reply = failures.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
        if failures_reply.load(Ordering::SeqCst) > 0 {
            failures_reply.fetch_sub(1, Ordering::SeqCst);
            return SchedulerToFrontend {
                status: SchedulerToFrontendStatus::SHUTTING_DOWN as i32,
                ..Default::default()
            };
        }
        if msg.r#type == FrontendToSchedulerType::ENQUEUE as i32 {
            spawn_protobuf_response(
                frontend,
                USER,
                msg.query_id,
                vec![remoteexec::new_string_message("after retry")],
            );
        }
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
        first_string(&stream.next_message(&ctx).expect("response")),
        "after retry"
    );
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_HTTPGRPC_RetryEnqueue
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_httpgrpc_retry_enqueue() {
    let failures = Arc::new(std::sync::atomic::AtomicUsize::new(4));
    let failures_reply = failures.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
        if failures_reply.load(Ordering::SeqCst) > 0 {
            failures_reply.fetch_sub(1, Ordering::SeqCst);
            return SchedulerToFrontend {
                status: SchedulerToFrontendStatus::SHUTTING_DOWN as i32,
                ..Default::default()
            };
        }
        spawn_http_response(
            frontend,
            USER,
            msg.query_id,
            HttpResponse {
                code: 200,
                body: b"hello world".to_vec().into(),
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
    let tf = setup(false, reply, None).await;
    let (response, body) = tf
        .frontend
        .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
        .await
        .expect("round trip");
    assert_eq!(response.code, 200);
    assert_eq!(read_body(body), b"hello world");
    assert!(messages(&tf.states[0], FrontendToSchedulerType::ENQUEUE).len() >= 5);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_HTTPGRPC_EnqueueFailures
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_httpgrpc_enqueue_failures() {
    let tf = setup(
        false,
        status_reply(SchedulerToFrontendStatus::SHUTTING_DOWN),
        None,
    )
    .await;
    let result = tf
        .frontend
        .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
        .await;
    let err = expect_err_without_debug(result, "retries exhausted");
    assert!(err.to_string().contains("failed to enqueue request"));

    let tf = setup(false, ok_reply(), None).await;
    for url in [
        "/api/v1/query_range?start=9466camnsd84800&end=946771200&step=60&query=up{}",
        "/api/v1/query_range?start=946684800&end=946771200dgiu&step=60&query=up{}",
        "/api/v1/query_range?start=946684800&end=946771200&step=60&query=up{",
        "/api/v1/query_range?start=946684800&end=946771200&step=60",
    ] {
        let result = tf
            .frontend
            .round_trip_grpc(
                &response_ctx(),
                HttpRequest {
                    url: url.to_string(),
                    ..http_request()
                },
                SystemTime::now(),
            )
            .await;
        let err = expect_err_without_debug(result, "invalid query parameters");
        assert!(!err.to_string().is_empty());
    }
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_EnqueueRequestsMetric
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_frontend_enqueue_requests_metric() {
    for (status, expected) in [
        (SchedulerToFrontendStatus::OK, ENQUEUE_OUTCOME_ENQUEUED),
        (
            SchedulerToFrontendStatus::TOO_MANY_REQUESTS_PER_TENANT,
            ENQUEUE_OUTCOME_TOO_MANY_REQUESTS,
        ),
        (
            SchedulerToFrontendStatus::ERROR,
            ENQUEUE_OUTCOME_SCHEDULER_ERROR,
        ),
        (
            SchedulerToFrontendStatus::SHUTTING_DOWN,
            ENQUEUE_OUTCOME_RETRIES_EXHAUSTED,
        ),
    ] {
        let registry = prometheus::Registry::new();
        let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
            if status == SchedulerToFrontendStatus::OK {
                spawn_http_response(
                    frontend,
                    USER,
                    msg.query_id,
                    HttpResponse {
                        code: 200,
                        ..Default::default()
                    },
                    None,
                    Duration::ZERO,
                );
            }
            SchedulerToFrontend {
                status: status as i32,
                error: "scheduler failed".to_string(),
                ..Default::default()
            }
        });
        let tf = setup(false, reply, Some(&registry)).await;
        let _ = tf
            .frontend
            .round_trip_grpc(&response_ctx(), http_request(), SystemTime::now())
            .await;
        assert_eq!(counter(&tf.frontend, expected), 1.0, "{expected}");
        let total: f64 = [
            ENQUEUE_OUTCOME_CANCELLED,
            ENQUEUE_OUTCOME_ENQUEUED,
            ENQUEUE_OUTCOME_INVALID_REQUEST,
            ENQUEUE_OUTCOME_RESERVATION_LOST,
            ENQUEUE_OUTCOME_RESERVATION_TIMED_OUT,
            ENQUEUE_OUTCOME_RETRIES_EXHAUSTED,
            ENQUEUE_OUTCOME_SCHEDULER_ERROR,
            ENQUEUE_OUTCOME_TOO_MANY_REQUESTS,
        ]
        .into_iter()
        .map(|outcome| counter(&tf.frontend, outcome))
        .sum();
        assert_eq!(total, 1.0);
    }

    let registry = prometheus::Registry::new();
    let tf = setup(
        false,
        status_reply(SchedulerToFrontendStatus::SHUTTING_DOWN),
        Some(&registry),
    )
    .await;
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
    assert!(stream.next_message(&ctx).is_err());
    assert_eq!(
        counter(&tf.frontend, ENQUEUE_OUTCOME_RETRIES_EXHAUSTED),
        1.0
    );
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontendCancellation
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_frontend_cancellation() {
    for protobuf in [false, true] {
        let tf = setup(false, ok_reply(), None).await;
        let ctx = request_ctx().with_deadline(Instant::now() + Duration::from_millis(100));
        if protobuf {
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
                stream.next_message(&ctx).expect_err("deadline"),
                FrontendError::DeadlineExceeded
            );
            stream.close();
        } else {
            let result = tf
                .frontend
                .round_trip_grpc(&ctx, http_request(), SystemTime::now())
                .await;
            let err = expect_err_without_debug(result, "deadline");
            assert_eq!(err, FrontendError::DeadlineExceeded);
        }
        wait_for({
            let state = tf.states[0].clone();
            move || {
                state
                    .messages
                    .lock()
                    .iter()
                    .filter(|msg| msg.r#type == FrontendToSchedulerType::CANCEL as i32)
                    .count()
                    == 1
            }
        })
        .await;
        let all = messages(&tf.states[0], FrontendToSchedulerType::ENQUEUE);
        let cancels = messages(&tf.states[0], FrontendToSchedulerType::CANCEL);
        assert_eq!(all.len(), 1);
        assert_eq!(cancels[0].query_id, all[0].query_id);
    }
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontendWorkerCancellation
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_frontend_worker_cancellation() {
    let tf = setup(false, ok_reply(), None).await;
    let count = 10;
    let mut tasks = Vec::new();
    for _ in 0..count {
        let frontend = tf.frontend.clone();
        let ctx = request_ctx().with_deadline(Instant::now() + Duration::from_millis(100));
        tasks.push(tokio::spawn(async move {
            let _ = frontend
                .round_trip_grpc(&ctx, http_request(), SystemTime::now())
                .await;
        }));
    }
    for task in tasks {
        task.await.expect("request task");
    }
    wait_for({
        let state = tf.states[0].clone();
        move || {
            let msgs = state.messages.lock();
            msgs.iter()
                .filter(|msg| msg.r#type == FrontendToSchedulerType::ENQUEUE as i32)
                .count()
                == count
                && msgs
                    .iter()
                    .filter(|msg| msg.r#type == FrontendToSchedulerType::CANCEL as i32)
                    .count()
                    == count
        }
    })
    .await;
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontendFailedCancellation
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_frontend_failed_cancellation() {
    let tf = setup(false, ok_reply(), None).await;
    let ctx = request_ctx().with_deadline(Instant::now() + Duration::from_millis(100));
    let request = tokio::spawn({
        let frontend = tf.frontend.clone();
        let ctx = ctx.clone();
        async move {
            frontend
                .round_trip_grpc(&ctx, http_request(), SystemTime::now())
                .await
        }
    });
    wait_for({
        let state = tf.states[0].clone();
        move || !state.messages.lock().is_empty()
    })
    .await;
    tf.frontend.scheduler_workers().stop_all();
    let err = expect_err_without_debug(
        request.await.expect("request task"),
        "cancellation must win",
    );
    assert!(matches!(
        err,
        FrontendError::DeadlineExceeded | FrontendError::Canceled(_)
    ));
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_ReadingResponseWithCanceledContext
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_reading_response_with_canceled_context() {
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
    let cancelled = request_ctx();
    cancelled.cancel(FrontendError::Canceled("context canceled".into()));
    let started = Instant::now();
    assert_eq!(
        stream.next_message(&cancelled).expect_err("cancelled call context"),
        FrontendError::Canceled("context canceled".into())
    );
    assert!(started.elapsed() < Duration::from_secs(1));
    release.notify_waiters();
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_ReadingCancelledRequestBeforeResponseReceivedFromQuerier
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_reading_cancelled_request_before_response_received() {
    let caller = request_ctx();
    let caller_reply = caller.clone();
    let reply: Arc<ReplyFn> = Arc::new(move |_, _| {
        caller_reply.cancel(FrontendError::message("the request has been canceled"));
        SchedulerToFrontend {
            status: SchedulerToFrontendStatus::OK as i32,
            ..Default::default()
        }
    });
    let tf = setup(false, reply, None).await;
    let stream = tf
        .frontend
        .do_protobuf_request(
            &caller,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    let uncancelled = request_ctx();
    assert_eq!(
        stream.next_message(&uncancelled).expect_err("request cancelled"),
        FrontendError::message("the request has been canceled")
    );
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontend_Protobuf_ReadingCancelledRequestAfterResponseReceivedFromQuerier
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_protobuf_reading_cancelled_request_after_response_received() {
    let caller = request_ctx();
    let reply: Arc<ReplyFn> = Arc::new(move |frontend, msg| {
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
    let stream = tf
        .frontend
        .do_protobuf_request(
            &caller,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");
    let uncancelled = request_ctx();
    assert_eq!(
        first_string(&stream.next_message(&uncancelled).expect("one")),
        "one"
    );
    caller.cancel(FrontendError::message("the request has been canceled"));
    let mut saw_cancellation = false;
    for _ in 0..10 {
        match stream.next_message(&uncancelled) {
            Ok(message) => {
                assert!(!saw_cancellation);
                assert!(matches!(first_string(&message).as_str(), "two" | "three"));
            }
            Err(err) => {
                assert_eq!(err, FrontendError::message("the request has been canceled"));
                saw_cancellation = true;
            }
        }
    }
    assert!(saw_cancellation);
}

// Upstream: pkg/frontend/v2/frontend_test.go::TestFrontendSchedulerWorkerSendsInitBeforeWaitingForResponse
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_scheduler_worker_sends_init_before_waiting_for_response() {
    let tf = setup(false, ok_reply(), None).await;
    for state in &tf.states {
        wait_for(|| state.init_received.load(Ordering::Acquire)).await;
        assert_eq!(
            state.responses_sent_before_init.load(Ordering::Acquire),
            0,
            "the worker waited for a scheduler response before sending INIT"
        );
        assert_eq!(
            state.messages.lock().first().map(|message| message.r#type),
            Some(FrontendToSchedulerType::INIT as i32),
            "the first message on the scheduler stream must be INIT"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_protobuf_cancel_while_waiting_for_parallelism_permit_drains_inflight() {
    let tf = setup(false, ok_reply(), None).await;
    let limiter = Arc::new(mimir_frontend::querymiddleware::limits::ParallelismLimiter::new(1));
    let held_permit = limiter
        .begin_request()
        .await
        .expect("acquire sole parallelism permit");

    let caller = context_with_parallelism_limiter(&request_ctx(), Arc::clone(&limiter));
    let stream = tf
        .frontend
        .do_protobuf_request(
            &caller,
            EvaluateQueryRequest::default(),
            SystemTime::now(),
            SystemTime::now(),
        )
        .await
        .expect("do protobuf");

    assert_eq!(tf.frontend.inflight_request_count().get(), 1.0);
    // Let the spawned worker enter the permit wait before canceling.
    tokio::task::yield_now().await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(
        tf.frontend.inflight_request_count().get(),
        1.0,
        "queued worker must remain inflight while waiting on held permit"
    );

    caller.cancel(FrontendError::message("caller canceled while waiting for permit"));

    // In-flight count MUST drain to 0 WHILE held_permit is STILL held.
    wait_for(|| tf.frontend.inflight_request_count().get() == 0.0).await;
    assert_eq!(tf.frontend.inflight_request_count().get(), 0.0);

    let err = stream
        .next_message(&request_ctx())
        .expect_err("canceled permit waiter must surface error");
    assert!(
        err.to_string().contains("caller canceled while waiting for permit"),
        "expected cancellation cause on stream, got: {err:?}"
    );

    // Release permit only AFTER verifying in-flight count drained to 0.
    drop(held_permit);
}
