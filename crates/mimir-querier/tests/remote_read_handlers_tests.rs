#![allow(warnings)]

//! Ported tests for pkg/querier/remote_read.go.

#![allow(dead_code, unused_imports)]

include!("remote_read_support/mod.rs");

// Upstream: pkg/querier/remote_read_test.go::TestRemoteReadErrorParsing
#[test]
fn test_remote_read_error_parsing() {
    let some_series = || {
        vec![
            concrete_series(
                &["foo", "bar"],
                &[(0, 0.0), (1, 1.0), (2, 2.0), (3, 3.0)],
                vec![from_histogram_to_histogram_proto(
                    4,
                    &prom_test_histogram(4),
                )],
            ),
            concrete_series(
                &["foo", "baz"],
                &[(0, 0.0), (1, 1.0), (2, 2.0), (3, 3.0)],
                vec![from_histogram_to_histogram_proto(
                    4,
                    &prom_test_histogram(4),
                )],
            ),
        ]
    };
    let some_more_series = || {
        vec![
            concrete_series(&["foo", "qux"], &[(0, 0.0)], vec![]),
            concrete_series(&["foo", "quux"], &[(0, 0.0)], vec![]),
        ]
    };
    enum Outcome {
        Series(Vec<Arc<dyn Series>>),
        Empty,
        Validation,
        Storage,
    }
    struct Case {
        name: &'static str,
        outcomes: Vec<Outcome>,
        expected_status: u16,
        expected_content_type: &'static str,
    }
    let cases = vec![
        Case {
            name: "single query - no error",
            outcomes: vec![Outcome::Series(some_series())],
            expected_status: 200,
            expected_content_type: "",
        },
        Case {
            name: "single query - empty series set",
            outcomes: vec![Outcome::Empty],
            expected_status: 200,
            expected_content_type: "",
        },
        Case {
            name: "single query - validation error",
            outcomes: vec![Outcome::Validation],
            expected_status: 400,
            expected_content_type: "text/plain",
        },
        Case {
            name: "single query - validation error while iterating samples",
            outcomes: vec![Outcome::Validation],
            expected_status: 400,
            expected_content_type: "text/plain",
        },
        Case {
            name: "single query - promQL storage error",
            outcomes: vec![Outcome::Storage],
            expected_status: 500,
            expected_content_type: "text/plain",
        },
        Case {
            name: "single query - promQL storage error while iterating samples",
            outcomes: vec![Outcome::Storage],
            expected_status: 500,
            expected_content_type: "text/plain",
        },
        Case {
            name: "multiple queries - first query fails",
            outcomes: vec![Outcome::Storage, Outcome::Series(some_series())],
            expected_status: 500,
            expected_content_type: "text/plain",
        },
        Case {
            name: "multiple queries - second query fails",
            outcomes: vec![Outcome::Series(some_series()), Outcome::Storage],
            expected_status: 500,
            expected_content_type: "text/plain",
        },
        Case {
            name: "multiple queries - both succeed",
            outcomes: vec![
                Outcome::Series(some_series()),
                Outcome::Series(some_more_series()),
            ],
            expected_status: 200,
            expected_content_type: "",
        },
    ];

    for case in cases {
        let outcomes = Arc::new(case.outcomes);
        let query_count = outcomes.len();
        let samples_outcomes = Arc::clone(&outcomes);
        let sample_calls = Arc::new(AtomicUsize::new(0));
        let chunk_calls = Arc::new(AtomicUsize::new(0));
        let queryable = {
            let sample_calls = Arc::clone(&sample_calls);
            let samples_outcomes = Arc::clone(&samples_outcomes);
            let chunk_calls = Arc::clone(&chunk_calls);
            let chunk_outcomes = Arc::clone(&outcomes);
            MockQueryable {
                querier: Arc::new(move |_, _| {
                    let index = sample_calls.fetch_add(1, Ordering::SeqCst);
                    if index >= query_count {
                        return Err("unexpected extra query call".into());
                    }
                    match &samples_outcomes[index] {
                        Outcome::Validation => Err("the query time range exceeds the limit (query length: 1h0m0s, limit: 1m0s) (err-mimir-max-query-length). To adjust the related per-tenant limit, configure -querier.max-partial-query-length, or contact your service administrator.".into()),
                        Outcome::Storage => Err("cannot reach ingesters".into()),
                        Outcome::Empty => Ok(Box::new(MockQuerier {
                            select_fn: Arc::new(|_, _, _| Box::new(MockChunkAsSeries { series: Vec::new() })),
                            closed: Arc::new(AtomicUsize::new(0)),
                        })),
                        Outcome::Series(series) => {
                            let series = series.clone();
                            Ok(Box::new(MockQuerier {
                                select_fn: Arc::new(move |_, _, _| {
                                    new_concrete_series_set_from_sorted_series(series.clone())
                                }),
                                closed: Arc::new(AtomicUsize::new(0)),
                            }))
                        }
                    }
                }),
                chunk_querier: Arc::new(move |_, _| {
                    let index = chunk_calls.fetch_add(1, Ordering::SeqCst);
                    if index >= query_count {
                        return Err("unexpected extra query call".into());
                    }
                    match &chunk_outcomes[index] {
                        Outcome::Validation => Err("the query time range exceeds the limit (query length: 1h0m0s, limit: 1m0s) (err-mimir-max-query-length). To adjust the related per-tenant limit, configure -querier.max-partial-query-length, or contact your service administrator.".into()),
                        Outcome::Storage => Err("cannot reach ingesters".into()),
                        Outcome::Empty => Ok(Box::new(MockChunkQuerier {
                            select_fn: Arc::new(|_, _, _| {
                                Box::new(MockChunkSet { series: vec![], index: -1, err: None })
                            }),
                            closed: Arc::new(AtomicUsize::new(0)),
                        })),
                        Outcome::Series(series) => {
                            let series = series.clone();
                            Ok(Box::new(MockChunkQuerier {
                                select_fn: Arc::new(move |_, _, _| {
                                    let chunk_series = series
                                        .iter()
                                        .map(|s| {
                                            let labels = s.labels();
                                            let mut iter = s.iterator();
                                            let mut samples = Vec::new();
                                            loop {
                                                match iter.next() {
                                                    mimir_tsdb::chunkenc::ValueType::None => break,
                                                    mimir_tsdb::chunkenc::ValueType::Float => samples.push(iter.at()),
                                                    _ => {}
                                                }
                                            }
                                            let chunk = if samples.is_empty() {
                                                float_chunk(&[0], &[0.0])
                                            } else {
                                                float_chunk_with(&samples)
                                            };
                                            Arc::new(MockChunkSeries {
                                                labels,
                                                chunks: vec![RemoteChunkMeta {
                                                    min_time: samples.first().map(|s| s.0).unwrap_or(0),
                                                    max_time: samples.last().map(|s| s.0).unwrap_or(0),
                                                    chunk,
                                                }],
                                                fail: false,
                                            }) as Arc<dyn RemoteChunkSeries>
                                        })
                                        .collect::<Vec<_>>();
                                    Box::new(MockChunkSet { series: chunk_series, index: -1, err: None })
                                }),
                                closed: Arc::new(AtomicUsize::new(0)),
                            }))
                        }
                    }
                }),
            }
        };

        let queries = (0..query_count)
            .map(|i| Query {
                start_timestamp_ms: i as i64 * 10,
                end_timestamp_ms: (i as i64 + 1) * 10,
                ..Default::default()
            })
            .collect::<Vec<_>>();

        let sample_response = handle_remote_read(
            &request_body(queries.clone(), vec![ReadResponseType::Samples]),
            &queryable,
            1024 * 1024,
            0,
            None,
        );
        assert_eq!(
            sample_response.status, case.expected_status,
            "{} samples",
            case.name
        );
        if case.expected_content_type.is_empty() {
            assert_eq!(
                sample_response.header("Content-Type"),
                Some("application/x-protobuf"),
                "{} samples",
                case.name
            );
        } else {
            assert_eq!(
                sample_response.header("Content-Type"),
                Some("text/plain"),
                "{} samples",
                case.name
            );
        }

        let stream_response = handle_remote_read(
            &request_body(queries, vec![ReadResponseType::StreamedXorChunks]),
            &queryable,
            1024 * 1024,
            0,
            None,
        );
        assert_eq!(
            stream_response.status, case.expected_status,
            "{} streamed",
            case.name
        );
        if case.expected_content_type.is_empty() {
            assert_eq!(
                stream_response.header("Content-Type"),
                Some(mimir_querier::api::CONTENT_TYPE_REMOTE_READ_STREAMED_CHUNKS),
                "{} streamed",
                case.name
            );
        } else {
            assert_eq!(
                stream_response.header("Content-Type"),
                Some("text/plain"),
                "{} streamed",
                case.name
            );
        }
    }
}

struct MockChunkAsSeries {
    series: Vec<Arc<dyn Series>>,
}

impl SeriesSet for MockChunkAsSeries {
    fn next(&mut self) -> bool {
        self.series.first().is_some()
    }
    fn at(&mut self) -> Option<Arc<dyn Series>> {
        self.series.first().cloned()
    }
    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        None
    }
    fn warnings(&self) -> Annotations {
        Annotations::new()
    }
}

// Upstream: pkg/querier/remote_read_test.go::TestQueryFromRemoteReadQuery
#[test]
fn test_query_from_remote_read_query() {
    let base = Query {
        start_timestamp_ms: 1000,
        end_timestamp_ms: 2000,
        matchers: vec![RemoteLabelMatcher {
            r#type: 0,
            name: "__name__".into(),
            value: "metric".into(),
        }],
        hints: None,
    };
    let with_hints = Query {
        hints: Some(ReadHints {
            start_ms: 500,
            end_ms: 1500,
            ..Default::default()
        }),
        ..base.clone()
    };
    let with_zero_hints = Query {
        hints: Some(ReadHints::default()),
        ..base.clone()
    };
    let cases = vec![
        (
            "remote read request query without hints",
            base,
            1000,
            2000,
            1000,
            2000,
            1000,
            2000,
        ),
        (
            "remote read request query with hints",
            with_hints,
            1000,
            2000,
            500,
            1500,
            500,
            1500,
        ),
        (
            "remote read request query with zero-value hints",
            with_zero_hints,
            1000,
            2000,
            1000,
            2000,
            1000,
            2000,
        ),
    ];
    for (name, query, start, end, min_t, max_t, hint_start, hint_end) in cases {
        let plan = query_from_remote_read_query(&query).unwrap();
        assert_eq!(plan.start, start, "{name}");
        assert_eq!(plan.end, end, "{name}");
        assert_eq!(plan.min_t, min_t, "{name}");
        assert_eq!(plan.max_t, max_t, "{name}");
        assert_eq!(plan.hints.start, hint_start, "{name}");
        assert_eq!(plan.hints.end, hint_end, "{name}");
        assert_eq!(plan.matchers.len(), 1, "{name}");
        assert_eq!(plan.matchers[0].name, "__name__", "{name}");
        assert_eq!(plan.matchers[0].value, "metric", "{name}");
    }
}

// Upstream: pkg/querier/remote_read_test.go::TestRemoteReadHandler_ConcurrencyLimit
#[test]
fn test_remote_read_handler_concurrency_limit() {
    let concurrent = Arc::new(AtomicUsize::new(0));
    let max_observed = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
    let cases = [
        (
            "unlimited concurrency (0) allows all queries to run concurrently",
            5usize,
            0usize,
            5usize,
        ),
        (
            "concurrency limit of 2 restricts to 2 concurrent queries",
            5,
            2,
            2,
        ),
        ("concurrency limit of 1 serializes all queries", 3, 1, 1),
    ];

    for (name, queries, max_concurrency, expected) in cases {
        concurrent.store(0, Ordering::SeqCst);
        max_observed.store(0, Ordering::SeqCst);
        let (lock, cvar) = &*gate;
        *lock.lock().unwrap() = false;
        let concurrent_select = Arc::clone(&concurrent);
        let max_observed_select = Arc::clone(&max_observed);
        let gate_select = Arc::clone(&gate);
        let queryable = boxed_queryable(
            Arc::new(move || {
                let concurrent = Arc::clone(&concurrent_select);
                let max_observed = Arc::clone(&max_observed_select);
                let gate = Arc::clone(&gate_select);
                Ok(Box::new(MockQuerier {
                    select_fn: Arc::new(move |_, _, _| {
                        let current = concurrent.fetch_add(1, Ordering::SeqCst) + 1;
                        max_observed.fetch_max(current, Ordering::SeqCst);
                        let (lock, cvar) = &*gate;
                        let mut released = lock.lock().unwrap();
                        while !*released {
                            released = cvar.wait(released).unwrap();
                        }
                        concurrent.fetch_sub(1, Ordering::SeqCst);
                        new_concrete_series_set_from_unsorted_series(vec![concrete_series(
                            &["foo", "bar"],
                            &[(1, 1.0)],
                            vec![],
                        )])
                    }),
                    closed: Arc::new(AtomicUsize::new(0)),
                }))
            }),
            Arc::new(|| Err("not used".into())),
        );
        let body = request_body(
            (0..queries)
                .map(|_| Query {
                    start_timestamp_ms: 1,
                    end_timestamp_ms: 10,
                    matchers: vec![RemoteLabelMatcher {
                        r#type: 0,
                        name: "__name__".into(),
                        value: "test_metric".into(),
                    }],
                    hints: None,
                })
                .collect(),
            vec![ReadResponseType::Samples],
        );
        let handle = std::thread::spawn(move || {
            handle_remote_read(
                &body,
                &queryable,
                MAX_REMOTE_READ_FRAME_BYTES,
                max_concurrency,
                None,
            )
        });

        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        loop {
            let observed = max_observed.load(Ordering::SeqCst);
            if observed == expected {
                break;
            }
            assert!(
                observed < expected,
                "{name}: observed {observed} > {expected}"
            );
            assert!(
                std::time::Instant::now() < deadline,
                "{name}: timed out waiting for concurrency"
            );
            std::thread::yield_now();
        }
        *lock.lock().unwrap() = true;
        cvar.notify_all();
        let response = handle.join().unwrap();
        assert_eq!(response.status, 200, "{name}");
        assert_eq!(max_observed.load(Ordering::SeqCst), expected, "{name}");
    }
}

#[test]
fn test_chunked_frame_codec_round_trip() {
    let response = ChunkedReadResponse {
        chunked_series: vec![remote_read::ChunkedSeries {
            labels: vec![LabelPair::from_static("foo", "bar")],
            chunks: vec![RemoteChunk {
                min_time_ms: 1,
                max_time_ms: 2,
                r#type: 1,
                data: vec![1, 2, 3],
            }],
        }],
        query_index: 7,
    };
    let frame = build_chunk_frame(
        7,
        response.chunked_series[0].labels.clone(),
        response.chunked_series[0].chunks.clone(),
    )
    .unwrap();
    let mut encoded = Vec::new();
    write_chunked_frame(&mut encoded, &frame);
    let decoded = read_chunked_frames(&encoded, 1024).unwrap();
    let parsed = ChunkedReadResponse::decode(decoded[0].as_slice()).unwrap();
    assert_eq!(parsed, response);
    assert_eq!(
        negotiate_response_type(&[]).unwrap(),
        ReadResponseType::Samples
    );
    assert_eq!(
        negotiate_response_type(&[99, 1]).unwrap(),
        ReadResponseType::StreamedXorChunks
    );
    assert!(negotiate_response_type(&[99]).is_err());
    assert_eq!(remote_read_error_status_code("context canceled"), 499);
    assert_eq!(remote_read_error_status_code("boom"), 500);
}

#[test]
fn p1_19_remote_read_maps_limit_errors_to_http_400() {
    assert_eq!(
        remote_read_error_status_code("the query hit the max number of series limit"),
        400
    );
    assert_eq!(
        remote_read_error_status_code(
            "the query exceeded the maximum number of chunks (err-mimir-max-chunks-per-query)"
        ),
        400
    );
    assert_eq!(
        remote_read_error_status_code(
            "the estimated number of chunks for the query exceeded the maximum allowed"
        ),
        400
    );
    assert_eq!(
        remote_read_error_status_code("unexpected disk io failure"),
        500
    );
}

#[test]
fn remote_read_non_limit_mimir_errors_are_http_500() {
    assert_eq!(
        remote_read_error_status_code(
            "failed to fetch some blocks (err-mimir-store-consistency-check-failed). The failed blocks are: x"
        ),
        500
    );
    assert_eq!(
        remote_read_error_status_code(
            "the bucket index is too old (err-mimir-bucket-index-too-old)"
        ),
        500
    );
    assert_eq!(
        remote_read_error_status_code("exceeded (err-mimir-max-chunks-per-query)"),
        400
    );
}
