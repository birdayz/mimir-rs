//! Ported from github.com/grafana/mimir/pkg/distributor/query_test.go,
//! query_compartments_test.go and query_ingest_storage_test.go.

#![allow(dead_code, unused_imports, unused_variables)]

include!("../src/query_test_support.rs");

fn mock_series_responses(series: &[(&str, &str)]) -> Vec<QueryStreamResponse> {
    let mut responses = Vec::new();
    let mut chunks = Vec::new();
    for (idx, (name, value)) in series.iter().enumerate() {
        responses.push(QueryStreamResponse {
            streaming_series: vec![mimir_proto::ingesterpb::QueryStreamSeries {
                labels: labels(&[(METRIC_NAME, name), ("bar", "baz"), ("sample", "0")]),
                chunk_count: 1,
            }],
            ..Default::default()
        });
        chunks.push(mimir_proto::ingesterpb::QueryStreamSeriesChunks {
            series_index: idx as u64,
            chunks: vec![mimir_proto::ingesterpb::Chunk {
                start_timestamp_ms: 0,
                end_timestamp_ms: 0,
                encoding: 0,
                data: bytes::Bytes::from(vec![b'x'; value.len()]),
            }],
        });
    }
    responses.push(QueryStreamResponse {
        is_end_of_series_stream: true,
        ..Default::default()
    });
    responses.push(QueryStreamResponse {
        streaming_series_chunks: chunks,
        ..Default::default()
    });
    responses
}

fn mock_ingester_with_series(series: &[(&str, &str)]) -> Arc<MockIngester> {
    let ing = Arc::new(MockIngester::new());
    ing.state.lock().unwrap().query_stream_responses = mock_series_responses(series);
    ing
}

fn set_query_stream_responses(ing: &Arc<MockIngester>, responses: Vec<QueryStreamResponse>) {
    ing.state.lock().unwrap().query_stream_responses = responses;
}

fn set_query_stream_error(ing: &Arc<MockIngester>, err: &str) {
    ing.state.lock().unwrap().query_stream_error = Some(err.to_string());
}

fn test_reader() -> Arc<AsyncMutex<SeriesChunksStreamReader>> {
    let (_tx, rx) = watch::channel(false);
    struct Empty;
    #[mimir_proto::tonic::async_trait]
    impl QueryStreamClient for Empty {
        async fn recv(&mut self) -> Result<Option<QueryStreamResponse>, StreamError> {
            Ok(None)
        }
        fn close_send(&mut self) {}
    }
    Arc::new(AsyncMutex::new(SeriesChunksStreamReader::new(
        rx,
        Box::new(Empty),
        "test",
        0,
        Arc::new(QueryLimiter::new(0, 0, 0, 0)),
        Arc::new(MemoryConsumptionTracker::unlimited()),
        Arc::new(|| {}),
    )))
}

fn ingester_result(
    reader: Arc<AsyncMutex<SeriesChunksStreamReader>>,
    series: Vec<mimir_proto::compat::PromLabels>,
) -> IngesterQueryResult {
    IngesterQueryResult {
        streaming_series: SeriesChunksStream {
            stream_reader: Some(reader),
            series,
        },
    }
}

fn compartment_router() -> Arc<mimir_common::compartments::Router> {
    Arc::new(mimir_common::compartments::Router::new(2))
}

fn metric_names_by_compartment(
    router: &mimir_common::compartments::Router,
    tenant: &str,
    num_compartments: usize,
) -> Vec<String> {
    let mut out = vec![String::new(); num_compartments];
    let mut remaining = num_compartments;
    for i in 0..1000 {
        let name = format!("metric_{i}");
        let c = router.compartment_for_metric(tenant, &name);
        if out[c].is_empty() {
            out[c] = name;
            remaining -= 1;
            if remaining == 0 {
                return out;
            }
        }
    }
    panic!("could not find a metric name for every compartment");
}

fn compartments_hit_histogram() -> Histogram {
    Histogram::with_opts(
        HistogramOpts::new("cortex_querier_compartments_hit_per_query", "test")
            .buckets(vec![1.0, 2.0]),
    )
    .expect("histogram")
}

fn histogram_count_sum(hist: &Histogram) -> (u64, f64) {
    let metric = hist.metric();
    let proto = metric.get_histogram();
    (proto.get_sample_count(), proto.get_sample_sum())
}

fn mirim_partition_ring(
    desc: PartitionRingDesc,
    instances: Vec<InstanceDesc>,
    replication_factor: usize,
    heartbeat_timeout: Duration,
) -> Arc<dyn QueryPartitionRing> {
    let partition_ring = PartitionRing::new(desc).expect("partition ring");
    let ring = test_ring(instances, replication_factor);
    Arc::new(mimir_distributor::query::MimirPartitionRing::new(
        PartitionInstanceRing::new(
            Arc::new(StaticPartitionRingReader::new(partition_ring)),
            ring,
            heartbeat_timeout,
        ),
        heartbeat_timeout,
    ))
}

fn instance_for(zone: &str, id: usize) -> InstanceDesc {
    instance(
        &format!("ingester-{zone}-{id}"),
        zone,
        InstanceState::Active,
        vec![1000 + id as u32],
    )
}

fn query_config_ingest_storage() -> QueryConfig {
    QueryConfig {
        ingest_storage_enabled: true,
        shuffle_sharding_enabled: false,
        ..Default::default()
    }
}

fn query_stream_with_limiter<'a>(
    d: &'a DistributorQuery,
    ctx: &'a QueryContext,
    limiter: Arc<QueryLimiter>,
    matchers: &'a [PromLabelMatcher],
) -> impl std::future::Future<
    Output = Result<CombinedQueryStreamResponse, mimir_distributor::query::QueryError>,
> + 'a {
    mimir_proto::client::streaming::with_query_limiter(limiter, async move {
        with_query_context(d.query_stream(ctx, &new_query_metrics(), i64::MIN, i64::MAX, matchers))
            .await
    })
}

fn sample_labels(name: &str) -> Vec<LabelPair> {
    labels(&[(METRIC_NAME, name), ("bar", "baz"), ("sample", "0")])
}

fn empty_query_result() -> IngesterQueryResult {
    IngesterQueryResult {
        streaming_series: SeriesChunksStream {
            stream_reader: None,
            series: Vec::new(),
        },
    }
}

fn sorted_names(mut names: Vec<String>) -> Vec<String> {
    names.sort();
    names
}

// Upstream: pkg/distributor/query_test.go::TestDistributor_QueryExemplars
#[test]
fn test_distributor_query_exemplars() {
    let now = 1_700_000_000_000i64;
    let fixture = |name: &str, namespace: &str, trace: &str, value: f64| {
        timeseries(
            &[(METRIC_NAME, name), ("namespace", namespace)],
            vec![exemplar(&[("trace_id", trace)], now, value)],
        )
    };
    let fixtures = [
        fixture("series_1", "a", "A", 1.0),
        fixture("series_1", "b", "B", 2.0),
        fixture("series_2", "a", "C", 3.0),
        fixture("series_2", "b", "D", 4.0),
    ];

    let cases: Vec<(&str, Vec<PromLabelMatcher>, Vec<usize>, usize)> = vec![
        (
            "should return an empty response if no series match",
            vec![name_matcher("unknown")],
            vec![],
            5,
        ),
        (
            "should filter series by single matcher",
            vec![name_matcher("series_1")],
            vec![0, 1],
            5,
        ),
        (
            "should filter metrics by multiple matchers",
            vec![name_matcher("series_1"), matcher("namespace", "a")],
            vec![0],
            5,
        ),
        (
            "should query only ingesters belonging to tenant's shard if shuffle shard size is set",
            vec![name_matcher("series_1")],
            vec![0, 1],
            3,
        ),
        (
            "should query all ingesters when shuffle sharding is disabled",
            vec![name_matcher("series_1")],
            vec![0, 1],
            5,
        ),
    ];

    let rt = tokio::runtime::Runtime::new().expect("runtime");
    for (name, matchers, expected, expected_ingesters) in cases {
        let ingesters: Vec<Arc<MockIngester>> = (0..5)
            .map(|_| {
                let ing = Arc::new(MockIngester::new());
                ing.state.lock().unwrap().query_exemplars_response = ExemplarQueryResponse {
                    timeseries: fixtures.to_vec(),
                };
                ing
            })
            .collect();
        let pool = Arc::new(Pool {
            ingesters: ingesters
                .iter()
                .enumerate()
                .map(|(i, ing)| {
                    (
                        format!("ingester-{i}"),
                        ing.clone() as Arc<dyn IngesterQueryClient>,
                    )
                })
                .collect(),
        });
        let ring = TestRing {
            replication_sets: vec![ReplicationSet {
                instances: (0..5)
                    .map(|i| {
                        instance(
                            &format!("ingester-{i}"),
                            "zone-a",
                            InstanceState::Active,
                            vec![i as u32 + 1],
                        )
                    })
                    .collect(),
                max_errors: 4,
                max_unavailable_zones: 0,
                zone_awareness_enabled: false,
                partition_id: -1,
            }],
            replication_factor: 3,
            instances: 5,
            shard_size: 0,
            lookback: Duration::ZERO,
        };
        let limits = Limits {
            ingestion_shard_size: expected_ingesters,
            ..Default::default()
        };
        let d = DistributorQuery::new(
            QueryConfig {
                shuffle_sharding_enabled: expected_ingesters == 3,
                ..Default::default()
            },
            Arc::new(limits),
            Arc::new(ring),
            pool,
        );
        let matchers_sets = vec![matchers.as_slice()];
        let res = rt.block_on(with_query_context(d.query_exemplars(
            &query_context(),
            now,
            now,
            &matchers_sets,
        )));
        let res = res.unwrap_or_else(|e| panic!("{name}: {e}"));
        let expected_series: Vec<TimeSeries> = expected
            .into_iter()
            .map(|i| TimeSeries {
                labels: fixtures[i].labels.clone(),
                exemplars: fixtures[i].exemplars.clone(),
                ..Default::default()
            })
            .collect();
        let mut actual = res.timeseries;
        actual.sort_by_key(|ts| {
            ts.labels
                .iter()
                .map(|l| {
                    format!(
                        "{}={}",
                        l.name_str().unwrap_or(""),
                        l.value_str().unwrap_or("")
                    )
                })
                .collect::<Vec<_>>()
                .join(",")
        });
        assert_eq!(actual, expected_series, "{name}");
    }
}

fn mock_series_responses_with_labels(series: &[Vec<LabelPair>]) -> Vec<QueryStreamResponse> {
    let mut responses = Vec::new();
    let mut chunks = Vec::new();
    for (idx, labels) in series.iter().enumerate() {
        responses.push(QueryStreamResponse {
            streaming_series: vec![mimir_proto::ingesterpb::QueryStreamSeries {
                labels: labels.clone(),
                chunk_count: 1,
            }],
            ..Default::default()
        });
        chunks.push(mimir_proto::ingesterpb::QueryStreamSeriesChunks {
            series_index: idx as u64,
            chunks: vec![mimir_proto::ingesterpb::Chunk {
                start_timestamp_ms: 0,
                end_timestamp_ms: 0,
                encoding: 0,
                data: bytes::Bytes::from_static(b"chunk"),
            }],
        });
    }
    responses.push(QueryStreamResponse {
        is_end_of_series_stream: true,
        ..Default::default()
    });
    responses.push(QueryStreamResponse {
        streaming_series_chunks: chunks,
        ..Default::default()
    });
    responses
}

fn series_labels(name: &str, sample: usize) -> Vec<LabelPair> {
    labels(&[
        (METRIC_NAME, name),
        ("bar", "baz"),
        ("sample", &sample.to_string()),
    ])
}

fn max_chunks_case(max_chunks: usize, max_estimated: usize, expected_error: &str, minimize: bool) {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let initial_series: Vec<Vec<LabelPair>> = (0..10).map(|i| series_labels("foo", i)).collect();
    let ingesters: Vec<Arc<MockIngester>> = (0..3)
        .map(|_| {
            let ing = Arc::new(MockIngester::new());
            set_query_stream_responses(&ing, mock_series_responses_with_labels(&initial_series));
            ing
        })
        .collect();
    let pool = Arc::new(Pool {
        ingesters: ingesters
            .iter()
            .enumerate()
            .map(|(i, ing)| {
                (
                    format!("ingester-{i}"),
                    ing.clone() as Arc<dyn IngesterQueryClient>,
                )
            })
            .collect(),
    });
    let ring = TestRing {
        replication_sets: vec![ReplicationSet {
            instances: (0..3)
                .map(|i| {
                    instance(
                        &format!("ingester-{i}"),
                        "zone-a",
                        InstanceState::Active,
                        vec![i as u32 + 1],
                    )
                })
                .collect(),
            max_errors: 2,
            max_unavailable_zones: 0,
            zone_awareness_enabled: false,
            partition_id: -1,
        }],
        replication_factor: 3,
        instances: 3,
        shard_size: 0,
        lookback: Duration::ZERO,
    };
    let d = DistributorQuery::new(
        QueryConfig {
            minimize_ingester_requests: minimize,
            ..Default::default()
        },
        Arc::new(Limits::default()),
        Arc::new(ring),
        pool,
    );
    let matchers = [PromLabelMatcher::must_new(
        PromMatchType::MatchRegexp,
        METRIC_NAME,
        ".+",
    )];
    let limiter = Arc::new(QueryLimiter::new(0, 0, max_chunks, max_estimated));
    let res = rt.block_on(query_stream_with_limiter(
        &d,
        &query_context(),
        limiter,
        &matchers,
    ));
    assert!(
        res.is_ok(),
        "query at limit should succeed: {:?}",
        res.err()
    );
    let mut all_series = initial_series;
    all_series.extend((0..30).map(|i| series_labels(&format!("another_series_{i}"), 0)));
    for ing in &ingesters {
        set_query_stream_responses(ing, mock_series_responses_with_labels(&all_series));
    }
    let limiter = Arc::new(QueryLimiter::new(0, 0, max_chunks, max_estimated));
    let res = rt.block_on(query_stream_with_limiter(
        &d,
        &query_context(),
        limiter,
        &matchers,
    ));
    let err = match res {
        Ok(_) => panic!("expected limit error"),
        Err(e) => query_error_string(&e),
    };
    assert!(err.contains(expected_error), "got: {err}");
    if minimize {
        let calls: usize = ingesters.iter().map(|i| i.calls()).sum();
        assert!(calls <= 2, "called {calls} ingesters");
    }
}

// Upstream: pkg/distributor/query_test.go::TestDistributor_QueryStream_ShouldReturnErrorIfMaxChunksPerQueryLimitIsReached
#[test]
fn test_distributor_query_stream_max_chunks_limit() {
    for (name, max_chunks, max_estimated, expected) in [
        (
            "max chunks limit",
            30usize,
            0usize,
            "the query exceeded the maximum number of chunks",
        ),
        (
            "max estimated chunks limit",
            0,
            30,
            "the estimated number of chunks for the query exceeded the maximum allowed",
        ),
    ] {
        for minimize in [true, false] {
            eprintln!("{name} minimize={minimize}");
            max_chunks_case(max_chunks, max_estimated, expected, minimize);
        }
    }
}

fn max_series_case(minimize: bool) {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let initial_series: Vec<Vec<LabelPair>> = (0..10).map(|i| series_labels("foo", i)).collect();
    let ingesters: Vec<Arc<MockIngester>> = (0..3)
        .map(|_| {
            let ing = Arc::new(MockIngester::new());
            set_query_stream_responses(&ing, mock_series_responses_with_labels(&initial_series));
            ing
        })
        .collect();
    let pool = Arc::new(Pool {
        ingesters: ingesters
            .iter()
            .enumerate()
            .map(|(i, ing)| {
                (
                    format!("ingester-{i}"),
                    ing.clone() as Arc<dyn IngesterQueryClient>,
                )
            })
            .collect(),
    });
    let ring = TestRing {
        replication_sets: vec![ReplicationSet {
            instances: (0..3)
                .map(|i| {
                    instance(
                        &format!("ingester-{i}"),
                        "zone-a",
                        InstanceState::Active,
                        vec![i as u32 + 1],
                    )
                })
                .collect(),
            max_errors: 2,
            max_unavailable_zones: 0,
            zone_awareness_enabled: false,
            partition_id: -1,
        }],
        replication_factor: 3,
        instances: 3,
        shard_size: 0,
        lookback: Duration::ZERO,
    };
    let d = DistributorQuery::new(
        QueryConfig {
            minimize_ingester_requests: minimize,
            ..Default::default()
        },
        Arc::new(Limits::default()),
        Arc::new(ring),
        pool,
    );
    let matchers = [PromLabelMatcher::must_new(
        PromMatchType::MatchRegexp,
        METRIC_NAME,
        ".+",
    )];
    let limiter = Arc::new(QueryLimiter::new(10, 0, 0, 0));
    let res = rt.block_on(query_stream_with_limiter(
        &d,
        &query_context(),
        limiter,
        &matchers,
    ));
    assert!(
        res.is_ok(),
        "query at limit should succeed: {:?}",
        res.err()
    );

    let mut all_series = initial_series;
    all_series.push(series_labels("another_series", 0));
    for ing in &ingesters {
        set_query_stream_responses(ing, mock_series_responses_with_labels(&all_series));
    }
    let limiter = Arc::new(QueryLimiter::new(10, 0, 0, 0));
    let res = rt.block_on(query_stream_with_limiter(
        &d,
        &query_context(),
        limiter,
        &matchers,
    ));
    let err = match res {
        Ok(_) => panic!("expected limit error"),
        Err(e) => query_error_string(&e),
    };
    assert!(
        err.contains("the query exceeded the maximum number of series"),
        "got: {err}"
    );
    if minimize {
        let calls: usize = ingesters.iter().map(|i| i.calls()).sum();
        assert!(calls <= 4, "called {calls} ingesters");
    }
}

// Upstream: pkg/distributor/query_test.go::TestDistributor_QueryStream_ShouldReturnErrorIfMaxSeriesPerQueryLimitIsReached
#[test]
fn test_distributor_query_stream_max_series_limit() {
    for minimize in [true, false] {
        max_series_case(minimize);
    }
}

async fn count_stream_chunks(resp: &CombinedQueryStreamResponse) -> (usize, usize, Option<String>) {
    let mut count = 0;
    let mut size = 0;
    for series in &resp.streaming_series {
        for source in &series.sources {
            let mut reader = source.stream_reader.lock().await;
            match reader.get_chunks(source.series_index).await {
                Ok(chunks) => {
                    count += chunks.len();
                    size += chunks.iter().map(|c| c.encoded_len()).sum::<usize>();
                }
                Err(e) => return (0, 0, Some(e.to_string())),
            }
        }
    }
    (count, size, None)
}

// Upstream: pkg/distributor/query_test.go::TestDistributor_QueryStream_ShouldReturnErrorIfMaxChunkBytesPerQueryLimitIsReached
#[test]
fn test_distributor_query_stream_max_chunk_bytes_limit() {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let ing = Arc::new(MockIngester::new());
    set_query_stream_responses(&ing, mock_series_responses(&[("another_series", "1")]));
    let pool = Arc::new(Pool {
        ingesters: [(
            "ingester-0".to_string(),
            ing.clone() as Arc<dyn IngesterQueryClient>,
        )]
        .into_iter()
        .collect(),
    });
    let ring = TestRing {
        replication_sets: vec![ReplicationSet {
            instances: vec![instance(
                "ingester-0",
                "zone-a",
                InstanceState::Active,
                vec![1],
            )],
            max_errors: 0,
            max_unavailable_zones: 0,
            zone_awareness_enabled: false,
            partition_id: -1,
        }],
        replication_factor: 1,
        instances: 1,
        shard_size: 0,
        lookback: Duration::ZERO,
    };
    let d = DistributorQuery::new(
        QueryConfig::default(),
        Arc::new(Limits::default()),
        Arc::new(ring),
        pool,
    );
    let matchers = [PromLabelMatcher::must_new(
        PromMatchType::MatchRegexp,
        METRIC_NAME,
        ".+",
    )];

    let resp = rt
        .block_on(query_stream_with_limiter(
            &d,
            &query_context(),
            Arc::new(QueryLimiter::new(0, 0, 0, 0)),
            &matchers,
        ))
        .expect("initial query");
    let (_, chunk_size, err) = rt.block_on(count_stream_chunks(&resp));
    assert!(err.is_none(), "{err:?}");
    let max_bytes = 10 * chunk_size;

    set_query_stream_responses(
        &ing,
        mock_series_responses(&[
            ("another_series", "1"),
            ("foo0", "1"),
            ("foo1", "1"),
            ("foo2", "1"),
            ("foo3", "1"),
            ("foo4", "1"),
            ("foo5", "1"),
            ("foo6", "1"),
            ("foo7", "1"),
            ("foo8", "1"),
        ]),
    );
    let resp = rt
        .block_on(query_stream_with_limiter(
            &d,
            &query_context(),
            Arc::new(QueryLimiter::new(0, max_bytes, 0, 0)),
            &matchers,
        ))
        .expect("query at limit");
    assert_eq!(resp.streaming_series.len(), 10);
    let (_, _, err) = rt.block_on(count_stream_chunks(&resp));
    assert!(err.is_none(), "{err:?}");

    set_query_stream_responses(
        &ing,
        mock_series_responses(&[
            ("another_series", "1"),
            ("another_series_1", "1"),
            ("foo0", "1"),
            ("foo1", "1"),
            ("foo2", "1"),
            ("foo3", "1"),
            ("foo4", "1"),
            ("foo5", "1"),
            ("foo6", "1"),
            ("foo7", "1"),
            ("foo8", "1"),
        ]),
    );
    let resp = rt
        .block_on(query_stream_with_limiter(
            &d,
            &query_context(),
            Arc::new(QueryLimiter::new(0, max_bytes, 0, 0)),
            &matchers,
        ))
        .expect("query should return a response before chunks are read");
    let (_, _, err) = rt.block_on(count_stream_chunks(&resp));
    assert!(err.is_some(), "expected chunk bytes limit error");
}

// Upstream: pkg/distributor/query_test.go::TestDistributor_QueryStream_ShouldSuccessfullyRunOnSlowIngesterWithStreamingChunksIsEnabled
#[test]
fn test_distributor_query_stream_slow_ingester_with_streaming_chunks() {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    for ingest_storage in [false, true] {
        let ingesters: Vec<Arc<MockIngester>> = (0..3)
            .map(|i| {
                let series: Vec<(String, String)> = (0..20)
                    .map(|s| (format!("series_{s}"), i.to_string()))
                    .collect();
                let refs: Vec<(&str, &str)> = series
                    .iter()
                    .map(|(n, v)| (n.as_str(), v.as_str()))
                    .collect();
                mock_ingester_with_series(&refs)
            })
            .collect();
        let pool = Arc::new(Pool {
            ingesters: ingesters
                .iter()
                .enumerate()
                .map(|(i, ing)| {
                    (
                        format!("ingester-{i}"),
                        ing.clone() as Arc<dyn IngesterQueryClient>,
                    )
                })
                .collect(),
        });
        let ring: Arc<dyn QueryRing> = Arc::new(TestRing {
            replication_sets: vec![ReplicationSet {
                instances: (0..3)
                    .map(|i| {
                        instance(
                            &format!("ingester-{i}"),
                            "zone-a",
                            InstanceState::Active,
                            vec![i as u32 + 1],
                        )
                    })
                    .collect(),
                max_errors: 0,
                max_unavailable_zones: 0,
                zone_awareness_enabled: false,
                partition_id: -1,
            }],
            replication_factor: 1,
            instances: 3,
            shard_size: 0,
            lookback: Duration::ZERO,
        });
        let mut d = DistributorQuery::new(
            QueryConfig {
                ingest_storage_enabled: ingest_storage,
                ..Default::default()
            },
            Arc::new(Limits::default()),
            ring,
            pool,
        );
        if ingest_storage {
            let mut partitions = Vec::new();
            for pid in 0..3 {
                partitions.push((pid, PartitionState::PartitionActive, 0));
            }
            let mut owners = Vec::new();
            for pid in 0..3 {
                owners.push((format!("ingester-{pid}"), pid));
            }
            let mut desc = partition_ring_with(partitions, vec![]);
            for (owner, pid) in owners {
                desc.owners.insert(
                    owner.clone(),
                    OwnerDesc {
                        owned_partition: pid,
                        state: OwnerState::OwnerActive as i32,
                        updated_timestamp: 0,
                    },
                );
            }
            d = d.with_partition_rings(Arc::new(StaticPartitionRings::new(vec![
                mirim_partition_ring(
                    desc,
                    (0..3)
                        .map(|i| {
                            instance(
                                &format!("ingester-{i}"),
                                "zone-a",
                                InstanceState::Active,
                                vec![i as u32 + 1],
                            )
                        })
                        .collect(),
                    1,
                    Duration::from_secs(60),
                ),
            ])));
        }
        let matchers = [PromLabelMatcher::must_new(
            PromMatchType::MatchRegexp,
            METRIC_NAME,
            "series_.*",
        )];
        for _ in 0..3 {
            let resp = rt
                .block_on(query_stream_with_limiter(
                    &d,
                    &query_context(),
                    Arc::new(QueryLimiter::new(0, 0, 0, 0)),
                    &matchers,
                ))
                .expect("query");
            assert_eq!(resp.streaming_series.len(), 20);
            let (_, _, err) = rt.block_on(count_stream_chunks(&resp));
            assert!(err.is_none(), "{err:?}");
        }
    }
}

// Upstream: pkg/distributor/query_test.go::TestMergeExemplars
#[test]
fn test_merge_exemplars() {
    let now = 1_700_000_000_000i64;
    let exemplar1 = exemplar(&[("traceID", "trace-1")], now, 1.0);
    let exemplar2 = exemplar(&[("traceID", "trace-2")], now + 1, 2.0);
    let exemplar3 = exemplar(&[("traceID", "trace-3")], now + 4, 3.0);
    let exemplar4 = exemplar(&[("traceID", "trace-4")], now + 8, 7.0);
    let exemplar5 = exemplar(&[("traceID", "trace-4")], now, 7.0);
    let labels1 = labels(&[("label1", "foo1")]);
    let labels2 = labels(&[("label1", "foo2")]);
    let labels_without_prefix = labels(&[("region", "abc"), ("pod", "xyz")]);
    let labels_with_prefix = labels(&[("region", "abc-123"), ("pod", "xyz")]);

    struct Case {
        series_a: Vec<TimeSeries>,
        series_b: Vec<TimeSeries>,
        expected: Vec<TimeSeries>,
        non_reversible: bool,
    }
    let cases = [
        Case {
            series_a: vec![TimeSeries {
                labels: labels1.clone(),
                ..Default::default()
            }],
            series_b: vec![TimeSeries {
                labels: labels1.clone(),
                ..Default::default()
            }],
            expected: vec![TimeSeries {
                labels: labels1.clone(),
                ..Default::default()
            }],
            non_reversible: false,
        },
        Case {
            series_a: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![exemplar1.clone()],
                ..Default::default()
            }],
            series_b: vec![TimeSeries {
                labels: labels1.clone(),
                ..Default::default()
            }],
            expected: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![exemplar1.clone()],
                ..Default::default()
            }],
            non_reversible: false,
        },
        Case {
            series_a: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![exemplar1.clone()],
                ..Default::default()
            }],
            series_b: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![exemplar1.clone()],
                ..Default::default()
            }],
            expected: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![exemplar1.clone()],
                ..Default::default()
            }],
            non_reversible: false,
        },
        Case {
            series_a: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![exemplar1.clone(), exemplar2.clone(), exemplar3.clone()],
                ..Default::default()
            }],
            series_b: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![exemplar1.clone(), exemplar3.clone(), exemplar4.clone()],
                ..Default::default()
            }],
            expected: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![
                    exemplar1.clone(),
                    exemplar2.clone(),
                    exemplar3.clone(),
                    exemplar4.clone(),
                ],
                ..Default::default()
            }],
            non_reversible: false,
        },
        Case {
            series_a: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![exemplar1.clone(), exemplar2.clone(), exemplar3.clone()],
                ..Default::default()
            }],
            series_b: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![exemplar5.clone(), exemplar3.clone(), exemplar4.clone()],
                ..Default::default()
            }],
            expected: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![
                    exemplar1.clone(),
                    exemplar2.clone(),
                    exemplar3.clone(),
                    exemplar4.clone(),
                ],
                ..Default::default()
            }],
            non_reversible: true,
        },
        Case {
            series_a: vec![TimeSeries {
                labels: labels1.clone(),
                exemplars: vec![exemplar1.clone(), exemplar2.clone()],
                ..Default::default()
            }],
            series_b: vec![TimeSeries {
                labels: labels2.clone(),
                exemplars: vec![exemplar3.clone(), exemplar4.clone()],
                ..Default::default()
            }],
            expected: vec![
                TimeSeries {
                    labels: labels1.clone(),
                    exemplars: vec![exemplar1.clone(), exemplar2.clone()],
                    ..Default::default()
                },
                TimeSeries {
                    labels: labels2.clone(),
                    exemplars: vec![exemplar3.clone(), exemplar4.clone()],
                    ..Default::default()
                },
            ],
            non_reversible: false,
        },
        Case {
            series_a: vec![
                TimeSeries {
                    labels: labels1.clone(),
                    exemplars: vec![exemplar1.clone(), exemplar2.clone()],
                    ..Default::default()
                },
                TimeSeries {
                    labels: labels2.clone(),
                    exemplars: vec![exemplar3.clone()],
                    ..Default::default()
                },
            ],
            series_b: vec![TimeSeries {
                labels: labels2.clone(),
                exemplars: vec![exemplar4.clone()],
                ..Default::default()
            }],
            expected: vec![
                TimeSeries {
                    labels: labels1.clone(),
                    exemplars: vec![exemplar1.clone(), exemplar2.clone()],
                    ..Default::default()
                },
                TimeSeries {
                    labels: labels2.clone(),
                    exemplars: vec![exemplar3.clone(), exemplar4.clone()],
                    ..Default::default()
                },
            ],
            non_reversible: false,
        },
        Case {
            series_a: vec![TimeSeries {
                labels: labels_without_prefix.clone(),
                exemplars: vec![exemplar1.clone(), exemplar2.clone()],
                ..Default::default()
            }],
            series_b: vec![TimeSeries {
                labels: labels_with_prefix.clone(),
                exemplars: vec![exemplar3.clone(), exemplar4.clone()],
                ..Default::default()
            }],
            expected: vec![
                TimeSeries {
                    labels: labels_without_prefix.clone(),
                    exemplars: vec![exemplar1.clone(), exemplar2.clone()],
                    ..Default::default()
                },
                TimeSeries {
                    labels: labels_with_prefix.clone(),
                    exemplars: vec![exemplar3.clone(), exemplar4.clone()],
                    ..Default::default()
                },
            ],
            non_reversible: false,
        },
    ];

    for (i, case) in cases.iter().enumerate() {
        let a = ExemplarQueryResponse {
            timeseries: case.series_a.clone(),
        };
        let b = ExemplarQueryResponse {
            timeseries: case.series_b.clone(),
        };
        let merged = merge_exemplar_query_responses(&[a.clone(), b.clone()]);
        assert_eq!(merged.timeseries, case.expected, "case {i}");
        if !case.non_reversible {
            let merged = merge_exemplar_query_responses(&[b, a]);
            assert_eq!(merged.timeseries, case.expected, "case {i} reversed");
        }
    }
}

fn label_values_map(names: &[(&str, &str)]) -> Vec<mimir_proto::compat::PromLabels> {
    names.iter().map(|(n, v)| prom_labels(&[(n, v)])).collect()
}

// Upstream: pkg/distributor/query_test.go::TestMergingAndSortingSeries
#[test]
fn test_merging_and_sorting_series() {
    let ingester1 = test_reader();
    let ingester2 = test_reader();
    let ingester3 = test_reader();
    let single = |reader: Arc<AsyncMutex<SeriesChunksStreamReader>>, name: &str, value: &str| {
        ingester_result(reader, label_values_map(&[(name, value)]))
    };

    type MergeCase = (
        &'static str,
        Vec<IngesterQueryResult>,
        Vec<(Vec<(&'static str, &'static str)>, Vec<(usize, u64)>)>,
    );
    let cases: Vec<MergeCase> = vec![
        ("no ingesters", vec![], vec![]),
        ("single ingester, no streaming series", vec![empty_query_result()], vec![]),
        (
            "single ingester, no series",
            vec![IngesterQueryResult {
                streaming_series: SeriesChunksStream {
                    stream_reader: Some(ingester1.clone()),
                    series: vec![],
                },
            }],
            vec![],
        ),
        (
            "single ingester, single series",
            vec![single(ingester1.clone(), "some-label", "some-value")],
            vec![(vec![("some-label", "some-value")], vec![(0, 0)])],
        ),
        (
            "multiple ingesters, each with single series",
            vec![
                single(ingester1.clone(), "some-label", "some-value"),
                single(ingester2.clone(), "some-label", "some-value"),
                single(ingester3.clone(), "some-label", "some-value"),
            ],
            vec![(vec![("some-label", "some-value")], vec![(0, 0), (1, 0), (2, 0)])],
        ),
        (
            "multiple ingesters, each with different series",
            vec![
                single(ingester1.clone(), "some-label", "value-a"),
                single(ingester2.clone(), "some-label", "value-b"),
                single(ingester3.clone(), "some-label", "value-c"),
            ],
            vec![
                (vec![("some-label", "value-a")], vec![(0, 0)]),
                (vec![("some-label", "value-b")], vec![(1, 0)]),
                (vec![("some-label", "value-c")], vec![(2, 0)]),
            ],
        ),
        (
            "multiple ingesters, each with different series, with earliest ingesters having last series",
            vec![
                single(ingester3.clone(), "some-label", "value-c"),
                single(ingester2.clone(), "some-label", "value-b"),
                single(ingester1.clone(), "some-label", "value-a"),
            ],
            vec![
                (vec![("some-label", "value-a")], vec![(2, 0)]),
                (vec![("some-label", "value-b")], vec![(1, 0)]),
                (vec![("some-label", "value-c")], vec![(0, 0)]),
            ],
        ),
        (
            "multiple ingesters, each with multiple series",
            vec![
                ingester_result(
                    ingester1.clone(),
                    label_values_map(&[("label-a", "value-a"), ("label-b", "value-a")]),
                ),
                ingester_result(
                    ingester2.clone(),
                    label_values_map(&[("label-a", "value-b"), ("label-b", "value-a")]),
                ),
                ingester_result(
                    ingester3.clone(),
                    label_values_map(&[("label-a", "value-c"), ("label-b", "value-a")]),
                ),
            ],
            vec![
                (vec![("label-a", "value-a")], vec![(0, 0)]),
                (vec![("label-a", "value-b")], vec![(1, 0)]),
                (vec![("label-a", "value-c")], vec![(2, 0)]),
                (vec![("label-b", "value-a")], vec![(0, 1), (1, 1), (2, 1)]),
            ],
        ),
    ];

    for (name, results, expected) in cases {
        let actual = merge_series_chunk_streams(&results, 1);
        assert_eq!(actual.len(), expected.len(), "{name}");
        for (series, (expected_labels, expected_sources)) in actual.iter().zip(expected.iter()) {
            assert_eq!(
                series.labels,
                prom_labels(expected_labels),
                "{name}: series labels"
            );
            let mut got: Vec<(usize, u64)> = series
                .sources
                .iter()
                .map(|s| {
                    let idx = results
                        .iter()
                        .position(|r| {
                            r.streaming_series
                                .stream_reader
                                .as_ref()
                                .is_some_and(|reader| Arc::ptr_eq(reader, &s.stream_reader))
                        })
                        .expect("source reader");
                    (idx, s.series_index)
                })
                .collect();
            got.sort();
            let mut want = expected_sources.clone();
            want.sort();
            assert_eq!(got, want, "{name}: sources");
        }
    }
}

// Upstream: pkg/distributor/query_compartments_test.go::TestDistributor_QueryStream_ShouldSupportCompartments
#[test]
fn test_distributor_query_stream_supports_compartments() {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let tenant = "user";
    let router = compartment_router();
    let metric_for_compartment = metric_names_by_compartment(&router, tenant, 2);

    let mut rings = Vec::new();
    let mut ingesters = Vec::new();
    for (c, metric) in metric_for_compartment.iter().enumerate() {
        let inst = instance_for("zone-a", c);
        let ing = mock_ingester_with_series(&[(metric, "1")]);
        ingesters.push((inst.addr.clone(), ing as Arc<dyn IngesterQueryClient>));
        let mut desc =
            partition_ring_with(vec![(c as i32, PartitionState::PartitionActive, 0)], vec![]);
        desc.owners.insert(
            inst.id.clone(),
            OwnerDesc {
                owned_partition: c as i32,
                state: OwnerState::OwnerActive as i32,
                updated_timestamp: 0,
            },
        );
        rings.push(mirim_partition_ring(
            desc,
            vec![inst],
            1,
            Duration::from_secs(60),
        ));
    }
    let pool = Arc::new(Pool {
        ingesters: ingesters.into_iter().collect(),
    });
    let hist = compartments_hit_histogram();
    let d = DistributorQuery::new(
        QueryConfig {
            ingest_storage_enabled: true,
            compartments_enabled: true,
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
        pool,
    )
    .with_partition_rings(Arc::new(StaticPartitionRings::new(rings)))
    .with_compartment_router(router)
    .with_compartments_hit(hist.clone());

    let mut expected_sum = 0.0;
    for (case_index, (name, matchers, expected_names, expected_hit)) in [
        (
            "a query pinned to compartment 0's metric is served only from compartment 0",
            vec![name_matcher(&metric_for_compartment[0])],
            vec![metric_for_compartment[0].clone()],
            1u64,
        ),
        (
            "a query pinned to compartment 1's metric is served only from compartment 1",
            vec![name_matcher(&metric_for_compartment[1])],
            vec![metric_for_compartment[1].clone()],
            1,
        ),
        (
            "a regexp metric-name set spanning both compartments is served from both",
            vec![PromLabelMatcher::must_new(
                PromMatchType::MatchRegexp,
                METRIC_NAME,
                format!(
                    "{}|{}",
                    metric_for_compartment[0], metric_for_compartment[1]
                ),
            )],
            vec![
                metric_for_compartment[0].clone(),
                metric_for_compartment[1].clone(),
            ],
            2,
        ),
        (
            "a query without a metric-name matcher fans out to all compartments",
            vec![matcher("bar", "baz")],
            vec![
                metric_for_compartment[0].clone(),
                metric_for_compartment[1].clone(),
            ],
            2,
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let (_, (name, matchers, expected_names, expected_hit)) =
            (case_index, (name, matchers, expected_names, expected_hit));
        let resp = rt
            .block_on(query_stream_with_limiter(
                &d,
                &query_context(),
                Arc::new(QueryLimiter::new(0, 0, 0, 0)),
                &matchers,
            ))
            .unwrap_or_else(|e| panic!("{name}: {e}"));
        assert_eq!(
            sorted_names(query_stream_series_names(&resp)),
            sorted_names(expected_names),
            "{name}"
        );
        let (count, sum) = histogram_count_sum(&hist);
        assert_eq!(count, case_index as u64 + 1, "{name}");
        expected_sum += expected_hit as f64;
        assert_eq!(sum, expected_sum, "{name}");
    }
}

fn prepare_compartments_query_distributor(
    num_compartments: usize,
    ring_states: Option<Vec<InstanceState>>,
) -> (DistributorQuery, Registry, Vec<String>) {
    let tenant = "user";
    let router = Arc::new(mimir_common::compartments::Router::new(num_compartments));
    let metric_for_compartment = metric_names_by_compartment(&router, tenant, num_compartments);
    let mut rings = Vec::new();
    let mut pool: HashMap<String, Arc<dyn IngesterQueryClient>> = HashMap::new();
    for c in 0..num_compartments {
        let mut inst = instance_for("zone-a", c);
        if let Some(states) = &ring_states {
            inst.state = states[c] as i32;
        }
        let ing = mock_ingester_with_series(&[(&metric_for_compartment[c], "1")]);
        pool.insert(inst.addr.clone(), ing as Arc<dyn IngesterQueryClient>);
        let mut desc =
            partition_ring_with(vec![(c as i32, PartitionState::PartitionActive, 0)], vec![]);
        desc.owners.insert(
            inst.id.clone(),
            OwnerDesc {
                owned_partition: c as i32,
                state: OwnerState::OwnerActive as i32,
                updated_timestamp: 0,
            },
        );
        rings.push(mirim_partition_ring(
            desc,
            vec![inst],
            1,
            Duration::from_secs(60),
        ));
    }
    let hist = compartments_hit_histogram();
    let d = DistributorQuery::new(
        QueryConfig {
            ingest_storage_enabled: true,
            compartments_enabled: true,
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
        Arc::new(Pool { ingesters: pool }),
    )
    .with_partition_rings(Arc::new(StaticPartitionRings::new(rings)))
    .with_compartment_router(router)
    .with_compartments_hit(hist);
    let reg = Registry::new();
    (d, reg, metric_for_compartment)
}

// Upstream: pkg/distributor/query_compartments_test.go::TestDistributor_getIngesterReplicationSetsForQuery_Compartments
#[test]
fn test_distributor_get_ingester_replication_sets_for_query_compartments() {
    let (d, _reg, metric_for_compartment) = prepare_compartments_query_distributor(2, None);
    for (c, metric) in metric_for_compartment.iter().enumerate() {
        let sets = d
            .get_ingester_replication_sets_for_query("user", &[name_matcher(metric)])
            .expect("sets");
        assert_eq!(sets.len(), 1);
        assert_eq!(sets[0].partition_id, c as i32, "metric {metric}");
    }
    let sets = d
        .get_ingester_replication_sets_for_query("user", &[])
        .expect("sets");
    let mut partition_ids: Vec<i32> = sets.iter().map(|s| s.partition_id).collect();
    partition_ids.sort();
    assert_eq!(partition_ids, vec![0, 1]);

    for unhealthy in 0..2 {
        let mut states = vec![InstanceState::Active; 2];
        states[unhealthy] = InstanceState::Leaving;
        let (d, _reg, _) = prepare_compartments_query_distributor(2, Some(states));
        let err = d
            .get_ingester_replication_sets_for_query("user", &[])
            .expect_err("expected unhealthy error");
        let msg = query_error_string(&err);
        assert!(
            msg.contains(&format!("read compartment {unhealthy}")),
            "got: {msg}"
        );
        assert!(err.is_too_many_unhealthy(), "got: {msg}");
    }
}

// Upstream: pkg/distributor/query_compartments_test.go::TestDistributor_QueryExemplars_Compartments
#[test]
fn test_distributor_query_exemplars_compartments() {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let (d, _reg, metric_for_compartment) = prepare_compartments_query_distributor(2, None);
    let single = [name_matcher(&metric_for_compartment[0])];
    let single_refs = [single.as_slice()];
    rt.block_on(with_query_context(d.query_exemplars(
        &query_context(),
        0,
        10,
        &single_refs,
    )))
    .expect("single set");

    let first = [name_matcher(&metric_for_compartment[0])];
    let second = [name_matcher(&metric_for_compartment[1])];
    let multiple_refs = [first.as_slice(), second.as_slice()];
    rt.block_on(with_query_context(d.query_exemplars(
        &query_context(),
        0,
        10,
        &multiple_refs,
    )))
    .expect("multiple sets");
}

// Upstream: pkg/distributor/query_compartments_test.go::TestDistributor_MetricsMetadata_Compartments
#[test]
fn test_distributor_metrics_metadata_compartments() {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let (d, _reg, metric_for_compartment) = prepare_compartments_query_distributor(2, None);
    let req = MetricsMetadataRequest {
        limit: -1,
        limit_per_metric: -1,
        metric: metric_for_compartment[0].clone(),
        metric_names: vec![],
    };
    rt.block_on(with_query_context(
        d.metrics_metadata(&query_context(), &req),
    ))
    .expect("single metric");

    let req = MetricsMetadataRequest {
        limit: -1,
        limit_per_metric: -1,
        metric: String::new(),
        metric_names: vec![],
    };
    rt.block_on(with_query_context(
        d.metrics_metadata(&query_context(), &req),
    ))
    .expect("all metrics");
}

// Upstream: pkg/distributor/query_compartments_test.go::TestDistributor_LabelNames_Compartments
#[test]
fn test_distributor_label_names_compartments() {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let (d, _reg, metric_for_compartment) = prepare_compartments_query_distributor(2, None);
    rt.block_on(with_query_context(d.label_names(
        &query_context(),
        0,
        10,
        None,
        &[name_matcher(&metric_for_compartment[0])],
    )))
    .expect("pinned");
    rt.block_on(with_query_context(d.label_names(
        &query_context(),
        0,
        10,
        None,
        &[matcher("bar", "baz")],
    )))
    .expect("fanout");
}

// Upstream: pkg/distributor/query_compartments_test.go::TestDistributor_adjustQueryRequestLimit_Compartments
#[test]
fn test_distributor_adjust_query_request_limit_compartments() {
    let (d, _reg, metric_for_compartment) = prepare_compartments_query_distributor(2, None);
    assert_eq!(d.adjust_query_request_limit("user", &[], 10), 5);
    assert_eq!(d.adjust_query_request_limit("user", &[], 2), 2);
    assert_eq!(d.adjust_query_request_limit("user", &[], 0), 0);
    assert_eq!(
        d.adjust_query_request_limit("user", &[name_matcher(&metric_for_compartment[0])], 10),
        10
    );
}

fn ingest_storage_test_setup(
    zones: Vec<(&str, Vec<InstanceState>, Vec<bool>)>,
    minimize: bool,
    prefer: Vec<String>,
    shuffle_shard_size: usize,
) -> (DistributorQuery, Vec<Arc<MockIngester>>) {
    let mut instances = Vec::new();
    let mut ingesters = Vec::new();
    let mut pool_map: HashMap<String, Arc<dyn IngesterQueryClient>> = HashMap::new();
    let mut owners = Vec::new();
    for (zone, states, data) in &zones {
        for (i, (state, has_data)) in states.iter().zip(data.iter()).enumerate() {
            let mut inst = instance_for(zone, i);
            inst.state = *state as i32;
            let ing = if *has_data {
                mock_ingester_with_series(&[(&format!("foo{i}"), "1")])
            } else {
                let ing = Arc::new(MockIngester::new());
                ing.state.lock().unwrap().happy = false;
                ing
            };
            ingesters.push(ing.clone());
            pool_map.insert(inst.addr.clone(), ing as Arc<dyn IngesterQueryClient>);
            instances.push(inst.clone());
            owners.push((inst.id.clone(), i as i32));
        }
    }
    let mut desc = PartitionRingDesc::default();
    for i in 0..5 {
        desc.add_partition(i, PartitionState::PartitionActive, SystemTime::now());
    }
    for (owner, pid) in owners {
        desc.owners.insert(
            owner,
            OwnerDesc {
                owned_partition: pid,
                state: OwnerState::OwnerActive as i32,
                updated_timestamp: 0,
            },
        );
    }
    let d = DistributorQuery::new(
        QueryConfig {
            ingest_storage_enabled: true,
            minimize_ingester_requests: minimize,
            prefer_availability_zones: prefer,
            shuffle_sharding_enabled: shuffle_shard_size > 0,
            ..Default::default()
        },
        Arc::new(Limits {
            partition_shard_size: shuffle_shard_size,
            ..Default::default()
        }),
        Arc::new(TestRing {
            replication_sets: vec![ReplicationSet::default()],
            replication_factor: 1,
            instances: 0,
            shard_size: 0,
            lookback: Duration::ZERO,
        }),
        Arc::new(Pool {
            ingesters: pool_map,
        }),
    )
    .with_partition_rings(Arc::new(StaticPartitionRings::new(vec![
        mirim_partition_ring(desc, instances, 1, Duration::from_secs(60)),
    ])));
    (d, ingesters)
}

fn wait_for_ingester_calls(ingesters: &[Arc<MockIngester>], expected: usize) -> usize {
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    loop {
        let calls: usize = ingesters.iter().map(|i| i.calls()).sum();
        if calls == expected || std::time::Instant::now() >= deadline {
            return calls;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

// Upstream: pkg/distributor/query_ingest_storage_test.go::TestDistributor_QueryStream_ShouldSupportIngestStorage
#[test]
fn test_distributor_query_stream_supports_ingest_storage() {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let all_healthy = |n: usize| vec![InstanceState::Active; n];
    let data = |n: usize| vec![true; n];

    struct Case {
        name: &'static str,
        zones: Vec<(&'static str, Vec<InstanceState>, Vec<bool>)>,
        prefer: Vec<String>,
        minimize: bool,
        shard: usize,
        matchers: Vec<PromLabelMatcher>,
        expected: Vec<String>,
        expected_calls: usize,
        expected_error: bool,
    }
    let all = vec![
        "foo0".to_string(),
        "foo1".to_string(),
        "foo2".to_string(),
        "foo3".to_string(),
        "foo4".to_string(),
    ];
    let cases = vec![
        Case {
            name: "should query 1 ingester per partition if all ingesters are healthy, ingesters are replicated across 3 zones and requests minimization is enabled",
            zones: vec![
                ("zone-a", all_healthy(5), data(5)),
                ("zone-b", all_healthy(5), data(5)),
                ("zone-c", all_healthy(5), data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: all.clone(),
            expected_calls: 5,
            expected_error: false,
        },
        Case {
            name: "should query all ingesters if all ingesters are healthy, ingesters are replicated across 3 zones and requests minimization is disabled",
            zones: vec![
                ("zone-a", all_healthy(5), data(5)),
                ("zone-b", all_healthy(5), data(5)),
                ("zone-c", all_healthy(5), data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: false,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: all.clone(),
            expected_calls: 15,
            expected_error: false,
        },
        Case {
            name: "should query 1 ingester per partition if all ingesters are healthy, ingesters are replicated across 2 zones and requests minimization is enabled",
            zones: vec![
                ("zone-a", all_healthy(5), data(5)),
                ("zone-b", all_healthy(5), data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: all.clone(),
            expected_calls: 5,
            expected_error: false,
        },
        Case {
            name: "should succeed with an empty response if the query label matchers match no series",
            zones: vec![
                ("zone-a", all_healthy(5), data(5)),
                ("zone-b", all_healthy(5), data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("not", "found")],
            expected: vec![],
            expected_calls: 5,
            expected_error: false,
        },
        Case {
            name: "should fallback to ingesters in the non-preferred zone for partitions owned by unhealthy ingesters in the preferred zone",
            zones: vec![
                ("zone-a", all_healthy(5), vec![true, true, true, false, false]),
                ("zone-b", all_healthy(5), data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: all.clone(),
            expected_calls: 7,
            expected_error: false,
        },
        Case {
            name: "should not fallback to ingesters in the non-preferred zone if all ingesters in the preferred zone are healthy and some ingesters in the non-preferred zone are unhealthy",
            zones: vec![
                ("zone-a", all_healthy(5), data(5)),
                ("zone-b", all_healthy(5), vec![true, true, true, false, false]),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: all.clone(),
            expected_calls: 5,
            expected_error: false,
        },
        Case {
            name: "should fail if all ingesters owning a given partition are unhealthy",
            zones: vec![
                ("zone-a", all_healthy(5), vec![true, true, true, false, false]),
                ("zone-b", all_healthy(5), vec![true, true, true, false, false]),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: vec![],
            expected_calls: 5,
            expected_error: true,
        },
        Case {
            name: "should succeed if there unhealthy ingesters in every zone but unhealthy ingesters own different partitions",
            zones: vec![
                ("zone-a", all_healthy(5), vec![true, true, true, true, false]),
                ("zone-b", all_healthy(5), vec![true, true, true, false, true]),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: all.clone(),
            expected_calls: 6,
            expected_error: false,
        },
        Case {
            name: "should succeed if all ingesters owning a partition are unhealthy but unhealthy partition is NOT part of the tenant's shard when shuffle sharding is enabled",
            zones: vec![
                ("zone-a", vec![InstanceState::Active, InstanceState::Active, InstanceState::Active, InstanceState::Active, InstanceState::Active], vec![false, true, true, false, true]),
                ("zone-b", vec![InstanceState::Active, InstanceState::Active, InstanceState::Active, InstanceState::Active, InstanceState::Active], vec![false, true, true, false, true]),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 2,
            matchers: vec![matcher("bar", "baz")],
            expected: vec!["foo1".to_string(), "foo2".to_string()],
            expected_calls: 2,
            expected_error: false,
        },
        Case {
            name: "should succeed if all ingesters owning a partition are LEAVING but LEAVING partition is NOT part of the tenant's shard when shuffle sharding is enabled",
            zones: vec![
                ("zone-a", vec![InstanceState::Leaving, InstanceState::Active, InstanceState::Active, InstanceState::Leaving, InstanceState::Active], data(5)),
                ("zone-b", vec![InstanceState::Leaving, InstanceState::Active, InstanceState::Active, InstanceState::Leaving, InstanceState::Active], data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 2,
            matchers: vec![matcher("bar", "baz")],
            expected: vec!["foo1".to_string(), "foo2".to_string()],
            expected_calls: 2,
            expected_error: false,
        },
        Case {
            name: "should fallback to ingesters in the non-preferred zone for partitions owned by LEAVING ingesters in the preferred zone",
            zones: vec![
                ("zone-a", vec![InstanceState::Leaving, InstanceState::Active, InstanceState::Active, InstanceState::Active, InstanceState::Active], data(5)),
                ("zone-b", all_healthy(5), data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: all.clone(),
            expected_calls: 5,
            expected_error: false,
        },
        Case {
            name: "should fallback to ingesters in the non-preferred zone for partitions owned by JOINING ingesters in the preferred zone",
            zones: vec![
                ("zone-a", vec![InstanceState::Joining, InstanceState::Active, InstanceState::Active, InstanceState::Active, InstanceState::Active], data(5)),
                ("zone-b", all_healthy(5), data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: all.clone(),
            expected_calls: 5,
            expected_error: false,
        },
        Case {
            name: "should fail if all the ingesters owning a partition are in LEAVING state",
            zones: vec![
                ("zone-a", vec![InstanceState::Leaving, InstanceState::Active, InstanceState::Active, InstanceState::Active, InstanceState::Active], data(5)),
                ("zone-b", vec![InstanceState::Leaving, InstanceState::Active, InstanceState::Active, InstanceState::Active, InstanceState::Active], data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: vec![],
            expected_calls: 0,
            expected_error: true,
        },
        Case {
            name: "should fail if all the ingesters owning a partition are in JOINING state",
            zones: vec![
                ("zone-a", vec![InstanceState::Joining, InstanceState::Active, InstanceState::Active, InstanceState::Active, InstanceState::Active], data(5)),
                ("zone-b", vec![InstanceState::Joining, InstanceState::Active, InstanceState::Active, InstanceState::Active, InstanceState::Active], data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: vec![],
            expected_calls: 0,
            expected_error: true,
        },
        Case {
            name: "should succeed if there are ingesters in LEAVING state in both zones, but they own different partitions",
            zones: vec![
                ("zone-a", vec![InstanceState::Leaving, InstanceState::Active, InstanceState::Leaving, InstanceState::Active, InstanceState::Leaving], data(5)),
                ("zone-b", vec![InstanceState::Active, InstanceState::Leaving, InstanceState::Active, InstanceState::Leaving, InstanceState::Active], data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: all.clone(),
            expected_calls: 5,
            expected_error: false,
        },
        Case {
            name: "should succeed if there are ingesters in JOINING state in both zones, but they own different partitions",
            zones: vec![
                ("zone-a", vec![InstanceState::Joining, InstanceState::Active, InstanceState::Joining, InstanceState::Active, InstanceState::Joining], data(5)),
                ("zone-b", vec![InstanceState::Active, InstanceState::Joining, InstanceState::Active, InstanceState::Joining, InstanceState::Active], data(5)),
            ],
            prefer: vec!["zone-a".to_string()],
            minimize: true,
            shard: 0,
            matchers: vec![matcher("bar", "baz")],
            expected: all.clone(),
            expected_calls: 5,
            expected_error: false,
        },
    ];

    for case in cases {
        let (d, ingesters) = ingest_storage_test_setup(
            case.zones.clone(),
            case.minimize,
            case.prefer.clone(),
            case.shard,
        );
        let res = rt.block_on(query_stream_with_limiter(
            &d,
            &query_context(),
            Arc::new(QueryLimiter::new(0, 0, 0, 0)),
            &case.matchers,
        ));
        if case.expected_error {
            assert!(res.is_err(), "{}: expected error", case.name);
            continue;
        }
        let resp = res.unwrap_or_else(|e| panic!("{}: {e}", case.name));
        let mut names = query_stream_series_names(&resp);
        names.sort();
        let mut expected = case.expected.clone();
        expected.sort();
        assert_eq!(names, expected, "{}", case.name);
        // The query returns as soon as quorum is reached, while requests
        // already released to other ingesters may still register their calls.
        let calls = wait_for_ingester_calls(&ingesters, case.expected_calls);
        assert_eq!(calls, case.expected_calls, "{}", case.name);
    }
}

// Upstream: pkg/distributor/query_ingest_storage_test.go::TestDistributor_QueryStream_InactivePartitionsLookback
#[test]
fn test_distributor_query_stream_inactive_partitions_lookback() {
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let lookback = Duration::from_secs(12 * 3600);
    let now = SystemTime::now();
    let now_secs = now.duration_since(UNIX_EPOCH).unwrap().as_secs() as i64;

    struct Sharding {
        name: &'static str,
        enabled: bool,
        shard: usize,
        compartments: bool,
    }
    let shardings = [
        Sharding {
            name: "shuffle sharding disabled",
            enabled: false,
            shard: 0,
            compartments: false,
        },
        Sharding {
            name: "shuffle sharding enabled with shard size 0",
            enabled: true,
            shard: 0,
            compartments: false,
        },
        Sharding {
            name: "shuffle sharding enabled with shard size > 0",
            enabled: true,
            shard: 10,
            compartments: false,
        },
        Sharding {
            name: "compartments enabled",
            enabled: false,
            shard: 0,
            compartments: true,
        },
    ];
    struct Scenario {
        name: &'static str,
        within: Duration,
        inactive_since: Duration,
        healthy: bool,
        expected: Vec<i32>,
        expect_error: bool,
    }
    let scenarios = [
        Scenario { name: "partition outside lookback with unhealthy ingester", within: Duration::from_secs(13 * 3600), inactive_since: Duration::from_secs(24 * 3600), healthy: false, expected: vec![0, 1, 2], expect_error: false },
        Scenario { name: "partition outside lookback with healthy ingester", within: Duration::from_secs(13 * 3600), inactive_since: Duration::from_secs(24 * 3600), healthy: true, expected: vec![0, 1, 2], expect_error: false },
        Scenario { name: "partition within lookback with unhealthy ingester", within: Duration::from_secs(13 * 3600), inactive_since: Duration::from_secs(3600), healthy: false, expected: vec![0, 1, 2, 3], expect_error: true },
        Scenario { name: "partition within lookback but outside query-ingesters-within with unhealthy ingester", within: Duration::from_secs(2 * 3600), inactive_since: Duration::from_secs(6 * 3600), healthy: false, expected: vec![0, 1, 2], expect_error: false },
        Scenario { name: "partition within query-ingesters-within with unhealthy ingester", within: Duration::from_secs(2 * 3600), inactive_since: Duration::from_secs(3600), healthy: false, expected: vec![0, 1, 2, 3], expect_error: true },
    ];

    for sharding in &shardings {
        for scenario in &scenarios {
            let mut desc = PartitionRingDesc::default();
            let mut instances = Vec::new();
            let mut ingesters: HashMap<String, Arc<dyn IngesterQueryClient>> = HashMap::new();
            for pid in 0..4i32 {
                let mut state = if pid == 2 || pid == 3 {
                    PartitionState::PartitionInactive
                } else {
                    PartitionState::PartitionActive
                };
                let ts = if pid == 2 {
                    now_secs - 3600
                } else if pid == 3 {
                    now_secs - scenario.inactive_since.as_secs() as i64
                } else {
                    now_secs - 2 * 3600
                };
                if pid == 3 && scenario.healthy {
                    state = PartitionState::PartitionInactive;
                }
                desc.add_partition(
                    pid,
                    state,
                    UNIX_EPOCH + Duration::from_secs(ts.max(0) as u64),
                );
                let inst = instance_for("zone-a", pid as usize);
                let healthy = pid != 3 || scenario.healthy;
                let ing = if healthy {
                    mock_ingester_with_series(&[(&format!("foo{pid}"), "1")])
                } else {
                    let ing = Arc::new(MockIngester::new());
                    ing.state.lock().unwrap().query_stream_error = Some("unhealthy".to_string());
                    ing
                };
                ingesters.insert(inst.addr.clone(), ing as Arc<dyn IngesterQueryClient>);
                instances.push(inst.clone());
                desc.owners.insert(
                    inst.id.clone(),
                    OwnerDesc {
                        owned_partition: pid,
                        state: OwnerState::OwnerActive as i32,
                        updated_timestamp: 0,
                    },
                );
            }
            let mut d = DistributorQuery::new(
                QueryConfig {
                    ingest_storage_enabled: true,
                    shuffle_sharding_enabled: sharding.enabled,
                    ingesters_lookback_period: lookback,
                    compartments_enabled: sharding.compartments,
                    ..Default::default()
                },
                Arc::new(Limits {
                    partition_shard_size: sharding.shard,
                    query_ingesters_within: scenario.within,
                    ..Default::default()
                }),
                Arc::new(TestRing {
                    replication_sets: vec![ReplicationSet::default()],
                    replication_factor: 1,
                    instances: 0,
                    shard_size: 0,
                    lookback: Duration::ZERO,
                }),
                Arc::new(Pool { ingesters }),
            );
            let ring = mirim_partition_ring(desc, instances, 1, Duration::from_secs(60));
            d = if sharding.compartments {
                d.with_partition_rings(Arc::new(StaticPartitionRings::new(vec![ring])))
                    .with_compartment_router(Arc::new(mimir_common::compartments::Router::new(1)))
            } else {
                d.with_partition_rings(Arc::new(StaticPartitionRings::new(vec![ring])))
            };

            let sets = d
                .get_ingester_replication_sets_for_query("user", &[])
                .expect("sets");
            let mut ids: Vec<i32> = sets.iter().map(|s| s.partition_id).collect();
            ids.sort();
            assert_eq!(
                ids, scenario.expected,
                "{} / {}",
                sharding.name, scenario.name
            );

            let matchers = [matcher("bar", "baz")];
            let res = rt.block_on(query_stream_with_limiter(
                &d,
                &query_context(),
                Arc::new(QueryLimiter::new(0, 0, 0, 0)),
                &matchers,
            ));
            if scenario.expect_error {
                assert!(
                    res.is_err(),
                    "{} / {}: expected query error",
                    sharding.name,
                    scenario.name
                );
            } else {
                res.unwrap_or_else(|e| panic!("{} / {}: {e}", sharding.name, scenario.name));
            }
        }
    }
}
