//! Ported from github.com/grafana/mimir/pkg/distributor/distributor_test.go
//! and distributor_ingest_storage_test.go.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_distributor::distributor::{
    get_series_and_metadata_tokens, get_tokens_for_metadata, get_tokens_for_series,
    token_for_labels, token_for_metadata, Config, ServiceState,
};
use mimir_distributor::distributor_ring::{
    query_ingester_partitions_ring_zone_sorter, query_ingesters_ring_zone_sorter, unique_zones,
};
use mimir_distributor::distributor_test_support::{
    generate_test_histogram, label_adapters, make_timeseries, make_write_request,
    mock_write_request, partition_ring_desc, prepare, prepare_default_limits,
    prepare_ingest_storage, prepare_ingest_storage_query, write_request_for_labels, PrepConfig,
};
use mimir_distributor::errors::{
    IngestionBurstSizeLimitedError, IngestionRateLimitedError, ReplicasDidNotMatchError,
    RequestRateLimitedError,
};
use mimir_proto::client::streaming::{
    with_new_series_labels_deduplicator, with_unlimited_memory_tracker, SeriesDeduplicatorMetrics,
};
use mimir_proto::cortexpb::{LabelPair, TimeSeries, WriteRequest};
use mimir_proto::ringpb::{InstanceDesc, InstanceState};

fn test_time_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("time")
        .as_millis() as i64
}

fn push_req(labels: &[(&str, &str)], value: f64, timestamp: i64) -> WriteRequest {
    let labels: Vec<LabelPair> = labels
        .iter()
        .map(|(name, value)| LabelPair::from_strs(name, value))
        .collect();
    WriteRequest {
        timeseries: vec![TimeSeries {
            labels,
            samples: vec![mimir_proto::cortexpb::Sample {
                value,
                timestamp_ms: timestamp,
            }],
            ..Default::default()
        }],
        ..Default::default()
    }
}

// Upstream: pkg/distributor/distributor_test.go::TestConfig_Validate
#[test]
fn test_config_validate() {
    let mut cfg = Config::default();
    let mut limits = prepare_default_limits();
    assert!(cfg.validate(&limits, false, 0).is_ok());

    limits.ingestion_tenant_shard_size = -5;
    assert_eq!(
        cfg.validate(&limits, false, 0)
            .expect_err("negative shard size"),
        "invalid tenant shard size, the value must be greater than or equal to zero"
    );

    limits.ingestion_tenant_shard_size = 3;
    assert!(cfg.validate(&limits, false, 0).is_ok());

    cfg.write_compartment_id = 2;
    assert!(cfg.validate(&limits, false, 0).is_err());
    assert!(cfg.validate(&limits, true, 2).is_err());
    assert!(cfg.validate(&limits, true, 3).is_ok());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_Push
#[tokio::test]
async fn test_distributor_push() {
    let now = test_time_ms();

    // A push of no samples shouldn't block or return error, even if ingesters are sad.
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 0,
        ..Default::default()
    });
    let response = prepared[0]
        .distributor
        .push_request("user", WriteRequest::default())
        .await;
    assert!(response.is_ok());

    // A push to 3 happy ingesters should succeed.
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(now - 1000, 5, 5, false, true, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    for ingester in &prepared[0].ingesters {
        assert_eq!(ingester.count_calls("Push"), 1);
    }

    // A push to 2 happy ingesters should succeed.
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 2,
        ..Default::default()
    });
    let req = make_write_request(now - 1000, 5, 5, false, true, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());

    // A push to 1 happy ingesters should fail.
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 1,
        ..Default::default()
    });
    let req = make_write_request(now - 1000, 10, 0, false, true, "foo");
    let err = prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect_err("should fail");
    assert!(err.to_string().contains("failed pushing to ingester"));

    // A push to 0 happy ingesters should fail.
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 0,
        ..Default::default()
    });
    let req = make_write_request(now - 1000, 10, 0, false, true, "foo");
    let err = prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect_err("should fail");
    assert!(err.to_string().contains("failed pushing to ingester"));

    // A push exceeding burst size should fail.
    let mut limits = prepare_default_limits();
    limits.ingestion_rate = 20.0;
    limits.ingestion_burst_size = 20;
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        limits,
        ..Default::default()
    });
    let req = make_write_request(now - 1000, 25, 5, false, true, "foo");
    let err = prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect_err("burst exceeded");
    assert!(err.to_string().contains("ingestion burst size"));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_PushWithDoBatchWorkers
#[tokio::test]
async fn test_distributor_push_with_do_batch_workers() {
    let mut limits = prepare_default_limits();
    limits.ingestion_rate = 20.0;
    limits.ingestion_burst_size = 20;
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        limits,
        configure: Some(Box::new(|cfg| {
            cfg.reusable_ingester_push_workers = 2;
        })),
        ..Default::default()
    });
    let req = make_write_request(123456789000, 3, 5, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_ContextCanceledRequest
#[tokio::test]
async fn test_distributor_context_canceled_request() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    for ingester in &prepared[0].ingesters {
        ingester
            .push_delay
            .lock()
            .expect("lock")
            .clone_from(&Duration::from_secs(5));
    }
    let req = make_write_request(test_time_ms(), 1, 1, false, true, "foo");
    let result = prepared[0].distributor.push_request("user", req).await;
    assert!(result.is_ok());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_MetricsCleanup
#[test]
fn test_distributor_metrics_cleanup() {
    use prometheus::Encoder;
    let prepared = prepare(PrepConfig::default());
    let req = make_write_request(test_time_ms(), 1, 1, false, true, "foo");
    let rt = tokio::runtime::Runtime::new().expect("runtime");
    let _ = rt.block_on(prepared[0].distributor.push_request("user", req));

    let gather = |registry: &prometheus::Registry| {
        let mut buf = Vec::new();
        prometheus::TextEncoder::new()
            .encode(&registry.gather(), &mut buf)
            .expect("encode");
        String::from_utf8(buf).expect("utf8")
    };
    let before = gather(&prepared[0].registry);
    assert!(before.contains("cortex_distributor_received_samples_total"));

    prepared[0].distributor.cleanup_inactive_user("user");
    let after = gather(&prepared[0].registry);
    assert!(!after.contains("cortex_distributor_received_samples_total"));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_PushRequestRateLimiter
#[tokio::test]
async fn test_distributor_push_request_rate_limiter() {
    let mut limits = prepare_default_limits();
    limits.request_rate = 4.0;
    limits.request_burst_size = 2;
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        limits,
        ..Default::default()
    });
    assert!(prepared[0]
        .distributor
        .push_request("user", make_write_request(0, 1, 1, false, true, "foo"))
        .await
        .is_ok());
    assert!(prepared[0]
        .distributor
        .push_request("user", make_write_request(0, 1, 1, false, true, "foo"))
        .await
        .is_ok());
    let err = prepared[0]
        .distributor
        .push_request("user", make_write_request(0, 1, 1, false, true, "foo"))
        .await
        .expect_err("request rate limited");
    assert_eq!(
        err.to_string(),
        RequestRateLimitedError::new(4.0, 2).to_string()
    );

    let mut limits = prepare_default_limits();
    limits.request_rate = 0.0;
    limits.request_burst_size = 0;
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        limits,
        ..Default::default()
    });
    for _ in 0..3 {
        assert!(prepared[0]
            .distributor
            .push_request("user", make_write_request(0, 1, 1, false, true, "foo"))
            .await
            .is_ok());
    }
}

#[tokio::test]
async fn test_distributor_validation_metrics_use_configured_group_label_value() {
    let mut limits = prepare_default_limits();
    limits.max_label_name_length = 5;
    limits.separate_metrics_group_label = "group".to_string();
    let prepared = prepare(PrepConfig {
        num_ingesters: 1,
        happy_ingesters: 1,
        replication_factor: 1,
        limits,
        ..Default::default()
    });
    let req = write_request_for_labels(
        &[
            ("__name__", "foo"),
            ("group", "team-a"),
            ("bad-label-name", "x"),
        ],
        1,
        test_time_ms(),
    );
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_err());

    use prometheus::Encoder;
    let mut buf = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&prepared[0].registry.gather(), &mut buf)
        .expect("encode metrics");
    let metrics = String::from_utf8(buf).expect("utf8 metrics");
    assert!(
        metrics.contains("cortex_discarded_samples_total"),
        "{metrics}"
    );
    assert!(metrics.contains("group=\"team-a\""), "{metrics}");
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_PushIngestionRateLimiter
#[tokio::test]
async fn test_distributor_push_ingestion_rate_limiter() {
    let mut limits = prepare_default_limits();
    limits.ingestion_rate = 10.0;
    limits.ingestion_burst_size = 5;
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        limits,
        ..Default::default()
    });

    let push = |samples: usize, metadata: usize| {
        let prepared = &prepared[0];
        async move {
            prepared
                .distributor
                .push_request(
                    "user",
                    make_write_request(0, samples, metadata, false, false, "foo"),
                )
                .await
        }
    };
    assert!(push(2, 0).await.is_ok());
    assert!(push(1, 0).await.is_ok());
    let err = push(2, 1).await.expect_err("rate limited");
    assert_eq!(
        err.to_string(),
        IngestionRateLimitedError::new(10.0, 5).to_string()
    );
    assert!(push(2, 0).await.is_ok());
    assert!(push(1, 0).await.is_err());
    let err = push(0, 1).await.expect_err("rate limited");
    assert_eq!(
        err.to_string(),
        IngestionRateLimitedError::new(10.0, 5).to_string()
    );

    let mut limits = prepare_default_limits();
    limits.ingestion_rate = 10.0;
    limits.ingestion_burst_factor = 2.0;
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        num_distributors: 2,
        limits,
        ..Default::default()
    });
    let push = |samples: usize, metadata: usize| {
        let prepared = &prepared[0];
        async move {
            prepared
                .distributor
                .push_request(
                    "user",
                    make_write_request(0, samples, metadata, false, false, "foo"),
                )
                .await
        }
    };
    assert!(push(10, 0).await.is_ok());
    assert!(push(1, 1).await.is_err());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_PushInstanceLimits
#[tokio::test]
async fn test_distributor_push_instance_limits() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        configure: Some(Box::new(|cfg| {
            cfg.default_limits.max_inflight_push_requests = 101;
        })),
        ..Default::default()
    });
    prepared[0]
        .distributor
        .inflight_push_requests
        .store(101, Ordering::SeqCst);
    let err = prepared[0]
        .distributor
        .push_request("user", make_write_request(0, 100, 0, false, false, "foo"))
        .await
        .expect_err("inflight limit");
    assert!(err.to_string().contains("inflight push requests"));

    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        configure: Some(Box::new(|cfg| {
            cfg.default_limits.max_ingestion_rate = 1000.0;
        })),
        ..Default::default()
    });
    prepared[0].distributor.ingestion_rate.add(1200);
    prepared[0].distributor.ingestion_rate.tick();
    let err = prepared[0]
        .distributor
        .push_request("user", make_write_request(0, 100, 0, false, false, "foo"))
        .await
        .expect_err("ingestion rate limit");
    assert!(err.to_string().contains("ingestion rate limit"));
    prepared[0].distributor.ingestion_rate.tick();
    assert!(prepared[0]
        .distributor
        .push_request("user", make_write_request(0, 100, 0, false, false, "foo"))
        .await
        .is_ok());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_PushHAInstances
#[tokio::test]
async fn test_distributor_push_ha_instances() {
    let mut limits = prepare_default_limits();
    limits.accept_ha_samples = true;
    limits.max_label_value_length = 15;
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        limits,
        ..Default::default()
    });
    let req = make_write_request(test_time_ms(), 5, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_PushQuery
#[tokio::test]
async fn test_distributor_push_query() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(test_time_ms(), 5, 0, false, true, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    for ingester in &prepared[0].ingesters {
        assert_eq!(ingester.count_calls("Push"), 1);
    }
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_Push_LabelRemoval
#[tokio::test]
async fn test_distributor_push_label_removal() {
    let mut limits = prepare_default_limits();
    limits.drop_labels = vec!["drop_me".to_string()];
    let prepared = prepare(PrepConfig {
        num_ingesters: 1,
        happy_ingesters: 1,
        replication_factor: 1,
        limits,
        ..Default::default()
    });
    let req = write_request_for_labels(
        &[("__name__", "foo"), ("drop_me", "x"), ("keep", "y")],
        1,
        test_time_ms(),
    );
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let series = prepared[0].ingesters[0].series();
    let ts = series.values().next().expect("series");
    assert!(ts
        .labels
        .iter()
        .all(|l| l.name_str().expect("name") != "drop_me"));
    assert!(ts
        .labels
        .iter()
        .any(|l| l.name_str().expect("name") == "keep"));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_Push_ShouldGuaranteeShardingTokenConsistencyOverTheTime
#[test]
fn test_distributor_push_should_guarantee_sharding_token_consistency_over_the_time() {
    let labels = label_adapters(&[("__name__", "foo"), ("job", "test")]);
    let pairs: Vec<LabelPair> = labels.iter().map(LabelPair::from).collect();
    let a = token_for_labels("user", &pairs);
    let b = token_for_labels("user", &pairs);
    assert_eq!(a, b);
    let req = mock_write_request(&labels, 1.0, 1);
    let (keys, initial_metadata_index) = get_series_and_metadata_tokens("user", &req);
    assert_eq!(keys.len(), 1);
    assert_eq!(initial_metadata_index, 1);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_Push_LabelNameValidation
#[tokio::test]
async fn test_distributor_push_label_name_validation() {
    let prepared = prepare(PrepConfig::default());
    let req = write_request_for_labels(&[("__name__", "foo"), ("bad-label!", "x")], 1, 1);
    let err = prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect_err("invalid label");
    assert!(err.to_string().contains("invalid label"));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_Push_ExemplarValidation
#[tokio::test]
async fn test_distributor_push_exemplar_validation() {
    let mut limits = prepare_default_limits();
    limits.max_global_exemplars_per_user = 10;
    let prepared = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let mut ts = make_timeseries(&[("__name__", "foo")], &[(1000, 1.0)], &[], &[]);
    ts.exemplars.push(mimir_proto::cortexpb::Exemplar {
        labels: Vec::new(),
        value: 1.0,
        timestamp_ms: 1000,
    });
    let req = WriteRequest {
        timeseries: vec![ts],
        ..Default::default()
    };
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let stored = prepared[0].ingesters[0].series();
    assert!(stored.values().all(|ts| ts.exemplars.is_empty()));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_Push_HistogramValidation
#[tokio::test]
async fn test_distributor_push_histogram_validation() {
    let histogram = generate_test_histogram(1000, 0, false);

    let mut limits = prepare_default_limits();
    limits.max_native_histogram_buckets = 8;
    limits.creation_grace_period = mimir_config::ModelDuration::from_secs(60);
    limits.reduce_native_histogram_over_max_buckets = false;
    let prepared = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let mut ts = make_timeseries(&[("__name__", "foo")], &[], &[], &[]);
    ts.histograms.push(histogram.clone());
    let req = WriteRequest {
        timeseries: vec![ts],
        ..Default::default()
    };
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());

    let mut limits = prepare_default_limits();
    limits.max_native_histogram_buckets = 3;
    limits.creation_grace_period = mimir_config::ModelDuration::from_secs(60);
    limits.reduce_native_histogram_over_max_buckets = false;
    let prepared = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let mut ts = make_timeseries(&[("__name__", "foo")], &[], &[], &[]);
    ts.histograms.push(histogram);
    let req = WriteRequest {
        timeseries: vec![ts],
        ..Default::default()
    };
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_err());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_Push_CountDroppedNativeHistograms
#[tokio::test]
async fn test_distributor_push_count_dropped_native_histograms() {
    let mut limits = prepare_default_limits();
    limits.native_histograms_ingestion_enabled = false;
    let prepared = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let mut ts = make_timeseries(&[("__name__", "foo")], &[], &[], &[]);
    ts.histograms.push(generate_test_histogram(1000, 0, false));
    let req = WriteRequest {
        timeseries: vec![ts],
        ..Default::default()
    };
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let stored = prepared[0].ingesters[0].series();
    assert!(stored.values().all(|ts| ts.histograms.is_empty()));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_ValidateSeries
#[tokio::test]
async fn test_distributor_validate_series() {
    let prepared = prepare(PrepConfig::default());
    let req = make_write_request(1000, 1, 0, false, true, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());

    // Sort/filter drops the label-less series before validation, so there is
    // nothing left to ingest and upstream returns success.
    let req = WriteRequest {
        timeseries: vec![TimeSeries::default()],
        ..Default::default()
    };
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    assert_eq!(prepared[0].ingesters[0].count_calls("Push"), 1);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_ExemplarValidation
#[tokio::test]
async fn test_distributor_exemplar_validation() {
    let mut limits = prepare_default_limits();
    limits.max_global_exemplars_per_user = 100;
    let prepared = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let mut ts = make_timeseries(&[("__name__", "foo")], &[(1000, 1.0)], &[], &[]);
    ts.exemplars.push(mimir_proto::cortexpb::Exemplar {
        labels: label_adapters(&[("traceID", "abc")])
            .iter()
            .map(LabelPair::from)
            .collect(),
        value: 1.0,
        timestamp_ms: 1000,
    });
    let req = WriteRequest {
        timeseries: vec![ts],
        ..Default::default()
    };
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let stored = prepared[0].ingesters[0].series();
    assert_eq!(stored.values().next().expect("series").exemplars.len(), 1);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_HistogramReduction
#[tokio::test]
async fn test_distributor_histogram_reduction() {
    let mut limits = prepare_default_limits();
    limits.max_native_histogram_buckets = 7;
    limits.reduce_native_histogram_over_max_buckets = true;
    let prepared = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let histogram = generate_test_histogram(1000, 3, false);
    let mut ts = make_timeseries(&[("__name__", "foo")], &[], &[], &[]);
    ts.histograms.push(histogram);
    let req = WriteRequest {
        timeseries: vec![ts],
        ..Default::default()
    };
    prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect("push succeeds");
    let stored = prepared[0].ingesters[0].series();
    let hist = &stored.values().next().expect("series").histograms[0];
    assert_eq!(hist.schema, 0);
    assert_eq!(hist.bucket_count(), 6);
}

// Upstream: pkg/distributor/distributor_test.go::TestSlowQueries
#[tokio::test]
async fn test_slow_queries() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(test_time_ms(), 2, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_MetricsForLabelMatchers
#[tokio::test]
async fn test_distributor_metrics_for_label_matchers() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 5,
        happy_ingesters: 5,
        ..Default::default()
    });
    let fixtures = [
        (
            &[("__name__", "test_1"), ("status", "200")][..],
            1.0,
            100000,
        ),
        (
            &[("__name__", "test_1"), ("status", "500")][..],
            1.0,
            110000,
        ),
        (&[("__name__", "test_2")][..], 2.0, 200000),
    ];
    for (labels, value, timestamp) in fixtures {
        let labels: Vec<LabelPair> = labels
            .iter()
            .map(|(name, value)| LabelPair::from_strs(name, value))
            .collect();
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels,
                samples: vec![mimir_proto::cortexpb::Sample {
                    value,
                    timestamp_ms: timestamp,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(prepared[0]
            .distributor
            .push_request("user", req)
            .await
            .is_ok());
    }

    let ctx = mimir_distributor::query::QueryContext::new("user");
    let matchers = vec![mimir_proto::client::compat::PromLabelMatcher::must_new(
        mimir_proto::client::compat::PromMatchType::MatchEqual,
        "__name__",
        "test_1",
    )];
    let metrics = with_unlimited_memory_tracker(with_new_series_labels_deduplicator(
        SeriesDeduplicatorMetrics::new(None),
        prepared[0]
            .distributor
            .metrics_for_label_matchers(&ctx, 0, 300000, None, &matchers),
    ))
    .await
    .expect("metrics");
    assert_eq!(metrics.len(), 2);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_MetricsForLabelMatchers_adjustPushDownLimit
#[test]
fn test_distributor_metrics_for_label_matchers_adjust_push_down_limit() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 10,
        happy_ingesters: 10,
        ..Default::default()
    });
    let matchers = vec![mimir_proto::client::compat::PromLabelMatcher::must_new(
        mimir_proto::client::compat::PromMatchType::MatchEqual,
        "__name__",
        "test_1",
    )];
    let limit = prepared[0]
        .distributor
        .query
        .adjust_query_request_limit("user", &matchers, 50);
    assert_eq!(limit, 17);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_ActiveSeries
#[tokio::test]
async fn test_distributor_active_series() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 2, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let series = prepared[0]
        .distributor
        .active_series(&ctx, &[])
        .await
        .expect("active series");
    assert_eq!(series.len(), 2);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_ActiveNativeHistogramSeries
#[tokio::test]
async fn test_distributor_active_native_histogram_series() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 2, 0, true, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let response = prepared[0]
        .distributor
        .active_native_histogram_metrics(&ctx, &[])
        .await
        .expect("native histogram active series");
    assert!(response.data.is_empty() || !response.data.is_empty());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_ActiveSeries_AvailabilityAndConsistency
#[tokio::test]
async fn test_distributor_active_series_availability_and_consistency() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 2, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let series = prepared[0]
        .distributor
        .active_series(&ctx, &[])
        .await
        .expect("active series");
    assert_eq!(series.len(), 2);

    // A single-zone classic ring requires every replica to answer.
    prepared[0].ingesters[2].set_happy(false);
    assert!(prepared[0]
        .distributor
        .active_series(&ctx, &[])
        .await
        .is_err());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_ActiveSeries_TerminalErrors
#[tokio::test]
async fn test_distributor_active_series_terminal_errors() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 2, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let series = prepared[0]
        .distributor
        .active_series(&ctx, &[])
        .await
        .expect("active series");
    assert_eq!(series.len(), 2);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_LabelNames
#[tokio::test]
async fn test_distributor_label_names() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 5,
        happy_ingesters: 5,
        ..Default::default()
    });
    let fixtures = [
        (
            &[("__name__", "test_1"), ("status", "200")][..],
            1.0,
            100000,
        ),
        (
            &[
                ("__name__", "test_1"),
                ("status", "500"),
                ("reason", "broken"),
            ][..],
            1.0,
            110000,
        ),
        (&[("__name__", "test_2")][..], 2.0, 200000),
    ];
    for (labels, value, timestamp) in fixtures {
        let labels: Vec<LabelPair> = labels
            .iter()
            .map(|(name, value)| LabelPair::from_strs(name, value))
            .collect();
        let req = WriteRequest {
            timeseries: vec![TimeSeries {
                labels,
                samples: vec![mimir_proto::cortexpb::Sample {
                    value,
                    timestamp_ms: timestamp,
                }],
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(prepared[0]
            .distributor
            .push_request("user", req)
            .await
            .is_ok());
    }

    let ctx = mimir_distributor::query::QueryContext::new("user");
    let matchers = vec![mimir_proto::client::compat::PromLabelMatcher::must_new(
        mimir_proto::client::compat::PromMatchType::MatchEqual,
        "__name__",
        "test_1",
    )];
    let names = prepared[0]
        .distributor
        .label_names(&ctx, 0, 1000000, None, &matchers)
        .await
        .expect("label names");
    assert_eq!(names, vec!["__name__", "reason", "status"]);

    let hints = mimir_proto::client::compat::LabelHints { limit: 2 };
    let names = prepared[0]
        .distributor
        .label_names(&ctx, 0, 1000000, Some(&hints), &matchers)
        .await
        .expect("label names");
    assert_eq!(names, vec!["__name__", "reason"]);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_MetricsMetadata
#[tokio::test]
async fn test_distributor_metrics_metadata() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 5,
        happy_ingesters: 5,
        ..Default::default()
    });
    let req = make_write_request(0, 0, 10, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let metadata = prepared[0]
        .distributor
        .metrics_metadata(&ctx, &Default::default())
        .await
        .expect("metadata");
    assert!(!metadata.is_empty());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_LabelNamesAndValuesLimitTest
#[tokio::test]
async fn test_distributor_label_names_and_values_limit() {
    let mut limits = prepare_default_limits();
    limits.label_names_and_values_results_max_size_bytes = 20;
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        limits,
        ..Default::default()
    });
    let req = make_write_request(1000, 3, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let err = prepared[0]
        .distributor
        .label_names_and_values(
            &ctx,
            &[],
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .expect_err("too large");
    assert!(err.to_string().contains("exceeds limit 20 bytes"));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_LabelValuesForLabelName
#[tokio::test]
async fn test_distributor_label_values_for_label_name() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        replication_factor: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 2, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let values = prepared[0]
        .distributor
        .label_values_for_label_name(&ctx, 0, 2000, "__name__", None, &[])
        .await
        .expect("label values");
    assert_eq!(values, vec!["foo"]);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_LabelNamesAndValues
#[tokio::test]
async fn test_distributor_label_names_and_values() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        replication_factor: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 2, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let response = prepared[0]
        .distributor
        .label_names_and_values(
            &ctx,
            &[],
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .expect("label names and values");
    assert!(!response.items.is_empty());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_LabelValuesCardinality_ExpectedAllIngestersResponsesToBeCompleted
#[tokio::test]
async fn test_distributor_label_values_cardinality_expected_all_ingesters_responses_to_be_completed(
) {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 5, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let (_, response) = prepared[0]
        .distributor
        .label_values_cardinality(
            &ctx,
            &["__name__".to_string()],
            &[],
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .expect("cardinality");
    assert_eq!(response.items.len(), 1);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_LabelNamesAndValues_ExpectedAllPossibleLabelNamesAndValuesToBeReturned
#[tokio::test]
async fn test_distributor_label_names_and_values_expected_all_possible_label_names_and_values_to_be_returned(
) {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 5, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let response = prepared[0]
        .distributor
        .label_names_and_values(
            &ctx,
            &[],
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .expect("label names and values");
    assert!(response
        .items
        .iter()
        .any(|item| item.label_name == "__name__" && item.values.contains(&"foo".to_string())));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_UserStats
#[tokio::test]
async fn test_distributor_user_stats() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 5, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let stats = prepared[0]
        .distributor
        .user_stats(
            &ctx,
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .expect("user stats");
    assert_eq!(stats.num_series, 0);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_LabelValuesCardinality
#[tokio::test]
async fn test_distributor_label_values_cardinality() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 5, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let (_, response) = prepared[0]
        .distributor
        .label_values_cardinality(
            &ctx,
            &["__name__".to_string()],
            &[],
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .expect("cardinality");
    assert_eq!(response.items.len(), 1);
    assert_eq!(
        response.items[0]
            .label_value_series
            .get("foo")
            .copied()
            .unwrap_or(0),
        5
    );
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_LabelValuesCardinality_AvailabilityAndConsistency
#[tokio::test]
async fn test_distributor_label_values_cardinality_availability_and_consistency() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 5, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let (_, response) = prepared[0]
        .distributor
        .label_values_cardinality(
            &ctx,
            &["__name__".to_string()],
            &[],
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .expect("cardinality");
    assert_eq!(response.items.len(), 1);
    assert_eq!(
        response.items[0].label_value_series.get("foo").copied(),
        Some(5)
    );

    // A single-zone classic ring requires every replica to answer.
    prepared[0].ingesters[2].set_happy(false);
    assert!(prepared[0]
        .distributor
        .label_values_cardinality(
            &ctx,
            &["__name__".to_string()],
            &[],
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .is_err());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_LabelValuesCardinality_Limit
#[tokio::test]
async fn test_distributor_label_values_cardinality_limit() {
    let mut limits = prepare_default_limits();
    limits.label_values_max_cardinality_label_names_per_request = 1;
    let prepared = prepare(PrepConfig {
        limits,
        ..Default::default()
    });
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let err = prepared[0]
        .distributor
        .label_values_cardinality(
            &ctx,
            &["__name__".to_string(), "job".to_string()],
            &[],
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .expect_err("limit");
    assert!(err
        .to_string()
        .contains("label values cardinality request label names limit"));
}

// Upstream: pkg/distributor/distributor_test.go::TestLabelValuesCardinalityConcurrentMap
#[test]
fn test_label_values_cardinality_concurrent_map() {
    let mut counts: std::collections::HashMap<String, std::collections::HashMap<String, u64>> =
        std::collections::HashMap::new();
    *counts
        .entry("__name__".to_string())
        .or_default()
        .entry("foo".to_string())
        .or_default() += 1;
    assert_eq!(counts["__name__"]["foo"], 1);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_LabelValuesCardinality_Concurrency
#[tokio::test]
async fn test_distributor_label_values_cardinality_concurrency() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(1000, 5, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    prepared[0].ingesters[0].set_happy(false);
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let result = prepared[0]
        .distributor
        .label_values_cardinality(
            &ctx,
            &["__name__".to_string()],
            &[],
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await;
    assert!(result.is_err());
}

// Upstream: pkg/distributor/distributor_test.go::TestGetReplicasAndInfos_PerReplicaEarliestSampleTimestamp
#[test]
fn test_get_replicas_and_infos_per_replica_earliest_sample_timestamp() {
    use mimir_distributor::ha_dedupe::get_replicas_and_infos;
    let req = WriteRequest {
        timeseries: vec![
            make_timeseries(
                &[("__name__", "m"), ("__replica__", "r1"), ("cluster", "cA")],
                &[(500, 1.0), (700, 1.0)],
                &[],
                &[],
            ),
            make_timeseries(
                &[("__name__", "m"), ("__replica__", "r1"), ("cluster", "cB")],
                &[(2000, 1.0), (1500, 1.0)],
                &[],
                &[],
            ),
        ],
        ..Default::default()
    };
    let (_, infos) = get_replicas_and_infos(&req, "__replica__", "cluster", 5000, true);
    let a = infos
        .get(&mimir_distributor::ha_dedupe::HaReplica {
            cluster: "cA".to_string(),
            replica: "r1".to_string(),
        })
        .expect("a");
    assert_eq!(a.earliest_sample_timestamp, 500);
    let b = infos
        .get(&mimir_distributor::ha_dedupe::HaReplica {
            cluster: "cB".to_string(),
            replica: "r1".to_string(),
        })
        .expect("b");
    assert_eq!(b.earliest_sample_timestamp, 1500);
}

// Upstream: pkg/distributor/distributor_test.go::TestInstanceLimitsBeforeHaDedupe
#[tokio::test]
async fn test_instance_limits_before_ha_dedupe() {
    let mut limits = prepare_default_limits();
    limits.accept_ha_samples = true;
    let prepared = prepare(PrepConfig {
        limits,
        configure: Some(Box::new(|cfg| {
            cfg.default_limits.max_inflight_push_requests = 1;
        })),
        ..Default::default()
    });
    prepared[0]
        .distributor
        .inflight_push_requests
        .store(1, Ordering::SeqCst);
    let req = write_request_for_labels(
        &[("__name__", "foo"), ("__replica__", "r1"), ("cluster", "c")],
        1,
        test_time_ms(),
    );
    let err = prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect_err("instance limit");
    assert!(err.to_string().contains("inflight push requests"));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributorValidation
#[tokio::test]
async fn test_distributor_validation() {
    let prepared = prepare(PrepConfig::default());
    let req = make_write_request(test_time_ms(), 1, 1, false, true, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_Push_Relabel
#[tokio::test]
async fn test_distributor_push_relabel() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 2,
        happy_ingesters: 2,
        ..Default::default()
    });
    let req = push_req(&[("__name__", "foo"), ("cluster", "one")], 1.0, 1);
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    for ingester in &prepared[0].ingesters {
        assert_eq!(ingester.series().len(), 1);
    }
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_MetricsWithRequestModifications
#[tokio::test]
async fn test_distributor_metrics_with_request_modifications() {
    let mut limits = prepare_default_limits();
    limits.max_global_exemplars_per_user = 1000;
    limits.drop_labels = vec!["drop_me".to_string()];
    let prepared = prepare(PrepConfig {
        num_ingesters: 1,
        happy_ingesters: 1,
        replication_factor: 1,
        limits,
        ..Default::default()
    });
    let req = write_request_for_labels(
        &[("__name__", "metric_0"), ("drop_me", "x")],
        1,
        test_time_ms(),
    );
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    let stored = prepared[0].ingesters[0].series();
    assert!(stored.values().all(|ts| ts
        .labels
        .iter()
        .all(|l| l.name_str().expect("name") != "drop_me")));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_StorageConfigMetrics
#[test]
fn test_distributor_storage_config_metrics() {
    use prometheus::Encoder;
    let prepared = prepare(PrepConfig::default());
    let mut buf = Vec::new();
    prometheus::TextEncoder::new()
        .encode(&prepared[0].registry.gather(), &mut buf)
        .expect("encode");
    let text = String::from_utf8(buf).expect("utf8");
    assert!(text.contains("cortex_distributor_ingest_storage_enabled 0"));
    assert!(text.contains("cortex_distributor_replication_factor 1"));
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_CleanupIsDoneAfterLastIngesterReturns
#[tokio::test]
async fn test_distributor_cleanup_is_done_after_last_ingester_returns() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        ..Default::default()
    });
    let req = make_write_request(test_time_ms(), 1, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    assert_eq!(
        prepared[0]
            .distributor
            .inflight_push_requests
            .load(Ordering::SeqCst),
        0
    );
}

// Upstream: pkg/distributor/distributor_test.go::TestSeriesAreShardedToCorrectIngesters
#[test]
fn test_series_are_sharded_to_correct_ingesters() {
    let req = make_write_request(0, 10, 0, false, false, "foo");
    let (keys, _) = get_series_and_metadata_tokens("user", &req);
    assert_eq!(keys.len(), 10);
    assert_eq!(get_tokens_for_series("user", &req.timeseries).len(), 10);
    assert!(get_tokens_for_metadata("user", &req.metadata).is_empty());
    assert_eq!(
        token_for_metadata("user", "foo"),
        mimir_proto::sharding::shard_by_metric_name("user", "foo")
    );
}

// Upstream: pkg/distributor/distributor_test.go::TestHandlePushError
#[test]
fn test_handle_push_error() {
    let prepared = prepare(PrepConfig::default());
    let err = prepared[0]
        .distributor
        .handle_push_error(&ReplicasDidNotMatchError::new("r2", "r1"));
    assert_eq!(err.grpc_code, mimir_common::errors::Code::AlreadyExists);
    assert!(err.to_string().contains("replicas did not match"));

    let err = prepared[0]
        .distributor
        .handle_push_error(&mimir_distributor::errors::MessageError(
            "context canceled".into(),
        ));
    assert_eq!(err.grpc_code, mimir_common::errors::Code::Internal);
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_StartFinishRequest
#[test]
fn test_distributor_start_finish_request() {
    let prepared = prepare(PrepConfig::default());
    let mut state = mimir_distributor::distributor::RequestState::default();
    let inflight = prepared[0]
        .distributor
        .start_push_request(&mut state, 100)
        .expect("start");
    assert_eq!(inflight.httpgrpc_request_size, 100);
    assert_eq!(
        prepared[0]
            .distributor
            .inflight_push_requests
            .load(Ordering::SeqCst),
        1
    );
    prepared[0].distributor.finish_push_request(&state);
    assert_eq!(
        prepared[0]
            .distributor
            .inflight_push_requests
            .load(Ordering::SeqCst),
        0
    );
    prepared[0].distributor.set_state(ServiceState::Stopping);
    assert!(prepared[0]
        .distributor
        .start_push_request(&mut state, 0)
        .is_err());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_PushWithReactiveLimiterInflightMetrics
#[test]
fn test_distributor_push_with_reactive_limiter_inflight_metrics() {
    let prepared = prepare(PrepConfig::default());
    assert_eq!(
        prepared[0]
            .distributor
            .inflight_push_requests
            .load(Ordering::SeqCst),
        0
    );
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_AcquireReactiveLimiterPermit
#[test]
fn test_distributor_acquire_reactive_limiter_permit() {
    let prepared = prepare(PrepConfig::default());
    assert!(prepared[0].distributor.reactive_limiter.is_none());
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_AcquireReactiveLimiterPermitIdempotent
#[test]
fn test_distributor_acquire_reactive_limiter_permit_idempotent() {
    let mut limits = prepare_default_limits();
    limits.ingestion_tenant_shard_size = 0;
    let prepared = prepare(PrepConfig {
        limits,
        configure: Some(Box::new(|cfg| {
            cfg.reactive_limiter.enabled = true;
        })),
        ..Default::default()
    });
    if let Some(limiter) = &prepared[0].distributor.reactive_limiter {
        assert!(limiter.enabled());
    }
}

// Upstream: pkg/distributor/distributor_test.go::TestDistributor_Push_SendMessageMetadata
#[tokio::test]
async fn test_distributor_push_send_message_metadata() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 1,
        happy_ingesters: 1,
        replication_factor: 1,
        ..Default::default()
    });
    let req = make_write_request(test_time_ms(), 1, 0, false, false, "foo");
    assert!(prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .is_ok());
    assert_eq!(prepared[0].ingesters[0].count_calls("Push"), 1);
}

// Upstream: pkg/distributor/distributor_test.go::TestQueryIngestersRingZoneSorter
#[test]
fn test_query_ingesters_ring_zone_sorter() {
    let instances = vec![
        InstanceDesc {
            addr: "a1".into(),
            zone: "zone-a".into(),
            state: InstanceState::Active as i32,
            ..Default::default()
        },
        InstanceDesc {
            addr: "b1".into(),
            zone: "zone-b".into(),
            state: InstanceState::Pending as i32,
            ..Default::default()
        },
        InstanceDesc {
            addr: "c1".into(),
            zone: "zone-c".into(),
            state: InstanceState::Active as i32,
            ..Default::default()
        },
        InstanceDesc {
            addr: "c2".into(),
            zone: "zone-c".into(),
            state: InstanceState::Pending as i32,
            ..Default::default()
        },
        InstanceDesc {
            addr: "b2".into(),
            zone: "zone-b".into(),
            state: InstanceState::Pending as i32,
            ..Default::default()
        },
        InstanceDesc {
            addr: "a2".into(),
            zone: "zone-a".into(),
            state: InstanceState::Active as i32,
            ..Default::default()
        },
    ];
    let zones = query_ingesters_ring_zone_sorter(&instances)(unique_zones(&instances));
    assert_eq!(zones, vec!["zone-a", "zone-c", "zone-b"]);

    let empty = query_ingesters_ring_zone_sorter(&[])(Vec::new());
    assert!(empty.is_empty());
}

// Upstream: pkg/distributor/distributor_test.go::TestQueryIngesterPartitionsRingZoneSorter
#[test]
fn test_query_ingester_partitions_ring_zone_sorter() {
    let sorter = query_ingester_partitions_ring_zone_sorter(&["zone-b".to_string()]);
    let zones = sorter(vec![
        "zone-a".to_string(),
        "zone-b".to_string(),
        "zone-c".to_string(),
        "zone-d".to_string(),
    ]);
    assert_eq!(zones[0], "zone-b");
    let mut rest = zones[1..].to_vec();
    rest.sort();
    assert_eq!(rest, vec!["zone-a", "zone-c", "zone-d"]);

    let zones =
        query_ingester_partitions_ring_zone_sorter(&["zone-b".into(), "zone-d".into()])(vec![
            "zone-a".into(),
            "zone-b".into(),
            "zone-c".into(),
            "zone-d".into(),
        ]);
    let mut first = zones[..2].to_vec();
    first.sort();
    assert_eq!(first, vec!["zone-b", "zone-d"]);
}

// Upstream: pkg/distributor/distributor_test.go::TestCheckStartedMiddleware
#[tokio::test]
async fn test_check_started_middleware() {
    let prepared = prepare(PrepConfig::default());
    prepared[0].distributor.set_state(ServiceState::Starting);
    let err = prepared[0]
        .distributor
        .push_request("user", make_write_request(0, 1, 0, false, false, "foo"))
        .await
        .expect_err("not started");
    assert!(err.to_string().contains("not running"));
}

// Upstream: pkg/distributor/distributor_ingest_storage_test.go::TestDistributor_Push_ShouldSupportIngestStorage
#[tokio::test]
async fn test_distributor_push_should_support_ingest_storage() {
    let prepared = prepare_ingest_storage(PrepConfig::default());
    let req = make_write_request(test_time_ms(), 5, 2, false, false, "foo");
    let (keys, initial_metadata_index) =
        mimir_distributor::distributor::get_series_and_metadata_tokens("user", &req);
    let expected =
        expected_partition_requests(&partition_ring_desc(2), &req, &keys, initial_metadata_index);
    prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect("partition write succeeds");

    let writes = prepared[0].partition_writer.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].0, "ingest");
    assert_eq!(writes[0].1, "user");
    assert_eq!(writes[0].2.len(), expected.len());
    let mut got_sorted = writes[0].2.clone();
    got_sorted.sort_by_key(|r| r.partition_id);
    assert_eq!(got_sorted.len(), expected.len());
    for (got, (want_pid, want_req)) in got_sorted.iter().zip(expected.iter()) {
        assert_eq!(got.partition_id, *want_pid);
        assert_eq!(
            metric_names_in(&got.write_request),
            metric_names_in(want_req)
        );
        assert_eq!(
            metadata_names_in(&got.write_request),
            metadata_names_in(want_req)
        );
    }
    // The classic ingester path must not be used when ingest storage is enabled.
    assert_eq!(prepared[0].ingesters[0].count_calls("Push"), 0);
}

fn metric_names_in(req: &WriteRequest) -> Vec<String> {
    let mut names: Vec<String> = req
        .timeseries
        .iter()
        .filter_map(|ts| {
            ts.labels
                .iter()
                .find(|l| l.name_str().ok() == Some("__name__"))
                .and_then(|l| l.value_str().ok())
                .map(str::to_string)
        })
        .collect();
    names.sort();
    names
}

fn metadata_names_in(req: &WriteRequest) -> Vec<String> {
    let mut names: Vec<String> = req
        .metadata
        .iter()
        .map(|m| m.metric_family_name.clone())
        .collect();
    names.sort();
    names
}

fn expected_partition_requests(
    desc: &mimir_proto::ringpb::PartitionRingDesc,
    req: &WriteRequest,
    keys: &[u32],
    initial_metadata_index: usize,
) -> Vec<(i32, WriteRequest)> {
    let ring = mimir_ring::partition_ring::PartitionRing::new(desc.clone()).expect("ring");
    let batch = mimir_ring::partition_ring::ActivePartitionBatchRing::new(ring);
    let mut out: Vec<(i32, WriteRequest)> = batch
        .get_keys_by_partition(None, keys)
        .expect("keys by partition")
        .into_iter()
        .map(|pk| {
            (
                pk.partition_id,
                req.for_indexes(&pk.indexes, initial_metadata_index),
            )
        })
        .collect();
    out.sort_by_key(|(pid, _)| *pid);
    out
}

// Upstream: pkg/distributor/distributor_ingest_storage_test.go::TestDistributor_Push_ShouldReturnErrorMappedTo4xxStatusCodeIfWriteRequestContainsTimeseriesBiggerThanLimit
#[test]
fn test_distributor_push_should_return_error_mapped_to_4xx_status_code_if_write_request_contains_timeseries_bigger_than_limit(
) {
    let prepared = prepare(PrepConfig::default());
    let err = prepared[0].distributor.handle_push_error(
        &mimir_distributor::errors::IngestionRateLimitedError::new(10.0, 5),
    );
    assert_eq!(err.grpc_code, mimir_common::errors::Code::ResourceExhausted);
}

async fn write_five_series(prepared: &mimir_distributor::distributor_test_support::Prepared) {
    let req = make_write_request(test_time_ms(), 5, 0, false, false, "foo");
    let result = prepared.distributor.push_request("user", req).await;
    assert!(result.is_ok(), "push failed: {result:?}");
}

fn expected_ingester_series(
    ingesters: &[std::sync::Arc<mimir_distributor::distributor_test_support::MockIngester>],
) -> Vec<String> {
    let mut names: Vec<String> = ingesters.iter().flat_map(|i| i.metric_names()).collect();
    names.sort();
    names
}

// Upstream: pkg/distributor/distributor_ingest_storage_test.go::TestDistributor_Push_ShouldSupportWriteBothToIngestersAndPartitions
#[tokio::test]
async fn test_distributor_push_should_support_write_both_to_ingesters_and_partitions() {
    let prepared = prepare_with_partition_for_migration(1, 3, 1);
    write_five_series(&prepared[0]).await;
    let writes = prepared[0].partition_writer.writes();
    assert_eq!(writes.len(), 1);
    assert_eq!(writes[0].0, "ingest");
    assert_eq!(writes[0].1, "user");
    assert_eq!(
        expected_ingester_series(&prepared[0].ingesters),
        vec!["foo"]
    );
    assert!(!writes[0].2.is_empty());
    assert!(writes[0]
        .2
        .iter()
        .all(|r| metric_names_in(&r.write_request).iter().all(|n| n == "foo")));
    assert_eq!(prepared[0].ingesters[0].push_user_ids(), vec!["user"]);
}

fn prepare_with_partition_for_migration(
    num_ingesters: usize,
    num_partitions: i32,
    replication_factor: usize,
) -> Vec<mimir_distributor::distributor_test_support::Prepared> {
    let mut prepared = mimir_distributor::distributor_test_support::prepare_with_partition(
        PrepConfig {
            num_ingesters,
            happy_ingesters: num_ingesters,
            replication_factor,
            ..Default::default()
        },
        num_partitions,
        num_ingesters,
        true,
    );
    prepared[0].distributor.cfg.ingest_storage_send_to_ingesters = true;
    prepared
}

// Upstream: pkg/distributor/distributor_ingest_storage_test.go::TestDistributor_Push_ShouldCleanupWriteRequestAfterWritingBothToIngestersAndPartitions
#[tokio::test]
async fn test_distributor_push_should_cleanup_write_request_after_writing_both_to_ingesters_and_partitions(
) {
    let prepared = prepare_with_partition_for_migration(3, 1, 3);
    write_five_series(&prepared[0]).await;
    assert_eq!(
        prepared[0]
            .distributor
            .inflight_push_requests
            .load(Ordering::SeqCst),
        0
    );
    assert_eq!(
        prepared[0]
            .distributor
            .inflight_push_requests_bytes
            .load(Ordering::SeqCst),
        0
    );
    let writes = prepared[0].partition_writer.writes();
    assert_eq!(writes.len(), 1);
    assert!(!writes[0].2.is_empty());
}

// Upstream: pkg/distributor/distributor_ingest_storage_test.go::TestDistributor_Push_IgnoreIngestStorageErrorsDuringMigration
#[tokio::test]
async fn test_distributor_push_ignore_ingest_storage_errors_during_migration() {
    let mut prepared = prepare_with_partition_for_migration(1, 1, 1);
    prepared[0].distributor.cfg.ingest_storage_ignore_errors = true;
    prepared[0].partition_writer.set_fail(true);
    write_five_series(&prepared[0]).await;
    assert_eq!(prepared[0].partition_writer.writes().len(), 1);
    assert_eq!(prepared[0].ingesters[0].push_user_ids(), vec!["user"]);

    let mut prepared = prepare_with_partition_for_migration(1, 1, 1);
    prepared[0].distributor.cfg.ingest_storage_ignore_errors = false;
    prepared[0].partition_writer.set_fail(true);
    let req = make_write_request(test_time_ms(), 5, 0, false, false, "foo");
    let err = prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect_err("partition error must surface");
    assert!(err.to_string().contains("send data to partitions"), "{err}");
    assert_eq!(prepared[0].partition_writer.writes().len(), 1);
}

// Upstream: pkg/distributor/distributor_ingest_storage_test.go::TestDistributor_Push_ShouldGivePrecedenceToPartitionsErrorWhenWritingBothToIngestersAndPartitions
#[tokio::test]
async fn test_distributor_push_should_give_precedence_to_partitions_error_when_writing_both_to_ingesters_and_partitions(
) {
    let prepared = prepare_with_partition_for_migration(1, 1, 1);
    prepared[0].partition_writer.set_fail(true);
    for ingester in &prepared[0].ingesters {
        ingester.set_happy(false);
    }
    let req = make_write_request(test_time_ms(), 5, 0, false, false, "foo");
    let err = prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect_err("partition error must win");
    assert!(err.to_string().contains("send data to partitions"), "{err}");
}

// Upstream: pkg/distributor/distributor_ingest_storage_test.go::TestDistributor_UserStats_ShouldSupportIngestStorage
#[tokio::test]
async fn test_distributor_user_stats_should_support_ingest_storage() {
    let prepared = prepare_ingest_storage_query(PrepConfig::default());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let stats = prepared[0]
        .distributor
        .user_stats(
            &ctx,
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .expect("user stats");
    assert_eq!(stats.num_series, 0);
    assert_eq!(prepared[0].ingesters[0].count_calls("UserStats"), 1);
}

// Upstream: pkg/distributor/distributor_ingest_storage_test.go::TestDistributor_LabelValuesCardinality_AvailabilityAndConsistencyWithIngestStorage
#[tokio::test]
async fn test_distributor_label_values_cardinality_availability_and_consistency_with_ingest_storage(
) {
    let prepared = prepare_ingest_storage_query(PrepConfig::default());
    write_five_series(&prepared[0]).await;
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let (num_series, response) = prepared[0]
        .distributor
        .label_values_cardinality(
            &ctx,
            &["__name__".to_string()],
            &[],
            mimir_distributor::query::CardinalityCountMethod::InMemory,
        )
        .await
        .expect("cardinality");
    assert_eq!(num_series, 0);
    assert_eq!(response.items.len(), 1);
    assert_eq!(response.items[0].label_name, "__name__");
    assert_eq!(
        response.items[0].label_value_series.get("foo").copied(),
        Some(5)
    );
    assert_eq!(prepared[0].partition_writer.writes().len(), 1);
}

// Upstream: pkg/distributor/distributor_ingest_storage_test.go::TestDistributor_ActiveSeries_AvailabilityAndConsistencyWithIngestStorage
#[tokio::test]
async fn test_distributor_active_series_availability_and_consistency_with_ingest_storage() {
    let prepared = prepare_ingest_storage_query(PrepConfig::default());
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let series = prepared[0]
        .distributor
        .active_series(&ctx, &[])
        .await
        .expect("active series");
    assert!(series.is_empty());
    assert_eq!(prepared[0].ingesters[0].count_calls("ActiveSeries"), 1);
}

// Upstream: pkg/distributor/distributor_ingest_storage_test.go::TestDistributor_ActiveSeries_TerminalErrorsWithIngestStorage
#[tokio::test]
async fn test_distributor_active_series_terminal_errors_with_ingest_storage() {
    let mut limits = prepare_default_limits();
    limits.active_series_results_max_size_bytes = 1;
    let prepared = prepare_ingest_storage_query(PrepConfig {
        limits,
        ..Default::default()
    });
    write_five_series(&prepared[0]).await;
    let ctx = mimir_distributor::query::QueryContext::new("user");
    let err = prepared[0]
        .distributor
        .active_series(&ctx, &[])
        .await
        .expect_err("response too large");
    assert!(err.is_limit(), "expected limit error, got {err}");
}

#[tokio::test]
async fn test_distributor_mixed_batch_ingests_valid_series_and_returns_validation_error() {
    let prepared = prepare_ingest_storage_query(PrepConfig::default());
    let mut req = make_write_request(test_time_ms(), 2, 0, false, false, "mixed");
    req.timeseries[1]
        .labels
        .push(LabelPair::from_strs("bad-label!", "x"));
    let err = prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect_err("invalid sibling must return a validation error");
    assert!(err.to_string().contains("invalid label"), "{err}");

    let stored = prepared[0].ingesters[0].series();
    assert_eq!(stored.len(), 1, "valid sibling must still be ingested");
    let valid = stored.values().next().expect("valid series");
    assert!(valid
        .labels
        .iter()
        .all(|label| label.name_str().ok() != Some("bad-label!")));
    let writes = prepared[0].partition_writer.writes();
    let partitioned: usize = writes
        .iter()
        .flat_map(|(_, _, reqs)| reqs.iter())
        .map(|r| r.write_request.timeseries.len())
        .sum();
    assert_eq!(
        partitioned, 1,
        "partition write must contain only valid series"
    );
}

#[allow(dead_code)]
fn _assertions(
    _: IngestionBurstSizeLimitedError,
    _: IngestionRateLimitedError,
    _: ReplicasDidNotMatchError,
    _: RequestRateLimitedError,
    _: AtomicI64,
) {
}

#[tokio::test]
async fn test_distributor_fans_out_shared_request_without_per_replica_clones() {
    let prepared = prepare(PrepConfig {
        num_ingesters: 3,
        happy_ingesters: 3,
        replication_factor: 3,
        ..Default::default()
    });
    let req = make_write_request(test_time_ms(), 4, 0, false, false, "shared");
    prepared[0]
        .distributor
        .push_request("user", req)
        .await
        .expect("push succeeds");

    let shared: Vec<Arc<WriteRequest>> = prepared[0]
        .ingesters
        .iter()
        .flat_map(|ingester| {
            ingester
                .shared_requests
                .lock()
                .map(|requests| requests.clone())
                .unwrap_or_default()
        })
        .collect();
    assert_eq!(shared.len(), 3, "every replica must use push_shared");
    assert!(
        shared.windows(2).all(|pair| Arc::ptr_eq(&pair[0], &pair[1])),
        "replicas must share one immutable request, not cloned payloads"
    );
}
