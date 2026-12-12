mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use mimir_proto::cortexpb::{LabelPair, MetricMetadata, TimeSeries};
use support::{
    counter_value, float_samples_sum, histogram_samples_sum, metric_family_exists, nop_logger,
    test_config_float, test_config_hist, MockClient,
};

use mimir_continuoustest::client::{Metadata, RequestOption};
use mimir_continuoustest::manager::Test;
use mimir_continuoustest::util::{
    generate_sine_wave_series, generate_sine_wave_value, histogram_profiles_for_write_protocol,
    query_sum_float, query_sum_float_fan_out, query_sum_hist, Matrix, SampleHistogramPair,
    SamplePair, SampleStream, Vector, WriteProtocol, FLOAT_METRIC_NAME, WRITE_INTERVAL_MS,
};
use mimir_continuoustest::write_read_series::{MetricHistory, WriteReadSeriesTest};
use mimir_continuoustest::write_read_util::MimirClient;

fn new_test(
    cfg: mimir_continuoustest::config::WriteReadSeriesTestConfig,
    client: Arc<dyn MimirClient>,
) -> WriteReadSeriesTest {
    WriteReadSeriesTest::new(cfg, client, WriteProtocol::Prometheus, nop_logger(), None)
}

fn setup_client(client: &MockClient) {
    *client.write_status.lock().unwrap() = (200, None);
    *client.query_range_response.lock().unwrap() = Some(Ok(Vec::new()));
    *client.query_response.lock().unwrap() = Some(Ok(Vec::new()));
}

/// Mock that computes the expected series for each query timestamp on the fly, like the
/// testify mock returns in the upstream test.
struct SmartClient {
    inner: Arc<MockClient>,
    protocol: WriteProtocol,
}

impl SmartClient {
    fn new(inner: Arc<MockClient>) -> Self {
        Self {
            inner,
            protocol: WriteProtocol::Prometheus,
        }
    }

    fn value_for(&self, metric_name: &str, ts: i64, num_series: i64) -> Option<SamplePair> {
        if metric_name == query_sum_float(FLOAT_METRIC_NAME)
            || metric_name == query_sum_float_fan_out(FLOAT_METRIC_NAME)
        {
            return Some(SamplePair {
                timestamp_ms: ts,
                value: generate_sine_wave_value(ts) * num_series as f64,
            });
        }
        None
    }

    fn histogram_for(
        &self,
        metric_name: &str,
        ts: i64,
        num_series: i64,
    ) -> Option<SampleHistogramPair> {
        for profile in histogram_profiles_for_write_protocol(&self.protocol) {
            if metric_name == query_sum_hist(&profile.metric_name)
                || metric_name
                    == mimir_continuoustest::util::query_sum_hist_fan_out(&profile.metric_name)
            {
                return Some(SampleHistogramPair {
                    timestamp_ms: ts,
                    histogram: profile.generate_sample_histogram.as_ref()(ts, num_series),
                });
            }
        }
        None
    }
}

#[async_trait::async_trait]
impl MimirClient for SmartClient {
    async fn write_series(
        &self,
        series: &[TimeSeries],
        metadata: &[MetricMetadata],
    ) -> (i32, Result<(), String>) {
        self.inner.write_series(series, metadata).await
    }

    async fn query_range(
        &self,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        _options: &[RequestOption],
    ) -> Result<Matrix, String> {
        self.inner
            .calls
            .lock()
            .unwrap()
            .push(support::Call::QueryRange(
                query.to_string(),
                start_ms,
                end_ms,
                step_ms,
            ));
        let num_series = 2;
        if let Some(mut pair) = self.value_for(query, start_ms, num_series) {
            let mut values = vec![pair.clone()];
            let mut ts = start_ms + step_ms;
            while ts <= end_ms {
                pair.timestamp_ms = ts;
                pair.value = generate_sine_wave_value(ts) * num_series as f64;
                values.push(pair.clone());
                ts += step_ms;
            }
            return Ok(vec![SampleStream {
                values,
                ..Default::default()
            }]);
        }
        let mut histograms = Vec::new();
        let mut ts = start_ms;
        while ts <= end_ms {
            if let Some(pair) = self.histogram_for(query, ts, num_series) {
                histograms.push(pair);
            }
            ts += step_ms;
        }
        Ok(vec![SampleStream {
            histograms,
            ..Default::default()
        }])
    }

    async fn query(
        &self,
        query: &str,
        ts_ms: i64,
        _options: &[RequestOption],
    ) -> Result<Vector, String> {
        self.inner
            .calls
            .lock()
            .unwrap()
            .push(support::Call::Query(query.to_string(), ts_ms));
        if let Some(pair) = self.value_for(query, ts_ms, 2) {
            return Ok(vec![SampleStream {
                values: vec![pair],
                ..Default::default()
            }]);
        }
        if let Some(pair) = self.histogram_for(query, ts_ms, 2) {
            return Ok(vec![SampleStream {
                histograms: vec![pair],
                ..Default::default()
            }]);
        }
        Ok(Vec::new())
    }

    async fn metadata(&self, metric_name: &str) -> Result<Metadata, String> {
        self.inner
            .calls
            .lock()
            .unwrap()
            .push(support::Call::Metadata(metric_name.to_string()));
        for profile in histogram_profiles_for_write_protocol(&self.protocol) {
            if profile.metric_name == metric_name {
                return Ok(Metadata {
                    r#type: md_type_name(profile.metadata[0].r#type),
                    help: profile.metadata[0].help.clone(),
                    unit: profile.metadata[0].unit.clone(),
                });
            }
        }
        if metric_name == FLOAT_METRIC_NAME {
            let md = mimir_continuoustest::util::float_metric_metadata()[0].clone();
            return Ok(Metadata {
                r#type: md_type_name(md.r#type),
                help: md.help,
                unit: md.unit,
            });
        }
        Ok(Metadata::default())
    }

    fn protocol(&self) -> WriteProtocol {
        self.protocol
    }
}

// Upstream: pkg/continuoustest/write_read_series_test.go::TestWriteReadSeriesTest_Run_FanOutQuery
#[tokio::test]
async fn test_write_read_series_test_run_fan_out_query() {
    let client = Arc::new(MockClient::new());
    setup_client(&client);
    let mut cfg = test_config_float();
    cfg.fan_out_query = true;
    let mut test = new_test(cfg, client.clone());
    let now = 1_000_000i64;
    let _ = test.run(now).await;

    let ranges = client.query_ranges();
    let queries = client.queries();
    assert_eq!(8, ranges.len());
    assert_eq!(8, queries.len());
    assert!(ranges
        .iter()
        .any(|r| r.0 == query_sum_float(FLOAT_METRIC_NAME)));
    assert!(ranges
        .iter()
        .any(|r| r.0 == query_sum_float_fan_out(FLOAT_METRIC_NAME)));
    assert!(queries
        .iter()
        .any(|q| q.0 == query_sum_float(FLOAT_METRIC_NAME)));
    assert!(queries
        .iter()
        .any(|q| q.0 == query_sum_float_fan_out(FLOAT_METRIC_NAME)));
    assert!(query_sum_float_fan_out(FLOAT_METRIC_NAME)
        .contains(&format!(r#"{{__name__=~"{}.*"}}"#, FLOAT_METRIC_NAME)));
}

// Upstream: pkg/continuoustest/write_read_series_test.go::TestWriteReadSeriesTest_Run
#[tokio::test]
async fn test_write_read_series_test_run() {
    for (cfg, tuple_count, hist) in [
        (test_config_float(), 1usize, false),
        (test_config_hist(), 4usize, true),
    ] {
        // Already aligned timestamp.
        let client = Arc::new(MockClient::new());
        setup_client(&client);
        let registry = prometheus::Registry::new();
        let mut test = WriteReadSeriesTest::new(
            cfg.clone(),
            client.clone(),
            WriteProtocol::Prometheus,
            nop_logger(),
            Some(&registry),
        );
        let now = 1_000_000i64;
        let _ = test.run(now).await;
        assert_eq!(tuple_count, client.writes().len());
        assert_eq!(4 * tuple_count, client.query_ranges().len());
        assert_eq!(4 * tuple_count, client.queries().len());
        for name in [
            "mimir_continuous_test_writes_total",
            "mimir_continuous_test_writes_request_duration_seconds",
            "mimir_continuous_test_queries_total",
            "mimir_continuous_test_queries_request_duration_seconds",
            "mimir_continuous_test_query_result_checks_total",
            "mimir_continuous_test_query_result_checks_failed_total",
        ] {
            assert!(
                metric_family_exists(&registry, name),
                "missing metric {name}"
            );
        }
        assert_eq!(
            1.0 * tuple_count as f64,
            counter_value(
                &registry,
                "mimir_continuous_test_queries_total",
                &[("test", "write-read-series"), ("type", "metadata")]
            )
        );
        let writes = client.writes();
        if hist {
            for (i, profile) in histogram_profiles_for_write_protocol(&WriteProtocol::Prometheus)
                .iter()
                .enumerate()
            {
                let expected = (profile.generate_series)(
                    &profile.metric_name,
                    now,
                    2,
                    vec![LabelPair::from_strs("protocol", "prometheus")],
                );
                assert_eq!(expected, writes[i].0);
            }
        } else {
            let expected = generate_sine_wave_series(
                FLOAT_METRIC_NAME,
                now,
                2,
                vec![LabelPair::from_strs("protocol", "prometheus")],
            );
            assert_eq!(expected, writes[0].0);
        }
        assert!(client
            .query_ranges()
            .iter()
            .any(|r| r.1 == now && r.2 == now && r.3 == WRITE_INTERVAL_MS));
        assert!(client.queries().iter().any(|q| q.1 == now));

        // Non-aligned timestamp.
        let client = Arc::new(MockClient::new());
        setup_client(&client);
        let mut test = new_test(cfg.clone(), client.clone());
        let now = 999_000i64;
        let _ = test.run(now).await;
        let expected_ts = 980_000i64;
        assert!(client.writes().iter().all(|(s, _)| {
            s[0].samples.first().map(|x| x.timestamp_ms) == Some(expected_ts)
                || s[0]
                    .histograms
                    .first()
                    .map(|h| h.timestamp == expected_ts)
                    .unwrap_or(false)
        }));

        // Catch-up from last written timestamp.
        let client = Arc::new(MockClient::new());
        setup_client(&client);
        let mut test = new_test(cfg.clone(), client.clone());
        if hist {
            for m in &mut test.hist_metrics {
                m.last_written_timestamp_ms = 940_000;
            }
        } else {
            test.float_metric.last_written_timestamp_ms = 940_000;
        }
        let now = 1_000_000i64;
        let _ = test.run(now).await;
        assert_eq!(3 * tuple_count, client.writes().len());
        assert!(client
            .query_ranges()
            .iter()
            .any(|r| r.1 == 960_000 && r.2 == 1_000_000));

        // Network error stops writes after first attempt.
        let client = Arc::new(MockClient::new());
        *client.write_status.lock().unwrap() = (0, Some("network error".to_string()));
        let mut test = new_test(cfg.clone(), client.clone());
        if hist {
            for m in &mut test.hist_metrics {
                m.last_written_timestamp_ms = 940_000;
            }
        } else {
            test.float_metric.last_written_timestamp_ms = 940_000;
        }
        let _ = test.run(1_000_000).await;
        assert_eq!(tuple_count, client.writes().len());
        if hist {
            assert!(test
                .hist_metrics
                .iter()
                .all(|m| m.last_written_timestamp_ms == 940_000));
        } else {
            assert_eq!(940_000, test.float_metric.last_written_timestamp_ms);
        }

        // 5xx stops writes.
        let client = Arc::new(MockClient::new());
        *client.write_status.lock().unwrap() = (500, Some("500 error".to_string()));
        let mut test = new_test(cfg.clone(), client.clone());
        if hist {
            for m in &mut test.hist_metrics {
                m.last_written_timestamp_ms = 940_000;
            }
        } else {
            test.float_metric.last_written_timestamp_ms = 940_000;
        }
        let _ = test.run(1_000_000).await;
        assert_eq!(tuple_count, client.writes().len());

        // 4xx keeps writing but resets query timestamps.
        let client = Arc::new(MockClient::new());
        setup_client(&client);
        *client.write_status.lock().unwrap() = (400, Some("400 error".to_string()));
        let mut test = new_test(cfg.clone(), client.clone());
        if hist {
            for m in &mut test.hist_metrics {
                m.last_written_timestamp_ms = 940_000;
            }
        } else {
            test.float_metric.last_written_timestamp_ms = 940_000;
        }
        let _ = test.run(1_000_000).await;
        assert_eq!(3 * tuple_count, client.writes().len());
        if hist {
            assert!(test
                .hist_metrics
                .iter()
                .all(|m| m.last_written_timestamp_ms == 1_000_000));
            assert!(test
                .hist_metrics
                .iter()
                .all(|m| m.query_min_time_ms == 0 && m.query_max_time_ms == 0));
        } else {
            assert_eq!(1_000_000, test.float_metric.last_written_timestamp_ms);
            assert_eq!(0, test.float_metric.query_min_time_ms);
            assert_eq!(0, test.float_metric.query_max_time_ms);
        }

        // Matching results -> no error.
        let client = Arc::new(MockClient::new());
        setup_client(&client);
        let smart = Arc::new(SmartClient::new(client.clone()));
        let mut test = new_test(cfg.clone(), smart);
        let now = 1_000_000i64;
        let err = test.run(now).await;
        assert!(err.is_ok(), "{err:?}");
        assert_eq!(tuple_count, client.writes().len());
        assert_eq!(4 * tuple_count, client.query_ranges().len());
        assert_eq!(4 * tuple_count, client.queries().len());

        // Mismatched results -> error.
        let client = Arc::new(MockClient::new());
        *client.write_status.lock().unwrap() = (200, None);
        *client.metadata_response.lock().unwrap() = HashMap::new();
        *client.query_range_response.lock().unwrap() = Some(Ok(vec![SampleStream {
            values: vec![SamplePair {
                timestamp_ms: now,
                value: 12345.0,
            }],
            ..Default::default()
        }]));
        *client.query_response.lock().unwrap() = Some(Ok(vec![SampleStream {
            values: vec![SamplePair {
                timestamp_ms: now,
                value: 12345.0,
            }],
            ..Default::default()
        }]));
        let mut test = new_test(cfg.clone(), client.clone());
        let err = test.run(now).await;
        assert!(err.is_err());
    }
}

fn md_type_name(t: i32) -> String {
    mimir_proto::cortexpb::metric_metadata::MetricType::try_from(t)
        .map(|v| v.as_str_name().to_lowercase())
        .unwrap_or_else(|_| "unknown".to_string())
}

// Upstream: pkg/continuoustest/write_read_series_test.go::TestWriteReadSeriesTest_Init
#[tokio::test]
async fn test_write_read_series_test_init() {
    for (cfg, tuple_count, hist) in [
        (test_config_float(), 1usize, false),
        (test_config_hist(), 4usize, true),
    ] {
        let mut cfg = cfg;
        cfg.max_query_age = Duration::from_secs(3 * 24 * 3600);
        let now = 10 * 86400 * 1000;

        // No previously written samples.
        let client = Arc::new(MockClient::new());
        *client.query_range_response.lock().unwrap() = Some(Ok(Vec::new()));
        let mut test = new_test(cfg.clone(), client.clone());
        test.init(now).await.unwrap();
        assert_eq!(tuple_count, client.query_ranges().len());
        assert_eq!(MetricHistory::default(), test.float_metric);
        assert!(test
            .hist_metrics
            .iter()
            .all(|m| *m == MetricHistory::default()));

        // Previously written data in [-2h, -1m].
        let client = Arc::new(MockClient::new());
        let (values, histograms) = if hist {
            let profiles = histogram_profiles_for_write_protocol(&WriteProtocol::Prometheus);
            let mut hs = Vec::new();
            for profile in &profiles {
                hs.push(histogram_samples_sum(
                    now - 2 * 3600 * 1000,
                    now - 60_000,
                    cfg.num_series,
                    WRITE_INTERVAL_MS,
                    profile.generate_sample_histogram.as_ref(),
                ));
            }
            (Vec::new(), hs)
        } else {
            (
                vec![float_samples_sum(
                    now - 2 * 3600 * 1000,
                    now - 60_000,
                    cfg.num_series,
                    WRITE_INTERVAL_MS,
                    &generate_sine_wave_value,
                )],
                Vec::new(),
            )
        };
        *client.query_range_response.lock().unwrap() = Some(Ok(vec![SampleStream {
            values: values.first().cloned().unwrap_or_default(),
            histograms: histograms.first().cloned().unwrap_or_default(),
            ..Default::default()
        }]));
        let mut test = new_test(cfg.clone(), client.clone());
        test.init(now).await.unwrap();
        if hist {
            assert_eq!(now - 60_000, test.hist_metrics[0].last_written_timestamp_ms);
            assert_eq!(
                now - 2 * 3600 * 1000,
                test.hist_metrics[0].query_min_time_ms
            );
            assert_eq!(now - 60_000, test.hist_metrics[0].query_max_time_ms);
        } else {
            assert_eq!(now - 60_000, test.float_metric.last_written_timestamp_ms);
            assert_eq!(now - 2 * 3600 * 1000, test.float_metric.query_min_time_ms);
            assert_eq!(now - 60_000, test.float_metric.query_max_time_ms);
        }

        // Oldest data older than write max age -> start fresh.
        let client = Arc::new(MockClient::new());
        *client.query_range_response.lock().unwrap() = Some(Ok(vec![SampleStream {
            values: float_samples_sum(
                now - 2 * 3600 * 1000,
                now - 3600 * 1000,
                cfg.num_series,
                WRITE_INTERVAL_MS,
                &generate_sine_wave_value,
            ),
            ..Default::default()
        }]));
        let mut test = new_test(cfg.clone(), client.clone());
        test.init(now).await.unwrap();
        if !hist {
            assert_eq!(MetricHistory::default(), test.float_metric);
        }

        // First query fails -> no history.
        let client = Arc::new(MockClient::new());
        *client.query_range_response.lock().unwrap() = Some(Err("failed".to_string()));
        let mut test = new_test(cfg.clone(), client.clone());
        test.init(now).await.unwrap();
        assert_eq!(MetricHistory::default(), test.float_metric);

        // Max query age < 24h.
        let client = Arc::new(MockClient::new());
        *client.query_range_response.lock().unwrap() = Some(Ok(vec![SampleStream {
            values: float_samples_sum(
                now - 2 * 3600 * 1000,
                now - 60_000,
                cfg.num_series,
                WRITE_INTERVAL_MS,
                &generate_sine_wave_value,
            ),
            ..Default::default()
        }]));
        let mut short_cfg = cfg.clone();
        short_cfg.max_query_age = Duration::from_secs(2 * 3600);
        let mut test = new_test(short_cfg, client.clone());
        test.init(now).await.unwrap();
        if !hist {
            assert_eq!(now - 60_000, test.float_metric.last_written_timestamp_ms);
            assert_eq!(now - 2 * 3600 * 1000, test.float_metric.query_min_time_ms);
        }
    }
}

// Upstream: pkg/continuoustest/write_read_series_test.go::TestWriteReadSeriesTest_getRangeQueryTimeRanges
#[tokio::test]
async fn test_write_read_series_test_get_range_query_time_ranges() {
    let cfg = mimir_continuoustest::config::WriteReadSeriesTestConfig {
        max_query_age: Duration::from_secs(2 * 24 * 3600),
        ..Default::default()
    };
    let now = 10 * 86400 * 1000 + 2000;
    let client = Arc::new(MockClient::new());
    let test = new_test(cfg.clone(), client);

    assert!(test.get_query_time_ranges(now, &test.float_metric).is_err());

    let mut records = MetricHistory {
        query_min_time_ms: now - 2 * 24 * 3600 * 1000 - 60_000,
        query_max_time_ms: now - 2 * 24 * 3600 * 1000 - 60_000,
        ..Default::default()
    };
    assert!(test.get_query_time_ranges(now, &records).is_err());

    records = MetricHistory {
        query_min_time_ms: now - 60_000,
        query_max_time_ms: now - 60_000,
        ..Default::default()
    };
    let (ranges, instants) = test.get_query_time_ranges(now, &records).unwrap();
    assert_eq!(2, ranges.len());
    assert_eq!((now - 60_000, now - 60_000), ranges[0]);
    assert_eq!(2, instants.len());
    assert_eq!(now - 60_000, instants[0]);

    records = MetricHistory {
        query_min_time_ms: now - 30 * 60_000,
        query_max_time_ms: now - 60_000,
        ..Default::default()
    };
    let (ranges, instants) = test.get_query_time_ranges(now, &records).unwrap();
    assert_eq!(2, ranges.len());
    assert_eq!((now - 30 * 60_000, now - 60_000), ranges[0]);
    assert_eq!(2, instants.len());
    assert_eq!(now - 60_000, instants[0]);

    records = MetricHistory {
        query_min_time_ms: now - 90 * 60_000,
        query_max_time_ms: now - 80 * 60_000,
        ..Default::default()
    };
    let (ranges, instants) = test.get_query_time_ranges(now, &records).unwrap();
    assert_eq!(2, ranges.len());
    assert_eq!((now - 90 * 60_000, now - 80 * 60_000), ranges[0]);
    assert_eq!(2, instants.len());
    assert_eq!(now - 90 * 60_000, instants[0]);

    records = MetricHistory {
        query_min_time_ms: now - 30 * 3600 * 1000,
        query_max_time_ms: now - 60_000,
        ..Default::default()
    };
    let (ranges, instants) = test.get_query_time_ranges(now, &records).unwrap();
    assert_eq!(4, ranges.len());
    assert_eq!((now - 3600 * 1000, now - 60_000), ranges[0]);
    assert_eq!((now - 24 * 3600 * 1000, now - 60_000), ranges[1]);
    assert_eq!((now - 24 * 3600 * 1000, now - 23 * 3600 * 1000), ranges[2]);
    assert_eq!(3, instants.len());
    assert_eq!(now - 60_000, instants[0]);
    assert_eq!(now - 24 * 3600 * 1000, instants[1]);

    records = MetricHistory {
        query_min_time_ms: now - 30 * 3600 * 1000,
        query_max_time_ms: now - 25 * 3600 * 1000,
        ..Default::default()
    };
    let (ranges, instants) = test.get_query_time_ranges(now, &records).unwrap();
    assert_eq!(1, ranges.len());
    assert_eq!(1, instants.len());

    let mut short_cfg = cfg;
    short_cfg.max_query_age = Duration::from_secs(10 * 60);
    let client = Arc::new(MockClient::new());
    let test = new_test(short_cfg, client);
    records = MetricHistory {
        query_min_time_ms: now - 30 * 3600 * 1000,
        query_max_time_ms: now - 60_000,
        ..Default::default()
    };
    let (ranges, instants) = test.get_query_time_ranges(now, &records).unwrap();
    assert_eq!(2, ranges.len());
    assert_eq!((now - 10 * 60_000, now - 60_000), ranges[0]);
    assert_eq!(2, instants.len());
    assert_eq!(now - 60_000, instants[0]);
}
