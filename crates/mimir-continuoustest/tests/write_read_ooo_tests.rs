mod support;

use std::sync::Arc;
use std::time::Duration;

use mimir_proto::cortexpb::LabelPair;
use support::{float_samples_sum, nop_logger, test_config_ooo, MockClient};

use mimir_continuoustest::manager::Test;
use mimir_continuoustest::util::{
    align_timestamp_to_interval, generate_sine_wave_series, query_sum_float, FLOAT_TYPE_LABEL,
};
use mimir_continuoustest::write_read_ooo::{
    WriteReadOOOTest, INORDER_WRITE_INTERVAL_MS, OOO_FLOAT_METRIC_NAME,
    OUT_OF_ORDER_WRITE_INTERVAL_MS,
};
use mimir_continuoustest::write_read_series::MetricHistory;

fn new_test(
    cfg: mimir_continuoustest::config::WriteReadOOOTestConfig,
    client: Arc<MockClient>,
) -> WriteReadOOOTest {
    WriteReadOOOTest::new(cfg, client, nop_logger(), None)
}

fn setup_client(client: &MockClient) {
    *client.write_status.lock().unwrap() = (200, None);
    *client.query_range_response.lock().unwrap() = Some(Ok(Vec::new()));
    *client.query_response.lock().unwrap() = Some(Ok(Vec::new()));
}

fn assert_history_empty(h: &MetricHistory) {
    assert_eq!(MetricHistory::default(), *h);
}

// Upstream: pkg/continuoustest/write_read_ooo_test.go::TestWriteReadOOO_Init
#[tokio::test]
async fn test_write_read_ooo_init() {
    let now = 10 * 86400 * 1000;
    let exp_query = "sum(max_over_time(mimir_continuous_test_sine_wave_ooo_v2[1s]))";

    // No previously written samples.
    let client = Arc::new(MockClient::new());
    *client.query_range_response.lock().unwrap() = Some(Ok(Vec::new()));
    let mut test = new_test(test_config_ooo(), client.clone());
    test.init(now).await.unwrap();
    assert_eq!(1, client.query_ranges().len());
    assert_history_empty(&test.in_order_samples);
    assert_history_empty(&test.out_of_order_samples);

    // In-order samples found but no OOO.
    let client = Arc::new(MockClient::new());
    let existing = mimir_continuoustest::util::SampleStream {
        values: float_samples_sum(
            now - 2 * 3600 * 1000,
            now - 60_000,
            2,
            INORDER_WRITE_INTERVAL_MS,
            &mimir_continuoustest::util::generate_sine_wave_value,
        ),
        ..Default::default()
    };
    *client.query_range_response.lock().unwrap() = Some(Ok(vec![existing]));
    let mut test = new_test(test_config_ooo(), client.clone());
    test.init(now).await.unwrap();
    assert_eq!(2, client.query_ranges().len());
    assert_eq!(
        now - 60_000,
        test.in_order_samples.last_written_timestamp_ms
    );
    assert_eq!(
        now - 2 * 3600 * 1000,
        test.in_order_samples.query_min_time_ms
    );
    assert_eq!(now - 60_000, test.in_order_samples.query_max_time_ms);
    assert_history_empty(&test.out_of_order_samples);

    // In-order [-3h,-30m] and OOO [-3h,-1h30m].
    let client = Arc::new(MockClient::new());
    let in_order = mimir_continuoustest::util::SampleStream {
        values: float_samples_sum(
            now - 3 * 3600 * 1000,
            now - 30 * 60_000,
            2,
            INORDER_WRITE_INTERVAL_MS,
            &mimir_continuoustest::util::generate_sine_wave_value,
        ),
        ..Default::default()
    };
    let mut dense = float_samples_sum(
        now - 3 * 3600 * 1000,
        now - 90 * 60_000,
        2,
        OUT_OF_ORDER_WRITE_INTERVAL_MS,
        &mimir_continuoustest::util::generate_sine_wave_value,
    );
    let sparse = float_samples_sum(
        now - 90 * 60_000 + INORDER_WRITE_INTERVAL_MS,
        now - 30 * 60_000,
        2,
        INORDER_WRITE_INTERVAL_MS,
        &mimir_continuoustest::util::generate_sine_wave_value,
    );
    dense.extend(sparse);
    let ooo_data = mimir_continuoustest::util::SampleStream {
        values: dense,
        ..Default::default()
    };
    let responses = Arc::new(std::sync::Mutex::new(vec![
        Ok(vec![in_order]),
        Ok(vec![ooo_data]),
    ]));
    let client = Arc::new(SequencedClient {
        inner: client,
        responses,
    });
    // Use the sequenced wrapper through a dedicated helper.
    let mut test = new_test(test_config_ooo(), Arc::new(MockClient::new()));
    test.client = client;
    test.init(now).await.unwrap();
    assert_eq!(
        now - 30 * 60_000,
        test.in_order_samples.last_written_timestamp_ms
    );
    assert_eq!(
        now - 3 * 3600 * 1000,
        test.in_order_samples.query_min_time_ms
    );
    assert_eq!(now - 30 * 60_000, test.in_order_samples.query_max_time_ms);
    assert_eq!(
        now - 30 * 60_000,
        test.out_of_order_samples.last_written_timestamp_ms
    );
    assert_eq!(
        now - 3 * 3600 * 1000 + 20_000,
        test.out_of_order_samples.query_min_time_ms
    );
    assert_eq!(
        now - 30 * 60_000,
        test.out_of_order_samples.query_max_time_ms
    );

    // Too old -> start fresh.
    let client = Arc::new(MockClient::new());
    *client.query_range_response.lock().unwrap() =
        Some(Ok(vec![mimir_continuoustest::util::SampleStream {
            values: float_samples_sum(
                now - 4 * 3600 * 1000,
                now - 3 * 3600 * 1000,
                2,
                INORDER_WRITE_INTERVAL_MS,
                &mimir_continuoustest::util::generate_sine_wave_value,
            ),
            ..Default::default()
        }]));
    let mut test = new_test(test_config_ooo(), client.clone());
    test.init(now).await.unwrap();
    assert_history_empty(&test.in_order_samples);
    assert_history_empty(&test.out_of_order_samples);

    // First query fails.
    let client = Arc::new(MockClient::new());
    *client.query_range_response.lock().unwrap() = Some(Err("failed".to_string()));
    let mut test = new_test(test_config_ooo(), client.clone());
    test.init(now).await.unwrap();
    assert_history_empty(&test.in_order_samples);
    assert_history_empty(&test.out_of_order_samples);

    // OOO query fails after in-order recovered.
    let client = Arc::new(MockClient::new());
    let in_order = mimir_continuoustest::util::SampleStream {
        values: float_samples_sum(
            now - 2 * 3600 * 1000,
            now - 30 * 60_000,
            2,
            INORDER_WRITE_INTERVAL_MS,
            &mimir_continuoustest::util::generate_sine_wave_value,
        ),
        ..Default::default()
    };
    let responses = Arc::new(std::sync::Mutex::new(vec![
        Ok(vec![in_order]),
        Err("failed".to_string()),
    ]));
    let client = Arc::new(SequencedClient {
        inner: client,
        responses,
    });
    let mut test = new_test(test_config_ooo(), Arc::new(MockClient::new()));
    test.client = client;
    test.init(now).await.unwrap();
    assert_eq!(
        now - 30 * 60_000,
        test.in_order_samples.last_written_timestamp_ms
    );
    assert_history_empty(&test.out_of_order_samples);

    // Default config passes validation.
    mimir_continuoustest::config::WriteReadOOOTestConfig::default()
        .validate()
        .unwrap();

    // NumSeries 0 fails.
    let mut bad = test_config_ooo();
    bad.num_series = 0;
    let client = Arc::new(MockClient::new());
    let mut test = new_test(bad, client);
    let err = test.init(now).await.unwrap_err();
    assert!(err.contains("number of series"));

    // Too large OOO lag fails.
    let mut bad = test_config_ooo();
    bad.max_ooo_lag = Duration::from_secs(3 * 3600);
    let client = Arc::new(MockClient::new());
    let mut test = new_test(bad, client);
    let err = test.init(now).await.unwrap_err();
    assert!(err.contains("max OOO lag"));

    let _ = exp_query;
}

struct SequencedClient {
    inner: Arc<MockClient>,
    responses: support::ResponseQueue,
}

#[async_trait::async_trait]
impl mimir_continuoustest::write_read_util::MimirClient for SequencedClient {
    async fn write_series(
        &self,
        series: &[mimir_proto::cortexpb::TimeSeries],
        metadata: &[mimir_proto::cortexpb::MetricMetadata],
    ) -> (i32, Result<(), String>) {
        self.inner.write_series(series, metadata).await
    }

    async fn query_range(
        &self,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        _options: &[mimir_continuoustest::client::RequestOption],
    ) -> Result<Vec<mimir_continuoustest::util::SampleStream>, String> {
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
        let mut responses = self.responses.lock().unwrap();
        if responses.is_empty() {
            Ok(Vec::new())
        } else {
            responses.remove(0)
        }
    }

    async fn query(
        &self,
        query: &str,
        ts_ms: i64,
        _options: &[mimir_continuoustest::client::RequestOption],
    ) -> Result<Vec<mimir_continuoustest::util::SampleStream>, String> {
        self.inner.query(query, ts_ms, _options).await
    }

    async fn metadata(
        &self,
        metric_name: &str,
    ) -> Result<mimir_continuoustest::client::Metadata, String> {
        self.inner.metadata(metric_name).await
    }

    fn protocol(&self) -> mimir_continuoustest::util::WriteProtocol {
        self.inner.protocol()
    }
}

// Upstream: pkg/continuoustest/write_read_ooo_test.go::TestWriteReadOOOTest_getInorderQueryTimeRanges
#[tokio::test]
async fn test_write_read_ooo_get_inorder_query_time_ranges() {
    let cfg = mimir_continuoustest::config::WriteReadOOOTestConfig {
        max_query_age: Duration::from_secs(2 * 24 * 3600),
        ..Default::default()
    };
    let now = 10 * 86400 * 1000 + 2000;
    let client = Arc::new(MockClient::new());
    let mut test = new_test(cfg.clone(), client);
    assert!(test.get_inorder_query_time_ranges(now).is_err());

    test.in_order_samples = MetricHistory {
        query_min_time_ms: now - cfg.max_query_age.as_millis() as i64 - 3_600_000,
        query_max_time_ms: now - cfg.max_query_age.as_millis() as i64 - 60_000,
        ..Default::default()
    };
    assert!(test.get_inorder_query_time_ranges(now).is_err());

    test.in_order_samples = MetricHistory {
        query_min_time_ms: now - 30 * 3600 * 1000,
        query_max_time_ms: now - 60_000,
        ..Default::default()
    };
    let (ranges, _) = test.get_inorder_query_time_ranges(now).unwrap();
    assert_eq!(1, ranges.len());
    assert_eq!((now - 24 * 3600 * 1000, now - 60_000), ranges[0]);

    let mut short_cfg = cfg.clone();
    short_cfg.max_query_age = Duration::from_secs(12 * 3600);
    let client = Arc::new(MockClient::new());
    let mut test = new_test(short_cfg, client);
    test.in_order_samples = MetricHistory {
        query_min_time_ms: now - 30 * 3600 * 1000,
        query_max_time_ms: now - 60_000,
        ..Default::default()
    };
    let (ranges, _) = test.get_inorder_query_time_ranges(now).unwrap();
    assert_eq!(1, ranges.len());
    assert_eq!((now - 12 * 3600 * 1000, now - 60_000), ranges[0]);

    // Most recent instant.
    let client = Arc::new(MockClient::new());
    let mut test = new_test(cfg.clone(), client);
    test.in_order_samples = MetricHistory {
        query_min_time_ms: now - 30 * 60_000,
        query_max_time_ms: now - 60_000,
        ..Default::default()
    };
    let (_, instants) = test.get_inorder_query_time_ranges(now).unwrap();
    assert!(!instants.is_empty());
    assert_eq!(now - 60_000, instants[0]);

    // 24h ago.
    let client = Arc::new(MockClient::new());
    let mut test = new_test(cfg.clone(), client);
    test.in_order_samples = MetricHistory {
        query_min_time_ms: now - 30 * 3600 * 1000,
        query_max_time_ms: now - 60_000,
        ..Default::default()
    };
    let (_, instants) = test.get_inorder_query_time_ranges(now).unwrap();
    assert_eq!(3, instants.len());
    assert_eq!(now - 24 * 3600 * 1000, instants[1]);

    // Clamped 24h-ago instant.
    let client = Arc::new(MockClient::new());
    let mut test = new_test(cfg.clone(), client);
    test.in_order_samples = MetricHistory {
        query_min_time_ms: now - 30 * 60_000,
        query_max_time_ms: now - 60_000,
        ..Default::default()
    };
    let (_, instants) = test.get_inorder_query_time_ranges(now).unwrap();
    assert_eq!(3, instants.len());
    assert_eq!(now - 60_000, instants[0]);
    assert_eq!(now - 30 * 60_000, instants[1]);

    // min == max skips 24h-ago instant.
    let client = Arc::new(MockClient::new());
    let mut test = new_test(cfg, client);
    test.in_order_samples = MetricHistory {
        query_min_time_ms: now - 60_000,
        query_max_time_ms: now - 60_000,
        ..Default::default()
    };
    let (_, instants) = test.get_inorder_query_time_ranges(now).unwrap();
    assert_eq!(2, instants.len());
    assert_eq!(now - 60_000, instants[0]);
}

// Upstream: pkg/continuoustest/write_read_ooo_test.go::TestWriteReadOOOTest_getOutOfOrderQueryTimeRanges
#[tokio::test]
async fn test_write_read_ooo_get_out_of_order_query_time_ranges() {
    let cfg = mimir_continuoustest::config::WriteReadOOOTestConfig {
        max_query_age: Duration::from_secs(2 * 24 * 3600),
        ..Default::default()
    };
    let now = 10 * 86400 * 1000 + 2000;
    let client = Arc::new(MockClient::new());
    let mut test = new_test(cfg.clone(), client);
    assert!(test.get_out_of_order_query_time_ranges(now).is_err());

    test.out_of_order_samples = MetricHistory {
        query_min_time_ms: now - cfg.max_query_age.as_millis() as i64 - 3_600_000,
        query_max_time_ms: now - cfg.max_query_age.as_millis() as i64 - 60_000,
        ..Default::default()
    };
    assert!(test.get_out_of_order_query_time_ranges(now).is_err());

    test.out_of_order_samples = MetricHistory {
        query_min_time_ms: now - 30 * 3600 * 1000,
        query_max_time_ms: now - 30 * 60_000,
        ..Default::default()
    };
    let (ranges, _) = test.get_out_of_order_query_time_ranges(now).unwrap();
    assert_eq!(1, ranges.len());
    assert_eq!((now - 25 * 3600 * 1000, now - 3600 * 1000), ranges[0]);

    test.out_of_order_samples = MetricHistory {
        query_min_time_ms: now - 3 * 3600 * 1000,
        query_max_time_ms: now - 30 * 60_000,
        ..Default::default()
    };
    let (ranges, _) = test.get_out_of_order_query_time_ranges(now).unwrap();
    assert_eq!(1, ranges.len());
    assert_eq!((now - 3 * 3600 * 1000, now - 3600 * 1000), ranges[0]);

    test.out_of_order_samples = MetricHistory {
        query_min_time_ms: now - 30 * 60_000,
        query_max_time_ms: now - 10 * 60_000,
        ..Default::default()
    };
    let (ranges, instants) = test.get_out_of_order_query_time_ranges(now).unwrap();
    assert!(ranges.is_empty());
    assert!(instants.is_empty());

    test.out_of_order_samples = MetricHistory {
        query_min_time_ms: now - 3 * 3600 * 1000,
        query_max_time_ms: now - 30 * 60_000,
        ..Default::default()
    };
    let (_, instants) = test.get_out_of_order_query_time_ranges(now).unwrap();
    assert!(!instants.is_empty());
    assert!(instants[0] >= now - 3 * 3600 * 1000);
    assert!(instants[0] <= now - 3600 * 1000);

    let (_, instants) = test.get_out_of_order_query_time_ranges(now).unwrap();
    assert_eq!(2, instants.len());
    let border = align_timestamp_to_interval(now - 3600 * 1000, OUT_OF_ORDER_WRITE_INTERVAL_MS);
    assert_eq!(border, instants[1]);
}

// Upstream: pkg/continuoustest/write_read_ooo_test.go::TestWriteReadOOOTest_Run
#[tokio::test]
async fn test_write_read_ooo_run() {
    let client = Arc::new(MockClient::new());
    setup_client(&client);
    let mut test = new_test(test_config_ooo(), client.clone());
    let now = 1000 * 60_000;
    let _ = test.run(now).await;
    let expected = generate_sine_wave_series(
        OOO_FLOAT_METRIC_NAME,
        now,
        2,
        vec![LabelPair::from_strs("protocol", "prometheus")],
    );
    assert!(client
        .writes()
        .iter()
        .any(|(series, _)| *series == expected));
    assert_eq!(now, test.in_order_samples.last_written_timestamp_ms);
    let query = query_sum_float(OOO_FLOAT_METRIC_NAME);
    assert!(client
        .query_ranges()
        .iter()
        .any(|r| r.0 == query && r.1 == now && r.2 == now));
    assert!(client.queries().iter().any(|q| q.0 == query && q.1 == now));

    // Partial history.
    let client = Arc::new(MockClient::new());
    setup_client(&client);
    let mut test = new_test(test_config_ooo(), client.clone());
    let now = 1000 * 60_000 + 40_000;
    test.in_order_samples.last_written_timestamp_ms =
        align_timestamp_to_interval(now, INORDER_WRITE_INTERVAL_MS);
    test.in_order_samples.query_min_time_ms = now - 30 * 60_000;
    test.in_order_samples.query_max_time_ms = test.in_order_samples.last_written_timestamp_ms;
    let _ = test.run(now).await;
    let ooo_now = now - 3_600_000;
    let expected_ooo_ts = align_timestamp_to_interval(ooo_now, OUT_OF_ORDER_WRITE_INTERVAL_MS);
    let expected_ooo = generate_sine_wave_series(
        OOO_FLOAT_METRIC_NAME,
        expected_ooo_ts,
        2,
        vec![LabelPair::from_strs("protocol", "prometheus")],
    );
    assert!(client
        .writes()
        .iter()
        .any(|(series, _)| *series == expected_ooo));
    let in_order_max = align_timestamp_to_interval(now, INORDER_WRITE_INTERVAL_MS);
    assert!(client.queries().iter().any(|q| q.1 == in_order_max));
    assert!(client.queries().iter().any(|q| q.1 == now - 30 * 60_000));
    let _ = FLOAT_TYPE_LABEL;
}
