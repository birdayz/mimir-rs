//! Out-of-order write/read continuous test.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/write_read_ooo.go

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::multierror::MultiError;
use mimir_proto::cortexpb::{LabelPair, MetricMetadata};
use prometheus::Registry;

use crate::config::WriteReadOOOTestConfig;
use crate::metrics::TestMetrics;
use crate::time::format_rfc3339;
use crate::util::{
    align_timestamp_to_interval, generate_sine_wave_series, generate_sine_wave_value,
    get_query_step, max_time, min_time, query_sum_float, rand_time, verify_samples_sum,
    GenerateValueFunc, Matrix, FLOAT_TYPE_LABEL,
};
use crate::write_read_series::MetricHistory;
use crate::write_read_util::{
    find_previously_written_time_range, write_samples, MimirClient, QuerySumFunc,
};

pub const OOO_FLOAT_METRIC_NAME: &str = "mimir_continuous_test_sine_wave_ooo_v2";
pub const INORDER_WRITE_INTERVAL_MS: i64 = 60_000;
pub const OUT_OF_ORDER_WRITE_INTERVAL_MS: i64 = 20_000;
pub const OOO_TEST_WRITE_MAX_AGE: Duration = Duration::from_secs(110 * 60);
pub const OOO_TEST_WRITE_MAX_AGE_MS: i64 = 110 * 60 * 1000;

pub fn ooo_metric_metadata() -> Vec<MetricMetadata> {
    vec![MetricMetadata {
        r#type: mimir_proto::cortexpb::metric_metadata::MetricType::Gauge as i32,
        metric_family_name: OOO_FLOAT_METRIC_NAME.to_string(),
        help: "A neverending sine wave. Samples aligned with the minute (:00) are written in-order, in realtime. Samples at :20 and :40 past the minute are written out-of-order, lagging behind.".to_string(),
        unit: "u".to_string(),
    }]
}

pub type QueryTimeRanges = (Vec<(i64, i64)>, Vec<i64>);

pub struct WriteReadOOOTest {
    pub name: String,
    pub cfg: WriteReadOOOTestConfig,
    pub client: Arc<dyn MimirClient>,
    pub logger: Arc<dyn Logger>,
    pub metrics: TestMetrics,
    pub in_order_samples: MetricHistory,
    pub out_of_order_samples: MetricHistory,
}

impl WriteReadOOOTest {
    pub fn new(
        cfg: WriteReadOOOTestConfig,
        client: Arc<dyn MimirClient>,
        logger: Arc<dyn Logger>,
        reg: Option<&Registry>,
    ) -> Self {
        let name = "write-read-ooo".to_string();
        Self {
            name: name.clone(),
            cfg,
            client,
            logger,
            metrics: TestMetrics::new(&name, reg),
            in_order_samples: MetricHistory::default(),
            out_of_order_samples: MetricHistory::default(),
        }
    }

    fn next_inorder_write_timestamp(
        &self,
        now_ms: i64,
        interval_ms: i64,
        records: &MetricHistory,
    ) -> i64 {
        if records.last_written_timestamp_ms == 0 {
            align_timestamp_to_interval(now_ms, interval_ms)
        } else {
            records.last_written_timestamp_ms + interval_ms
        }
    }

    fn next_out_of_order_write_timestamp(
        &self,
        now_ms: i64,
        interval_ms: i64,
        records: &MetricHistory,
    ) -> i64 {
        let mut base = if records.last_written_timestamp_ms == 0 {
            align_timestamp_to_interval(now_ms, interval_ms)
        } else {
            records.last_written_timestamp_ms + interval_ms
        };
        if self.is_in_order_timestamp(base) {
            base += interval_ms;
        }
        base
    }

    fn is_in_order_timestamp(&self, ts_ms: i64) -> bool {
        ts_ms == align_timestamp_to_interval(ts_ms, INORDER_WRITE_INTERVAL_MS)
    }

    async fn recover_past(&mut self, now_ms: i64) {
        let query_sum: QuerySumFunc = Box::new(query_sum_float);
        let generate_value: GenerateValueFunc = Box::new(generate_sine_wave_value);
        let (from, to) = find_previously_written_time_range(
            now_ms,
            INORDER_WRITE_INTERVAL_MS,
            self.cfg.max_query_age.as_millis() as i64,
            OOO_FLOAT_METRIC_NAME,
            self.cfg.num_series,
            &query_sum,
            &generate_value,
            None,
            None,
            self.client.as_ref(),
            &self.logger,
        )
        .await;
        if from == 0 || to == 0 {
            self.logger.log(
                LogLevel::Info,
                &[
                    ("msg", "No valid previously written samples time range found, will continue writing from the nearest interval-aligned timestamp"),
                    ("metric_name", OOO_FLOAT_METRIC_NAME),
                ],
            );
            return;
        }
        if to < now_ms - OOO_TEST_WRITE_MAX_AGE_MS {
            self.logger.log(
                LogLevel::Info,
                &[
                    ("msg", "Previously written samples time range found but latest written sample is too old to recover"),
                    ("metric_name", OOO_FLOAT_METRIC_NAME),
                    ("last_sample_timestamp", &format_rfc3339(to)),
                ],
            );
            return;
        }
        self.in_order_samples = MetricHistory {
            last_written_timestamp_ms: to,
            query_min_time_ms: from,
            query_max_time_ms: to,
        };
        self.logger.log(
            LogLevel::Info,
            &[
                ("msg", "Successfully found previously written inorder samples time range and recovered writes and reads from there"),
                ("metric_name", OOO_FLOAT_METRIC_NAME),
                ("last_written_timestamp", &format_rfc3339(to)),
                ("query_min_time", &format_rfc3339(from)),
                ("query_max_time", &format_rfc3339(to)),
            ],
        );

        let skip: crate::util::SkipTimestampFunc =
            Box::new(|ts| ts == align_timestamp_to_interval(ts, INORDER_WRITE_INTERVAL_MS));
        let (from, to) = find_previously_written_time_range(
            now_ms,
            OUT_OF_ORDER_WRITE_INTERVAL_MS,
            self.cfg.max_query_age.as_millis() as i64,
            OOO_FLOAT_METRIC_NAME,
            self.cfg.num_series,
            &query_sum,
            &generate_value,
            None,
            Some(&skip),
            self.client.as_ref(),
            &self.logger,
        )
        .await;
        if from == 0 || to == 0 {
            self.logger.log(
                LogLevel::Info,
                &[
                    ("msg", "No valid previously written OOO samples found, will continue writing from the nearest interval-aligned timestamp"),
                    ("metric_name", OOO_FLOAT_METRIC_NAME),
                ],
            );
            return;
        }
        if to < now_ms - OOO_TEST_WRITE_MAX_AGE_MS {
            self.logger.log(
                LogLevel::Info,
                &[
                    ("msg", "Previously written OOO samples time range found but latest written sample is too old to recover"),
                    ("metric_name", OOO_FLOAT_METRIC_NAME),
                    ("last_sample_timestamp", &format_rfc3339(to)),
                ],
            );
            return;
        }
        self.out_of_order_samples = MetricHistory {
            last_written_timestamp_ms: to,
            query_min_time_ms: from,
            query_max_time_ms: to,
        };
        self.logger.log(
            LogLevel::Info,
            &[
                ("msg", "Found time range for densely written samples"),
                ("from", &format_rfc3339(from)),
                ("to", &format_rfc3339(to)),
            ],
        );
    }

    fn adjust_query_time_range(
        &self,
        now_ms: i64,
        records: &MetricHistory,
        label: &str,
    ) -> Result<(i64, i64), String> {
        if records.query_min_time_ms == 0 || records.query_max_time_ms == 0 {
            self.logger.log(
                LogLevel::Info,
                &[
                    (
                        "msg",
                        "Skipped queries because there's no valid time range to query",
                    ),
                    ("type", label),
                ],
            );
            return Err("no valid time range to query".to_string());
        }
        let adjusted_min = max_time(
            records.query_min_time_ms,
            now_ms - self.cfg.max_query_age.as_millis() as i64,
        );
        if records.query_max_time_ms < adjusted_min {
            self.logger.log(
                LogLevel::Info,
                &[
                    ("msg", "Skipped queries because there's no valid time range to query after honoring configured max query age"),
                    ("type", label),
                    ("min_valid_time", &format_rfc3339(records.query_min_time_ms)),
                    ("max_valid_time", &format_rfc3339(records.query_max_time_ms)),
                    ("max_query_age", &crate::config::humantime_duration(self.cfg.max_query_age)),
                ],
            );
            return Err(
                "no valid time range to query after honoring configured max query age".to_string(),
            );
        }
        let adjusted_max = min_time(records.query_max_time_ms, now_ms);
        Ok((adjusted_min, adjusted_max))
    }

    pub fn get_inorder_query_time_ranges(&self, now_ms: i64) -> Result<QueryTimeRanges, String> {
        let (adjusted_min, adjusted_max) =
            self.adjust_query_time_range(now_ms, &self.in_order_samples, "inorder")?;
        let mut ranges = vec![(
            max_time(adjusted_min, now_ms - 24 * 3600 * 1000),
            adjusted_max,
        )];
        let mut instants = vec![adjusted_max];
        let instant_24h_ago = max_time(adjusted_min, now_ms - 24 * 3600 * 1000);
        if instant_24h_ago != adjusted_max {
            instants.push(instant_24h_ago);
        }
        let rand_instant = align_timestamp_to_interval(
            rand_time(adjusted_min, adjusted_max),
            INORDER_WRITE_INTERVAL_MS,
        );
        instants.push(rand_instant);
        ranges.shrink_to_fit();
        Ok((ranges, instants))
    }

    pub fn get_out_of_order_query_time_ranges(
        &self,
        now_ms: i64,
    ) -> Result<QueryTimeRanges, String> {
        let (adjusted_min, adjusted_max) =
            self.adjust_query_time_range(now_ms, &self.out_of_order_samples, "ooo")?;
        let ooo_lag_border = now_ms - self.cfg.max_ooo_lag.as_millis() as i64;
        let mut ranges = Vec::new();
        let mut instants = Vec::new();
        if adjusted_min < ooo_lag_border {
            ranges.push((
                max_time(adjusted_min, ooo_lag_border - 24 * 3600 * 1000),
                min_time(adjusted_max, ooo_lag_border),
            ));
        }
        if adjusted_min < ooo_lag_border {
            let dense_end = min_time(adjusted_max, ooo_lag_border);
            instants.push(align_timestamp_to_interval(
                rand_time(adjusted_min, dense_end),
                OUT_OF_ORDER_WRITE_INTERVAL_MS,
            ));
        }
        let border_instant =
            align_timestamp_to_interval(ooo_lag_border, OUT_OF_ORDER_WRITE_INTERVAL_MS);
        if border_instant >= adjusted_min && border_instant <= adjusted_max {
            instants.push(border_instant);
        }
        Ok((ranges, instants))
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_instant_query_and_verify_result(
        &self,
        ts_ms: i64,
        type_label: &str,
        metric_sum_query: &str,
        generate_value: &GenerateValueFunc,
        step_ms: i64,
        records: &MetricHistory,
    ) -> Result<(), String> {
        let ts = max_time(
            records.query_min_time_ms,
            align_timestamp_to_interval(ts_ms, step_ms),
        );
        if records.query_max_time_ms < ts {
            return Ok(());
        }
        self.metrics
            .queries_total
            .with_label_values(&[type_label])
            .inc();
        let query_start = std::time::Instant::now();
        let result = self
            .client
            .query(
                metric_sum_query,
                ts,
                &[crate::client::with_results_cache_enabled(false)],
            )
            .await;
        self.metrics
            .queries_latency
            .with_label_values(&[type_label, "false"])
            .observe(query_start.elapsed().as_secs_f64());
        let vector = match result {
            Ok(v) => v,
            Err(err) => {
                self.metrics
                    .queries_failed_total
                    .with_label_values(&[type_label])
                    .inc();
                self.logger.log(
                    LogLevel::Warn,
                    &[
                        ("msg", "Failed to execute instant query"),
                        ("query", metric_sum_query),
                        ("err", err.as_str()),
                    ],
                );
                return Err(format!("failed to execute instant query: {err}"));
            }
        };
        let matrix: Matrix = vector
            .into_iter()
            .map(|entry| {
                let mut stream = crate::util::SampleStream {
                    metric: entry.metric,
                    values: Vec::new(),
                    histograms: Vec::new(),
                };
                if let Some(first) = entry.values.into_iter().next() {
                    stream.values.push(first);
                }
                stream
            })
            .collect();
        self.metrics
            .query_result_checks_total
            .with_label_values(&[type_label])
            .inc();
        let (_, err) =
            verify_samples_sum(&matrix, self.cfg.num_series, 0, generate_value, None, None);
        if let Err(err) = err {
            self.metrics
                .query_result_checks_failed_total
                .with_label_values(&[type_label])
                .inc();
            self.logger.log(
                LogLevel::Warn,
                &[
                    ("msg", "Instant query result check failed"),
                    ("query", metric_sum_query),
                    ("err", err.as_str()),
                ],
            );
            return Err(format!("instant query result check failed: {err}"));
        }
        self.logger.log(
            LogLevel::Info,
            &[
                ("msg", "Instant query result check succeeded"),
                ("query", metric_sum_query),
            ],
        );
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_range_query_and_verify_result(
        &self,
        start_ms: i64,
        end_ms: i64,
        type_label: &str,
        metric_sum_query: &str,
        generate_value: &GenerateValueFunc,
        step_ms: i64,
        records: &MetricHistory,
    ) -> Result<(), String> {
        let start = max_time(
            records.query_min_time_ms,
            align_timestamp_to_interval(start_ms, step_ms),
        );
        let end = min_time(
            records.query_max_time_ms,
            align_timestamp_to_interval(end_ms, step_ms),
        );
        if end < start {
            return Ok(());
        }
        let query_step = get_query_step(start, end, step_ms);
        self.metrics
            .queries_total
            .with_label_values(&[type_label])
            .inc();
        let query_start = std::time::Instant::now();
        let result = self
            .client
            .query_range(
                metric_sum_query,
                start,
                end,
                query_step,
                &[crate::client::with_results_cache_enabled(false)],
            )
            .await;
        self.metrics
            .queries_latency
            .with_label_values(&[type_label, "false"])
            .observe(query_start.elapsed().as_secs_f64());
        let matrix = match result {
            Ok(m) => m,
            Err(err) => {
                self.metrics
                    .queries_failed_total
                    .with_label_values(&[type_label])
                    .inc();
                self.logger.log(
                    LogLevel::Warn,
                    &[
                        ("msg", "Failed to execute range query"),
                        ("query", metric_sum_query),
                        ("err", err.as_str()),
                    ],
                );
                return Err(format!("failed to execute range query: {err}"));
            }
        };
        self.metrics
            .query_result_checks_total
            .with_label_values(&[type_label])
            .inc();
        let (_, err) = verify_samples_sum(
            &matrix,
            self.cfg.num_series,
            query_step,
            generate_value,
            None,
            None,
        );
        if let Err(err) = err {
            self.metrics
                .query_result_checks_failed_total
                .with_label_values(&[type_label])
                .inc();
            self.logger.log(
                LogLevel::Warn,
                &[
                    ("msg", "Range query result check failed"),
                    ("query", metric_sum_query),
                    ("err", err.as_str()),
                ],
            );
            return Err(format!("range query result check failed: {err}"));
        }
        self.logger.log(
            LogLevel::Info,
            &[
                ("msg", "Range query result check succeeded"),
                ("query", metric_sum_query),
            ],
        );
        Ok(())
    }

    async fn run_inner(&mut self, now_ms: i64, errs: &mut MultiError) {
        let mut limiter = RateLimiter::new(
            self.cfg.num_series.max(1) as f64,
            self.cfg.num_series.max(1) as usize,
        );
        let metadata = ooo_metric_metadata();

        let mut timestamp = self.next_inorder_write_timestamp(
            now_ms,
            INORDER_WRITE_INTERVAL_MS,
            &self.in_order_samples.clone(),
        );
        while timestamp <= now_ms {
            if let Err(err) = limiter.wait_n(self.cfg.num_series.max(0) as usize).await {
                errs.add(Arc::new(OoError(err)));
                return;
            }
            let protocol = self.client.protocol();
            let series = generate_sine_wave_series(
                OOO_FLOAT_METRIC_NAME,
                timestamp,
                self.cfg.num_series,
                vec![LabelPair::from_strs("protocol", protocol.as_str())],
            );
            if let Err(err) = write_samples(
                timestamp,
                &series,
                &metadata,
                &mut self.in_order_samples,
                self.client.as_ref(),
                &self.metrics,
                FLOAT_TYPE_LABEL,
                &self.logger,
            )
            .await
            {
                errs.add(Arc::new(OoError(err)));
                return;
            }
            timestamp = self.next_inorder_write_timestamp(
                now_ms,
                INORDER_WRITE_INTERVAL_MS,
                &self.in_order_samples.clone(),
            );
        }

        let ooo_now = now_ms - self.cfg.max_ooo_lag.as_millis() as i64;
        let mut timestamp = self.next_out_of_order_write_timestamp(
            ooo_now,
            OUT_OF_ORDER_WRITE_INTERVAL_MS,
            &self.out_of_order_samples.clone(),
        );
        while timestamp <= ooo_now {
            if let Err(err) = limiter.wait_n(self.cfg.num_series.max(0) as usize).await {
                errs.add(Arc::new(OoError(err)));
                return;
            }
            let protocol = self.client.protocol();
            let series = generate_sine_wave_series(
                OOO_FLOAT_METRIC_NAME,
                timestamp,
                self.cfg.num_series,
                vec![LabelPair::from_strs("protocol", protocol.as_str())],
            );
            if let Err(err) = write_samples(
                timestamp,
                &series,
                &metadata,
                &mut self.out_of_order_samples,
                self.client.as_ref(),
                &self.metrics,
                FLOAT_TYPE_LABEL,
                &self.logger,
            )
            .await
            {
                errs.add(Arc::new(OoError(err)));
                return;
            }
            timestamp = self.next_out_of_order_write_timestamp(
                ooo_now,
                OUT_OF_ORDER_WRITE_INTERVAL_MS,
                &self.out_of_order_samples.clone(),
            );
        }

        self.logger.log(
            LogLevel::Info,
            &[
                ("msg", "write summary"),
                (
                    "inorder_from",
                    &format_rfc3339(self.in_order_samples.query_min_time_ms),
                ),
                (
                    "inorder_to",
                    &format_rfc3339(self.in_order_samples.last_written_timestamp_ms),
                ),
                (
                    "ooo_from",
                    &format_rfc3339(self.out_of_order_samples.query_min_time_ms),
                ),
                (
                    "ooo_to",
                    &format_rfc3339(self.out_of_order_samples.last_written_timestamp_ms),
                ),
                ("ooo_now", &format_rfc3339(ooo_now)),
            ],
        );

        let query = query_sum_float(OOO_FLOAT_METRIC_NAME);
        let generate_value: GenerateValueFunc = Box::new(generate_sine_wave_value);
        match self.get_inorder_query_time_ranges(now_ms) {
            Ok((ranges, instants)) => {
                for (start, end) in ranges {
                    if let Err(err) = self
                        .run_range_query_and_verify_result(
                            start,
                            end,
                            FLOAT_TYPE_LABEL,
                            &query,
                            &generate_value,
                            INORDER_WRITE_INTERVAL_MS,
                            &self.in_order_samples.clone(),
                        )
                        .await
                    {
                        errs.add(Arc::new(OoError(err)));
                    }
                }
                for ts in instants {
                    if let Err(err) = self
                        .run_instant_query_and_verify_result(
                            ts,
                            FLOAT_TYPE_LABEL,
                            &query,
                            &generate_value,
                            INORDER_WRITE_INTERVAL_MS,
                            &self.in_order_samples.clone(),
                        )
                        .await
                    {
                        errs.add(Arc::new(OoError(err)));
                    }
                }
            }
            Err(err) => errs.add(Arc::new(OoError(err))),
        }

        match self.get_out_of_order_query_time_ranges(now_ms) {
            Ok((ranges, instants)) => {
                for (start, end) in ranges {
                    if let Err(err) = self
                        .run_range_query_and_verify_result(
                            start,
                            end,
                            FLOAT_TYPE_LABEL,
                            &query,
                            &generate_value,
                            OUT_OF_ORDER_WRITE_INTERVAL_MS,
                            &self.out_of_order_samples.clone(),
                        )
                        .await
                    {
                        errs.add(Arc::new(OoError(err)));
                    }
                }
                for ts in instants {
                    if let Err(err) = self
                        .run_instant_query_and_verify_result(
                            ts,
                            FLOAT_TYPE_LABEL,
                            &query,
                            &generate_value,
                            OUT_OF_ORDER_WRITE_INTERVAL_MS,
                            &self.out_of_order_samples.clone(),
                        )
                        .await
                    {
                        errs.add(Arc::new(OoError(err)));
                    }
                }
            }
            Err(err) => errs.add(Arc::new(OoError(err))),
        }
    }
}

#[async_trait]
impl crate::manager::Test for WriteReadOOOTest {
    fn name(&self) -> String {
        self.name.clone()
    }

    async fn init(&mut self, now_ms: i64) -> Result<(), String> {
        self.cfg.validate()?;
        if !self.cfg.enabled {
            return Ok(());
        }
        self.recover_past(now_ms).await;
        self.metrics.initialize_counters_to_zero(FLOAT_TYPE_LABEL);
        Ok(())
    }

    async fn run(&mut self, now_ms: i64) -> Result<(), String> {
        if !self.cfg.enabled {
            return Ok(());
        }
        let mut errs = MultiError::default();
        self.run_inner(now_ms, &mut errs).await;
        errs.err().map(|e| Err(e.to_string())).unwrap_or(Ok(()))
    }
}

#[derive(Debug)]
struct OoError(String);
impl std::fmt::Display for OoError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for OoError {}

struct RateLimiter {
    rate: f64,
    burst: usize,
    tokens: f64,
    last: std::time::Instant,
}

impl RateLimiter {
    fn new(rate: f64, burst: usize) -> Self {
        Self {
            rate,
            burst,
            tokens: burst as f64,
            last: std::time::Instant::now(),
        }
    }

    async fn wait_n(&mut self, n: usize) -> Result<(), String> {
        if n == 0 {
            return Ok(());
        }
        if n > self.burst {
            return Err("rate: Wait(n) exceeds limiter's burst".to_string());
        }
        loop {
            let now = std::time::Instant::now();
            let elapsed = now.duration_since(self.last).as_secs_f64();
            self.tokens = (self.tokens + elapsed * self.rate).min(self.burst as f64);
            self.last = now;
            if self.tokens >= n as f64 {
                self.tokens -= n as f64;
                return Ok(());
            }
            let missing = n as f64 - self.tokens;
            tokio::time::sleep(std::time::Duration::from_secs_f64(missing / self.rate)).await;
        }
    }
}
