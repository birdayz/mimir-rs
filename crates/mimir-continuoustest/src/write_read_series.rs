//! Write-read series continuous test.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/write_read_series.go

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_common::logging::{LogLevel, Logger};
use mimir_common::multierror::MultiError;
use mimir_proto::cortexpb::{LabelPair, MetricMetadata};
use prometheus::Registry;

use crate::config::WriteReadSeriesTestConfig;
use crate::metrics::TestMetrics;
use crate::time::format_rfc3339;
use crate::util::{
    align_timestamp_to_interval, float_metric_metadata, generate_sine_wave_series,
    generate_sine_wave_value, get_query_step, histogram_profiles_for_write_protocol, max_time,
    min_time, query_sum_float, query_sum_float_fan_out, query_sum_hist, query_sum_hist_fan_out,
    rand_time, verify_samples_sum, GenerateSampleHistogramFunc, GenerateSeriesFunc,
    GenerateValueFunc, Matrix, WriteProtocol, FLOAT_METRIC_NAME, FLOAT_TYPE_LABEL,
    WRITE_INTERVAL_MS, WRITE_MAX_AGE_MS,
};
use crate::write_read_util::{
    find_previously_written_time_range, write_samples, MimirClient, QuerySumFunc,
};

pub const WRITE_INTERVAL: Duration = Duration::from_millis(WRITE_INTERVAL_MS as u64);
pub const WRITE_MAX_AGE: Duration = Duration::from_millis(WRITE_MAX_AGE_MS as u64);

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MetricHistory {
    pub last_written_timestamp_ms: i64,
    pub query_min_time_ms: i64,
    pub query_max_time_ms: i64,
}

pub type QueryTimeRanges = (Vec<(i64, i64)>, Vec<i64>);

pub struct WriteReadSeriesTest {
    pub name: String,
    pub cfg: WriteReadSeriesTestConfig,
    pub client: Arc<dyn MimirClient>,
    pub logger: Arc<dyn Logger>,
    pub metrics: TestMetrics,
    pub float_metric: MetricHistory,
    pub hist_metrics: Vec<MetricHistory>,
    pub hist_profiles: Vec<Arc<crate::util::HistogramProfile>>,
}

impl WriteReadSeriesTest {
    pub fn new(
        cfg: WriteReadSeriesTestConfig,
        client: Arc<dyn MimirClient>,
        write_protocol: WriteProtocol,
        logger: Arc<dyn Logger>,
        reg: Option<&Registry>,
    ) -> Self {
        let name = "write-read-series".to_string();
        let hist_profiles = histogram_profiles_for_write_protocol(&write_protocol);
        let hist_profiles: Vec<Arc<crate::util::HistogramProfile>> =
            hist_profiles.into_iter().map(Arc::new).collect();
        let hist_metrics = vec![MetricHistory::default(); hist_profiles.len()];
        Self {
            name: name.clone(),
            cfg,
            client,
            logger,
            metrics: TestMetrics::new(&name, reg),
            float_metric: MetricHistory::default(),
            hist_metrics,
            hist_profiles,
        }
    }

    fn next_write_timestamp(&self, now_ms: i64, records: &MetricHistory) -> i64 {
        if records.last_written_timestamp_ms == 0 {
            align_timestamp_to_interval(now_ms, WRITE_INTERVAL_MS)
        } else {
            records.last_written_timestamp_ms + WRITE_INTERVAL_MS
        }
    }

    async fn recover_past(
        &mut self,
        now_ms: i64,
        metric_name: &str,
        query_sum: &QuerySumFunc,
        generate_value: &GenerateValueFunc,
        generate_sample_histogram: Option<&GenerateSampleHistogramFunc>,
        records: &mut MetricHistory,
    ) {
        let (from, to) = find_previously_written_time_range(
            now_ms,
            WRITE_INTERVAL_MS,
            self.cfg.max_query_age.as_millis() as i64,
            metric_name,
            self.cfg.num_series,
            query_sum,
            generate_value,
            generate_sample_histogram,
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
                    ("metric_name", metric_name),
                ],
            );
            return;
        }
        if to < now_ms - WRITE_MAX_AGE_MS {
            self.logger.log(
                LogLevel::Info,
                &[
                    ("msg", "Previously written samples time range found but latest written sample is too old to recover"),
                    ("metric_name", metric_name),
                    ("last_sample_timestamp", &format_rfc3339(to)),
                ],
            );
            return;
        }
        records.last_written_timestamp_ms = to;
        records.query_min_time_ms = from;
        records.query_max_time_ms = to;
        self.logger.log(
            LogLevel::Info,
            &[
                ("msg", "Successfully found previously written samples time range and recovered writes and reads from there"),
                ("metric_name", metric_name),
                ("last_written_timestamp", &format_rfc3339(to)),
                ("query_min_time", &format_rfc3339(from)),
                ("query_max_time", &format_rfc3339(to)),
            ],
        );
    }

    pub fn get_query_time_ranges(
        &self,
        now_ms: i64,
        records: &MetricHistory,
    ) -> Result<QueryTimeRanges, String> {
        if records.query_min_time_ms == 0 || records.query_max_time_ms == 0 {
            self.logger.log(
                LogLevel::Info,
                &[(
                    "msg",
                    "Skipped queries because there's no valid time range to query",
                )],
            );
            return Err("no valid time range to query".to_string());
        }
        let max_query_age_ms = self.cfg.max_query_age.as_millis() as i64;
        let adjusted_query_min_time =
            max_time(records.query_min_time_ms, now_ms - max_query_age_ms);
        if records.query_max_time_ms < adjusted_query_min_time {
            self.logger.log(
                LogLevel::Info,
                &[
                    ("msg", "Skipped queries because there's no valid time range to query after honoring configured max query age"),
                    ("min_valid_time", &format_rfc3339(records.query_min_time_ms)),
                    ("max_valid_time", &format_rfc3339(records.query_max_time_ms)),
                    ("max_query_age", &format_duration(self.cfg.max_query_age)),
                ],
            );
            return Err(
                "no valid time range to query after honoring configured max query age".to_string(),
            );
        }
        let adjusted_query_max_time = min_time(records.query_max_time_ms, now_ms);
        let mut ranges = Vec::new();
        let mut instants = Vec::new();
        let hour_ms = 3600 * 1000;
        if records.query_max_time_ms > now_ms - hour_ms {
            ranges.push((
                max_time(adjusted_query_min_time, now_ms - hour_ms),
                adjusted_query_max_time,
            ));
            instants.push(adjusted_query_max_time);
        }
        if records.query_max_time_ms > now_ms - 24 * hour_ms
            && adjusted_query_min_time < now_ms - hour_ms
        {
            ranges.push((
                max_time(adjusted_query_min_time, now_ms - 24 * hour_ms),
                adjusted_query_max_time,
            ));
            instants.push(max_time(adjusted_query_min_time, now_ms - 24 * hour_ms));
        }
        if adjusted_query_min_time < now_ms - 23 * hour_ms
            && records.query_max_time_ms > now_ms - 23 * hour_ms
        {
            ranges.push((
                max_time(adjusted_query_min_time, now_ms - 24 * hour_ms),
                min_time(adjusted_query_max_time, now_ms - 23 * hour_ms),
            ));
        }
        let rand_min_time = rand_time(adjusted_query_min_time, adjusted_query_max_time);
        ranges.push((
            rand_min_time,
            rand_time(rand_min_time, adjusted_query_max_time),
        ));
        instants.push(rand_min_time);
        Ok((ranges, instants))
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn run_range_query_and_verify_result(
        &self,
        start_ms: i64,
        end_ms: i64,
        results_cache_enabled: bool,
        type_label: &str,
        metric_sum_query: &str,
        generate_value: &GenerateValueFunc,
        generate_sample_histogram: Option<&GenerateSampleHistogramFunc>,
        records: &MetricHistory,
    ) -> Result<(), String> {
        let start = max_time(
            records.query_min_time_ms,
            align_timestamp_to_interval(start_ms, WRITE_INTERVAL_MS),
        );
        let end = min_time(
            records.query_max_time_ms,
            align_timestamp_to_interval(end_ms, WRITE_INTERVAL_MS),
        );
        if end < start {
            return Ok(());
        }
        let step = get_query_step(start, end, WRITE_INTERVAL_MS);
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
                step,
                &[crate::client::with_results_cache_enabled(
                    results_cache_enabled,
                )],
            )
            .await;
        self.metrics
            .queries_latency
            .with_label_values(&[type_label, &results_cache_enabled.to_string()])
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
            step,
            generate_value,
            generate_sample_histogram,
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

    #[allow(clippy::too_many_arguments)]
    pub async fn run_instant_query_and_verify_result(
        &self,
        ts_ms: i64,
        results_cache_enabled: bool,
        type_label: &str,
        metric_sum_query: &str,
        generate_value: &GenerateValueFunc,
        generate_sample_histogram: Option<&GenerateSampleHistogramFunc>,
        records: &MetricHistory,
    ) -> Result<(), String> {
        let ts = max_time(
            records.query_min_time_ms,
            align_timestamp_to_interval(ts_ms, WRITE_INTERVAL_MS),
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
                &[crate::client::with_results_cache_enabled(
                    results_cache_enabled,
                )],
            )
            .await;
        self.metrics
            .queries_latency
            .with_label_values(&[type_label, &results_cache_enabled.to_string()])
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
                if let Some(first) = entry.histograms.into_iter().next() {
                    stream.histograms.push(first);
                }
                stream
            })
            .collect();
        self.metrics
            .query_result_checks_total
            .with_label_values(&[type_label])
            .inc();
        let (_, err) = verify_samples_sum(
            &matrix,
            self.cfg.num_series,
            0,
            generate_value,
            generate_sample_histogram,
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

    pub async fn run_metadata_query_and_verify_result(
        &self,
        expected_metadata: &[MetricMetadata],
    ) -> Result<(), String> {
        const TYPE_LABEL: &str = "metadata";
        for expected in expected_metadata {
            self.metrics
                .queries_total
                .with_label_values(&[TYPE_LABEL])
                .inc();
            let query_start = std::time::Instant::now();
            let got = self.client.metadata(&expected.metric_family_name).await;
            self.metrics
                .queries_latency
                .with_label_values(&[TYPE_LABEL, "false"])
                .observe(query_start.elapsed().as_secs_f64());
            let got = match got {
                Ok(m) => m,
                Err(err) => {
                    self.metrics
                        .queries_failed_total
                        .with_label_values(&[TYPE_LABEL])
                        .inc();
                    self.logger.log(
                        LogLevel::Warn,
                        &[
                            ("msg", "Failed to execute metadata query"),
                            ("metric_name", expected.metric_family_name.as_str()),
                            ("err", err.as_str()),
                        ],
                    );
                    return Err(format!("failed to execute metadata query: {err}"));
                }
            };
            self.metrics
                .query_result_checks_total
                .with_label_values(&[TYPE_LABEL])
                .inc();
            let mut errs = MultiError::default();
            let expected_type = metadata_type_name(expected.r#type).to_lowercase();
            if expected_type != got.r#type {
                errs.add(Arc::new(MetaError(format!(
                    "expected:{:?} got:{:?}",
                    expected_type, got.r#type
                ))));
            }
            if expected.help != got.help {
                errs.add(Arc::new(MetaError(format!(
                    "expected:{:?} got:{:?}",
                    expected.help, got.help
                ))));
            }
            if expected.unit != got.unit {
                errs.add(Arc::new(MetaError(format!(
                    "expected:{:?} got:{:?}",
                    expected.unit, got.unit
                ))));
            }
            if let Some(err) = errs.err() {
                self.metrics
                    .query_result_checks_failed_total
                    .with_label_values(&[TYPE_LABEL])
                    .inc();
                self.logger.log(
                    LogLevel::Warn,
                    &[
                        ("msg", "Metadata query result check failed"),
                        ("err", &err.to_string()),
                    ],
                );
                return Err(format!("metadata query result check failed: {err}"));
            }
        }
        self.logger.log(
            LogLevel::Info,
            &[("msg", "Metadata query result check succeeded")],
        );
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_inner(
        &mut self,
        now_ms: i64,
        metric_name: &str,
        type_label: &str,
        metric_metadata: &[MetricMetadata],
        query_sum: &QuerySumFunc,
        query_sum_fan_out: &QuerySumFunc,
        generate_series: &GenerateSeriesFunc,
        generate_value: &GenerateValueFunc,
        generate_sample_histogram: Option<&GenerateSampleHistogramFunc>,
        records: &mut MetricHistory,
        errs: &mut MultiError,
    ) {
        let rate_per_second = self.cfg.num_series.max(1) as f64;
        let mut limiter = RateLimiter::new(rate_per_second, self.cfg.num_series.max(1) as usize);
        let mut timestamp = self.next_write_timestamp(now_ms, records);
        while timestamp <= now_ms {
            if let Err(err) = limiter.wait_n(self.cfg.num_series.max(0) as usize).await {
                errs.add(Arc::new(MetaError(err)));
                return;
            }
            let protocol = self.client.protocol();
            let series = generate_series(
                metric_name,
                timestamp,
                self.cfg.num_series,
                vec![LabelPair::from_strs("protocol", protocol.as_str())],
            );
            if let Err(err) = write_samples(
                timestamp,
                &series,
                metric_metadata,
                records,
                self.client.as_ref(),
                &self.metrics,
                type_label,
                &self.logger,
            )
            .await
            {
                errs.add(Arc::new(MetaError(err)));
                break;
            }
            timestamp = self.next_write_timestamp(now_ms, records);
        }

        let (query_ranges, query_instants) = match self.get_query_time_ranges(now_ms, records) {
            Ok(v) => v,
            Err(err) => {
                errs.add(Arc::new(MetaError(err)));
                (Vec::new(), Vec::new())
            }
        };

        let mut queries = vec![query_sum(metric_name)];
        if self.cfg.fan_out_query {
            queries.push(query_sum_fan_out(metric_name));
        }
        for query in queries {
            for (start, end) in &query_ranges {
                if let Err(err) = self
                    .run_range_query_and_verify_result(
                        *start,
                        *end,
                        true,
                        type_label,
                        &query,
                        generate_value,
                        generate_sample_histogram,
                        records,
                    )
                    .await
                {
                    errs.add(Arc::new(MetaError(err)));
                }
                if let Err(err) = self
                    .run_range_query_and_verify_result(
                        *start,
                        *end,
                        false,
                        type_label,
                        &query,
                        generate_value,
                        generate_sample_histogram,
                        records,
                    )
                    .await
                {
                    errs.add(Arc::new(MetaError(err)));
                }
            }
            for ts in &query_instants {
                if let Err(err) = self
                    .run_instant_query_and_verify_result(
                        *ts,
                        true,
                        type_label,
                        &query,
                        generate_value,
                        generate_sample_histogram,
                        records,
                    )
                    .await
                {
                    errs.add(Arc::new(MetaError(err)));
                }
                if let Err(err) = self
                    .run_instant_query_and_verify_result(
                        *ts,
                        false,
                        type_label,
                        &query,
                        generate_value,
                        generate_sample_histogram,
                        records,
                    )
                    .await
                {
                    errs.add(Arc::new(MetaError(err)));
                }
            }
        }
        if let Err(err) = self
            .run_metadata_query_and_verify_result(metric_metadata)
            .await
        {
            errs.add(Arc::new(MetaError(err)));
        }
    }
}

#[async_trait]
impl crate::manager::Test for WriteReadSeriesTest {
    fn name(&self) -> String {
        self.name.clone()
    }

    async fn init(&mut self, now_ms: i64) -> Result<(), String> {
        self.logger.log(
            LogLevel::Info,
            &[("msg", "Finding previously written samples time range to recover writes and reads from previous run")],
        );
        if !self.cfg.with_floats && !self.cfg.with_histograms {
            return Err(
                "should test either floats or histograms or both, currently testing nothing"
                    .to_string(),
            );
        }
        let query_float: QuerySumFunc = Box::new(query_sum_float);
        let query_hist: QuerySumFunc = Box::new(query_sum_hist);
        let sine_value: GenerateValueFunc = Box::new(generate_sine_wave_value);
        if self.cfg.with_floats {
            let mut records = self.float_metric;
            self.recover_past(
                now_ms,
                FLOAT_METRIC_NAME,
                &query_float,
                &sine_value,
                None,
                &mut records,
            )
            .await;
            self.float_metric = records;
            self.metrics.initialize_counters_to_zero(FLOAT_TYPE_LABEL);
        }
        if self.cfg.with_histograms {
            let zero_value: GenerateValueFunc = Box::new(|_| 0.0);
            for i in 0..self.hist_profiles.len() {
                let profile = self.hist_profiles[i].clone();
                let mut records = self.hist_metrics[i];
                self.recover_past(
                    now_ms,
                    &profile.metric_name,
                    &query_hist,
                    &zero_value,
                    Some(&profile.generate_sample_histogram),
                    &mut records,
                )
                .await;
                self.hist_metrics[i] = records;
                self.metrics
                    .initialize_counters_to_zero(&profile.type_label);
            }
        }
        Ok(())
    }

    async fn run(&mut self, now_ms: i64) -> Result<(), String> {
        let mut errs = MultiError::default();
        let query_float: QuerySumFunc = Box::new(query_sum_float);
        let query_float_fanout: QuerySumFunc = Box::new(query_sum_float_fan_out);
        let query_hist: QuerySumFunc = Box::new(query_sum_hist);
        let query_hist_fanout: QuerySumFunc = Box::new(query_sum_hist_fan_out);
        let sine_series: GenerateSeriesFunc = Box::new(generate_sine_wave_series);
        let sine_value: GenerateValueFunc = Box::new(generate_sine_wave_value);
        if self.cfg.with_floats {
            let metadata = float_metric_metadata();
            let mut records = self.float_metric;
            self.run_inner(
                now_ms,
                FLOAT_METRIC_NAME,
                FLOAT_TYPE_LABEL,
                &metadata,
                &query_float,
                &query_float_fanout,
                &sine_series,
                &sine_value,
                None,
                &mut records,
                &mut errs,
            )
            .await;
            self.float_metric = records;
        }
        if self.cfg.with_histograms {
            let zero_value: GenerateValueFunc = Box::new(|_| 0.0);
            for i in 0..self.hist_profiles.len() {
                let profile = self.hist_profiles[i].clone();
                let mut records = self.hist_metrics[i];
                self.run_inner(
                    now_ms,
                    &profile.metric_name,
                    &profile.type_label,
                    &profile.metadata,
                    &query_hist,
                    &query_hist_fanout,
                    &profile.generate_series,
                    &zero_value,
                    Some(&profile.generate_sample_histogram),
                    &mut records,
                    &mut errs,
                )
                .await;
                self.hist_metrics[i] = records;
            }
        }
        errs.err().map(|e| Err(e.to_string())).unwrap_or(Ok(()))
    }
}

#[derive(Debug)]
struct MetaError(String);
impl std::fmt::Display for MetaError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}
impl std::error::Error for MetaError {}

pub fn metadata_type_name(t: i32) -> String {
    mimir_proto::cortexpb::metric_metadata::MetricType::from_str_name(
        match mimir_proto::cortexpb::metric_metadata::MetricType::try_from(t) {
            Ok(v) => v.as_str_name(),
            Err(_) => "UNKNOWN",
        },
    )
    .map(
        |_| match mimir_proto::cortexpb::metric_metadata::MetricType::try_from(t) {
            Ok(v) => v.as_str_name().to_string(),
            Err(_) => "UNKNOWN".to_string(),
        },
    )
    .unwrap_or_else(|| "UNKNOWN".to_string())
}

fn format_duration(d: Duration) -> String {
    mimir_config::format_go_duration(d.as_nanos() as i64)
}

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
            let wait = std::time::Duration::from_secs_f64(missing / self.rate);
            tokio::time::sleep(wait).await;
        }
    }
}
