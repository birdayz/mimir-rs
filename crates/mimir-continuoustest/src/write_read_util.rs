//! Shared write/read test helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/continuoustest/write_read_util.go

use std::sync::Arc;

use async_trait::async_trait;
use mimir_common::logging::{LogLevel, Logger};
use mimir_proto::cortexpb::{MetricMetadata, TimeSeries};

use crate::client::{Metadata, RequestOption};
use crate::metrics::TestMetrics;
use crate::time::format_rfc3339;
use crate::util::{
    align_timestamp_to_interval, max_time, verify_samples_sum, GenerateSampleHistogramFunc,
    GenerateValueFunc, Matrix, SkipTimestampFunc, Vector, WriteProtocol,
};
use crate::write_read_series::MetricHistory;

#[async_trait]
pub trait MimirClient: Send + Sync {
    async fn write_series(
        &self,
        series: &[TimeSeries],
        metadata: &[MetricMetadata],
    ) -> (i32, Result<(), String>);

    async fn query_range(
        &self,
        query: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
        options: &[RequestOption],
    ) -> Result<Matrix, String>;

    async fn query(
        &self,
        query: &str,
        ts_ms: i64,
        options: &[RequestOption],
    ) -> Result<Vector, String>;

    async fn metadata(&self, metric_name: &str) -> Result<Metadata, String>;

    fn protocol(&self) -> WriteProtocol;
}

pub type QuerySumFunc = Box<dyn Fn(&str) -> String + Send + Sync>;

#[allow(clippy::too_many_arguments)]
pub async fn find_previously_written_time_range(
    now_ms: i64,
    step_ms: i64,
    max_query_age_ms: i64,
    metric_name: &str,
    num_series: i64,
    query_sum: &QuerySumFunc,
    generate_value: &GenerateValueFunc,
    generate_sample_histogram: Option<&GenerateSampleHistogramFunc>,
    skip_timestamp: Option<&SkipTimestampFunc>,
    client: &dyn MimirClient,
    logger: &Arc<dyn Logger>,
) -> (i64, i64) {
    let mut from = 0i64;
    let mut to = 0i64;
    let mut end = align_timestamp_to_interval(now_ms, step_ms);
    let mut samples: Vec<crate::util::SamplePair> = Vec::new();
    let mut histograms: Vec<crate::util::SampleHistogramPair> = Vec::new();
    let query = query_sum(metric_name);

    loop {
        let start = align_timestamp_to_interval(
            max_time(now_ms - max_query_age_ms, end - 24 * 3600 * 1000 + step_ms),
            step_ms,
        );
        if start >= end {
            return (from, to);
        }
        let start_s = start.to_string();
        let end_s = end.to_string();
        let step_s = step_ms.to_string();
        logger.log(
            LogLevel::Debug,
            &[
                ("msg", "Executing query to find previously written samples"),
                ("query", query.as_str()),
                ("start", start_s.as_str()),
                ("end", end_s.as_str()),
                ("step", step_s.as_str()),
                ("metric_name", metric_name),
            ],
        );

        let matrix = match client
            .query_range(
                &query,
                start,
                end,
                step_ms,
                &[crate::client::with_results_cache_enabled(false)],
            )
            .await
        {
            Ok(m) => m,
            Err(err) => {
                logger.log(
                    LogLevel::Warn,
                    &[
                        (
                            "msg",
                            "Failed to execute range query used to find previously written samples",
                        ),
                        ("err", err.as_str()),
                    ],
                );
                return (from, to);
            }
        };

        if matrix.is_empty() {
            logger.log(
                LogLevel::Warn,
                &[("msg", "The range query used to find previously written samples returned no series, this should only happen if continuous-test has not ever run or has not run since the start of the query window")],
            );
            return (from, to);
        }
        if matrix.len() != 1 {
            logger.log(
                LogLevel::Error,
                &[
                    ("msg", "The range query used to find previously written samples returned an unexpected number of series"),
                    ("expected", "1"),
                    ("returned", &matrix.len().to_string()),
                ],
            );
            return (from, to);
        }

        let mut new_samples = matrix[0].values.clone();
        new_samples.extend(samples);
        samples = new_samples;
        let mut new_histograms = matrix[0].histograms.clone();
        new_histograms.extend(histograms);
        histograms = new_histograms;
        end = start - step_ms;

        let (full_matrix, use_histograms) = if !samples.is_empty() && histograms.is_empty() {
            (
                vec![crate::util::SampleStream {
                    values: samples.clone(),
                    ..Default::default()
                }],
                false,
            )
        } else if !histograms.is_empty() && samples.is_empty() {
            (
                vec![crate::util::SampleStream {
                    histograms: histograms.clone(),
                    ..Default::default()
                }],
                true,
            )
        } else {
            logger.log(
                LogLevel::Error,
                &[("msg", "The range query used to find previously written samples returned either both floats and histograms or neither")],
            );
            return (from, to);
        };
        let (last_matching_idx, err) = verify_samples_sum(
            &full_matrix,
            num_series,
            step_ms,
            generate_value,
            generate_sample_histogram,
            skip_timestamp,
        );
        if last_matching_idx == -1 {
            logger.log(
                LogLevel::Warn,
                &[
                    ("msg", "The range query used to find previously written samples returned no timestamps where the returned value matched the expected value"),
                    (
                        "err",
                        &err.err().map(|e| e.to_string()).unwrap_or_default(),
                    ),
                ],
            );
            return (from, to);
        }

        if use_histograms {
            from = histograms[last_matching_idx as usize].timestamp_ms;
            to = histograms[histograms.len() - 1].timestamp_ms;
        } else {
            from = samples[last_matching_idx as usize].timestamp_ms;
            to = samples[samples.len() - 1].timestamp_ms;
        }

        logger.log(
            LogLevel::Info,
            &[
                ("msg", "Found previously written samples"),
                ("from", &format_rfc3339(from)),
                ("to", &format_rfc3339(to)),
                (
                    "issue_with_earlier_data",
                    &err.err().map(|e| e.to_string()).unwrap_or_default(),
                ),
            ],
        );

        let first_matches_start = if use_histograms {
            histograms
                .first()
                .map(|h| h.timestamp_ms == start)
                .unwrap_or(false)
        } else {
            samples
                .first()
                .map(|s| s.timestamp_ms == start)
                .unwrap_or(false)
        };
        if last_matching_idx != 0 || !first_matches_start {
            return (from, to);
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub async fn write_samples(
    timestamp_ms: i64,
    series: &[TimeSeries],
    metadata: &[MetricMetadata],
    records: &mut MetricHistory,
    client: &dyn MimirClient,
    metrics: &TestMetrics,
    type_label: &str,
    logger: &Arc<dyn Logger>,
) -> Result<(), String> {
    let start = std::time::Instant::now();
    let (status_code, write_result) = client.write_series(series, metadata).await;
    metrics
        .writes_latency
        .with_label_values(&[type_label])
        .observe(start.elapsed().as_secs_f64());
    metrics.writes_total.with_label_values(&[type_label]).inc();

    if status_code / 100 != 2 {
        metrics
            .writes_failed_total
            .with_label_values(&[&status_code.to_string(), type_label])
            .inc();
        logger.log(
            LogLevel::Warn,
            &[
                ("msg", "Failed to remote write series"),
                ("status_code", &status_code.to_string()),
                (
                    "err",
                    write_result
                        .as_ref()
                        .err()
                        .map(|e| e.as_str())
                        .unwrap_or_default(),
                ),
            ],
        );
    } else {
        logger.log(
            LogLevel::Info,
            &[
                ("msg", "Remote write series succeeded"),
                ("timestamp", &timestamp_ms.to_string()),
            ],
        );
    }

    if status_code / 100 == 4 {
        records.last_written_timestamp_ms = timestamp_ms;
        records.query_min_time_ms = 0;
        records.query_max_time_ms = 0;
        return Ok(());
    }

    if let Err(err) = write_result {
        return Err(format!("failed to remote write series: {err}"));
    }
    if status_code / 100 != 2 {
        return Err(format!(
            "remote write series failed with status code {status_code}: {}",
            write_result.err().unwrap_or_default()
        ));
    }

    records.last_written_timestamp_ms = timestamp_ms;
    records.query_max_time_ms = timestamp_ms;
    if records.query_min_time_ms == 0 {
        records.query_min_time_ms = timestamp_ms;
    }
    Ok(())
}
