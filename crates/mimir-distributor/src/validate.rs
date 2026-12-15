//! Request validation for the distributor.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/validate.go.

use std::collections::{BTreeMap, BTreeSet};
use std::error::Error;
use std::fmt;
use std::sync::Arc;

use mimir_common::labels_hash::ValidationScheme;
use mimir_config::{
    LabelValueLengthOverLimitStrategy, LimitsConfig, ModelDuration, NameValidationScheme,
    Overrides, LABEL_VALUE_HASH_LEN,
};
use mimir_proto::compat::{from_label_adapters_to_string, LabelAdapter, PromLabel};
use mimir_proto::cortexpb::{
    self, Exemplar, Histogram, MetricMetadata, Sample, MAXIMUM_HISTOGRAM_SCHEMA,
    MINIMUM_HISTOGRAM_SCHEMA, NATIVE_HISTOGRAMS_WITH_CUSTOM_BUCKETS_SCHEMA,
};
use mimir_tsdb::chunkenc::{histogram_model::reduce_resolution_generic, HistogramSpan};
use parking_lot::Mutex;
use prometheus::{CounterVec, Opts, Registry};

pub const EXEMPLAR_MAX_LABEL_SET_LENGTH: usize = 128;
pub const LABEL_VALUE_TOO_LONG_SUMMARIES_LIMIT: usize = 10;

pub const REASON_MISSING_METRIC_NAME: &str = "missing_metric_name";
pub const REASON_INVALID_METRIC_NAME: &str = "metric_name_invalid";
pub const REASON_MAX_LABEL_NAMES_PER_SERIES: &str = "max_label_names_per_series";
pub const REASON_MAX_LABEL_NAMES_PER_INFO_SERIES: &str = "max_label_names_per_info_series";
pub const REASON_INVALID_LABEL: &str = "label_invalid";
pub const REASON_INVALID_LABEL_VALUE: &str = "label_value_invalid";
pub const REASON_LABEL_NAME_TOO_LONG: &str = "label_name_too_long";
pub const REASON_LABEL_VALUE_TOO_LONG: &str = "label_value_too_long";
pub const REASON_LABEL_VALUE_BYTES_BLOCKED: &str = "label_value_bytes_blocked_label";
pub const REASON_MAX_NATIVE_HISTOGRAM_BUCKETS: &str = "max_native_histogram_buckets";
pub const REASON_INVALID_NATIVE_HISTOGRAM_SCHEMA: &str = "invalid_native_histogram_schema";
pub const REASON_DUPLICATE_LABEL_NAMES: &str = "duplicate_label_names";
pub const REASON_TOO_FAR_IN_FUTURE: &str = "too_far_in_future";
pub const REASON_TOO_FAR_IN_PAST: &str = "too_far_in_past";
pub const REASON_SAMPLE_TIMESTAMP_TOO_OLD: &str = "sample_timestamp_too_old";
pub const REASON_DUPLICATE_TIMESTAMP: &str = "sample_duplicate_timestamp";

pub const REASON_EXEMPLAR_LABELS_MISSING: &str = "exemplar_labels_missing";
pub const REASON_EXEMPLAR_LABELS_TOO_LONG: &str = "exemplar_labels_too_long";
pub const REASON_EXEMPLAR_TIMESTAMP_INVALID: &str = "exemplar_timestamp_invalid";
pub const REASON_EXEMPLAR_LABELS_BLANK: &str = "exemplar_labels_blank";
pub const REASON_EXEMPLAR_TOO_OLD: &str = "exemplar_too_old";
pub const REASON_EXEMPLAR_TOO_FAR_IN_FUTURE: &str = "exemplar_too_far_in_future";
pub const REASON_TOO_MANY_EXEMPLARS_PER_SERIES_PER_REQUEST: &str =
    "too_many_exemplars_per_series_per_request";

pub const REASON_METADATA_METRIC_NAME_TOO_LONG: &str = "metric_name_too_long";
pub const REASON_METADATA_UNIT_TOO_LONG: &str = "unit_too_long";
pub const REASON_RATE_LIMITED: &str = "rate_limited";
pub const REASON_TOO_MANY_HA_CLUSTERS: &str = "too_many_ha_clusters";
pub const REASON_PER_USER_ACTIVE_SERIES_LIMIT: &str = "per_user_active_series_limit";

pub const MAX_LABEL_NAME_LENGTH_FLAG: &str = "validation.max-length-label-name";
pub const MAX_LABEL_VALUE_LENGTH_FLAG: &str = "validation.max-length-label-value";
pub const BLOCKED_LABEL_NAMES_FOR_LABEL_VALUE_BYTES_FLAG: &str =
    "validation.blocked-label-names-for-label-value-bytes";
pub const MAX_LABEL_NAMES_PER_SERIES_FLAG: &str = "validation.max-label-names-per-series";
pub const MAX_LABEL_NAMES_PER_INFO_SERIES_FLAG: &str = "validation.max-label-names-per-info-series";
pub const MAX_METADATA_LENGTH_FLAG: &str = "validation.max-metadata-length";
pub const CREATION_GRACE_PERIOD_FLAG: &str = "validation.create-grace-period";
pub const PAST_GRACE_PERIOD_FLAG: &str = "validation.past-grace-period";
pub const OUT_OF_ORDER_TIME_WINDOW_FLAG: &str = "ingester.out-of-order-time-window";

/// Value of the configured group label on the first series of the request.
///
/// Ported from validation.GroupLabel in pkg/util/validation/separate_metrics.go.
pub fn metrics_group_label(limits: &Overrides, user_id: &str, req: &cortexpb::WriteRequest) -> String {
    let label_name = limits.for_tenant(user_id).separate_metrics_group_label.clone();
    if label_name.is_empty() {
        return String::new();
    }
    let Some(series) = req.timeseries.first() else {
        return String::new();
    };
    series
        .labels
        .iter()
        .find(|label| label.name_str().ok() == Some(label_name.as_str()))
        .and_then(|label| label.value_str().ok())
        .unwrap_or_default()
        .to_string()
}

macro_rules! limit_message {
    ($msg:expr, $id:expr, $flag:expr) => {
        concat!(
            $msg,
            " (err-mimir-",
            $id,
            "). To adjust the related per-tenant limit, configure -",
            $flag,
            ", or contact your service administrator."
        )
    };
}

pub const LABEL_NAME_TOO_LONG_MSG_FORMAT: &str = limit_message!(
    "received a series whose label name length exceeds the limit, label: '%.200s' series: '%.200s'",
    "label-name-too-long",
    "validation.max-length-label-name"
);
pub const LABEL_VALUE_TOO_LONG_MSG_FORMAT: &str = limit_message!(
    "received a series whose label value length of %d exceeds the limit of %d, label: '%s', value: '%.200s' (truncated) series: '%.200s'",
    "label-value-too-long",
    "validation.max-length-label-value"
);
pub const TRUNCATED_LABEL_VALUE_MSG: &str = limit_message!(
    "received some series whose label value lengths exceed the limit; label values were truncated and appended their hash value",
    "label-value-too-long",
    "validation.max-length-label-value"
);
pub const BLOCKED_LABEL_VALUE_BYTES_MSG_FORMAT: &str = limit_message!(
    "received a series with a value for label '%s', which is blocked because the total size of its distinct label values reached the per-label-name label value bytes threshold, series: '%.200s'",
    "label-value-bytes-blocked-label",
    "validation.blocked-label-names-for-label-value-bytes"
);
pub const DROPPED_LABEL_VALUE_MSG: &str = limit_message!(
    "received some series whose label value lengths exceed the limit; label values were replaced by their hash value",
    "label-value-too-long",
    "validation.max-length-label-value"
);
pub const INVALID_LABEL_MSG_FORMAT: &str =
    "received a series with an invalid label: '%.200s' series: '%.200s' (err-mimir-label-invalid)";
pub const INVALID_LABEL_VALUE_MSG_FORMAT: &str = "received a series with invalid value in label '%.200s': '%.200s' metric: '%.200s' (err-mimir-label-value-invalid)";
pub const DUPLICATE_LABEL_MSG_FORMAT: &str = "received a series with duplicate label name, label: '%.200s' series: '%.200s' (err-mimir-duplicate-label-names)";
pub const TOO_MANY_LABELS_MSG_FORMAT: &str = limit_message!(
    "received a series whose number of labels exceeds the limit (actual: %d, limit: %d) series: '%.200s%s'",
    "max-label-names-per-series",
    "validation.max-label-names-per-series"
);
pub const TOO_MANY_INFO_LABELS_MSG_FORMAT: &str = limit_message!(
    "received an info series whose number of labels exceeds the limit (actual: %d, limit: %d) series: '%.200s%s'",
    "max-label-names-per-info-series",
    "validation.max-label-names-per-info-series"
);
pub const NO_METRIC_NAME_MSG_FORMAT: &str =
    "received series has no metric name (err-mimir-missing-metric-name)";
pub const INVALID_METRIC_NAME_MSG_FORMAT: &str =
    "received a series with invalid metric name: '%.200s' (err-mimir-metric-name-invalid)";
pub const MAX_NATIVE_HISTOGRAM_BUCKETS_MSG_FORMAT: &str = "received a native histogram sample with too many buckets, timestamp: %d series: %s, buckets: %d, limit: %d (err-mimir-max-native-histogram-buckets)";
pub const NOT_REDUCIBLE_NATIVE_HISTOGRAM_MSG_FORMAT: &str = "received a native histogram sample with too many buckets and cannot reduce, timestamp: %d series: %s, buckets: %d, limit: %d (err-mimir-not-reducible-native-histogram)";
pub const INVALID_SCHEMA_NATIVE_HISTOGRAM_MSG_FORMAT: &str = "received a native histogram sample with an invalid schema: %d (err-mimir-invalid-native-histogram-schema)";
pub const SAMPLE_TIMESTAMP_TOO_NEW_MSG_FORMAT: &str = limit_message!(
    "received a sample whose timestamp is too far in the future, timestamp: %d series: '%.200s'",
    "too-far-in-future",
    "validation.create-grace-period"
);
pub const SAMPLE_TIMESTAMP_TOO_OLD_MSG_FORMAT: &str = limit_message!(
    "received a sample whose timestamp is too far in the past, timestamp: %d series: '%.200s'",
    "too-far-in-past",
    "validation.past-grace-period"
);
pub const SAMPLE_TIMESTAMP_TOO_OLD_OOO_MSG_FORMAT: &str = limit_message!(
    "received a sample whose timestamp is older than the out-of-order time window, timestamp: %d series: '%.200s'",
    "sample-timestamp-too-old",
    "ingester.out-of-order-time-window"
);
pub const EXEMPLAR_EMPTY_LABELS_MSG_FORMAT: &str = "received an exemplar with no valid labels, timestamp: %d series: %s labels: %s (err-mimir-exemplar-labels-missing)";
pub const EXEMPLAR_MISSING_TIMESTAMP_MSG_FORMAT: &str = "received an exemplar with no timestamp, timestamp: %d series: %s labels: %s (err-mimir-exemplar-timestamp-invalid)";
pub const EXEMPLAR_MAX_LABEL_LENGTH_MSG_FORMAT: &str = "received an exemplar where the size of its combined labels exceeds the limit of 128 characters, timestamp: %d series: %s labels: %s (err-mimir-exemplar-labels-too-long)";
pub const METADATA_METRIC_NAME_MISSING_MSG_FORMAT: &str =
    "received a metric metadata with no metric name (err-mimir-metadata-missing-metric-name)";
pub const METADATA_METRIC_NAME_TOO_LONG_MSG_FORMAT: &str = limit_message!(
    "received a metric metadata whose metric name length exceeds the limit, metric name: '%.200[2]s'",
    "metric-name-too-long",
    "validation.max-metadata-length"
);
pub const METADATA_UNIT_TOO_LONG_MSG_FORMAT: &str = limit_message!(
    "received a metric metadata whose unit name length exceeds the limit, unit: '%.200s' metric name: '%.200s'",
    "unit-too-long",
    "validation.max-metadata-length"
);
pub const NATIVE_HISTOGRAM_CUSTOM_BUCKETS_NOT_REDUCIBLE_MSG_FORMAT: &str = "received a native histogram sample with more custom buckets than the limit, timestamp: %d series: %s, buckets: %d, limit: %d (err-mimir-native-histogram-custom-buckets-not-reducible)";

#[derive(Debug)]
pub struct ValidationError(pub String);

impl fmt::Display for ValidationError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl Error for ValidationError {}

fn validation_error(message: impl Into<String>) -> Box<dyn Error + Send + Sync> {
    Box::new(ValidationError(message.into()))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LabelValueTooLongError {
    pub label: PromLabel,
    pub series: String,
    pub limit: i64,
}

impl fmt::Display for LabelValueTooLongError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "received a series whose label value length of {} exceeds the limit of {}, label: '{}', value: '{}' (truncated) series: '{}' (err-mimir-label-value-too-long). To adjust the related per-tenant limit, configure -validation.max-length-label-value, or contact your service administrator.",
            self.label.value.len(),
            self.limit,
            self.label.name,
            truncate_chars(&self.label.value, 200),
            truncate_chars(&self.series, 200)
        )
    }
}

impl Error for LabelValueTooLongError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BlockedLabelValueBytesError {
    pub label_name: String,
    pub series: String,
}

impl fmt::Display for BlockedLabelValueBytesError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "received a series with a value for label '{}', which is blocked because the total size of its distinct label values reached the per-label-name label value bytes threshold, series: '{}' (err-mimir-label-value-bytes-blocked-label). To adjust the related per-tenant limit, configure -validation.blocked-label-names-for-label-value-bytes, or contact your service administrator.",
            self.label_name,
            truncate_chars(&self.series, 200)
        )
    }
}

impl Error for BlockedLabelValueBytesError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LabelValueTooLongSummary {
    pub metric: String,
    pub label: String,
    pub count: i64,
    pub sample_value_length: usize,
    pub sample_value: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LabelValueTooLongSummaries {
    pub global_count: i64,
    pub summaries: Vec<LabelValueTooLongSummary>,
}

impl LabelValueTooLongSummaries {
    pub fn measure(&mut self, metric: &str, label: &str, value: &str) {
        self.global_count += 1;
        if let Some(summary) = self
            .summaries
            .iter_mut()
            .find(|summary| summary.metric == metric && summary.label == label)
        {
            summary.count += 1;
            return;
        }
        if self.summaries.len() >= LABEL_VALUE_TOO_LONG_SUMMARIES_LIMIT {
            return;
        }
        self.summaries.push(LabelValueTooLongSummary {
            metric: metric.to_string(),
            label: label.to_string(),
            count: 1,
            sample_value_length: value.len(),
            sample_value: format!("{} (truncated)", truncate_chars(value, 200)),
        });
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SampleValidationConfig {
    pub creation_grace_period: ModelDuration,
    pub past_grace_period: ModelDuration,
    pub enforce_ooo_window_on_distributor: bool,
    pub max_native_histogram_buckets: i64,
    pub reduce_native_histogram_over_max_buckets: bool,
    pub out_of_order_time_window: ModelDuration,
}

impl Default for SampleValidationConfig {
    fn default() -> Self {
        Self {
            creation_grace_period: ModelDuration::ZERO,
            past_grace_period: ModelDuration::ZERO,
            enforce_ooo_window_on_distributor: false,
            max_native_histogram_buckets: 0,
            reduce_native_histogram_over_max_buckets: false,
            out_of_order_time_window: ModelDuration::ZERO,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct BlockedLabelNames {
    names: Option<BTreeSet<String>>,
}

impl BlockedLabelNames {
    pub fn contains(&self, name: &str) -> bool {
        self.names
            .as_ref()
            .is_some_and(|names| names.contains(name))
    }

    pub fn is_empty(&self) -> bool {
        self.names.as_ref().is_none_or(BTreeSet::is_empty)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LabelValidationConfig {
    pub max_label_names_per_series: i64,
    pub max_label_names_per_info_series: i64,
    pub max_label_name_length: i64,
    pub max_label_value_length: i64,
    pub label_value_length_over_limit_strategy: LabelValueLengthOverLimitStrategy,
    pub name_validation_scheme: NameValidationScheme,
    pub blocked_label_names_for_label_value_bytes: BlockedLabelNames,
}

impl Default for LabelValidationConfig {
    fn default() -> Self {
        Self {
            max_label_names_per_series: 0,
            max_label_names_per_info_series: 0,
            max_label_name_length: 0,
            max_label_value_length: 0,
            label_value_length_over_limit_strategy: LabelValueLengthOverLimitStrategy::Error,
            name_validation_scheme: NameValidationScheme::Unset,
            blocked_label_names_for_label_value_bytes: BlockedLabelNames::default(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MetadataValidationConfig {
    pub enforce_metadata_metric_name: bool,
    pub max_metadata_length: i64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidationConfig {
    pub samples: SampleValidationConfig,
    pub labels: LabelValidationConfig,
    pub metadata: MetadataValidationConfig,
}

pub fn new_blocked_label_names(names: &[String]) -> BlockedLabelNames {
    if names.is_empty() {
        return BlockedLabelNames::default();
    }
    BlockedLabelNames {
        names: Some(names.iter().cloned().collect()),
    }
}

pub fn new_validation_config(
    user_id: &str,
    limits_key: &str,
    overrides: &Overrides,
) -> ValidationConfig {
    let limits = overrides.for_tenant(user_id);
    new_validation_config_from_limits(&limits, overrides.name_validation_scheme(limits_key))
}

pub fn new_validation_config_from_limits(
    limits: &LimitsConfig,
    name_validation_scheme: NameValidationScheme,
) -> ValidationConfig {
    ValidationConfig {
        samples: SampleValidationConfig {
            creation_grace_period: limits.creation_grace_period,
            past_grace_period: limits.past_grace_period,
            enforce_ooo_window_on_distributor: limits.enforce_out_of_order_window_on_distributor,
            max_native_histogram_buckets: limits.max_native_histogram_buckets,
            reduce_native_histogram_over_max_buckets: limits
                .reduce_native_histogram_over_max_buckets,
            out_of_order_time_window: limits.out_of_order_time_window,
        },
        labels: LabelValidationConfig {
            max_label_names_per_series: limits.max_label_names_per_series,
            max_label_names_per_info_series: limits.max_label_names_per_info_series,
            max_label_name_length: limits.max_label_name_length,
            max_label_value_length: limits.max_label_value_length,
            label_value_length_over_limit_strategy: limits.label_value_length_over_limit_strategy,
            name_validation_scheme,
            blocked_label_names_for_label_value_bytes: new_blocked_label_names(
                &limits.blocked_label_names_for_label_value_bytes,
            ),
        },
        metadata: MetadataValidationConfig {
            enforce_metadata_metric_name: limits.enforce_metadata_metric_name,
            max_metadata_length: limits.max_metadata_length,
        },
    }
}

#[derive(Default)]
pub struct ValidationResult {
    pub discarded_samples_by_reason: BTreeMap<String, i64>,
    pub rejected_samples: i64,
    pub first_err: Option<Box<dyn Error + Send + Sync>>,
}

impl fmt::Debug for ValidationResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ValidationResult")
            .field(
                "discarded_samples_by_reason",
                &self.discarded_samples_by_reason,
            )
            .field("rejected_samples", &self.rejected_samples)
            .field(
                "first_err",
                &self.first_err.as_ref().map(ToString::to_string),
            )
            .finish()
    }
}

impl ValidationResult {
    pub fn add(&mut self, reason: &str, n: i64) -> bool {
        *self
            .discarded_samples_by_reason
            .entry(reason.to_string())
            .or_insert(0) += n;
        if reason == REASON_DUPLICATE_TIMESTAMP {
            return false;
        }
        self.rejected_samples += n;
        self.first_err.is_none()
    }

    pub fn increment(&mut self, reason: &str) -> bool {
        self.add(reason, 1)
    }

    pub fn reset_counters(&mut self) {
        self.discarded_samples_by_reason.clear();
        self.rejected_samples = 0;
    }

    pub fn error(&self) -> Option<&(dyn Error + Send + Sync + 'static)> {
        self.first_err.as_deref()
    }

    pub fn into_error(self) -> Option<Box<dyn Error + Send + Sync>> {
        self.first_err
    }
}

fn metric_name(ls: &[LabelAdapter]) -> Option<&str> {
    ls.iter()
        .find(|label| label.name == "__name__")
        .map(|label| label.value.as_str())
}

fn metric_name_for_error(ls: &[LabelAdapter]) -> &str {
    metric_name(ls).unwrap_or("")
}

fn truncate_chars(value: &str, max: usize) -> String {
    value.chars().take(max).collect()
}

fn now_add_ms(now_ms: i64, duration: ModelDuration) -> i64 {
    now_ms.saturating_add(duration.as_millis())
}

pub fn validate_sample(
    res: &mut ValidationResult,
    now_ms: i64,
    cfg: &SampleValidationConfig,
    ls: &[LabelAdapter],
    sample: &Sample,
) -> bool {
    validate_sample_impl(res, now_ms, cfg, sample, &|| metric_name_for_error(ls).to_string())
}

/// Like [`validate_sample`] on raw label pairs; the metric name is only looked up on rejection.
pub fn validate_sample_pairs(
    res: &mut ValidationResult,
    now_ms: i64,
    cfg: &SampleValidationConfig,
    ls: &[cortexpb::LabelPair],
    sample: &Sample,
) -> bool {
    validate_sample_impl(res, now_ms, cfg, sample, &|| pairs_metric_name(ls))
}

fn pairs_metric_name(ls: &[cortexpb::LabelPair]) -> String {
    ls.iter()
        .find(|label| label.name.as_ref() == b"__name__")
        .map(|label| String::from_utf8_lossy(&label.value).into_owned())
        .unwrap_or_default()
}

fn pairs_to_adapters(ls: &[cortexpb::LabelPair]) -> Vec<LabelAdapter> {
    ls.iter()
        .map(|label| LabelAdapter {
            name: String::from_utf8_lossy(&label.name).into_owned(),
            value: String::from_utf8_lossy(&label.value).into_owned(),
        })
        .collect()
}

fn validate_sample_impl(
    res: &mut ValidationResult,
    now_ms: i64,
    cfg: &SampleValidationConfig,
    sample: &Sample,
    metric: &dyn Fn() -> String,
) -> bool {
    if sample.timestamp_ms > now_add_ms(now_ms, cfg.creation_grace_period) {
        if res.increment(REASON_TOO_FAR_IN_FUTURE) {
            res.first_err = Some(validation_error(format!(
                "received a sample whose timestamp is too far in the future, timestamp: {} series: '{}' (err-mimir-too-far-in-future). To adjust the related per-tenant limit, configure -validation.create-grace-period, or contact your service administrator.",
                sample.timestamp_ms,
                truncate_chars(&metric(), 200)
            )));
        }
        return false;
    }

    if cfg.past_grace_period.as_millis() > 0 {
        if sample.timestamp_ms
            < now_ms
                .saturating_sub(cfg.past_grace_period.as_millis())
                .saturating_sub(cfg.out_of_order_time_window.as_millis())
        {
            if res.increment(REASON_TOO_FAR_IN_PAST) {
                res.first_err = Some(validation_error(format!(
                    "received a sample whose timestamp is too far in the past, timestamp: {} series: '{}' (err-mimir-too-far-in-past). To adjust the related per-tenant limit, configure -validation.past-grace-period, or contact your service administrator.",
                    sample.timestamp_ms,
                    truncate_chars(&metric(), 200)
                )));
            }
            return false;
        }
    } else if cfg.enforce_ooo_window_on_distributor
        && cfg.out_of_order_time_window.as_millis() > 0
        && sample.timestamp_ms < now_ms.saturating_sub(cfg.out_of_order_time_window.as_millis())
    {
        if res.increment(REASON_SAMPLE_TIMESTAMP_TOO_OLD) {
            res.first_err = Some(validation_error(format!(
                "received a sample whose timestamp is older than the out-of-order time window, timestamp: {} series: '{}' (err-mimir-sample-timestamp-too-old). To adjust the related per-tenant limit, configure -ingester.out-of-order-time-window, or contact your service administrator.",
                sample.timestamp_ms,
                truncate_chars(&metric(), 200)
            )));
        }
        return false;
    }
    true
}

fn histogram_bucket_count(histogram: &Histogram) -> i64 {
    (histogram.positive_counts.len()
        + histogram.negative_counts.len()
        + histogram.positive_deltas.len()
        + histogram.negative_deltas.len()) as i64
}

fn reduce_histogram_resolution(histogram: &mut Histogram) -> Result<i64, String> {
    if histogram.schema == MINIMUM_HISTOGRAM_SCHEMA {
        return Err(format!(
            "cannot reduce resolution of histogram with schema {}",
            histogram.schema
        ));
    }
    let target_schema = histogram.schema - 1;
    let to_spans = |spans: &[cortexpb::BucketSpan]| -> Vec<HistogramSpan> {
        spans
            .iter()
            .map(|span| HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect()
    };
    let from_spans = |spans: &[HistogramSpan]| -> Vec<cortexpb::BucketSpan> {
        spans
            .iter()
            .map(|span| cortexpb::BucketSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect()
    };

    if matches!(
        histogram.count,
        Some(cortexpb::histogram::Count::CountFloat(_))
    ) {
        let (positive_spans, positive_buckets) = reduce_resolution_generic(
            &to_spans(&histogram.positive_spans),
            &histogram.positive_counts,
            histogram.schema,
            target_schema,
            false,
        )
        .map_err(|err| err.to_string())?;
        let (negative_spans, negative_buckets) = reduce_resolution_generic(
            &to_spans(&histogram.negative_spans),
            &histogram.negative_counts,
            histogram.schema,
            target_schema,
            false,
        )
        .map_err(|err| err.to_string())?;
        histogram.positive_spans = from_spans(&positive_spans);
        histogram.negative_spans = from_spans(&negative_spans);
        histogram.positive_counts = positive_buckets;
        histogram.negative_counts = negative_buckets;
        histogram.schema = target_schema;
        Ok((histogram.positive_deltas.len() + histogram.negative_deltas.len()) as i64)
    } else {
        let (positive_spans, positive_buckets) = reduce_resolution_generic(
            &to_spans(&histogram.positive_spans),
            &histogram.positive_deltas,
            histogram.schema,
            target_schema,
            true,
        )
        .map_err(|err| err.to_string())?;
        let (negative_spans, negative_buckets) = reduce_resolution_generic(
            &to_spans(&histogram.negative_spans),
            &histogram.negative_deltas,
            histogram.schema,
            target_schema,
            true,
        )
        .map_err(|err| err.to_string())?;
        histogram.positive_spans = from_spans(&positive_spans);
        histogram.negative_spans = from_spans(&negative_spans);
        histogram.positive_deltas = positive_buckets;
        histogram.negative_deltas = negative_buckets;
        histogram.schema = target_schema;
        Ok(histogram_bucket_count(histogram))
    }
}

pub fn validate_sample_histogram(
    res: &mut ValidationResult,
    now_ms: i64,
    cfg: &SampleValidationConfig,
    ls: &[LabelAdapter],
    histogram: &mut Histogram,
) -> (bool, bool) {
    validate_sample_histogram_impl(
        res,
        now_ms,
        cfg,
        histogram,
        &|| metric_name_for_error(ls).to_string(),
        &|| from_label_adapters_to_string(ls),
    )
}

/// Like [`validate_sample_histogram`] on raw label pairs; labels are only read on rejection.
pub fn validate_sample_histogram_pairs(
    res: &mut ValidationResult,
    now_ms: i64,
    cfg: &SampleValidationConfig,
    ls: &[cortexpb::LabelPair],
    histogram: &mut Histogram,
) -> (bool, bool) {
    validate_sample_histogram_impl(
        res,
        now_ms,
        cfg,
        histogram,
        &|| pairs_metric_name(ls),
        &|| from_label_adapters_to_string(&pairs_to_adapters(ls)),
    )
}

fn validate_sample_histogram_impl(
    res: &mut ValidationResult,
    now_ms: i64,
    cfg: &SampleValidationConfig,
    histogram: &mut Histogram,
    metric: &dyn Fn() -> String,
    series: &dyn Fn() -> String,
) -> (bool, bool) {
    if histogram.timestamp > now_add_ms(now_ms, cfg.creation_grace_period) {
        if res.increment(REASON_TOO_FAR_IN_FUTURE) {
            res.first_err = Some(validation_error(format!(
                "received a sample whose timestamp is too far in the future, timestamp: {} series: '{}' (err-mimir-too-far-in-future). To adjust the related per-tenant limit, configure -validation.create-grace-period, or contact your service administrator.",
                histogram.timestamp,
                truncate_chars(&metric(), 200)
            )));
        }
        return (false, false);
    }

    if cfg.past_grace_period.as_millis() > 0 {
        if histogram.timestamp
            < now_ms
                .saturating_sub(cfg.past_grace_period.as_millis())
                .saturating_sub(cfg.out_of_order_time_window.as_millis())
        {
            if res.increment(REASON_TOO_FAR_IN_PAST) {
                res.first_err = Some(validation_error(format!(
                    "received a sample whose timestamp is too far in the past, timestamp: {} series: '{}' (err-mimir-too-far-in-past). To adjust the related per-tenant limit, configure -validation.past-grace-period, or contact your service administrator.",
                    histogram.timestamp,
                    truncate_chars(&metric(), 200)
                )));
            }
            return (false, false);
        }
    } else if cfg.enforce_ooo_window_on_distributor
        && cfg.out_of_order_time_window.as_millis() > 0
        && histogram.timestamp < now_ms.saturating_sub(cfg.out_of_order_time_window.as_millis())
    {
        if res.increment(REASON_SAMPLE_TIMESTAMP_TOO_OLD) {
            res.first_err = Some(validation_error(format!(
                "received a sample whose timestamp is older than the out-of-order time window, timestamp: {} series: '{}' (err-mimir-sample-timestamp-too-old). To adjust the related per-tenant limit, configure -ingester.out-of-order-time-window, or contact your service administrator.",
                histogram.timestamp,
                truncate_chars(&metric(), 200)
            )));
        }
        return (false, false);
    }

    if (histogram.schema < MINIMUM_HISTOGRAM_SCHEMA || histogram.schema > MAXIMUM_HISTOGRAM_SCHEMA)
        && histogram.schema != NATIVE_HISTOGRAMS_WITH_CUSTOM_BUCKETS_SCHEMA
    {
        if res.increment(REASON_INVALID_NATIVE_HISTOGRAM_SCHEMA) {
            res.first_err = Some(validation_error(format!(
                "received a native histogram sample with an invalid schema: {} (err-mimir-invalid-native-histogram-schema)",
                histogram.schema
            )));
        }
        return (false, false);
    }

    let bucket_limit = cfg.max_native_histogram_buckets;
    if bucket_limit > 0 {
        let bucket_count = histogram_bucket_count(histogram);
        if bucket_count > bucket_limit {
            if histogram.schema == NATIVE_HISTOGRAMS_WITH_CUSTOM_BUCKETS_SCHEMA {
                if res.increment(REASON_MAX_NATIVE_HISTOGRAM_BUCKETS) {
                    res.first_err = Some(validation_error(format!(
                        "received a native histogram sample with more custom buckets than the limit, timestamp: {} series: {}, buckets: {}, limit: {} (err-mimir-native-histogram-custom-buckets-not-reducible)",
                        histogram.timestamp,
                        series(),
                        bucket_count,
                        bucket_limit
                    )));
                }
                return (false, false);
            }
            if !cfg.reduce_native_histogram_over_max_buckets {
                if res.increment(REASON_MAX_NATIVE_HISTOGRAM_BUCKETS) {
                    res.first_err = Some(validation_error(format!(
                        "received a native histogram sample with too many buckets, timestamp: {} series: {}, buckets: {}, limit: {} (err-mimir-max-native-histogram-buckets)",
                        histogram.timestamp,
                        series(),
                        bucket_count,
                        bucket_limit
                    )));
                }
                return (false, false);
            }

            loop {
                match reduce_histogram_resolution(histogram) {
                    Err(_) => {
                        if res.increment(REASON_MAX_NATIVE_HISTOGRAM_BUCKETS) {
                            res.first_err = Some(validation_error(format!(
                                "received a native histogram sample with too many buckets and cannot reduce, timestamp: {} series: {}, buckets: {}, limit: {} (err-mimir-not-reducible-native-histogram)",
                                histogram.timestamp,
                                series(),
                                bucket_count,
                                bucket_limit
                            )));
                        }
                        return (false, false);
                    }
                    Ok(reduced_count) => {
                        if reduced_count < bucket_limit {
                            break;
                        }
                    }
                }
            }
            return (true, true);
        }
    }
    (false, true)
}

pub fn validate_exemplar(
    metrics: &ExemplarValidationMetrics,
    user_id: &str,
    ls: &[LabelAdapter],
    exemplar: &Exemplar,
) -> Option<Box<dyn Error + Send + Sync>> {
    if exemplar.labels.is_empty() {
        metrics.labels_missing.with_label_values(&[user_id]).inc();
        return Some(validation_error(format!(
            "received an exemplar with no valid labels, timestamp: {} series: {} labels: {} (err-mimir-exemplar-labels-missing)",
            exemplar.timestamp_ms,
            from_label_adapters_to_string(ls),
            from_label_adapters_to_string(&[])
        )));
    }
    if exemplar.timestamp_ms == 0 {
        metrics
            .timestamp_invalid
            .with_label_values(&[user_id])
            .inc();
        return Some(validation_error(format!(
            "received an exemplar with no timestamp, timestamp: {} series: {} labels: {} (err-mimir-exemplar-timestamp-invalid)",
            exemplar.timestamp_ms,
            from_label_adapters_to_string(ls),
            exemplar_labels_string(&exemplar.labels)
        )));
    }

    let mut label_set_len = 0usize;
    let mut found_valid_label = false;
    for label in &exemplar.labels {
        if !label.name.is_empty() && !label.value.is_empty() {
            found_valid_label = true;
        }
        label_set_len += String::from_utf8_lossy(&label.name).chars().count();
        label_set_len += String::from_utf8_lossy(&label.value).chars().count();
    }

    if label_set_len > EXEMPLAR_MAX_LABEL_SET_LENGTH {
        metrics.labels_too_long.with_label_values(&[user_id]).inc();
        return Some(validation_error(format!(
            "received an exemplar where the size of its combined labels exceeds the limit of 128 characters, timestamp: {} series: {} labels: {} (err-mimir-exemplar-labels-too-long)",
            exemplar.timestamp_ms,
            from_label_adapters_to_string(ls),
            exemplar_labels_string(&exemplar.labels)
        )));
    }

    if !found_valid_label {
        metrics.labels_blank.with_label_values(&[user_id]).inc();
        return Some(validation_error(format!(
            "received an exemplar with no valid labels, timestamp: {} series: {} labels: {} (err-mimir-exemplar-labels-missing)",
            exemplar.timestamp_ms,
            from_label_adapters_to_string(ls),
            exemplar_labels_string(&exemplar.labels)
        )));
    }
    None
}

pub fn validate_exemplar_timestamp(
    metrics: &ExemplarValidationMetrics,
    user_id: &str,
    min_ts: i64,
    max_ts: i64,
    exemplar: &Exemplar,
) -> bool {
    if exemplar.timestamp_ms < min_ts {
        metrics.too_old.with_label_values(&[user_id]).inc();
        return false;
    }
    if exemplar.timestamp_ms > max_ts {
        metrics
            .too_far_in_future
            .with_label_values(&[user_id])
            .inc();
        return false;
    }
    true
}

fn exemplar_labels_string(labels: &[cortexpb::LabelPair]) -> String {
    let labels: Vec<LabelAdapter> = labels
        .iter()
        .map(|label| LabelAdapter {
            name: String::from_utf8_lossy(&label.name).into_owned(),
            value: String::from_utf8_lossy(&label.value).into_owned(),
        })
        .collect();
    from_label_adapters_to_string(&labels)
}

pub fn remove_non_ascii_chars(input: &str) -> String {
    let mut found_non_ascii = false;
    let out: String = input
        .chars()
        .filter(|ch| {
            if (*ch as u32) <= 0x7f {
                true
            } else {
                found_non_ascii = true;
                false
            }
        })
        .collect();
    if found_non_ascii {
        format!("{out} (non-ascii characters removed)")
    } else {
        out
    }
}

pub fn remove_non_ascii_chars_bytes(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len());
    let mut found_non_ascii = false;
    for chunk in input.utf8_chunks() {
        for ch in chunk.valid().chars() {
            if (ch as u32) <= 0x7f {
                let mut buf = [0u8; 4];
                out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
            } else {
                found_non_ascii = true;
            }
        }
        if !chunk.invalid().is_empty() {
            found_non_ascii = true;
        }
    }
    if found_non_ascii {
        out.extend_from_slice(b" (non-ascii characters removed)");
    }
    out
}

fn scheme_is_valid_metric_name(scheme: NameValidationScheme, name: &str) -> bool {
    match scheme {
        NameValidationScheme::Utf8 => ValidationScheme::Utf8.is_valid_metric_name(name),
        NameValidationScheme::Legacy | NameValidationScheme::Unset => {
            ValidationScheme::Legacy.is_valid_metric_name(name)
        }
    }
}

fn scheme_is_valid_label_name(scheme: NameValidationScheme, name: &str) -> bool {
    match scheme {
        NameValidationScheme::Utf8 => ValidationScheme::Utf8.is_valid_label_name(name),
        NameValidationScheme::Legacy | NameValidationScheme::Unset => {
            ValidationScheme::Legacy.is_valid_label_name(name)
        }
    }
}

pub fn validate_labels(
    res: &mut ValidationResult,
    cfg: &LabelValidationConfig,
    ls: &mut [LabelAdapter],
    skip_label_validation: bool,
    skip_label_count_validation: bool,
    value_too_long_summaries: Option<&mut LabelValueTooLongSummaries>,
    total_samples_and_histograms: i64,
) -> bool {
    let Some(unsafe_metric_name) = metric_name(ls).map(str::to_string) else {
        if res.add(REASON_MISSING_METRIC_NAME, total_samples_and_histograms) {
            res.first_err = Some(validation_error(NO_METRIC_NAME_MSG_FORMAT));
        }
        return false;
    };

    if !scheme_is_valid_metric_name(cfg.name_validation_scheme, &unsafe_metric_name) {
        if res.add(REASON_INVALID_METRIC_NAME, total_samples_and_histograms) {
            res.first_err = Some(validation_error(format!(
                "received a series with invalid metric name: '{}' (err-mimir-metric-name-invalid)",
                truncate_chars(&remove_non_ascii_chars(&unsafe_metric_name), 200)
            )));
        }
        return false;
    }

    let label_count = ls.len() as i64;
    if !skip_label_count_validation && label_count > cfg.max_label_names_per_series {
        if unsafe_metric_name.ends_with("_info") {
            if label_count > cfg.max_label_names_per_info_series {
                if res.add(
                    REASON_MAX_LABEL_NAMES_PER_INFO_SERIES,
                    total_samples_and_histograms,
                ) {
                    let (metric, ellipsis) = get_metric_and_ellipsis(ls);
                    res.first_err = Some(validation_error(format!(
                        "received an info series whose number of labels exceeds the limit (actual: {}, limit: {}) series: '{}{}' (err-mimir-max-label-names-per-info-series). To adjust the related per-tenant limit, configure -validation.max-label-names-per-info-series, or contact your service administrator.",
                        label_count,
                        cfg.max_label_names_per_info_series,
                        truncate_chars(&metric, 200),
                        ellipsis
                    )));
                }
                return false;
            }
        } else {
            if res.add(
                REASON_MAX_LABEL_NAMES_PER_SERIES,
                total_samples_and_histograms,
            ) {
                let (metric, ellipsis) = get_metric_and_ellipsis(ls);
                res.first_err = Some(validation_error(format!(
                    "received a series whose number of labels exceeds the limit (actual: {}, limit: {}) series: '{}{}' (err-mimir-max-label-names-per-series). To adjust the related per-tenant limit, configure -validation.max-label-names-per-series, or contact your service administrator.",
                    label_count,
                    cfg.max_label_names_per_series,
                    truncate_chars(&metric, 200),
                    ellipsis
                )));
            }
            return false;
        }
    }

    let mut summaries = value_too_long_summaries;
    let mut last_label_name = String::new();
    for i in 0..ls.len() {
        let label_name = ls[i].name.clone();
        let label_value = ls[i].value.clone();

        if !skip_label_validation
            && !scheme_is_valid_label_name(cfg.name_validation_scheme, &label_name)
        {
            if res.add(REASON_INVALID_LABEL, total_samples_and_histograms) {
                res.first_err = Some(validation_error(format!(
                    "received a series with an invalid label: '{}' series: '{}' (err-mimir-label-invalid)",
                    truncate_chars(&label_name, 200),
                    truncate_chars(&from_label_adapters_to_string(ls), 200)
                )));
            }
            return false;
        } else if label_name.len() as i64 > cfg.max_label_name_length {
            if res.add(REASON_LABEL_NAME_TOO_LONG, total_samples_and_histograms) {
                res.first_err = Some(validation_error(format!(
                    "received a series whose label name length exceeds the limit, label: '{}' series: '{}' (err-mimir-label-name-too-long). To adjust the related per-tenant limit, configure -validation.max-length-label-name, or contact your service administrator.",
                    truncate_chars(&label_name, 200),
                    truncate_chars(&from_label_adapters_to_string(ls), 200)
                )));
            }
            return false;
        } else if !skip_label_validation && !is_valid_label_value(&label_value) {
            if res.add(REASON_INVALID_LABEL_VALUE, total_samples_and_histograms) {
                res.first_err = Some(validation_error(format!(
                    "received a series with invalid value in label '{}': '{}' metric: '{}' (err-mimir-label-value-invalid)",
                    truncate_chars(&label_name, 200),
                    truncate_chars(&valid_utf8_message(&label_value), 200),
                    truncate_chars(&unsafe_metric_name, 200)
                )));
            }
            return false;
        } else if cfg
            .blocked_label_names_for_label_value_bytes
            .contains(&label_name)
        {
            if res.add(
                REASON_LABEL_VALUE_BYTES_BLOCKED,
                total_samples_and_histograms,
            ) {
                res.first_err = Some(Box::new(BlockedLabelValueBytesError {
                    label_name,
                    series: from_label_adapters_to_string(ls),
                }));
            }
            return false;
        } else if label_value.len() as i64 > cfg.max_label_value_length {
            match cfg.label_value_length_over_limit_strategy {
                LabelValueLengthOverLimitStrategy::Error => {
                    if res.add(REASON_LABEL_VALUE_TOO_LONG, total_samples_and_histograms) {
                        res.first_err = Some(Box::new(LabelValueTooLongError {
                            label: PromLabel {
                                name: label_name,
                                value: label_value,
                            },
                            series: from_label_adapters_to_string(ls),
                            limit: cfg.max_label_value_length,
                        }));
                    }
                    return false;
                }
                LabelValueLengthOverLimitStrategy::Truncate => {
                    if let Some(summaries) = summaries.as_deref_mut() {
                        summaries.measure(&unsafe_metric_name, &label_name, &label_value);
                    }
                    ls[i].value = truncate_and_hash(&label_value, cfg.max_label_value_length);
                }
                LabelValueLengthOverLimitStrategy::Drop => {
                    if let Some(summaries) = summaries.as_deref_mut() {
                        summaries.measure(&unsafe_metric_name, &label_name, &label_value);
                    }
                    ls[i].value = hash_label_value(label_value.as_bytes());
                }
            }
        }

        if last_label_name == label_name {
            if res.add(REASON_DUPLICATE_LABEL_NAMES, total_samples_and_histograms) {
                res.first_err = Some(validation_error(format!(
                    "received a series with duplicate label name, label: '{}' series: '{}' (err-mimir-duplicate-label-names)",
                    truncate_chars(&label_name, 200),
                    truncate_chars(&from_label_adapters_to_string(ls), 200)
                )));
            }
            return false;
        }
        last_label_name = label_name;
    }
    true
}

const LABEL_FIRST: u8 = 1;
const LABEL_REST: u8 = 1 << 1;
const METRIC_FIRST: u8 = 1 << 2;
const METRIC_REST: u8 = 1 << 3;

const fn build_legacy_char_table() -> [u8; 256] {
    let mut table = [0u8; 256];
    let mut i = 0usize;
    while i < 256 {
        let b = i as u8;
        let alpha = b.is_ascii_alphabetic() || b == b'_';
        let digit = b.is_ascii_digit();
        let mut bits = 0u8;
        if alpha {
            bits |= LABEL_FIRST | LABEL_REST | METRIC_FIRST | METRIC_REST;
        }
        if digit {
            bits |= LABEL_REST | METRIC_REST;
        }
        if b == b':' {
            bits |= METRIC_FIRST | METRIC_REST;
        }
        table[i] = bits;
        i += 1;
    }
    table
}

/// Bit 0: label first char, bit 1: label rest, bit 2: metric first char, bit 3: metric rest.
pub(crate) const LEGACY_CHAR_TABLE: [u8; 256] = build_legacy_char_table();

#[inline]
fn legacy_bytes_valid(bytes: &[u8], first_bit: u8, rest_bit: u8) -> bool {
    let Some((&first, rest)) = bytes.split_first() else {
        return false;
    };
    if LEGACY_CHAR_TABLE[first as usize] & first_bit == 0 {
        return false;
    }
    let mut acc = u8::MAX;
    for &b in rest {
        acc &= LEGACY_CHAR_TABLE[b as usize];
    }
    acc & rest_bit != 0
}

#[inline]
pub(crate) fn legacy_metric_name_bytes_valid(bytes: &[u8]) -> bool {
    legacy_bytes_valid(bytes, METRIC_FIRST, METRIC_REST)
}

#[inline]
pub(crate) fn legacy_label_name_bytes_valid(bytes: &[u8]) -> bool {
    legacy_bytes_valid(bytes, LABEL_FIRST, LABEL_REST)
}

#[inline]
fn is_valid_utf8_bytes(bytes: &[u8]) -> bool {
    bytes.is_ascii() || std::str::from_utf8(bytes).is_ok()
}

#[inline]
pub(crate) fn metric_name_bytes_valid(scheme: NameValidationScheme, bytes: &[u8]) -> bool {
    match scheme {
        NameValidationScheme::Utf8 => !bytes.is_empty() && is_valid_utf8_bytes(bytes),
        NameValidationScheme::Legacy | NameValidationScheme::Unset => {
            legacy_metric_name_bytes_valid(bytes)
        }
    }
}

#[inline]
pub(crate) fn label_name_bytes_valid(scheme: NameValidationScheme, bytes: &[u8]) -> bool {
    match scheme {
        NameValidationScheme::Utf8 => !bytes.is_empty() && is_valid_utf8_bytes(bytes),
        NameValidationScheme::Legacy | NameValidationScheme::Unset => {
            legacy_label_name_bytes_valid(bytes)
        }
    }
}

/// Same checks and error strings as [`validate_labels`], operating on the raw label pairs without
/// allocating on the success path. Truncate/Drop strategies rewrite the label value in place.
pub fn validate_label_pairs(
    res: &mut ValidationResult,
    cfg: &LabelValidationConfig,
    ls: &mut [cortexpb::LabelPair],
    skip_label_validation: bool,
    skip_label_count_validation: bool,
    value_too_long_summaries: Option<&mut LabelValueTooLongSummaries>,
    total_samples_and_histograms: i64,
) -> bool {
    let mut _changed = false;
    validate_label_pairs_tracking_changes(
        res,
        cfg,
        ls,
        skip_label_validation,
        skip_label_count_validation,
        value_too_long_summaries,
        total_samples_and_histograms,
        &mut _changed,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn validate_label_pairs_tracking_changes(
    res: &mut ValidationResult,
    cfg: &LabelValidationConfig,
    ls: &mut [cortexpb::LabelPair],
    skip_label_validation: bool,
    skip_label_count_validation: bool,
    value_too_long_summaries: Option<&mut LabelValueTooLongSummaries>,
    total_samples_and_histograms: i64,
    labels_changed: &mut bool,
) -> bool {
    let series_string = |ls: &[cortexpb::LabelPair]| from_label_adapters_to_string(&pairs_to_adapters(ls));

    let Some(metric_idx) = ls.iter().position(|l| l.name.as_ref() == b"__name__") else {
        if res.add(REASON_MISSING_METRIC_NAME, total_samples_and_histograms) {
            res.first_err = Some(validation_error(NO_METRIC_NAME_MSG_FORMAT));
        }
        return false;
    };

    if !metric_name_bytes_valid(cfg.name_validation_scheme, &ls[metric_idx].value) {
        if res.add(REASON_INVALID_METRIC_NAME, total_samples_and_histograms) {
            let name = String::from_utf8_lossy(&ls[metric_idx].value);
            res.first_err = Some(validation_error(format!(
                "received a series with invalid metric name: '{}' (err-mimir-metric-name-invalid)",
                truncate_chars(&remove_non_ascii_chars(&name), 200)
            )));
        }
        return false;
    }

    let label_count = ls.len() as i64;
    if !skip_label_count_validation && label_count > cfg.max_label_names_per_series {
        if ls[metric_idx].value.ends_with(b"_info") {
            if label_count > cfg.max_label_names_per_info_series {
                if res.add(
                    REASON_MAX_LABEL_NAMES_PER_INFO_SERIES,
                    total_samples_and_histograms,
                ) {
                    let (metric, ellipsis) = get_metric_and_ellipsis(&pairs_to_adapters(ls));
                    res.first_err = Some(validation_error(format!(
                        "received an info series whose number of labels exceeds the limit (actual: {}, limit: {}) series: '{}{}' (err-mimir-max-label-names-per-info-series). To adjust the related per-tenant limit, configure -validation.max-label-names-per-info-series, or contact your service administrator.",
                        label_count,
                        cfg.max_label_names_per_info_series,
                        truncate_chars(&metric, 200),
                        ellipsis
                    )));
                }
                return false;
            }
        } else {
            if res.add(
                REASON_MAX_LABEL_NAMES_PER_SERIES,
                total_samples_and_histograms,
            ) {
                let (metric, ellipsis) = get_metric_and_ellipsis(&pairs_to_adapters(ls));
                res.first_err = Some(validation_error(format!(
                    "received a series whose number of labels exceeds the limit (actual: {}, limit: {}) series: '{}{}' (err-mimir-max-label-names-per-series). To adjust the related per-tenant limit, configure -validation.max-label-names-per-series, or contact your service administrator.",
                    label_count,
                    cfg.max_label_names_per_series,
                    truncate_chars(&metric, 200),
                    ellipsis
                )));
            }
            return false;
        }
    }

    let mut summaries = value_too_long_summaries;
    let mut saved_metric_name: Option<String> = None;
    let mut last_label_idx: Option<usize> = None;
    let blocked_enabled = !cfg.blocked_label_names_for_label_value_bytes.is_empty();
    for i in 0..ls.len() {
        if !skip_label_validation && !label_name_bytes_valid(cfg.name_validation_scheme, &ls[i].name)
        {
            if res.add(REASON_INVALID_LABEL, total_samples_and_histograms) {
                res.first_err = Some(validation_error(format!(
                    "received a series with an invalid label: '{}' series: '{}' (err-mimir-label-invalid)",
                    truncate_chars(&String::from_utf8_lossy(&ls[i].name), 200),
                    truncate_chars(&series_string(ls), 200)
                )));
            }
            return false;
        }
        if ls[i].name.len() as i64 > cfg.max_label_name_length {
            if res.add(REASON_LABEL_NAME_TOO_LONG, total_samples_and_histograms) {
                res.first_err = Some(validation_error(format!(
                    "received a series whose label name length exceeds the limit, label: '{}' series: '{}' (err-mimir-label-name-too-long). To adjust the related per-tenant limit, configure -validation.max-length-label-name, or contact your service administrator.",
                    truncate_chars(&String::from_utf8_lossy(&ls[i].name), 200),
                    truncate_chars(&series_string(ls), 200)
                )));
            }
            return false;
        }
        if !skip_label_validation && !is_valid_utf8_bytes(&ls[i].value) {
            if res.add(REASON_INVALID_LABEL_VALUE, total_samples_and_histograms) {
                let metric = saved_metric_name
                    .clone()
                    .unwrap_or_else(|| pairs_metric_name(ls));
                res.first_err = Some(validation_error(format!(
                    "received a series with invalid value in label '{}': '{}' metric: '{}' (err-mimir-label-value-invalid)",
                    truncate_chars(&String::from_utf8_lossy(&ls[i].name), 200),
                    truncate_chars(&valid_utf8_message(&ls[i].value), 200),
                    truncate_chars(&metric, 200)
                )));
            }
            return false;
        }
        if blocked_enabled
            && cfg
                .blocked_label_names_for_label_value_bytes
                .contains(&String::from_utf8_lossy(&ls[i].name))
        {
            if res.add(
                REASON_LABEL_VALUE_BYTES_BLOCKED,
                total_samples_and_histograms,
            ) {
                res.first_err = Some(Box::new(BlockedLabelValueBytesError {
                    label_name: String::from_utf8_lossy(&ls[i].name).into_owned(),
                    series: series_string(ls),
                }));
            }
            return false;
        }
        if ls[i].value.len() as i64 > cfg.max_label_value_length {
            match cfg.label_value_length_over_limit_strategy {
                LabelValueLengthOverLimitStrategy::Error => {
                    if res.add(REASON_LABEL_VALUE_TOO_LONG, total_samples_and_histograms) {
                        res.first_err = Some(Box::new(LabelValueTooLongError {
                            label: PromLabel {
                                name: String::from_utf8_lossy(&ls[i].name).into_owned(),
                                value: String::from_utf8_lossy(&ls[i].value).into_owned(),
                            },
                            series: series_string(ls),
                            limit: cfg.max_label_value_length,
                        }));
                    }
                    return false;
                }
                strategy => {
                    let metric = saved_metric_name
                        .get_or_insert_with(|| pairs_metric_name(ls))
                        .clone();
                    let label_name = String::from_utf8_lossy(&ls[i].name).into_owned();
                    let label_value = ls[i].value.clone();
                    let label_value_str = String::from_utf8_lossy(&label_value);
                    if let Some(summaries) = summaries.as_deref_mut() {
                        summaries.measure(&metric, &label_name, &label_value_str);
                    }
                    ls[i].value = if strategy == LabelValueLengthOverLimitStrategy::Truncate {
                        bytes::Bytes::from(truncate_and_hash(
                            &label_value_str,
                            cfg.max_label_value_length,
                        ))
                    } else {
                        bytes::Bytes::from(hash_label_value(&label_value))
                    };
                    *labels_changed = true;
                }
            }
        }

        if let Some(last) = last_label_idx {
            if ls[last].name == ls[i].name {
                if res.add(REASON_DUPLICATE_LABEL_NAMES, total_samples_and_histograms) {
                    res.first_err = Some(validation_error(format!(
                        "received a series with duplicate label name, label: '{}' series: '{}' (err-mimir-duplicate-label-names)",
                        truncate_chars(&String::from_utf8_lossy(&ls[i].name), 200),
                        truncate_chars(&series_string(ls), 200)
                    )));
                }
                return false;
            }
        } else if ls[i].name.is_empty() {
            if res.add(REASON_DUPLICATE_LABEL_NAMES, total_samples_and_histograms) {
                res.first_err = Some(validation_error(format!(
                    "received a series with duplicate label name, label: '{}' series: '{}' (err-mimir-duplicate-label-names)",
                    "",
                    truncate_chars(&series_string(ls), 200)
                )));
            }
            return false;
        }
        last_label_idx = Some(i);
    }
    true
}

fn is_valid_label_value(value: &str) -> bool {
    std::str::from_utf8(value.as_bytes()).is_ok()
}

pub fn is_valid_label_value_bytes(value: &[u8]) -> bool {
    std::str::from_utf8(value).is_ok()
}

fn truncate_and_hash(value: &str, max_len: i64) -> String {
    let max_len = usize::try_from(max_len).unwrap_or(0);
    if max_len < LABEL_VALUE_HASH_LEN {
        return hash_label_value(value.as_bytes());
    }
    let prefix_len = max_len.saturating_sub(LABEL_VALUE_HASH_LEN);
    let mut out = value.as_bytes()[..prefix_len.min(value.len())].to_vec();
    out.extend_from_slice(hash_label_value(value.as_bytes()).as_bytes());
    String::from_utf8_lossy(&out).into_owned()
}

pub fn hash_label_value_into(dst: &mut [u8], src: &[u8]) -> usize {
    let encoded = hash_label_value(src);
    if dst.len() < encoded.len() {
        return 0;
    }
    dst[..encoded.len()].copy_from_slice(encoded.as_bytes());
    encoded.len()
}

pub fn hash_label_value(value: &[u8]) -> String {
    let digest = blake2b_256(value);
    let mut out = String::with_capacity(LABEL_VALUE_HASH_LEN);
    out.push_str("(hash:");
    for byte in digest {
        out.push_str(&format!("{byte:02x}"));
    }
    out.push(')');
    out
}

pub fn get_metric_and_ellipsis(ls: &[LabelAdapter]) -> (String, String) {
    let metric = from_label_adapters_to_string(ls);
    let ellipsis = if metric.chars().count() > 200 {
        "…".to_string()
    } else {
        String::new()
    };
    (metric, ellipsis)
}

pub fn valid_utf8_message(msg: impl AsRef<[u8]>) -> String {
    // Go's strings.ToValidUTF8, used by Mimir, replaces each maximal run of
    // invalid UTF-8 bytes with a single replacement character.
    let bytes = msg.as_ref();
    let mut out = String::with_capacity(bytes.len());
    let mut remaining = bytes;
    while !remaining.is_empty() {
        match std::str::from_utf8(remaining) {
            Ok(valid) => {
                out.push_str(valid);
                break;
            }
            Err(err) => {
                let valid_up_to = err.valid_up_to();
                out.push_str(&String::from_utf8_lossy(&remaining[..valid_up_to]));
                out.push('�');
                let skip = err.error_len().unwrap_or(0);
                let mut rest = &remaining[valid_up_to + skip..];
                while !rest.is_empty() {
                    match std::str::from_utf8(rest) {
                        Ok(valid) => {
                            out.push_str(valid);
                            rest = &[];
                        }
                        Err(err) => {
                            let valid_up_to = err.valid_up_to();
                            if valid_up_to > 0 {
                                out.push_str(&String::from_utf8_lossy(&rest[..valid_up_to]));
                                rest = &rest[valid_up_to..];
                                break;
                            }
                            let skip = err.error_len().unwrap_or(rest.len());
                            rest = &rest[skip..];
                            if skip == 0 {
                                break;
                            }
                        }
                    }
                }
                remaining = rest;
            }
        }
    }
    out
}

pub type ValidationCounterMap = BTreeMap<String, CounterVec>;
pub type UserGroupKey = (String, String);

#[derive(Debug, Clone)]
pub struct SampleValidationMetrics {
    pub reasons: ValidationCounterMap,
    user_groups: Arc<Mutex<BTreeMap<String, BTreeSet<UserGroupKey>>>>,
}

impl SampleValidationMetrics {
    pub fn update(&self, reasons: &BTreeMap<String, i64>, user_id: &str, group: &str) {
        for (reason, count) in reasons {
            if let Some(counter) = self.reasons.get(reason) {
                counter
                    .with_label_values(&[user_id, group])
                    .inc_by(*count as f64);
                self.user_groups
                    .lock()
                    .entry(reason.clone())
                    .or_default()
                    .insert((user_id.to_string(), group.to_string()));
            }
        }
    }

    pub fn delete_user_metrics(&self, user_id: &str) {
        let mut tracked = self.user_groups.lock();
        for (reason, groups) in tracked.iter_mut() {
            if let Some(counter) = self.reasons.get(reason) {
                for (_, group) in groups
                    .iter()
                    .filter(|(user, _)| user == user_id)
                    .cloned()
                    .collect::<Vec<_>>()
                {
                    counter.remove_label_values(&[user_id, &group]).ok();
                }
            }
            groups.retain(|(user, _)| user != user_id);
        }
    }

    pub fn delete_user_metrics_for_group(&self, user_id: &str, group: &str) {
        for counter in self.reasons.values() {
            counter.remove_label_values(&[user_id, group]).ok();
        }
        let mut tracked = self.user_groups.lock();
        for groups in tracked.values_mut() {
            groups.remove(&(user_id.to_string(), group.to_string()));
        }
    }
}

pub fn new_sample_validation_metrics(
    registry: &Registry,
) -> Result<SampleValidationMetrics, prometheus::Error> {
    let reasons = [
        REASON_MISSING_METRIC_NAME,
        REASON_INVALID_METRIC_NAME,
        REASON_MAX_LABEL_NAMES_PER_SERIES,
        REASON_MAX_LABEL_NAMES_PER_INFO_SERIES,
        REASON_INVALID_LABEL,
        REASON_INVALID_LABEL_VALUE,
        REASON_LABEL_NAME_TOO_LONG,
        REASON_LABEL_VALUE_TOO_LONG,
        REASON_LABEL_VALUE_BYTES_BLOCKED,
        REASON_MAX_NATIVE_HISTOGRAM_BUCKETS,
        REASON_INVALID_NATIVE_HISTOGRAM_SCHEMA,
        REASON_DUPLICATE_LABEL_NAMES,
        REASON_TOO_FAR_IN_FUTURE,
        REASON_TOO_FAR_IN_PAST,
        REASON_SAMPLE_TIMESTAMP_TOO_OLD,
        REASON_DUPLICATE_TIMESTAMP,
    ];
    let mut map = BTreeMap::new();
    for reason in reasons {
        let counter = discarded_samples_counter(registry, reason)?;
        map.insert(reason.to_string(), counter);
    }
    Ok(SampleValidationMetrics {
        reasons: map,
        user_groups: Arc::new(Mutex::new(BTreeMap::new())),
    })
}

#[derive(Debug, Clone)]
pub struct ExemplarValidationMetrics {
    pub labels_missing: CounterVec,
    pub timestamp_invalid: CounterVec,
    pub labels_too_long: CounterVec,
    pub labels_blank: CounterVec,
    pub too_old: CounterVec,
    pub too_far_in_future: CounterVec,
    pub too_many_exemplars: CounterVec,
}

impl ExemplarValidationMetrics {
    pub fn delete_user_metrics(&self, user_id: &str) {
        for counter in [
            &self.labels_missing,
            &self.timestamp_invalid,
            &self.labels_too_long,
            &self.labels_blank,
            &self.too_old,
            &self.too_far_in_future,
            &self.too_many_exemplars,
        ] {
            counter.remove_label_values(&[user_id]).ok();
        }
    }
}

pub fn new_exemplar_validation_metrics(
    registry: &Registry,
) -> Result<ExemplarValidationMetrics, prometheus::Error> {
    Ok(ExemplarValidationMetrics {
        labels_missing: discarded_exemplars_counter(registry, REASON_EXEMPLAR_LABELS_MISSING)?,
        timestamp_invalid: discarded_exemplars_counter(
            registry,
            REASON_EXEMPLAR_TIMESTAMP_INVALID,
        )?,
        labels_too_long: discarded_exemplars_counter(registry, REASON_EXEMPLAR_LABELS_TOO_LONG)?,
        labels_blank: discarded_exemplars_counter(registry, REASON_EXEMPLAR_LABELS_BLANK)?,
        too_old: discarded_exemplars_counter(registry, REASON_EXEMPLAR_TOO_OLD)?,
        too_far_in_future: discarded_exemplars_counter(
            registry,
            REASON_EXEMPLAR_TOO_FAR_IN_FUTURE,
        )?,
        too_many_exemplars: discarded_exemplars_counter(
            registry,
            REASON_TOO_MANY_EXEMPLARS_PER_SERIES_PER_REQUEST,
        )?,
    })
}

#[derive(Debug, Clone)]
pub struct MetadataValidationMetrics {
    pub missing_metric_name: CounterVec,
    pub metric_name_too_long: CounterVec,
    pub unit_too_long: CounterVec,
}

impl MetadataValidationMetrics {
    pub fn delete_user_metrics(&self, user_id: &str) {
        self.missing_metric_name
            .remove_label_values(&[user_id])
            .ok();
        self.metric_name_too_long
            .remove_label_values(&[user_id])
            .ok();
        self.unit_too_long.remove_label_values(&[user_id]).ok();
    }
}

pub fn new_metadata_validation_metrics(
    registry: &Registry,
) -> Result<MetadataValidationMetrics, prometheus::Error> {
    Ok(MetadataValidationMetrics {
        missing_metric_name: discarded_metadata_counter(registry, REASON_MISSING_METRIC_NAME)?,
        metric_name_too_long: discarded_metadata_counter(
            registry,
            REASON_METADATA_METRIC_NAME_TOO_LONG,
        )?,
        unit_too_long: discarded_metadata_counter(registry, REASON_METADATA_UNIT_TOO_LONG)?,
    })
}

pub fn clean_and_validate_metadata(
    metrics: &MetadataValidationMetrics,
    cfg: &MetadataValidationConfig,
    user_id: &str,
    metadata: &mut MetricMetadata,
) -> Option<Box<dyn Error + Send + Sync>> {
    if cfg.enforce_metadata_metric_name && metadata.metric_family_name.is_empty() {
        metrics
            .missing_metric_name
            .with_label_values(&[user_id])
            .inc();
        return Some(validation_error(METADATA_METRIC_NAME_MISSING_MSG_FORMAT));
    }

    let max_metadata_value_length = cfg.max_metadata_length;
    if metadata.help.len() as i64 > max_metadata_value_length {
        metadata.help = truncate_metadata_help(&metadata.help, max_metadata_value_length);
    }

    if metadata.metric_family_name.len() as i64 > max_metadata_value_length {
        metrics
            .metric_name_too_long
            .with_label_values(&[user_id])
            .inc();
        Some(validation_error(format!(
            "received a metric metadata whose metric name length exceeds the limit, metric name: '{}' (err-mimir-metric-name-too-long). To adjust the related per-tenant limit, configure -validation.max-metadata-length, or contact your service administrator.",
            truncate_chars(&metadata.metric_family_name, 200)
        )))
    } else if metadata.unit.len() as i64 > max_metadata_value_length {
        metrics.unit_too_long.with_label_values(&[user_id]).inc();
        Some(validation_error(format!(
            "received a metric metadata whose unit name length exceeds the limit, unit: '{}' metric name: '{}' (err-mimir-unit-too-long). To adjust the related per-tenant limit, configure -validation.max-metadata-length, or contact your service administrator.",
            truncate_chars(&metadata.unit, 200),
            truncate_chars(&metadata.metric_family_name, 200)
        )))
    } else {
        None
    }
}

fn truncate_metadata_help(help: &str, max_len: i64) -> String {
    if max_len <= 0 {
        return String::new();
    }
    let mut new_len = 0usize;
    for (idx, _) in help.char_indices() {
        if idx as i64 > max_len {
            break;
        }
        new_len = idx;
    }
    help[..new_len].to_string()
}

fn counter_vec(
    name: &str,
    help: &str,
    reason: &str,
    label_names: &[&str],
) -> Result<CounterVec, prometheus::Error> {
    let opts = Opts::new(name, help).const_label("reason", reason);
    CounterVec::new(opts, label_names)
}

fn register_counter(
    registry: &Registry,
    counter: CounterVec,
) -> Result<CounterVec, prometheus::Error> {
    registry.register(Box::new(counter.clone()))?;
    Ok(counter)
}

pub fn discarded_samples_counter(
    registry: &Registry,
    reason: &str,
) -> Result<CounterVec, prometheus::Error> {
    register_counter(
        registry,
        counter_vec(
            "cortex_discarded_samples_total",
            "The total number of samples that were discarded.",
            reason,
            &["user", "group"],
        )?,
    )
}

pub fn discarded_exemplars_counter(
    registry: &Registry,
    reason: &str,
) -> Result<CounterVec, prometheus::Error> {
    register_counter(
        registry,
        counter_vec(
            "cortex_discarded_exemplars_total",
            "The total number of exemplars that were discarded.",
            reason,
            &["user"],
        )?,
    )
}

pub fn discarded_metadata_counter(
    registry: &Registry,
    reason: &str,
) -> Result<CounterVec, prometheus::Error> {
    register_counter(
        registry,
        counter_vec(
            "cortex_discarded_metadata_total",
            "The total number of metadata that were discarded.",
            reason,
            &["user"],
        )?,
    )
}

// ---------------------------------------------------------------------------
// BLAKE2b-256 (unkeyed), used for label-value replacement/truncation.
// ---------------------------------------------------------------------------

const BLAKE2B_IV: [u64; 8] = [
    0x6a09e667f3bcc908,
    0xbb67ae8584caa73b,
    0x3c6ef372fe94f82b,
    0xa54ff53a5f1d36f1,
    0x510e527fade682d1,
    0x9b05688c2b3e6c1f,
    0x1f83d9abfb41bd6b,
    0x5be0cd19137e2179,
];

const BLAKE2B_SIGMA: [[usize; 16]; 12] = [
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
    [14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3],
    [11, 8, 12, 0, 5, 2, 15, 13, 10, 14, 3, 6, 7, 1, 9, 4],
    [7, 9, 3, 1, 13, 12, 11, 14, 2, 6, 5, 10, 4, 0, 15, 8],
    [9, 0, 5, 7, 2, 4, 10, 15, 14, 1, 11, 12, 6, 8, 3, 13],
    [2, 12, 6, 10, 0, 11, 8, 3, 4, 13, 7, 5, 15, 14, 1, 9],
    [12, 5, 1, 15, 14, 13, 4, 10, 0, 7, 6, 3, 9, 2, 8, 11],
    [13, 11, 7, 14, 12, 1, 3, 9, 5, 0, 15, 4, 8, 6, 2, 10],
    [6, 15, 14, 9, 11, 3, 0, 8, 12, 2, 13, 7, 1, 4, 10, 5],
    [10, 2, 8, 4, 7, 6, 1, 5, 15, 11, 9, 14, 3, 12, 13, 0],
    [0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15],
    [14, 10, 4, 8, 9, 15, 13, 6, 1, 12, 0, 2, 11, 7, 5, 3],
];

#[inline]
fn blake2b_g(v: &mut [u64; 16], a: usize, b: usize, c: usize, d: usize, x: u64, y: u64) {
    v[a] = v[a].wrapping_add(v[b]).wrapping_add(x);
    v[d] = (v[d] ^ v[a]).rotate_right(32);
    v[c] = v[c].wrapping_add(v[d]);
    v[b] = (v[b] ^ v[c]).rotate_right(24);
    v[a] = v[a].wrapping_add(v[b]).wrapping_add(y);
    v[d] = (v[d] ^ v[a]).rotate_right(16);
    v[c] = v[c].wrapping_add(v[d]);
    v[b] = (v[b] ^ v[c]).rotate_right(63);
}

fn blake2b_compress(state: &mut [u64; 8], block: &[u8; 128], offset: u128, last: bool) {
    let mut m = [0u64; 16];
    for (i, word) in m.iter_mut().enumerate() {
        let start = i * 8;
        *word = u64::from_le_bytes([
            block[start],
            block[start + 1],
            block[start + 2],
            block[start + 3],
            block[start + 4],
            block[start + 5],
            block[start + 6],
            block[start + 7],
        ]);
    }
    let mut v = [0u64; 16];
    v[..8].copy_from_slice(state);
    v[8..].copy_from_slice(&BLAKE2B_IV);
    v[12] ^= offset as u64;
    v[13] ^= (offset >> 64) as u64;
    if last {
        v[14] = !v[14];
    }
    for sigma in BLAKE2B_SIGMA {
        blake2b_g(&mut v, 0, 4, 8, 12, m[sigma[0]], m[sigma[1]]);
        blake2b_g(&mut v, 1, 5, 9, 13, m[sigma[2]], m[sigma[3]]);
        blake2b_g(&mut v, 2, 6, 10, 14, m[sigma[4]], m[sigma[5]]);
        blake2b_g(&mut v, 3, 7, 11, 15, m[sigma[6]], m[sigma[7]]);
        blake2b_g(&mut v, 0, 5, 10, 15, m[sigma[8]], m[sigma[9]]);
        blake2b_g(&mut v, 1, 6, 11, 12, m[sigma[10]], m[sigma[11]]);
        blake2b_g(&mut v, 2, 7, 8, 13, m[sigma[12]], m[sigma[13]]);
        blake2b_g(&mut v, 3, 4, 9, 14, m[sigma[14]], m[sigma[15]]);
    }
    for i in 0..8 {
        state[i] ^= v[i] ^ v[i + 8];
    }
}

pub fn blake2b_256(input: &[u8]) -> [u8; 32] {
    let mut state = BLAKE2B_IV;
    state[0] ^= 0x0101_0000 ^ 32;
    let mut offset = 0u128;
    let full_blocks = if input.len() > 128 {
        (input.len() - 1) / 128
    } else {
        0
    };
    for block in input.as_chunks::<128>().0.iter().take(full_blocks) {
        offset += 128;
        let mut block_array = [0u8; 128];
        block_array.copy_from_slice(block);
        blake2b_compress(&mut state, &block_array, offset, false);
    }
    let tail = &input[full_blocks * 128..];
    let mut last = [0u8; 128];
    last[..tail.len()].copy_from_slice(tail);
    offset += tail.len() as u128;
    blake2b_compress(&mut state, &last, offset, true);

    let mut out = [0u8; 32];
    for (i, chunk) in out.as_chunks_mut::<8>().0.iter_mut().enumerate() {
        chunk.copy_from_slice(&state[i].to_le_bytes());
    }
    out
}

#[allow(dead_code)]
fn assert_default_limits_used(_: &LimitsConfig) {}

#[cfg(test)]
mod pair_tests {
    #[test]
    fn legacy_char_table_matches_legacy_scheme() {
        for b in 0..=255u8 {
            let candidates: Vec<Vec<u8>> = vec![
                vec![b],
                vec![b'a', b],
                vec![b, b'a'],
                vec![b'a', b, b'z'],
                vec![b'_', b'0', b],
            ];
            for name in candidates {
                let (label, metric) = match std::str::from_utf8(&name) {
                    Ok(s) => (
                        ValidationScheme::Legacy.is_valid_label_name(s),
                        ValidationScheme::Legacy.is_valid_metric_name(s),
                    ),
                    Err(_) => (false, false),
                };
                assert_eq!(legacy_label_name_bytes_valid(&name), label, "label {name:?}");
                assert_eq!(legacy_metric_name_bytes_valid(&name), metric, "metric {name:?}");
            }
        }
        assert!(!legacy_label_name_bytes_valid(b""));
        assert!(!legacy_metric_name_bytes_valid(b""));
    }

    use super::*;
    use bytes::Bytes;

    fn pairs(ls: &[(&str, &str)]) -> Vec<cortexpb::LabelPair> {
        ls.iter().map(|(n, v)| cortexpb::LabelPair::from_strs(n, v)).collect()
    }

    fn adapters(ls: &[(&str, &str)]) -> Vec<LabelAdapter> {
        ls.iter()
            .map(|(n, v)| LabelAdapter { name: n.to_string(), value: v.to_string() })
            .collect()
    }

    fn cfg(strategy: LabelValueLengthOverLimitStrategy, scheme: NameValidationScheme) -> LabelValidationConfig {
        LabelValidationConfig {
            max_label_names_per_series: 4,
            max_label_names_per_info_series: 6,
            max_label_name_length: 10,
            max_label_value_length: 20,
            label_value_length_over_limit_strategy: strategy,
            name_validation_scheme: scheme,
            blocked_label_names_for_label_value_bytes: new_blocked_label_names(&["blocked".to_string()]),
        }
    }

    fn run_both(c: &LabelValidationConfig, ls: &[(&str, &str)], skip: bool) {
        let mut r1 = ValidationResult::default();
        let mut a = adapters(ls);
        let mut s1 = LabelValueTooLongSummaries::default();
        let ok1 = validate_labels(&mut r1, c, &mut a, skip, false, Some(&mut s1), 3);
        let mut r2 = ValidationResult::default();
        let mut p = pairs(ls);
        let mut s2 = LabelValueTooLongSummaries::default();
        let ok2 = validate_label_pairs(&mut r2, c, &mut p, skip, false, Some(&mut s2), 3);
        assert_eq!(ok1, ok2, "{ls:?}");
        assert_eq!(r1.discarded_samples_by_reason, r2.discarded_samples_by_reason, "{ls:?}");
        assert_eq!(r1.rejected_samples, r2.rejected_samples);
        assert_eq!(
            r1.first_err.as_ref().map(ToString::to_string),
            r2.first_err.as_ref().map(ToString::to_string),
            "{ls:?}"
        );
        assert_eq!(s1, s2);
        if ok1 {
            let got: Vec<(String, String)> = p
                .iter()
                .map(|l| {
                    (
                        String::from_utf8_lossy(&l.name).into_owned(),
                        String::from_utf8_lossy(&l.value).into_owned(),
                    )
                })
                .collect();
            let want: Vec<(String, String)> =
                a.iter().map(|l| (l.name.clone(), l.value.clone())).collect();
            assert_eq!(got, want, "{ls:?}");
        }
    }

    #[test]
    fn label_pairs_match_label_adapters() {
        let long = "x".repeat(50);
        let cases: Vec<Vec<(&str, &str)>> = vec![
            vec![("__name__", "up"), ("job", "a")],
            vec![("job", "a")],
            vec![("__name__", "1bad")],
            vec![("__name__", "up"), ("1bad", "a")],
            vec![("__name__", "up"), ("job", "a"), ("job", "b")],
            vec![("__name__", "up"), ("verylonglabelname", "a")],
            vec![("__name__", "up"), ("job", long.as_str())],
            vec![("__name__", "up"), ("blocked", "a")],
            vec![("__name__", "up"), ("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")],
            vec![("__name__", "x_info"), ("a", "1"), ("b", "2"), ("c", "3"), ("d", "4")],
            vec![("__name__", "up"), ("job", "héllo")],
            vec![("__name__", "up"), ("a.b", "1")],
        ];
        for strategy in [
            LabelValueLengthOverLimitStrategy::Error,
            LabelValueLengthOverLimitStrategy::Truncate,
            LabelValueLengthOverLimitStrategy::Drop,
        ] {
            for scheme in [NameValidationScheme::Legacy, NameValidationScheme::Utf8] {
                let c = cfg(strategy, scheme);
                for case in &cases {
                    run_both(&c, case, false);
                    run_both(&c, case, true);
                }
            }
        }
    }

    #[test]
    fn label_pairs_reject_invalid_utf8_value() {
        let c = cfg(LabelValueLengthOverLimitStrategy::Error, NameValidationScheme::Legacy);
        let mut ls = pairs(&[("__name__", "up")]);
        ls.push(cortexpb::LabelPair { name: Bytes::from_static(b"job"), value: Bytes::from_static(b"\xff\xfe") });
        let mut res = ValidationResult::default();
        assert!(!validate_label_pairs(&mut res, &c, &mut ls, false, false, None, 1));
        assert!(res.first_err.unwrap().to_string().contains("err-mimir-label-value-invalid"));
        assert!(res.discarded_samples_by_reason.contains_key(REASON_INVALID_LABEL_VALUE));
        let mut res = ValidationResult::default();
        assert!(validate_label_pairs(&mut res, &c, &mut ls, true, false, None, 1));
    }

    #[test]
    fn truncate_and_drop_rewrite_values_in_place() {
        let long = "y".repeat(300);
        for strategy in [LabelValueLengthOverLimitStrategy::Truncate, LabelValueLengthOverLimitStrategy::Drop] {
            let mut c = cfg(strategy, NameValidationScheme::Legacy);
            c.max_label_value_length = 100;
            let mut ls = pairs(&[("__name__", "up"), ("job", long.as_str())]);
            let mut res = ValidationResult::default();
            assert!(validate_label_pairs(&mut res, &c, &mut ls, false, false, None, 1));
            assert!(ls[1].value.len() <= 100 && ls[1].value.ends_with(b")"));
        }
    }

    #[test]
    fn sample_pairs_match_sample_adapters() {
        let c = SampleValidationConfig {
            creation_grace_period: ModelDuration::ZERO,
            ..Default::default()
        };
        let sample = Sample { timestamp_ms: 10_000, value: 1.0 };
        let mut r1 = ValidationResult::default();
        let mut r2 = ValidationResult::default();
        let ok1 = validate_sample(&mut r1, 0, &c, &adapters(&[("__name__", "m")]), &sample);
        let ok2 = validate_sample_pairs(&mut r2, 0, &c, &pairs(&[("__name__", "m")]), &sample);
        assert!(!ok1 && !ok2);
        assert_eq!(r1.first_err.unwrap().to_string(), r2.first_err.unwrap().to_string());
    }
}
