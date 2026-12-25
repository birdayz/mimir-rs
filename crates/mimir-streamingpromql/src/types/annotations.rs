//! Ported from github.com/prometheus/prometheus/util/annotations/annotations.go
//! and github.com/grafana/mimir/pkg/streamingpromql/types/annotations.go.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use mimir_common::logging::go_format_float_v;
use mimir_promql::posrange::PositionRange;

#[derive(Clone, Debug)]
pub enum AnnotationKind {
    Warning,
    Info,
}

#[derive(Clone)]
pub struct Annotation {
    pub kind: AnnotationKind,
    pub message: String,
    pub pos: PositionRange,
    pub query: Option<String>,
    detail: Arc<dyn AnnotationDetail>,
}

impl std::fmt::Debug for Annotation {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Annotation")
            .field("kind", &self.kind)
            .field("message", &self.message)
            .field("pos", &self.pos)
            .field("query", &self.query)
            .finish()
    }
}

pub trait AnnotationDetail: Send + Sync {
    fn render(&self, base: &str, query: &str, pos: PositionRange) -> String;
    fn merge(&self, previous: &Annotation) -> Option<Annotation>;
    fn key(&self, base: &str) -> String;
    fn clone_box(&self) -> Box<dyn AnnotationDetail>;
    fn as_any(&self) -> &dyn std::any::Any;
}

impl Annotation {
    pub fn new(
        kind: AnnotationKind,
        message: impl Into<String>,
        pos: PositionRange,
        detail: Box<dyn AnnotationDetail>,
    ) -> Self {
        Self {
            kind,
            message: message.into(),
            pos,
            query: None,
            detail: Arc::from(detail),
        }
    }

    pub fn simple(kind: AnnotationKind, message: impl Into<String>, pos: PositionRange) -> Self {
        Self {
            kind,
            message: message.into(),
            pos,
            query: None,
            detail: Arc::new(SimpleDetail),
        }
    }

    /// An annotation whose text is already rendered (e.g. decoded from a cache entry or a
    /// remote response); rendering it again never appends a position.
    pub fn rendered(kind: AnnotationKind, text: impl Into<String>) -> Self {
        Self {
            kind,
            message: text.into(),
            pos: PositionRange::default(),
            query: None,
            detail: Arc::new(RenderedDetail),
        }
    }

    pub fn set_query(&mut self, query: &str) {
        if self.query.is_none() {
            self.query = Some(query.to_string());
        }
    }

    pub fn render(&self) -> String {
        let query = self.query.as_deref().unwrap_or("");
        self.detail.render(&self.message, query, self.pos)
    }

    fn key(&self) -> String {
        self.detail.key(&self.message)
    }
}

#[derive(Clone)]
struct SimpleDetail;

impl AnnotationDetail for SimpleDetail {
    fn render(&self, base: &str, query: &str, pos: PositionRange) -> String {
        if query.is_empty() {
            base.to_string()
        } else {
            format!("{base} ({})", pos.start_pos_input(query, 0))
        }
    }

    fn merge(&self, _previous: &Annotation) -> Option<Annotation> {
        None
    }

    fn key(&self, base: &str) -> String {
        base.to_string()
    }

    fn clone_box(&self) -> Box<dyn AnnotationDetail> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[derive(Clone)]
struct RenderedDetail;

impl AnnotationDetail for RenderedDetail {
    fn render(&self, base: &str, _query: &str, _pos: PositionRange) -> String {
        base.to_string()
    }

    fn merge(&self, _previous: &Annotation) -> Option<Annotation> {
        None
    }

    fn key(&self, base: &str) -> String {
        base.to_string()
    }

    fn clone_box(&self) -> Box<dyn AnnotationDetail> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

#[derive(Clone, Default)]
pub struct Annotations {
    entries: BTreeMap<String, Annotation>,
}

impl std::fmt::Debug for Annotations {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map().entries(self.entries.iter()).finish()
    }
}

impl Annotations {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, annotation: Annotation) {
        let key = annotation.key();
        if let Some(previous) = self.entries.get(&key) {
            if let Some(merged) = annotation.detail.merge(previous) {
                self.entries.insert(key, merged);
                return;
            }
        }
        self.entries.insert(key, annotation);
    }

    pub fn merge(&mut self, other: &Annotations) {
        for annotation in other.entries.values() {
            self.add(annotation.clone());
        }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn as_strings(
        &self,
        query: &str,
        max_warnings: usize,
        max_infos: usize,
    ) -> (Vec<String>, Vec<String>) {
        let mut warnings = Vec::new();
        let mut infos = Vec::new();
        let mut skipped_warnings = 0;
        let mut skipped_infos = 0;
        for annotation in self.entries.values() {
            let mut annotation = annotation.clone();
            annotation.set_query(query);
            let text = annotation.render();
            match annotation.kind {
                AnnotationKind::Warning => {
                    if max_warnings == 0 || warnings.len() < max_warnings {
                        warnings.push(text);
                    } else {
                        skipped_warnings += 1;
                    }
                }
                AnnotationKind::Info => {
                    if max_infos == 0 || infos.len() < max_infos {
                        infos.push(text);
                    } else {
                        skipped_infos += 1;
                    }
                }
            }
        }
        if skipped_warnings > 0 {
            warnings.push(format!(
                "{skipped_warnings} more warning annotations omitted"
            ));
        }
        if skipped_infos > 0 {
            infos.push(format!("{skipped_infos} more info annotations omitted"));
        }
        (warnings, infos)
    }

    pub fn count_warnings_and_info(&self) -> (usize, usize) {
        self.entries
            .values()
            .fold((0, 0), |(warnings, infos), a| match a.kind {
                AnnotationKind::Warning => (warnings + 1, infos),
                AnnotationKind::Info => (warnings, infos + 1),
            })
    }
}

pub const INVALID_INTEGRAL_STRATEGY: &str =
    "PromQL warning: strategy should be 0, 1, or 2 (default), using 2";
pub const INVALID_RATIO: &str = "PromQL warning: ratio value should be between -1 and 1";
pub const INVALID_QUANTILE: &str = "PromQL warning: quantile value should be between 0 and 1";
pub const BAD_BUCKET_LABEL: &str =
    "PromQL warning: bucket label \"le\" is missing or has a malformed value";
pub const MIXED_FLOATS_HISTOGRAMS: &str =
    "PromQL warning: encountered a mix of histograms and floats for";
pub const MIXED_CLASSIC_NATIVE_HISTOGRAMS: &str =
    "PromQL warning: vector contains a mix of classic and native histograms";
pub const NATIVE_HISTOGRAM_NOT_COUNTER: &str =
    "PromQL warning: this native histogram metric is not a counter:";
pub const NATIVE_HISTOGRAM_NOT_GAUGE: &str =
    "PromQL warning: this native histogram metric is not a gauge:";
pub const MIXED_EXPONENTIAL_CUSTOM_HISTOGRAMS: &str = "PromQL warning: vector contains a mix of histograms with exponential and custom buckets schemas";
pub const INCOMPATIBLE_BUCKET_LAYOUT_IN_BIN_OP: &str =
    "PromQL warning: incompatible bucket layout encountered for binary operator";
pub const SORT_IN_RANGE_QUERY: &str = "PromQL warning: sort is ineffective for range queries since results are always ordered by labels";
pub const POSSIBLE_NON_COUNTER: &str =
    "PromQL info: metric might not be a counter, name does not end in _total/_sum/_count/_bucket:";
pub const POSSIBLE_NON_COUNTER_LABEL: &str =
    "PromQL info: metric might not be a counter, __type__ label is not set to";
pub const HISTOGRAM_QUANTILE_FORCED_MONOTONICITY: &str = "PromQL info: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile)";
pub const INCOMPATIBLE_TYPES_IN_BIN_OP: &str =
    "PromQL info: incompatible sample types encountered for binary operator";
pub const HISTOGRAM_IGNORED_IN_AGGREGATION: &str = "PromQL info: ignored histogram in";
pub const HISTOGRAM_IGNORED_IN_MIXED_RANGE: &str = "PromQL info: ignored histograms in a range containing both floats and histograms for metric name";
pub const NATIVE_HISTOGRAM_QUANTILE_NAN_RESULT: &str =
    "PromQL info: input to histogram_quantile has NaN observations, result is NaN";
pub const NATIVE_HISTOGRAM_QUANTILE_NAN_SKEW: &str =
    "PromQL info: input to histogram_quantile has NaN observations, result is skewed higher";
pub const NATIVE_HISTOGRAM_FRACTION_NANS: &str = "PromQL info: input to histogram_fraction has NaN observations, which are excluded from all fractions";
pub const HISTOGRAM_COUNTER_RESET_COLLISION: &str =
    "PromQL warning: conflicting counter resets during histogram";
pub const MISMATCHED_CUSTOM_BUCKETS_HISTOGRAMS: &str =
    "PromQL info: mismatched custom buckets were reconciled during";
pub const START_TIME_OVERLAP: &str =
    "PromQL warning: sample has start time that overlaps with previous sample timestamp";

fn with_position(base: String, pos: PositionRange, kind: AnnotationKind) -> Annotation {
    Annotation::simple(kind, base, pos)
}

macro_rules! simple_annotation {
    ($name:ident, $kind:expr, $base:expr) => {
        pub fn $name(pos: PositionRange) -> Annotation {
            with_position($base.to_string(), pos, $kind)
        }
    };
    ($name:ident, $kind:expr, $base:expr, $($arg:ident : $ty:ty),+ $(,)?) => {
        pub fn $name($($arg: $ty),+, pos: PositionRange) -> Annotation {
            let mut msg = $base.to_string();
            $(msg.push_str(&format!(" {}", $arg));)+
            with_position(msg, pos, $kind)
        }
    };
}

simple_annotation!(
    new_sort_in_range_query_warning,
    AnnotationKind::Warning,
    SORT_IN_RANGE_QUERY
);
simple_annotation!(
    new_mixed_floats_histograms_agg_warning,
    AnnotationKind::Warning,
    format!("{MIXED_FLOATS_HISTOGRAMS} aggregation")
);
pub fn new_mixed_floats_histograms_warning(metric_name: &str, pos: PositionRange) -> Annotation {
    with_position(
        format!("{MIXED_FLOATS_HISTOGRAMS} metric name {metric_name:?}"),
        pos,
        AnnotationKind::Warning,
    )
}

pub fn new_native_histogram_not_counter_warning(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    with_position(
        format!("{NATIVE_HISTOGRAM_NOT_COUNTER} {metric_name:?}"),
        pos,
        AnnotationKind::Warning,
    )
}

pub fn new_native_histogram_not_gauge_warning(metric_name: &str, pos: PositionRange) -> Annotation {
    with_position(
        format!("{NATIVE_HISTOGRAM_NOT_GAUGE} {metric_name:?}"),
        pos,
        AnnotationKind::Warning,
    )
}

pub fn new_mixed_exponential_custom_histograms_warning(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    with_position(
        format!("{MIXED_EXPONENTIAL_CUSTOM_HISTOGRAMS} for metric name {metric_name:?}"),
        pos,
        AnnotationKind::Warning,
    )
}

pub fn new_histogram_ignored_in_aggregation_info(
    aggregation: &str,
    pos: PositionRange,
) -> Annotation {
    with_position(
        format!("{HISTOGRAM_IGNORED_IN_AGGREGATION} {aggregation} aggregation"),
        pos,
        AnnotationKind::Info,
    )
}

pub fn new_histogram_ignored_in_mixed_range_info(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    with_position(
        format!("{HISTOGRAM_IGNORED_IN_MIXED_RANGE} {metric_name:?}"),
        pos,
        AnnotationKind::Info,
    )
}

pub fn new_invalid_quantile_warning(q: f64, pos: PositionRange) -> Annotation {
    with_position(
        format!("{INVALID_QUANTILE}, got {}", go_format_float_v(q)),
        pos,
        AnnotationKind::Warning,
    )
}

pub fn new_invalid_ratio_warning(q: f64, to: f64, pos: PositionRange) -> Annotation {
    with_position(
        format!(
            "{INVALID_RATIO}, got {}, capping to {}",
            go_format_float_v(q),
            go_format_float_v(to)
        ),
        pos,
        AnnotationKind::Warning,
    )
}

pub fn new_incompatible_bucket_layout_in_bin_op_warning(
    operator: &str,
    pos: PositionRange,
) -> Annotation {
    with_position(
        format!("{INCOMPATIBLE_BUCKET_LAYOUT_IN_BIN_OP} {operator}"),
        pos,
        AnnotationKind::Warning,
    )
}

pub fn new_native_histogram_quantile_nan_result_info(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    with_position(
        maybe_add_metric_name(NATIVE_HISTOGRAM_QUANTILE_NAN_RESULT, metric_name),
        pos,
        AnnotationKind::Info,
    )
}

pub fn new_native_histogram_quantile_nan_skew_info(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    with_position(
        maybe_add_metric_name(NATIVE_HISTOGRAM_QUANTILE_NAN_SKEW, metric_name),
        pos,
        AnnotationKind::Info,
    )
}

pub fn new_native_histogram_fraction_nans_info(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    with_position(
        maybe_add_metric_name(NATIVE_HISTOGRAM_FRACTION_NANS, metric_name),
        pos,
        AnnotationKind::Info,
    )
}

pub fn new_possible_non_counter_info(metric_name: &str, pos: PositionRange) -> Annotation {
    with_position(
        format!("{POSSIBLE_NON_COUNTER} {metric_name:?}"),
        pos,
        AnnotationKind::Info,
    )
}

pub fn new_invalid_integral_strategy_warning(strategy: f64, pos: PositionRange) -> Annotation {
    with_position(
        format!(
            "{INVALID_INTEGRAL_STRATEGY}, got {}",
            go_format_float_v(strategy)
        ),
        pos,
        AnnotationKind::Warning,
    )
}

fn maybe_add_metric_name(base: &str, metric_name: &str) -> String {
    if metric_name.is_empty() {
        base.to_string()
    } else {
        format!("{base} for metric name {metric_name:?}")
    }
}

pub fn new_bad_bucket_label_warning(
    metric_name: &str,
    label: &str,
    pos: PositionRange,
) -> Annotation {
    let base = format!(
        "PromQL warning: bucket label \"le\" is missing or has a malformed value of {label:?}"
    );
    let message = if metric_name.is_empty() {
        base
    } else {
        format!("{base} for metric name {metric_name:?}")
    };
    with_position(message, pos, AnnotationKind::Warning)
}

pub fn new_mixed_classic_native_histograms_warning(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    let mut message = MIXED_CLASSIC_NATIVE_HISTOGRAMS.to_string();
    if !metric_name.is_empty() {
        message.push_str(&format!(" for metric name {metric_name:?}"));
    }
    with_position(message, pos, AnnotationKind::Warning)
}

pub fn new_possible_non_counter_label_info(
    metric_name: &str,
    type_label: &str,
    pos: PositionRange,
) -> Annotation {
    with_position(
        format!("{POSSIBLE_NON_COUNTER_LABEL} {type_label:?} or \"histogram\": {metric_name:?}"),
        pos,
        AnnotationKind::Info,
    )
}

pub fn new_incompatible_types_in_bin_op_info(
    lhs_type: &str,
    operator: &str,
    rhs_type: &str,
    pos: PositionRange,
) -> Annotation {
    with_position(
        format!("{INCOMPATIBLE_TYPES_IN_BIN_OP} {operator:?}: {lhs_type} {operator} {rhs_type}"),
        pos,
        AnnotationKind::Info,
    )
}

pub fn new_histogram_counter_reset_collision_warning(
    pos: PositionRange,
    operation: HistogramOperation,
) -> Annotation {
    with_position(
        format!("{HISTOGRAM_COUNTER_RESET_COLLISION} {}", operation.as_str()),
        pos,
        AnnotationKind::Warning,
    )
}

pub fn new_mismatched_custom_buckets_histograms_info(
    pos: PositionRange,
    operation: HistogramOperation,
) -> Annotation {
    with_position(
        format!(
            "{MISMATCHED_CUSTOM_BUCKETS_HISTOGRAMS} {}",
            operation.as_str()
        ),
        pos,
        AnnotationKind::Info,
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistogramOperation {
    Addition,
    Subtraction,
    Aggregation,
    Unknown,
}

impl HistogramOperation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Addition => "addition",
            Self::Subtraction => "subtraction",
            Self::Aggregation => "aggregation",
            Self::Unknown => "unknown operation",
        }
    }
}

impl fmt::Display for HistogramOperation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Clone)]
struct HistogramQuantileDetail {
    err: String,
    min_ts: i64,
    max_ts: i64,
    min_bucket: f64,
    max_bucket: f64,
    max_diff: f64,
    count: i64,
}

impl HistogramQuantileDetail {
    fn with_merged(&self, other: &HistogramQuantileDetail) -> Self {
        Self {
            err: self.err.clone(),
            min_ts: self.min_ts.min(other.min_ts),
            max_ts: self.max_ts.max(other.max_ts),
            min_bucket: self.min_bucket.min(other.min_bucket),
            max_bucket: self.max_bucket.max(other.max_bucket),
            max_diff: self.max_diff.max(other.max_diff),
            count: self.count + other.count,
        }
    }
}

impl AnnotationDetail for HistogramQuantileDetail {
    fn render(&self, base: &str, query: &str, pos: PositionRange) -> String {
        if query.is_empty() {
            return base.to_string();
        }
        if self.min_ts == 0
            && self.max_ts == 0
            && self.min_bucket == 0.0
            && self.max_bucket == 0.0
            && self.max_diff == 0.0
        {
            return format!("{base} ({})", pos.start_pos_input(query, 0));
        }
        let start = format_unix_seconds(self.min_ts);
        let end = format_unix_seconds(self.max_ts);
        format!(
            "{base}, from buckets {} to {}, with a max diff of {:.2}, over {} samples from {} to {} ({})",
            go_format_float_v(self.min_bucket),
            go_format_float_v(self.max_bucket),
            self.max_diff,
            self.count + 1,
            start,
            end,
            pos.start_pos_input(query, 0)
        )
    }

    fn merge(&self, previous: &Annotation) -> Option<Annotation> {
        let other = previous.detail.clone_box();
        if let Some(other) = other.as_any().downcast_ref::<HistogramQuantileDetail>() {
            if self.err == other.err {
                return Some(Annotation {
                    kind: AnnotationKind::Info,
                    message: self.err.clone(),
                    pos: previous.pos,
                    query: previous.query.clone(),
                    detail: Arc::new(self.with_merged(other)),
                });
            }
        }
        None
    }

    fn key(&self, _base: &str) -> String {
        self.err.clone()
    }

    fn clone_box(&self) -> Box<dyn AnnotationDetail> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

pub fn new_histogram_quantile_forced_monotonicity_info(
    metric_name: &str,
    pos: PositionRange,
    ts: i64,
    min_bucket: f64,
    max_bucket: f64,
    max_diff: f64,
) -> Annotation {
    let base = if metric_name.is_empty() {
        HISTOGRAM_QUANTILE_FORCED_MONOTONICITY.to_string()
    } else {
        format!("{HISTOGRAM_QUANTILE_FORCED_MONOTONICITY} for metric name {metric_name:?}")
    };
    let detail = HistogramQuantileDetail {
        err: base.clone(),
        min_ts: ts,
        max_ts: ts,
        min_bucket,
        max_bucket,
        max_diff,
        count: 0,
    };
    Annotation::new(AnnotationKind::Info, base, pos, Box::new(detail))
}

#[derive(Clone)]
struct StartTimeOverlapDetail {
    err: String,
    metric_name: String,
    count: u64,
}

impl AnnotationDetail for StartTimeOverlapDetail {
    fn render(&self, _base: &str, query: &str, pos: PositionRange) -> String {
        if query.is_empty() {
            format!("{} for metric {:?}", self.err, self.metric_name)
        } else if self.count > 1 {
            format!(
                "{} for metric {:?} ({} occurrences) ({})",
                self.err,
                self.metric_name,
                self.count,
                pos.start_pos_input(query, 0)
            )
        } else {
            format!(
                "{} for metric {:?} ({})",
                self.err,
                self.metric_name,
                pos.start_pos_input(query, 0)
            )
        }
    }

    fn merge(&self, previous: &Annotation) -> Option<Annotation> {
        if previous.message != self.err {
            return None;
        }
        Some(Annotation {
            kind: AnnotationKind::Warning,
            message: self.err.clone(),
            pos: previous.pos,
            query: previous.query.clone(),
            detail: Arc::new(StartTimeOverlapDetail {
                err: self.err.clone(),
                metric_name: self.metric_name.clone(),
                count: self.count + previous_start_count(previous),
            }),
        })
    }

    fn key(&self, _base: &str) -> String {
        format!("{} for metric {:?}", self.err, self.metric_name)
    }

    fn clone_box(&self) -> Box<dyn AnnotationDetail> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

fn previous_start_count(_previous: &Annotation) -> u64 {
    0
}

pub fn new_start_time_overlap_warning(metric_name: &str, pos: PositionRange) -> Annotation {
    let detail = StartTimeOverlapDetail {
        err: START_TIME_OVERLAP.to_string(),
        metric_name: metric_name.to_string(),
        count: 1,
    };
    Annotation::new(
        AnnotationKind::Warning,
        format!("{START_TIME_OVERLAP} for metric {metric_name:?}"),
        pos,
        Box::new(detail),
    )
}

fn format_unix_seconds(ts_ms: i64) -> String {
    let secs = ts_ms.div_euclid(1000);
    let days = secs.div_euclid(86_400);
    let time = secs.rem_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        time / 3600,
        (time % 3600) / 60,
        time % 60
    )
}

fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - yoe * 365 - yoe / 4 + yoe / 100;
    let mut month = (5 * doy + 2) / 153;
    let day = doy - (153 * month + 2) / 5 + 1;
    if month < 10 {
        month += 3;
    } else {
        month -= 9;
        year += 1;
    }
    (year, month as u32, day as u32)
}

pub type Error = crate::types::operator::Error;
