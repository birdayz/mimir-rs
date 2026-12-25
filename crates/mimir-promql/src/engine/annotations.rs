//! Ported from github.com/prometheus/prometheus/util/annotations/annotations.go
//!
//! PromQL annotations are deduplicated by their raw error string, matching the
//! Go map keyed by err.Error(). Warning/info classification and position
//! rendering follow upstream so test-suite expectations stay byte-identical.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use mimir_common::go_float;
use mimir_common::logging::go_format_float_v;

use crate::posrange::PositionRange;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AnnotationKind {
    Warning,
    Info,
}

#[derive(Clone, Debug, PartialEq)]
pub enum Annotation {
    Generic {
        kind: AnnotationKind,
        message: String,
        pos: PositionRange,
    },
    HistogramQuantileForcedMonotonicity {
        message: String,
        pos: PositionRange,
        min_ts: i64,
        max_ts: i64,
        min_bucket: f64,
        max_bucket: f64,
        max_diff: f64,
        count: u64,
    },
    StartTimeOverlap {
        message: String,
        pos: PositionRange,
        metric_name: String,
        count: u64,
    },
}

fn merge_opt(a: &mut f64, b: f64, pick_min: bool) {
    if pick_min {
        if b < *a {
            *a = b;
        }
    } else if b > *a {
        *a = b;
    }
}

impl Annotation {
    fn raw_message(&self) -> String {
        match self {
            Self::Generic { message, .. } => message.clone(),
            Self::HistogramQuantileForcedMonotonicity { message, .. }
            | Self::StartTimeOverlap { message, .. } => message.clone(),
        }
    }

    fn set_query(&mut self, query: &str) {
        match self {
            Self::Generic { pos, .. } => {
                let _ = (pos, query);
            }
            Self::HistogramQuantileForcedMonotonicity {
                pos,
                min_ts,
                max_ts,
                min_bucket,
                max_bucket,
                max_diff,
                count,
                ..
            } => {
                let _ = (
                    pos, min_ts, max_ts, min_bucket, max_bucket, max_diff, count, query,
                );
            }
            Self::StartTimeOverlap { .. } => {}
        }
    }

    pub fn kind(&self) -> AnnotationKind {
        match self {
            Self::Generic { kind, .. } => *kind,
            Self::HistogramQuantileForcedMonotonicity { .. } => AnnotationKind::Info,
            Self::StartTimeOverlap { .. } => AnnotationKind::Warning,
        }
    }

    pub fn pos(&self) -> PositionRange {
        match self {
            Self::Generic { pos, .. }
            | Self::HistogramQuantileForcedMonotonicity { pos, .. }
            | Self::StartTimeOverlap { pos, .. } => *pos,
        }
    }

    pub fn error_string(&self) -> String {
        self.raw_message()
    }

    fn render(&self, query: &str) -> String {
        let pos_text = self.pos().start_pos_input(query, 0);
        match self {
            Self::Generic { message, .. } => {
                if query.is_empty() {
                    message.clone()
                } else {
                    format!("{message} ({pos_text})")
                }
            }
            Self::HistogramQuantileForcedMonotonicity {
                message,
                min_ts,
                max_ts,
                min_bucket,
                max_bucket,
                max_diff,
                count,
                ..
            } => {
                if query.is_empty() {
                    return message.clone();
                }
                if *min_ts == 0
                    && *max_ts == 0
                    && *min_bucket == 0.0
                    && *max_bucket == 0.0
                    && *max_diff == 0.0
                {
                    return format!("{message} ({pos_text})");
                }
                let start = crate::engine::functions::format_rfc3339(*min_ts);
                let end = crate::engine::functions::format_rfc3339(*max_ts);
                format!(
                    "{message}, from buckets {} to {}, with a max diff of {}, over {} samples from {} to {} ({pos_text})",
                    go_format_float_v(*min_bucket),
                    go_format_float_v(*max_bucket),
                    go_float::general(*max_diff, 2),
                    count + 1,
                    start,
                    end
                )
            }
            Self::StartTimeOverlap {
                message,
                metric_name,
                count,
                ..
            } => {
                if query.is_empty() {
                    return format!("{message} for metric {metric_name:?}");
                }
                if *count > 1 {
                    format!(
                        "{message} for metric {metric_name:?} ({count} occurrences) ({pos_text})"
                    )
                } else {
                    format!("{message} for metric {metric_name:?} ({pos_text})")
                }
            }
        }
    }

    fn merge(&mut self, other: &Annotation) {
        // Go's annoErr.Merge returns the receiver: the newer annotation replaces the older one.
        if matches!(
            (&*self, other),
            (Self::Generic { .. }, Self::Generic { .. })
        ) {
            *self = other.clone();
            return;
        }
        match (self, other) {
            (
                Self::HistogramQuantileForcedMonotonicity {
                    message: lm,
                    min_ts: lmin_ts,
                    max_ts: lmax_ts,
                    min_bucket: lmin_bucket,
                    max_bucket: lmax_bucket,
                    max_diff: lmax_diff,
                    count: lcount,
                    ..
                },
                Self::HistogramQuantileForcedMonotonicity {
                    message: rm,
                    min_ts: rmin_ts,
                    max_ts: rmax_ts,
                    min_bucket: rmin_bucket,
                    max_bucket: rmax_bucket,
                    max_diff: rmax_diff,
                    count: rcount,
                    ..
                },
            ) if lm == rm => {
                if *rmin_ts < *lmin_ts {
                    *lmin_ts = *rmin_ts;
                }
                if *rmax_ts > *lmax_ts {
                    *lmax_ts = *rmax_ts;
                }
                merge_opt(lmin_bucket, *rmin_bucket, true);
                merge_opt(lmax_bucket, *rmax_bucket, false);
                merge_opt(lmax_diff, *rmax_diff, false);
                *lcount += *rcount + 1;
            }
            (
                Self::StartTimeOverlap {
                    message: lm,
                    metric_name: lmetric,
                    count: lcount,
                    ..
                },
                Self::StartTimeOverlap {
                    message: rm,
                    metric_name: rmetric,
                    count: rcount,
                    ..
                },
            ) if lm == rm && lmetric == rmetric => {
                *lcount += *rcount;
            }
            _ => {}
        }
    }
}

impl fmt::Display for Annotation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw_message())
    }
}

#[derive(Clone, Debug, Default)]
pub struct Annotations {
    items: BTreeMap<String, Annotation>,
}

/// The annotations that a function call without a range vector argument collects over all steps.
///
/// In Go (`eval` of `parser.Call` and `rangeEval`) the call returns all of them again at each step,
/// and `rangeEval` merges them into its own map. That map already holds the same pointers, so an
/// annotation with a count is merged into itself.
#[derive(Default)]
pub(super) struct CallAnnotations {
    all: Annotations,
    shared: BTreeSet<String>,
}

impl CallAnnotations {
    pub(super) fn merge_step(&mut self, step: &Annotations, range_eval: &mut Annotations) {
        self.all.merge(step);
        for (key, annotation) in &mut self.all.items {
            if self.shared.contains(key) {
                annotation.merge(&annotation.clone());
                range_eval.items.insert(key.clone(), annotation.clone());
            } else if let Some(existing) = range_eval.items.get_mut(key) {
                existing.merge(annotation);
            } else {
                self.shared.insert(key.clone());
                range_eval.items.insert(key.clone(), annotation.clone());
            }
        }
    }
}

impl Annotations {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn add(&mut self, annotation: Annotation) {
        let key = annotation.raw_message();
        if let Some(existing) = self.items.get_mut(&key) {
            existing.merge(&annotation);
        } else {
            self.items.insert(key, annotation);
        }
    }

    pub fn merge(&mut self, other: &Annotations) {
        for annotation in other.items.values() {
            self.add(annotation.clone());
        }
    }

    pub fn is_empty(&self) -> bool {
        self.items.is_empty()
    }

    pub fn len(&self) -> usize {
        self.items.len()
    }

    pub fn count_warnings_and_info(&self) -> (usize, usize) {
        let mut warnings = 0;
        let mut infos = 0;
        for annotation in self.items.values() {
            match annotation.kind() {
                AnnotationKind::Warning => warnings += 1,
                AnnotationKind::Info => infos += 1,
            }
        }
        (warnings, infos)
    }

    pub fn as_errors(&self) -> Vec<String> {
        self.items.values().map(Annotation::raw_message).collect()
    }

    pub fn as_strings(
        &mut self,
        query: &str,
        max_warnings: usize,
        max_infos: usize,
    ) -> (Vec<String>, Vec<String>) {
        let mut warnings = Vec::new();
        let mut infos = Vec::new();
        let mut warn_skipped = 0usize;
        let mut info_skipped = 0usize;
        for annotation in self.items.values_mut() {
            annotation.set_query(query);
            let rendered = annotation.render(query);
            match annotation.kind() {
                AnnotationKind::Info => {
                    if max_infos == 0 || infos.len() < max_infos {
                        infos.push(rendered);
                    } else {
                        info_skipped += 1;
                    }
                }
                AnnotationKind::Warning => {
                    if max_warnings == 0 || warnings.len() < max_warnings {
                        warnings.push(rendered);
                    } else {
                        warn_skipped += 1;
                    }
                }
            }
        }
        if warn_skipped > 0 {
            warnings.push(format!("{warn_skipped} more warning annotations omitted"));
        }
        if info_skipped > 0 {
            infos.push(format!("{info_skipped} more info annotations omitted"));
        }
        (warnings, infos)
    }

    pub fn warnings(&mut self, query: &str) -> Vec<String> {
        self.as_strings(query, 0, 0).0
    }

    pub fn infos(&mut self, query: &str) -> Vec<String> {
        self.as_strings(query, 0, 0).1
    }
}

pub const PROMQL_INFO: &str = "PromQL info";
pub const PROMQL_WARNING: &str = "PromQL warning";

fn generic(kind: AnnotationKind, message: String, pos: PositionRange) -> Annotation {
    Annotation::Generic { kind, message, pos }
}

fn maybe_add_metric_name(message: &str, metric_name: &str) -> String {
    if metric_name.is_empty() {
        message.to_string()
    } else {
        format!("{message} for metric name {metric_name:?}")
    }
}

pub fn invalid_quantile_warning(q: f64, pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!(
            "{PROMQL_WARNING}: quantile value should be between 0 and 1, got {}",
            go_format_float_v(q)
        ),
        pos,
    )
}

pub fn invalid_ratio_warning(q: f64, to: f64, pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!(
            "{PROMQL_WARNING}: ratio value should be between -1 and 1, got {}, capping to {}",
            go_format_float_v(q),
            go_format_float_v(to)
        ),
        pos,
    )
}

pub fn bad_bucket_label_warning(metric_name: &str, label: &str, pos: PositionRange) -> Annotation {
    let base = format!(
        "{PROMQL_WARNING}: bucket label \"le\" is missing or has a malformed value of {label:?}"
    );
    let message = if metric_name.is_empty() {
        base
    } else {
        format!("{base} for metric name {metric_name:?}")
    };
    generic(AnnotationKind::Warning, message, pos)
}

pub fn mixed_floats_histograms_warning(metric_name: &str, pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!(
            "{PROMQL_WARNING}: encountered a mix of histograms and floats for metric name {metric_name:?}"
        ),
        pos,
    )
}

pub fn mixed_floats_histograms_agg_warning(pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!("{PROMQL_WARNING}: encountered a mix of histograms and floats for aggregation"),
        pos,
    )
}

pub fn mixed_classic_native_histograms_warning(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    generic(
        AnnotationKind::Warning,
        maybe_add_metric_name(
            &format!("{PROMQL_WARNING}: vector contains a mix of classic and native histograms"),
            metric_name,
        ),
        pos,
    )
}

pub fn native_histogram_not_counter_warning(metric_name: &str, pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!("{PROMQL_WARNING}: this native histogram metric is not a counter: {metric_name:?}"),
        pos,
    )
}

pub fn native_histogram_not_gauge_warning(metric_name: &str, pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!("{PROMQL_WARNING}: this native histogram metric is not a gauge: {metric_name:?}"),
        pos,
    )
}

pub fn mixed_exponential_custom_histograms_warning(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!(
            "{PROMQL_WARNING}: vector contains a mix of histograms with exponential and custom buckets schemas for metric name {metric_name:?}"
        ),
        pos,
    )
}

pub fn possible_non_counter_info(metric_name: &str, pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Info,
        format!(
            "{PROMQL_INFO}: metric might not be a counter, name does not end in _total/_sum/_count/_bucket: {metric_name:?}"
        ),
        pos,
    )
}

pub fn possible_non_counter_label_info(
    metric_name: &str,
    type_label: &str,
    pos: PositionRange,
) -> Annotation {
    generic(
        AnnotationKind::Info,
        format!(
            "{PROMQL_INFO}: metric might not be a counter, __type__ label is not set to \"counter\" or \"histogram\", got {type_label:?}: {metric_name:?}"
        ),
        pos,
    )
}

pub fn histogram_quantile_forced_monotonicity_info(
    metric_name: &str,
    pos: PositionRange,
    ts: i64,
    min_bucket: f64,
    max_bucket: f64,
    max_diff: f64,
) -> Annotation {
    Annotation::HistogramQuantileForcedMonotonicity {
        message: maybe_add_metric_name(
            &format!(
                "{PROMQL_INFO}: input to histogram_quantile needed to be fixed for monotonicity (see https://prometheus.io/docs/prometheus/latest/querying/functions/#histogram_quantile)"
            ),
            metric_name,
        ),
        pos,
        min_ts: ts,
        max_ts: ts,
        min_bucket,
        max_bucket,
        max_diff,
        count: 0,
    }
}

pub fn incompatible_types_in_binop_info(
    lhs_type: &str,
    operator: &str,
    rhs_type: &str,
    pos: PositionRange,
) -> Annotation {
    generic(
        AnnotationKind::Info,
        format!(
            "{PROMQL_INFO}: incompatible sample types encountered for binary operator {operator:?}: {lhs_type} {operator} {rhs_type}"
        ),
        pos,
    )
}

pub fn histogram_ignored_in_aggregation_info(aggregation: &str, pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Info,
        format!("{PROMQL_INFO}: ignored histogram in {aggregation} aggregation"),
        pos,
    )
}

pub fn histogram_ignored_in_mixed_range_info(metric_name: &str, pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Info,
        format!(
            "{PROMQL_INFO}: ignored histograms in a range containing both floats and histograms for metric name {metric_name:?}"
        ),
        pos,
    )
}

pub fn native_histogram_quantile_nan_result_info(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    generic(
        AnnotationKind::Info,
        maybe_add_metric_name(
            &format!(
                "{PROMQL_INFO}: input to histogram_quantile has NaN observations, result is NaN"
            ),
            metric_name,
        ),
        pos,
    )
}

pub fn native_histogram_quantile_nan_skew_info(
    metric_name: &str,
    pos: PositionRange,
) -> Annotation {
    generic(
        AnnotationKind::Info,
        maybe_add_metric_name(
            &format!(
                "{PROMQL_INFO}: input to histogram_quantile has NaN observations, result is skewed higher"
            ),
            metric_name,
        ),
        pos,
    )
}

pub fn native_histogram_fraction_nans_info(metric_name: &str, pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Info,
        maybe_add_metric_name(
            &format!(
                "{PROMQL_INFO}: input to histogram_fraction has NaN observations, which are excluded from all fractions"
            ),
            metric_name,
        ),
        pos,
    )
}

pub fn incompatible_bucket_layout_in_binop_warning(
    operator: &str,
    pos: PositionRange,
) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!(
            "{PROMQL_WARNING}: incompatible bucket layout encountered for binary operator {operator}"
        ),
        pos,
    )
}

pub fn sort_in_range_query_warning(pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!(
            "{PROMQL_WARNING}: sort is ineffective for range queries since results are always ordered by labels"
        ),
        pos,
    )
}

pub fn histogram_counter_reset_collision_warning(
    pos: PositionRange,
    operation: HistogramOperation,
) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!(
            "{PROMQL_WARNING}: conflicting counter resets during histogram {}",
            operation.as_str()
        ),
        pos,
    )
}

pub fn mismatched_custom_buckets_histograms_info(
    pos: PositionRange,
    operation: HistogramOperation,
) -> Annotation {
    generic(
        AnnotationKind::Info,
        format!(
            "{PROMQL_INFO}: mismatched custom buckets were reconciled during {}",
            operation.as_str()
        ),
        pos,
    )
}

pub fn start_time_overlap_warning(metric_name: &str, pos: PositionRange) -> Annotation {
    Annotation::StartTimeOverlap {
        message: format!(
            "{PROMQL_WARNING}: sample has start time that overlaps with previous sample timestamp"
        ),
        pos,
        metric_name: metric_name.to_string(),
        count: 1,
    }
}

pub fn invalid_integral_strategy_warning(strategy: f64, pos: PositionRange) -> Annotation {
    generic(
        AnnotationKind::Warning,
        format!(
            "{PROMQL_WARNING}: strategy should be 0, 1, or 2 (default), using 2, got {}",
            go_format_float_v(strategy)
        ),
        pos,
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HistogramOperation {
    Addition,
    Subtraction,
    Aggregation,
}

impl HistogramOperation {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Addition => "addition",
            Self::Subtraction => "subtraction",
            Self::Aggregation => "aggregation",
        }
    }
}
