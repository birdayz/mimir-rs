//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/binops/binary_operation.go.

use std::cell::RefCell;
use std::collections::BTreeSet;
use std::sync::Arc;

use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_promql::promqlext::retains_metric_name;
use mimir_promql::VectorMatching;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};
use mimir_tsdb::matcher::MatchType;

use super::operator_buffer::put_instant_vector_series_data;
use crate::types::annotations::{self, Annotation, Annotations, HistogramOperation};
use crate::types::data::SeriesMetadata;
use crate::types::data::{FPoint, HPoint, InstantVectorSeriesData, QueryTimeRange};
use crate::types::functions::EmitAnnotationCallback;
use crate::types::operator::{Error, Matcher, Matchers};
use crate::types::pool::{get_fpoint_slice, get_hpoint_slice, put_fpoint_slice, put_hpoint_slice};

pub const LABEL_BYTES_BUFFER_SIZE: usize = 1024;
pub const MAX_HINT_MATCHER_VALUES: usize = 64;

#[allow(clippy::type_complexity)]
pub type BinaryOperationFunc = fn(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    can_mutate_left: bool,
    can_mutate_right: bool,
    emit: &mut EmitAnnotationCallback<'_>,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>);

#[allow(clippy::type_complexity)]
pub fn vector_matching_group_key_func(vm: &VectorMatching) -> Box<dyn Fn(&Labels) -> Vec<u8>> {
    if vm.on {
        let mut matching = vm.matching_labels.clone();
        matching.sort();
        let buf = RefCell::new(Vec::with_capacity(LABEL_BYTES_BUFFER_SIZE));
        return Box::new(move |labels| {
            let names: Vec<&str> = matching.iter().map(String::as_str).collect();
            let mut buf = buf.borrow_mut();
            labels.bytes_with_labels(&mut buf, &names);
            buf.clone()
        });
    }

    if vm.matching_labels.is_empty() {
        let buf = RefCell::new(Vec::with_capacity(LABEL_BYTES_BUFFER_SIZE));
        return Box::new(move |labels| {
            let mut buf = buf.borrow_mut();
            labels.bytes_without_labels(&mut buf, &[METRIC_NAME]);
            buf.clone()
        });
    }

    let mut names = Vec::with_capacity(vm.matching_labels.len() + 1);
    names.push(METRIC_NAME.to_string());
    names.extend(vm.matching_labels.iter().cloned());
    names.sort();
    let buf = RefCell::new(Vec::with_capacity(LABEL_BYTES_BUFFER_SIZE));
    Box::new(move |labels| {
        let names: Vec<&str> = names.iter().map(String::as_str).collect();
        let mut buf = buf.borrow_mut();
        labels.bytes_without_labels(&mut buf, &names);
        buf.clone()
    })
}

fn matching_labels_without_name(labels: &[String]) -> Vec<String> {
    labels
        .iter()
        .filter(|name| name.as_str() != METRIC_NAME)
        .cloned()
        .collect()
}

pub fn group_labels_func(
    vm: &VectorMatching,
    op: ItemType,
    return_bool: bool,
) -> Box<dyn Fn(&Labels) -> Labels> {
    if vm.on {
        let names = matching_labels_without_name(&vm.matching_labels);
        return Box::new(move |labels| {
            let mut builder = LabelsBuilder::new(labels.clone());
            let refs: Vec<&str> = names.iter().map(String::as_str).collect();
            builder.keep(&refs);
            builder.labels()
        });
    }

    let names = vm.matching_labels.clone();
    let retain = retains_metric_name(op, return_bool);
    Box::new(move |labels| {
        let mut builder = LabelsBuilder::new(labels.clone());
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        if !retain {
            builder.del(&[METRIC_NAME]);
        }
        builder.del(&refs);
        builder.labels()
    })
}

pub fn fill_group_labels_func(vm: &VectorMatching) -> Box<dyn Fn(&Labels) -> Labels> {
    if vm.on {
        let names = matching_labels_without_name(&vm.matching_labels);
        return Box::new(move |labels| {
            let mut builder = LabelsBuilder::new(labels.clone());
            let refs: Vec<&str> = names.iter().map(String::as_str).collect();
            builder.keep(&refs);
            builder.labels()
        });
    }

    let names = vm.matching_labels.clone();
    Box::new(move |labels| {
        let mut builder = LabelsBuilder::new(labels.clone());
        let refs: Vec<&str> = names.iter().map(String::as_str).collect();
        builder.del(&[METRIC_NAME]);
        builder.del(&refs);
        builder.labels()
    })
}

#[allow(clippy::too_many_arguments)]
pub fn format_conflict_error(
    first: usize,
    second: isize,
    description: &str,
    ts: i64,
    metadata: &[SeriesMetadata],
    side: &str,
    vm: &VectorMatching,
    op: ItemType,
    return_bool: bool,
) -> Error {
    let group_labels = group_labels_func(vm, op, return_bool)(&metadata[first].labels);
    let ts = timestamp_rfc3339_nano(ts);
    if second < 0 {
        return format!(
            "found {description} for the match group {group_labels} on the {side} side of the operation at timestamp {ts}"
        )
        .into();
    }

    let second_labels = &metadata[second as usize].labels;
    format!(
        "found {description} for the match group {group_labels} on the {side} side of the operation at timestamp {ts}: {} and {}",
        metadata[first].labels, second_labels
    )
    .into()
}

pub fn timestamp_rfc3339_nano(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let nanos = (ms.rem_euclid(1000) * 1_000_000) as u32;
    let days = secs.div_euclid(86_400);
    let secs_of_day = secs.rem_euclid(86_400);
    let hour = secs_of_day / 3600;
    let minute = (secs_of_day % 3600) / 60;
    let second = secs_of_day % 60;

    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let mut year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    if month <= 2 {
        year += 1;
    }

    let mut out = format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}");
    if nanos != 0 {
        let mut frac = format!("{nanos:09}");
        while frac.ends_with('0') {
            frac.pop();
        }
        out.push('.');
        out.push_str(&frac);
    }
    out.push('Z');
    out
}

pub fn filter_series(
    data: InstantVectorSeriesData,
    mask: &[bool],
    desired: bool,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    time_range: &QueryTimeRange,
) -> InstantVectorSeriesData {
    let mut floats = data.floats;
    let mut next = 0;
    for idx in 0..floats.len() {
        let point = floats[idx];
        if mask[time_range.point_index(point.t) as usize] == desired {
            floats[next] = point;
            next += 1;
        }
    }
    if next == 0 {
        put_fpoint_slice(&mut floats, tracker);
    } else {
        floats.truncate(next);
    }

    let mut histograms = data.histograms;
    next = 0;
    for idx in 0..histograms.len() {
        let point = histograms[idx].clone();
        if mask[time_range.point_index(point.t) as usize] == desired {
            histograms[next] = point;
            next += 1;
        }
    }
    if next == 0 {
        put_hpoint_slice(&mut histograms, tracker);
    } else {
        histograms.truncate(next);
    }

    InstantVectorSeriesData { floats, histograms }
}

pub fn new_incompatible_types_annotation(
    op: ItemType,
    left: Option<&FloatHistogram>,
    right: Option<&FloatHistogram>,
    pos: PositionRange,
) -> Annotation {
    annotations::new_incompatible_types_in_bin_op_info(
        sample_type_description(left),
        &op.as_str(),
        sample_type_description(right),
        pos,
    )
}

fn sample_type_description(h: Option<&FloatHistogram>) -> &'static str {
    if h.is_some() {
        "histogram"
    } else {
        "float"
    }
}

pub fn new_incompatible_bucket_layout_annotation(op: ItemType, pos: PositionRange) -> Annotation {
    Annotation::simple(
        annotations::AnnotationKind::Warning,
        format!(
            "{} {}",
            annotations::INCOMPATIBLE_BUCKET_LAYOUT_IN_BIN_OP,
            op.as_str()
        ),
        pos,
    )
}

fn emit_nhcb(op: ItemType, emit: &mut EmitAnnotationCallback<'_>) {
    let operation = if op == ItemType::Add {
        HistogramOperation::Addition
    } else {
        HistogramOperation::Subtraction
    };
    emit(Box::new(move |_, pos| {
        annotations::new_mismatched_custom_buckets_histograms_info(pos, operation)
    }));
}

fn emit_counter_reset_collision(op: ItemType, emit: &mut EmitAnnotationCallback<'_>) {
    let operation = if op == ItemType::Add {
        HistogramOperation::Addition
    } else {
        HistogramOperation::Subtraction
    };
    emit(Box::new(move |_, pos| {
        annotations::new_histogram_counter_reset_collision_warning(pos, operation)
    }));
}

fn finish_histogram(
    mut h: FloatHistogram,
    collision: bool,
    nhcb: bool,
    op: ItemType,
    emit: &mut EmitAnnotationCallback<'_>,
) -> Option<Arc<FloatHistogram>> {
    if collision {
        emit_counter_reset_collision(op, emit);
    }
    if nhcb {
        emit_nhcb(op, emit);
    }
    if op == ItemType::Sub {
        h.counter_reset_hint = CounterResetHint::GaugeType;
    }
    h.compact(0);
    Some(Arc::new(h))
}

fn histogram_copy(h: &Arc<FloatHistogram>, mutate: bool) -> Arc<FloatHistogram> {
    if mutate {
        Arc::clone(h)
    } else {
        Arc::new((**h).clone())
    }
}

fn add(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    can_mutate_left: bool,
    can_mutate_right: bool,
    emit: &mut EmitAnnotationCallback<'_>,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    match (left_h, right_h) {
        (None, None) => (l + r, None, true, true, None),
        (Some(left_h), Some(right_h)) => {
            let mutate_left = can_mutate_left || !can_mutate_right;
            let mut out = if mutate_left {
                histogram_copy(left_h, can_mutate_left)
            } else {
                histogram_copy(right_h, can_mutate_right)
            };
            let other = if mutate_left { right_h } else { left_h };
            match Arc::make_mut(&mut out).add(other) {
                Ok((collision, nhcb)) => (
                    0.0,
                    finish_histogram((*out).clone(), collision, nhcb, ItemType::Add, emit),
                    true,
                    true,
                    None,
                ),
                Err(e) => (0.0, None, false, true, Some(e.to_string().into())),
            }
        }
        _ => (0.0, None, false, false, None),
    }
}

fn sub(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    can_mutate_left: bool,
    can_mutate_right: bool,
    emit: &mut EmitAnnotationCallback<'_>,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    match (left_h, right_h) {
        (None, None) => (l - r, None, true, true, None),
        (Some(left_h), Some(right_h)) => {
            let mutate_left = can_mutate_left || !can_mutate_right;
            let mut out = if mutate_left {
                histogram_copy(left_h, can_mutate_left)
            } else {
                let mut h = histogram_copy(right_h, can_mutate_right);
                Arc::make_mut(&mut h).mul(-1.0);
                h
            };
            let result = if mutate_left {
                Arc::make_mut(&mut out).sub(right_h)
            } else {
                Arc::make_mut(&mut out).add(left_h)
            };
            match result {
                Ok((collision, nhcb)) => (
                    0.0,
                    finish_histogram((*out).clone(), collision, nhcb, ItemType::Sub, emit),
                    true,
                    true,
                    None,
                ),
                Err(e) => (0.0, None, false, true, Some(e.to_string().into())),
            }
        }
        _ => (0.0, None, false, false, None),
    }
}

fn mul(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    can_mutate_left: bool,
    can_mutate_right: bool,
    _: &mut EmitAnnotationCallback<'_>,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    match (left_h, right_h) {
        (None, None) => (l * r, None, true, true, None),
        (Some(h), None) => {
            let mut out = histogram_copy(h, can_mutate_left);
            let inner = Arc::make_mut(&mut out);
            inner.mul(r);
            (0.0, Some(out), true, true, None)
        }
        (None, Some(h)) => {
            let mut out = histogram_copy(h, can_mutate_right);
            let inner = Arc::make_mut(&mut out);
            inner.mul(l);
            (0.0, Some(out), true, true, None)
        }
        _ => (0.0, None, false, false, None),
    }
}

fn div(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    can_mutate_left: bool,
    _: bool,
    _: &mut EmitAnnotationCallback<'_>,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    match (left_h, right_h) {
        (None, None) => (l / r, None, true, true, None),
        (Some(h), None) => {
            let mut out = histogram_copy(h, can_mutate_left);
            let inner = Arc::make_mut(&mut out);
            inner.div(r);
            (0.0, Some(out), true, true, None)
        }
        _ => (0.0, None, false, false, None),
    }
}

fn pow(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    _: bool,
    _: bool,
    _: &mut EmitAnnotationCallback<'_>,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    if left_h.is_none() && right_h.is_none() {
        (mimir_common::math_util::pow(l, r), None, true, true, None)
    } else {
        (0.0, None, false, false, None)
    }
}

fn modulo(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    _: bool,
    _: bool,
    _: &mut EmitAnnotationCallback<'_>,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    if left_h.is_none() && right_h.is_none() {
        (l % r, None, true, true, None)
    } else {
        (0.0, None, false, false, None)
    }
}

fn atan2(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    _: bool,
    _: bool,
    _: &mut EmitAnnotationCallback<'_>,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    if left_h.is_none() && right_h.is_none() {
        (mimir_common::math_util::atan2(l, r), None, true, true, None)
    } else {
        (0.0, None, false, false, None)
    }
}

fn eqlc(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    can_mutate_left: bool,
    can_mutate_right: bool,
    _: &mut EmitAnnotationCallback<'_>,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    match (left_h, right_h) {
        (None, None) => {
            if l == r {
                (l, None, true, true, None)
            } else {
                (0.0, None, false, true, None)
            }
        }
        (Some(lh), Some(rh)) => {
            if lh.prom_equals(rh) {
                let out = if can_mutate_left {
                    histogram_copy(lh, true)
                } else if can_mutate_right {
                    histogram_copy(rh, true)
                } else {
                    histogram_copy(lh, false)
                };
                (0.0, Some(out), true, true, None)
            } else {
                (0.0, None, false, true, None)
            }
        }
        _ => (0.0, None, false, false, None),
    }
}

fn neq(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    can_mutate_left: bool,
    _: bool,
    _: &mut EmitAnnotationCallback<'_>,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    match (left_h, right_h) {
        (None, None) => {
            if l != r {
                (l, None, true, true, None)
            } else {
                (0.0, None, false, true, None)
            }
        }
        (Some(lh), Some(rh)) => {
            if !lh.prom_equals(rh) {
                (
                    0.0,
                    Some(histogram_copy(lh, can_mutate_left)),
                    true,
                    true,
                    None,
                )
            } else {
                (0.0, None, false, true, None)
            }
        }
        _ => (l, left_h.cloned(), false, false, None),
    }
}

fn compare_filter(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    op: ItemType,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    if left_h.is_some() || right_h.is_some() {
        return (0.0, None, false, false, None);
    }
    let keep = match op {
        ItemType::Eqlc => l == r,
        ItemType::Neq => l != r,
        ItemType::Lte => l <= r,
        ItemType::Lss => l < r,
        ItemType::Gte => l >= r,
        ItemType::Gtr => l > r,
        _ => false,
    };
    if keep {
        (l, None, true, true, None)
    } else {
        (0.0, None, false, true, None)
    }
}

#[allow(clippy::too_many_arguments)]
fn trim(
    _: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    can_mutate_left: bool,
    _: bool,
    _: &mut EmitAnnotationCallback<'_>,
    upper: bool,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    if right_h.is_some() {
        return (0.0, None, false, false, None);
    }
    match left_h {
        Some(h) => {
            if can_mutate_left {
                // The caller transfers ownership of the histogram, so trim it in place and
                // return the same allocation.
                let mut histogram = Arc::clone(h);
                Arc::make_mut(&mut histogram).trim_buckets(r, upper);
                (0.0, Some(histogram), true, true, None)
            } else {
                let mut copy = (**h).clone();
                copy.trim_buckets(r, upper);
                (0.0, Some(Arc::new(copy)), true, true, None)
            }
        }
        None => (0.0, None, false, false, None),
    }
}

macro_rules! trim_fn {
    ($name:ident, $upper:expr) => {
        fn $name(
            l: f64,
            r: f64,
            left_h: Option<&Arc<FloatHistogram>>,
            right_h: Option<&Arc<FloatHistogram>>,
            can_mutate_left: bool,
            can_mutate_right: bool,
            emit: &mut EmitAnnotationCallback<'_>,
        ) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
            trim(
                l,
                r,
                left_h,
                right_h,
                can_mutate_left,
                can_mutate_right,
                emit,
                $upper,
            )
        }
    };
}
trim_fn!(trim_upper, true);
trim_fn!(trim_lower, false);

fn compare_bool(
    l: f64,
    r: f64,
    left_h: Option<&Arc<FloatHistogram>>,
    right_h: Option<&Arc<FloatHistogram>>,
    op: ItemType,
) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
    let result = match (left_h, right_h) {
        (None, None) => match op {
            ItemType::Eqlc => l == r,
            ItemType::Neq => l != r,
            ItemType::Lte => l <= r,
            ItemType::Lss => l < r,
            ItemType::Gte => l >= r,
            ItemType::Gtr => l > r,
            _ => false,
        },
        (Some(lh), Some(rh)) => match op {
            ItemType::Eqlc => lh.prom_equals(rh),
            ItemType::Neq => !lh.prom_equals(rh),
            _ => return (0.0, None, false, false, None),
        },
        _ => return (0.0, None, false, false, None),
    };
    (if result { 1.0 } else { 0.0 }, None, true, true, None)
}

macro_rules! bool_fn {
    ($name:ident, $op:expr) => {
        fn $name(
            l: f64,
            r: f64,
            left_h: Option<&Arc<FloatHistogram>>,
            right_h: Option<&Arc<FloatHistogram>>,
            _: bool,
            _: bool,
            _: &mut EmitAnnotationCallback<'_>,
        ) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
            compare_bool(l, r, left_h, right_h, $op)
        }
    };
}
bool_fn!(bool_eql, ItemType::Eqlc);
bool_fn!(bool_neq, ItemType::Neq);
bool_fn!(bool_lte, ItemType::Lte);
bool_fn!(bool_lss, ItemType::Lss);
bool_fn!(bool_gte, ItemType::Gte);
bool_fn!(bool_gtr, ItemType::Gtr);

macro_rules! filter_fn {
    ($name:ident, $op:expr) => {
        fn $name(
            l: f64,
            r: f64,
            left_h: Option<&Arc<FloatHistogram>>,
            right_h: Option<&Arc<FloatHistogram>>,
            _: bool,
            _: bool,
            _: &mut EmitAnnotationCallback<'_>,
        ) -> (f64, Option<Arc<FloatHistogram>>, bool, bool, Option<Error>) {
            compare_filter(l, r, left_h, right_h, $op)
        }
    };
}
filter_fn!(filter_lte, ItemType::Lte);
filter_fn!(filter_lss, ItemType::Lss);
filter_fn!(filter_gte, ItemType::Gte);
filter_fn!(filter_gtr, ItemType::Gtr);

pub fn arithmetic_and_comparison_operation_func(op: ItemType) -> Option<BinaryOperationFunc> {
    match op {
        ItemType::Add => Some(add),
        ItemType::Sub => Some(sub),
        ItemType::Mul => Some(mul),
        ItemType::Div => Some(div),
        ItemType::Pow => Some(pow),
        ItemType::Mod => Some(modulo),
        ItemType::Atan2 => Some(atan2),
        ItemType::Eqlc => Some(eqlc),
        ItemType::Neq => Some(neq),
        ItemType::Lte => Some(filter_lte),
        ItemType::Lss => Some(filter_lss),
        ItemType::Gte => Some(filter_gte),
        ItemType::Gtr => Some(filter_gtr),
        ItemType::TrimUpper => Some(trim_upper),
        ItemType::TrimLower => Some(trim_lower),
        _ => None,
    }
}

pub fn bool_comparison_operation_func(op: ItemType) -> Option<BinaryOperationFunc> {
    match op {
        ItemType::Eqlc => Some(bool_eql),
        ItemType::Neq => Some(bool_neq),
        ItemType::Lte => Some(bool_lte),
        ItemType::Lss => Some(bool_lss),
        ItemType::Gte => Some(bool_gte),
        ItemType::Gtr => Some(bool_gtr),
        _ => None,
    }
}

#[derive(Clone, Debug, Default)]
pub struct Hints {
    pub include: Vec<String>,
    pub exclude: Vec<String>,
}

impl Hints {
    pub fn is_exclude_matching(&self) -> bool {
        self.include.is_empty()
    }
}

pub fn build_matchers(metadata: &[SeriesMetadata], hints: Option<&Hints>) -> Matchers {
    let Some(hints) = hints else {
        return Vec::new();
    };
    if hints.is_exclude_matching() {
        build_matchers_for_ignoring(metadata, &hints.exclude)
    } else {
        build_matchers_for_on(metadata, &hints.include)
    }
}

fn build_matchers_for_on(metadata: &[SeriesMetadata], include: &[String]) -> Matchers {
    let mut matchers = Vec::new();
    for label in include {
        if let Some(values) = unique_label_values(metadata, label) {
            matchers.push(Matcher {
                match_type: MatchType::RegexMatch,
                name: label.clone(),
                value: values.join("|"),
            });
        }
    }
    matchers
}

fn build_matchers_for_ignoring(metadata: &[SeriesMetadata], exclude: &[String]) -> Matchers {
    if metadata.is_empty() {
        return Vec::new();
    }
    let mut names = BTreeSet::new();
    for series in metadata {
        for (name, _) in series.labels.iter() {
            if name == METRIC_NAME || exclude.iter().any(|e| e == name) {
                continue;
            }
            names.insert(name.to_string());
        }
    }
    let mut matchers = Vec::new();
    for name in names {
        if let Some(values) = unique_label_values(metadata, name.as_str()) {
            matchers.push(Matcher {
                match_type: MatchType::RegexMatch,
                name,
                value: values.join("|"),
            });
        }
    }
    matchers
}

fn unique_label_values(metadata: &[SeriesMetadata], label: &str) -> Option<Vec<String>> {
    let mut values = BTreeSet::new();
    for series in metadata {
        if values.len() >= MAX_HINT_MATCHER_VALUES {
            return None;
        }
        values.insert(regex_quote_meta(series.labels.get(label)));
    }
    Some(values.into_iter().collect())
}

fn regex_quote_meta(value: &str) -> String {
    let mut out = String::with_capacity(value.len());
    for ch in value.chars() {
        if r"\.+*?()|[]{}^$".contains(ch) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

pub fn matchers_match_metadata(matchers: &[crate::types::Matcher], labels: &Labels) -> bool {
    matchers.iter().all(|m| {
        mimir_tsdb::matcher::LabelMatcher::new(m.match_type, m.name.clone(), m.value.clone())
            .map(|matcher| matcher.matches(labels.get(&m.name)))
            .unwrap_or(false)
    })
}

pub fn not_supported(op: ItemType) -> Error {
    Error::NotSupported(format!(
        "{}: binary expression with '{}'",
        crate::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE,
        op.as_str()
    ))
}

pub enum MissingLeftMode {
    InResult,
    Separate,
    Skip,
}

pub struct FillLeftOptions {
    pub mode: MissingLeftMode,
    pub left_side_presence: Option<Vec<i64>>,
}

impl FillLeftOptions {
    pub fn in_result() -> Self {
        Self {
            mode: MissingLeftMode::InResult,
            left_side_presence: None,
        }
    }

    fn evaluates_step_at(&self, t: i64, time_range: &QueryTimeRange) -> bool {
        match self.mode {
            MissingLeftMode::Skip => false,
            MissingLeftMode::Separate => self
                .left_side_presence
                .as_ref()
                .is_none_or(|p| p[time_range.point_index(t) as usize] < 0),
            MissingLeftMode::InResult => true,
        }
    }
}

pub struct VectorVectorEvaluator {
    pub op: ItemType,
    pub op_func: BinaryOperationFunc,
    pub left_iterator: crate::types::data::InstantVectorSeriesDataIterator,
    pub right_iterator: crate::types::data::InstantVectorSeriesDataIterator,
    pub tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    pub annotations: Annotations,
    pub expression_position: PositionRange,
    pub fill_left: Option<f64>,
    pub fill_right: Option<f64>,
    pub time_range: QueryTimeRange,
}

impl VectorVectorEvaluator {
    pub fn new(
        op: ItemType,
        return_bool: bool,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
        time_range: QueryTimeRange,
        fill_left: Option<f64>,
        fill_right: Option<f64>,
    ) -> Result<Self, Error> {
        let op_func = if return_bool {
            bool_comparison_operation_func(op)
        } else {
            arithmetic_and_comparison_operation_func(op)
        }
        .ok_or_else(|| not_supported(op))?;
        Ok(Self {
            op,
            op_func,
            left_iterator: Default::default(),
            right_iterator: Default::default(),
            tracker,
            annotations: Annotations::new(),
            expression_position,
            fill_left,
            fill_right,
            time_range,
        })
    }

    #[allow(clippy::type_complexity)]
    fn evaluate(
        &mut self,
        l: f64,
        r: f64,
        lh: Option<&Arc<FloatHistogram>>,
        rh: Option<&Arc<FloatHistogram>>,
        take_left: bool,
        take_right: bool,
    ) -> Result<(f64, Option<Arc<FloatHistogram>>, bool, bool), Error> {
        let expression_position = self.expression_position;
        let mut pending = Vec::new();
        let mut emit = |generator: crate::types::AnnotationGenerator| {
            pending.push(generator("", expression_position));
        };
        let (f, h, keep, valid, err) =
            (self.op_func)(l, r, lh, rh, take_left, take_right, &mut emit);
        drop(emit);
        for annotation in pending {
            self.annotations.add(annotation);
        }
        if let Some(err) = err {
            if let Error::Message(message) = &err {
                if message.contains(
                    "cannot apply this operation on histograms with a mix of exponential and custom bucket schemas",
                ) {
                    self.annotations.add(new_incompatible_bucket_layout_annotation(
                        self.op,
                        self.expression_position,
                    ));
                    return Ok((0.0, None, false, false));
                }
            }
            return Err(err);
        }
        if !valid {
            self.annotations.add(new_incompatible_types_annotation(
                self.op,
                lh.map(|h| h.as_ref()),
                rh.map(|h| h.as_ref()),
                self.expression_position,
            ));
        }
        Ok((f, h, keep, valid))
    }

    pub fn compute_result(
        &mut self,
        left: InstantVectorSeriesData,
        right: InstantVectorSeriesData,
        take_left: bool,
        take_right: bool,
        fill_left_options: &FillLeftOptions,
    ) -> Result<(InstantVectorSeriesData, InstantVectorSeriesData), Error> {
        let left_points = left.floats.len() + left.histograms.len();
        let right_points = right.floats.len() + right.histograms.len();
        let mut max_points = left_points.min(right_points);
        if self.fill_left.is_some() && self.fill_right.is_some() {
            max_points = (left_points + right_points).min(self.time_range.step_count);
        } else if self.fill_right.is_some() {
            max_points = left_points;
        } else if self.fill_left.is_some() {
            max_points = right_points;
        }

        let mut floats = Vec::new();
        let mut histograms = Vec::new();
        let mut fill_left_floats = Vec::new();
        let mut fill_left_histograms = Vec::new();

        let left_samples = OwnedSamples::new(left);
        let right_samples = OwnedSamples::new(right);
        let result = {
            let mut li = 0;
            let mut ri = 0;
            let mut process = || -> Result<(), Error> {
                while li < left_samples.len() || ri < right_samples.len() {
                    let left_t = left_samples.time(li);
                    let right_t = right_samples.time(ri);
                    let both = matches!((left_t, right_t), (Some(l), Some(r)) if l == r);
                    let left_only = left_t.is_some() && (right_t.is_none() || left_t < right_t);
                    let step_t = if both || left_only {
                        left_t.unwrap_or_default()
                    } else {
                        right_t.unwrap_or_default()
                    };

                    let mut separate = false;
                    let (f, h, keep) = if both {
                        let (lf, lh) = left_samples.at(li);
                        let (rf, rh) = right_samples.at(ri);
                        let (f, h, keep, _) =
                            self.evaluate(lf, rf, lh, rh, take_left, take_right)?;
                        (f, h, keep)
                    } else if left_only {
                        if let Some(fill) = self.fill_right {
                            let (lf, lh) = left_samples.at(li);
                            let (f, h, keep, _) =
                                self.evaluate(lf, fill, lh, None, take_left, take_right)?;
                            (f, h, keep)
                        } else {
                            li += 1;
                            continue;
                        }
                    } else if let Some(fill) = self.fill_left {
                        if !fill_left_options.evaluates_step_at(step_t, &self.time_range) {
                            ri += 1;
                            continue;
                        }
                        let (rf, rh) = right_samples.at(ri);
                        let (f, h, keep, _) =
                            self.evaluate(fill, rf, None, rh, take_left, take_right)?;
                        separate = matches!(fill_left_options.mode, MissingLeftMode::Separate);
                        (f, h, keep)
                    } else {
                        ri += 1;
                        continue;
                    };

                    if both {
                        li += 1;
                        ri += 1;
                    } else if left_only {
                        li += 1;
                    } else {
                        ri += 1;
                    }

                    if keep {
                        if let Some(h) = h {
                            let target = if separate {
                                &mut fill_left_histograms
                            } else {
                                &mut histograms
                            };
                            if target.is_empty() {
                                *target = get_hpoint_slice(max_points, &self.tracker)?;
                            }
                            target.push(HPoint {
                                t: step_t,
                                h: Some(h),
                            });
                        } else {
                            let target = if separate {
                                &mut fill_left_floats
                            } else {
                                &mut floats
                            };
                            if target.is_empty() {
                                *target = get_fpoint_slice(max_points, &self.tracker)?;
                            }
                            target.push(FPoint { t: step_t, f });
                        }
                    }
                }
                Ok(())
            };
            process()
        };

        let left = left_samples.into_data();
        let right = right_samples.into_data();
        put_instant_vector_series_data(left, &self.tracker);
        put_instant_vector_series_data(right, &self.tracker);

        if let Err(error) = result {
            put_instant_vector_series_data(
                InstantVectorSeriesData { floats, histograms },
                &self.tracker,
            );
            put_instant_vector_series_data(
                InstantVectorSeriesData {
                    floats: fill_left_floats,
                    histograms: fill_left_histograms,
                },
                &self.tracker,
            );
            return Err(error);
        }

        Ok((
            InstantVectorSeriesData { floats, histograms },
            InstantVectorSeriesData {
                floats: fill_left_floats,
                histograms: fill_left_histograms,
            },
        ))
    }
}

struct OwnedSamples {
    samples: Vec<(i64, f64, Option<Arc<FloatHistogram>>)>,
    data: InstantVectorSeriesData,
}

impl OwnedSamples {
    fn new(data: InstantVectorSeriesData) -> Self {
        let mut samples = Vec::with_capacity(data.floats.len() + data.histograms.len());
        let mut floats = data.floats.iter().peekable();
        let mut histograms = data.histograms.iter().peekable();
        loop {
            match (floats.peek().map(|f| f.t), histograms.peek().map(|h| h.t)) {
                (Some(f_t), Some(h_t)) if f_t <= h_t => {
                    if let Some(f) = floats.next() {
                        samples.push((f.t, f.f, None));
                    }
                }
                (Some(_), Some(_)) => {
                    if let Some(h) = histograms.next() {
                        if let Some(hist) = &h.h {
                            samples.push((h.t, 0.0, Some(Arc::clone(hist))));
                        }
                    }
                }
                (Some(_), None) => {
                    if let Some(f) = floats.next() {
                        samples.push((f.t, f.f, None));
                    }
                }
                (None, Some(_)) => {
                    if let Some(h) = histograms.next() {
                        if let Some(hist) = &h.h {
                            samples.push((h.t, 0.0, Some(Arc::clone(hist))));
                        }
                    }
                }
                (None, None) => break,
            }
        }
        Self { samples, data }
    }

    fn len(&self) -> usize {
        self.samples.len()
    }

    fn time(&self, idx: usize) -> Option<i64> {
        self.samples.get(idx).map(|s| s.0)
    }

    fn at(&self, idx: usize) -> (f64, Option<&Arc<FloatHistogram>>) {
        let sample = &self.samples[idx];
        (sample.1, sample.2.as_ref())
    }

    fn into_data(self) -> InstantVectorSeriesData {
        self.data
    }
}
