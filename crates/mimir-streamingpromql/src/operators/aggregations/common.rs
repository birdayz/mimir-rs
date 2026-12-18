//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations/common.go.

use std::sync::Arc;

use mimir_promql::lex::ItemType;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramErrorKind};
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};

use crate::types::annotations::{self, Annotations, HistogramOperation};
use crate::types::data::{FPoint, HPoint, InstantVectorSeriesData, QueryTimeRange, ScalarData};
use crate::types::functions::EmitAnnotationFunc;
use crate::types::operator::Error;

pub type SeriesToGroupLabelsBytesFunc = Box<dyn Fn(&Labels) -> Vec<u8>>;

pub fn group_labels_bytes_func(grouping: &[String], without: bool) -> SeriesToGroupLabelsBytesFunc {
    if grouping.is_empty() {
        return Box::new(|_| Vec::new());
    }
    let mut grouping = grouping.to_vec();
    grouping.sort();
    if without {
        Box::new(move |labels| {
            let mut buf = Vec::new();
            let names: Vec<&str> = grouping.iter().map(String::as_str).collect();
            labels.bytes_without_labels(&mut buf, &names);
            buf
        })
    } else {
        Box::new(move |labels| {
            let mut buf = Vec::new();
            let names: Vec<&str> = grouping.iter().map(String::as_str).collect();
            labels.bytes_with_labels(&mut buf, &names);
            buf
        })
    }
}

pub fn group_labels_func(grouping: &[String], without: bool) -> Box<dyn Fn(&Labels) -> Labels> {
    if grouping.is_empty() && !without {
        return Box::new(|_| Labels::empty());
    }
    let grouping = grouping.to_vec();
    if without {
        Box::new(move |labels| {
            let mut builder = LabelsBuilder::new(labels.clone());
            let names: Vec<&str> = grouping.iter().map(String::as_str).collect();
            builder.del(&names);
            builder.labels()
        })
    } else {
        Box::new(move |labels| {
            let mut builder = LabelsBuilder::new(labels.clone());
            let names: Vec<&str> = grouping.iter().map(String::as_str).collect();
            builder.keep(&names);
            builder.labels()
        })
    }
}

pub trait AggregationGroup: Send {
    fn accumulate_series(
        &mut self,
        data: &mut InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
        emit_annotation: &EmitAnnotationFunc,
        remaining_series_in_group: usize,
        mutating_data_allowed: bool,
    ) -> Result<(), Error>;

    fn compute_output_series(
        &mut self,
        param: &ScalarData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(InstantVectorSeriesData, bool), Error>;

    fn close(&mut self, tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker);
}

pub type GroupFactory = Box<dyn Fn() -> Box<dyn AggregationGroup> + Send + Sync>;

pub struct AggregationGroupFactory {
    producer: GroupFactory,
    struct_size: u64,
}

impl AggregationGroupFactory {
    pub fn new(producer: GroupFactory, struct_size: u64) -> Self {
        Self {
            producer,
            struct_size,
        }
    }

    pub fn create(&self) -> Box<dyn AggregationGroup> {
        (self.producer)()
    }

    /// Go's AggregationGroupFactory.StructSize: the reflected size of the concrete Go struct on
    /// 64-bit platforms. These values are fixed by the Go struct layouts, not by Rust's.
    pub fn struct_size(&self) -> u64 {
        self.struct_size
    }
}

const GO_SLICE_SIZE: u64 = 24;
const GO_POINTER_SIZE: u64 = 8;
const GO_FUNC_SIZE: u64 = 8;
const AVG_STRUCT_SIZE: u64 = 8 * GO_SLICE_SIZE + 8 + 2 * GO_POINTER_SIZE;
const SUM_STRUCT_SIZE: u64 = 5 * GO_SLICE_SIZE + 8 + GO_POINTER_SIZE;
const COUNT_STRUCT_SIZE: u64 = GO_SLICE_SIZE + GO_FUNC_SIZE;
const MIN_MAX_STRUCT_SIZE: u64 = 2 * GO_SLICE_SIZE + GO_FUNC_SIZE + GO_POINTER_SIZE;
const STDDEV_STRUCT_SIZE: u64 = 3 * GO_SLICE_SIZE + 8;
const QUANTILE_STRUCT_SIZE: u64 = GO_SLICE_SIZE;

pub fn factory_for(op: ItemType) -> Option<AggregationGroupFactory> {
    match op {
        ItemType::Avg => Some(AggregationGroupFactory::new(
            Box::new(|| Box::new(AvgAggregationGroup::default())),
            AVG_STRUCT_SIZE,
        )),
        ItemType::Count => Some(AggregationGroupFactory::new(
            Box::new(|| Box::new(CountGroupAggregationGroup::new(true))),
            COUNT_STRUCT_SIZE,
        )),
        ItemType::Group => Some(AggregationGroupFactory::new(
            Box::new(|| Box::new(CountGroupAggregationGroup::new(false))),
            COUNT_STRUCT_SIZE,
        )),
        ItemType::Max => Some(AggregationGroupFactory::new(
            Box::new(|| Box::new(MinMaxAggregationGroup::new(true))),
            MIN_MAX_STRUCT_SIZE,
        )),
        ItemType::Min => Some(AggregationGroupFactory::new(
            Box::new(|| Box::new(MinMaxAggregationGroup::new(false))),
            MIN_MAX_STRUCT_SIZE,
        )),
        ItemType::Quantile => Some(AggregationGroupFactory::new(
            Box::new(|| Box::new(QuantileAggregationGroup::default())),
            QUANTILE_STRUCT_SIZE,
        )),
        ItemType::Stddev => Some(AggregationGroupFactory::new(
            Box::new(|| Box::new(StddevStdvarAggregationGroup::new(true))),
            STDDEV_STRUCT_SIZE,
        )),
        ItemType::Stdvar => Some(AggregationGroupFactory::new(
            Box::new(|| Box::new(StddevStdvarAggregationGroup::new(false))),
            STDDEV_STRUCT_SIZE,
        )),
        ItemType::Sum => Some(AggregationGroupFactory::new(
            Box::new(|| Box::new(SumAggregationGroup::default())),
            SUM_STRUCT_SIZE,
        )),
        _ => None,
    }
}

pub struct HistogramCounterResetTracker {
    hints: Vec<CounterResetHint>,
}

impl HistogramCounterResetTracker {
    pub fn new(size: usize) -> Self {
        Self {
            hints: vec![CounterResetHint::UnknownCounterReset; size],
        }
    }

    pub fn new_tracked(
        size: usize,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<Self, Error> {
        Ok(Self {
            hints: crate::types::pool::get_counter_reset_hint_slice(size, tracker)?,
        })
    }

    pub fn close(&mut self, tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker) {
        crate::types::pool::put_counter_reset_hint_slice(&mut self.hints, tracker);
    }

    pub fn init(&mut self, output_idx: i64, hint: CounterResetHint) {
        self.hints[output_idx as usize] = hint;
    }

    pub fn check_counter_reset_conflicts(
        &mut self,
        output_idx: i64,
        hint: CounterResetHint,
    ) -> bool {
        let slot = &mut self.hints[output_idx as usize];
        let existing = *slot;
        if existing == hint {
            return false;
        }
        match hint {
            CounterResetHint::NotCounterReset => {
                if existing == CounterResetHint::CounterReset {
                    return true;
                }
                *slot = hint;
            }
            CounterResetHint::CounterReset => {
                if existing == CounterResetHint::NotCounterReset {
                    return true;
                }
                *slot = hint;
            }
            _ => {}
        }
        false
    }
}

pub fn emit_histogram_ignored(op: &str, emit: &EmitAnnotationFunc) {
    let name = op.to_string();
    emit(Box::new(move |_, pos| {
        annotations::new_histogram_ignored_in_aggregation_info(&name, pos)
    }));
}

pub fn emit_counter_reset_collision(emit: &EmitAnnotationFunc) {
    emit(Box::new(|_, pos| {
        annotations::new_histogram_counter_reset_collision_warning(
            pos,
            HistogramOperation::Aggregation,
        )
    }));
}

pub fn emit_mismatched_custom_buckets(emit: &EmitAnnotationFunc) {
    emit(Box::new(|_, pos| {
        annotations::new_mismatched_custom_buckets_histograms_info(
            pos,
            HistogramOperation::Aggregation,
        )
    }));
}

pub fn emit_mixed_floats_histograms(
    annotations: &mut Annotations,
    pos: mimir_promql::posrange::PositionRange,
    already_emitted: &mut bool,
) {
    if *already_emitted {
        return;
    }
    annotations.add(annotations::new_mixed_floats_histograms_agg_warning(pos));
    *already_emitted = true;
}

pub fn histogram_error_to_annotation(
    err: &mimir_tsdb::chunkenc::HistogramValidationError,
    emit: &EmitAnnotationFunc,
) -> Result<(), Error> {
    if err.kind == HistogramErrorKind::IncompatibleSchema {
        emit(Box::new(|_, pos| {
            annotations::new_mixed_exponential_custom_histograms_warning("", pos)
        }));
        Ok(())
    } else {
        Err(Error::Message(err.to_string()))
    }
}

pub fn remove_sentinel(values: &mut [Option<Arc<FloatHistogram>>]) {
    for value in values {
        if value.as_ref().is_some_and(is_invalid_combination) {
            *value = None;
        }
    }
}

static INVALID_COMBINATION: std::sync::LazyLock<Arc<FloatHistogram>> =
    std::sync::LazyLock::new(|| Arc::new(FloatHistogram::default()));

pub fn invalid_combination() -> Arc<FloatHistogram> {
    Arc::clone(&INVALID_COMBINATION)
}

pub fn is_invalid_combination(h: &Arc<FloatHistogram>) -> bool {
    Arc::ptr_eq(h, &INVALID_COMBINATION)
}

pub fn hpoint(t: i64, h: Arc<FloatHistogram>) -> HPoint {
    HPoint { t, h: Some(h) }
}

pub fn fpoint(t: i64, f: f64) -> FPoint {
    FPoint { t, f }
}

#[derive(Default)]
pub struct AvgAggregationGroup {
    floats: Vec<f64>,
    float_means: Vec<f64>,
    float_compensating_means: Vec<f64>,
    incremental_means: Vec<bool>,
    float_present: Vec<bool>,
    histograms: Vec<Option<Arc<FloatHistogram>>>,
    histogram_compensating_values: Vec<Option<Arc<FloatHistogram>>>,
    histogram_point_count: usize,
    group_series_counts: Vec<f64>,
    histogram_counter_reset_tracker: Option<HistogramCounterResetTracker>,
    temporary_histogram: Option<Arc<FloatHistogram>>,
}

impl AvgAggregationGroup {
    fn ensure_floats(
        &mut self,
        step_count: usize,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(), Error> {
        if self.floats.capacity() == 0 {
            self.floats = crate::types::pool::get_f64_slice(step_count, tracker)?;
            self.float_compensating_means = crate::types::pool::get_f64_slice(step_count, tracker)?;
            let mut present = crate::types::pool::get_bool_slice(step_count, tracker)?;
            present.truncate(step_count);
            self.float_present = present;
        }
        Ok(())
    }

    fn ensure_histograms(
        &mut self,
        step_count: usize,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(), Error> {
        if self.histograms.capacity() == 0 {
            self.histograms = crate::types::pool::get_histogram_pointer_slice(step_count, tracker)?;
            self.histogram_compensating_values =
                crate::types::pool::get_histogram_pointer_slice(step_count, tracker)?;
            self.histogram_counter_reset_tracker = Some(HistogramCounterResetTracker::new_tracked(
                step_count, tracker,
            )?);
        }
        Ok(())
    }

    fn accumulate_floats(
        &mut self,
        data: &InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(), Error> {
        if !data.floats.is_empty() {
            self.ensure_floats(time_range.step_count, tracker)?;
        }
        for p in &data.floats {
            let idx = time_range.point_index(p.t) as usize;
            self.group_series_counts[idx] += 1.0;
            if !self.float_present[idx] {
                self.floats[idx] = p.f;
                self.float_present[idx] = true;
                continue;
            }

            if self.incremental_means.get(idx).copied() != Some(true) {
                let (new_v, new_c) = crate::floats::kahan_sum_inc(
                    p.f,
                    self.floats[idx],
                    self.float_compensating_means[idx],
                );
                if !new_v.is_infinite() {
                    self.floats[idx] = new_v;
                    self.float_compensating_means[idx] = new_c;
                    continue;
                }
                if self.float_means.capacity() == 0 {
                    self.float_means =
                        crate::types::pool::get_f64_slice(time_range.step_count, tracker)?;
                }
                if self.incremental_means.capacity() == 0 {
                    let mut inc =
                        crate::types::pool::get_bool_slice(time_range.step_count, tracker)?;
                    inc.truncate(time_range.step_count);
                    self.incremental_means = inc;
                }
                self.incremental_means[idx] = true;
                self.float_means[idx] = self.floats[idx] / (self.group_series_counts[idx] - 1.0);
                self.float_compensating_means[idx] /= self.group_series_counts[idx] - 1.0;
            }

            if self.float_means[idx].is_infinite() {
                if p.f.is_infinite() && (self.float_means[idx] > 0.0) == (p.f > 0.0) {
                    continue;
                }
                if !p.f.is_infinite() && !p.f.is_nan() {
                    continue;
                }
            }
            let current_mean = self.float_means[idx] + self.float_compensating_means[idx];
            let (mean, comp) = crate::floats::kahan_sum_inc(
                p.f / self.group_series_counts[idx] - current_mean / self.group_series_counts[idx],
                self.float_means[idx],
                self.float_compensating_means[idx],
            );
            self.float_means[idx] = mean;
            self.float_compensating_means[idx] = comp;
        }
        Ok(())
    }

    fn accumulate_histograms(
        &mut self,
        data: &mut InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
        emit: &EmitAnnotationFunc,
        mutating_allowed: bool,
    ) -> Result<(), Error> {
        if data.histograms.is_empty() {
            return Ok(());
        }
        self.ensure_histograms(time_range.step_count, tracker)?;
        for idx in 0..data.histograms.len() {
            let point = &data.histograms[idx];
            let output_idx = time_range.point_index(point.t) as usize;
            self.group_series_counts[output_idx] += 1.0;
            if self.histograms[output_idx]
                .as_ref()
                .is_some_and(is_invalid_combination)
            {
                continue;
            }
            let Some(h) = point.h.clone() else {
                continue;
            };
            if self.histograms[output_idx].is_none() {
                self.histograms[output_idx] = Some(if mutating_allowed {
                    h.clone()
                } else {
                    Arc::new((*h).clone())
                });
                if mutating_allowed {
                    data.histograms[idx].h = None;
                }
                self.histogram_point_count += 1;
                if let Some(tracker) = self.histogram_counter_reset_tracker.as_mut() {
                    tracker.init(output_idx as i64, h.counter_reset_hint);
                }
                continue;
            }
            if let Some(tracker) = self.histogram_counter_reset_tracker.as_mut() {
                if tracker.check_counter_reset_conflicts(output_idx as i64, h.counter_reset_hint) {
                    emit_counter_reset_collision(emit);
                }
            }

            let mut temporary = if mutating_allowed {
                h
            } else if let Some(mut temp) = self.temporary_histogram.take() {
                Arc::make_mut(&mut temp).clone_from(h.as_ref());
                temp
            } else {
                Arc::new((*h).clone())
            };
            let q =
                (self.group_series_counts[output_idx] - 1.0) / self.group_series_counts[output_idx];
            if let Some(comp) = self.histogram_compensating_values[output_idx].as_mut() {
                Arc::make_mut(comp).mul(q);
            }
            Arc::make_mut(&mut temporary).div(self.group_series_counts[output_idx]);
            let Some(mean) = self.histograms[output_idx].as_mut() else {
                continue;
            };
            Arc::make_mut(mean).mul(q);
            match mimir_tsdb::chunkenc::FloatHistogram::kahan_add(
                Arc::make_mut(mean),
                &temporary,
                self.histogram_compensating_values[output_idx]
                    .as_deref()
                    .cloned(),
            ) {
                Ok((comp, _, nhcb)) => {
                    self.histogram_compensating_values[output_idx] = Some(Arc::new(comp));
                    if nhcb {
                        emit_mismatched_custom_buckets(emit);
                    }
                }
                Err(err) => {
                    self.histograms[output_idx] = Some(invalid_combination());
                    self.histogram_point_count = self.histogram_point_count.saturating_sub(1);
                    histogram_error_to_annotation(&err, emit)?;
                    continue;
                }
            }
            self.temporary_histogram = Some(temporary);
        }
        Ok(())
    }

    fn reconcile_and_count_float_points(&mut self) -> (usize, bool) {
        let mut count = 0;
        let mut mixed = false;
        if !self.float_present.is_empty() && !self.histograms.is_empty() {
            for (idx, present) in self.float_present.iter_mut().enumerate() {
                if !*present {
                    continue;
                }
                if self.histograms[idx]
                    .as_ref()
                    .is_some_and(is_invalid_combination)
                {
                    *present = false;
                    self.histograms[idx] = None;
                    mixed = true;
                } else if self.histograms[idx].is_some() {
                    *present = false;
                    self.histograms[idx] = None;
                    self.histogram_point_count = self.histogram_point_count.saturating_sub(1);
                    mixed = true;
                } else {
                    count += 1;
                }
            }
        } else {
            count = self.float_present.iter().filter(|p| **p).count();
        }
        (count, mixed)
    }
}

impl AggregationGroup for AvgAggregationGroup {
    fn accumulate_series(
        &mut self,
        data: &mut InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
        emit_annotation: &EmitAnnotationFunc,
        _: usize,
        mutating_data_allowed: bool,
    ) -> Result<(), Error> {
        if data.floats.is_empty() && data.histograms.is_empty() {
            return Ok(());
        }
        if self.group_series_counts.capacity() == 0 {
            self.group_series_counts =
                crate::types::pool::get_f64_slice(time_range.step_count, tracker)?;
        }
        self.accumulate_floats(data, time_range, tracker)?;
        self.accumulate_histograms(
            data,
            time_range,
            tracker,
            emit_annotation,
            mutating_data_allowed,
        )
    }

    fn compute_output_series(
        &mut self,
        _: &ScalarData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(InstantVectorSeriesData, bool), Error> {
        let (float_count, mixed) = self.reconcile_and_count_float_points();
        let mut floats = if float_count > 0 {
            let mut out = crate::types::pool::get_fpoint_slice(float_count, tracker)?;
            for (idx, present) in self.float_present.iter().enumerate() {
                if *present {
                    let t = time_range.start_t + idx as i64 * time_range.interval_milliseconds;
                    let f = if self.incremental_means.get(idx).copied() == Some(true) {
                        self.float_means[idx] + self.float_compensating_means[idx]
                    } else {
                        (self.floats[idx] + self.float_compensating_means[idx])
                            / self.group_series_counts[idx]
                    };
                    out.push(fpoint(t, f));
                }
            }
            out
        } else {
            Vec::new()
        };
        let mut histograms = if self.histogram_point_count > 0 {
            let mut out =
                crate::types::pool::get_hpoint_slice(self.histogram_point_count, tracker)?;
            for idx in 0..self.histograms.len() {
                if let Some(mut h) = self.histograms[idx].take() {
                    if is_invalid_combination(&h) {
                        continue;
                    }
                    if let Some(comp) = self.histogram_compensating_values[idx].take() {
                        mimir_tsdb::chunkenc::FloatHistogram::add(Arc::make_mut(&mut h), &comp)
                            .map_err(|e| Error::Message(e.to_string()))?;
                    }
                    Arc::make_mut(&mut h).compact(0);
                    out.push(hpoint(
                        time_range.start_t + idx as i64 * time_range.interval_milliseconds,
                        h,
                    ));
                }
            }
            out
        } else {
            Vec::new()
        };
        let _ = &mut floats;
        let _ = &mut histograms;
        Ok((InstantVectorSeriesData { floats, histograms }, mixed))
    }

    fn close(&mut self, tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker) {
        crate::types::pool::put_f64_slice(&mut self.floats, tracker);
        crate::types::pool::put_f64_slice(&mut self.float_means, tracker);
        crate::types::pool::put_f64_slice(&mut self.float_compensating_means, tracker);
        crate::types::pool::put_bool_slice(&mut self.incremental_means, tracker);
        crate::types::pool::put_bool_slice(&mut self.float_present, tracker);
        crate::types::pool::put_histogram_pointer_slice(&mut self.histograms, tracker);
        crate::types::pool::put_histogram_pointer_slice(
            &mut self.histogram_compensating_values,
            tracker,
        );
        crate::types::pool::put_f64_slice(&mut self.group_series_counts, tracker);
        if let Some(tracker_state) = self.histogram_counter_reset_tracker.as_mut() {
            tracker_state.close(tracker);
        }
        self.histogram_counter_reset_tracker = None;
        self.temporary_histogram = None;
    }
}

#[derive(Default)]
pub struct CountGroupAggregationGroup {
    values: Vec<f64>,
    count: bool,
}

impl CountGroupAggregationGroup {
    pub fn new(count: bool) -> Self {
        Self {
            values: Vec::new(),
            count,
        }
    }
}

impl AggregationGroup for CountGroupAggregationGroup {
    fn accumulate_series(
        &mut self,
        data: &mut InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
        _: &EmitAnnotationFunc,
        _: usize,
        _: bool,
    ) -> Result<(), Error> {
        if (!data.floats.is_empty() || !data.histograms.is_empty()) && self.values.capacity() == 0 {
            self.values = crate::types::pool::get_f64_slice(time_range.step_count, tracker)?;
        }
        for p in &data.floats {
            let idx = time_range.point_index(p.t) as usize;
            if self.count {
                self.values[idx] += 1.0;
            } else {
                self.values[idx] = 1.0;
            }
        }
        for p in &data.histograms {
            let idx = time_range.point_index(p.t) as usize;
            if self.count {
                self.values[idx] += 1.0;
            } else {
                self.values[idx] = 1.0;
            }
        }
        Ok(())
    }

    fn compute_output_series(
        &mut self,
        _: &ScalarData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(InstantVectorSeriesData, bool), Error> {
        let count = self.values.iter().filter(|v| **v > 0.0).count();
        let mut floats = if count > 0 {
            let mut out = crate::types::pool::get_fpoint_slice(count, tracker)?;
            for (idx, value) in self.values.iter().enumerate() {
                if *value > 0.0 {
                    out.push(fpoint(
                        time_range.start_t + idx as i64 * time_range.interval_milliseconds,
                        *value,
                    ));
                }
            }
            out
        } else {
            Vec::new()
        };
        let _ = &mut floats;
        Ok((
            InstantVectorSeriesData {
                floats,
                histograms: Vec::new(),
            },
            false,
        ))
    }

    fn close(&mut self, tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker) {
        crate::types::pool::put_f64_slice(&mut self.values, tracker);
    }
}

pub struct MinMaxAggregationGroup {
    float_values: Vec<f64>,
    float_present: Vec<bool>,
    is_max: bool,
}

impl MinMaxAggregationGroup {
    pub fn new(is_max: bool) -> Self {
        Self {
            float_values: Vec::new(),
            float_present: Vec::new(),
            is_max,
        }
    }
}

impl AggregationGroup for MinMaxAggregationGroup {
    fn accumulate_series(
        &mut self,
        data: &mut InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
        emit_annotation: &EmitAnnotationFunc,
        _: usize,
        _: bool,
    ) -> Result<(), Error> {
        if !data.histograms.is_empty() {
            emit_histogram_ignored(if self.is_max { "max" } else { "min" }, emit_annotation);
        }
        if !data.floats.is_empty() && self.float_values.capacity() == 0 {
            self.float_values = crate::types::pool::get_f64_slice(time_range.step_count, tracker)?;
            let mut present = crate::types::pool::get_bool_slice(time_range.step_count, tracker)?;
            present.truncate(time_range.step_count);
            self.float_present = present;
        }
        for p in &data.floats {
            let idx = time_range.point_index(p.t) as usize;
            if !self.float_present[idx]
                || (self.is_max
                    && (p.f > self.float_values[idx] || self.float_values[idx].is_nan()))
                || (!self.is_max
                    && (p.f < self.float_values[idx] || self.float_values[idx].is_nan()))
            {
                self.float_values[idx] = p.f;
                self.float_present[idx] = true;
            }
        }
        Ok(())
    }

    fn compute_output_series(
        &mut self,
        _: &ScalarData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(InstantVectorSeriesData, bool), Error> {
        let count = self.float_present.iter().filter(|p| **p).count();
        let mut floats = if count > 0 {
            let mut out = crate::types::pool::get_fpoint_slice(count, tracker)?;
            for (idx, present) in self.float_present.iter().enumerate() {
                if *present {
                    out.push(fpoint(
                        time_range.start_t + idx as i64 * time_range.interval_milliseconds,
                        self.float_values[idx],
                    ));
                }
            }
            out
        } else {
            Vec::new()
        };
        let _ = &mut floats;
        Ok((
            InstantVectorSeriesData {
                floats,
                histograms: Vec::new(),
            },
            false,
        ))
    }

    fn close(&mut self, tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker) {
        crate::types::pool::put_f64_slice(&mut self.float_values, tracker);
        crate::types::pool::put_bool_slice(&mut self.float_present, tracker);
    }
}

#[derive(Default)]
pub struct StddevStdvarAggregationGroup {
    floats: Vec<f64>,
    float_means: Vec<f64>,
    group_series_counts: Vec<f64>,
    stddev: bool,
}

impl StddevStdvarAggregationGroup {
    pub fn new(stddev: bool) -> Self {
        Self {
            stddev,
            ..Self::default()
        }
    }
}

impl AggregationGroup for StddevStdvarAggregationGroup {
    fn accumulate_series(
        &mut self,
        data: &mut InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
        emit_annotation: &EmitAnnotationFunc,
        _: usize,
        _: bool,
    ) -> Result<(), Error> {
        if !data.histograms.is_empty() {
            emit_histogram_ignored(
                if self.stddev { "stddev" } else { "stdvar" },
                emit_annotation,
            );
        }
        if !data.floats.is_empty() && self.floats.capacity() == 0 {
            self.floats = crate::types::pool::get_f64_slice(time_range.step_count, tracker)?;
            self.float_means = crate::types::pool::get_f64_slice(time_range.step_count, tracker)?;
            self.group_series_counts =
                crate::types::pool::get_f64_slice(time_range.step_count, tracker)?;
        }
        for p in &data.floats {
            let idx = time_range.point_index(p.t) as usize;
            self.group_series_counts[idx] += 1.0;
            let delta = p.f - self.float_means[idx];
            self.float_means[idx] += delta / self.group_series_counts[idx];
            self.floats[idx] += delta * (p.f - self.float_means[idx]);
        }
        Ok(())
    }

    fn compute_output_series(
        &mut self,
        _: &ScalarData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(InstantVectorSeriesData, bool), Error> {
        let count = self
            .group_series_counts
            .iter()
            .filter(|count| **count > 0.0)
            .count();
        let mut floats = if count > 0 {
            let mut out = crate::types::pool::get_fpoint_slice(count, tracker)?;
            for (idx, count) in self.group_series_counts.iter().enumerate() {
                if *count > 0.0 {
                    let value = if self.stddev {
                        (self.floats[idx] / *count).sqrt()
                    } else {
                        self.floats[idx] / *count
                    };
                    out.push(fpoint(
                        time_range.start_t + idx as i64 * time_range.interval_milliseconds,
                        value,
                    ));
                }
            }
            out
        } else {
            Vec::new()
        };
        let _ = &mut floats;
        Ok((
            InstantVectorSeriesData {
                floats,
                histograms: Vec::new(),
            },
            false,
        ))
    }

    fn close(&mut self, tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker) {
        crate::types::pool::put_f64_slice(&mut self.floats, tracker);
        crate::types::pool::put_f64_slice(&mut self.float_means, tracker);
        crate::types::pool::put_f64_slice(&mut self.group_series_counts, tracker);
    }
}

#[derive(Default)]
pub struct QuantileAggregationGroup {
    groups: Vec<Vec<f64>>,
}

impl AggregationGroup for QuantileAggregationGroup {
    fn accumulate_series(
        &mut self,
        data: &mut InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
        emit_annotation: &EmitAnnotationFunc,
        remaining_series_in_group: usize,
        _: bool,
    ) -> Result<(), Error> {
        if !data.histograms.is_empty() {
            emit_histogram_ignored("quantile", emit_annotation);
        }
        if data.floats.is_empty() {
            return Ok(());
        }
        if self.groups.capacity() == 0 {
            self.groups =
                crate::types::pool::get_quantile_group_slices(time_range.step_count, tracker)?;
        }
        for p in &data.floats {
            let idx = time_range.point_index(p.t) as usize;
            if self.groups[idx].capacity() == 0 {
                self.groups[idx] =
                    crate::types::pool::get_f64_slice_empty(remaining_series_in_group, tracker)?;
            }
            crate::types::pool::push_f64_tracked(&mut self.groups[idx], p.f, tracker)?;
        }
        Ok(())
    }

    fn compute_output_series(
        &mut self,
        param: &ScalarData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(InstantVectorSeriesData, bool), Error> {
        let mut floats = crate::types::pool::get_fpoint_slice(time_range.step_count, tracker)?;
        for (idx, values) in self.groups.iter_mut().enumerate() {
            if values.is_empty() {
                continue;
            }
            let q = param.samples.get(idx).map_or(f64::NAN, |p| p.f);
            floats.push(fpoint(
                time_range.start_t + idx as i64 * time_range.interval_milliseconds,
                crate::floats::quantile(q, values),
            ));
        }
        Ok((
            InstantVectorSeriesData {
                floats,
                histograms: Vec::new(),
            },
            false,
        ))
    }

    fn close(&mut self, tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker) {
        crate::types::pool::put_quantile_group_slices(&mut self.groups, tracker);
    }
}

#[derive(Default)]
pub struct SumAggregationGroup {
    float_sums: Vec<f64>,
    float_compensating_values: Vec<f64>,
    float_present: Vec<bool>,
    histogram_sums: Vec<Option<Arc<FloatHistogram>>>,
    histogram_compensating_values: Vec<Option<Arc<FloatHistogram>>>,
    histogram_point_count: usize,
    histogram_counter_reset_tracker: Option<HistogramCounterResetTracker>,
}

impl SumAggregationGroup {
    fn ensure_floats(
        &mut self,
        step_count: usize,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(), Error> {
        if self.float_sums.capacity() == 0 {
            self.float_sums = crate::types::pool::get_f64_slice(step_count, tracker)?;
            self.float_compensating_values =
                crate::types::pool::get_f64_slice(step_count, tracker)?;
            let mut present = crate::types::pool::get_bool_slice(step_count, tracker)?;
            present.truncate(step_count);
            self.float_present = present;
        }
        Ok(())
    }

    fn ensure_histograms(
        &mut self,
        step_count: usize,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(), Error> {
        if self.histogram_sums.capacity() == 0 {
            self.histogram_sums =
                crate::types::pool::get_histogram_pointer_slice(step_count, tracker)?;
            self.histogram_compensating_values =
                crate::types::pool::get_histogram_pointer_slice(step_count, tracker)?;
            self.histogram_counter_reset_tracker = Some(HistogramCounterResetTracker::new_tracked(
                step_count, tracker,
            )?);
        }
        Ok(())
    }

    fn accumulate_floats(
        &mut self,
        data: &InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(), Error> {
        if !data.floats.is_empty() {
            self.ensure_floats(time_range.step_count, tracker)?;
        }
        for p in &data.floats {
            let idx = time_range.point_index(p.t) as usize;
            let (sum, comp) = crate::floats::kahan_sum_inc(
                p.f,
                self.float_sums[idx],
                self.float_compensating_values[idx],
            );
            self.float_sums[idx] = sum;
            self.float_compensating_values[idx] = comp;
            self.float_present[idx] = true;
        }
        Ok(())
    }

    fn accumulate_histograms(
        &mut self,
        data: &mut InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
        emit: &EmitAnnotationFunc,
        mutating_allowed: bool,
    ) -> Result<(), Error> {
        if data.histograms.is_empty() {
            return Ok(());
        }
        self.ensure_histograms(time_range.step_count, tracker)?;
        for idx in 0..data.histograms.len() {
            let point = &data.histograms[idx];
            let output_idx = time_range.point_index(point.t) as usize;
            if self.histogram_sums[output_idx]
                .as_ref()
                .is_some_and(is_invalid_combination)
            {
                continue;
            }
            let Some(h) = point.h.clone() else {
                continue;
            };
            if self.histogram_sums[output_idx].is_none() {
                self.histogram_sums[output_idx] = Some(if mutating_allowed {
                    h.clone()
                } else {
                    Arc::new((*h).clone())
                });
                if mutating_allowed {
                    data.histograms[idx].h = None;
                }
                self.histogram_point_count += 1;
                if let Some(tracker) = self.histogram_counter_reset_tracker.as_mut() {
                    tracker.init(output_idx as i64, h.counter_reset_hint);
                }
                continue;
            }
            if let Some(tracker) = self.histogram_counter_reset_tracker.as_mut() {
                if tracker.check_counter_reset_conflicts(output_idx as i64, h.counter_reset_hint) {
                    emit_counter_reset_collision(emit);
                }
            }
            let Some(sum) = self.histogram_sums[output_idx].as_mut() else {
                continue;
            };
            match mimir_tsdb::chunkenc::FloatHistogram::kahan_add(
                Arc::make_mut(sum),
                &h,
                self.histogram_compensating_values[output_idx]
                    .as_deref()
                    .cloned(),
            ) {
                Ok((comp, _, nhcb)) => {
                    self.histogram_compensating_values[output_idx] = Some(Arc::new(comp));
                    if nhcb {
                        emit_mismatched_custom_buckets(emit);
                    }
                }
                Err(err) => {
                    self.histogram_sums[output_idx] = Some(invalid_combination());
                    self.histogram_point_count = self.histogram_point_count.saturating_sub(1);
                    histogram_error_to_annotation(&err, emit)?;
                }
            }
        }
        Ok(())
    }

    fn reconcile_and_count_float_points(&mut self) -> (usize, bool) {
        let mut count = 0;
        let mut mixed = false;
        if !self.float_present.is_empty() && !self.histogram_sums.is_empty() {
            for (idx, present) in self.float_present.iter_mut().enumerate() {
                if !*present {
                    continue;
                }
                if self.histogram_sums[idx]
                    .as_ref()
                    .is_some_and(is_invalid_combination)
                {
                    *present = false;
                    self.histogram_sums[idx] = None;
                    mixed = true;
                } else if self.histogram_sums[idx].is_some() {
                    *present = false;
                    self.histogram_sums[idx] = None;
                    self.histogram_point_count = self.histogram_point_count.saturating_sub(1);
                    mixed = true;
                } else {
                    count += 1;
                }
            }
        } else {
            count = self.float_present.iter().filter(|p| **p).count();
        }
        (count, mixed)
    }
}

impl AggregationGroup for SumAggregationGroup {
    fn accumulate_series(
        &mut self,
        data: &mut InstantVectorSeriesData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
        emit_annotation: &EmitAnnotationFunc,
        _: usize,
        mutating_data_allowed: bool,
    ) -> Result<(), Error> {
        if data.floats.is_empty() && data.histograms.is_empty() {
            return Ok(());
        }
        self.accumulate_floats(data, time_range, tracker)?;
        self.accumulate_histograms(
            data,
            time_range,
            tracker,
            emit_annotation,
            mutating_data_allowed,
        )
    }

    fn compute_output_series(
        &mut self,
        _: &ScalarData,
        time_range: &QueryTimeRange,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<(InstantVectorSeriesData, bool), Error> {
        let (float_count, mixed) = self.reconcile_and_count_float_points();
        let mut floats = if float_count > 0 {
            let mut out = crate::types::pool::get_fpoint_slice(float_count, tracker)?;
            for (idx, present) in self.float_present.iter().enumerate() {
                if *present {
                    out.push(fpoint(
                        time_range.start_t + idx as i64 * time_range.interval_milliseconds,
                        self.float_sums[idx] + self.float_compensating_values[idx],
                    ));
                }
            }
            out
        } else {
            Vec::new()
        };
        let mut histograms = if self.histogram_point_count > 0 {
            let mut out =
                crate::types::pool::get_hpoint_slice(self.histogram_point_count, tracker)?;
            for idx in 0..self.histogram_sums.len() {
                if let Some(mut h) = self.histogram_sums[idx].take() {
                    if is_invalid_combination(&h) {
                        continue;
                    }
                    if let Some(comp) = self.histogram_compensating_values[idx].take() {
                        mimir_tsdb::chunkenc::FloatHistogram::add(Arc::make_mut(&mut h), &comp)
                            .map_err(|e| Error::Message(e.to_string()))?;
                    }
                    Arc::make_mut(&mut h).compact(0);
                    out.push(hpoint(
                        time_range.start_t + idx as i64 * time_range.interval_milliseconds,
                        h,
                    ));
                }
            }
            out
        } else {
            Vec::new()
        };
        let _ = &mut floats;
        let _ = &mut histograms;
        Ok((InstantVectorSeriesData { floats, histograms }, mixed))
    }

    fn close(&mut self, tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker) {
        crate::types::pool::put_f64_slice(&mut self.float_sums, tracker);
        crate::types::pool::put_f64_slice(&mut self.float_compensating_values, tracker);
        crate::types::pool::put_bool_slice(&mut self.float_present, tracker);
        crate::types::pool::put_histogram_pointer_slice(&mut self.histogram_sums, tracker);
        crate::types::pool::put_histogram_pointer_slice(
            &mut self.histogram_compensating_values,
            tracker,
        );
        if let Some(tracker_state) = self.histogram_counter_reset_tracker.as_mut() {
            tracker_state.close(tracker);
        }
        self.histogram_counter_reset_tracker = None;
    }
}

pub fn aggregator_not_supported(op: ItemType) -> Error {
    Error::NotSupported(format!(
        "{}: aggregation operation with '{}'",
        crate::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE,
        op.as_str()
    ))
}

pub fn point_index_time(time_range: &QueryTimeRange, idx: usize) -> i64 {
    time_range.start_t + idx as i64 * time_range.interval_milliseconds
}

pub fn ensure_metric_name_grouping(grouping: &mut Vec<String>, without: bool) {
    if without {
        grouping.push(METRIC_NAME.to_string());
    }
    grouping.sort();
}

pub fn labels_bytes(labels: &Labels) -> Vec<u8> {
    let mut bytes = Vec::new();
    labels.bytes(&mut bytes);
    bytes
}

pub fn is_invalid_combination_arc(h: &Arc<FloatHistogram>) -> bool {
    is_invalid_combination(h)
}

pub fn empty_emit() -> EmitAnnotationFunc {
    Box::new(|_| {})
}
