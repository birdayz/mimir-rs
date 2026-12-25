//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations/topkbottomk/range_query.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;

use super::topk_bottomk::{
    bottomk_less, get_f64_slice, get_usize_slice, put_f64_slice, put_usize_slice, topk_less,
};
use crate::operators::aggregations::common::group_labels_bytes_func;
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{
    append_series_metadata, FPoint, InstantVectorSeriesData, QueryTimeRange, SeriesMetadata,
};
use crate::types::operator::{
    InstantVectorOperator, Operator, PrepareParams, ScalarOperator, SeriesOperator,
};
use crate::types::pool::{
    get_bool_slice, get_fpoint_slice, get_int_slice, get_series_metadata_slice, put_bool_slice,
    put_fpoint_slice, put_hpoint_slice, put_int_slice, put_series_metadata_slice,
};

fn put_series_data(
    data: InstantVectorSeriesData,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) {
    let mut floats = data.floats;
    let mut histograms = data.histograms;
    put_fpoint_slice(&mut floats, tracker);
    put_hpoint_slice(&mut histograms, tracker);
}

fn put_values(
    values: &mut Vec<f64>,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) {
    put_f64_slice(values, tracker);
}

fn put_series_indices(
    indices: &mut Vec<usize>,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) {
    put_usize_slice(indices, tracker);
}

#[derive(Clone, Default)]
struct RangeQuerySeries {
    point_count: usize,
    should_return_point: Vec<bool>,
    values: Vec<f64>,
}

#[derive(Clone, Default)]
struct RangeQueryGroup {
    last_series_index: isize,
    total_series: usize,
    series: Vec<RangeQuerySeries>,
    series_for_timestamps: Vec<Vec<usize>>,
}

pub struct RangeQuery {
    inner: Box<dyn InstantVectorOperator>,
    param: Box<dyn ScalarOperator>,
    time_range: QueryTimeRange,
    grouping: Vec<String>,
    without: bool,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    is_topk: bool,
    expression_position: PositionRange,
    k: Vec<i64>,
    remaining_inner_series_to_group: Vec<usize>,
    remaining_groups: Vec<usize>,
    groups: Vec<RangeQueryGroup>,
    current_group: Option<usize>,
    series_index_in_current_group: usize,
    annotations: Annotations,
    have_emitted_ignored_histograms_annotation: bool,
}

impl RangeQuery {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        param: Box<dyn ScalarOperator>,
        time_range: QueryTimeRange,
        grouping: Vec<String>,
        without: bool,
        is_topk: bool,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            inner,
            param,
            time_range,
            grouping,
            without,
            tracker,
            is_topk,
            expression_position,
            k: Vec::new(),
            remaining_inner_series_to_group: Vec::new(),
            remaining_groups: Vec::new(),
            groups: Vec::new(),
            current_group: None,
            series_index_in_current_group: 0,
            annotations: Annotations::new(),
            have_emitted_ignored_histograms_annotation: false,
        }
    }

    fn function_name(&self) -> &'static str {
        if self.is_topk {
            "topk"
        } else {
            "bottomk"
        }
    }

    fn get_k(&mut self) -> Result<(), Error> {
        let mut param = self.param.get_values()?;
        let k = match get_int_slice(self.time_range.step_count, &self.tracker) {
            Ok(k) => k,
            Err(err) => {
                put_fpoint_slice(&mut param.samples, &self.tracker);
                return Err(err.into());
            }
        };
        self.k = k;
        for step in 0..self.time_range.step_count {
            let value = param.samples.get(step).map(|p| p.f).unwrap_or(f64::NAN);
            if value.is_nan() {
                put_fpoint_slice(&mut param.samples, &self.tracker);
                return Err(format!("parameter value is NaN for {}", self.function_name()).into());
            }
            if !super::topk_bottomk::convertible_to_int64(value) {
                put_fpoint_slice(&mut param.samples, &self.tracker);
                return Err(format!(
                    "scalar parameter {} for {} overflows int64",
                    super::topk_bottomk::format_parameter_value(value),
                    self.function_name()
                )
                .into());
            }
            self.k.push((value as i64).max(0));
        }
        put_fpoint_slice(&mut param.samples, &self.tracker);
        Ok(())
    }

    fn emit_ignored_histograms_annotation(&mut self) {
        if self.have_emitted_ignored_histograms_annotation {
            return;
        }
        self.annotations.add(
            crate::types::annotations::new_histogram_ignored_in_aggregation_info(
                self.function_name(),
                self.expression_position,
            ),
        );
        self.have_emitted_ignored_histograms_annotation = true;
    }

    fn less(&self, i: f64, j: f64) -> bool {
        if self.is_topk {
            topk_less(i, j)
        } else {
            bottomk_less(i, j)
        }
    }

    fn ensure_current_group_populated(&mut self) -> Result<(), Error> {
        if self.current_group.is_some() {
            return Ok(());
        }
        if self.remaining_groups.is_empty() {
            return Err(Error::Eos);
        }
        let group_idx = self.remaining_groups.remove(0);
        self.current_group = Some(group_idx);
        while self.groups[group_idx].series.len() < self.groups[group_idx].total_series {
            crate::evaluator::cancellation::check()?;
            self.read_next_series()?;
        }
        Ok(())
    }

    fn construct_output_series(
        &mut self,
        group_idx: usize,
        series_idx: usize,
    ) -> Result<InstantVectorSeriesData, Error> {
        let series = &self.groups[group_idx].series[series_idx];
        if series.point_count == 0 {
            return Ok(InstantVectorSeriesData::default());
        }
        let mut floats = get_fpoint_slice(series.point_count, &self.tracker)?;
        for (idx, should_return) in series.should_return_point.iter().enumerate() {
            if *should_return {
                floats.push(FPoint {
                    t: self.time_range.index_time(idx as i64),
                    f: series.values[idx],
                });
            }
        }
        Ok(InstantVectorSeriesData {
            floats,
            histograms: Vec::new(),
        })
    }

    fn read_next_series(&mut self) -> Result<(), Error> {
        let data = self.inner.next_series()?;
        if !data.histograms.is_empty() {
            self.emit_ignored_histograms_annotation();
        }
        let group_idx = self.remaining_inner_series_to_group.remove(0);
        self.accumulate_into_group(group_idx, &data)?;
        put_series_data(data, &self.tracker);
        Ok(())
    }

    fn accumulate_into_group(
        &mut self,
        group_idx: usize,
        data: &InstantVectorSeriesData,
    ) -> Result<(), Error> {
        let series_index = self.groups[group_idx].series.len();
        if self.groups[group_idx].series_for_timestamps.is_empty() {
            self.groups[group_idx].series_for_timestamps =
                vec![Vec::new(); self.time_range.step_count];
        }
        self.groups[group_idx]
            .series
            .push(RangeQuerySeries::default());
        for point in &data.floats {
            let timestamp_index = self.time_range.point_index(point.t) as usize;
            let limit = self.k[timestamp_index];
            if limit == 0 {
                continue;
            }
            if self.groups[group_idx].series_for_timestamps[timestamp_index].is_empty() {
                let max_possible = limit.min(self.groups[group_idx].total_series as i64) as usize;
                self.groups[group_idx].series_for_timestamps[timestamp_index] =
                    get_usize_slice(max_possible, &self.tracker)?;
            }
            self.accumulate_point_into_group(
                group_idx,
                timestamp_index,
                point.f,
                limit,
                series_index,
            )?;
        }
        Ok(())
    }

    fn accumulate_point_into_group(
        &mut self,
        group_idx: usize,
        timestamp_index: usize,
        value: f64,
        limit: i64,
        series_index: usize,
    ) -> Result<(), Error> {
        if (self.groups[group_idx].series_for_timestamps[timestamp_index].len() as i64) < limit {
            self.ensure_series_slices(group_idx, series_index, timestamp_index)?;
            self.groups[group_idx].series[series_index].point_count += 1;
            self.groups[group_idx].series[series_index].should_return_point[timestamp_index] = true;
            self.groups[group_idx].series[series_index].values[timestamp_index] = value;
            self.groups[group_idx].series_for_timestamps[timestamp_index].push(series_index);
            let last = self.groups[group_idx].series_for_timestamps[timestamp_index].len() - 1;
            self.heap_up(group_idx, timestamp_index, last);
            return Ok(());
        }

        let worst_series_index = self.groups[group_idx].series_for_timestamps[timestamp_index][0];
        let current_worst =
            self.groups[group_idx].series[worst_series_index].values[timestamp_index];
        if value.is_nan() {
            return Ok(());
        }
        if self.is_topk && value <= current_worst && !current_worst.is_nan() {
            return Ok(());
        }
        if !self.is_topk && value >= current_worst && !current_worst.is_nan() {
            return Ok(());
        }

        self.ensure_series_slices(group_idx, series_index, timestamp_index)?;
        self.groups[group_idx].series[series_index].point_count += 1;
        self.groups[group_idx].series[series_index].should_return_point[timestamp_index] = true;
        self.groups[group_idx].series[series_index].values[timestamp_index] = value;
        self.groups[group_idx].series_for_timestamps[timestamp_index][0] = series_index;
        if limit != 1 {
            self.heap_down(group_idx, timestamp_index, 0);
        }

        let previous = &mut self.groups[group_idx].series[worst_series_index];
        previous.point_count = previous.point_count.saturating_sub(1);
        if previous.point_count == 0 {
            let mut should_return_point = std::mem::take(&mut previous.should_return_point);
            put_bool_slice(&mut should_return_point, &self.tracker);
            let mut values = std::mem::take(&mut previous.values);
            put_values(&mut values, &self.tracker);
        } else {
            previous.should_return_point[timestamp_index] = false;
        }
        Ok(())
    }

    fn ensure_series_slices(
        &mut self,
        group_idx: usize,
        series_index: usize,
        _timestamp_index: usize,
    ) -> Result<(), Error> {
        if self.groups[group_idx].series[series_index]
            .should_return_point
            .is_empty()
        {
            self.groups[group_idx].series[series_index].should_return_point =
                get_bool_slice(self.time_range.step_count, &self.tracker)?;
            self.groups[group_idx].series[series_index].values =
                get_f64_slice(self.time_range.step_count, &self.tracker)?;
        }
        let series = &mut self.groups[group_idx].series[series_index];
        series
            .should_return_point
            .resize(self.time_range.step_count, false);
        series.values.resize(self.time_range.step_count, f64::NAN);
        Ok(())
    }

    fn heap_up(&mut self, group_idx: usize, timestamp_index: usize, mut idx: usize) {
        while idx > 0 {
            let parent = (idx - 1) / 2;
            let child_series = self.groups[group_idx].series_for_timestamps[timestamp_index][idx];
            let parent_series =
                self.groups[group_idx].series_for_timestamps[timestamp_index][parent];
            let child_value = self.groups[group_idx].series[child_series].values[timestamp_index];
            let parent_value = self.groups[group_idx].series[parent_series].values[timestamp_index];
            if !self.less(child_value, parent_value) {
                break;
            }
            self.groups[group_idx].series_for_timestamps[timestamp_index].swap(idx, parent);
            idx = parent;
        }
    }

    fn heap_down(&mut self, group_idx: usize, timestamp_index: usize, i0: usize) {
        let n = self.groups[group_idx].series_for_timestamps[timestamp_index].len();
        let value_at = |this: &Self, pos: usize| {
            let series = this.groups[group_idx].series_for_timestamps[timestamp_index][pos];
            this.groups[group_idx].series[series].values[timestamp_index]
        };
        let mut i = i0;
        loop {
            let j1 = 2 * i + 1;
            if j1 >= n {
                break;
            }
            let mut j = j1;
            let j2 = j1 + 1;
            if j2 < n && self.less(value_at(self, j2), value_at(self, j1)) {
                j = j2;
            }
            if !self.less(value_at(self, j), value_at(self, i)) {
                break;
            }
            self.groups[group_idx].series_for_timestamps[timestamp_index].swap(i, j);
            i = j;
        }
    }

    fn return_series_to_pool(&mut self, group_idx: usize, series_idx: usize) {
        let series = &mut self.groups[group_idx].series[series_idx];
        let mut should = std::mem::take(&mut series.should_return_point);
        put_bool_slice(&mut should, &self.tracker);
        put_values(&mut series.values, &self.tracker);
    }

    fn return_group_to_pool(&mut self, group_idx: usize) {
        let mut group = std::mem::take(&mut self.groups[group_idx]);
        for timestamps in &mut group.series_for_timestamps {
            put_series_indices(timestamps, &self.tracker);
        }
    }

    fn return_group_and_series_to_pool(&mut self, group_idx: usize, first_series_idx: usize) {
        for idx in first_series_idx..self.groups[group_idx].series.len() {
            self.return_series_to_pool(group_idx, idx);
        }
        self.return_group_to_pool(group_idx);
    }
}

impl Operator for RangeQuery {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.inner.close();
        self.param.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker.clone())?;
        self.param.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()?;
        self.param.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        let mut k = std::mem::take(&mut self.k);
        put_int_slice(&mut k, &self.tracker);
        if let Some(group_idx) = self.current_group.take() {
            let remaining = self.series_index_in_current_group;
            for idx in remaining..self.groups[group_idx].series.len() {
                self.return_series_to_pool(group_idx, idx);
            }
            self.return_group_to_pool(group_idx);
        }
        for group_idx in std::mem::take(&mut self.remaining_groups) {
            self.return_group_and_series_to_pool(group_idx, 0);
        }
        let inner = self.inner.finished_reading();
        let param = self.param.finished_reading();
        inner?;
        param
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let (mut stats, mut annotations) = self.inner.finalize()?;
        let (param_stats, param_annotations) = self.param.finalize()?;
        stats.add(&param_stats)?;
        annotations.merge(&param_annotations);
        self.annotations.merge(&annotations);
        Ok((stats, self.annotations.clone()))
    }
}

impl SeriesOperator for RangeQuery {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.get_k()?;
        let mut inner = self.inner.series_metadata(matchers, self.tracker.clone())?;
        let group_key = group_labels_bytes_func(&self.grouping, self.without);
        let mut groups: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        self.remaining_inner_series_to_group = Vec::with_capacity(inner.len());
        for (idx, metadata) in inner.iter().enumerate() {
            crate::evaluator::cancellation::check_every(idx)?;
            let key = group_key(&metadata.labels);
            let group_idx = *groups.entry(key).or_insert_with(|| {
                self.groups.push(RangeQueryGroup::default());
                self.groups.len() - 1
            });
            let group = &mut self.groups[group_idx];
            group.total_series += 1;
            group.last_series_index = idx as isize;
            self.remaining_inner_series_to_group.push(group_idx);
        }
        self.remaining_groups = groups.values().copied().collect();
        self.remaining_groups
            .sort_by_key(|idx| self.groups[*idx].last_series_index);
        let mut order: Vec<usize> = (0..inner.len()).collect();
        let series_to_groups = self.remaining_inner_series_to_group.clone();
        let groups = self.groups.clone();
        order.sort_by_key(|idx| groups[series_to_groups[*idx]].last_series_index);
        let mut sorted = get_series_metadata_slice(inner.len(), &self.tracker)?;
        let result = append_series_metadata(&mut sorted, &inner, &self.tracker);
        put_series_metadata_slice(&mut inner, &self.tracker);
        result?;
        let ordered_metadata: Vec<_> = order.into_iter().map(|idx| sorted[idx].clone()).collect();
        let mut reordered = get_series_metadata_slice(ordered_metadata.len(), &self.tracker)?;
        let reorder_result =
            append_series_metadata(&mut reordered, &ordered_metadata, &self.tracker);
        put_series_metadata_slice(&mut sorted, &self.tracker);
        reorder_result?;
        self.remaining_inner_series_to_group = series_to_groups;
        Ok(reordered)
    }
}

impl InstantVectorOperator for RangeQuery {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.ensure_current_group_populated()?;
        let group_idx = match self.current_group {
            Some(idx) => idx,
            None => return Err(Error::Eos),
        };
        let result = self.construct_output_series(group_idx, self.series_index_in_current_group)?;
        self.return_series_to_pool(group_idx, self.series_index_in_current_group);
        self.series_index_in_current_group += 1;
        if self.series_index_in_current_group >= self.groups[group_idx].total_series {
            self.return_group_to_pool(group_idx);
            self.current_group = None;
            self.series_index_in_current_group = 0;
        }
        Ok(result)
    }
}
