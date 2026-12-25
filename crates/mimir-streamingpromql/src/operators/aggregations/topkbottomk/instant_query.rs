//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations/topkbottomk/instant_query.go.

use std::cmp::Ordering;
use std::collections::HashMap;
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_tsdb::labels::Labels;

use super::topk_bottomk::{bottomk_less, topk_less};
use super::topk_bottomk::{get_f64_slice, put_f64_slice};
use crate::operators::aggregations::common::group_labels_bytes_func;
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{FPoint, InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::{
    InstantVectorOperator, Operator, PrepareParams, ScalarOperator, SeriesOperator,
};
use crate::types::pool::{
    get_fpoint_slice, get_series_metadata_slice, put_fpoint_slice, put_hpoint_slice,
    put_series_metadata_slice, LabelsMemoryAccounting,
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

#[derive(Clone)]
struct InstantQuerySeries {
    metadata: SeriesMetadata,
    value: f64,
}

struct InstantQueryGroup {
    series_count: usize,
    nan_count: usize,
    series: Vec<InstantQuerySeries>,
}

pub struct InstantQuery {
    inner: Box<dyn InstantVectorOperator>,
    param: Box<dyn ScalarOperator>,
    time_range: QueryTimeRange,
    grouping: Vec<String>,
    without: bool,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    is_topk: bool,
    expression_position: PositionRange,
    k: i64,
    values: Vec<f64>,
    next_series_index: usize,
    annotations: Annotations,
    have_emitted_ignored_histograms_annotation: bool,
}

impl InstantQuery {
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
            k: 0,
            values: Vec::new(),
            next_series_index: 0,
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
        let param = self.param.get_values()?;
        let value = param.samples.first().map(|p| p.f).unwrap_or(f64::NAN);
        let mut samples = param.samples;
        put_fpoint_slice(&mut samples, &self.tracker);
        if value.is_nan() {
            return Err(format!("parameter value is NaN for {}", self.function_name()).into());
        }
        if !super::topk_bottomk::convertible_to_int64(value) {
            return Err(format!(
                "scalar parameter {} for {} overflows int64",
                super::topk_bottomk::format_parameter_value(value),
                self.function_name()
            )
            .into());
        }
        self.k = (value as i64).max(0);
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

    fn accumulate_value(
        &mut self,
        metadata: SeriesMetadata,
        value: f64,
        group: &mut InstantQueryGroup,
    ) -> bool {
        if (group.series.len() as i64) < self.k {
            self.heap_push(group, InstantQuerySeries { metadata, value });
            if value.is_nan() {
                group.nan_count += 1;
            }
            return true;
        }
        let current_worst = group.series.first().map(|s| s.value).unwrap_or(f64::NAN);
        if value.is_nan() {
            return false;
        }
        if self.is_topk && value <= current_worst && !current_worst.is_nan() {
            return false;
        }
        if !self.is_topk && value >= current_worst && !current_worst.is_nan() {
            return false;
        }
        if let Some(first) = group.series.first_mut() {
            first.metadata = metadata;
            first.value = value;
        }
        if self.k != 1 {
            self.heap_fix(group, 0);
        }
        if current_worst.is_nan() {
            group.nan_count = group.nan_count.saturating_sub(1);
        }
        false
    }

    fn heap_up(&self, group: &mut InstantQueryGroup, mut j: usize) {
        while j > 0 {
            let i = (j - 1) / 2;
            if !self.less(group.series[j].value, group.series[i].value) {
                break;
            }
            group.series.swap(i, j);
            j = i;
        }
    }

    fn heap_down(&self, group: &mut InstantQueryGroup, i0: usize, n: usize) -> bool {
        let mut i = i0;
        loop {
            let j1 = 2 * i + 1;
            if j1 >= n {
                break;
            }
            let mut j = j1;
            let j2 = j1 + 1;
            if j2 < n && self.less(group.series[j2].value, group.series[j1].value) {
                j = j2;
            }
            if !self.less(group.series[j].value, group.series[i].value) {
                break;
            }
            group.series.swap(i, j);
            i = j;
        }
        i > i0
    }

    fn heap_push(&self, group: &mut InstantQueryGroup, item: InstantQuerySeries) {
        group.series.push(item);
        let last = group.series.len() - 1;
        self.heap_up(group, last);
    }

    fn heap_fix(&self, group: &mut InstantQueryGroup, i: usize) {
        let n = group.series.len();
        if !self.heap_down(group, i, n) {
            self.heap_up(group, i);
        }
    }

    fn pop_worst(&self, group: &mut InstantQueryGroup) -> Option<InstantQuerySeries> {
        if group.series.is_empty() {
            return None;
        }
        let n = group.series.len() - 1;
        group.series.swap(0, n);
        self.heap_down(group, 0, n);
        group.series.pop()
    }
}

impl Operator for InstantQuery {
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
        put_f64_slice(&mut self.values, &self.tracker);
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

impl SeriesOperator for InstantQuery {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.get_k()?;
        if self.k == 0 {
            return Ok(Vec::new());
        }
        let mut inner = self.inner.series_metadata(matchers, self.tracker.clone())?;
        let result = self.series_metadata_for_inner(&inner);
        put_series_metadata_slice(&mut inner, &self.tracker);
        result
    }
}

impl InstantQuery {
    fn series_metadata_for_inner(
        &mut self,
        inner: &[SeriesMetadata],
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let group_key = group_labels_bytes_func(&self.grouping, self.without);
        // A small Go map iterates in insertion order from a random start, so another order can give a
        // sum that Go never returns.
        let mut groups: Vec<InstantQueryGroup> = Vec::new();
        let mut group_index: HashMap<Vec<u8>, usize> = HashMap::new();
        let mut series_to_groups: Vec<usize> = Vec::with_capacity(inner.len());
        for metadata in inner {
            let group = *group_index
                .entry(group_key(&metadata.labels))
                .or_insert_with(|| {
                    groups.push(InstantQueryGroup {
                        series_count: 0,
                        nan_count: 0,
                        series: Vec::new(),
                    });
                    groups.len() - 1
                });
            groups[group].series_count += 1;
            series_to_groups.push(group);
        }
        let mut output_count = 0usize;
        for (idx, metadata) in inner.iter().enumerate() {
            crate::evaluator::cancellation::check()?;
            let data = self.inner.next_series()?;
            if !data.histograms.is_empty() {
                self.emit_ignored_histograms_annotation();
            }
            let group = &mut groups[series_to_groups[idx]];
            if data.floats.is_empty() {
                group.series_count = group.series_count.saturating_sub(1);
                put_series_data(data, &self.tracker);
                continue;
            }
            let value = data.floats[0].f;
            if self.accumulate_value(metadata.clone(), value, group) {
                output_count += 1;
            }
            put_series_data(data, &self.tracker);
        }
        let mut output = get_series_metadata_slice(output_count, &self.tracker)?;
        output.resize(output_count, SeriesMetadata::default());
        self.values = get_f64_slice(output_count, &self.tracker)?;
        self.values.resize(output_count, f64::NAN);
        let mut first_output_series_index_for_next_group = 0usize;
        for mut group in groups {
            if group.series.is_empty() {
                continue;
            }
            let last_output =
                (first_output_series_index_for_next_group + group.series.len() - 1) as isize;
            let mut next_output = last_output - group.nan_count as isize;
            first_output_series_index_for_next_group += group.series.len();
            while let Some(next) = self.pop_worst(&mut group) {
                self.tracker
                    .increase_memory_consumption_for_labels_compat(&next.metadata.labels)?;
                if next.value.is_nan() {
                    let idx = (last_output - group.nan_count as isize + 1) as usize;
                    output[idx] = next.metadata;
                    self.values[idx] = next.value;
                    group.nan_count = group.nan_count.saturating_sub(1);
                } else {
                    let idx = next_output as usize;
                    output[idx] = next.metadata;
                    self.values[idx] = next.value;
                    next_output -= 1;
                }
            }
        }
        Ok(output)
    }
}

impl InstantVectorOperator for InstantQuery {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.next_series_index >= self.values.len() {
            return Err(Error::Eos);
        }
        let mut floats = get_fpoint_slice(1, &self.tracker)?;
        floats.push(FPoint {
            t: self.time_range.start_t,
            f: self.values[self.next_series_index],
        });
        self.next_series_index += 1;
        Ok(InstantVectorSeriesData {
            floats,
            histograms: Vec::new(),
        })
    }
}

#[allow(dead_code)]
fn _unused(_: Option<Labels>, _: Option<Ordering>) {}
