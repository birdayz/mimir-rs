//! Operator support for multi-aggregation instances.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/multiaggregation/operator.go.

use std::sync::Arc;

use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::operators::aggregations::Aggregator;
use crate::optimize::plan::model::LabelMatcher;
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, ScalarData, SeriesMetadata};
use crate::types::operator::{InstantVectorOperator, OperatorEvaluationStats, PrepareParams};
use crate::types::pool::{
    get_fpoint_slice, get_series_metadata_slice, put_fpoint_slice, put_series_metadata_slice,
    LabelsMemoryAccounting,
};

pub struct MultiAggregatorGroupEvaluator {
    pub inner: Box<dyn InstantVectorOperator>,
    pub tracker: Arc<MemoryConsumptionTracker>,
    pub time_range: QueryTimeRange,
    instances: Vec<MultiAggregatorInstanceOperator>,
    next_series_index: usize,
    have_computed_series_metadata: bool,
    prepare_called: bool,
    after_prepare_called: bool,
    cached_stats: Option<OperatorEvaluationStats>,
    cached_annotations: Option<Annotations>,
    pub inner_finished_reading_called: bool,
    pub inner_closed: bool,
    pub inner_prepare_calls: usize,
    pub inner_after_prepare_calls: usize,
    pub inner_finalize_calls: usize,
}

impl MultiAggregatorGroupEvaluator {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
    ) -> Self {
        Self {
            inner,
            tracker,
            time_range,
            instances: Vec::new(),
            next_series_index: 0,
            have_computed_series_metadata: false,
            prepare_called: false,
            after_prepare_called: false,
            cached_stats: None,
            cached_annotations: None,
            inner_finished_reading_called: false,
            inner_closed: false,
            inner_prepare_calls: 0,
            inner_after_prepare_calls: 0,
            inner_finalize_calls: 0,
        }
    }

    pub fn add_instance(&mut self) -> usize {
        let index = self.instances.len();
        self.instances.push(MultiAggregatorInstanceOperator {
            group_index: index,
            ..Default::default()
        });
        index
    }

    pub fn instance_mut(&mut self, index: usize) -> Option<&mut MultiAggregatorInstanceOperator> {
        self.instances.get_mut(index)
    }

    pub fn instance(&self, index: usize) -> Option<&MultiAggregatorInstanceOperator> {
        self.instances.get(index)
    }

    pub fn prepare(&mut self, params: &PrepareParams) -> Result<(), Error> {
        if self.prepare_called {
            return Ok(());
        }
        self.prepare_called = true;
        self.inner_prepare_calls += 1;
        self.inner.prepare(params, Arc::clone(&self.tracker))
    }

    pub fn after_prepare(&mut self) -> Result<(), Error> {
        if self.after_prepare_called {
            return Ok(());
        }
        self.after_prepare_called = true;
        self.inner_after_prepare_calls += 1;
        self.inner.after_prepare()
    }

    fn compute_output_series_for_all_instances(&mut self) -> Result<(), Error> {
        let mut inner_series = self.inner.series_metadata(&[], Arc::clone(&self.tracker))?;
        self.have_computed_series_metadata = true;
        for instance in &mut self.instances {
            instance.compute_groups(&inner_series, &self.tracker, self.time_range)?;
        }
        put_series_metadata_slice(&mut inner_series, &self.tracker);
        Ok(())
    }

    fn read_next_series(&mut self) -> Result<(), Error> {
        let mut data = self.inner.next_series()?;
        let series_index = self.next_series_index;
        self.next_series_index += 1;
        let last = self.find_last_instance_to_consume(series_index);
        if last == usize::MAX {
            put_fpoint_slice(&mut data.floats, &self.tracker);
            crate::types::pool::put_hpoint_slice(&mut data.histograms, &self.tracker);
            return Ok(());
        }
        for (idx, instance) in self.instances.iter_mut().enumerate() {
            if !instance.need_to_consume_series(series_index) {
                continue;
            }
            let is_last = idx == last;
            let Some(aggregator) = instance.aggregator.as_mut() else {
                continue;
            };
            let mut input = if is_last {
                std::mem::take(&mut data)
            } else {
                clone_data(&data, &self.tracker)?
            };
            aggregator.accumulate_next_inner_series(&mut input, is_last)?;
            if !is_last {
                put_fpoint_slice(&mut input.floats, &self.tracker);
                crate::types::pool::put_hpoint_slice(&mut input.histograms, &self.tracker);
            }
        }
        Ok(())
    }

    fn find_last_instance_to_consume(&self, series_index: usize) -> usize {
        for idx in (0..self.instances.len()).rev() {
            if self.instances[idx].need_to_consume_series(series_index) {
                return idx;
            }
        }
        usize::MAX
    }

    pub fn finished_reading(&mut self) -> Result<(), Error> {
        if self
            .instances
            .iter()
            .any(|instance| !instance.finished_reading_called)
        {
            return Ok(());
        }
        self.inner_finished_reading_called = true;
        self.inner.finished_reading()?;
        if let Some(mut stats) = self.cached_stats.take() {
            stats.close();
        }
        Ok(())
    }

    fn finalize(
        &mut self,
        instance_index: usize,
    ) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        if self
            .instances
            .iter()
            .any(|instance| !instance.finished_reading_called)
        {
            return Err("MultiAggregatorGroupEvaluator: cannot finalize when one or more instances have not had FinishedReading called".into());
        }
        let instance_finalized = self
            .instances
            .get(instance_index)
            .ok_or_else(|| Error::from("invalid multi-aggregation instance"))?
            .finalized;
        if instance_finalized {
            return Err(
                "MultiAggregatorGroupEvaluator: cannot finalize the same instance twice".into(),
            );
        }
        if self.cached_stats.is_none() {
            self.inner_finalize_calls += 1;
            let (stats, annotations) = self.inner.finalize()?;
            self.cached_stats = Some(stats);
            self.cached_annotations = Some(annotations);
        }
        let all_finalized_after = self
            .instances
            .iter()
            .enumerate()
            .all(|(idx, item)| item.finalized || idx == instance_index);
        let instance = self
            .instances
            .get_mut(instance_index)
            .ok_or_else(|| Error::from("invalid multi-aggregation instance"))?;
        let mut stats = if all_finalized_after {
            self.cached_stats.take().unwrap_or_else(|| {
                OperatorEvaluationStats::new(
                    self.time_range,
                    0,
                    mimir_proto::statspb::SafeStats::new(),
                )
            })
        } else {
            self.cached_stats
                .as_ref()
                .map(|stats| stats.clone_stats())
                .transpose()?
                .unwrap_or_else(|| {
                    OperatorEvaluationStats::new(
                        self.time_range,
                        0,
                        mimir_proto::statspb::SafeStats::new(),
                    )
                })
        };
        let annotations = if all_finalized_after {
            self.cached_annotations.take().unwrap_or_default()
        } else {
            self.cached_annotations.clone().unwrap_or_default()
        };
        if !instance.filters.is_empty() {
            if !stats.has_subsets() {
                stats.close();
                stats = OperatorEvaluationStats::new(
                    self.time_range,
                    0,
                    mimir_proto::statspb::SafeStats::new(),
                );
            } else {
                stats.use_subset(instance.subset_index as usize);
            }
        } else {
            stats.remove_all_subsets();
        }
        instance.finalized = true;
        Ok((stats, annotations))
    }

    pub fn close(&mut self) {
        if self.instances.iter().all(|instance| instance.closed) {
            self.inner_closed = true;
            self.inner.close();
            if let Some(mut stats) = self.cached_stats.take() {
                stats.close();
            }
            self.cached_annotations = None;
        }
    }

    /// Go `MultiAggregatorInstanceOperator.Configure`: the aggregator reports annotations at the
    /// group's inner expression position, the instance at its own.
    #[allow(clippy::too_many_arguments)]
    pub fn configure_instance(
        &mut self,
        index: usize,
        op: ItemType,
        grouping: Vec<String>,
        without: bool,
        filters: Vec<LabelMatcher>,
        subset_index: i64,
        tracker: Arc<MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
        expression_position: PositionRange,
        param: Option<Box<dyn crate::types::ScalarOperator>>,
    ) -> Result<(), Error> {
        let inner_position = self.inner.expression_position();
        let instance = self
            .instances
            .get_mut(index)
            .ok_or_else(|| Error::from("invalid multi-aggregation instance"))?;
        instance.configure(
            op,
            grouping,
            without,
            filters,
            subset_index,
            tracker,
            time_range,
            inner_position,
            param,
        )?;
        instance.expression_position = expression_position;
        Ok(())
    }

    pub fn prepare_instance(&mut self, index: usize, params: &PrepareParams) -> Result<(), Error> {
        if index >= self.instances.len() {
            return Err("invalid multi-aggregation instance".into());
        }
        self.prepare(params)?;
        if let Some(param) = &mut self.instances[index].param {
            param.prepare(params, Arc::clone(&self.tracker))?;
        }
        Ok(())
    }

    pub fn after_prepare_instance(&mut self, index: usize) -> Result<(), Error> {
        if index >= self.instances.len() {
            return Err("invalid multi-aggregation instance".into());
        }
        self.after_prepare()?;
        if let Some(param) = &mut self.instances[index].param {
            param.after_prepare()?;
        }
        Ok(())
    }

    pub fn series_metadata_for_instance(
        &mut self,
        index: usize,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if index >= self.instances.len() {
            return Err("invalid multi-aggregation instance".into());
        }
        let instance = &mut self.instances[index];
        if let Some(param) = &mut instance.param {
            let values = param.get_values()?;
            if let Some(aggregator) = instance.aggregator.as_mut() {
                for point in &values.samples {
                    if point.f.is_nan() || point.f < 0.0 || point.f > 1.0 {
                        if let Some(annotations) = instance.annotations.as_mut() {
                            annotations.add(
                                crate::types::annotations::new_invalid_quantile_warning(
                                    point.f,
                                    param.expression_position(),
                                ),
                            );
                        }
                    }
                }
                aggregator.set_param_data(values.clone());
            }
            instance.param_data = Some(values);
        }
        if !self.have_computed_series_metadata {
            self.compute_output_series_for_all_instances()?;
        }
        Ok(std::mem::take(
            &mut self.instances[index].output_series_metadata,
        ))
    }

    pub fn next_series_for_instance(
        &mut self,
        index: usize,
    ) -> Result<InstantVectorSeriesData, Error> {
        if index >= self.instances.len() {
            return Err("invalid multi-aggregation instance".into());
        }
        let Some(aggregator) = self.instances[index].aggregator.as_mut() else {
            return Err(crate::types::EOS);
        };
        if !aggregator.has_more_output_series() {
            return Err(crate::types::EOS);
        }
        while !self.instances[index]
            .aggregator
            .as_ref()
            .is_some_and(|aggregator| aggregator.is_next_output_series_complete())
        {
            self.read_next_series()?;
        }
        self.instances[index]
            .aggregator
            .as_mut()
            .ok_or(crate::types::EOS)?
            .compute_next_output_series()
    }

    pub fn finished_reading_instance(&mut self, index: usize) -> Result<(), Error> {
        if index >= self.instances.len() {
            return Err("invalid multi-aggregation instance".into());
        }
        if self.instances[index].finished_reading_called {
            return Ok(());
        }
        if let Some(aggregator) = self.instances[index].aggregator.as_mut() {
            aggregator.finished_reading();
        }
        self.instances[index].unfiltered_series_bitmap.clear();
        self.instances[index].output_series_metadata.clear();
        if let Some(param) = &mut self.instances[index].param {
            param.finished_reading()?;
        }
        self.instances[index].finished_reading_called = true;
        self.finished_reading()
    }

    pub fn finalize_instance(
        &mut self,
        index: usize,
    ) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        if index >= self.instances.len() {
            return Err("invalid multi-aggregation instance".into());
        }
        let (mut stats, child_annotations) = self.finalize(index)?;
        let mut annotations = self.instances[index].annotations.take().unwrap_or_default();
        if let Some(aggregator) = self.instances[index].aggregator.as_mut() {
            annotations.merge(&std::mem::take(&mut aggregator.annotations));
        }
        annotations.merge(&child_annotations);
        if let Some(mut param) = self.instances[index].param.take() {
            let (param_stats, param_annotations) = param.finalize()?;
            stats.add(&param_stats)?;
            param_stats.clone_stats()?.close();
            annotations.merge(&param_annotations);
        }
        Ok((stats, annotations))
    }

    pub fn close_instance(&mut self, index: usize) {
        let Some(instance) = self.instances.get_mut(index) else {
            return;
        };
        if instance.closed {
            return;
        }
        if let Some(mut param) = instance.param.take() {
            param.close();
        }
        instance.closed = true;
        self.close();
    }
}

fn clone_data(
    data: &InstantVectorSeriesData,
    tracker: &Arc<MemoryConsumptionTracker>,
) -> Result<InstantVectorSeriesData, Error> {
    let mut floats = get_fpoint_slice(data.floats.len(), tracker)?;
    floats.extend_from_slice(&data.floats);
    let mut histograms = crate::types::pool::get_hpoint_slice(data.histograms.len(), tracker)?;
    for point in &data.histograms {
        histograms.push(crate::types::HPoint {
            t: point.t,
            h: point.h.as_ref().map(|h| Arc::new((**h).copy())),
        });
    }
    Ok(InstantVectorSeriesData { floats, histograms })
}

#[derive(Default)]
pub struct MultiAggregatorInstanceOperator {
    pub group_index: usize,
    pub filters: Vec<LabelMatcher>,
    pub subset_index: i64,
    pub expression_position: PositionRange,
    pub aggregator: Option<Aggregator>,
    pub unfiltered_series_bitmap: Vec<bool>,
    pub output_series_metadata: Vec<SeriesMetadata>,
    pub finished_reading_called: bool,
    pub finalized: bool,
    pub closed: bool,
    pub annotations: Option<Annotations>,
    pub param: Option<Box<dyn crate::types::ScalarOperator>>,
    pub param_data: Option<ScalarData>,
}

impl MultiAggregatorInstanceOperator {
    #[allow(clippy::too_many_arguments)]
    pub fn configure(
        &mut self,
        op: ItemType,
        grouping: Vec<String>,
        without: bool,
        filters: Vec<LabelMatcher>,
        subset_index: i64,
        tracker: Arc<MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
        expression_position: PositionRange,
        param: Option<Box<dyn crate::types::ScalarOperator>>,
    ) -> Result<(), Error> {
        self.aggregator = Some(Aggregator::new(
            op,
            grouping,
            without,
            tracker,
            time_range,
            expression_position,
        )?);
        self.filters = filters;
        self.subset_index = subset_index;
        self.expression_position = expression_position;
        self.param = param;
        self.annotations = Some(Annotations::new());
        Ok(())
    }

    fn compute_groups(
        &mut self,
        unfiltered_series: &[SeriesMetadata],
        tracker: &Arc<MemoryConsumptionTracker>,
        _time_range: QueryTimeRange,
    ) -> Result<(), Error> {
        let Some(aggregator) = self.aggregator.as_mut() else {
            return Ok(());
        };
        let filtered = if self.filters.is_empty() {
            unfiltered_series.to_vec()
        } else {
            let mut bitmap = Vec::with_capacity(unfiltered_series.len());
            let mut filtered = get_series_metadata_slice(unfiltered_series.len(), tracker)?;
            for series in unfiltered_series {
                let matches = self.filters.iter().all(|matcher| {
                    let value = series.labels.get(&matcher.name);
                    match matcher.match_type {
                        crate::optimize::plan::model::MatcherType::Equal => value == matcher.value,
                        crate::optimize::plan::model::MatcherType::NotEqual => {
                            value != matcher.value
                        }
                        crate::optimize::plan::model::MatcherType::Regexp => {
                            regex::Regex::new(&format!("^(?:{})$", matcher.value))
                                .map(|regex| regex.is_match(value))
                                .unwrap_or(false)
                        }
                        crate::optimize::plan::model::MatcherType::NotRegexp => {
                            regex::Regex::new(&format!("^(?:{})$", matcher.value))
                                .map(|regex| !regex.is_match(value))
                                .unwrap_or(false)
                        }
                    }
                });
                bitmap.push(matches);
                if matches {
                    tracker.increase_memory_consumption_for_labels_compat(&series.labels)?;
                    filtered.push(series.clone());
                }
            }
            self.unfiltered_series_bitmap = bitmap;
            filtered
        };
        self.output_series_metadata = aggregator.compute_groups(&filtered)?;
        if !self.filters.is_empty() {
            let mut filtered = filtered;
            put_series_metadata_slice(&mut filtered, tracker);
        }
        Ok(())
    }

    fn need_to_consume_series(&self, unfiltered_series_index: usize) -> bool {
        if self.finished_reading_called || self.closed {
            return false;
        }
        if self.filters.is_empty() {
            return true;
        }
        self.unfiltered_series_bitmap
            .get(unfiltered_series_index)
            .copied()
            .unwrap_or(false)
    }

    pub fn prepare(
        &mut self,
        group: &mut MultiAggregatorGroupEvaluator,
        params: &PrepareParams,
    ) -> Result<(), Error> {
        group.prepare(params)?;
        if let Some(param) = &mut self.param {
            param.prepare(params, Arc::clone(&group.tracker))?;
        }
        Ok(())
    }

    pub fn after_prepare(
        &mut self,
        group: &mut MultiAggregatorGroupEvaluator,
    ) -> Result<(), Error> {
        group.after_prepare()?;
        if let Some(param) = &mut self.param {
            param.after_prepare()?;
        }
        Ok(())
    }

    pub fn series_metadata(
        &mut self,
        group: &mut MultiAggregatorGroupEvaluator,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if let Some(param) = &mut self.param {
            let values = param.get_values()?;
            if let Some(aggregator) = self.aggregator.as_mut() {
                for point in &values.samples {
                    if point.f.is_nan() || point.f < 0.0 || point.f > 1.0 {
                        if let Some(annotations) = self.annotations.as_mut() {
                            annotations.add(
                                crate::types::annotations::new_invalid_quantile_warning(
                                    point.f,
                                    param.expression_position(),
                                ),
                            );
                        }
                    }
                }
                aggregator.set_param_data(values.clone());
            }
            self.param_data = Some(values);
        }
        if !group.have_computed_series_metadata {
            group.compute_output_series_for_all_instances()?;
        }
        Ok(std::mem::take(&mut self.output_series_metadata))
    }

    pub fn next_series(
        &mut self,
        group: &mut MultiAggregatorGroupEvaluator,
    ) -> Result<InstantVectorSeriesData, Error> {
        let Some(aggregator) = self.aggregator.as_mut() else {
            return Err(crate::types::EOS);
        };
        if !aggregator.has_more_output_series() {
            return Err(crate::types::EOS);
        }
        while !aggregator.is_next_output_series_complete() {
            group.read_next_series()?;
        }
        aggregator.compute_next_output_series()
    }

    pub fn finished_reading(
        &mut self,
        group: &mut MultiAggregatorGroupEvaluator,
    ) -> Result<(), Error> {
        if self.finished_reading_called {
            return Ok(());
        }
        if let Some(aggregator) = self.aggregator.as_mut() {
            aggregator.finished_reading();
        }
        self.unfiltered_series_bitmap.clear();
        self.output_series_metadata.clear();
        if let Some(param) = &mut self.param {
            param.finished_reading()?;
        }
        self.finished_reading_called = true;
        group.finished_reading()
    }

    pub fn finalize(
        &mut self,
        group: &mut MultiAggregatorGroupEvaluator,
    ) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let (mut stats, child_annotations) = group.finalize(self.group_index)?;
        let mut annotations = self.annotations.take().unwrap_or_default();
        if let Some(aggregator) = self.aggregator.as_mut() {
            annotations.merge(&std::mem::take(&mut aggregator.annotations));
        }
        annotations.merge(&child_annotations);
        if let Some(mut param) = self.param.take() {
            let (param_stats, param_annotations) = param.finalize()?;
            stats.add(&param_stats)?;
            param_stats.clone_stats()?.close();
            annotations.merge(&param_annotations);
        }
        Ok((stats, annotations))
    }

    pub fn close(&mut self, group: &mut MultiAggregatorGroupEvaluator) {
        if self.closed {
            return;
        }
        if let Some(mut param) = self.param.take() {
            param.close();
        }
        self.closed = true;
        group.close();
    }
}

pub type MultiAggregationInstanceOperator = MultiAggregatorInstanceOperator;
