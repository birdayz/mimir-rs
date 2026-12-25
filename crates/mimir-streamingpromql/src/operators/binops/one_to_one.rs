//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/binops/one_to_one_vector_vector_binary_operation.go.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_promql::promqlext::retains_metric_name;
use mimir_promql::VectorMatching;
use mimir_tsdb::labels::Labels;

use super::binary_operation::{
    build_matchers, fill_group_labels_func, format_conflict_error, group_labels_func,
    vector_matching_group_key_func, FillLeftOptions, Hints, MissingLeftMode, VectorVectorEvaluator,
};
use super::operator_buffer::{put_instant_vector_series_data, InstantVectorOperatorBuffer};
use crate::operators::series_merging::{merge_series, MergeConflict};
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::{InstantVectorOperator, Operator, PrepareParams, SeriesOperator};
use crate::types::pool::{
    get_bool_slice, get_int_slice, get_series_metadata_slice, put_int_slice,
    put_series_metadata_slice,
};

#[derive(Clone, Debug, Default)]
pub struct FillState {
    pub fill_missing_left: bool,
    pub fill_missing_right: bool,
    pub fill_right_group_tracker: Option<usize>,
    pub split_holder: Option<usize>,
    pub fill_left_carrier: bool,
    pub name_dropped: bool,
    pub group_latest_left_series_index: isize,
}

#[derive(Clone, Debug, Default)]
pub struct OutputSeries {
    pub left_series_indices: Vec<usize>,
    pub right_side: Option<usize>,
    pub fill: Option<FillState>,
}

#[derive(Clone, Debug, Default)]
pub struct RightSide {
    pub right_series_indices: Option<Vec<usize>>,
    pub merged_data: InstantVectorSeriesData,
    pub output_series_count: usize,
    pub left_side_presence: Vec<i64>,
}

impl RightSide {
    fn latest_right_series(&self) -> isize {
        self.right_series_indices
            .as_ref()
            .and_then(|indices| indices.last())
            .map(|idx| *idx as isize)
            .unwrap_or(-1)
    }
}

#[derive(Clone, Debug, Default)]
pub struct FillRightGroupTracker {
    pub presence: Vec<i64>,
    pub latest_left_series_index: isize,
    pub series_remaining: usize,
}

#[derive(Clone, Debug, Default)]
pub struct SplitHolder {
    pub computed: bool,
    pub fill_left: InstantVectorSeriesData,
}

#[derive(Clone, Debug)]
struct SplitGroup {
    holder: usize,
    right_side: usize,
    matched_series_count: usize,
    latest_left_series_index: isize,
}

fn latest_own_left_series(series: &OutputSeries) -> isize {
    series
        .left_series_indices
        .last()
        .map(|idx| *idx as isize)
        .unwrap_or(-1)
}

fn latest_left_series(series: &OutputSeries, trackers: &[FillRightGroupTracker]) -> isize {
    if let Some(fill) = &series.fill {
        if fill.fill_left_carrier {
            return fill.group_latest_left_series_index;
        }
        if let Some(tracker) = fill.fill_right_group_tracker {
            return trackers
                .get(tracker)
                .map(|tracker| tracker.latest_left_series_index)
                .unwrap_or(-1);
        }
    }
    latest_own_left_series(series)
}

fn latest_right_series(series: &OutputSeries, right_sides: &[RightSide]) -> isize {
    series
        .right_side
        .and_then(|idx| right_sides.get(idx))
        .map(RightSide::latest_right_series)
        .unwrap_or(-1)
}

fn compare_output_series(
    a: &OutputSeries,
    b: &OutputSeries,
    right_sides: &[RightSide],
    trackers: &[FillRightGroupTracker],
    favour_right: bool,
) -> std::cmp::Ordering {
    let (a_primary, b_primary) = if favour_right {
        (
            latest_right_series(a, right_sides),
            latest_right_series(b, right_sides),
        )
    } else {
        (
            latest_left_series(a, trackers),
            latest_left_series(b, trackers),
        )
    };
    a_primary
        .cmp(&b_primary)
        .then_with(|| {
            let (a_secondary, b_secondary) = if favour_right {
                (
                    latest_left_series(a, trackers),
                    latest_left_series(b, trackers),
                )
            } else {
                (
                    latest_right_series(a, right_sides),
                    latest_right_series(b, right_sides),
                )
            };
            a_secondary.cmp(&b_secondary)
        })
        .then_with(|| {
            let a_tracker = a
                .fill
                .as_ref()
                .and_then(|fill| fill.fill_right_group_tracker);
            let b_tracker = b
                .fill
                .as_ref()
                .and_then(|fill| fill.fill_right_group_tracker);
            if a_tracker.is_some() && a_tracker == b_tracker {
                latest_own_left_series(a).cmp(&latest_own_left_series(b))
            } else {
                std::cmp::Ordering::Equal
            }
        })
        .then_with(|| {
            let a_carrier = a.fill.as_ref().is_some_and(|fill| fill.fill_left_carrier);
            let b_carrier = b.fill.as_ref().is_some_and(|fill| fill.fill_left_carrier);
            a_carrier.cmp(&b_carrier)
        })
}

pub fn sort_output_series(
    metadata: &mut [SeriesMetadata],
    series: &mut [OutputSeries],
    right_sides: &[RightSide],
    trackers: &[FillRightGroupTracker],
    favour_right: bool,
) {
    let mut order: Vec<usize> = (0..series.len()).collect();
    order.sort_by(|&a, &b| {
        compare_output_series(&series[a], &series[b], right_sides, trackers, favour_right)
            .then_with(|| a.cmp(&b))
    });
    let old_metadata = metadata.to_vec();
    let old_series = series.to_vec();
    for (new_idx, old_idx) in order.into_iter().enumerate() {
        metadata[new_idx] = old_metadata[old_idx].clone();
        series[new_idx] = old_series[old_idx].clone();
    }
}

pub fn output_series_latest_left(
    series: &OutputSeries,
    trackers: &[FillRightGroupTracker],
) -> isize {
    latest_left_series(series, trackers)
}

pub struct OneToOneVectorVectorBinaryOperation {
    left: Option<Box<dyn InstantVectorOperator>>,
    right: Option<Box<dyn InstantVectorOperator>>,
    vector_matching: VectorMatching,
    op: ItemType,
    return_bool: bool,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    left_metadata: Vec<SeriesMetadata>,
    right_metadata: Vec<SeriesMetadata>,
    remaining_series: Vec<OutputSeries>,
    output_series_map_keys_bytes: u64,
    left_buffer: Option<InstantVectorOperatorBuffer>,
    right_buffer: Option<InstantVectorOperatorBuffer>,
    right_validation_groups: Vec<usize>,
    evaluator: VectorVectorEvaluator,
    expression_position: PositionRange,
    time_range: QueryTimeRange,
    hints: Option<Hints>,
    right_sides: Vec<RightSide>,
    fill_right_trackers: Vec<FillRightGroupTracker>,
    split_holders: Vec<SplitHolder>,
}

impl OneToOneVectorVectorBinaryOperation {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        left: Box<dyn InstantVectorOperator>,
        right: Box<dyn InstantVectorOperator>,
        vector_matching: VectorMatching,
        op: ItemType,
        return_bool: bool,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
        time_range: QueryTimeRange,
        hints: Option<Hints>,
    ) -> Result<Self, Error> {
        let evaluator = VectorVectorEvaluator::new(
            op,
            return_bool,
            tracker.clone(),
            expression_position,
            time_range,
            vector_matching.fill_values.lhs,
            vector_matching.fill_values.rhs,
        )?;
        Ok(Self {
            left: Some(left),
            right: Some(right),
            vector_matching,
            op,
            return_bool,
            tracker,
            left_metadata: Vec::new(),
            right_metadata: Vec::new(),
            remaining_series: Vec::new(),
            output_series_map_keys_bytes: 0,
            left_buffer: None,
            right_buffer: None,
            right_validation_groups: Vec::new(),
            evaluator,
            expression_position,
            time_range,
            hints,
            right_sides: Vec::new(),
            fill_right_trackers: Vec::new(),
            split_holders: Vec::new(),
        })
    }

    fn release_output_series_map_keys(&mut self) {
        if self.output_series_map_keys_bytes == 0 {
            return;
        }
        self.tracker.decrease_memory_consumption_by_source(
            self.output_series_map_keys_bytes,
            mimir_proto::client::streaming::MemoryConsumptionSource::BinaryOperationOutputSeries,
        );
        self.output_series_map_keys_bytes = 0;
    }

    fn increase_memory_for_new_output_series(
        &mut self,
        labels: &Labels,
        key: &[u8],
    ) -> Result<(), Error> {
        self.tracker.increase_memory_consumption_by_source(
            labels.byte_size(),
            mimir_proto::client::streaming::MemoryConsumptionSource::Labels,
        )?;
        let bytes = key.len() as u64;
        self.tracker.increase_memory_consumption_by_source(
            bytes,
            mimir_proto::client::streaming::MemoryConsumptionSource::BinaryOperationOutputSeries,
        )?;
        self.output_series_map_keys_bytes += bytes;
        Ok(())
    }
}

impl OneToOneVectorVectorBinaryOperation {
    fn ensure_fill_right_group_presence(&mut self, tracker_idx: usize) -> Result<(), Error> {
        if !self.fill_right_trackers[tracker_idx].presence.is_empty() {
            return Ok(());
        }
        let mut presence = get_int_slice(self.time_range.step_count, &self.tracker)?;
        presence.resize(self.time_range.step_count, -1);
        self.fill_right_trackers[tracker_idx].presence = presence;
        Ok(())
    }

    fn finish_fill_right_group(&mut self, tracker_idx: usize) {
        let tracker = &mut self.fill_right_trackers[tracker_idx];
        if tracker.series_remaining > 0 {
            tracker.series_remaining -= 1;
        }
        if tracker.series_remaining == 0 {
            let mut presence = std::mem::take(&mut tracker.presence);
            put_int_slice(&mut presence, &self.tracker);
        }
    }

    fn finish_all_fill_right_groups(&mut self) {
        for tracker in &mut self.fill_right_trackers {
            let mut presence = std::mem::take(&mut tracker.presence);
            put_int_slice(&mut presence, &self.tracker);
            tracker.series_remaining = 0;
        }
    }

    fn add_unmatched_right_groups_with_filled_left_sides(
        &mut self,
        output_map: &mut BTreeMap<Vec<u8>, (Labels, OutputSeries)>,
        right_side_groups: &BTreeMap<Vec<u8>, usize>,
        matched_right_groups: &BTreeSet<Vec<u8>>,
        right_used: &mut [bool],
        last_right_used: &mut isize,
        fill_labels_func: &dyn Fn(&Labels) -> Labels,
    ) -> Result<(), Error> {
        for (key, side_idx) in right_side_groups {
            if matched_right_groups.contains(key) {
                continue;
            }
            let first = self.right_sides[*side_idx]
                .right_series_indices
                .as_ref()
                .and_then(|indices| indices.first())
                .copied()
                .unwrap_or(0);
            let output_labels = fill_labels_func(&self.right_metadata[first].labels);
            let output_key = labels_bytes(&output_labels);
            if output_map.contains_key(&output_key) {
                return Err(format!(
                    "unexpected output series collision during left-side fill for operator {}: this indicates a bug in the query engine",
                    self.op.as_str()
                )
                .into());
            }
            if let Some(indices) = &self.right_sides[*side_idx].right_series_indices {
                for idx in indices {
                    if let Some(used) = right_used.get_mut(*idx) {
                        *used = true;
                    }
                }
            }
            *last_right_used =
                (*last_right_used).max(self.right_sides[*side_idx].latest_right_series());
            self.right_sides[*side_idx].output_series_count += 1;
            self.increase_memory_for_new_output_series(&output_labels, &output_key)?;
            output_map.insert(
                output_key,
                (
                    output_labels,
                    OutputSeries {
                        left_series_indices: Vec::new(),
                        right_side: Some(*side_idx),
                        fill: Some(FillState {
                            fill_missing_left: true,
                            ..FillState::default()
                        }),
                    },
                ),
            );
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    fn add_unmatched_left_series_with_filled_right_sides(
        &mut self,
        output_map: &mut BTreeMap<Vec<u8>, (Labels, OutputSeries)>,
        group_key_func: &dyn Fn(&Labels) -> Vec<u8>,
        labels_func: &dyn Fn(&Labels) -> Labels,
        unmatched_left_series: &[usize],
    ) -> Result<(), Error> {
        let mut seen_group_keys: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
        for left_idx in unmatched_left_series.iter().copied() {
            let left_labels = self.left_metadata[left_idx].labels.clone();
            let group_key = group_key_func(&left_labels);
            let output_labels = labels_func(&left_labels);
            let output_key = labels_bytes(&output_labels);

            if let Some((_, existing)) = output_map.get_mut(&output_key) {
                if existing
                    .fill
                    .as_ref()
                    .is_none_or(|fill| !fill.fill_missing_right)
                {
                    return Err(format!(
                        "unexpected output series collision during right-side fill for operator {}: this indicates a bug in the query engine",
                        self.op.as_str()
                    )
                    .into());
                }
                existing.left_series_indices.push(left_idx);
                if let Some(tracker) = existing
                    .fill
                    .as_ref()
                    .and_then(|fill| fill.fill_right_group_tracker)
                {
                    self.fill_right_trackers[tracker].latest_left_series_index = self
                        .fill_right_trackers[tracker]
                        .latest_left_series_index
                        .max(left_idx as isize);
                }
                seen_group_keys.insert(group_key, output_key);
                continue;
            }

            let mut fill_state = FillState {
                fill_missing_right: true,
                ..FillState::default()
            };

            if let Some(first_key) = seen_group_keys.get(&group_key).cloned() {
                if output_map.contains_key(&first_key) {
                    let tracker = output_map
                        .get(&first_key)
                        .and_then(|(_, first)| first.fill.as_ref())
                        .and_then(|fill| fill.fill_right_group_tracker);
                    let tracker = match tracker {
                        Some(tracker) => tracker,
                        None => {
                            let latest = output_map
                                .get(&first_key)
                                .map(|(_, first)| {
                                    latest_left_series(first, &self.fill_right_trackers)
                                })
                                .unwrap_or(left_idx as isize);
                            self.fill_right_trackers.push(FillRightGroupTracker {
                                presence: Vec::new(),
                                latest_left_series_index: latest,
                                series_remaining: 1,
                            });
                            let new_tracker = self.fill_right_trackers.len() - 1;
                            if let Some(fill) = output_map
                                .get_mut(&first_key)
                                .and_then(|(_, first)| first.fill.as_mut())
                            {
                                fill.fill_right_group_tracker = Some(new_tracker);
                            }
                            new_tracker
                        }
                    };
                    self.fill_right_trackers[tracker].latest_left_series_index = self
                        .fill_right_trackers[tracker]
                        .latest_left_series_index
                        .max(left_idx as isize);
                    self.fill_right_trackers[tracker].series_remaining += 1;
                    fill_state.fill_right_group_tracker = Some(tracker);
                    seen_group_keys.insert(group_key.clone(), output_key.clone());
                }
            }

            seen_group_keys.insert(group_key, output_key.clone());
            self.increase_memory_for_new_output_series(&output_labels, &output_key)?;
            output_map.insert(
                output_key,
                (
                    output_labels,
                    OutputSeries {
                        left_series_indices: vec![left_idx],
                        right_side: None,
                        fill: Some(fill_state),
                    },
                ),
            );
        }
        Ok(())
    }

    fn add_name_dropped_fill_left_siblings(
        &mut self,
        output_map: &mut BTreeMap<Vec<u8>, (Labels, OutputSeries)>,
        split_groups: &BTreeMap<Vec<u8>, SplitGroup>,
        fill_labels_func: &dyn Fn(&Labels) -> Labels,
    ) -> Result<(), Error> {
        for group in split_groups.values() {
            let output_labels = fill_labels_func(
                &self.left_metadata[group.latest_left_series_index as usize].labels,
            );
            let output_key = labels_bytes(&output_labels);
            if let Some((_, existing)) = output_map.get_mut(&output_key) {
                if existing.fill.as_ref().and_then(|fill| fill.split_holder) != Some(group.holder) {
                    return Err(format!(
                        "unexpected output series collision for match group {output_labels} while adding the name-dropped fill-left series for operator {}: this indicates a bug in the query engine",
                        self.op.as_str()
                    )
                    .into());
                }
                if let Some(fill) = existing.fill.as_mut() {
                    if group.matched_series_count == 1 {
                        fill.split_holder = None;
                    } else {
                        fill.fill_left_carrier = true;
                        fill.group_latest_left_series_index = group.latest_left_series_index;
                    }
                }
                continue;
            }
            self.increase_memory_for_new_output_series(&output_labels, &output_key)?;
            output_map.insert(
                output_key,
                (
                    output_labels,
                    OutputSeries {
                        left_series_indices: Vec::new(),
                        right_side: Some(group.right_side),
                        fill: Some(FillState {
                            split_holder: Some(group.holder),
                            fill_left_carrier: true,
                            name_dropped: true,
                            group_latest_left_series_index: group.latest_left_series_index,
                            ..FillState::default()
                        }),
                    },
                ),
            );
        }
        Ok(())
    }

    #[allow(clippy::type_complexity)]
    fn compute_output_series(
        &mut self,
    ) -> Result<
        (
            Vec<SeriesMetadata>,
            Vec<OutputSeries>,
            Option<Vec<bool>>,
            isize,
            Vec<bool>,
            isize,
        ),
        Error,
    > {
        let mut left_used = None;
        let mut right_used = Vec::new();
        let mut output_map = BTreeMap::new();
        let result =
            self.compute_output_series_inner(&mut left_used, &mut right_used, &mut output_map);
        if result.is_err() {
            if let Some(mut used) = left_used.take() {
                crate::types::pool::put_bool_slice(&mut used, &self.tracker);
            }
            let mut used = std::mem::take(&mut right_used);
            crate::types::pool::put_bool_slice(&mut used, &self.tracker);
            for (labels, _) in output_map.values() {
                self.tracker.decrease_memory_consumption_by_source(
                    labels.byte_size(),
                    mimir_proto::client::streaming::MemoryConsumptionSource::Labels,
                );
            }
            self.release_output_series_map_keys();
        }
        result
    }

    #[allow(clippy::type_complexity)]
    fn compute_output_series_inner(
        &mut self,
        left_used: &mut Option<Vec<bool>>,
        right_used: &mut Vec<bool>,
        output_map: &mut BTreeMap<Vec<u8>, (Labels, OutputSeries)>,
    ) -> Result<
        (
            Vec<SeriesMetadata>,
            Vec<OutputSeries>,
            Option<Vec<bool>>,
            isize,
            Vec<bool>,
            isize,
        ),
        Error,
    > {
        let group_key = vector_matching_group_key_func(&self.vector_matching);
        let fill_left = self.vector_matching.fill_values.lhs.is_some();
        let fill_right = self.vector_matching.fill_values.rhs.is_some();
        let split_fill_left_name =
            fill_left && !self.vector_matching.on && retains_metric_name(self.op, self.return_bool);

        let left_side_groups =
            if !fill_left && !fill_right && self.left_metadata.len() < self.right_metadata.len() {
                let mut set = BTreeSet::new();
                for metadata in &self.left_metadata {
                    set.insert(group_key(&metadata.labels));
                }
                Some(set)
            } else {
                None
            };

        let mut right_side_groups: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        for (idx, metadata) in self.right_metadata.iter().enumerate() {
            let key = group_key(&metadata.labels);
            if let Some(groups) = &left_side_groups {
                if !groups.contains(&key) {
                    continue;
                }
            }
            let side_idx = match right_side_groups.get(&key).copied() {
                Some(side_idx) => side_idx,
                None => {
                    self.right_sides.push(RightSide {
                        right_series_indices: Some(Vec::new()),
                        ..RightSide::default()
                    });
                    let side_idx = self.right_sides.len() - 1;
                    right_side_groups.insert(key.clone(), side_idx);
                    side_idx
                }
            };
            if let Some(indices) = self.right_sides[side_idx].right_series_indices.as_mut() {
                indices.push(idx);
            }
        }
        drop(left_side_groups);

        let mut matched_right_groups = BTreeSet::new();
        let mut unmatched_left_series = Vec::new();
        let mut split_groups: BTreeMap<Vec<u8>, SplitGroup> = BTreeMap::new();
        let labels_func = group_labels_func(&self.vector_matching, self.op, self.return_bool);
        let fill_labels_func = fill_group_labels_func(&self.vector_matching);

        *left_used = if fill_right {
            None
        } else {
            let mut used = get_bool_slice(self.left_metadata.len(), &self.tracker)?;
            used.truncate(self.left_metadata.len());
            Some(used)
        };
        let mut last_left_used = if fill_right {
            self.left_metadata.len() as isize - 1
        } else {
            -1
        };
        *right_used = get_bool_slice(self.right_metadata.len(), &self.tracker)?;
        right_used.truncate(self.right_metadata.len());
        let mut last_right_used = -1isize;

        for left_idx in 0..self.left_metadata.len() {
            let key = group_key(&self.left_metadata[left_idx].labels);
            let Some(right_side) = right_side_groups.get(&key).copied() else {
                if fill_right {
                    unmatched_left_series.push(left_idx);
                }
                continue;
            };
            if fill_left {
                matched_right_groups.insert(key.clone());
            }

            let mut split_group_idx = None;
            if split_fill_left_name {
                if !split_groups.contains_key(&key) {
                    self.split_holders.push(SplitHolder::default());
                    let holder = self.split_holders.len() - 1;
                    split_groups.insert(
                        key.clone(),
                        SplitGroup {
                            holder,
                            right_side,
                            matched_series_count: 0,
                            latest_left_series_index: left_idx as isize,
                        },
                    );
                }
                if let Some(group) = split_groups.get_mut(&key) {
                    group.latest_left_series_index = left_idx as isize;
                    split_group_idx = Some(group.holder);
                }
            }

            let output_labels = labels_func(&self.left_metadata[left_idx].labels);
            let output_key = labels_bytes(&output_labels);
            if !output_map.contains_key(&output_key) {
                if self.right_sides[right_side].output_series_count == 0 {
                    if let Some(indices) = &self.right_sides[right_side].right_series_indices {
                        for idx in indices {
                            if let Some(used) = right_used.get_mut(*idx) {
                                *used = true;
                            }
                        }
                        last_right_used = last_right_used
                            .max(self.right_sides[right_side].latest_right_series().max(0));
                    }
                }
                self.right_sides[right_side].output_series_count += 1;
                self.increase_memory_for_new_output_series(&output_labels, &output_key)?;
                let fill = split_group_idx.map(|holder| FillState {
                    split_holder: Some(holder),
                    ..FillState::default()
                });
                if let Some(group) = split_groups.get_mut(&key) {
                    group.matched_series_count += 1;
                }
                output_map.insert(
                    output_key.clone(),
                    (
                        output_labels,
                        OutputSeries {
                            left_series_indices: Vec::new(),
                            right_side: Some(right_side),
                            fill,
                        },
                    ),
                );
            }
            if let Some((_, output)) = output_map.get_mut(&output_key) {
                output.left_series_indices.push(left_idx);
            }
            if let Some(used) = left_used.as_mut() {
                if let Some(slot) = used.get_mut(left_idx) {
                    *slot = true;
                }
                last_left_used = left_idx as isize;
            }
        }

        if fill_left {
            self.add_unmatched_right_groups_with_filled_left_sides(
                output_map,
                &right_side_groups,
                &matched_right_groups,
                right_used,
                &mut last_right_used,
                fill_labels_func.as_ref(),
            )?;
        }
        if fill_right {
            self.add_unmatched_left_series_with_filled_right_sides(
                output_map,
                group_key.as_ref(),
                labels_func.as_ref(),
                &unmatched_left_series,
            )?;
        }
        if split_fill_left_name {
            self.add_name_dropped_fill_left_siblings(
                output_map,
                &split_groups,
                fill_labels_func.as_ref(),
            )?;
        }

        if fill_right && !fill_left {
            for side_idx in right_side_groups.values().copied() {
                if self.right_sides[side_idx].output_series_count > 0 {
                    continue;
                }
                self.right_validation_groups.push(side_idx);
                if let Some(indices) = &self.right_sides[side_idx].right_series_indices {
                    for idx in indices {
                        if let Some(used) = right_used.get_mut(*idx) {
                            *used = true;
                        }
                    }
                }
                last_right_used =
                    last_right_used.max(self.right_sides[side_idx].latest_right_series());
            }
            self.right_validation_groups.sort_by_key(|idx| {
                self.right_sides[*idx]
                    .right_series_indices
                    .as_ref()
                    .and_then(|indices| indices.first())
                    .copied()
                    .unwrap_or(0)
            });
        }

        let mut metadata = get_series_metadata_slice(output_map.len(), &self.tracker)?;
        let mut series = Vec::with_capacity(output_map.len());
        for (_, (labels, output)) in std::mem::take(output_map) {
            // Output labels were already accounted for by
            // increase_memory_for_new_output_series().
            metadata.push(SeriesMetadata {
                labels,
                drop_name: false,
            });
            series.push(output);
        }
        self.release_output_series_map_keys();
        Ok((
            metadata,
            series,
            std::mem::take(left_used),
            last_left_used,
            std::mem::take(right_used),
            last_right_used,
        ))
    }
}

impl OneToOneVectorVectorBinaryOperation {
    fn populate_right_side(&mut self, side_idx: usize) -> Result<(), Error> {
        if self.right_sides[side_idx].right_series_indices.is_none() {
            return Ok(());
        }
        let indices = self.right_sides[side_idx]
            .right_series_indices
            .take()
            .unwrap_or_default();
        let data = self
            .right_buffer
            .as_mut()
            .ok_or_else(|| Error::from("right buffer missing"))?
            .get_series(&indices)?;
        let merged = self.merge_single_side(data, indices, false)?;
        self.right_sides[side_idx].merged_data = merged;
        if self.right_sides[side_idx].output_series_count > 1 {
            let mut presence = get_int_slice(self.time_range.step_count, &self.tracker)?;
            presence.resize(self.time_range.step_count, -1);
            self.right_sides[side_idx].left_side_presence = presence;
        }
        Ok(())
    }

    fn merge_conflict_to_error(&self, conflict: MergeConflict, left: bool) -> Error {
        format_conflict_error(
            conflict.first_conflicting_series_index,
            conflict
                .second_conflicting_series_index
                .map_or(-1, |idx| idx as isize),
            &conflict.description,
            conflict.timestamp,
            if left {
                &self.left_metadata
            } else {
                &self.right_metadata
            },
            if left { "left" } else { "right" },
            &self.vector_matching,
            self.op,
            self.return_bool,
        )
    }

    fn merge_single_side(
        &mut self,
        data: Vec<InstantVectorSeriesData>,
        indices: Vec<usize>,
        left: bool,
    ) -> Result<InstantVectorSeriesData, Error> {
        let (merged, conflict) = merge_series(data, indices, &self.tracker)?;
        if let Some(conflict) = conflict {
            return Err(self.merge_conflict_to_error(conflict, left));
        }
        Ok(merged)
    }

    fn update_left_side_presence(
        &mut self,
        side_idx: usize,
        data: &InstantVectorSeriesData,
        series_idx: usize,
    ) -> Result<(), Error> {
        for t in data
            .floats
            .iter()
            .map(|point| point.t)
            .chain(data.histograms.iter().map(|point| point.t))
        {
            let step = self.time_range.point_index(t) as usize;
            let existing = self.right_sides[side_idx].left_side_presence[step];
            if existing != -1 {
                return Err(format_conflict_error(
                    existing as usize,
                    series_idx as isize,
                    "duplicate series",
                    t,
                    &self.left_metadata,
                    "left",
                    &self.vector_matching,
                    self.op,
                    self.return_bool,
                ));
            }
            self.right_sides[side_idx].left_side_presence[step] = series_idx as i64;
        }
        Ok(())
    }

    fn update_fill_right_group_presence(
        &mut self,
        tracker_idx: usize,
        data: &InstantVectorSeriesData,
        series_idx: usize,
    ) -> Result<(), Error> {
        for t in data
            .floats
            .iter()
            .map(|point| point.t)
            .chain(data.histograms.iter().map(|point| point.t))
        {
            let step = self.time_range.point_index(t) as usize;
            let existing = self.fill_right_trackers[tracker_idx].presence[step];
            if existing != -1 {
                return Err(format_conflict_error(
                    existing as usize,
                    series_idx as isize,
                    "duplicate series",
                    t,
                    &self.left_metadata,
                    "left",
                    &self.vector_matching,
                    self.op,
                    self.return_bool,
                ));
            }
            self.fill_right_trackers[tracker_idx].presence[step] = series_idx as i64;
        }
        Ok(())
    }

    fn fill_left_options(&self, series: &OutputSeries, is_last_use: bool) -> FillLeftOptions {
        let Some(fill) = &series.fill else {
            return FillLeftOptions::in_result();
        };
        if fill.split_holder.is_none() {
            return FillLeftOptions::in_result();
        }
        if !is_last_use {
            return FillLeftOptions {
                mode: MissingLeftMode::Skip,
                left_side_presence: None,
            };
        }
        let side_idx = series.right_side.unwrap_or(0);
        let presence = &self.right_sides[side_idx].left_side_presence;
        FillLeftOptions {
            mode: MissingLeftMode::Separate,
            left_side_presence: if presence.is_empty() {
                None
            } else {
                Some(presence.clone())
            },
        }
    }

    fn merge_group_fill_left_points(
        &mut self,
        result: InstantVectorSeriesData,
        fill_left: InstantVectorSeriesData,
    ) -> Result<InstantVectorSeriesData, Error> {
        if fill_left.floats.is_empty() && fill_left.histograms.is_empty() {
            put_instant_vector_series_data(fill_left, &self.tracker);
            return Ok(result);
        }
        let (merged, conflict) = merge_series(vec![result, fill_left], vec![0, 1], &self.tracker)?;
        if let Some(conflict) = conflict {
            return Err(format!(
                "found {} at timestamp {} while merging the fill-left points of a match group for operator {}; this indicates a bug in the query engine",
                conflict.description, conflict.timestamp, self.op.as_str()
            )
            .into());
        }
        Ok(merged)
    }

    fn next_filled_left_series(
        &mut self,
        series: &OutputSeries,
    ) -> Result<InstantVectorSeriesData, Error> {
        let side_idx = series.right_side.unwrap_or(0);
        self.populate_right_side(side_idx)?;
        self.right_sides[side_idx].output_series_count = self.right_sides[side_idx]
            .output_series_count
            .saturating_sub(1);
        let is_last = self.right_sides[side_idx].output_series_count == 0;
        let right_data = std::mem::take(&mut self.right_sides[side_idx].merged_data);
        let (result, _) = self.evaluator.compute_result(
            InstantVectorSeriesData::default(),
            right_data,
            false,
            is_last,
            &FillLeftOptions::in_result(),
        )?;
        if is_last {
            self.finish_right_side(side_idx);
        }
        Ok(result)
    }

    fn finish_right_side(&mut self, side_idx: usize) {
        self.right_sides[side_idx].merged_data = InstantVectorSeriesData::default();
        let mut presence = std::mem::take(&mut self.right_sides[side_idx].left_side_presence);
        put_int_slice(&mut presence, &self.tracker);
    }

    fn validate_right_groups(&mut self) -> Result<(), Error> {
        for side_idx in std::mem::take(&mut self.right_validation_groups) {
            let indices = self.right_sides[side_idx]
                .right_series_indices
                .take()
                .unwrap_or_default();
            let data = self
                .right_buffer
                .as_mut()
                .ok_or_else(|| Error::from("right buffer missing"))?
                .get_series(&indices)
                .map_err(|err| Error::Wrapped {
                    prefix: "read unmatched right-side group for fill validation".into(),
                    source: Box::new(err),
                })?;
            let data = self
                .merge_single_side(data, indices, false)
                .map_err(|err| Error::Wrapped {
                    prefix: "validate unmatched right-side group for fill".into(),
                    source: Box::new(err),
                })?;
            put_instant_vector_series_data(data, &self.tracker);
        }
        Ok(())
    }
}

fn labels_bytes(labels: &Labels) -> Vec<u8> {
    let mut bytes = Vec::new();
    labels.bytes(&mut bytes);
    bytes
}
impl Operator for OneToOneVectorVectorBinaryOperation {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        if let Some(left) = self.left.as_mut() {
            left.close();
        }
        if let Some(right) = self.right.as_mut() {
            right.close();
        }
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        if let Some(left) = self.left.as_mut() {
            left.prepare(params, tracker.clone())?;
        }
        if let Some(right) = self.right.as_mut() {
            right.prepare(params, tracker)?;
        }
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        if let Some(left) = self.left.as_mut() {
            left.after_prepare()?;
        }
        if let Some(right) = self.right.as_mut() {
            right.after_prepare()?;
        }
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.release_output_series_map_keys();
        let mut left_metadata = std::mem::take(&mut self.left_metadata);
        put_series_metadata_slice(&mut left_metadata, &self.tracker);
        let mut right_metadata = std::mem::take(&mut self.right_metadata);
        put_series_metadata_slice(&mut right_metadata, &self.tracker);
        if let Some(mut buffer) = self.left_buffer.take() {
            buffer.finished_reading();
            self.left = Some(buffer.into_source());
        }
        if let Some(mut buffer) = self.right_buffer.take() {
            buffer.finished_reading();
            self.right = Some(buffer.into_source());
        }
        for side in &mut self.right_sides {
            let mut presence = std::mem::take(&mut side.left_side_presence);
            put_int_slice(&mut presence, &self.tracker);
            let data = std::mem::take(&mut side.merged_data);
            put_instant_vector_series_data(data, &self.tracker);
        }
        for holder in &mut self.split_holders {
            let data = std::mem::take(&mut holder.fill_left);
            put_instant_vector_series_data(data, &self.tracker);
            holder.computed = false;
        }
        self.finish_all_fill_right_groups();
        self.remaining_series.clear();
        if let Some(left) = self.left.as_mut() {
            left.finished_reading()?;
        }
        if let Some(right) = self.right.as_mut() {
            right.finished_reading()?;
        }
        Ok(())
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let (mut stats, mut annotations) = match self.left.as_mut() {
            Some(left) => left.finalize()?,
            None => return Err("left operator missing".into()),
        };
        let (right_stats, right_annotations) = match self.right.as_mut() {
            Some(right) => right.finalize()?,
            None => return Err("right operator missing".into()),
        };
        stats.add(&right_stats)?;
        annotations.merge(&right_annotations);
        self.evaluator.annotations.merge(&annotations);
        Ok((stats, self.evaluator.annotations.clone()))
    }
}

impl SeriesOperator for OneToOneVectorVectorBinaryOperation {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let fill_left = self.vector_matching.fill_values.lhs.is_some();
        let fill_right = self.vector_matching.fill_values.rhs.is_some();
        self.left_metadata = match self.left.as_mut() {
            Some(left) => left.series_metadata(matchers, self.tracker.clone())?,
            None => return Err("left operator missing".into()),
        };
        if self.left_metadata.is_empty() && !fill_left && !fill_right {
            self.finished_reading()?;
            return Ok(Vec::new());
        }
        let mut rhs_matchers = matchers.to_vec();
        if self.hints.is_some() && !fill_left && !fill_right {
            rhs_matchers = build_matchers(&self.left_metadata, self.hints.as_ref());
        }
        self.right_metadata = match self.right.as_mut() {
            Some(right) => right.series_metadata(&rhs_matchers, self.tracker.clone())?,
            None => return Err("right operator missing".into()),
        };
        if self.right_metadata.is_empty() && !fill_right {
            self.finished_reading()?;
            return Ok(Vec::new());
        }
        if self.left_metadata.is_empty() && self.right_metadata.is_empty() {
            self.finished_reading()?;
            return Ok(Vec::new());
        }

        let (mut metadata, mut series, left_used, last_left, right_used, last_right) =
            self.compute_output_series()?;
        self.left_buffer = Some(InstantVectorOperatorBuffer::new(
            self.left.take().unwrap_or_else(|| Box::new(EmptyOperator)),
            left_used,
            last_left,
            self.tracker.clone(),
        ));
        self.right_buffer = Some(InstantVectorOperatorBuffer::new(
            self.right.take().unwrap_or_else(|| Box::new(EmptyOperator)),
            Some(right_used),
            last_right,
            self.tracker.clone(),
        ));
        self.validate_right_groups()?;
        if metadata.is_empty() {
            put_series_metadata_slice(&mut metadata, &self.tracker);
            self.finished_reading()?;
            return Ok(Vec::new());
        }
        self.sort_series(&mut metadata, &mut series);
        self.remaining_series = series;
        Ok(metadata)
    }
}

impl OneToOneVectorVectorBinaryOperation {
    fn sort_series(&mut self, metadata: &mut [SeriesMetadata], series: &mut [OutputSeries]) {
        let favour_right = self.left_metadata.len() < self.right_metadata.len();
        sort_output_series(
            metadata,
            series,
            &self.right_sides,
            &self.fill_right_trackers,
            favour_right,
        );
    }

    pub fn output_series_for_test(&self) -> (&[RightSide], &[FillRightGroupTracker]) {
        (&self.right_sides, &self.fill_right_trackers)
    }

    pub fn sort_series_for_test(
        metadata: &mut [SeriesMetadata],
        series: &mut [OutputSeries],
        right_sides: &[RightSide],
        trackers: &[FillRightGroupTracker],
        favour_right: bool,
    ) {
        sort_output_series(metadata, series, right_sides, trackers, favour_right);
    }

    #[allow(clippy::type_complexity)]
    pub fn compute_output_series_for_test(
        &mut self,
    ) -> Result<
        (
            Vec<SeriesMetadata>,
            Vec<OutputSeries>,
            Option<Vec<bool>>,
            isize,
            Vec<bool>,
            isize,
        ),
        Error,
    > {
        self.compute_output_series()
    }

    pub fn set_metadata_for_test(&mut self, left: Vec<SeriesMetadata>, right: Vec<SeriesMetadata>) {
        self.left_metadata = left;
        self.right_metadata = right;
    }

    pub fn merge_single_side_for_test(
        &mut self,
        data: Vec<InstantVectorSeriesData>,
        indices: Vec<usize>,
        left: bool,
    ) -> Result<InstantVectorSeriesData, Error> {
        self.merge_single_side(data, indices, left)
    }
}

#[allow(clippy::too_many_arguments)]
pub fn merge_single_side_for_test(
    data: Vec<InstantVectorSeriesData>,
    indices: Vec<usize>,
    metadata: &[SeriesMetadata],
    side: &str,
    vector_matching: &VectorMatching,
    op: ItemType,
    return_bool: bool,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) -> Result<InstantVectorSeriesData, Error> {
    let (merged, conflict) = merge_series(data, indices, tracker)?;
    if let Some(conflict) = conflict {
        return Err(format_conflict_error(
            conflict.first_conflicting_series_index,
            conflict
                .second_conflicting_series_index
                .map_or(-1, |idx| idx as isize),
            &conflict.description,
            conflict.timestamp,
            metadata,
            side,
            vector_matching,
            op,
            return_bool,
        ));
    }
    Ok(merged)
}

impl OneToOneVectorVectorBinaryOperation {
    pub fn remaining_series_for_test_mut(&mut self) -> &mut [OutputSeries] {
        &mut self.remaining_series
    }

    pub fn release_unread_data_for_test(&mut self) {
        for source in [&mut self.left, &mut self.right] {
            let Some(source) = source else {
                continue;
            };
            while let Ok(data) = source.next_series() {
                put_instant_vector_series_data(data, &self.tracker);
            }
        }
    }
}

impl InstantVectorOperator for OneToOneVectorVectorBinaryOperation {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.remaining_series.is_empty() {
            return Err(Error::Eos);
        }
        let this_series = self.remaining_series.remove(0);
        if this_series
            .fill
            .as_ref()
            .is_some_and(|fill| fill.fill_missing_left)
        {
            return self.next_filled_left_series(&this_series);
        }
        if let Some(fill) = &this_series.fill {
            if fill.name_dropped {
                let holder = fill.split_holder.unwrap_or(0);
                if !self
                    .split_holders
                    .get(holder)
                    .is_some_and(|holder| holder.computed)
                {
                    return Err(format!(
                        "read the name-dropped fill-left series of a match group before the group was evaluated for operator {}; this indicates a bug in the query engine",
                        self.op.as_str()
                    )
                    .into());
                }
                return Ok(std::mem::take(&mut self.split_holders[holder].fill_left));
            }
        }

        let side_idx = this_series.right_side.unwrap_or(0);
        let fill_missing_right = this_series
            .fill
            .as_ref()
            .is_some_and(|fill| fill.fill_missing_right);
        let tracker_idx = this_series
            .fill
            .as_ref()
            .and_then(|fill| fill.fill_right_group_tracker);
        if let Some(tracker) = tracker_idx {
            self.ensure_fill_right_group_presence(tracker)?;
        }

        if !fill_missing_right
            && self
                .right_sides
                .get(side_idx)
                .is_some_and(|side| side.right_series_indices.is_some())
        {
            self.populate_right_side(side_idx)?;
        }
        let is_last_use = if fill_missing_right {
            true
        } else {
            self.right_sides[side_idx].output_series_count = self.right_sides[side_idx]
                .output_series_count
                .saturating_sub(1);
            self.right_sides[side_idx].output_series_count == 0
        };
        let fill_left_carrier = this_series
            .fill
            .as_ref()
            .is_some_and(|fill| fill.fill_left_carrier);
        if fill_left_carrier && !is_last_use {
            return Err(format!(
                "read the fill-left carrier of a match group before the group was evaluated for operator {}; this indicates a bug in the query engine",
                self.op.as_str()
            )
            .into());
        }

        let mut all_left = self
            .left_buffer
            .as_mut()
            .ok_or_else(|| Error::from("left buffer missing"))?
            .get_series(&this_series.left_series_indices)?;
        if !fill_missing_right
            && !this_series.left_series_indices.is_empty()
            && !self
                .right_sides
                .get(side_idx)
                .is_none_or(|side| side.left_side_presence.is_empty())
        {
            for (idx, series) in all_left.iter().enumerate() {
                self.update_left_side_presence(
                    side_idx,
                    series,
                    this_series.left_series_indices[idx],
                )?;
            }
        }
        if let Some(tracker) = tracker_idx {
            for (idx, series) in all_left.iter().enumerate() {
                self.update_fill_right_group_presence(
                    tracker,
                    series,
                    this_series.left_series_indices[idx],
                )?;
            }
        }
        let merged_left = self.merge_single_side(
            std::mem::take(&mut all_left),
            this_series.left_series_indices.clone(),
            true,
        )?;
        let right_data = if fill_missing_right {
            InstantVectorSeriesData::default()
        } else if is_last_use {
            std::mem::take(&mut self.right_sides[side_idx].merged_data)
        } else {
            self.right_sides[side_idx]
                .merged_data
                .clone_with_tracker(&self.tracker)?
        };
        let fill_options = self.fill_left_options(&this_series, is_last_use);
        let (mut final_result, fill_left_result) = self.evaluator.compute_result(
            merged_left,
            right_data,
            true,
            is_last_use,
            &fill_options,
        )?;
        if fill_missing_right {
            if let Some(tracker) = tracker_idx {
                self.finish_fill_right_group(tracker);
            }
            return Ok(final_result);
        }
        if matches!(fill_options.mode, MissingLeftMode::Separate) {
            if fill_left_carrier {
                final_result = self.merge_group_fill_left_points(final_result, fill_left_result)?;
            } else if let Some(holder) =
                this_series.fill.as_ref().and_then(|fill| fill.split_holder)
            {
                let has_name_dropped_sibling = self.remaining_series.iter().any(|series| {
                    series
                        .fill
                        .as_ref()
                        .is_some_and(|fill| fill.name_dropped && fill.split_holder == Some(holder))
                });
                if has_name_dropped_sibling {
                    self.split_holders[holder].fill_left = fill_left_result;
                    self.split_holders[holder].computed = true;
                } else {
                    put_instant_vector_series_data(fill_left_result, &self.tracker);
                }
            }
        }
        if is_last_use {
            self.finish_right_side(side_idx);
        }
        Ok(final_result)
    }
}

struct EmptyOperator;

impl Operator for EmptyOperator {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }
    fn close(&mut self) {}
    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        Err("empty operator finalized".into())
    }
}

impl SeriesOperator for EmptyOperator {
    fn series_metadata(
        &mut self,
        _: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        Ok(Vec::new())
    }
}

impl InstantVectorOperator for EmptyOperator {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        Err(Error::Eos)
    }
}
