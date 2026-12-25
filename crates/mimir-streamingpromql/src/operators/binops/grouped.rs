//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/binops/grouped_vector_vector_binary_operation.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;
use mimir_promql::promqlext::retains_metric_name;
use mimir_promql::{VectorMatchCardinality, VectorMatching};
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};

use super::binary_operation::{
    build_matchers, format_conflict_error, vector_matching_group_key_func, FillLeftOptions, Hints,
    VectorVectorEvaluator,
};
use crate::operators::series_merging::{merge_series, MergeConflict};
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::{InstantVectorOperator, Operator, PrepareParams, SeriesOperator};
use crate::types::pool::{get_bool_slice, get_int_slice, put_bool_slice, put_int_slice};

const MULTIPLE_MATCHES_ON_MANY_SIDE: &str =
    "multiple matches for labels: grouping labels must ensure unique matches";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Side {
    Left,
    Right,
}

#[derive(Default)]
pub struct ManySide {
    series_indices: Option<Vec<usize>>,
    merged_data: InstantVectorSeriesData,
    output_series_count: usize,
}

#[derive(Default)]
pub struct OneSide {
    series_indices: Option<Vec<usize>>,
    merged_data: InstantVectorSeriesData,
    output_series_count: usize,
    match_group: Option<usize>,
}

#[derive(Default)]
struct MatchGroup {
    presence: Vec<i64>,
    one_side_count: usize,
}

#[derive(Clone, Copy)]
pub struct GroupedOutputSeries {
    many_side: usize,
    one_side: usize,
}

#[derive(Default)]
struct SideBuffer {
    next_index_to_read: usize,
    series_used: Option<Vec<bool>>,
    last_series_index_used: isize,
    buffer: BTreeMap<usize, InstantVectorSeriesData>,
}

impl SideBuffer {
    fn get_series(
        &mut self,
        source: &mut dyn InstantVectorOperator,
        indices: &[usize],
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<Vec<InstantVectorSeriesData>, Error> {
        let mut out = Vec::with_capacity(indices.len());
        for index in indices {
            out.push(self.get_single_series(source, *index, tracker)?);
        }
        if self.next_index_to_read as isize > self.last_series_index_used {
            source.finished_reading()?;
        }
        Ok(out)
    }

    fn get_single_series(
        &mut self,
        source: &mut dyn InstantVectorOperator,
        series_index: usize,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) -> Result<InstantVectorSeriesData, Error> {
        while series_index > self.next_index_to_read {
            let data = source.next_series()?;
            let used = self
                .series_used
                .as_ref()
                .is_none_or(|used| used.get(self.next_index_to_read).copied().unwrap_or(false));
            if used {
                self.buffer.insert(self.next_index_to_read, data);
            } else {
                super::operator_buffer::put_instant_vector_series_data(data, tracker);
            }
            self.next_index_to_read += 1;
        }
        if series_index == self.next_index_to_read {
            self.next_index_to_read += 1;
            return source.next_series();
        }
        Ok(self.buffer.remove(&series_index).unwrap_or_default())
    }

    fn finished_reading(
        &mut self,
        tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
    ) {
        for (_, data) in std::mem::take(&mut self.buffer) {
            super::operator_buffer::put_instant_vector_series_data(data, tracker);
        }
        if let Some(mut used) = self.series_used.take() {
            put_bool_slice(&mut used, tracker);
        }
    }
}

pub struct GroupedVectorVectorBinaryOperation {
    left: Option<Box<dyn InstantVectorOperator>>,
    right: Option<Box<dyn InstantVectorOperator>>,
    op: ItemType,
    return_bool: bool,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    vector_matching: VectorMatching,
    expression_position: PositionRange,
    time_range: QueryTimeRange,
    hints: Option<Hints>,
    evaluator: VectorVectorEvaluator,
    remaining_series: Vec<GroupedOutputSeries>,
    one_side: Side,
    many_side: Side,
    one_side_buffer: SideBuffer,
    many_side_buffer: SideBuffer,
    one_side_metadata: Vec<SeriesMetadata>,
    many_side_metadata: Vec<SeriesMetadata>,
    one_sides: Vec<OneSide>,
    many_sides: Vec<ManySide>,
    match_groups: Vec<MatchGroup>,
}

impl GroupedVectorVectorBinaryOperation {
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
            None,
            None,
        )?;
        let mut vector_matching = vector_matching;
        let (one_side, many_side) = match vector_matching.card {
            VectorMatchCardinality::OneToMany => (Side::Left, Side::Right),
            VectorMatchCardinality::ManyToOne => (Side::Right, Side::Left),
            _ => {
                return Err(format!(
                    "unsupported cardinality '{}'",
                    vector_matching.card.as_str()
                )
                .into())
            }
        };
        vector_matching.include.sort();
        Ok(Self {
            left: Some(left),
            right: Some(right),
            op,
            return_bool,
            tracker,
            vector_matching,
            expression_position,
            time_range,
            hints,
            evaluator,
            remaining_series: Vec::new(),
            one_side,
            many_side,
            one_side_buffer: SideBuffer::default(),
            many_side_buffer: SideBuffer::default(),
            one_side_metadata: Vec::new(),
            many_side_metadata: Vec::new(),
            one_sides: Vec::new(),
            many_sides: Vec::new(),
            match_groups: Vec::new(),
        })
    }

    fn one_operand_mut(&mut self) -> Option<&mut Box<dyn InstantVectorOperator>> {
        match self.one_side {
            Side::Left => self.left.as_mut(),
            Side::Right => self.right.as_mut(),
        }
    }

    fn many_operand_mut(&mut self) -> Option<&mut Box<dyn InstantVectorOperator>> {
        match self.many_side {
            Side::Left => self.left.as_mut(),
            Side::Right => self.right.as_mut(),
        }
    }

    fn load_series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
    ) -> Result<bool, Error> {
        let (one_matchers, include_matchers) = separate_include_label_matchers(
            matchers,
            &self.vector_matching.include,
            self.vector_matching.on,
            &self.vector_matching.matching_labels,
        );
        let tracker = self.tracker.clone();
        let operand = self
            .one_operand_mut()
            .ok_or_else(|| Error::Message("one side operator is missing".to_string()))?;
        self.one_side_metadata = operand.series_metadata(&one_matchers, tracker)?;
        if self.one_side_metadata.is_empty() {
            return Ok(false);
        }
        let many_matchers = if self.hints.is_some() {
            let mut built = build_matchers(&self.one_side_metadata, self.hints.as_ref());
            built.extend(include_matchers);
            built
        } else {
            matchers.to_vec()
        };
        let tracker = self.tracker.clone();
        let operand = self
            .many_operand_mut()
            .ok_or_else(|| Error::Message("many side operator is missing".to_string()))?;
        self.many_side_metadata = operand.series_metadata(&many_matchers, tracker)?;
        Ok(!self.many_side_metadata.is_empty())
    }

    #[allow(clippy::type_complexity)]
    fn compute_output_series(
        &mut self,
    ) -> Result<
        (
            Vec<SeriesMetadata>,
            Vec<GroupedOutputSeries>,
            Vec<bool>,
            isize,
            Vec<bool>,
            isize,
        ),
        Error,
    > {
        let group_key = vector_matching_group_key_func(&self.vector_matching);
        let additional_key = self.additional_labels_key_func();
        let mut one_side_map: BTreeMap<Vec<u8>, BTreeMap<Vec<u8>, usize>> = BTreeMap::new();
        for (idx, metadata) in self.one_side_metadata.iter().enumerate() {
            let group = group_key(&metadata.labels);
            let additional = additional_key(&metadata.labels);
            let group_entry = one_side_map.entry(group).or_default();
            let one_idx = *group_entry.entry(additional).or_insert_with(|| {
                self.one_sides.push(OneSide {
                    series_indices: Some(Vec::new()),
                    ..OneSide::default()
                });
                self.one_sides.len() - 1
            });
            if let Some(indices) = self.one_sides[one_idx].series_indices.as_mut() {
                indices.push(idx);
            }
        }

        let mut output_map: BTreeMap<Vec<u8>, (Labels, GroupedOutputSeries)> = BTreeMap::new();
        let mut many_side_map: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
        let many_key = self.many_side_group_key_func();
        let output_labels = self.output_series_labels_func();
        let mut many_used = get_bool_slice(self.many_side_metadata.len(), &self.tracker)?;
        many_used.truncate(self.many_side_metadata.len());
        let mut last_many_used: isize = -1;
        let mut output_map_key_bytes = 0u64;

        for (idx, metadata) in self.many_side_metadata.iter().enumerate() {
            let group = group_key(&metadata.labels);
            let Some(one_group) = one_side_map.get(&group) else {
                continue;
            };
            many_used[idx] = true;
            last_many_used = idx as isize;
            let many_group_key = many_key(&metadata.labels);
            if let Some(many_idx) = many_side_map.get(&many_group_key).copied() {
                if let Some(indices) = self.many_sides[many_idx].series_indices.as_mut() {
                    indices.push(idx);
                }
                continue;
            }
            let many_idx = self.many_sides.len();
            self.many_sides.push(ManySide {
                series_indices: Some(vec![idx]),
                ..ManySide::default()
            });
            many_side_map.insert(many_group_key, many_idx);

            for one_idx in one_group.values().copied() {
                let one_first = self.one_sides[one_idx]
                    .series_indices
                    .as_ref()
                    .and_then(|indices| indices.first())
                    .copied()
                    .unwrap_or(0);
                let labels =
                    output_labels(&self.one_side_metadata[one_first].labels, &metadata.labels);
                let key = labels_bytes(&labels);
                if output_map.contains_key(&key) {
                    continue;
                }
                self.one_sides[one_idx].output_series_count += 1;
                self.many_sides[many_idx].output_series_count += 1;
                self.tracker.increase_memory_consumption_by_source(
                    labels.byte_size(),
                    mimir_proto::client::streaming::MemoryConsumptionSource::Labels,
                )?;
                let key_bytes = key.len() as u64;
                self.tracker
                    .increase_memory_consumption_by_source(
                        key_bytes,
                        mimir_proto::client::streaming::MemoryConsumptionSource::BinaryOperationOutputSeries,
                    )?;
                output_map_key_bytes += key_bytes;
                output_map.insert(
                    key,
                    (
                        labels,
                        GroupedOutputSeries {
                            many_side: many_idx,
                            one_side: one_idx,
                        },
                    ),
                );
            }
        }

        let mut one_used = get_bool_slice(self.one_side_metadata.len(), &self.tracker)?;
        one_used.truncate(self.one_side_metadata.len());
        let mut last_one_used: isize = -1;
        let mut remaining_one_sides = self.one_sides.len();
        for one_group in one_side_map.values() {
            let mut match_group = None;
            for one_idx in one_group.values().copied() {
                remaining_one_sides -= 1;
                if self.one_sides[one_idx].output_series_count == 0 {
                    break;
                }
                if match_group.is_none() && one_group.len() > 1 {
                    self.match_groups.push(MatchGroup {
                        presence: Vec::new(),
                        one_side_count: one_group.len(),
                    });
                    match_group = Some(self.match_groups.len() - 1);
                }
                self.one_sides[one_idx].match_group = match_group;
                if let Some(indices) = &self.one_sides[one_idx].series_indices {
                    for idx in indices {
                        one_used[*idx] = true;
                    }
                    if let Some(last) = indices.last() {
                        last_one_used = last_one_used.max(*last as isize);
                    }
                }
            }
        }
        if remaining_one_sides > 0 {
            for one_idx in 0..self.one_sides.len() {
                if self.one_sides[one_idx].output_series_count == 0 {
                    self.release_side(true, one_idx);
                }
            }
        }

        let mut metadata =
            crate::types::pool::get_series_metadata_slice(output_map.len(), &self.tracker)?;
        let mut series = Vec::with_capacity(output_map.len());
        for (labels, output) in output_map.into_values() {
            metadata.push(SeriesMetadata {
                labels,
                drop_name: false,
            });
            series.push(output);
        }
        self.tracker.decrease_memory_consumption_by_source(
            output_map_key_bytes,
            mimir_proto::client::streaming::MemoryConsumptionSource::BinaryOperationOutputSeries,
        );
        Ok((
            metadata,
            series,
            one_used,
            last_one_used,
            many_used,
            last_many_used,
        ))
    }

    #[allow(clippy::type_complexity)]
    fn additional_labels_key_func(&self) -> Box<dyn Fn(&Labels) -> Vec<u8>> {
        if self.vector_matching.include.is_empty() {
            return Box::new(|_| Vec::new());
        }
        let include = self.vector_matching.include.clone();
        Box::new(move |labels| {
            let mut buf = Vec::new();
            let names: Vec<&str> = include.iter().map(String::as_str).collect();
            labels.bytes_with_labels(&mut buf, &names);
            buf
        })
    }

    fn should_remove_metric_name_from_many_side(&self) -> bool {
        !retains_metric_name(self.op, self.return_bool)
    }

    #[allow(clippy::type_complexity)]
    fn many_side_group_key_func(&self) -> Box<dyn Fn(&Labels) -> Vec<u8>> {
        let should_remove = self.should_remove_metric_name_from_many_side();
        if !should_remove && self.vector_matching.include.is_empty() {
            return Box::new(labels_bytes);
        }
        if self.vector_matching.include.is_empty() {
            return Box::new(|labels| {
                let mut buf = Vec::new();
                labels.bytes_without_labels(&mut buf, &[METRIC_NAME]);
                buf
            });
        }
        let mut remove = Vec::new();
        for label in &self.vector_matching.include {
            if label == METRIC_NAME
                || self.vector_matching.on
                || self
                    .vector_matching
                    .matching_labels
                    .iter()
                    .any(|name| name == label)
            {
                remove.push(label.clone());
            }
        }
        if should_remove {
            remove.push(METRIC_NAME.to_string());
        }
        remove.sort();
        Box::new(move |labels| {
            let mut buf = Vec::new();
            let names: Vec<&str> = remove.iter().map(String::as_str).collect();
            labels.bytes_without_labels(&mut buf, &names);
            buf
        })
    }

    #[allow(clippy::type_complexity)]
    fn output_series_labels_func(&self) -> Box<dyn Fn(&Labels, &Labels) -> Labels> {
        let should_remove = self.should_remove_metric_name_from_many_side();
        if self.vector_matching.include.is_empty() {
            if should_remove {
                return Box::new(|_, many| many.drop_metric_name());
            }
            return Box::new(|_, many| many.clone());
        }
        let include = self.vector_matching.include.clone();
        Box::new(move |one, many| {
            let mut builder = LabelsBuilder::new(many.clone());
            if should_remove {
                builder.del(&[METRIC_NAME]);
            }
            for label in &include {
                builder.set(label, one.get(label));
            }
            builder.labels()
        })
    }

    pub fn sort_series_for_test(
        metadata: &mut [SeriesMetadata],
        series: &mut [GroupedOutputSeries],
        one_sides: &[OneSide],
        many_sides: &[ManySide],
    ) {
        Self::sort_series(metadata, series, one_sides, many_sides)
    }

    fn sort_series(
        metadata: &mut [SeriesMetadata],
        series: &mut [GroupedOutputSeries],
        one_sides: &[OneSide],
        many_sides: &[ManySide],
    ) {
        let mut pairs: Vec<_> = metadata
            .iter()
            .cloned()
            .zip(series.iter().copied())
            .collect();
        pairs.sort_by(|a, b| {
            let a_many = many_sides[a.1.many_side]
                .series_indices
                .as_ref()
                .and_then(|indices| indices.last())
                .copied()
                .unwrap_or(0);
            let b_many = many_sides[b.1.many_side]
                .series_indices
                .as_ref()
                .and_then(|indices| indices.last())
                .copied()
                .unwrap_or(0);
            a_many.cmp(&b_many).then_with(|| {
                let a_one = one_sides[a.1.one_side]
                    .series_indices
                    .as_ref()
                    .and_then(|indices| indices.last())
                    .copied()
                    .unwrap_or(0);
                let b_one = one_sides[b.1.one_side]
                    .series_indices
                    .as_ref()
                    .and_then(|indices| indices.last())
                    .copied()
                    .unwrap_or(0);
                a_one.cmp(&b_one)
            })
        });
        for (idx, (m, s)) in pairs.into_iter().enumerate() {
            metadata[idx] = m;
            series[idx] = s;
        }
    }

    fn ensure_one_side_populated(&mut self, side_idx: usize) -> Result<(), Error> {
        if self.one_sides[side_idx].series_indices.is_none() {
            return Ok(());
        }
        let indices = self.one_sides[side_idx]
            .series_indices
            .take()
            .unwrap_or_default();
        let mut buffer = std::mem::take(&mut self.one_side_buffer);
        let tracker = self.tracker.clone();
        let operand = self
            .one_operand_mut()
            .ok_or_else(|| Error::Message("one side operator is missing".to_string()))?;
        let data = buffer.get_series(operand.as_mut(), &indices, &tracker)?;
        self.one_side_buffer = buffer;
        self.update_one_side_presence(side_idx, &data, &indices)?;
        self.one_sides[side_idx].merged_data = self.merge_one_side(data, indices)?;
        Ok(())
    }

    fn update_one_side_presence(
        &mut self,
        side_idx: usize,
        data: &[InstantVectorSeriesData],
        indices: &[usize],
    ) -> Result<(), Error> {
        let Some(group_idx) = self.one_sides[side_idx].match_group else {
            return Ok(());
        };
        if self.match_groups[group_idx].presence.is_empty() {
            let mut presence = get_int_slice(self.time_range.step_count, &self.tracker)?;
            presence.resize(self.time_range.step_count, -1);
            self.match_groups[group_idx].presence = presence;
        }
        for (data_idx, series) in data.iter().enumerate() {
            let series_idx = indices[data_idx];
            for p in &series.floats {
                let step = self.time_range.point_index(p.t) as usize;
                let existing = self.match_groups[group_idx].presence[step];
                if existing != -1 {
                    return Err(format_conflict_error(
                        existing as usize,
                        series_idx as isize,
                        "duplicate series",
                        p.t,
                        &self.one_side_metadata,
                        self.one_side_handedness(),
                        &self.vector_matching,
                        self.op,
                        self.return_bool,
                    ));
                }
                self.match_groups[group_idx].presence[step] = series_idx as i64;
            }
            for p in &series.histograms {
                let step = self.time_range.point_index(p.t) as usize;
                let existing = self.match_groups[group_idx].presence[step];
                if existing != -1 {
                    return Err(format_conflict_error(
                        existing as usize,
                        series_idx as isize,
                        "duplicate series",
                        p.t,
                        &self.one_side_metadata,
                        self.one_side_handedness(),
                        &self.vector_matching,
                        self.op,
                        self.return_bool,
                    ));
                }
                self.match_groups[group_idx].presence[step] = series_idx as i64;
            }
        }
        self.match_groups[group_idx].one_side_count -= 1;
        if self.match_groups[group_idx].one_side_count == 0 {
            let mut presence = std::mem::take(&mut self.match_groups[group_idx].presence);
            put_int_slice(&mut presence, &self.tracker);
        }
        Ok(())
    }

    fn merge_one_side(
        &mut self,
        data: Vec<InstantVectorSeriesData>,
        indices: Vec<usize>,
    ) -> Result<InstantVectorSeriesData, Error> {
        let (merged, conflict) = merge_series(data, indices, &self.tracker)?;
        if let Some(conflict) = conflict {
            return Err(self.conflict_error(conflict, true));
        }
        Ok(merged)
    }

    fn merge_many_side(
        &mut self,
        data: Vec<InstantVectorSeriesData>,
        indices: Vec<usize>,
    ) -> Result<InstantVectorSeriesData, Error> {
        let (merged, conflict) = merge_series(data, indices, &self.tracker)?;
        if conflict.is_some() {
            return Err(MULTIPLE_MATCHES_ON_MANY_SIDE.into());
        }
        Ok(merged)
    }

    fn conflict_error(&self, conflict: MergeConflict, one_side: bool) -> Error {
        let metadata = if one_side {
            &self.one_side_metadata
        } else {
            &self.many_side_metadata
        };
        let side = if one_side {
            self.one_side_handedness()
        } else if self.one_side == Side::Left {
            "right"
        } else {
            "left"
        };
        format_conflict_error(
            conflict.first_conflicting_series_index,
            conflict
                .second_conflicting_series_index
                .map_or(-1, |idx| idx as isize),
            &conflict.description,
            conflict.timestamp,
            metadata,
            side,
            &self.vector_matching,
            self.op,
            self.return_bool,
        )
    }

    fn ensure_many_side_populated(&mut self, side_idx: usize) -> Result<(), Error> {
        if self.many_sides[side_idx].series_indices.is_none() {
            return Ok(());
        }
        let indices = self.many_sides[side_idx]
            .series_indices
            .take()
            .unwrap_or_default();
        let mut buffer = std::mem::take(&mut self.many_side_buffer);
        let tracker = self.tracker.clone();
        let operand = self
            .many_operand_mut()
            .ok_or_else(|| Error::Message("many side operator is missing".to_string()))?;
        let data = buffer.get_series(operand.as_mut(), &indices, &tracker)?;
        self.many_side_buffer = buffer;
        self.many_sides[side_idx].merged_data = self.merge_many_side(data, indices)?;
        Ok(())
    }

    fn one_side_handedness(&self) -> &'static str {
        match self.vector_matching.card {
            VectorMatchCardinality::OneToMany => "left",
            VectorMatchCardinality::ManyToOne => "right",
            _ => "left",
        }
    }

    fn release_side(&mut self, one_side: bool, side_idx: usize) {
        if one_side {
            let side = &mut self.one_sides[side_idx];
            let data = std::mem::take(&mut side.merged_data);
            super::operator_buffer::put_instant_vector_series_data(data, &self.tracker);
            if let Some(group_idx) = side.match_group.take() {
                let mut presence = std::mem::take(&mut self.match_groups[group_idx].presence);
                put_int_slice(&mut presence, &self.tracker);
            }
        } else {
            let side = &mut self.many_sides[side_idx];
            let data = std::mem::take(&mut side.merged_data);
            super::operator_buffer::put_instant_vector_series_data(data, &self.tracker);
        }
    }

    pub fn release_unread_data_for_test(&mut self) {
        for source in [&mut self.left, &mut self.right] {
            let Some(source) = source else {
                continue;
            };
            while let Ok(data) = source.next_series() {
                super::operator_buffer::put_instant_vector_series_data(data, &self.tracker);
            }
        }
    }
}

fn labels_bytes(labels: &Labels) -> Vec<u8> {
    let mut bytes = Vec::new();
    labels.bytes(&mut bytes);
    bytes
}

fn clone_series_data(
    data: &InstantVectorSeriesData,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) -> InstantVectorSeriesData {
    let mut floats = crate::types::pool::get_fpoint_slice(data.floats.len(), tracker)
        .unwrap_or_else(|_| Vec::new());
    floats.extend_from_slice(&data.floats);
    let mut histograms = crate::types::pool::get_hpoint_slice(data.histograms.len(), tracker)
        .unwrap_or_else(|_| Vec::new());
    for point in &data.histograms {
        histograms.push(crate::types::data::HPoint {
            t: point.t,
            h: point
                .h
                .as_ref()
                .map(|histogram| Arc::new((**histogram).clone())),
        });
    }
    InstantVectorSeriesData { floats, histograms }
}

fn separate_include_label_matchers(
    matchers: &[crate::types::operator::Matcher],
    include: &[String],
    on: bool,
    matching_labels: &[String],
) -> (
    crate::types::operator::Matchers,
    crate::types::operator::Matchers,
) {
    if matchers.is_empty() {
        return (Vec::new(), Vec::new());
    }
    if !on && include.is_empty() {
        return (matchers.to_vec(), Vec::new());
    }
    let mut one_side = Vec::new();
    let mut many_side = Vec::new();
    for matcher in matchers {
        let is_include = include.iter().any(|label| label == &matcher.name);
        let is_matching = matching_labels.iter().any(|label| label == &matcher.name);
        if !is_include && (!on || is_matching) {
            one_side.push(matcher.clone());
        } else {
            many_side.push(matcher.clone());
        }
    }
    (one_side, many_side)
}

impl Operator for GroupedVectorVectorBinaryOperation {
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
        self.one_side_buffer.finished_reading(&self.tracker);
        self.many_side_buffer.finished_reading(&self.tracker);
        for idx in 0..self.remaining_series.len() {
            let series = self.remaining_series[idx];
            self.release_side(true, series.one_side);
            self.release_side(false, series.many_side);
        }
        self.remaining_series.clear();
        let mut one_side_metadata = std::mem::take(&mut self.one_side_metadata);
        let mut many_side_metadata = std::mem::take(&mut self.many_side_metadata);
        crate::types::pool::put_series_metadata_slice(&mut one_side_metadata, &self.tracker);
        crate::types::pool::put_series_metadata_slice(&mut many_side_metadata, &self.tracker);
        let left_result = match self.left.as_mut() {
            Some(left) => left.finished_reading(),
            None => Ok(()),
        };
        let right_result = match self.right.as_mut() {
            Some(right) => right.finished_reading(),
            None => Ok(()),
        };
        left_result?;
        right_result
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

impl SeriesOperator for GroupedVectorVectorBinaryOperation {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if !self.load_series_metadata(matchers)? {
            self.finished_reading()?;
            return Ok(Vec::new());
        }
        let (mut metadata, mut series, mut one_used, last_one, mut many_used, last_many) =
            self.compute_output_series()?;
        if metadata.is_empty() {
            let mut metadata = std::mem::take(&mut metadata);
            crate::types::pool::put_series_metadata_slice(&mut metadata, &self.tracker);
            crate::types::pool::put_bool_slice(&mut one_used, &self.tracker);
            crate::types::pool::put_bool_slice(&mut many_used, &self.tracker);
            self.finished_reading()?;
            return Ok(Vec::new());
        }
        Self::sort_series(
            &mut metadata,
            &mut series,
            &self.one_sides,
            &self.many_sides,
        );
        self.remaining_series = series;
        self.one_side_buffer.series_used = Some(one_used);
        self.one_side_buffer.last_series_index_used = last_one;
        self.many_side_buffer.series_used = Some(many_used);
        self.many_side_buffer.last_series_index_used = last_many;
        Ok(metadata)
    }
}

impl InstantVectorOperator for GroupedVectorVectorBinaryOperation {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.remaining_series.is_empty() {
            return Err(Error::Eos);
        }
        let this_series = self.remaining_series.remove(0);
        self.ensure_one_side_populated(this_series.one_side)?;
        self.ensure_many_side_populated(this_series.many_side)?;

        self.one_sides[this_series.one_side].output_series_count -= 1;
        let last_one = self.one_sides[this_series.one_side].output_series_count == 0;
        self.many_sides[this_series.many_side].output_series_count -= 1;
        let last_many = self.many_sides[this_series.many_side].output_series_count == 0;

        // The final output series for a side takes ownership of that side's
        // merged data, so clear it to avoid returning it to the pool twice.
        let one_data = if last_one {
            std::mem::take(&mut self.one_sides[this_series.one_side].merged_data)
        } else {
            clone_series_data(
                &self.one_sides[this_series.one_side].merged_data,
                &self.tracker,
            )
        };
        let many_data = if last_many {
            std::mem::take(&mut self.many_sides[this_series.many_side].merged_data)
        } else {
            clone_series_data(
                &self.many_sides[this_series.many_side].merged_data,
                &self.tracker,
            )
        };
        let (result, _) = match self.vector_matching.card {
            VectorMatchCardinality::OneToMany => self.evaluator.compute_result(
                one_data,
                many_data,
                last_one,
                last_many,
                &FillLeftOptions::in_result(),
            )?,
            VectorMatchCardinality::ManyToOne => self.evaluator.compute_result(
                many_data,
                one_data,
                last_many,
                last_one,
                &FillLeftOptions::in_result(),
            )?,
            _ => return Err("unsupported cardinality".into()),
        };
        Ok(result)
    }
}
