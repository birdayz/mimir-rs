//! Ported from github.com/grafana/mimir/pkg/streamingpromql/types/stats.go.

use std::collections::BTreeMap;
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::statspb::SafeStats;
use mimir_proto::streamingpromqlpb;
use mimir_tsdb::chunkenc::FloatHistogram;

use crate::types::data::{FPoint, QueryTimeRange};
use crate::types::ring::{equivalent_float_sample_count, FPointRingBuffer, HPointRingBuffer};

#[derive(Clone, Debug, Default)]
pub struct NodeQueryCost {
    pub node_id: i64,
    pub samples_read: i64,
}

#[derive(Clone, Debug, PartialEq)]
struct NodeSamples {
    samples_processed_per_step: Vec<i64>,
    samples_read_if_subsequent_step: Vec<i64>,
    samples_read_if_first_step: Vec<i64>,
}

impl NodeSamples {
    fn new(step_count: usize) -> Self {
        Self {
            samples_processed_per_step: vec![0; step_count],
            samples_read_if_subsequent_step: vec![0; step_count],
            samples_read_if_first_step: vec![0; step_count],
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
struct SubsetStats {
    samples_processed_per_step: Vec<i64>,
    samples_read_if_subsequent_step: Vec<i64>,
    samples_read_if_first_step: Vec<i64>,
    samples_per_node: BTreeMap<i64, NodeSamples>,
    step_count: usize,
}

impl SubsetStats {
    fn tracked_bytes(&self) -> u64 {
        let mut bytes = (self.samples_processed_per_step.capacity()
            + self.samples_read_if_subsequent_step.capacity()
            + self.samples_read_if_first_step.capacity()) as u64
            * 8;
        for node in self.samples_per_node.values() {
            bytes += (node.samples_processed_per_step.capacity()
                + node.samples_read_if_subsequent_step.capacity()
                + node.samples_read_if_first_step.capacity()) as u64
                * 8;
        }
        bytes
    }

    fn new(step_count: usize) -> Self {
        Self {
            samples_processed_per_step: vec![0; step_count],
            samples_read_if_subsequent_step: vec![0; step_count],
            samples_read_if_first_step: vec![0; step_count],
            samples_per_node: BTreeMap::new(),
            step_count,
        }
    }

    fn node(&mut self, node_id: i64) -> &mut NodeSamples {
        let step_count = self.step_count;
        self.samples_per_node
            .entry(node_id)
            .or_insert_with(|| NodeSamples::new(step_count))
    }

    fn add(&mut self, other: &SubsetStats) {
        for idx in 0..self.step_count {
            self.samples_processed_per_step[idx] += other.samples_processed_per_step[idx];
            self.samples_read_if_subsequent_step[idx] += other.samples_read_if_subsequent_step[idx];
            self.samples_read_if_first_step[idx] += other.samples_read_if_first_step[idx];
        }
        let step_count = self.step_count;
        for (node_id, other_samples) in &other.samples_per_node {
            let ours = self.node(*node_id);
            for idx in 0..step_count {
                ours.samples_processed_per_step[idx] +=
                    other_samples.samples_processed_per_step[idx];
                ours.samples_read_if_subsequent_step[idx] +=
                    other_samples.samples_read_if_subsequent_step[idx];
                ours.samples_read_if_first_step[idx] +=
                    other_samples.samples_read_if_first_step[idx];
            }
        }
    }

    fn track(
        &mut self,
        point_index: i64,
        samples_processed: i64,
        samples_read_if_subsequent_step: i64,
        samples_read_if_first_step: i64,
        node_id: i64,
    ) -> Result<(), crate::types::operator::Error> {
        let Some(slot) = self
            .samples_processed_per_step
            .get_mut(point_index as usize)
        else {
            return Err(format!("point index {point_index} out of range").into());
        };
        *slot += samples_processed;
        self.samples_read_if_subsequent_step[point_index as usize] +=
            samples_read_if_subsequent_step;
        self.samples_read_if_first_step[point_index as usize] += samples_read_if_first_step;
        if node_id != 0 {
            let node = self.node(node_id);
            node.samples_processed_per_step[point_index as usize] += samples_processed;
            node.samples_read_if_subsequent_step[point_index as usize] +=
                samples_read_if_subsequent_step;
            node.samples_read_if_first_step[point_index as usize] += samples_read_if_first_step;
        }
        Ok(())
    }

    fn track_many(
        &mut self,
        counts: &[(i64, i64)],
        node_id: i64,
    ) -> Result<(), crate::types::operator::Error> {
        if counts.len() > self.step_count {
            return Err(format!("point index {} out of range", counts.len() - 1).into());
        }
        for (idx, &(count, subseq)) in counts.iter().enumerate() {
            self.samples_processed_per_step[idx] += count;
            self.samples_read_if_subsequent_step[idx] += subseq;
            self.samples_read_if_first_step[idx] += count;
        }
        if node_id != 0 {
            let node = self.node(node_id);
            for (idx, &(count, subseq)) in counts.iter().enumerate() {
                node.samples_processed_per_step[idx] += count;
                node.samples_read_if_subsequent_step[idx] += subseq;
                node.samples_read_if_first_step[idx] += count;
            }
        }
        Ok(())
    }

    fn add_single_step(&mut self, dest_idx: usize, source: &SubsetStats, source_idx: usize) {
        self.samples_processed_per_step[dest_idx] += source.samples_processed_per_step[source_idx];
        self.samples_read_if_subsequent_step[dest_idx] +=
            source.samples_read_if_subsequent_step[source_idx];
        self.samples_read_if_first_step[dest_idx] += source.samples_read_if_first_step[source_idx];
        for (node_id, source_samples) in &source.samples_per_node {
            let ours = self.node(*node_id);
            ours.samples_processed_per_step[dest_idx] +=
                source_samples.samples_processed_per_step[source_idx];
            ours.samples_read_if_subsequent_step[dest_idx] +=
                source_samples.samples_read_if_subsequent_step[source_idx];
            ours.samples_read_if_first_step[dest_idx] +=
                source_samples.samples_read_if_first_step[source_idx];
        }
    }

    fn set_from_subquery(
        &mut self,
        source: &SubsetStats,
        parent_idx: usize,
        first_inner_idx: usize,
        first_new_samples_inner_idx: usize,
        last_idx: usize,
        have_timestamp: bool,
    ) {
        if first_inner_idx > last_idx || last_idx >= source.samples_processed_per_step.len() {
            return;
        }
        self.samples_processed_per_step[parent_idx] += source.samples_processed_per_step
            [first_inner_idx..=last_idx]
            .iter()
            .sum::<i64>();
        if !have_timestamp && first_new_samples_inner_idx <= last_idx {
            self.samples_read_if_subsequent_step[parent_idx] += source
                .samples_read_if_subsequent_step[first_new_samples_inner_idx..=last_idx]
                .iter()
                .sum::<i64>();
        }
        for inner_idx in first_inner_idx..=last_idx {
            if inner_idx == first_inner_idx {
                self.samples_read_if_first_step[parent_idx] +=
                    source.samples_read_if_first_step[inner_idx];
            } else {
                self.samples_read_if_first_step[parent_idx] +=
                    source.samples_read_if_subsequent_step[inner_idx];
            }
        }
        for (node_id, source_samples) in &source.samples_per_node {
            let ours = self.node(*node_id);
            ours.samples_processed_per_step[parent_idx] += source_samples
                .samples_processed_per_step[first_inner_idx..=last_idx]
                .iter()
                .sum::<i64>();
            if !have_timestamp && first_new_samples_inner_idx <= last_idx {
                ours.samples_read_if_subsequent_step[parent_idx] += source_samples
                    .samples_read_if_subsequent_step[first_new_samples_inner_idx..=last_idx]
                    .iter()
                    .sum::<i64>();
            }
            for inner_idx in first_inner_idx..=last_idx {
                if inner_idx == first_inner_idx {
                    ours.samples_read_if_first_step[parent_idx] +=
                        source_samples.samples_read_if_first_step[inner_idx];
                } else {
                    ours.samples_read_if_first_step[parent_idx] +=
                        source_samples.samples_read_if_subsequent_step[inner_idx];
                }
            }
        }
    }

    fn set_from_step_invariant(&mut self, source: &SubsetStats) {
        for idx in 0..self.step_count {
            self.samples_processed_per_step[idx] = source.samples_processed_per_step[0];
            self.samples_read_if_subsequent_step[idx] = source.samples_read_if_subsequent_step[0];
            self.samples_read_if_first_step[idx] = source.samples_read_if_first_step[0];
        }
        let step_count = self.step_count;
        for (node_id, source_samples) in &source.samples_per_node {
            let ours = self.node(*node_id);
            for idx in 0..step_count {
                ours.samples_processed_per_step[idx] = source_samples.samples_processed_per_step[0];
                ours.samples_read_if_subsequent_step[idx] =
                    source_samples.samples_read_if_subsequent_step[0];
                ours.samples_read_if_first_step[idx] = source_samples.samples_read_if_first_step[0];
            }
        }
    }

    fn copy_from(&mut self, source: &SubsetStats) {
        self.samples_processed_per_step
            .copy_from_slice(&source.samples_processed_per_step);
        self.samples_read_if_subsequent_step
            .copy_from_slice(&source.samples_read_if_subsequent_step);
        self.samples_read_if_first_step
            .copy_from_slice(&source.samples_read_if_first_step);
        for (node_id, source_samples) in &source.samples_per_node {
            let ours = self.node(*node_id);
            ours.samples_processed_per_step
                .copy_from_slice(&source_samples.samples_processed_per_step);
            ours.samples_read_if_subsequent_step
                .copy_from_slice(&source_samples.samples_read_if_subsequent_step);
            ours.samples_read_if_first_step
                .copy_from_slice(&source_samples.samples_read_if_first_step);
        }
    }

    fn copy_single_step_from(&mut self, source: &SubsetStats, step_idx: usize) {
        self.samples_processed_per_step[0] = source.samples_processed_per_step[step_idx];
        self.samples_read_if_subsequent_step[0] = source.samples_read_if_subsequent_step[step_idx];
        self.samples_read_if_first_step[0] = source.samples_read_if_first_step[step_idx];
        for (node_id, source_samples) in &source.samples_per_node {
            let ours = self.node(*node_id);
            ours.samples_processed_per_step[0] =
                source_samples.samples_processed_per_step[step_idx];
            ours.samples_read_if_subsequent_step[0] =
                source_samples.samples_read_if_subsequent_step[step_idx];
            ours.samples_read_if_first_step[0] =
                source_samples.samples_read_if_first_step[step_idx];
        }
    }

    fn halve_counts(&mut self) {
        for value in &mut self.samples_processed_per_step {
            *value /= 2;
        }
        for value in &mut self.samples_read_if_subsequent_step {
            *value /= 2;
        }
        for value in &mut self.samples_read_if_first_step {
            *value /= 2;
        }
        for values in self.samples_per_node.values_mut() {
            for value in &mut values.samples_processed_per_step {
                *value /= 2;
            }
            for value in &mut values.samples_read_if_subsequent_step {
                *value /= 2;
            }
            for value in &mut values.samples_read_if_first_step {
                *value /= 2;
            }
        }
    }

    fn encode(&self) -> streamingpromqlpb::types::EncodedSubsetStats {
        let samples_per_node = self
            .samples_per_node
            .iter()
            .map(
                |(node_id, values)| streamingpromqlpb::types::EncodedSamplesPerNode {
                    node_id: *node_id,
                    samples_processed_per_step: values.samples_processed_per_step.clone(),
                    samples_read_if_subsequent_step: values.samples_read_if_subsequent_step.clone(),
                    samples_read_if_first_step: values.samples_read_if_first_step.clone(),
                },
            )
            .collect();
        streamingpromqlpb::types::EncodedSubsetStats {
            samples_processed_per_step: self.samples_processed_per_step.clone(),
            samples_read_if_subsequent_step: self.samples_read_if_subsequent_step.clone(),
            samples_read_if_first_step: self.samples_read_if_first_step.clone(),
            samples_per_node,
        }
    }

    fn decode(
        encoded: &streamingpromqlpb::types::EncodedSubsetStats,
        time_range: QueryTimeRange,
        tracker: &Arc<MemoryConsumptionTracker>,
    ) -> Result<Self, crate::types::operator::Error> {
        if encoded.samples_processed_per_step.len() != time_range.step_count {
            return Err(format!(
                "number of 'samples processed' steps in encoded form ({}) does not match expected ({})",
                encoded.samples_processed_per_step.len(),
                time_range.step_count
            )
            .into());
        }
        if encoded.samples_read_if_subsequent_step.len() != time_range.step_count {
            return Err(format!(
                "number of 'samples read if subsequent step' steps in encoded form ({}) does not match expected ({})",
                encoded.samples_read_if_subsequent_step.len(),
                time_range.step_count
            )
            .into());
        }
        if encoded.samples_read_if_first_step.len() != time_range.step_count {
            return Err(format!(
                "number of 'samples read if first step' steps in encoded form ({}) does not match expected ({})",
                encoded.samples_read_if_first_step.len(),
                time_range.step_count
            )
            .into());
        }
        let mut samples_per_node = BTreeMap::new();
        for node in &encoded.samples_per_node {
            if node.samples_processed_per_step.len() != time_range.step_count {
                return Err(format!(
                    "number of 'samples processed' steps in encoded form ({}) does not match expected ({})",
                    node.samples_processed_per_step.len(),
                    time_range.step_count
                )
                .into());
            }
            if node.samples_read_if_subsequent_step.len() != time_range.step_count {
                return Err(format!(
                    "number of 'samples read if subsequent step' steps in encoded form ({}) does not match expected ({})",
                    node.samples_read_if_subsequent_step.len(),
                    time_range.step_count
                )
                .into());
            }
            if node.samples_read_if_first_step.len() != time_range.step_count {
                return Err(format!(
                    "number of 'samples read if first step' steps in encoded form ({}) does not match expected ({})",
                    node.samples_read_if_first_step.len(),
                    time_range.step_count
                )
                .into());
            }
            if samples_per_node.contains_key(&node.node_id) {
                return Err(format!(
                    "duplicate entry for per-node stats in encoded form for node ID {}",
                    node.node_id
                )
                .into());
            }
            samples_per_node.insert(
                node.node_id,
                NodeSamples {
                    samples_processed_per_step: node.samples_processed_per_step.clone(),
                    samples_read_if_subsequent_step: node.samples_read_if_subsequent_step.clone(),
                    samples_read_if_first_step: node.samples_read_if_first_step.clone(),
                },
            );
        }
        let _ = tracker;
        Ok(Self {
            samples_processed_per_step: encoded.samples_processed_per_step.clone(),
            samples_read_if_subsequent_step: encoded.samples_read_if_subsequent_step.clone(),
            samples_read_if_first_step: encoded.samples_read_if_first_step.clone(),
            samples_per_node,
            step_count: time_range.step_count,
        })
    }
}

#[derive(Clone, Debug)]
pub struct OperatorEvaluationStats {
    time_range: QueryTimeRange,
    all_series: SubsetStats,
    subsets: Vec<SubsetStats>,
    finalized_samples_read: Vec<i64>,
    query_stats: SafeStats,
    pending_physical_samples_read: u64,
    memory_tracker: Option<Arc<MemoryConsumptionTracker>>,
    tracked_bytes: u64,
}

impl OperatorEvaluationStats {
    pub fn new(time_range: QueryTimeRange, subset_count: usize, query_stats: SafeStats) -> Self {
        Self {
            time_range,
            all_series: SubsetStats::new(time_range.step_count),
            subsets: (0..subset_count)
                .map(|_| SubsetStats::new(time_range.step_count))
                .collect(),
            finalized_samples_read: Vec::new(),
            query_stats,
            pending_physical_samples_read: 0,
            memory_tracker: None,
            tracked_bytes: 0,
        }
    }

    pub fn new_with_tracker(
        time_range: QueryTimeRange,
        tracker: Arc<MemoryConsumptionTracker>,
        query_stats: SafeStats,
        subset_count: usize,
    ) -> Result<Self, crate::types::operator::Error> {
        let bytes = estimate_stats_bytes(time_range.step_count, subset_count);
        tracker.increase_memory_consumption_by_source(
            bytes,
            mimir_proto::client::streaming::MemoryConsumptionSource::Int64Slices,
        )?;
        Ok(Self {
            time_range,
            all_series: SubsetStats::new(time_range.step_count),
            subsets: (0..subset_count)
                .map(|_| SubsetStats::new(time_range.step_count))
                .collect(),
            finalized_samples_read: Vec::new(),
            query_stats,
            pending_physical_samples_read: 0,
            memory_tracker: Some(tracker),
            tracked_bytes: bytes,
        })
    }

    pub fn time_range(&self) -> QueryTimeRange {
        self.time_range
    }

    pub fn track_sample_for_instant_vector_selector(
        &mut self,
        step_t: i64,
        sample_count: i64,
        matches_subsets: &[bool],
        node_id: i64,
    ) -> Result<(), crate::types::operator::Error> {
        if matches_subsets.len() != self.subsets.len() {
            return Err(format!(
                "expected {} subsets, got {}",
                self.subsets.len(),
                matches_subsets.len()
            )
            .into());
        }
        let point_idx = self.time_range.point_index(step_t);
        self.all_series
            .track(point_idx, sample_count, sample_count, sample_count, node_id)?;
        self.pending_physical_samples_read += sample_count as u64;
        for (idx, subset) in self.subsets.iter_mut().enumerate() {
            if matches_subsets[idx] {
                subset.track(point_idx, sample_count, sample_count, sample_count, node_id)?;
            }
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub fn track_samples_for_range_vector_selector(
        &mut self,
        step_t: i64,
        floats: &FPointRingBuffer,
        histograms: &HPointRingBuffer,
        range_start: i64,
        range_end: i64,
        have_timestamp: bool,
        matches_subsets: &[bool],
        node_id: i64,
    ) -> Result<(), crate::types::operator::Error> {
        if matches_subsets.len() != self.subsets.len() {
            return Err(format!(
                "expected {} subsets, got {}",
                self.subsets.len(),
                matches_subsets.len()
            )
            .into());
        }
        let point_idx = self.time_range.point_index(step_t);
        let has_histograms = histograms.count() > 0;
        let float_count_to_end = floats.count_until(range_end);
        let mut all_samples_in_range = float_count_to_end as i64;
        if has_histograms {
            all_samples_in_range += histograms.equivalent_float_sample_count_until(range_end);
        }
        let mut new_sample_range_start = range_end - self.time_range.interval_milliseconds;
        if self.time_range.is_instant {
            new_sample_range_start = range_start;
        }
        let mut samples_read_if_subsequent_step = 0;
        if !have_timestamp {
            samples_read_if_subsequent_step =
                floats.count_between_with_end(new_sample_range_start, float_count_to_end) as i64;
            if has_histograms {
                samples_read_if_subsequent_step += histograms
                    .equivalent_float_sample_count_between(new_sample_range_start, range_end);
            }
        }
        self.all_series.track(
            point_idx,
            all_samples_in_range,
            samples_read_if_subsequent_step,
            all_samples_in_range,
            node_id,
        )?;
        if point_idx == 0 {
            self.pending_physical_samples_read += all_samples_in_range as u64;
        } else {
            self.pending_physical_samples_read += samples_read_if_subsequent_step as u64;
        }
        for (idx, subset) in self.subsets.iter_mut().enumerate() {
            if matches_subsets[idx] {
                subset.track(
                    point_idx,
                    all_samples_in_range,
                    samples_read_if_subsequent_step,
                    all_samples_in_range,
                    node_id,
                )?;
            }
        }
        Ok(())
    }

    /// Same accounting as [`Self::track_samples_for_range_vector_selector`], with the step index
    /// and the float count up to `range_end` precomputed by the caller.
    #[allow(clippy::too_many_arguments)]
    pub fn track_samples_for_range_vector_selector_fast(
        &mut self,
        step_idx: usize,
        floats: &FPointRingBuffer,
        float_count_until: usize,
        histograms: &HPointRingBuffer,
        has_histograms: bool,
        range_start: i64,
        range_end: i64,
        have_timestamp: bool,
        matches_subsets: &[bool],
        node_id: i64,
    ) -> Result<(), crate::types::operator::Error> {
        if matches_subsets.len() != self.subsets.len() {
            return Err(format!(
                "expected {} subsets, got {}",
                self.subsets.len(),
                matches_subsets.len()
            )
            .into());
        }
        let point_idx = step_idx as i64;
        let mut all_samples_in_range = float_count_until as i64;
        if has_histograms {
            all_samples_in_range += histograms.equivalent_float_sample_count_until(range_end);
        }
        let mut new_sample_range_start = range_end - self.time_range.interval_milliseconds;
        if self.time_range.is_instant {
            new_sample_range_start = range_start;
        }
        let mut samples_read_if_subsequent_step = 0;
        if !have_timestamp {
            samples_read_if_subsequent_step =
                floats.count_between_with_end(new_sample_range_start, float_count_until) as i64;
            if has_histograms {
                samples_read_if_subsequent_step += histograms
                    .equivalent_float_sample_count_between(new_sample_range_start, range_end);
            }
        }
        self.all_series.track(
            point_idx,
            all_samples_in_range,
            samples_read_if_subsequent_step,
            all_samples_in_range,
            node_id,
        )?;
        if step_idx == 0 {
            self.pending_physical_samples_read += all_samples_in_range as u64;
        } else {
            self.pending_physical_samples_read += samples_read_if_subsequent_step as u64;
        }
        for (idx, subset) in self.subsets.iter_mut().enumerate() {
            if matches_subsets[idx] {
                subset.track(
                    point_idx,
                    all_samples_in_range,
                    samples_read_if_subsequent_step,
                    all_samples_in_range,
                    node_id,
                )?;
            }
        }
        Ok(())
    }

    /// Same accounting as calling [`Self::track_samples_for_range_vector_selector_fast`] for each
    /// step of a float-only series. `counts[i]` is `(samples in range, samples new since the
    /// previous step)` for step `i`; the physical read uses the first for step 0 and the second after.
    pub fn track_float_series_steps(
        &mut self,
        counts: &[(i64, i64)],
        matches_subsets: &[bool],
        node_id: i64,
    ) -> Result<(), crate::types::operator::Error> {
        if matches_subsets.len() != self.subsets.len() {
            return Err(format!(
                "expected {} subsets, got {}",
                self.subsets.len(),
                matches_subsets.len()
            )
            .into());
        }
        self.all_series.track_many(counts, node_id)?;
        let mut physical = 0u64;
        for (idx, &(count, subseq)) in counts.iter().enumerate() {
            physical += if idx == 0 { count } else { subseq } as u64;
        }
        self.pending_physical_samples_read += physical;
        if !self.subsets.is_empty() {
            for (idx, subset) in self.subsets.iter_mut().enumerate() {
                if matches_subsets[idx] {
                    subset.track_many(counts, node_id)?;
                }
            }
        }
        Ok(())
    }

    pub fn add(
        &mut self,
        other: &OperatorEvaluationStats,
    ) -> Result<(), crate::types::operator::Error> {
        if self.time_range != other.time_range {
            return Err("cannot add OperatorEvaluationStats with different time ranges".into());
        }
        if !other.subsets.is_empty() {
            return Err("cannot add an OperatorEvaluationStats instance that has subsets".into());
        }
        self.all_series.add(&other.all_series);
        for subset in &mut self.subsets {
            subset.add(&other.all_series);
        }
        Ok(())
    }

    pub fn add_single_step(
        &mut self,
        other: &OperatorEvaluationStats,
    ) -> Result<(), crate::types::operator::Error> {
        if self.time_range.step_count != 1 {
            return Err(format!(
                "cannot add a single step to a OperatorEvaluationStats instance with {} steps",
                self.time_range.step_count
            )
            .into());
        }
        if other.time_range.step_count != 1 {
            return Err(format!(
                "cannot add a single step to a OperatorEvaluationStats instance from another instance with {} steps",
                other.time_range.step_count
            )
            .into());
        }
        if self.subsets.len() != other.subsets.len() {
            return Err(format!(
                "cannot add a single step to a OperatorEvaluationStats instance with {} subsets from another instance with {} subsets",
                self.subsets.len(),
                other.subsets.len()
            )
            .into());
        }
        self.all_series.add_single_step(0, &other.all_series, 0);
        for (idx, subset) in self.subsets.iter_mut().enumerate() {
            subset.add_single_step(0, &other.subsets[idx], 0);
        }
        Ok(())
    }

    pub fn add_sub_range(
        &mut self,
        other: &OperatorEvaluationStats,
    ) -> Result<(), crate::types::operator::Error> {
        if self.subsets.len() != other.subsets.len() {
            return Err(format!(
                "cannot add a sub-range with {} subset(s) to an OperatorEvaluationStats instance with {} subset(s)",
                other.subsets.len(),
                self.subsets.len()
            )
            .into());
        }
        if self.time_range.step_count > 1
            && other.time_range.step_count > 1
            && other.time_range.interval_milliseconds != self.time_range.interval_milliseconds
        {
            return Err(format!(
                "cannot add a sub-range from an OperatorEvaluationStats instance with multiple steps and interval {} ms to another instance with multiple steps and interval {} ms",
                other.time_range.interval_milliseconds, self.time_range.interval_milliseconds
            )
            .into());
        }
        if self
            .time_range
            .index_time(self.time_range.point_index(other.time_range.start_t))
            != other.time_range.start_t
            || self.time_range.start_t > other.time_range.end_t
            || self.time_range.end_t < other.time_range.start_t
        {
            return Err(format!(
                "cannot add a sub-range from an OperatorEvaluationStats instance with time range [{}, {}] and interval {} ms to another instance with time range [{}, {}] and interval {} ms",
                other.time_range.start_t,
                other.time_range.end_t,
                other.time_range.interval_milliseconds,
                self.time_range.start_t,
                self.time_range.end_t,
                self.time_range.interval_milliseconds
            )
            .into());
        }

        let mut first_other_index = 0i64;
        let mut last_other_index = other.time_range.step_count as i64 - 1;
        if other.time_range.start_t < self.time_range.start_t {
            first_other_index = other.time_range.point_index(self.time_range.start_t);
        }
        if other.time_range.end_t > self.time_range.end_t {
            last_other_index = other.time_range.point_index(self.time_range.end_t);
        }

        let next_index = self
            .time_range
            .point_index(other.time_range.index_time(first_other_index));
        for (offset, other_index) in (first_other_index..=last_other_index).enumerate() {
            self.all_series.add_single_step(
                (next_index + offset as i64) as usize,
                &other.all_series,
                other_index as usize,
            );
            for (subset_idx, subset) in self.subsets.iter_mut().enumerate() {
                subset.add_single_step(
                    (next_index + offset as i64) as usize,
                    &other.subsets[subset_idx],
                    other_index as usize,
                );
            }
        }
        Ok(())
    }

    fn new_empty_instance_with_same_subsets(&self, time_range: QueryTimeRange) -> Self {
        Self {
            time_range,
            all_series: SubsetStats::new(time_range.step_count),
            subsets: self
                .subsets
                .iter()
                .map(|_| SubsetStats::new(time_range.step_count))
                .collect(),
            finalized_samples_read: Vec::new(),
            query_stats: self.query_stats.clone(),
            pending_physical_samples_read: 0,
            memory_tracker: self.memory_tracker.clone(),
            tracked_bytes: 0,
        }
    }

    pub fn clone_stats(&self) -> Result<Self, crate::types::operator::Error> {
        let mut clone = self.new_empty_instance_with_same_subsets(self.time_range);
        clone.all_series.copy_from(&self.all_series);
        for (idx, subset) in self.subsets.iter().enumerate() {
            clone.subsets[idx].copy_from(subset);
        }
        Ok(clone)
    }

    pub fn clone_single_step(
        &self,
        time_range: QueryTimeRange,
    ) -> Result<Self, crate::types::operator::Error> {
        if time_range.step_count != 1 {
            return Err(format!(
                "cannot clone single step of OperatorEvaluationStats for time range with {} steps",
                time_range.step_count
            )
            .into());
        }

        let step_idx = self.time_range.point_index(time_range.start_t);
        if self.time_range.index_time(step_idx) != time_range.start_t {
            return Err(format!(
                "cannot clone single step of OperatorEvaluationStats because the desired time {} is not aligned with the steps of the source (start time {}, step {})",
                time_range.start_t,
                self.time_range.start_t,
                self.time_range.interval_milliseconds
            )
            .into());
        }
        if step_idx < 0 || step_idx >= self.time_range.step_count as i64 {
            return Err(format!(
                "cannot clone single step of OperatorEvaluationStats because the desired time {} is outside the source time range (start time {}, end time {})",
                time_range.start_t, self.time_range.start_t, self.time_range.end_t
            )
            .into());
        }

        let mut clone = Self {
            time_range,
            all_series: SubsetStats::new(time_range.step_count),
            subsets: self
                .subsets
                .iter()
                .map(|_| SubsetStats::new(time_range.step_count))
                .collect(),
            finalized_samples_read: Vec::new(),
            query_stats: self.query_stats.clone(),
            pending_physical_samples_read: 0,
            memory_tracker: self.memory_tracker.clone(),
            tracked_bytes: 0,
        };
        clone
            .all_series
            .copy_single_step_from(&self.all_series, step_idx as usize);
        for (idx, subset) in self.subsets.iter().enumerate() {
            clone.subsets[idx].copy_single_step_from(subset, step_idx as usize);
        }
        Ok(clone)
    }

    pub fn use_subset(&mut self, idx: usize) {
        self.all_series = self.subsets[idx].clone();
        self.subsets.clear();
    }

    pub fn remove_all_subsets(&mut self) {
        self.subsets.clear();
    }

    pub fn extend_step_invariant_to_full_range(
        &self,
        time_range: QueryTimeRange,
    ) -> Result<Self, crate::types::operator::Error> {
        if !self.time_range.is_instant {
            return Err(format!(
                "cannot extend step invariant to full range for non-instant time range {}",
                self.time_range
            )
            .into());
        }
        let mut extended = Self {
            time_range,
            all_series: SubsetStats::new(time_range.step_count),
            subsets: self
                .subsets
                .iter()
                .map(|_| SubsetStats::new(time_range.step_count))
                .collect(),
            finalized_samples_read: Vec::new(),
            query_stats: self.query_stats.clone(),
            pending_physical_samples_read: 0,
            memory_tracker: self.memory_tracker.clone(),
            tracked_bytes: 0,
        };
        extended
            .all_series
            .set_from_step_invariant(&self.all_series);
        for (idx, subset) in self.subsets.iter().enumerate() {
            extended.subsets[idx].set_from_step_invariant(subset);
        }
        Ok(extended)
    }

    pub fn compute_for_subquery(
        &self,
        parent_time_range: QueryTimeRange,
        subquery_range_ms: i64,
        subquery_timestamp: Option<i64>,
        subquery_offset_ms: i64,
    ) -> Result<Self, crate::types::operator::Error> {
        let inner_time_range = self.time_range;
        let mut computed = self.new_empty_instance_with_same_subsets(parent_time_range);
        let have_timestamp = subquery_timestamp.is_some();
        let mut last_new_samples_idx_used = -1i64;

        for parent_idx in 0..parent_time_range.step_count {
            let parent_t = parent_time_range.index_time(parent_idx as i64);
            let mut range_end = subquery_timestamp.unwrap_or(parent_t);
            range_end -= subquery_offset_ms;
            let range_start = range_end - subquery_range_ms;

            let first_inner_idx = inner_time_range.first_point_index_after(range_start) as i64;
            let last_inner_idx = inner_time_range.last_point_index_at_or_before(range_end) as i64;
            let first_new_samples_inner_idx = last_new_samples_idx_used.max(first_inner_idx);

            if last_inner_idx >= first_inner_idx {
                computed.all_series.set_from_subquery(
                    &self.all_series,
                    parent_idx,
                    first_inner_idx as usize,
                    first_new_samples_inner_idx.max(first_inner_idx) as usize,
                    last_inner_idx as usize,
                    have_timestamp,
                );
                for (idx, subset) in computed.subsets.iter_mut().enumerate() {
                    subset.set_from_subquery(
                        &self.subsets[idx],
                        parent_idx,
                        first_inner_idx as usize,
                        first_new_samples_inner_idx.max(first_inner_idx) as usize,
                        last_inner_idx as usize,
                        have_timestamp,
                    );
                }
            }
            last_new_samples_idx_used = last_inner_idx + 1;
        }
        Ok(computed)
    }

    pub fn has_subsets(&self) -> bool {
        !self.subsets.is_empty()
    }

    pub fn get_subset_count(&self) -> usize {
        self.subsets.len()
    }

    pub fn get_total_samples_processed(&self) -> i64 {
        self.all_series.samples_processed_per_step.iter().sum()
    }

    pub fn halve_counts(&mut self) {
        self.all_series.halve_counts();
        for subset in &mut self.subsets {
            subset.halve_counts();
        }
    }

    pub fn finalize_and_compute_prometheus_stats(&mut self) -> (QuerySamples, Vec<NodeQueryCost>) {
        self.try_finalize_and_compute_prometheus_stats()
            .unwrap_or_default()
    }

    pub fn try_finalize_and_compute_prometheus_stats(
        &mut self,
    ) -> Result<(QuerySamples, Vec<NodeQueryCost>), crate::types::operator::Error> {
        let len = self.all_series.samples_read_if_subsequent_step.len();
        let mut finalized_samples_read = if let Some(tracker) = &self.memory_tracker {
            crate::types::pool::get_int_slice(len, tracker)?
        } else {
            Vec::with_capacity(len)
        };
        finalized_samples_read.resize(len, 0);
        if len > 0 {
            finalized_samples_read[0] = self.all_series.samples_read_if_first_step[0];
            finalized_samples_read[1..]
                .copy_from_slice(&self.all_series.samples_read_if_subsequent_step[1..]);
        }
        let mut node_costs = Vec::new();
        for (node_id, node) in &self.all_series.samples_per_node {
            let samples_read = node.samples_read_if_first_step[0]
                + node.samples_read_if_subsequent_step[1..]
                    .iter()
                    .sum::<i64>();
            node_costs.push(NodeQueryCost {
                node_id: *node_id,
                samples_read,
            });
        }
        node_costs.sort_by_key(|cost| cost.node_id);
        let samples = QuerySamples {
            total_samples: self.all_series.samples_processed_per_step.iter().sum(),
            total_samples_per_step: self.all_series.samples_processed_per_step.clone(),
            samples_read: finalized_samples_read.iter().sum(),
            samples_read_per_step: finalized_samples_read.clone(),
            enable_per_step_stats: true,
            interval_ms: self.time_range.interval_milliseconds,
            start_timestamp_ms: self.time_range.start_t,
        };
        self.finalized_samples_read = finalized_samples_read;
        Ok((samples, node_costs))
    }

    pub fn encode(&self) -> streamingpromqlpb::types::EncodedOperatorEvaluationStats {
        streamingpromqlpb::types::EncodedOperatorEvaluationStats {
            all_series: self.all_series.encode(),
            subsets: self.subsets.iter().map(SubsetStats::encode).collect(),
            time_range: self.time_range.encode(),
        }
    }

    pub fn decode(
        encoded: &streamingpromqlpb::types::EncodedOperatorEvaluationStats,
        tracker: &Arc<MemoryConsumptionTracker>,
        query_stats: SafeStats,
    ) -> Result<Self, crate::types::operator::Error> {
        let time_range = QueryTimeRange::decode(&encoded.time_range);
        let mut tracked_bytes = 0u64;
        let all_series = SubsetStats::decode(&encoded.all_series, time_range, tracker)?;
        tracked_bytes += all_series.tracked_bytes();
        let mut subsets = Vec::new();
        for encoded_subset in &encoded.subsets {
            {
                let decoded = SubsetStats::decode(encoded_subset, time_range, tracker)?;
                tracked_bytes += decoded.tracked_bytes();
                subsets.push(decoded);
            }
        }
        if let Err(err) = tracker.increase_memory_consumption_by_source(
            tracked_bytes,
            mimir_proto::client::streaming::MemoryConsumptionSource::Int64Slices,
        ) {
            return Err(err.into());
        }
        Ok(Self {
            time_range,
            all_series,
            subsets,
            finalized_samples_read: Vec::new(),
            query_stats,
            pending_physical_samples_read: 0,
            memory_tracker: Some(tracker.clone()),
            tracked_bytes,
        })
    }

    /// Flushes physical samples read counted since the last flush into the shared query stats.
    pub fn flush_query_stats(&mut self) {
        if self.pending_physical_samples_read != 0 {
            self.query_stats
                .add_physical_samples_read(self.pending_physical_samples_read);
            self.pending_physical_samples_read = 0;
        }
    }

    pub fn close(&mut self) {
        self.flush_query_stats();
        if let Some(tracker) = &self.memory_tracker {
            if self.tracked_bytes > 0 {
                tracker.decrease_memory_consumption_by_source(
                    self.tracked_bytes,
                    mimir_proto::client::streaming::MemoryConsumptionSource::Int64Slices,
                );
            }
        }
        self.tracked_bytes = 0;
        if let Some(tracker) = &self.memory_tracker {
            crate::types::pool::put_int_slice(&mut self.finalized_samples_read, tracker);
        } else {
            self.finalized_samples_read.clear();
        }
    }
}

fn estimate_stats_bytes(step_count: usize, subset_count: usize) -> u64 {
    if step_count == 0 {
        return 0;
    }
    // Go's Int64SlicePool rounds each of the three per-subset vectors to a power-of-two
    // capacity and charges every allocation separately.
    let vector_bytes = step_count.next_power_of_two() as u64 * 8;
    3 * vector_bytes * (subset_count as u64 + 1)
}

#[derive(Clone, Debug, Default)]
pub struct QuerySamples {
    pub total_samples: i64,
    pub total_samples_per_step: Vec<i64>,
    pub samples_read: i64,
    pub samples_read_per_step: Vec<i64>,
    pub enable_per_step_stats: bool,
    pub interval_ms: i64,
    pub start_timestamp_ms: i64,
}

pub fn finalize_and_combine(
    operators: Vec<&mut dyn crate::types::operator::Operator>,
) -> Result<
    (
        OperatorEvaluationStats,
        crate::types::annotations::Annotations,
    ),
    crate::types::operator::Error,
> {
    let mut combined_stats: Option<OperatorEvaluationStats> = None;
    let mut combined_annotations = crate::types::annotations::Annotations::new();
    for operator in operators {
        let (stats, annotations) = operator.finalize()?;
        if let Some(existing) = &mut combined_stats {
            existing.add(&stats)?;
        } else {
            combined_stats = Some(stats);
        }
        combined_annotations.merge(&annotations);
    }
    combined_stats
        .map(|stats| (stats, combined_annotations))
        .ok_or_else(|| "no operators provided".into())
}

#[allow(dead_code)]
pub(crate) fn equivalent_float_sample_count_for_histogram(h: &FloatHistogram) -> i64 {
    equivalent_float_sample_count(Some(h))
}

#[allow(dead_code)]
pub(crate) fn fpoint_slice_copy(points: &[FPoint]) -> Vec<FPoint> {
    points.to_vec()
}
