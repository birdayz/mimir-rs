//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/info.go.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};
use mimir_tsdb::matcher::MatchType as PromMatchType;

use super::info_combine::{
    combine_labels, effective_info_name_matchers, filter_info_inner_matchers,
    generate_info_matchers, has_any_identifying_label, matchers_match, signature_key,
    synthetic_info_name_matcher, InfoOutputIndex,
};
use super::info_group::{
    complete_signature, InfoGroupLookup, InfoGroupWalker, InfoSeries, InfoSignature,
    INNER_SERIES_HASH_ID, INNER_SERIES_KEY,
};
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::histogram::copy_shared;
use crate::types::operator::{
    InstantVectorOperator, Matcher, Matchers, Operator, PrepareParams, SeriesOperator,
};
use crate::types::pool::{
    get_fpoint_slice, get_series_metadata_slice, put_fpoint_slice, put_hpoint_slice,
    put_series_metadata_slice, LabelsMemoryAccounting,
};
use crate::types::stats::{finalize_and_combine, OperatorEvaluationStats};

pub struct DataLabelSelector {
    pub inner: Box<crate::operators::selectors::InstantVectorSelector>,
    pub matchers: Matchers,
}

impl DataLabelSelector {
    pub fn new(
        inner: Box<crate::operators::selectors::InstantVectorSelector>,
        matchers: Matchers,
    ) -> Self {
        Self { inner, matchers }
    }

    pub fn set_timestamp_and_offset(&mut self, timestamp: Option<i64>, offset_ms: i64) {
        self.inner.selector.timestamp = timestamp;
        self.inner.selector.offset_ms = offset_ms;
    }
}

impl Operator for DataLabelSelector {
    fn expression_position(&self) -> PositionRange {
        self.inner.expression_position()
    }
    fn close(&mut self) {
        self.inner.close();
    }
    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker)
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        self.inner.finished_reading()
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        self.inner.finalize()
    }
}

impl SeriesOperator for DataLabelSelector {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.inner.series_metadata(matchers, tracker)
    }
}

impl InstantVectorOperator for DataLabelSelector {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        self.inner.next_series()
    }
}

pub struct InfoFunction {
    pub inner: Box<dyn InstantVectorOperator>,
    pub info: DataLabelSelector,
    pub memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    time_range: QueryTimeRange,
    expression_position: PositionRange,
    sig_buf: Vec<u8>,
    signature_indexes: HashMap<Vec<u8>, usize>,
    signatures: Vec<InfoSignature>,
    info_metric_count: usize,
    groups: InfoGroupLookup,
    output_indexes: Vec<Vec<InfoOutputIndex>>,
    inner_signatures: Vec<Option<usize>>,
    stored_series_results: Vec<InstantVectorSeriesData>,
    stored_float_counts: Vec<usize>,
    stored_histogram_counts: Vec<usize>,
    next_inner_series_index: usize,
    next_stored_series_index: usize,
}

impl InfoFunction {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        info: DataLabelSelector,
        memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
        expression_position: PositionRange,
    ) -> Self {
        Self {
            inner,
            info,
            memory_consumption_tracker,
            time_range,
            expression_position,
            sig_buf: Vec::new(),
            signature_indexes: HashMap::new(),
            signatures: Vec::new(),
            info_metric_count: 0,
            groups: InfoGroupLookup::default(),
            output_indexes: Vec::new(),
            inner_signatures: Vec::new(),
            stored_series_results: Vec::new(),
            stored_float_counts: Vec::new(),
            stored_histogram_counts: Vec::new(),
            next_inner_series_index: 0,
            next_stored_series_index: 0,
        }
    }

    pub fn signature_key_for_test(&mut self, labels: &Labels) -> Vec<u8> {
        signature_key(labels, &mut self.sig_buf)
    }

    fn identify_ignore_series(&self, metadata: &[SeriesMetadata]) -> HashSet<usize> {
        let mut result = HashSet::new();
        let mut name_matchers = Vec::new();
        for m in &self.info.matchers {
            if m.name == METRIC_NAME {
                if let Ok(prom) = m.to_prometheus_type() {
                    name_matchers.push(prom);
                }
            }
        }
        if name_matchers.is_empty() {
            return result;
        }
        let effective = effective_info_name_matchers(&name_matchers);
        for (i, series) in metadata.iter().enumerate() {
            if matchers_match(&effective, series.labels.get(METRIC_NAME)) {
                result.insert(i);
            }
        }
        result
    }

    fn process_samples_from_info_series(
        &mut self,
        info_metadata: &[SeriesMetadata],
        inner_metadata: &[SeriesMetadata],
        ignore_series: &HashSet<usize>,
    ) -> Result<HashMap<String, u32>, Error> {
        self.sig_buf = Vec::with_capacity(128);
        self.signature_indexes.clear();
        for (i, metadata) in inner_metadata.iter().enumerate() {
            if ignore_series.contains(&i) || !has_any_identifying_label(&metadata.labels) {
                continue;
            }
            let key = signature_key(&metadata.labels, &mut self.sig_buf);
            let next = self.signature_indexes.len();
            self.signature_indexes.entry(key).or_insert(next);
        }
        self.signatures = vec![InfoSignature::default(); self.signature_indexes.len()];
        let mut refs: Vec<(isize, usize)> = vec![(-1, 0); info_metadata.len()];
        let mut metric_indexes: HashMap<String, usize> = HashMap::new();
        let mut enriching = 0usize;
        for (i, metadata) in info_metadata.iter().enumerate() {
            let key = signature_key(&metadata.labels, &mut self.sig_buf);
            let Some(&signature_index) = self.signature_indexes.get(&key) else {
                continue;
            };
            let metric_name = metadata.labels.get(METRIC_NAME).to_string();
            let next = metric_indexes.len();
            let metric_index = *metric_indexes.entry(metric_name).or_insert(next);
            refs[i] = (signature_index as isize, metric_index);
            self.signatures[signature_index].remaining_series += 1;
            enriching += 1;
        }
        self.info_metric_count = metric_indexes.len();
        let mut hash_ids = HashMap::new();
        hash_ids.insert(INNER_SERIES_KEY.to_string(), INNER_SERIES_HASH_ID);
        let mut walker = InfoGroupWalker::default();
        for (i, metadata) in info_metadata.iter().enumerate() {
            let data = self.info.next_series()?;
            let (signature_index, metric_index) = refs[i];
            if signature_index < 0 {
                let mut data = data;
                put_fpoint_slice(&mut data.floats, &self.memory_consumption_tracker);
                put_hpoint_slice(&mut data.histograms, &self.memory_consumption_tracker);
                continue;
            }
            if !data.histograms.is_empty() {
                let mut data = data;
                let floats = data.floats.len();
                let hists = data.histograms.len();
                put_fpoint_slice(&mut data.floats, &self.memory_consumption_tracker);
                put_hpoint_slice(&mut data.histograms, &self.memory_consumption_tracker);
                return Err(format!(
                    "info(): expected an info metric with float samples, but got {floats} float samples and {hists} histogram samples in series {}",
                    metadata.labels
                )
                .into());
            }
            let signature = &mut self.signatures[signature_index as usize];
            let mut floats = data.floats;
            if floats.is_empty() {
                put_fpoint_slice(&mut floats, &self.memory_consumption_tracker);
            } else {
                signature.series.push(InfoSeries {
                    labels: metadata.labels.clone(),
                    metric_index,
                    floats,
                });
            }
            let mut histograms = data.histograms;
            put_hpoint_slice(&mut histograms, &self.memory_consumption_tracker);
            signature.remaining_series -= 1;
            if signature.remaining_series == 0 {
                complete_signature(
                    signature,
                    &mut walker,
                    self.info_metric_count,
                    self.time_range.interval_milliseconds,
                    &mut hash_ids,
                    &self.memory_consumption_tracker,
                )?;
            }
        }
        let _ = enriching;
        Ok(hash_ids)
    }

    fn combine_series_metadata(
        &mut self,
        inner_metadata: &[SeriesMetadata],
        ignore_series: &HashSet<usize>,
        hash_ids: &HashMap<String, u32>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut data_label_matchers: HashMap<String, Vec<mimir_tsdb::matcher::LabelMatcher>> =
            HashMap::new();
        for m in &self.info.matchers {
            if m.name == METRIC_NAME {
                continue;
            }
            if let Ok(prom) = m.to_prometheus_type() {
                data_label_matchers
                    .entry(m.name.clone())
                    .or_default()
                    .push(prom);
            }
        }
        let has_non_empty = data_label_matchers
            .values()
            .flatten()
            .any(|m| !m.matches(""));
        let mut builder = LabelsBuilder::new(Labels::empty());
        self.output_indexes = vec![Vec::new(); inner_metadata.len()];
        self.inner_signatures = vec![None; inner_metadata.len()];
        let mut result =
            get_series_metadata_slice(inner_metadata.len(), &self.memory_consumption_tracker)?;
        let mut label_sets_hashes: HashMap<u64, usize> = HashMap::new();
        let mut append_series = |result: &mut Vec<SeriesMetadata>,
                                 i: usize,
                                 metadata: SeriesMetadata|
         -> Result<(), Error> {
            let hash = metadata.labels.hash();
            if let Some(existing) = label_sets_hashes.get(&hash) {
                if *existing != i {
                    return Err("vector cannot contain metrics with the same labelset".into());
                }
            }
            label_sets_hashes.insert(hash, i);
            self.memory_consumption_tracker
                .increase_memory_consumption_for_labels_compat(&metadata.labels)?;
            append_metadata_to_pool_slice(result, metadata, &self.memory_consumption_tracker)?;
            Ok(())
        };
        for (i, inner) in inner_metadata.iter().enumerate() {
            if ignore_series.contains(&i) {
                self.output_indexes[i] = vec![InfoOutputIndex {
                    hash_id: INNER_SERIES_HASH_ID,
                    index: 0,
                }];
                append_series(&mut result, i, inner.clone())?;
                continue;
            }
            let key = signature_key(&inner.labels, &mut self.sig_buf);
            let signature_index = self.signature_indexes.get(&key).copied();
            let label_sets_map = signature_index
                .and_then(|idx| self.signatures.get(idx))
                .and_then(|s| s.label_sets_by_hash.clone());
            self.inner_signatures[i] = signature_index;
            let Some(label_sets_map) = label_sets_map else {
                if has_non_empty {
                    continue;
                }
                self.output_indexes[i] = vec![InfoOutputIndex {
                    hash_id: INNER_SERIES_HASH_ID,
                    index: 0,
                }];
                append_series(&mut result, i, inner.clone())?;
                continue;
            };
            let mut new_label_sets = Vec::new();
            let mut order = Vec::new();
            for (hash, label_sets) in &label_sets_map {
                if let Some(labels) =
                    combine_labels(&mut builder, inner, label_sets, &data_label_matchers)?
                {
                    new_label_sets.push(labels);
                    order.push(hash.clone());
                }
            }
            if !data_label_matchers.is_empty() && new_label_sets.is_empty() {
                continue;
            }
            let mut output_indexes = Vec::new();
            let mut offset = 0usize;
            if !has_non_empty {
                output_indexes.push(InfoOutputIndex {
                    hash_id: INNER_SERIES_HASH_ID,
                    index: 0,
                });
                offset = 1;
                append_series(&mut result, i, inner.clone())?;
            }
            for (j, hash) in order.iter().enumerate() {
                output_indexes.push(InfoOutputIndex {
                    hash_id: hash_ids.get(hash).copied().unwrap_or(INNER_SERIES_HASH_ID),
                    index: j + offset,
                });
            }
            self.output_indexes[i] = output_indexes;
            for labels in new_label_sets {
                append_series(
                    &mut result,
                    i,
                    SeriesMetadata {
                        labels,
                        drop_name: inner.drop_name,
                    },
                )?;
            }
        }
        self.signature_indexes.clear();
        for signature in &mut self.signatures {
            signature.label_sets_by_hash = None;
        }
        Ok(result)
    }
}

impl Operator for InfoFunction {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }
    fn close(&mut self) {
        for signature in &mut self.signatures {
            signature.return_samples_to_pool(&self.memory_consumption_tracker);
        }
        self.signatures.clear();
        self.inner.close();
        self.info.close();
    }
    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker.clone())?;
        self.info.prepare(params, tracker)
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()?;
        self.info.after_prepare()
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        self.inner.finished_reading()?;
        self.info.finished_reading()
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        finalize_and_combine(vec![self.inner.as_mut(), self.info.inner.as_mut()])
    }
}

impl SeriesOperator for InfoFunction {
    fn series_metadata(
        &mut self,
        matchers: &[Matcher],
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut inner_metadata = self.inner.series_metadata(
            &filter_info_inner_matchers(matchers, &self.info.matchers),
            tracker,
        )?;
        let ignore_series = self.identify_ignore_series(&inner_metadata);
        let (mut info_matchers, skip) = generate_info_matchers(&inner_metadata, &ignore_series);
        if !skip {
            if let Some(synthetic) = synthetic_info_name_matcher(&self.info.matchers) {
                info_matchers.push(synthetic);
            }
        }
        let mut info_metadata = if skip {
            Vec::new()
        } else {
            match self
                .info
                .series_metadata(&info_matchers, Arc::clone(&self.memory_consumption_tracker))
            {
                Ok(info_metadata) => info_metadata,
                Err(err) => {
                    put_series_metadata_slice(
                        &mut inner_metadata,
                        &self.memory_consumption_tracker,
                    );
                    return Err(err);
                }
            }
        };
        let result = self
            .process_samples_from_info_series(&info_metadata, &inner_metadata, &ignore_series)
            .and_then(|hash_ids| {
                self.combine_series_metadata(&inner_metadata, &ignore_series, &hash_ids)
            });
        put_series_metadata_slice(&mut inner_metadata, &self.memory_consumption_tracker);
        put_series_metadata_slice(&mut info_metadata, &self.memory_consumption_tracker);
        result
    }
}

impl InstantVectorOperator for InfoFunction {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.next_stored_series_index < self.stored_series_results.len() {
            let result =
                std::mem::take(&mut self.stored_series_results[self.next_stored_series_index]);
            self.next_stored_series_index += 1;
            return Ok(result);
        }
        loop {
            let result = self.inner.next_series()?;
            let output_indexes = self
                .output_indexes
                .get(self.next_inner_series_index)
                .cloned()
                .unwrap_or_default();
            let signature_index = self
                .inner_signatures
                .get(self.next_inner_series_index)
                .copied()
                .flatten();
            self.next_inner_series_index += 1;
            self.stored_series_results =
                vec![InstantVectorSeriesData::default(); output_indexes.len()];
            self.stored_float_counts = vec![0; output_indexes.len()];
            self.stored_histogram_counts = vec![0; output_indexes.len()];
            let signature = signature_index.and_then(|i| self.signatures.get(i));
            self.groups.reset(signature);
            for point in &result.floats {
                if let Some(i) = stored_series_index(self.groups.at(point.t), &output_indexes) {
                    self.stored_float_counts[i] += 1;
                }
            }
            self.groups.reset(signature);
            for point in &result.histograms {
                if let Some(i) = stored_series_index(self.groups.at(point.t), &output_indexes) {
                    self.stored_histogram_counts[i] += 1;
                }
            }
            for i in 0..self.stored_series_results.len() {
                if self.stored_float_counts[i] > 0 {
                    self.stored_series_results[i].floats = get_fpoint_slice(
                        self.stored_float_counts[i],
                        &self.memory_consumption_tracker,
                    )?;
                }
                if self.stored_histogram_counts[i] > 0 {
                    self.stored_series_results[i].histograms =
                        crate::types::pool::get_hpoint_slice(
                            self.stored_histogram_counts[i],
                            &self.memory_consumption_tracker,
                        )?;
                }
            }
            self.groups.reset(signature);
            for point in result.floats {
                if let Some(i) = stored_series_index(self.groups.at(point.t), &output_indexes) {
                    self.stored_series_results[i].floats.push(point);
                }
            }
            self.groups.reset(signature);
            for mut point in result.histograms {
                if let Some(i) = stored_series_index(self.groups.at(point.t), &output_indexes) {
                    point.h = point.h.map(copy_shared);
                    self.stored_series_results[i].histograms.push(point);
                }
            }
            if output_indexes.is_empty() {
                continue;
            }
            self.next_stored_series_index = 1;
            return Ok(std::mem::take(&mut self.stored_series_results[0]));
        }
    }
}

fn append_metadata_to_pool_slice(
    metadata: &mut Vec<SeriesMetadata>,
    item: SeriesMetadata,
    tracker: &MemoryConsumptionTracker,
) -> Result<(), Error> {
    if metadata.len() == metadata.capacity() {
        let mut new_metadata = get_series_metadata_slice(metadata.len() + 1, tracker)?;
        new_metadata.append(metadata);
        put_series_metadata_slice(metadata, tracker);
        *metadata = new_metadata;
    }
    metadata.push(item);
    Ok(())
}

fn stored_series_index(hash_id: u32, output_indexes: &[InfoOutputIndex]) -> Option<usize> {
    output_indexes
        .iter()
        .find(|o| o.hash_id == hash_id)
        .map(|o| o.index)
}

#[allow(dead_code)]
fn _unused(_: PromMatchType) {}
