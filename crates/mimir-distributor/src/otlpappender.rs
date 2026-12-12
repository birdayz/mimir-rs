//! Mimir OTLP appender.
//!
//! Ported from pkg/distributor/otlpappender/mimir_appender.go.

use std::collections::HashMap;

use mimir_proto::compat::{PromLabel, PromLabels};
use mimir_proto::cortexpb::{self, metric_metadata};
use mimir_proto::timeseries::{PoolTimeSeries, PreallocTimeseries};

pub const DEFAULT_INTERVAL_FOR_START_TIMESTAMPS: i64 = 300_000;

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Metadata {
    pub metric_type: metric_metadata::MetricType,
    pub unit: String,
    pub help: String,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct AppendOptions {
    pub metadata: Metadata,
    pub metric_family_name: String,
    pub exemplars: Vec<cortexpb::Exemplar>,
}

#[derive(Clone)]
struct LabelsIdx {
    idx: usize,
    labels: PromLabels,
}

#[derive(Clone)]
pub struct MimirAppender {
    pub enable_created_timestamp_zero_ingestion: bool,
    pub valid_interval_created_timestamp_zero_ingestion: i64,
    series: Vec<PreallocTimeseries>,
    metadata: Vec<cortexpb::MetricMetadata>,
    refs: HashMap<u64, LabelsIdx>,
    collision_refs: HashMap<u64, Vec<LabelsIdx>>,
    metric_families: HashMap<String, Metadata>,
}

impl Default for MimirAppender {
    fn default() -> Self {
        Self::new_combined_appender()
    }
}

impl MimirAppender {
    pub fn new_combined_appender() -> Self {
        Self {
            enable_created_timestamp_zero_ingestion: false,
            valid_interval_created_timestamp_zero_ingestion: DEFAULT_INTERVAL_FOR_START_TIMESTAMPS,
            series: Vec::new(),
            metadata: Vec::new(),
            refs: HashMap::new(),
            collision_refs: HashMap::new(),
            metric_families: HashMap::new(),
        }
    }

    pub fn get_result(&mut self) -> (Vec<PreallocTimeseries>, Vec<cortexpb::MetricMetadata>) {
        (
            std::mem::take(&mut self.series),
            std::mem::take(&mut self.metadata),
        )
    }

    pub fn collision_count(&self) -> usize {
        self.collision_refs.values().map(Vec::len).sum()
    }

    pub fn append(
        &mut self,
        labels: PromLabels,
        ct: i64,
        t: i64,
        v: f64,
        histogram: Option<cortexpb::Histogram>,
        opts: AppendOptions,
    ) -> Result<(), String> {
        let ct = self.recalc_created_timestamp(t, ct);
        let (hash, mut idx, collision_idx, seen_series) = self.process_labels_and_metadata(&labels);
        if !seen_series || self.ct_requires_new_series(idx.idx, ct) {
            self.create_new_series(&mut idx, collision_idx, hash, &labels, ct);
        }
        let series = self
            .series
            .get_mut(idx.idx)
            .ok_or_else(|| "appender series index out of bounds".to_string())?;
        let ts = series
            .timeseries
            .as_deref_mut()
            .ok_or_else(|| "appender series is not initialized".to_string())?;
        if let Some(histogram) = histogram {
            ts.histograms.push(histogram);
        } else {
            ts.samples.push(cortexpb::Sample {
                value: v,
                timestamp_ms: t,
            });
        }
        if !opts.exemplars.is_empty() {
            ts.exemplars.extend(opts.exemplars.into_iter().map(|e| {
                mimir_proto::timeseries::PoolExemplar {
                    labels: e
                        .labels
                        .iter()
                        .map(mimir_proto::compat::LabelAdapter::from)
                        .collect(),
                    value: e.value,
                    timestamp_ms: e.timestamp_ms,
                }
            }));
        }
        self.append_metadata(opts.metric_family_name, opts.metadata);
        Ok(())
    }

    pub fn append_sample(
        &mut self,
        labels: PromLabels,
        ct: i64,
        t: i64,
        value: f64,
        opts: AppendOptions,
    ) -> Result<(), String> {
        self.append(labels, ct, t, value, None, opts)
    }

    pub fn append_histogram(
        &mut self,
        labels: PromLabels,
        ct: i64,
        t: i64,
        histogram: cortexpb::Histogram,
        opts: AppendOptions,
    ) -> Result<(), String> {
        self.append(labels, ct, t, 0.0, Some(histogram), opts)
    }

    fn recalc_created_timestamp(&self, t: i64, ct: i64) -> i64 {
        if !self.enable_created_timestamp_zero_ingestion
            || ct < 0
            || ct > t
            || (self.valid_interval_created_timestamp_zero_ingestion > 0
                && t - ct > self.valid_interval_created_timestamp_zero_ingestion)
        {
            return 0;
        }
        ct
    }

    fn ct_requires_new_series(&self, series_idx: usize, ct: i64) -> bool {
        ct > 0
            && self
                .series
                .get(series_idx)
                .and_then(|s| s.timeseries.as_deref())
                .is_some_and(|ts| ts.created_timestamp != ct)
    }

    fn process_labels_and_metadata(
        &mut self,
        labels: &PromLabels,
    ) -> (u64, LabelsIdx, Option<usize>, bool) {
        let hash = labels.hash();
        let Some(idx) = self.refs.get(&hash) else {
            return (
                hash,
                LabelsIdx {
                    idx: 0,
                    labels: labels.clone(),
                },
                None,
                false,
            );
        };
        if &idx.labels == labels {
            return (hash, idx.clone(), None, true);
        }
        let mut idx = LabelsIdx {
            idx: idx.idx,
            labels: labels.clone(),
        };
        if let Some(collisions) = self.collision_refs.get(&hash) {
            for (i, collision) in collisions.iter().enumerate() {
                if &collision.labels == labels {
                    idx.idx = collision.idx;
                    return (hash, idx, Some(i), true);
                }
            }
        }
        let collisions = self.collision_refs.entry(hash).or_default();
        collisions.push(idx.clone());
        let collision_idx = collisions.len() - 1;
        (hash, idx, Some(collision_idx), false)
    }

    fn create_new_series(
        &mut self,
        idx: &mut LabelsIdx,
        collision_idx: Option<usize>,
        hash: u64,
        labels: &PromLabels,
        ct: i64,
    ) {
        let mut ts = PoolTimeSeries::new();
        ts.labels = mimir_proto::compat::from_labels_to_label_adapters(labels);
        ts.created_timestamp = ct;
        self.series.push(PreallocTimeseries::from_timeseries(ts));
        idx.idx = self.series.len() - 1;
        if let Some(collision_idx) = collision_idx {
            if let Some(entry) = self
                .collision_refs
                .get_mut(&hash)
                .and_then(|entries| entries.get_mut(collision_idx))
            {
                *entry = idx.clone();
            }
        } else {
            self.refs.insert(hash, idx.clone());
        }
    }

    fn append_metadata(&mut self, metric_family_name: String, meta: Metadata) {
        if let Some(stored) = self.metric_families.get(&metric_family_name) {
            if stored.help == meta.help
                && stored.unit == meta.unit
                && stored.metric_type == meta.metric_type
            {
                return;
            }
        }
        self.metric_families
            .insert(metric_family_name.clone(), meta.clone());
        self.metadata.push(cortexpb::MetricMetadata {
            r#type: meta.metric_type as i32,
            metric_family_name,
            help: meta.help,
            unit: meta.unit,
        });
    }
}

pub fn metric_type_to_mimir_type(metric_type: &str) -> metric_metadata::MetricType {
    match metric_type {
        "counter" => metric_metadata::MetricType::Counter,
        "gauge" => metric_metadata::MetricType::Gauge,
        "histogram" => metric_metadata::MetricType::Histogram,
        "gaugehistogram" => metric_metadata::MetricType::Gaugehistogram,
        "summary" => metric_metadata::MetricType::Summary,
        "info" => metric_metadata::MetricType::Info,
        "stateset" => metric_metadata::MetricType::Stateset,
        _ => metric_metadata::MetricType::Unknown,
    }
}

pub fn labels_from_pairs(pairs: &[(&str, &str)]) -> PromLabels {
    PromLabels {
        labels: pairs
            .iter()
            .map(|(name, value)| PromLabel {
                name: (*name).to_owned(),
                value: (*value).to_owned(),
            })
            .collect(),
    }
}
