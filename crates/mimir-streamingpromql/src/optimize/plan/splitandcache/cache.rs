//! Cache entry encoding and storage used by CacheOperator.
//!
//! Ported from splitandcache/cache.proto and the cache-related parts of
//! cache_operator.go. The on-disk format uses the same protobuf messages as
//! upstream.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use prost::Message as _;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::compat::{
    from_float_samples_to_fpoints, from_fpoints_to_float_samples, from_histograms_to_hpoints,
    from_hpoints_to_histograms,
};
use mimir_proto::querierpb;
use mimir_proto::streamingpromqlpb::splitandcache as pb;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan};
use mimir_tsdb::labels::Labels;

use crate::optimize::plan::rangevectorsplitting::cache::CacheBackend;
use crate::types::data::{FPoint, HPoint, InstantVectorSeriesData, SeriesMetadata};
use crate::types::operator::Error;
use crate::types::{Annotations, OperatorEvaluationStats};

pub const CACHE_VERSION: u8 = 1;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct CachedAnnotations {
    pub warnings: Vec<String>,
    pub infos: Vec<String>,
}

impl From<CachedAnnotations> for querierpb::Annotations {
    fn from(value: CachedAnnotations) -> Self {
        Self {
            warnings: value.warnings,
            infos: value.infos,
        }
    }
}

impl From<querierpb::Annotations> for CachedAnnotations {
    fn from(value: querierpb::Annotations) -> Self {
        Self {
            warnings: value.warnings,
            infos: value.infos,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct CachedExtent {
    pub start_t: i64,
    pub end_t: i64,
    pub series_metadata: Vec<SeriesMetadata>,
    pub data: Vec<InstantVectorSeriesData>,
    pub annotations: CachedAnnotations,
    pub stats: mimir_proto::streamingpromqlpb::types::EncodedOperatorEvaluationStats,
    pub newest_evaluation_trace_id: String,
    pub oldest_evaluation_time: i64,
}

#[derive(Clone, Debug, Default)]
pub struct CacheEntry {
    pub cache_key: Vec<u8>,
    pub extents: Vec<CachedExtent>,
}

fn encode_labels(labels: &Labels) -> Vec<mimir_proto::compat::LabelAdapter> {
    labels
        .iter()
        .map(|(name, value)| mimir_proto::compat::LabelAdapter {
            name: name.to_string(),
            value: value.to_string(),
        })
        .collect()
}

fn decode_labels(labels: &[mimir_proto::compat::LabelAdapter]) -> Labels {
    Labels::from_pairs(
        labels
            .iter()
            .map(|label| (label.name.as_str(), label.value.as_str())),
    )
}

fn decode_histogram(h: &mimir_proto::cortexpb::FloatHistogram) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: CounterResetHint::from_u8(h.counter_reset_hint as u8),
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|span| HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|span| HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

pub fn encode_series_data(data: &InstantVectorSeriesData) -> querierpb::InstantVectorSeriesData {
    querierpb::InstantVectorSeriesData {
        floats: from_fpoints_to_float_samples(
            &data
                .floats
                .iter()
                .map(|point| mimir_proto::compat::PromFPoint {
                    t: point.t,
                    f: point.f,
                })
                .collect::<Vec<_>>(),
        ),
        histograms: from_hpoints_to_histograms(
            &data
                .histograms
                .iter()
                .map(|point| mimir_proto::compat::PromHPoint {
                    t: point.t,
                    h: point
                        .h
                        .as_deref()
                        .map(|h| mimir_proto::compat::PromFloatHistogram {
                            counter_reset_hint: h.counter_reset_hint as i32,
                            schema: h.schema,
                            zero_threshold: h.zero_threshold,
                            zero_count: h.zero_count,
                            count: h.count,
                            sum: h.sum,
                            positive_spans: h
                                .positive_spans
                                .iter()
                                .map(|span| mimir_proto::compat::PromSpan {
                                    offset: span.offset,
                                    length: span.length,
                                })
                                .collect(),
                            negative_spans: h
                                .negative_spans
                                .iter()
                                .map(|span| mimir_proto::compat::PromSpan {
                                    offset: span.offset,
                                    length: span.length,
                                })
                                .collect(),
                            positive_buckets: h.positive_buckets.clone(),
                            negative_buckets: h.negative_buckets.clone(),
                            custom_values: h.custom_values.clone(),
                        })
                        .unwrap_or_default(),
                })
                .collect::<Vec<_>>(),
        ),
    }
}

pub fn decode_series_data(data: &querierpb::InstantVectorSeriesData) -> InstantVectorSeriesData {
    let floats = from_float_samples_to_fpoints(&data.floats)
        .into_iter()
        .map(|point| FPoint {
            t: point.t,
            f: point.f,
        })
        .collect();
    let histograms = from_histograms_to_hpoints(&data.histograms)
        .into_iter()
        .map(|point| HPoint {
            t: point.t,
            h: Some(Arc::new(decode_histogram(
                &mimir_proto::compat::float_histogram_from_prometheus_model(&point.h),
            ))),
        })
        .collect();
    InstantVectorSeriesData { floats, histograms }
}

pub fn encode_annotations(annotations: &Annotations, original_expression: &str) -> CachedAnnotations {
    let (warnings, infos) = annotations.as_strings(original_expression, 0, 0);
    CachedAnnotations { warnings, infos }
}

pub fn decode_annotations(annotations: &CachedAnnotations) -> Annotations {
    let mut decoded = Annotations::new();
    for warning in &annotations.warnings {
        decoded.add(crate::types::Annotation::rendered(
            crate::types::annotations::AnnotationKind::Warning,
            warning.clone(),
        ));
    }
    for info in &annotations.infos {
        decoded.add(crate::types::Annotation::rendered(
            crate::types::annotations::AnnotationKind::Info,
            info.clone(),
        ));
    }
    decoded
}

impl CacheEntry {
    pub fn marshal(&self) -> Result<Vec<u8>, String> {
        let extents = self
            .extents
            .iter()
            .map(|extent| pb::CachedExtent {
                start_t: extent.start_t,
                end_t: extent.end_t,
                series_metadata: extent
                    .series_metadata
                    .iter()
                    .map(|metadata| querierpb::SeriesMetadata {
                        labels: encode_labels(&metadata.labels),
                        drop_name: metadata.drop_name,
                    })
                    .collect(),
                data: extent.data.iter().map(encode_series_data).collect(),
                annotations: extent.annotations.clone().into(),
                stats: extent.stats.clone(),
                newest_evaluation_trace_id: extent.newest_evaluation_trace_id.clone(),
                oldest_evaluation_time: extent.oldest_evaluation_time,
            })
            .collect();
        let entry = pb::CacheEntry {
            cache_key: self.cache_key.clone(),
            extents,
        };
        Ok(entry.encode_to_vec())
    }

    pub fn unmarshal(data: &[u8]) -> Result<Self, String> {
        let entry = pb::CacheEntry::decode(data)
            .map_err(|error| format!("decoding cache entry: {error}"))?;
        let extents = entry
            .extents
            .into_iter()
            .map(|extent| CachedExtent {
                start_t: extent.start_t,
                end_t: extent.end_t,
                series_metadata: extent
                    .series_metadata
                    .into_iter()
                    .map(|metadata| SeriesMetadata {
                        labels: decode_labels(&metadata.labels),
                        drop_name: metadata.drop_name,
                    })
                    .collect(),
                data: extent.data.iter().map(decode_series_data).collect(),
                annotations: extent.annotations.into(),
                stats: extent.stats,
                newest_evaluation_trace_id: extent.newest_evaluation_trace_id,
                oldest_evaluation_time: extent.oldest_evaluation_time,
            })
            .collect();
        Ok(Self {
            cache_key: entry.cache_key,
            extents,
        })
    }
}

#[derive(Clone)]
pub struct CacheStore {
    backend: Arc<dyn CacheBackend>,
    tenant_prefix: String,
    cache_entry_interval_ms: i64,
}

impl CacheStore {
    pub fn new(
        backend: Arc<dyn CacheBackend>,
        tenant_prefix: impl Into<String>,
        cache_entry_interval_ms: i64,
    ) -> Self {
        Self {
            backend,
            tenant_prefix: tenant_prefix.into(),
            cache_entry_interval_ms,
        }
    }

    pub fn backend(&self) -> &Arc<dyn CacheBackend> {
        &self.backend
    }

    pub fn tenant_prefix(&self) -> &str {
        &self.tenant_prefix
    }

    pub fn cache_entry_interval_ms(&self) -> i64 {
        self.cache_entry_interval_ms
    }

    pub fn get(&self, hashed_key: &str) -> Result<Option<Vec<u8>>, String> {
        let mut entries = self.backend.get_multi(&[hashed_key.to_string()])?;
        Ok(entries.remove(hashed_key))
    }

    pub fn set(&self, hashed_key: String, value: Vec<u8>, ttl: Duration) -> Result<(), String> {
        self.backend.set_async(hashed_key, value, ttl)
    }
}

pub fn estimate_series_metadata_bytes(metadata: &[SeriesMetadata]) -> u64 {
    metadata
        .iter()
        .map(|series| series.labels.byte_size() + crate::types::pool::SERIES_METADATA_SIZE)
        .sum()
}

pub fn estimate_series_data_bytes(data: &[InstantVectorSeriesData]) -> u64 {
    data.iter()
        .map(|series| {
            series.floats.len() as u64 * crate::types::pool::F_POINT_SIZE
                + series.histograms.len() as u64 * crate::types::pool::H_POINT_SIZE
        })
        .sum()
}

pub fn stats_for_extent(
    stats: &mimir_proto::streamingpromqlpb::types::EncodedOperatorEvaluationStats,
    tracker: &Arc<MemoryConsumptionTracker>,
) -> Result<OperatorEvaluationStats, Error> {
    OperatorEvaluationStats::decode(stats, tracker, mimir_proto::statspb::SafeStats::new())
}

pub fn map_to_cache_entries(
    values: HashMap<String, Vec<u8>>,
) -> HashMap<String, Result<CacheEntry, String>> {
    values
        .into_iter()
        .map(|(key, value)| (key, CacheEntry::unmarshal(&value)))
        .collect()
}

#[derive(Clone, Debug)]
pub struct MemoryCacheEntry {
    pub value: Vec<u8>,
    pub ttl: Duration,
}

#[derive(Clone, Default)]
pub struct MemoryCache {
    entries: Arc<std::sync::Mutex<HashMap<String, MemoryCacheEntry>>>,
    pub get_count: Arc<std::sync::atomic::AtomicUsize>,
    pub set_count: Arc<std::sync::atomic::AtomicUsize>,
}

impl MemoryCache {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert(&self, key: String, value: Vec<u8>) {
        if let Ok(mut entries) = self.entries.lock() {
            entries.insert(
                key,
                MemoryCacheEntry {
                    value,
                    ttl: Duration::ZERO,
                },
            );
        }
    }

    pub fn get_entry(&self, key: &str) -> Option<MemoryCacheEntry> {
        self.entries
            .lock()
            .ok()
            .and_then(|entries| entries.get(key).cloned())
    }

    pub fn entries(&self) -> HashMap<String, MemoryCacheEntry> {
        self.entries
            .lock()
            .map(|entries| entries.clone())
            .unwrap_or_default()
    }

    pub fn len(&self) -> usize {
        self.entries
            .lock()
            .map(|entries| entries.len())
            .unwrap_or(0)
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

impl CacheBackend for MemoryCache {
    fn get_multi(&self, keys: &[String]) -> Result<HashMap<String, Vec<u8>>, String> {
        self.get_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let entries = self
            .entries
            .lock()
            .map_err(|_| "memory cache lock poisoned".to_string())?;
        Ok(keys
            .iter()
            .filter_map(|key| {
                entries
                    .get(key)
                    .map(|entry| (key.clone(), entry.value.clone()))
            })
            .collect())
    }

    fn set_async(&self, key: String, value: Vec<u8>, ttl: Duration) -> Result<(), String> {
        self.set_count
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut entries = self
            .entries
            .lock()
            .map_err(|_| "memory cache lock poisoned".to_string())?;
        entries.insert(key, MemoryCacheEntry { value, ttl });
        Ok(())
    }
}

#[cfg(test)]
mod sort_warning_parity_tests {
    use super::*;
    use crate::types::annotations::new_sort_in_range_query_warning;
    use mimir_promql::posrange::PositionRange;

    const QUERY: &str = "sort_desc(sum by (instance) (soak_gauge))";

    fn encode(annotations: &Annotations) -> CachedAnnotations {
        let (warnings, infos) = annotations.as_strings(QUERY, 0, 0);
        CachedAnnotations { warnings, infos }
    }

    fn fresh() -> Annotations {
        let mut annotations = Annotations::new();
        annotations.add(new_sort_in_range_query_warning(PositionRange::default()));
        annotations
    }

    fn rendered(annotations: &Annotations) -> Vec<String> {
        annotations.as_strings(QUERY, 0, 0).0
    }

    #[test]
    fn sort_in_range_warning_counts_match_upstream_across_cache_states() {
        let cold = fresh();
        let cold_rendered = rendered(&cold);
        assert_eq!(cold_rendered.len(), 1);
        assert!(cold_rendered[0].ends_with(" (1:1)"), "{cold_rendered:?}");

        let cached = encode(&cold);
        assert_eq!(cached.warnings, cold_rendered);

        let full_hit = decode_annotations(&cached);
        assert_eq!(rendered(&full_hit), cold_rendered);

        let mut partial_hit = Annotations::new();
        partial_hit.merge(&decode_annotations(&cached));
        partial_hit.merge(&fresh());
        let partial_rendered = rendered(&partial_hit);
        assert_eq!(partial_rendered, vec![cold_rendered[0].clone(), cold_rendered[0].clone()]);
    }
}
