//! Ported from github.com/grafana/mimir/pkg/querier/multi_searcher.go

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

use mimir_proto::cortexpb::MetricMetadata as PbMetricMetadata;
use mimir_storage::lazyquery::{
    new_err_search_result_set, new_search_result_set_from_slice, Annotations,
    MetricMetadataFetcher, Querier, SearchHints, SearchQuerier, SearchResult, SearchResultSet,
};

/// findMetadataFetcher.
pub fn find_metadata_fetcher(queriers: &[Box<dyn Querier>]) -> Option<&dyn MetricMetadataFetcher> {
    queriers.iter().find_map(|q| q.as_metadata_fetcher())
}

/// clampSearchHintsLimit: a copy of hints with the limit clamped to max_limit, plus the
/// MaxLimitError warning when the clamp fired. A missing hints becomes zero hints.
pub fn clamp_search_hints_limit(
    hints: Option<&SearchHints>,
    max_limit: i64,
    setting_name: &str,
) -> (SearchHints, Annotations) {
    let mut hints = hints.cloned().unwrap_or_default();
    let original = hints.limit as i64;
    let clamped = crate::querier::clamp_to_max_limit(original, max_limit);
    hints.limit = clamped.max(0) as usize;
    let mut warn = Annotations::new();
    if clamped > 0 && original != clamped {
        warn.add(crate::querier::new_max_limit_error(
            original,
            clamped,
            setting_name,
        ));
    }
    (hints, warn)
}

/// fanOutSearch: one set per child querier; children without search yield an error set and a
/// non-empty clamp warning rides on an extra warning-only set.
pub fn fan_out_search(
    queriers: &[Box<dyn Querier>],
    clamp_warn: Annotations,
    call: impl Fn(&dyn SearchQuerier) -> Box<dyn SearchResultSet>,
) -> Vec<Box<dyn SearchResultSet>> {
    let mut sets = Vec::with_capacity(queriers.len() + 1);
    for q in queriers {
        match q.as_search_querier() {
            Some(s) => sets.push(call(s)),
            None => sets.push(new_err_search_result_set(
                "querier does not implement search",
            )),
        }
    }
    if !clamp_warn.is_empty() {
        sets.push(new_search_result_set_from_slice(Vec::new(), clamp_warn));
    }
    sets
}

pub type MetadataFetch<'a> =
    Box<dyn Fn(&[String]) -> Result<BTreeMap<String, PbMetricMetadata>, String> + Send + Sync + 'a>;

#[derive(Default)]
struct EnrichState {
    buf: Vec<SearchResult>,
    buf_next_read_idx: usize,
    inner_done: bool,
    read_before_batch: usize,
}

/// metadataEnrichingSearchResultSet: buffers one batch of metric-name results, fetches their
/// metadata in one call and streams the enriched batch out. Fetch errors leave the batch
/// un-enriched; results past `limit` are never enriched.
pub struct MetadataEnrichingSearchResultSet<'a> {
    inner: Box<dyn SearchResultSet + 'a>,
    fetch: MetadataFetch<'a>,
    batch_size: usize,
    limit: usize,
    state: Mutex<EnrichState>,
}

impl<'a> MetadataEnrichingSearchResultSet<'a> {
    pub fn new(
        inner: Box<dyn SearchResultSet + 'a>,
        fetch: MetadataFetch<'a>,
        batch_size: usize,
        limit: usize,
    ) -> Self {
        Self {
            inner,
            fetch,
            batch_size,
            limit,
            state: Mutex::new(EnrichState::default()),
        }
    }

    pub fn enrich(&self, batch: &mut [SearchResult]) -> Result<(), String> {
        let mut names = Vec::with_capacity(2 * batch.len());
        let mut requested = BTreeSet::new();
        for result in batch.iter() {
            if requested.insert(result.value.clone()) {
                names.push(result.value.clone());
            }
            let Some((family, _)) = metric_family_name(&result.value) else {
                continue;
            };
            if requested.insert(family.to_string()) {
                names.push(family.to_string());
            }
        }
        let md = (self.fetch)(&names)?;
        for result in batch.iter_mut() {
            if let Some(m) = metadata_for_metric(&md, &result.value) {
                result.metadata = Some(m.clone());
            }
        }
        Ok(())
    }
}

impl SearchResultSet for MetadataEnrichingSearchResultSet<'_> {
    fn next(&self) -> bool {
        let mut guard = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let s = &mut *guard;
        if s.buf_next_read_idx + 1 < s.buf.len() {
            s.buf_next_read_idx += 1;
            return true;
        }
        if s.inner_done {
            return false;
        }
        s.buf.clear();
        s.buf_next_read_idx = 0;
        while s.buf.len() < self.batch_size {
            if !self.inner.next() {
                s.inner_done = true;
                break;
            }
            s.buf.push(self.inner.at());
        }
        if s.buf.is_empty() {
            return false;
        }
        let mut n = s.buf.len();
        if self.limit > 0 {
            n = n.min(self.limit.saturating_sub(s.read_before_batch));
        }
        s.read_before_batch += s.buf.len();
        if n > 0 {
            let _ = self.enrich(&mut s.buf[..n]);
        }
        true
    }

    fn at(&self) -> SearchResult {
        let s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        s.buf.get(s.buf_next_read_idx).cloned().unwrap_or_default()
    }

    fn warnings(&self) -> Annotations {
        self.inner.warnings()
    }

    fn err(&self) -> Option<mimir_storage::series::StorageError> {
        self.inner.err()
    }

    fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
        self.inner.close()
    }

    fn close_shared(&self) -> Result<(), mimir_storage::series::StorageError> {
        self.inner.close_shared()
    }
}

/// model.MetricType of a cortexpb metadata type.
pub fn metric_type_name(metric_type: i32) -> &'static str {
    use mimir_proto::cortexpb::metric_metadata::MetricType;
    match MetricType::try_from(metric_type).unwrap_or(MetricType::Unknown) {
        MetricType::Counter => "counter",
        MetricType::Gauge => "gauge",
        MetricType::Histogram => "histogram",
        MetricType::Gaugehistogram => "gaugehistogram",
        MetricType::Summary => "summary",
        MetricType::Info => "info",
        MetricType::Stateset => "stateset",
        MetricType::Unknown => "unknown",
    }
}

/// metadataForMetric over cortexpb metadata.
pub fn metadata_for_metric<'a>(
    metadata: &'a BTreeMap<String, PbMetricMetadata>,
    name: &str,
) -> Option<&'a PbMetricMetadata> {
    if let Some(found) = metadata.get(name) {
        return Some(found);
    }
    let (family, suffix) = metric_family_name(name)?;
    let found = metadata.get(family)?;
    type_allows_suffix(metric_type_name(found.r#type), suffix).then_some(found)
}

pub fn metric_family_name(name: &str) -> Option<(&str, &str)> {
    let idx = name.rfind('_')?;
    if idx == 0 {
        return None;
    }
    let (family, suffix) = name.split_at(idx);
    match suffix {
        "_total" | "_info" => {
            if family.ends_with(suffix) {
                None
            } else {
                Some((family, suffix))
            }
        }
        "_bucket" | "_sum" | "_count" | "_gsum" | "_gcount" => Some((family, suffix)),
        _ => None,
    }
}

pub fn type_allows_suffix(metric_type: &str, suffix: &str) -> bool {
    match suffix {
        "_total" => metric_type == "counter",
        "_bucket" => metric_type == "histogram" || metric_type == "gaugehistogram",
        "_sum" | "_count" => matches!(metric_type, "histogram" | "gaugehistogram" | "summary"),
        "_gsum" | "_gcount" => metric_type == "gaugehistogram",
        "_info" => metric_type == "info",
        _ => false,
    }
}

pub fn metric_type_from_str(metric_type: &str) -> i32 {
    use mimir_proto::cortexpb::metric_metadata::MetricType;
    match metric_type.to_ascii_lowercase().as_str() {
        "counter" => MetricType::Counter as i32,
        "gauge" => MetricType::Gauge as i32,
        "histogram" => MetricType::Histogram as i32,
        "gaugehistogram" => MetricType::Gaugehistogram as i32,
        "summary" => MetricType::Summary as i32,
        "info" => MetricType::Info as i32,
        "stateset" => MetricType::Stateset as i32,
        _ => MetricType::Unknown as i32,
    }
}
