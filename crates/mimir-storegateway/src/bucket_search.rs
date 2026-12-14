//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_search.go

use std::collections::BTreeSet;
use std::sync::Arc;

use mimir_proto::storepb::search_filter::FuzzAlg;
use mimir_proto::storepb::{
    SearchFilter, SearchLabelNamesRequest, SearchLabelValuesRequest,
    SearchOrdering as WireOrdering, SearchResponseHints, SearchResultBatch,
};
use mimir_storage::series::Annotations;
use mimir_tsdb::search::{apply_search_hints, FuzzAlg as TsdbFuzzAlg, SearchHints, SearchOrdering};
use ulid::Ulid;

use crate::bucket::BucketBlock;

pub const SEARCH_BATCH_SIZE: usize = 256;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct SearchParams {
    pub terms: Vec<String>,
    pub case_sensitive: bool,
    pub fuzz_alg: TsdbFuzzAlg,
    pub fuzz_threshold: i32,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SearchOrderingParam {
    #[default]
    ValueAsc,
    ValueDesc,
    ScoreDesc,
}

pub fn storepb_to_params(filter: Option<&SearchFilter>) -> Result<Option<SearchParams>, String> {
    let Some(filter) = filter else {
        return Ok(None);
    };
    let fuzz_alg = match FuzzAlg::try_from(filter.fuzz_alg) {
        Ok(FuzzAlg::FUZZ_ALG_SUBSEQUENCE) => TsdbFuzzAlg::Subsequence,
        Ok(FuzzAlg::FUZZ_ALG_JARO_WINKLER) => TsdbFuzzAlg::JaroWinkler,
        Ok(FuzzAlg::FUZZ_ALG_SUBSTRING_LEFT) => TsdbFuzzAlg::SubstringLeft,
        Ok(FuzzAlg::FUZZ_ALG_SUBSTRING) => TsdbFuzzAlg::Substring,
        Err(_) => return Err(format!("unknown fuzz algorithm {}", filter.fuzz_alg)),
    };
    if !(0..=100).contains(&filter.fuzz_threshold) {
        return Err(format!(
            "fuzz threshold {} out of [0,100]",
            filter.fuzz_threshold
        ));
    }
    if let Some(i) = filter.terms.iter().position(String::is_empty) {
        return Err(format!("search term {i} is empty"));
    }
    Ok(Some(SearchParams {
        terms: filter.terms.clone(),
        case_sensitive: !filter.case_insensitive,
        fuzz_alg,
        fuzz_threshold: filter.fuzz_threshold,
    }))
}

pub fn storepb_to_ordering(order: i32) -> SearchOrderingParam {
    match WireOrdering::try_from(order) {
        Ok(WireOrdering::ORDER_BY_VALUE_DESC) => SearchOrderingParam::ValueDesc,
        Ok(WireOrdering::ORDER_BY_SCORE_DESC) => SearchOrderingParam::ScoreDesc,
        _ => SearchOrderingParam::ValueAsc,
    }
}

fn search_hints(
    params: &Option<SearchParams>,
    order: SearchOrderingParam,
    limit: i64,
) -> SearchHints {
    SearchHints {
        terms: params.as_ref().map_or_else(Vec::new, |p| p.terms.clone()),
        case_sensitive: params.as_ref().is_none_or(|p| p.case_sensitive),
        fuzz_alg: params
            .as_ref()
            .map_or(TsdbFuzzAlg::Subsequence, |p| p.fuzz_alg),
        fuzz_threshold: params.as_ref().map_or(0, |p| p.fuzz_threshold),
        order_by: match order {
            SearchOrderingParam::ValueAsc => SearchOrdering::ValueAsc,
            SearchOrderingParam::ValueDesc => SearchOrdering::ValueDesc,
            SearchOrderingParam::ScoreDesc => SearchOrdering::ScoreDesc,
        },
        limit: limit.max(0) as usize,
    }
}

pub fn apply_per_block_search_hints(
    values: &[String],
    params: &Option<SearchParams>,
    order: SearchOrderingParam,
    limit: i64,
) -> Result<Vec<(String, f64)>, String> {
    if values.is_empty() {
        return Ok(Vec::new());
    }
    let mut sorted = values.to_vec();
    sorted.sort();
    sorted.dedup();
    let hints = search_hints(params, order, limit);
    apply_search_hints(&sorted, &hints)
        .map(|results| results.into_iter().map(|r| (r.value, r.score)).collect())
        .map_err(|e| e.to_string())
}

pub fn build_search_response_hints(queried_blocks: &[Ulid]) -> SearchResponseHints {
    let mut hints = SearchResponseHints::default();
    for id in queried_blocks {
        hints.add_queried_block(&id.to_string());
    }
    hints
}

pub fn stream_bucket_search_results<F>(
    ctx: &dyn Fn() -> bool,
    results: &mut dyn SearchResultSet,
    queried_blocks: &[Ulid],
    mut send: F,
) -> Result<(), String>
where
    F: FnMut(SearchResultBatch) -> Result<(), String>,
{
    if ctx() {
        return Err("context canceled".to_string());
    }
    send(SearchResultBatch {
        results: Vec::new(),
        warnings: Vec::new(),
        response_hints: Some(build_search_response_hints(queried_blocks)),
    })?;

    let mut batch: Option<SearchResultBatch> = None;
    while results.next() {
        if ctx() {
            return Err("context canceled".to_string());
        }
        let result = results.at();
        let batch = batch.get_or_insert_with(|| SearchResultBatch {
            results: Vec::with_capacity(SEARCH_BATCH_SIZE),
            warnings: Vec::new(),
            response_hints: None,
        });
        batch
            .results
            .push(mimir_proto::storepb::search_result_batch::Result {
                value: result.0,
                score: result.1,
            });
        if batch.results.len() >= SEARCH_BATCH_SIZE {
            send(batch.clone())?;
            batch.results.clear();
        }
    }
    if let Some(err) = results.err() {
        return Err(err);
    }
    let warnings: Vec<String> = results.warnings().iter().map(str::to_string).collect();
    if let Some(mut batch) = batch {
        batch.warnings = warnings;
        if batch.results.is_empty() && batch.warnings.is_empty() {
            return Ok(());
        }
        return send(batch);
    }
    if !warnings.is_empty() {
        send(SearchResultBatch {
            results: Vec::new(),
            warnings,
            response_hints: None,
        })?;
    }
    Ok(())
}

pub trait SearchResultSet: Send {
    fn next(&mut self) -> bool;
    fn at(&self) -> (String, f64);
    fn err(&self) -> Option<String>;
    fn warnings(&self) -> &Annotations;
}

pub struct VecSearchResultSet {
    pub results: Vec<(String, f64)>,
    pub warnings: Annotations,
    pub err: Option<String>,
    index: usize,
}

impl VecSearchResultSet {
    pub fn new(results: Vec<(String, f64)>, warnings: Annotations, err: Option<String>) -> Self {
        Self {
            results,
            warnings,
            err,
            index: 0,
        }
    }

    pub fn from_slice(results: Vec<(String, f64)>, warnings: Annotations) -> Self {
        Self::new(results, warnings, None)
    }
}

impl SearchResultSet for VecSearchResultSet {
    fn next(&mut self) -> bool {
        if self.index >= self.results.len() {
            return false;
        }
        self.index += 1;
        true
    }

    fn at(&self) -> (String, f64) {
        self.index
            .checked_sub(1)
            .and_then(|i| self.results.get(i).cloned())
            .unwrap_or_default()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }

    fn warnings(&self) -> &Annotations {
        &self.warnings
    }
}

pub fn merge_search_results(
    sets: Vec<Vec<(String, f64)>>,
    order: SearchOrderingParam,
    limit: i64,
) -> Vec<(String, f64)> {
    let mut all = Vec::new();
    for set in sets {
        all.extend(set);
    }
    match order {
        SearchOrderingParam::ValueAsc => all.sort_by(|a, b| a.0.cmp(&b.0)),
        SearchOrderingParam::ValueDesc => all.sort_by(|a, b| b.0.cmp(&a.0)),
        SearchOrderingParam::ScoreDesc => {
            all.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)))
        }
    }
    all.dedup_by(|a, b| a.0 == b.0);
    if limit > 0 {
        all.truncate(limit as usize);
    }
    all
}

pub fn search_request_block_matchers(
    request_hints: Option<&mimir_proto::storepb::SearchLabelNamesRequestHints>,
) -> Result<Vec<mimir_tsdb::matcher::LabelMatcher>, String> {
    match request_hints {
        Some(hints) => crate::bucket_stores::matchers_to_tsdb(&hints.block_matchers).map_err(|err| {
            crate::bucket_stores::invalid_argument_error(format!(
                "translate request hints labels matchers: {err}"
            ))
        }),
        None => Ok(Vec::new()),
    }
}

pub fn search_values_request_block_matchers(
    request_hints: Option<&mimir_proto::storepb::SearchLabelValuesRequestHints>,
) -> Result<Vec<mimir_tsdb::matcher::LabelMatcher>, String> {
    match request_hints {
        Some(hints) => crate::bucket_stores::matchers_to_tsdb(&hints.block_matchers).map_err(|err| {
            crate::bucket_stores::invalid_argument_error(format!(
                "translate request hints labels matchers: {err}"
            ))
        }),
        None => Ok(Vec::new()),
    }
}

pub fn block_label_names_for_search(
    block: &BucketBlock,
    request: &SearchLabelNamesRequest,
) -> Result<Vec<String>, String> {
    let matchers = crate::bucket_stores::matchers_to_tsdb(&request.matchers).map_err(|err| {
        crate::bucket_stores::invalid_argument_error(format!("translate request matchers: {err}"))
    })?;
    let limiter: Arc<dyn crate::limiter::SeriesLimiter> = Arc::new(crate::limiter::Limiter::new(
        0,
        crate::must(prometheus::Counter::new("series", "test"), "series metric"),
        None,
    ));
    crate::bucket::block_label_names_with_matchers(
        block,
        &block_search_strategy(),
        &matchers,
        0,
        &limiter,
        &|| false,
    )
}

pub fn block_label_values_for_search(
    block: &BucketBlock,
    request: &SearchLabelValuesRequest,
) -> Result<Vec<String>, String> {
    let matchers = crate::bucket_stores::matchers_to_tsdb(&request.matchers).map_err(|err| {
        crate::bucket_stores::invalid_argument_error(format!("translate request matchers: {err}"))
    })?;
    crate::bucket::block_label_values(
        block,
        &block_search_strategy(),
        0,
        &request.label,
        &matchers,
    )
}

fn block_search_strategy() -> Arc<dyn crate::bucket_index_postings::PostingsSelectionStrategy> {
    Arc::new(crate::bucket_index_postings::WorstCaseFetchedDataStrategy {
        posting_list_actual_size_factor: 1.0,
    })
}

pub fn collect_search_names(batches: &[SearchResultBatch]) -> Vec<String> {
    batches
        .iter()
        .flat_map(|b| b.results.iter().map(|r| r.value.clone()))
        .collect()
}

#[allow(dead_code)]
fn _dedup_values(values: &BTreeSet<String>) -> usize {
    values.len()
}
