//! Ported from github.com/grafana/mimir/pkg/querier/blocks_store_queryable_search.go

#![allow(clippy::too_many_arguments)]

use mimir_proto::storepb::{
    SearchFilter, SearchLabelNamesRequest, SearchLabelValuesRequest, SearchOrdering,
    SearchResponseHints, SearchResultBatch,
};
use mimir_tsdb::matcher::LabelMatcher;

use crate::search_handler::SearchOrdering as LocalOrdering;
use crate::streaminglabelvalues::params::{FuzzAlg, Params};

pub const BLOCK_ID_LABEL: &str = "__block_id";
pub const ERR_MISSING_SEARCH_HEADER: &str = "store-gateway omitted the header batch on the Search* stream (response_hints.queried_blocks must be the first message)";
pub const ERR_UNEXPECTED_RESULTS_IN_SEARCH_HEADER: &str = "store-gateway sent results on the Search* header batch (the header batch must carry only response_hints.queried_blocks)";

pub fn params_to_sg_proto(params: Option<&Params>) -> Result<Option<SearchFilter>, String> {
    let Some(params) = params else {
        return Ok(None);
    };
    if params.Terms.is_empty() {
        return Ok(None);
    }
    let fuzz_alg = match params.FuzzAlg {
        FuzzAlg::JaroWinkler => 1,
        FuzzAlg::SubstringLeft => 2,
        FuzzAlg::Substring => 3,
        FuzzAlg::Subsequence => 0,
        other => return Err(format!("unknown fuzz algorithm {}", other.0)),
    };
    Ok(Some(SearchFilter {
        terms: params.Terms.clone(),
        case_insensitive: !params.CaseSensitive,
        fuzz_alg,
        fuzz_threshold: params.FuzzThreshold,
    }))
}

pub fn ordering_to_sg_proto(ordering: Option<LocalOrdering>) -> SearchOrdering {
    match ordering.unwrap_or(LocalOrdering::ValueAsc) {
        LocalOrdering::ValueAsc => SearchOrdering::ORDER_BY_VALUE_ASC,
        LocalOrdering::ValueDesc => SearchOrdering::ORDER_BY_VALUE_DESC,
        LocalOrdering::ScoreDesc => SearchOrdering::ORDER_BY_SCORE_DESC,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn build_search_label_names_request(
    start: i64,
    end: i64,
    block_ids: &[String],
    params: Option<&Params>,
    ordering: Option<LocalOrdering>,
    limit: i64,
    matchers: Vec<mimir_proto::storepb::LabelMatcher>,
) -> Result<SearchLabelNamesRequest, String> {
    let filter = params_to_sg_proto(params)?;
    Ok(SearchLabelNamesRequest {
        start,
        end,
        matchers,
        filter,
        ordering: ordering_to_sg_proto(ordering) as i32,
        limit,
        request_hints: Some(mimir_proto::storepb::SearchLabelNamesRequestHints {
            block_matchers: block_id_matchers(block_ids),
        }),
    })
}

pub fn build_search_label_values_request(
    start: i64,
    end: i64,
    label: &str,
    block_ids: &[String],
    params: Option<&Params>,
    ordering: Option<LocalOrdering>,
    limit: i64,
    matchers: Vec<mimir_proto::storepb::LabelMatcher>,
) -> Result<SearchLabelValuesRequest, String> {
    let filter = params_to_sg_proto(params)?;
    Ok(SearchLabelValuesRequest {
        start,
        end,
        label: label.to_string(),
        matchers,
        filter,
        ordering: ordering_to_sg_proto(ordering) as i32,
        limit,
        request_hints: Some(mimir_proto::storepb::SearchLabelValuesRequestHints {
            block_matchers: block_id_matchers(block_ids),
        }),
    })
}

pub fn block_id_matchers(block_ids: &[String]) -> Vec<mimir_proto::storepb::LabelMatcher> {
    if block_ids.is_empty() {
        return Vec::new();
    }
    let pattern = block_ids
        .iter()
        .map(|id| regex::escape(id))
        .collect::<Vec<_>>()
        .join("|");
    vec![mimir_proto::storepb::LabelMatcher {
        r#type: 2,
        name: BLOCK_ID_LABEL.into(),
        value: pattern,
    }]
}

#[derive(Clone, Debug, PartialEq)]
pub struct SearchHeader {
    pub queried_blocks: Vec<String>,
    pub warnings: Vec<String>,
}

pub fn read_search_header(batch: Option<&SearchResultBatch>) -> Result<SearchHeader, String> {
    let Some(batch) = batch else {
        return Err(ERR_MISSING_SEARCH_HEADER.into());
    };
    let Some(hints) = &batch.response_hints else {
        return Err(ERR_MISSING_SEARCH_HEADER.into());
    };
    if !batch.results.is_empty() {
        return Err(ERR_UNEXPECTED_RESULTS_IN_SEARCH_HEADER.into());
    }
    let mut queried_blocks = Vec::with_capacity(hints.queried_blocks.len());
    for block in &hints.queried_blocks {
        if ulid::Ulid::from_string(&block.id).is_err() {
            return Err(format!(
                "failed to parse queried block IDs from search header: invalid block ID {id:?}",
                id = block.id
            ));
        }
        queried_blocks.push(block.id.clone());
    }
    Ok(SearchHeader {
        queried_blocks,
        warnings: batch.warnings.clone(),
    })
}

#[derive(Clone, Debug, PartialEq)]
pub struct SearchRecord {
    pub value: String,
    pub score: f64,
}

#[derive(Clone, Debug, Default)]
pub struct SearchResultStream {
    batches: Vec<SearchResultBatch>,
    batch_idx: usize,
    result_idx: usize,
    current: Option<SearchRecord>,
    warnings: Vec<String>,
    err: Option<String>,
    done: bool,
}

impl SearchResultStream {
    pub fn new(batches: Vec<SearchResultBatch>, header_warnings: Vec<String>) -> Self {
        Self {
            batches,
            warnings: header_warnings,
            ..Default::default()
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> bool {
        if self.done || self.err.is_some() {
            return false;
        }
        loop {
            let Some(batch) = self.batches.get(self.batch_idx) else {
                self.done = true;
                return false;
            };
            if self.result_idx < batch.results.len() {
                let result = &batch.results[self.result_idx];
                self.current = Some(SearchRecord {
                    value: result.value.clone(),
                    score: result.score,
                });
                self.result_idx += 1;
                return true;
            }
            self.warnings.extend(batch.warnings.clone());
            self.batch_idx += 1;
            self.result_idx = 0;
        }
    }

    pub fn at(&self) -> Option<&SearchRecord> {
        self.current.as_ref()
    }
    pub fn warnings(&self) -> &[String] {
        &self.warnings
    }
    pub fn err(&self) -> Option<&str> {
        self.err.as_deref()
    }
    pub fn set_error(&mut self, err: impl Into<String>) {
        self.err = Some(err.into());
    }
}

pub fn new_response_hints(block_ids: &[String]) -> SearchResponseHints {
    SearchResponseHints {
        queried_blocks: block_ids
            .iter()
            .map(|id| mimir_proto::storepb::Block { id: id.clone() })
            .collect(),
    }
}

/// Builds the merged search result set returned by SearchLabelNames/Values.
pub fn search_result_set_from_batches(
    batches: Vec<SearchResultBatch>,
    header_warnings: Vec<String>,
) -> Box<dyn mimir_storage::lazyquery::SearchResultSet> {
    let mut stream = SearchResultStream::new(batches, header_warnings);
    let mut results = Vec::new();
    while stream.next() {
        if let Some(record) = stream.at() {
            results.push(mimir_storage::lazyquery::SearchResult {
                value: record.value.clone(),
                score: record.score,
                metadata: None,
            });
        }
    }
    let mut warnings = mimir_storage::lazyquery::Annotations::new();
    for warning in stream.warnings() {
        warnings.add(warning);
    }
    Box::new(mimir_storage::lazyquery::VecSearchResultSet::new(
        results,
        warnings,
        stream.err().map(mimir_storage::series::StorageError::msg),
    ))
}

#[allow(dead_code)]
fn _matcher_type(_: Option<LabelMatcher>) {}
