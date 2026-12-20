//! Ported from github.com/grafana/mimir/pkg/querier/search_handler.go.

use std::sync::Arc;

use axum::response::Response;
use mimir_storage::lazyquery::{
    Context as LazyContext, SearchFuzzAlg, SearchHints, SearchOrdering, SearchParams, SearchResult,
    SearchResultSet,
};
use mimir_tsdb::matcher::LabelMatcher;

use super::form::{go_atoi, go_parse_bool, promql_parser, Form};
use super::json::{self, Escape};
use super::{response, ApiRequest};
use crate::targets_querier::QuerierModule;

const SEARCH_API_CONTENT_TYPE: &str = "application/x-ndjson; charset=utf-8";
const SEARCH_DEFAULT_LIMIT: usize = 100;
const SEARCH_DEFAULT_BATCH_SIZE: usize = 100;
const MAX_SEARCH_BATCH_SIZE: i64 = 10000;
const MAX_SEARCH_TERMS_PER_REQUEST: usize = 32;
const RESPONSE_STREAMING_ENABLED_HEADER: &str = "X-Mimir-Stream-Grpc-Response";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kind {
    MetricNames,
    LabelNames,
    LabelValues,
}

struct SearchRequest {
    params: SearchParams,
    hints: SearchHints,
    matchers: Vec<Vec<LabelMatcher>>,
    limit: usize,
    start_ms: i64,
    end_ms: i64,
    batch_size: usize,
    include_score: bool,
    include_metadata: bool,
    label_name: String,
}

fn parse_bool_param(form: &Form, key: &str, default: bool) -> Result<bool, String> {
    let value = form.get(key);
    if value.is_empty() {
        return Ok(default);
    }
    go_parse_bool(value).map_err(|err| format!("invalid {key}: {err}"))
}

/// util.ParseTime.
fn parse_util_time(value: &str) -> Result<i64, String> {
    super::form::parse_time(value)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// parseSearchRequest.
fn parse_search_request(form: &Form, require_label_name: bool) -> Result<SearchRequest, String> {
    if let Some(err) = &form.error {
        return Err(format!("parse form: {err}"));
    }
    let terms = form.all("search[]");
    if terms.len() > MAX_SEARCH_TERMS_PER_REQUEST {
        return Err(format!(
            "too many search[] terms: got {}, maximum is {MAX_SEARCH_TERMS_PER_REQUEST}",
            terms.len()
        ));
    }
    let case_sensitive = parse_bool_param(form, "case_sensitive", true)?;
    let fuzz_alg = match form.get("fuzz_alg") {
        "" | "subsequence" => SearchFuzzAlg::Subsequence,
        "jarowinkler" => SearchFuzzAlg::JaroWinkler,
        other => {
            return Err(format!(
                "invalid fuzz_alg {} (allowed: subsequence, jarowinkler)",
                super::form::go_quote(other)
            ))
        }
    };
    let mut fuzz_threshold = 0;
    let raw = form.get("fuzz_threshold");
    if !raw.is_empty() {
        let parsed = go_atoi(raw).map_err(|err| format!("invalid fuzz_threshold: {err}"))?;
        if !(0..=100).contains(&parsed) {
            return Err(format!(
                "invalid fuzz_threshold: got {parsed} but must be between 0 and 100"
            ));
        }
        fuzz_threshold = parsed as i32;
    }
    let sort_by = match form.get("sort_by") {
        "" => "alpha",
        other => other,
    };
    if sort_by == "score" && terms.is_empty() {
        return Err("sort_by=score requires search[] to be set".to_string());
    }
    let sort_dir_raw = form.get("sort_dir");
    let sort_dir = if sort_dir_raw.is_empty() {
        "asc"
    } else {
        sort_dir_raw
    };
    let order_by = match sort_by {
        "alpha" => match sort_dir {
            "asc" => SearchOrdering::ValueAsc,
            "dsc" | "desc" => SearchOrdering::ValueDesc,
            other => {
                return Err(format!(
                    "invalid sort_dir {} (allowed: asc, dsc)",
                    super::form::go_quote(other)
                ))
            }
        },
        "score" => {
            if !sort_dir_raw.is_empty() {
                return Err("sort_dir cannot be combined with sort_by=score".to_string());
            }
            SearchOrdering::ScoreDesc
        }
        other => {
            return Err(format!(
                "invalid sort_by {} (allowed: alpha, score)",
                super::form::go_quote(other)
            ))
        }
    };
    let mut limit = SEARCH_DEFAULT_LIMIT;
    let raw = form.get("limit");
    if !raw.is_empty() {
        let parsed = go_atoi(raw).map_err(|err| format!("invalid limit: {err}"))?;
        if parsed < 0 {
            return Err("invalid limit: must be >= 0".to_string());
        }
        limit = parsed as usize;
    }
    let mut batch_size = SEARCH_DEFAULT_BATCH_SIZE;
    let raw = form.get("batch_size");
    if !raw.is_empty() {
        let invalid = || {
            format!(
                "invalid batch_size {}: must be non-negative integer",
                super::form::go_quote(raw)
            )
        };
        let parsed = go_atoi(raw).map_err(|_| invalid())?;
        if parsed < 0 {
            return Err(invalid());
        }
        if parsed > MAX_SEARCH_BATCH_SIZE {
            return Err(format!(
                "batch_size {parsed} exceeds maximum {MAX_SEARCH_BATCH_SIZE}"
            ));
        }
        if parsed > 0 {
            batch_size = parsed as usize;
        }
    }
    let include_score = parse_bool_param(form, "include_score", false)?;
    let now = now_ms();
    let mut start_ms = now - 3_600_000;
    let raw = form.get("start");
    if !raw.is_empty() {
        start_ms = parse_util_time(raw).map_err(|err| format!("invalid start: {err}"))?;
    }
    let mut end_ms = now;
    let raw = form.get("end");
    if !raw.is_empty() {
        end_ms = parse_util_time(raw).map_err(|err| format!("invalid end: {err}"))?;
    }
    if end_ms < start_ms {
        return Err("end timestamp must not be before start timestamp".to_string());
    }
    let mut matchers = Vec::new();
    {
        use mimir_promql::parse::Parser;
        let parser = promql_parser();
        for (idx, selector) in form.all("match[]").iter().enumerate() {
            let (set, result) = parser.parse_metric_selector(selector);
            result.map_err(|err| {
                format!(
                    "invalid match[{idx}]={}: {err}",
                    super::form::go_quote(selector)
                )
            })?;
            matchers.push(set.unwrap_or_default());
        }
    }
    let alg = match fuzz_alg {
        SearchFuzzAlg::JaroWinkler => {
            mimir_querier::streaminglabelvalues::params::FuzzAlgJaroWinkler
        }
        _ => mimir_querier::streaminglabelvalues::params::FuzzAlgSubsequence,
    };
    mimir_querier::streaminglabelvalues::params::NewParams(
        terms.clone(),
        case_sensitive,
        alg,
        fuzz_threshold,
    )
    .map_err(|err| format!("invalid search params: {err}"))?;
    let label_name = form.get("label").to_string();
    if require_label_name && label_name.is_empty() {
        return Err("missing required parameter \"label\"".to_string());
    }
    let include_metadata = parse_bool_param(form, "include_metadata", false)?;
    let hints_limit = if limit > 0 && limit < i64::MAX as usize {
        limit + 1
    } else {
        limit
    };
    Ok(SearchRequest {
        params: SearchParams {
            terms: terms.clone(),
            case_sensitive,
            fuzz_alg,
            fuzz_threshold,
        },
        hints: SearchHints {
            terms,
            case_sensitive,
            fuzz_alg,
            fuzz_threshold,
            order_by,
            limit: hints_limit,
        },
        matchers,
        limit,
        start_ms,
        end_ms,
        batch_size,
        include_score,
        include_metadata,
        label_name,
    })
}

fn search_envelope(error_type: &str, error: &str) -> String {
    let mut out = String::from("{\"status\":\"error\",\"errorType\":");
    json::write_string(&mut out, error_type, Escape::StdNoHtml);
    out.push_str(",\"error\":");
    json::write_string(&mut out, error, Escape::StdNoHtml);
    out.push_str("}\n");
    out
}

fn search_error_kind(err: &(dyn std::error::Error + 'static)) -> (&'static str, u16) {
    use mimir_common::errors::{go_is_context, ContextError};
    if go_is_context(err, ContextError::Canceled) {
        ("canceled", 499)
    } else if go_is_context(err, ContextError::DeadlineExceeded) {
        ("timeout", 503)
    } else {
        ("internal", 500)
    }
}

/// writePreFlushSearchError.
fn pre_flush_error(err: &(dyn std::error::Error + 'static), message: &str) -> Response {
    let (error_type, status) = search_error_kind(err);
    response(
        status,
        Some("application/json"),
        search_envelope(error_type, message),
    )
}

fn pre_flush_internal_error(message: &str) -> Response {
    response(
        500,
        Some("application/json"),
        search_envelope("internal", message),
    )
}

/// writeSearchBadRequest.
fn bad_request(err: &str) -> Response {
    response(
        400,
        Some("application/json"),
        search_envelope("bad_data", err),
    )
}

/// writeSearchFeatureDisabled.
fn feature_disabled() -> Response {
    response(
        404,
        Some("application/json"),
        search_envelope(
            "feature_not_enabled",
            "the experimental search API is not enabled",
        ),
    )
}

fn search_enabled(module: &QuerierModule) -> bool {
    crate::targets::extra_bool(
        &module.config,
        &["querier", "experimental_search_api_enabled"],
        "querier.experimental-search-api-enabled",
        false,
    )
}

/// dispatchSearchOverMatcherSets.
fn dispatch_search_over_matcher_sets(
    request: &SearchRequest,
    run: impl Fn(&[LabelMatcher]) -> Box<dyn SearchResultSet>,
) -> Box<dyn SearchResultSet> {
    if request.matchers.len() <= 1 {
        return run(request.matchers.first().map(Vec::as_slice).unwrap_or(&[]));
    }
    let sets = request.matchers.iter().map(|m| run(m)).collect();
    mimir_storage::lazyquery::merge_search_result_sets(sets, Some(&request.hints))
}

/// searcherForRequest's type assertion failure. LBAC is the only wrapper of the chain that does
/// not implement mimirSearcher.
fn unsupported_search_type(module: &QuerierModule) -> &'static str {
    if module.label_access_control_enabled {
        "*labelaccess.labelAccessQuerier"
    } else {
        "*querier.multiQuerier"
    }
}

/// searchClampEnforced over the MaxLimitError warning text.
fn search_clamp_enforced(warn: &str) -> Option<usize> {
    let rest = warn.strip_prefix("results may be truncated due to ")?;
    let (flag, rest) = rest.split_once(" (requested limit: ")?;
    if flag != mimir_querier::querier::MAX_LABEL_NAMES_LIMIT_FLAG
        && flag != mimir_querier::querier::MAX_LABEL_VALUES_LIMIT_FLAG
    {
        return None;
    }
    let (_, enforced) = rest.split_once(", enforced: ")?;
    enforced.strip_suffix(')')?.parse().ok()
}

fn record(kind: Kind, include_score: bool, result: &SearchResult) -> Result<String, String> {
    let mut out = String::from("{");
    let key = if kind == Kind::LabelValues {
        "value"
    } else {
        "name"
    };
    out.push('"');
    out.push_str(key);
    out.push_str("\":");
    json::write_string(&mut out, &result.value, Escape::StdNoHtml);
    if include_score {
        out.push_str(",\"score\":");
        out.push_str(&json::std_float(result.score)?);
    }
    if kind == Kind::MetricNames {
        if let Some(metadata) = &result.metadata {
            let metric_type = format!("{:?}", metadata.r#type()).to_lowercase();
            for (field, value) in [
                ("type", metric_type.as_str()),
                ("help", metadata.help.as_str()),
                ("unit", metadata.unit.as_str()),
            ] {
                if !value.is_empty() {
                    out.push_str(",\"");
                    out.push_str(field);
                    out.push_str("\":");
                    json::write_string(&mut out, value, Escape::StdNoHtml);
                }
            }
        }
    }
    out.push('}');
    Ok(out)
}

pub(crate) fn handle_search(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
    kind: Kind,
) -> Response {
    if !search_enabled(module) {
        return feature_disabled();
    }
    let req = match parse_search_request(&request.form, kind == Kind::LabelValues) {
        Ok(req) => req,
        Err(err) => return bad_request(&err),
    };
    let querier = match module.search_queryable.querier(req.start_ms, req.end_ms) {
        Ok(querier) => querier,
        Err(err) => return pre_flush_error(err.inner(), &format!("open querier: {err}")),
    };
    let Some(searcher) = querier.as_search_querier() else {
        let _ = querier.close();
        return pre_flush_internal_error(&format!(
            "queryable does not support search (type {})",
            unsupported_search_type(module)
        ));
    };
    let ctx = LazyContext {
        tenant_id: Some(tenant.to_string()),
        propagation: request.propagation.clone(),
    };
    let mut rs: Box<dyn SearchResultSet + '_> =
        dispatch_search_over_matcher_sets(&req, |matchers| match kind {
            Kind::LabelNames => {
                searcher.search_label_names(&ctx, Some(&req.params), Some(&req.hints), matchers)
            }
            Kind::LabelValues => searcher.search_label_values(
                &ctx,
                &req.label_name,
                Some(&req.params),
                Some(&req.hints),
                matchers,
            ),
            Kind::MetricNames => searcher.search_label_values(
                &ctx,
                "__name__",
                Some(&req.params),
                Some(&req.hints),
                matchers,
            ),
        });
    if kind == Kind::MetricNames && req.include_metadata {
        if let Some(fetcher) = querier.as_metadata_fetcher() {
            let fetch_batch_size = req.batch_size.max(SEARCH_DEFAULT_BATCH_SIZE);
            let matcher_sets = req.matchers.clone();
            let fetch_ctx = ctx.clone();
            let fetch: mimir_querier::multi_searcher::MetadataFetch<'_> = Box::new(move |names| {
                fetcher.fetch_metric_metadata(&fetch_ctx, names, &matcher_sets)
            });
            rs = Box::new(
                mimir_querier::multi_searcher::MetadataEnrichingSearchResultSet::new(
                    rs,
                    fetch,
                    fetch_batch_size,
                    req.limit,
                ),
            );
        }
    }
    let response = stream_search_ndjson(rs.as_ref(), &req, kind);
    let _ = rs.close();
    drop(rs);
    let _ = querier.close();
    response
}

/// streamSearchNDJSON.
fn stream_search_ndjson(rs: &dyn SearchResultSet, req: &SearchRequest, kind: Kind) -> Response {
    let mut body = String::new();
    let mut batch: Vec<String> = Vec::with_capacity(req.batch_size);
    let mut emitted = 0usize;
    let mut probe_hit = false;
    let mut flushed_any = false;
    let flush = |batch: &mut Vec<String>, body: &mut String, flushed_any: &mut bool| {
        if batch.is_empty() {
            return;
        }
        body.push_str("{\"results\":[");
        body.push_str(&batch.join(","));
        body.push_str("]}\n");
        batch.clear();
        *flushed_any = true;
    };
    while rs.next() {
        if req.limit > 0 && emitted == req.limit {
            probe_hit = true;
            break;
        }
        emitted += 1;
        match record(kind, req.include_score, &rs.at()) {
            Ok(rec) => batch.push(rec),
            Err(err) => return pre_flush_internal_error(&err),
        }
        if batch.len() >= req.batch_size {
            flush(&mut batch, &mut body, &mut flushed_any);
        }
    }
    flush(&mut batch, &mut body, &mut flushed_any);
    if let Some(err) = rs.err() {
        let msg = err.to_string();
        if flushed_any {
            let (error_type, _) = search_error_kind(err.inner());
            body.push_str(&search_envelope(error_type, &msg));
            return ndjson(body);
        }
        return pre_flush_error(err.inner(), &msg);
    }
    let warnings = rs.warnings().as_strings();
    let clamp_enforced_min = warnings
        .iter()
        .filter_map(|w| search_clamp_enforced(w))
        .min();
    let has_more = probe_hit || clamp_enforced_min.is_some_and(|enforced| emitted >= enforced);
    body.push_str(&format!(
        "{{\"status\":\"success\",\"has_more\":{has_more},\"returned\":{emitted}"
    ));
    if !warnings.is_empty() {
        body.push_str(",\"warnings\":[");
        for (idx, warning) in warnings.iter().enumerate() {
            if idx > 0 {
                body.push(',');
            }
            json::write_string(&mut body, warning, Escape::StdNoHtml);
        }
        body.push(']');
    }
    body.push_str("}\n");
    ndjson(body)
}

fn ndjson(body: String) -> Response {
    let mut resp = response(200, Some(SEARCH_API_CONTENT_TYPE), body);
    resp.headers_mut().insert(
        RESPONSE_STREAMING_ENABLED_HEADER,
        axum::http::HeaderValue::from_static("true"),
    );
    resp
}
