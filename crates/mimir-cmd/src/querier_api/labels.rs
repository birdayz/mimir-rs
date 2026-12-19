//! Ported from github.com/prometheus/prometheus/web/api/v1/api.go (labelNames, labelValues,
//! series) and github.com/prometheus/common/model/metric.go (UnescapeName).

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::response::Response;
use mimir_storage::lazyquery::{Context as LazyContext, LabelHints, SelectHints};
use mimir_storage::series::Labels;

use super::form::{self, parse_limit, parse_matchers_param, parse_time_param, to_hint_limit};
use super::json::{self, Escape};
use super::{
    api_success, clear_error_classification, translated_api_error, ApiError, ApiRequest, ErrorType,
};
use crate::targets_querier::{block_on, with_query_context, QuerierModule};

const TRUNCATED: &str = "results truncated due to limit";

fn lazy_ctx(tenant: &str, request: &ApiRequest) -> LazyContext {
    LazyContext {
        tenant_id: Some(tenant.to_string()),
        propagation: request.propagation.clone(),
    }
}

struct RangeParams {
    limit: usize,
    start: i64,
    end: i64,
}

fn range_params(request: &ApiRequest) -> Result<RangeParams, ApiError> {
    let form = &request.form;
    let limit =
        parse_limit(form.get("limit")).map_err(|err| ApiError::invalid_param(err, "limit"))?;
    let start = parse_time_param(form, "start", form::MIN_TIME_MS)
        .map_err(|err| ApiError::invalid_param(err, "start"))?;
    let end = parse_time_param(form, "end", form::MAX_TIME_MS)
        .map_err(|err| ApiError::invalid_param(err, "end"))?;
    Ok(RangeParams { limit, start, end })
}

fn exec(message: String) -> ApiError {
    let _ = mimir_querier::error_translate_queryable::take_last_error_classification();
    ApiError::new(ErrorType::Execution, message)
}

fn respond_strings(mut values: Vec<String>, mut warnings: Vec<String>, limit: usize) -> Response {
    if limit > 0 && values.len() > limit {
        values.truncate(limit);
        warnings.push(TRUNCATED.to_string());
    }
    api_success(
        &json::string_array(&values, Escape::Jsoniter),
        warnings,
        Vec::new(),
    )
}

/// labelNames.
pub(crate) fn handle_label_names(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
) -> Response {
    let params = match range_params(request) {
        Ok(params) => params,
        Err(err) => return err.response(),
    };
    let matcher_sets = match parse_matchers_param(&request.form.all("match[]")) {
        Ok(sets) => sets,
        Err(err) => return ApiError::bad_data(err).response(),
    };
    let hints = LabelHints {
        limit: to_hint_limit(params.limit),
        ..Default::default()
    };
    let queryable = Arc::clone(&module.queryable);
    let ctx = lazy_ctx(tenant, request);
    let result = block_on(with_query_context(async move {
        clear_error_classification();
        let querier = queryable
            .querier(params.start, params.end)
            .map_err(|e| translated_api_error(e.to_string()))?;
        let mut warnings = Vec::new();
        let names = if matcher_sets.len() > 1 {
            let mut set = BTreeSet::new();
            for matchers in &matcher_sets {
                let (values, w) = querier
                    .label_names(&ctx, Some(&hints), matchers)
                    .map_err(|e| translated_api_error(e.to_string()))?;
                warnings.extend(w.as_strings());
                set.extend(values);
            }
            set.into_iter().collect()
        } else {
            let matchers = matcher_sets.first().map(Vec::as_slice).unwrap_or(&[]);
            let (values, w) = querier
                .label_names(&ctx, Some(&hints), matchers)
                .map_err(|e| exec(e.to_string()))?;
            warnings.extend(w.as_strings());
            values
        };
        let _ = querier.close();
        Ok::<_, ApiError>((names, warnings))
    }));
    match result {
        Ok((names, warnings)) => respond_strings(names, warnings, params.limit),
        Err(err) => err.response(),
    }
}

/// labelValues.
pub(crate) fn handle_label_values(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
) -> Response {
    let mut name = request.label_name.clone();
    if name.starts_with("U__") {
        name = unescape_name(&name);
    }
    if name.is_empty() {
        return ApiError::bad_data(format!("invalid label name: {}", form::go_quote(&name)))
            .response();
    }
    let params = match range_params(request) {
        Ok(params) => params,
        Err(err) => return err.response(),
    };
    let matcher_sets = match parse_matchers_param(&request.form.all("match[]")) {
        Ok(sets) => sets,
        Err(err) => return ApiError::bad_data(err).response(),
    };
    let hints = LabelHints {
        limit: to_hint_limit(params.limit),
        ..Default::default()
    };
    let queryable = Arc::clone(&module.queryable);
    let ctx = lazy_ctx(tenant, request);
    let result = block_on(with_query_context(async move {
        clear_error_classification();
        let querier = queryable
            .querier(params.start, params.end)
            .map_err(|e| exec(e.to_string()))?;
        let mut warnings = Vec::new();
        let mut values: Vec<String> = if matcher_sets.len() > 1 {
            let mut set = BTreeSet::new();
            for matchers in &matcher_sets {
                let (values, w) = querier
                    .label_values(&ctx, &name, Some(&hints), matchers)
                    .map_err(|e| exec(e.to_string()))?;
                warnings.extend(w.as_strings());
                set.extend(values);
            }
            set.into_iter().collect()
        } else {
            let matchers = matcher_sets.first().map(Vec::as_slice).unwrap_or(&[]);
            let (values, w) = querier
                .label_values(&ctx, &name, Some(&hints), matchers)
                .map_err(|e| exec(e.to_string()))?;
            warnings.extend(w.as_strings());
            values
        };
        values.sort();
        let _ = querier.close();
        Ok::<_, ApiError>((values, warnings))
    }));
    match result {
        Ok((values, warnings)) => respond_strings(values, warnings, params.limit),
        Err(err) => err.response(),
    }
}

/// series.
pub(crate) fn handle_series(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
) -> Response {
    if request.method == axum::http::Method::DELETE {
        let mut response = super::http_error(405, "Method Not Allowed");
        response.headers_mut().insert(
            axum::http::header::ALLOW,
            axum::http::HeaderValue::from_static("GET, OPTIONS, POST"),
        );
        return response;
    }
    if let Some(err) = &request.form.error {
        return ApiError::bad_data(format!("error parsing form values: {err}")).response();
    }
    let raw_matchers = request.form.all("match[]");
    if raw_matchers.is_empty() {
        return ApiError::bad_data("no match[] parameter provided").response();
    }
    let params = match range_params(request) {
        Ok(params) => params,
        Err(err) => return err.response(),
    };
    let matcher_sets = match parse_matchers_param(&raw_matchers) {
        Ok(sets) => sets,
        Err(err) => return ApiError::invalid_param(err, "match[]").response(),
    };
    let queryable = Arc::clone(&module.queryable);
    let ctx = lazy_ctx(tenant, request);
    let limit = params.limit;
    let result = block_on(with_query_context(async move {
        clear_error_classification();
        let querier = queryable
            .querier(params.start, params.end)
            .map_err(|e| translated_api_error(e.to_string()))?;
        let hints = SelectHints {
            start: params.start,
            end: params.end,
            func: "series".to_string(),
            limit: to_hint_limit(limit),
            ..SelectHints::default()
        };
        let mut warnings = Vec::new();
        let mut collected: Vec<Labels> = Vec::new();
        let multiple = matcher_sets.len() > 1;
        for matchers in &matcher_sets {
            let mut set = querier.select(&ctx, multiple, Some(&hints), matchers);
            while set.next() {
                if let Some(series) = set.at() {
                    collected.push(series.labels());
                }
            }
            warnings.extend(set.warnings().as_strings());
            if let Some(err) = set.err() {
                let _ = querier.close();
                return Err(translated_api_error(err.to_string()));
            }
        }
        if multiple {
            collected.sort();
            collected.dedup();
        }
        let _ = querier.close();
        Ok::<_, ApiError>((collected, warnings))
    }));
    match result {
        Ok((mut series, mut warnings)) => {
            if limit > 0 && series.len() > limit {
                series.truncate(limit);
                warnings.push(TRUNCATED.to_string());
            }
            let mut out = String::from("[");
            for (idx, labels) in series.iter().enumerate() {
                if idx > 0 {
                    out.push(',');
                }
                json::write_labels(&mut out, labels, Escape::Jsoniter);
            }
            out.push(']');
            api_success(&out, warnings, Vec::new())
        }
        Err(err) => err.response(),
    }
}

/// model.UnescapeName with ValueEncodingEscaping.
pub(crate) fn unescape_name(name: &str) -> String {
    let Some(escaped) = name.strip_prefix("U__") else {
        return name.to_string();
    };
    let bytes = escaped.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(bytes.len());
    let mut i = 0;
    'top: while i < bytes.len() {
        if bytes[i] != b'_' {
            out.push(bytes[i]);
            i += 1;
            continue;
        }
        i += 1;
        if i >= bytes.len() {
            return name.to_string();
        }
        if bytes[i] == b'_' {
            out.push(b'_');
            i += 1;
            continue;
        }
        let mut value: u32 = 0;
        let mut j = 0;
        while i < bytes.len() {
            if j >= 6 {
                return name.to_string();
            }
            if bytes[i] == b'_' {
                let Some(ch) = char::from_u32(value) else {
                    return name.to_string();
                };
                let mut buf = [0u8; 4];
                out.extend_from_slice(ch.encode_utf8(&mut buf).as_bytes());
                i += 1;
                continue 'top;
            }
            let digit = match bytes[i].to_ascii_lowercase() {
                c @ b'0'..=b'9' => (c - b'0') as u32,
                c @ b'a'..=b'f' => (c - b'a' + 10) as u32,
                _ => return name.to_string(),
            };
            value = value * 16 + digit;
            i += 1;
            j += 1;
        }
        return name.to_string();
    }
    String::from_utf8_lossy(&out).into_owned()
}
