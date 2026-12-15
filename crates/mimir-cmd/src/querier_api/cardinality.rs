//! Ported from github.com/grafana/mimir/pkg/querier/cardinality_analysis_handler.go,
//! pkg/cardinality/request.go (request decoding) and pkg/distributor/http_server.go
//! (UserStatsHandler).

use std::sync::Arc;

use axum::http::HeaderValue;
use axum::response::Response;
use mimir_distributor::distributor::Distributor;
use mimir_distributor::query::{CardinalityCountMethod, QueryError, ERR_RESPONSE_TOO_LARGE};
use mimir_proto::client::compat::PromLabelMatcher;
use mimir_querier::cardinality_analysis_handler as handler;
use mimir_tsdb::matcher::LabelMatcher;

use super::form::{go_atoi, promql_parser, Form};
use super::json::{self, Escape};
use super::query::label_matcher_to_prom;
use super::tenant::single_tenant;
use super::{http_error, response, ApiRequest};
use crate::targets_querier::{query_context_with_propagation, QuerierModule};

const DEFAULT_LIMIT: i64 = 20;
const MIN_LIMIT: i64 = 0;
const RESPONSE_STREAMING_ENABLED_HEADER: &str = "X-Mimir-Stream-Grpc-Response";
const CONTENT_TYPE_ACTIVE_SERIES_FRAMED: &str = "application/vnd.mimir.active-series-framed";
const MAX_ACTIVE_SERIES_FRAME_SIZE: usize = 16 * 1024 * 1024;

/// extractSelector.
fn extract_selector(form: &Form) -> Result<Vec<LabelMatcher>, String> {
    let selectors = form.all("selector");
    if selectors.is_empty() {
        return Ok(Vec::new());
    }
    if selectors.len() > 1 {
        return Err("multiple 'selector' params are not allowed".to_string());
    }
    use mimir_promql::parse::Parser;
    let (matchers, result) = promql_parser().parse_metric_selector(&selectors[0]);
    result.map_err(|err| format!("failed to parse selector: {err}"))?;
    let mut matchers = matchers.unwrap_or_default();
    matchers.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then((a.match_type as u8).cmp(&(b.match_type as u8)))
            .then(a.value.cmp(&b.value))
    });
    Ok(matchers)
}

/// extractLimit.
fn extract_limit(form: &Form, tenant_max_limit: i64) -> Result<usize, String> {
    let limits = form.all("limit");
    if limits.is_empty() {
        return Ok(DEFAULT_LIMIT as usize);
    }
    if limits.len() > 1 {
        return Err("multiple 'limit' params are not allowed".to_string());
    }
    let limit = go_atoi(&limits[0])?;
    if limit < MIN_LIMIT {
        return Err(format!("'limit' param cannot be less than '{MIN_LIMIT}'"));
    }
    if tenant_max_limit > 0 && limit > tenant_max_limit {
        return Err(format!("'limit' param cannot be greater than '{tenant_max_limit}'"));
    }
    Ok(limit as usize)
}

/// extractLabelNames.
fn extract_label_names(form: &Form) -> Result<Vec<String>, String> {
    let mut names = form.all("label_names[]");
    if names.is_empty() {
        return Err("'label_names[]' param is required".to_string());
    }
    if let Some(invalid) = names.iter().find(|name| name.is_empty()) {
        return Err(format!("invalid 'label_names' param '{invalid}'"));
    }
    names.sort();
    Ok(names)
}

/// extractCountMethod.
fn extract_count_method(form: &Form) -> Result<CardinalityCountMethod, String> {
    let methods = form.all("count_method");
    let Some(method) = methods.first() else {
        return Ok(CardinalityCountMethod::InMemory);
    };
    match method.as_str() {
        "active" => Ok(CardinalityCountMethod::Active),
        "inmemory" => Ok(CardinalityCountMethod::InMemory),
        other => Err(format!(
            "invalid 'count_method' param '{other}'. valid options are: [active,inmemory]"
        )),
    }
}

fn prom_matchers(matchers: &[LabelMatcher]) -> Vec<PromLabelMatcher> {
    matchers.iter().map(label_matcher_to_prom).collect()
}

fn is_response_too_large(err: &QueryError) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = current {
        if e.to_string() == ERR_RESPONSE_TOO_LARGE {
            return true;
        }
        current = e.source();
    }
    false
}

/// respondFromError plus the ErrResponseTooLarge special case.
pub(super) fn distributor_error(err: QueryError, hint: &str) -> Response {
    if is_response_too_large(&err) {
        return http_error(413, &format!("{err}: {hint}"));
    }
    if let Some(http_resp) =
        mimir_common::httpgrpcutil::grpc_roundtripper::http_response_from_error(&err)
    {
        return response(
            http_resp.code as u16,
            Some("text/plain; charset=utf-8"),
            http_resp.body.to_vec(),
        );
    }
    http_error(500, &err.to_string())
}

struct Checked<'a> {
    tenant: &'a str,
    distributor: Option<&'a Arc<Distributor>>,
}

impl<'a> Checked<'a> {
    fn distributor(&self) -> Result<&'a Arc<Distributor>, Response> {
        self.distributor
            .ok_or_else(|| http_error(500, "cardinality analysis requires a distributor"))
    }
}

/// tenant.TenantID plus the CardinalityAnalysisEnabled check shared by all handlers.
fn check<'a>(module: &'a QuerierModule, tenant: &'a str) -> Result<Checked<'a>, Response> {
    let tenant = single_tenant(tenant).map_err(|err| http_error(400, &err))?;
    if !module.overrides.for_tenant(tenant).cardinality_analysis_enabled {
        return Err(http_error(
            400,
            &format!("cardinality analysis is disabled for the tenant: {tenant}"),
        ));
    }
    Ok(Checked {
        tenant,
        distributor: module.distributor.as_ref(),
    })
}

fn max_results(module: &QuerierModule, tenant: &str) -> i64 {
    module.overrides.for_tenant(tenant).cardinality_analysis_max_results
}

pub(crate) async fn handle_label_names(module: &Arc<QuerierModule>, tenant: &str, request: &ApiRequest) -> Response {
    let checked = match check(module, tenant) {
        Ok(checked) => checked,
        Err(response) => return response,
    };
    let form = &request.form;
    let decoded = (|| {
        if let Some(err) = &form.error {
            return Err(err.clone());
        }
        let matchers = extract_selector(form)?;
        let limit = extract_limit(form, max_results(module, checked.tenant))?;
        let count_method = extract_count_method(form)?;
        Ok((matchers, limit, count_method))
    })();
    let (matchers, limit, count_method) = match decoded {
        Ok(decoded) => decoded,
        Err(err) => return http_error(400, &err),
    };
    let distributor = match checked.distributor() {
        Ok(distributor) => distributor,
        Err(response) => return response,
    };
    let ctx = query_context_with_propagation(checked.tenant.to_string(), &request.propagation);
    let query = crate::targets_querier::instrumented_distributor_query_for_module(module, distributor);
    let names = match query
        .label_names_and_values(&ctx, &prom_matchers(&matchers), count_method)
        .await
    {
        Ok(names) => names,
        Err(err) => return distributor_error(err, "try narrowing the label selector"),
    };
    let result = handler::to_label_names_cardinality_response(names.items, limit);
    let mut body = format!(
        "{{\"label_values_count_total\":{},\"label_names_count\":{},\"cardinality\":[",
        result.label_values_count_total, result.label_names_count
    );
    for (idx, item) in result.cardinality.iter().enumerate() {
        if idx > 0 {
            body.push(',');
        }
        body.push_str("{\"label_name\":");
        json::write_string(&mut body, &item.label_name, Escape::Std);
        body.push_str(&format!(",\"label_values_count\":{}}}", item.label_values_count));
    }
    body.push_str("]}");
    response(200, Some("application/json"), body)
}

pub(crate) async fn handle_label_values(module: &Arc<QuerierModule>, tenant: &str, request: &ApiRequest) -> Response {
    let checked = match check(module, tenant) {
        Ok(checked) => checked,
        Err(response) => return response,
    };
    let form = &request.form;
    let decoded = (|| {
        if let Some(err) = &form.error {
            return Err(err.clone());
        }
        let label_names = extract_label_names(form)?;
        let matchers = extract_selector(form)?;
        let limit = extract_limit(form, max_results(module, checked.tenant))?;
        let count_method = extract_count_method(form)?;
        Ok((label_names, matchers, limit, count_method))
    })();
    let (label_names, matchers, limit, count_method) = match decoded {
        Ok(decoded) => decoded,
        Err(err) => return http_error(400, &err),
    };
    let distributor = match checked.distributor() {
        Ok(distributor) => distributor,
        Err(response) => return response,
    };
    struct PinnedLabelNamesLimit {
        inner: Arc<dyn mimir_distributor::query::QueryLimits>,
        limit: usize,
    }
    impl mimir_distributor::query::QueryLimits for PinnedLabelNamesLimit {
        fn ingestion_tenant_shard_size(&self, user_id: &str) -> usize {
            self.inner.ingestion_tenant_shard_size(user_id)
        }
        fn ingestion_partitions_tenant_shard_size(&self, user_id: &str) -> usize {
            self.inner.ingestion_partitions_tenant_shard_size(user_id)
        }
        fn query_ingesters_within(&self, user_id: &str) -> std::time::Duration {
            self.inner.query_ingesters_within(user_id)
        }
        fn label_names_and_values_results_max_size_bytes(&self, user_id: &str) -> usize {
            self.inner.label_names_and_values_results_max_size_bytes(user_id)
        }
        fn label_values_max_cardinality_label_names_per_request(&self, _user_id: &str) -> usize {
            self.limit
        }
        fn active_series_results_max_size_bytes(&self, user_id: &str) -> usize {
            self.inner.active_series_results_max_size_bytes(user_id)
        }
    }
    let ctx = query_context_with_propagation(checked.tenant.to_string(), &request.propagation);
    let mut query =
        crate::targets_querier::instrumented_distributor_query_for_module(module, distributor);
    let max_label_names = query
        .limits
        .label_values_max_cardinality_label_names_per_request(&ctx.user_id);
    if label_names.len() > max_label_names {
        let msg = format!(
            "label values cardinality request label names limit (limit: {max_label_names} actual: {}) exceeded",
            label_names.len()
        );
        let status = mimir_proto::grpcutilpb::status_with_http_response(
            &mimir_proto::httpgrpcpb::HttpResponse {
                code: 400,
                headers: Vec::new(),
                body: msg.clone().into_bytes().into(),
            },
            msg,
        );
        return distributor_error(QueryError::from(status), "try narrowing the label selector");
    }
    query.limits = Arc::new(PinnedLabelNamesLimit {
        inner: query.limits,
        limit: max_label_names,
    });
    let (series_count_total, cardinality) = match query
        .label_values_cardinality(&ctx, &label_names, &prom_matchers(&matchers), count_method)
        .await
    {
        Ok(response) => response,
        Err(err) => return distributor_error(err, "try narrowing the label selector"),
    };
    let result = handler::to_label_values_cardinality_response(series_count_total, cardinality.items, limit);
    let mut body = format!("{{\"series_count_total\":{},\"labels\":[", result.series_count_total);
    for (idx, label) in result.labels.iter().enumerate() {
        if idx > 0 {
            body.push(',');
        }
        body.push_str("{\"label_name\":");
        json::write_string(&mut body, &label.label_name, Escape::Std);
        body.push_str(&format!(
            ",\"label_values_count\":{},\"series_count\":{},\"cardinality\":[",
            label.label_values_count, label.series_count
        ));
        for (i, value) in label.cardinality.iter().enumerate() {
            if i > 0 {
                body.push(',');
            }
            body.push_str("{\"label_value\":");
            json::write_string(&mut body, &value.label_value, Escape::Std);
            body.push_str(&format!(",\"series_count\":{}}}", value.series_count));
        }
        body.push_str("]}");
    }
    body.push_str("]}");
    response(200, Some("application/json"), body)
}

/// DecodeActiveSeriesRequest.
fn decode_active_series_request(form: &Form) -> Result<Vec<LabelMatcher>, String> {
    if let Some(err) = &form.error {
        return Err(err.clone());
    }
    if !form.has("selector") {
        return Err("missing 'selector' parameter".to_string());
    }
    extract_selector(form)
}

/// activeSeriesRequestAcceptsFramed (goautoneg clauses with q > 0).
fn accepts_framed(request: &ApiRequest) -> bool {
    let accept = request
        .headers
        .get_all(axum::http::header::ACCEPT)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .collect::<Vec<_>>()
        .join(",");
    accept.split(',').any(|clause| {
        let mut parts = clause.split(';');
        let media = parts.next().unwrap_or("").trim();
        let mut q = 1.0_f64;
        for param in parts {
            if let Some((key, value)) = param.split_once('=') {
                if key.trim() == "q" {
                    q = value.trim().parse().unwrap_or(0.0);
                }
            }
        }
        q > 0.0 && media == CONTENT_TYPE_ACTIVE_SERIES_FRAMED
    })
}

fn streaming_response(content_type: &str, body: Vec<u8>, content_length: bool) -> Response {
    let len = body.len();
    let mut resp = response(200, Some(content_type), body);
    if content_length {
        if let Ok(value) = HeaderValue::from_str(&len.to_string()) {
            resp.headers_mut().insert(axum::http::header::CONTENT_LENGTH, value);
        }
    }
    resp.headers_mut().insert(
        RESPONSE_STREAMING_ENABLED_HEADER,
        HeaderValue::from_static("true"),
    );
    resp
}

pub(crate) async fn handle_active_series(module: &Arc<QuerierModule>, tenant: &str, request: &ApiRequest) -> Response {
    let checked = match check(module, tenant) {
        Ok(checked) => checked,
        Err(response) => return response,
    };
    let matchers = match decode_active_series_request(&request.form) {
        Ok(matchers) => matchers,
        Err(err) => return http_error(400, &err),
    };
    let distributor = match checked.distributor() {
        Ok(distributor) => distributor,
        Err(response) => return response,
    };
    let ctx = query_context_with_propagation(checked.tenant.to_string(), &request.propagation);
    let query = crate::targets_querier::instrumented_distributor_query_for_module(module, distributor);
    let series = match query.active_series(&ctx, &prom_matchers(&matchers)).await {
        Ok(series) => series,
        Err(err) => return distributor_error(err, "try increasing the requested shard count"),
    };
    if accepts_framed(request) {
        let mut body = Vec::new();
        let mut frame = String::with_capacity(256);
        for labels in &series {
            frame.clear();
            json::write_prom_labels(&mut frame, labels, Escape::Std);
            if frame.len() > MAX_ACTIVE_SERIES_FRAME_SIZE {
                if body.is_empty() {
                    return http_error(
                        413,
                        &format!(
                            "active series frame size {} exceeds maximum {MAX_ACTIVE_SERIES_FRAME_SIZE}",
                            frame.len()
                        ),
                    );
                }
                break;
            }
            let mut len = frame.len() as u64;
            while len >= 0x80 {
                body.push((len as u8) | 0x80);
                len >>= 7;
            }
            body.push(len as u8);
            body.extend_from_slice(frame.as_bytes());
        }
        return streaming_response(CONTENT_TYPE_ACTIVE_SERIES_FRAMED, body, false);
    }
    let mut body = String::with_capacity(series.len() * 128 + 16);
    body.push_str("{\"data\":[");
    for (idx, labels) in series.iter().enumerate() {
        if idx > 0 {
            body.push(',');
        }
        json::write_prom_labels(&mut body, labels, Escape::Jsoniter);
    }
    body.push_str("]}");
    streaming_response("application/json", body.into_bytes(), true)
}

pub(crate) async fn handle_active_native_histogram_metrics(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
) -> Response {
    let checked = match check(module, tenant) {
        Ok(checked) => checked,
        Err(response) => return response,
    };
    let matchers = match decode_active_series_request(&request.form) {
        Ok(matchers) => matchers,
        Err(err) => return http_error(400, &err),
    };
    let distributor = match checked.distributor() {
        Ok(distributor) => distributor,
        Err(response) => return response,
    };
    let ctx = query_context_with_propagation(checked.tenant.to_string(), &request.propagation);
    let query = crate::targets_querier::instrumented_distributor_query_for_module(module, distributor);
    let result = match query
        .active_native_histogram_metrics(&ctx, &prom_matchers(&matchers))
        .await
    {
        Ok(result) => result,
        Err(err) => return distributor_error(err, "try increasing the requested shard count"),
    };
    let mut body = String::from("{\"data\":[");
    for (idx, metric) in result.data.iter().enumerate() {
        if idx > 0 {
            body.push(',');
        }
        let avg = match json::std_float(metric.avg_bucket_count) {
            Ok(avg) => avg,
            Err(err) => return http_error(500, &err),
        };
        body.push_str("{\"metric\":");
        json::write_string(&mut body, &metric.metric, Escape::Jsoniter);
        body.push_str(&format!(
            ",\"series_count\":{},\"bucket_count\":{},\"avg_bucket_count\":{avg},\"min_bucket_count\":{},\"max_bucket_count\":{}}}",
            metric.series_count, metric.bucket_count, metric.min_bucket_count, metric.max_bucket_count
        ));
    }
    body.push(']');
    if !result.status.is_empty() {
        body.push_str(",\"status\":");
        json::write_string(&mut body, &result.status, Escape::Jsoniter);
    }
    if !result.error.is_empty() {
        body.push_str(",\"error\":");
        json::write_string(&mut body, &result.error, Escape::Jsoniter);
    }
    body.push('}');
    streaming_response("application/json", body.into_bytes(), true)
}

/// Distributor.UserStatsHandler.
pub(crate) async fn handle_user_stats(module: &Arc<QuerierModule>, tenant: &str, request: &ApiRequest) -> Response {
    let Some(distributor) = module.distributor.as_ref() else {
        return http_error(500, "user stats require a distributor");
    };
    let tenant = match single_tenant(tenant) {
        Ok(tenant) => tenant,
        Err(err) => return http_error(500, &err),
    };
    let ctx = query_context_with_propagation(tenant.to_string(), &request.propagation);
    let query = crate::targets_querier::instrumented_distributor_query_for_module(module, distributor);
    match query.user_stats(&ctx, CardinalityCountMethod::InMemory).await {
        Ok(stats) => {
            let floats = [
                json::std_float(stats.ingestion_rate),
                json::std_float(stats.api_ingestion_rate),
                json::std_float(stats.rule_ingestion_rate),
            ];
            let [Ok(ingestion), Ok(api), Ok(rule)] = floats else {
                return http_error(500, "json: unsupported value");
            };
            response(
                200,
                Some("application/json"),
                format!(
                    "{{\"ingestionRate\":{ingestion},\"numSeries\":{},\"APIIngestionRate\":{api},\"RuleIngestionRate\":{rule}}}",
                    stats.num_series
                ),
            )
        }
        Err(err) => http_error(500, &err.to_string()),
    }
}
