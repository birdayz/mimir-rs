//! Ported from github.com/prometheus/prometheus/web/api/v1/api.go (query, queryRange,
//! queryExemplars, formatQuery, extractQueryOpts, queryTimeout, queryConstructionError,
//! returnAPIError, truncateResults).

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::targets_querier::query_context_with_propagation;
use axum::response::Response;
use mimir_promql::ast::extract_selectors;
use mimir_promql::engine as classic;
use mimir_promql::parse::Parser;
use mimir_proto::client::compat::{PromLabelMatcher, PromMatchType};
use mimir_streamingpromql::operators::selectors::Storage;
use mimir_tsdb::matcher::LabelMatcher;

use super::form::{self, go_parse_bool, parse_duration, parse_limit, parse_time, parse_time_param};
use super::json::{self, Escape};
use super::{
    api_success, clear_error_classification, message_api_error, translated_api_error, ApiError,
    ApiRequest, ErrorType,
};
use crate::protobuf_codec;
use crate::targets_querier::{
    block_on, with_query_context, ClassicQueryable, QuerierModule, StreamingStorage,
};
use mimir_proto::cortexpb;

const TRUNCATED: &str = "results truncated due to limit";
const QUERY_TIMED_OUT_CAUSE: &str = "query timed out";

struct QueryOptions {
    lookback_delta_ns: i64,
    use_start_timestamps: Option<bool>,
    per_step_stats: bool,
}

/// extractQueryOpts.
fn extract_query_opts(request: &ApiRequest) -> Result<QueryOptions, ApiError> {
    let mut lookback_delta_ns = 0;
    let raw = request.form.get("lookback_delta");
    if !raw.is_empty() {
        lookback_delta_ns = parse_duration(raw).map_err(|err| {
            ApiError::bad_data(format!("error parsing lookback delta duration: {err}"))
        })?;
    }
    let mut use_start_timestamps = None;
    if let Some(value) = request
        .headers
        .get("X-Prometheus-Use-Start-Timestamps")
        .map(|v| String::from_utf8_lossy(v.as_bytes()).into_owned())
        .filter(|v| !v.is_empty())
    {
        let parsed = go_parse_bool(&value).map_err(|err| {
            ApiError::bad_data(format!(
                "error parsing X-Prometheus-Use-Start-Timestamps header: {err}"
            ))
        })?;
        use_start_timestamps = Some(parsed);
    }
    Ok(QueryOptions {
        lookback_delta_ns,
        use_start_timestamps,
        per_step_stats: request.form.get("stats") == "all",
    })
}

/// queryTimeout.
fn query_timeout(request: &ApiRequest) -> Result<i64, ApiError> {
    let raw = request.form.get("timeout");
    if raw.is_empty() {
        return Ok(0);
    }
    let timeout = parse_duration(raw).map_err(|err| ApiError::invalid_param(err, "timeout"))?;
    if timeout <= 0 {
        return Err(ApiError::bad_data(format!(
            "invalid parameter \"timeout\": timeout must be positive, got {}",
            form::go_duration_string(timeout)
        )));
    }
    Ok(timeout)
}

/// The earliest of the `timeout` parameter (nanoseconds) and `querier.timeout`; a zero
/// `querier.timeout` disables that bound.
fn effective_timeout(param_nanos: Option<i64>, configured: Duration) -> Option<Duration> {
    let param = param_nanos.map(|nanos| Duration::from_nanos(nanos as u64));
    let configured = (!configured.is_zero()).then_some(configured);
    match (param, configured) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// The error of a query whose request context was cancelled: by its timeout or otherwise.
pub(crate) fn cancelled_error(cancel: &mimir_querier::block_streaming::StreamContext) -> ApiError {
    if matches!(
        cancel.cause().as_deref(),
        Some(QUERY_TIMED_OUT_CAUSE) | Some(mimir_querier::block_streaming::DEADLINE_EXCEEDED)
    ) {
        return ApiError::new(ErrorType::Timeout, "query timed out in query execution");
    }
    ApiError::new(ErrorType::Canceled, "query was canceled in query execution")
}

/// Go direct Querier HTTP timeout mapping:
/// - `query_engine: "mimir"`: MQE cancels storage context with `context.DeadlineExceeded`,
///   which `errorTranslateQueryable` wraps as `promql.ErrStorage` -> HTTP 500 `errorType: "internal"`
///   (`"context deadline exceeded"`).
/// - `query_engine: "prometheus"`: classic engine returns `promql.ErrQueryTimeout` -> HTTP 503
///   `errorType: "timeout"` (`"query timed out in query execution"`).
fn cancelled_error_for_engine(
    cancel: &mimir_querier::block_streaming::StreamContext,
    engine: &str,
) -> ApiError {
    if matches!(
        cancel.cause().as_deref(),
        Some(QUERY_TIMED_OUT_CAUSE) | Some(mimir_querier::block_streaming::DEADLINE_EXCEEDED)
    ) {
        return timeout_error_for_engine(engine);
    }
    ApiError::new(ErrorType::Canceled, "query was canceled in query execution")
}

fn timeout_error_for_engine(engine: &str) -> ApiError {
    if engine == "prometheus" {
        ApiError::new(ErrorType::Timeout, "query timed out in query execution")
    } else {
        ApiError::new(ErrorType::Internal, "context deadline exceeded")
    }
}

/// Raises an engine's cancel flag once the request's context is cancelled, so the engine stops
/// evaluating instead of running on after its caller gave up.
struct CancelWatch(Option<tokio::task::JoinHandle<()>>);

impl CancelWatch {
    fn new(
        cancel: Option<mimir_querier::block_streaming::StreamContext>,
        flag: Arc<AtomicBool>,
    ) -> Self {
        let Some(cancel) = cancel else {
            return Self(None);
        };
        if cancel.is_cancelled() {
            flag.store(true, Ordering::Release);
            return Self(None);
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return Self(None);
        };
        Self(Some(runtime.spawn(async move {
            cancel.cancelled().await;
            flag.store(true, Ordering::Release);
        })))
    }
}

impl Drop for CancelWatch {
    fn drop(&mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
        }
    }
}

/// queryConstructionError.
fn construction_error(message: String, timeout: bool, canceled: bool) -> ApiError {
    if timeout {
        return ApiError::new(ErrorType::Timeout, message);
    }
    if canceled {
        return ApiError::new(ErrorType::Canceled, message);
    }
    ApiError::invalid_param(message, "query")
}

/// returnAPIError for classic engine errors.
fn classic_exec_error(err: &classic::engine::EngineError) -> ApiError {
    use classic::engine::EngineError as E;
    let message = err.to_string();
    match err {
        E::QueryCanceled => ApiError::new(ErrorType::Canceled, message),
        E::QueryTimeout => ApiError::new(ErrorType::Timeout, message),
        E::TooManySeries | E::TooManySamplesRead => ApiError::new(ErrorType::CostLimit, message),
        E::Storage(_) => translated_api_error(message),
        _ => {
            let _ = mimir_querier::error_translate_queryable::take_last_error_classification();
            message_api_error(message)
        }
    }
}

struct Evaluated {
    result_type: &'static str,
    result: EncodedValue,
    take: usize,
    protobuf: Option<protobuf_codec::PromqlResult>,
    warnings: Vec<String>,
    infos: Vec<String>,
}

/// Evaluates the query on the blocking pool so cancellation and the `timeout` parameter are
/// observed while it runs; either one cancels `cancel`, which aborts the query's ingester and
/// store-gateway streams.
pub(crate) async fn handle_query(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: Arc<ApiRequest>,
    range: bool,
    cancel: &mimir_querier::block_streaming::StreamContext,
) -> Response {
    // An invalid `timeout` is reported by `evaluate` in Prometheus' parameter order.
    let timeout = effective_timeout(
        query_timeout(&request).ok().filter(|timeout| *timeout > 0),
        module.query_timeout,
    );
    if let Some(timeout) = timeout {
        cancel.set_deadline(mimir_querier::block_streaming::now_instant() + timeout);
    }
    let engine_name = module.engine.clone();
    let forced_classic =
        module.fallback && force_fallback_from_headers(&request.headers).unwrap_or(false);
    let used_classic = Arc::new(AtomicBool::new(
        module.engine == "prometheus" || forced_classic,
    ));
    let used_classic_worker = Arc::clone(&used_classic);
    let module = Arc::clone(module);
    let tenant = tenant.to_string();
    let stream_ctx = cancel.clone();
    let trace_ctx = mimir_common::tracing::current_propagation_context();
    let work = tokio::task::spawn_blocking(move || {
        let run = || {
            // A query that was cancelled while it waited for a blocking-pool thread must not start.
            if stream_ctx.is_cancelled() {
                let effective = if used_classic_worker.load(Ordering::Acquire) {
                    "prometheus"
                } else {
                    module.engine.as_str()
                };
                return cancelled_error_for_engine(&stream_ctx, effective).response();
            }
            handle_query_blocking_with_engine_tracker(
                &module,
                &tenant,
                &request,
                range,
                &used_classic_worker,
            )
        };
        mimir_common::tracing::with_sync_trace_context(trace_ctx.unwrap_or_default(), run)
    });
    let joined = match timeout {
        Some(timeout) => match tokio::time::timeout(timeout, work).await {
            Ok(joined) => joined,
            Err(_) => {
                cancel.cancel_with(QUERY_TIMED_OUT_CAUSE);
                let effective = if used_classic.load(Ordering::Acquire) {
                    "prometheus"
                } else {
                    engine_name.as_str()
                };
                return timeout_error_for_engine(effective).response();
            }
        },
        None => work.await,
    };
    match joined {
        Ok(response) => response,
        Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
        Err(_) => {
            ApiError::new(ErrorType::Canceled, "query was canceled in query execution").response()
        }
    }
}

#[cfg(test)]
pub(crate) fn handle_query_blocking_for_test(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
    range: bool,
) -> Response {
    let used_classic = AtomicBool::new(module.engine == "prometheus");
    handle_query_blocking_with_engine_tracker(module, tenant, request, range, &used_classic)
}

fn handle_query_blocking_with_engine_tracker(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
    range: bool,
    used_classic: &AtomicBool,
) -> Response {
    let protobuf = negotiates_protobuf(request);
    match evaluate(module, tenant, request, range, protobuf, used_classic) {
        Ok(Evaluated {
            protobuf: Some(result),
            warnings,
            infos,
            ..
        }) => protobuf_success(result, warnings, infos),
        Ok(evaluated) => {
            let warnings = json::cap_annotations(evaluated.warnings, 10, "warning");
            let infos = json::cap_annotations(evaluated.infos, 10, "info");
            let body = evaluated.result.write_data(
                evaluated.result_type,
                evaluated.take,
                &warnings,
                &infos,
            );
            super::json_response(200, body)
        }
        Err(err) => err.response(),
    }
}

/// Prometheus API negotiateCodec over the JSON codec (first) and Mimir's protobuf codec.
fn negotiates_protobuf(request: &ApiRequest) -> bool {
    let accept = request
        .headers
        .get(axum::http::header::ACCEPT)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    for (typ, sub_type) in parse_accept(accept) {
        let satisfies = |t: &str, s: &str| {
            (typ == "*" && sub_type == "*") || (typ == t && (sub_type == "*" || sub_type == s))
        };
        if satisfies("application", "json") {
            return false;
        }
        if satisfies(
            protobuf_codec::QUERY_RESPONSE_MIME_TYPE_TYPE,
            protobuf_codec::QUERY_RESPONSE_MIME_TYPE_SUBTYPE,
        ) {
            return true;
        }
    }
    false
}

/// goautoneg ParseAccept (type/subtype in preference order).
fn parse_accept(header: &str) -> Vec<(String, String)> {
    struct Clause {
        typ: String,
        sub_type: String,
        q: f64,
        params: usize,
    }
    let split = |s: &str, sep: char| -> (String, String) {
        match s.find(sep) {
            Some(i) => (s[..i].to_string(), s[i + 1..].to_string()),
            None => (s.to_string(), String::new()),
        }
    };
    let mut clauses = Vec::new();
    let mut remaining = header.to_string();
    while !remaining.is_empty() {
        let (part, rest) = split(&remaining, ',');
        remaining = rest;
        let part = part.trim_matches(' ');
        let (media, mut params) = split(part, ';');
        let (typ, sub_rest) = split(&media, '/');
        let typ = typ.trim_matches(' ').to_string();
        let sub_type = if sub_rest.is_empty() {
            if typ != "*" {
                continue;
            }
            "*".to_string()
        } else {
            let (sub, extra) = split(&sub_rest, '/');
            if !extra.is_empty() {
                continue;
            }
            sub.trim_matches(' ').to_string()
        };
        let mut clause = Clause {
            typ,
            sub_type,
            q: 1.0,
            params: 0,
        };
        while !params.is_empty() {
            let (param, rest) = split(&params, ';');
            params = rest;
            let (key, value_rest) = split(&param, '=');
            if value_rest.is_empty() {
                continue;
            }
            let (value, extra) = split(&value_rest, '=');
            if !extra.is_empty() {
                continue;
            }
            if key.trim_matches(' ') == "q" {
                clause.q = value.parse::<f32>().map(f64::from).unwrap_or(0.0);
            } else {
                clause.params += 1;
            }
        }
        clauses.push(clause);
    }
    let less = |a: &Clause, b: &Clause| {
        a.q > b.q
            || (a.typ != "*" && b.typ == "*")
            || (a.sub_type != "*" && b.sub_type == "*")
            || a.params > b.params
    };
    for i in 1..clauses.len() {
        let mut j = i;
        while j > 0 && less(&clauses[j], &clauses[j - 1]) {
            clauses.swap(j, j - 1);
            j -= 1;
        }
    }
    clauses.into_iter().map(|c| (c.typ, c.sub_type)).collect()
}

fn protobuf_success(
    result: protobuf_codec::PromqlResult,
    warnings: Vec<String>,
    infos: Vec<String>,
) -> Response {
    let resp = protobuf_codec::V1Response {
        status: "success".to_string(),
        error_type: String::new(),
        error: String::new(),
        warnings: json::cap_annotations(warnings, 10, "warning"),
        infos: json::cap_annotations(infos, 10, "info"),
        data: Some(protobuf_codec::ResponseData::QueryData(
            protobuf_codec::QueryData { result },
        )),
    };
    match protobuf_codec::ProtobufCodec.encode(&resp) {
        Ok(body) => super::response(200, Some(cortexpb::QUERY_RESPONSE_MIME_TYPE), body),
        Err(err) => ApiError::new(ErrorType::Internal, err).response(),
    }
}

fn pb_labels(labels: &mimir_tsdb::labels::Labels) -> Vec<protobuf_codec::Label> {
    let mut out = Vec::new();
    labels.range(|name, value| {
        out.push(protobuf_codec::Label {
            name: name.to_string(),
            value: value.to_string(),
        })
    });
    out
}

fn pb_histogram(h: &mimir_tsdb::chunkenc::FloatHistogram) -> protobuf_codec::FloatHistogram {
    use mimir_tsdb::chunkenc::CounterResetHint as Hint;
    let spans = |spans: &[mimir_tsdb::chunkenc::HistogramSpan]| {
        spans
            .iter()
            .map(|s| protobuf_codec::HistSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect()
    };
    protobuf_codec::FloatHistogram {
        counter_reset_hint: match h.counter_reset_hint {
            Hint::UnknownCounterReset => protobuf_codec::CounterResetHint::Unknown,
            Hint::CounterReset => protobuf_codec::CounterResetHint::Reset,
            Hint::NotCounterReset => protobuf_codec::CounterResetHint::NotReset,
            Hint::GaugeType => protobuf_codec::CounterResetHint::Gauge,
        },
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: spans(&h.positive_spans),
        negative_spans: spans(&h.negative_spans),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

fn pb_len(result: &protobuf_codec::PromqlResult) -> usize {
    match result {
        protobuf_codec::PromqlResult::Vector(v) => v.len(),
        protobuf_codec::PromqlResult::Matrix(m) => m.len(),
        _ => 0,
    }
}

fn pb_truncate(result: &mut protobuf_codec::PromqlResult, limit: usize) {
    match result {
        protobuf_codec::PromqlResult::Vector(v) => v.truncate(limit),
        protobuf_codec::PromqlResult::Matrix(m) => m.truncate(limit),
        _ => {}
    }
}

fn classic_protobuf(value: classic::value::Value) -> protobuf_codec::PromqlResult {
    use protobuf_codec::{FPoint, HPoint, PromqlResult, Sample, Series};
    match value {
        classic::value::Value::Matrix(series) => PromqlResult::Matrix(
            series
                .iter()
                .map(|s| Series {
                    metric: pb_labels(&s.metric),
                    floats: s.floats.iter().map(|p| FPoint { t: p.t, f: p.f }).collect(),
                    histograms: s
                        .histograms
                        .iter()
                        .map(|p| HPoint {
                            t: p.t,
                            h: pb_histogram(&p.h),
                        })
                        .collect(),
                })
                .collect(),
        ),
        classic::value::Value::Vector(samples) => PromqlResult::Vector(
            samples
                .iter()
                .map(|s| Sample {
                    metric: pb_labels(&s.metric),
                    t: s.t,
                    f: s.f,
                    h: s.h.as_ref().map(pb_histogram),
                })
                .collect(),
        ),
        classic::value::Value::Scalar(s) => PromqlResult::Scalar { t: s.t, v: s.v },
        classic::value::Value::String(s) => PromqlResult::String {
            t: s.t,
            v: s.v.clone(),
        },
    }
}

fn streaming_protobuf(value: mimir_streamingpromql::Value) -> protobuf_codec::PromqlResult {
    use protobuf_codec::{FPoint, HPoint, PromqlResult, Sample, Series};
    let empty = mimir_tsdb::chunkenc::FloatHistogram::default();
    match value {
        mimir_streamingpromql::Value::Matrix(series) => PromqlResult::Matrix(
            series
                .iter()
                .map(|s| Series {
                    metric: pb_labels(&s.metric),
                    floats: s.floats.iter().map(|p| FPoint { t: p.t, f: p.f }).collect(),
                    histograms: s
                        .histograms
                        .iter()
                        .map(|p| HPoint {
                            t: p.t,
                            h: pb_histogram(p.h.as_deref().unwrap_or(&empty)),
                        })
                        .collect(),
                })
                .collect(),
        ),
        mimir_streamingpromql::Value::Vector(samples) => PromqlResult::Vector(
            samples
                .iter()
                .map(|s| Sample {
                    metric: pb_labels(&s.metric),
                    t: s.t,
                    f: s.f,
                    h: s.h.as_deref().map(pb_histogram),
                })
                .collect(),
        ),
        mimir_streamingpromql::Value::Scalar(s) => PromqlResult::Scalar { t: s.t, v: s.v },
        mimir_streamingpromql::Value::String(s) => PromqlResult::String {
            t: s.t,
            v: s.v.clone(),
        },
    }
}

type EvalOutcome = (
    &'static str,
    EncodedValue,
    Option<protobuf_codec::PromqlResult>,
    Vec<String>,
    Vec<String>,
);

/// Label value used for `cortex_mimir_query_engine_unsupported_queries_total` when a
/// `NotSupportedError` carries a reason outside the engine's known static reasons.
const UNKNOWN_UNSUPPORTED_REASON: &str = "unsupported";

/// Go `errors.As(err, &NotSupportedError{})`: the error must be the streaming engine's
/// `NotSupportedError`, which renders as `not supported by streaming engine: <reason>`. Anything
/// else is not a fallback trigger. Returns the bounded metric reason.
pub(crate) fn not_supported_reason(err: &str) -> Option<String> {
    let prefix = mimir_streamingpromql::compat::NOT_SUPPORTED_BY_STREAMING_ENGINE;
    let rest = err.strip_prefix(prefix)?;
    let reason = match rest.strip_prefix(": ") {
        Some(reason) => reason.trim(),
        None if rest.is_empty() => "",
        None => return None,
    };
    Some(bounded_unsupported_reason(reason).to_string())
}

/// Maps a reason to a compile-time constant label, so the metric cardinality is bounded by this
/// table no matter what text the reason carries.
fn bounded_unsupported_reason(reason: &str) -> &'static str {
    const STATIC: &[&str] = &[
        mimir_streamingpromql::compat::FALLBACK_FORCED_BY_HTTP_HEADER,
        "'fill' modifier with many-to-one/one-to-many matching (group_left/group_right)",
        "'fill' modifier with __name__ in the 'on' clause",
    ];
    macro_rules! agg_labels {
        ($($op:literal),*) => {
            [$(($op, concat!("aggregation operation with '", $op, "'"))),*]
        };
    }
    const AGG_LABELS: [(&str, &str); 14] = agg_labels!(
        "topk",
        "bottomk",
        "count_values",
        "quantile",
        "limitk",
        "limit_ratio",
        "stddev",
        "stdvar",
        "sum",
        "min",
        "max",
        "avg",
        "group",
        "count"
    );
    if let Some(known) = STATIC.iter().find(|s| **s == reason) {
        return known;
    }
    if let Some(op) = reason
        .strip_prefix("aggregation operation with '")
        .and_then(|r| r.strip_suffix('\''))
    {
        return AGG_LABELS
            .iter()
            .find(|(name, _)| *name == op)
            .map_or("unsupported aggregation", |(_, label)| label);
    }
    if reason.starts_with("unknown aggregation operation: ") {
        return "unsupported aggregation";
    }
    if reason.starts_with("binary expression with '")
        || reason.starts_with("binary expression with many-to-many matching for '")
        || reason.starts_with("unknown binary operation: ")
        || (reason.starts_with('\'') && reason.ends_with("' binary expression"))
    {
        return "unsupported binary expression";
    }
    if reason.starts_with("unary expression with '")
        || reason.starts_with("unknown unary operation: ")
    {
        return "unsupported unary expression";
    }
    if reason.starts_with("query plan version ") {
        return "unsupported query plan version";
    }
    if reason.starts_with('\'') && reason.ends_with("' function") {
        return "unsupported function";
    }
    UNKNOWN_UNSUPPORTED_REASON
}

fn force_fallback_from_headers(headers: &axum::http::HeaderMap) -> Result<bool, ApiError> {
    let Some(raw) = headers.get(mimir_streamingpromql::compat::FORCE_FALLBACK_HEADER_NAME) else {
        return Ok(false);
    };
    let value = raw.to_str().unwrap_or_default();
    if value == "true" {
        Ok(true)
    } else {
        Err(ApiError::bad_data(format!(
            "invalid value '{value}' for '{}' header, must be exactly 'true' or not set",
            mimir_streamingpromql::compat::FORCE_FALLBACK_HEADER_NAME
        )))
    }
}

pub(crate) fn record_unsupported_query(engine: &mimir_streamingpromql::Engine, reason: &str) {
    if let Some(counter) = &engine.metrics().unsupported_queries {
        counter
            .with_label_values(&[bounded_unsupported_reason(reason)])
            .inc();
    }
}

fn record_fallback(module: &QuerierModule, reason: &str) {
    record_unsupported_query(&module.streaming_engine, reason);
}

#[allow(clippy::too_many_arguments)]
fn evaluate_classic(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
    range: bool,
    start: i64,
    end: i64,
    step_ms: i64,
    opts: &QueryOptions,
    query: &str,
    protobuf: bool,
    used_classic: &AtomicBool,
) -> Result<EvalOutcome, ApiError> {
    used_classic.store(true, Ordering::Release);
    let queryable: Arc<dyn classic::storage::Queryable> = Arc::new(ClassicQueryable {
        inner: Arc::clone(&module.queryable),
        tenant_id: tenant.to_string(),
        propagation: request.propagation.clone(),
    });
    let classic_opts = classic::engine::QueryOpts {
        enable_per_step_stats: opts.per_step_stats,
        lookback_delta: Duration::from_nanos(opts.lookback_delta_ns.max(0) as u64),
        use_start_timestamps: opts.use_start_timestamps,
        ..classic::engine::QueryOpts::default()
    };
    let built = if range {
        module.classic_engine.new_range_query(
            queryable,
            Some(classic_opts),
            query,
            start,
            end,
            step_ms,
        )
    } else {
        module
            .classic_engine
            .new_instant_query(queryable, Some(classic_opts), query, start)
    };
    let q = built.map_err(|err| {
        use classic::engine::EngineError as E;
        construction_error(
            err.to_string(),
            matches!(err, E::QueryTimeout),
            matches!(err, E::QueryCanceled),
        )
    })?;
    let _watch = CancelWatch::new(
        mimir_querier::query_context::query_cancellation(&request.propagation),
        q.cancel_token(),
    );
    let (mut res, q) = block_on(with_query_context(
        mimir_querier::query_context::run_blocking(move || (q.exec(), q)),
    ));
    mimir_querier::stats_renderer::stats_renderer(
        &mimir_querier::stats::StatsContext::from_option(
            mimir_querier::query_context::query_stats(&request.propagation),
        ),
        Some(&q.stats()),
    );
    q.close();
    if let Some(err) = res.error.as_ref() {
        if let Some(cancel) = mimir_querier::query_context::query_cancellation(&request.propagation)
        {
            if cancel.is_cancelled() {
                clear_error_classification();
                return Err(cancelled_error(&cancel));
            }
        }
        return Err(classic_exec_error(err));
    }
    let (warnings, infos) = res.warnings.as_strings(query, 0, 0);
    let value = res
        .value
        .take()
        .ok_or_else(|| ApiError::new(ErrorType::Execution, "query returned no result"))?;
    if protobuf {
        let result_type = value.value_type().as_str();
        let pb = classic_protobuf(value);
        Ok((
            result_type,
            EncodedValue::empty(),
            Some(pb),
            warnings,
            infos,
        ))
    } else {
        let (result_type, result) = classic_value(value)?;
        Ok((result_type, result, None, warnings, infos))
    }
}

#[allow(clippy::too_many_arguments)]
fn evaluate_streaming_with_fallback(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
    range: bool,
    start: i64,
    end: i64,
    step_ms: i64,
    opts: &QueryOptions,
    query: &str,
    protobuf: bool,
    used_classic: &AtomicBool,
) -> Result<EvalOutcome, ApiError> {
    if module.fallback && force_fallback_from_headers(&request.headers)? {
        record_fallback(
            module,
            mimir_streamingpromql::compat::FALLBACK_FORCED_BY_HTTP_HEADER,
        );
        return evaluate_classic(
            module,
            tenant,
            request,
            range,
            start,
            end,
            step_ms,
            opts,
            query,
            protobuf,
            used_classic,
        );
    }
    let storage: Arc<dyn Storage> = Arc::new(StreamingStorage {
        inner: Arc::clone(&module.queryable),
        tenant_id: tenant.to_string(),
        propagation: request.propagation.clone(),
    });
    let mimir_opts = mimir_streamingpromql::types::MimirQueryOpts::new(
        opts.per_step_stats,
        opts.lookback_delta_ns / 1_000_000,
        opts.use_start_timestamps,
        Vec::new(),
    );
    let tenant_context = Arc::new(mimir_querier::query_context::TenantQueryContext::new(
        tenant,
        &request.propagation,
        mimir_querier::query_context::query_stats(&request.propagation),
    ));
    let query_context: mimir_streamingpromql::planning::QueryContext = tenant_context.clone();
    let built = if range {
        module.streaming_engine.new_range_query_with_context_typed(
            storage,
            query,
            start,
            end,
            step_ms,
            Some(&mimir_opts),
            query_context,
        )
    } else {
        module
            .streaming_engine
            .new_instant_query_with_context_typed(
                storage,
                query,
                start,
                Some(&mimir_opts),
                query_context,
            )
    };
    let mut q = match built {
        Ok(q) => q,
        Err(mimir_streamingpromql::compat::EngineError::NotSupported(reason)) => {
            if module.fallback {
                record_fallback(module, &reason);
                clear_error_classification();
                return evaluate_classic(
                    module,
                    tenant,
                    request,
                    range,
                    start,
                    end,
                    step_ms,
                    opts,
                    query,
                    protobuf,
                    used_classic,
                );
            }
            return Err(construction_error(
                mimir_streamingpromql::compat::EngineError::NotSupported(reason).to_string(),
                false,
                false,
            ));
        }
        Err(mimir_streamingpromql::compat::EngineError::Other(err)) => {
            if let Some(cancel) =
                mimir_querier::query_context::query_cancellation(&request.propagation)
            {
                if cancel.is_cancelled() {
                    clear_error_classification();
                    return Err(cancelled_error_for_engine(&cancel, "mimir"));
                }
            }
            if err.starts_with("failed to prepare query: ") {
                clear_error_classification();
                return Err(ApiError::new(ErrorType::Execution, err));
            }
            return Err(construction_error(err, false, false));
        }
    };
    let _watch = q.cancellation_token().map(|flag| {
        CancelWatch::new(
            mimir_querier::query_context::query_cancellation(&request.propagation),
            flag,
        )
    });
    let (res, mut q) = block_on(with_query_context(
        mimir_querier::query_context::run_blocking(move || (q.exec(), q)),
    ));
    q.close();
    tenant_context.flush_stats();
    if module.fallback {
        if let Some(reason) = res.not_supported_reason() {
            record_fallback(module, reason);
            clear_error_classification();
            return evaluate_classic(
                module,
                tenant,
                request,
                range,
                start,
                end,
                step_ms,
                opts,
                query,
                protobuf,
                used_classic,
            );
        }
    }
    mimir_querier::stats_renderer::stats_renderer(
        &mimir_querier::stats::StatsContext::from_option(
            mimir_querier::query_context::query_stats(&request.propagation),
        ),
        Some(&mimir_promql::engine::QueryStats {
            total_samples: res.stats.samples.total_samples,
            ..Default::default()
        }),
    );
    if let Some(err) = res.error {
        if let Some(cancel) = mimir_querier::query_context::query_cancellation(&request.propagation)
        {
            if cancel.is_cancelled() {
                clear_error_classification();
                return Err(cancelled_error_for_engine(&cancel, "mimir"));
            }
        }
        match res.error_kind {
            mimir_streamingpromql::QueryErrorKind::Timeout => {
                clear_error_classification();
                return Err(timeout_error_for_engine("mimir"));
            }
            mimir_streamingpromql::QueryErrorKind::Canceled => {
                clear_error_classification();
                return Err(ApiError::new(
                    ErrorType::Canceled,
                    "query was canceled in query execution",
                ));
            }
            mimir_streamingpromql::QueryErrorKind::Other => {}
        }
        if err.starts_with("failed to prepare query: ") {
            clear_error_classification();
            return Err(ApiError::new(ErrorType::Execution, err));
        }
        return Err(translated_api_error(err));
    }
    if protobuf {
        let result_type = res.value.value_type().as_str();
        let pb = streaming_protobuf(res.value);
        Ok((
            result_type,
            EncodedValue::empty(),
            Some(pb),
            res.warnings,
            res.infos,
        ))
    } else {
        let (result_type, result) = streaming_value(res.value)?;
        Ok((result_type, result, None, res.warnings, res.infos))
    }
}

fn evaluate(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
    range: bool,
    protobuf: bool,
    used_classic: &AtomicBool,
) -> Result<Evaluated, ApiError> {
    let form = &request.form;
    let limit =
        parse_limit(form.get("limit")).map_err(|err| ApiError::invalid_param(err, "limit"))?;
    let (start, end, step_ms) = if range {
        let start =
            parse_time(form.get("start")).map_err(|err| ApiError::invalid_param(err, "start"))?;
        let end = parse_time(form.get("end")).map_err(|err| ApiError::invalid_param(err, "end"))?;
        if end < start {
            return Err(ApiError::invalid_param(
                "end timestamp must not be before start time",
                "end",
            ));
        }
        let step =
            parse_duration(form.get("step")).map_err(|err| ApiError::invalid_param(err, "step"))?;
        let step_ms = step / 1_000_000;
        if step <= 0 || step_ms <= 0 {
            return Err(ApiError::invalid_param(
                "zero or negative query resolution step widths are not accepted. Try a positive integer",
                "step",
            ));
        }
        if (end as i128 - start as i128) * 1_000_000 / step as i128 > 11_000 {
            return Err(ApiError::bad_data(
                "exceeded maximum resolution of 11,000 points per timeseries. Try decreasing the query resolution (?step=XX)",
            ));
        }
        (start, end, step_ms)
    } else {
        let time = parse_time_param(form, "time", form_now())
            .map_err(|err| ApiError::invalid_param(err, "time"))?;
        (time, time, 0)
    };
    query_timeout(request)?;
    let opts = extract_query_opts(request)?;
    let query = form.get("query");

    clear_error_classification();
    let (result_type, result, mut pb, mut warnings, infos) = if module.engine == "prometheus" {
        evaluate_classic(
            module,
            tenant,
            request,
            range,
            start,
            end,
            step_ms,
            &opts,
            query,
            protobuf,
            used_classic,
        )?
    } else {
        evaluate_streaming_with_fallback(
            module,
            tenant,
            request,
            range,
            start,
            end,
            step_ms,
            &opts,
            query,
            protobuf,
            used_classic,
        )?
    };
    let len = pb.as_ref().map_or(result.len, pb_len);
    let mut take = usize::MAX;
    if limit > 0 && len > limit {
        take = limit;
        if let Some(pb) = pb.as_mut() {
            pb_truncate(pb, limit);
        }
        warnings.push(TRUNCATED.to_string());
    }
    Ok(Evaluated {
        result_type,
        result,
        take,
        protobuf: pb,
        warnings,
        infos,
    })
}

fn form_now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as i64
}

/// A query result held until the response is written, so it is serialized once, directly into
/// the final envelope.
enum RawValue {
    None,
    Classic(classic::value::Value),
    Streaming(mimir_streamingpromql::Value),
    Scalar(String),
}

struct EncodedValue {
    raw: RawValue,
    len: usize,
}

impl EncodedValue {
    fn empty() -> Self {
        Self {
            raw: RawValue::None,
            len: 0,
        }
    }

    fn single(encoded: String) -> Self {
        Self {
            raw: RawValue::Scalar(encoded),
            len: 0,
        }
    }

    fn classic(value: classic::value::Value) -> Result<Self, ApiError> {
        Ok(match value {
            classic::value::Value::Scalar(s) => {
                Self::single(json::scalar(s.t, s.v).map_err(internal)?)
            }
            classic::value::Value::String(s) => {
                Self::single(json::string_value(s.t, &s.v).map_err(internal)?)
            }
            v => {
                let len = match &v {
                    classic::value::Value::Matrix(m) => m.len(),
                    classic::value::Value::Vector(v) => v.len(),
                    _ => 0,
                };
                Self {
                    raw: RawValue::Classic(v),
                    len,
                }
            }
        })
    }

    fn streaming(value: mimir_streamingpromql::Value) -> Result<Self, ApiError> {
        Ok(match value {
            mimir_streamingpromql::Value::Scalar(s) => {
                Self::single(json::scalar(s.t, s.v).map_err(internal)?)
            }
            mimir_streamingpromql::Value::String(s) => {
                Self::single(json::string_value(s.t, &s.v).map_err(internal)?)
            }
            v => {
                let len = match &v {
                    mimir_streamingpromql::Value::Matrix(m) => m.len(),
                    mimir_streamingpromql::Value::Vector(v) => v.len(),
                    _ => 0,
                };
                Self {
                    raw: RawValue::Streaming(v),
                    len,
                }
            }
        })
    }

    fn capacity_hint(&self, take: usize) -> usize {
        match &self.raw {
            RawValue::None => 0,
            RawValue::Scalar(s) => s.len(),
            RawValue::Classic(classic::value::Value::Matrix(m)) => m
                .iter()
                .take(take)
                .map(|s| 96 + (s.floats.len() + s.histograms.len() * 8) * 24)
                .sum(),
            RawValue::Classic(classic::value::Value::Vector(v)) => v.len().min(take) * 128,
            RawValue::Streaming(mimir_streamingpromql::Value::Matrix(m)) => m
                .iter()
                .take(take)
                .map(|s| 96 + (s.floats.len() + s.histograms.len() * 8) * 24)
                .sum(),
            RawValue::Streaming(mimir_streamingpromql::Value::Vector(v)) => v.len().min(take) * 128,
            _ => 0,
        }
    }

    /// Writes the `result` array (or scalar/string) with at most `take` series/samples.
    fn write_result(&self, out: &mut String, take: usize) {
        match &self.raw {
            RawValue::None => out.push_str("[]"),
            RawValue::Scalar(s) => out.push_str(s),
            RawValue::Classic(classic::value::Value::Matrix(series)) => {
                out.push('[');
                for (idx, s) in series.iter().take(take).enumerate() {
                    if idx > 0 {
                        out.push(',');
                    }
                    json::write_series(
                        out,
                        &s.metric,
                        s.floats.iter().map(|p| (p.t, p.f)),
                        s.histograms.iter().map(|p| (p.t, &p.h)),
                    );
                }
                out.push(']');
            }
            RawValue::Classic(classic::value::Value::Vector(samples)) => {
                out.push('[');
                for (idx, s) in samples.iter().take(take).enumerate() {
                    if idx > 0 {
                        out.push(',');
                    }
                    json::write_sample(out, &s.metric, s.t, s.f, s.h.as_ref());
                }
                out.push(']');
            }
            RawValue::Streaming(mimir_streamingpromql::Value::Matrix(series)) => {
                let empty = mimir_tsdb::chunkenc::FloatHistogram::default();
                out.push('[');
                for (idx, s) in series.iter().take(take).enumerate() {
                    if idx > 0 {
                        out.push(',');
                    }
                    json::write_series(
                        out,
                        &s.metric,
                        s.floats.iter().map(|p| (p.t, p.f)),
                        s.histograms
                            .iter()
                            .map(|p| (p.t, p.h.as_deref().unwrap_or(&empty))),
                    );
                }
                out.push(']');
            }
            RawValue::Streaming(mimir_streamingpromql::Value::Vector(samples)) => {
                out.push('[');
                for (idx, s) in samples.iter().take(take).enumerate() {
                    if idx > 0 {
                        out.push(',');
                    }
                    json::write_sample(out, &s.metric, s.t, s.f, s.h.as_deref());
                }
                out.push(']');
            }
            RawValue::Classic(_) | RawValue::Streaming(_) => out.push_str("[]"),
        }
    }

    fn write_data(
        &self,
        result_type: &str,
        take: usize,
        warnings: &[String],
        infos: &[String],
    ) -> String {
        let mut out = String::with_capacity(self.capacity_hint(take) + 128);
        out.push_str("{\"status\":\"success\",\"data\":{\"resultType\":\"");
        out.push_str(result_type);
        out.push_str("\",\"result\":");
        self.write_result(&mut out, take);
        out.push('}');
        json::write_envelope_tail(&mut out, warnings, infos);
        out
    }
}

fn classic_value(value: classic::value::Value) -> Result<(&'static str, EncodedValue), ApiError> {
    let result_type = value.value_type().as_str();
    Ok((result_type, EncodedValue::classic(value)?))
}

fn streaming_value(
    value: mimir_streamingpromql::Value,
) -> Result<(&'static str, EncodedValue), ApiError> {
    let result_type = value.value_type().as_str();
    Ok((result_type, EncodedValue::streaming(value)?))
}

fn internal(message: String) -> ApiError {
    ApiError::new(ErrorType::Internal, message)
}

/// formatQuery.
pub(crate) fn handle_format_query(request: &ApiRequest) -> Response {
    let parser = form::promql_parser();
    match parser.parse_expr(request.form.get("query")) {
        (Some(expr), Ok(())) => {
            let formatted = mimir_promql::prettify(&expr);
            api_success(
                &json::string(&formatted, Escape::Jsoniter),
                Vec::new(),
                Vec::new(),
            )
        }
        (_, Err(err)) => ApiError::invalid_param(err, "query").response(),
        (None, Ok(())) => {
            ApiError::invalid_param("no expression found in input", "query").response()
        }
    }
}

pub(crate) fn label_matcher_to_prom(matcher: &LabelMatcher) -> PromLabelMatcher {
    let match_type = match matcher.match_type {
        mimir_tsdb::matcher::MatchType::Equal => PromMatchType::MatchEqual,
        mimir_tsdb::matcher::MatchType::NotEqual => PromMatchType::MatchNotEqual,
        mimir_tsdb::matcher::MatchType::RegexMatch => PromMatchType::MatchRegexp,
        mimir_tsdb::matcher::MatchType::RegexNotMatch => PromMatchType::MatchNotRegexp,
    };
    PromLabelMatcher::from_validated(match_type, matcher.name.clone(), matcher.value.clone())
}

fn label_pairs(pairs: &[mimir_proto::cortexpb::LabelPair]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|pair| {
            (
                pair.name_str().unwrap_or_default().to_string(),
                pair.value_str().unwrap_or_default().to_string(),
            )
        })
        .collect()
}

/// queryExemplars.
pub(crate) async fn handle_query_exemplars(
    module: &Arc<QuerierModule>,
    tenant: &str,
    request: &ApiRequest,
) -> Response {
    let form = &request.form;
    let start = match parse_time_param(form, "start", form::MIN_TIME_MS) {
        Ok(start) => start,
        Err(err) => return ApiError::invalid_param(err, "start").response(),
    };
    let end = match parse_time_param(form, "end", form::MAX_TIME_MS) {
        Ok(end) => end,
        Err(err) => return ApiError::invalid_param(err, "end").response(),
    };
    if end < start {
        return ApiError::bad_data("end timestamp must not be before start timestamp").response();
    }
    let parser = form::promql_parser();
    let expr = match parser.parse_expr(form.get("query")) {
        (Some(expr), Ok(())) => expr,
        (_, Err(err)) => return ApiError::bad_data(err.to_string()).response(),
        (None, Ok(())) => return ApiError::bad_data("no expression found in input").response(),
    };
    let selectors = extract_selectors(&expr);
    if selectors.is_empty() {
        return super::response(204, None, axum::body::Body::empty());
    }
    let Some(distributor) = module.distributor.as_ref() else {
        return ApiError::new(
            ErrorType::Execution,
            "exemplar querying requires a distributor",
        )
        .response();
    };
    let querier = DistributorExemplarQueryable {
        module: Arc::clone(module),
        distributor: Arc::clone(distributor),
        propagation: request.propagation.clone(),
    };
    match select_exemplars(
        module,
        querier,
        tenant,
        &request.propagation,
        start,
        end,
        &selectors,
    ) {
        Ok(results) => api_success(&exemplars_json(&results), Vec::new(), Vec::new()),
        Err(err) => message_api_error(err).response(),
    }
}

/// The exemplar queryable chain of initTenantFederation and initQuerier:
/// labelaccess.WrapExemplarQueryable(tenantfederation.NewExemplarQueryable(distributor)).
pub(crate) fn select_exemplars<F>(
    module: &QuerierModule,
    upstream: F,
    tenant: &str,
    propagation: &mimir_common::propagation::Context,
    start: i64,
    end: i64,
    matchers: &[Vec<LabelMatcher>],
) -> Result<Vec<ExemplarQueryResult>, String>
where
    F: TenantExemplarQueryable,
{
    let next = || -> Result<ExemplarQuerierChain<F::Querier>, String> {
        if module.tenant_federation_enabled {
            let max_concurrent = crate::targets::extra_i64(
                &module.config,
                &["tenant_federation", "max_concurrent"],
                "tenant-federation.max-concurrent",
                mimir_querier::tenantfederation::DEFAULT_CONCURRENCY as i64,
            )
            .max(0) as usize;
            mimir_querier::tenantfederation::MergeExemplarQueryable::new(
                TenantExemplarQueryableAdapter(upstream),
                true,
                max_concurrent,
            )
            .with_tenants_queried(module.exemplar_tenants_queried.clone())
            .exemplar_querier(&mimir_querier::tenantfederation::TenantContext::new(tenant))
            .map(ExemplarQuerierChain::Federated)
        } else {
            Ok(ExemplarQuerierChain::Upstream(
                upstream.exemplar_querier(tenant)?,
            ))
        }
    };
    if module.label_access_control_enabled {
        return mimir_querier::labelaccess::wrap_exemplar_querier(propagation, Some(tenant), next)?
            .select(start, end, matchers);
    }
    mimir_querier::labelaccess::ExemplarQuerier::select(&next()?, start, end, matchers)
}

pub(crate) type ExemplarQueryResult = mimir_querier::labelaccess::QueryResult;

/// storage.ExemplarQueryable for one tenant org ID.
pub(crate) trait TenantExemplarQueryable {
    type Querier: mimir_querier::tenantfederation::ExemplarQuerier;
    fn exemplar_querier(&self, tenant: &str) -> Result<Self::Querier, String>;
}

struct TenantExemplarQueryableAdapter<F>(F);

impl<F: TenantExemplarQueryable> mimir_querier::tenantfederation::ExemplarQueryable<F::Querier>
    for TenantExemplarQueryableAdapter<F>
{
    fn exemplar_querier(
        &self,
        ctx: &mimir_querier::tenantfederation::TenantContext,
    ) -> Result<F::Querier, String> {
        self.0.exemplar_querier(ctx.org_id().unwrap_or_default())
    }
}

pub(crate) enum ExemplarQuerierChain<Q> {
    Upstream(Q),
    Federated(mimir_querier::tenantfederation::MergeExemplarQuerierResult<Q>),
}

impl<Q: mimir_querier::tenantfederation::ExemplarQuerier>
    mimir_querier::labelaccess::ExemplarQuerier for ExemplarQuerierChain<Q>
{
    fn select(
        &self,
        start_ms: i64,
        end_ms: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<ExemplarQueryResult>, String> {
        use mimir_querier::tenantfederation::MergeExemplarQuerierResult as Merge;
        match self {
            Self::Upstream(q) | Self::Federated(Merge::Upstream(q)) => {
                q.select(start_ms, end_ms, matchers)
            }
            Self::Federated(Merge::Merged(q)) => q.select(start_ms, end_ms, matchers),
        }
    }
}

/// Port of pkg/querier/distributor_queryable.go distributorExemplarQueryable.
struct DistributorExemplarQueryable {
    module: Arc<QuerierModule>,
    distributor: Arc<mimir_distributor::distributor::Distributor>,
    propagation: mimir_common::propagation::Context,
}

impl TenantExemplarQueryable for DistributorExemplarQueryable {
    type Querier = DistributorExemplarQuerier;
    fn exemplar_querier(&self, tenant: &str) -> Result<Self::Querier, String> {
        Ok(DistributorExemplarQuerier {
            module: Arc::clone(&self.module),
            distributor: Arc::clone(&self.distributor),
            tenant: tenant.to_string(),
            propagation: self.propagation.clone(),
        })
    }
}

struct DistributorExemplarQuerier {
    module: Arc<QuerierModule>,
    distributor: Arc<mimir_distributor::distributor::Distributor>,
    tenant: String,
    propagation: mimir_common::propagation::Context,
}

impl mimir_querier::tenantfederation::ExemplarQuerier for DistributorExemplarQuerier {
    fn select(
        &self,
        start_ms: i64,
        end_ms: i64,
        matchers: &[Vec<LabelMatcher>],
    ) -> Result<Vec<ExemplarQueryResult>, String> {
        let tenant = mimir_common::tenant::parse_single_tenant_id(&self.tenant)
            .map_err(|err| err.to_string())?;
        let prom_matchers: Vec<Vec<PromLabelMatcher>> = matchers
            .iter()
            .map(|set| set.iter().map(label_matcher_to_prom).collect())
            .collect();
        let matcher_refs: Vec<&[PromLabelMatcher]> =
            prom_matchers.iter().map(Vec::as_slice).collect();
        let query_ctx = query_context_with_propagation(tenant, &self.propagation);
        let query = crate::targets_querier::instrumented_distributor_query_for_module(
            &self.module,
            &self.distributor,
        );
        let started = std::time::Instant::now();
        let res = block_on(query.query_exemplars(&query_ctx, start_ms, end_ms, &matcher_refs));
        let elapsed = started.elapsed();
        crate::targets_querier::observe_distributor_query_duration_for_module(
            &self.module,
            &self.distributor,
            "Distributor.QueryExemplars",
            res.is_ok(),
            elapsed,
        );
        let response = res.map_err(|err| err.to_string())?;
        Ok(response
            .timeseries
            .iter()
            .map(timeseries_to_exemplar_result)
            .collect())
    }
}

fn labels_from_pairs(pairs: &[mimir_proto::cortexpb::LabelPair]) -> mimir_tsdb::labels::Labels {
    let pairs = label_pairs(pairs);
    mimir_tsdb::labels::Labels::from_pairs(pairs.iter().map(|(n, v)| (n.as_str(), v.as_str())))
}

pub(crate) fn timeseries_to_exemplar_result(
    series: &mimir_proto::cortexpb::TimeSeries,
) -> ExemplarQueryResult {
    ExemplarQueryResult {
        series_labels: labels_from_pairs(&series.labels),
        exemplars: series
            .exemplars
            .iter()
            .map(|e| mimir_querier::labelaccess::Exemplar {
                labels: labels_from_pairs(&e.labels),
                value: e.value,
                timestamp_ms: e.timestamp_ms,
            })
            .collect(),
    }
}

fn tsdb_label_pairs(labels: &mimir_tsdb::labels::Labels) -> Vec<(String, String)> {
    labels
        .iter()
        .map(|(n, v)| (n.to_string(), v.to_string()))
        .collect()
}

/// []exemplar.QueryResult encoded with marshalExemplarJSON.
pub(crate) fn exemplars_json(results: &[ExemplarQueryResult]) -> String {
    let mut out = String::from("[");
    for (idx, series) in results.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push_str("{\"seriesLabels\":");
        json::write_label_pairs(
            &mut out,
            &tsdb_label_pairs(&series.series_labels),
            Escape::Jsoniter,
        );
        out.push_str(",\"exemplars\":[");
        for (i, exemplar) in series.exemplars.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            out.push_str("{\"labels\":");
            json::write_label_pairs(
                &mut out,
                &tsdb_label_pairs(&exemplar.labels),
                Escape::Jsoniter,
            );
            out.push_str(",\"value\":");
            json::write_marshal_float(&mut out, exemplar.value);
            out.push_str(",\"timestamp\":");
            json::write_timestamp(&mut out, exemplar.timestamp_ms);
            out.push('}');
        }
        out.push_str("]}");
    }
    out.push(']');
    out
}
