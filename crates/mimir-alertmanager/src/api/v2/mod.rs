//! Alertmanager API v2 HTTP routes.
//!
//! The URL surface and JSON models mirror api/v2/openapi.yaml. Concrete
//! integration is provided by implementing Engine.

pub mod engine;
pub mod models;

use axum::{
    body::Bytes,
    extract::{Path, RawQuery, State},
    http::{header, HeaderValue, StatusCode},
    middleware::{from_fn, Next},
    response::{IntoResponse, Response},
    routing::get,
    Router,
};
use models::*;
use serde::Deserialize;
use std::sync::Arc;

pub use models::{
    AlertGroup, AlertStatus, GettableAlert, GettableSilence, PostableAlert, PostableSilence,
    Receiver, ReceiverReference, Silence, SilenceStatus,
};

#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("bad request: {0}")]
    BadRequest(String),
    #[error("not found: {0}")]
    NotFound(String),
    #[error("internal error: {0}")]
    Internal(String),
}
/// go-swagger responders: 400/500 carry the message as a JSON string
/// (`json.Encoder`, so newline-terminated); 404 has no body.
impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (code, payload) = match self {
            Self::BadRequest(m) => (StatusCode::BAD_REQUEST, m),
            Self::Internal(m) => (StatusCode::INTERNAL_SERVER_ERROR, m),
            Self::NotFound(_) => return StatusCode::NOT_FOUND.into_response(),
        };
        let mut body = serde_json::to_string(&payload)
            .map(|json| go_json_escape_line_separators(&json))
            .unwrap_or_else(|_| "\"\"".into());
        body.push('\n');
        (
            code,
            [(axum::http::header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response()
    }
}

/// go-openapi `JSONProducer`: `json.Encoder.Encode` with
/// `SetEscapeHTML(false)`, which appends a trailing newline and escapes
/// U+2028/U+2029.
fn json_body(value: impl serde::Serialize) -> Response {
    let mut body = serde_json::to_string(&value)
        .map(|json| go_json_escape_line_separators(&json))
        .unwrap_or_else(|_| "null".into())
        .into_bytes();
    body.push(b'\n');
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// Go `url.ParseQuery` as used by `r.URL.Query()`: pairs containing `;`
/// or an invalid escape are dropped.
pub fn query_pairs(raw: Option<&str>) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for part in raw.unwrap_or("").split('&') {
        if part.is_empty() || part.contains(';') {
            continue;
        }
        let (k, v) = part.split_once('=').unwrap_or((part, ""));
        let (Some(k), Some(v)) = (go_query_unescape(k), go_query_unescape(v)) else {
            continue;
        };
        out.push((k, v));
    }
    out
}

fn go_query_unescape(s: &str) -> Option<String> {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' => {
                let hex = b.get(i + 1..i + 3)?;
                let hex = std::str::from_utf8(hex).ok()?;
                out.push(u8::from_str_radix(hex, 16).ok()?);
                i += 3;
            }
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    Some(String::from_utf8_lossy(&out).into_owned())
}

fn values(pairs: &[(String, String)], key: &str) -> Vec<String> {
    pairs
        .iter()
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
        .collect()
}

/// go-swagger bool binding: last value wins, empty keeps the default and
/// `swag.ConvertBool` maps every other string to true or false.
fn bool_param(pairs: &[(String, String)], key: &str, default: bool) -> bool {
    match values(pairs, key).last().map(String::as_str) {
        None | Some("") => default,
        Some(v) => matches!(
            v.to_lowercase().as_str(),
            "true" | "1" | "yes" | "ok" | "y" | "on" | "selected" | "checked" | "t" | "enabled"
        ),
    }
}

fn string_param(pairs: &[(String, String)], key: &str) -> Option<String> {
    values(pairs, key).pop().filter(|v| !v.is_empty())
}
pub type Result<T> = std::result::Result<T, ApiError>;

#[derive(Debug, Clone, Deserialize)]
pub struct AlertQuery {
    #[serde(default = "yes")]
    pub active: bool,
    #[serde(default = "yes")]
    pub silenced: bool,
    #[serde(default = "yes")]
    pub inhibited: bool,
    #[serde(default = "yes")]
    pub unprocessed: bool,
    #[serde(default)]
    pub muted: bool,
    #[serde(default, rename = "filter")]
    pub filters: Vec<String>,
    #[serde(default)]
    pub receiver: Option<String>,
    #[serde(default, rename = "receiver_matchers")]
    pub receiver_matchers: Vec<String>,
}
fn yes() -> bool {
    true
}
impl Default for AlertQuery {
    fn default() -> Self {
        Self {
            active: true,
            silenced: true,
            inhibited: true,
            unprocessed: true,
            muted: false,
            filters: vec![],
            receiver: None,
            receiver_matchers: vec![],
        }
    }
}
#[derive(Debug, Clone, Deserialize)]
pub struct SilenceQuery {
    #[serde(default = "yes")]
    pub active: bool,
    #[serde(default = "yes")]
    pub expired: bool,
    #[serde(default = "yes")]
    pub pending: bool,
    #[serde(default, rename = "filter")]
    pub filters: Vec<String>,
}
impl Default for SilenceQuery {
    fn default() -> Self {
        Self {
            active: true,
            expired: true,
            pending: true,
            filters: vec![],
        }
    }
}
impl AlertQuery {
    /// Bind `GET /api/v2/alerts` parameters.
    pub fn from_query(raw: Option<&str>) -> Self {
        Self::bind(raw, false)
    }
    /// Bind `GET /api/v2/alerts/groups` parameters (`muted` defaults to true).
    pub fn from_groups_query(raw: Option<&str>) -> Self {
        Self::bind(raw, true)
    }
    fn bind(raw: Option<&str>, muted_default: bool) -> Self {
        let pairs = query_pairs(raw);
        Self {
            active: bool_param(&pairs, "active", true),
            silenced: bool_param(&pairs, "silenced", true),
            inhibited: bool_param(&pairs, "inhibited", true),
            unprocessed: bool_param(&pairs, "unprocessed", true),
            muted: bool_param(&pairs, "muted", muted_default),
            filters: values(&pairs, "filter"),
            receiver: string_param(&pairs, "receiver"),
            receiver_matchers: values(&pairs, "receiver_matchers"),
        }
    }
}
impl SilenceQuery {
    pub fn from_query(raw: Option<&str>) -> Self {
        let pairs = query_pairs(raw);
        Self {
            active: bool_param(&pairs, "active", true),
            expired: bool_param(&pairs, "expired", true),
            pending: bool_param(&pairs, "pending", true),
            filters: values(&pairs, "filter"),
        }
    }
}
pub type AlertFilter = AlertQuery;
pub type SilenceFilter = SilenceQuery;

/// Complete backend required by the v2 API.
#[async_trait::async_trait]
pub trait Engine: Send + Sync {
    async fn alerts(&self, filter: AlertQuery) -> Result<Vec<GettableAlert>>;
    async fn post_alerts(&self, alerts: Vec<PostableAlert>) -> Result<()>;
    async fn alert_groups(&self, filter: AlertQuery) -> Result<Vec<AlertGroup>>;
    async fn silences(&self, filter: SilenceQuery) -> Result<Vec<GettableSilence>>;
    async fn silence(&self, id: String) -> Result<GettableSilence>;
    async fn set_silence(&self, silence: PostableSilence) -> Result<String>;
    async fn delete_silence(&self, id: String) -> Result<()>;
    async fn receivers(&self, receiver_matchers: Vec<String>) -> Result<Vec<Receiver>>;
    async fn status(&self) -> Result<AlertmanagerStatus>;
}

const V1_DEPRECATION_BODY: &str = "{\"status\":\"deprecated\",\"error\":\"The Alertmanager v1 API was deprecated in version 0.16.0 and is removed as of version 0.27.0 - please use the equivalent route in the v2 API\"}\n";

async fn v1_deprecated(method: axum::http::Method, uri: axum::http::Uri) -> Response {
    tracing::warn!(
        path = %uri.path(),
        method = %method,
        "v1 API received a request on a removed endpoint"
    );
    (
        StatusCode::GONE,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        V1_DEPRECATION_BODY,
    )
        .into_response()
}

#[derive(serde::Serialize)]
struct OpenApiError {
    code: u16,
    message: String,
}

/// Go's encoding/json escapes U+2028/U+2029 even when HTML escaping is off.
/// The AM v2 JSON producer uses SetEscapeHTML(false), so only those two runes
/// need rewriting after serde_json.
fn go_json_escape_line_separators(json: &str) -> String {
    json.replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

/// Go `encoding/json.Marshal` string escaping: HTML-sensitive characters and
/// the line/paragraph separators are escaped even when HTML escaping is on.
fn go_json_escape_html(json: String) -> String {
    json.replace('&', "\\u0026")
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('\u{2028}', "\\u2028")
        .replace('\u{2029}', "\\u2029")
}

/// Go `go-openapi/errors.ServeError`: writes `json.Marshal` bytes directly with
/// NO trailing newline, HTML escaping, and fixed `{"code":...,"message":...}` field order.
fn openapi_error(status: StatusCode, code: u16, message: impl Into<String>) -> Response {
    let body = serde_json::to_string(&OpenApiError {
        code,
        message: message.into(),
    })
    .map(go_json_escape_html)
    .unwrap_or_else(|_| "{}".into());
    (
        status,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

fn validate_uuid_path(id: &str) -> Option<Response> {
    if uuid::Uuid::parse_str(id).is_err() {
        return Some(openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            601,
            format!("silenceID in path must be of type uuid: {id:?}"),
        ));
    }
    None
}

fn is_mime_tspecial(b: u8) -> bool {
    matches!(
        b,
        b'(' | b')'
            | b'<'
            | b'>'
            | b'@'
            | b','
            | b';'
            | b':'
            | b'\\'
            | b'"'
            | b'/'
            | b'['
            | b']'
            | b'?'
            | b'='
    )
}

fn is_mime_token_char(b: u8) -> bool {
    b > 0x20 && b < 0x7f && !is_mime_tspecial(b)
}

fn consume_mime_token(s: &str) -> (&str, &str) {
    let len = s.bytes().take_while(|&b| is_mime_token_char(b)).count();
    (&s[..len], &s[len..])
}

fn consume_mime_value(s: &str) -> Option<(String, &str)> {
    if s.is_empty() {
        return None;
    }
    if !s.starts_with('"') {
        let (tok, rest) = consume_mime_token(s);
        if tok.is_empty() {
            return None;
        }
        return Some((tok.to_string(), rest));
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 1usize;
    while i < bytes.len() {
        let b = bytes[i];
        if b == b'"' {
            let val = String::from_utf8(out)
                .unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned());
            return Some((val, &s[i + 1..]));
        }
        if b == b'\\' && i + 1 < bytes.len() && is_mime_tspecial(bytes[i + 1]) {
            out.push(bytes[i + 1]);
            i += 2;
            continue;
        }
        if b == b'\r' || b == b'\n' {
            return None;
        }
        out.push(b);
        i += 1;
    }
    None
}

fn consume_media_param(v: &str) -> Option<(String, String, &str)> {
    let rest = v.trim_start_matches(char::is_whitespace);
    let rest = rest.strip_prefix(';')?;
    let rest = rest.trim_start_matches(char::is_whitespace);
    let (param, rest) = consume_mime_token(rest);
    if param.is_empty() {
        return None;
    }
    let key = param.to_ascii_lowercase();
    let rest = rest.trim_start_matches(char::is_whitespace);
    let rest = rest.strip_prefix('=')?;
    let rest = rest.trim_start_matches(char::is_whitespace);
    let (value, rest) = consume_mime_value(rest)?;
    Some((key, value, rest))
}

fn check_media_type_disposition(s: &str) -> std::result::Result<(), &'static str> {
    let (typ, rest) = consume_mime_token(s);
    if typ.is_empty() {
        return Err("mime: no media type");
    }
    if rest.is_empty() {
        return Ok(());
    }
    let Some(after_slash) = rest.strip_prefix('/') else {
        return Err("mime: expected slash after first token");
    };
    let (subtype, rest) = consume_mime_token(after_slash);
    if subtype.is_empty() {
        return Err("mime: expected token after slash");
    }
    if !rest.is_empty() {
        return Err("mime: unexpected content after media subtype");
    }
    Ok(())
}

/// Go `mime/mediatype.go:ParseMediaType`: exact token, slash-adjacency,
/// whitespace-around-equals, trailing-semicolon, and equal-duplicate rules.
/// Returns the lowercased media type and its parsed parameters.
fn parse_media_type_parts(
    v: &str,
) -> std::result::Result<(String, std::collections::HashMap<String, String>), &'static str> {
    let (base, mut rest) = match v.find(';') {
        Some(idx) => (&v[..idx], &v[idx..]),
        None => (v, ""),
    };
    let mediatype = base.to_lowercase().trim().to_string();
    check_media_type_disposition(&mediatype)?;

    let mut params: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    let mut continuations: std::collections::HashMap<
        String,
        std::collections::HashMap<String, String>,
    > = std::collections::HashMap::new();

    while !rest.is_empty() {
        rest = rest.trim_start_matches(char::is_whitespace);
        if rest.is_empty() {
            break;
        }
        let Some((key, value, next_rest)) = consume_media_param(rest) else {
            if rest.trim() == ";" {
                break;
            }
            return Err("mime: invalid media parameter");
        };
        let target = if let Some((base_name, _)) = key.split_once('*') {
            continuations.entry(base_name.to_string()).or_default()
        } else {
            &mut params
        };
        if let Some(existing) = target.get(&key) {
            if existing != &value {
                return Err("mime: duplicate parameter name");
            }
        }
        target.insert(key, value);
        rest = next_rest;
    }
    Ok((mediatype, params))
}

fn parse_media_type(v: &str) -> std::result::Result<String, &'static str> {
    parse_media_type_parts(v).map(|(mediatype, _)| mediatype)
}

/// Go `go-openapi/runtime/headers.go:ContentType` + `middleware/validation.go`
/// (`mediatype.MatchFirst` / `mediatype.Parse`): parse the complete Content-Type
/// header, require a valid `type/subtype` (400 on either stage's parse failure),
/// then match against `application/json` (415 on well-formed unsupported type).
fn check_json_content_type_header(headers: &axum::http::HeaderMap) -> Option<Response> {
    let orig = headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let to_parse = if orig.is_empty() {
        "application/octet-stream"
    } else {
        orig
    };
    let media_type = match parse_media_type(to_parse) {
        Ok(mt) => mt,
        Err(reason) => {
            return Some(openapi_error(
                StatusCode::BAD_REQUEST,
                400,
                format!("parsing Content-Type header from {orig:?} failed, because {reason}"),
            ));
        }
    };
    match media_type.find('/') {
        Some(slash) if slash > 0 && slash + 1 < media_type.len() => {}
        _ => {
            return Some(openapi_error(
                StatusCode::BAD_REQUEST,
                400,
                format!(
                    "parsing Content-Type header from {media_type:?} failed, because mediatype: malformed: {media_type:?} has no subtype"
                ),
            ));
        }
    }
    if media_type != "application/json" {
        return Some(openapi_error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            415,
            format!("unsupported media type {media_type:?}, only [application/json] are allowed"),
        ));
    }
    None
}

fn split_accept_bytes(s: &[u8]) -> Vec<&[u8]> {
    let mut parts = Vec::new();
    let mut in_quotes = false;
    let mut escaped = false;
    let mut start = 0usize;
    for (i, &b) in s.iter().enumerate() {
        if in_quotes {
            if escaped {
                escaped = false;
            } else if b == b'\\' {
                escaped = true;
            } else if b == b'"' {
                in_quotes = false;
            }
        } else if b == b'"' {
            in_quotes = true;
        } else if b == b',' {
            parts.push(&s[start..i]);
            start = i + 1;
        }
    }
    parts.push(&s[start..]);
    parts
}

/// Go `strconv.ParseFloat` for the special values accepted by
/// `mediatype.boundedQ`, then Go's clamp to [0, 1]. A malformed value is
/// ignored by the caller, leaving the media range at its default q=1.
fn parse_go_quality(v: &str) -> Option<f64> {
    let parsed = match v {
        "NaN" => f64::NAN,
        "+Inf" | "Inf" | "Infinity" | "+Infinity" => f64::INFINITY,
        "-Inf" | "-Infinity" => f64::NEG_INFINITY,
        _ => v.parse::<f64>().ok()?,
    };
    if parsed.is_nan() {
        // NaN never wins a BestMatch comparison.
        return Some(0.0);
    }
    if parsed < 0.0 {
        Some(0.0)
    } else if parsed > 1.0 {
        Some(1.0)
    } else {
        Some(parsed)
    }
}

/// Go `negotiate.ContentType` for a single `application/json` offer.
///
/// Header presence is tracked independently of decoding: an absent header
/// selects the offer, while a present but empty, non-UTF8, malformed, or
/// non-matching value yields no offer (406). With one offer, BestMatch's
/// q/specificity/order tie-breaks reduce to "any non-zero-q match".
fn accepts_json(headers: &axum::http::HeaderMap) -> bool {
    let mut present = false;
    let mut entries: Vec<&[u8]> = Vec::new();
    for value in headers.get_all(axum::http::header::ACCEPT).iter() {
        present = true;
        entries.extend(split_accept_bytes(value.as_bytes()));
    }
    if !present {
        return true;
    }
    for raw in entries {
        let Ok(raw) = std::str::from_utf8(raw) else {
            continue;
        };
        let raw = raw.trim();
        if raw.is_empty() {
            continue;
        }
        let Ok((media_type, params)) = parse_media_type_parts(raw) else {
            continue;
        };
        let Some((typ, subtype)) = media_type.split_once('/') else {
            continue;
        };
        if typ.is_empty() || subtype.is_empty() {
            continue;
        }
        // Go mediatype.Parse: q is extracted after the complete MIME value
        // has parsed. A malformed q is ignored (Q stays 1); q=0 is an
        // exclusion and never matches.
        let q = params
            .get("q")
            .map(|v| parse_go_quality(v).unwrap_or(1.0))
            .unwrap_or(1.0);
        if q <= 0.0 || q.is_nan() {
            continue;
        }
        // Go typeAgrees/subtypeAgrees: a wildcard type accepts any subtype;
        // application/* and application/json match the JSON offer.
        let matches = typ == "*" || (typ == "application" && (subtype == "*" || subtype == "json"));
        if matches {
            return true;
        }
    }
    false
}

/// Go `middleware.BindValidRequest`: body presence drives both content-type
/// validation and the response offer. When a body is present, the request
/// content type is the default offer, so a bodyful request never fails
/// `Accept`; without a body the offer is `*/*`. This decision is shared by
/// every v2 route (GET/DELETE included), not only POST.
fn check_accept_for_body(headers: &axum::http::HeaderMap, has_body: bool) -> Option<Response> {
    if has_body {
        return None;
    }
    if accepts_json(headers) {
        return None;
    }
    Some(openapi_error(
        StatusCode::NOT_ACCEPTABLE,
        406,
        "unsupported media type requested, only [application/json] are available",
    ))
}

const MAX_POST_BODY_BYTES: usize = 2 * 1024 * 1024;

/// Go `runtime.HasBody` plus its `peekingReader`: decide whether a body is
/// present before content-type validation, and return the request with the
/// peeked bytes replayed as its body. Chunked / unknown-length bodies are
/// probed until the first non-empty chunk, exactly like Go's `Peek(1)`.
async fn peek_request_body(
    req: axum::extract::Request,
) -> std::result::Result<(bool, axum::extract::Request), Box<Response>> {
    use futures::StreamExt;

    let (parts, body) = req.into_parts();
    if let Some(content_length) = parts.headers.get(axum::http::header::CONTENT_LENGTH) {
        // Go checks Header.Get("Content-Length") != "": any explicitly
        // supplied non-empty value disables peeking; an empty value is
        // treated as absent and falls through to the stream probe.
        if !content_length.as_bytes().is_empty() {
            let has_body = content_length
                .to_str()
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .is_some_and(|n| n > 0);
            return Ok((has_body, axum::extract::Request::from_parts(parts, body)));
        }
    }

    let mut stream = body.into_data_stream();
    let mut first_chunk: Option<Bytes> = None;
    while let Some(next) = stream.next().await {
        match next {
            Ok(chunk) if chunk.is_empty() => continue,
            Ok(chunk) => {
                first_chunk = Some(chunk);
                break;
            }
            Err(e) => {
                return Err(Box::new(openapi_error(
                    StatusCode::BAD_REQUEST,
                    400,
                    format!("failed to read request body: {e}"),
                )));
            }
        }
    }
    let Some(first) = first_chunk else {
        return Ok((
            false,
            axum::extract::Request::from_parts(parts, axum::body::Body::from_stream(stream)),
        ));
    };
    let replay = futures::stream::iter([Ok::<Bytes, axum::Error>(first)]).chain(stream);
    Ok((
        true,
        axum::extract::Request::from_parts(parts, axum::body::Body::from_stream(replay)),
    ))
}

/// Check body presence and validate Content-Type BEFORE buffering the full payload
/// (Go `go-openapi/runtime/request.go:HasBody` + `middleware/validation.go`).
async fn extract_json_body(
    req: axum::extract::Request,
) -> std::result::Result<(Bytes, bool), Box<Response>> {
    let headers = req.headers().clone();
    let (has_body, req) = peek_request_body(req).await?;
    if !has_body {
        return Ok((Bytes::new(), false));
    }
    if let Some(resp) = check_json_content_type_header(&headers) {
        return Err(Box::new(resp));
    }
    axum::body::to_bytes(req.into_body(), MAX_POST_BODY_BYTES)
        .await
        .map(|b| (b, true))
        .map_err(|e| {
            Box::new(openapi_error(
                StatusCode::PAYLOAD_TOO_LARGE,
                413,
                format!("failed to read request body: {e}"),
            ))
        })
}

/// Go `encoding/json/scanner.go:isSpace`: ONLY space, tab, CR, LF (excludes form feed).
fn is_go_json_space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n')
}

/// Translate `serde_json` errors into Go `encoding/json.Decoder.Decode` diagnostics.
fn format_go_json_error(body: &[u8], err: &serde_json::Error) -> String {
    if err.is_eof() {
        return "unexpected EOF".into();
    }
    if err.is_data() {
        let msg = err.to_string();
        if let Some(idx) = msg.rfind(" at line ") {
            return msg[..idx].to_string();
        }
        return msg;
    }
    if err.is_syntax() {
        let mut line = 1usize;
        let mut col = 1usize;
        let target_line = err.line();
        let target_col = err.column();
        let mut offending: Option<char> = None;
        if let Ok(text) = std::str::from_utf8(body) {
            for ch in text.chars() {
                if line == target_line && col == target_col {
                    offending = Some(ch);
                    break;
                }
                if ch == '\n' {
                    line += 1;
                    col = 1;
                } else {
                    col += 1;
                }
            }
        }
        let msg = err.to_string();
        if let Some(ch) = offending {
            if msg.starts_with("key must be a string") {
                return format!(
                    "invalid character {ch:?} looking for beginning of object key string"
                );
            }
            if msg.starts_with("expected value") {
                return format!("invalid character {ch:?} looking for beginning of value");
            }
            if msg.starts_with("trailing characters") {
                return format!("invalid character {ch:?} after top-level value");
            }
            if msg.starts_with("expected `:`") {
                return format!("invalid character {ch:?} after object key");
            }
            if msg.starts_with("expected `,` or `}`") {
                return format!("invalid character {ch:?} after object key:value pair");
            }
            if msg.starts_with("expected `,` or `]`") {
                return format!("invalid character {ch:?} after array element");
            }
            if msg.starts_with("control character") {
                return format!("invalid character {ch:?} in string literal");
            }
            return format!("invalid character {ch:?} looking for beginning of value");
        }
    }
    err.to_string()
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum GoUrlEncoding {
    Path,
    Host,
    Zone,
    UserPassword,
}

fn unhex_byte(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Go `net/url/url.go:shouldEscape` for `encodeHost` / `encodeZone`.
fn should_escape_host(c: u8) -> bool {
    if c.is_ascii_alphanumeric() {
        return false;
    }
    !matches!(
        c,
        b'!' | b'$'
            | b'&'
            | b'\''
            | b'('
            | b')'
            | b'*'
            | b'+'
            | b','
            | b';'
            | b'='
            | b':'
            | b'['
            | b']'
            | b'<'
            | b'>'
            | b'"'
            | b'-'
            | b'_'
            | b'.'
            | b'~'
    )
}

/// Go `net/url/url.go:unescape` validation pass.
fn valid_go_unescape(s: &str, mode: GoUrlEncoding) -> bool {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        match bytes[i] {
            b'%' => {
                let (Some(h1), Some(h2)) = (
                    bytes.get(i + 1).copied().and_then(unhex_byte),
                    bytes.get(i + 2).copied().and_then(unhex_byte),
                ) else {
                    return false;
                };
                let is_pct25 = &bytes[i..i + 3] == b"%25";
                if mode == GoUrlEncoding::Host && h1 < 8 && !is_pct25 {
                    return false;
                }
                if mode == GoUrlEncoding::Zone {
                    let v = (h1 << 4) | h2;
                    if !is_pct25 && v != b' ' && should_escape_host(v) {
                        return false;
                    }
                }
                i += 3;
            }
            b'+' => i += 1,
            b => {
                if matches!(mode, GoUrlEncoding::Host | GoUrlEncoding::Zone)
                    && b < 0x80
                    && should_escape_host(b)
                {
                    return false;
                }
                i += 1;
            }
        }
    }
    true
}

/// Go `net/url/url.go:validUserinfo`.
fn valid_go_userinfo(s: &str) -> bool {
    s.chars().all(|r| {
        r.is_ascii_alphanumeric()
            || matches!(
                r,
                '-' | '.'
                    | '_'
                    | ':'
                    | '~'
                    | '!'
                    | '$'
                    | '&'
                    | '\''
                    | '('
                    | ')'
                    | '*'
                    | '+'
                    | ','
                    | ';'
                    | '='
                    | '%'
                    | '@'
            )
    })
}

/// Go `net/url/url.go:validOptionalPort`.
fn valid_go_optional_port(port: &str) -> bool {
    if port.is_empty() {
        return true;
    }
    let Some(digits) = port.strip_prefix(':') else {
        return false;
    };
    digits.bytes().all(|b| b.is_ascii_digit())
}

/// Go `net/url/url.go:getScheme`. Returns `Err(())` on leading `:` ("missing protocol scheme").
fn split_uri_scheme(s: &str) -> std::result::Result<(Option<&str>, &str), ()> {
    let bytes = s.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if b.is_ascii_alphabetic() {
            continue;
        }
        if b.is_ascii_digit() || matches!(b, b'+' | b'-' | b'.') {
            if i == 0 {
                return Ok((None, s));
            }
            continue;
        }
        if b == b':' {
            if i == 0 {
                return Err(());
            }
            return Ok((Some(&s[..i]), &s[i + 1..]));
        }
        return Ok((None, s));
    }
    Ok((None, s))
}

/// Go `net/url/url.go:parseHost`.
fn valid_go_host(host: &str, scheme: &str) -> bool {
    if host.starts_with('[') {
        let Some(i) = host.rfind(']') else {
            return false;
        };
        if !valid_go_optional_port(&host[i + 1..]) {
            return false;
        }
        if let Some(zone) = host[..i].find("%25") {
            if !(valid_go_unescape(&host[..zone], GoUrlEncoding::Host)
                && valid_go_unescape(&host[zone..i], GoUrlEncoding::Zone)
                && valid_go_unescape(&host[i..], GoUrlEncoding::Host))
            {
                return false;
            }
            let ip_part = &host[1..zone];
            let zone_part = &host[zone + 3..i];
            return !zone_part.is_empty() && ip_part.parse::<std::net::Ipv6Addr>().is_ok();
        }
        if !valid_go_unescape(host, GoUrlEncoding::Host) {
            return false;
        }
        return host[1..i].parse::<std::net::Ipv6Addr>().is_ok();
    }
    if let Some(i) = host.rfind(':') {
        if !valid_go_optional_port(&host[i..]) {
            return false;
        }
        if (scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
            && host[..i].contains(':')
        {
            return false;
        }
    }
    valid_go_unescape(host, GoUrlEncoding::Host)
}

/// Go `net/url/url.go:parseAuthority`.
fn valid_go_authority(authority: &str, scheme: &str) -> bool {
    let Some(i) = authority.rfind('@') else {
        return valid_go_host(authority, scheme);
    };
    if !valid_go_host(&authority[i + 1..], scheme) {
        return false;
    }
    let userinfo = &authority[..i];
    if !valid_go_userinfo(userinfo) {
        return false;
    }
    if let Some((username, password)) = userinfo.split_once(':') {
        valid_go_unescape(username, GoUrlEncoding::UserPassword)
            && valid_go_unescape(password, GoUrlEncoding::UserPassword)
    } else {
        valid_go_unescape(userinfo, GoUrlEncoding::UserPassword)
    }
}

/// Go `go-openapi/strfmt/default.go:isRequestURI`: strip optional `#fragment`
/// and validate via Go `net/url.ParseRequestURI` (`parse(raw, viaRequest=true)`).
fn is_request_uri(raw: &str) -> bool {
    let raw = match raw.find('#') {
        Some(idx) => &raw[..idx],
        None => raw,
    };
    if raw.is_empty() || raw.bytes().any(|b| b < 0x20 || b == 0x7f) {
        return false;
    }
    if raw == "*" {
        return true;
    }
    let Ok((scheme, rest)) = split_uri_scheme(raw) else {
        return false;
    };
    let (mut rest, _) = rest.split_once('?').unwrap_or((rest, ""));
    if !rest.starts_with('/') {
        return scheme.is_some();
    }
    // Go net/url/url.go:553 with viaRequest=true: only parse authority when a scheme is present.
    if let Some(scheme_str) = scheme {
        if let Some(after_slashes) = rest.strip_prefix("//") {
            let (authority, path) = match after_slashes.find('/') {
                Some(idx) => (&after_slashes[..idx], &after_slashes[idx..]),
                None => (after_slashes, ""),
            };
            if !valid_go_authority(authority, scheme_str) {
                return false;
            }
            rest = path;
        }
    }
    valid_go_unescape(rest, GoUrlEncoding::Path)
}

fn go_unmarshal_type_err(got: &str, field: &str, go_type: &str) -> String {
    if field.is_empty() {
        format!("json: cannot unmarshal {got} into Go value of type {go_type}")
    } else {
        format!("json: cannot unmarshal {got} into Go struct field {field} of type {go_type}")
    }
}

struct GoStringField<'a> {
    field: &'static str,
    go_type: &'static str,
    is_ptr: bool,
    target: &'a mut Option<String>,
}

impl<'de> serde::de::DeserializeSeed<'de> for GoStringField<'_> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
        struct V<'a>(&'a mut Option<String>, &'static str, &'static str, bool);
        impl<'de> serde::de::Visitor<'de> for V<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("string or null")
            }
            fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<(), E> {
                if self.3 {
                    *self.0 = None;
                }
                Ok(())
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<(), E> {
                *self.0 = Some(v.to_string());
                Ok(())
            }
            fn visit_string<E: serde::de::Error>(self, v: String) -> std::result::Result<(), E> {
                *self.0 = Some(v);
                Ok(())
            }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err("bool", self.1, self.2)))
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err("number", self.1, self.2)))
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err("number", self.1, self.2)))
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err("number", self.1, self.2)))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<(), A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "array", self.1, self.2,
                )))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<(), A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "object", self.1, self.2,
                )))
            }
        }
        d.deserialize_any(V(self.target, self.field, self.go_type, self.is_ptr))
    }
}

struct GoBoolPtrField<'a> {
    field: &'static str,
    target: &'a mut Option<bool>,
}

impl<'de> serde::de::DeserializeSeed<'de> for GoBoolPtrField<'_> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
        struct V<'a>(&'a mut Option<bool>, &'static str);
        impl<'de> serde::de::Visitor<'de> for V<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("bool or null")
            }
            fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<(), E> {
                *self.0 = None;
                Ok(())
            }
            fn visit_bool<E: serde::de::Error>(self, v: bool) -> std::result::Result<(), E> {
                *self.0 = Some(v);
                Ok(())
            }
            fn visit_str<E: serde::de::Error>(self, _: &str) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err("string", self.1, "bool")))
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err("number", self.1, "bool")))
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err("number", self.1, "bool")))
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err("number", self.1, "bool")))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<(), A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "array", self.1, "bool",
                )))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<(), A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "object", self.1, "bool",
                )))
            }
        }
        d.deserialize_any(V(self.target, self.field))
    }
}

struct GoDateTimeField<'a> {
    field: &'static str,
    is_ptr: bool,
    target: &'a mut Option<chrono::DateTime<chrono::Utc>>,
}

impl<'de> serde::de::DeserializeSeed<'de> for GoDateTimeField<'_> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
        struct V<'a>(
            &'a mut Option<chrono::DateTime<chrono::Utc>>,
            &'static str,
            bool,
        );
        impl<'de> serde::de::Visitor<'de> for V<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("date-time string or null")
            }
            fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<(), E> {
                if self.2 {
                    *self.0 = None;
                }
                Ok(())
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<(), E> {
                let dt = models::parse_strfmt_datetime(v).map_err(E::custom)?;
                *self.0 = Some(dt);
                Ok(())
            }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "bool",
                    self.1,
                    "strfmt.DateTime",
                )))
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    self.1,
                    "strfmt.DateTime",
                )))
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    self.1,
                    "strfmt.DateTime",
                )))
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    self.1,
                    "strfmt.DateTime",
                )))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<(), A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "array",
                    self.1,
                    "strfmt.DateTime",
                )))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<(), A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "object",
                    self.1,
                    "strfmt.DateTime",
                )))
            }
        }
        d.deserialize_any(V(self.target, self.field, self.is_ptr))
    }
}

struct GoMapStringValue(&'static str);

impl<'de> serde::de::DeserializeSeed<'de> for GoMapStringValue {
    type Value = String;
    fn deserialize<D: serde::Deserializer<'de>>(
        self,
        d: D,
    ) -> std::result::Result<String, D::Error> {
        struct V(&'static str);
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = String;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("string or null")
            }
            fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<String, E> {
                // Go encoding/json/decode.go:698-703: null into string map element yields "".
                Ok(String::new())
            }
            fn visit_str<E: serde::de::Error>(self, v: &str) -> std::result::Result<String, E> {
                Ok(v.to_string())
            }
            fn visit_string<E: serde::de::Error>(
                self,
                v: String,
            ) -> std::result::Result<String, E> {
                Ok(v)
            }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> std::result::Result<String, E> {
                Err(E::custom(go_unmarshal_type_err("bool", self.0, "string")))
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> std::result::Result<String, E> {
                Err(E::custom(go_unmarshal_type_err("number", self.0, "string")))
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> std::result::Result<String, E> {
                Err(E::custom(go_unmarshal_type_err("number", self.0, "string")))
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> std::result::Result<String, E> {
                Err(E::custom(go_unmarshal_type_err("number", self.0, "string")))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<String, A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "array", self.0, "string",
                )))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<String, A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "object", self.0, "string",
                )))
            }
        }
        d.deserialize_any(V(self.0))
    }
}

struct GoLabelSetField<'a> {
    field: &'static str,
    target: &'a mut Option<std::collections::BTreeMap<String, String>>,
}

impl<'de> serde::de::DeserializeSeed<'de> for GoLabelSetField<'_> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
        struct V<'a>(
            &'a mut Option<std::collections::BTreeMap<String, String>>,
            &'static str,
        );
        impl<'de> serde::de::Visitor<'de> for V<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("object or null")
            }
            fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<(), E> {
                *self.0 = None;
                Ok(())
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<(), A::Error> {
                let target = self.0.get_or_insert_with(std::collections::BTreeMap::new);
                while let Some(k) = map.next_key::<String>()? {
                    let v = map.next_value_seed(GoMapStringValue(self.1))?;
                    target.insert(k, v);
                }
                Ok(())
            }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "bool",
                    self.1,
                    "models.LabelSet",
                )))
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    self.1,
                    "models.LabelSet",
                )))
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    self.1,
                    "models.LabelSet",
                )))
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    self.1,
                    "models.LabelSet",
                )))
            }
            fn visit_str<E: serde::de::Error>(self, _: &str) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "string",
                    self.1,
                    "models.LabelSet",
                )))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<(), A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "array",
                    self.1,
                    "models.LabelSet",
                )))
            }
        }
        d.deserialize_any(V(self.target, self.field))
    }
}

#[derive(Default)]
struct WirePostableAlert {
    labels: Option<std::collections::BTreeMap<String, String>>,
    annotations: Option<std::collections::BTreeMap<String, String>>,
    starts_at: Option<chrono::DateTime<chrono::Utc>>,
    ends_at: Option<chrono::DateTime<chrono::Utc>>,
    generator_url: Option<String>,
}

impl<'de> serde::Deserialize<'de> for WirePostableAlert {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = WirePostableAlert;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("alert object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<WirePostableAlert, A::Error> {
                let mut out = WirePostableAlert::default();
                while let Some(key) = map.next_key::<String>()? {
                    if key.eq_ignore_ascii_case("labels") {
                        map.next_value_seed(GoLabelSetField {
                            field: "Alert.labels",
                            target: &mut out.labels,
                        })?;
                    } else if key.eq_ignore_ascii_case("annotations") {
                        map.next_value_seed(GoLabelSetField {
                            field: "PostableAlert.annotations",
                            target: &mut out.annotations,
                        })?;
                    } else if key.eq_ignore_ascii_case("startsAt") {
                        map.next_value_seed(GoDateTimeField {
                            field: "PostableAlert.startsAt",
                            is_ptr: false,
                            target: &mut out.starts_at,
                        })?;
                    } else if key.eq_ignore_ascii_case("endsAt") {
                        map.next_value_seed(GoDateTimeField {
                            field: "PostableAlert.endsAt",
                            is_ptr: false,
                            target: &mut out.ends_at,
                        })?;
                    } else if key.eq_ignore_ascii_case("generatorURL") {
                        map.next_value_seed(GoStringField {
                            field: "Alert.generatorURL",
                            go_type: "strfmt.URI",
                            is_ptr: false,
                            target: &mut out.generator_url,
                        })?;
                    } else {
                        let _: serde::de::IgnoredAny = map.next_value()?;
                    }
                }
                Ok(out)
            }
            fn visit_bool<E: serde::de::Error>(
                self,
                _: bool,
            ) -> std::result::Result<WirePostableAlert, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "bool",
                    "",
                    "models.PostableAlert",
                )))
            }
            fn visit_i64<E: serde::de::Error>(
                self,
                _: i64,
            ) -> std::result::Result<WirePostableAlert, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.PostableAlert",
                )))
            }
            fn visit_u64<E: serde::de::Error>(
                self,
                _: u64,
            ) -> std::result::Result<WirePostableAlert, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.PostableAlert",
                )))
            }
            fn visit_f64<E: serde::de::Error>(
                self,
                _: f64,
            ) -> std::result::Result<WirePostableAlert, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.PostableAlert",
                )))
            }
            fn visit_str<E: serde::de::Error>(
                self,
                _: &str,
            ) -> std::result::Result<WirePostableAlert, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "string",
                    "",
                    "models.PostableAlert",
                )))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<WirePostableAlert, A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "array",
                    "",
                    "models.PostableAlert",
                )))
            }
        }
        d.deserialize_any(V)
    }
}

struct WirePostableAlerts(Vec<Option<WirePostableAlert>>);

impl<'de> serde::Deserialize<'de> for WirePostableAlerts {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = WirePostableAlerts;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("alerts array or null")
            }
            fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<WirePostableAlerts, E> {
                // Go models.PostableAlerts is a slice; top-level null binds nil slice (empty batch).
                Ok(WirePostableAlerts(Vec::new()))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<WirePostableAlerts, A::Error> {
                let mut items = Vec::new();
                while let Some(elem) = seq.next_element::<Option<WirePostableAlert>>()? {
                    items.push(elem);
                }
                Ok(WirePostableAlerts(items))
            }
            fn visit_bool<E: serde::de::Error>(
                self,
                _: bool,
            ) -> std::result::Result<WirePostableAlerts, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "bool",
                    "",
                    "models.PostableAlerts",
                )))
            }
            fn visit_i64<E: serde::de::Error>(
                self,
                _: i64,
            ) -> std::result::Result<WirePostableAlerts, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.PostableAlerts",
                )))
            }
            fn visit_u64<E: serde::de::Error>(
                self,
                _: u64,
            ) -> std::result::Result<WirePostableAlerts, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.PostableAlerts",
                )))
            }
            fn visit_f64<E: serde::de::Error>(
                self,
                _: f64,
            ) -> std::result::Result<WirePostableAlerts, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.PostableAlerts",
                )))
            }
            fn visit_str<E: serde::de::Error>(
                self,
                _: &str,
            ) -> std::result::Result<WirePostableAlerts, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "string",
                    "",
                    "models.PostableAlerts",
                )))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<WirePostableAlerts, A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "object",
                    "",
                    "models.PostableAlerts",
                )))
            }
        }
        d.deserialize_any(V)
    }
}

#[derive(Default)]
struct WireMatcher {
    is_equal: Option<bool>,
    is_regex: Option<bool>,
    name: Option<String>,
    value: Option<String>,
}

impl<'de> serde::Deserialize<'de> for WireMatcher {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = WireMatcher;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("matcher object")
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<WireMatcher, A::Error> {
                let mut out = WireMatcher::default();
                while let Some(key) = map.next_key::<String>()? {
                    if key.eq_ignore_ascii_case("isEqual") {
                        map.next_value_seed(GoBoolPtrField {
                            field: "Matcher.isEqual",
                            target: &mut out.is_equal,
                        })?;
                    } else if key.eq_ignore_ascii_case("isRegex") {
                        map.next_value_seed(GoBoolPtrField {
                            field: "Matcher.isRegex",
                            target: &mut out.is_regex,
                        })?;
                    } else if key.eq_ignore_ascii_case("name") {
                        map.next_value_seed(GoStringField {
                            field: "Matcher.name",
                            go_type: "string",
                            is_ptr: true,
                            target: &mut out.name,
                        })?;
                    } else if key.eq_ignore_ascii_case("value") {
                        map.next_value_seed(GoStringField {
                            field: "Matcher.value",
                            go_type: "string",
                            is_ptr: true,
                            target: &mut out.value,
                        })?;
                    } else {
                        let _: serde::de::IgnoredAny = map.next_value()?;
                    }
                }
                Ok(out)
            }
            fn visit_bool<E: serde::de::Error>(
                self,
                _: bool,
            ) -> std::result::Result<WireMatcher, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "bool",
                    "",
                    "models.Matcher",
                )))
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> std::result::Result<WireMatcher, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.Matcher",
                )))
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> std::result::Result<WireMatcher, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.Matcher",
                )))
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> std::result::Result<WireMatcher, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.Matcher",
                )))
            }
            fn visit_str<E: serde::de::Error>(
                self,
                _: &str,
            ) -> std::result::Result<WireMatcher, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "string",
                    "",
                    "models.Matcher",
                )))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<WireMatcher, A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "array",
                    "",
                    "models.Matcher",
                )))
            }
        }
        d.deserialize_any(V)
    }
}

struct GoMatchersField<'a>(&'a mut Option<Vec<Option<WireMatcher>>>);

impl<'de> serde::de::DeserializeSeed<'de> for GoMatchersField<'_> {
    type Value = ();
    fn deserialize<D: serde::Deserializer<'de>>(self, d: D) -> std::result::Result<(), D::Error> {
        struct V<'a>(&'a mut Option<Vec<Option<WireMatcher>>>);
        impl<'de> serde::de::Visitor<'de> for V<'_> {
            type Value = ();
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("matchers array or null")
            }
            fn visit_unit<E: serde::de::Error>(self) -> std::result::Result<(), E> {
                *self.0 = None;
                Ok(())
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                mut seq: A,
            ) -> std::result::Result<(), A::Error> {
                let mut items = Vec::new();
                while let Some(elem) = seq.next_element::<Option<WireMatcher>>()? {
                    items.push(elem);
                }
                *self.0 = Some(items);
                Ok(())
            }
            fn visit_bool<E: serde::de::Error>(self, _: bool) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "bool",
                    "Silence.matchers",
                    "models.Matchers",
                )))
            }
            fn visit_i64<E: serde::de::Error>(self, _: i64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "Silence.matchers",
                    "models.Matchers",
                )))
            }
            fn visit_u64<E: serde::de::Error>(self, _: u64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "Silence.matchers",
                    "models.Matchers",
                )))
            }
            fn visit_f64<E: serde::de::Error>(self, _: f64) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "Silence.matchers",
                    "models.Matchers",
                )))
            }
            fn visit_str<E: serde::de::Error>(self, _: &str) -> std::result::Result<(), E> {
                Err(E::custom(go_unmarshal_type_err(
                    "string",
                    "Silence.matchers",
                    "models.Matchers",
                )))
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<(), A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "object",
                    "Silence.matchers",
                    "models.Matchers",
                )))
            }
        }
        d.deserialize_any(V(self.0))
    }
}

#[derive(Default)]
struct WirePostableSilence {
    id: Option<String>,
    annotations: Option<std::collections::BTreeMap<String, String>>,
    comment: Option<String>,
    created_by: Option<String>,
    ends_at: Option<chrono::DateTime<chrono::Utc>>,
    matchers: Option<Vec<Option<WireMatcher>>>,
    starts_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl<'de> serde::Deserialize<'de> for WirePostableSilence {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        struct V;
        impl<'de> serde::de::Visitor<'de> for V {
            type Value = WirePostableSilence;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("silence object or null")
            }
            fn visit_unit<E: serde::de::Error>(
                self,
            ) -> std::result::Result<WirePostableSilence, E> {
                // Go decodes top-level null into zero PostableSilence, which then fails
                // required-field validation (comment in body is required, 422/602).
                Ok(WirePostableSilence::default())
            }
            fn visit_map<A: serde::de::MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<WirePostableSilence, A::Error> {
                let mut out = WirePostableSilence::default();
                while let Some(key) = map.next_key::<String>()? {
                    if key.eq_ignore_ascii_case("id") {
                        map.next_value_seed(GoStringField {
                            field: "PostableSilence.id",
                            go_type: "string",
                            is_ptr: false,
                            target: &mut out.id,
                        })?;
                    } else if key.eq_ignore_ascii_case("annotations") {
                        map.next_value_seed(GoLabelSetField {
                            field: "Silence.annotations",
                            target: &mut out.annotations,
                        })?;
                    } else if key.eq_ignore_ascii_case("comment") {
                        map.next_value_seed(GoStringField {
                            field: "Silence.comment",
                            go_type: "string",
                            is_ptr: true,
                            target: &mut out.comment,
                        })?;
                    } else if key.eq_ignore_ascii_case("createdBy") {
                        map.next_value_seed(GoStringField {
                            field: "Silence.createdBy",
                            go_type: "string",
                            is_ptr: true,
                            target: &mut out.created_by,
                        })?;
                    } else if key.eq_ignore_ascii_case("endsAt") {
                        map.next_value_seed(GoDateTimeField {
                            field: "Silence.endsAt",
                            is_ptr: true,
                            target: &mut out.ends_at,
                        })?;
                    } else if key.eq_ignore_ascii_case("matchers") {
                        map.next_value_seed(GoMatchersField(&mut out.matchers))?;
                    } else if key.eq_ignore_ascii_case("startsAt") {
                        map.next_value_seed(GoDateTimeField {
                            field: "Silence.startsAt",
                            is_ptr: true,
                            target: &mut out.starts_at,
                        })?;
                    } else {
                        let _: serde::de::IgnoredAny = map.next_value()?;
                    }
                }
                Ok(out)
            }
            fn visit_bool<E: serde::de::Error>(
                self,
                _: bool,
            ) -> std::result::Result<WirePostableSilence, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "bool",
                    "",
                    "models.PostableSilence",
                )))
            }
            fn visit_i64<E: serde::de::Error>(
                self,
                _: i64,
            ) -> std::result::Result<WirePostableSilence, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.PostableSilence",
                )))
            }
            fn visit_u64<E: serde::de::Error>(
                self,
                _: u64,
            ) -> std::result::Result<WirePostableSilence, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.PostableSilence",
                )))
            }
            fn visit_f64<E: serde::de::Error>(
                self,
                _: f64,
            ) -> std::result::Result<WirePostableSilence, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "number",
                    "",
                    "models.PostableSilence",
                )))
            }
            fn visit_str<E: serde::de::Error>(
                self,
                _: &str,
            ) -> std::result::Result<WirePostableSilence, E> {
                Err(E::custom(go_unmarshal_type_err(
                    "string",
                    "",
                    "models.PostableSilence",
                )))
            }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(
                self,
                _: A,
            ) -> std::result::Result<WirePostableSilence, A::Error> {
                Err(serde::de::Error::custom(go_unmarshal_type_err(
                    "array",
                    "",
                    "models.PostableSilence",
                )))
            }
        }
        d.deserialize_any(V)
    }
}

/// Go `json.NewDecoder(reader).Decode(&target)`: skip leading JSON whitespace
/// (space/tab/CR/LF only), return `Ok(None)` on EOF, otherwise decode exactly ONE
/// JSON value without requiring EOF afterward.
fn decode_single_json_value<T: for<'de> serde::Deserialize<'de>>(
    body: &[u8],
    param_name: &str,
) -> std::result::Result<Option<T>, Box<Response>> {
    let start = body.iter().position(|&b| !is_go_json_space(b));
    let Some(start) = start else {
        return Ok(None);
    };
    let trimmed = &body[start..];
    // Go json.Decoder.Decode first scans & validates syntax of the single JSON value
    // before unmarshaling into the typed target (so "{not json" produces a syntax
    // error even when the target expects an array).
    let mut syntax_de = serde_json::Deserializer::from_slice(trimmed);
    if let Err(err) = <serde::de::IgnoredAny as serde::Deserialize>::deserialize(&mut syntax_de) {
        let reason = format_go_json_error(trimmed, &err);
        return Err(Box::new(openapi_error(
            StatusCode::BAD_REQUEST,
            400,
            format!("parsing {param_name} body from \"\" failed, because {reason}"),
        )));
    }
    let mut de = serde_json::Deserializer::from_slice(trimmed);
    match T::deserialize(&mut de) {
        Ok(val) => Ok(Some(val)),
        Err(err) => {
            let reason = format_go_json_error(trimmed, &err);
            Err(Box::new(openapi_error(
                StatusCode::BAD_REQUEST,
                400,
                format!("parsing {param_name} body from \"\" failed, because {reason}"),
            )))
        }
    }
}

fn validate_wire_alerts(items: &[Option<WirePostableAlert>]) -> Option<Response> {
    // Go PostableAlerts.Validate -> PostableAlert.Validate -> Alert.Validate:
    // check generatorURL format then required labels, emitting first violation.
    for (i, item) in items.iter().enumerate() {
        let Some(a) = item else {
            continue;
        };
        if let Some(url) = &a.generator_url {
            if !url.is_empty() && !is_request_uri(url) {
                return Some(openapi_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    601,
                    format!("{i}.generatorURL in body must be of type uri: {url:?}"),
                ));
            }
        }
        if a.labels.is_none() {
            return Some(openapi_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                602,
                format!("{i}.labels in body is required"),
            ));
        }
    }
    None
}

fn validate_wire_silence(s: &WirePostableSilence) -> Option<Response> {
    // Go Silence.Validate field order (models/silence.go:64-94) flattened by
    // errors.ServeError to the first leaf violation.
    if s.comment.is_none() {
        return Some(openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            602,
            "comment in body is required",
        ));
    }
    if s.created_by.is_none() {
        return Some(openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            602,
            "createdBy in body is required",
        ));
    }
    if s.ends_at.is_none() {
        return Some(openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            602,
            "endsAt in body is required",
        ));
    }
    match &s.matchers {
        None => {
            return Some(openapi_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                602,
                "matchers in body is required",
            ));
        }
        Some(items) if items.is_empty() => {
            return Some(openapi_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                612,
                "matchers in body should have at least 1 items",
            ));
        }
        Some(items) => {
            for (i, item) in items.iter().enumerate() {
                let Some(m) = item else {
                    continue;
                };
                if m.is_regex.is_none() {
                    return Some(openapi_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        602,
                        format!("matchers.{i}.isRegex in body is required"),
                    ));
                }
                if m.name.is_none() {
                    return Some(openapi_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        602,
                        format!("matchers.{i}.name in body is required"),
                    ));
                }
                if m.value.is_none() {
                    return Some(openapi_error(
                        StatusCode::UNPROCESSABLE_ENTITY,
                        602,
                        format!("matchers.{i}.value in body is required"),
                    ));
                }
            }
        }
    }
    if s.starts_at.is_none() {
        return Some(openapi_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            602,
            "startsAt in body is required",
        ));
    }
    None
}

/// `BindValidRequest` negotiation for routes that do not bind a body. The
/// body's content type is validated first (415/400) and acts as the default
/// offer; otherwise the request is negotiated against `*/*`. Uses the same
/// streaming `HasBody` probe as the body-binding POST routes.
async fn check_request_negotiation(req: axum::extract::Request) -> Option<Response> {
    let headers = req.headers().clone();
    let (has_body, _body) = match peek_request_body(req).await {
        Ok(v) => v,
        Err(resp) => return Some(*resp),
    };
    if has_body {
        if let Some(resp) = check_json_content_type_header(&headers) {
            return Some(resp);
        }
    }
    check_accept_for_body(&headers, has_body)
}

pub fn router<E: Engine + 'static>(engine: Arc<E>) -> Router {
    Router::new()
        .route("/", get(|| async { StatusCode::OK }))
        // Go api/v1_deprecation_router.go: 410 Gone JSON on all removed v1 routes.
        .route("/api/v1/status", get(v1_deprecated))
        .route("/api/v1/receivers", get(v1_deprecated))
        .route("/api/v1/alerts", get(v1_deprecated).post(v1_deprecated))
        .route("/api/v1/silences", get(v1_deprecated).post(v1_deprecated))
        .route(
            "/api/v1/silence/:sid",
            get(v1_deprecated).delete(v1_deprecated),
        )
        .route(
            "/api/v2/alerts",
            get(get_alerts::<E>).post(post_alerts::<E>),
        )
        .route("/api/v2/alerts/groups", get(get_alert_groups::<E>))
        .route(
            "/api/v2/silences",
            get(get_silences::<E>).post(post_silences::<E>),
        )
        .route(
            "/api/v2/silence/:id",
            get(get_silence::<E>).delete(delete_silence::<E>),
        )
        .route("/api/v2/receivers", get(get_receivers::<E>))
        .route("/api/v2/status", get(get_status::<E>))
        .with_state(engine)
        .layer(from_fn(cors_and_cache_headers))
}

/// Go `api/v2.NewAPI`: `cors.Default().Handler(setResponseHeaders(handler))`.
/// Simple requests get `Vary: Origin`, `Access-Control-Allow-Origin: *`
/// and `Cache-Control: no-store`; preflight requests are answered directly
/// (without `Cache-Control`, because they never reach setResponseHeaders).
async fn cors_and_cache_headers(req: axum::extract::Request, next: Next) -> Response {
    let method = req.method().as_str().to_string();
    let origin = req
        .headers()
        .get(header::ORIGIN)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let request_method = req
        .headers()
        .get(header::ACCESS_CONTROL_REQUEST_METHOD)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_string();
    let is_preflight = req.method() == axum::http::Method::OPTIONS && !request_method.is_empty();

    if is_preflight {
        let request_header_values: Vec<HeaderValue> = req
            .headers()
            .get_all(header::ACCESS_CONTROL_REQUEST_HEADERS)
            .iter()
            .cloned()
            .collect();
        let request_headers_found = !request_header_values.is_empty();
        let request_header_text: Vec<String> = request_header_values
            .iter()
            .map(|value| String::from_utf8_lossy(value.as_bytes()).into_owned())
            .collect();
        let mut response = Response::new(axum::body::Body::empty());
        *response.status_mut() = StatusCode::NO_CONTENT;
        let headers = response.headers_mut();
        headers.insert(
            header::VARY,
            HeaderValue::from_static(
                "Origin, Access-Control-Request-Method, Access-Control-Request-Headers",
            ),
        );
        if !origin.is_empty()
            && method_allowed(&request_method)
            && cors_default_allows_headers(&request_header_text)
        {
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_ORIGIN,
                HeaderValue::from_static("*"),
            );
            headers.insert(
                header::ACCESS_CONTROL_ALLOW_METHODS,
                HeaderValue::from_str(&request_method)
                    .unwrap_or_else(|_| HeaderValue::from_static("")),
            );
            if request_headers_found
                && request_header_values
                    .first()
                    .is_some_and(|value| !value.as_bytes().is_empty())
            {
                for value in request_header_values {
                    headers.append(header::ACCESS_CONTROL_ALLOW_HEADERS, value);
                }
            }
        }
        return response;
    }

    let mut response = next.run(req).await;
    let headers = response.headers_mut();
    if !headers.contains_key(header::VARY) {
        headers.insert(header::VARY, HeaderValue::from_static("Origin"));
    } else if !headers
        .get_all(header::VARY)
        .iter()
        .any(|value| value.as_bytes().eq_ignore_ascii_case(b"origin"))
    {
        headers.append(header::VARY, HeaderValue::from_static("Origin"));
    }
    if !origin.is_empty() && method_allowed(&method) {
        headers.insert(
            header::ACCESS_CONTROL_ALLOW_ORIGIN,
            HeaderValue::from_static("*"),
        );
    }
    if !headers.contains_key(header::CACHE_CONTROL) {
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    response
}

fn method_allowed(method: &str) -> bool {
    matches!(method, "GET" | "POST" | "HEAD")
}

/// rs/cors internal.SortedSet.Accepts for the default allowed-header set
/// (accept, content-type, x-requested-with). It consumes each header value in
/// bounded chunks, tolerates at most 16 empty list elements, trims at most one
/// leading/trailing OWS byte, and requires names to be unique and in the
/// sorted-set's lexicographical order.
fn cors_default_allows_headers(values: &[String]) -> bool {
    const ALLOWED: &[&str] = &["accept", "content-type", "x-requested-with"];
    const MAX_OWS_BYTES: usize = 1;
    const MAX_EMPTY_ELEMENTS: usize = 16;
    const MAX_LEN: usize = MAX_OWS_BYTES + "x-requested-with".len() + MAX_OWS_BYTES + 1;

    let mut pos_of_last_name_seen: Option<usize> = None;
    let mut empty_elements = 0usize;
    for value in values {
        let mut rest = value.as_str();
        loop {
            // cutAtComma: inspect at most MAX_LEN bytes so long hostile names
            // cannot force unbounded work per iteration.
            let end = rest.len().min(MAX_LEN);
            let (mut name, after, comma_found) =
                match rest.as_bytes()[..end].iter().position(|byte| *byte == b',') {
                    Some(index) => (&rest[..index], &rest[index + 1..], true),
                    None => (rest, "", false),
                };
            // trimOWS: remove right then left OWS, rejecting more than one.
            let right_trimmed = name.trim_end_matches([' ', '\t']);
            if name.len() - right_trimmed.len() > MAX_OWS_BYTES {
                return false;
            }
            name = right_trimmed;
            let left_trimmed = name.trim_start_matches([' ', '\t']);
            if name.len() - left_trimmed.len() > MAX_OWS_BYTES {
                return false;
            }
            name = left_trimmed;

            if name.is_empty() {
                empty_elements += 1;
                if empty_elements > MAX_EMPTY_ELEMENTS {
                    return false;
                }
                if !comma_found {
                    break;
                }
                rest = after;
                continue;
            }
            let Some(position) = ALLOWED.iter().position(|allowed| *allowed == name) else {
                return false;
            };
            if pos_of_last_name_seen.is_some_and(|last| position <= last) {
                return false;
            }
            pos_of_last_name_seen = Some(position);
            if !comma_found {
                break;
            }
            rest = after;
        }
    }
    true
}
async fn get_alerts<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
    req: axum::extract::Request,
) -> Response {
    if let Some(resp) = check_request_negotiation(req).await {
        return resp;
    }
    match e.alerts(AlertQuery::from_query(q.as_deref())).await {
        Ok(v) => json_body(v),
        Err(err) => err.into_response(),
    }
}
async fn post_alerts<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    req: axum::extract::Request,
) -> Response {
    let req_headers = req.headers().clone();
    let (body, has_body) = match extract_json_body(req).await {
        Ok(v) => v,
        Err(resp) => return *resp,
    };
    // Go middleware/context.go: a body's content type is the default offer,
    // so POSTs with a body never fail Accept negotiation.
    if let Some(resp) = check_accept_for_body(&req_headers, has_body) {
        return resp;
    }
    let wire = match decode_single_json_value::<WirePostableAlerts>(&body, "alerts") {
        Ok(Some(w)) => w.0,
        Ok(None) => {
            return openapi_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                602,
                "alerts in body is required",
            );
        }
        Err(resp) => return *resp,
    };
    if let Some(resp) = validate_wire_alerts(&wire) {
        return resp;
    }
    let alerts: Vec<PostableAlert> = wire
        .into_iter()
        .flatten()
        .map(|a| PostableAlert {
            labels: a.labels.unwrap_or_default(),
            annotations: a.annotations.unwrap_or_default(),
            starts_at: a.starts_at,
            ends_at: a.ends_at,
            generator_url: a.generator_url.unwrap_or_default(),
        })
        .collect();
    match e.post_alerts(alerts).await {
        Ok(()) => StatusCode::OK.into_response(),
        Err(err) => err.into_response(),
    }
}
async fn get_alert_groups<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
    req: axum::extract::Request,
) -> Response {
    if let Some(resp) = check_request_negotiation(req).await {
        return resp;
    }
    match e
        .alert_groups(AlertQuery::from_groups_query(q.as_deref()))
        .await
    {
        Ok(v) => json_body(v),
        Err(err) => err.into_response(),
    }
}
async fn get_silences<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
    req: axum::extract::Request,
) -> Response {
    if let Some(resp) = check_request_negotiation(req).await {
        return resp;
    }
    match e.silences(SilenceQuery::from_query(q.as_deref())).await {
        Ok(v) => json_body(v),
        Err(err) => err.into_response(),
    }
}
async fn get_silence<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Path(id): Path<String>,
    req: axum::extract::Request,
) -> Response {
    if let Some(resp) = check_request_negotiation(req).await {
        return resp;
    }
    if let Some(resp) = validate_uuid_path(&id) {
        return resp;
    }
    match e.silence(id).await {
        Ok(s) => json_body(s),
        Err(err) => err.into_response(),
    }
}
async fn post_silences<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    req: axum::extract::Request,
) -> Response {
    let req_headers = req.headers().clone();
    let (body, has_body) = match extract_json_body(req).await {
        Ok(v) => v,
        Err(resp) => return *resp,
    };
    if let Some(resp) = check_accept_for_body(&req_headers, has_body) {
        return resp;
    }
    let wire = match decode_single_json_value::<WirePostableSilence>(&body, "silence") {
        Ok(Some(w)) => w,
        Ok(None) => {
            return openapi_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                602,
                "silence in body is required",
            );
        }
        Err(resp) => return *resp,
    };
    if let Some(resp) = validate_wire_silence(&wire) {
        return resp;
    }
    let silence = PostableSilence {
        id: wire.id.unwrap_or_default(),
        silence: Silence {
            matchers: wire
                .matchers
                .unwrap_or_default()
                .into_iter()
                .flatten()
                .map(|m| Matcher {
                    name: m.name.unwrap_or_default(),
                    value: m.value.unwrap_or_default(),
                    is_regex: m.is_regex.unwrap_or(false),
                    is_equal: m.is_equal.unwrap_or(true),
                })
                .collect(),
            starts_at: wire.starts_at.unwrap(),
            ends_at: wire.ends_at.unwrap(),
            created_by: wire.created_by.unwrap_or_default(),
            comment: wire.comment.unwrap_or_default(),
            annotations: wire.annotations.unwrap_or_default(),
        },
    };
    match e.set_silence(silence).await {
        Ok(silence_id) => json_body(SilenceID { silence_id }),
        Err(err) => err.into_response(),
    }
}
async fn delete_silence<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    Path(id): Path<String>,
    req: axum::extract::Request,
) -> Response {
    if let Some(resp) = check_request_negotiation(req).await {
        return resp;
    }
    if let Some(resp) = validate_uuid_path(&id) {
        return resp;
    }
    match e.delete_silence(id).await {
        Ok(()) => StatusCode::OK.into_response(),
        Err(err) => err.into_response(),
    }
}
async fn get_receivers<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    RawQuery(q): RawQuery,
    req: axum::extract::Request,
) -> Response {
    if let Some(resp) = check_request_negotiation(req).await {
        return resp;
    }
    let pairs = query_pairs(q.as_deref());
    match e.receivers(values(&pairs, "receiver_matchers")).await {
        Ok(v) => json_body(v),
        Err(err) => err.into_response(),
    }
}
async fn get_status<E: Engine + 'static>(
    State(e): State<Arc<E>>,
    req: axum::extract::Request,
) -> Response {
    if let Some(resp) = check_request_negotiation(req).await {
        return resp;
    }
    match e.status().await {
        Ok(v) => json_body(v),
        Err(err) => err.into_response(),
    }
}

#[derive(Debug, Default, Deserialize)]
pub struct ReceiverQuery {
    #[serde(default, rename = "receiver_matchers")]
    pub receiver_matchers: Vec<String>,
}

pub fn to_gettable(
    alert: &crate::provider::Alert,
    silenced_by: Vec<String>,
    inhibited_by: Vec<String>,
    receivers: Vec<String>,
    muted_by: Vec<String>,
) -> GettableAlert {
    let state = if !silenced_by.is_empty() || !inhibited_by.is_empty() || !muted_by.is_empty() {
        "suppressed"
    } else {
        "active"
    };
    GettableAlert {
        labels: alert.labels.clone(),
        annotations: alert.annotations.clone(),
        starts_at: alert.starts_at,
        ends_at: alert.ends_at,
        generator_url: alert.generator_url.clone(),
        fingerprint: alert.fingerprint().to_string(),
        status: AlertStatus {
            state: state.into(),
            silenced_by,
            inhibited_by,
            muted_by,
        },
        receivers: receivers
            .into_iter()
            .map(|name| ReceiverReference { name })
            .collect(),
        updated_at: alert.updated_at,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::{TimeZone, Utc};
    #[derive(Clone, Default)]
    struct E {
        delete_calls: Arc<std::sync::atomic::AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl Engine for E {
        async fn alerts(&self, _: AlertQuery) -> Result<Vec<GettableAlert>> {
            Ok(vec![])
        }
        async fn post_alerts(&self, _: Vec<PostableAlert>) -> Result<()> {
            Ok(())
        }
        async fn alert_groups(&self, _: AlertQuery) -> Result<Vec<AlertGroup>> {
            Ok(vec![])
        }
        async fn silences(&self, _: SilenceQuery) -> Result<Vec<GettableSilence>> {
            Ok(vec![])
        }
        async fn silence(&self, _: String) -> Result<GettableSilence> {
            Err(ApiError::NotFound("silence".into()))
        }
        async fn set_silence(&self, _: PostableSilence) -> Result<String> {
            Ok("id".into())
        }
        async fn delete_silence(&self, _: String) -> Result<()> {
            self.delete_calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Ok(())
        }
        async fn receivers(&self, _: Vec<String>) -> Result<Vec<Receiver>> {
            Ok(vec![Receiver {
                name: "r".into(),
                labels: Default::default(),
            }])
        }
        async fn status(&self) -> Result<AlertmanagerStatus> {
            Ok(AlertmanagerStatus {
                cluster: ClusterStatus {
                    name: String::new(),
                    status: "disabled".into(),
                    peers: vec![],
                },
                version_info: VersionInfo {
                    version: "0.34.1".into(),
                    revision: String::new(),
                    branch: String::new(),
                    build_user: String::new(),
                    build_date: String::new(),
                    go_version: String::new(),
                },
                config: Config {
                    original: String::new(),
                },
                uptime: Utc::now(),
            })
        }
    }
    #[tokio::test]
    async fn router_serves_receivers_and_status() {
        use tower::ServiceExt;
        let app = router(Arc::new(E::default()));
        let response = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v2/receivers")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let response = app
            .oneshot(
                axum::http::Request::builder()
                    .uri("/api/v2/status")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let _ = Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0);
    }

    #[tokio::test]
    async fn v1_routes_return_410_gone_deprecation_json() {
        use tower::ServiceExt;

        // F68/F69: capture tracing WARN events and compare against independent Go bytes literal.
        #[derive(Default)]
        struct WarnCapture(std::sync::Mutex<Vec<(tracing::Level, String)>>);
        impl tracing::Subscriber for WarnCapture {
            fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
                tracing::span::Id::from_u64(1)
            }
            fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
            fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
            fn event(&self, event: &tracing::Event<'_>) {
                struct Vis(String);
                impl tracing::field::Visit for Vis {
                    fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
                        use std::fmt::Write;
                        let _ = write!(self.0, "{}={:?};", f.name(), v);
                    }
                    fn record_str(&mut self, f: &tracing::field::Field, v: &str) {
                        use std::fmt::Write;
                        let _ = write!(self.0, "{}={};", f.name(), v);
                    }
                }
                let mut vis = Vis(String::new());
                event.record(&mut vis);
                self.0
                    .lock()
                    .unwrap()
                    .push((*event.metadata().level(), vis.0));
            }
            fn enter(&self, _: &tracing::span::Id) {}
            fn exit(&self, _: &tracing::span::Id) {}
        }

        const EXPECTED_GO_V1_BODY: &[u8] = b"{\"status\":\"deprecated\",\"error\":\"The Alertmanager v1 API was deprecated in version 0.16.0 and is removed as of version 0.27.0 - please use the equivalent route in the v2 API\"}\n";
        let capture = Arc::new(WarnCapture::default());
        let app = router(Arc::new(E::default()));
        for (method, path) in [
            ("POST", "/api/v1/alerts"),
            ("GET", "/api/v1/alerts"),
            ("GET", "/api/v1/status"),
            ("GET", "/api/v1/receivers"),
            ("GET", "/api/v1/silences"),
            ("POST", "/api/v1/silences"),
            ("GET", "/api/v1/silence/abc"),
            ("DELETE", "/api/v1/silence/abc"),
        ] {
            let before = capture.0.lock().unwrap().len();
            let _guard = tracing::subscriber::set_default(Arc::clone(&capture));
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(path)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            drop(_guard);
            assert_eq!(resp.status(), StatusCode::GONE, "{method} {path}");
            assert_eq!(
                resp.headers()
                    .get(axum::http::header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok()),
                Some("application/json")
            );
            let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap();
            assert_eq!(bytes.as_ref(), EXPECTED_GO_V1_BODY, "{method} {path}");
            let events = capture.0.lock().unwrap();
            let found = events[before..].iter().any(|(lvl, msg)| {
                *lvl == tracing::Level::WARN
                    && msg.contains(&format!("path={path}"))
                    && msg.contains(&format!("method={method}"))
            });
            assert!(
                found,
                "expected WARN event with path={path} method={method}, got {:?}",
                &events[before..]
            );
        }
    }

    #[tokio::test]
    async fn v2_openapi_validation_status_codes_and_json_bodies() {
        use tower::ServiceExt;
        let app = router(Arc::new(E::default()));

        let post_raw = |uri: &str, ct: Option<&str>, body: &str| {
            let app = app.clone();
            let uri = uri.to_string();
            let ct = ct.map(str::to_string);
            let body = body.to_string();
            async move {
                let mut builder = axum::http::Request::builder().method("POST").uri(uri);
                if let Some(ct) = ct {
                    builder = builder.header("content-type", ct);
                }
                let resp = app
                    .oneshot(builder.body(axum::body::Body::from(body)).unwrap())
                    .await
                    .unwrap();
                let status = resp.status();
                let content_type = resp
                    .headers()
                    .get("content-type")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap();
                (
                    status,
                    content_type,
                    String::from_utf8(bytes.to_vec()).unwrap(),
                )
            }
        };

        // 1. Exact raw bytes (no trailing newline, exact Go encoding/json diagnostic)
        // on malformed JSON for both POST /api/v2/alerts and POST /api/v2/silences (F10, F28, F29).
        let (st, ct, raw) = post_raw("/api/v2/alerts", Some("application/json"), "{not json").await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(ct.as_deref(), Some("application/json"));
        assert_eq!(
            raw,
            r#"{"code":400,"message":"parsing alerts body from \"\" failed, because invalid character 'n' looking for beginning of object key string"}"#
        );
        let (st, ct, raw) =
            post_raw("/api/v2/silences", Some("application/json"), "{not json").await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(ct.as_deref(), Some("application/json"));
        assert_eq!(
            raw,
            r#"{"code":400,"message":"parsing silence body from \"\" failed, because invalid character 'n' looking for beginning of object key string"}"#
        );

        // 2. Content-Type validation runs BEFORE JSON decoding & body buffering (F2, F29, F34, F38).
        for uri in ["/api/v2/alerts", "/api/v2/silences"] {
            // Unsupported Content-Type with INVALID JSON body -> still 415 (proves check runs before decode).
            let (st, ct, raw) = post_raw(uri, Some("text/plain"), "{not valid json").await;
            assert_eq!(st, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{uri}");
            assert_eq!(ct.as_deref(), Some("application/json"));
            assert_eq!(
                raw,
                r#"{"code":415,"message":"unsupported media type \"text/plain\", only [application/json] are allowed"}"#
            );
            // Missing Content-Type with invalid JSON body -> defaults to application/octet-stream -> 415.
            let (st, _, raw) = post_raw(uri, None, "{not valid json").await;
            assert_eq!(st, StatusCode::UNSUPPORTED_MEDIA_TYPE, "{uri} missing ct");
            assert_eq!(
                raw,
                r#"{"code":415,"message":"unsupported media type \"application/octet-stream\", only [application/json] are allowed"}"#
            );
            // Malformed Content-Type parameter -> 400 parse error BEFORE binding (F2/F29).
            let (st, _, raw) = post_raw(uri, Some("application/json; charset"), "[]").await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{uri} malformed param");
            assert_eq!(
                raw,
                r#"{"code":400,"message":"parsing Content-Type header from \"application/json; charset\" failed, because mime: invalid media parameter"}"#
            );
            // Invalid subtype -> 400 parse error (not 415).
            let (st, _, raw) = post_raw(uri, Some("application/"), "[]").await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{uri} invalid subtype");
            assert_eq!(
                raw,
                r#"{"code":400,"message":"parsing Content-Type header from \"application/\" failed, because mime: expected token after slash"}"#
            );
            // Oversized (>2 MiB) text/plain POST -> 415 BEFORE body limit rejection (F34).
            let big = "x".repeat(MAX_POST_BODY_BYTES + 1024);
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri(uri)
                        .header("content-type", "text/plain")
                        .header("content-length", big.len().to_string())
                        .body(axum::body::Body::from(big))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "{uri} oversized text/plain"
            );
        }
        // F1: Go mime/mediatype.go spacing, duplicate params, and bare-token validation.
        for ct in [
            "application/json; charset=utf-8",
            "application/json; charset = utf-8",
            "application/json; charset=utf-8; charset=utf-8",
            r#"application/json; charset="utf-8"; charset=utf-8"#,
        ] {
            let (st, _, raw) = post_raw("/api/v2/alerts", Some(ct), "[]").await;
            assert_eq!(st, StatusCode::OK, "expected 200 for {ct:?}, got {raw}");
        }
        let (st, _, raw) = post_raw("/api/v2/alerts", Some("application /json"), "[]").await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "space before slash must fail: {raw}"
        );
        assert_eq!(
            raw,
            r#"{"code":400,"message":"parsing Content-Type header from \"application /json\" failed, because mime: expected slash after first token"}"#
        );
        let (st, _, raw) = post_raw(
            "/api/v2/alerts",
            Some("application/json; charset=utf-8; charset=latin1"),
            "[]",
        )
        .await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "conflicting duplicate param must fail: {raw}"
        );
        assert_eq!(
            raw,
            r#"{"code":400,"message":"parsing Content-Type header from \"application/json; charset=utf-8; charset=latin1\" failed, because mime: duplicate parameter name"}"#
        );
        let (st, _, raw) = post_raw("/api/v2/alerts", Some("text"), "[]").await;
        assert_eq!(
            st,
            StatusCode::BAD_REQUEST,
            "bare token has no subtype -> 400: {raw}"
        );
        assert_eq!(
            raw,
            r#"{"code":400,"message":"parsing Content-Type header from \"text\" failed, because mediatype: malformed: \"text\" has no subtype"}"#
        );

        // 3. Empty / JSON-whitespace-only -> 422 code 602; form-feed & truncated -> 400 (F5, F30, F35).
        for (uri, field) in [
            ("/api/v2/alerts", "alerts"),
            ("/api/v2/silences", "silence"),
        ] {
            for body in ["", "   \t\r\n "] {
                let (st, _, raw) = post_raw(uri, Some("application/json"), body).await;
                assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY, "{uri} {body:?}");
                assert_eq!(
                    raw,
                    format!(r#"{{"code":602,"message":"{field} in body is required"}}"#)
                );
            }
            // Form feed is NOT JSON whitespace in Go -> 400 syntax error.
            let (st, _, raw) = post_raw(uri, Some("application/json"), "\x0c").await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{uri} form feed");
            assert!(raw.contains(&format!("parsing {field} body")), "{raw}");
            // Truncated nonempty JSON -> Go stream decoder "unexpected EOF".
            let (st, _, raw) = post_raw(uri, Some("application/json"), "{").await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{uri} truncated");
            assert_eq!(
                raw,
                format!(
                    r#"{{"code":400,"message":"parsing {field} body from \"\" failed, because unexpected EOF"}}"#
                )
            );
        }

        // 4. Alert OpenAPI schema validation, HTML escaping, valid URIs & element index order (F28, F32, F39).
        let (st, _, raw) = post_raw("/api/v2/alerts", Some("application/json"), "[{}]").await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            raw,
            r#"{"code":602,"message":"0.labels in body is required"}"#
        );
        // Second element (index 1) violates BOTH generatorURL (with '&' and '<') and missing labels;
        // generatorURL must be reported first with index 1 and Go HTML-escaped JSON bytes!
        let (st, _, raw) = post_raw(
            "/api/v2/alerts",
            Some("application/json"),
            r#"[{"labels":{"alertname":"ok"}},{"generatorURL":"bad&<url>"}]"#,
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            raw,
            r#"{"code":601,"message":"1.generatorURL in body must be of type uri: \"bad\u0026\u003curl\u003e\""}"#
        );
        // F2: Go net/url.ParseRequestURI acceptance (including schemeless rooted //path) & host rejection.
        for valid_uri in [
            "*",
            "/graph?g0.expr=%ZZ",
            "//service:tag/path",
            "https://host#@frag",
            "https://[fe80::1%25en0]:8080/path",
            "mailto:ops@example.com",
        ] {
            let body =
                format!(r#"[{{"labels":{{"alertname":"A"}},"generatorURL":{valid_uri:?}}}]"#);
            let (st, _, raw) = post_raw("/api/v2/alerts", Some("application/json"), &body).await;
            assert_eq!(
                st,
                StatusCode::OK,
                "expected valid URI {valid_uri:?}, got {raw}"
            );
        }
        for bad_uri in [
            "http://bad host/path",
            "http://%41/path",
            "http://bad user@host/path",
            ":missing-scheme",
        ] {
            let body = format!(r#"[{{"labels":{{"alertname":"A"}},"generatorURL":{bad_uri:?}}}]"#);
            let (st, _, raw) = post_raw("/api/v2/alerts", Some("application/json"), &body).await;
            assert_eq!(
                st,
                StatusCode::UNPROCESSABLE_ENTITY,
                "expected 422 for {bad_uri:?}, got {raw}"
            );
            assert!(
                raw.contains(r#""code":601"#),
                "expected code 601 for {bad_uri:?}, got {raw}"
            );
        }

        // 5. Typed-bind errors -> exact Go 400 parse error bodies on BOTH routes (F30, F31, F40).
        for (uri, body, expected) in [
            (
                "/api/v2/silences",
                r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"2099-01-01T00:00:00Z","endsAt":"2099-01-02T00:00:00Z","createdBy":123,"comment":"c"}"#,
                r#"{"code":400,"message":"parsing silence body from \"\" failed, because json: cannot unmarshal number into Go struct field Silence.createdBy of type string"}"#,
            ),
            (
                "/api/v2/silences",
                r#"{"matchers":"not-array","startsAt":"2099-01-01T00:00:00Z","endsAt":"2099-01-02T00:00:00Z","createdBy":"u","comment":"c"}"#,
                r#"{"code":400,"message":"parsing silence body from \"\" failed, because json: cannot unmarshal string into Go struct field Silence.matchers of type models.Matchers"}"#,
            ),
            (
                "/api/v2/silences",
                r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"not-a-date","endsAt":"2099-01-02T00:00:00Z","createdBy":"u","comment":"c"}"#,
                r#"{"code":400,"message":"parsing silence body from \"\" failed, because parsing time \"not-a-date\" as \"2006-01-02\": cannot parse \"not-a-date\" as \"2006\""}"#,
            ),
            (
                "/api/v2/alerts",
                r#"[{"labels":{"alertname":"A"},"startsAt":"not-a-date"}]"#,
                r#"{"code":400,"message":"parsing alerts body from \"\" failed, because parsing time \"not-a-date\" as \"2006-01-02\": cannot parse \"not-a-date\" as \"2006\""}"#,
            ),
        ] {
            let (st, _, raw) = post_raw(uri, Some("application/json"), body).await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{uri} {body}");
            assert_eq!(raw, expected);
        }

        // 6. Multiple missing silence fields ({}) -> first leaf violation only: comment (code 602) (F30, F31, F34).
        let (st, _, raw) = post_raw("/api/v2/silences", Some("application/json"), "{}").await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            raw,
            r#"{"code":602,"message":"comment in body is required"}"#
        );

        // 7. Empty matchers: [] -> 422 JSON code 612 (exact raw body, no trailing LF).
        let (st, ct, raw) = post_raw(
            "/api/v2/silences",
            Some("application/json"),
            r#"{"matchers":[],"startsAt":"2026-01-01T00:00:00Z","endsAt":"2026-01-02T00:00:00Z","createdBy":"u","comment":"c"}"#,
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(ct.as_deref(), Some("application/json"));
        assert_eq!(
            raw,
            r#"{"code":612,"message":"matchers in body should have at least 1 items"}"#
        );

        // 8. Missing createdBy -> 422 JSON code 602.
        let (st, _, raw) = post_raw(
            "/api/v2/silences",
            Some("application/json"),
            r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"2026-01-01T00:00:00Z","endsAt":"2026-01-02T00:00:00Z","comment":"c"}"#,
        )
        .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            raw,
            r#"{"code":602,"message":"createdBy in body is required"}"#
        );

        // 9. Date-only strfmt.DateTime values accepted (F32).
        let (st, _, _) = post_raw(
            "/api/v2/silences",
            Some("application/json"),
            r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"2099-01-01","endsAt":"2099-01-02","createdBy":"u","comment":"c"}"#,
        )
        .await;
        assert_eq!(st, StatusCode::OK);

        // 10. Non-UUID on GET & DELETE /api/v2/silence/not-a-uuid -> 422 JSON code 601 (exact raw body).
        for method in ["GET", "DELETE"] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri("/api/v2/silence/not-a-uuid")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY, "{method}");
            assert_eq!(resp.headers()["content-type"], "application/json");
            let raw = String::from_utf8(
                axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .to_vec(),
            )
            .unwrap();
            assert_eq!(
                raw,
                r#"{"code":601,"message":"silenceID in path must be of type uuid: \"not-a-uuid\""}"#
            );
        }
    }

    #[tokio::test]
    async fn post_silence_omitted_and_null_is_equal_default_to_positive_match() {
        // F35, F36, F37: POST valid silences with omitted isEqual, explicit null isEqual,
        // and explicit false isEqual through the real engine and verify matcher polarity.
        use tower::ServiceExt;
        let silences = Arc::new(crate::silence::Silences::new(
            std::time::Duration::from_secs(3600),
        ));
        let silencer = Arc::new(crate::silence::Silencer::new(Arc::clone(&silences)));
        let cfg =
            crate::config::Config::load("route:\n  receiver: r\nreceivers:\n- name: r\n").unwrap();
        let disp = Arc::new(crate::dispatch::Dispatcher::new(
            crate::dispatch::Route::new(cfg.route.as_ref().unwrap()),
            cfg.intervener(),
        ));
        let mut engine = engine::AlertmanagerEngine::new(
            Arc::new(crate::provider::mem::MemAlerts::new()),
            Arc::clone(&silences),
            disp,
            Arc::new(parking_lot::RwLock::new(cfg)),
        );
        engine.silencer = Some(Arc::clone(&silencer));
        let app = router(Arc::new(engine));

        let starts = (chrono::Utc::now() - chrono::Duration::minutes(5)).to_rfc3339();
        let ends = (chrono::Utc::now() + chrono::Duration::hours(1)).to_rfc3339();

        // Omitted isEqual -> defaults to true (positive equality).
        let body_omitted = format!(
            r#"{{"matchers":[{{"name":"env","value":"prod","isRegex":false}}],"startsAt":"{starts}","endsAt":"{ends}","createdBy":"u","comment":"omitted"}}"#
        );
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body_omitted))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let id_omitted: SilenceID = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();

        // Explicit null isEqual -> defaults to true (positive equality).
        let body_null = format!(
            r#"{{"matchers":[{{"name":"tier","value":"gold","isRegex":false,"isEqual":null}}],"startsAt":"{starts}","endsAt":"{ends}","createdBy":"u","comment":"null"}}"#
        );
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body_null))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let id_null: SilenceID = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();

        // Explicit false isEqual -> negative equality (!=).
        let body_false = format!(
            r#"{{"matchers":[{{"name":"region","value":"eu","isRegex":false,"isEqual":false}}],"startsAt":"{starts}","endsAt":"{ends}","createdBy":"u","comment":"neg"}}"#
        );
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body_false))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let id_false: SilenceID = serde_json::from_slice(
            &axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap(),
        )
        .unwrap();

        // Verify actual muting behavior.
        let prod_labels = std::collections::BTreeMap::from([
            ("env".into(), "prod".into()),
            ("region".into(), "eu".into()),
        ]);
        let dev_labels = std::collections::BTreeMap::from([
            ("env".into(), "dev".into()),
            ("region".into(), "eu".into()),
        ]);
        let gold_labels = std::collections::BTreeMap::from([
            ("tier".into(), "gold".into()),
            ("region".into(), "eu".into()),
        ]);
        let us_labels = std::collections::BTreeMap::from([
            ("env".into(), "dev".into()),
            ("region".into(), "us".into()),
        ]);
        assert!(silencer
            .mutes(&prod_labels)
            .contains(&id_omitted.silence_id));
        assert!(!silencer.mutes(&dev_labels).contains(&id_omitted.silence_id));
        assert!(silencer.mutes(&gold_labels).contains(&id_null.silence_id));
        assert!(!silencer.mutes(&dev_labels).contains(&id_null.silence_id));
        assert!(silencer.mutes(&us_labels).contains(&id_false.silence_id));
        assert!(!silencer.mutes(&dev_labels).contains(&id_false.silence_id));
    }

    #[tokio::test]
    async fn post_silence_http_error_body_matches_go_validation_order_and_percent_q() {
        use tower::ServiceExt;
        let silences = Arc::new(crate::silence::Silences::new(
            std::time::Duration::from_secs(3600),
        ));
        let cfg =
            crate::config::Config::load("route:\n  receiver: r\nreceivers:\n- name: r\n").unwrap();
        let disp = Arc::new(crate::dispatch::Dispatcher::new(
            crate::dispatch::Route::new(cfg.route.as_ref().unwrap()),
            cfg.intervener(),
        ));
        let mut engine = engine::AlertmanagerEngine::new(
            Arc::new(crate::provider::mem::MemAlerts::new()),
            Arc::clone(&silences),
            disp,
            Arc::new(parking_lot::RwLock::new(cfg)),
        );
        engine.utf8_strict_mode = Some(false);
        let app = router(Arc::new(engine));
        let starts = (Utc::now() - chrono::Duration::minutes(5)).to_rfc3339();
        let ends = (Utc::now() + chrono::Duration::hours(1)).to_rfc3339();

        let body = format!(
            r#"{{"matchers":[{{"name":"ok","value":"[","isRegex":true}},{{"name":"service.name","value":"prod","isRegex":false}}],"startsAt":"{starts}","endsAt":"{ends}","createdBy":"u","comment":"c"}}"#
        );
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let raw = String::from_utf8(
            axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert!(
            raw.starts_with(
                r#""invalid silence: invalid label matcher 0 in set 0: invalid regular expression"#
            ),
            "{raw}"
        );
        assert!(raw.contains(r#"\"[\""#), "{raw}");
        assert!(!raw.contains("service.name"), "{raw}");

        let nul_body = format!(
            r#"{{"matchers":[{{"name":"bad\u0000name","value":"v","isRegex":false}}],"startsAt":"{starts}","endsAt":"{ends}","createdBy":"u","comment":"c"}}"#
        );
        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(nul_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let raw = String::from_utf8(
            axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            raw,
            format!(
                "{q}invalid silence: invalid label matcher 0 in set 0: invalid label name {b}{q}bad{b}{b}x00name{b}{q}{q}\n",
                q = '"',
                b = '\\',
            ),
        );
    }

    #[tokio::test]
    async fn post_go_json_binding_case_folding_duplicates_nulls_and_single_value_framing() {
        // F3, F5, F41: verify actual bound models through a capturing Engine.
        use tower::ServiceExt;

        #[derive(Default)]
        struct CaptureEngine {
            alerts: std::sync::Mutex<Vec<Vec<PostableAlert>>>,
            silences: std::sync::Mutex<Vec<PostableSilence>>,
        }
        #[async_trait::async_trait]
        impl Engine for CaptureEngine {
            async fn alerts(&self, _: AlertQuery) -> Result<Vec<GettableAlert>> {
                Ok(vec![])
            }
            async fn post_alerts(&self, alerts: Vec<PostableAlert>) -> Result<()> {
                self.alerts.lock().unwrap().push(alerts);
                Ok(())
            }
            async fn alert_groups(&self, _: AlertQuery) -> Result<Vec<AlertGroup>> {
                Ok(vec![])
            }
            async fn silences(&self, _: SilenceQuery) -> Result<Vec<GettableSilence>> {
                Ok(vec![])
            }
            async fn silence(&self, _: String) -> Result<GettableSilence> {
                Err(ApiError::NotFound("x".into()))
            }
            async fn set_silence(&self, silence: PostableSilence) -> Result<String> {
                self.silences.lock().unwrap().push(silence);
                Ok("captured".into())
            }
            async fn delete_silence(&self, _: String) -> Result<()> {
                Ok(())
            }
            async fn receivers(&self, _: Vec<String>) -> Result<Vec<Receiver>> {
                Ok(vec![])
            }
            async fn status(&self) -> Result<AlertmanagerStatus> {
                E::default().status().await
            }
        }

        let eng = Arc::new(CaptureEngine::default());
        let app = router(Arc::clone(&eng));

        // 1. Case-insensitive Labels/StartsAt, duplicate Labels merging, null map value -> "",
        //    AND trailing second JSON value ignored (single-value framing).
        let body = r#"[{"Labels":{"alertname":"A","empty":null},"labels":{"env":"prod"},"StartsAt":"2030-05-01T10:20:30+02:00","endsAt":"2030-05-01"}][{"ignored":true}]"#;
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/alerts")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        {
            let batches = eng.alerts.lock().unwrap();
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0].len(), 1);
            let a = &batches[0][0];
            assert_eq!(a.labels.get("alertname").map(String::as_str), Some("A"));
            assert_eq!(a.labels.get("env").map(String::as_str), Some("prod"));
            assert_eq!(a.labels.get("empty").map(String::as_str), Some(""));
            assert_eq!(
                a.starts_at,
                Some(Utc.with_ymd_and_hms(2030, 5, 1, 8, 20, 30).unwrap())
            );
            assert_eq!(
                a.ends_at,
                Some(Utc.with_ymd_and_hms(2030, 5, 1, 0, 0, 0).unwrap())
            );
        }

        // 2. Top-level JSON null on POST /api/v2/alerts -> 200 OK with empty batch.
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/alerts")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from("null"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(eng.alerts.lock().unwrap().last().unwrap().is_empty());

        // 3. Top-level JSON null on POST /api/v2/silences -> 422 code 602 comment required.
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from("null"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let raw = String::from_utf8(
            axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            raw,
            r#"{"code":602,"message":"comment in body is required"}"#
        );

        // 4. Case-insensitive silence fields, duplicate field last-wins, trailing value ignored,
        //    and exact captured DateTime instants (date-only + offset).
        let sil_body = r#"{"Matchers":[{"Name":"env","Value":"prod","IsRegex":false}],"StartsAt":"2030-05-01","EndsAt":"2030-05-02T12:00:00.123+0200","CreatedBy":"old","createdBy":"alice","Comment":"hi"}{"trailing":1}"#;
        let resp = app
            .oneshot(
                axum::http::Request::builder()
                    .method("POST")
                    .uri("/api/v2/silences")
                    .header("content-type", "application/json")
                    .body(axum::body::Body::from(sil_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let sils = eng.silences.lock().unwrap();
        assert_eq!(sils.len(), 1);
        assert_eq!(sils[0].silence.created_by, "alice");
        assert_eq!(sils[0].silence.comment, "hi");
        assert_eq!(
            sils[0].silence.starts_at,
            Utc.with_ymd_and_hms(2030, 5, 1, 0, 0, 0).unwrap()
        );
        assert_eq!(
            sils[0].silence.ends_at,
            Utc.with_ymd_and_hms(2030, 5, 2, 10, 0, 0).unwrap()
                + chrono::Duration::milliseconds(123)
        );
    }

    #[tokio::test]
    async fn generator_url_rejects_invalid_ipv6_literals_and_http_multiple_colons() {
        assert!(!is_request_uri("http://[not-an-ip]/"));
        assert!(!is_request_uri("http://[127.0.0.1]/"));
        assert!(!is_request_uri("http://[fe80::1%25]/"));
        assert!(!is_request_uri("http://host:1:2/"));
        assert!(!is_request_uri("https://host:1:2/"));
        assert!(!is_request_uri("HTTP://host:1:2/"));
        assert!(is_request_uri("http://[::1]:9090/"));
        assert!(is_request_uri("http://[fe80::1%25eth0]:9090/"));
        assert!(is_request_uri("custom://host:1:2/"));

        use tower::ServiceExt;
        let app = router(Arc::new(E::default()));
        for bad in ["http://[not-an-ip]/", "http://host:1:2/"] {
            let body = format!(r#"[{{"labels":{{"alertname":"a"}},"generatorURL":"{bad}"}}]"#);
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri("/api/v2/alerts")
                        .header("content-type", "application/json")
                        .body(axum::body::Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY, "for {bad}");
            let raw = String::from_utf8(
                axum::body::to_bytes(resp.into_body(), usize::MAX)
                    .await
                    .unwrap()
                    .to_vec(),
            )
            .unwrap();
            assert!(
                raw.contains(r#""code":601"#),
                "expected 601 for {bad}, got {raw}"
            );
        }
    }

    #[tokio::test]
    async fn accept_header_content_negotiation_returns_406_on_unsupported_media_type() {
        use tower::ServiceExt;
        let app = router(Arc::new(E::default()));

        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("GET")
                    .uri("/api/v2/alerts")
                    .header("accept", "application/xml")
                    .body(axum::body::Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::NOT_ACCEPTABLE);
        assert_eq!(
            resp.headers()
                .get(axum::http::header::CONTENT_TYPE)
                .and_then(|v| v.to_str().ok()),
            Some("application/json")
        );
        let body = String::from_utf8(
            axum::body::to_bytes(resp.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap();
        assert_eq!(
            body,
            r#"{"code":406,"message":"unsupported media type requested, only [application/json] are available"}"#
        );

        for bad_accept in [
            r#"text/plain;note="a,application/json,b""#,
            r#"text/plain;note="a\"b,application/json""#,
            r#"text/plain;note="a;q=1,application/json""#,
        ] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("GET")
                        .uri("/api/v2/alerts")
                        .header("accept", bad_accept)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::NOT_ACCEPTABLE,
                "quoted comma inside Accept parameter must not match application/json: {bad_accept}"
            );
        }

        for ok_accept in [
            None,
            Some("application/json"),
            Some("*/*"),
            Some("application/*, text/plain"),
            Some(r#"text/plain;note="a,b", application/json"#),
        ] {
            let mut req = axum::http::Request::builder()
                .method("GET")
                .uri("/api/v2/alerts");
            if let Some(a) = ok_accept {
                req = req.header("accept", a);
            }
            let resp = app
                .clone()
                .oneshot(req.body(axum::body::Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "accept={ok_accept:?}");
        }
    }

    #[tokio::test]
    async fn accept_negotiation_is_shared_across_v2_routes() {
        use tower::ServiceExt;
        let app = router(Arc::new(E::default()));
        let stream_body = |chunks: Vec<std::result::Result<&'static [u8], std::io::Error>>| {
            axum::body::Body::from_stream(futures::stream::iter(chunks))
        };
        let non_post_routes = [
            ("GET", "/api/v2/alerts"),
            ("GET", "/api/v2/alerts/groups"),
            ("GET", "/api/v2/silences"),
            ("GET", "/api/v2/receivers"),
            ("GET", "/api/v2/status"),
            (
                "GET",
                "/api/v2/silence/00000000-0000-0000-0000-000000000000",
            ),
            (
                "DELETE",
                "/api/v2/silence/00000000-0000-0000-0000-000000000000",
            ),
        ];

        // A present but non-UTF8 Accept is not an absent header: every
        // bodyless non-POST route must return 406.
        let mut non_utf8 = axum::http::HeaderValue::from_bytes(b"\xff").unwrap();
        non_utf8.set_sensitive(false);
        for (method, uri) in non_post_routes {
            let mut req = axum::http::Request::builder()
                .method(method)
                .uri(uri)
                .body(axum::body::Body::empty())
                .unwrap();
            req.headers_mut()
                .append(axum::http::header::ACCEPT, non_utf8.clone());
            let resp = app.clone().oneshot(req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_ACCEPTABLE, "{method} {uri}");
        }

        // An explicitly empty Accept is present but parses to no offer: 406.
        for (method, uri) in non_post_routes {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("accept", "")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_ACCEPTABLE, "{method} {uri}");
        }

        // With no Accept header the bodyless non-POST routes reach their
        // handlers (the stub returns success for these paths).
        for (method, uri) in [
            ("GET", "/api/v2/alerts"),
            ("GET", "/api/v2/alerts/groups"),
            ("GET", "/api/v2/silences"),
            ("GET", "/api/v2/receivers"),
            ("GET", "/api/v2/status"),
            (
                "DELETE",
                "/api/v2/silence/00000000-0000-0000-0000-000000000000",
            ),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK, "{method} {uri}");
        }

        // Unknown-length body: valid JSON + unsupported Accept reaches the
        // handler on every non-POST route (Go's HasBody peek + body-content-
        // type default offer). The single-silence GET reaches its handler and
        // returns the stub's 404 rather than a negotiation error.
        for (method, uri) in non_post_routes {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("content-type", "application/json")
                        .header("accept", "text/html")
                        .body(stream_body(vec![Ok(br#"[{"labels":{"alertname":"a"}}]"#)]))
                        .unwrap(),
                )
                .await
                .unwrap();
            let expected = if method == "GET" && uri.contains("/silence/") {
                StatusCode::NOT_FOUND
            } else {
                StatusCode::OK
            };
            assert_eq!(resp.status(), expected, "{method} {uri}");
        }

        // Unknown-length GET body with unsupported type -> 415 even with an
        // Accept that would otherwise have been rejected as 406.
        let resp = app
            .clone()
            .oneshot(
                axum::http::Request::builder()
                    .method("GET")
                    .uri("/api/v2/alerts")
                    .header("content-type", "text/plain")
                    .header("accept", "text/html")
                    .body(stream_body(vec![Ok(b"not-json")]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);

        // Unknown-length non-JSON bodies must yield 415 on every non-POST
        // route, even with an Accept that would otherwise be rejected.
        for (method, uri) in non_post_routes {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("content-type", "text/plain")
                        .header("accept", "text/html")
                        .body(stream_body(vec![Ok(b"not-json")]))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "{method} {uri}"
            );
        }

        // The DELETE rejection must happen before the engine mutation.
        let delete_uri = "/api/v2/silence/00000000-0000-0000-0000-000000000000";
        let tracked = Arc::new(E::default());
        let tracked_app = router(Arc::clone(&tracked));
        let resp = tracked_app
            .oneshot(
                axum::http::Request::builder()
                    .method("DELETE")
                    .uri(delete_uri)
                    .header("content-type", "text/plain")
                    .body(stream_body(vec![Ok(b"not-json")]))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
        assert_eq!(
            tracked
                .delete_calls
                .load(std::sync::atomic::Ordering::Relaxed),
            0
        );

        // Unknown-length empty streams are bodyless on every non-POST route,
        // so an unsupported Accept returns 406 there as well.
        for (method, uri) in non_post_routes {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("accept", "text/html")
                        .body(stream_body(vec![Ok(b""), Ok(b"")]))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_ACCEPTABLE, "{method} {uri}");
        }

        // Bare "Accept: *" is not "*/*": 406 for bodyless non-POST routes.
        for (method, uri) in [("GET", "/api/v2/alerts"), ("DELETE", delete_uri)] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("accept", "*")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_ACCEPTABLE, "{method} {uri}");
        }
    }

    #[tokio::test]
    async fn accept_media_type_parser_matches_go_for_malformed_and_wildcard_entries() {
        use tower::ServiceExt;
        let app = router(Arc::new(E::default()));
        for (accept, expected) in [
            ("application/json;broken", StatusCode::NOT_ACCEPTABLE),
            ("application/json;q=", StatusCode::NOT_ACCEPTABLE),
            ("application/json;q=0;q=1", StatusCode::NOT_ACCEPTABLE),
            ("application/json;q=0", StatusCode::NOT_ACCEPTABLE),
            ("application/json;q=-1", StatusCode::NOT_ACCEPTABLE),
            ("application/json;q=\"0\"", StatusCode::NOT_ACCEPTABLE),
            ("application/json;q=-Inf", StatusCode::NOT_ACCEPTABLE),
            ("application/json;q=bogus", StatusCode::OK),
            ("*/json", StatusCode::OK),
            ("*/*", StatusCode::OK),
            ("application/*", StatusCode::OK),
            ("application/json", StatusCode::OK),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("GET")
                        .uri("/api/v2/alerts")
                        .header("accept", accept)
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), expected, "Accept: {accept}");
        }
    }

    // Go middleware/context.go only falls back to "*/*" for requests without
    // a body. A bodyful POST negotiates against its own content type, while
    // GET, DELETE and bodyless POSTs still return 406.
    #[tokio::test]
    async fn accept_negotiation_uses_body_content_type_for_bodyful_posts() {
        use tower::ServiceExt;
        let app = router(Arc::new(E::default()));
        let post_alert = r#"[{"labels":{"alertname":"a"}}]"#;
        let post_silence = r#"{"matchers":[{"name":"a","value":"b","isRegex":false}],"startsAt":"2030-01-01T00:00:00Z","endsAt":"2030-01-01T01:00:00Z","createdBy":"me","comment":"c"}"#;
        for (uri, body) in [
            ("/api/v2/alerts", post_alert),
            ("/api/v2/silences", post_silence),
        ] {
            for accept in ["application/xml", "text/html"] {
                let resp = app
                    .clone()
                    .oneshot(
                        axum::http::Request::builder()
                            .method("POST")
                            .uri(uri)
                            .header("content-type", "application/json")
                            .header("accept", accept)
                            .body(axum::body::Body::from(body))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::OK, "POST {uri}");
                if uri.ends_with("/silences") {
                    let raw = axum::body::to_bytes(resp.into_body(), usize::MAX)
                        .await
                        .unwrap();
                    let value: serde_json::Value = serde_json::from_slice(&raw).unwrap();
                    assert_eq!(value["silenceID"], "id", "POST {uri} stub response");
                }
            }
        }
        for uri in ["/api/v2/alerts", "/api/v2/silences"] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method("POST")
                        .uri(uri)
                        .header("accept", "application/xml")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(
                resp.status(),
                StatusCode::NOT_ACCEPTABLE,
                "bodyless POST {uri}"
            );
        }
        for (method, uri) in [
            ("GET", "/api/v2/alerts"),
            ("GET", "/api/v2/silences"),
            (
                "DELETE",
                "/api/v2/silence/00000000-0000-0000-0000-000000000000",
            ),
        ] {
            let resp = app
                .clone()
                .oneshot(
                    axum::http::Request::builder()
                        .method(method)
                        .uri(uri)
                        .header("accept", "application/xml")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::NOT_ACCEPTABLE, "{method} {uri}");
        }
    }
}
