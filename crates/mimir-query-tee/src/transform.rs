//! Ported from github.com/grafana/mimir/tools/querytee/instant_query_transform.go

use std::sync::Arc;

use chrono::{DateTime, Utc};
use mimir_common::logging::{LogLevel, Logger};

pub type TimeNow = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

pub fn now_utc() -> DateTime<Utc> {
    Utc::now()
}

/// Adds a time parameter to instant-query requests that do not have one.
pub fn add_missing_time_param(
    mut request: http::Request<bytes::Bytes>,
    body: Vec<u8>,
    logger: &dyn Logger,
    now: impl Fn() -> DateTime<Utc>,
) -> Result<(http::Request<bytes::Bytes>, Vec<u8>), String> {
    let content_type = request
        .headers()
        .get(http::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let form = parse_form(request.uri().query().unwrap_or(""), &body, &content_type)?;
    if form.iter().any(|(k, _)| k == "time") {
        return Ok((request, body));
    }
    let t = now().format("%Y-%m-%dT%H:%M:%SZ").to_string();
    logger.log(
        LogLevel::Debug,
        &[
            (
                "msg",
                "instant query had no explicit time parameter, adding it based on the current time",
            ),
            ("time", &t),
        ],
    );

    if !body.is_empty() {
        let mut post_form = parse_form("", &body, &content_type)?;
        post_form.push(("time".to_string(), t));
        let encoded = encode_form(&post_form);
        let bytes = encoded.into_bytes();
        request.headers_mut().insert(
            http::header::CONTENT_LENGTH,
            http::HeaderValue::from_str(&bytes.len().to_string())
                .map_err(|e| format!("invalid content length: {e}"))?,
        );
        *request.body_mut() = bytes::Bytes::from(bytes.clone());
        return Ok((request, bytes));
    }

    let mut query_form = form;
    query_form.push(("time".to_string(), t));
    let encoded = encode_form(&query_form);
    let path_and_query = format!("{}?{encoded}", request.uri().path());
    let mut parts = request.uri().clone().into_parts();
    parts.path_and_query = Some(
        path_and_query
            .parse()
            .map_err(|e| format!("invalid path and query: {e}"))?,
    );
    *request.uri_mut() = http::Uri::from_parts(parts).map_err(|e| format!("invalid uri: {e}"))?;
    Ok((request, body))
}

fn parse_form(
    query: &str,
    body: &[u8],
    content_type: &str,
) -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
        out.push((k.into_owned(), v.into_owned()));
    }
    if !body.is_empty()
        && content_type
            .split(';')
            .next()
            .map(str::trim)
            .is_some_and(|v| v.eq_ignore_ascii_case("application/x-www-form-urlencoded"))
    {
        for (k, v) in url::form_urlencoded::parse(body) {
            out.push((k.into_owned(), v.into_owned()));
        }
    }
    Ok(out)
}

fn encode_form(values: &[(String, String)]) -> String {
    let mut sorted: Vec<(String, String)> = values.to_vec();
    sorted.sort_by(|a, b| a.0.cmp(&b.0));
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (k, v) in sorted {
        serializer.append_pair(&k, &v);
    }
    serializer.finish()
}
