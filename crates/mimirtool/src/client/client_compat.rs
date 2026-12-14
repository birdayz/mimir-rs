//! Compatibility helpers ported from github.com/grafana/mimir/pkg/mimirtool/client/client.go.

use crate::client::client::{ERR_CONFLICT, ERR_RESOURCE_NOT_FOUND, ERR_TOO_MANY_REQUESTS};

pub fn check_response(status: reqwest::StatusCode, body: &str) -> Result<(), String> {
    if status.is_success() {
        return Ok(());
    }
    match status.as_u16() {
        404 => Err(ERR_RESOURCE_NOT_FOUND.to_string()),
        409 => Err(ERR_CONFLICT.to_string()),
        429 => Err(ERR_TOO_MANY_REQUESTS.to_string()),
        _ if body.is_empty() => Err(format!("server returned HTTP status: {status}")),
        _ => Err(format!(
            "server returned HTTP status: {status}, body: {}",
            go_quote_body(body.as_bytes())
        )),
    }
}

pub fn check_response_error(
    status: reqwest::StatusCode,
    body: &str,
) -> Result<(), crate::client::client::ClientError> {
    check_response(status, body).map_err(|message| {
        if status.as_u16() == 409 {
            crate::client::client::ClientError::conflict()
        } else {
            crate::client::client::ClientError::new(message)
        }
    })
}

pub fn go_quote_body(body: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::from("\"");
    for chunk in body.utf8_chunks() {
        let quoted = mimir_promql::ast::go_quote(chunk.valid());
        out.push_str(&quoted[1..quoted.len() - 1]);
        for byte in chunk.invalid() {
            let _ = write!(out, "\\x{byte:02x}");
        }
    }
    out.push('"');
    out
}

pub fn join_url_path(base: &str, target: &str) -> String {
    format!("{}{}", base.trim_end_matches('/'), target)
}

/// Builds the request URL exactly like Go's buildRequest: the target path is
/// parsed as a URL reference and its escaped path is joined to the base path,
/// preserving existing %XX escapes.
pub fn build_request_url(base: &str, path: &str) -> Result<url::Url, String> {
    let mut endpoint = url::Url::parse(base).map_err(|err| err.to_string())?;
    let target = url::Url::parse(&format!("http://placeholder.invalid{path}"))
        .map_err(|err| err.to_string())?;
    let base_path = endpoint.path().trim_end_matches('/').to_string();
    let target_path = target.path().trim_start_matches('/');
    let joined = if target_path.is_empty() {
        base_path
    } else {
        format!("{base_path}/{target_path}")
    };
    endpoint.set_path(&joined);
    endpoint.set_query(target.query());
    Ok(endpoint)
}

#[cfg(test)]
mod conflict_tests {
    use super::*;

    #[test]
    fn only_a_409_status_is_a_typed_conflict() {
        let status = |code| reqwest::StatusCode::from_u16(code).unwrap();
        let conflict = check_response_error(status(409), "").unwrap_err();
        assert!(conflict.is_conflict());
        let wrapped = conflict.wrap("request to start block upload failed");
        assert!(wrapped.is_conflict());
        assert!(!check_response_error(status(422), ERR_CONFLICT)
            .unwrap_err()
            .is_conflict());
        assert!(!check_response_error(status(429), "")
            .unwrap_err()
            .is_conflict());
        assert!(check_response_error(status(200), "").is_ok());
    }

    #[test]
    fn text_ending_in_the_conflict_message_is_not_a_conflict() {
        let err = crate::client::client::ClientError::new(format!(
            "block is invalid: block validation failed: {ERR_CONFLICT}"
        ));
        assert!(!err.is_conflict());
    }
}
