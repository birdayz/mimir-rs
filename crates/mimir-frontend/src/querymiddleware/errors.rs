//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/errors.go.

use std::time::Duration;

use mimir_common::errors::{
    GlobalErrorId, MAX_QUERY_EXPRESSION_SIZE_BYTES, MAX_TOTAL_QUERY_LENGTH, QUERY_BLOCKED,
    QUERY_LIMITED,
};

use super::roundtrip::{APIError, APIErrorType};

pub const ERR_REQUEST_NO_QUERY: &str = "the request has no query";

pub fn new_max_total_query_length_error(actual: Duration, limit: Duration) -> APIError {
    query_limit_error(
        MAX_TOTAL_QUERY_LENGTH,
        format!(
            "the total query time range exceeds the limit (query length: {}, limit: {})",
            go_duration_string(actual),
            go_duration_string(limit)
        ),
        "query-frontend.max-total-query-length",
    )
}

pub fn new_max_query_expression_size_bytes_error(actual: usize, limit: usize) -> APIError {
    query_limit_error(
        MAX_QUERY_EXPRESSION_SIZE_BYTES,
        format!(
            "the raw query size in bytes exceeds the limit (query size: {actual}, limit: {limit})"
        ),
        "query-frontend.max-query-expression-size-bytes",
    )
}

pub fn new_query_blocked_error(administrator_reason: &str) -> APIError {
    let reason = if administrator_reason.is_empty() {
        String::new()
    } else {
        format!(" {administrator_reason}")
    };
    APIError::new(
        APIErrorType::BadData,
        QUERY_BLOCKED.message(&format!(
            "the request has been blocked by the cluster administrator{reason}"
        )),
    )
}

pub fn new_query_limited_error(
    allowed_frequency: Duration,
    tenant_id: &str,
    administrator_reason: &str,
) -> APIError {
    let reason = if administrator_reason.is_empty() {
        String::new()
    } else {
        format!(" {administrator_reason}")
    };
    APIError::new(
        APIErrorType::TooManyRequests,
        QUERY_LIMITED.message(&format!(
            "the query has been limited by the cluster administrator, and is being run more frequently than the allowed frequency {} against tenant {tenant_id}{reason}",
            go_duration_string(allowed_frequency)
        )),
    )
}

fn query_limit_error(id: GlobalErrorId, message: String, flag: &str) -> APIError {
    APIError::new(
        APIErrorType::BadData,
        id.message_with_per_tenant_limit_config(&message, flag, &[]),
    )
}

/// Parses a non-negative Go `time.ParseDuration` string (e.g. `30s`, `500ms`, `1m30s`).
pub fn parse_go_duration(value: &str) -> Result<Duration, String> {
    let trimmed = value.strip_prefix('+').unwrap_or(value);
    if trimmed.is_empty() {
        return Err("time: invalid duration".into());
    }
    if trimmed == "0" {
        return Ok(Duration::ZERO);
    }
    let mut total_nanos: u128 = 0;
    let bytes = trimmed.as_bytes();
    let mut idx = 0;
    while idx < bytes.len() {
        let start = idx;
        while idx < bytes.len() && (bytes[idx].is_ascii_digit() || bytes[idx] == b'.') {
            idx += 1;
        }
        if start == idx {
            return Err(format!("time: invalid duration {value:?}"));
        }
        let number: f64 = trimmed[start..idx]
            .parse()
            .map_err(|_| format!("time: invalid duration {value:?}"))?;
        let unit_start = idx;
        while idx < bytes.len() && !bytes[idx].is_ascii_digit() && bytes[idx] != b'.' {
            idx += 1;
        }
        let multiplier = match &trimmed[unit_start..idx] {
            "ns" => 1.0,
            "us" | "µs" | "μs" => 1_000.0,
            "ms" => 1_000_000.0,
            "s" => 1_000_000_000.0,
            "m" => 60.0 * 1_000_000_000.0,
            "h" => 3_600.0 * 1_000_000_000.0,
            _ => return Err(format!("time: invalid duration {value:?}")),
        };
        total_nanos += (number * multiplier) as u128;
    }
    Ok(Duration::from_nanos(
        total_nanos.min(u64::MAX as u128) as u64,
    ))
}

/// Formats a duration exactly like Go's time.Duration.String() for the
/// non-negative, millisecond-or-coarser values used by these errors.
pub fn go_duration_string(duration: Duration) -> String {
    if duration.is_zero() {
        return "0s".to_string();
    }
    let total_ms = duration.as_millis();
    let hours = total_ms / 3_600_000;
    let minutes = (total_ms / 60_000) % 60;
    let seconds = (total_ms / 1000) % 60;
    let millis = total_ms % 1000;
    let micros = duration.as_micros() % 1000;
    let nanos = duration.as_nanos() % 1000;

    let mut out = String::new();
    if hours > 0 {
        out.push_str(&format!("{hours}h"));
    }
    if minutes > 0 || hours > 0 {
        out.push_str(&format!("{minutes}m"));
    }
    if seconds > 0 || minutes > 0 || hours > 0 {
        out.push_str(&format!("{seconds}s"));
    }
    if millis > 0 {
        out.push_str(&format!("{millis}ms"));
    }
    if micros > 0 {
        out.push_str(&format!("{micros}µs"));
    }
    if nanos > 0 {
        out.push_str(&format!("{nanos}ns"));
    }
    if out.is_empty() {
        out.push_str("0s");
    }
    out
}

/// Retained for callers that need the compact duration representation used by
/// query-frontend config formatting.
pub fn format_duration(ms: i64) -> String {
    let negative = ms < 0;
    let mut remaining = ms.saturating_abs();
    let mut out = String::new();
    if negative {
        out.push('-');
    }
    let hour = 60 * 60 * 1000;
    let minute = 60 * 1000;
    let second = 1000;
    let hours = remaining / hour;
    remaining %= hour;
    let minutes = remaining / minute;
    remaining %= minute;
    let seconds = remaining / second;
    let millis = remaining % second;
    if hours > 0 {
        out.push_str(&format!("{hours}h"));
    }
    if minutes > 0 {
        out.push_str(&format!("{minutes}m"));
    }
    if seconds > 0 || (hours == 0 && minutes == 0 && millis == 0) {
        out.push_str(&format!("{seconds}s"));
    } else if millis > 0 && hours == 0 && minutes == 0 {
        out.push_str(&format!("{millis}ms"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::{format_duration, go_duration_string};
    use std::time::Duration;

    #[test]
    fn formats_go_durations() {
        assert_eq!(format_duration(0), "0s");
        assert_eq!(format_duration(1), "1ms");
        assert_eq!(format_duration(1000), "1s");
        assert_eq!(format_duration(61_000), "1m1s");
        assert_eq!(format_duration(3_600_000), "1h");
        assert_eq!(format_duration(3_661_000), "1h1m1s");
        assert_eq!(go_duration_string(Duration::from_secs(3600)), "1h0m0s");
        assert_eq!(go_duration_string(Duration::from_secs(60)), "1m0s");
        assert_eq!(go_duration_string(Duration::from_millis(1)), "1ms");
    }
}
