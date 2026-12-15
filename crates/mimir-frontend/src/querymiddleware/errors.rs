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

/// Parses a signed Go `time.ParseDuration` string (`ns`, `us`, `µs`, `μs`, `ms`, `s`, `m`, `h`)
/// using checked integer arithmetic with Go's exact `i64` nanosecond range.
pub fn parse_go_duration_nanos(value: &str) -> Result<i64, String> {
    let err = |msg: &str| format!("time: {msg} {value:?}");
    if value.is_empty() {
        return Err(err("invalid duration"));
    }
    let (neg, mut rest) = if let Some(r) = value.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = value.strip_prefix('+') {
        (false, r)
    } else {
        (false, value)
    };
    if rest == "0" {
        return Ok(0);
    }
    if rest.is_empty() {
        return Err(err("invalid duration"));
    }

    let mut d: u64 = 0;
    while !rest.is_empty() {
        let bytes = rest.as_bytes();
        if !bytes[0].is_ascii_digit() && bytes[0] != b'.' {
            return Err(err("invalid duration"));
        }
        let (v, f, scale, after_num) =
            parse_leading_go_number(rest).ok_or_else(|| err("invalid duration"))?;
        rest = after_num;

        let unit_end = rest
            .char_indices()
            .find(|&(_, c)| c.is_ascii_digit() || c == '.')
            .map(|(idx, _)| idx)
            .unwrap_or(rest.len());
        if unit_end == 0 {
            return Err(err("missing unit in duration"));
        }
        let unit_str = &rest[..unit_end];
        rest = &rest[unit_end..];

        let unit: u64 = match unit_str {
            "ns" => 1,
            "us" | "µs" | "μs" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60 * 1_000_000_000,
            "h" => 3_600 * 1_000_000_000,
            _ => return Err(err(&format!("unknown unit {unit_str:?} in duration"))),
        };

        if v > (1_u64 << 63) / unit {
            return Err(err("invalid duration"));
        }
        let mut add = v * unit;
        if f > 0 {
            let frac_val = ((f as f64) * ((unit as f64) / scale)) as u64;
            let n = add.wrapping_add(frac_val);
            if n < add || n > (1_u64 << 63) {
                return Err(err("invalid duration"));
            }
            add = n;
        }
        let next = d.wrapping_add(add);
        if next < d || next > (1_u64 << 63) {
            return Err(err("invalid duration"));
        }
        d = next;
    }

    if neg {
        if d == (1_u64 << 63) {
            return Ok(i64::MIN);
        }
        return Ok(-(d as i64));
    }
    if d > i64::MAX as u64 {
        return Err(err("invalid duration"));
    }
    Ok(d as i64)
}

fn parse_leading_go_number(s: &str) -> Option<(u64, u64, f64, &str)> {
    let bytes = s.as_bytes();
    let mut i = 0;
    let mut v: u64 = 0;
    let start = i;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        let dig = (bytes[i] - b'0') as u64;
        if v > (1_u64 << 63) / 10 {
            return None;
        }
        v = v * 10 + dig;
        if v > (1_u64 << 63) {
            return None;
        }
        i += 1;
    }
    let pre_digits = i > start;

    let mut f: u64 = 0;
    let mut scale: f64 = 1.0;
    let mut post_digits = false;
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        let frac_start = i;
        let mut overflow = false;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            if !overflow {
                let dig = (bytes[i] - b'0') as u64;
                if f > (1_u64 << 63) / 10 {
                    overflow = true;
                } else {
                    f = f * 10 + dig;
                    scale *= 10.0;
                }
            }
            i += 1;
        }
        post_digits = i > frac_start;
    }

    if !pre_digits && !post_digits {
        return None;
    }
    Some((v, f, scale, &s[i..]))
}

/// Parses a non-negative Go `time.ParseDuration` string within Go's `i64` nanosecond bound.
pub fn parse_go_duration(value: &str) -> Result<Duration, String> {
    let nanos = parse_go_duration_nanos(value)?;
    if nanos < 0 {
        return Err(format!("time: invalid duration {value:?}"));
    }
    Ok(Duration::from_nanos(nanos as u64))
}

/// Parses a strictly positive Go `time.ParseDuration` string (Go `IsValidReadConsistencyMaxDelay`).
pub fn parse_positive_go_duration(value: &str) -> Option<Duration> {
    let nanos = parse_go_duration_nanos(value).ok()?;
    (nanos > 0).then(|| Duration::from_nanos(nanos as u64))
}

/// Formats a duration identically to Go's `time.Duration.String()`.
pub fn go_duration_string(duration: Duration) -> String {
    let nanos = duration.as_nanos();
    if nanos == 0 {
        return "0s".to_string();
    }
    let u = nanos.min(u64::MAX as u128) as u64;
    let mut out = String::new();
    if u < 1_000_000_000 {
        if u < 1_000 {
            return format!("{u}ns");
        } else if u < 1_000_000 {
            let (whole, frac) = (u / 1_000, u % 1_000);
            out.push_str(&whole.to_string());
            push_go_frac(&mut out, frac, 3);
            out.push_str("µs");
        } else {
            let (whole, frac) = (u / 1_000_000, u % 1_000_000);
            out.push_str(&whole.to_string());
            push_go_frac(&mut out, frac, 6);
            out.push_str("ms");
        }
        return out;
    }

    let hours = u / 3_600_000_000_000;
    let rem = u % 3_600_000_000_000;
    let mins = rem / 60_000_000_000;
    let rem = rem % 60_000_000_000;
    let secs = rem / 1_000_000_000;
    let frac = rem % 1_000_000_000;

    if hours > 0 {
        out.push_str(&hours.to_string());
        out.push('h');
        out.push_str(&mins.to_string());
        out.push('m');
    } else if mins > 0 {
        out.push_str(&mins.to_string());
        out.push('m');
    }
    out.push_str(&secs.to_string());
    push_go_frac(&mut out, frac, 9);
    out.push('s');
    out
}

fn push_go_frac(out: &mut String, frac: u64, width: usize) {
    if frac == 0 {
        return;
    }
    let s = format!("{frac:0width$}");
    let trimmed = s.trim_end_matches('0');
    out.push('.');
    out.push_str(trimmed);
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
        assert_eq!(go_duration_string(Duration::from_millis(1500)), "1.5s");
        assert_eq!(go_duration_string(Duration::from_micros(10)), "10µs");
        assert_eq!(go_duration_string(Duration::from_nanos(1_005)), "1.005µs");
        assert_eq!(go_duration_string(Duration::from_nanos(9_007_199_254_740_993)), "2501h59m59.254740993s");
    }

    #[test]
    fn parse_go_duration_matches_go_precision_and_bounds() {
        use super::{parse_go_duration, parse_go_duration_nanos, parse_positive_go_duration};
        // Exact integer precision above 2^53 (f64 would lose 1ns).
        assert_eq!(
            parse_go_duration_nanos("9007199254740993ns").unwrap(),
            9_007_199_254_740_993
        );
        assert_eq!(
            parse_positive_go_duration("9007199254740993ns"),
            Some(Duration::from_nanos(9_007_199_254_740_993))
        );
        // Microsecond spellings: ASCII us, U+00B5 µs, U+03BC μs.
        for raw in ["10us", "10µs", "10μs"] {
            assert_eq!(
                parse_positive_go_duration(raw),
                Some(Duration::from_micros(10)),
                "{raw}"
            );
        }
        assert_eq!(
            parse_positive_go_duration("1.5s"),
            Some(Duration::from_millis(1500))
        );
        // Exact signed boundaries for parse_go_duration_nanos (Go time.Duration = int64 ns).
        assert_eq!(parse_go_duration_nanos("9223372036854775807ns").unwrap(), i64::MAX);
        assert_eq!(parse_go_duration_nanos("-9223372036854775808ns").unwrap(), i64::MIN);
        assert_eq!(parse_go_duration_nanos("-5s").unwrap(), -5_000_000_000);
        assert!(parse_go_duration_nanos("9223372036854775808ns").is_err());
        assert!(parse_go_duration_nanos("-9223372036854775809ns").is_err());
        // Component-sum overflow (each component individually fits, sum exceeds i64::MAX).
        assert!(parse_go_duration_nanos("9223372036854775800ns8ns").is_err());
        assert!(parse_go_duration_nanos("-9223372036854775800ns9ns").is_err());
        // Positive filter rejects zero, negative, and overflow while accepting i64::MAX.
        assert_eq!(
            parse_positive_go_duration("9223372036854775807ns"),
            Some(Duration::from_nanos(i64::MAX as u64))
        );
        assert_eq!(parse_positive_go_duration("9223372036854775808ns"), None);
        assert_eq!(parse_positive_go_duration("0s"), None);
        assert_eq!(parse_positive_go_duration("0"), None);
        assert_eq!(parse_positive_go_duration("-5s"), None);
        assert_eq!(parse_positive_go_duration("-9223372036854775808ns"), None);
        assert_eq!(parse_positive_go_duration("3000000h"), None);
        assert!(parse_go_duration("3000000h").is_err());
        assert!(parse_go_duration("99999999999999999999999999999ns").is_err());
        assert!(parse_go_duration("10").is_err());
        assert!(parse_go_duration("abc").is_err());
    }
}
