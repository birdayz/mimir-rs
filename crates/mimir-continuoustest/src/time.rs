//! Small time helpers mirroring Go's time.Time arithmetic used by continuoustest.

use std::time::{SystemTime, UNIX_EPOCH};

/// Milliseconds since the Unix epoch. Go's time.Time has nanosecond precision, but all
/// continuous-test timestamps are millisecond aligned.
pub fn now_millis() -> i64 {
    match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis() as i64,
        Err(e) => -(e.duration().as_millis() as i64),
    }
}

/// Truncates a millisecond timestamp to a multiple of interval_ms, matching
/// time.Time.Truncate for positive durations.
pub fn truncate_millis(ts: i64, interval_ms: i64) -> i64 {
    if interval_ms <= 0 {
        return ts;
    }
    ts.div_euclid(interval_ms) * interval_ms
}

/// Formats a millisecond timestamp like Go's time.Time.UTC().Format(time.RFC3339).
pub fn format_rfc3339(ms: i64) -> String {
    let secs = ms.div_euclid(1000);
    let nanos = (ms.rem_euclid(1000) as u32) * 1_000_000;
    let dt = chrono::DateTime::<chrono::Utc>::from_timestamp(secs, nanos)
        .unwrap_or(chrono::DateTime::<chrono::Utc>::UNIX_EPOCH);
    dt.format("%Y-%m-%dT%H:%M:%SZ").to_string()
}
