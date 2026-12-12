//! Two-hour clock-face minute arithmetic.
//!
//! Ported from github.com/grafana/mimir/pkg/usagetracker/clock/minutes.go

use std::time::{SystemTime, UNIX_EPOCH};

/// Minutes passed since the last 2-hour boundary (00:00, 02:00, ...).
/// This value only makes sense within the last hour.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Minutes(pub u8);

/// Returns whether `a` and `b` are within one hour of each other.
pub fn are_in_valid_span_to_compare_minutes(a: SystemTime, b: SystemTime) -> bool {
    let (lo, hi) = if a > b { (b, a) } else { (a, b) };
    hi.duration_since(lo).unwrap_or_default() < std::time::Duration::from_secs(3600)
}

/// Converts a wall clock time to the minutes since the last two-hour boundary.
pub fn to_minutes(t: SystemTime) -> Minutes {
    let secs = match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_secs() as i64,
        Err(e) => -(e.duration().as_secs() as i64),
    };
    Minutes(secs.div_euclid(60).rem_euclid(120) as u8)
}

impl Minutes {
    /// How many minutes `self` is ahead of `other` on the two-hour clock face,
    /// in `[0, 120)` for valid values.
    fn ahead_of(self, other: Minutes) -> i64 {
        let d = i64::from(self.0) - i64::from(other.0);
        // d>>63 is -1 (all bits set) if d is negative, and 0 otherwise.
        d + ((d >> 63) & 120)
    }

    /// Returns true when `self` is greater than `other` on a two-hour clock face,
    /// assuming neither value is older than 1h.
    pub fn greater_than(self, other: Minutes) -> bool {
        // When ahead_of is 0, subtracting 1 wraps around to a large u64,
        // so this checks 0 < ahead_of < 60.
        ((self.ahead_of(other) - 1) as u64) < 59
    }

    /// Returns true when `self` is greater than or equal to `other` on a
    /// two-hour clock face, assuming neither value is older than 1h.
    pub fn greater_or_equal_than(self, other: Minutes) -> bool {
        (self.ahead_of(other) as u64) < 60
    }
}

impl std::fmt::Display for Minutes {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}m", self.0)
    }
}

impl From<u8> for Minutes {
    fn from(v: u8) -> Self {
        Minutes(v)
    }
}
