//! Ported from github.com/grafana/mimir/pkg/util/math (digits.go, powertwo.go, rate.go).

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::RwLock;
use std::time::Duration;

/// Returns the number of digits required to represent `value` with base 10.
pub fn digits<T: Into<i64>>(value: T) -> usize {
    let value = value.into();
    if value == 0 {
        return 1;
    }
    let sign = usize::from(value < 0);
    sign + value.unsigned_abs().ilog10() as usize + 1
}

/// Returns the estimated number of digits required to represent `value` with base 10.
/// The estimation is always >= the actual number of digits.
pub fn estimated_digits_int32(value: i32) -> usize {
    if value == 0 {
        return 1;
    }
    let mut value = value;
    let mut sign = 0usize;
    if value < 0 {
        value = -value;
        sign += 1;
    }
    let bits = 32 - (value as u32).leading_zeros() as usize;
    sign + ((bits as f64) / 3.3).ceil() as usize
}

/// Returns the estimated number of digits required to represent `value` with base 10.
/// The estimation is always >= the actual number of digits.
pub fn estimated_digits_int64(value: i64) -> usize {
    if value == 0 {
        return 1;
    }
    let mut value = value;
    let mut sign = 0usize;
    if value < 0 {
        value = -value;
        sign += 1;
    }
    let bits = 64 - (value as u64).leading_zeros() as usize;
    sign + ((bits as f64) / 3.3).ceil() as usize
}

/// Returns the next int greater than or equal to `n` which is a power of 2.
pub fn next_power_two(n: i64) -> i64 {
    if n <= 1 {
        return 2;
    }
    let u = (n - 1) as u64;
    let shift = 64 - u.leading_zeros();
    1i64 << shift
}

/// Tracks an exponentially weighted moving average of a per-second rate.
#[derive(Debug)]
pub struct EwmaRate {
    new_events: AtomicI64,
    alpha: f64,
    interval: Duration,
    inner: RwLock<EwmaRateInner>,
}

#[derive(Debug, Default)]
struct EwmaRateInner {
    last_rate: f64,
    init: bool,
}

impl EwmaRate {
    pub fn new(alpha: f64, interval: Duration) -> Self {
        Self {
            new_events: AtomicI64::new(0),
            alpha,
            interval,
            inner: RwLock::new(EwmaRateInner::default()),
        }
    }

    /// Returns the per-second rate.
    pub fn rate(&self) -> f64 {
        self.inner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .last_rate
    }

    /// Assumes to be called every `interval`.
    pub fn tick(&self) {
        let new_events = self.new_events.swap(0, Ordering::SeqCst);
        let instant_rate = new_events as f64 / self.interval.as_secs_f64();
        let mut inner = self.inner.write().unwrap_or_else(|p| p.into_inner());
        if inner.init {
            inner.last_rate += self.alpha * (instant_rate - inner.last_rate);
        } else {
            inner.init = true;
            inner.last_rate = instant_rate;
        }
    }

    pub fn inc(&self) {
        self.new_events.fetch_add(1, Ordering::SeqCst);
    }

    pub fn add(&self, delta: i64) {
        self.new_events.fetch_add(delta, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Upstream: pkg/util/math/digits_test.go::TestDigits
    #[test]
    fn test_digits() {
        assert_eq!(1, digits(0i64));
        assert_eq!(1, digits(1i64));
        assert_eq!(2, digits(-1i64));
        assert_eq!(2, digits(10i64));
        assert_eq!(3, digits(-10i64));
        assert_eq!(6, digits(123456i64));
        assert_eq!(7, digits(-123456i64));
        assert_eq!(i64::MAX.to_string().len(), digits(i64::MAX));
        assert_eq!((i64::MIN + 1).to_string().len(), digits(i64::MIN + 1));
    }

    // Upstream: pkg/util/math/digits_test.go::TestEstimatedDigitsInt32
    #[test]
    fn test_estimated_digits_int32() {
        for i in -10000i32..10000 {
            let est = estimated_digits_int32(i);
            let actual = digits(i as i64);
            assert!(est >= actual, "est {est} < actual {actual} for {i}");
            assert!(est <= actual + 1, "est {est} > actual+1 {actual} for {i}");
        }
        let mut i = -10000i32;
        while i > i32::MIN / 2 {
            let est = estimated_digits_int32(i);
            let actual = digits(i as i64);
            assert!(est >= actual);
            assert!(est <= actual + 1);
            i *= 2;
        }
        let mut i = 10000i32;
        while i < i32::MAX / 2 {
            let est = estimated_digits_int32(i);
            let actual = digits(i as i64);
            assert!(est >= actual);
            assert!(est <= actual + 1);
            i *= 2;
        }
    }

    // Upstream: pkg/util/math/digits_test.go::TestEstimatedDigitsInt64
    #[test]
    fn test_estimated_digits_int64() {
        for i in -10000i64..10000 {
            let est = estimated_digits_int64(i);
            let actual = digits(i);
            assert!(est >= actual);
            assert!(est <= actual + 1);
        }
        let mut i = -10000i64;
        while i > i64::MIN / 2 {
            let est = estimated_digits_int64(i);
            let actual = digits(i);
            assert!(est >= actual);
            assert!(est <= actual + 1);
            i *= 2;
        }
        let mut i = 10000i64;
        while i < i64::MAX / 2 {
            let est = estimated_digits_int64(i);
            let actual = digits(i);
            assert!(est >= actual);
            assert!(est <= actual + 1);
            i *= 2;
        }
    }

    // Upstream: pkg/util/math/powertwo_test.go::TestPowerTwo
    #[test]
    fn test_power_two() {
        for (value, expected) in [(0, 2), (1, 2), (2, 2), (3, 4), (4, 4), (5, 8)] {
            assert_eq!(expected, next_power_two(value));
        }
    }

    // Upstream: pkg/util/math/rate_test.go::TestRate
    #[test]
    fn test_rate() {
        let ticks = [
            (60, 1.0),
            (30, 0.9),
            (0, 0.72),
            (60, 0.776),
            (0, 0.6208),
            (0, 0.49664),
            (0, 0.397312),
            (0, 0.3178496),
            (0, 0.25427968),
            (0, 0.203423744),
            (0, 0.1627389952),
        ];
        let r = EwmaRate::new(0.2, Duration::from_secs(60));
        for (events, want) in ticks {
            for _ in 0..events {
                r.inc();
            }
            r.tick();
            assert!(
                (want - r.rate()).abs() < 1e-9,
                "want {want}, got {}",
                r.rate()
            );
        }
        let r = EwmaRate::new(0.2, Duration::from_secs(60));
        for (events, want) in ticks {
            r.add(events);
            r.tick();
            assert!(
                (want - r.rate()).abs() < 1e-9,
                "want {want}, got {}",
                r.rate()
            );
        }
    }
}
