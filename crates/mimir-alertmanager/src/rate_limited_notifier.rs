//! Token-bucket rate limited notifier.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/rate_limited_notifier.go

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;

use crate::notify::{Notifier, NotifyContext};

/// Limits used by the rate-limited notifier.
pub trait RateLimits: Send + Sync {
    fn rate_limit(&self) -> f64;
    fn burst(&self) -> i32;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RateLimitedError;

impl std::fmt::Display for RateLimitedError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("failed to notify due to rate limits")
    }
}

impl std::error::Error for RateLimitedError {}

pub const ERR_RATE_LIMITED: &str = "failed to notify due to rate limits";

struct Bucket {
    limit: f64,
    burst: f64,
    tokens: f64,
    updated: Instant,
}

/// Wraps a notifier and limits it to one notification per token.
pub struct RateLimitedNotifier<N: Notifier> {
    upstream: Arc<N>,
    limits: Arc<dyn RateLimits>,
    bucket: Mutex<Bucket>,
    recheck_interval: Duration,
    recheck_at_nanos: AtomicI64,
    epoch: Instant,
    pub rate_limited_total: Arc<prometheus::IntCounter>,
}

impl<N: Notifier> RateLimitedNotifier<N> {
    pub fn new(
        upstream: Arc<N>,
        limits: Arc<dyn RateLimits>,
        recheck_interval: Duration,
        counter: Arc<prometheus::IntCounter>,
    ) -> Self {
        let limit = limits.rate_limit();
        let burst = limits.burst();
        Self {
            upstream,
            limits,
            bucket: Mutex::new(Bucket {
                limit,
                burst: f64::from(burst),
                tokens: f64::from(burst),
                updated: Instant::now(),
            }),
            recheck_interval,
            recheck_at_nanos: AtomicI64::new(0),
            epoch: Instant::now(),
            rate_limited_total: counter,
        }
    }

    fn now_nanos(&self) -> i64 {
        let d = self.epoch.elapsed();
        i64::try_from(d.as_nanos()).unwrap_or(i64::MAX)
    }

    pub fn set_recheck_at(&self, nanos: i64) {
        self.recheck_at_nanos.store(nanos, Ordering::SeqCst);
    }

    pub async fn notify(
        &self,
        ctx: &NotifyContext,
        alerts: &[crate::notify::Alert],
    ) -> Result<bool, crate::notify::NotifyError> {
        let now = Instant::now();
        let now_nanos = self.now_nanos();
        if now_nanos >= self.recheck_at_nanos.load(Ordering::SeqCst) {
            let mut b = self.bucket.lock();
            let limit = self.limits.rate_limit();
            let burst = self.limits.burst();
            if (b.limit - limit).abs() > f64::EPSILON {
                let elapsed = now.duration_since(b.updated).as_secs_f64();
                b.tokens = (b.tokens + elapsed * b.limit).min(b.burst);
                b.updated = now;
                b.limit = limit;
            }
            if (b.burst - f64::from(burst)).abs() > f64::EPSILON {
                b.burst = f64::from(burst);
                b.tokens = b.tokens.min(b.burst);
            }
            self.recheck_at_nanos.store(
                now_nanos.saturating_add(
                    i64::try_from(self.recheck_interval.as_nanos()).unwrap_or(i64::MAX),
                ),
                Ordering::SeqCst,
            );
        }

        {
            let mut b = self.bucket.lock();
            let elapsed = now.duration_since(b.updated).as_secs_f64();
            if elapsed > 0.0 {
                b.tokens = (b.tokens + elapsed * b.limit).min(b.burst);
                b.updated = now;
            }
            let allowed = if b.limit.is_infinite() {
                true
            } else if b.tokens >= 1.0 {
                b.tokens -= 1.0;
                true
            } else {
                false
            };
            if !allowed {
                self.rate_limited_total.inc();
                return Err(crate::notify::NotifyError::RateLimited);
            }
        }

        self.upstream.notify(ctx, alerts).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::notify::{Alert, NotifyError};
    use std::sync::atomic::AtomicUsize;

    struct MockNotifier {
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl Notifier for MockNotifier {
        async fn notify(
            &self,
            _ctx: &NotifyContext,
            _alerts: &[Alert],
        ) -> Result<bool, NotifyError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Ok(false)
        }
    }

    struct Limits {
        limit: f64,
        burst: i32,
    }
    impl RateLimits for Limits {
        fn rate_limit(&self) -> f64 {
            self.limit
        }
        fn burst(&self) -> i32 {
            self.burst
        }
    }

    // Upstream: pkg/alertmanager/rate_limited_notifier_test.go::TestRateLimitedNotifier
    #[tokio::test]
    async fn test_rate_limited_notifier() {
        let mock = Arc::new(MockNotifier {
            calls: AtomicUsize::new(0),
        });
        let counter = Arc::new(prometheus::IntCounter::new("test", "test").unwrap());
        let limits = Arc::new(Limits {
            limit: 5.0,
            burst: 5,
        });
        let n = RateLimitedNotifier::new(
            mock,
            limits.clone(),
            Duration::from_secs(10),
            counter.clone(),
        );
        let alert = Alert::default();
        for _ in 0..10 {
            n.set_recheck_at(0);
            let ctx = NotifyContext::new("group", "receiver");
            let _ = n.notify(&ctx, std::slice::from_ref(&alert)).await;
        }
        assert_eq!(counter.get(), 5);
    }
}
