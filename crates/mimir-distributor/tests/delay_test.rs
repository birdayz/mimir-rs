// Upstream: pkg/distributor/distributor_test.go::Test_outerMaybeDelayMiddleware

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use mimir_config::{LimitsConfig, ModelDuration, Overrides};
use mimir_distributor::distributor::Distributor;
use mimir_distributor::distributor_test_support::{prepare, PrepConfig};
use mimir_distributor::errors::PushError;
use mimir_distributor::request::Request;
use mimir_proto::cortexpb::WriteRequest;

const ARTIFICIAL_DELAY_JITTER: f64 = 0.10;

#[derive(Debug)]
struct MockTimeSource {
    current_time: Mutex<SystemTime>,
    slept: Mutex<Duration>,
}

impl MockTimeSource {
    fn new(now: SystemTime) -> Self {
        Self {
            current_time: Mutex::new(now),
            slept: Mutex::new(Duration::ZERO),
        }
    }

    fn now(&self) -> SystemTime {
        *self.current_time.lock().expect("time lock")
    }

    fn sleep(&self, d: Duration) {
        if d > Duration::ZERO {
            *self.slept.lock().expect("sleep lock") += d;
        }
    }

    fn add(&self, d: Duration) {
        let mut current = self.current_time.lock().expect("time lock");
        *current += d;
    }

    fn slept(&self) -> Duration {
        *self.slept.lock().expect("sleep lock")
    }
}

fn distributor_with_delay(user_id: &str, delay: Duration) -> Distributor {
    let prepared = prepare(PrepConfig::default());
    let mut distributor = prepared
        .into_iter()
        .next()
        .expect("one prepared distributor")
        .distributor;

    let tenant_limits = LimitsConfig {
        ingestion_artificial_delay: ModelDuration(delay.as_nanos() as i64),
        ..Default::default()
    };
    let mut tenants = HashMap::new();
    tenants.insert(user_id.to_string(), tenant_limits);
    distributor.limits = Arc::new(Overrides::with_static_map(LimitsConfig::default(), tenants));
    distributor
}

// Test drives a local port of outerMaybeDelayMiddleware using the distributor's
// async sleep seam. tenant_id models tenant.TenantID(ctx): None is the
// extraction error.
async fn outer_maybe_delay_middleware(
    distributor: &Distributor,
    tenant_id: Option<&str>,
    next: impl FnOnce(&mut Request) -> Result<(), PushError>,
    req: &mut Request,
) -> Result<(), PushError> {
    let start = (distributor.now)();
    let result = next(req);

    let Some(user_id) = tenant_id else {
        return result;
    };
    let configured_nanos = distributor
        .limits
        .for_tenant(user_id)
        .ingestion_artificial_delay
        .0;
    if configured_nanos <= 0 {
        return result;
    }

    let elapsed = (distributor.now)()
        .duration_since(start)
        .unwrap_or(Duration::ZERO);
    let remaining = Duration::from_nanos(configured_nanos as u64).saturating_sub(elapsed);
    if remaining > Duration::ZERO {
        let delay = mimir_distributor::distributor::duration_with_jitter(
            remaining,
            ARTIFICIAL_DELAY_JITTER,
        );
        req.artificial_delay = Some(delay);
        (distributor.async_sleep)(delay).await;
    } else {
        req.artificial_delay = Some(Duration::ZERO);
    }
    result
}

#[tokio::test]
async fn test_outer_maybe_delay_middleware() {
    let tests = [
        (
            "No delay configured",
            "user1",
            Duration::ZERO,
            Duration::from_millis(500),
            Duration::ZERO,
        ),
        (
            "Delay configured but request took longer than delay",
            "user2",
            Duration::from_millis(500),
            Duration::from_secs(1),
            Duration::ZERO,
        ),
        (
            "Delay configured and request took less than delay",
            "user3",
            Duration::from_millis(500),
            Duration::from_millis(50),
            Duration::from_millis(450),
        ),
        (
            "Failed to extract a tenantID",
            "",
            Duration::from_millis(500),
            Duration::from_millis(50),
            Duration::ZERO,
        ),
    ];

    for (name, user_id, delay, push_duration, expected_sleep) in tests {
        let time_source = Arc::new(MockTimeSource::new(SystemTime::now()));
        let mut distributor = distributor_with_delay(user_id, delay);
        {
            let time_source = Arc::clone(&time_source);
            distributor.now = Arc::new(move || time_source.now());
        }
        {
            let time_source = Arc::clone(&time_source);
            distributor.async_sleep = Arc::new(move |d| {
                let time_source = Arc::clone(&time_source);
                Box::pin(async move { time_source.sleep(d) })
            });
        }

        let push = |_: &mut Request| -> Result<(), PushError> {
            time_source.add(push_duration);
            Ok(())
        };
        let tenant_id = if user_id.is_empty() {
            None
        } else {
            Some(user_id)
        };
        let mut req = Request::new_parsed(WriteRequest::default(), 0);
        outer_maybe_delay_middleware(&distributor, tenant_id, push, &mut req)
            .await
            .expect("push succeeds");

        let difference = time_source.slept().abs_diff(expected_sleep);
        assert!(
            difference <= expected_sleep / 10,
            "{name}: slept {:?}, expected {:?} (+/- 10%)",
            time_source.slept(),
            expected_sleep
        );

        match name {
            "Delay configured and request took less than delay" => {
                assert_eq!(req.artificial_delay, Some(time_source.slept()));
            }
            "Delay configured but request took longer than delay" => {
                assert_eq!(req.artificial_delay, Some(Duration::ZERO));
            }
            _ => assert_eq!(req.artificial_delay, None),
        }
    }
}
