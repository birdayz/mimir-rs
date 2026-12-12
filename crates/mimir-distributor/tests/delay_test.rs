// Upstream: pkg/distributor/distributor_test.go::Test_outerMaybeDelayMiddleware

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};

use mimir_config::{LimitsConfig, ModelDuration, Overrides};
use mimir_distributor::distributor::Distributor;
use mimir_distributor::distributor_test_support::{
    make_write_request, prepare, PrepConfig,
};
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

#[tokio::test]
async fn artificial_delay_wraps_early_error_paths() {
    let mut distributor = prepare(PrepConfig::default())
        .into_iter()
        .next()
        .expect("one prepared distributor")
        .distributor;
    let mut tenants = HashMap::new();
    tenants.insert(
        "user1".to_string(),
        LimitsConfig {
            ingestion_artificial_delay: ModelDuration(
                Duration::from_secs(1).as_nanos() as i64
            ),
            ..Default::default()
        },
    );
    distributor.limits =
        Arc::new(Overrides::with_static_map(LimitsConfig::default(), tenants));
    let slept = Arc::new(Mutex::new(Duration::ZERO));
    let slept_by_push = Arc::clone(&slept);
    distributor.async_sleep = Arc::new(move |d| {
        let slept_by_push = Arc::clone(&slept_by_push);
        Box::pin(async move {
            *slept_by_push.lock().expect("sleep lock") += d;
        })
    });

    let mut req = make_write_request(0, 1, 0, false, false, "limited");
    req.timeseries[0].samples[0].timestamp_ms = 1;
    let limits = LimitsConfig {
        max_label_value_length: 1,
        ingestion_artificial_delay: ModelDuration(
            Duration::from_secs(1).as_nanos() as i64
        ),
        ..Default::default()
    };
    let mut tenants = HashMap::new();
    tenants.insert("user1".to_string(), limits);
    distributor.limits =
        Arc::new(Overrides::with_static_map(LimitsConfig::default(), tenants));
    let err = distributor
        .push_request("user1", req)
        .await
        .expect_err("validation error");
    assert!(!err.to_string().is_empty());
    assert!(
        *slept.lock().expect("sleep lock") >= Duration::from_millis(500),
        "outer delay must run for error outcomes"
    );
}

#[tokio::test]
async fn successful_push_releases_inflight_capacity_exactly_once() {
    let mut distributor = prepare(PrepConfig::default())
        .into_iter()
        .next()
        .expect("one prepared distributor")
        .distributor;
    distributor.cfg.default_limits.max_inflight_push_requests = 1;

    distributor
        .push_request(
            "user1",
            make_write_request(0, 1, 0, false, false, "success"),
        )
        .await
        .expect("push succeeds");

    assert_eq!(
        distributor
            .inflight_push_requests
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    assert_eq!(
        distributor
            .inflight_push_requests_bytes
            .load(std::sync::atomic::Ordering::SeqCst),
        0
    );

    let mut state = mimir_distributor::distributor::RequestState::default();
    distributor
        .start_push_request(&mut state, 0)
        .expect("capacity must remain available after a successful push");
    distributor.finish_push_request(&state);
}

#[tokio::test]
async fn inflight_capacity_is_released_when_push_is_cancelled_during_artificial_delay() {
    let mut distributor = distributor_with_delay("user1", Duration::from_secs(60));
    distributor.cfg.default_limits.max_inflight_push_requests = 1;
    let delay_started = Arc::new(tokio::sync::Notify::new());
    let notify = Arc::clone(&delay_started);
    distributor.async_sleep = Arc::new(move |_| {
        let notify = Arc::clone(&notify);
        Box::pin(async move {
            notify.notify_one();
            std::future::pending::<()>().await;
        })
    });

    let observed = distributor.clone();
    let task = tokio::spawn(async move {
        distributor
            .push_request(
                "user1",
                make_write_request(0, 1, 0, false, false, "cancelled"),
            )
            .await
    });

    delay_started.notified().await;
    assert_eq!(
        observed
            .inflight_push_requests
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "inflight requests must be released when the inner push finishes"
    );
    assert_eq!(
        observed
            .inflight_push_requests_bytes
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "inflight bytes must be released when the inner push finishes"
    );

    let mut state = mimir_distributor::distributor::RequestState::default();
    observed
        .start_push_request(&mut state, 0)
        .expect("released capacity must be reusable while the outer delay is pending");
    observed.finish_push_request(&state);

    task.abort();
    let err = task.await.expect_err("push task must be cancelled");
    assert!(err.is_cancelled());
    assert_eq!(
        observed
            .inflight_push_requests
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "cancelling during the outer delay must not leak inflight requests"
    );
    assert_eq!(
        observed
            .inflight_push_requests_bytes
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "cancelling during the outer delay must not leak inflight bytes"
    );
}
