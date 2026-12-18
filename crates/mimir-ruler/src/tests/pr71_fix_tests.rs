//! Regression tests for PR #71 P0/P1 findings (1-14) in mimir-ruler.

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::http::StatusCode;
use mimir_proto::compat::{
    from_float_histogram_proto_to_float_histogram, from_histogram_proto_to_histogram, LabelAdapter,
};
use mimir_proto::cortexpb::WriteRequest;
use mimir_proto::httpgrpcpb::http_server::{Http, HttpServer};
use mimir_proto::rulerpb::ruler_server::{Ruler as RulerGrpc, RulerServer};
use mimir_proto::rulespb::{RuleDesc, RuleGroupDesc};
use mimir_proto::well_known::GoDuration;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, Histogram, HistogramSpan};
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};
use parking_lot::Mutex;
use prost::Message;

use crate::config::{Config, GrpcClientConfig};
use crate::engine::{is_stale_nan, Alert, AlertState, RuleGroup, ALERT_FOR_STATE_METRIC_NAME};
use crate::manager::{DefaultMultiTenantManager, RuleGroupsByUser};
use crate::notifier::alertmanager::ERR_SIMULTANEOUS_BASIC_AUTH_AND_OAUTH;
use crate::notifier::{
    AlertNotifier, AlertmanagerClientConfig, AlertmanagerNotifier, BasicAuth,
    Config as NotifierConfig, LimitsMap, NotifierAlert, NotifierOptions, OAuth2Config,
    SharedNotifier, TlsClientConfig,
};
use crate::query::{
    DistributorRulePusher, NoopRuleQueryStats, QueryResult, RulePusher, RuleQueryable, RuleSample,
    RuleSeries, TenantRulePusher, TenantRuleQueryable,
};
use crate::query_utils::remote_querier::{
    dial_query_frontend, prompb, HttpGrpcRoundTripper, HttpRequest, HttpResponse, HttpRoundTripper,
    HttpRoundTripperClient, QueryFrontendConfig, RemoteQuerier, RemoteRuleQueryable, FORMAT_JSON,
};
use crate::query_utils::remote_querier_decoder::JSON_CONTENT_TYPE;
use crate::ruler::{GrpcRulerClientPool, Ruler, RulerClientPool};
use crate::rulestore::{Options as StoreOptions, RuleStore, RuleStoreError};
use crate::scheduler::{flush_due_stale_series, Scheduler};
use crate::test_support::{MemoryRuleStore, TestLimits};

const TEST_CA_CRT: &str = "-----BEGIN CERTIFICATE-----
MIIBajCCARCgAwIBAgIUGwn0a/mCdDeKYSlON8ly+DK6DpYwCgYIKoZIzj0EAwIw
EjEQMA4GA1UEAwwHVGVzdCBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMTIwMDEwMTAw
MDAwMFowEjEQMA4GA1UEAwwHVGVzdCBDQTBZMBMGByqGSM49AgEGCCqGSM49AwEH
A0IABM2QKez+iOWes/pU7ygOgajJHlOqkvnGMxi7hKHRcRpflSiBORyWNblXICwL
fh2il7FzBAO4ByDptpaYCp0kfDyjQjBAMA8GA1UdEwEB/wQFMAMBAf8wDgYDVR0P
AQH/BAQDAgEGMB0GA1UdDgQWBBTtrdv6ZyWZN5GHVnz3gFRUqGhGHzAKBggqhkjO
PQQDAgNIADBFAiBIIYzj1zZRRXK3gMp5y58yBad8dhyywFExw+UmpqvmPgIhAJX6
yUOQP84g4EbjIvAlRMtLH9UsZWcKCTdhKzuv+6ds
-----END CERTIFICATE-----
";

const TEST_SERVER_CRT: &str = "-----BEGIN CERTIFICATE-----
MIIBnDCCAUOgAwIBAgIUSu+IrhVJaRmZ5m698ct1uZAAzmswCgYIKoZIzj0EAwIw
EjEQMA4GA1UEAwwHVGVzdCBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMTIwMDEwMTAw
MDAwMFowFDESMBAGA1UEAwwJbG9jYWxob3N0MFkwEwYHKoZIzj0CAQYIKoZIzj0D
AQcDQgAEmwONoOKGealsn13ay9KL2J3oM7dYD8JwvECrg0C4FBcqagMZ8+QeAr80
uHMDaS8AKofHQLq60j7lQU2smf7ml6NzMHEwGgYDVR0RBBMwEYIJbG9jYWxob3N0
hwR/AAABMBMGA1UdJQQMMAoGCCsGAQUFBwMBMB0GA1UdDgQWBBSUxlLJCGuvTuGU
J3g+l1gnEtuIgzAfBgNVHSMEGDAWgBTtrdv6ZyWZN5GHVnz3gFRUqGhGHzAKBggq
hkjOPQQDAgNHADBEAiBguREJk5QVADrn1Hgg6qpZkGySUfzcVevL7RTq/PNs+QIg
RROST6r83ybSgNl0md19BK9EvVS4zUUEODaiHKE/q2M=
-----END CERTIFICATE-----
";

const TEST_SERVER_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgYXPeGxHCZFfilTGf
VSpak/+f1nLj1SYixJGSz/27uMOhRANCAASbA42g4oZ5qWyfXdrL0ovYnegzt1gP
wnC8QKuDQLgUFypqAxnz5B4CvzS4cwNpLwAqh8dAurrSPuVBTayZ/uaX
-----END PRIVATE KEY-----
";

const TEST_CLIENT_CRT: &str = "-----BEGIN CERTIFICATE-----
MIIBgzCCASmgAwIBAgIUSu+IrhVJaRmZ5m698ct1uZAAzmwwCgYIKoZIzj0EAwIw
EjEQMA4GA1UEAwwHVGVzdCBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMTIwMDEwMTAw
MDAwMFowFjEUMBIGA1UEAwwLdGVzdC1jbGllbnQwWTATBgcqhkjOPQIBBggqhkjO
PQMBBwNCAATJ0ur5UweCC0luAz558NeXUDijKcGHPoUcefLYfY9/u0I8wh/sJOTX
pH5BtOo0GLBv9F67Q64coV608NlGCzMzo1cwVTATBgNVHSUEDDAKBggrBgEFBQcD
AjAdBgNVHQ4EFgQU61B92kz8104beIYduWOiA2x6TNIwHwYDVR0jBBgwFoAU7a3b
+mclmTeRh1Z894BUVKhoRh8wCgYIKoZIzj0EAwIDSAAwRQIhAJesUtQ2oKIQOuwB
fp4sYu3zVDYej3Mp1YE3t6eQjwXdAiBWFgXXI5C8aQAfxNJrfJCi8YHKq8qC9gZp
F2f5sFXgcA==
-----END CERTIFICATE-----
";

const TEST_CLIENT_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQg/0LYxUYAJ7BlnFHn
iVQX8wbzYE0ydtmVdLafG4RROtyhRANCAATJ0ur5UweCC0luAz558NeXUDijKcGH
PoUcefLYfY9/u0I8wh/sJOTXpH5BtOo0GLBv9F67Q64coV608NlGCzMz
-----END PRIVATE KEY-----
";

const TEST_WRONG_CA_CRT: &str = "-----BEGIN CERTIFICATE-----
MIIBczCCARqgAwIBAgIUPZbrqa+8COPZRz1ACvWSzEZdG38wCgYIKoZIzj0EAwIw
FzEVMBMGA1UEAwwMVW50cnVzdGVkIENBMCAXDTIwMDEwMTAwMDAwMFoYDzIxMjAw
MTAxMDAwMDAwWjAXMRUwEwYDVQQDDAxVbnRydXN0ZWQgQ0EwWTATBgcqhkjOPQIB
BggqhkjOPQMBBwNCAAStgjMf6VJzB2GM68blwF5N/ZwyQtdq6QYE63o78nSn87po
MXVly5uu0+6R/2yAcEiiHlzg3PWAMgJpbzX2bcgmo0IwQDAPBgNVHRMBAf8EBTAD
AQH/MA4GA1UdDwEB/wQEAwIBBjAdBgNVHQ4EFgQULQMXSyFrWTXYjWKgoMa7esZc
vn4wCgYIKoZIzj0EAwIDRwAwRAIgLabSXYLmi4FqRpGJQ+QM48XFFCh8FWHU3gll
5vls7lQCIEGwoQONVidgFzrPvf/ctCsV9fFHfaHVJaBKFz38W+Zx
-----END CERTIFICATE-----
";

struct TlsFixtureFiles {
    _dir: tempfile::TempDir,
    ca_path: String,
    client_crt_path: String,
    client_key_path: String,
    wrong_ca_path: String,
}

impl TlsFixtureFiles {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let write = |name: &str, content: &str| {
            let p = dir.path().join(name);
            std::fs::write(&p, content).unwrap();
            p.to_string_lossy().into_owned()
        };
        let ca_path = write("ca.crt", TEST_CA_CRT);
        let client_crt_path = write("client.crt", TEST_CLIENT_CRT);
        let client_key_path = write("client.key", TEST_CLIENT_KEY);
        let wrong_ca_path = write("wrong-ca.crt", TEST_WRONG_CA_CRT);
        Self {
            _dir: dir,
            ca_path,
            client_crt_path,
            client_key_path,
            wrong_ca_path,
        }
    }
}

fn labels(pairs: &[(&str, &str)]) -> Labels {
    let mut b = LabelsBuilder::new(Labels::empty());
    for (k, v) in pairs {
        b.set(k, v);
    }
    b.labels()
}

fn adapters(pairs: &[(&str, &str)]) -> Vec<LabelAdapter> {
    pairs
        .iter()
        .map(|(k, v)| LabelAdapter {
            name: k.to_string(),
            value: v.to_string(),
        })
        .collect()
}

fn record_rule(name: &str, expr: &str) -> RuleDesc {
    RuleDesc {
        record: name.into(),
        expr: expr.into(),
        ..Default::default()
    }
}

fn alert_rule(name: &str, expr: &str, hold_secs: i64) -> RuleDesc {
    RuleDesc {
        alert: name.into(),
        expr: expr.into(),
        r#for: GoDuration(hold_secs * 1_000_000_000),
        ..Default::default()
    }
}

fn rule_group(user: &str, ns: &str, name: &str, rules: Vec<RuleDesc>) -> RuleGroupDesc {
    RuleGroupDesc {
        user: user.into(),
        namespace: ns.into(),
        name: name.into(),
        rules,
        ..Default::default()
    }
}

fn by_user(groups: Vec<RuleGroupDesc>) -> RuleGroupsByUser {
    let mut m: RuleGroupsByUser = HashMap::new();
    for g in groups {
        m.entry(g.user.clone()).or_default().push(g);
    }
    m
}

struct StaticQueryable {
    samples: Arc<Mutex<HashMap<String, Vec<RuleSample>>>>,
    calls: Arc<Mutex<Vec<(String, String, i64)>>>,
}

impl Default for StaticQueryable {
    fn default() -> Self {
        Self {
            samples: Arc::new(Mutex::new(HashMap::new())),
            calls: Arc::new(Mutex::new(Vec::new())),
        }
    }
}

impl StaticQueryable {
    fn set(&self, expr: &str, samples: Vec<RuleSample>) {
        self.samples.lock().insert(expr.to_string(), samples);
    }
}

#[async_trait]
impl RuleQueryable for StaticQueryable {
    async fn instant_query(&self, query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        self.instant_query_for_tenant("", &[], query, timestamp_ms)
            .await
    }

    async fn instant_query_for_tenant(
        &self,
        tenant: &str,
        _source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<QueryResult, String> {
        self.calls
            .lock()
            .push((tenant.to_string(), query.to_string(), timestamp_ms));
        Ok(QueryResult {
            samples: self.samples.lock().get(query).cloned().unwrap_or_default(),
            ..Default::default()
        })
    }
}

// ============================================================================
// Finding 1 (P0): Self-deadlock on tenant removal (sync_full & sync_partial)
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finding1_tenant_removal_sync_full_and_partial_do_not_deadlock() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().to_string_lossy().into_owned(),
        ..Config::default()
    };
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg,
        Arc::new(TestLimits::new()),
        Arc::new(StaticQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));

    let g_a = rule_group(
        "tenant-a",
        "ns",
        "g1",
        vec![record_rule("r_a", "vector(1)")],
    );
    let g_b = rule_group(
        "tenant-b",
        "ns",
        "g1",
        vec![record_rule("r_b", "vector(2)")],
    );

    manager.sync_full_rule_groups(&by_user(vec![g_a.clone(), g_b.clone()]));
    assert_eq!(manager.manager_metrics.managers_total.get(), 2.0);
    assert!(manager.mapper.path.join("tenant-b").exists());

    // Remove tenant-b via sync_full_rule_groups; must complete without deadlocking.
    let m1 = Arc::clone(&manager);
    let only_a = by_user(vec![g_a.clone()]);
    tokio::time::timeout(
        Duration::from_secs(2),
        tokio::task::spawn_blocking(move || m1.sync_full_rule_groups(&only_a)),
    )
    .await
    .expect("sync_full_rule_groups deadlocked on tenant removal")
    .unwrap();

    assert_eq!(manager.manager_metrics.managers_total.get(), 1.0);
    assert!(manager.user_managers.read().contains_key("tenant-a"));
    assert!(!manager.user_managers.read().contains_key("tenant-b"));
    assert!(!manager.mapper.path.join("tenant-b").exists());

    // Re-add tenant-b, then remove via sync_partial_rule_groups with empty list.
    manager.sync_partial_rule_groups(&by_user(vec![g_b]));
    assert_eq!(manager.manager_metrics.managers_total.get(), 2.0);
    assert!(manager.mapper.path.join("tenant-b").exists());

    let mut remove_b = RuleGroupsByUser::new();
    remove_b.insert("tenant-b".into(), Vec::new());
    let m2 = Arc::clone(&manager);
    tokio::time::timeout(
        Duration::from_secs(2),
        tokio::task::spawn_blocking(move || m2.sync_partial_rule_groups(&remove_b)),
    )
    .await
    .expect("sync_partial_rule_groups deadlocked on tenant removal")
    .unwrap();

    assert_eq!(manager.manager_metrics.managers_total.get(), 1.0);
    assert!(manager.user_managers.read().contains_key("tenant-a"));
    assert!(!manager.user_managers.read().contains_key("tenant-b"));
    assert!(!manager.mapper.path.join("tenant-b").exists());
}

// ============================================================================
// Finding 2 (P0): Cross-tenant recording-rule push leak
// ============================================================================

#[tokio::test]
async fn finding2_shared_distributor_pusher_carries_per_tenant_user_id_for_samples_and_stale() {
    let pushed: Arc<Mutex<Vec<(String, WriteRequest)>>> = Arc::new(Mutex::new(Vec::new()));
    let pushed_ref = Arc::clone(&pushed);
    let shared_pusher: Arc<dyn RulePusher> = Arc::new(DistributorRulePusher::new(
        "tenant-a",
        move |user_id: String, req: WriteRequest| {
            let pushed_ref = Arc::clone(&pushed_ref);
            async move {
                pushed_ref.lock().push((user_id, req));
                Ok(())
            }
        },
    ));

    let q = Arc::new(StaticQueryable::default());
    q.set(
        "expr_a",
        vec![RuleSample::float(labels(&[("env", "a")]), 11.0, 1_000)],
    );
    q.set(
        "expr_b",
        vec![RuleSample::float(labels(&[("env", "b")]), 22.0, 1_000)],
    );

    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().to_string_lossy().into_owned(),
        ..Config::default()
    };
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg,
        Arc::new(TestLimits::new()),
        q.clone(),
        Some(Arc::clone(&shared_pusher)),
        Arc::new(NoopRuleQueryStats),
        None,
    ));

    let mut g_a = rule_group("tenant-a", "ns", "ga", vec![record_rule("rec_a", "expr_a")]);
    g_a.interval = GoDuration(1_000_000_000);
    let mut g_b = rule_group("tenant-b", "ns", "gb", vec![record_rule("rec_b", "expr_b")]);
    g_b.interval = GoDuration(1_000_000_000);
    manager.sync_full_rule_groups(&by_user(vec![g_a.clone(), g_b]));

    // Evaluate tenant-a and tenant-b using TenantRulePusher wrapping the single shared pusher.
    for tenant in ["tenant-a", "tenant-b"] {
        let tq = TenantRuleQueryable {
            inner: Arc::clone(&q) as Arc<dyn RuleQueryable>,
            tenant: tenant.to_string(),
            source_tenants: Vec::new(),
            metrics: None,
        };
        let tp = TenantRulePusher {
            inner: Arc::clone(&shared_pusher),
            tenant: tenant.to_string(),
            metrics: None,
        };
        let mut group = {
            let mut managers = manager.user_managers.write();
            managers.get_mut(tenant).unwrap().groups[0].snapshot()
        };
        group
            .eval(
                &tq,
                Some(&tp),
                10_000,
                Duration::from_secs(1),
                Duration::from_secs(60),
                "http://ruler.example",
            )
            .await;
        let mut managers = manager.user_managers.write();
        managers.get_mut(tenant).unwrap().groups[0] = group;
    }

    // Replace tenant-b's group with another group so gb's series become pending stale markers.
    let g_b_other = rule_group(
        "tenant-b",
        "ns",
        "gb_other",
        vec![record_rule("rec_b2", "expr_b")],
    );
    manager.sync_full_rule_groups(&by_user(vec![g_a, g_b_other]));

    // Flush due stale series far in the future so gb's stale markers are pushed for tenant-b.
    flush_due_stale_series(&manager, i64::MAX / 4).await;

    let records = pushed.lock().clone();
    assert_eq!(
        records.len(),
        3,
        "expected tenant-a sample, tenant-b sample, and tenant-b stale"
    );

    assert_eq!(records[0].0, "tenant-a");
    assert_eq!(records[0].1.timeseries[0].samples[0].value, 11.0);

    assert_eq!(records[1].0, "tenant-b");
    assert_eq!(records[1].1.timeseries[0].samples[0].value, 22.0);

    assert_eq!(records[2].0, "tenant-b");
    assert!(
        is_stale_nan(records[2].1.timeseries[0].samples[0].value),
        "expected stale NaN marker for removed tenant-b group"
    );
}

// ============================================================================
// Finding 3 (P0): TenantRuleQueryable::select_series tenant isolation
// ============================================================================

#[tokio::test]
async fn finding3_tenant_rule_queryable_scopes_select_series_by_tenant() {
    struct MultiTenantSeriesQueryable {
        per_tenant: HashMap<String, Vec<RuleSeries>>,
        recorded_tenants: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl RuleQueryable for MultiTenantSeriesQueryable {
        async fn instant_query(&self, _query: &str, _ts: i64) -> Result<QueryResult, String> {
            Ok(QueryResult::default())
        }

        async fn select_series(&self, _query: &str, _ts: i64) -> Result<Vec<RuleSeries>, String> {
            Err("unscoped select_series must not be called".into())
        }

        async fn select_series_for_tenant(
            &self,
            tenant: &str,
            _query: &str,
            _ts: i64,
        ) -> Result<Vec<RuleSeries>, String> {
            self.recorded_tenants.lock().push(tenant.to_string());
            Ok(self.per_tenant.get(tenant).cloned().unwrap_or_default())
        }
    }

    let now_ms = 2_000_000_i64;
    let mut per_tenant = HashMap::new();
    per_tenant.insert(
        "tenant-a".into(),
        vec![RuleSeries {
            labels: labels(&[
                (METRIC_NAME, ALERT_FOR_STATE_METRIC_NAME),
                ("alertname", "HighErr"),
                ("job", "api"),
            ]),
            samples: vec![(now_ms - 10_000, 1_500.0)],
        }],
    );
    per_tenant.insert(
        "tenant-b".into(),
        vec![RuleSeries {
            labels: labels(&[
                (METRIC_NAME, ALERT_FOR_STATE_METRIC_NAME),
                ("alertname", "HighErr"),
                ("job", "api"),
            ]),
            samples: vec![(now_ms - 10_000, 1_900.0)],
        }],
    );

    let recorded = Arc::new(Mutex::new(Vec::new()));
    let inner: Arc<dyn RuleQueryable> = Arc::new(MultiTenantSeriesQueryable {
        per_tenant,
        recorded_tenants: Arc::clone(&recorded),
    });

    let make_pending_group = |user: &str| {
        let mut g = RuleGroup::from_desc(
            &rule_group(user, "ns", "g", vec![alert_rule("HighErr", "up == 0", 600)]),
            "f".into(),
            false,
        );
        g.for_grace_period = Duration::from_secs(60);
        g.outage_tolerance = Duration::from_secs(3600);
        g.rules[0]
            .as_alerting_mut()
            .unwrap()
            .set_active_alert_for_test(Alert {
                state: AlertState::Pending,
                labels: labels(&[("alertname", "HighErr"), ("job", "api")]),
                active_at_ms: now_ms,
                ..Default::default()
            });
        g
    };

    let tq_a = TenantRuleQueryable {
        inner: Arc::clone(&inner),
        tenant: "tenant-a".into(),
        source_tenants: Vec::new(),
        metrics: None,
    };
    let tq_b = TenantRuleQueryable {
        inner: Arc::clone(&inner),
        tenant: "tenant-b".into(),
        source_tenants: Vec::new(),
        metrics: None,
    };

    let mut group_a = make_pending_group("tenant-a");
    let mut group_b = make_pending_group("tenant-b");
    group_a.restore_for_state(&tq_a, now_ms).await;
    group_b.restore_for_state(&tq_b, now_ms).await;

    let active_a = group_a.rules[0].active_alerts()[0].active_at_ms;
    let active_b = group_b.rules[0].active_alerts()[0].active_at_ms;
    assert_eq!(
        active_a, 1_510_000,
        "tenant-a must restore from tenant-a's state"
    );
    assert_eq!(
        active_b, 1_910_000,
        "tenant-b must restore from tenant-b's state"
    );
    assert_ne!(active_a, active_b);
    assert_eq!(
        *recorded.lock(),
        vec!["tenant-a".to_string(), "tenant-b".to_string()]
    );
}

// ============================================================================
// Finding 4 (P0): Native histogram recording rules (int, float, NHCB)
// ============================================================================

#[tokio::test]
async fn finding4_native_histogram_recording_rules_preserve_int_float_and_nhcb() {
    let int_hist = Histogram {
        counter_reset_hint: CounterResetHint::CounterReset,
        schema: 2,
        zero_threshold: 0.001,
        zero_count: 5,
        count: 42,
        sum: 123.5,
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 2,
            },
            HistogramSpan {
                offset: 1,
                length: 1,
            },
        ],
        negative_spans: vec![HistogramSpan {
            offset: -2,
            length: 1,
        }],
        positive_buckets: vec![3, 1, -2],
        negative_buckets: vec![4],
        custom_values: Vec::new(),
    };
    let float_hist = FloatHistogram {
        counter_reset_hint: CounterResetHint::GaugeType,
        schema: 3,
        zero_threshold: 0.01,
        zero_count: 2.5,
        count: 15.5,
        sum: 77.25,
        positive_spans: vec![HistogramSpan {
            offset: 1,
            length: 2,
        }],
        negative_spans: vec![HistogramSpan {
            offset: -1,
            length: 2,
        }],
        positive_buckets: vec![4.5, 6.25],
        negative_buckets: vec![1.0, 1.25],
        custom_values: Vec::new(),
    };
    let nhcb_float_hist = FloatHistogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: -53,
        zero_threshold: 0.0,
        zero_count: 0.0,
        count: 9.0,
        sum: 12.0,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 3,
        }],
        negative_spans: Vec::new(),
        positive_buckets: vec![2.0, 5.0, 2.0],
        negative_buckets: Vec::new(),
        custom_values: vec![0.1, 0.5, 1.0, 5.0],
    };
    let nhcb_int_hist = Histogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: -53,
        zero_threshold: 0.0,
        zero_count: 0,
        count: 7,
        sum: 8.5,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 2,
        }],
        negative_spans: Vec::new(),
        positive_buckets: vec![3, 1],
        negative_buckets: Vec::new(),
        custom_values: vec![0.25, 1.0, 2.5],
    };

    let q = StaticQueryable::default();
    q.set(
        "src_hist",
        vec![
            RuleSample::int_histogram(labels(&[("kind", "int")]), int_hist.clone(), 5_000),
            RuleSample::float_histogram(labels(&[("kind", "float")]), float_hist.clone(), 5_000),
            RuleSample::float_histogram(
                labels(&[("kind", "nhcb_f")]),
                nhcb_float_hist.clone(),
                5_000,
            ),
            RuleSample::int_histogram(labels(&[("kind", "nhcb_i")]), nhcb_int_hist.clone(), 5_000),
        ],
    );

    let captured: Arc<Mutex<Vec<WriteRequest>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_ref = Arc::clone(&captured);
    let pusher = DistributorRulePusher::new("tenant-h", move |_user: String, req: WriteRequest| {
        let cap_ref = Arc::clone(&cap_ref);
        async move {
            cap_ref.lock().push(req);
            Ok(())
        }
    });

    let mut g = RuleGroup::from_desc(
        &rule_group(
            "tenant-h",
            "ns",
            "hist",
            vec![record_rule("rec_hist", "src_hist")],
        ),
        "f".into(),
        true,
    );
    g.eval(
        &q,
        Some(&pusher),
        5_000,
        Duration::from_secs(60),
        Duration::from_secs(60),
        "http://ruler.example",
    )
    .await;

    let reqs = captured.lock();
    assert_eq!(reqs.len(), 1);
    assert_eq!(reqs[0].timeseries.len(), 4);

    // 1. Integer native histogram
    let hp_int = &reqs[0].timeseries[0].histograms[0];
    assert!(!hp_int.is_float_histogram());
    let rt_int = from_histogram_proto_to_histogram(hp_int);
    assert_eq!(rt_int.schema, int_hist.schema);
    assert_eq!(
        rt_int.counter_reset_hint,
        int_hist.counter_reset_hint as i32
    );
    assert_eq!(rt_int.zero_threshold, int_hist.zero_threshold);
    assert_eq!(rt_int.zero_count, int_hist.zero_count);
    assert_eq!(rt_int.count, int_hist.count);
    assert_eq!(rt_int.sum, int_hist.sum);
    assert_eq!(rt_int.positive_spans.len(), 2);
    assert_eq!(rt_int.positive_spans[0].offset, 0);
    assert_eq!(rt_int.positive_spans[0].length, 2);
    assert_eq!(rt_int.negative_spans.len(), 1);
    assert_eq!(rt_int.negative_spans[0].offset, -2);
    assert_eq!(rt_int.positive_buckets, int_hist.positive_buckets);
    assert_eq!(rt_int.negative_buckets, int_hist.negative_buckets);

    // 2. Float native histogram
    let hp_float = &reqs[0].timeseries[1].histograms[0];
    assert!(hp_float.is_float_histogram());
    let rt_float = from_float_histogram_proto_to_float_histogram(hp_float);
    assert_eq!(rt_float.schema, float_hist.schema);
    assert_eq!(
        rt_float.counter_reset_hint,
        float_hist.counter_reset_hint as i32
    );
    assert_eq!(rt_float.zero_count, float_hist.zero_count);
    assert_eq!(rt_float.count, float_hist.count);
    assert_eq!(rt_float.sum, float_hist.sum);
    assert_eq!(rt_float.positive_spans.len(), 1);
    assert_eq!(rt_float.negative_spans.len(), 1);
    assert_eq!(rt_float.positive_buckets, float_hist.positive_buckets);
    assert_eq!(rt_float.negative_buckets, float_hist.negative_buckets);

    // 3. NHCB float histogram
    let hp_nhcb_f = &reqs[0].timeseries[2].histograms[0];
    assert!(hp_nhcb_f.is_float_histogram());
    let rt_nhcb_f = from_float_histogram_proto_to_float_histogram(hp_nhcb_f);
    assert_eq!(rt_nhcb_f.schema, -53);
    assert_eq!(rt_nhcb_f.custom_values, vec![0.1, 0.5, 1.0, 5.0]);
    assert_eq!(rt_nhcb_f.positive_buckets, vec![2.0, 5.0, 2.0]);

    // 4. NHCB integer histogram
    let hp_nhcb_i = &reqs[0].timeseries[3].histograms[0];
    assert!(!hp_nhcb_i.is_float_histogram());
    let rt_nhcb_i = from_histogram_proto_to_histogram(hp_nhcb_i);
    assert_eq!(rt_nhcb_i.schema, -53);
    assert_eq!(rt_nhcb_i.custom_values, vec![0.25, 1.0, 2.5]);
    assert_eq!(rt_nhcb_i.positive_buckets, vec![3, 1]);
}

// ============================================================================
// Finding 5 (P1): Scheduler reschedules immediately on group replacement/interval change
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finding5_scheduler_reschedules_immediately_when_interval_changes() {
    let q = Arc::new(StaticQueryable::default());
    q.set(
        "up",
        vec![RuleSample::float(labels(&[("job", "app")]), 1.0, 0)],
    );

    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().to_string_lossy().into_owned(),
        ..Config::default()
    };
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg,
        Arc::new(TestLimits::new()),
        Arc::clone(&q) as Arc<dyn RuleQueryable>,
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));

    // Start with a 1-hour interval so the initial task goes to sleep for ~1h.
    let mut slow = rule_group("u", "ns", "g", vec![record_rule("r", "up")]);
    slow.interval = GoDuration(3_600_000_000_000);
    manager.sync_full_rule_groups(&by_user(vec![slow]));

    let scheduler = Arc::new(Scheduler::default());
    scheduler.start(Arc::clone(&manager), None);
    for _ in 0..50 {
        if scheduler.running_groups() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(scheduler.running_groups(), 1);
    assert_eq!(q.calls.lock().len(), 0);

    // Replace the same group key with a 50ms interval and notify the scheduler.
    let mut fast = rule_group("u", "ns", "g", vec![record_rule("r", "up")]);
    fast.interval = GoDuration(50_000_000);
    manager.sync_full_rule_groups(&by_user(vec![fast]));
    scheduler.notify_sync();

    let deadline = Instant::now() + Duration::from_secs(2);
    while Instant::now() < deadline {
        if q.calls.lock().len() >= 3 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let eval_count = q.calls.lock().len();
    scheduler.shutdown(Duration::from_secs(1)).await;
    assert!(
        eval_count >= 3,
        "expected immediate reschedule on interval change (1h -> 50ms), got only {eval_count} evals"
    );
}

// ============================================================================
// Finding 6 (P1): Remote querier bounds in-flight RPC by configured timeout
// ============================================================================

struct HangingHttpGrpcService;

#[tonic::async_trait]
impl Http for HangingHttpGrpcService {
    async fn handle(
        &self,
        _request: tonic::Request<mimir_proto::httpgrpcpb::HttpRequest>,
    ) -> Result<tonic::Response<mimir_proto::httpgrpcpb::HttpResponse>, tonic::Status> {
        tokio::time::sleep(Duration::from_secs(30)).await;
        Ok(tonic::Response::new(
            mimir_proto::httpgrpcpb::HttpResponse::default(),
        ))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finding6_remote_querier_times_out_hanging_http_and_grpc_rpcs() {
    // 1. Hanging HTTP frontend
    let app = axum::Router::new().fallback(|| async {
        tokio::time::sleep(Duration::from_secs(30)).await;
        StatusCode::OK
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let http_addr = listener.local_addr().unwrap();
    let http_srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let http_rt = HttpRoundTripperClient::new(tokio::runtime::Handle::current());
    let http_querier = Arc::new(RemoteQuerier::new(
        http_rt,
        Duration::from_millis(150),
        10.0,
        FORMAT_JSON,
        format!("http://{http_addr}"),
    ));
    let http_rq = RemoteRuleQueryable {
        querier: http_querier,
    };

    let start = Instant::now();
    let err = http_rq
        .instant_query_for_tenant("t1", &[], "up", 1_000)
        .await
        .unwrap_err();
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "hanging HTTP RPC was not bounded by timeout: elapsed={elapsed:?}, err={err}"
    );
    assert!(
        err.contains("deadline") || err.contains("timed out") || err.contains("timeout"),
        "unexpected timeout error: {err}"
    );
    http_srv.abort();

    // 2. Hanging gRPC frontend
    let grpc_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let grpc_addr = grpc_listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(grpc_listener);
    let grpc_srv = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(HttpServer::new(HangingHttpGrpcService))
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });

    let grpc_rt =
        HttpGrpcRoundTripper::new(&grpc_addr.to_string(), tokio::runtime::Handle::current())
            .unwrap();
    let grpc_querier = Arc::new(RemoteQuerier::new(
        grpc_rt,
        Duration::from_millis(150),
        10.0,
        FORMAT_JSON,
        "/prometheus",
    ));
    let grpc_rq = RemoteRuleQueryable {
        querier: grpc_querier,
    };

    let start = Instant::now();
    let err = grpc_rq
        .instant_query_for_tenant("t1", &[], "up", 1_000)
        .await
        .unwrap_err();
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "hanging gRPC RPC was not bounded by timeout: elapsed={elapsed:?}, err={err}"
    );
    assert!(
        err.contains("deadline") || err.contains("DeadlineExceeded") || err.contains("timeout"),
        "unexpected gRPC timeout error: {err}"
    );
    grpc_srv.abort();
}

// ============================================================================
// Finding 7 (P1): Remote querier select_series & error does not mark restored
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finding7_remote_rule_queryable_restores_alerts_for_state_and_errors_do_not_mark_restored()
{
    struct ScriptedReadTransport {
        requests: Arc<Mutex<Vec<HttpRequest>>>,
        fail_next: Arc<Mutex<bool>>,
        now_ms: i64,
    }

    impl HttpRoundTripper for ScriptedReadTransport {
        fn round_trip(&self, request: HttpRequest) -> Result<HttpResponse, String> {
            self.requests.lock().push(request.clone());
            if *self.fail_next.lock() {
                return Ok(HttpResponse {
                    status: 500,
                    headers: BTreeMap::new(),
                    body: b"backend unavailable".to_vec(),
                });
            }
            let raw = snap::raw::Decoder::new()
                .decompress_vec(&request.body)
                .map_err(|e| e.to_string())?;
            let read_req =
                prompb::ReadRequest::decode(raw.as_slice()).map_err(|e| e.to_string())?;
            assert_eq!(read_req.queries.len(), 1);
            let q = &read_req.queries[0];
            assert!(
                q.matchers
                    .iter()
                    .any(|m| m.name == "__name__" && m.value == ALERT_FOR_STATE_METRIC_NAME),
                "missing ALERTS_FOR_STATE matcher: {:?}",
                q.matchers
            );
            assert!(
                q.matchers
                    .iter()
                    .any(|m| m.name == "alertname" && m.value == "HighLatency"),
                "missing alertname matcher: {:?}",
                q.matchers
            );
            let resp = prompb::ReadResponse {
                results: vec![prompb::QueryResult {
                    timeseries: vec![prompb::TimeSeries {
                        labels: vec![
                            prompb::Label {
                                name: "__name__".into(),
                                value: ALERT_FOR_STATE_METRIC_NAME.into(),
                            },
                            prompb::Label {
                                name: "alertname".into(),
                                value: "HighLatency".into(),
                            },
                            prompb::Label {
                                name: "service".into(),
                                value: "checkout".into(),
                            },
                        ],
                        samples: vec![prompb::Sample {
                            value: 1_800.0,
                            timestamp: self.now_ms - 5_000,
                        }],
                    }],
                }],
            };
            let compressed = snap::raw::Encoder::new()
                .compress_vec(&resp.encode_to_vec())
                .map_err(|e| e.to_string())?;
            Ok(HttpResponse {
                status: 200,
                headers: BTreeMap::from([("Content-Type".into(), "application/x-protobuf".into())]),
                body: compressed,
            })
        }
    }

    let now_ms = 2_000_000_i64;
    let requests = Arc::new(Mutex::new(Vec::new()));
    let fail_next = Arc::new(Mutex::new(true));
    let transport = ScriptedReadTransport {
        requests: Arc::clone(&requests),
        fail_next: Arc::clone(&fail_next),
        now_ms,
    };
    let querier = Arc::new(RemoteQuerier::new(
        transport,
        Duration::from_secs(2),
        10.0,
        FORMAT_JSON,
        "http://frontend.local/prometheus",
    ));
    let remote = Arc::new(RemoteRuleQueryable { querier });
    let tq = TenantRuleQueryable {
        inner: remote,
        tenant: "tenant-remote".into(),
        source_tenants: Vec::new(),
        metrics: None,
    };

    let mut group = RuleGroup::from_desc(
        &rule_group(
            "tenant-remote",
            "ns",
            "g",
            vec![alert_rule("HighLatency", "latency > 1", 600)],
        ),
        "f".into(),
        false,
    );
    group.for_grace_period = Duration::from_secs(60);
    group.outage_tolerance = Duration::from_secs(3600);
    group.rules[0]
        .as_alerting_mut()
        .unwrap()
        .set_active_alert_for_test(Alert {
            state: AlertState::Pending,
            labels: labels(&[("alertname", "HighLatency"), ("service", "checkout")]),
            active_at_ms: now_ms,
            ..Default::default()
        });

    // Go marks the rule restored even when the ALERTS_FOR_STATE query fails and
    // never retries; ALERTS/ALERTS_FOR_STATE are emitted on the next evaluation.
    group.restore_for_state(&tq, now_ms).await;
    assert!(
        group.restored,
        "group must be marked restored even when select_series failed"
    );
    assert!(!group.should_restore, "failed restore must not be retried");
    assert!(
        group.rules[0].as_alerting().unwrap().restored(),
        "alerting rule must be marked restored on error"
    );

    let reqs = requests.lock();
    assert_eq!(reqs.len(), 1);
    assert_eq!(
        reqs[0].headers.get("X-Scope-OrgID").map(String::as_str),
        Some("tenant-remote")
    );
    assert!(reqs[0].url.ends_with("/api/v1/read"));
}

// ============================================================================
// Finding 8 (P1): OAuth2-only Alertmanager credentials supported
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finding8_alertmanager_notifier_supports_oauth2_only_credentials() {
    let token_hits = Arc::new(AtomicUsize::new(0));
    let captured_auth: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_form: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let th = Arc::clone(&token_hits);
    let cf = Arc::clone(&captured_form);
    let ca = Arc::clone(&captured_auth);

    let app = axum::Router::new()
        .route(
            "/oauth/token",
            axum::routing::post(move |req: axum::extract::Request| {
                let th = Arc::clone(&th);
                let cf = Arc::clone(&cf);
                async move {
                    th.fetch_add(1, Ordering::Relaxed);
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                        .await
                        .unwrap();
                    cf.lock()
                        .push(format!("{auth}|{}", String::from_utf8_lossy(&body)));
                    axum::Json(serde_json::json!({
                        "access_token": "oauth2-secret-token",
                        "token_type": "Bearer",
                        "expires_in": 3600
                    }))
                }
            }),
        )
        .route(
            "/api/v2/alerts",
            axum::routing::post(move |req: axum::extract::Request| {
                let ca = Arc::clone(&ca);
                async move {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    ca.lock().push(auth);
                    StatusCode::OK
                }
            }),
        );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let mut params = BTreeMap::new();
    params.insert("audience".into(), "alertmanager".into());

    let am_url = format!("http://{addr}");
    let token_url = format!("http://{addr}/oauth/token");
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions {
                max_batch_size: 1,
                ..NotifierOptions::default()
            },
            "http://ruler.example".into(),
            Arc::new(move |user: &str| {
                if user == "both-auth" {
                    AlertmanagerClientConfig {
                        alertmanager_url: am_url.clone(),
                        notifier: NotifierConfig {
                            basic_auth: BasicAuth {
                                username: "u".into(),
                                password: "p".into(),
                            },
                            oauth2: OAuth2Config {
                                client_id: "cid".into(),
                                client_secret: "csec".into(),
                                token_url: token_url.clone(),
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                    }
                } else {
                    AlertmanagerClientConfig {
                        alertmanager_url: am_url.clone(),
                        notifier: NotifierConfig {
                            oauth2: OAuth2Config {
                                client_id: "client-1".into(),
                                client_secret: "secret-1".into(),
                                token_url: token_url.clone(),
                                scopes: vec!["alerts:write".into()],
                                endpoint_params: LimitsMap(params.clone()),
                            },
                            ..Default::default()
                        },
                    }
                }
            }),
            None,
        )
        .unwrap(),
    );

    let alert = Alert {
        state: AlertState::Firing,
        labels: labels(&[("alertname", "OAuthTest")]),
        fired_at_ms: 1_700_000_000_000,
        valid_until_ms: 1_700_000_300_000,
        ..Default::default()
    };

    let shared = SharedNotifier(Arc::clone(&notifier));
    shared
        .send("oauth-tenant", "up == 0", std::slice::from_ref(&alert))
        .await;
    shared
        .send("oauth-tenant", "up == 0", std::slice::from_ref(&alert))
        .await;
    notifier.shutdown(Duration::from_secs(5)).await;

    assert_eq!(
        token_hits.load(Ordering::Relaxed),
        1,
        "token should be fetched once and cached"
    );
    {
        let forms = captured_form.lock();
        assert_eq!(forms.len(), 1);
        assert!(
            forms[0].starts_with("Basic "),
            "expected Basic client auth: {}",
            forms[0]
        );
        assert!(
            forms[0].contains("grant_type=client_credentials"),
            "{}",
            forms[0]
        );
        assert!(
            forms[0].contains("scope=alerts%3Awrite") || forms[0].contains("scope=alerts+write"),
            "{}",
            forms[0]
        );
        assert!(forms[0].contains("audience=alertmanager"), "{}", forms[0]);

        let auths = captured_auth.lock();
        assert_eq!(auths.len(), 2);
        assert!(
            auths.iter().all(|a| a == "Bearer oauth2-secret-token"),
            "{auths:?}"
        );
    }

    // Simultaneous Basic Auth + OAuth2 must still be rejected.
    notifier
        .send_notifier_alerts(
            "both-auth",
            vec![NotifierAlert::from_rule_alert(
                &alert, "http://r", "up == 0",
            )],
        )
        .await;
    assert_eq!(notifier.active_send_loops(), 0);
    assert!(ERR_SIMULTANEOUS_BASIC_AUTH_AND_OAUTH.contains("Basic Auth"));
    srv.abort();
}

// ============================================================================
// Finding 9 (P1): Alertmanager notifier HTTP client honors TLS CA, mTLS, proxy
// ============================================================================

#[derive(Clone)]
struct MockAlertmanagerHttpsService {
    hits: Arc<AtomicUsize>,
}

impl tonic::server::NamedService for MockAlertmanagerHttpsService {
    const NAME: &'static str = "api";
}

impl tower::Service<http::Request<tonic::body::BoxBody>> for MockAlertmanagerHttpsService {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let hits = Arc::clone(&self.hits);
        Box::pin(async move {
            hits.fetch_add(1, Ordering::Relaxed);
            Ok(http::Response::builder()
                .status(http::StatusCode::OK)
                .body(tonic::body::empty_body())
                .unwrap())
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finding9_alertmanager_notifier_honors_tenant_tls_ca_mtls_and_proxy() {
    let certs = TlsFixtureFiles::new();

    // 1. mTLS HTTPS mock Alertmanager server (via tonic Server + accept_http1)
    let mtls_hits = Arc::new(AtomicUsize::new(0));
    let mtls_svc = MockAlertmanagerHttpsService {
        hits: Arc::clone(&mtls_hits),
    };
    let mtls_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mtls_addr = mtls_listener.local_addr().unwrap();
    let mtls_incoming = tokio_stream::wrappers::TcpListenerStream::new(mtls_listener);
    let server_tls = tonic::transport::ServerTlsConfig::new()
        .identity(tonic::transport::Identity::from_pem(
            TEST_SERVER_CRT,
            TEST_SERVER_KEY,
        ))
        .client_ca_root(tonic::transport::Certificate::from_pem(TEST_CA_CRT));
    let mtls_srv = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .tls_config(server_tls)
            .unwrap()
            .accept_http1(true)
            .add_service(mtls_svc)
            .serve_with_incoming(mtls_incoming)
            .await
            .unwrap();
    });

    // 2. Non-mTLS TLS server to verify insecure_skip_verify
    let tls_hits = Arc::new(AtomicUsize::new(0));
    let tls_svc = MockAlertmanagerHttpsService {
        hits: Arc::clone(&tls_hits),
    };
    let tls_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_addr = tls_listener.local_addr().unwrap();
    let tls_incoming = tokio_stream::wrappers::TcpListenerStream::new(tls_listener);
    let tls_only_cfg = tonic::transport::ServerTlsConfig::new().identity(
        tonic::transport::Identity::from_pem(TEST_SERVER_CRT, TEST_SERVER_KEY),
    );
    let tls_srv = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .tls_config(tls_only_cfg)
            .unwrap()
            .accept_http1(true)
            .add_service(tls_svc)
            .serve_with_incoming(tls_incoming)
            .await
            .unwrap();
    });

    // 3. Local HTTP proxy mock (receives absolute-form URI when proxy_url is honored)
    let proxy_uris: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let pu = Arc::clone(&proxy_uris);
    let proxy_app = axum::Router::new().fallback(move |req: axum::extract::Request| {
        let pu = Arc::clone(&pu);
        async move {
            pu.lock().push(req.uri().to_string());
            StatusCode::OK
        }
    });
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let proxy_srv =
        tokio::spawn(async move { axum::serve(proxy_listener, proxy_app).await.unwrap() });

    let ca_path = certs.ca_path.clone();
    let client_crt = certs.client_crt_path.clone();
    let client_key = certs.client_key_path.clone();
    let wrong_ca = certs.wrong_ca_path.clone();

    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://ruler.example".into(),
            Arc::new(move |user: &str| match user {
                "mtls-ok-1" | "mtls-ok-2" => AlertmanagerClientConfig {
                    alertmanager_url: format!("https://localhost:{}", mtls_addr.port()),
                    notifier: NotifierConfig {
                        tls_enabled: true,
                        tls: TlsClientConfig {
                            ca_path: ca_path.clone(),
                            cert_path: client_crt.clone(),
                            key_path: client_key.clone(),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                },
                "wrong-ca" => AlertmanagerClientConfig {
                    alertmanager_url: format!("https://localhost:{}", mtls_addr.port()),
                    notifier: NotifierConfig {
                        tls_enabled: true,
                        tls: TlsClientConfig {
                            ca_path: wrong_ca.clone(),
                            cert_path: client_crt.clone(),
                            key_path: client_key.clone(),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                },
                "insecure-ok" => AlertmanagerClientConfig {
                    alertmanager_url: format!("https://127.0.0.1:{}", tls_addr.port()),
                    notifier: NotifierConfig {
                        tls_enabled: true,
                        tls: TlsClientConfig {
                            insecure_skip_verify: true,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                },
                "proxy-ok" => AlertmanagerClientConfig {
                    alertmanager_url: "http://alertmanager.invalid:9093".into(),
                    notifier: NotifierConfig {
                        proxy_url: format!("http://{proxy_addr}"),
                        ..Default::default()
                    },
                },
                _ => AlertmanagerClientConfig::default(),
            }),
            None,
        )
        .unwrap(),
    );

    let alert = Alert {
        state: AlertState::Firing,
        labels: labels(&[("alertname", "TlsCheck")]),
        fired_at_ms: 1_700_000_000_000,
        valid_until_ms: 1_700_000_300_000,
        ..Default::default()
    };
    let shared = SharedNotifier(Arc::clone(&notifier));

    shared
        .send("mtls-ok-1", "up == 0", std::slice::from_ref(&alert))
        .await;
    shared
        .send("mtls-ok-2", "up == 0", std::slice::from_ref(&alert))
        .await;
    // Two tenants with identical TLS config share one cached reqwest::Client.
    assert_eq!(notifier.cached_client_count(), 1);

    shared
        .send("wrong-ca", "up == 0", std::slice::from_ref(&alert))
        .await;
    shared
        .send("insecure-ok", "up == 0", std::slice::from_ref(&alert))
        .await;
    shared
        .send("proxy-ok", "up == 0", std::slice::from_ref(&alert))
        .await;
    assert_eq!(notifier.cached_client_count(), 4);

    notifier.shutdown(Duration::from_secs(5)).await;

    assert_eq!(
        mtls_hits.load(Ordering::Relaxed),
        2,
        "both mTLS tenants must succeed; wrong-ca must fail"
    );
    assert_eq!(
        notifier
            .metrics()
            .errors
            .with_label_values(&[
                "wrong-ca",
                &format!("https://localhost:{}/api/v2/alerts", mtls_addr.port())
            ])
            .get(),
        1.0
    );
    assert_eq!(
        tls_hits.load(Ordering::Relaxed),
        1,
        "insecure_skip_verify must succeed"
    );
    let uris = proxy_uris.lock();
    assert_eq!(uris.len(), 1);
    assert!(
        uris[0].contains("alertmanager.invalid:9093/api/v2/alerts"),
        "expected request routed through proxy, got {:?}",
        uris[0]
    );

    mtls_srv.abort();
    tls_srv.abort();
    proxy_srv.abort();
}

// ============================================================================
// Finding 10 (P1): gRPC TLS/mTLS for ruler client pool and remote querier
// ============================================================================

struct MockRulerGrpcService {
    synced: Arc<Mutex<Vec<Vec<String>>>>,
}

#[tonic::async_trait]
impl RulerGrpc for MockRulerGrpcService {
    async fn rules(
        &self,
        _request: tonic::Request<mimir_proto::rulerpb::RulesRequest>,
    ) -> Result<tonic::Response<mimir_proto::rulerpb::RulesResponse>, tonic::Status> {
        Ok(tonic::Response::new(
            mimir_proto::rulerpb::RulesResponse::default(),
        ))
    }

    async fn sync_rules(
        &self,
        request: tonic::Request<mimir_proto::rulerpb::SyncRulesRequest>,
    ) -> Result<tonic::Response<mimir_proto::rulerpb::SyncRulesResponse>, tonic::Status> {
        self.synced.lock().push(request.into_inner().user_ids);
        Ok(tonic::Response::new(
            mimir_proto::rulerpb::SyncRulesResponse::default(),
        ))
    }
}

struct OkHttpGrpcService;

#[tonic::async_trait]
impl Http for OkHttpGrpcService {
    async fn handle(
        &self,
        _request: tonic::Request<mimir_proto::httpgrpcpb::HttpRequest>,
    ) -> Result<tonic::Response<mimir_proto::httpgrpcpb::HttpResponse>, tonic::Status> {
        Ok(tonic::Response::new(mimir_proto::httpgrpcpb::HttpResponse {
            code: 200,
            headers: vec![mimir_proto::httpgrpcpb::Header {
                key: "Content-Type".into(),
                values: vec![JSON_CONTENT_TYPE.into()],
            }],
            body: br#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{"__name__":"up"},"value":[1700000000,"1"]}]}}"#
                .to_vec()
                .into(),
        }))
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finding10_grpc_ruler_client_pool_and_remote_querier_honor_tls_mtls() {
    let certs = TlsFixtureFiles::new();
    let synced = Arc::new(Mutex::new(Vec::new()));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let server_tls = tonic::transport::ServerTlsConfig::new()
        .identity(tonic::transport::Identity::from_pem(
            TEST_SERVER_CRT,
            TEST_SERVER_KEY,
        ))
        .client_ca_root(tonic::transport::Certificate::from_pem(TEST_CA_CRT));

    let srv = tokio::spawn({
        let synced = Arc::clone(&synced);
        async move {
            tonic::transport::Server::builder()
                .tls_config(server_tls)
                .unwrap()
                .add_service(RulerServer::new(MockRulerGrpcService { synced }))
                .add_service(HttpServer::new(OkHttpGrpcService))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        }
    });

    let mtls_cfg = GrpcClientConfig {
        tls_enabled: true,
        tls_ca_path: certs.ca_path.clone(),
        tls_cert_path: certs.client_crt_path.clone(),
        tls_key_path: certs.client_key_path.clone(),
        tls_server_name: "localhost".into(),
        ..Default::default()
    };

    // 1. GrpcRulerClientPool over mTLS
    let pool = GrpcRulerClientPool::with_config(mtls_cfg.clone(), None);
    let target = format!("127.0.0.1:{}", addr.port());
    pool.sync_rules(&target, vec!["tenant-1".into()])
        .await
        .expect("mTLS ruler sync_rules must succeed");
    assert_eq!(*synced.lock(), vec![vec!["tenant-1".to_string()]]);

    // Plaintext pool against mTLS server must fail.
    let plaintext_pool = GrpcRulerClientPool::default();
    assert!(plaintext_pool
        .sync_rules(&target, vec!["tenant-1".into()])
        .await
        .is_err());

    // Invalid TLS config (cert without key) must fail cleanly.
    let bad_cfg = GrpcClientConfig {
        tls_enabled: true,
        tls_cert_path: certs.client_crt_path.clone(),
        ..Default::default()
    };
    let bad_pool = GrpcRulerClientPool::with_config(bad_cfg.clone(), None);
    assert!(bad_pool.endpoint(&target).is_err());

    // 2. dial_query_frontend / HttpGrpcRoundTripper over mTLS
    let qf_cfg = QueryFrontendConfig {
        address: format!("dns:///{target}"),
        query_result_response_format: FORMAT_JSON.into(),
        grpc_client_config: mtls_cfg,
        ..Default::default()
    };
    let (rt, base_path) =
        dial_query_frontend(&qf_cfg, "/prometheus", tokio::runtime::Handle::current()).unwrap();
    let querier = Arc::new(RemoteQuerier::new(
        rt,
        Duration::from_secs(2),
        10.0,
        FORMAT_JSON,
        base_path,
    ));
    let samples =
        tokio::task::spawn_blocking(move || querier.query_for("up", 1_700_000_000_000, Some("t1")))
            .await
            .unwrap()
            .expect("mTLS remote querier query must succeed");
    assert_eq!(samples.len(), 1);
    assert_eq!(samples[0].value, 1.0);

    // Invalid TLS config rejected by HttpGrpcRoundTripper::new_with_config
    assert!(HttpGrpcRoundTripper::new_with_config(
        &target,
        &bad_cfg,
        tokio::runtime::Handle::current()
    )
    .is_err());

    srv.abort();
}

// ============================================================================
// Finding 11 (P1): Alertmanager send_loop tasks exit on tenant removal, churn, drop
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finding11_alertmanager_send_loops_exit_on_target_churn_tenant_removal_and_drop() {
    let am1_hits = Arc::new(AtomicUsize::new(0));
    let am2_hits = Arc::new(AtomicUsize::new(0));

    let spawn_am = |hits: Arc<AtomicUsize>| async move {
        let app = axum::Router::new().fallback(move || {
            let hits = Arc::clone(&hits);
            async move {
                hits.fetch_add(1, Ordering::Relaxed);
                StatusCode::OK
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let h = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (addr, h)
    };

    let (addr1, srv1) = spawn_am(Arc::clone(&am1_hits)).await;
    let (addr2, srv2) = spawn_am(Arc::clone(&am2_hits)).await;

    let dns_hosts = Arc::new(Mutex::new(vec![addr1.to_string()]));
    let dns_ref = Arc::clone(&dns_hosts);

    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions {
                refresh_interval: Duration::ZERO,
                ..NotifierOptions::default()
            },
            "http://ruler.example".into(),
            Arc::new(|_user: &str| AlertmanagerClientConfig {
                alertmanager_url: "dns+http://am.service.local:9093".into(),
                notifier: NotifierConfig::default(),
            }),
            None,
        )
        .unwrap()
        .with_dns_resolver(Arc::new(move |_qtype, _host| Ok(dns_ref.lock().clone()))),
    );

    let alert = NotifierAlert {
        labels: BTreeMap::from([("alertname".into(), "LeakCheck".into())]),
        annotations: BTreeMap::new(),
        starts_at_ms: 1_000,
        ends_at_ms: 2_000,
        generator_url: "http://r".into(),
    };

    notifier
        .send_notifier_alerts("tenant-1", vec![alert.clone()])
        .await;
    for _ in 0..100 {
        if am1_hits.load(Ordering::Relaxed) >= 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(am1_hits.load(Ordering::Relaxed), 1);
    assert_eq!(notifier.active_send_loops(), 1);

    // Rotate DNS target from addr1 -> addr2; addr1 loop must exit!
    *dns_hosts.lock() = vec![addr2.to_string()];
    notifier
        .send_notifier_alerts("tenant-1", vec![alert.clone()])
        .await;
    for _ in 0..100 {
        if am2_hits.load(Ordering::Relaxed) >= 1 && notifier.active_send_loops() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(am2_hits.load(Ordering::Relaxed), 1);
    assert_eq!(
        notifier.active_send_loops(),
        1,
        "stale target send_loop must exit after DNS rotation"
    );

    // Remove tenant -> its send_loop must exit!
    notifier.remove_tenant("tenant-1");
    for _ in 0..100 {
        if notifier.active_send_loops() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        notifier.active_send_loops(),
        0,
        "send_loop must exit when tenant is removed"
    );

    // Spawn a loop for tenant-2, then drop Arc<AlertmanagerNotifier>: no Arc<Self> cycle!
    notifier.send_notifier_alerts("tenant-2", vec![alert]).await;
    for _ in 0..100 {
        if am2_hits.load(Ordering::Relaxed) >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(notifier.active_send_loops(), 1);
    let weak = Arc::downgrade(&notifier);
    drop(notifier);
    assert!(
        weak.upgrade().is_none(),
        "AlertmanagerNotifier must not leak via immortal Arc<Self> cycle"
    );

    srv1.abort();
    srv2.abort();
}

// ============================================================================
// Finding 12 (P1): Shutdown drains queued alerts before returning
// ============================================================================

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn finding12_ruler_shutdown_drains_queued_alerts_bounded_by_timeout() {
    let delivered = Arc::new(AtomicUsize::new(0));
    let del = Arc::clone(&delivered);
    let app = axum::Router::new().fallback(move || {
        let del = Arc::clone(&del);
        async move {
            tokio::time::sleep(Duration::from_millis(120)).await;
            del.fetch_add(1, Ordering::Relaxed);
            StatusCode::OK
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().to_string_lossy().into_owned(),
        notification_timeout: Duration::from_secs(5),
        ..Config::default()
    };
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        Arc::new(TestLimits::new()),
        Arc::new(StaticQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Ruler::new(
        cfg,
        manager,
        Arc::new(MemoryRuleStore::new()),
        Arc::new(TestLimits::new()),
    );

    let url = format!("http://{addr}");
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions {
                max_batch_size: 1,
                ..NotifierOptions::default()
            },
            "http://ruler.example".into(),
            Arc::new(move |_| AlertmanagerClientConfig {
                alertmanager_url: url.clone(),
                notifier: NotifierConfig::default(),
            }),
            None,
        )
        .unwrap(),
    );
    let shared: Arc<dyn AlertNotifier> = Arc::new(SharedNotifier(Arc::clone(&notifier)));
    ruler.start_evaluations(Some(Arc::clone(&shared)));

    // Enqueue 3 alerts (with max_batch_size=1 & 120ms server delay -> ~360ms to drain).
    for i in 0..3 {
        let alert = Alert {
            state: AlertState::Firing,
            labels: labels(&[("alertname", &format!("Drain{i}"))]),
            fired_at_ms: 1_700_000_000_000,
            valid_until_ms: 1_700_000_300_000,
            ..Default::default()
        };
        shared.send("tenant-drain", "up == 0", &[alert]).await;
    }

    // Immediately shut down -> must wait for all 3 queued alerts to be delivered.
    ruler.shutdown(Duration::from_secs(5)).await;
    assert_eq!(
        delivered.load(Ordering::Relaxed),
        3,
        "shutdown must wait for all queued alerts to drain"
    );
    assert_eq!(notifier.active_send_loops(), 0);
    srv.abort();

    // Also verify bounded shutdown timeout against a permanently hung Alertmanager.
    let hang_app = axum::Router::new().fallback(|| async {
        tokio::time::sleep(Duration::from_secs(30)).await;
        StatusCode::OK
    });
    let hang_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hang_addr = hang_listener.local_addr().unwrap();
    let hang_srv = tokio::spawn(async move { axum::serve(hang_listener, hang_app).await.unwrap() });

    let hang_url = format!("http://{hang_addr}");
    let hang_notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://ruler.example".into(),
            Arc::new(move |_| AlertmanagerClientConfig {
                alertmanager_url: hang_url.clone(),
                notifier: NotifierConfig::default(),
            }),
            None,
        )
        .unwrap(),
    );
    let hang_shared: Arc<dyn AlertNotifier> = Arc::new(SharedNotifier(Arc::clone(&hang_notifier)));
    ruler.set_notifier(Some(Arc::clone(&hang_shared)));
    hang_shared
        .send(
            "tenant-hang",
            "up == 0",
            &[Alert {
                state: AlertState::Firing,
                labels: labels(&[("alertname", "Hung")]),
                fired_at_ms: 1_000,
                valid_until_ms: 2_000,
                ..Default::default()
            }],
        )
        .await;

    let start = Instant::now();
    ruler.shutdown(Duration::from_millis(150)).await;
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "shutdown must be bounded by timeout"
    );
    hang_srv.abort();
}

// ============================================================================
// Finding 13 (P1): Initial sync retries transient failure & fails startup on persistent error
// ============================================================================

#[tokio::test]
async fn finding13_ruler_initial_sync_retries_transient_and_fails_startup_on_persistent_error() {
    struct CountingFailStore {
        fail_first: usize,
        attempts: Arc<AtomicUsize>,
        inner: MemoryRuleStore,
    }

    #[async_trait]
    impl RuleStore for CountingFailStore {
        async fn list_all_users(&self, opts: StoreOptions) -> Result<Vec<String>, RuleStoreError> {
            let attempt = self.attempts.fetch_add(1, Ordering::Relaxed) + 1;
            if attempt <= self.fail_first {
                return Err(RuleStoreError::Other(format!("store failure #{attempt}")));
            }
            self.inner.list_all_users(opts).await
        }
        async fn list_rule_groups_for_user_and_namespace(
            &self,
            user: &str,
            ns: &str,
            opts: StoreOptions,
        ) -> Result<Vec<RuleGroupDesc>, RuleStoreError> {
            self.inner
                .list_rule_groups_for_user_and_namespace(user, ns, opts)
                .await
        }
        async fn load_rule_groups(
            &self,
            groups: &mut HashMap<String, Vec<RuleGroupDesc>>,
            opts: StoreOptions,
        ) -> Result<Vec<RuleGroupDesc>, RuleStoreError> {
            self.inner.load_rule_groups(groups, opts).await
        }
        async fn get_rule_group(
            &self,
            user: &str,
            ns: &str,
            group: &str,
            opts: StoreOptions,
        ) -> Result<RuleGroupDesc, RuleStoreError> {
            self.inner.get_rule_group(user, ns, group, opts).await
        }
        async fn set_rule_group(
            &self,
            user: &str,
            ns: &str,
            group: &RuleGroupDesc,
        ) -> Result<(), RuleStoreError> {
            self.inner.set_rule_group(user, ns, group).await
        }
        async fn delete_rule_group(
            &self,
            user: &str,
            ns: &str,
            group: &str,
        ) -> Result<(), RuleStoreError> {
            self.inner.delete_rule_group(user, ns, group).await
        }
        async fn delete_namespace(&self, user: &str, ns: &str) -> Result<(), RuleStoreError> {
            self.inner.delete_namespace(user, ns).await
        }
    }

    let make_ruler_with_store = |fail_first: usize| {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            rule_path: dir.path().to_string_lossy().into_owned(),
            ..Config::default()
        };
        let limits = Arc::new(TestLimits::new());
        let manager = Arc::new(DefaultMultiTenantManager::new(
            cfg.clone(),
            Arc::clone(&limits) as Arc<dyn crate::manager::RulesLimits>,
            Arc::new(StaticQueryable::default()),
            None,
            Arc::new(NoopRuleQueryStats),
            None,
        ));
        let attempts = Arc::new(AtomicUsize::new(0));
        let inner = MemoryRuleStore::with_groups(by_user(vec![rule_group(
            "tenant-1",
            "ns",
            "g1",
            vec![record_rule("r1", "vector(1)")],
        )]));
        let store = Arc::new(CountingFailStore {
            fail_first,
            attempts: Arc::clone(&attempts),
            inner,
        });
        let mut ruler = Ruler::new(cfg, Arc::clone(&manager), store, limits);
        ruler.sync_backoff = mimir_common::backoff::BackoffConfig {
            min_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(20),
            max_retries: 3,
        };
        (Arc::new(ruler), manager, attempts, dir)
    };

    // Case A: transient failure (fails twice, succeeds on 3rd attempt)
    let (ruler_ok, mgr_ok, attempts_ok, _dir_ok) = make_ruler_with_store(2);
    ruler_ok
        .initial_sync()
        .await
        .expect("transient initial sync error should succeed on retry");
    assert_eq!(attempts_ok.load(Ordering::Relaxed), 3);
    assert_eq!(mgr_ok.get_rules("tenant-1").len(), 1);

    // Case B: persistent failure -> Ruler::run fails startup instead of starting with zero rules
    let (ruler_err, mgr_err, attempts_err, _dir_err) = make_ruler_with_store(10);
    let err = Arc::clone(&ruler_err)
        .run()
        .await
        .expect_err("persistent initial sync failure must fail startup");
    assert!(
        err.contains("unable to do initial sync") && err.contains("store failure #3"),
        "unexpected startup error: {err}"
    );
    assert_eq!(attempts_err.load(Ordering::Relaxed), 3);
    assert!(mgr_err.get_rules("tenant-1").is_empty());
}

// ============================================================================
// Finding 14 (P1): manager.get_rules returns full rules, labels, annotations, stats
// ============================================================================

#[tokio::test]
async fn finding14_manager_get_rules_populates_rules_metadata_and_stats() {
    let q = Arc::new(StaticQueryable::default());
    q.set(
        "vector(42)",
        vec![RuleSample::float(labels(&[("inst", "a")]), 42.0, 10_000)],
    );

    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().to_string_lossy().into_owned(),
        ..Config::default()
    };
    let manager = DefaultMultiTenantManager::new(
        cfg,
        Arc::new(TestLimits::new()),
        Arc::clone(&q) as Arc<dyn RuleQueryable>,
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    );

    let mut rec = record_rule("job:up:sum", "vector(42)");
    rec.labels = adapters(&[("tier", "backend")]);
    let mut al = alert_rule("ServiceHot", "vector(42)", 0);
    al.keep_firing_for = GoDuration(30_000_000_000);
    al.labels = adapters(&[("severity", "critical")]);
    al.annotations = adapters(&[("summary", "value={{ $value }}")]);

    let mut desc = rule_group("tenant-1", "prod", "core", vec![rec, al]);
    desc.interval = GoDuration(15_000_000_000);
    desc.labels = adapters(&[("cluster", "east")]);
    manager.sync_full_rule_groups(&by_user(vec![desc]));

    // Evaluate once so health, evaluation timestamps, stats, and active alerts are populated.
    let mut evaluated = {
        let managers = manager.user_managers.read();
        managers["tenant-1"].groups[0].snapshot()
    };
    evaluated
        .eval(
            q.as_ref(),
            None,
            10_000,
            Duration::from_secs(60),
            Duration::from_secs(60),
            "http://ruler.example",
        )
        .await;
    manager
        .user_managers
        .write()
        .get_mut("tenant-1")
        .unwrap()
        .groups[0] = evaluated;

    let groups = manager.get_rules("tenant-1");
    assert_eq!(groups.len(), 1);
    let g = &groups[0];
    assert_eq!(g.name, "core");
    assert_eq!(g.namespace, "prod");
    assert_eq!(g.interval, Duration::from_secs(15));
    assert_eq!(g.stats.evaluations, 1);
    // Go records the wall-clock evaluation start, not the scheduled slot.
    assert!(g.last_evaluation_ns > 10_000 * 1_000_000);
    assert_eq!(
        g.rules.len(),
        2,
        "get_rules must populate every rule in the group"
    );
    assert_eq!(g.desc.rules.len(), 2, "desc.rules must also be populated");

    // Recording rule preserved
    let r0 = &g.rules[0];
    assert!(!r0.is_alerting());
    assert_eq!(r0.name(), "job:up:sum");
    assert_eq!(r0.query(), "vector(42)");
    assert_eq!(r0.health().as_str(), "ok");
    assert!(r0.evaluation_timestamp_ns() >= 10_000 * 1_000_000);
    assert_eq!(r0.labels().get("tier"), "backend");
    assert_eq!(r0.labels().get("cluster"), "east");

    // Alerting rule preserved with labels, annotations, health, state, and active alert
    let r1 = &g.rules[1];
    assert!(r1.is_alerting());
    assert_eq!(r1.name(), "ServiceHot");
    assert_eq!(r1.query(), "vector(42)");
    assert_eq!(r1.keep_firing_for(), Duration::from_secs(30));
    assert_eq!(r1.health().as_str(), "ok");
    assert_eq!(r1.state().as_str(), "firing");
    assert_eq!(r1.labels().get("severity"), "critical");
    assert_eq!(
        r1.annotations().unwrap().get("summary"),
        "value={{ $value }}"
    );
    assert_eq!(r1.active_alerts().len(), 1);
    assert_eq!(r1.active_alerts()[0].annotations.get("summary"), "value=42");
}

// ============================================================================
// Round-2 Regression Tests (Bugs 1-6)
// ============================================================================

const TEST_SNI_CA_CRT: &str = "-----BEGIN CERTIFICATE-----
MIIBXjCCAQWgAwIBAgIBATAKBggqhkjOPQQDAjAWMRQwEgYDVQQDDAtUZXN0IFNO
SSBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMTIwMDEwMTAwMDAwMFowFjEUMBIGA1UE
AwwLVGVzdCBTTkkgQ0EwWTATBgcqhkjOPQIBBggqhkjOPQMBBwNCAARKGCedq4qF
QqN8dLY0P/BCq2+HtGSPRb/dv0GN1w4NIFQTrITWjF0sKAHARgYpadR8AxYNTZ0M
uu2uQu+54c4do0IwQDAPBgNVHRMBAf8EBTADAQH/MA4GA1UdDwEB/wQEAwIBBjAd
BgNVHQ4EFgQUYLNaSOtit3/53aKfPqIuWa3S+N0wCgYIKoZIzj0EAwIDRwAwRAIg
dmTQU5/oGZPbMO/KkTsmZFcL4bBE9t6Oq6n+tg0Z/4gCIHnBiJUQ2Z5Ddt8RgAXN
2ajj/WbDcO3cZR3eh9cbfEav
-----END CERTIFICATE-----
";

const TEST_SNI_SERVER_CRT: &str = "-----BEGIN CERTIFICATE-----
MIIBpDCCAUqgAwIBAgIBAjAKBggqhkjOPQQDAjAWMRQwEgYDVQQDDAtUZXN0IFNO
SSBDQTAgFw0yMDAxMDEwMDAwMDBaGA8yMTIwMDEwMTAwMDAwMFowIjEgMB4GA1UE
AwwXYWxlcnRtYW5hZ2VyLm1pbWlyLnRlc3QwWTATBgcqhkjOPQIBBggqhkjOPQMB
BwNCAATMjRONOiJ+YT72VDpGtyeibKb6++cu5YeXTrS07nNR+uNKoWm5Ck0x2F/Z
bvejHIkAR+czFbnTvA/HBzx6gB6/o3sweTAiBgNVHREEGzAZghdhbGVydG1hbmFn
ZXIubWltaXIudGVzdDATBgNVHSUEDDAKBggrBgEFBQcDATAdBgNVHQ4EFgQU3WeL
qIbw3iSzNc2OLShZ/F/Nf1EwHwYDVR0jBBgwFoAUYLNaSOtit3/53aKfPqIuWa3S
+N0wCgYIKoZIzj0EAwIDSAAwRQIhAOidkPIAggVcDJI/5pSDPXCUTn2C6SlRuQ0C
sEfON7kCAiAdLqsYgAISS0qqeqe/CKmZNSSvJGuirEsBoCA5h/wS/g==
-----END CERTIFICATE-----
";

const TEST_SNI_SERVER_KEY: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgZsEEuj5RMd4Cfx+6
PBTBuZ8QW9rY882mntLvrmjiab2hRANCAATMjRONOiJ+YT72VDpGtyeibKb6++cu
5YeXTrS07nNR+uNKoWm5Ck0x2F/ZbvejHIkAR+czFbnTvA/HBzx6gB6/
-----END PRIVATE KEY-----
";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alertmanager_concurrent_send_loop_does_not_overwrite_or_leak() {
    let delivered = Arc::new(AtomicUsize::new(0));
    let del = Arc::clone(&delivered);
    let app = axum::Router::new().fallback(move |req: axum::extract::Request| {
        let del = Arc::clone(&del);
        async move {
            let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                .await
                .unwrap();
            let arr: Vec<serde_json::Value> = serde_json::from_slice(&body).unwrap_or_default();
            del.fetch_add(arr.len(), Ordering::Relaxed);
            StatusCode::OK
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let url = format!("http://{addr}");
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions {
                max_batch_size: 4,
                ..NotifierOptions::default()
            },
            "http://ruler.example".into(),
            Arc::new(move |_| AlertmanagerClientConfig {
                alertmanager_url: url.clone(),
                notifier: NotifierConfig::default(),
            }),
            None,
        )
        .unwrap(),
    );

    let barrier = Arc::new(tokio::sync::Barrier::new(24));
    let mut handles = Vec::new();
    for i in 0..24 {
        let n = Arc::clone(&notifier);
        let b = Arc::clone(&barrier);
        handles.push(tokio::spawn(async move {
            b.wait().await;
            n.send_notifier_alerts(
                "concurrent-tenant",
                vec![NotifierAlert {
                    labels: BTreeMap::from([("alertname".into(), format!("Race{i}"))]),
                    annotations: BTreeMap::new(),
                    starts_at_ms: 1_000,
                    ends_at_ms: 2_000,
                    generator_url: "http://r".into(),
                }],
            )
            .await;
        }));
    }
    futures::future::join_all(handles).await;

    for _ in 0..200 {
        if delivered.load(Ordering::Relaxed) == 24 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        delivered.load(Ordering::Relaxed),
        24,
        "all 24 concurrent alerts must be delivered without overwriting a send_loop"
    );
    assert_eq!(
        notifier.active_send_loops(),
        1,
        "concurrent sends to the same tenant+url must share exactly one send_loop"
    );

    notifier.shutdown(Duration::from_secs(5)).await;
    assert_eq!(notifier.active_send_loops(), 0);
    srv.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alertmanager_dns_race_does_not_spawn_loop_after_remove_or_shutdown() {
    let delivered = Arc::new(AtomicUsize::new(0));
    let del = Arc::clone(&delivered);
    let app = axum::Router::new().fallback(move || {
        let del = Arc::clone(&del);
        async move {
            del.fetch_add(1, Ordering::Relaxed);
            StatusCode::OK
        }
    });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    // Subcase A: remove_tenant while send is paused inside DNS resolution.
    let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
    let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
    let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
    let release_rx = Arc::new(Mutex::new(release_rx));
    let addr_str = addr.to_string();

    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions {
                refresh_interval: Duration::ZERO,
                ..NotifierOptions::default()
            },
            "http://ruler.example".into(),
            Arc::new(|_| AlertmanagerClientConfig {
                alertmanager_url: "dns+http://am.service.local:9093".into(),
                notifier: NotifierConfig::default(),
            }),
            None,
        )
        .unwrap()
        .with_dns_resolver(Arc::new(move |_qtype, _host| {
            if let Some(tx) = entered_tx.lock().take() {
                let _ = tx.send(());
            }
            let _ = release_rx.lock().recv();
            Ok(vec![addr_str.clone()])
        })),
    );

    let alert = NotifierAlert {
        labels: BTreeMap::from([("alertname".into(), "DnsRace".into())]),
        annotations: BTreeMap::new(),
        starts_at_ms: 1_000,
        ends_at_ms: 2_000,
        generator_url: "http://r".into(),
    };

    let n_send = Arc::clone(&notifier);
    let a_send = alert.clone();
    let send_handle = tokio::spawn(async move {
        n_send
            .send_notifier_alerts("tenant-dns", vec![a_send])
            .await;
    });

    tokio::task::spawn_blocking(move || entered_rx.recv().unwrap())
        .await
        .unwrap();
    notifier.remove_tenant("tenant-dns");
    let _ = release_tx.send(());
    send_handle.await.unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        notifier.active_send_loops(),
        0,
        "send resumed after remove_tenant must not spawn a leaked send_loop"
    );
    assert_eq!(delivered.load(Ordering::Relaxed), 0);

    // Subcase B: shutdown while send is paused inside DNS resolution.
    let (entered_tx2, entered_rx2) = std::sync::mpsc::channel::<()>();
    let (release_tx2, release_rx2) = std::sync::mpsc::channel::<()>();
    let entered_tx2 = Arc::new(Mutex::new(Some(entered_tx2)));
    let release_rx2 = Arc::new(Mutex::new(release_rx2));
    let addr_str2 = addr.to_string();

    let notifier2 = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions {
                refresh_interval: Duration::ZERO,
                ..NotifierOptions::default()
            },
            "http://ruler.example".into(),
            Arc::new(|_| AlertmanagerClientConfig {
                alertmanager_url: "dns+http://am.service.local:9093".into(),
                notifier: NotifierConfig::default(),
            }),
            None,
        )
        .unwrap()
        .with_dns_resolver(Arc::new(move |_qtype, _host| {
            if let Some(tx) = entered_tx2.lock().take() {
                let _ = tx.send(());
            }
            let _ = release_rx2.lock().recv();
            Ok(vec![addr_str2.clone()])
        })),
    );

    let n_send2 = Arc::clone(&notifier2);
    let send_handle2 = tokio::spawn(async move {
        n_send2
            .send_notifier_alerts("tenant-dns-2", vec![alert])
            .await;
    });

    tokio::task::spawn_blocking(move || entered_rx2.recv().unwrap())
        .await
        .unwrap();
    notifier2.shutdown(Duration::from_secs(2)).await;
    let _ = release_tx2.send(());
    send_handle2.await.unwrap();

    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(
        notifier2.active_send_loops(),
        0,
        "send resumed after shutdown must not spawn a leaked send_loop"
    );
    assert_eq!(delivered.load(Ordering::Relaxed), 0);
    srv.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alertmanager_evicts_unused_http_clients_on_removal_and_config_change() {
    let app = axum::Router::new().fallback(|| async { StatusCode::OK });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let proxy_for_c = Arc::new(Mutex::new("http://127.0.0.1:18080".to_string()));
    let p_ref = Arc::clone(&proxy_for_c);
    let url = format!("http://{addr}");

    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://ruler.example".into(),
            Arc::new(move |user: &str| match user {
                "tenant-a" | "tenant-b" => AlertmanagerClientConfig {
                    alertmanager_url: url.clone(),
                    notifier: NotifierConfig {
                        tls_enabled: true,
                        tls: TlsClientConfig {
                            insecure_skip_verify: true,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                },
                "tenant-c" => AlertmanagerClientConfig {
                    alertmanager_url: url.clone(),
                    notifier: NotifierConfig {
                        proxy_url: p_ref.lock().clone(),
                        ..Default::default()
                    },
                },
                _ => AlertmanagerClientConfig::default(),
            }),
            None,
        )
        .unwrap(),
    );

    let alert = NotifierAlert {
        labels: BTreeMap::from([("alertname".into(), "CacheEvict".into())]),
        annotations: BTreeMap::new(),
        starts_at_ms: 1_000,
        ends_at_ms: 2_000,
        generator_url: "http://r".into(),
    };

    notifier
        .send_notifier_alerts("tenant-a", vec![alert.clone()])
        .await;
    notifier
        .send_notifier_alerts("tenant-b", vec![alert.clone()])
        .await;
    assert_eq!(notifier.cached_client_count(), 1);

    notifier
        .send_notifier_alerts("tenant-c", vec![alert.clone()])
        .await;
    assert_eq!(notifier.cached_client_count(), 2);

    // Rotate tenant-c's proxy URL -> old proxy client must be evicted immediately.
    *proxy_for_c.lock() = "http://127.0.0.1:18081".into();
    notifier.send_notifier_alerts("tenant-c", vec![alert]).await;
    assert_eq!(
        notifier.cached_client_count(),
        2,
        "old client for replaced tenant config must be evicted"
    );

    // Removing tenant-a keeps shared client alive for tenant-b.
    notifier.remove_tenant("tenant-a");
    assert_eq!(notifier.cached_client_count(), 2);

    // Removing tenant-b drops the last owner of the shared TLS client.
    notifier.remove_tenant("tenant-b");
    assert_eq!(notifier.cached_client_count(), 1);

    // Removing tenant-c evicts the last client.
    notifier.remove_tenant("tenant-c");
    assert_eq!(notifier.cached_client_count(), 0);
    srv.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alertmanager_oauth2_client_secret_post_fallback_and_rfc6749_encoding() {
    use base64::Engine as _;

    // Part A: RFC 6749 §2.3.1 URL-form encoding before Basic base64 encoding.
    let captured_basic: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let cb = Arc::clone(&captured_basic);
    let app_basic = axum::Router::new()
        .route(
            "/oauth/token",
            axum::routing::post(move |req: axum::extract::Request| {
                let cb = Arc::clone(&cb);
                async move {
                    let auth = req
                        .headers()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("")
                        .to_string();
                    cb.lock().push(auth);
                    axum::Json(serde_json::json!({
                        "access_token": "tok-basic-encoded",
                        "token_type": "Bearer",
                        "expires_in": 3600
                    }))
                }
            }),
        )
        .route(
            "/api/v2/alerts",
            axum::routing::post(|| async { StatusCode::OK }),
        );
    let l1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr1 = l1.local_addr().unwrap();
    let srv1 = tokio::spawn(async move { axum::serve(l1, app_basic).await.unwrap() });

    let am1 = format!("http://{addr1}");
    let tok1 = format!("http://{addr1}/oauth/token");
    let notifier1 = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://ruler.example".into(),
            Arc::new(move |_| AlertmanagerClientConfig {
                alertmanager_url: am1.clone(),
                notifier: NotifierConfig {
                    oauth2: OAuth2Config {
                        client_id: "id:with/special+chars=1".into(),
                        client_secret: "sec:ret&val%20!".into(),
                        token_url: tok1.clone(),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            }),
            None,
        )
        .unwrap(),
    );

    let alert = NotifierAlert {
        labels: BTreeMap::from([("alertname".into(), "OAuthRFC".into())]),
        annotations: BTreeMap::new(),
        starts_at_ms: 1_000,
        ends_at_ms: 2_000,
        generator_url: "http://r".into(),
    };
    notifier1
        .send_notifier_alerts("t-enc", vec![alert.clone()])
        .await;
    notifier1.shutdown(Duration::from_secs(5)).await;

    {
        let auths = captured_basic.lock();
        assert_eq!(auths.len(), 1);
        let b64 = auths[0]
            .strip_prefix("Basic ")
            .expect("expected Basic auth");
        let decoded = String::from_utf8(
            base64::engine::general_purpose::STANDARD
                .decode(b64)
                .unwrap(),
        )
        .unwrap();
        assert_eq!(
            decoded, "id%3Awith%2Fspecial%2Bchars%3D1:sec%3Aret%26val%2520%21",
            "client_id and client_secret must be URL-form-encoded before Base64 Basic encoding"
        );
    }
    srv1.abort();

    // Part B: client_secret_post fallback on HTTP 401 and HTTP 400.
    for reject_status in [StatusCode::UNAUTHORIZED, StatusCode::BAD_REQUEST] {
        let token_requests: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
        let alert_auths: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let tr = Arc::clone(&token_requests);
        let aa = Arc::clone(&alert_auths);
        let app_post = axum::Router::new()
            .route(
                "/oauth/token",
                axum::routing::post(move |req: axum::extract::Request| {
                    let tr = Arc::clone(&tr);
                    async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        let body = axum::body::to_bytes(req.into_body(), usize::MAX)
                            .await
                            .unwrap();
                        let body_str = String::from_utf8_lossy(&body).into_owned();
                        tr.lock().push((auth.clone(), body_str.clone()));
                        if !auth.is_empty() {
                            return (reject_status, "basic auth not accepted").into_response();
                        }
                        if body_str.contains("client_id=post-client")
                            && body_str.contains("client_secret=post%3Asecret")
                        {
                            return axum::Json(serde_json::json!({
                                "access_token": "tok-post-body",
                                "token_type": "Bearer",
                                "expires_in": 3600
                            }))
                            .into_response();
                        }
                        (StatusCode::UNAUTHORIZED, "missing form creds").into_response()
                    }
                }),
            )
            .route(
                "/api/v2/alerts",
                axum::routing::post(move |req: axum::extract::Request| {
                    let aa = Arc::clone(&aa);
                    async move {
                        let auth = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        aa.lock().push(auth);
                        StatusCode::OK
                    }
                }),
            );
        use axum::response::IntoResponse as _;
        let l2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr2 = l2.local_addr().unwrap();
        let srv2 = tokio::spawn(async move { axum::serve(l2, app_post).await.unwrap() });

        let am2 = format!("http://{addr2}");
        let tok2 = format!("http://{addr2}/oauth/token");
        let notifier2 = Arc::new(
            AlertmanagerNotifier::new(
                NotifierOptions::default(),
                "http://ruler.example".into(),
                Arc::new(move |_| AlertmanagerClientConfig {
                    alertmanager_url: am2.clone(),
                    notifier: NotifierConfig {
                        oauth2: OAuth2Config {
                            client_id: "post-client".into(),
                            client_secret: "post:secret".into(),
                            token_url: tok2.clone(),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                }),
                None,
            )
            .unwrap(),
        );

        notifier2
            .send_notifier_alerts("t-post", vec![alert.clone()])
            .await;
        notifier2.shutdown(Duration::from_secs(5)).await;

        let reqs = token_requests.lock();
        assert_eq!(
            reqs.len(),
            2,
            "expected Basic probe followed by client_secret_post retry for {reject_status}"
        );
        assert!(reqs[0].0.starts_with("Basic "));
        assert!(reqs[1].0.is_empty());
        assert!(reqs[1].1.contains("client_id=post-client"));
        assert!(reqs[1].1.contains("client_secret=post%3Asecret"));
        assert_eq!(
            *alert_auths.lock(),
            vec!["Bearer tok-post-body".to_string()]
        );
        srv2.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alertmanager_tls_server_name_validates_ip_target_against_dns_cert() {
    let dir = tempfile::tempdir().unwrap();
    let sni_ca_path = dir.path().join("sni-ca.crt");
    std::fs::write(&sni_ca_path, TEST_SNI_CA_CRT).unwrap();
    let sni_ca_str = sni_ca_path.to_string_lossy().into_owned();

    // Server uses a cert valid ONLY for DNS:alertmanager.mimir.test (NO 127.0.0.1 IP SAN).
    let hits = Arc::new(AtomicUsize::new(0));
    let svc = MockAlertmanagerHttpsService {
        hits: Arc::clone(&hits),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let server_tls = tonic::transport::ServerTlsConfig::new().identity(
        tonic::transport::Identity::from_pem(TEST_SNI_SERVER_CRT, TEST_SNI_SERVER_KEY),
    );
    let srv = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .tls_config(server_tls)
            .unwrap()
            .accept_http1(true)
            .add_service(svc)
            .serve_with_incoming(incoming)
            .await
            .unwrap();
    });

    let ip_url = format!("https://127.0.0.1:{}", addr.port());
    let ca_for_cb = sni_ca_str.clone();
    let url_for_cb = ip_url.clone();
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://ruler.example".into(),
            Arc::new(move |user: &str| {
                let server_name = match user {
                    "sni-ok" => "alertmanager.mimir.test".into(),
                    "sni-wrong" => "wrong.mimir.test".into(),
                    _ => String::new(),
                };
                AlertmanagerClientConfig {
                    alertmanager_url: url_for_cb.clone(),
                    notifier: NotifierConfig {
                        tls_enabled: true,
                        tls: TlsClientConfig {
                            ca_path: ca_for_cb.clone(),
                            server_name,
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                }
            }),
            None,
        )
        .unwrap(),
    );

    let alert = NotifierAlert {
        labels: BTreeMap::from([("alertname".into(), "SniTest".into())]),
        annotations: BTreeMap::new(),
        starts_at_ms: 1_000,
        ends_at_ms: 2_000,
        generator_url: "http://r".into(),
    };

    notifier
        .send_notifier_alerts("no-sni", vec![alert.clone()])
        .await;
    notifier
        .send_notifier_alerts("sni-wrong", vec![alert.clone()])
        .await;
    notifier.send_notifier_alerts("sni-ok", vec![alert]).await;
    notifier.shutdown(Duration::from_secs(5)).await;

    assert_eq!(
        hits.load(Ordering::Relaxed),
        1,
        "only the tenant with matching tls.server_name should pass cert validation on IP target"
    );
    let expected_url = format!("{ip_url}/api/v2/alerts");
    assert_eq!(
        notifier
            .metrics()
            .sent
            .with_label_values(&["sni-ok", &expected_url])
            .get(),
        1.0
    );
    assert_eq!(
        notifier
            .metrics()
            .errors
            .with_label_values(&["no-sni", &expected_url])
            .get(),
        1.0
    );
    assert_eq!(
        notifier
            .metrics()
            .errors
            .with_label_values(&["sni-wrong", &expected_url])
            .get(),
        1.0
    );
    srv.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn manager_and_ruler_remove_tenant_notifier_when_last_group_removed() {
    let app = axum::Router::new().fallback(|| async { StatusCode::OK });
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().to_string_lossy().into_owned(),
        ..Config::default()
    };
    let limits = Arc::new(TestLimits::new());
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        Arc::clone(&limits) as Arc<dyn crate::manager::RulesLimits>,
        Arc::new(StaticQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Ruler::new(
        cfg,
        Arc::clone(&manager),
        Arc::new(MemoryRuleStore::new()),
        limits,
    );

    let url = format!("http://{addr}");
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://ruler.example".into(),
            Arc::new(move |_| AlertmanagerClientConfig {
                alertmanager_url: url.clone(),
                notifier: NotifierConfig::default(),
            }),
            None,
        )
        .unwrap(),
    );
    let shared: Arc<dyn AlertNotifier> = Arc::new(SharedNotifier(Arc::clone(&notifier)));
    ruler.start_evaluations(Some(Arc::clone(&shared)));

    let g_a = rule_group("tenant-a", "ns", "g1", vec![record_rule("r1", "vector(1)")]);
    let g_b = rule_group("tenant-b", "ns", "g1", vec![record_rule("r1", "vector(1)")]);
    manager.sync_full_rule_groups(&by_user(vec![g_a, g_b]));

    let alert = Alert {
        state: AlertState::Firing,
        labels: labels(&[("alertname", "TenantCleanup")]),
        fired_at_ms: 1_000,
        valid_until_ms: 2_000,
        ..Default::default()
    };
    shared
        .send("tenant-a", "up == 0", std::slice::from_ref(&alert))
        .await;
    shared
        .send("tenant-b", "up == 0", std::slice::from_ref(&alert))
        .await;
    assert!(notifier.has_tenant("tenant-a"));
    assert!(notifier.has_tenant("tenant-b"));
    assert_eq!(notifier.active_send_loops(), 2);

    // Partial sync removing tenant-a's last group -> cancels & removes tenant-a notifier.
    let mut partial = RuleGroupsByUser::new();
    partial.insert("tenant-a".into(), Vec::new());
    manager.sync_partial_rule_groups(&partial);
    for _ in 0..100 {
        if notifier.active_send_loops() == 1 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!notifier.has_tenant("tenant-a"));
    assert!(notifier.has_tenant("tenant-b"));
    assert_eq!(notifier.active_send_loops(), 1);

    // Full sync omitting tenant-b -> cancels & removes tenant-b notifier.
    manager.sync_full_rule_groups(&RuleGroupsByUser::new());
    for _ in 0..100 {
        if notifier.active_send_loops() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!notifier.has_tenant("tenant-b"));
    assert_eq!(notifier.active_send_loops(), 0);

    // Direct stop_user_manager also removes tenant notifier.
    let g_c = rule_group("tenant-c", "ns", "g1", vec![record_rule("r1", "vector(1)")]);
    manager.sync_full_rule_groups(&by_user(vec![g_c]));
    shared
        .send("tenant-c", "up == 0", std::slice::from_ref(&alert))
        .await;
    assert!(notifier.has_tenant("tenant-c"));
    manager.stop_user_manager("tenant-c");
    for _ in 0..100 {
        if notifier.active_send_loops() == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!notifier.has_tenant("tenant-c"));
    assert_eq!(notifier.active_send_loops(), 0);

    ruler.shutdown(Duration::from_secs(2)).await;
    srv.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn scheduler_replaced_generation_does_not_clobber_new_generation_state_or_emit_stale_alerts()
{
    struct GatedGenerationQueryable {
        gen1_started: Arc<tokio::sync::Notify>,
        gen1_release: Arc<tokio::sync::Notify>,
        gen1_called: Arc<AtomicUsize>,
        gen2_called: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl RuleQueryable for GatedGenerationQueryable {
        async fn instant_query(
            &self,
            query: &str,
            timestamp_ms: i64,
        ) -> Result<QueryResult, String> {
            match query {
                "slow_gen1_expr" => {
                    self.gen1_called.fetch_add(1, Ordering::SeqCst);
                    self.gen1_started.notify_waiters();
                    self.gen1_release.notified().await;
                    Ok(QueryResult {
                        samples: vec![RuleSample::float(
                            labels(&[("gen", "1")]),
                            1.0,
                            timestamp_ms,
                        )],
                        ..Default::default()
                    })
                }
                "fast_gen2_expr" => {
                    self.gen2_called.fetch_add(1, Ordering::SeqCst);
                    Ok(QueryResult {
                        samples: vec![RuleSample::float(
                            labels(&[("gen", "2")]),
                            2.0,
                            timestamp_ms,
                        )],
                        ..Default::default()
                    })
                }
                _ => Ok(QueryResult::default()),
            }
        }
    }

    type SentBatch = (String, Vec<String>);

    struct RecordingNotifier {
        sent: Arc<Mutex<Vec<SentBatch>>>,
    }

    #[async_trait]
    impl AlertNotifier for RecordingNotifier {
        async fn send(&self, _user: &str, expr: &str, alerts: &[Alert]) {
            let gens: Vec<String> = alerts
                .iter()
                .map(|a| a.labels.get("gen").to_string())
                .collect();
            self.sent.lock().push((expr.to_string(), gens));
        }
    }

    let gen1_started = Arc::new(tokio::sync::Notify::new());
    let gen1_release = Arc::new(tokio::sync::Notify::new());
    let gen1_called = Arc::new(AtomicUsize::new(0));
    let gen2_called = Arc::new(AtomicUsize::new(0));
    let queryable = Arc::new(GatedGenerationQueryable {
        gen1_started: Arc::clone(&gen1_started),
        gen1_release: Arc::clone(&gen1_release),
        gen1_called: Arc::clone(&gen1_called),
        gen2_called: Arc::clone(&gen2_called),
    });

    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().to_string_lossy().into_owned(),
        evaluation_interval: Duration::from_millis(30),
        resend_delay: Duration::from_secs(60),
        ..Config::default()
    };
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg,
        Arc::new(TestLimits::new()),
        queryable,
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));

    let mut g1 = rule_group(
        "tenant-1",
        "ns",
        "overlap",
        vec![alert_rule("OverlapAlert", "slow_gen1_expr", 0)],
    );
    g1.interval = GoDuration(30_000_000);
    manager.sync_full_rule_groups(&by_user(vec![g1]));

    let sent = Arc::new(Mutex::new(Vec::new()));
    let notifier: Arc<dyn AlertNotifier> = Arc::new(RecordingNotifier {
        sent: Arc::clone(&sent),
    });
    let scheduler = Arc::new(Scheduler::default());
    scheduler.start(Arc::clone(&manager), Some(notifier));

    // Wait until generation 1 is mid-evaluation inside slow_gen1_expr.
    tokio::time::timeout(Duration::from_secs(5), gen1_started.notified())
        .await
        .expect("gen 1 must start evaluating");

    // Replace group with generation 2 (different expression) BEFORE gen 1 completes.
    let mut g2 = rule_group(
        "tenant-1",
        "ns",
        "overlap",
        vec![alert_rule("OverlapAlert", "fast_gen2_expr", 0)],
    );
    g2.interval = GoDuration(30_000_000);
    manager.sync_full_rule_groups(&by_user(vec![g2]));
    scheduler.notify_sync();

    // Release gen 1 as well in case it hasn't observed cancellation yet.
    gen1_release.notify_waiters();

    for _ in 0..200 {
        if gen2_called.load(Ordering::SeqCst) >= 1 && !sent.lock().is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        gen2_called.load(Ordering::SeqCst) >= 1,
        "gen 2 must evaluate after replacing gen 1"
    );

    scheduler.shutdown(Duration::from_secs(2)).await;

    let groups = manager.get_rules("tenant-1");
    assert_eq!(groups.len(), 1);
    let active = groups[0].rules[0].active_alerts();
    assert_eq!(active.len(), 1);
    assert_eq!(
        active[0].labels.get("gen"),
        "2",
        "stale gen-1 evaluation must never overwrite gen-2 active alert state"
    );

    let recorded = sent.lock();
    assert!(!recorded.is_empty());
    assert!(
        recorded
            .iter()
            .all(|(expr, gens)| expr == "fast_gen2_expr" && gens == &vec!["2".to_string()]),
        "stale gen-1 evaluation must never emit notifications after replacement: {recorded:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ruler_wires_ruler_client_tls_config_into_default_grpc_pool() {
    let certs = TlsFixtureFiles::new();
    let synced = Arc::new(Mutex::new(Vec::new()));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let server_tls = tonic::transport::ServerTlsConfig::new()
        .identity(tonic::transport::Identity::from_pem(
            TEST_SERVER_CRT,
            TEST_SERVER_KEY,
        ))
        .client_ca_root(tonic::transport::Certificate::from_pem(TEST_CA_CRT));

    let srv = tokio::spawn({
        let synced = Arc::clone(&synced);
        async move {
            tonic::transport::Server::builder()
                .tls_config(server_tls)
                .unwrap()
                .add_service(RulerServer::new(MockRulerGrpcService { synced }))
                .serve_with_incoming(incoming)
                .await
                .unwrap();
        }
    });

    let ring = Arc::new(
        crate::ring::RulerRing::from_desc(
            crate::ring::desc_from_instances(vec![crate::ring::instance_desc(
                "peer-1",
                &addr.to_string(),
                vec![1, 2, 3],
                mimir_proto::ringpb::InstanceState::Active,
            )]),
            1,
        )
        .unwrap(),
    );

    let make_ruler = |ruler_client: GrpcClientConfig| {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            rule_path: dir.path().to_string_lossy().into_owned(),
            ruler_client,
            ..Config::default()
        };
        let limits = Arc::new(TestLimits::new());
        let manager = Arc::new(DefaultMultiTenantManager::new(
            cfg.clone(),
            Arc::clone(&limits) as Arc<dyn crate::manager::RulesLimits>,
            Arc::new(StaticQueryable::default()),
            None,
            Arc::new(NoopRuleQueryStats),
            None,
        ));
        let ruler = Ruler::new(cfg, manager, Arc::new(MemoryRuleStore::new()), limits);
        ruler.set_ring(crate::ruler::RulerRingMembership {
            ring: Arc::clone(&ring),
            instance_id: "self-ruler".into(),
            instance_addr: "127.0.0.1:1".into(),
        });
        (ruler, dir)
    };

    // Ruler with valid mTLS ruler_client config succeeds without manual set_client_pool().
    let (ok_ruler, _d1) = make_ruler(GrpcClientConfig {
        tls_enabled: true,
        tls_ca_path: certs.ca_path.clone(),
        tls_cert_path: certs.client_crt_path.clone(),
        tls_key_path: certs.client_key_path.clone(),
        tls_server_name: "localhost".into(),
        ..Default::default()
    });
    ok_ruler
        .notify_sync_rules_to_ring(vec!["tenant-tls".into()])
        .await;
    assert_eq!(*synced.lock(), vec![vec!["tenant-tls".to_string()]]);
    ok_ruler
        .get_rules_distributed("tenant-tls", mimir_proto::rulerpb::RulesRequest::default())
        .await
        .expect("get_rules_distributed must use configured ruler_client mTLS");

    // Ruler with wrong CA fails peer RPC.
    let (bad_ruler, _d2) = make_ruler(GrpcClientConfig {
        tls_enabled: true,
        tls_ca_path: certs.wrong_ca_path.clone(),
        tls_cert_path: certs.client_crt_path.clone(),
        tls_key_path: certs.client_key_path.clone(),
        tls_server_name: "localhost".into(),
        ..Default::default()
    });
    assert!(
        bad_ruler
            .get_rules_distributed("tenant-tls", mimir_proto::rulerpb::RulesRequest::default())
            .await
            .is_err(),
        "wrong CA in ruler_client must fail peer RPC"
    );

    srv.abort();
}

#[test]
fn ruler_stop_outside_tokio_does_not_panic_and_drains_cleanly() {
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();

    let delivered = Arc::new(AtomicUsize::new(0));
    let (addr, srv_handle) = rt.block_on({
        let delivered = Arc::clone(&delivered);
        async move {
            let app = axum::Router::new().fallback(move || {
                let delivered = Arc::clone(&delivered);
                async move {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    delivered.fetch_add(1, Ordering::Relaxed);
                    StatusCode::OK
                }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let h = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            (addr, h)
        }
    });

    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().to_string_lossy().into_owned(),
        notification_timeout: Duration::from_secs(5),
        ..Config::default()
    };
    let limits = Arc::new(TestLimits::new());
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        Arc::clone(&limits) as Arc<dyn crate::manager::RulesLimits>,
        Arc::new(StaticQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let ruler = Arc::new(Ruler::new(
        cfg,
        manager,
        Arc::new(MemoryRuleStore::new()),
        limits,
    ));

    let url = format!("http://{addr}");
    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions {
                max_batch_size: 1,
                ..NotifierOptions::default()
            },
            "http://ruler.example".into(),
            Arc::new(move |_| AlertmanagerClientConfig {
                alertmanager_url: url.clone(),
                notifier: NotifierConfig::default(),
            }),
            None,
        )
        .unwrap(),
    );
    let shared: Arc<dyn AlertNotifier> = Arc::new(SharedNotifier(Arc::clone(&notifier)));

    rt.block_on(async {
        ruler.start_evaluations(Some(Arc::clone(&shared)));
        for i in 0..2 {
            shared
                .send(
                    "tenant-sync-stop",
                    "up == 0",
                    &[Alert {
                        state: AlertState::Firing,
                        labels: labels(&[("alertname", &format!("Stop{i}"))]),
                        fired_at_ms: 1_000,
                        valid_until_ms: 2_000,
                        ..Default::default()
                    }],
                )
                .await;
        }
    });

    // Call ruler.stop() on a plain OS thread outside any Tokio runtime context.
    let ruler_for_thread = Arc::clone(&ruler);
    std::thread::spawn(move || {
        ruler_for_thread.stop();
    })
    .join()
    .expect("Ruler::stop() outside Tokio must not panic");

    assert_eq!(delivered.load(Ordering::Relaxed), 2);
    assert_eq!(notifier.active_send_loops(), 0);
    srv_handle.abort();
    drop(rt);
}

#[tokio::test]
async fn ruler_initial_sync_surfaces_ring_lookup_and_mapping_errors() {
    // Case A: ring lookup error (empty ring with groups in store) -> retries and returns Err.
    {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            rule_path: dir.path().to_string_lossy().into_owned(),
            ..Config::default()
        };
        let limits = Arc::new(TestLimits::new());
        let manager = Arc::new(DefaultMultiTenantManager::new(
            cfg.clone(),
            Arc::clone(&limits) as Arc<dyn crate::manager::RulesLimits>,
            Arc::new(StaticQueryable::default()),
            None,
            Arc::new(NoopRuleQueryStats),
            None,
        ));
        let store = Arc::new(MemoryRuleStore::with_groups(by_user(vec![rule_group(
            "tenant-1",
            "ns",
            "g1",
            vec![record_rule("r1", "vector(1)")],
        )])));
        let mut ruler = Ruler::new(cfg, manager, store, limits);
        ruler.sync_backoff = mimir_common::backoff::BackoffConfig {
            min_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(10),
            max_retries: 2,
        };
        let empty_ring = Arc::new(
            crate::ring::RulerRing::from_desc(crate::ring::desc_from_instances(Vec::new()), 1)
                .unwrap(),
        );
        ruler.set_ring(crate::ruler::RulerRingMembership {
            ring: empty_ring,
            instance_id: "r1".into(),
            instance_addr: "10.0.0.1:9095".into(),
        });

        let err = ruler
            .initial_sync()
            .await
            .expect_err("initial_sync must fail when ring lookup fails");
        assert!(err.contains("ring"), "unexpected error: {err}");
        assert!(
            *ruler.metrics.ring_check_errors.lock() >= 2,
            "initial_sync must retry ring failures with backoff"
        );
    }

    // Case B: a tenant's local rule-file mapping failure is logged and flagged via
    // last_reload_successful=0; initial_sync still succeeds and other tenants sync.
    {
        let dir = tempfile::tempdir().unwrap();
        let cfg = Config {
            rule_path: dir.path().to_string_lossy().into_owned(),
            ..Config::default()
        };
        let limits = Arc::new(TestLimits::new());
        let registry = prometheus::Registry::new();
        let manager = Arc::new(DefaultMultiTenantManager::new(
            cfg.clone(),
            Arc::clone(&limits) as Arc<dyn crate::manager::RulesLimits>,
            Arc::new(StaticQueryable::default()),
            None,
            Arc::new(NoopRuleQueryStats),
            Some(&registry),
        ));
        let long_namespace = "n".repeat(300);
        let store = Arc::new(MemoryRuleStore::with_groups(by_user(vec![
            rule_group(
                "tenant-1",
                &long_namespace,
                "g1",
                vec![record_rule("r1", "vector(1)")],
            ),
            rule_group("tenant-2", "ns", "g2", vec![record_rule("r2", "vector(1)")]),
        ])));
        let mut ruler = Ruler::new(cfg, Arc::clone(&manager), store, limits);
        ruler.sync_backoff = mimir_common::backoff::BackoffConfig {
            min_backoff: Duration::from_millis(5),
            max_backoff: Duration::from_millis(10),
            max_retries: 2,
        };

        ruler
            .initial_sync()
            .await
            .expect("initial_sync must not fail on a tenant's local rule mapping failure");
        let reload: HashMap<String, f64> = registry
            .gather()
            .into_iter()
            .filter(|family| family.get_name() == "cortex_ruler_config_last_reload_successful")
            .flat_map(|family| family.get_metric().to_vec())
            .map(|metric| {
                let user = metric
                    .get_label()
                    .iter()
                    .find(|label| label.get_name() == "user")
                    .map(|label| label.get_value().to_string())
                    .unwrap_or_default();
                (user, metric.get_gauge().get_value())
            })
            .collect();
        assert_eq!(reload.get("tenant-1"), Some(&0.0), "{reload:?}");
        assert_eq!(reload.get("tenant-2"), Some(&1.0), "{reload:?}");
        assert_eq!(manager.get_rules("tenant-2").len(), 1);
        assert!(manager.get_rules("tenant-1").is_empty());
    }
}

#[tokio::test]
async fn single_tenant_queryables_refuse_cross_tenant_and_unbound_tenant_reads() {
    use crate::query::{ClassicRuleQueryable, StreamingRuleQueryable};

    let alert_labels = labels(&[
        (METRIC_NAME, ALERT_FOR_STATE_METRIC_NAME),
        ("alertname", "PendingSecret"),
    ]);

    // 1. ClassicRuleQueryable
    let classic_storage: Arc<dyn mimir_promql::engine::Queryable> =
        Arc::new(mimir_promql::engine::StaticSeries::new(vec![Box::new(
            mimir_promql::engine::StorageSeries::from_points(
                alert_labels.clone(),
                &[(10_000, 100.0)],
                &[],
            ),
        )]));
    let classic_engine = Arc::new(mimir_promql::engine::Engine::new(
        mimir_promql::engine::EngineOpts::default(),
    ));

    let unbound_classic =
        ClassicRuleQueryable::new(Arc::clone(&classic_engine), Arc::clone(&classic_storage));
    assert!(unbound_classic
        .select_series_for_tenant("tenant-b", "ALERTS_FOR_STATE[5m]", 10_000)
        .await
        .is_err());
    assert!(unbound_classic
        .instant_query_for_tenant("tenant-b", &[], "ALERTS_FOR_STATE", 10_000)
        .await
        .is_err());

    let bound_classic =
        ClassicRuleQueryable::new(classic_engine, classic_storage).with_tenant("tenant-a");
    let ok_series = bound_classic
        .select_series_for_tenant("tenant-a", "ALERTS_FOR_STATE[5m]", 10_000)
        .await
        .expect("matching tenant must succeed");
    assert_eq!(ok_series.len(), 1);
    assert!(bound_classic
        .select_series_for_tenant("tenant-b", "ALERTS_FOR_STATE[5m]", 10_000)
        .await
        .is_err());
    assert!(bound_classic
        .instant_query_for_tenant("tenant-a", &[], "ALERTS_FOR_STATE", 10_000)
        .await
        .is_ok());
    assert!(bound_classic
        .instant_query_for_tenant("tenant-b", &[], "ALERTS_FOR_STATE", 10_000)
        .await
        .is_err());
    assert!(bound_classic
        .instant_query_for_tenant("tenant-a", &["tenant-b".into()], "ALERTS_FOR_STATE", 10_000)
        .await
        .is_err());

    // 2. StreamingRuleQueryable
    let stream_storage: Arc<dyn mimir_streamingpromql::operators::selectors::Storage> = Arc::new(
        mimir_streamingpromql::operators::selectors::MemoryStorage::new(vec![Arc::new(
            mimir_streamingpromql::operators::selectors::MemorySeries::from_floats(
                alert_labels,
                vec![(10_000, 100.0)],
            ),
        )]),
    );
    let stream_engine = Arc::new(
        mimir_streamingpromql::Engine::new(
            mimir_streamingpromql::EngineOptions::default(),
            mimir_streamingpromql::QueryLimits::default(),
        )
        .unwrap(),
    );

    let unbound_stream =
        StreamingRuleQueryable::new(Arc::clone(&stream_engine), Arc::clone(&stream_storage));
    assert!(unbound_stream
        .select_series_for_tenant("tenant-b", "ALERTS_FOR_STATE[5m]", 10_000)
        .await
        .is_err());
    assert!(unbound_stream
        .instant_query_for_tenant("tenant-b", &[], "ALERTS_FOR_STATE", 10_000)
        .await
        .is_err());

    let bound_stream =
        StreamingRuleQueryable::new(stream_engine, stream_storage).with_tenant("tenant-a");
    let ok_stream_series = bound_stream
        .select_series_for_tenant("tenant-a", "ALERTS_FOR_STATE[5m]", 10_000)
        .await
        .expect("matching tenant must succeed");
    assert_eq!(ok_stream_series.len(), 1);
    assert!(bound_stream
        .select_series_for_tenant("tenant-b", "ALERTS_FOR_STATE[5m]", 10_000)
        .await
        .is_err());
    assert!(bound_stream
        .instant_query_for_tenant("tenant-a", &[], "ALERTS_FOR_STATE", 10_000)
        .await
        .is_ok());
    assert!(bound_stream
        .instant_query_for_tenant("tenant-b", &[], "ALERTS_FOR_STATE", 10_000)
        .await
        .is_err());
    assert!(bound_stream
        .instant_query_for_tenant("tenant-a", &["tenant-b".into()], "ALERTS_FOR_STATE", 10_000)
        .await
        .is_err());
}
#[derive(Clone)]
struct MockOAuth2TokenHttpsService {
    hits: Arc<AtomicUsize>,
    token: String,
}

impl tonic::server::NamedService for MockOAuth2TokenHttpsService {
    const NAME: &'static str = "token";
}

impl tower::Service<http::Request<tonic::body::BoxBody>> for MockOAuth2TokenHttpsService {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let hits = Arc::clone(&self.hits);
        let token = self.token.clone();
        Box::pin(async move {
            hits.fetch_add(1, Ordering::Relaxed);
            let body =
                format!(r#"{{"access_token":"{token}","token_type":"Bearer","expires_in":300}}"#);
            Ok(http::Response::builder()
                .status(http::StatusCode::OK)
                .header("content-type", "application/json")
                .body(tonic::body::boxed(axum::body::Body::from(body)))
                .unwrap())
        })
    }
}

#[derive(Clone)]
struct MockBearerAlertmanagerHttpsService {
    hits: Arc<AtomicUsize>,
    auth_headers: Arc<Mutex<Vec<String>>>,
}

impl tonic::server::NamedService for MockBearerAlertmanagerHttpsService {
    const NAME: &'static str = "api";
}

impl tower::Service<http::Request<tonic::body::BoxBody>> for MockBearerAlertmanagerHttpsService {
    type Response = http::Response<tonic::body::BoxBody>;
    type Error = std::convert::Infallible;
    type Future = std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<Self::Response, Self::Error>> + Send>,
    >;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<tonic::body::BoxBody>) -> Self::Future {
        let hits = Arc::clone(&self.hits);
        let auth_headers = Arc::clone(&self.auth_headers);
        Box::pin(async move {
            hits.fetch_add(1, Ordering::Relaxed);
            let auth = req
                .headers()
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            auth_headers.lock().push(auth);
            Ok(http::Response::builder()
                .status(http::StatusCode::OK)
                .body(tonic::body::empty_body())
                .unwrap())
        })
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oauth2_token_client_does_not_inherit_alertmanager_tls_server_name_override() {
    let dir = tempfile::tempdir().unwrap();
    let ca_bundle_path = dir.path().join("ca-bundle.crt");
    std::fs::write(&ca_bundle_path, format!("{TEST_SNI_CA_CRT}\n{TEST_CA_CRT}")).unwrap();
    let ca_bundle = ca_bundle_path.to_string_lossy().into_owned();

    // Alertmanager presents cert valid ONLY for DNS:alertmanager.mimir.test.
    let am_hits = Arc::new(AtomicUsize::new(0));
    let am_auths = Arc::new(Mutex::new(Vec::new()));
    let am_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let am_addr = am_listener.local_addr().unwrap();
    let am_srv = tokio::spawn({
        let svc = MockBearerAlertmanagerHttpsService {
            hits: Arc::clone(&am_hits),
            auth_headers: Arc::clone(&am_auths),
        };
        let tls = tonic::transport::ServerTlsConfig::new().identity(
            tonic::transport::Identity::from_pem(TEST_SNI_SERVER_CRT, TEST_SNI_SERVER_KEY),
        );
        async move {
            tonic::transport::Server::builder()
                .tls_config(tls)
                .unwrap()
                .accept_http1(true)
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(am_listener))
                .await
                .unwrap();
        }
    });

    // OAuth2 IdP #1 presents cert valid for localhost / 127.0.0.1 (NOT alertmanager.mimir.test).
    let idp_ok_hits = Arc::new(AtomicUsize::new(0));
    let idp_ok_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let idp_ok_addr = idp_ok_listener.local_addr().unwrap();
    let idp_ok_srv = tokio::spawn({
        let svc = MockOAuth2TokenHttpsService {
            hits: Arc::clone(&idp_ok_hits),
            token: "idp-access-token".into(),
        };
        let tls = tonic::transport::ServerTlsConfig::new().identity(
            tonic::transport::Identity::from_pem(TEST_SERVER_CRT, TEST_SERVER_KEY),
        );
        async move {
            tonic::transport::Server::builder()
                .tls_config(tls)
                .unwrap()
                .accept_http1(true)
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                    idp_ok_listener,
                ))
                .await
                .unwrap();
        }
    });

    // OAuth2 IdP #2 mistakenly presents the Alertmanager cert (DNS:alertmanager.mimir.test).
    // Standard TLS verification for https://localhost:<port>/token MUST reject it.
    let idp_bad_hits = Arc::new(AtomicUsize::new(0));
    let idp_bad_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let idp_bad_addr = idp_bad_listener.local_addr().unwrap();
    let idp_bad_srv = tokio::spawn({
        let svc = MockOAuth2TokenHttpsService {
            hits: Arc::clone(&idp_bad_hits),
            token: "should-never-be-used".into(),
        };
        let tls = tonic::transport::ServerTlsConfig::new().identity(
            tonic::transport::Identity::from_pem(TEST_SNI_SERVER_CRT, TEST_SNI_SERVER_KEY),
        );
        async move {
            tonic::transport::Server::builder()
                .tls_config(tls)
                .unwrap()
                .accept_http1(true)
                .add_service(svc)
                .serve_with_incoming(tokio_stream::wrappers::TcpListenerStream::new(
                    idp_bad_listener,
                ))
                .await
                .unwrap();
        }
    });

    let am_url = format!("https://127.0.0.1:{}", am_addr.port());
    let idp_ok_url = format!("https://localhost:{}/token/issue", idp_ok_addr.port());
    let idp_bad_url = format!("https://localhost:{}/token/issue", idp_bad_addr.port());

    let notifier = Arc::new(
        AlertmanagerNotifier::new(
            NotifierOptions::default(),
            "http://ruler.example".into(),
            Arc::new({
                let am_url = am_url.clone();
                let ca_bundle = ca_bundle.clone();
                let idp_ok_url = idp_ok_url.clone();
                let idp_bad_url = idp_bad_url.clone();
                move |user: &str| {
                    let token_url = if user == "ok-idp" {
                        idp_ok_url.clone()
                    } else {
                        idp_bad_url.clone()
                    };
                    AlertmanagerClientConfig {
                        alertmanager_url: am_url.clone(),
                        notifier: NotifierConfig {
                            tls_enabled: true,
                            tls: TlsClientConfig {
                                ca_path: ca_bundle.clone(),
                                server_name: "alertmanager.mimir.test".into(),
                                ..Default::default()
                            },
                            oauth2: OAuth2Config {
                                client_id: "ruler-client".into(),
                                client_secret: "ruler-secret".into(),
                                token_url,
                                ..Default::default()
                            },
                            ..Default::default()
                        },
                    }
                }
            }),
            None,
        )
        .unwrap(),
    );

    let alert = NotifierAlert {
        labels: BTreeMap::from([("alertname".into(), "OAuth2TlsCheck".into())]),
        annotations: BTreeMap::new(),
        starts_at_ms: 1_000,
        ends_at_ms: 2_000,
        generator_url: "http://r".into(),
    };

    notifier
        .send_notifier_alerts("ok-idp", vec![alert.clone()])
        .await;
    notifier
        .send_notifier_alerts("wrong-idp-cert", vec![alert])
        .await;
    notifier.shutdown(Duration::from_secs(5)).await;

    let expected_url = format!("{am_url}/api/v2/alerts");
    assert_eq!(idp_ok_hits.load(Ordering::Relaxed), 1);
    assert_eq!(idp_bad_hits.load(Ordering::Relaxed), 0);
    assert_eq!(am_hits.load(Ordering::Relaxed), 1);
    assert_eq!(
        *am_auths.lock(),
        vec!["Bearer idp-access-token".to_string()]
    );
    assert_eq!(
        notifier
            .metrics()
            .sent
            .with_label_values(&["ok-idp", &expected_url])
            .get(),
        1.0
    );
    assert_eq!(
        notifier
            .metrics()
            .errors
            .with_label_values(&["wrong-idp-cert", &expected_url])
            .get(),
        1.0
    );

    am_srv.abort();
    idp_ok_srv.abort();
    idp_bad_srv.abort();
}

#[tokio::test]
async fn ruler_live_sync_skips_failing_ring_lookup_while_initial_sync_fails_and_retries() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = Config {
        rule_path: dir.path().to_string_lossy().into_owned(),
        ..Config::default()
    };

    // RF=1 ring with 1 healthy ACTIVE ruler (self) and 1 ACTIVE peer with an expired heartbeat:
    // groups whose token maps to the unhealthy peer fail ring.get() with TooFewReplicas, while
    // groups mapping to self succeed.
    let mut unhealthy_peer = crate::ring::instance_desc(
        "ruler-2",
        "10.0.0.2:9095",
        vec![u32::MAX],
        mimir_proto::ringpb::InstanceState::Active,
    );
    unhealthy_peer.timestamp = 1;
    let ring = Arc::new(
        crate::ring::RulerRing::from_desc(
            crate::ring::desc_from_instances(vec![
                crate::ring::instance_desc(
                    "ruler-1",
                    "10.0.0.1:9095",
                    vec![u32::MAX / 2],
                    mimir_proto::ringpb::InstanceState::Active,
                ),
                unhealthy_peer,
            ]),
            1,
        )
        .unwrap(),
    );

    let bad_tenant = "bad-tenant".to_string();
    let good_tenant = "good-tenant".to_string();
    let good_group_v1 = (0..100)
        .map(|i| {
            rule_group(
                &good_tenant,
                "ns",
                &format!("g-{i}"),
                vec![record_rule("r1", "vector(1)")],
            )
        })
        .find(|g| {
            ring.owns_group(g, "10.0.0.1:9095", crate::ruler::RuleSyncReason::Periodic) == Ok(true)
        })
        .expect("must find rule group owned by ruler-1");
    let bad_group = (0..100)
        .map(|i| {
            rule_group(
                &bad_tenant,
                "ns",
                &format!("bad-g-{i}"),
                vec![record_rule("r_bad", "vector(1)")],
            )
        })
        .find(|g| {
            ring.owns_group(g, "10.0.0.1:9095", crate::ruler::RuleSyncReason::Initial)
                .is_err()
        })
        .expect("must find rule group mapping to unhealthy peer");

    let limits = Arc::new(TestLimits::new());

    let store = Arc::new(MemoryRuleStore::with_groups(by_user(vec![
        bad_group,
        good_group_v1.clone(),
    ])));
    let manager = Arc::new(DefaultMultiTenantManager::new(
        cfg.clone(),
        Arc::clone(&limits) as Arc<dyn crate::manager::RulesLimits>,
        Arc::new(StaticQueryable::default()),
        None,
        Arc::new(NoopRuleQueryStats),
        None,
    ));
    let mut ruler = Ruler::new(
        cfg,
        manager,
        Arc::clone(&store) as Arc<dyn crate::RuleStore>,
        limits,
    );
    ruler.sync_backoff = mimir_common::backoff::BackoffConfig {
        min_backoff: Duration::from_millis(5),
        max_backoff: Duration::from_millis(10),
        max_retries: 2,
    };
    ruler.set_ring(crate::ruler::RulerRingMembership {
        ring: Arc::clone(&ring),
        instance_id: "ruler-1".into(),
        instance_addr: "10.0.0.1:9095".into(),
    });

    // 1. initial_sync must fail and retry when any group's ring ownership lookup errors.
    let err = ruler
        .initial_sync()
        .await
        .expect_err("initial_sync must fail on ring ownership error");
    assert!(err.contains("ring"), "unexpected error: {err}");
    let errors_after_initial = *ruler.metrics.ring_check_errors.lock();
    assert!(errors_after_initial >= 2);
    assert!(ruler.group_states(&good_tenant).is_empty());

    // 2. Periodic live sync logs & skips the failing group while still applying healthy tenants.
    ruler
        .sync_rules(&[], crate::ruler::RuleSyncReason::Periodic, true)
        .await
        .expect("periodic sync must remain resilient to single-group ring error");
    assert!(*ruler.metrics.ring_check_errors.lock() > errors_after_initial);
    assert!(ruler.group_states(&bad_tenant).is_empty());
    let states = ruler.group_states(&good_tenant);
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].rules.len(), 1);

    // 3. API-triggered live sync also skips the failing group and reloads the healthy tenant.
    let mut good_group_v2 = good_group_v1.clone();
    good_group_v2.rules.push(record_rule("r2", "vector(2)"));
    store
        .set_rule_group(&good_tenant, "ns", &good_group_v2)
        .await
        .unwrap();
    let errors_before_api = *ruler.metrics.ring_check_errors.lock();
    ruler
        .sync_rules(
            &[bad_tenant.clone(), good_tenant.clone()],
            crate::ruler::RuleSyncReason::ApiChange,
            false,
        )
        .await
        .expect("API-triggered sync must remain resilient to single-group ring error");
    assert!(*ruler.metrics.ring_check_errors.lock() > errors_before_api);
    assert!(ruler.group_states(&bad_tenant).is_empty());
    let states = ruler.group_states(&good_tenant);
    assert_eq!(states.len(), 1);
    assert_eq!(states[0].rules.len(), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn alertmanager_notifier_guards_inflight_tenant_build_against_remove_shutdown_and_rotation() {
    let spawn_am = || async {
        let hits = Arc::new(AtomicUsize::new(0));
        let h = Arc::clone(&hits);
        let app = axum::Router::new().fallback(move || {
            let h = Arc::clone(&h);
            async move {
                h.fetch_add(1, Ordering::Relaxed);
                StatusCode::OK
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let srv = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (format!("http://{addr}"), hits, srv)
    };

    let alert = NotifierAlert {
        labels: BTreeMap::from([("alertname".into(), "RaceCheck".into())]),
        annotations: BTreeMap::new(),
        starts_at_ms: 1_000,
        ends_at_ms: 2_000,
        generator_url: "http://r".into(),
    };

    // Case A: remove_tenant() during in-flight TenantNotifier construction prevents zombie insert.
    {
        let (am_url, am_hits, srv) = spawn_am().await;
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let entered_tx = Mutex::new(Some(entered_tx));
        let release_rx = Mutex::new(Some(release_rx));

        let notifier = Arc::new(
            AlertmanagerNotifier::new(
                NotifierOptions::default(),
                "http://ruler.example".into(),
                Arc::new({
                    let am_url = am_url.clone();
                    move |_user: &str| {
                        if let Some(tx) = entered_tx.lock().take() {
                            let _ = tx.send(());
                        }
                        if let Some(rx) = release_rx.lock().take() {
                            let _ = rx.recv();
                        }
                        AlertmanagerClientConfig {
                            alertmanager_url: am_url.clone(),
                            notifier: NotifierConfig::default(),
                        }
                    }
                }),
                None,
            )
            .unwrap(),
        );

        let n = Arc::clone(&notifier);
        let a = alert.clone();
        let build_task = tokio::task::spawn_blocking(move || {
            tokio::runtime::Handle::current()
                .block_on(n.send_notifier_alerts("tenant-rm", vec![a]));
        });

        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("config callback never entered");
        notifier.remove_tenant("tenant-rm");
        release_tx.send(()).unwrap();
        build_task.await.unwrap();

        assert!(!notifier.has_tenant("tenant-rm"));
        assert_eq!(notifier.active_send_loops(), 0);
        assert_eq!(notifier.cached_client_count(), 0);
        assert_eq!(am_hits.load(Ordering::Relaxed), 0);
        srv.abort();
    }

    // Case B: shutdown() during in-flight TenantNotifier construction prevents zombie insert.
    {
        let (am_url, am_hits, srv) = spawn_am().await;
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let entered_tx = Mutex::new(Some(entered_tx));
        let release_rx = Mutex::new(Some(release_rx));

        let notifier = Arc::new(
            AlertmanagerNotifier::new(
                NotifierOptions::default(),
                "http://ruler.example".into(),
                Arc::new({
                    let am_url = am_url.clone();
                    move |_user: &str| {
                        if let Some(tx) = entered_tx.lock().take() {
                            let _ = tx.send(());
                        }
                        if let Some(rx) = release_rx.lock().take() {
                            let _ = rx.recv();
                        }
                        AlertmanagerClientConfig {
                            alertmanager_url: am_url.clone(),
                            notifier: NotifierConfig::default(),
                        }
                    }
                }),
                None,
            )
            .unwrap(),
        );

        let n = Arc::clone(&notifier);
        let a = alert.clone();
        let build_task = tokio::task::spawn_blocking(move || {
            tokio::runtime::Handle::current()
                .block_on(n.send_notifier_alerts("tenant-shut", vec![a]));
        });

        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("config callback never entered");
        notifier.shutdown(Duration::from_secs(1)).await;
        release_tx.send(()).unwrap();
        build_task.await.unwrap();

        assert!(!notifier.has_tenant("tenant-shut"));
        assert_eq!(notifier.active_send_loops(), 0);
        assert_eq!(notifier.cached_client_count(), 0);
        assert_eq!(am_hits.load(Ordering::Relaxed), 0);
        srv.abort();
    }

    // Case C: concurrent config rotation prevents stale v1 build from overwriting newer v2.
    {
        let (am1_url, am1_hits, srv1) = spawn_am().await;
        let (am2_url, am2_hits, srv2) = spawn_am().await;
        let calls = Arc::new(AtomicUsize::new(0));
        let (entered_tx, entered_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let entered_tx = Mutex::new(Some(entered_tx));
        let release_rx = Mutex::new(Some(release_rx));

        let notifier = Arc::new(
            AlertmanagerNotifier::new(
                NotifierOptions {
                    max_batch_size: 1,
                    ..NotifierOptions::default()
                },
                "http://ruler.example".into(),
                Arc::new({
                    let am1_url = am1_url.clone();
                    let am2_url = am2_url.clone();
                    let calls = Arc::clone(&calls);
                    move |_user: &str| {
                        let call = calls.fetch_add(1, Ordering::SeqCst);
                        if call == 0 {
                            if let Some(tx) = entered_tx.lock().take() {
                                let _ = tx.send(());
                            }
                            if let Some(rx) = release_rx.lock().take() {
                                let _ = rx.recv();
                            }
                            AlertmanagerClientConfig {
                                alertmanager_url: am1_url.clone(),
                                notifier: NotifierConfig::default(),
                            }
                        } else {
                            AlertmanagerClientConfig {
                                alertmanager_url: am2_url.clone(),
                                notifier: NotifierConfig::default(),
                            }
                        }
                    }
                }),
                None,
            )
            .unwrap(),
        );

        let n = Arc::clone(&notifier);
        let a = alert.clone();
        let stale_task = tokio::task::spawn_blocking(move || {
            tokio::runtime::Handle::current()
                .block_on(n.send_notifier_alerts("tenant-rot", vec![a]));
        });

        entered_rx
            .recv_timeout(Duration::from_secs(5))
            .expect("stale v1 config callback never entered");

        // Concurrent v2 send completes first and installs am2.
        notifier
            .send_notifier_alerts("tenant-rot", vec![alert.clone()])
            .await;

        // Now release stale v1 build; it must see generation changed and NOT overwrite am2.
        release_tx.send(()).unwrap();
        stale_task.await.unwrap();

        // Subsequent send must still route to am2, never am1.
        notifier
            .send_notifier_alerts("tenant-rot", vec![alert])
            .await;
        notifier.shutdown(Duration::from_secs(5)).await;

        assert_eq!(am1_hits.load(Ordering::Relaxed), 0);
        assert_eq!(am2_hits.load(Ordering::Relaxed), 3);
        srv1.abort();
        srv2.abort();
    }
}
