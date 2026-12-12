#![allow(dead_code)]

//! Ported from github.com/grafana/mimir/pkg/costattribution/{manager_test.go,sample_tracker_test.go,
//! active_tracker_test.go,costattributionmodel/labels_test.go}

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use mimir_config::{
    CostAttributionLabel, CostAttributionTrackerConfig, LimitsConfig, ModelDuration, Overrides,
};
use mimir_distributor::costattribution::{
    output_label, output_labels, validate_label, validate_labels, ActiveSeriesTracker, Descriptor,
    Manager, SampleTracker, TrackerKind, DEFAULT_TRACKER_NAME,
};
use mimir_tsdb::labels::Labels;
use prometheus::Registry;

const TEST_ATTRIBUTION_COOLDOWN: Duration = Duration::from_secs(20 * 60);

fn unix(secs: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs(secs)
}

fn ca_labels(pairs: &[(&str, &str)]) -> Vec<CostAttributionLabel> {
    pairs
        .iter()
        .map(|(i, o)| CostAttributionLabel {
            input: (*i).to_string(),
            output: (*o).to_string(),
        })
        .collect()
}

fn trackers(
    entries: &[(&str, Vec<CostAttributionLabel>, bool)],
) -> BTreeMap<String, CostAttributionTrackerConfig> {
    entries
        .iter()
        .map(|(n, l, internal)| {
            (
                (*n).to_string(),
                CostAttributionTrackerConfig {
                    labels: l.clone(),
                    internal: *internal,
                },
            )
        })
        .collect()
}

fn default_tracker(pairs: &[(&str, &str)]) -> BTreeMap<String, CostAttributionTrackerConfig> {
    trackers(&[(DEFAULT_TRACKER_NAME, ca_labels(pairs), false)])
}

fn limits(max_card: i64, base: BTreeMap<String, CostAttributionTrackerConfig>) -> LimitsConfig {
    LimitsConfig {
        max_cost_attribution_cardinality: max_card,
        cost_attribution_trackers: base,
        ..LimitsConfig::default()
    }
}

fn no_trackers_default() -> LimitsConfig {
    LimitsConfig {
        cost_attribution_trackers: BTreeMap::new(),
        additional_cost_attribution_trackers: BTreeMap::new(),
        ..LimitsConfig::default()
    }
}

fn overrides(tenants: Vec<(&str, LimitsConfig)>) -> Overrides {
    let map: HashMap<String, LimitsConfig> = tenants
        .into_iter()
        .map(|(k, v)| (k.to_string(), v))
        .collect();
    Overrides::with_static_map(no_trackers_default(), map)
}

fn set_tenants(o: &Overrides, tenants: Vec<(&str, LimitsConfig)>) {
    o.clear_static_overrides();
    for (k, v) in tenants {
        o.set_static_override(k, Some(v));
    }
}

/// Go: newManagerWithLimits (cleanup 5s, inactive timeout 10s).
fn new_manager(
    tenants: Vec<(&str, LimitsConfig)>,
) -> (Arc<Manager>, Overrides, Registry, Registry) {
    let o = overrides(tenants);
    let reg = Registry::new();
    let ca_reg = Registry::new();
    let m = Manager::new(Duration::from_secs(10), o.clone(), Some(&reg), &ca_reg).unwrap();
    (m, o, reg, ca_reg)
}

fn lbls(pairs: &[(&str, &str)]) -> Labels {
    Labels::from_pairs(pairs.iter().copied())
}

/// Renders the gathered families named in `names` as a set of `name{sorted labels} value` lines plus
/// `# HELP` lines, mirroring Go's `testutil.GatherAndCompare` semantics.
fn gather(reg: &Registry, names: &[&str]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for mf in reg.gather() {
        if !names.contains(&mf.get_name()) || mf.get_metric().is_empty() {
            continue;
        }
        out.insert(format!("# HELP {} {}", mf.get_name(), mf.get_help()));
        for m in mf.get_metric() {
            let mut pairs: Vec<String> = m
                .get_label()
                .iter()
                .map(|l| format!("{}=\"{}\"", l.get_name(), l.get_value()))
                .collect();
            pairs.sort();
            let v = if m.has_counter() {
                m.get_counter().get_value()
            } else {
                m.get_gauge().get_value()
            };
            out.insert(format!("{}{{{}}} {}", mf.get_name(), pairs.join(","), v));
        }
    }
    out
}

fn expected(text: &str, names: &[&str]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    for line in text.lines().map(str::trim).filter(|l| !l.is_empty()) {
        if line.starts_with("# TYPE") {
            continue;
        }
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let name = rest.split_whitespace().next().unwrap();
            if names.contains(&name) {
                out.insert(line.to_string());
            }
            continue;
        }
        let name = line.split('{').next().unwrap();
        if !names.contains(&name) {
            continue;
        }
        let (series, value) = line.rsplit_once(' ').unwrap();
        let open = series.find('{').unwrap();
        let inner = &series[open + 1..series.len() - 1];
        let mut pairs: Vec<&str> = inner.split(',').filter(|s| !s.is_empty()).collect();
        pairs.sort();
        let v: f64 = value.parse().unwrap();
        out.insert(format!("{}{{{}}} {}", name, pairs.join(","), v));
    }
    out
}

fn assert_metrics(reg: &Registry, text: &str, names: &[&str]) {
    assert_eq!(expected(text, names), gather(reg, names));
}

fn sum_metric(reg: &Registry, name: &str) -> f64 {
    reg.gather()
        .iter()
        .filter(|mf| mf.get_name() == name)
        .flat_map(|mf| mf.get_metric())
        .map(|m| {
            if m.has_counter() {
                m.get_counter().get_value()
            } else {
                m.get_gauge().get_value()
            }
        })
        .sum()
}

const CA_ALL: [&str; 6] = [
    "cortex_discarded_attributed_samples_total",
    "cortex_distributor_received_attributed_samples_total",
    "cortex_ingester_attributed_active_series",
    "cortex_ingester_attributed_active_native_histogram_series",
    "cortex_ingester_attributed_active_native_histogram_buckets",
    "cortex_attributed_series_overflow_labels",
];
const OPERATIONAL: [&str; 5] = [
    "cortex_cost_attribution_sample_tracker_cardinality",
    "cortex_cost_attribution_sample_tracker_overflown",
    "cortex_cost_attribution_active_series_tracker_cardinality",
    "cortex_cost_attribution_active_series_tracker_overflown",
    "cortex_cost_attribution_tracker_creation_errors_total",
];

const HELP_DISCARDED: &str = "# HELP cortex_discarded_attributed_samples_total The total number of samples that were discarded per attribution.";
const HELP_RECEIVED: &str = "# HELP cortex_distributor_received_attributed_samples_total The total number of samples that were received per attribution.";
const HELP_BUCKETS: &str = "# HELP cortex_ingester_attributed_active_native_histogram_buckets The total number of active native histogram buckets per user and attribution.";
const HELP_NH: &str = "# HELP cortex_ingester_attributed_active_native_histogram_series The total number of active native histogram series per user and attribution.";
const HELP_AS: &str = "# HELP cortex_ingester_attributed_active_series The total number of active series per user and attribution.";
const HELP_OVERFLOW: &str = "# HELP cortex_attributed_series_overflow_labels The overflow labels for this tenant. This metric is always 1 for tenants with active series, it is only used to have the overflow labels available in the recording rules without knowing their names.";
const HELP_AS_CARD: &str = "# HELP cortex_cost_attribution_active_series_tracker_cardinality The cardinality of a cost attribution active series tracker for each user.";
const HELP_S_CARD: &str = "# HELP cortex_cost_attribution_sample_tracker_cardinality The cardinality of a cost attribution sample tracker for each user.";
const HELP_S_OVERFLOWN: &str = "# HELP cortex_cost_attribution_sample_tracker_overflown This metric is exported with value 1 when a sample tracker for a user is overflown. It's not exported otherwise.";
const HELP_ERRORS: &str = "# HELP cortex_cost_attribution_tracker_creation_errors_total The total number of errors creating cost attribution trackers for each user.";

fn user1() -> LimitsConfig {
    limits(5, default_tracker(&[("team", "my_team")]))
}

fn user2() -> LimitsConfig {
    limits(2, BTreeMap::new())
}

fn user3() -> LimitsConfig {
    limits(
        2,
        default_tracker(&[("department", "my_department"), ("service", "my_service")]),
    )
}

fn user4() -> LimitsConfig {
    limits(5, default_tracker(&[("platform", "my_platform")]))
}

fn user5() -> LimitsConfig {
    limits(10, default_tracker(&[("a", "a")]))
}

fn user6() -> LimitsConfig {
    limits(5, default_tracker(&[("team", "eng_team")]))
}

fn user7() -> LimitsConfig {
    LimitsConfig {
        cost_attribution_cooldown: ModelDuration(TEST_ATTRIBUTION_COOLDOWN.as_nanos() as i64),
        ..limits(2, default_tracker(&[("team", "my_team")]))
    }
}

fn new_test_manager() -> (Arc<Manager>, Overrides, Registry, Registry) {
    new_manager(vec![
        ("user1", user1()),
        ("user2", user2()),
        ("user3", user3()),
        ("user4", user4()),
        ("user5", user5()),
        ("user6", user6()),
        ("user7", user7()),
        ("user8", user8()),
        ("user9", user9()),
    ])
}

fn sample_tracker(m: &Manager, user: &str) -> Arc<SampleTracker> {
    m.sample_tracker(user).unwrap()
}

fn active_tracker(m: &Manager, user: &str) -> Arc<ActiveSeriesTracker> {
    m.active_series_tracker(user).unwrap()
}

fn debug(
    m: &Manager,
    kind: TrackerKind,
    user: &str,
    name: &str,
) -> mimir_distributor::costattribution::TrackerDebug {
    m.debug_tracker(kind, user, name).unwrap()
}

fn user8() -> LimitsConfig {
    LimitsConfig {
        additional_cost_attribution_trackers: trackers(&[(
            "by-platform",
            ca_labels(&[("platform", "my_platform")]),
            false,
        )]),
        ..limits(5, default_tracker(&[("team", "my_team")]))
    }
}

fn user9() -> LimitsConfig {
    LimitsConfig {
        additional_cost_attribution_trackers: trackers(&[
            ("by-team", ca_labels(&[("team", "my_team")]), true),
            ("by-service", ca_labels(&[("service", "my_service")]), true),
        ]),
        ..limits(3, BTreeMap::new())
    }
}

// Upstream: pkg/costattribution/sample_tracker_test.go::TestSampleTracker_inactiveObservations
#[test]
fn sample_tracker_inactive_observations() {
    // Go purges the individual tracker with deadline=t; here via the manager with now=t+inactiveTimeout.
    let (m, ..) = new_manager(vec![("user1", user1())]);
    let st = m.sample_tracker("user1").unwrap();
    st.increment_discarded_samples_pairs(&[("team", "foo")], 1.0, "invalid-metrics-name", unix(1));
    st.increment_discarded_samples_pairs(&[("team", "bar")], 2.0, "out-of-window-sample", unix(12));
    st.increment_discarded_samples_pairs(&[("team", "baz")], 3.0, "invalid-metrics-name", unix(20));
    let observed = |m: &Manager| {
        m.debug_tracker(TrackerKind::Samples, "user1", DEFAULT_TRACKER_NAME)
            .map_or(0, |d| d.observed)
    };
    assert_eq!(observed(&m), 3);
    m.purge_inactive_attributions_until(unix(0) + m.inactive_timeout());
    assert_eq!(observed(&m), 3);
    m.purge_inactive_attributions_until(unix(10) + m.inactive_timeout());
    assert_eq!(observed(&m), 2);
    m.purge_inactive_attributions_until(unix(15) + m.inactive_timeout());
    assert_eq!(observed(&m), 1);
    m.purge_inactive_attributions_until(unix(25) + m.inactive_timeout());
    assert_eq!(observed(&m), 0);
}

// Upstream: pkg/costattribution/active_tracker_test.go::TestNewActiveTracker
#[test]
fn new_active_tracker() {
    let good_one = ca_labels(&[("good_label", "good_label")]);
    let good_many = ca_labels(&[
        ("good_label", "good_label"),
        ("another_good_label", "another_good_label"),
    ]);
    let bad_one = ca_labels(&[("__bad_label__", "__bad_label__")]);
    let bad_many = ca_labels(&[
        ("good_label", "good_label"),
        ("__bad_label__", "__bad_label__"),
    ]);
    let expected = "failed to create an active series tracker for tenant tenant-1: \"__bad_label__\" is not a valid label name for metric \"cortex_ingester_attributed_active_series\"";

    for labels in [good_one, good_many] {
        assert!(ActiveSeriesTracker::new_for_tests(
            "tenant-1",
            DEFAULT_TRACKER_NAME,
            labels,
            10,
            Duration::from_secs(60),
        )
        .is_ok());
    }
    for labels in [bad_one, bad_many] {
        let err = ActiveSeriesTracker::new_for_tests(
            "tenant-1",
            DEFAULT_TRACKER_NAME,
            labels,
            10,
            Duration::from_secs(60),
        )
        .err()
        .unwrap();
        assert_eq!(err, expected);
    }
}

// Upstream: pkg/costattribution/active_tracker_test.go::TestActiveTracker_hasSameLabels
#[test]
fn active_tracker_has_same_labels() {
    let (m, ..) = new_test_manager();
    m.active_series_tracker("user1");
    assert_eq!(
        debug(&m, TrackerKind::ActiveSeries, "user1", DEFAULT_TRACKER_NAME).labels,
        ca_labels(&[("team", "my_team")])
    );
}

// Upstream: pkg/costattribution/active_tracker_test.go::TestActiveTracker_IncrementDecrement
#[test]
fn active_tracker_increment_decrement() {
    let (m, ..) = new_test_manager();
    let cat = active_tracker(&m, "user3");
    let lbls1 = lbls(&[("department", "foo"), ("service", "bar")]);
    let lbls2 = lbls(&[("department", "bar"), ("service", "baz")]);
    let lbls3 = lbls(&[("department", "baz"), ("service", "foo")]);
    let lbls4 = lbls(&[("department", "baz"), ("service", "foo4")]);
    let lbls5 = lbls(&[("department", "baz5"), ("service", "foo")]);
    let state = || debug(&m, TrackerKind::ActiveSeries, "user3", DEFAULT_TRACKER_NAME);

    cat.increment(&lbls1, unix(1), -1);
    assert_eq!(state().overflow_since, None);
    assert_eq!(state().observed, 1);

    cat.decrement(&lbls1, -1);
    assert_eq!(state().overflow_since, None);
    assert_eq!(state().observed, 0);

    cat.increment(&lbls1, unix(2), -1);
    cat.increment(&lbls2, unix(2), -1);
    assert_eq!(state().overflow_since, None);
    assert_eq!(state().observed, 2);

    cat.increment(&lbls3, unix(3), -1);
    assert_eq!(state().overflow_since, Some(unix(3)));
    assert_eq!(state().observed, 3);
    assert_eq!(state().overflow_active_series, 0);

    cat.increment(&lbls4, unix(4), -1);
    assert_eq!(state().overflow_since, Some(unix(3)));
    assert_eq!(state().observed, 4);
    assert_eq!(state().overflow_active_series, 0);

    cat.increment(&lbls5, unix(4), -1);
    assert_eq!(state().overflow_since, Some(unix(3)));
    assert_eq!(state().observed, 4);
    assert_eq!(state().overflow_active_series, 1);
}

// Upstream: pkg/costattribution/active_tracker_test.go::TestActiveTracker_Concurrency
#[test]
fn active_tracker_concurrency() {
    let (m, _, _, ca_reg) = new_test_manager();
    let cat = active_tracker(&m, "user1");
    std::thread::scope(|scope| {
        for i in 0..100i64 {
            let cat = Arc::clone(&cat);
            scope.spawn(move || {
                let team = char::from(b'A' + (i % 26) as u8).to_string();
                cat.increment(
                    &lbls(&[("team", &team)]),
                    UNIX_EPOCH + Duration::from_secs(i as u64),
                    2,
                );
            });
        }
    });

    let st = debug(&m, TrackerKind::ActiveSeries, "user1", DEFAULT_TRACKER_NAME);
    assert!(st.observed > 0);
    assert!(st.observed <= 2 * st.max_cardinality);
    assert!(st.overflown);
    assert_eq!(
        sum_metric(&ca_reg, "cortex_ingester_attributed_active_series"),
        100.0
    );
    assert_eq!(
        sum_metric(
            &ca_reg,
            "cortex_ingester_attributed_active_native_histogram_series"
        ),
        100.0
    );
    assert_eq!(
        sum_metric(
            &ca_reg,
            "cortex_ingester_attributed_active_native_histogram_buckets"
        ),
        200.0
    );

    std::thread::scope(|scope| {
        for i in 0..100i64 {
            let cat = Arc::clone(&cat);
            scope.spawn(move || {
                let team = char::from(b'A' + (i % 26) as u8).to_string();
                cat.decrement(&lbls(&[("team", &team)]), -1);
            });
        }
    });
    let st = debug(&m, TrackerKind::ActiveSeries, "user1", DEFAULT_TRACKER_NAME);
    assert_eq!(st.observed, 0);
    assert!(st.overflown);
}

// Upstream: pkg/costattribution/sample_tracker_test.go::TestNewSampleTracker
#[test]
fn new_sample_tracker() {
    let good_one = ca_labels(&[("good_label", "good_label")]);
    let good_many = ca_labels(&[
        ("good_label", "good_label"),
        ("another_good_label", "another_good_label"),
    ]);
    let bad_one = ca_labels(&[("__bad_label__", "__bad_label__")]);
    let bad_many = ca_labels(&[
        ("good_label", "good_label"),
        ("__bad_label__", "__bad_label__"),
    ]);
    let expected = "failed to create a sample tracker for tenant tenant-1: \"__bad_label__\" is not a valid label name for metric \"cortex_distributor_received_attributed_samples_total\"";

    for labels in [good_one, good_many] {
        assert!(SampleTracker::new_for_tests(
            "tenant-1",
            DEFAULT_TRACKER_NAME,
            labels,
            10,
            Duration::from_secs(60),
        )
        .is_ok());
    }
    for labels in [bad_one, bad_many] {
        let err = SampleTracker::new_for_tests(
            "tenant-1",
            DEFAULT_TRACKER_NAME,
            labels,
            10,
            Duration::from_secs(60),
        )
        .err()
        .unwrap();
        assert_eq!(err, expected);
    }
}

// Upstream: pkg/costattribution/sample_tracker_test.go::TestSampleTracker_hasSameLabels
#[test]
fn sample_tracker_has_same_labels() {
    let (m, ..) = new_test_manager();
    m.sample_tracker("user1");
    assert_eq!(
        debug(&m, TrackerKind::Samples, "user1", DEFAULT_TRACKER_NAME).labels,
        ca_labels(&[("team", "my_team")])
    );
}

// Upstream: pkg/costattribution/sample_tracker_test.go::TestSampleTracker_IncrementReceviedSamples
#[test]
fn sample_tracker_increment_received_samples() {
    let (m, _, _, ca_reg) = new_test_manager();
    let st = sample_tracker(&m, "user4");

    // One Single Series in Request.
    let p1 = [("platform", "foo"), ("service", "dodo")];
    st.increment_received_samples(&[(&p1[..], 3)], unix(10));
    let exp = format!(
        r#"
        {HELP_RECEIVED}
        cortex_distributor_received_attributed_samples_total{{my_platform="foo",tenant="user4",tracker="cost-attribution"}} 3
        "#
    );
    assert_metrics(
        &ca_reg,
        &exp,
        &["cortex_distributor_received_attributed_samples_total"],
    );

    // Multiple Different Series in Request.
    let p2 = [("platform", "bar"), ("service", "yoyo")];
    st.increment_received_samples(&[(&p1[..], 3), (&p2[..], 5)], unix(20));
    let exp = format!(
        r#"
        {HELP_RECEIVED}
        cortex_distributor_received_attributed_samples_total{{my_platform="foo",tenant="user4",tracker="cost-attribution"}} 6
        cortex_distributor_received_attributed_samples_total{{my_platform="bar",tenant="user4",tracker="cost-attribution"}} 5
        "#
    );
    assert_metrics(
        &ca_reg,
        &exp,
        &["cortex_distributor_received_attributed_samples_total"],
    );

    // Multiple Series in Request with Same Labels.
    let p3 = [("platform", "foo"), ("service", "yoyo")];
    st.increment_received_samples(&[(&p1[..], 3), (&p3[..], 5)], unix(30));
    let exp = format!(
        r#"
        {HELP_RECEIVED}
        cortex_distributor_received_attributed_samples_total{{my_platform="foo",tenant="user4",tracker="cost-attribution"}} 14
        cortex_distributor_received_attributed_samples_total{{my_platform="bar",tenant="user4",tracker="cost-attribution"}} 5
        "#
    );
    assert_metrics(
        &ca_reg,
        &exp,
        &["cortex_distributor_received_attributed_samples_total"],
    );
}

// Upstream: pkg/costattribution/sample_tracker_test.go::TestSampleTracker_IncrementDiscardedSamples
#[test]
fn sample_tracker_increment_discarded_samples() {
    let (m, ..) = new_test_manager();
    let cst = sample_tracker(&m, "user3");
    let state = || debug(&m, TrackerKind::Samples, "user3", DEFAULT_TRACKER_NAME);
    let lbls1 = [("department", "foo"), ("service", "bar")];
    let lbls2 = [("department", "bar"), ("service", "baz")];
    let lbls3 = [("department", "baz"), ("service", "foo")];

    cst.increment_discarded_samples_pairs(&lbls1, 1.0, "", unix(1));
    assert_eq!(state().overflow_since, None);
    assert_eq!(state().observed, 1);

    cst.increment_discarded_samples_pairs(&lbls2, 1.0, "", unix(2));
    assert_eq!(state().overflow_since, None);
    assert_eq!(state().observed, 2);

    cst.increment_discarded_samples_pairs(&lbls3, 1.0, "", unix(3));
    assert_eq!(state().overflow_since, Some(unix(3)));
    assert_eq!(state().observed, 2);

    cst.increment_discarded_samples_pairs(&lbls3, 1.0, "", unix(4));
    assert_eq!(state().overflow_since, Some(unix(3)));
    assert_eq!(state().observed, 2);
}

// Upstream: pkg/costattribution/sample_tracker_test.go::TestSampleTracker_extendsOverflow
#[test]
fn sample_tracker_extends_overflow() {
    let (m, ..) = new_test_manager();
    let st = sample_tracker(&m, "user7");
    assert_eq!(st.debug_max_cardinality(DEFAULT_TRACKER_NAME), Some(2));

    st.debug_seed_overflow(
        DEFAULT_TRACKER_NAME,
        unix(0),
        &[("foo", 5000), ("bar", 5000)],
    )
    .unwrap();
    assert_eq!(st.debug_observed_len(DEFAULT_TRACKER_NAME), Some(2));

    st.debug_purge_individual(DEFAULT_TRACKER_NAME, unix(5000), unix(2000))
        .unwrap();
    assert_eq!(
        st.debug_overflow_since(DEFAULT_TRACKER_NAME),
        Some(Some(unix(5000)))
    );
    assert_eq!(st.debug_overflown(DEFAULT_TRACKER_NAME), Some(true));
    assert_eq!(st.debug_observed_len(DEFAULT_TRACKER_NAME), Some(2));

    st.debug_purge_individual(DEFAULT_TRACKER_NAME, unix(6300), unix(6300))
        .unwrap();
    assert_eq!(st.debug_overflow_since(DEFAULT_TRACKER_NAME), Some(None));
    assert_eq!(st.debug_observed_len(DEFAULT_TRACKER_NAME), Some(0));
}

// Upstream: pkg/costattribution/sample_tracker_test.go::TestSampleTracker_Concurrency
#[test]
fn sample_tracker_concurrency() {
    // Upstream skips this test as flaky; this port keeps real concurrent updates and asserts invariants.
    let (m, _, _, ca_reg) = new_test_manager();
    let cst = sample_tracker(&m, "user1");
    std::thread::scope(|scope| {
        for i in 0..100i64 {
            let cst = Arc::clone(&cst);
            scope.spawn(move || {
                let team = char::from(b'A' + (i % 26) as u8).to_string();
                let pairs = [("team", team.as_str())];
                let now = UNIX_EPOCH + Duration::from_secs(i as u64);
                cst.increment_received_samples(&[(&pairs[..], 1)], now);
                cst.increment_discarded_samples_pairs(&pairs, 1.0, "sample-out-of-order", now);
            });
        }
    });

    let st = debug(&m, TrackerKind::Samples, "user1", DEFAULT_TRACKER_NAME);
    assert!(st.observed > 0);
    assert!(st.observed <= 2 * st.max_cardinality);
    assert!(st.overflown);
    // The exact split between the last observed keys and the overflow counter depends on
    // thread scheduling (upstream skips this test as flaky), so assert the invariants:
    // the exported metrics stay within [observed, observed+overflow], and no updates are lost.
    let received = sum_metric(
        &ca_reg,
        "cortex_distributor_received_attributed_samples_total",
    );
    let discarded = sum_metric(&ca_reg, "cortex_discarded_attributed_samples_total");
    assert!(
        (st.observed as f64..=100.0).contains(&received),
        "received={received}"
    );
    assert!(
        (st.observed as f64..=100.0).contains(&discarded),
        "discarded={discarded}"
    );
    assert_eq!(
        sample_tracker(&m, "user1").debug_sample_totals(DEFAULT_TRACKER_NAME),
        Some((100.0, 100.0))
    );
}

// Upstream: pkg/costattribution/metrics_test.go::TestNewDescriptor
#[test]
fn new_descriptor() {
    let d = Descriptor::new(
        "test_metric_with_labels",
        "A test metric with labels",
        vec!["label1".to_string(), "label2".to_string()],
        vec![],
    )
    .unwrap();
    assert_eq!(d.name, "test_metric_with_labels");
    assert_eq!(d.labels, vec!["label1".to_string(), "label2".to_string()]);

    let d = Descriptor::new(
        "test_metric_with_both_labels",
        "A test metric with both label types",
        vec!["var_label".to_string()],
        vec![("const_label".to_string(), "value".to_string())],
    )
    .unwrap();
    assert_eq!(d.name, "test_metric_with_both_labels");
    assert_eq!(d.labels, vec!["var_label".to_string()]);

    let err = Descriptor::new(
        "test_metric",
        "Metric with invalid label",
        vec!["__bad_label__".to_string()],
        vec![],
    )
    .err()
    .unwrap();
    assert_eq!(
        err,
        "\"__bad_label__\" is not a valid label name for metric \"test_metric\""
    );
}

// Upstream: pkg/costattribution/costattributionmodel/labels_test.go::TestLabel_OutputLabel
#[test]
fn label_output_label() {
    let l = |i: &str, o: &str| CostAttributionLabel {
        input: i.to_string(),
        output: o.to_string(),
    };
    assert_eq!(output_label(&l("team", "")), "team");
    assert_eq!(output_label(&l("team", "eng_team")), "eng_team");
}

// Upstream: pkg/costattribution/costattributionmodel/labels_test.go::TestLabel_Validate
#[test]
fn label_validate() {
    let l = |i: &str, o: &str| CostAttributionLabel {
        input: i.to_string(),
        output: o.to_string(),
    };
    assert_eq!(validate_label(&l("team", "eng_team")), Ok(()));
    assert_eq!(validate_label(&l("team", "")), Ok(()));
    assert_eq!(validate_label(&l("team_name", "eng_team_name")), Ok(()));
    assert_eq!(validate_label(&l("team1", "team2")), Ok(()));
    assert_eq!(validate_label(&l("__team", "team")), Ok(()));
    assert_eq!(
        validate_label(&l("team", "__team")),
        Err("invalid cost attribution output label: \"team:__team\"".to_string())
    );
    assert_eq!(
        validate_label(&l("", "team")),
        Err("cost attribution input label must not be empty: \":team\"".to_string())
    );
}

// Upstream: pkg/costattribution/costattributionmodel/labels_test.go::TestLabels_OutputLabels
#[test]
fn labels_output_labels() {
    assert_eq!(output_labels(&[]), Vec::<String>::new());
    assert_eq!(
        output_labels(&ca_labels(&[("team", "my_team")])),
        vec!["my_team".to_string()]
    );
    assert_eq!(
        output_labels(&ca_labels(&[
            ("team", "my_team"),
            ("service", "my_service")
        ])),
        vec!["my_team".to_string(), "my_service".to_string()]
    );
}

// Upstream: pkg/costattribution/costattributionmodel/labels_test.go::TestLabels_Validate
#[test]
fn labels_validate() {
    assert_eq!(validate_labels(&[]), Ok(()));
    assert_eq!(validate_labels(&ca_labels(&[("team", "my_team")])), Ok(()));
    assert_eq!(
        validate_labels(&ca_labels(&[
            ("team", "my_team"),
            ("service", "my_service")
        ])),
        Ok(())
    );
    assert_eq!(
        validate_labels(&ca_labels(&[("team", ""), ("service", "")])),
        Ok(())
    );
    assert_eq!(
        validate_labels(&ca_labels(&[("team", "my_team"), ("team", "other_team")])),
        Ok(())
    );
    assert_eq!(
        validate_labels(&ca_labels(&[("team", "my_team"), ("service", "my_team")])),
        Err("duplicate output label: \"service:my_team\"".to_string())
    );
    assert_eq!(
        validate_labels(&ca_labels(&[("team", ""), ("service", "team")])),
        Err("duplicate output label: \"service:team\"".to_string())
    );
}
