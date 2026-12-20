#![allow(warnings)]

//! Ported from github.com/grafana/mimir/pkg/querier/tenantfederation/merge_queryable_test.go

use std::collections::{BTreeMap, BTreeSet};

use mimir_promql::engine::storage::{
    ChunkIterator, Sample, SampleValueKind, SelectHints, Series, SeriesSet,
};
use mimir_querier::tenantfederation::tracing_hooks::TenantSpanCapture;
use mimir_querier::tenantfederation::{
    default_multi_tenant_select_func, filter_values_by_matchers, metadata_tenant_jobs,
    set_labels_retain_existing, tracing_hooks::record_tenant_span, AddLabelsSeriesSet,
    MergeSeriesSet, MultiTenantResolver, SelectMergeQuerier, TenantContext, TenantResolver,
    DEFAULT_TENANT_LABEL,
};
use mimir_tsdb::labels::{Label, Labels};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use mimir_tsdb::postings::LabelHints;

const SERIES_WITH_LABEL_NAMES: &str = "series_with_label_names";
const MOCK_MATCHERS_NOT_IMPLEMENTED: &str =
    "matchers are not implemented in the mockTenantQueryable";
const ORIGINAL_DEFAULT_TENANT_LABEL: &str = "original___tenant_id__";

fn eq(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::Equal, name, value).unwrap()
}

fn neq(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::NotEqual, name, value).unwrap()
}

fn regex(name: &str, value: &str) -> LabelMatcher {
    LabelMatcher::new(MatchType::RegexMatch, name, value).unwrap()
}

fn labels(pairs: &[(&str, &str)]) -> Labels {
    Labels::from_pairs(pairs.iter().copied())
}

fn ids(values: &[&str]) -> Vec<String> {
    values.iter().map(|value| (*value).to_string()).collect()
}

fn sorted(mut values: Vec<String>) -> Vec<String> {
    values.sort();
    values
}

#[derive(Clone)]
struct TestSeries {
    labels: Labels,
    samples: Vec<Sample>,
}

impl Series for TestSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        Box::new(TestChunkIterator {
            samples: self.samples.clone(),
            idx: -1,
        })
    }
}

struct TestChunkIterator {
    samples: Vec<Sample>,
    idx: isize,
}

impl TestChunkIterator {
    fn kind_at(&self, idx: isize) -> SampleValueKind {
        if idx < 0 || idx as usize >= self.samples.len() {
            SampleValueKind::None
        } else {
            self.samples[idx as usize].kind()
        }
    }
}

impl ChunkIterator for TestChunkIterator {
    fn next(&mut self) -> SampleValueKind {
        self.idx += 1;
        let kind = self.kind_at(self.idx);
        if kind == SampleValueKind::None {
            self.idx = self.samples.len() as isize;
        }
        kind
    }

    fn seek(&mut self, t: i64) -> SampleValueKind {
        let mut idx = 0;
        while idx < self.samples.len() && self.samples[idx].t < t {
            idx += 1;
        }
        self.idx = idx as isize;
        self.kind_at(self.idx)
    }

    fn at(&self) -> Sample {
        if self.idx < 0 || self.idx as usize >= self.samples.len() {
            Sample::default()
        } else {
            self.samples[self.idx as usize].clone()
        }
    }
}

struct MockTenantQuerier;

impl SelectMergeQuerier for MockTenantQuerier {
    fn select(
        &self,
        ctx: &TenantContext,
        id: &str,
        _sort_series: bool,
        _hints: &SelectHints,
        _matchers: &[LabelMatcher],
    ) -> Box<dyn SeriesSet> {
        record_tenant_span("mockTenantQuerier.select", &ctx.with_org_id(id));
        Box::new(TestSeriesSet::new(Vec::new(), None, Vec::new()))
    }
}

fn assert_span_exists(
    spans: &[mimir_querier::tenantfederation::tracing_hooks::TenantSpanRecord],
    name: &str,
    tenant_ids: &[&str],
) {
    assert!(
        spans
            .iter()
            .any(|span| span.name == name && span.tenant_ids == tenant_ids),
        "missing span {name} with tenant_ids {tenant_ids:?} in {spans:?}"
    );
}

struct TestSeriesSet {
    series: Vec<TestSeries>,
    idx: isize,
    err: Option<String>,
    warnings: Vec<String>,
}

impl TestSeriesSet {
    fn new(series: Vec<TestSeries>, err: Option<String>, warnings: Vec<String>) -> Self {
        Self {
            series,
            idx: -1,
            err,
            warnings,
        }
    }
}

impl SeriesSet for TestSeriesSet {
    fn next(&mut self) -> bool {
        self.idx += 1;
        self.idx < self.series.len() as isize
    }

    fn at(&self) -> &dyn Series {
        &self.series[self.idx.max(0) as usize]
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }

    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }
}

struct Fixture {
    tenants: Vec<&'static str>,
    extra_labels: Vec<(&'static str, &'static str)>,
    warnings: BTreeMap<String, Vec<String>>,
    errors: BTreeMap<String, String>,
    bypass_with_single_id: bool,
}

impl Fixture {
    fn new(tenants: &[&'static str]) -> Self {
        Self {
            tenants: tenants.to_vec(),
            extra_labels: Vec::new(),
            warnings: BTreeMap::new(),
            errors: BTreeMap::new(),
            bypass_with_single_id: false,
        }
    }

    fn ids(&self) -> Vec<String> {
        ids(&self.tenants)
    }

    fn matrix(&self, tenant: &str) -> Vec<Labels> {
        let tenant_label = format!("tenant-{tenant}");
        let host2 = format!("host2.{tenant}");
        let mut first = vec![("instance", "host1"), (tenant_label.as_str(), "static")];
        let mut second = vec![("instance", host2.as_str())];
        first.extend(self.extra_labels.iter().copied());
        second.extend(self.extra_labels.iter().copied());
        vec![labels(&first), labels(&second)]
    }

    fn tenant_select(&self, tenant: &str, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        let series = self
            .matrix(tenant)
            .into_iter()
            .filter(|series_labels| {
                matchers
                    .iter()
                    .all(|matcher| matcher.matches(series_labels.get(&matcher.name)))
            })
            .map(|series_labels| TestSeries {
                labels: series_labels,
                samples: Vec::new(),
            })
            .collect();
        Box::new(TestSeriesSet::new(
            series,
            self.errors.get(tenant).cloned(),
            self.warnings.get(tenant).cloned().unwrap_or_default(),
        ))
    }

    fn select(&self, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        let tenant_ids = self.ids();
        if self.bypass_with_single_id && tenant_ids.len() == 1 {
            return self.tenant_select(&tenant_ids[0], matchers);
        }
        let (matched, filtered) =
            filter_values_by_matchers(DEFAULT_TENANT_LABEL, &tenant_ids, matchers);
        let mut sets: Vec<Box<dyn SeriesSet>> = Vec::new();
        for tenant in &tenant_ids {
            if !matched.contains(tenant) {
                continue;
            }
            let upstream = self.tenant_select(tenant, &filtered);
            sets.push(Box::new(AddLabelsSeriesSet::new(
                upstream,
                vec![Label::new(DEFAULT_TENANT_LABEL, tenant)],
            )));
        }
        Box::new(MergeSeriesSet::new(sets, 0))
    }

    fn tenant_label_names(
        &self,
        tenant: &str,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Vec<String>), String> {
        let mut warnings = self.warnings.get(tenant).cloned().unwrap_or_default();
        let mut results = Vec::new();
        if matchers.len() == 1 && matchers[0].name == SERIES_WITH_LABEL_NAMES {
            if matchers[0].value.is_empty() {
                return Ok((Vec::new(), warnings));
            }
            results = matchers[0].value.split('|').map(str::to_string).collect();
        } else if matchers.len() > 1 {
            warnings.push(MOCK_MATCHERS_NOT_IMPLEMENTED.to_string());
        }
        if let Some(err) = self.errors.get(tenant) {
            return Err(err.clone());
        }
        let names: BTreeSet<String> = self
            .matrix(tenant)
            .iter()
            .flat_map(|series| series.iter().map(|(name, _)| name.to_string()))
            .collect();
        results.extend(names);
        results.sort();
        Ok((results, warnings))
    }

    fn label_names(&self, matchers: &[LabelMatcher]) -> Result<(Vec<String>, Vec<String>), String> {
        let tenant_ids = self.ids();
        if self.bypass_with_single_id && tenant_ids.len() == 1 {
            return self.tenant_label_names(&tenant_ids[0], matchers);
        }
        let (matched, filtered) =
            filter_values_by_matchers(DEFAULT_TENANT_LABEL, &tenant_ids, matchers);
        let mut names = BTreeSet::new();
        let mut warnings = Vec::new();
        for tenant in &tenant_ids {
            if !matched.contains(tenant) {
                continue;
            }
            let (tenant_names, tenant_warnings) = self
                .tenant_label_names(tenant, &filtered)
                .map_err(|err| format!("error querying tenant_id {tenant}: {err}"))?;
            names.extend(tenant_names);
            warnings.extend(
                tenant_warnings
                    .into_iter()
                    .map(|warning| format!("warning querying tenant_id {tenant}: {warning}")),
            );
        }
        let mut names: Vec<String> = names.into_iter().collect();
        let mut pos = names
            .binary_search(&DEFAULT_TENANT_LABEL.to_string())
            .unwrap_or_else(|pos| pos);
        let mut label_to_add = DEFAULT_TENANT_LABEL.to_string();
        if pos < names.len() && names[pos] == DEFAULT_TENANT_LABEL {
            label_to_add = ORIGINAL_DEFAULT_TENANT_LABEL.to_string();
            pos = names.binary_search(&label_to_add).unwrap_or_else(|pos| pos);
        }
        names.insert(pos, label_to_add);
        Ok((names, warnings))
    }

    fn tenant_label_values(
        &self,
        tenant: &str,
        name: &str,
        matchers: &[LabelMatcher],
        hints: &LabelHints,
    ) -> Result<(Vec<String>, Vec<String>), String> {
        let mut warnings = self.warnings.get(tenant).cloned().unwrap_or_default();
        if !matchers.is_empty() {
            warnings.push(MOCK_MATCHERS_NOT_IMPLEMENTED.to_string());
        }
        if let Some(err) = self.errors.get(tenant) {
            return Err(err.clone());
        }
        let values: BTreeSet<String> = self
            .matrix(tenant)
            .iter()
            .filter_map(|series| {
                series
                    .iter()
                    .find(|(label_name, _)| *label_name == name)
                    .map(|(_, value)| value.to_string())
            })
            .collect();
        let values: Vec<String> = values.into_iter().collect();
        Ok((hints.apply_limit(&values), warnings))
    }

    fn label_values(
        &self,
        name: &str,
        matchers: &[LabelMatcher],
    ) -> Result<(Vec<String>, Vec<String>), String> {
        let tenant_ids = self.ids();
        if self.bypass_with_single_id && tenant_ids.len() == 1 {
            return self.tenant_label_values(
                &tenant_ids[0],
                name,
                matchers,
                &LabelHints::default(),
            );
        }
        let (matched, filtered) =
            filter_values_by_matchers(DEFAULT_TENANT_LABEL, &tenant_ids, matchers);
        if name == DEFAULT_TENANT_LABEL {
            return Ok((
                tenant_ids
                    .iter()
                    .filter(|tenant| matched.contains(*tenant))
                    .cloned()
                    .collect(),
                Vec::new(),
            ));
        }
        let name = if name == ORIGINAL_DEFAULT_TENANT_LABEL {
            DEFAULT_TENANT_LABEL
        } else {
            name
        };
        let mut values = BTreeSet::new();
        let mut warnings = Vec::new();
        for tenant in &tenant_ids {
            if !matched.contains(tenant) {
                continue;
            }
            let (tenant_values, tenant_warnings) = self
                .tenant_label_values(tenant, name, &filtered, &LabelHints::default())
                .map_err(|err| format!("error querying tenant_id {tenant}: {err}"))?;
            values.extend(tenant_values);
            warnings.extend(
                tenant_warnings
                    .into_iter()
                    .map(|warning| format!("warning querying tenant_id {tenant}: {warning}")),
            );
        }
        Ok((values.into_iter().collect(), warnings))
    }
}

fn collect_labels(set: &mut dyn SeriesSet) -> Vec<Labels> {
    let mut out = Vec::new();
    while set.next() {
        out.push(set.at().labels().clone());
    }
    out
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMetadataTenantJobs
#[test]
fn test_metadata_tenant_jobs() {
    let tenant_ids = ids(&["t1", "t2", "t3"]);
    let cases: Vec<(&str, Vec<Vec<LabelMatcher>>, Vec<&str>)> = vec![
        (
            "no selector sets fetches all tenants",
            Vec::new(),
            vec!["t1", "t2", "t3"],
        ),
        (
            "a single set without a tenant matcher fetches all tenants",
            vec![vec![eq("job", "a")]],
            vec!["t1", "t2", "t3"],
        ),
        (
            "a single set scoped to one tenant fetches only that tenant",
            vec![vec![eq(DEFAULT_TENANT_LABEL, "t2"), eq("foo", "x")]],
            vec!["t2"],
        ),
        (
            "two sets scoped to the same tenant dedupe to a single fetch",
            vec![
                vec![eq(DEFAULT_TENANT_LABEL, "t2"), eq("foo", "x")],
                vec![eq(DEFAULT_TENANT_LABEL, "t2"), eq("bar", "y")],
            ],
            vec!["t2"],
        ),
        (
            "two sets scoped to distinct tenants union them",
            vec![
                vec![eq(DEFAULT_TENANT_LABEL, "t2")],
                vec![eq(DEFAULT_TENANT_LABEL, "t3")],
            ],
            vec!["t2", "t3"],
        ),
        (
            "multiple sets, none with a tenant matcher, widen to all tenants",
            vec![vec![eq("job", "a")], vec![eq("job", "b")]],
            vec!["t1", "t2", "t3"],
        ),
        (
            "one unscoped set widens the union to all tenants even alongside a scoped set",
            vec![vec![eq(DEFAULT_TENANT_LABEL, "t2")], vec![eq("job", "b")]],
            vec!["t1", "t2", "t3"],
        ),
    ];

    for (name, matcher_sets, expected) in cases {
        let mut actual = metadata_tenant_jobs(DEFAULT_TENANT_LABEL, &tenant_ids, &matcher_sets);
        actual.sort();
        assert_eq!(actual, ids(&expected), "{name}");
    }
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestSetLabelsRetainExisting
#[test]
fn test_set_labels_retain_existing() {
    let cases = vec![
        (
            labels(&[("a", "b")]),
            vec![Label::new("c", "d")],
            labels(&[("a", "b"), ("c", "d")]),
        ),
        (
            labels(&[("c", "d")]),
            vec![Label::new("a", "b")],
            labels(&[("a", "b"), ("c", "d")]),
        ),
        (
            labels(&[("a", "b")]),
            vec![Label::new("a", "c")],
            labels(&[("a", "c"), ("original_a", "b")]),
        ),
        (
            labels(&[("a", "b"), ("original_a", "i am lost")]),
            vec![Label::new("a", "d")],
            labels(&[("a", "d"), ("original_a", "b")]),
        ),
    ];

    for (source, additional, expected) in cases {
        assert_eq!(set_labels_retain_existing(&source, &additional), expected);
    }
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_Querier
#[test]
fn test_merge_queryable_querier() {
    let err = MultiTenantResolver::new()
        .tenant_ids(&TenantContext::default())
        .unwrap_err();
    assert_eq!(err.to_string(), "no org id");
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_Select
#[test]
fn test_merge_queryable_select() {
    let three = Fixture::new(&["team-a", "team-b", "team-c"]);
    let mut with_tenant_label = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_tenant_label.extra_labels = vec![(DEFAULT_TENANT_LABEL, "original-value")];
    let mut with_warnings = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_warnings
        .warnings
        .insert("team-b".into(), vec!["don't like them".into()]);
    with_warnings
        .warnings
        .insert("team-c".into(), vec!["out of office".into()]);
    let mut with_error = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_error
        .errors
        .insert("team-b".into(), "failure xyz".into());

    let mut set = three.select(&[]);
    assert_eq!(set.err(), None);
    assert_eq!(collect_labels(set.as_mut()).len(), 6);

    let mut set = three.select(&[neq(DEFAULT_TENANT_LABEL, "team-b")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 4);

    let mut set = three.select(&[eq(DEFAULT_TENANT_LABEL, "team-b")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 2);

    let mut set = three.select(&[eq("instance", "host1")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 3);

    let expected = vec![
        labels(&[
            ("__tenant_id__", "team-a"),
            ("instance", "host1"),
            ("original___tenant_id__", "original-value"),
            ("tenant-team-a", "static"),
        ]),
        labels(&[
            ("__tenant_id__", "team-a"),
            ("instance", "host2.team-a"),
            ("original___tenant_id__", "original-value"),
        ]),
        labels(&[
            ("__tenant_id__", "team-b"),
            ("instance", "host1"),
            ("original___tenant_id__", "original-value"),
            ("tenant-team-b", "static"),
        ]),
        labels(&[
            ("__tenant_id__", "team-b"),
            ("instance", "host2.team-b"),
            ("original___tenant_id__", "original-value"),
        ]),
        labels(&[
            ("__tenant_id__", "team-c"),
            ("instance", "host1"),
            ("original___tenant_id__", "original-value"),
            ("tenant-team-c", "static"),
        ]),
        labels(&[
            ("__tenant_id__", "team-c"),
            ("instance", "host2.team-c"),
            ("original___tenant_id__", "original-value"),
        ]),
    ];
    let mut set = with_tenant_label.select(&[]);
    assert_eq!(collect_labels(set.as_mut()), expected);

    let mut set = with_tenant_label.select(&[
        eq(DEFAULT_TENANT_LABEL, "team-a"),
        eq(DEFAULT_TENANT_LABEL, "team-c"),
    ]);
    assert_eq!(collect_labels(set.as_mut()).len(), 0);

    let mut set = with_tenant_label.select(&[eq(ORIGINAL_DEFAULT_TENANT_LABEL, "original-value")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 6);

    let mut set =
        with_tenant_label.select(&[regex(ORIGINAL_DEFAULT_TENANT_LABEL, "original-value")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 6);

    let mut set = with_tenant_label.select(&[neq(ORIGINAL_DEFAULT_TENANT_LABEL, "original-value")]);
    assert_eq!(collect_labels(set.as_mut()).len(), 0);

    let mut set = with_warnings.select(&[]);
    assert_eq!(set.err(), None);
    assert_eq!(collect_labels(set.as_mut()).len(), 6);
    assert_eq!(
        set.warnings(),
        vec![
            "warning querying tenant_id team-b: don't like them".to_string(),
            "warning querying tenant_id team-c: out of office".to_string(),
        ]
    );

    let set = with_error.select(&[]);
    assert_eq!(
        set.err().map(|e| e.to_string()).as_deref(),
        Some("error querying tenant_id team-b: failure xyz")
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_LabelNames
#[test]
fn test_merge_queryable_label_names() {
    let mut single = Fixture::new(&["team-a"]);
    single.bypass_with_single_id = true;
    assert_eq!(
        single.label_names(&[]).unwrap().0,
        ids(&["instance", "tenant-team-a"])
    );
    assert_eq!(
        single
            .label_names(&[regex(SERIES_WITH_LABEL_NAMES, "bar|foo")])
            .unwrap()
            .0,
        ids(&["bar", "foo", "instance", "tenant-team-a"])
    );

    let single_no_bypass = Fixture::new(&["team-a"]);
    assert_eq!(
        single_no_bypass.label_names(&[]).unwrap().0,
        ids(&["__tenant_id__", "instance", "tenant-team-a"])
    );

    let three = Fixture::new(&["team-a", "team-b", "team-c"]);
    assert_eq!(
        three.label_names(&[]).unwrap().0,
        ids(&[
            "__tenant_id__",
            "instance",
            "tenant-team-a",
            "tenant-team-b",
            "tenant-team-c",
        ])
    );

    let mut with_tenant_label = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_tenant_label.extra_labels = vec![(DEFAULT_TENANT_LABEL, "original-value")];
    assert_eq!(
        with_tenant_label.label_names(&[]).unwrap().0,
        ids(&[
            "__tenant_id__",
            "instance",
            "original___tenant_id__",
            "tenant-team-a",
            "tenant-team-b",
            "tenant-team-c",
        ])
    );

    let mut with_warnings = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_warnings
        .warnings
        .insert("team-b".into(), vec!["don't like them".into()]);
    with_warnings
        .warnings
        .insert("team-c".into(), vec!["out of office".into()]);
    let (names, warnings) = with_warnings.label_names(&[]).unwrap();
    assert_eq!(
        names,
        ids(&[
            "__tenant_id__",
            "instance",
            "tenant-team-a",
            "tenant-team-b",
            "tenant-team-c",
        ])
    );
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            "warning querying tenant_id team-b: don't like them".to_string(),
            "warning querying tenant_id team-c: out of office".to_string(),
        ])
    );

    let mut with_error = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_error
        .errors
        .insert("team-b".into(), "failure xyz".into());
    assert_eq!(
        with_error.label_names(&[]).unwrap_err(),
        "error querying tenant_id team-b: failure xyz"
    );

    let (names, warnings) = with_warnings
        .label_names(&[regex(SERIES_WITH_LABEL_NAMES, "bar|foo")])
        .unwrap();
    assert_eq!(
        names,
        ids(&[
            "__tenant_id__",
            "bar",
            "foo",
            "instance",
            "tenant-team-a",
            "tenant-team-b",
            "tenant-team-c",
        ])
    );
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            "warning querying tenant_id team-b: don't like them".to_string(),
            "warning querying tenant_id team-c: out of office".to_string(),
        ])
    );

    let (names, warnings) = with_warnings
        .label_names(&[
            eq(DEFAULT_TENANT_LABEL, "team-b"),
            regex(SERIES_WITH_LABEL_NAMES, "bar|foo"),
        ])
        .unwrap();
    assert_eq!(
        names,
        ids(&["__tenant_id__", "bar", "foo", "instance", "tenant-team-b",])
    );
    assert_eq!(
        warnings,
        vec!["warning querying tenant_id team-b: don't like them".to_string()]
    );

    let (names, warnings) = with_warnings
        .label_names(&[
            regex(DEFAULT_TENANT_LABEL, "team-b|team-c"),
            regex(SERIES_WITH_LABEL_NAMES, "bar|foo"),
        ])
        .unwrap();
    assert_eq!(
        names,
        ids(&[
            "__tenant_id__",
            "bar",
            "foo",
            "instance",
            "tenant-team-b",
            "tenant-team-c",
        ])
    );
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            "warning querying tenant_id team-b: don't like them".to_string(),
            "warning querying tenant_id team-c: out of office".to_string(),
        ])
    );

    let (names, warnings) = with_warnings
        .label_names(&[
            eq(DEFAULT_TENANT_LABEL, "team-b"),
            regex(SERIES_WITH_LABEL_NAMES, DEFAULT_TENANT_LABEL),
        ])
        .unwrap();
    assert_eq!(
        names,
        ids(&[
            "__tenant_id__",
            "instance",
            "original___tenant_id__",
            "tenant-team-b",
        ])
    );
    assert_eq!(
        warnings,
        vec!["warning querying tenant_id team-b: don't like them".to_string()]
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestMergeQueryable_LabelValues
#[test]
fn test_merge_queryable_label_values() {
    let mut single = Fixture::new(&["team-a"]);
    single.bypass_with_single_id = true;
    assert_eq!(
        single.label_values("instance", &[]).unwrap().0,
        ids(&["host1", "host2.team-a"])
    );
    assert!(single
        .label_values(DEFAULT_TENANT_LABEL, &[])
        .unwrap()
        .0
        .is_empty());

    let single_no_bypass = Fixture::new(&["team-a"]);
    assert_eq!(
        single_no_bypass.label_values("instance", &[]).unwrap().0,
        ids(&["host1", "host2.team-a"])
    );
    assert_eq!(
        single_no_bypass
            .label_values(DEFAULT_TENANT_LABEL, &[])
            .unwrap()
            .0,
        ids(&["team-a"])
    );

    let three = Fixture::new(&["team-a", "team-b", "team-c"]);
    assert_eq!(
        three.label_values("instance", &[]).unwrap().0,
        ids(&["host1", "host2.team-a", "host2.team-b", "host2.team-c"])
    );
    let (values, warnings) = three
        .label_values("instance", &[eq("instance", "host2.team-b")])
        .unwrap();
    assert_eq!(
        values,
        ids(&["host1", "host2.team-a", "host2.team-b", "host2.team-c"])
    );
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            format!("warning querying tenant_id team-a: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
            format!("warning querying tenant_id team-b: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
            format!("warning querying tenant_id team-c: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
        ])
    );
    assert!(three
        .label_values(
            "instance",
            &[
                eq(DEFAULT_TENANT_LABEL, "team-a"),
                eq(DEFAULT_TENANT_LABEL, "team-c"),
            ],
        )
        .unwrap()
        .0
        .is_empty());
    assert_eq!(
        three
            .label_values("instance", &[eq(DEFAULT_TENANT_LABEL, "team-b")])
            .unwrap()
            .0,
        ids(&["host1", "host2.team-b"])
    );
    assert_eq!(
        three.label_values(DEFAULT_TENANT_LABEL, &[]).unwrap().0,
        ids(&["team-a", "team-b", "team-c"])
    );
    assert_eq!(
        three
            .label_values(DEFAULT_TENANT_LABEL, &[neq(DEFAULT_TENANT_LABEL, "team-b")],)
            .unwrap()
            .0,
        ids(&["team-a", "team-c"])
    );
    assert_eq!(
        three
            .label_values(DEFAULT_TENANT_LABEL, &[eq(DEFAULT_TENANT_LABEL, "team-b")],)
            .unwrap()
            .0,
        ids(&["team-b"])
    );

    let mut with_tenant_label = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_tenant_label.extra_labels = vec![(DEFAULT_TENANT_LABEL, "original-value")];
    assert_eq!(
        with_tenant_label.label_values("instance", &[]).unwrap().0,
        ids(&["host1", "host2.team-a", "host2.team-b", "host2.team-c"])
    );
    assert_eq!(
        with_tenant_label
            .label_values(DEFAULT_TENANT_LABEL, &[])
            .unwrap()
            .0,
        ids(&["team-a", "team-b", "team-c"])
    );
    assert_eq!(
        with_tenant_label
            .label_values(ORIGINAL_DEFAULT_TENANT_LABEL, &[])
            .unwrap()
            .0,
        ids(&["original-value"])
    );
    let (values, warnings) = with_tenant_label
        .label_values(
            ORIGINAL_DEFAULT_TENANT_LABEL,
            &[eq(ORIGINAL_DEFAULT_TENANT_LABEL, "original-value")],
        )
        .unwrap();
    assert_eq!(values, ids(&["original-value"]));
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            format!("warning querying tenant_id team-a: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
            format!("warning querying tenant_id team-b: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
            format!("warning querying tenant_id team-c: {MOCK_MATCHERS_NOT_IMPLEMENTED}"),
        ])
    );

    let mut with_warnings = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_warnings
        .warnings
        .insert("team-b".into(), vec!["don't like them".into()]);
    with_warnings
        .warnings
        .insert("team-c".into(), vec!["out of office".into()]);
    let (values, warnings) = with_warnings.label_values("instance", &[]).unwrap();
    assert_eq!(
        values,
        ids(&["host1", "host2.team-a", "host2.team-b", "host2.team-c"])
    );
    assert_eq!(
        sorted(warnings),
        sorted(vec![
            "warning querying tenant_id team-b: don't like them".to_string(),
            "warning querying tenant_id team-c: out of office".to_string(),
        ])
    );
    let (values, warnings) = with_warnings
        .label_values(DEFAULT_TENANT_LABEL, &[])
        .unwrap();
    assert_eq!(values, ids(&["team-a", "team-b", "team-c"]));
    assert!(warnings.is_empty());

    let mut with_error = Fixture::new(&["team-a", "team-b", "team-c"]);
    with_error
        .errors
        .insert("team-b".into(), "failure xyz".into());
    assert_eq!(
        with_error.label_values("instance", &[]).unwrap_err(),
        "error querying tenant_id team-b: failure xyz"
    );
    assert_eq!(
        with_error
            .label_values(DEFAULT_TENANT_LABEL, &[])
            .unwrap()
            .0,
        ids(&["team-a", "team-b", "team-c"])
    );
}

// Upstream: pkg/querier/tenantfederation/merge_queryable_test.go::TestTracingMergeQueryable
#[test]
fn test_tracing_merge_queryable() {
    let _capture = TenantSpanCapture::start();
    let ctx = TenantContext::new("team-a|team-b");
    let mut set = default_multi_tenant_select_func(
        &ctx,
        &ids(&["team-a", "team-b"]),
        &MockTenantQuerier,
        DEFAULT_TENANT_LABEL,
        16,
        false,
        &SelectHints::default(),
        &[],
    );

    assert!(set.err().is_none());
    assert!(!set.next());

    let spans = mimir_querier::tenantfederation::tracing_hooks::take_recorded_spans();
    assert_span_exists(&spans, "mergeQuerier.Select", &["team-a", "team-b"]);
    assert_span_exists(&spans, "mockTenantQuerier.select", &["team-a"]);
    assert_span_exists(&spans, "mockTenantQuerier.select", &["team-b"]);
}

#[test]
fn test_federated_merge_querier_label_values_synthetic_and_original_id_label() {
    use std::sync::{Arc, Mutex};

    use mimir_querier::tenantfederation::merge_queryable::FederatedMergeQueryable;
    use mimir_storage::lazyquery::{
        Context as LazyContext, LabelHints as LazyLabelHints, Querier as LazyQuerier,
        Queryable as LazyQueryable, SelectHints as LazySelectHints,
    };
    use mimir_storage::series::{Annotations, ConcreteSeriesSet, SeriesSet as StorageSeriesSet};

    struct RecordingLazyQueryable {
        calls: Arc<Mutex<Vec<(String, String)>>>,
        per_tenant_values: BTreeMap<(String, String), Vec<String>>,
    }

    struct RecordingLazyQuerier {
        calls: Arc<Mutex<Vec<(String, String)>>>,
        per_tenant_values: BTreeMap<(String, String), Vec<String>>,
    }

    impl LazyQueryable for RecordingLazyQueryable {
        fn querier(
            &self,
            _: i64,
            _: i64,
        ) -> Result<Box<dyn LazyQuerier>, mimir_storage::series::StorageError> {
            Ok(Box::new(RecordingLazyQuerier {
                calls: Arc::clone(&self.calls),
                per_tenant_values: self.per_tenant_values.clone(),
            }))
        }
    }

    impl LazyQuerier for RecordingLazyQuerier {
        fn select(
            &self,
            _: &LazyContext,
            _: bool,
            _: Option<&LazySelectHints>,
            _: &[LabelMatcher],
        ) -> Box<dyn StorageSeriesSet> {
            Box::new(ConcreteSeriesSet::from_sorted_series(Vec::new()))
        }

        fn label_values(
            &self,
            ctx: &LazyContext,
            name: &str,
            _: Option<&LazyLabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            let tenant = ctx.tenant_id.clone().unwrap_or_default();
            self.calls
                .lock()
                .unwrap()
                .push((tenant.clone(), name.to_string()));
            let vals = self
                .per_tenant_values
                .get(&(tenant, name.to_string()))
                .cloned()
                .unwrap_or_default();
            Ok((vals, Annotations::new()))
        }

        fn label_names(
            &self,
            _: &LazyContext,
            _: Option<&LazyLabelHints>,
            _: &[LabelMatcher],
        ) -> Result<(Vec<String>, Annotations), mimir_storage::series::StorageError> {
            Ok((Vec::new(), Annotations::new()))
        }

        fn close(&self) -> Result<(), mimir_storage::series::StorageError> {
            Ok(())
        }
    }

    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut per_tenant_values = BTreeMap::new();
    per_tenant_values.insert(
        ("tenant-a".into(), DEFAULT_TENANT_LABEL.into()),
        vec!["orig-a".into()],
    );
    per_tenant_values.insert(
        ("tenant-b".into(), DEFAULT_TENANT_LABEL.into()),
        vec!["orig-b".into()],
    );
    per_tenant_values.insert(("tenant-a".into(), "env".into()), vec!["dev".into()]);
    per_tenant_values.insert(("tenant-b".into(), "env".into()), vec!["prod".into()]);

    let upstream = Arc::new(RecordingLazyQueryable {
        calls: Arc::clone(&calls),
        per_tenant_values,
    });
    let federated = FederatedMergeQueryable::new(upstream, DEFAULT_TENANT_LABEL, 0);
    let querier = federated.querier(0, 1000).unwrap();
    let ctx = LazyContext {
        tenant_id: Some("tenant-a|tenant-b".into()),
        ..LazyContext::default()
    };

    // 1. Synthetic id_label_name returns matched tenant IDs without calling upstream.
    let (vals, _) = querier
        .label_values(&ctx, DEFAULT_TENANT_LABEL, None, &[])
        .unwrap();
    assert_eq!(vals, ids(&["tenant-a", "tenant-b"]));
    assert!(calls.lock().unwrap().is_empty());

    // 2. Synthetic id_label_name respects matchers on id_label_name.
    let (vals, _) = querier
        .label_values(
            &ctx,
            DEFAULT_TENANT_LABEL,
            None,
            &[eq(DEFAULT_TENANT_LABEL, "tenant-b")],
        )
        .unwrap();
    assert_eq!(vals, ids(&["tenant-b"]));
    assert!(calls.lock().unwrap().is_empty());

    // 3. original_<id_label_name> rewrites to <id_label_name> before querying upstream.
    let (vals, _) = querier
        .label_values(&ctx, ORIGINAL_DEFAULT_TENANT_LABEL, None, &[])
        .unwrap();
    assert_eq!(vals, ids(&["orig-a", "orig-b"]));
    let mut seen_calls = calls.lock().unwrap().clone();
    seen_calls.sort();
    assert_eq!(
        seen_calls,
        vec![
            ("tenant-a".to_string(), DEFAULT_TENANT_LABEL.to_string()),
            ("tenant-b".to_string(), DEFAULT_TENANT_LABEL.to_string()),
        ]
    );
}

#[test]
fn test_merge_series_set_applies_limit_after_sort_and_dedup() {
    let mk_sample = |t: i64, f: f64| Sample {
        t,
        f,
        ..Sample::default()
    };
    let set1: Box<dyn SeriesSet> = Box::new(TestSeriesSet::new(
        vec![
            TestSeries {
                labels: labels(&[("__name__", "m"), ("k", "z")]),
                samples: vec![mk_sample(10, 1.0)],
            },
            TestSeries {
                labels: labels(&[("__name__", "m"), ("k", "a")]),
                samples: vec![mk_sample(10, 2.0)],
            },
        ],
        None,
        Vec::new(),
    ));
    let set2: Box<dyn SeriesSet> = Box::new(TestSeriesSet::new(
        vec![
            TestSeries {
                labels: labels(&[("__name__", "m"), ("k", "a")]),
                samples: vec![mk_sample(20, 3.0)],
            },
            TestSeries {
                labels: labels(&[("__name__", "m"), ("k", "b")]),
                samples: vec![mk_sample(10, 4.0)],
            },
        ],
        None,
        Vec::new(),
    ));

    let mut merged = MergeSeriesSet::new(vec![set1, set2], 2);
    let mut keys = Vec::new();
    let mut a_samples = Vec::new();
    while merged.next() {
        let s = merged.at();
        let k = s.labels().get("k").to_string();
        if k == "a" {
            let mut iter = s.iterator();
            while iter.next() != SampleValueKind::None {
                let sample = iter.at();
                a_samples.push((sample.t, sample.f));
            }
            assert_eq!(iter.err(), None);
        }
        keys.push(k);
    }
    assert_eq!(merged.err(), None);
    assert_eq!(keys, vec!["a", "b"]);
    assert_eq!(a_samples, vec![(10, 2.0), (20, 3.0)]);
}

#[test]
fn test_merge_series_set_chained_series_propagates_iterator_err() {
    struct ErrSeries {
        labels: Labels,
        err: String,
    }

    struct ErrIter {
        err: String,
    }

    impl ChunkIterator for ErrIter {
        fn next(&mut self) -> SampleValueKind {
            SampleValueKind::None
        }
        fn seek(&mut self, _: i64) -> SampleValueKind {
            SampleValueKind::None
        }
        fn at(&self) -> Sample {
            Sample::default()
        }
        fn err(&self) -> Option<String> {
            Some(self.err.clone())
        }
    }

    impl Series for ErrSeries {
        fn labels(&self) -> &Labels {
            &self.labels
        }
        fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
            Box::new(ErrIter {
                err: self.err.clone(),
            })
        }
    }

    struct SingleArcSet {
        series: Option<std::sync::Arc<dyn Series>>,
        current: Option<std::sync::Arc<dyn Series>>,
    }

    impl SeriesSet for SingleArcSet {
        fn next(&mut self) -> bool {
            self.current = self.series.take();
            self.current.is_some()
        }
        fn at(&self) -> &dyn Series {
            self.current.as_ref().unwrap().as_ref()
        }
        fn at_arc(&self) -> Option<std::sync::Arc<dyn Series>> {
            self.current.clone()
        }
        fn err(&self) -> Option<String> {
            None
        }
        fn warnings(&self) -> Vec<String> {
            Vec::new()
        }
    }

    let lbls = labels(&[("__name__", "metric_err")]);
    let set1: Box<dyn SeriesSet> = Box::new(TestSeriesSet::new(
        vec![TestSeries {
            labels: lbls.clone(),
            samples: vec![Sample {
                t: 10,
                f: 1.0,
                ..Sample::default()
            }],
        }],
        None,
        Vec::new(),
    ));
    let set2: Box<dyn SeriesSet> = Box::new(SingleArcSet {
        series: Some(std::sync::Arc::new(ErrSeries {
            labels: lbls,
            err: "iterator read failed".to_string(),
        })),
        current: None,
    });

    let mut merged = MergeSeriesSet::new(vec![set1, set2], 0);
    assert!(merged.next());
    let mut iter = merged.at().iterator();
    assert_eq!(iter.next(), SampleValueKind::None);
    assert_eq!(
        iter.err().map(|err| err.to_string()),
        Some("iterator read failed".to_string())
    );
}

fn merge_keys(sets: Vec<Box<dyn SeriesSet>>) -> Vec<String> {
    let mut merged = MergeSeriesSet::new(sets, 0);
    let mut keys = Vec::new();
    while merged.next() {
        let mut key = String::new();
        for (name, value) in merged.at().labels().iter() {
            key.push_str(name);
            key.push('=');
            key.push_str(value);
            key.push(',');
        }
        keys.push(key);
    }
    assert_eq!(merged.err(), None);
    keys
}

struct RecordingSeries {
    labels: Labels,
    tag: u64,
    calls: std::sync::Arc<std::sync::Mutex<Vec<u64>>>,
}

impl Series for RecordingSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn iterator(&self) -> Box<dyn ChunkIterator + '_> {
        self.calls.lock().unwrap().push(self.tag);
        Box::new(TestChunkIterator {
            samples: Vec::new(),
            idx: -1,
        })
    }
}

struct ArcSeriesSet {
    series: Vec<std::sync::Arc<dyn Series>>,
    idx: isize,
    err: Option<String>,
    warnings: Vec<String>,
}

impl ArcSeriesSet {
    fn new(series: Vec<std::sync::Arc<dyn Series>>) -> Self {
        Self {
            series,
            idx: -1,
            err: None,
            warnings: Vec::new(),
        }
    }

    fn with_error(mut self, err: &str, warnings: &[&str]) -> Self {
        self.err = Some(err.to_string());
        self.warnings = warnings
            .iter()
            .map(|warning| (*warning).to_string())
            .collect();
        self
    }
}

impl SeriesSet for ArcSeriesSet {
    fn next(&mut self) -> bool {
        self.idx += 1;
        self.idx < self.series.len() as isize
    }

    fn at(&self) -> &dyn Series {
        self.series[self.idx.max(0) as usize].as_ref()
    }

    fn at_arc(&self) -> Option<std::sync::Arc<dyn Series>> {
        self.series.get(self.idx.max(0) as usize).cloned()
    }

    fn err(&self) -> Option<String> {
        self.err.clone()
    }

    fn warnings(&self) -> Vec<String> {
        self.warnings.clone()
    }
}

fn recording_series(
    labels: Labels,
    tag: u64,
    calls: &std::sync::Arc<std::sync::Mutex<Vec<u64>>>,
) -> std::sync::Arc<dyn Series> {
    std::sync::Arc::new(RecordingSeries {
        labels,
        tag,
        calls: std::sync::Arc::clone(calls),
    })
}

#[test]
fn test_merge_series_set_k_way_sorted_overlap_and_disjoint() {
    for set_count in [2usize, 8] {
        let sets: Vec<Box<dyn SeriesSet>> = (0..set_count)
            .map(|set_idx| {
                let series = (0..60)
                    .map(|i| TestSeries {
                        labels: labels(&[
                            ("__name__", "metric"),
                            ("set", &set_idx.to_string()),
                            ("shared", &(i % 30).to_string()),
                        ]),
                        samples: vec![Sample {
                            t: 10,
                            f: (set_idx * 100 + i) as f64,
                            ..Sample::default()
                        }],
                    })
                    .collect();
                Box::new(TestSeriesSet::new(series, None, Vec::new())) as Box<dyn SeriesSet>
            })
            .collect();
        let keys = merge_keys(sets);
        let mut sorted = keys.clone();
        sorted.sort();
        assert_eq!(keys, sorted);
        assert_eq!(keys.len(), set_count * 30);
    }
}

#[test]
fn test_merge_series_set_duplicate_labels_within_one_set_keep_input_order() {
    let dup = labels(&[("__name__", "dup")]);
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let set: Box<dyn SeriesSet> = Box::new(ArcSeriesSet::new(vec![
        recording_series(dup.clone(), 1, &calls),
        recording_series(dup.clone(), 2, &calls),
        recording_series(dup.clone(), 3, &calls),
    ]));
    let mut merged = MergeSeriesSet::new(vec![set], 0);
    assert!(merged.next());
    assert_eq!(merged.at().labels(), &dup);
    let mut iter = merged.at().iterator();
    while iter.next() != SampleValueKind::None {}
    drop(iter);
    assert_eq!(*calls.lock().unwrap(), vec![1, 2, 3]);
    assert!(!merged.next());
}

#[test]
fn test_merge_series_set_out_of_order_falls_back_to_stable_sorted_order() {
    let mk = |name: &str, f: f64| TestSeries {
        labels: labels(&[("__name__", name)]),
        samples: vec![Sample {
            t: 10,
            f,
            ..Sample::default()
        }],
    };
    let set: Box<dyn SeriesSet> = Box::new(TestSeriesSet::new(
        vec![mk("b", 1.0), mk("a", 2.0), mk("c", 3.0)],
        None,
        Vec::new(),
    ));
    assert_eq!(
        merge_keys(vec![set]),
        vec!["__name__=a,", "__name__=b,", "__name__=c,"]
    );
}

#[test]
fn test_merge_series_set_tie_order_matches_stable_sort_for_sorted_and_unsorted_sets() {
    let same = labels(&[("__name__", "same")]);
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let sets: Vec<Box<dyn SeriesSet>> = (0..3u64)
        .map(|tag| {
            Box::new(ArcSeriesSet::new(vec![recording_series(
                same.clone(),
                tag + 1,
                &calls,
            )])) as Box<dyn SeriesSet>
        })
        .collect();
    let mut merged = MergeSeriesSet::new(sets, 0);
    assert!(merged.next());
    assert_eq!(merged.at().labels(), &same);
    let mut iter = merged.at().iterator();
    while iter.next() != SampleValueKind::None {}
    drop(iter);
    assert_eq!(*calls.lock().unwrap(), vec![1, 2, 3]);
    assert!(!merged.next());

    // Flatten order across an unsorted set and a sorted set: set0 has z, same, same
    // and set1 has same. The old stable label sort keeps same entries in flatten order.
    let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
    let unsorted: Box<dyn SeriesSet> = Box::new(ArcSeriesSet::new(vec![
        recording_series(labels(&[("__name__", "z")]), 99, &calls),
        recording_series(same.clone(), 20, &calls),
        recording_series(same.clone(), 21, &calls),
    ]));
    let other: Box<dyn SeriesSet> = Box::new(ArcSeriesSet::new(vec![recording_series(
        same.clone(),
        10,
        &calls,
    )]));
    let mut merged = MergeSeriesSet::new(vec![unsorted, other], 0);
    assert!(merged.next());
    assert_eq!(merged.at().labels(), &same);
    let mut iter = merged.at().iterator();
    while iter.next() != SampleValueKind::None {}
    drop(iter);
    assert_eq!(*calls.lock().unwrap(), vec![20, 21, 10]);
    assert!(merged.next());
    assert_eq!(merged.at().labels(), &labels(&[("__name__", "z")]));
    assert!(!merged.next());
}

#[test]
fn test_merge_series_set_limit_still_applies_after_merge() {
    let mk = |name: &str| TestSeries {
        labels: labels(&[("__name__", name)]),
        samples: Vec::new(),
    };
    let set1: Box<dyn SeriesSet> =
        Box::new(TestSeriesSet::new(vec![mk("a"), mk("c")], None, Vec::new()));
    let set2: Box<dyn SeriesSet> =
        Box::new(TestSeriesSet::new(vec![mk("b"), mk("d")], None, Vec::new()));
    let mut merged = MergeSeriesSet::new(vec![set1, set2], 2);
    let mut names = Vec::new();
    while merged.next() {
        names.push(merged.at().labels().get("__name__").to_string());
    }
    assert_eq!(names, vec!["a", "b"]);
}

#[test]
fn test_merge_series_set_errors_and_warnings_propagate() {
    let mk = |name: &str| TestSeries {
        labels: labels(&[("__name__", name)]),
        samples: Vec::new(),
    };
    let first: Box<dyn SeriesSet> =
        Box::new(ArcSeriesSet::new(vec![std::sync::Arc::new(mk("a"))]).with_error("boom", &["w1"]));
    let second: Box<dyn SeriesSet> = Box::new(
        ArcSeriesSet::new(vec![std::sync::Arc::new(mk("b"))]).with_error("ignored", &["w2", "w1"]),
    );
    let mut merged = MergeSeriesSet::new(vec![first, second], 0);
    assert_eq!(
        merged.err().map(|err| err.to_string()),
        Some("boom".to_string())
    );
    assert_eq!(
        merged.warnings(),
        vec!["w1".to_string(), "w2".to_string(), "w1".to_string()]
    );
    assert!(merged.next());
    assert!(merged.next());
    assert!(!merged.next());
}
