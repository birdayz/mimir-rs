//! W8B: in-place histogram handoff parity against the Go MQE selectors.
//!
//! Every case runs through both MemoryStorage (the existing allocating path) and a
//! LazyMemoryStorage whose iterator implements `at_float_histogram_into` with
//! `FloatHistogram::copy_to`. Values, memory accounting and limit bisection must
//! equal the unmodified Go oracle for both.

use super::*;
use mimir_conformance::oracle::ensure_go_oracle_built;
use mimir_streamingpromql::operators::selectors::{
    SelectHints, StorageQuerier, StorageSeriesIterator, StorageSeriesSet,
    ValueType as SelectorValueType,
};
use mimir_streamingpromql::types::Error;

fn hist_json(
    t: i64,
    hint: u32,
    schema: i32,
    count: f64,
    sum: f64,
    positive_buckets: Vec<f64>,
) -> HistJson {
    HistJson {
        t,
        reset_hint: hint,
        schema,
        zero_threshold_bits: bits(0.001),
        zero_count_bits: bits(count / 10.0),
        count_bits: bits(count),
        sum_bits: bits(sum),
        positive_spans: vec![SpanJson {
            offset: 0,
            length: positive_buckets.len() as u32,
        }],
        positive_buckets_bits: positive_buckets.iter().map(|&b| bits(b)).collect(),
        ..Default::default()
    }
}

fn nhcb_json(
    t: i64,
    hint: u32,
    count: f64,
    sum: f64,
    buckets: Vec<f64>,
    custom_values: Vec<f64>,
) -> HistJson {
    HistJson {
        t,
        reset_hint: hint,
        schema: -53,
        count_bits: bits(count),
        sum_bits: bits(sum),
        positive_spans: vec![SpanJson {
            offset: 0,
            length: buckets.len() as u32,
        }],
        positive_buckets_bits: buckets.iter().map(|&b| bits(b)).collect(),
        custom_values_bits: custom_values.iter().map(|&b| bits(b)).collect(),
        ..Default::default()
    }
}

fn stale_hist(t: i64) -> HistJson {
    HistJson {
        t,
        sum_bits: bits(f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS)),
        ..hist_json(t, 0, 0, 1.0, 0.0, vec![1.0])
    }
}

fn hist_series(labels: Vec<LabelJson>, histograms: Vec<HistJson>) -> SeriesJson {
    SeriesJson {
        labels,
        samples: Vec::new(),
        histograms,
    }
}

fn counter_hists() -> Vec<HistJson> {
    let mut out = Vec::new();
    for i in 0..16i64 {
        let count = (i + 1) as f64 * 10.0;
        let sum = (i + 1) as f64 * 12.5;
        let hint = if i == 8 { 1 } else { 2 };
        out.push(hist_json(
            i * 1_000,
            hint,
            0,
            count,
            sum,
            vec![count / 2.0; 4],
        ));
    }
    out
}

fn reset_hists() -> Vec<HistJson> {
    vec![
        hist_json(0, 0, 0, 10.0, 20.0, vec![10.0]),
        hist_json(1_000, 2, 0, 12.0, 24.0, vec![12.0]),
        hist_json(2_000, 1, 0, 3.0, 6.0, vec![3.0]),
        hist_json(3_000, 2, 0, 8.0, 16.0, vec![8.0]),
    ]
}

fn all_hint_hists() -> Vec<HistJson> {
    [0u32, 1, 2, 3]
        .into_iter()
        .enumerate()
        .map(|(i, hint)| {
            let t = i as i64 * 1_000;
            let count = (i + 1) as f64;
            hist_json(t, hint, 0, count, count * 2.0, vec![count])
        })
        .collect()
}

fn nhcb_hists(mismatch: bool) -> Vec<HistJson> {
    let bounds = if mismatch {
        vec![0.1, 0.5, 1.0, 5.0]
    } else {
        vec![0.1, 0.5, 1.0, 10.0]
    };
    vec![
        nhcb_json(
            0,
            2,
            10.0,
            20.0,
            vec![1.0, 2.0, 3.0, 4.0],
            vec![0.1, 0.5, 1.0, 10.0],
        ),
        nhcb_json(1_000, 2, 15.0, 30.0, vec![2.0, 3.0, 4.0, 5.0], bounds),
        nhcb_json(
            2_000,
            2,
            20.0,
            40.0,
            vec![3.0, 4.0, 5.0, 6.0],
            vec![0.1, 0.5, 1.0, 10.0],
        ),
    ]
}

fn schema_switch_hists() -> Vec<HistJson> {
    vec![
        hist_json(0, 2, 0, 5.0, 10.0, vec![1.0, 2.0, 2.0]),
        hist_json(1_000, 2, 1, 10.0, 20.0, vec![2.0, 3.0, 3.0, 2.0]),
        nhcb_json(
            2_000,
            2,
            4.0,
            8.0,
            vec![1.0, 1.0, 1.0, 1.0],
            vec![0.1, 0.5, 1.0, 5.0],
        ),
    ]
}

fn range_cases() -> Vec<RangeCase> {
    let mut cases = Vec::new();
    for func in [
        "rate",
        "increase",
        "delta",
        "count_over_time",
        "sum_over_time",
        "avg_over_time",
    ] {
        cases.push(RangeCase {
            name: format!("counter_{func}"),
            series: vec![hist_series(metric_labels(), counter_hists())],
            start_t: 5_000,
            end_t: 15_000,
            interval: 1_000,
            range: 5_000,
            lookback: 5_000,
            func: func.into(),
            bisect: true,
            ..Default::default()
        });
    }
    for func in ["rate", "increase", "delta"] {
        cases.push(RangeCase {
            name: format!("reset_{func}"),
            series: vec![hist_series(metric_labels(), reset_hists())],
            start_t: 3_000,
            end_t: 3_000,
            interval: 1,
            instant: true,
            range: 3_000,
            lookback: 5_000,
            func: func.into(),
            bisect: true,
            ..Default::default()
        });
    }
    cases.push(RangeCase {
        name: "all_hints_sum".into(),
        series: vec![hist_series(metric_labels(), all_hint_hists())],
        start_t: 3_000,
        end_t: 3_000,
        interval: 1,
        instant: true,
        range: 3_000,
        lookback: 5_000,
        func: "sum_over_time".into(),
        bisect: true,
        ..Default::default()
    });
    for (name, hists) in [
        ("nhcb_equal", nhcb_hists(false)),
        ("nhcb_mismatched", nhcb_hists(true)),
        ("schema_switch", schema_switch_hists()),
    ] {
        for func in ["sum_over_time", "avg_over_time", "count_over_time"] {
            cases.push(RangeCase {
                name: format!("{name}_{func}"),
                series: vec![hist_series(metric_labels(), hists.clone())],
                start_t: 2_000,
                end_t: 2_000,
                interval: 1,
                instant: true,
                range: 2_000,
                lookback: 5_000,
                func: func.into(),
                bisect: true,
                ..Default::default()
            });
        }
    }
    cases.push(RangeCase {
        name: "stale_mid_range_sum".into(),
        series: vec![hist_series(
            metric_labels(),
            vec![
                hist_json(0, 2, 0, 1.0, 1.0, vec![1.0]),
                stale_hist(1_000),
                hist_json(2_000, 2, 0, 3.0, 3.0, vec![3.0]),
            ],
        )],
        start_t: 2_000,
        end_t: 2_000,
        interval: 1,
        instant: true,
        range: 2_000,
        lookback: 5_000,
        func: "sum_over_time".into(),
        bisect: true,
        ..Default::default()
    });
    // The third sample is stale and arrives when the 2-slot ring is full: Go
    // calls NextPoint (growing to 4 and charging the peak) before removing it.
    cases.push(RangeCase {
        name: "stale_full_ring_peak_minus_one".into(),
        series: vec![hist_series(
            metric_labels(),
            vec![
                hist_json(0, 2, 0, 1.0, 1.0, vec![1.0]),
                hist_json(1_000, 2, 0, 2.0, 3.0, vec![2.0]),
                stale_hist(2_000),
                hist_json(3_000, 2, 0, 4.0, 6.0, vec![4.0]),
                hist_json(4_000, 2, 0, 5.0, 10.0, vec![5.0]),
                hist_json(5_000, 2, 0, 6.0, 15.0, vec![6.0]),
            ],
        )],
        start_t: 5_000,
        end_t: 5_000,
        interval: 1,
        instant: true,
        range: 5_000,
        lookback: 5_000,
        func: "count_over_time".into(),
        bisect: true,
        ..Default::default()
    });
    cases.push(RangeCase {
        name: "mixed_float_histogram_sum".into(),
        series: vec![
            SeriesJson {
                labels: labels("metric", "a"),
                samples: vec![sample(0, 1.0), sample(1_000, 2.0), sample(5_000, 5.0)],
                histograms: Vec::new(),
            },
            hist_series(
                labels("metric", "b"),
                vec![
                    hist_json(2_000, 2, 0, 1.0, 1.0, vec![1.0]),
                    hist_json(3_000, 2, 0, 2.0, 3.0, vec![2.0]),
                    hist_json(4_000, 2, 0, 3.0, 6.0, vec![3.0]),
                ],
            ),
        ],
        start_t: 5_000,
        end_t: 5_000,
        interval: 1,
        instant: true,
        range: 5_000,
        lookback: 5_000,
        func: "sum_over_time".into(),
        bisect: true,
        ..Default::default()
    });
    cases.push(RangeCase {
        name: "offset_at_sum".into(),
        series: vec![hist_series(metric_labels(), counter_hists())],
        start_t: 5_000,
        end_t: 5_000,
        interval: 1,
        instant: true,
        range: 4_000,
        lookback: 5_000,
        offset: 1_000,
        timestamp: Some(5_000),
        func: "sum_over_time".into(),
        bisect: true,
        ..Default::default()
    });
    for (name, anchored, smoothed, counter_aware, func) in [
        ("anchored_rate", true, false, false, "rate"),
        ("smoothed_rate", false, true, false, "rate"),
        ("smoothed_counter_sum", false, true, true, "sum_over_time"),
    ] {
        cases.push(RangeCase {
            name: name.into(),
            series: vec![hist_series(metric_labels(), counter_hists())],
            start_t: 5_000,
            end_t: 10_000,
            interval: 1_000,
            range: 4_000,
            lookback: 5_000,
            func: func.into(),
            anchored,
            smoothed,
            counter_aware,
            bisect: true,
            ..Default::default()
        });
    }
    cases
}

fn instant_cases() -> Vec<InstantCase> {
    let repeated = hist_series(
        metric_labels(),
        vec![hist_json(1_000, 2, 0, 1.0, 1.0, vec![1.0])],
    );
    let dense = hist_series(
        metric_labels(),
        (0..6)
            .map(|i| {
                let count = (i + 1) as f64;
                hist_json(i * 1_000, 2, 0, count, count * 2.0, vec![count; 3])
            })
            .collect(),
    );
    let gauge = hist_series(
        metric_labels(),
        (0..5)
            .map(|i| {
                let count = (5 - i) as f64;
                hist_json(i * 1_000, 3, 0, count, count, vec![count])
            })
            .collect(),
    );
    let smoothed = hist_series(
        metric_labels(),
        vec![
            hist_json(0, 2, 0, 1.0, 1.0, vec![1.0]),
            hist_json(2_000, 2, 0, 3.0, 5.0, vec![3.0]),
        ],
    );
    vec![
        InstantCase {
            name: "lookback".into(),
            series: vec![dense.clone()],
            start_t: 0,
            end_t: 5_000,
            interval: 1_000,
            lookback: 5_000,
            ..Default::default()
        },
        InstantCase {
            name: "exact_match".into(),
            series: vec![dense],
            start_t: 2_000,
            end_t: 2_000,
            interval: 1,
            instant: true,
            lookback: 5_000,
            ..Default::default()
        },
        InstantCase {
            name: "repeated_histogram_across_steps".into(),
            series: vec![repeated],
            start_t: 0,
            end_t: 5_000,
            interval: 1_000,
            lookback: 5_000,
            ..Default::default()
        },
        InstantCase {
            name: "smoothed_interpolation".into(),
            series: vec![smoothed],
            start_t: 500,
            end_t: 500,
            interval: 1,
            instant: true,
            lookback: 5_000,
            smoothed: true,
            ..Default::default()
        },
        InstantCase {
            name: "gauge_histograms".into(),
            series: vec![gauge],
            start_t: 0,
            end_t: 4_000,
            interval: 1_000,
            lookback: 5_000,
            ..Default::default()
        },
        InstantCase {
            name: "offset_at".into(),
            series: vec![hist_series(metric_labels(), counter_hists())],
            start_t: 2_000,
            end_t: 6_000,
            interval: 1_000,
            lookback: 5_000,
            offset: 1_000,
            timestamp: Some(6_000),
            ..Default::default()
        },
    ]
}

// ---------------------------------------------------------------------------
// LazyMemoryStorage: the same series as MemoryStorage, but handed out through a
// StorageSeriesIterator that implements the W8B in-place handoff.
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct LazyMemorySeries {
    labels: Labels,
    samples: Vec<StorageSample>,
}

impl StorageSeries for LazyMemorySeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn samples(&self) -> &[StorageSample] {
        &self.samples
    }

    fn lazy_iterator(&self) -> Option<Box<dyn StorageSeriesIterator>> {
        Some(Box::new(LazyMemoryIterator {
            samples: self.samples.clone(),
            index: -1,
        }))
    }
}

struct LazyMemoryIterator {
    samples: Vec<StorageSample>,
    index: isize,
}

impl LazyMemoryIterator {
    fn current(&self) -> Option<&StorageSample> {
        if self.index < 0 {
            return None;
        }
        self.samples.get(self.index as usize)
    }
}

impl StorageSeriesIterator for LazyMemoryIterator {
    fn next(&mut self) -> SelectorValueType {
        self.index += 1;
        self.current_type()
    }

    fn seek(&mut self, timestamp: i64) -> SelectorValueType {
        self.index = self
            .samples
            .partition_point(|sample| sample.timestamp() < timestamp) as isize;
        self.current_type()
    }

    fn at_t(&self) -> i64 {
        self.current().map_or(i64::MIN, StorageSample::timestamp)
    }

    fn at(&self) -> (i64, f64) {
        match self.current() {
            Some(StorageSample::Float(point)) => (point.t, point.f),
            Some(StorageSample::Histogram(point)) => (point.t, 0.0),
            None => (i64::MIN, 0.0),
        }
    }

    fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
        match self.current() {
            Some(StorageSample::Histogram(point)) => (point.t, point.h.clone()),
            _ => (self.at_t(), None),
        }
    }

    fn at_float_histogram_into(&mut self, slot: &mut Option<Arc<FloatHistogram>>) -> i64 {
        match self.current() {
            Some(StorageSample::Histogram(point)) => {
                if let Some(destination) = slot.as_mut().and_then(Arc::get_mut) {
                    if let Some(source) = point.h.as_deref() {
                        source.copy_to(destination);
                    } else {
                        *slot = None;
                    }
                } else {
                    *slot = point.h.clone();
                }
                point.t
            }
            _ => {
                *slot = None;
                self.at_t()
            }
        }
    }

    fn current_type(&self) -> SelectorValueType {
        match self.current() {
            None => SelectorValueType::None,
            Some(StorageSample::Float(_)) => SelectorValueType::Float,
            Some(StorageSample::Histogram(_)) => SelectorValueType::FloatHistogram,
        }
    }
}

#[derive(Clone)]
struct LazyMemoryStorage {
    series: Vec<Arc<dyn StorageSeries>>,
    filter_by_time_range: bool,
}

impl LazyMemoryStorage {
    fn new(series: Vec<SeriesJson>) -> Self {
        let series = series
            .iter()
            .map(|series| {
                let mut samples = Vec::new();
                for sample in &series.samples {
                    samples.push(StorageSample::Float(
                        mimir_streamingpromql::types::FPoint::new(
                            sample.t,
                            f64_from(sample.v_bits),
                        ),
                    ));
                }
                for histogram in &series.histograms {
                    samples.push(StorageSample::Histogram(
                        mimir_streamingpromql::types::HPoint::new(
                            histogram.t,
                            Some(Arc::new(float_histogram(histogram))),
                        ),
                    ));
                }
                Arc::new(LazyMemorySeries {
                    labels: labels_from_json(&series.labels),
                    samples,
                }) as Arc<dyn StorageSeries>
            })
            .collect();
        Self {
            series,
            filter_by_time_range: true,
        }
    }
}

impl Storage for LazyMemoryStorage {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn StorageQuerier>, Error> {
        Ok(Box::new(LazyMemoryQuerier {
            storage: self.clone(),
            mint,
            maxt,
        }))
    }
}

struct LazyMemoryQuerier {
    storage: LazyMemoryStorage,
    mint: i64,
    maxt: i64,
}

impl StorageQuerier for LazyMemoryQuerier {
    fn select(
        &mut self,
        _hints: &SelectHints,
        matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Result<Box<dyn StorageSeriesSet>, Error> {
        let mut series: Vec<Arc<dyn StorageSeries>> = self
            .storage
            .series
            .iter()
            .filter(|series| {
                matchers
                    .iter()
                    .all(|matcher| matcher.matches(series.labels().get(&matcher.name)))
            })
            .filter(|series| {
                !self.storage.filter_by_time_range
                    || series.samples().iter().any(|sample| {
                        sample.timestamp() >= self.mint && sample.timestamp() <= self.maxt
                    })
            })
            .cloned()
            .collect();
        series.sort_by(|a, b| a.labels().cmp(b.labels()));
        Ok(Box::new(LazyMemorySeriesSet {
            series,
            index: None,
        }))
    }
}

struct LazyMemorySeriesSet {
    series: Vec<Arc<dyn StorageSeries>>,
    index: Option<usize>,
}

impl StorageSeriesSet for LazyMemorySeriesSet {
    fn next(&mut self) -> bool {
        let next = self.index.map_or(0, |index| index + 1);
        if next >= self.series.len() {
            self.index = Some(next);
            return false;
        }
        self.index = Some(next);
        true
    }

    fn at(&self) -> Option<Arc<dyn StorageSeries>> {
        self.index.and_then(|index| self.series.get(index).cloned())
    }
}

fn lazy_storage(series: &[SeriesJson]) -> Arc<dyn Storage> {
    // Mirror the existing W42 MemoryStorage setup: its MemorySeries is built
    // without applying chunk counter-reset hints, and it does not filter by the
    // query's absolute time range (the fixtures use offsets relative to the
    // requested range).
    Arc::new(LazyMemoryStorage::new(series.to_vec()))
}

fn range_result_with_storage(
    case: &RangeCase,
    expected: &RangeResult,
    storage: Arc<dyn Storage>,
) -> RangeResult {
    let mut got = range_rust_with_storage(case, 0, true, Arc::clone(&storage));
    if case.bisect && !expected.limits.is_empty() {
        for limit in &expected.limits {
            let run = range_rust_with_storage(case, limit.limit, false, Arc::clone(&storage));
            got.limits.push(LimitRun {
                limit: limit.limit,
                ok: run.err.is_empty(),
                err: run.err,
                rejected: run.rejected,
                peak: run.peak,
                current: run.current,
                by_source: run.by_source,
            });
        }
    }
    got
}

fn lazy_instant_result(case: &InstantCase) -> InstantResult {
    instant_rust_with_storage(case, case.memory_limit, lazy_storage(&case.series))
}

#[test]
fn w8b_range_memory_and_lazy_match_go_oracle_including_limits() {
    ensure_go_oracle_built().expect("go-oracle");
    let cases = range_cases();
    let expected = oracle_range(&cases);
    for (case, want) in cases.iter().zip(&expected) {
        let memory = range_result_with_storage(case, want, storage_for(&case.series));
        assert_eq!(&memory, want, "memory path: {}", case.name);
        let lazy = range_result_with_storage(case, want, lazy_storage(&case.series));
        assert_eq!(&lazy, want, "lazy in-place path: {}", case.name);
    }
}

#[test]
fn w8b_stale_full_ring_peak_minus_one_bisection_matches_go() {
    ensure_go_oracle_built().expect("go-oracle");
    let case = range_cases()
        .into_iter()
        .find(|case| case.name == "stale_full_ring_peak_minus_one")
        .expect("stale full-ring case");
    let expected = oracle_range(std::slice::from_ref(&case))
        .into_iter()
        .next()
        .unwrap();
    assert!(expected.err.is_empty(), "{}", expected.err);
    assert_eq!(expected.limits.len(), 2);
    let at_peak = &expected.limits[0];
    let below_peak = &expected.limits[1];
    assert!(at_peak.ok, "Go must succeed at peak {}", at_peak.limit);
    assert_eq!(below_peak.limit, at_peak.limit - 1);
    assert!(
        !below_peak.ok,
        "Go must reject the stale-ring growth at peak - 1"
    );
    assert!(
        below_peak
            .err
            .contains("err-mimir-max-estimated-memory-consumption-per-query"),
        "{}",
        below_peak.err
    );

    let memory = range_rust(&case, below_peak.limit, false);
    assert_eq!(memory.err, below_peak.err);
    assert_eq!(memory.peak, below_peak.peak);
    assert_eq!(memory.current, below_peak.current);
    assert_eq!(memory.by_source, below_peak.by_source);
    assert_eq!(memory.rejected, below_peak.rejected);

    let lazy = range_rust_with_storage(&case, below_peak.limit, false, lazy_storage(&case.series));
    assert_eq!(lazy.err, below_peak.err);
    assert_eq!(lazy.peak, below_peak.peak);
    assert_eq!(lazy.current, below_peak.current);
    assert_eq!(lazy.by_source, below_peak.by_source);
    assert_eq!(lazy.rejected, below_peak.rejected);
}

#[test]
fn w8b_instant_memory_and_lazy_match_go_oracle() {
    ensure_go_oracle_built().expect("go-oracle");
    let cases = instant_cases();
    let expected = oracle_instant(&cases);
    for (case, want) in cases.iter().zip(&expected) {
        let memory = instant_rust(case, case.memory_limit);
        assert_eq!(&memory, want, "memory path: {}", case.name);
        let lazy = lazy_instant_result(case);
        assert_eq!(&lazy, want, "lazy in-place path: {}", case.name);
    }
}
