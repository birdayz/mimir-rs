//! W8B: in-place native-histogram handoff through selector ring slots.
//!
//! Upstream Go references:
//! - pkg/streamingpromql/operators/selectors/range_vector_selector.go (fillBuffer)
//! - pkg/streamingpromql/operators/selectors/iterator.go (MemoizedSeriesIterator)
//! - pkg/streamingpromql/types/hpoint_ring_buffer.go (NextPoint/RemoveLastPoint)

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan, STALE_NAN_BITS};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::MatchType;

use crate::operators::selectors::iterator::{MemoizedSeriesIterator, SeriesIterator, ValueType};
use crate::operators::selectors::{
    MemorySeries, MemoryStorage, RangeVectorSelector, Selector, StorageSample, StorageSeries,
    StorageSeriesIterator,
};
use crate::types::{
    pool::H_POINT_SIZE, HPoint, Matcher, Operator, QueryTimeRange, RangeVectorOperator,
    SeriesOperator,
};

fn span(offset: i32, length: u32) -> HistogramSpan {
    HistogramSpan { offset, length }
}

fn hist(
    t: i64,
    hint: CounterResetHint,
    schema: i32,
    count: f64,
    sum: f64,
    positive_buckets: Vec<f64>,
) -> FloatHistogram {
    let _ = t;
    FloatHistogram {
        counter_reset_hint: hint,
        schema,
        zero_threshold: 0.001,
        zero_count: count / 10.0,
        count,
        sum,
        positive_spans: vec![span(0, positive_buckets.len() as u32)],
        positive_buckets,
        ..Default::default()
    }
}

fn nhcb(t: i64, hint: CounterResetHint, count: f64, sum: f64, buckets: Vec<f64>) -> FloatHistogram {
    let _ = t;
    FloatHistogram {
        counter_reset_hint: hint,
        schema: -53,
        count,
        sum,
        positive_spans: vec![span(0, buckets.len() as u32)],
        positive_buckets: buckets,
        custom_values: vec![0.1, 0.5, 1.0, 5.0],
        ..Default::default()
    }
}

fn stale(t: i64) -> FloatHistogram {
    let mut histogram = hist(
        t,
        CounterResetHint::UnknownCounterReset,
        0,
        1.0,
        0.0,
        vec![1.0],
    );
    histogram.sum = f64::from_bits(STALE_NAN_BITS);
    histogram
}

fn labels() -> Labels {
    Labels::from_pairs([("__name__", "metric"), ("instance", "a")])
}

#[derive(Clone)]
struct TestSeries {
    labels: Labels,
    samples: Vec<StorageSample>,
    fresh: Arc<AtomicUsize>,
    slots: Arc<Mutex<Vec<usize>>>,
    force_default: bool,
}

impl TestSeries {
    fn new(samples: Vec<StorageSample>) -> Self {
        Self {
            labels: labels(),
            samples,
            fresh: Arc::new(AtomicUsize::new(0)),
            slots: Arc::new(Mutex::new(Vec::new())),
            force_default: false,
        }
    }

    fn with_defaults(mut self) -> Self {
        self.force_default = true;
        self
    }

    fn fresh_count(&self) -> usize {
        self.fresh.load(Ordering::Relaxed)
    }

    fn slot_log(&self) -> Vec<usize> {
        self.slots.lock().unwrap().clone()
    }
}

struct TestIterator {
    samples: Vec<StorageSample>,
    index: isize,
    fresh: Arc<AtomicUsize>,
    slots: Arc<Mutex<Vec<usize>>>,
    force_default: bool,
}

impl TestIterator {
    fn current(&self) -> Option<&StorageSample> {
        if self.index < 0 {
            return None;
        }
        self.samples.get(self.index as usize)
    }

    fn current_histogram(&self) -> Option<(i64, &FloatHistogram)> {
        match self.current() {
            Some(StorageSample::Histogram(point)) => {
                point.h.as_deref().map(|histogram| (point.t, histogram))
            }
            _ => None,
        }
    }

    fn record_slot(&self, slot: &Option<Arc<FloatHistogram>>) {
        if let Some(histogram) = slot {
            self.slots
                .lock()
                .unwrap()
                .push(Arc::as_ptr(histogram) as usize);
        }
    }
}

impl StorageSeries for TestSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn samples(&self) -> &[StorageSample] {
        &self.samples
    }

    fn lazy_iterator(&self) -> Option<Box<dyn StorageSeriesIterator>> {
        Some(Box::new(TestIterator {
            samples: self.samples.clone(),
            index: -1,
            fresh: Arc::clone(&self.fresh),
            slots: Arc::clone(&self.slots),
            force_default: self.force_default,
        }))
    }
}

impl StorageSeriesIterator for TestIterator {
    fn next(&mut self) -> ValueType {
        self.index += 1;
        self.current_type()
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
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
        if self.force_default {
            let (t, histogram) = self.at_float_histogram();
            *slot = histogram;
            return t;
        }
        let Some((t, source)) = self.current_histogram() else {
            *slot = None;
            return self.at_t();
        };
        if let Some(destination) = slot.as_mut().and_then(Arc::get_mut) {
            source.copy_to(destination);
        } else {
            self.fresh.fetch_add(1, Ordering::Relaxed);
            *slot = Some(Arc::new(source.clone()));
        }
        self.record_slot(slot);
        t
    }

    fn current_type(&self) -> ValueType {
        match self.current() {
            None => ValueType::None,
            Some(StorageSample::Float(_)) => ValueType::Float,
            Some(StorageSample::Histogram(_)) => ValueType::FloatHistogram,
        }
    }
}

fn float_sample(t: i64, value: f64) -> StorageSample {
    StorageSample::Float(crate::types::FPoint::new(t, value))
}

fn hist_sample(t: i64, histogram: FloatHistogram) -> StorageSample {
    StorageSample::Histogram(HPoint::new(t, Some(Arc::new(histogram))))
}

fn sample_series(samples: Vec<StorageSample>) -> Arc<TestSeries> {
    Arc::new(TestSeries::new(samples))
}

fn range_op(
    series: Vec<Arc<dyn StorageSeries>>,
    tracker: Arc<MemoryConsumptionTracker>,
    start_t: i64,
    end_t: i64,
    interval: i64,
    range_ms: i64,
    skip_histogram_buckets: bool,
) -> RangeVectorSelector {
    let storage = Arc::new(MemoryStorage::new(series).with_time_range_filtering());
    let mut selector = Selector::new(
        storage,
        QueryTimeRange::new_range(start_t, end_t, interval),
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
        Arc::clone(&tracker),
    );
    selector.range_ms = range_ms;
    selector.lookback_delta_ms = 300_000;
    selector.skip_histogram_buckets = skip_histogram_buckets;
    RangeVectorSelector::new(selector, tracker, 0)
}

fn prepare_range(op: &mut RangeVectorSelector, tracker: &Arc<MemoryConsumptionTracker>) {
    op.prepare(&Default::default(), Arc::clone(tracker))
        .unwrap();
    op.series_metadata(&Vec::new(), Arc::clone(tracker))
        .unwrap();
}

fn deep_histogram(histogram: Option<&Arc<FloatHistogram>>) -> Option<FloatHistogram> {
    histogram.map(|histogram| (**histogram).clone())
}

fn assert_histogram_eq(actual: &FloatHistogram, expected: &FloatHistogram, context: &str) {
    assert_eq!(
        actual.counter_reset_hint, expected.counter_reset_hint,
        "{context}: hint"
    );
    assert_eq!(actual.schema, expected.schema, "{context}: schema");
    assert_eq!(
        actual.zero_threshold.to_bits(),
        expected.zero_threshold.to_bits(),
        "{context}: zero threshold"
    );
    assert_eq!(
        actual.zero_count.to_bits(),
        expected.zero_count.to_bits(),
        "{context}: zero count"
    );
    assert_eq!(
        actual.count.to_bits(),
        expected.count.to_bits(),
        "{context}: count"
    );
    assert_eq!(
        actual.sum.to_bits(),
        expected.sum.to_bits(),
        "{context}: sum"
    );
    assert_eq!(
        actual.positive_spans, expected.positive_spans,
        "{context}: pos spans"
    );
    assert_eq!(
        actual.negative_spans, expected.negative_spans,
        "{context}: neg spans"
    );
    let bits_of = |values: &[f64]| {
        values
            .iter()
            .map(|value| value.to_bits())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        bits_of(&actual.positive_buckets),
        bits_of(&expected.positive_buckets),
        "{context}: pos buckets"
    );
    assert_eq!(
        bits_of(&actual.negative_buckets),
        bits_of(&expected.negative_buckets),
        "{context}: neg buckets"
    );
    assert_eq!(
        bits_of(&actual.custom_values),
        bits_of(&expected.custom_values),
        "{context}: custom values"
    );
}

fn collect_step_values(op: &mut RangeVectorSelector) -> Vec<Vec<(i64, Option<FloatHistogram>)>> {
    let mut steps = Vec::new();
    op.for_each_step_sample(&mut |view| {
        let mut values = Vec::new();
        if let Some(histograms) = &view.histograms {
            let (head, tail) = histograms.points();
            for point in head.iter().chain(tail) {
                values.push((point.t, deep_histogram(point.h.as_ref())));
            }
        }
        steps.push(values);
        Ok(())
    })
    .unwrap();
    steps
}

#[test]
fn range_selector_reuses_histogram_slots_after_warmup() {
    let samples = (0..1_000)
        .map(|i| {
            let t = i * 10_000;
            let count = (i + 1) as f64;
            hist_sample(
                t,
                hist(
                    t,
                    CounterResetHint::UnknownCounterReset,
                    0,
                    count,
                    count * 1.5,
                    vec![count; 6],
                ),
            )
        })
        .collect::<Vec<_>>();
    let lazy = sample_series(samples.clone());
    let mut reference = TestSeries::new(samples).with_defaults();
    reference.fresh = Arc::clone(&lazy.fresh);
    reference.slots = Arc::clone(&lazy.slots);

    let end_t = 300_000 + 300 * 30_000;
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut op = range_op(
        vec![lazy.clone()],
        Arc::clone(&tracker),
        300_000,
        end_t,
        30_000,
        300_000,
        false,
    );
    prepare_range(&mut op, &tracker);
    op.next_series().unwrap();

    let mut pointer_sets = Vec::new();
    let mut fresh_per_step = Vec::new();
    let mut previous_fresh = 0;
    op.for_each_step_sample(&mut |view| {
        let mut pointers = Vec::new();
        if let Some(histograms) = &view.histograms {
            let (head, tail) = histograms.points();
            for point in head.iter().chain(tail) {
                pointers.push(Arc::as_ptr(point.h.as_ref().unwrap()) as usize);
            }
        }
        pointer_sets.push(
            pointers
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>(),
        );
        let fresh = lazy.fresh_count();
        fresh_per_step.push(fresh - previous_fresh);
        previous_fresh = fresh;
        Ok(())
    })
    .unwrap();
    op.close();

    assert_eq!(pointer_sets.len(), 301);
    assert_eq!(fresh_per_step[0], 30);
    assert!(
        fresh_per_step[2..].iter().all(|&count| count == 0),
        "steady-state allocations: {:?}",
        &fresh_per_step[..10]
    );
    let steady = &pointer_sets[pointer_sets.len() - 1];
    assert_eq!(steady.len(), 30);
    let all_slots = pointer_sets
        .iter()
        .flatten()
        .copied()
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        all_slots.len(),
        32,
        "ring slots are reused from a fixed set"
    );
    assert!(pointer_sets.iter().all(|set| set.is_subset(&all_slots)));

    let run = |series: Arc<TestSeries>| {
        let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
        let mut op = range_op(
            vec![series],
            Arc::clone(&tracker),
            300_000,
            end_t,
            30_000,
            300_000,
            false,
        );
        prepare_range(&mut op, &tracker);
        op.next_series().unwrap();
        let values = collect_step_values(&mut op);
        op.close();
        values
    };
    let reference_values = run(Arc::new(reference));
    let lazy_values = run(lazy);
    assert_eq!(lazy_values.len(), reference_values.len());
    for (step, (got, want)) in lazy_values.iter().zip(&reference_values).enumerate() {
        assert_eq!(got.len(), want.len(), "step {step}");
        for ((got_t, got_h), (want_t, want_h)) in got.iter().zip(want) {
            assert_eq!(got_t, want_t, "step {step} timestamp");
            match (got_h, want_h) {
                (Some(got_h), Some(want_h)) => {
                    assert_histogram_eq(got_h, want_h, &format!("step {step}"));
                }
                (None, None) => {}
                _ => panic!("step {step}: histogram presence differs"),
            }
        }
    }
}

#[test]
fn shared_slot_allocates_fresh_arc_and_preserves_holder() {
    let first = hist(
        1_000,
        CounterResetHint::UnknownCounterReset,
        0,
        1.0,
        2.0,
        vec![1.0],
    );
    let second = hist(
        2_000,
        CounterResetHint::UnknownCounterReset,
        0,
        2.0,
        4.0,
        vec![2.0],
    );
    let lazy = sample_series(vec![hist_sample(1_000, first), hist_sample(2_000, second)]);
    let mut iterator = TestIterator {
        samples: lazy.samples.clone(),
        index: -1,
        fresh: Arc::clone(&lazy.fresh),
        slots: Arc::clone(&lazy.slots),
        force_default: false,
    };

    assert_eq!(iterator.next(), ValueType::FloatHistogram);
    let mut slot = None;
    assert_eq!(iterator.at_float_histogram_into(&mut slot), 1_000);
    let held = Arc::clone(slot.as_ref().unwrap());

    assert_eq!(iterator.next(), ValueType::FloatHistogram);
    assert_eq!(iterator.at_float_histogram_into(&mut slot), 2_000);
    assert!(
        !Arc::ptr_eq(&held, slot.as_ref().unwrap()),
        "a shared slot must allocate a fresh Arc"
    );
    assert_eq!(held.count.to_bits(), 1.0f64.to_bits());
    assert_eq!(held.sum.to_bits(), 2.0f64.to_bits());
    assert_eq!(lazy.fresh_count(), 2, "slot None and shared slot allocate");
}

#[test]
fn in_place_writes_overwrite_every_field() {
    let mut exponential = hist(
        1_000,
        CounterResetHint::CounterReset,
        2,
        20.0,
        30.0,
        vec![1.0, 2.0, 3.0],
    );
    exponential.negative_spans = vec![span(-2, 2)];
    exponential.negative_buckets = vec![4.0, 5.0];
    let previous_nhcb = nhcb(
        2_000,
        CounterResetHint::NotCounterReset,
        9.0,
        8.0,
        vec![1.0; 20],
    );
    let mut back_to_exponential = hist(
        3_000,
        CounterResetHint::UnknownCounterReset,
        0,
        3.0,
        4.0,
        vec![0.5, 0.25, 0.125],
    );
    back_to_exponential.zero_threshold = 0.0;
    let expected = vec![
        (1_000, exponential.clone()),
        (2_000, previous_nhcb.clone()),
        (3_000, back_to_exponential.clone()),
    ];
    let lazy = sample_series(vec![
        hist_sample(1_000, exponential),
        hist_sample(2_000, previous_nhcb),
        hist_sample(3_000, back_to_exponential),
    ]);
    let mut iterator = TestIterator {
        samples: lazy.samples.clone(),
        index: -1,
        fresh: Arc::clone(&lazy.fresh),
        slots: Arc::clone(&lazy.slots),
        force_default: false,
    };
    let mut slot = None;
    let mut actual = Vec::new();
    while iterator.next() == ValueType::FloatHistogram {
        let t = iterator.at_float_histogram_into(&mut slot);
        actual.push((t, slot.as_deref().cloned()));
    }

    assert_eq!(actual.len(), 3);
    for ((t, actual), (expected_t, expected_h)) in actual.iter().zip(&expected) {
        assert_eq!(t, expected_t);
        assert_histogram_eq(actual.as_ref().unwrap(), expected_h, "in-place fields");
    }
    let slots = lazy.slot_log();
    assert_eq!(slots.len(), 3);
    assert_eq!(slots[1], slots[0], "NHCB must reuse the exponential slot");
    assert_eq!(slots[2], slots[1], "exponential must reuse the NHCB slot");
    assert_eq!(lazy.fresh_count(), 1);
}

#[test]
fn stale_histogram_reserves_then_removes_slot_for_reuse() {
    let first = hist(
        1_000,
        CounterResetHint::UnknownCounterReset,
        0,
        1.0,
        1.0,
        vec![1.0],
    );
    let last = hist(
        3_000,
        CounterResetHint::UnknownCounterReset,
        0,
        3.0,
        3.0,
        vec![3.0],
    );
    let lazy = sample_series(vec![
        hist_sample(1_000, first),
        hist_sample(2_000, stale(2_000)),
        hist_sample(3_000, last),
    ]);
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut op = range_op(
        vec![lazy.clone()],
        Arc::clone(&tracker),
        1_000_000,
        1_000_000,
        1,
        1_000_000,
        false,
    );
    prepare_range(&mut op, &tracker);
    op.next_series().unwrap();
    let steps = collect_step_values(&mut op);
    op.close();

    assert_eq!(steps[0].len(), 2, "stale marker must not be emitted");
    assert_eq!(steps[0][0].0, 1_000);
    assert_eq!(steps[0][1].0, 3_000);
    let slots = lazy.slot_log();
    assert_eq!(slots.len(), 3, "stale sample is written before removal");
    assert_eq!(slots[2], slots[1], "next sample reuses the stale slot");
    assert_eq!(op.histograms.count(), 2);
}

#[test]
fn stale_histogram_growth_is_charged_before_removal() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut ring = crate::types::HPointRingBuffer::new(Arc::clone(&tracker));
    let point = |t: i64| {
        HPoint::new(
            t,
            Some(Arc::new(hist(
                t,
                CounterResetHint::UnknownCounterReset,
                0,
                1.0,
                1.0,
                vec![1.0],
            ))),
        )
    };
    ring.append(point(1), &tracker).unwrap();
    ring.append(point(2), &tracker).unwrap();
    assert_eq!(
        tracker.peak_estimated_memory_consumption_bytes(),
        2 * H_POINT_SIZE
    );

    let slot = ring.next_point_slot(&tracker).unwrap();
    slot.t = 3;
    slot.h = Some(Arc::new(stale(3)));
    ring.remove_last_point();

    // Go charges the new 4-slot slice before returning the old 2-slot slice.
    assert_eq!(
        tracker.peak_estimated_memory_consumption_bytes(),
        6 * H_POINT_SIZE
    );
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes(),
        4 * H_POINT_SIZE
    );
    assert_eq!(ring.count(), 2);

    let limited = Arc::new(MemoryConsumptionTracker::new(2 * H_POINT_SIZE, None));
    let mut limited_ring = crate::types::HPointRingBuffer::new(Arc::clone(&limited));
    limited_ring.append(point(1), &limited).unwrap();
    limited_ring.append(point(2), &limited).unwrap();
    let err = limited_ring
        .next_point_slot(&limited)
        .unwrap_err()
        .to_string();
    assert!(err.contains("(limit: 608 bytes)"), "{err}");
    assert!(err.contains("err-mimir-max-estimated-memory-consumption-per-query"));
}

#[test]
fn skip_histogram_buckets_keeps_stats_path_and_bucket_only_resets() {
    let mut first = hist(
        1_000,
        CounterResetHint::UnknownCounterReset,
        0,
        10.0,
        10.0,
        vec![10.0],
    );
    first.negative_buckets = vec![5.0];
    first.negative_spans = vec![span(0, 1)];
    let mut second = first.clone();
    second.counter_reset_hint = CounterResetHint::UnknownCounterReset;
    second.positive_buckets = vec![5.0];
    second.negative_buckets = vec![2.0];

    let lazy = sample_series(vec![hist_sample(1_000, first), hist_sample(2_000, second)]);
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut op = range_op(
        vec![lazy],
        Arc::clone(&tracker),
        1_000_000,
        1_000_000,
        1,
        1_000_000,
        true,
    );
    prepare_range(&mut op, &tracker);
    op.next_series().unwrap();
    let steps = collect_step_values(&mut op);
    op.close();

    assert_eq!(steps[0].len(), 2);
    let first = steps[0][0].1.as_ref().unwrap();
    let second = steps[0][1].1.as_ref().unwrap();
    assert_eq!(
        first.counter_reset_hint,
        CounterResetHint::UnknownCounterReset
    );
    assert_eq!(second.counter_reset_hint, CounterResetHint::CounterReset);
    assert!(first.positive_buckets.is_empty());
    assert!(second.positive_buckets.is_empty());
    assert_eq!(first.count.to_bits(), 10.0f64.to_bits());
    assert_eq!(second.sum.to_bits(), 10.0f64.to_bits());
}

#[test]
fn slice_source_never_fills_in_place() {
    let histograms = vec![
        (
            1_000,
            Arc::new(hist(
                1_000,
                CounterResetHint::UnknownCounterReset,
                0,
                1.0,
                1.0,
                vec![1.0],
            )),
        ),
        (
            2_000,
            Arc::new(hist(
                2_000,
                CounterResetHint::UnknownCounterReset,
                0,
                2.0,
                2.0,
                vec![2.0],
            )),
        ),
    ];
    let series: Arc<dyn StorageSeries> =
        Arc::new(MemorySeries::from_histograms(labels(), histograms.clone()));
    let mut iterator = SeriesIterator::new(series, false);
    assert_eq!(iterator.next(), ValueType::FloatHistogram);
    let mut slot = None;
    let t = iterator.at_float_histogram_into(&mut slot);
    assert_eq!(t, 1_000);
    assert!(Arc::ptr_eq(slot.as_ref().unwrap(), &histograms[0].1));
    assert_eq!(iterator.next(), ValueType::FloatHistogram);
    let t = iterator.at_float_histogram_into(&mut slot);
    assert_eq!(t, 2_000);
    assert!(Arc::ptr_eq(slot.as_ref().unwrap(), &histograms[1].1));
}

#[test]
fn mixed_samples_and_range_boundaries_follow_go_order() {
    let samples = vec![
        float_sample(1_000, 1.0),
        hist_sample(
            2_000,
            hist(
                2_000,
                CounterResetHint::UnknownCounterReset,
                0,
                2.0,
                2.0,
                vec![2.0],
            ),
        ),
        hist_sample(
            3_000,
            hist(
                3_000,
                CounterResetHint::UnknownCounterReset,
                0,
                3.0,
                3.0,
                vec![3.0],
            ),
        ),
        float_sample(4_000, 4.0),
    ];
    let lazy = sample_series(samples);
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let storage = Arc::new(MemoryStorage::new(vec![lazy.clone()]).with_time_range_filtering());
    let mut selector = Selector::new(
        storage,
        QueryTimeRange::new_instant(3_000),
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
        Arc::clone(&tracker),
    );
    selector.range_ms = 1_000;
    selector.lookback_delta_ms = 300_000;
    let mut op = RangeVectorSelector::new(selector, Arc::clone(&tracker), 0);
    prepare_range(&mut op, &tracker);
    op.next_series().unwrap();
    let steps = collect_step_values(&mut op);
    op.close();

    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].len(), 1, "histogram at range_end is kept");
    assert_eq!(steps[0][0].0, 3_000);
    assert_eq!(
        lazy.slot_log().len(),
        1,
        "the range_start histogram is skipped before slot reservation"
    );
}

#[test]
fn slots_are_reused_across_series_without_leakage() {
    let first = (0..40)
        .map(|i| {
            let t = i * 10_000;
            hist_sample(
                t,
                nhcb(
                    t,
                    CounterResetHint::NotCounterReset,
                    (i + 1) as f64,
                    (i + 1) as f64,
                    vec![1.0; 20],
                ),
            )
        })
        .collect::<Vec<_>>();
    let second = (0..40)
        .map(|i| {
            let t = i * 10_000;
            hist_sample(
                t,
                hist(
                    t,
                    CounterResetHint::GaugeType,
                    1,
                    (i + 2) as f64,
                    (i + 2) as f64 * 2.0,
                    vec![0.5; 3],
                ),
            )
        })
        .collect::<Vec<_>>();
    let first_series = Arc::new(TestSeries {
        labels: labels(),
        samples: first,
        fresh: Arc::new(AtomicUsize::new(0)),
        slots: Arc::new(Mutex::new(Vec::new())),
        force_default: false,
    });
    let second_series = Arc::new(TestSeries {
        labels: Labels::from_pairs([("__name__", "metric"), ("instance", "b")]),
        samples: second,
        fresh: Arc::clone(&first_series.fresh),
        slots: Arc::clone(&first_series.slots),
        force_default: false,
    });
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut op = range_op(
        vec![first_series.clone(), second_series.clone()],
        Arc::clone(&tracker),
        300_000,
        300_000 + 20 * 30_000,
        30_000,
        300_000,
        false,
    );
    prepare_range(&mut op, &tracker);

    let mut all_values = Vec::new();
    for _ in 0..2 {
        op.next_series().unwrap();
        all_values.push(collect_step_values(&mut op));
    }
    op.close();

    for step in all_values[0].iter().skip(3) {
        for (_, histogram) in step {
            let histogram = histogram.as_ref().unwrap();
            assert_eq!(histogram.custom_values, vec![0.1, 0.5, 1.0, 5.0]);
            assert_eq!(
                histogram.counter_reset_hint,
                CounterResetHint::NotCounterReset
            );
            assert_eq!(histogram.positive_buckets.len(), 20);
            assert!(histogram.negative_buckets.is_empty());
        }
    }
    for step in &all_values[1] {
        for (_, histogram) in step {
            let histogram = histogram.as_ref().unwrap();
            assert!(histogram.custom_values.is_empty());
            assert!(histogram.negative_buckets.is_empty());
            assert_eq!(histogram.counter_reset_hint, CounterResetHint::GaugeType);
            assert_eq!(histogram.positive_buckets.len(), 3);
        }
    }
    assert_eq!(
        first_series.fresh_count(),
        32,
        "the second series reuses every slot of the first"
    );
}

#[test]
fn child_counter_reset_hints_are_preserved_in_place() {
    let hints = [
        CounterResetHint::CounterReset,
        CounterResetHint::NotCounterReset,
        CounterResetHint::GaugeType,
        CounterResetHint::UnknownCounterReset,
    ];
    let samples = hints
        .iter()
        .enumerate()
        .map(|(i, &hint)| {
            let t = (i as i64 + 1) * 1_000;
            hist_sample(t, hist(t, hint, 0, (i + 1) as f64, 1.0, vec![1.0]))
        })
        .collect::<Vec<_>>();
    let lazy = sample_series(samples);
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut op = range_op(
        vec![lazy],
        Arc::clone(&tracker),
        1_000_000,
        1_000_000,
        1,
        1_000_000,
        false,
    );
    prepare_range(&mut op, &tracker);
    op.next_series().unwrap();
    let steps = collect_step_values(&mut op);
    op.close();

    let actual = steps[0]
        .iter()
        .map(|(_, histogram)| histogram.as_ref().unwrap().counter_reset_hint)
        .collect::<Vec<_>>();
    assert_eq!(actual, hints);
}

#[test]
fn memoized_iterator_reuses_previous_histogram_slot() {
    let make_samples = || {
        (0..100)
            .map(|i| {
                let t = i * 10_000;
                hist_sample(
                    t,
                    hist(
                        t,
                        CounterResetHint::UnknownCounterReset,
                        0,
                        (i + 1) as f64,
                        (i + 1) as f64,
                        vec![(i + 1) as f64; 6],
                    ),
                )
            })
            .collect::<Vec<_>>()
    };

    let lazy = sample_series(make_samples());
    let mut memoized =
        MemoizedSeriesIterator::new(SeriesIterator::new(lazy.clone(), false), 300_000 - 1);
    let mut fresh_without_handoff = 0;
    for step in 1..=20 {
        let t = step * 30_000;
        assert_eq!(memoized.seek(t), ValueType::FloatHistogram);
        let previous = memoized.peek_prev().expect("previous sample");
        assert!(previous.histogram.is_some());
        drop(previous);
        fresh_without_handoff = lazy.fresh_count();
    }
    assert_eq!(
        fresh_without_handoff, 1,
        "only the first private previous slot allocates"
    );

    let lazy = sample_series(make_samples());
    let mut memoized =
        MemoizedSeriesIterator::new(SeriesIterator::new(lazy.clone(), false), 300_000 - 1);
    let mut held = None;
    let mut fresh_with_handoff = 0;
    for step in 1..=20 {
        let t = step * 30_000;
        assert_eq!(memoized.seek(t), ValueType::FloatHistogram);
        let previous = memoized.peek_prev().expect("previous sample");
        if step == 5 {
            held = previous.histogram.clone();
        }
        drop(previous);
        fresh_with_handoff = lazy.fresh_count();
    }
    assert!(held.is_some());
    assert!(
        fresh_with_handoff > fresh_without_handoff,
        "a handed-out previous histogram must not be mutated"
    );
}

#[test]
fn memory_source_accounting_ignores_histogram_payloads() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut ring = crate::types::HPointRingBuffer::new(Arc::clone(&tracker));
    let source = hist(
        1,
        CounterResetHint::UnknownCounterReset,
        0,
        1.0,
        1.0,
        vec![1.0; 100],
    );
    ring.append(HPoint::new(1, Some(Arc::new(source.clone()))), &tracker)
        .unwrap();
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes(),
        2 * H_POINT_SIZE
    );

    let slot = ring.next_point_slot(&tracker).unwrap();
    assert!(slot.h.is_none());
    slot.h = Some(Arc::new(hist(
        2,
        CounterResetHint::UnknownCounterReset,
        0,
        2.0,
        2.0,
        vec![2.0; 3],
    )));
    let destination = Arc::get_mut(slot.h.as_mut().unwrap()).unwrap();
    source.copy_to(destination);
    assert_eq!(destination.positive_buckets, vec![1.0; 100]);
    assert_eq!(
        tracker.current_estimated_memory_consumption_bytes_by_source(
            MemoryConsumptionSource::HPointSlices
        ),
        2 * H_POINT_SIZE,
        "in-place histogram writes are not charged"
    );
}
