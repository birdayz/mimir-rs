// Differential tests: InstantVectorSelector's streaming 256-entry float batch path vs an
// independent scalar replay of the same lookback semantics (values bit-for-bit, evaluation
// stats, physical reads and tracked memory).
//
// Upstream: pkg/streamingpromql/operators/selectors/instant_vector_selector.go
// Upstream: pkg/streamingpromql/operators/selectors/instant_vector_selector_test.go
// Upstream: pkg/streamingpromql/operators/selectors/selector.go
// Upstream: pkg/streamingpromql/types/stats.go

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::statspb::SafeStats;
use mimir_streamingpromql::operators::selectors::{
    InstantVectorSelector, MemorySeries, MemoryStorage, Selector, StorageSample, StorageSeries,
    StorageSeriesIterator, Subset, ValueType,
};
use mimir_streamingpromql::types::{
    pool::{put_fpoint_slice, put_hpoint_slice, put_series_metadata_slice},
    Error, FPoint, HPoint, InstantVectorOperator, Matcher, Operator, OperatorEvaluationStats,
    QueryTimeRange, SeriesOperator,
};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, STALE_NAN_BITS};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

fn tracker() -> Arc<MemoryConsumptionTracker> {
    Arc::new(MemoryConsumptionTracker::unlimited())
}

fn series(instance: &str, points: Vec<(i64, f64)>) -> Arc<MemorySeries> {
    Arc::new(MemorySeries::from_floats(
        Labels::from_pairs([("__name__", "metric"), ("instance", instance)]),
        points,
    ))
}

fn histogram(sum: f64) -> Arc<FloatHistogram> {
    Arc::new(FloatHistogram {
        schema: 0,
        count: 1.0,
        sum,
        positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
            offset: 0,
            length: 1,
        }],
        positive_buckets: vec![1.0],
        ..FloatHistogram::default()
    })
}

fn histogram_with_hint(sum: f64, hint: CounterResetHint) -> Arc<FloatHistogram> {
    Arc::new(FloatHistogram {
        counter_reset_hint: hint,
        ..(*histogram(sum)).clone()
    })
}

struct Config {
    start: i64,
    end: i64,
    step: i64,
    lookback: i64,
    offset: i64,
    return_sample_timestamps: bool,
    preserve_histograms: bool,
    timestamp: Option<i64>,
    smoothed: bool,
    anchored: bool,
    skip_histogram_buckets: bool,
}

impl Config {
    fn new(start: i64, end: i64, step: i64) -> Self {
        Self {
            start,
            end,
            step,
            lookback: 300_000,
            offset: 0,
            return_sample_timestamps: false,
            preserve_histograms: false,
            timestamp: None,
            smoothed: false,
            anchored: false,
            skip_histogram_buckets: false,
        }
    }

    fn time_range(&self) -> QueryTimeRange {
        if self.start == self.end {
            QueryTimeRange::new_instant(self.start)
        } else {
            QueryTimeRange::new_range(self.start, self.end, self.step)
        }
    }
}

#[derive(Debug, PartialEq)]
struct Run {
    floats: Vec<Vec<(i64, u64)>>,
    histograms: Vec<Vec<(i64, Option<Arc<FloatHistogram>>)>>,
    histogram_hints: Vec<Vec<(i64, CounterResetHint)>>,
    stats: String,
    physical: u64,
    peak: u64,
    current: u64,
    err: Option<String>,
}

fn make_selector(
    data: &[Arc<dyn StorageSeries>],
    cfg: &Config,
    with_subset: bool,
    tracker: Arc<MemoryConsumptionTracker>,
) -> Selector {
    let storage = Arc::new(MemoryStorage::new(data.to_vec()));
    let mut selector = Selector::new(
        storage,
        cfg.time_range(),
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
        tracker,
    );
    selector.lookback_delta_ms = cfg.lookback;
    selector.offset_ms = cfg.offset;
    selector.timestamp = cfg.timestamp;
    selector.smoothed = cfg.smoothed;
    selector.anchored = cfg.anchored;
    selector.skip_histogram_buckets = cfg.skip_histogram_buckets;
    if with_subset {
        selector.subsets.push(Subset::new(
            vec![LabelMatcher::new(MatchType::Equal, "instance", "1").unwrap()],
            vec![
                Matcher::new(MatchType::Equal, "__name__", "metric"),
                Matcher::new(MatchType::Equal, "instance", "1"),
            ],
        ));
    }
    selector
}

/// Runs the production streaming selector and captures output, stats, physical reads and
/// tracked-memory peaks.
fn run(data: &[Arc<dyn StorageSeries>], cfg: &Config, with_subset: bool) -> Run {
    let tracker = tracker();
    let mut selector = make_selector(data, cfg, with_subset, Arc::clone(&tracker));
    let query_stats = SafeStats::new();
    selector.query_stats = Some(query_stats.clone());
    let mut op = InstantVectorSelector::new(
        selector,
        Arc::clone(&tracker),
        cfg.return_sample_timestamps,
        cfg.preserve_histograms,
        if with_subset { 7 } else { 3 },
    );
    op.prepare(&Default::default(), Arc::clone(&tracker))
        .unwrap();
    let metadata = op
        .series_metadata(&Vec::new(), Arc::clone(&tracker))
        .unwrap();
    let mut floats: Vec<Vec<(i64, u64)>> = Vec::new();
    let mut histograms = Vec::new();
    let mut histogram_hints = Vec::new();
    let mut err = None;
    for _ in 0..metadata.len() {
        match op.next_series() {
            Ok(mut data) => {
                floats.push(data.floats.iter().map(|p| (p.t, p.f.to_bits())).collect());
                histograms.push(
                    data.histograms
                        .iter()
                        .map(|p| (p.t, p.h.clone()))
                        .collect::<Vec<_>>(),
                );
                histogram_hints.push(
                    data.histograms
                        .iter()
                        .map(|p| {
                            (
                                p.t,
                                p.h.as_ref()
                                    .map_or(CounterResetHint::UnknownCounterReset, |h| {
                                        h.counter_reset_hint
                                    }),
                            )
                        })
                        .collect::<Vec<_>>(),
                );
                put_fpoint_slice(&mut data.floats, &tracker);
                put_hpoint_slice(&mut data.histograms, &tracker);
            }
            Err(e) => {
                err = Some(e.to_string());
                break;
            }
        }
    }
    if err.is_none() {
        let eos = op.next_series().unwrap_err();
        assert!(eos.is_eos(), "expected EOS, got {eos:?}");
    }
    let _ = op.finished_reading();
    let (stats, _) = op.finalize().unwrap();
    let stats = format!("{:?}", stats.encode());
    op.close();
    let physical = query_stats.load_physical_samples_read();
    let peak = tracker.peak_estimated_memory_consumption_bytes();
    let current = tracker.current_estimated_memory_consumption_bytes();
    let mut metadata = metadata;
    put_series_metadata_slice(&mut metadata, &tracker);
    Run {
        floats,
        histograms,
        histogram_hints,
        stats,
        physical,
        peak,
        current,
        err,
    }
}

// ---- independent scalar reference ------------------------------------------

#[derive(Clone)]
enum Sample {
    Float(i64, f64),
    Histogram(i64, Arc<FloatHistogram>),
}

#[derive(Debug, PartialEq)]
struct RefRun {
    floats: Vec<Vec<(i64, u64)>>,
    histograms: Vec<Vec<(i64, Option<Arc<FloatHistogram>>)>>,
    hints: Vec<Vec<CounterResetHint>>,
    stats: String,
    physical: u64,
    err: Option<String>,
}

fn read_samples(series: &Arc<dyn StorageSeries>) -> Vec<Sample> {
    if let Some(mut lazy) = series.lazy_iterator() {
        let mut out = Vec::new();
        loop {
            match lazy.next() {
                ValueType::Float => {
                    let (t, f) = lazy.at();
                    out.push(Sample::Float(t, f));
                }
                ValueType::FloatHistogram => {
                    let (t, h) = lazy.at_float_histogram();
                    out.push(Sample::Histogram(t, h.unwrap_or_default()));
                }
                ValueType::None => break,
            }
        }
        out
    } else {
        series
            .samples()
            .iter()
            .map(|s| match s {
                StorageSample::Float(p) => Sample::Float(p.t, p.f),
                StorageSample::Histogram(p) => {
                    Sample::Histogram(p.t, p.h.clone().unwrap_or_default())
                }
            })
            .collect()
    }
}

/// Mirrors SeriesIterator::at_float_histogram's bucket-stripping and reset-hint inference.
fn strip_histogram_buckets(samples: Vec<Sample>) -> Vec<Sample> {
    let mut out = Vec::with_capacity(samples.len());
    let mut last: Option<FloatHistogram> = None;
    for sample in samples {
        match sample {
            Sample::Float(t, f) => out.push(Sample::Float(t, f)),
            Sample::Histogram(t, h) => {
                let mut stats = FloatHistogram {
                    counter_reset_hint: h.counter_reset_hint,
                    schema: h.schema,
                    count: h.count,
                    sum: h.sum,
                    ..FloatHistogram::default()
                };
                if h.sum.to_bits() != STALE_NAN_BITS {
                    stats.counter_reset_hint = if h.counter_reset_hint
                        != CounterResetHint::UnknownCounterReset
                    {
                        h.counter_reset_hint
                    } else {
                        match &last {
                            None => CounterResetHint::UnknownCounterReset,
                            Some(last) if h.detect_reset(last) => CounterResetHint::CounterReset,
                            Some(_) => CounterResetHint::NotCounterReset,
                        }
                    };
                    let mut last_full = (*h).clone();
                    last_full.counter_reset_hint = stats.counter_reset_hint;
                    last = Some(last_full);
                }
                out.push(Sample::Histogram(t, Arc::new(stats)));
            }
        }
    }
    out
}

/// Scalar replay of the upstream non-smoothed instant-selector semantics: for each step choose
/// the first sample at or after ts, falling back to the immediately preceding sample when the
/// next sample is past ts (where MemoizedSeriesIterator::PeekPrev lands).
fn reference(data: &[Arc<dyn StorageSeries>], cfg: &Config, with_subset: bool) -> RefRun {
    let tr = cfg.time_range();
    let mut floats = Vec::new();
    let mut histograms = Vec::new();
    let mut hints = Vec::new();
    let query_stats = SafeStats::new();
    let mut stats = OperatorEvaluationStats::new(tr, usize::from(with_subset), query_stats.clone());
    let mut err = None;

    'series: for series in data {
        let mut samples = read_samples(series);
        if cfg.skip_histogram_buckets {
            samples = strip_histogram_buckets(samples);
        }
        let matches_subsets = if with_subset {
            vec![series.labels().get("instance") == "1"]
        } else {
            Vec::new()
        };
        let mut series_floats = Vec::new();
        let mut series_histograms = Vec::new();
        let mut series_hints = Vec::new();
        let mut step_t = tr.start_t;
        while step_t <= tr.end_t {
            let ts = cfg.timestamp.unwrap_or(step_t) - cfg.offset;
            // Go constructs the memoized iterator with delta = lookback - 1. At lookback 0
            // it seeks to ts + 1, so neither an exact sample nor a previous sample is eligible.
            if cfg.lookback == 0 {
                step_t += tr.interval_milliseconds;
                continue;
            }
            let first_at_or_after = samples.iter().position(|sample| match sample {
                Sample::Float(t, _) | Sample::Histogram(t, _) => *t >= ts,
            });
            // (sample, is_exact): exact matches use the first sample at ts; otherwise the
            // immediately preceding sample is the lookback candidate.
            let chosen = match first_at_or_after {
                Some(idx) => match &samples[idx] {
                    Sample::Float(t, _) | Sample::Histogram(t, _) if *t == ts => {
                        Some((samples[idx].clone(), true))
                    }
                    _ if idx > 0 => Some((samples[idx - 1].clone(), false)),
                    _ => None,
                },
                None if !samples.is_empty() => Some((samples.last().unwrap().clone(), false)),
                None => None,
            };
            if first_at_or_after.is_none() {
                if let Some(lazy) = series.lazy_iterator() {
                    if let Some(e) = lazy.err() {
                        err = Some(e.to_string());
                        break 'series;
                    }
                }
            }
            let Some((sample, is_exact)) = chosen else {
                step_t += tr.interval_milliseconds;
                continue;
            };
            let (t, f, histogram) = match sample {
                Sample::Float(t, f) => (t, f, None),
                Sample::Histogram(t, h) => (t, 0.0, Some(h)),
            };
            if !is_exact && t <= ts.saturating_sub(cfg.lookback) {
                step_t += tr.interval_milliseconds;
                continue;
            }
            match &histogram {
                Some(h) if h.sum.to_bits() == STALE_NAN_BITS => {
                    step_t += tr.interval_milliseconds;
                    continue;
                }
                None if f.to_bits() == STALE_NAN_BITS => {
                    step_t += tr.interval_milliseconds;
                    continue;
                }
                _ => {}
            }

            if cfg.return_sample_timestamps {
                series_floats.push((step_t, (t as f64 / 1000.0).to_bits()));
                stats
                    .track_sample_for_instant_vector_selector(
                        step_t,
                        1,
                        &matches_subsets,
                        if with_subset { 7 } else { 3 },
                    )
                    .unwrap();
            } else if let Some(h) = &histogram {
                let sample_count =
                    mimir_streamingpromql::types::ring::equivalent_float_sample_count(Some(h));
                series_histograms.push((step_t, Some(Arc::clone(h))));
                series_hints.push(h.counter_reset_hint);
                stats
                    .track_sample_for_instant_vector_selector(
                        step_t,
                        sample_count,
                        &matches_subsets,
                        if with_subset { 7 } else { 3 },
                    )
                    .unwrap();
            } else {
                let value = if cfg.preserve_histograms {
                    t as f64 / 1000.0
                } else {
                    f
                };
                series_floats.push((step_t, value.to_bits()));
                stats
                    .track_sample_for_instant_vector_selector(
                        step_t,
                        1,
                        &matches_subsets,
                        if with_subset { 7 } else { 3 },
                    )
                    .unwrap();
            }
            step_t += tr.interval_milliseconds;
        }
        floats.push(series_floats);
        histograms.push(series_histograms);
        hints.push(series_hints);
    }
    stats.flush_query_stats();
    RefRun {
        floats,
        histograms,
        hints,
        stats: format!("{:?}", stats.encode()),
        physical: query_stats.load_physical_samples_read(),
        err,
    }
}

fn assert_matches_reference(data: &[Arc<dyn StorageSeries>], cfg: &Config, what: &str) {
    for with_subset in [false, true] {
        let fast = run(data, cfg, with_subset);
        let reference = reference(data, cfg, with_subset);
        assert_eq!(
            fast.err, reference.err,
            "{what} subset={with_subset}: error"
        );
        if reference.err.is_some() {
            continue;
        }
        assert_eq!(
            fast.floats, reference.floats,
            "{what} subset={with_subset}: floats"
        );
        assert_eq!(
            fast.histograms, reference.histograms,
            "{what} subset={with_subset}: histograms"
        );
        let fast_hints: Vec<Vec<CounterResetHint>> = fast
            .histogram_hints
            .into_iter()
            .map(|series| series.into_iter().map(|(_, hint)| hint).collect())
            .collect();
        assert_eq!(
            fast_hints, reference.hints,
            "{what} subset={with_subset}: histogram hints"
        );
        assert_eq!(
            fast.stats, reference.stats,
            "{what} subset={with_subset}: stats"
        );
        assert_eq!(
            fast.physical, reference.physical,
            "{what} subset={with_subset}: physical reads"
        );
    }
}

// ---- tests ------------------------------------------------------------------

#[derive(Clone, Copy)]
enum Shape {
    Dense,
    Sparse,
    Nan,
    Stale,
    Gauge,
}

fn gen_points(shape: Shape, n: usize, scrape_ms: i64, seed: u64) -> Vec<(i64, f64)> {
    let mut state = seed;
    let mut next = || {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        state >> 33
    };
    let mut t = 0;
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        t += match shape {
            Shape::Sparse => scrape_ms * (1 + (next() % 30) as i64),
            _ => scrape_ms,
        };
        let mut f = (next() % 1000) as f64 / 10.0;
        match shape {
            Shape::Nan if i % 11 == 5 => f = f64::NAN,
            Shape::Stale if i % 9 == 4 => f = f64::from_bits(STALE_NAN_BITS),
            Shape::Gauge => f = (next() % 2001) as f64 - 1000.0,
            _ => {}
        }
        out.push((t, f));
    }
    out
}

#[test]
fn streaming_matches_scalar_across_shapes_and_configs() {
    let configs = [
        Config::new(600_000, 3_600_000, 15_000),
        Config::new(600_000, 3_600_000, 60_000),
        Config {
            offset: 45_000,
            ..Config::new(600_000, 3_600_000, 30_000)
        },
        Config {
            lookback: 45_000,
            ..Config::new(600_000, 3_600_000, 15_000)
        },
        Config {
            return_sample_timestamps: true,
            ..Config::new(0, 600_000, 60_000)
        },
        Config {
            preserve_histograms: true,
            ..Config::new(0, 600_000, 60_000)
        },
        Config {
            timestamp: Some(1_800_000),
            ..Config::new(0, 600_000, 60_000)
        },
        Config {
            anchored: true,
            ..Config::new(0, 600_000, 60_000)
        },
        Config::new(1_800_000, 1_800_000, 1),
        Config {
            offset: 30_000,
            ..Config::new(1_800_000, 1_800_000, 1)
        },
        Config {
            return_sample_timestamps: true,
            ..Config::new(1_800_000, 1_800_000, 1)
        },
        Config::new(0, 600_000, 10_000),
        Config {
            lookback: 0,
            ..Config::new(600_000, 1_200_000, 60_000)
        },
    ];
    for shape in [
        Shape::Dense,
        Shape::Sparse,
        Shape::Nan,
        Shape::Stale,
        Shape::Gauge,
    ] {
        let data: Vec<Arc<dyn StorageSeries>> = vec![
            series("1", gen_points(shape, 400, 15_000, 1)),
            series("2", gen_points(shape, 300, 15_000, 2)),
            series("3", vec![]),
            series("4", gen_points(shape, 1, 15_000, 3)),
        ];
        for (i, cfg) in configs.iter().enumerate() {
            assert_matches_reference(&data, cfg, &format!("shape={} cfg#{i}", shape as usize));
        }
    }
}

#[test]
fn lookback_zero_emits_nothing_like_go() {
    let float_data: Vec<Arc<dyn StorageSeries>> = vec![series(
        "1",
        vec![(10_000, 1.0), (20_000, 2.0), (30_000, 3.0)],
    )];
    let cfg = Config {
        lookback: 0,
        ..Config::new(10_000, 50_000, 10_000)
    };
    let float_run = run(&float_data, &cfg, false);
    assert_eq!(float_run.err, None);
    assert!(
        float_run.floats[0].is_empty(),
        "floats={:?}",
        float_run.floats
    );
    assert!(float_run.histograms[0].is_empty());
    assert_matches_reference(&float_data, &cfg, "lookback zero floats");

    let histogram_data: Vec<Arc<dyn StorageSeries>> = vec![Arc::new(MemorySeries::new(
        Labels::from_pairs([("__name__", "metric"), ("instance", "1")]),
        vec![
            StorageSample::Float(FPoint::new(10_000, 1.0)),
            StorageSample::Histogram(HPoint::new(20_000, Some(histogram(2.0)))),
        ],
    ))];
    let cfg = Config {
        lookback: 0,
        ..Config::new(10_000, 30_000, 10_000)
    };
    let histogram_run = run(&histogram_data, &cfg, false);
    assert_eq!(histogram_run.err, None);
    assert!(
        histogram_run.floats[0].is_empty(),
        "floats={:?}",
        histogram_run.floats
    );
    assert!(
        histogram_run.histograms[0].is_empty(),
        "histograms={:?}",
        histogram_run.histograms
    );
    assert_matches_reference(&histogram_data, &cfg, "lookback zero histogram handoff");
}

#[test]
fn streaming_matches_scalar_at_lookback_and_stale_boundaries() {
    let boundary: Vec<Arc<dyn StorageSeries>> = vec![series(
        "1",
        vec![
            (0, 1.0),
            (1, 2.0),
            (59_999, 3.0),
            (60_000, 4.0),
            (120_000, 5.0),
        ],
    )];
    let cfg = Config {
        lookback: 60_000,
        ..Config::new(60_000, 180_000, 30_000)
    };
    assert_matches_reference(&boundary, &cfg, "lookback boundary");

    // A stale NaN at t <= ts must hide the earlier non-stale sample.
    let stale: Vec<Arc<dyn StorageSeries>> = vec![series(
        "1",
        vec![
            (10_000, 1.0),
            (20_000, f64::from_bits(STALE_NAN_BITS)),
            (100_000, 7.0),
            (110_000, f64::from_bits(STALE_NAN_BITS)),
        ],
    )];
    let cfg = Config {
        lookback: 300_000,
        ..Config::new(30_000, 120_000, 30_000)
    };
    assert_matches_reference(&stale, &cfg, "stale hides previous");

    // Regular NaNs must survive with their exact payload.
    let nan: Vec<Arc<dyn StorageSeries>> = vec![series(
        "1",
        vec![
            (10_000, f64::from_bits(0x7ff8_0000_0000_0042)),
            (20_000, -0.0),
            (30_000, f64::from_bits(0xfff8_0000_0000_0000)),
        ],
    )];
    let cfg = Config::new(10_000, 30_000, 10_000);
    assert_matches_reference(&nan, &cfg, "regular NaN");

    // Duplicate timestamps: the exact match takes the first sample, while later lookback
    // steps see the last duplicate.
    let dup: Vec<Arc<dyn StorageSeries>> = vec![series(
        "1",
        vec![(10_000, 1.0), (10_000, 2.0), (20_000, 3.0), (20_000, 4.0)],
    )];
    let cfg = Config {
        lookback: 15_000,
        ..Config::new(10_000, 40_000, 10_000)
    };
    let run = run(&dup, &cfg, false);
    assert_eq!(
        run.floats[0],
        vec![
            (10_000, 1.0f64.to_bits()),
            (20_000, 3.0f64.to_bits()),
            (30_000, 4.0f64.to_bits()),
        ]
    );
    assert_matches_reference(&dup, &cfg, "duplicate timestamps");
}

#[test]
fn streaming_hands_off_histograms_and_preserves_bucket_skip_hints() {
    let float_only = series("1", (0..20).map(|i| (i * 15_000, i as f64)).collect());
    let hist_only: Arc<dyn StorageSeries> = Arc::new(MemorySeries::from_histograms(
        Labels::from_pairs([("__name__", "metric"), ("instance", "2")]),
        (0..20)
            .map(|i| (i * 15_000, histogram(i as f64 + 0.5)))
            .collect(),
    ));
    let mixed: Arc<dyn StorageSeries> = Arc::new(MemorySeries::new(
        Labels::from_pairs([("__name__", "metric"), ("instance", "3")]),
        {
            let mut v: Vec<StorageSample> = (0..20)
                .map(|i| StorageSample::Float(FPoint::new(i * 15_000, i as f64)))
                .collect();
            v.push(StorageSample::Histogram(HPoint::new(
                300_000,
                Some(histogram(3.0)),
            )));
            v.push(StorageSample::Float(FPoint::new(315_000, 99.0)));
            v.push(StorageSample::Histogram(HPoint::new(
                330_000,
                Some(histogram(4.0)),
            )));
            v
        },
    ));
    let data: Vec<Arc<dyn StorageSeries>> = vec![float_only, hist_only, mixed];
    let cfg = Config {
        lookback: 120_000,
        ..Config::new(150_000, 450_000, 30_000)
    };
    assert_matches_reference(&data, &cfg, "histograms");

    // A histogram past the last step is never observed.
    let late_hist: Arc<dyn StorageSeries> = Arc::new(MemorySeries::new(
        Labels::from_pairs([("__name__", "metric"), ("instance", "4")]),
        vec![
            StorageSample::Float(FPoint::new(10_000, 1.0)),
            StorageSample::Histogram(HPoint::new(10_000_000, Some(histogram(1.0)))),
        ],
    ));
    let cfg = Config::new(10_000, 10_000, 1);
    assert_matches_reference(&[late_hist], &cfg, "histogram past last step");

    // Bucket-stripped handoff: hints must be inferred from the previous full histogram exactly
    // as SeriesIterator::at_float_histogram does for the scalar path.
    let hints = [
        CounterResetHint::UnknownCounterReset,
        CounterResetHint::CounterReset,
        CounterResetHint::NotCounterReset,
        CounterResetHint::GaugeType,
    ];
    let mut samples: Vec<StorageSample> = (0..12)
        .map(|i| StorageSample::Float(FPoint::new(i * 10_000, i as f64)))
        .collect();
    for (i, hint) in hints.iter().enumerate() {
        samples.push(StorageSample::Histogram(HPoint::new(
            120_000 + i as i64 * 10_000,
            Some(histogram_with_hint(10.0 + i as f64, *hint)),
        )));
    }
    let data: Vec<Arc<dyn StorageSeries>> = vec![Arc::new(MemorySeries {
        labels: Labels::from_pairs([("__name__", "metric"), ("instance", "5")]),
        samples,
    })];
    let cfg = Config {
        lookback: 30_000,
        skip_histogram_buckets: true,
        ..Config::new(100_000, 170_000, 10_000)
    };
    assert_matches_reference(&data, &cfg, "skip histogram buckets handoff");
}

/// A lazy iterator that serves a configurable number of float samples before a histogram.
struct LazyFloatThenHistogram {
    floats: Vec<FPoint>,
    histogram: HPoint,
    index: isize,
}

impl StorageSeriesIterator for LazyFloatThenHistogram {
    fn next(&mut self) -> ValueType {
        self.index += 1;
        if (self.index as usize) < self.floats.len() {
            ValueType::Float
        } else if self.index as usize == self.floats.len() {
            ValueType::FloatHistogram
        } else {
            ValueType::None
        }
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
        self.index = self
            .floats
            .partition_point(|p| p.t < timestamp)
            .min(self.floats.len()) as isize;
        self.current_type()
    }

    fn at_t(&self) -> i64 {
        if (self.index as usize) < self.floats.len() {
            self.floats[self.index as usize].t
        } else if self.index as usize == self.floats.len() {
            self.histogram.t
        } else {
            i64::MIN
        }
    }

    fn at(&self) -> (i64, f64) {
        let p = self.floats[self.index.max(0) as usize];
        (p.t, p.f)
    }

    fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
        (self.histogram.t, self.histogram.h.clone())
    }

    fn current_type(&self) -> ValueType {
        if self.index < 0 {
            ValueType::None
        } else if (self.index as usize) < self.floats.len() {
            ValueType::Float
        } else if self.index as usize == self.floats.len() {
            ValueType::FloatHistogram
        } else {
            ValueType::None
        }
    }
}

struct LazyFloatThenHistogramSeries {
    labels: Labels,
    floats: Vec<FPoint>,
    histogram: HPoint,
    /// One sample so MemoryStorage's time-range filter sees the series.
    presence: Vec<StorageSample>,
}

impl StorageSeries for LazyFloatThenHistogramSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn samples(&self) -> &[StorageSample] {
        &self.presence
    }

    fn lazy_iterator(&self) -> Option<Box<dyn StorageSeriesIterator>> {
        Some(Box::new(LazyFloatThenHistogram {
            floats: self.floats.clone(),
            histogram: HPoint::new(
                self.histogram.t,
                self.histogram.h.as_ref().map(|h| Arc::new((**h).clone())),
            ),
            index: -1,
        }))
    }
}

#[test]
fn lazy_stream_over_4096_floats_then_histogram_is_lossless() {
    let floats: Vec<FPoint> = (0..10_000)
        .map(|i| FPoint::new(i * 100, i as f64))
        .collect();
    let data: Vec<Arc<dyn StorageSeries>> = vec![Arc::new(LazyFloatThenHistogramSeries {
        labels: Labels::from_pairs([("__name__", "metric"), ("instance", "1")]),
        floats,
        histogram: HPoint::new(1_000_000, Some(histogram(42.0))),
        presence: vec![StorageSample::Float(FPoint::new(0, 0.0))],
    })];
    let cfg = Config {
        lookback: 50_000,
        ..Config::new(999_950, 1_000_050, 10)
    };
    let run = run(&data, &cfg, false);
    assert_eq!(run.err, None);
    // The final float and the histogram are both visible around the handoff.
    assert!(run.floats[0].contains(&(999_950, 9_999.0f64.to_bits())));
    assert!(!run.histograms[0].is_empty());
    assert_matches_reference(&data, &cfg, "lazy >4096 float handoff");

    // Bucket-stripped hints must also match across the lazy handoff.
    let cfg = Config {
        skip_histogram_buckets: true,
        ..cfg
    };
    assert_matches_reference(&data, &cfg, "lazy >4096 float handoff, skip buckets");
}

#[test]
fn streaming_path_declined_for_unsupported_selectors() {
    let pts = gen_points(Shape::Dense, 100, 15_000, 4);
    let timestamp_cfg = Config {
        timestamp: Some(60_000),
        ..Config::new(0, 60_000, 15_000)
    };
    assert_matches_reference(&[series("1", pts.clone())], &timestamp_cfg, "timestamp");

    // Smoothed selectors always use the unchanged general path; just verify they still run.
    let smoothed_cfg = Config {
        smoothed: true,
        ..Config::new(0, 60_000, 15_000)
    };
    let run = run(&[series("1", pts)], &smoothed_cfg, false);
    assert_eq!(run.err, None);
    assert!(!run.floats[0].is_empty());
}

// ---- sparse-step chunk skipping --------------------------------------------

/// An iterator that fails if sequential reads decode any sample in the skipped gap.
/// Sparse-step Go seeks jump over this region; the sequential batch path must not.
struct GapGuardIterator {
    points: Vec<FPoint>,
    index: isize,
    gap_start: i64,
    gap_end: i64,
}

impl StorageSeriesIterator for GapGuardIterator {
    fn next(&mut self) -> ValueType {
        self.index += 1;
        let Some(point) = self.points.get(self.index as usize) else {
            return ValueType::None;
        };
        assert!(
            !(self.gap_start..=self.gap_end).contains(&point.t),
            "decoded sparse-step gap sample at {}",
            point.t
        );
        ValueType::Float
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
        self.index = self
            .points
            .partition_point(|point| point.t < timestamp)
            .min(self.points.len()) as isize;
        self.current_type()
    }

    fn at_t(&self) -> i64 {
        self.points
            .get(self.index.max(0) as usize)
            .map_or(i64::MIN, |point| point.t)
    }

    fn at(&self) -> (i64, f64) {
        self.points
            .get(self.index.max(0) as usize)
            .map_or((i64::MIN, 0.0), |point| (point.t, point.f))
    }

    fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
        (self.at_t(), None)
    }

    fn current_type(&self) -> ValueType {
        if self.index >= 0 && (self.index as usize) < self.points.len() {
            ValueType::Float
        } else {
            ValueType::None
        }
    }
}

struct GapGuardSeries {
    labels: Labels,
    points: Vec<FPoint>,
    presence: Vec<StorageSample>,
    gap_start: i64,
    gap_end: i64,
}

impl StorageSeries for GapGuardSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn samples(&self) -> &[StorageSample] {
        &self.presence
    }

    fn lazy_iterator(&self) -> Option<Box<dyn StorageSeriesIterator>> {
        Some(Box::new(GapGuardIterator {
            points: self.points.clone(),
            index: -1,
            gap_start: self.gap_start,
            gap_end: self.gap_end,
        }))
    }
}

#[test]
fn sparse_steps_use_general_seek_and_skip_gap_samples() {
    const HOUR: i64 = 3_600_000;
    const LOOKBACK: i64 = 300_000;

    // Step 0's lookback window is (-LOOKBACK, 0]. Step 1's window is
    // (HOUR-LOOKBACK, HOUR]. The first seek starts at -LOOKBACK+1 and subsequent
    // seeks jump over (0, HOUR-LOOKBACK], where no returned sample can be used.
    let points = vec![
        FPoint::new(-LOOKBACK + 1, 1.0),
        FPoint::new(-60_000, 2.0),
        FPoint::new(1, 3.0),
        FPoint::new(60_000, 4.0),
        FPoint::new(HOUR - LOOKBACK, 5.0),
        FPoint::new(HOUR - LOOKBACK + 1, 6.0),
        FPoint::new(HOUR, 7.0),
        FPoint::new(HOUR + 1, 8.0),
    ];
    let labels = Labels::from_pairs([("__name__", "metric"), ("instance", "1")]);
    let guarded: Vec<Arc<dyn StorageSeries>> = vec![Arc::new(GapGuardSeries {
        labels: labels.clone(),
        points: points.clone(),
        presence: vec![StorageSample::Float(points[0])],
        // 1ms is the first sample after step 0 and must be read as the right-hand
        // boundary. Everything after it through the end of the gap must be skipped.
        gap_start: 2,
        gap_end: HOUR - LOOKBACK,
    })];
    let clean: Vec<Arc<dyn StorageSeries>> = vec![Arc::new(MemorySeries::new(
        labels,
        points.into_iter().map(StorageSample::Float).collect(),
    ))];
    let cfg = Config {
        lookback: LOOKBACK,
        ..Config::new(0, HOUR, HOUR)
    };

    // This run uses the production general path because interval > lookback. If the
    // batch path is selected instead, GapGuardIterator panics on its next() call.
    let got = run(&guarded, &cfg, false);
    assert_eq!(got.err, None);
    assert_eq!(
        got.floats[0],
        vec![(0, 2.0f64.to_bits()), (HOUR, 7.0f64.to_bits())]
    );

    let reference = reference(&clean, &cfg, false);
    assert_eq!(reference.err, None);
    assert_eq!(got.floats, reference.floats);
    assert_eq!(got.histograms, reference.histograms);
    assert_eq!(got.stats, reference.stats);
}

// ---- iterator errors ---------------------------------------------------------

struct FailingSeries {
    labels: Labels,
    points: Vec<FPoint>,
    fail_after: usize,
}

struct FailingIterator {
    points: Vec<FPoint>,
    index: isize,
    fail_after: usize,
    failed: bool,
}

impl StorageSeriesIterator for FailingIterator {
    fn next(&mut self) -> ValueType {
        if self.index >= 0 && self.index as usize >= self.fail_after {
            self.failed = true;
            return ValueType::None;
        }
        self.index += 1;
        match self.points.get(self.index as usize) {
            Some(_) => ValueType::Float,
            None => ValueType::None,
        }
    }

    fn seek(&mut self, timestamp: i64) -> ValueType {
        let mut low = (self.index + 1).max(0) as usize;
        let mut high = self.points.len();
        while low < high {
            let mid = low + (high - low) / 2;
            if self.points[mid].t < timestamp {
                low = mid + 1;
            } else {
                high = mid;
            }
        }
        self.index = low as isize;
        self.current_type()
    }

    fn at_t(&self) -> i64 {
        self.points
            .get(self.index.max(0) as usize)
            .map_or(i64::MIN, |p| p.t)
    }

    fn at(&self) -> (i64, f64) {
        self.points
            .get(self.index.max(0) as usize)
            .map_or((i64::MIN, 0.0), |p| (p.t, p.f))
    }

    fn at_float_histogram(&mut self) -> (i64, Option<Arc<FloatHistogram>>) {
        (self.at_t(), None)
    }

    fn current_type(&self) -> ValueType {
        if self.failed {
            ValueType::None
        } else if self.index >= 0 && (self.index as usize) < self.points.len() {
            ValueType::Float
        } else {
            ValueType::None
        }
    }

    fn err(&self) -> Option<Error> {
        self.failed.then(|| Error::from("injected iterator error"))
    }
}

impl StorageSeries for FailingSeries {
    fn labels(&self) -> &Labels {
        &self.labels
    }

    fn samples(&self) -> &[StorageSample] {
        &[]
    }

    fn lazy_iterator(&self) -> Option<Box<dyn StorageSeriesIterator>> {
        Some(Box::new(FailingIterator {
            points: self.points.clone(),
            index: -1,
            fail_after: self.fail_after,
            failed: false,
        }))
    }
}

fn failing_series(instance: &str, fail_after: usize) -> Arc<dyn StorageSeries> {
    Arc::new(FailingSeries {
        labels: Labels::from_pairs([("__name__", "metric"), ("instance", instance)]),
        points: (0..1_000)
            .map(|i| FPoint::new(i * 1_000, i as f64))
            .collect(),
        fail_after,
    })
}

#[test]
fn iterator_errors_match_scalar_timing() {
    // 600 is the last sample needed by the final step (t=600000); 601 injects the error
    // immediately after it, and 4000 injects it only after end_t was satisfied.
    for fail_after in [0, 1, 255, 256, 257, 600, 601, 4_000] {
        let data: Vec<Arc<dyn StorageSeries>> = vec![failing_series("1", fail_after)];
        let cfg = Config {
            lookback: 60_000,
            ..Config::new(0, 600_000, 60_000)
        };
        let fast = run(&data, &cfg, false);
        // With a 60s step the last step needs sample t=600000; an error injected later is
        // never observed by either path.
        let observed = fail_after < 600;
        assert_eq!(
            fast.err.as_deref(),
            observed.then_some("injected iterator error"),
            "fail_after={fail_after}"
        );
    }
}

// ---- memory accounting ------------------------------------------------------

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

#[test]
fn streaming_matches_scalar_randomized_configs() {
    for seed in 0..40u64 {
        let mut rng = Rng(seed.wrapping_add(1));
        let step = [1_000, 5_000, 15_000, 60_000][(rng.next() % 4) as usize];
        let start = (rng.next() % 20) as i64 * step;
        let steps = 1 + (rng.next() % 50) as i64;
        let end = start + (steps - 1) * step;
        let lookback = [0, 1_000, 5_000, 60_000, 300_000][(rng.next() % 5) as usize];
        let offset = if rng.next().is_multiple_of(3) {
            (rng.next() % 5) as i64 * step
        } else {
            0
        };
        let cfg = Config {
            start,
            end,
            step,
            lookback,
            offset,
            return_sample_timestamps: rng.next().is_multiple_of(7),
            preserve_histograms: rng.next().is_multiple_of(11),
            timestamp: if rng.next().is_multiple_of(13) {
                Some(start + (rng.next() % (steps as u64)) as i64 * step)
            } else {
                None
            },
            smoothed: false,
            anchored: false,
            skip_histogram_buckets: false,
        };
        let mut data: Vec<Arc<dyn StorageSeries>> = Vec::new();
        for s in 0..1 + (rng.next() % 4) {
            let mut points = Vec::new();
            let mut t = start - lookback - 10 * step;
            let mut value = 0.0f64;
            let count = (rng.next() % 120) as usize;
            for _ in 0..count {
                t += 1 + (rng.next() % (2 * step as u64 + 1)) as i64;
                value += (rng.next() % 100) as f64 - 50.0;
                let mut f = value;
                match rng.next() % 37 {
                    0 => f = f64::from_bits(STALE_NAN_BITS),
                    1 => f = f64::NAN,
                    2 => f = -0.0,
                    _ => {}
                }
                points.push((t, f));
                if rng.next().is_multiple_of(50) {
                    points.push((t, f + 1.0));
                }
            }
            data.push(series(&s.to_string(), points));
        }
        assert_matches_reference(&data, &cfg, &format!("random seed {seed}"));
    }
}
