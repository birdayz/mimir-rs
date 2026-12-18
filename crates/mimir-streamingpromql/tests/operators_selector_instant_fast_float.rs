// Differential tests: InstantVectorSelector's bulk-float fast path vs the general
// MemoizedSeriesIterator path (values bit-for-bit, evaluation stats and physical reads exact).
//
// Upstream: pkg/streamingpromql/operators/selectors/instant_vector_selector.go
// Upstream: pkg/streamingpromql/operators/selectors/instant_vector_selector_test.go
// Upstream: pkg/streamingpromql/operators/selectors/selector.go
// Upstream: pkg/streamingpromql/types/stats.go

use std::sync::Arc;

use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_proto::statspb::SafeStats;
use mimir_streamingpromql::operators::selectors::{
    InstantVectorSelector, MemorySeries, MemoryStorage, Selector, StorageSample, StorageSeries,
    StorageSeriesIterator, Subset, ValueType,
};
use mimir_streamingpromql::types::{
    pool::{put_fpoint_slice, put_hpoint_slice, put_series_metadata_slice},
    Error, FPoint, HPoint, InstantVectorOperator, Matcher, Operator, QueryTimeRange,
    SeriesOperator,
};
use mimir_tsdb::chunkenc::{FloatHistogram, STALE_NAN_BITS};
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
        }
    }
}

#[derive(Debug, PartialEq)]
struct Run {
    floats: Vec<Vec<(i64, u64)>>,
    histograms: String,
    stats: String,
    physical: u64,
    used_fast_path: bool,
    err: Option<String>,
}

fn run(data: &[Arc<dyn StorageSeries>], cfg: &Config, with_subset: bool, fast: bool) -> Run {
    let storage = Arc::new(MemoryStorage::new(data.to_vec()).with_time_range_filtering());
    let time_range = if cfg.start == cfg.end {
        QueryTimeRange::new_instant(cfg.start)
    } else {
        QueryTimeRange::new_range(cfg.start, cfg.end, cfg.step)
    };
    let tracker = tracker();
    let mut selector = Selector::new(
        storage,
        time_range,
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
        Arc::clone(&tracker),
    );
    selector.lookback_delta_ms = cfg.lookback;
    selector.offset_ms = cfg.offset;
    selector.timestamp = cfg.timestamp;
    selector.smoothed = cfg.smoothed;
    selector.anchored = cfg.anchored;
    let query_stats = SafeStats::new();
    selector.query_stats = Some(query_stats.clone());
    if with_subset {
        selector.subsets.push(Subset::new(
            vec![LabelMatcher::new(MatchType::Equal, "instance", "1").unwrap()],
            vec![
                Matcher::new(MatchType::Equal, "__name__", "metric"),
                Matcher::new(MatchType::Equal, "instance", "1"),
            ],
        ));
    }
    let mut op = InstantVectorSelector::new(
        selector,
        Arc::clone(&tracker),
        cfg.return_sample_timestamps,
        cfg.preserve_histograms,
        if with_subset { 7 } else { 3 },
    );
    op.fast_path_enabled = fast;
    op.prepare(&Default::default(), Arc::clone(&tracker))
        .unwrap();
    let metadata = op
        .series_metadata(&Vec::new(), Arc::clone(&tracker))
        .unwrap();
    let mut floats: Vec<Vec<(i64, u64)>> = Vec::new();
    let mut histograms = String::new();
    let mut err = None;
    for _ in 0..metadata.len() {
        match op.next_series() {
            Ok(data) => {
                floats.push(data.floats.iter().map(|p| (p.t, p.f.to_bits())).collect());
                histograms.push_str(&format!("{:?}", data.histograms));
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
    let used_fast_path = op.fast_path_used;
    let _ = op.finished_reading();
    let (stats, _) = op.finalize().unwrap();
    let stats = format!("{:?}", stats.encode());
    op.close();
    let physical = query_stats.load_physical_samples_read();
    let mut metadata = metadata;
    put_series_metadata_slice(&mut metadata, &tracker);
    Run {
        floats,
        histograms,
        stats,
        physical,
        used_fast_path,
        err,
    }
}

macro_rules! dyn_series {
    ($($s:expr),* $(,)?) => {{
        let v: Vec<Arc<dyn StorageSeries>> = vec![$($s as Arc<dyn StorageSeries>),*];
        v
    }};
}

fn compare(data: &[Arc<dyn StorageSeries>], cfg: &Config, what: &str) {
    for with_subset in [false, true] {
        let slow = run(data, cfg, with_subset, false);
        let fast = run(data, cfg, with_subset, true);
        assert_eq!(slow.err, fast.err, "{what} subset={with_subset} err");
        assert_eq!(
            slow.floats, fast.floats,
            "{what} subset={with_subset} floats"
        );
        assert_eq!(
            slow.histograms, fast.histograms,
            "{what} subset={with_subset} histograms"
        );
        assert_eq!(slow.stats, fast.stats, "{what} subset={with_subset} stats");
        assert_eq!(
            slow.physical, fast.physical,
            "{what} subset={with_subset} physical"
        );
        assert!(!slow.used_fast_path);
    }
}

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
fn fast_matches_general_across_shapes_and_configs() {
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
            smoothed: true,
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
            compare(&data, cfg, &format!("shape={} cfg#{i}", shape as usize));
        }
    }
}

#[test]
fn fast_matches_general_at_lookback_and_stale_boundaries() {
    // step 60s, lookback 5m: t == ts-lookback is excluded, t == ts-lookback+1 included.
    let boundary = dyn_series![series(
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
    compare(&boundary, &cfg, "lookback boundary");

    // A stale NaN at t <= ts must hide the earlier non-stale sample.
    let stale = dyn_series![series(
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
    compare(&stale, &cfg, "stale hides previous");

    // Regular NaNs must survive with their exact payload.
    let nan = dyn_series![series(
        "1",
        vec![
            (10_000, f64::from_bits(0x7ff8_0000_0000_0042)),
            (20_000, -0.0),
            (30_000, f64::from_bits(0xfff8_0000_0000_0000)),
        ],
    )];
    let cfg = Config::new(10_000, 30_000, 10_000);
    compare(&nan, &cfg, "regular NaN");

    // Duplicate timestamps: last value at a timestamp wins in both paths.
    let dup = dyn_series![series(
        "1",
        vec![(10_000, 1.0), (10_000, 2.0), (20_000, 3.0), (20_000, 4.0)],
    )];
    let cfg = Config::new(10_000, 20_000, 10_000);
    compare(&dup, &cfg, "duplicate timestamps");
}

#[test]
fn fast_falls_back_for_histograms_without_losing_samples() {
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
    compare(&data, &cfg, "histograms");

    // A histogram beyond the last step must not force a fallback.
    let late_hist: Arc<dyn StorageSeries> = Arc::new(MemorySeries::new(
        Labels::from_pairs([("__name__", "metric"), ("instance", "4")]),
        vec![
            StorageSample::Float(FPoint::new(10_000, 1.0)),
            StorageSample::Histogram(HPoint::new(10_000_000, Some(histogram(1.0)))),
        ],
    ));
    let cfg = Config::new(10_000, 10_000, 1);
    compare(&[late_hist], &cfg, "histogram past last step");
    let fast = run(
        &[Arc::new(MemorySeries::new(
            Labels::from_pairs([("__name__", "metric"), ("instance", "5")]),
            vec![
                StorageSample::Float(FPoint::new(10_000, 1.0)),
                StorageSample::Histogram(HPoint::new(10_000_000, Some(histogram(1.0)))),
            ],
        ))],
        &cfg,
        false,
        true,
    );
    assert!(fast.used_fast_path);
}

#[test]
fn fast_falls_back_over_4096_points_without_losing_samples() {
    let points: Vec<(i64, f64)> = (0..9_000).map(|i| (i * 1_000, i as f64)).collect();
    let data: Vec<Arc<dyn StorageSeries>> = vec![series("1", points)];
    let cfg = Config {
        lookback: 5_000_000,
        ..Config::new(3_000_000, 9_000_000, 60_000)
    };
    compare(&data, &cfg, ">4096 fallback");

    // A histogram after a >4096 prefix exercises replay + live-iterator handoff.
    let mut samples: Vec<StorageSample> = (0..5_000)
        .map(|i| StorageSample::Float(FPoint::new(i * 1_000, i as f64)))
        .collect();
    samples.push(StorageSample::Histogram(HPoint::new(
        5_000_000,
        Some(histogram(2.0)),
    )));
    samples.push(StorageSample::Float(FPoint::new(5_001_000, 7.0)));
    let mixed: Arc<dyn StorageSeries> = Arc::new(MemorySeries::new(
        Labels::from_pairs([("__name__", "metric"), ("instance", "2")]),
        samples,
    ));
    let cfg = Config {
        lookback: 600_000,
        ..Config::new(4_900_000, 5_100_000, 10_000)
    };
    compare(&[mixed], &cfg, ">4096 + histogram fallback");
}

#[test]
fn fast_path_declined_for_unsupported_selectors() {
    let pts = gen_points(Shape::Dense, 100, 15_000, 4);
    for (name, cfg) in [
        (
            "timestamp",
            Config {
                timestamp: Some(60_000),
                ..Config::new(0, 60_000, 15_000)
            },
        ),
        (
            "smoothed",
            Config {
                smoothed: true,
                ..Config::new(0, 60_000, 15_000)
            },
        ),
    ] {
        let fast = run(&[series("1", pts.clone())], &cfg, false, true);
        assert!(!fast.used_fast_path, "{name} should use general path");
        compare(&[series("1", pts.clone())], &cfg, name);
    }
    let eligible = run(
        &[series("1", pts.clone())],
        &Config::new(0, 60_000, 15_000),
        false,
        true,
    );
    assert!(eligible.used_fast_path);
}

// ---- iterator error propagation ---------------------------------------------

struct FailingSeries {
    labels: Labels,
    points: Vec<FPoint>,
    samples: Vec<StorageSample>,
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
        if self.index >= 0 && (self.index as usize) < self.points.len() {
            let current = self.current_type();
            if current != ValueType::None && self.points[self.index as usize].t >= timestamp {
                return current;
            }
        }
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
        &self.samples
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
        samples: vec![StorageSample::Float(FPoint::new(0, 0.0))],
        fail_after,
    })
}

#[test]
fn fast_propagates_iterator_errors_like_general_path() {
    for fail_after in [0, 1, 255, 256, 257, 4_000] {
        let data: Vec<Arc<dyn StorageSeries>> = vec![failing_series("1", fail_after)];
        let cfg = Config {
            lookback: 60_000,
            ..Config::new(0, 600_000, 60_000)
        };
        compare(&data, &cfg, &format!("fail_after={fail_after}"));
        let fast = run(&data, &cfg, false, true);
        // With a 60s step and 1000 samples the last step needs sample t=600000; an error
        // injected later is never observed by either path.
        let observed = fail_after <= 600;
        assert_eq!(
            fast.err.as_deref(),
            observed.then_some("injected iterator error"),
            "fail_after={fail_after}"
        );
    }
}

// ---- memory accounting ------------------------------------------------------

#[derive(Clone, Copy, PartialEq)]
enum ReleaseMode {
    FinishedReadingAndClose,
    Close,
    Drop,
}

struct MemoryRun {
    tracker: Arc<MemoryConsumptionTracker>,
    result: Result<Vec<(i64, u64)>, String>,
    peak: u64,
}

fn memory_run(points: Vec<(i64, f64)>, limit: u64, release: ReleaseMode, fast: bool) -> MemoryRun {
    let storage =
        Arc::new(MemoryStorage::new(vec![series("1", points)]).with_time_range_filtering());
    let tracker = Arc::new(MemoryConsumptionTracker::new(limit, None));
    let mut selector = Selector::new(
        storage,
        QueryTimeRange::new_range(0, 600_000, 60_000),
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
        Arc::clone(&tracker),
    );
    selector.lookback_delta_ms = 300_000;
    let mut op = InstantVectorSelector::new(selector, Arc::clone(&tracker), false, false, 0);
    let mut metadata = Vec::new();
    op.fast_path_enabled = fast;
    let result = (|| {
        op.prepare(&Default::default(), Arc::clone(&tracker))
            .map_err(|e| e.to_string())?;
        metadata = op
            .series_metadata(&Vec::new(), Arc::clone(&tracker))
            .map_err(|e| e.to_string())?;
        let data = op.next_series().map_err(|e| e.to_string())?;
        let out = data.floats.iter().map(|p| (p.t, p.f.to_bits())).collect();
        let mut floats = data.floats;
        let mut histograms = data.histograms;
        put_fpoint_slice(&mut floats, &tracker);
        put_hpoint_slice(&mut histograms, &tracker);
        Ok(out)
    })();
    put_series_metadata_slice(&mut metadata, &tracker);
    let peak = tracker.peak_estimated_memory_consumption_bytes();
    match release {
        ReleaseMode::FinishedReadingAndClose => {
            let _ = op.finished_reading();
            op.close();
        }
        ReleaseMode::Close => op.close(),
        ReleaseMode::Drop => drop(op),
    }
    MemoryRun {
        tracker,
        result,
        peak,
    }
}

#[test]
fn fast_scratch_is_tracked_and_released() {
    let points: Vec<(i64, f64)> = (0..4_000).map(|i| (i * 150, i as f64)).collect();
    let fast_run = memory_run(
        points.clone(),
        0,
        ReleaseMode::FinishedReadingAndClose,
        true,
    );
    assert!(fast_run.result.is_ok(), "{:?}", fast_run.result.err());
    assert!(
        fast_run.peak >= 4_000 * 16,
        "scratch not accounted: peak {}",
        fast_run.peak
    );
    let general_run = memory_run(
        (0..4_000).map(|i| (i * 150, i as f64)).collect(),
        0,
        ReleaseMode::FinishedReadingAndClose,
        false,
    );
    assert_eq!(
        fast_run
            .tracker
            .current_estimated_memory_consumption_bytes(),
        general_run
            .tracker
            .current_estimated_memory_consumption_bytes(),
        "fast path must release exactly what the general path releases"
    );

    let fast_run = memory_run(
        points.clone(),
        1024,
        ReleaseMode::FinishedReadingAndClose,
        true,
    );
    let general_run = memory_run(
        points.clone(),
        1024,
        ReleaseMode::FinishedReadingAndClose,
        false,
    );
    assert_eq!(
        fast_run
            .tracker
            .current_estimated_memory_consumption_bytes(),
        general_run
            .tracker
            .current_estimated_memory_consumption_bytes(),
        "fast path must release exactly what the general path releases"
    );

    // Drop must release scratch even without close/finished_reading.
    let close_run = memory_run(points.clone(), 0, ReleaseMode::Close, true);
    assert!(close_run.result.is_ok());
    assert_eq!(
        close_run
            .tracker
            .current_estimated_memory_consumption_bytes(),
        0
    );

    let drop_run = memory_run(points.clone(), 0, ReleaseMode::Drop, true);
    assert!(drop_run.result.is_ok());
    let general_drop = memory_run(points, 0, ReleaseMode::Drop, false);
    assert_eq!(
        drop_run
            .tracker
            .current_estimated_memory_consumption_bytes(),
        general_drop
            .tracker
            .current_estimated_memory_consumption_bytes(),
        "fast path must release exactly what the general path releases on Drop"
    );
}

#[test]
fn fast_scratch_counts_against_memory_limit() {
    let points: Vec<(i64, f64)> = (0..4_000).map(|i| (i * 150, i as f64)).collect();
    let unlimited = memory_run(
        points.clone(),
        0,
        ReleaseMode::FinishedReadingAndClose,
        true,
    );
    assert!(unlimited.result.is_ok());
    // A limit that the general path can satisfy must not fail because the optional bulk
    // scratch does not fit: the fast path falls back instead.
    let scratch_limited = memory_run(
        points.clone(),
        8 * 1024,
        ReleaseMode::FinishedReadingAndClose,
        true,
    );
    assert!(
        scratch_limited.result.is_ok(),
        "{:?}",
        scratch_limited.result.err()
    );

    // A limit that also breaks the general path still surfaces the same error.
    let limited = memory_run(points, 200, ReleaseMode::FinishedReadingAndClose, true);
    let err = limited.result.unwrap_err();
    assert!(
        err.contains("exceeded the maximum allowed estimated amount of memory"),
        "{err}"
    );
    assert_eq!(
        MemoryConsumptionSource::FPointSlices as usize,
        2,
        "sanity: FPointSlices source index"
    );
}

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
fn fast_matches_general_randomized_shapes() {
    for seed in 0..40u64 {
        let mut rng = Rng(seed.wrapping_add(1));
        let step = [1_000, 5_000, 15_000, 60_000][(rng.next() % 4) as usize];
        let start = (rng.next() % 20) as i64 * step;
        let steps = 1 + (rng.next() % 50) as i64;
        let end = start + (steps - 1) * step;
        let lookback = [1_000, 5_000, 60_000, 300_000][(rng.next() % 4) as usize];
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
        // The comparison is the contract; whether the fast path was taken depends on
        // the generated @ modifier and memory headroom.
        compare(&data, &cfg, &format!("random seed {seed}"));
    }
}
