// Differential memory-accounting test: streaming 256-entry float batch path vs the general
// MemoizedSeriesIterator path.
//
// Upstream: pkg/streamingpromql/operators/selectors/instant_vector_selector.go
// Upstream: pkg/streamingpromql/types/stats.go

use std::sync::Arc;

use crate::operators::selectors::{
    InstantVectorSelector, MemorySeries, MemoryStorage, Selector, StorageSample, StorageSeries,
    StorageSeriesIterator, ValueType,
};
use crate::types::{
    pool::{put_fpoint_slice, put_hpoint_slice, put_series_metadata_slice},
    FPoint, HPoint, InstantVectorOperator, Matcher, Operator, QueryTimeRange, SeriesOperator,
};
use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_tsdb::chunkenc::FloatHistogram;
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::MatchType;

fn series(instance: &str, points: Vec<(i64, f64)>) -> Arc<MemorySeries> {
    Arc::new(MemorySeries::from_floats(
        Labels::from_pairs([("__name__", "metric"), ("instance", instance)]),
        points,
    ))
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum ReleaseMode {
    FinishedReadingAndClose,
    Close,
    Drop,
}

struct MemoryRun {
    result: Result<Vec<(i64, u64)>, String>,
    peak: u64,
    current: u64,
}

/// general forces the scalar MemoizedSeriesIterator path.
fn memory_run(
    points: Vec<(i64, f64)>,
    limit: u64,
    release: ReleaseMode,
    general: bool,
) -> MemoryRun {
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
    op.set_force_scalar(general);
    let mut metadata = Vec::new();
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
    let current = match release {
        ReleaseMode::FinishedReadingAndClose => {
            op.finished_reading().unwrap();
            op.close();
            tracker.current_estimated_memory_consumption_bytes()
        }
        ReleaseMode::Close => {
            op.close();
            tracker.current_estimated_memory_consumption_bytes()
        }
        ReleaseMode::Drop => {
            drop(op);
            tracker.current_estimated_memory_consumption_bytes()
        }
    };
    MemoryRun {
        result,
        peak,
        current,
    }
}

#[test]
fn randomized_streaming_peak_and_current_match_general() {
    for seed in 0..40u64 {
        let mut state = seed.wrapping_add(1);
        let mut next = || {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            state >> 33
        };
        let points: Vec<(i64, f64)> = (0..4_000)
            .map(|i| (i * (100 + (next() % 200) as i64), next() as f64 / 10.0))
            .collect();
        let streaming = memory_run(
            points.clone(),
            0,
            ReleaseMode::FinishedReadingAndClose,
            false,
        );
        let general = memory_run(points, 0, ReleaseMode::FinishedReadingAndClose, true);
        assert!(
            streaming.result.is_ok(),
            "seed {seed}: {:?}",
            streaming.result.err()
        );
        assert!(
            general.result.is_ok(),
            "seed {seed}: {:?}",
            general.result.err()
        );
        assert_eq!(streaming.peak, general.peak, "seed {seed}: peak");
        assert_eq!(streaming.current, general.current, "seed {seed}: current");
    }
}

#[test]
fn streaming_has_identical_peak_and_final_tracked_memory_to_general() {
    let points: Vec<(i64, f64)> = (0..4_000).map(|i| (i * 150, i as f64)).collect();
    let streaming = memory_run(
        points.clone(),
        0,
        ReleaseMode::FinishedReadingAndClose,
        false,
    );
    let general = memory_run(
        points.clone(),
        0,
        ReleaseMode::FinishedReadingAndClose,
        true,
    );
    assert!(streaming.result.is_ok(), "{:?}", streaming.result.err());
    assert!(general.result.is_ok(), "{:?}", general.result.err());
    assert_eq!(streaming.peak, general.peak, "peak");
    assert_eq!(streaming.current, general.current, "current");

    // A tight limit the general path can satisfy must succeed under the streaming path too:
    // there is no O(samples) scratch allocation to charge.
    let tight_streaming = memory_run(
        points.clone(),
        8 * 1024,
        ReleaseMode::FinishedReadingAndClose,
        false,
    );
    let tight_general = memory_run(
        points.clone(),
        8 * 1024,
        ReleaseMode::FinishedReadingAndClose,
        true,
    );
    assert!(
        tight_streaming.result.is_ok(),
        "{:?}",
        tight_streaming.result.err()
    );
    assert!(
        tight_general.result.is_ok(),
        "{:?}",
        tight_general.result.err()
    );
    assert_eq!(tight_streaming.peak, tight_general.peak);
    assert_eq!(tight_streaming.current, tight_general.current);

    // Every release mode must end at exactly the same tracked memory as the general path.
    for release in [
        ReleaseMode::FinishedReadingAndClose,
        ReleaseMode::Close,
        ReleaseMode::Drop,
    ] {
        let streaming = memory_run(points.clone(), 0, release, false);
        let general = memory_run(points.clone(), 0, release, true);
        assert!(
            streaming.result.is_ok(),
            "{release:?}: {:?}",
            streaming.result.err()
        );
        assert!(
            general.result.is_ok(),
            "{release:?}: {:?}",
            general.result.err()
        );
        assert_eq!(streaming.peak, general.peak, "{release:?} peak");
        assert_eq!(streaming.current, general.current, "{release:?} current");
    }

    // A limit that also breaks the general path still surfaces the same error.
    let limited = memory_run(points, 200, ReleaseMode::FinishedReadingAndClose, false);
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

struct LazyFloatHistogramSeries {
    labels: Labels,
    floats: Vec<FPoint>,
    histogram: HPoint,
    presence: Vec<StorageSample>,
}

impl StorageSeries for LazyFloatHistogramSeries {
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

fn memory_run_series(
    series: Arc<dyn StorageSeries>,
    limit: u64,
    release: ReleaseMode,
    general: bool,
) -> MemoryRun {
    let storage = Arc::new(MemoryStorage::new(vec![series]).with_time_range_filtering());
    let tracker = Arc::new(MemoryConsumptionTracker::new(limit, None));
    let mut selector = Selector::new(
        storage,
        QueryTimeRange::new_range(999_950, 1_000_050, 10),
        vec![Matcher::new(MatchType::Equal, "__name__", "metric")],
        Arc::clone(&tracker),
    );
    selector.lookback_delta_ms = 50_000;
    let mut op = InstantVectorSelector::new(selector, Arc::clone(&tracker), false, false, 0);
    op.set_force_scalar(general);
    let mut metadata = Vec::new();
    let result = (|| {
        op.prepare(&Default::default(), Arc::clone(&tracker))
            .map_err(|e| e.to_string())?;
        metadata = op
            .series_metadata(&Vec::new(), Arc::clone(&tracker))
            .map_err(|e| e.to_string())?;
        let data = op.next_series().map_err(|e| e.to_string())?;
        let mut out = data
            .floats
            .iter()
            .map(|p| (p.t, p.f.to_bits()))
            .collect::<Vec<_>>();
        out.extend(
            data.histograms
                .iter()
                .map(|p| (p.t, p.h.as_ref().map_or(0, |h| h.sum.to_bits()))),
        );
        let mut floats = data.floats;
        let mut histograms = data.histograms;
        put_fpoint_slice(&mut floats, &tracker);
        put_hpoint_slice(&mut histograms, &tracker);
        Ok(out)
    })();
    put_series_metadata_slice(&mut metadata, &tracker);
    let peak = tracker.peak_estimated_memory_consumption_bytes();
    let current = match release {
        ReleaseMode::FinishedReadingAndClose => {
            op.finished_reading().unwrap();
            op.close();
            tracker.current_estimated_memory_consumption_bytes()
        }
        ReleaseMode::Close => {
            op.close();
            tracker.current_estimated_memory_consumption_bytes()
        }
        ReleaseMode::Drop => {
            drop(op);
            tracker.current_estimated_memory_consumption_bytes()
        }
    };
    MemoryRun {
        result,
        peak,
        current,
    }
}

#[test]
fn lazy_over_4096_floats_then_histogram_has_identical_memory() {
    let make = || {
        Arc::new(LazyFloatHistogramSeries {
            labels: Labels::from_pairs([("__name__", "metric"), ("instance", "1")]),
            floats: (0..10_000)
                .map(|i| FPoint::new(i * 100, i as f64))
                .collect(),
            histogram: HPoint::new(
                1_000_000,
                Some(Arc::new(FloatHistogram {
                    schema: 0,
                    count: 1.0,
                    sum: 42.0,
                    positive_spans: vec![mimir_tsdb::chunkenc::HistogramSpan {
                        offset: 0,
                        length: 1,
                    }],
                    positive_buckets: vec![1.0],
                    ..FloatHistogram::default()
                })),
            ),
            presence: vec![StorageSample::Float(FPoint::new(999_950, 0.0))],
        }) as Arc<dyn StorageSeries>
    };
    for limit in [0, 8 * 1024] {
        let streaming =
            memory_run_series(make(), limit, ReleaseMode::FinishedReadingAndClose, false);
        let general = memory_run_series(make(), limit, ReleaseMode::FinishedReadingAndClose, true);
        assert!(
            streaming.result.is_ok(),
            "limit={limit}: {:?}",
            streaming.result.err()
        );
        assert!(
            general.result.is_ok(),
            "limit={limit}: {:?}",
            general.result.err()
        );
        assert_eq!(streaming.result, general.result, "limit={limit}: output");
        assert_eq!(streaming.peak, general.peak, "limit={limit}: peak");
        assert_eq!(streaming.current, general.current, "limit={limit}: current");
    }
}
