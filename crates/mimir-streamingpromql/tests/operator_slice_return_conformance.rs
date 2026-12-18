// Upstream: pkg/streamingpromql/operators/scalars/instant_vector_to_scalar.go
// Upstream: pkg/streamingpromql/operators/functions/min_of_max_of.go
// Upstream: pkg/streamingpromql/operators/aggregations/count_values.go
// Upstream: pkg/streamingpromql/operators/functions/info.go
// Upstream: pkg/streamingpromql/operators/functions/absent.go
// Upstream: pkg/streamingpromql/operators/functions/absent_over_time.go
// Upstream: pkg/streamingpromql/operators/aggregations/topkbottomk/instant_query.go
// Upstream: pkg/streamingpromql/operators/aggregations/topkbottomk/range_query.go
// Upstream: pkg/streamingpromql/operators/functions/histogram_function.go

use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::{MemoryConsumptionSource, MemoryConsumptionTracker};
use mimir_streamingpromql::operators::aggregations::count_values::CountValues;
use mimir_streamingpromql::operators::aggregations::topkbottomk::topk_bottomk;
use mimir_streamingpromql::operators::functions::absent::Absent;
use mimir_streamingpromql::operators::functions::absent_over_time::AbsentOverTime;
use mimir_streamingpromql::operators::functions::histogram_function::{
    HistogramFunction, HistogramQuantilesFunction,
};
use mimir_streamingpromql::operators::functions::info::{DataLabelSelector, InfoFunction};
use mimir_streamingpromql::operators::functions::min_of_max_of::new_min_of;
use mimir_streamingpromql::operators::scalars::instant_vector_to_scalar::InstantVectorToScalar;
use mimir_streamingpromql::operators::selectors::{
    InstantVectorSelector, Selector, Storage, StorageQuerier,
};
use mimir_streamingpromql::types::pool::{
    get_fpoint_slice, get_series_metadata_slice, put_fpoint_slice, put_series_metadata_slice,
    LabelsMemoryAccounting,
};
use mimir_streamingpromql::types::{
    Annotations, Error, FPoint, InstantVectorOperator, InstantVectorSeriesData, Matcher, Operator,
    OperatorEvaluationStats, PrepareParams, QueryTimeRange, RangeVectorOperator, ScalarData,
    ScalarOperator, SeriesMetadata, SeriesOperator, StringOperator,
};
use mimir_tsdb::labels::Labels;

fn stats() -> (OperatorEvaluationStats, Annotations) {
    (
        OperatorEvaluationStats::new(
            QueryTimeRange::new_instant(0),
            0,
            mimir_proto::statspb::SafeStats::new(),
        ),
        Annotations::new(),
    )
}

fn source(tracker: &MemoryConsumptionTracker, source: MemoryConsumptionSource) -> u64 {
    tracker.current_estimated_memory_consumption_bytes_by_source(source)
}

fn tracked_metadata(
    labels: &[Labels],
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<SeriesMetadata>, Error> {
    let mut metadata = get_series_metadata_slice(labels.len(), tracker)?;
    for labels in labels {
        tracker.increase_memory_consumption_for_labels_compat(labels)?;
        metadata.push(SeriesMetadata {
            labels: labels.clone(),
            drop_name: false,
        });
    }
    Ok(metadata)
}

struct FakeInstant {
    labels: Vec<Labels>,
    data: Vec<InstantVectorSeriesData>,
    fail_next_series: bool,
    next_series_index: usize,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl FakeInstant {
    fn new(labels: Vec<Labels>, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            labels,
            data: Vec::new(),
            fail_next_series: false,
            next_series_index: 0,
            tracker,
        }
    }

    fn failing_next_series(labels: Vec<Labels>, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            fail_next_series: true,
            ..Self::new(labels, tracker)
        }
    }
}

impl Operator for FakeInstant {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }

    fn close(&mut self) {}

    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok(stats())
    }
}

impl SeriesOperator for FakeInstant {
    fn series_metadata(
        &mut self,
        _: &[Matcher],
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        tracked_metadata(&self.labels, &self.tracker)
    }
}

impl InstantVectorOperator for FakeInstant {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.fail_next_series {
            return Err("injected next_series error".into());
        }
        let data = self
            .data
            .get_mut(self.next_series_index)
            .map(std::mem::take)
            .unwrap_or_default();
        self.next_series_index += 1;
        Ok(data)
    }
}

struct FakeRange {
    labels: Vec<Labels>,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl Operator for FakeRange {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }

    fn close(&mut self) {}

    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok(stats())
    }
}

impl SeriesOperator for FakeRange {
    fn series_metadata(
        &mut self,
        _: &[Matcher],
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        tracked_metadata(&self.labels, &self.tracker)
    }
}

impl RangeVectorOperator for FakeRange {
    fn next_series(&mut self) -> Result<(), Error> {
        Err("injected range next_series error".into())
    }

    fn next_step_samples(
        &mut self,
    ) -> Result<mimir_streamingpromql::types::RangeVectorStepData, Error> {
        Err("injected range next_step_samples error".into())
    }
}

struct TrackedScalar {
    samples: Vec<FPoint>,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl Operator for TrackedScalar {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }

    fn close(&mut self) {}

    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok(stats())
    }
}

impl ScalarOperator for TrackedScalar {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        let mut samples = get_fpoint_slice(self.samples.len(), &self.tracker)?;
        samples.extend_from_slice(&self.samples);
        Ok(ScalarData { samples })
    }
}

struct FailingScalar;

impl Operator for FailingScalar {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }

    fn close(&mut self) {}

    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok(stats())
    }
}

impl ScalarOperator for FailingScalar {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        Err("injected scalar error".into())
    }
}

struct EmptyScalar;

impl Operator for EmptyScalar {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }

    fn close(&mut self) {}

    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok(stats())
    }
}

impl ScalarOperator for EmptyScalar {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        Ok(ScalarData::default())
    }
}

struct LabelName(&'static str);

impl Operator for LabelName {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }

    fn close(&mut self) {}

    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok(stats())
    }
}

impl StringOperator for LabelName {
    fn get_value(&self) -> String {
        self.0.to_string()
    }
}

struct FailingStorage;

impl Storage for FailingStorage {
    fn querier(&self, _: i64, _: i64) -> Result<Box<dyn StorageQuerier>, Error> {
        Err("injected storage error".into())
    }
}

#[test]
fn instant_vector_to_scalar_returns_bool_and_metadata_slices_on_success() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut inner = FakeInstant::new(vec![Labels::empty()], Arc::clone(&tracker));
    let mut floats = get_fpoint_slice(1, &tracker).unwrap();
    floats.push(FPoint::new(0, 7.0));
    inner.data.push(InstantVectorSeriesData {
        floats,
        histograms: Vec::new(),
    });
    let mut op = InstantVectorToScalar::new(
        Box::new(inner),
        QueryTimeRange::new_instant(0),
        Arc::clone(&tracker),
        PositionRange::default(),
    );

    let mut output = op.get_values().unwrap();
    assert_eq!(output.samples[0].f, 7.0);
    assert_eq!(source(&tracker, MemoryConsumptionSource::BoolSlices), 0);
    assert_eq!(
        source(&tracker, MemoryConsumptionSource::SeriesMetadataSlices),
        0
    );
    assert_eq!(source(&tracker, MemoryConsumptionSource::FPointSlices), 16);

    put_fpoint_slice(&mut output.samples, &tracker);
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

#[test]
fn scalar_min_max_returns_first_samples_when_second_scalar_fails() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut op = new_min_of(
        Box::new(TrackedScalar {
            samples: vec![FPoint::new(0, 1.0)],
            tracker: Arc::clone(&tracker),
        }),
        Box::new(FailingScalar),
        QueryTimeRange::new_instant(0),
        Arc::clone(&tracker),
        PositionRange::default(),
    );

    assert!(op.get_values().is_err());
    assert_eq!(source(&tracker, MemoryConsumptionSource::FPointSlices), 0);
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

#[test]
fn count_values_returns_inner_metadata_on_next_series_error() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut op = CountValues::new(
        Box::new(FakeInstant::failing_next_series(
            vec![Labels::empty()],
            Arc::clone(&tracker),
        )),
        Box::new(LabelName("value")),
        QueryTimeRange::new_instant(0),
        Vec::new(),
        false,
        Arc::clone(&tracker),
        PositionRange::default(),
    );

    assert!(op.series_metadata(&[], Arc::clone(&tracker)).is_err());
    assert_eq!(
        source(&tracker, MemoryConsumptionSource::SeriesMetadataSlices),
        0
    );
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

#[test]
fn info_returns_inner_metadata_when_info_selector_fails() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let inner = FakeInstant::new(
        vec![Labels::from_strings(&[
            "__name__",
            "metric",
            "job",
            "job-a",
            "instance",
            "instance-a",
        ])],
        Arc::clone(&tracker),
    );
    let selector = Selector::new(
        Arc::new(FailingStorage),
        QueryTimeRange::new_instant(0),
        Vec::new(),
        Arc::clone(&tracker),
    );
    let info_selector = DataLabelSelector::new(
        Box::new(InstantVectorSelector::new(
            selector,
            Arc::clone(&tracker),
            false,
            false,
            0,
        )),
        Vec::new(),
    );
    let mut op = InfoFunction::new(
        Box::new(inner),
        info_selector,
        Arc::clone(&tracker),
        QueryTimeRange::new_instant(0),
        PositionRange::default(),
    );

    assert!(op.series_metadata(&[], Arc::clone(&tracker)).is_err());
    assert_eq!(
        source(&tracker, MemoryConsumptionSource::SeriesMetadataSlices),
        0
    );
    assert_eq!(source(&tracker, MemoryConsumptionSource::Labels), 0);
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

#[test]
fn absent_returns_inner_metadata_on_error() {
    let tracker = Arc::new(MemoryConsumptionTracker::new(25, None));
    let mut op = Absent::new(
        Box::new(FakeInstant::new(
            vec![Labels::empty()],
            Arc::clone(&tracker),
        )),
        Labels::from_strings(&["__name__", "absent"]),
        QueryTimeRange::new_instant(0),
        Arc::clone(&tracker),
        PositionRange::default(),
    );

    assert!(op.series_metadata(&[], Arc::clone(&tracker)).is_err());
    assert_eq!(
        source(&tracker, MemoryConsumptionSource::SeriesMetadataSlices),
        0
    );
    assert_eq!(source(&tracker, MemoryConsumptionSource::BoolSlices), 1);
    op.finished_reading().unwrap();
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

#[test]
fn absent_over_time_returns_inner_metadata_on_error() {
    let tracker = Arc::new(MemoryConsumptionTracker::new(25, None));
    let mut op = AbsentOverTime::new(
        Box::new(FakeRange {
            labels: vec![Labels::empty()],
            tracker: Arc::clone(&tracker),
        }),
        Labels::from_strings(&["__name__", "absent"]),
        QueryTimeRange::new_instant(0),
        Arc::clone(&tracker),
        PositionRange::default(),
    );

    assert!(op.series_metadata(&[], Arc::clone(&tracker)).is_err());
    assert_eq!(
        source(&tracker, MemoryConsumptionSource::SeriesMetadataSlices),
        0
    );
    assert_eq!(source(&tracker, MemoryConsumptionSource::BoolSlices), 1);
    op.finished_reading().unwrap();
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

#[test]
fn topk_instant_returns_inner_metadata_on_next_series_error() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let param = mimir_streamingpromql::operators::scalars::ScalarConstant::new(
        2.0,
        QueryTimeRange::new_instant(0),
        Arc::clone(&tracker),
        PositionRange::default(),
    );
    let mut op = topk_bottomk::new(
        Box::new(FakeInstant::failing_next_series(
            vec![Labels::empty()],
            Arc::clone(&tracker),
        )),
        Box::new(param),
        QueryTimeRange::new_instant(0),
        Vec::new(),
        false,
        true,
        Arc::clone(&tracker),
        PositionRange::default(),
    );

    assert!(op.series_metadata(&[], Arc::clone(&tracker)).is_err());
    assert_eq!(
        source(&tracker, MemoryConsumptionSource::SeriesMetadataSlices),
        0
    );
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

#[test]
fn topk_range_returns_param_samples_on_invalid_k() {
    for bad_param in [
        vec![FPoint::new(0, f64::NAN), FPoint::new(1_000, 1.0)],
        vec![FPoint::new(0, f64::MAX), FPoint::new(1_000, 1.0)],
    ] {
        let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
        let mut op = topk_bottomk::new(
            Box::new(FakeInstant::new(Vec::new(), Arc::clone(&tracker))),
            Box::new(TrackedScalar {
                samples: bad_param,
                tracker: Arc::clone(&tracker),
            }),
            QueryTimeRange::new_range(0, 1_000, 1_000),
            Vec::new(),
            false,
            true,
            Arc::clone(&tracker),
            PositionRange::default(),
        );

        assert!(op.series_metadata(&[], Arc::clone(&tracker)).is_err());
        assert_eq!(source(&tracker, MemoryConsumptionSource::FPointSlices), 0);
        assert_eq!(source(&tracker, MemoryConsumptionSource::Int64Slices), 16);
        op.finished_reading().unwrap();
        assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
    }
}

#[test]
fn histogram_function_returns_inner_metadata_when_build_groups_fails() {
    let tracker = Arc::new(MemoryConsumptionTracker::new(24, None));
    let mut op = HistogramFunction::new_quantile(
        Box::new(EmptyScalar),
        Box::new(FakeInstant::new(
            vec![Labels::empty()],
            Arc::clone(&tracker),
        )),
        Arc::clone(&tracker),
        PositionRange::default(),
        QueryTimeRange::new_instant(0),
        false,
    );

    assert!(op.series_metadata(&[], Arc::clone(&tracker)).is_err());
    assert_eq!(
        source(&tracker, MemoryConsumptionSource::SeriesMetadataSlices),
        0
    );
    assert_eq!(
        source(&tracker, MemoryConsumptionSource::SeriesGroupPairSlices),
        0
    );
    op.finished_reading().unwrap();
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

#[test]
fn histogram_quantiles_function_returns_inner_metadata_when_build_groups_fails() {
    let tracker = Arc::new(MemoryConsumptionTracker::new(24, None));
    let mut op = HistogramQuantilesFunction::new(
        vec![Box::new(EmptyScalar)],
        Box::new(LabelName("quantile")),
        Box::new(FakeInstant::new(
            vec![Labels::empty()],
            Arc::clone(&tracker),
        )),
        Arc::clone(&tracker),
        PositionRange::default(),
        QueryTimeRange::new_instant(0),
        false,
    );

    assert!(op.series_metadata(&[], Arc::clone(&tracker)).is_err());
    assert_eq!(
        source(&tracker, MemoryConsumptionSource::SeriesMetadataSlices),
        0
    );
    assert_eq!(
        source(&tracker, MemoryConsumptionSource::SeriesGroupPairSlices),
        0
    );
    op.finished_reading().unwrap();
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}

#[test]
fn tracked_metadata_round_trip_returns_all_sources() {
    let tracker = Arc::new(MemoryConsumptionTracker::unlimited());
    let mut metadata = tracked_metadata(&[Labels::from_strings(&["job", "a"])], &tracker).unwrap();
    assert!(tracker.current_estimated_memory_consumption_bytes() > 0);
    put_series_metadata_slice(&mut metadata, &tracker);
    assert_eq!(tracker.current_estimated_memory_consumption_bytes(), 0);
}
