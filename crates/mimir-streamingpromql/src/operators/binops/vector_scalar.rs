//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/binops/vector_scalar_binary_operation.go.

use std::sync::Arc;

use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;

use super::binary_operation::{
    arithmetic_and_comparison_operation_func, bool_comparison_operation_func,
    new_incompatible_types_annotation, not_supported,
};
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{
    FPoint, HPoint, InstantVectorSeriesData, NextSample, QueryTimeRange, ScalarData,
};
use crate::types::functions::EmitAnnotationFunc;
use crate::types::operator::{
    InstantVectorOperator, Operator, PrepareParams, ScalarOperator, SeriesOperator,
};
use crate::types::pool::{get_fpoint_slice, get_hpoint_slice, put_fpoint_slice, put_hpoint_slice};

type VectorScalarFunc = fn(
    f64,
    f64,
    Option<&Arc<mimir_tsdb::chunkenc::FloatHistogram>>,
    &EmitAnnotationFunc,
) -> (
    f64,
    Option<Arc<mimir_tsdb::chunkenc::FloatHistogram>>,
    bool,
    bool,
    Option<Error>,
);

pub struct VectorScalarBinaryOperation {
    scalar: Box<dyn ScalarOperator>,
    vector: Box<dyn InstantVectorOperator>,
    scalar_is_left: bool,
    op: ItemType,
    return_bool: bool,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    time_range: QueryTimeRange,
    expression_position: PositionRange,
    annotations: Annotations,
    scalar_data: ScalarData,
    enable_delayed_name_removal: bool,
}

impl VectorScalarBinaryOperation {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        scalar: Box<dyn ScalarOperator>,
        vector: Box<dyn InstantVectorOperator>,
        scalar_is_left: bool,
        op: ItemType,
        return_bool: bool,
        time_range: QueryTimeRange,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
        enable_delayed_name_removal: bool,
    ) -> Result<Self, Error> {
        let base = if return_bool {
            bool_comparison_operation_func(op)
        } else {
            arithmetic_and_comparison_operation_func(op)
        }
        .ok_or_else(|| not_supported(op))?;
        let scalar_is_left_op = scalar_is_left && op.is_comparison_operator() && !return_bool;
        let wrapped: VectorScalarFunc = if !scalar_is_left {
            let _ = base;
            vector_op_right
        } else if scalar_is_left_op {
            vector_op_scalar_filter_left
        } else {
            vector_op_scalar_left
        };
        let _ = wrapped;
        Ok(Self {
            scalar,
            vector,
            scalar_is_left,
            op,
            return_bool,
            tracker,
            time_range,
            expression_position,
            annotations: Annotations::new(),
            scalar_data: ScalarData::default(),
            enable_delayed_name_removal,
        })
    }

    fn op_func(&self) -> Option<super::binary_operation::BinaryOperationFunc> {
        if self.return_bool {
            bool_comparison_operation_func(self.op)
        } else {
            arithmetic_and_comparison_operation_func(self.op)
        }
    }
}

/// Go functions.NativeHistogramErrorToAnnotation: convert histogram-schema errors into a
/// warning and report that the sample should be dropped. Returns true when converted.
pub fn native_histogram_error_to_annotation(err: &Error, emit: &EmitAnnotationFunc) -> bool {
    if matches!(err, Error::Message(message) if message == mimir_tsdb::chunkenc::HistogramErrorKind::IncompatibleSchema.sentinel_message())
    {
        emit(Box::new(|_, pos| {
            crate::types::annotations::new_mixed_exponential_custom_histograms_warning("", pos)
        }));
        return true;
    }
    false
}

fn vector_op_right(
    scalar: f64,
    vector_f: f64,
    vector_h: Option<&Arc<mimir_tsdb::chunkenc::FloatHistogram>>,
    emit: &EmitAnnotationFunc,
) -> (
    f64,
    Option<Arc<mimir_tsdb::chunkenc::FloatHistogram>>,
    bool,
    bool,
    Option<Error>,
) {
    let _ = (scalar, vector_f, vector_h, emit);
    (0.0, None, false, false, None)
}

fn vector_op_scalar_left(
    scalar: f64,
    vector_f: f64,
    vector_h: Option<&Arc<mimir_tsdb::chunkenc::FloatHistogram>>,
    emit: &EmitAnnotationFunc,
) -> (
    f64,
    Option<Arc<mimir_tsdb::chunkenc::FloatHistogram>>,
    bool,
    bool,
    Option<Error>,
) {
    let _ = (scalar, vector_f, vector_h, emit);
    (0.0, None, false, false, None)
}

fn vector_op_scalar_filter_left(
    scalar: f64,
    vector_f: f64,
    vector_h: Option<&Arc<mimir_tsdb::chunkenc::FloatHistogram>>,
    emit: &EmitAnnotationFunc,
) -> (
    f64,
    Option<Arc<mimir_tsdb::chunkenc::FloatHistogram>>,
    bool,
    bool,
    Option<Error>,
) {
    let _ = (scalar, vector_f, vector_h, emit);
    (0.0, None, false, false, None)
}

impl Operator for VectorScalarBinaryOperation {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.scalar.close();
        self.vector.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.scalar.prepare(params, tracker.clone())?;
        self.vector.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.scalar.after_prepare()?;
        self.vector.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        let mut samples = std::mem::take(&mut self.scalar_data.samples);
        put_fpoint_slice(&mut samples, &self.tracker);
        self.scalar.finished_reading()?;
        self.vector.finished_reading()
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let (mut stats, mut annotations) = self.vector.finalize()?;
        let (scalar_stats, scalar_annotations) = self.scalar.finalize()?;
        stats.add(&scalar_stats)?;
        annotations.merge(&scalar_annotations);
        annotations.merge(&self.annotations);
        Ok((stats, annotations))
    }
}

impl SeriesOperator for VectorScalarBinaryOperation {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<crate::types::data::SeriesMetadata>, Error> {
        self.scalar_data = self.scalar.get_values()?;
        let metadata = self
            .vector
            .series_metadata(matchers, self.tracker.clone())?;
        if mimir_promql::promqlext::retains_metric_name(self.op, self.return_bool) {
            return Ok(metadata);
        }
        if self.enable_delayed_name_removal {
            let mut output = Vec::with_capacity(metadata.len());
            for mut series in metadata {
                series.drop_name = true;
                output.push(series);
            }
            return Ok(output);
        }
        let mut output = Vec::with_capacity(metadata.len());
        for mut series in metadata {
            let mut builder = mimir_tsdb::labels::LabelsBuilder::new(series.labels.clone());
            builder.del(&[mimir_tsdb::labels::METRIC_NAME]);
            series.labels = builder.labels();
            output.push(series);
        }
        Ok(output)
    }
}

impl InstantVectorOperator for VectorScalarBinaryOperation {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        let series = self.vector.next_series()?;
        let op_func = self.op_func().ok_or_else(|| not_supported(self.op))?;
        let point_count = series.floats.len() + series.histograms.len();
        let mixed = !series.floats.is_empty() && !series.histograms.is_empty();
        let mut left = series.floats;
        let mut right = series.histograms;
        let mut floats: Vec<FPoint> = Vec::new();
        let mut histograms: Vec<HPoint> = Vec::new();
        let mut f_output_ready = false;
        let mut h_output_ready = false;
        let mut f_reuse_input = false;
        let mut h_reuse_input = false;
        let mut f_write = 0usize;
        let mut h_write = 0usize;
        let mut f_index = 0usize;
        let mut h_index = 0usize;

        let pending = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let emitted = std::sync::Arc::clone(&pending);
        let position = self.expression_position;
        let emit: EmitAnnotationFunc = Box::new(move |generator| {
            if let Ok(mut pending) = emitted.lock() {
                pending.push(generator("", position));
            }
        });
        let drain_annotations = |annotations: &mut Annotations| {
            if let Ok(mut pending) = pending.lock() {
                for annotation in pending.drain(..) {
                    annotations.add(annotation);
                }
            }
        };

        while f_index < left.len() || h_index < right.len() {
            let next = match (left.get(f_index), right.get(h_index)) {
                (Some(f), Some(h)) if f.t < h.t => NextSample::Float(f.t, f.f),
                (Some(_), Some(h)) => {
                    NextSample::Histogram(h.t, h.h.as_deref().unwrap_or(empty_histogram()), h_index)
                }
                (Some(f), None) => NextSample::Float(f.t, f.f),
                (None, Some(h)) => {
                    NextSample::Histogram(h.t, h.h.as_deref().unwrap_or(empty_histogram()), h_index)
                }
                (None, None) => break,
            };
            let (t, vf, vh) = match next {
                NextSample::Float(t, f) => {
                    f_index += 1;
                    (t, f, None)
                }
                NextSample::Histogram(t, h, _) => {
                    h_index += 1;
                    (t, 0.0, Some(h))
                }
            };
            let scalar_idx = self.time_range.point_index(t) as usize;
            let Some(scalar) = self.scalar_data.samples.get(scalar_idx).map(|p| p.f) else {
                continue;
            };
            let vh_arc = vh.map(|h| Arc::new(h.clone()));
            let (f, h, keep, valid, err) = if self.scalar_is_left {
                op_func(scalar, vf, None, vh_arc.as_ref(), true, true, &emit)
            } else {
                op_func(vf, scalar, vh_arc.as_ref(), None, true, true, &emit)
            };
            if let Some(err) = err {
                if native_histogram_error_to_annotation(&err, &emit) {
                    continue;
                }
                drain_annotations(&mut self.annotations);
                return Err(err);
            }
            let (mut f, mut h) = (f, h);
            if self.scalar_is_left && self.op.is_comparison_operator() && !self.return_bool {
                f = vf;
                h = vh_arc;
            }
            if !valid {
                self.annotations.add(new_incompatible_types_annotation(
                    self.op,
                    if self.scalar_is_left { None } else { vh },
                    if self.scalar_is_left { vh } else { None },
                    self.expression_position,
                ));
            }
            if !keep {
                continue;
            }
            if let Some(h) = h {
                if !h_output_ready {
                    if !mixed && right.capacity() >= point_count {
                        h_reuse_input = true;
                    } else {
                        histograms = get_hpoint_slice(point_count, &self.tracker)?;
                    }
                    h_output_ready = true;
                }
                if h_reuse_input {
                    if h_write < right.len() {
                        right[h_write] = HPoint { t, h: Some(h) };
                    } else {
                        right.push(HPoint { t, h: Some(h) });
                    }
                    h_write += 1;
                } else {
                    histograms.push(HPoint { t, h: Some(h) });
                }
            } else {
                if !f_output_ready {
                    if !mixed && left.capacity() >= point_count {
                        f_reuse_input = true;
                    } else {
                        floats = get_fpoint_slice(point_count, &self.tracker)?;
                    }
                    f_output_ready = true;
                }
                if f_reuse_input {
                    if f_write < left.len() {
                        left[f_write] = FPoint { t, f };
                    } else {
                        left.push(FPoint { t, f });
                    }
                    f_write += 1;
                } else {
                    floats.push(FPoint { t, f });
                }
            }
        }

        drain_annotations(&mut self.annotations);

        let out_floats = if f_reuse_input {
            left.truncate(f_write);
            std::mem::take(&mut left)
        } else {
            put_fpoint_slice(&mut left, &self.tracker);
            std::mem::take(&mut floats)
        };
        let out_histograms = if h_reuse_input {
            right.truncate(h_write);
            std::mem::take(&mut right)
        } else {
            put_hpoint_slice(&mut right, &self.tracker);
            std::mem::take(&mut histograms)
        };
        Ok(InstantVectorSeriesData {
            floats: out_floats,
            histograms: out_histograms,
        })
    }
}

fn empty_histogram() -> &'static mimir_tsdb::chunkenc::FloatHistogram {
    static EMPTY: std::sync::LazyLock<mimir_tsdb::chunkenc::FloatHistogram> =
        std::sync::LazyLock::new(mimir_tsdb::chunkenc::FloatHistogram::default);
    &EMPTY
}
