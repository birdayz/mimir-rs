//! Ported from github.com/grafana/mimir/pkg/streamingpromql/optimize/plan/rangevectorsplitting/rate_functions.go.

use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::cortexpb;
use mimir_proto::streamingpromqlpb::rangevectorsplitting::{
    RateIntermediate, RateIntermediateList,
};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram};
use prost::Message;

use super::functions::{
    float_points, from_histogram_proto, histogram_points, is_incompatible_schema, list_codec,
    native_histogram_error_to_annotation, new_split_operator, to_histogram_proto,
};
use super::operator::SplitOperatorArgs;
use crate::operators::functions::common::{emit_metric_annotation, EmitAnnotation};
use crate::operators::functions::range_vectors::{emit_add_mismatched, emit_sub_mismatched};
use crate::operators::functions::rate_increase::{
    calculate_float_delta, calculate_float_rate, calculate_histogram_delta,
    calculate_histogram_rate, rate_definition,
};
use crate::operators::functions::Function;
use crate::types::annotations::{
    new_mixed_exponential_custom_histograms_warning, new_mixed_floats_histograms_warning,
    new_native_histogram_not_counter_warning,
};
use crate::types::data::{FPoint, HPoint, RangeVectorStepData};
use crate::types::{Error, InstantVectorOperator};

list_codec!(RateCodec, RateIntermediate, RateIntermediateList, "rate");

pub(super) fn split_rate(args: SplitOperatorArgs) -> Result<Box<dyn InstantVectorOperator>, Error> {
    new_split_operator(
        args,
        rate_generate,
        rate_combine,
        Arc::new(RateCodec),
        rate_definition(true),
        Function::Rate,
    )
}

pub(super) fn split_increase(
    args: SplitOperatorArgs,
) -> Result<Box<dyn InstantVectorOperator>, Error> {
    new_split_operator(
        args,
        rate_generate,
        increase_combine,
        Arc::new(RateCodec),
        rate_definition(false),
        Function::Increase,
    )
}

fn force_empty() -> RateIntermediate {
    RateIntermediate {
        sample_count: 0,
        force_empty_result: true,
        ..Default::default()
    }
}

fn rate_generate(
    step: &RangeVectorStepData,
    emit: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(RateIntermediate, bool), Error> {
    let (f_head, f_tail) = float_points(step);
    let f_count = f_head.len() + f_tail.len();
    let (h_head, h_tail) = histogram_points(step);
    let h_count = h_head.len() + h_tail.len();

    if f_count > 0 && h_count > 0 {
        emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
        return Ok((force_empty(), true));
    }
    if f_count > 0 {
        return Ok((rate_generate_float(f_head, f_tail, f_count), true));
    }
    if h_count > 0 {
        return Ok((
            rate_generate_histogram(h_head, h_tail, h_count, emit)?,
            true,
        ));
    }
    Ok((RateIntermediate::default(), false))
}

fn float_sample(p: &FPoint) -> cortexpb::FloatSample {
    cortexpb::FloatSample {
        timestamp_ms: p.t,
        value: p.f,
    }
}

fn rate_generate_float(f_head: &[FPoint], f_tail: &[FPoint], f_count: usize) -> RateIntermediate {
    let first_point = f_head[0];
    if f_count == 1 {
        return RateIntermediate {
            first_sample: Some(float_sample(&first_point)),
            last_sample: Some(float_sample(&first_point)),
            delta: 0.0,
            sample_count: 1,
            is_histogram: false,
            ..Default::default()
        };
    }
    let (first_point, last_point, delta) = calculate_float_delta(f_head, f_tail);
    RateIntermediate {
        first_sample: Some(float_sample(&first_point)),
        last_sample: Some(float_sample(&last_point)),
        delta,
        sample_count: f_count as i64,
        is_histogram: false,
        ..Default::default()
    }
}

fn rate_generate_histogram(
    h_head: &[HPoint],
    h_tail: &[HPoint],
    h_count: usize,
    emit: &EmitAnnotation,
) -> Result<RateIntermediate, Error> {
    let first_point = &h_head[0];
    let first_h = first_point
        .h
        .as_deref()
        .map(FloatHistogram::copy)
        .unwrap_or_default();

    if h_count == 1 {
        if first_h.counter_reset_hint == CounterResetHint::GaugeType {
            emit_metric_annotation(emit, new_native_histogram_not_counter_warning);
        }
        let first_hist_proto = to_histogram_proto(&first_h);
        return Ok(RateIntermediate {
            first_histogram: Some(first_hist_proto.clone()),
            last_histogram: Some(first_hist_proto),
            first_histogram_timestamp: first_point.t,
            last_histogram_timestamp: first_point.t,
            sample_count: 1,
            is_histogram: true,
            ..Default::default()
        });
    }

    let original_first_hist_proto = to_histogram_proto(&first_h);

    // The first point returned by calculate_histogram_delta can be empty if the second point is a
    // counter reset. Combine takes the delta between a range's original first sample and the
    // previous range's last sample, so the original first point is kept instead.
    let (_, last_point, delta, _) = match calculate_histogram_delta(h_head, h_tail, emit) {
        Ok(v) => v,
        Err(err) if is_incompatible_schema(&err) => {
            emit_metric_annotation(emit, new_mixed_exponential_custom_histograms_warning);
            return Ok(force_empty());
        }
        Err(err) => return Err(err),
    };
    let last_h = last_point
        .h
        .as_deref()
        .map(FloatHistogram::copy)
        .unwrap_or_default();
    Ok(RateIntermediate {
        first_histogram: Some(original_first_hist_proto),
        last_histogram: Some(to_histogram_proto(&last_h)),
        first_histogram_timestamp: first_point.t,
        last_histogram_timestamp: last_point.t,
        delta_histogram: Some(to_histogram_proto(&delta)),
        sample_count: h_count as i64,
        is_histogram: true,
        ..Default::default()
    })
}

fn rate_combine(
    pieces: &[RateIntermediate],
    range_start: i64,
    range_end: i64,
    emit: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    combine(pieces, range_start, range_end, true, emit)
}

fn increase_combine(
    pieces: &[RateIntermediate],
    range_start: i64,
    range_end: i64,
    emit: &EmitAnnotation,
    _: &MemoryConsumptionTracker,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    combine(pieces, range_start, range_end, false, emit)
}

/// Go `rateCombine(isRate)`.
fn combine(
    pieces: &[RateIntermediate],
    range_start: i64,
    range_end: i64,
    is_rate: bool,
    emit: &EmitAnnotation,
) -> Result<(f64, bool, Option<FloatHistogram>), Error> {
    if pieces.is_empty() || pieces.iter().any(|p| p.force_empty_result) {
        return Ok((0.0, false, None));
    }
    let (mut f_count, mut h_count) = (0i64, 0i64);
    for p in pieces.iter().filter(|p| p.sample_count > 0) {
        if p.is_histogram {
            h_count += p.sample_count;
        } else {
            f_count += p.sample_count;
        }
    }
    if f_count > 0 && h_count > 0 {
        emit_metric_annotation(emit, new_mixed_floats_histograms_warning);
        return Ok((0.0, false, None));
    }
    if h_count > 0 {
        return match rate_combine_histogram(pieces, range_start, range_end, is_rate, emit) {
            Ok(h) => Ok((0.0, false, h)),
            Err(err) => {
                native_histogram_error_to_annotation(err, emit)?;
                Ok((0.0, false, None))
            }
        };
    }
    if f_count > 0 {
        let (f, has_float) = rate_combine_float(pieces, range_start, range_end, is_rate);
        return Ok((f, has_float, None));
    }
    Ok((0.0, false, None))
}

fn rate_combine_float(
    splits: &[RateIntermediate],
    range_start: i64,
    range_end: i64,
    is_rate: bool,
) -> (f64, bool) {
    let Some(start_idx) = splits.iter().position(|s| s.sample_count > 0) else {
        return (0.0, false);
    };
    let sample = |s: &Option<cortexpb::FloatSample>| {
        let s = s.unwrap_or_default();
        FPoint {
            t: s.timestamp_ms,
            f: s.value,
        }
    };
    let first_piece = &splits[start_idx];
    let first_point = sample(&first_piece.first_sample);
    let mut last_point = sample(&first_piece.last_sample);
    let mut total_delta = first_piece.delta;
    let mut total_count = first_piece.sample_count as usize;
    let mut last_split_idx = start_idx;

    for (i, split) in splits.iter().enumerate().skip(start_idx + 1) {
        if split.sample_count == 0 {
            continue;
        }
        let first = sample(&split.first_sample).f;
        let previous_last = sample(&splits[last_split_idx].last_sample).f;
        if first < previous_last {
            // Counter reset.
            total_delta += first;
        } else {
            total_delta += first - previous_last;
        }
        total_delta += split.delta;
        total_count += split.sample_count as usize;
        last_point = sample(&split.last_sample);
        last_split_idx = i;
    }

    if total_count < 2 {
        return (0.0, false);
    }
    let range_seconds = (range_end - range_start) as f64 / 1000.0;
    let result = calculate_float_rate(
        true,
        is_rate,
        range_start,
        range_end,
        range_seconds,
        &first_point,
        &last_point,
        total_delta,
        total_count,
        false,
    );
    (result, true)
}

fn hist(p: &Option<cortexpb::Histogram>) -> Option<FloatHistogram> {
    p.as_ref().map(from_histogram_proto)
}

fn rate_combine_histogram(
    splits: &[RateIntermediate],
    range_start: i64,
    range_end: i64,
    is_rate: bool,
    emit: &EmitAnnotation,
) -> Result<Option<FloatHistogram>, mimir_tsdb::chunkenc::HistogramValidationError> {
    let Some(start_idx) = splits
        .iter()
        .position(|s| s.sample_count > 0 && s.is_histogram)
    else {
        return Ok(None);
    };
    let first_piece = &splits[start_idx];
    let first_hist = hist(&first_piece.first_histogram).unwrap_or_default();
    let fp_hist_count_before_reset = first_hist.count;
    let mut total_count = first_piece.sample_count as usize;
    let mut total_delta = hist(&first_piece.delta_histogram);
    let first_point = HPoint::new(
        first_piece.first_histogram_timestamp,
        Some(Arc::new(first_hist)),
    );
    let mut last_point_t = first_piece.last_histogram_timestamp;
    let mut last_point_h = hist(&first_piece.last_histogram).unwrap_or_default();

    let add = |total: &mut Option<FloatHistogram>,
               h: FloatHistogram|
     -> Result<(), mimir_tsdb::chunkenc::HistogramValidationError> {
        match total {
            None => *total = Some(h),
            Some(total) => {
                let (_, reconciled) = total.add(&h)?;
                if reconciled {
                    emit_add_mismatched(emit);
                }
            }
        }
        Ok(())
    };

    for split in splits.iter().skip(start_idx + 1) {
        if split.sample_count == 0 {
            continue;
        }
        let new_first_hist = hist(&split.first_histogram).unwrap_or_default();
        if new_first_hist.detect_reset(&last_point_h) {
            add(&mut total_delta, new_first_hist)?;
        } else {
            let mut inter_split_delta = new_first_hist;
            let (_, reconciled) = inter_split_delta.sub(&last_point_h)?;
            if reconciled {
                emit_sub_mismatched(emit);
            }
            add(&mut total_delta, inter_split_delta)?;
        }
        if let Some(intra_split_delta) = hist(&split.delta_histogram) {
            add(&mut total_delta, intra_split_delta)?;
        }
        total_count += split.sample_count as usize;
        last_point_t = split.last_histogram_timestamp;
        last_point_h = hist(&split.last_histogram).unwrap_or_default();
    }

    if total_count < 2 {
        return Ok(None);
    }
    let range_seconds = (range_end - range_start) as f64 / 1000.0;
    let last_point = HPoint::new(last_point_t, Some(Arc::new(last_point_h)));
    Ok(Some(calculate_histogram_rate(
        true,
        is_rate,
        range_start,
        range_end,
        range_seconds,
        &first_point,
        &last_point,
        total_delta.unwrap_or_default(),
        total_count,
        fp_hist_count_before_reset,
    )))
}

#[cfg(test)]
mod tests {
    use super::super::functions::emit_annotation_noop;
    use super::*;

    #[test]
    fn pieces_drop_the_zero_bucket_of_custom_bucket_histograms_like_go() {
        let points = [0, 60_000].map(|t| {
            let h = FloatHistogram {
                schema: -53,
                zero_count: f64::NAN,
                custom_values: vec![1.0],
                ..Default::default()
            };
            HPoint::new(t, Some(Arc::new(h)))
        });
        for n in 1..=2 {
            let piece = rate_generate_histogram(&points[..n], &[], n, &emit_annotation_noop)
                .expect("generate");
            for h in [piece.first_histogram, piece.last_histogram] {
                assert_eq!(hist(&h).expect("histogram").zero_count, 0.0);
            }
        }
    }
}
