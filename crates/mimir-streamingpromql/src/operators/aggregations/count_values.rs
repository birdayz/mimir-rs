//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/aggregations/count_values.go.

use std::collections::{hash_map::Entry, HashMap};
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_tsdb::labels::{Labels, LabelsBuilder};

use super::common::ensure_metric_name_grouping;
use crate::types::annotations::{Annotations, Error};
use crate::types::data::{FPoint, InstantVectorSeriesData, QueryTimeRange, SeriesMetadata};
use crate::types::operator::{
    InstantVectorOperator, Operator, PrepareParams, SeriesOperator, StringOperator,
};
use crate::types::pool::{
    get_fpoint_slice, get_int_slice, get_series_metadata_slice, put_fpoint_slice, put_int_slice,
    put_series_metadata_slice, LabelsMemoryAccounting,
};

struct CountValuesSeries {
    labels: Labels,
    count: Vec<i64>,
}

/// The output series in the order they were first seen. A small Go map iterates in this order from a
/// random start, so another order can give a sum that Go never returns.
#[derive(Default)]
struct Accumulator {
    series: Vec<CountValuesSeries>,
    index: HashMap<Vec<u8>, usize>,
}

pub struct CountValues {
    inner: Box<dyn InstantVectorOperator>,
    label_name: Box<dyn StringOperator>,
    time_range: QueryTimeRange,
    grouping: Vec<String>,
    without: bool,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    expression_position: PositionRange,
    resolved_label_name: String,
    series: Vec<Vec<FPoint>>,
}

impl CountValues {
    pub fn new(
        inner: Box<dyn InstantVectorOperator>,
        label_name: Box<dyn StringOperator>,
        time_range: QueryTimeRange,
        mut grouping: Vec<String>,
        without: bool,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Self {
        ensure_metric_name_grouping(&mut grouping, without);
        Self {
            inner,
            label_name,
            time_range,
            grouping,
            without,
            tracker,
            expression_position,
            resolved_label_name: String::new(),
            series: Vec::new(),
        }
    }

    fn load_label_name(&mut self) -> Result<(), Error> {
        let raw = self.label_name.get_value_bytes();
        self.resolved_label_name = String::from_utf8_lossy(&raw).into_owned();
        if !mimir_tsdb::labels::ValidationScheme::Utf8.is_valid_label_name_bytes(&raw) {
            let mut quoted = String::new();
            mimir_proto::compat::append_go_quote_bytes(&mut quoted, &raw);
            return Err(format!("invalid label name {quoted}").into());
        }
        Ok(())
    }

    fn compute_output_labels(&self, series_labels: &Labels, value: &str) -> Labels {
        let mut builder = LabelsBuilder::new(series_labels.clone());
        if self.without {
            let names: Vec<&str> = self.grouping.iter().map(String::as_str).collect();
            builder.del(&names);
        } else {
            let names: Vec<&str> = self.grouping.iter().map(String::as_str).collect();
            builder.keep(&names);
        }
        builder.set(&self.resolved_label_name, value);
        builder.labels()
    }

    fn format_float_value(value: f64) -> String {
        // Go's strconv.FormatFloat(v, 'f', -1, 64) distinguishes negative zero,
        // which reaches here as "-0".
        if value == 0.0 {
            if value.is_sign_negative() {
                return "-0".to_string();
            }
            return "0".to_string();
        }
        if value.is_nan() {
            return "NaN".to_string();
        }
        if value == f64::INFINITY {
            return "+Inf".to_string();
        }
        if value == f64::NEG_INFINITY {
            return "-Inf".to_string();
        }
        mimir_common::go_float::shortest(value)
    }

    fn histogram_value(histogram: &mimir_tsdb::chunkenc::FloatHistogram) -> String {
        histogram.to_string()
    }
}

impl Operator for CountValues {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.inner.close();
        self.label_name.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.inner.prepare(params, tracker.clone())?;
        self.label_name.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.inner.after_prepare()?;
        self.label_name.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        for mut points in self.series.drain(..) {
            put_fpoint_slice(&mut points, &self.tracker);
        }
        self.inner.finished_reading()?;
        self.label_name.finished_reading()
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let (mut stats, mut annotations) = self.inner.finalize()?;
        let (label_stats, label_annotations) = self.label_name.finalize()?;
        stats.add(&label_stats)?;
        annotations.merge(&label_annotations);
        Ok((stats, annotations))
    }
}

impl SeriesOperator for CountValues {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::operator::Matcher],
        _: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        self.load_label_name()?;
        let mut inner = self.inner.series_metadata(matchers, self.tracker.clone())?;
        let result = self.series_metadata_for_inner(&inner);
        put_series_metadata_slice(&mut inner, &self.tracker);
        result
    }
}

impl CountValues {
    fn series_metadata_for_inner(
        &mut self,
        inner: &[SeriesMetadata],
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut accumulator = Accumulator::default();
        for metadata in inner {
            crate::evaluator::cancellation::check()?;
            let data = self.inner.next_series()?;
            for (idx, point) in data.floats.iter().enumerate() {
                crate::evaluator::cancellation::check_every(idx)?;
                let value = Self::format_float_value(point.f);
                self.increment_count(metadata, point.t, &value, &mut accumulator)?;
            }
            for point in &data.histograms {
                if let Some(histogram) = &point.h {
                    let value = Self::histogram_value(histogram);
                    self.increment_count(metadata, point.t, &value, &mut accumulator)?;
                }
            }
            let mut floats = data.floats;
            let mut histograms = data.histograms;
            put_fpoint_slice(&mut floats, &self.tracker);
            crate::types::pool::put_hpoint_slice(&mut histograms, &self.tracker);
        }

        let mut metadata_out = get_series_metadata_slice(accumulator.series.len(), &self.tracker)?;
        self.series = Vec::with_capacity(accumulator.series.len());
        for mut series in accumulator.series {
            self.tracker
                .increase_memory_consumption_for_labels_compat(&series.labels)?;
            let mut points = get_fpoint_slice(series.count.len(), &self.tracker)?;
            for (idx, count) in series.count.iter().enumerate() {
                if *count == 0 {
                    continue;
                }
                points.push(FPoint {
                    t: self.time_range.index_time(idx as i64),
                    f: *count as f64,
                });
            }
            self.series.push(points);
            metadata_out.push(SeriesMetadata {
                labels: series.labels,
                drop_name: false,
            });
            put_int_slice(&mut series.count, &self.tracker);
        }
        Ok(metadata_out)
    }
}

impl CountValues {
    fn increment_count(
        &mut self,
        metadata: &SeriesMetadata,
        t: i64,
        value: &str,
        accumulator: &mut Accumulator,
    ) -> Result<(), Error> {
        let labels = self.compute_output_labels(&metadata.labels, value);
        let mut key = Vec::new();
        labels.bytes(&mut key);
        let series = match accumulator.index.entry(key) {
            Entry::Vacant(entry) => {
                let mut count = get_int_slice(self.time_range.step_count, &self.tracker)?;
                count.resize(self.time_range.step_count, 0);
                entry.insert(accumulator.series.len());
                accumulator.series.push(CountValuesSeries { labels, count });
                accumulator.series.len() - 1
            }
            Entry::Occupied(entry) => *entry.get(),
        };
        let series = &mut accumulator.series[series];
        let idx = self.time_range.point_index(t) as usize;
        if let Some(count) = series.count.get_mut(idx) {
            *count += 1;
        }
        Ok(())
    }
}

impl InstantVectorOperator for CountValues {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        if self.series.is_empty() {
            return Err(Error::Eos);
        }
        Ok(InstantVectorSeriesData {
            floats: self.series.remove(0),
            histograms: Vec::new(),
        })
    }
}
