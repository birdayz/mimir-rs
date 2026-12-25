//! Ported from range_vector_operator.go.

use std::sync::{Arc, Mutex};

use crate::optimize::plan::commonsubexpressionelimination::operators::{
    apply_filtering, model_matcher_to_types, release_metadata, Subset,
};
use crate::optimize::plan::commonsubexpressionelimination::series_data_ring_buffer::SeriesDataRingBuffer;
use crate::optimize::plan::model::LabelMatcher;
use crate::types::annotations::Annotations;
use crate::types::data::{QueryTimeRange, RangeVectorStepData, SeriesMetadata};
use crate::types::operator::{
    Error, Operator, PrepareParams, RangeVectorOperator, SeriesOperator, EOS,
};
use crate::types::ring::{FPointRingBuffer, HPointRingBuffer};
use crate::types::stats::OperatorEvaluationStats;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

pub fn clone_step_data(
    step_data: &RangeVectorStepData,
    tracker: &MemoryConsumptionTracker,
) -> Result<BufferedRangeVectorStepData, Error> {
    let mut cloned = BufferedRangeVectorStepData {
        step_data: RangeVectorStepData {
            floats: None,
            histograms: None,
            mixed_in_extended_range: step_data.mixed_in_extended_range,
            step_t: step_data.step_t,
            range_start: step_data.range_start,
            range_end: step_data.range_end,
            anchored: step_data.anchored,
            smoothed: step_data.smoothed,
        },
        float_data: None,
        histogram_data: None,
    };

    if let Some(floats) = &step_data.floats {
        let (view, buffer) = clone_float_view(floats, tracker)?;
        cloned.step_data.floats = Some(view);
        cloned.float_data = Some(buffer);
    } else {
        cloned.step_data.floats = None;
    }
    if let Some(histograms) = &step_data.histograms {
        let (view, buffer) = clone_histogram_view(histograms, tracker)?;
        cloned.step_data.histograms = Some(view);
        cloned.histogram_data = Some(buffer);
    } else {
        cloned.step_data.histograms = None;
    }
    Ok(cloned)
}

fn clone_float_view(
    view: &crate::types::ring::FPointRingBufferView,
    tracker: &MemoryConsumptionTracker,
) -> Result<
    (
        crate::types::ring::FPointRingBufferView,
        Box<FPointRingBuffer>,
    ),
    Error,
> {
    let points = view.copy_points(tracker)?;
    let mut buffer = Box::new(FPointRingBuffer::new(Arc::new(
        MemoryConsumptionTracker::unlimited(),
    )));
    buffer.use_points(points, tracker)?;
    let view = buffer.view_all(None);
    Ok((view, buffer))
}

fn clone_histogram_view(
    view: &crate::types::ring::HPointRingBufferView,
    tracker: &MemoryConsumptionTracker,
) -> Result<
    (
        crate::types::ring::HPointRingBufferView,
        Box<HPointRingBuffer>,
    ),
    Error,
> {
    let points = view.copy_points(tracker)?;
    let mut buffer = Box::new(HPointRingBuffer::new(Arc::new(
        MemoryConsumptionTracker::unlimited(),
    )));
    buffer.use_points(points, tracker)?;
    let view = buffer.view_all(None);
    Ok((view, buffer))
}

#[derive(Debug)]
pub struct BufferedRangeVectorStepData {
    pub step_data: RangeVectorStepData,
    pub float_data: Option<Box<FPointRingBuffer>>,
    pub histogram_data: Option<Box<HPointRingBuffer>>,
}

impl Clone for BufferedRangeVectorStepData {
    fn clone(&self) -> Self {
        Self {
            step_data: self.step_data.clone(),
            float_data: None,
            histogram_data: None,
        }
    }
}

impl Default for BufferedRangeVectorStepData {
    fn default() -> Self {
        Self {
            step_data: RangeVectorStepData {
                floats: None,
                histograms: None,
                mixed_in_extended_range: false,
                step_t: 0,
                range_start: 0,
                range_end: 0,
                anchored: false,
                smoothed: false,
            },
            float_data: None,
            histogram_data: None,
        }
    }
}

impl BufferedRangeVectorStepData {
    pub fn clone_with_tracker(&self, tracker: &MemoryConsumptionTracker) -> Result<Self, Error> {
        if self.step_data.anchored || self.step_data.smoothed {
            return clone_step_data(&self.step_data, tracker);
        }
        Ok(Self {
            step_data: self.step_data.clone(),
            float_data: None,
            histogram_data: None,
        })
    }

    pub fn close(&mut self, tracker: &MemoryConsumptionTracker) {
        if let Some(mut buffer) = self.float_data.take() {
            buffer.close(tracker);
        }
        if let Some(mut buffer) = self.histogram_data.take() {
            buffer.close(tracker);
        }
    }
}

struct FloatBufferSlot {
    inner: Arc<Mutex<Box<FPointRingBuffer>>>,
}

impl Clone for FloatBufferSlot {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl Default for FloatBufferSlot {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Box::new(FPointRingBuffer::new(Arc::new(
                MemoryConsumptionTracker::unlimited(),
            ))))),
        }
    }
}

struct HistogramBufferSlot {
    inner: Arc<Mutex<Box<HPointRingBuffer>>>,
}

impl Clone for HistogramBufferSlot {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl Default for HistogramBufferSlot {
    fn default() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Box::new(HPointRingBuffer::new(Arc::new(
                MemoryConsumptionTracker::unlimited(),
            ))))),
        }
    }
}

pub(crate) struct RangeVectorSeriesDataRingBuffer {
    series_step_data: SeriesDataRingBuffer<BufferedRangeVectorStepData>,
    series_float_data: SeriesDataRingBuffer<FloatBufferSlot>,
    series_histogram_data: SeriesDataRingBuffer<HistogramBufferSlot>,
    step_count: usize,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl RangeVectorSeriesDataRingBuffer {
    fn new(step_count: usize, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            series_step_data: SeriesDataRingBuffer::new(),
            series_float_data: SeriesDataRingBuffer::new(),
            series_histogram_data: SeriesDataRingBuffer::new(),
            step_count,
            tracker,
        }
    }

    fn element_index_for(&self, series_index: usize, step_index: usize) -> i64 {
        (series_index * self.step_count + step_index) as i64
    }

    fn append(
        &mut self,
        data: BufferedRangeVectorStepData,
        series_index: usize,
        step_index: usize,
    ) {
        self.series_step_data
            .append(data, self.element_index_for(series_index, step_index));
    }

    fn get_or_create_float_buffer(
        &mut self,
        series_index: usize,
    ) -> Arc<Mutex<Box<FPointRingBuffer>>> {
        let idx = series_index as i64;
        if !self.series_float_data.contains(idx) {
            let slot = FloatBufferSlot::default();
            if let Ok(mut buffer) = slot.inner.lock() {
                **buffer = FPointRingBuffer::new(Arc::clone(&self.tracker));
            }
            self.series_float_data.append(slot, idx);
        }
        self.series_float_data.get_if_present(idx).0.inner
    }

    fn get_or_create_histogram_buffer(
        &mut self,
        series_index: usize,
    ) -> Arc<Mutex<Box<HPointRingBuffer>>> {
        let idx = series_index as i64;
        if !self.series_histogram_data.contains(idx) {
            let slot = HistogramBufferSlot::default();
            if let Ok(mut buffer) = slot.inner.lock() {
                **buffer = HPointRingBuffer::new(Arc::clone(&self.tracker));
            }
            self.series_histogram_data.append(slot, idx);
        }
        self.series_histogram_data.get_if_present(idx).0.inner
    }

    fn float_buffer_if_present(
        &self,
        series_index: usize,
    ) -> Option<Arc<Mutex<Box<FPointRingBuffer>>>> {
        let (slot, present) = self.series_float_data.get_if_present(series_index as i64);
        present.then_some(slot.inner)
    }

    fn histogram_buffer_if_present(
        &self,
        series_index: usize,
    ) -> Option<Arc<Mutex<Box<HPointRingBuffer>>>> {
        let (slot, present) = self
            .series_histogram_data
            .get_if_present(series_index as i64);
        present.then_some(slot.inner)
    }

    fn get_if_present(
        &self,
        series_index: usize,
        step_index: usize,
    ) -> (BufferedRangeVectorStepData, bool) {
        self.series_step_data
            .get_if_present(self.element_index_for(series_index, step_index))
    }

    fn remove_if_present(
        &mut self,
        series_index: usize,
        step_index: usize,
    ) -> (BufferedRangeVectorStepData, bool) {
        self.series_step_data
            .remove_if_present(self.element_index_for(series_index, step_index))
    }

    fn remove_all_steps_for_series_if_present(&mut self, series_index: usize) {
        for step_index in 0..self.step_count {
            let (mut data, present) = self.remove_if_present(series_index, step_index);
            if present {
                data.close(&self.tracker);
            }
        }
        let (floats, present) = self
            .series_float_data
            .remove_if_present(series_index as i64);
        if present {
            let lock = floats.inner.lock();
            if let Ok(mut floats) = lock {
                floats.close(&self.tracker);
            }
        }
        let (histograms, present) = self
            .series_histogram_data
            .remove_if_present(series_index as i64);
        if present {
            let lock = histograms.inner.lock();
            if let Ok(mut histograms) = lock {
                histograms.close(&self.tracker);
            }
        }
    }

    fn size(&self) -> usize {
        self.series_step_data.size()
    }

    fn clear(&mut self) {
        while self.series_step_data.size() > 0 {
            let mut data = self.series_step_data.remove_first();
            data.close(&self.tracker);
        }
        while self.series_float_data.size() > 0 {
            let buffer = self.series_float_data.remove_first();
            let lock = buffer.inner.lock();
            if let Ok(mut buffer) = lock {
                buffer.close(&self.tracker);
            }
        }
        while self.series_histogram_data.size() > 0 {
            let buffer = self.series_histogram_data.remove_first();
            let lock = buffer.inner.lock();
            if let Ok(mut buffer) = lock {
                buffer.close(&self.tracker);
            }
        }
    }
}
pub(crate) struct RangeConsumerState {
    pub subset: Subset,
    pub current_unfiltered_series_index: isize,
    pub next_unfiltered_series_index: usize,
    pub current_series_step_index: isize,
    pub finished_reading_called: bool,
    pub closed: bool,
    pub finalized: bool,
}

impl RangeConsumerState {
    fn new() -> Self {
        Self {
            subset: Subset::default(),
            current_unfiltered_series_index: -1,
            next_unfiltered_series_index: 0,
            current_series_step_index: -1,
            finished_reading_called: false,
            closed: false,
            finalized: false,
        }
    }

    fn advance_to_next_unfiltered_series(&mut self) {
        self.next_unfiltered_series_index += 1;
        while self.next_unfiltered_series_index < self.subset.unfiltered_series_bitmap.len()
            && !self.should_return_unfiltered_series(self.next_unfiltered_series_index)
        {
            self.next_unfiltered_series_index += 1;
        }
    }

    fn should_return_unfiltered_series(&self, index: usize) -> bool {
        if self.finished_reading_called || self.closed {
            return false;
        }
        self.subset.should_return_unfiltered_series(index)
    }

    fn has_read_all_steps_for_current_series(&self, step_count: usize) -> bool {
        self.finished_reading_called || self.current_series_step_index >= step_count as isize - 1
    }
}

pub(crate) struct RangeVectorDuplicationBufferState {
    pub inner: Box<dyn RangeVectorOperator>,
    pub tracker: Arc<MemoryConsumptionTracker>,
    pub time_range: QueryTimeRange,
    pub series_metadata: Vec<SeriesMetadata>,
    pub series_metadata_count: usize,
    pub consumers: Vec<RangeConsumerState>,
    pub last_returned_series_index: isize,
    pub last_returned_step_samples_index: isize,
    pub last_next_series_call_index: isize,
    pub last_next_step_samples_call_index: isize,
    pub buffer: Arc<Mutex<RangeVectorSeriesDataRingBuffer>>,
    pub prepare_called: bool,
    pub after_prepare_called: bool,
    pub stats: Option<OperatorEvaluationStats>,
    pub annotations: Option<Annotations>,
}

impl RangeVectorDuplicationBufferState {
    fn all_consumers_finished_reading(&self) -> bool {
        self.consumers
            .iter()
            .all(|consumer| consumer.finished_reading_called)
    }

    fn all_consumers_closed(&self) -> bool {
        self.consumers.iter().all(|consumer| consumer.closed)
    }

    fn all_consumers_finalized(&self) -> bool {
        self.consumers.iter().all(|consumer| consumer.finalized)
    }

    fn any_consumer_will_read_series(
        &self,
        unfiltered_series_index: usize,
        ignore: Option<usize>,
    ) -> bool {
        for (idx, consumer) in self.consumers.iter().enumerate() {
            if Some(idx) == ignore {
                continue;
            }
            if consumer.has_read_all_steps_for_current_series(self.time_range.step_count)
                && consumer.next_unfiltered_series_index > unfiltered_series_index
            {
                continue;
            }
            if !consumer.has_read_all_steps_for_current_series(self.time_range.step_count)
                && consumer.current_unfiltered_series_index as i128
                    > unfiltered_series_index as i128
            {
                continue;
            }
            if consumer.should_return_unfiltered_series(unfiltered_series_index) {
                return true;
            }
        }
        false
    }

    fn any_consumer_will_read_step(
        &self,
        unfiltered_series_index: usize,
        step_index: usize,
    ) -> bool {
        for consumer in &self.consumers {
            if consumer.current_unfiltered_series_index as i128 > unfiltered_series_index as i128 {
                continue;
            }
            if consumer.current_unfiltered_series_index == unfiltered_series_index as isize
                && consumer.current_series_step_index >= step_index as isize
            {
                continue;
            }
            if consumer.should_return_unfiltered_series(unfiltered_series_index) {
                return true;
            }
        }
        false
    }

    fn init_buffers_for_series(&self, series_index: usize) {
        if let Ok(mut buffer) = self.buffer.lock() {
            let _ = buffer.get_or_create_float_buffer(series_index);
            let _ = buffer.get_or_create_histogram_buffer(series_index);
        }
    }

    fn combine_step_data(
        &self,
        step_data: &RangeVectorStepData,
        series_index: usize,
    ) -> Result<BufferedRangeVectorStepData, Error> {
        if step_data.anchored || step_data.smoothed {
            return clone_step_data(step_data, &self.tracker);
        }
        self.merge_step_data(step_data, series_index)
    }

    fn merge_step_data(
        &self,
        step_data: &RangeVectorStepData,
        series_index: usize,
    ) -> Result<BufferedRangeVectorStepData, Error> {
        if step_data.anchored || step_data.smoothed {
            return Err(
                "cannot use shared FPoint and HPoint buffers with anchored/smoothed modifiers (this is a bug)"
                    .into(),
            );
        }

        let float_buffer = if step_data.floats.as_ref().is_some_and(|floats| floats.any()) {
            let mut buffer = self
                .buffer
                .lock()
                .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
            Some(buffer.get_or_create_float_buffer(series_index))
        } else {
            None
        };
        let histogram_buffer = if step_data
            .histograms
            .as_ref()
            .is_some_and(|histograms| histograms.any())
        {
            let mut buffer = self
                .buffer
                .lock()
                .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
            Some(buffer.get_or_create_histogram_buffer(series_index))
        } else {
            None
        };

        if let (Some(view), Some(buffer)) = (&step_data.floats, &float_buffer) {
            let mut buffer = buffer
                .lock()
                .map_err(|_| Error::from("float buffer lock poisoned"))?;
            let mut last_t = None;
            if buffer.count() > 0 {
                last_t = Some(buffer.last().t);
            }
            let (head, tail) = view.points();
            for point in head.iter().chain(tail) {
                if last_t.is_none_or(|last| point.t > last) {
                    buffer.append(*point, &self.tracker)?;
                    last_t = Some(point.t);
                }
            }
        }

        if let (Some(view), Some(buffer)) = (&step_data.histograms, &histogram_buffer) {
            let mut buffer = buffer
                .lock()
                .map_err(|_| Error::from("histogram buffer lock poisoned"))?;
            let mut last_t = None;
            if buffer.count() > 0 {
                last_t = Some(buffer.last().t);
            }
            let (head, tail) = view.points();
            for point in head.iter().chain(tail) {
                if last_t.is_none_or(|last| point.t > last) {
                    let index = buffer.next_point(&self.tracker)?;
                    let dest = &mut buffer.points_mut()[index];
                    dest.t = point.t;
                    dest.h = point.h.clone().map(crate::types::histogram::copy_shared);
                    last_t = Some(point.t);
                }
            }
        }

        let floats_view = if let Some(buffer) = &float_buffer {
            let buffer = buffer
                .lock()
                .map_err(|_| Error::from("float buffer lock poisoned"))?;
            buffer.empty_view()
        } else {
            let buffer = FPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited()));
            buffer.empty_view()
        };
        let histograms_view = if let Some(buffer) = &histogram_buffer {
            let buffer = buffer
                .lock()
                .map_err(|_| Error::from("histogram buffer lock poisoned"))?;
            buffer.empty_view()
        } else {
            let buffer = HPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited()));
            buffer.empty_view()
        };

        Ok(BufferedRangeVectorStepData {
            step_data: RangeVectorStepData {
                floats: Some(floats_view),
                histograms: Some(histograms_view),
                mixed_in_extended_range: step_data.mixed_in_extended_range,
                step_t: step_data.step_t,
                range_start: step_data.range_start,
                range_end: step_data.range_end,
                anchored: false,
                smoothed: false,
            },
            float_data: None,
            histogram_data: None,
        })
    }

    fn update_dirty_views(&self, series_index: usize, step_data: &mut RangeVectorStepData) {
        if step_data.anchored || step_data.smoothed {
            return;
        }
        let float_buffer = self
            .buffer
            .lock()
            .ok()
            .and_then(|buffer| buffer.float_buffer_if_present(series_index));
        let histogram_buffer = self
            .buffer
            .lock()
            .ok()
            .and_then(|buffer| buffer.histogram_buffer_if_present(series_index));

        if step_data
            .floats
            .as_ref()
            .is_some_and(|view| view.is_dirty())
        {
            if let Some(buffer) = float_buffer {
                if let Ok(mut buffer) = buffer.lock() {
                    step_data.floats = Some(buffer.view_between_searching_backwards(
                        step_data.range_start,
                        step_data.range_end,
                        step_data.floats.take(),
                    ));
                }
            }
        }
        if step_data
            .histograms
            .as_ref()
            .is_some_and(|view| view.is_dirty())
        {
            if let Some(buffer) = histogram_buffer {
                if let Ok(mut buffer) = buffer.lock() {
                    step_data.histograms = Some(buffer.view_between_searching_backwards(
                        step_data.range_start,
                        step_data.range_end,
                        step_data.histograms.take(),
                    ));
                }
            }
        }
    }

    fn release_last_read_samples(&mut self) {
        if self.last_returned_series_index == -1 {
            return;
        }
        let series_index = self.last_returned_series_index as usize;
        let step_index = self.last_returned_step_samples_index as usize;
        if !self.any_consumer_will_read_step(series_index, step_index) {
            let (mut data, present) = match self.buffer.lock() {
                Ok(mut buffer) => buffer.remove_if_present(series_index, step_index),
                Err(_) => (BufferedRangeVectorStepData::default(), false),
            };
            if present {
                if !data.step_data.smoothed && !data.step_data.anchored {
                    if let Some(buffer) = self
                        .buffer
                        .lock()
                        .ok()
                        .and_then(|buffer| buffer.float_buffer_if_present(series_index))
                    {
                        if let Ok(mut buffer) = buffer.lock() {
                            buffer.discard_points_at_or_before(data.step_data.range_start);
                        }
                    }
                    if let Some(buffer) = self
                        .buffer
                        .lock()
                        .ok()
                        .and_then(|buffer| buffer.histogram_buffer_if_present(series_index))
                    {
                        if let Ok(mut buffer) = buffer.lock() {
                            buffer.discard_points_at_or_before(data.step_data.range_start);
                        }
                    }
                }
                data.close(&self.tracker);
            }
        }
        self.last_returned_series_index = -1;
        self.last_returned_step_samples_index = -1;
    }

    fn buffer_up_to_and_including(
        &mut self,
        desired_series_index: usize,
        desired_step_index: usize,
    ) -> Result<BufferedRangeVectorStepData, Error> {
        let mut last_step_data = BufferedRangeVectorStepData::default();
        while self.last_next_series_call_index < desired_series_index as isize
            || (self.last_next_series_call_index == desired_series_index as isize
                && self.last_next_step_samples_call_index < desired_step_index as isize)
        {
            if self.last_next_step_samples_call_index == self.time_range.step_count as isize - 1
                || self.last_next_series_call_index == -1
            {
                self.inner.next_series()?;
                self.last_next_step_samples_call_index = -1;
                self.last_next_series_call_index += 1;
                if !self
                    .any_consumer_will_read_series(self.last_next_series_call_index as usize, None)
                {
                    self.last_next_step_samples_call_index =
                        self.time_range.step_count as isize - 1;
                    continue;
                }
                self.init_buffers_for_series(self.last_next_series_call_index as usize);
            }

            let step_data = self.inner.next_step_samples()?;
            let combined =
                self.combine_step_data(&step_data, self.last_next_series_call_index as usize)?;
            self.last_next_step_samples_call_index += 1;
            let buffered = clone_buffered_for_storage(&combined, &self.tracker)?;
            if let Ok(mut buffer) = self.buffer.lock() {
                buffer.append(
                    buffered,
                    self.last_next_series_call_index as usize,
                    self.last_next_step_samples_call_index as usize,
                );
            }
            last_step_data = combined;
        }
        Ok(last_step_data)
    }

    fn next_series(&mut self, consumer_index: usize) -> Result<(), Error> {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err(Error::from("unknown duplication consumer"));
        };
        if consumer.finished_reading_called {
            return Err(
                "consumer has already had FinishedReading called, can't advance to next series"
                    .into(),
            );
        }
        let this_series_index = consumer.next_unfiltered_series_index;
        consumer.current_unfiltered_series_index = this_series_index as isize;
        consumer.advance_to_next_unfiltered_series();
        consumer.current_series_step_index = -1;
        self.release_last_read_samples();
        Ok(())
    }

    fn next_step_samples(&mut self, consumer_index: usize) -> Result<RangeVectorStepData, Error> {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return Err(Error::from("unknown duplication consumer"));
        };
        let series_index = consumer.current_unfiltered_series_index;
        if series_index < 0 {
            return Err(Error::from(
                "NextSeries must be called before NextStepSamples",
            ));
        }
        consumer.current_series_step_index += 1;
        let step_index = consumer.current_series_step_index;
        if step_index >= self.time_range.step_count as isize {
            return Err(EOS);
        }
        self.release_last_read_samples();
        self.last_returned_series_index = series_index;
        self.last_returned_step_samples_index = step_index;

        let (buffered, present) = match self.buffer.lock() {
            Ok(buffer) => buffer.get_if_present(series_index as usize, step_index as usize),
            Err(_) => (BufferedRangeVectorStepData::default(), false),
        };
        if present {
            let mut step_data = buffered.step_data.clone();
            self.update_dirty_views(series_index as usize, &mut step_data);
            return Ok(step_data);
        }

        let is_last_consumer_of_series =
            !self.any_consumer_will_read_series(series_index as usize, Some(consumer_index));
        if is_last_consumer_of_series {
            if series_index > 0 {
                self.buffer_up_to_and_including(
                    series_index as usize - 1,
                    self.time_range.step_count - 1,
                )?;
            }
            while self.last_next_series_call_index < series_index {
                self.inner.next_series()?;
                self.last_next_series_call_index += 1;
                self.last_next_step_samples_call_index = -1;
            }
            let data = self.inner.next_step_samples()?;
            self.last_next_step_samples_call_index += 1;
            return Ok(data);
        }

        let mut buffered =
            self.buffer_up_to_and_including(series_index as usize, step_index as usize)?;
        self.update_dirty_views(series_index as usize, &mut buffered.step_data);
        Ok(buffered.step_data)
    }

    fn release_all_buffered_data(&mut self) {
        release_metadata(&mut self.series_metadata, &self.tracker);
        if let Ok(mut buffer) = self.buffer.lock() {
            buffer.clear();
        }
    }

    fn earliest_series_index_still_to_return(&self) -> isize {
        let mut index = isize::MAX;
        for consumer in &self.consumers {
            if consumer.finished_reading_called {
                continue;
            }
            let mut current = consumer.current_unfiltered_series_index;
            if consumer.has_read_all_steps_for_current_series(self.time_range.step_count) {
                current = consumer.next_unfiltered_series_index as isize;
            }
            index = index.min(current);
        }
        index
    }

    fn all_open_consumers_have_no_filters(&self) -> bool {
        self.consumers
            .iter()
            .filter(|consumer| !consumer.finished_reading_called)
            .all(|consumer| !consumer.subset.applicable())
    }

    fn release_buffered_data(&mut self, consumer_index: usize) {
        let Some(consumer) = self.consumers.get_mut(consumer_index) else {
            return;
        };
        if consumer.finished_reading_called {
            return;
        }
        consumer.finished_reading_called = true;

        if self.all_consumers_finished_reading() {
            self.release_all_buffered_data();
            for consumer in &mut self.consumers {
                consumer.subset.close(&self.tracker);
            }
            return;
        }

        let buffer_empty = self
            .buffer
            .lock()
            .map(|buffer| buffer.size() == 0)
            .unwrap_or(true);
        if buffer_empty {
            if let Some(consumer) = self.consumers.get_mut(consumer_index) {
                consumer.subset.close(&self.tracker);
            }
            return;
        }

        let earliest = self.earliest_series_index_still_to_return();
        let all_open_without_filters = self.all_open_consumers_have_no_filters();
        let mut last_index_to_check = self.last_next_series_call_index;
        if all_open_without_filters {
            last_index_to_check = earliest.saturating_sub(1);
        }

        if let Some(consumer) = self.consumers.get_mut(consumer_index) {
            if consumer.current_unfiltered_series_index == -1 {
                consumer.current_unfiltered_series_index = 0;
            }
        }

        loop {
            let buffer_size = self.buffer.lock().map(|buffer| buffer.size()).unwrap_or(0);
            let current = self
                .consumers
                .get(consumer_index)
                .map(|consumer| consumer.current_unfiltered_series_index)
                .unwrap_or(-1);
            if buffer_size == 0 || current > last_index_to_check {
                break;
            }

            let this_series_index = current as usize;
            if let Some(consumer) = self.consumers.get_mut(consumer_index) {
                consumer.current_unfiltered_series_index += 1;
            }

            if (this_series_index as isize) < earliest {
                if let Ok(mut buffer) = self.buffer.lock() {
                    buffer.remove_all_steps_for_series_if_present(this_series_index);
                }
                continue;
            }

            let consumer = self.consumers.get(consumer_index);
            let has_filters = consumer.is_some_and(|consumer| consumer.subset.applicable());
            let needs_series = consumer.is_some_and(|consumer| {
                consumer
                    .subset
                    .unfiltered_series_bitmap
                    .get(this_series_index)
                    .copied()
                    .unwrap_or(false)
            });
            if has_filters && !needs_series {
                continue;
            }
            if !self.any_consumer_will_read_series(this_series_index, None) {
                if let Ok(mut buffer) = self.buffer.lock() {
                    buffer.remove_all_steps_for_series_if_present(this_series_index);
                }
            }
        }

        if let Some(consumer) = self.consumers.get_mut(consumer_index) {
            consumer.subset.close(&self.tracker);
        }
    }
}

fn clone_buffered_for_storage(
    data: &BufferedRangeVectorStepData,
    tracker: &MemoryConsumptionTracker,
) -> Result<BufferedRangeVectorStepData, Error> {
    data.clone_with_tracker(tracker)
}

pub struct RangeVectorDuplicationBuffer {
    state: Arc<Mutex<RangeVectorDuplicationBufferState>>,
}

impl RangeVectorDuplicationBuffer {
    pub fn new(
        inner: Box<dyn RangeVectorOperator>,
        tracker: Arc<MemoryConsumptionTracker>,
        time_range: QueryTimeRange,
    ) -> Self {
        let buffer =
            RangeVectorSeriesDataRingBuffer::new(time_range.step_count, Arc::clone(&tracker));
        Self {
            state: Arc::new(Mutex::new(RangeVectorDuplicationBufferState {
                inner,
                tracker,
                time_range,
                series_metadata: Vec::new(),
                series_metadata_count: 0,
                consumers: Vec::new(),
                last_returned_series_index: -1,
                last_returned_step_samples_index: -1,
                last_next_series_call_index: -1,
                last_next_step_samples_call_index: -1,
                buffer: Arc::new(Mutex::new(buffer)),
                prepare_called: false,
                after_prepare_called: false,
                stats: None,
                annotations: None,
            })),
        }
    }

    pub fn add_consumer(&self) -> RangeVectorDuplicationConsumer {
        let index = self
            .state
            .lock()
            .map(|mut state| {
                let index = state.consumers.len();
                state.consumers.push(RangeConsumerState::new());
                index
            })
            .unwrap_or(usize::MAX);
        RangeVectorDuplicationConsumer {
            state: Arc::clone(&self.state),
            index,
        }
    }

    pub fn buffer_size(&self) -> usize {
        self.state
            .lock()
            .ok()
            .and_then(|state| state.buffer.lock().ok().map(|buffer| buffer.size()))
            .unwrap_or(0)
    }

    pub fn buffer_capacity(&self) -> usize {
        self.state
            .lock()
            .ok()
            .and_then(|state| {
                state
                    .buffer
                    .lock()
                    .ok()
                    .map(|buffer| buffer.series_step_data.capacity())
            })
            .unwrap_or(0)
    }
}

#[derive(Clone)]
pub struct RangeVectorDuplicationConsumer {
    state: Arc<Mutex<RangeVectorDuplicationBufferState>>,
    index: usize,
}

impl RangeVectorDuplicationConsumer {
    pub fn set_filters(&mut self, filters: Vec<LabelMatcher>, subset_index: usize) {
        if let Ok(mut state) = self.state.lock() {
            if let Some(consumer) = state.consumers.get_mut(self.index) {
                consumer.subset.filters = filters;
                consumer.subset.subset_index = subset_index;
            }
        }
    }

    pub fn set_filters_from_prometheus(
        &mut self,
        filters: &[mimir_tsdb::matcher::LabelMatcher],
        subset_index: usize,
    ) {
        let filters = filters
            .iter()
            .map(|matcher| {
                let match_type = match matcher.match_type {
                    mimir_tsdb::matcher::MatchType::Equal => {
                        crate::optimize::plan::model::MatcherType::Equal
                    }
                    mimir_tsdb::matcher::MatchType::NotEqual => {
                        crate::optimize::plan::model::MatcherType::NotEqual
                    }
                    mimir_tsdb::matcher::MatchType::RegexMatch => {
                        crate::optimize::plan::model::MatcherType::Regexp
                    }
                    mimir_tsdb::matcher::MatchType::RegexNotMatch => {
                        crate::optimize::plan::model::MatcherType::NotRegexp
                    }
                };
                LabelMatcher::new(matcher.name.clone(), match_type, matcher.value.clone())
            })
            .collect();
        self.set_filters(filters, subset_index);
    }

    pub fn series_metadata(
        &self,
        matchers: &[crate::types::Matcher],
    ) -> Result<Vec<SeriesMetadata>, Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        if state.series_metadata_count == 0 {
            let mut inner_matchers = matchers.to_vec();
            if state.consumers.len() == 1 {
                if let Some(consumer) = state.consumers.get(self.index) {
                    inner_matchers
                        .extend(consumer.subset.filters.iter().map(model_matcher_to_types));
                }
            } else {
                inner_matchers.clear();
            }
            let tracker = Arc::clone(&state.tracker);
            state.series_metadata = state.inner.series_metadata(&inner_matchers, tracker)?;
            let tracker = Arc::clone(&state.tracker);
            let metadata = state.series_metadata.clone();
            for consumer in &mut state.consumers {
                let next = consumer.subset.compute_filter_bitmap(&metadata, &tracker)?;
                consumer.next_unfiltered_series_index = next;
            }
        }
        state.series_metadata_count += 1;
        let is_last = state.series_metadata_count == state.consumers.len();
        let subset = state
            .consumers
            .get(self.index)
            .map(|consumer| consumer.subset.clone())
            .unwrap_or_default();
        if is_last && !subset.applicable() {
            return Ok(std::mem::take(&mut state.series_metadata));
        }
        let filtered = apply_filtering(&state.series_metadata, &subset, is_last, &state.tracker)?;
        if is_last {
            let tracker = Arc::clone(&state.tracker);
            let mut metadata = std::mem::take(&mut state.series_metadata);
            release_metadata(&mut metadata, &tracker);
        }
        Ok(filtered)
    }

    pub fn next_series(&self) -> Result<(), Error> {
        self.state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?
            .next_series(self.index)
    }

    pub fn next_step_samples(&self) -> Result<RangeVectorStepData, Error> {
        self.state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?
            .next_step_samples(self.index)
    }

    pub fn finished_reading(&self) -> Result<(), Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        if state
            .consumers
            .get(self.index)
            .is_some_and(|consumer| consumer.finished_reading_called)
        {
            return Ok(());
        }
        state.release_buffered_data(self.index);
        if !state.all_consumers_finished_reading() {
            return Ok(());
        }
        state.inner.finished_reading()
    }

    pub fn close(&self) {
        let Ok(mut state) = self.state.lock() else {
            return;
        };
        let Some(consumer) = state.consumers.get(self.index) else {
            return;
        };
        if consumer.closed {
            return;
        }
        state.release_buffered_data(self.index);
        if let Some(consumer) = state.consumers.get_mut(self.index) {
            consumer.closed = true;
        }
        if !state.all_consumers_closed() {
            return;
        }
        state.inner.close();
        if let Some(stats) = &mut state.stats {
            stats.close();
        }
        state.stats = None;
        state.annotations = None;
    }

    pub fn finalize(&self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        if !state.all_consumers_finished_reading() {
            return Err(
                "RangeVectorDuplicationBuffer: cannot finalize when one or more consumers have not had FinishedReading called"
                    .into(),
            );
        }
        if state
            .consumers
            .get(self.index)
            .is_some_and(|consumer| consumer.finalized)
        {
            return Err(
                "RangeVectorDuplicationBuffer: cannot finalize the same consumer twice".into(),
            );
        }
        if state.stats.is_none() {
            let (stats, annotations) = state.inner.finalize()?;
            state.stats = Some(stats);
            state.annotations = Some(annotations);
        }
        if let Some(consumer) = state.consumers.get_mut(self.index) {
            consumer.finalized = true;
        }
        let all_finalized = state.all_consumers_finalized();
        let subset = state
            .consumers
            .get(self.index)
            .map(|consumer| consumer.subset.clone());
        let mut stats = if all_finalized {
            state.stats.take().unwrap_or_else(|| {
                OperatorEvaluationStats::new(state.time_range, 0, Default::default())
            })
        } else {
            state
                .stats
                .as_ref()
                .map(|stats| stats.clone_stats())
                .transpose()?
                .unwrap_or_else(|| {
                    OperatorEvaluationStats::new(state.time_range, 0, Default::default())
                })
        };
        let annotations = if all_finalized {
            state.annotations.take().unwrap_or_default()
        } else {
            state.annotations.clone().unwrap_or_default()
        };
        if let Some(subset) = subset {
            if subset.applicable() {
                if !stats.has_subsets() {
                    stats.close();
                    return Ok((
                        OperatorEvaluationStats::new(state.time_range, 0, Default::default()),
                        annotations,
                    ));
                }
                stats.use_subset(subset.subset_index);
            } else {
                stats.remove_all_subsets();
            }
        }
        Ok((stats, annotations))
    }
}

impl Operator for RangeVectorDuplicationConsumer {
    fn expression_position(&self) -> mimir_promql::posrange::PositionRange {
        self.state
            .lock()
            .ok()
            .map(|state| state.inner.expression_position())
            .unwrap_or_default()
    }

    fn close(&mut self) {
        RangeVectorDuplicationConsumer::close(self);
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        if state.prepare_called {
            return Ok(());
        }
        state.prepare_called = true;
        state.inner.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::from("duplication buffer lock poisoned"))?;
        if state.after_prepare_called {
            return Ok(());
        }
        state.after_prepare_called = true;
        state.inner.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        RangeVectorDuplicationConsumer::finished_reading(self)
    }

    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        RangeVectorDuplicationConsumer::finalize(self)
    }
}

impl SeriesOperator for RangeVectorDuplicationConsumer {
    fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
        _tracker: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        RangeVectorDuplicationConsumer::series_metadata(self, matchers)
    }
}

impl RangeVectorOperator for RangeVectorDuplicationConsumer {
    fn next_series(&mut self) -> Result<(), Error> {
        RangeVectorDuplicationConsumer::next_series(self)
    }

    fn next_step_samples(&mut self) -> Result<RangeVectorStepData, Error> {
        RangeVectorDuplicationConsumer::next_step_samples(self)
    }
}
