//! Ported from github.com/grafana/mimir/pkg/streamingpromql/types/fpoint_ring_buffer.go
//! and hpoint_ring_buffer.go.

use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;

use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::chunkenc::FloatHistogram;

use crate::types::data::{FPoint, HPoint};
use crate::types::pool::{get_fpoint_slice, get_hpoint_slice, put_fpoint_slice, put_hpoint_slice};

#[derive(Clone, Debug, Default)]
pub struct RingStorage<T> {
    points: Vec<T>,
}

/// Owned: single-owner storage, no atomics on mutation. Shared: promoted only when a view
/// is created, so views can hold a snapshot.
#[derive(Clone, Debug)]
enum RingBacking<T> {
    Owned(Vec<T>),
    Shared(Arc<RingStorage<T>>),
}

impl<T> Default for RingBacking<T> {
    fn default() -> Self {
        Self::Owned(Vec::new())
    }
}

impl<T: Clone> Deref for RingBacking<T> {
    type Target = Vec<T>;

    #[inline]
    fn deref(&self) -> &Vec<T> {
        match self {
            Self::Owned(v) => v,
            Self::Shared(a) => &a.points,
        }
    }
}

impl<T: Clone> DerefMut for RingBacking<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Vec<T> {
        match self {
            Self::Owned(v) => v,
            Self::Shared(a) => &mut Arc::make_mut(a).points,
        }
    }
}

impl<T: Clone> RingBacking<T> {
    #[inline]
    fn set(&mut self, points: Vec<T>) {
        *self = Self::Owned(points);
    }

    fn share(&mut self) -> Arc<RingStorage<T>> {
        if let Self::Owned(v) = self {
            let points = std::mem::take(v);
            *self = Self::Shared(Arc::new(RingStorage { points }));
        }
        match self {
            Self::Shared(a) => Arc::clone(a),
            Self::Owned(_) => unreachable!(),
        }
    }

    fn try_demote(&mut self) -> bool {
        match std::mem::take(self) {
            Self::Shared(arc) => match Arc::try_unwrap(arc) {
                Ok(storage) => {
                    *self = Self::Owned(storage.points);
                    true
                }
                Err(arc) => {
                    *self = Self::Shared(arc);
                    false
                }
            },
            owned => {
                *self = owned;
                false
            }
        }
    }
}

fn shared_dirty(dirty: &mut Option<Arc<AtomicI64>>, generation: i64) -> Arc<AtomicI64> {
    Arc::clone(dirty.get_or_insert_with(|| Arc::new(AtomicI64::new(generation))))
}

#[derive(Clone, Debug)]
pub struct FPointRingBuffer {
    backing: RingBacking<FPoint>,
    pub(crate) first_index: usize,
    pub(crate) size: usize,
    pub(crate) generation: i64,
    dirty_generation: Option<Arc<AtomicI64>>,
    is_monotonic_non_decreasing: bool,
}

impl FPointRingBuffer {
    pub fn new(_tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            backing: RingBacking::default(),
            first_index: 0,
            size: 0,
            generation: 0,
            dirty_generation: None,
            is_monotonic_non_decreasing: true,
        }
    }

    fn bump_generation(&mut self) {
        self.generation += 1;
        if let Some(dg) = &self.dirty_generation {
            dg.store(self.generation, Ordering::Relaxed);
        }
    }

    fn points_vec(&self) -> &Vec<FPoint> {
        &self.backing
    }

    fn points_mut(&mut self) -> &mut Vec<FPoint> {
        &mut self.backing
    }

    fn replace_points(&mut self, points: Vec<FPoint>, tracker: &MemoryConsumptionTracker) {
        let mut old = std::mem::take(self.points_mut());
        put_fpoint_slice(&mut old, tracker);
        *self.points_mut() = points;
        self.bump_generation();
    }
    fn point_at_internal(&self, position: usize) -> FPoint {
        let points = self.points_vec();
        points[(self.first_index + position) & (points.len() - 1)]
    }

    fn resize_if_required(
        &mut self,
        additional_points: usize,
        appending_at_start: bool,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        let new_requested_size = self.size + additional_points;
        if new_requested_size <= self.backing.len() {
            return Ok(());
        }
        let new_size = new_requested_size
            .checked_next_power_of_two()
            .unwrap_or(2)
            .max(2);
        let mut new_slice = get_fpoint_slice(new_size, tracker)?;
        if !crate::types::pool::is_power_of_two(new_slice.capacity()) {
            return Err(format!(
                "pool returned slice of capacity {} (requested {}), but wanted a power of two",
                new_slice.capacity(),
                new_size
            )
            .into());
        }
        new_slice.resize(new_slice.capacity(), FPoint::default());
        let old_len = self.backing.len();
        let mut points_at_end = old_len.saturating_sub(self.first_index);
        let mut head_offset = 0;
        let mut new_first_index = 0;
        if appending_at_start {
            head_offset += additional_points;
            points_at_end += additional_points;
            new_first_index += additional_points;
        }
        if old_len > 0 {
            for i in 0..(old_len - self.first_index) {
                new_slice[head_offset + i] = self.backing[self.first_index + i];
            }
            let mask = old_len - 1;
            let wrapped_end = (self.first_index + self.size) & mask;
            new_slice[points_at_end..points_at_end + wrapped_end]
                .copy_from_slice(&self.backing[..wrapped_end]);
        }
        self.first_index = new_first_index;
        self.replace_points(new_slice, tracker);
        Ok(())
    }

    pub fn discard_points_at_or_before(&mut self, t: i64) {
        let mut discarded = false;
        while self.size > 0 && self.points_vec()[self.first_index].t <= t {
            discarded = true;
            self.first_index += 1;
            self.size -= 1;
            if self.first_index >= self.backing.len() {
                self.first_index = 0;
            }
        }
        if discarded {
            self.bump_generation();
        }
        if self.size == 0 {
            self.first_index = 0;
        }
    }

    pub fn remove_last(&mut self) {
        if self.size > 0 {
            self.bump_generation();
            self.size -= 1;
        }
    }

    pub fn remove_first(&mut self) {
        if self.size > 0 {
            self.bump_generation();
            self.first_index += 1;
            self.size -= 1;
            if self.first_index >= self.backing.len() {
                self.first_index = 0;
            }
        }
    }

    pub fn replace_last(
        &mut self,
        point: FPoint,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        if self.size == 0 {
            return Err(
                "unable to replace point to the tail of the buffer - current buffer is empty"
                    .into(),
            );
        }
        let idx = (self.first_index + self.size - 1) & (self.points_vec().len() - 1);
        self.points_mut()[idx] = point;
        self.is_monotonic_non_decreasing = false;
        self.bump_generation();
        let _ = tracker;
        Ok(())
    }

    pub fn replace_first(
        &mut self,
        point: FPoint,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        if self.size == 0 {
            return Err(
                "unable to replace point to the head of the buffer - current buffer is empty"
                    .into(),
            );
        }
        let index = self.first_index;
        self.points_mut()[index] = point;
        self.is_monotonic_non_decreasing = false;
        self.bump_generation();
        let _ = tracker;
        Ok(())
    }

    pub fn append_at_start(
        &mut self,
        point: FPoint,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        self.resize_if_required(1, true, tracker)?;
        let first_index = self.first_index;
        self.first_index =
            (first_index + self.points_vec().len() - 1) & (self.points_vec().len() - 1);
        let index = self.first_index;
        self.points_mut()[index] = point;
        self.size += 1;
        self.is_monotonic_non_decreasing = false;
        self.bump_generation();
        Ok(())
    }

    pub fn append(
        &mut self,
        point: FPoint,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        if self.size == self.backing.len() {
            self.resize_if_required(1, false, tracker)?;
        }
        if self.is_monotonic_non_decreasing {
            let monotonic = if self.size == 0 {
                !point.f.is_nan()
            } else {
                point.f >= self.point_at_internal(self.size - 1).f
            };
            if !monotonic {
                self.is_monotonic_non_decreasing = false;
            }
        }
        let next_index = (self.first_index + self.size) & (self.points_vec().len() - 1);
        self.points_mut()[next_index] = point;
        self.size += 1;
        Ok(())
    }

    pub fn append_slice(
        &mut self,
        points: &[FPoint],
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        if points.is_empty() {
            return Ok(());
        }
        self.resize_if_required(points.len(), false, tracker)?;
        self.is_monotonic_non_decreasing = false;
        for point in points {
            let next_index = (self.first_index + self.size) & (self.backing.len() - 1);
            self.backing[next_index] = *point;
            self.size += 1;
        }
        Ok(())
    }

    fn make_view(&mut self, offset: usize, size: usize, generation: i64) -> FPointRingBufferView {
        let storage = self.backing.share();
        let dirty_generation = shared_dirty(&mut self.dirty_generation, self.generation);
        FPointRingBufferView {
            storage,
            offset,
            size,
            base_index: self.first_index,
            generation,
            dirty_generation,
        }
    }

    pub fn empty_view(&self) -> FPointRingBufferView {
        FPointRingBufferView {
            storage: Arc::new(RingStorage::default()),
            offset: 0,
            size: 0,
            base_index: self.first_index,
            generation: -1,
            dirty_generation: Arc::new(AtomicI64::new(0)),
        }
    }

    pub fn view_until_searching_forwards(
        &mut self,
        max_t: i64,
        _existing: Option<FPointRingBufferView>,
    ) -> FPointRingBufferView {
        let mut size = 0;
        while size < self.size && self.point_at_internal(size).t <= max_t {
            size += 1;
        }
        self.make_view(0, size, self.generation)
    }

    pub fn view_all(&mut self, _existing: Option<FPointRingBufferView>) -> FPointRingBufferView {
        self.make_view(0, self.size, self.generation)
    }

    pub fn view_until_searching_backwards(
        &mut self,
        max_t: i64,
        _existing: Option<FPointRingBufferView>,
    ) -> FPointRingBufferView {
        let mut next_position_to_check = self.size as isize - 1;
        while next_position_to_check >= 0
            && self.point_at_internal(next_position_to_check as usize).t > max_t
        {
            next_position_to_check -= 1;
        }
        self.make_view(0, (next_position_to_check + 1) as usize, self.generation)
    }

    pub fn view_between_searching_backwards(
        &mut self,
        min_t: i64,
        max_t: i64,
        _existing: Option<FPointRingBufferView>,
    ) -> FPointRingBufferView {
        if self.size == 0 || self.last().t < min_t {
            return self.make_view(0, 0, self.generation);
        }
        let mut start = self.size as isize - 1;
        while start >= 0 && self.point_at_internal(start as usize).t > min_t {
            start -= 1;
        }
        let mut end = self.size as isize - 1;
        while end >= 0 && self.point_at_internal(end as usize).t > max_t {
            end -= 1;
        }
        self.make_view(
            (start + 1) as usize,
            (end - start) as usize,
            self.generation,
        )
    }

    pub fn point_at(&self, position: usize) -> FPoint {
        self.point_at_internal(position)
    }

    pub fn last(&self) -> FPoint {
        self.point_at_internal(self.size - 1)
    }

    pub fn count(&self) -> usize {
        self.size
    }

    pub fn points(&self) -> &[FPoint] {
        &self.backing
    }

    pub fn first_index(&self) -> usize {
        self.first_index
    }

    #[inline]
    pub fn is_monotonic_non_decreasing(&self) -> bool {
        self.is_monotonic_non_decreasing
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn count_until(&self, max_t: i64) -> usize {
        let mut count = self.size;
        while count > 0 && self.point_at_internal(count - 1).t > max_t {
            count -= 1;
        }
        count
    }

    pub fn count_between(&self, min_t: i64, max_t: i64) -> usize {
        let count_to_max_t = self.count_until(max_t);
        self.count_between_with_end(min_t, count_to_max_t)
    }

    /// Counts points in (min_t, ...] among the first `count_to_max_t` points, searching backwards.
    #[inline]
    pub fn count_between_with_end(&self, min_t: i64, count_to_max_t: usize) -> usize {
        let mut start = count_to_max_t;
        while start > 0 && self.point_at_internal(start - 1).t > min_t {
            start -= 1;
        }
        count_to_max_t - start
    }

    pub fn slices_of(&self, size: usize) -> (&[FPoint], &[FPoint]) {
        if size == 0 {
            return (&[], &[]);
        }
        let points = &self.backing;
        let start_index = self.first_index & (points.len() - 1);
        let end_of_head_segment = start_index + size;
        if end_of_head_segment > points.len() {
            (
                &points[start_index..],
                &points[..end_of_head_segment - points.len()],
            )
        } else {
            (&points[start_index..end_of_head_segment], &[])
        }
    }

    /// Arc-free equivalent of `view_until_searching_backwards(max_t).points()`.
    pub fn slices_until_searching_backwards(&self, max_t: i64) -> (&[FPoint], &[FPoint]) {
        self.slices_of(self.count_until(max_t))
    }

    /// Arc-free equivalent of `view_all().points()`.
    pub fn slices_all(&self) -> (&[FPoint], &[FPoint]) {
        self.slices_of(self.size)
    }

    pub fn reset(&mut self) {
        self.bump_generation();
        self.first_index = 0;
        self.size = 0;
        self.is_monotonic_non_decreasing = true;
        if self.backing.try_demote() {
            self.dirty_generation = None;
        }
    }

    pub fn release(&mut self, tracker: &MemoryConsumptionTracker) {
        self.reset();
        put_fpoint_slice(&mut self.backing, tracker);
    }

    pub fn use_slice(
        &mut self,
        mut points: Vec<FPoint>,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        if !crate::types::pool::is_power_of_two(points.capacity()) {
            return Err(format!(
                "slice capacity must be a power of two, but is {}",
                points.capacity()
            )
            .into());
        }
        put_fpoint_slice(&mut self.backing, tracker);
        self.bump_generation();
        let size = points.len();
        self.is_monotonic_non_decreasing = false;
        points.resize(points.capacity(), FPoint::default());
        self.backing.set(points);
        self.first_index = 0;
        self.size = size;
        Ok(())
    }

    pub fn use_points(
        &mut self,
        mut points: Vec<FPoint>,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        let len = points.len();
        if points.capacity() < len {
            return Err("slice capacity is less than its length".into());
        }
        if !crate::types::pool::is_power_of_two(points.capacity()) {
            return Err(format!(
                "slice capacity must be a power of two, but is {}",
                points.capacity()
            )
            .into());
        }
        put_fpoint_slice(&mut self.backing, tracker);
        self.bump_generation();
        self.is_monotonic_non_decreasing = false;
        points.resize(points.capacity(), FPoint::default());
        self.backing.set(points);
        self.first_index = 0;
        self.size = len;
        Ok(())
    }

    pub fn close(&mut self, tracker: &MemoryConsumptionTracker) {
        put_fpoint_slice(&mut self.backing, tracker);
    }
}

#[derive(Clone, Debug)]
pub struct FPointRingBufferView {
    storage: Arc<RingStorage<FPoint>>,
    offset: usize,
    size: usize,
    base_index: usize,
    generation: i64,
    dirty_generation: Arc<AtomicI64>,
}

impl FPointRingBufferView {
    pub fn is_dirty(&self) -> bool {
        self.generation != self.dirty_generation.load(Ordering::Relaxed)
    }

    pub fn points(&self) -> (&[FPoint], &[FPoint]) {
        if self.size == 0 {
            return (&[], &[]);
        }
        let points = &self.storage.points;
        let start_index = (self.base_index + self.offset) & (points.len() - 1);
        let end_of_head_segment = start_index + self.size;
        if end_of_head_segment > points.len() {
            let end_of_tail_segment = end_of_head_segment - points.len();
            (&points[start_index..], &points[..end_of_tail_segment])
        } else {
            (&points[start_index..end_of_head_segment], &[])
        }
    }

    pub fn copy_points(
        &self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<Vec<FPoint>, crate::types::operator::Error> {
        if self.size == 0 {
            return Ok(Vec::new());
        }
        let (head, tail) = self.points();
        let mut combined = get_fpoint_slice(head.len() + tail.len(), tracker)?;
        combined.extend_from_slice(head);
        combined.extend_from_slice(tail);
        Ok(combined)
    }

    pub fn copy_points_untracked(&self) -> Result<Vec<FPoint>, crate::types::operator::Error> {
        if self.size == 0 {
            return Ok(Vec::new());
        }
        let (head, tail) = self.points();
        Ok([head, tail].concat())
    }

    pub fn for_each(&self, mut f: impl FnMut(FPoint)) {
        for i in 0..self.size {
            f(self.point_at(i));
        }
    }

    pub fn first(&self) -> FPoint {
        if self.size == 0 {
            panic!("Can't get first element of empty buffer");
        }
        self.point_at(0)
    }

    pub fn last(&self) -> Option<FPoint> {
        if self.size == 0 {
            None
        } else {
            Some(self.point_at(self.size - 1))
        }
    }

    pub fn count(&self) -> usize {
        self.size
    }

    pub fn any(&self) -> bool {
        self.size != 0
    }

    pub fn point_at(&self, i: usize) -> FPoint {
        if i >= self.size {
            panic!(
                "PointAt(): out of range, requested index {i} but have length {}",
                self.size
            );
        }
        let points = &self.storage.points;
        points[(self.base_index + self.offset + i) & (points.len() - 1)]
    }

    pub fn clone_view(
        &self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(Self, FPointRingBuffer), crate::types::operator::Error> {
        if self.size == 0 {
            return Ok((
                FPointRingBufferView {
                    storage: Arc::new(RingStorage::default()),
                    offset: 0,
                    size: 0,
                    base_index: 0,
                    generation: 0,
                    dirty_generation: Arc::new(AtomicI64::new(0)),
                },
                FPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited())),
            ));
        }
        let points = self.copy_points(tracker)?;
        let mut buffer = FPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited()));
        buffer.use_points(points, tracker)?;
        buffer.generation = self.generation;
        buffer.dirty_generation = Some(Arc::new(AtomicI64::new(self.generation)));
        let view = buffer.view_all(None);
        Ok((view, buffer))
    }
}

#[derive(Clone, Debug)]
pub struct HPointRingBuffer {
    backing: RingBacking<HPoint>,
    pub(crate) first_index: usize,
    pub(crate) size: usize,
    pub(crate) generation: i64,
    dirty_generation: Option<Arc<AtomicI64>>,
}

impl HPointRingBuffer {
    pub fn new(_tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            backing: RingBacking::default(),
            first_index: 0,
            size: 0,
            generation: 0,
            dirty_generation: None,
        }
    }

    fn bump_generation(&mut self) {
        self.generation += 1;
        if let Some(dg) = &self.dirty_generation {
            dg.store(self.generation, Ordering::Relaxed);
        }
    }

    fn points_vec(&self) -> &Vec<HPoint> {
        &self.backing
    }

    #[inline]
    fn point_ref_internal(&self, position: usize) -> &HPoint {
        let points = self.points_vec();
        &points[(self.first_index + position) & (points.len() - 1)]
    }

    fn point_at_internal(&self, position: usize) -> HPoint {
        self.point_ref_internal(position).clone()
    }

    pub fn discard_points_at_or_before(&mut self, t: i64) {
        let mut discarded = false;
        while self.size > 0 && self.points_vec()[self.first_index].t <= t {
            discarded = true;
            self.first_index += 1;
            self.size -= 1;
            if self.first_index >= self.backing.len() {
                self.first_index = 0;
            }
        }
        if discarded {
            self.bump_generation();
        }
        if self.size == 0 {
            self.first_index = 0;
        }
    }

    pub fn remove_first(&mut self) {
        if self.size > 0 {
            self.bump_generation();
            self.first_index += 1;
            self.size -= 1;
            if self.first_index >= self.backing.len() {
                self.first_index = 0;
            }
        }
    }

    pub fn append(
        &mut self,
        point: HPoint,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        let index = self.next_point(tracker)?;
        self.points_mut()[index] = point;
        self.bump_generation();
        Ok(())
    }

    fn make_view(&mut self, offset: usize, size: usize, generation: i64) -> HPointRingBufferView {
        let storage = self.backing.share();
        let dirty_generation = shared_dirty(&mut self.dirty_generation, self.generation);
        HPointRingBufferView {
            storage,
            offset,
            size,
            base_index: self.first_index,
            generation,
            dirty_generation,
        }
    }

    pub fn empty_view(&self) -> HPointRingBufferView {
        HPointRingBufferView {
            storage: Arc::new(RingStorage::default()),
            offset: 0,
            size: 0,
            base_index: self.first_index,
            generation: -1,
            dirty_generation: Arc::new(AtomicI64::new(0)),
        }
    }

    pub fn view_until_searching_forwards(
        &mut self,
        max_t: i64,
        _existing: Option<HPointRingBufferView>,
    ) -> HPointRingBufferView {
        let mut size = 0;
        while size < self.size && self.point_ref_internal(size).t <= max_t {
            size += 1;
        }
        self.make_view(0, size, self.generation)
    }

    pub fn view_all(&mut self, _existing: Option<HPointRingBufferView>) -> HPointRingBufferView {
        self.make_view(0, self.size, self.generation)
    }

    pub fn view_until_searching_backwards(
        &mut self,
        max_t: i64,
        _existing: Option<HPointRingBufferView>,
    ) -> HPointRingBufferView {
        let mut next_position_to_check = self.size as isize - 1;
        while next_position_to_check >= 0
            && self.point_ref_internal(next_position_to_check as usize).t > max_t
        {
            next_position_to_check -= 1;
        }
        self.make_view(0, (next_position_to_check + 1) as usize, self.generation)
    }

    pub fn view_between_searching_backwards(
        &mut self,
        min_t: i64,
        max_t: i64,
        _existing: Option<HPointRingBufferView>,
    ) -> HPointRingBufferView {
        if self.size == 0 || self.last_t() < min_t {
            return self.make_view(0, 0, self.generation);
        }
        let mut start = self.size as isize - 1;
        while start >= 0 && self.point_ref_internal(start as usize).t > min_t {
            start -= 1;
        }
        let mut end = self.size as isize - 1;
        while end >= 0 && self.point_ref_internal(end as usize).t > max_t {
            end -= 1;
        }
        self.make_view(
            (start + 1) as usize,
            (end - start) as usize,
            self.generation,
        )
    }

    pub fn point_at(&self, position: usize) -> HPoint {
        self.point_at_internal(position)
    }

    pub fn last(&self) -> HPoint {
        self.point_at_internal(self.size - 1)
    }

    #[inline]
    pub fn last_t(&self) -> i64 {
        self.point_ref_internal(self.size - 1).t
    }

    pub fn count(&self) -> usize {
        self.size
    }

    pub fn points(&self) -> &[HPoint] {
        &self.backing
    }

    pub fn points_mut(&mut self) -> &mut [HPoint] {
        &mut self.backing
    }

    pub fn first_index(&self) -> usize {
        self.first_index
    }

    pub fn size(&self) -> usize {
        self.size
    }

    pub fn next_point(
        &mut self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<usize, crate::types::operator::Error> {
        if self.size == self.backing.len() {
            let mut new_size = self.size * 2;
            if new_size == 0 {
                new_size = 2;
            }
            let mut new_slice = get_hpoint_slice(new_size, tracker)?;
            if !crate::types::pool::is_power_of_two(new_slice.capacity()) {
                return Err(format!(
                    "pool returned slice of capacity {} (requested {}), but wanted a power of two",
                    new_slice.capacity(),
                    new_size
                )
                .into());
            }
            new_slice.resize(new_slice.capacity(), HPoint::default());
            for (i, point) in new_slice[..self.size].iter_mut().enumerate() {
                *point = self.backing[(self.first_index + i) & (self.backing.len() - 1)].clone();
            }
            for point in self.backing.iter_mut() {
                *point = HPoint::default();
            }
            put_hpoint_slice(&mut self.backing, tracker);
            self.backing.set(new_slice);
            self.first_index = 0;
            self.bump_generation();
        }
        if self.backing.is_empty() {
            return Err("ring buffer has no backing storage".into());
        }
        let next_index = (self.first_index + self.size) & (self.backing.len() - 1);
        self.size += 1;
        Ok(next_index)
    }

    pub fn remove_last_point(&mut self) {
        if self.size == 0 {
            panic!("There are no points to remove");
        }
        self.bump_generation();
        self.size -= 1;
        if self.size == 0 {
            self.first_index = 0;
        }
    }

    /// Go `HPointRingBuffer.NextPoint()`: reserves the next slot and returns it. The slot still
    /// holds the point it last held (a discarded or removed point), so callers can reuse `h`.
    pub fn next_point_slot(
        &mut self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<&mut HPoint, crate::types::operator::Error> {
        let index = self.next_point(tracker)?;
        self.bump_generation();
        Ok(&mut self.points_mut()[index])
    }

    pub fn count_until(&self, max_t: i64) -> usize {
        let mut count = self.size;
        while count > 0 && self.point_ref_internal(count - 1).t > max_t {
            count -= 1;
        }
        count
    }

    pub fn count_between(&self, min_t: i64, max_t: i64) -> usize {
        let count_to_max_t = self.count_until(max_t);
        let mut start = count_to_max_t;
        while start > 0 && self.point_ref_internal(start - 1).t > min_t {
            start -= 1;
        }
        count_to_max_t - start
    }

    fn slices_of(&self, size: usize) -> (&[HPoint], &[HPoint]) {
        if size == 0 {
            return (&[], &[]);
        }
        let points = &self.backing;
        let start_index = self.first_index & (points.len() - 1);
        let end_of_head_segment = start_index + size;
        if end_of_head_segment > points.len() {
            (
                &points[start_index..],
                &points[..end_of_head_segment - points.len()],
            )
        } else {
            (&points[start_index..end_of_head_segment], &[])
        }
    }

    /// Arc-free equivalent of `view_until_searching_backwards(max_t).points()`.
    pub fn slices_until_searching_backwards(&self, max_t: i64) -> (&[HPoint], &[HPoint]) {
        if self.size == 0 {
            return (&[], &[]);
        }
        self.slices_of(self.count_until(max_t))
    }

    /// Arc-free equivalent of `view_all().points()`.
    pub fn slices_all(&self) -> (&[HPoint], &[HPoint]) {
        if self.size == 0 {
            return (&[], &[]);
        }
        self.slices_of(self.size)
    }

    pub fn reset(&mut self) {
        self.bump_generation();
        self.first_index = 0;
        self.size = 0;
        if self.backing.try_demote() {
            self.dirty_generation = None;
        }
    }

    pub fn release(&mut self, tracker: &MemoryConsumptionTracker) {
        self.reset();
        put_hpoint_slice(&mut self.backing, tracker);
    }

    pub fn use_points(
        &mut self,
        mut points: Vec<HPoint>,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), crate::types::operator::Error> {
        let len = points.len();
        if !crate::types::pool::is_power_of_two(points.capacity()) {
            return Err(format!(
                "slice capacity must be a power of two, but is {}",
                points.capacity()
            )
            .into());
        }
        put_hpoint_slice(&mut self.backing, tracker);
        self.bump_generation();
        points.resize(points.capacity(), HPoint::default());
        self.backing.set(points);
        self.first_index = 0;
        self.size = len;
        Ok(())
    }

    pub fn close(&mut self, tracker: &MemoryConsumptionTracker) {
        put_hpoint_slice(&mut self.backing, tracker);
    }

    pub fn equivalent_float_sample_count_until(&self, max_t: i64) -> i64 {
        let mut count = 0;
        for i in 0..self.size {
            let point = self.point_ref_internal(i);
            if point.t > max_t {
                break;
            }
            count += equivalent_float_sample_count(point.h.as_deref());
        }
        count
    }

    pub fn equivalent_float_sample_count_between(&self, min_t: i64, max_t: i64) -> i64 {
        let mut count = 0;
        for i in 0..self.size {
            let point = self.point_ref_internal(i);
            if point.t > max_t {
                break;
            } else if point.t <= min_t {
                continue;
            }
            count += equivalent_float_sample_count(point.h.as_deref());
        }
        count
    }
}

pub fn equivalent_float_sample_count(histogram: Option<&FloatHistogram>) -> i64 {
    let Some(histogram) = histogram else {
        return 0;
    };
    let size = histogram.size() as i64;
    (size + 8) / 16
}

#[derive(Clone, Debug)]
pub struct HPointRingBufferView {
    storage: Arc<RingStorage<HPoint>>,
    offset: usize,
    size: usize,
    base_index: usize,
    generation: i64,
    dirty_generation: Arc<AtomicI64>,
}

impl HPointRingBufferView {
    pub fn is_dirty(&self) -> bool {
        self.generation != self.dirty_generation.load(Ordering::Relaxed)
    }

    pub fn points(&self) -> (&[HPoint], &[HPoint]) {
        if self.size == 0 {
            return (&[], &[]);
        }
        let points = &self.storage.points;
        let start_index = (self.base_index + self.offset) & (points.len() - 1);
        let end_of_head_segment = start_index + self.size;
        if end_of_head_segment > points.len() {
            let end_of_tail_segment = end_of_head_segment - points.len();
            (&points[start_index..], &points[..end_of_tail_segment])
        } else {
            (&points[start_index..end_of_head_segment], &[])
        }
    }

    pub fn points_in_index_range(&self, first: usize, last: usize) -> (&[HPoint], &[HPoint]) {
        if first > last || last >= self.size {
            panic!("HPointRingBufferView.PointsInIndexRange(): index out of range");
        }
        let points = &self.storage.points;
        let start_index = (self.base_index + self.offset + first) & (points.len() - 1);
        let size = last - first + 1;
        let end_of_head_segment = start_index + size;
        if end_of_head_segment > points.len() {
            let end_of_tail_segment = end_of_head_segment - points.len();
            (&points[start_index..], &points[..end_of_tail_segment])
        } else {
            (&points[start_index..end_of_head_segment], &[])
        }
    }

    pub fn copy_points(
        &self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<Vec<HPoint>, crate::types::operator::Error> {
        if self.size == 0 {
            return Ok(Vec::new());
        }
        let (head, tail) = self.points();
        let mut combined = get_hpoint_slice(head.len() + tail.len(), tracker)?;
        for point in head.iter().chain(tail) {
            combined.push(HPoint {
                t: point.t,
                h: point.h.as_ref().map(|h| Arc::new((**h).clone())),
            });
        }
        Ok(combined)
    }

    pub fn copy_points_untracked(&self) -> Result<Vec<HPoint>, crate::types::operator::Error> {
        if self.size == 0 {
            return Ok(Vec::new());
        }
        let (head, tail) = self.points();
        let mut combined = Vec::with_capacity((head.len() + tail.len()).next_power_of_two());
        for point in head.iter().chain(tail) {
            combined.push(HPoint {
                t: point.t,
                h: point.h.as_ref().map(|h| Arc::new((**h).clone())),
            });
        }
        Ok(combined)
    }

    pub fn for_each(&self, mut f: impl FnMut(HPoint)) {
        for i in 0..self.size {
            f(self.point_at(i));
        }
    }

    pub fn first(&self) -> HPoint {
        if self.size == 0 {
            panic!("Can't get first element of empty buffer");
        }
        self.point_at(0)
    }

    pub fn last(&self) -> Option<HPoint> {
        if self.size == 0 {
            None
        } else {
            Some(self.point_at(self.size - 1))
        }
    }

    pub fn count(&self) -> usize {
        self.size
    }

    pub fn equivalent_float_sample_count(&self) -> i64 {
        let (head, tail) = self.points();
        head.iter()
            .chain(tail)
            .map(|p| equivalent_float_sample_count(p.h.as_deref()))
            .sum()
    }

    pub fn any(&self) -> bool {
        self.size != 0
    }

    pub fn point_at(&self, i: usize) -> HPoint {
        if i >= self.size {
            panic!("HPointRingBufferView.PointAt(): index out of range");
        }
        let points = &self.storage.points;
        points[(self.base_index + self.offset + i) & (points.len() - 1)].clone()
    }

    pub fn clone_view(
        &self,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(Self, HPointRingBuffer), crate::types::operator::Error> {
        if self.size == 0 {
            return Ok((
                HPointRingBufferView {
                    storage: Arc::new(RingStorage::default()),
                    offset: 0,
                    size: 0,
                    base_index: 0,
                    generation: 0,
                    dirty_generation: Arc::new(AtomicI64::new(0)),
                },
                HPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited())),
            ));
        }
        let points = self.copy_points(tracker)?;
        let mut buffer = HPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited()));
        buffer.use_points(points, tracker)?;
        buffer.generation = self.generation;
        buffer.dirty_generation = Some(Arc::new(AtomicI64::new(self.generation)));
        let view = buffer.view_all(None);
        Ok((view, buffer))
    }
}

#[cfg(test)]
mod monotonic_tests {
    use super::*;

    fn buf() -> FPointRingBuffer {
        FPointRingBuffer::new(Arc::new(MemoryConsumptionTracker::unlimited()))
    }

    fn tr() -> MemoryConsumptionTracker {
        MemoryConsumptionTracker::unlimited()
    }

    #[test]
    fn monotonic_tracking() {
        let t = tr();
        let mut b = buf();
        assert!(b.is_monotonic_non_decreasing());
        for (i, v) in [1.0, 1.0, 2.0, 5.0].iter().enumerate() {
            b.append(FPoint::new(i as i64, *v), &t).unwrap();
        }
        assert!(b.is_monotonic_non_decreasing());
        b.append(FPoint::new(10, 3.0), &t).unwrap();
        assert!(!b.is_monotonic_non_decreasing());
        b.reset();
        assert!(b.is_monotonic_non_decreasing());
        b.append(FPoint::new(1, f64::NAN), &t).unwrap();
        assert!(!b.is_monotonic_non_decreasing());
        b.reset();
        b.append(FPoint::new(1, 1.0), &t).unwrap();
        b.append(FPoint::new(2, f64::NAN), &t).unwrap();
        assert!(!b.is_monotonic_non_decreasing());
        b.reset();
        b.append(FPoint::new(1, 1.0), &t).unwrap();
        b.replace_last(FPoint::new(1, 2.0), &t).unwrap();
        assert!(!b.is_monotonic_non_decreasing());
    }

    #[test]
    fn views_keep_snapshot_and_reset_demotes() {
        let t = tr();
        let mut b = buf();
        b.append(FPoint::new(1, 1.0), &t).unwrap();
        b.append(FPoint::new(2, 2.0), &t).unwrap();
        let view = b.view_all(None);
        assert!(!view.is_dirty());
        b.append(FPoint::new(3, 3.0), &t).unwrap();
        b.discard_points_at_or_before(1);
        assert!(view.is_dirty());
        assert_eq!(view.count(), 2);
        assert_eq!(view.first().t, 1);
        drop(view);
        b.reset();
        assert!(matches!(b.backing, RingBacking::Owned(_)));
        assert!(b.dirty_generation.is_none());
        b.append(FPoint::new(5, 1.0), &t).unwrap();
        assert_eq!(b.count(), 1);
    }
}
