//! Ported from github.com/grafana/mimir/pkg/streamingpromql/types/pool.go,
//! limiting_pool.go, and the Prometheus limiter constants.

use std::sync::atomic::{AtomicBool, Ordering};

use mimir_proto::client::streaming::{
    LimitError, MemoryConsumptionSource, MemoryConsumptionTracker,
};
use mimir_tsdb::chunkenc::FloatHistogram;

use crate::types::data::{FPoint, HPoint, SeriesMetadata};

pub const MAX_EXPECTED_SERIES_PER_RESULT: usize = 8_388_608;
pub const MAX_EXPECTED_POINTS_PER_SERIES: usize = 131_072;
pub const F_POINT_SIZE: u64 = 16;
pub const H_POINT_SIZE: u64 = 16 + 288;
pub const VECTOR_SAMPLE_SIZE: u64 = 16;
pub const F64_SIZE: u64 = 8;
pub const INT_SIZE: u64 = 8;
pub const I64_SIZE: u64 = 8;
pub const BOOL_SIZE: u64 = 1;
pub const HISTOGRAM_POINTER_SIZE: u64 = 8;
pub const COUNTER_RESET_HINT_SIZE: u64 = 1;
pub const SERIES_METADATA_SIZE: u64 = 24;

pub static ENABLE_MANGLING_RETURNED_SLICES: AtomicBool = AtomicBool::new(false);

pub fn mangle_i64(_value: i64) -> i64 {
    123_456_789
}

#[allow(clippy::excessive_precision)]
pub fn mangle_f64(_value: f64) -> f64 {
    123_456_789.987_654_321
}

pub fn is_power_of_two(n: usize) -> bool {
    n & n.wrapping_sub(1) == 0
}

fn next_power_of_two(n: usize) -> usize {
    if n <= 1 {
        return 1;
    }
    n.checked_next_power_of_two().unwrap_or(usize::MAX)
}

pub fn append_fpoint_slice(
    pool: &LimitingBucketedPool<FPoint>,
    mut slice: Vec<FPoint>,
    items: &[FPoint],
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<FPoint>, LimitError> {
    pool.append_to_slice(&mut slice, items, tracker)?;
    Ok(slice)
}

pub fn get_fpoint_slice(
    len: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<FPoint>, LimitError> {
    let capacity = next_power_of_two(len.max(1));
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * F_POINT_SIZE,
        MemoryConsumptionSource::FPointSlices,
    )?;
    Ok(Vec::with_capacity(capacity))
}

pub fn put_fpoint_slice(slice: &mut Vec<FPoint>, tracker: &MemoryConsumptionTracker) {
    let mut owned = std::mem::take(slice);
    let capacity = owned.capacity();
    if ENABLE_MANGLING_RETURNED_SLICES.load(Ordering::Relaxed) {
        for point in owned.iter_mut() {
            point.t = mangle_i64(point.t);
            point.f = mangle_f64(point.f);
        }
    }
    owned.clear();
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * F_POINT_SIZE,
            MemoryConsumptionSource::FPointSlices,
        );
    }
}

pub fn get_hpoint_slice(
    len: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<HPoint>, LimitError> {
    let capacity = next_power_of_two(len.max(1));
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * H_POINT_SIZE,
        MemoryConsumptionSource::HPointSlices,
    )?;
    Ok(Vec::with_capacity(capacity))
}

pub fn put_hpoint_slice(slice: &mut Vec<HPoint>, tracker: &MemoryConsumptionTracker) {
    let mut owned = std::mem::take(slice);
    let capacity = owned.capacity();
    if ENABLE_MANGLING_RETURNED_SLICES.load(Ordering::Relaxed) {
        for point in owned.iter_mut() {
            point.t = mangle_i64(point.t);
            point.h = None;
        }
    }
    owned.clear();
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * H_POINT_SIZE,
            MemoryConsumptionSource::HPointSlices,
        );
    }
}

pub fn get_counter_reset_hint_slice(
    len: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<mimir_tsdb::chunkenc::CounterResetHint>, LimitError> {
    if len == 0 {
        return Ok(Vec::new());
    }
    let capacity = next_power_of_two(len);
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * COUNTER_RESET_HINT_SIZE,
        MemoryConsumptionSource::CounterResetHintSlices,
    )?;
    let mut out = Vec::with_capacity(capacity);
    out.resize(
        len,
        mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset,
    );
    Ok(out)
}

pub fn put_counter_reset_hint_slice(
    slice: &mut Vec<mimir_tsdb::chunkenc::CounterResetHint>,
    tracker: &MemoryConsumptionTracker,
) {
    let owned = std::mem::take(slice);
    let capacity = owned.capacity();
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * COUNTER_RESET_HINT_SIZE,
            MemoryConsumptionSource::CounterResetHintSlices,
        );
    }
}

pub fn get_group_pointer_slice(
    len: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<usize>, LimitError> {
    if len == 0 {
        return Ok(Vec::new());
    }
    let capacity = next_power_of_two(len);
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * (std::mem::size_of::<*const ()>() as u64),
        MemoryConsumptionSource::GroupPointerSlices,
    )?;
    Ok(Vec::with_capacity(capacity))
}

pub fn put_group_pointer_slice(slice: &mut Vec<usize>, tracker: &MemoryConsumptionTracker) {
    let owned = std::mem::take(slice);
    let capacity = owned.capacity();
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * (std::mem::size_of::<*const ()>() as u64),
            MemoryConsumptionSource::GroupPointerSlices,
        );
    }
}

pub fn get_bool_slice(
    len: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<bool>, LimitError> {
    let capacity = next_power_of_two(len.max(1));
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * BOOL_SIZE,
        MemoryConsumptionSource::BoolSlices,
    )?;
    Ok(vec![false; capacity])
}

pub fn put_bool_slice(slice: &mut Vec<bool>, tracker: &MemoryConsumptionTracker) {
    let owned = std::mem::take(slice);
    let capacity = owned.len().max(owned.capacity());
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * BOOL_SIZE,
            MemoryConsumptionSource::BoolSlices,
        );
    }
}

pub fn get_int_slice(
    len: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<i64>, LimitError> {
    let capacity = next_power_of_two(len.max(1));
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * I64_SIZE,
        MemoryConsumptionSource::Int64Slices,
    )?;
    Ok(Vec::with_capacity(capacity))
}

pub fn put_int_slice(slice: &mut Vec<i64>, tracker: &MemoryConsumptionTracker) {
    let owned = std::mem::take(slice);
    let capacity = owned.capacity();
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * I64_SIZE,
            MemoryConsumptionSource::Int64Slices,
        );
    }
}

pub fn get_f64_slice(
    len: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<f64>, LimitError> {
    let capacity = next_power_of_two(len.max(1));
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * F64_SIZE,
        MemoryConsumptionSource::Float64Slices,
    )?;
    let mut out = Vec::with_capacity(capacity);
    out.resize(len, 0.0);
    Ok(out)
}

pub fn get_f64_slice_empty(
    min_cap: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<f64>, LimitError> {
    if min_cap == 0 {
        return Ok(Vec::new());
    }
    let capacity = next_power_of_two(min_cap);
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * F64_SIZE,
        MemoryConsumptionSource::Float64Slices,
    )?;
    Ok(Vec::with_capacity(capacity))
}

pub fn push_f64_tracked(
    slice: &mut Vec<f64>,
    value: f64,
    tracker: &MemoryConsumptionTracker,
) -> Result<(), LimitError> {
    let old_cap = slice.capacity();
    if slice.len() == old_cap {
        let new_cap = next_power_of_two((old_cap + 1).max(1));
        tracker.increase_memory_consumption_by_source(
            (new_cap.saturating_sub(old_cap)) as u64 * F64_SIZE,
            MemoryConsumptionSource::Float64Slices,
        )?;
        slice.reserve_exact(new_cap.saturating_sub(slice.len()));
    }
    slice.push(value);
    Ok(())
}

pub fn put_f64_slice(slice: &mut Vec<f64>, tracker: &MemoryConsumptionTracker) {
    let owned = std::mem::take(slice);
    let capacity = owned.capacity();
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * F64_SIZE,
            MemoryConsumptionSource::Float64Slices,
        );
    }
}

pub fn get_histogram_pointer_slice(
    len: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<Option<std::sync::Arc<FloatHistogram>>>, LimitError> {
    let capacity = next_power_of_two(len.max(1));
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * HISTOGRAM_POINTER_SIZE,
        MemoryConsumptionSource::HistogramPointerSlices,
    )?;
    let mut out = Vec::with_capacity(capacity);
    out.resize(len, None);
    Ok(out)
}

pub fn put_histogram_pointer_slice(
    slice: &mut Vec<Option<std::sync::Arc<FloatHistogram>>>,
    tracker: &MemoryConsumptionTracker,
) {
    let owned = std::mem::take(slice);
    let capacity = owned.capacity();
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * HISTOGRAM_POINTER_SIZE,
            MemoryConsumptionSource::HistogramPointerSlices,
        );
    }
}

pub fn get_quantile_group_slices(
    len: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<Vec<f64>>, LimitError> {
    let capacity = next_power_of_two(len.max(1));
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * (std::mem::size_of::<Vec<f64>>() as u64),
        MemoryConsumptionSource::QuantileGroupSlices,
    )?;
    let mut out = Vec::with_capacity(capacity);
    out.resize_with(len, Vec::new);
    Ok(out)
}

pub fn put_quantile_group_slices(slices: &mut Vec<Vec<f64>>, tracker: &MemoryConsumptionTracker) {
    let mut owned = std::mem::take(slices);
    let capacity = owned.capacity();
    for group in &mut owned {
        put_f64_slice(group, tracker);
    }
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * (std::mem::size_of::<Vec<f64>>() as u64),
            MemoryConsumptionSource::QuantileGroupSlices,
        );
    }
}

pub fn get_series_metadata_slice(
    len: usize,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<SeriesMetadata>, LimitError> {
    let capacity = next_power_of_two(len.max(1));
    tracker.increase_memory_consumption_by_source(
        capacity as u64 * SERIES_METADATA_SIZE,
        MemoryConsumptionSource::SeriesMetadataSlices,
    )?;
    Ok(Vec::with_capacity(capacity))
}

pub fn put_series_metadata_slice(
    slice: &mut Vec<SeriesMetadata>,
    tracker: &MemoryConsumptionTracker,
) {
    let owned = std::mem::take(slice);
    let capacity = owned.capacity();
    for metadata in owned.iter() {
        tracker.decrease_memory_consumption_by_source(
            metadata.labels.byte_size(),
            MemoryConsumptionSource::Labels,
        );
    }
    if capacity > 0 {
        tracker.decrease_memory_consumption_by_source(
            capacity as u64 * SERIES_METADATA_SIZE,
            MemoryConsumptionSource::SeriesMetadataSlices,
        );
    }
}

pub trait SlicePool<T> {
    fn get(&self, len: usize, tracker: &MemoryConsumptionTracker) -> Result<Vec<T>, LimitError>;
    fn put(&self, slice: &mut Vec<T>, tracker: &MemoryConsumptionTracker);
}

pub struct FPointSlicePool;
pub struct HPointSlicePool;
pub struct BoolSlicePool;
pub struct IntSlicePool;
pub struct SeriesMetadataSlicePool;

impl SlicePool<FPoint> for FPointSlicePool {
    fn get(
        &self,
        len: usize,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<Vec<FPoint>, LimitError> {
        get_fpoint_slice(len, tracker)
    }
    fn put(&self, slice: &mut Vec<FPoint>, tracker: &MemoryConsumptionTracker) {
        put_fpoint_slice(slice, tracker)
    }
}

impl SlicePool<HPoint> for HPointSlicePool {
    fn get(
        &self,
        len: usize,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<Vec<HPoint>, LimitError> {
        get_hpoint_slice(len, tracker)
    }
    fn put(&self, slice: &mut Vec<HPoint>, tracker: &MemoryConsumptionTracker) {
        put_hpoint_slice(slice, tracker)
    }
}

impl SlicePool<bool> for BoolSlicePool {
    fn get(&self, len: usize, tracker: &MemoryConsumptionTracker) -> Result<Vec<bool>, LimitError> {
        get_bool_slice(len, tracker)
    }
    fn put(&self, slice: &mut Vec<bool>, tracker: &MemoryConsumptionTracker) {
        put_bool_slice(slice, tracker)
    }
}

impl SlicePool<i64> for IntSlicePool {
    fn get(&self, len: usize, tracker: &MemoryConsumptionTracker) -> Result<Vec<i64>, LimitError> {
        get_int_slice(len, tracker)
    }
    fn put(&self, slice: &mut Vec<i64>, tracker: &MemoryConsumptionTracker) {
        put_int_slice(slice, tracker)
    }
}

impl SlicePool<SeriesMetadata> for SeriesMetadataSlicePool {
    fn get(
        &self,
        len: usize,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<Vec<SeriesMetadata>, LimitError> {
        get_series_metadata_slice(len, tracker)
    }
    fn put(&self, slice: &mut Vec<SeriesMetadata>, tracker: &MemoryConsumptionTracker) {
        put_series_metadata_slice(slice, tracker)
    }
}

pub fn ensure_fpoint_capacity_power_of_two(
    points: Vec<FPoint>,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<FPoint>, LimitError> {
    if is_power_of_two(points.capacity()) {
        return Ok(points);
    }
    let old_capacity = points.capacity();
    let mut new_points = get_fpoint_slice(next_power_of_two(old_capacity), tracker)?;
    new_points.extend_from_slice(&points);
    tracker.decrease_memory_consumption_by_source(
        old_capacity as u64 * F_POINT_SIZE,
        MemoryConsumptionSource::FPointSlices,
    );
    Ok(new_points)
}

pub fn ensure_hpoint_capacity_power_of_two(
    points: Vec<HPoint>,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<HPoint>, LimitError> {
    if is_power_of_two(points.capacity()) {
        return Ok(points);
    }
    let old_capacity = points.capacity();
    let mut new_points = get_hpoint_slice(next_power_of_two(old_capacity), tracker)?;
    new_points.extend_from_slice(&points);
    tracker.decrease_memory_consumption_by_source(
        old_capacity as u64 * H_POINT_SIZE,
        MemoryConsumptionSource::HPointSlices,
    );
    Ok(new_points)
}

pub trait LabelsMemoryAccounting {
    fn increase_memory_consumption_for_labels_compat(
        &self,
        labels: &mimir_tsdb::labels::Labels,
    ) -> Result<(), LimitError>;
    fn decrease_memory_consumption_for_labels_compat(&self, labels: &mimir_tsdb::labels::Labels);
}

impl LabelsMemoryAccounting for MemoryConsumptionTracker {
    fn increase_memory_consumption_for_labels_compat(
        &self,
        labels: &mimir_tsdb::labels::Labels,
    ) -> Result<(), LimitError> {
        self.increase_memory_consumption_by_source(
            labels.byte_size(),
            MemoryConsumptionSource::Labels,
        )
    }

    fn decrease_memory_consumption_for_labels_compat(&self, labels: &mimir_tsdb::labels::Labels) {
        self.decrease_memory_consumption_by_source(
            labels.byte_size(),
            MemoryConsumptionSource::Labels,
        );
    }
}

pub type OnPutHook<T> = std::sync::Arc<dyn Fn(&[T], &MemoryConsumptionTracker) + Send + Sync>;

pub struct LimitingBucketedPool<T> {
    pub source: MemoryConsumptionSource,
    pub element_size: u64,
    pub clear_on_get: bool,
    pub mangle_on_put: std::sync::Arc<AtomicBool>,
    pub mangle: Option<fn(T) -> T>,
    pub on_put_hook: Option<OnPutHook<T>>,
}

impl<T: Clone + Default> LimitingBucketedPool<T> {
    pub fn new(
        source: MemoryConsumptionSource,
        element_size: u64,
        clear_on_get: bool,
        mangle_on_put: std::sync::Arc<AtomicBool>,
        mangle: Option<fn(T) -> T>,
        on_put_hook: Option<OnPutHook<T>>,
    ) -> Self {
        if !clear_on_get && mangle.is_none() {
            panic!("must provide a mangling function for pools where items are not cleared on retrieval");
        }
        Self {
            source,
            element_size,
            clear_on_get,
            mangle_on_put,
            mangle,
            on_put_hook,
        }
    }

    pub fn get(
        &self,
        len: usize,
        tracker: &MemoryConsumptionTracker,
    ) -> Result<Vec<T>, LimitError> {
        let capacity = next_power_of_two(len.max(1));
        tracker.increase_memory_consumption_by_source(
            capacity as u64 * self.element_size,
            self.source,
        )?;
        Ok(Vec::with_capacity(capacity))
    }

    pub fn put(&self, slice: &mut Vec<T>, tracker: &MemoryConsumptionTracker) {
        if let Some(mangle) = self.mangle {
            for item in slice.iter_mut() {
                *item = mangle(item.clone());
            }
        }
        let capacity = slice.capacity();
        if let Some(hook) = &self.on_put_hook {
            hook(slice, tracker);
        }
        slice.clear();
        if capacity > 0 {
            tracker.decrease_memory_consumption_by_source(
                capacity as u64 * self.element_size,
                self.source,
            );
        }
    }

    pub fn append_to_slice(
        &self,
        slice: &mut Vec<T>,
        items: &[T],
        tracker: &MemoryConsumptionTracker,
    ) -> Result<(), LimitError> {
        let required_len = slice.len() + items.len();
        if slice.capacity() >= required_len {
            slice.extend_from_slice(items);
            return Ok(());
        }

        let mut new_slice = match self.get(required_len, tracker) {
            Ok(slice) => slice,
            Err(err) => {
                self.put(slice, tracker);
                return Err(err);
            }
        };
        new_slice.extend_from_slice(slice);
        slice.clear();
        self.put(slice, tracker);
        new_slice.extend_from_slice(items);
        *slice = new_slice;
        Ok(())
    }
}

#[allow(dead_code)]
fn _histogram_type_is_used(_: FloatHistogram) {}
