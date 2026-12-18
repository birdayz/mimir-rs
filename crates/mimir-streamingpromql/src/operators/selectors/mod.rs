//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/selectors.
//!
//! Selectors consume a storage abstraction because the Rust TSDB does not
//! expose Prometheus' storage.SeriesSet interface.

pub mod extend_range_vector;
pub mod instant_vector_selector;
pub mod iterator;
pub mod memory_storage;
pub mod range_vector_selector;
pub mod selector;
pub mod series_list;
pub mod storage;

pub use extend_range_vector::{ExtendedPointsMode, RevertibleExtendedPointsState, UndoAction};
pub use instant_vector_selector::InstantVectorSelector;
pub use iterator::ValueType;
pub use memory_storage::{MemorySeries, MemoryStorage};
pub use range_vector_selector::RangeVectorSelector;
pub use selector::{compute_queried_time_range, merge_matchers, Selector, Subset};
pub use series_list::SeriesList;
pub use storage::{
    SelectHints, Storage, StorageQuerier, StorageSample, StorageSeries, StorageSeriesIterator,
    StorageSeriesSet,
};

/// Grows `vec` to hold `additional` more elements, charging the new capacity to `tracker` first.
/// `charged` is the number of bytes of `vec` currently charged.
pub(crate) fn reserve_tracked<T>(
    vec: &mut Vec<T>,
    charged: &mut u64,
    additional: usize,
    max_capacity: usize,
    elem_size: u64,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) -> Result<(), crate::types::Error> {
    let needed = vec.len() + additional;
    if needed <= vec.capacity() {
        return Ok(());
    }
    let new_capacity = needed.max(vec.capacity().saturating_mul(2).min(max_capacity));
    let new_bytes = new_capacity as u64 * elem_size;
    tracker.increase_memory_consumption_by_source(
        new_bytes.saturating_sub(*charged),
        mimir_proto::client::streaming::MemoryConsumptionSource::FPointSlices,
    )?;
    vec.reserve_exact(new_capacity - vec.len());
    *charged = new_bytes.max(*charged);
    Ok(())
}

pub(crate) fn release_tracked<T>(
    vec: &mut Vec<T>,
    charged: &mut u64,
    tracker: &mimir_proto::client::streaming::MemoryConsumptionTracker,
) {
    *vec = Vec::new();
    if *charged > 0 {
        tracker.decrease_memory_consumption_by_source(
            *charged,
            mimir_proto::client::streaming::MemoryConsumptionSource::FPointSlices,
        );
        *charged = 0;
    }
}
