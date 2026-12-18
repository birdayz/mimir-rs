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
