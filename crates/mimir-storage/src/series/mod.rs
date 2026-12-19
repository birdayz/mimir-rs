//! In-memory and adapter implementations of Prometheus storage series sets.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/series/*

pub mod annotations;
pub mod memory_tracking_series_set;
pub mod series_set;
pub mod storage_error;

pub use annotations::Annotations;
pub use memory_tracking_series_set::{new_memory_tracking_series_set, MemoryTrackingSeriesSet};
pub use storage_error::StorageError;
pub use series_set::{
    concrete_series_labels_to_series_set, labels_to_series_set, matrix_to_series_set,
    metric_to_labels, new_concrete_series, new_concrete_series_iterator,
    new_concrete_series_set_from_sorted_series, new_concrete_series_set_from_unsorted_series,
    new_err_iterator, new_series_set_with_warnings, ConcreteSeries, ConcreteSeriesIterator,
    ConcreteSeriesSet, ErrSeriesIterator, FloatHistogram, Histogram, Labels, Matrix, MatrixSample,
    SamplePair, Series, SeriesIterator, SeriesSet, SeriesSetWithWarnings, ValueType,
};
