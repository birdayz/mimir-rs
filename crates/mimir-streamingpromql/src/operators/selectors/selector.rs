//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/selectors/selector.go.

use std::collections::HashSet;
use std::sync::Arc;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_proto::statspb::{LabelMatcher as StatsLabelMatcher, SafeStats, SelectorCardinality};
use mimir_tsdb::labels::METRIC_NAME;
use mimir_tsdb::matcher::LabelMatcher;

use crate::types::{
    Error, FPointRingBuffer, HPointRingBuffer, Matchers, QueryTimeRange, SeriesMetadata,
};

use super::series_list::SeriesList;
use super::storage::{SelectHints, Storage, StorageSeries, StorageSeriesSet};

#[derive(Clone, Debug)]
pub struct Subset {
    pub filter: Vec<LabelMatcher>,
    pub all_matchers: Matchers,
    pub matching_series: Vec<bool>,
    pub matching_series_count: u64,
}

impl Subset {
    pub fn new(filter: Vec<LabelMatcher>, all_matchers: Matchers) -> Self {
        Self {
            filter,
            all_matchers,
            matching_series: Vec::new(),
            matching_series_count: 0,
        }
    }
}

pub struct Selector {
    pub storage: Arc<dyn Storage>,
    pub time_range: QueryTimeRange,
    pub timestamp: Option<i64>,
    pub offset_ms: i64,
    pub matchers: Matchers,
    pub eager_load: bool,
    pub skip_histogram_buckets: bool,
    pub expression_position: PositionRange,
    pub lookback_delta_ms: i64,
    pub range_ms: i64,
    pub anchored: bool,
    pub smoothed: bool,
    pub counter_aware: bool,
    pub anchored_resets_changes: bool,
    pub subsets: Vec<Subset>,
    pub tracker: Arc<MemoryConsumptionTracker>,
    pub query_stats: Option<SafeStats>,
    querier: Option<Box<dyn super::storage::StorageQuerier>>,
    series_set: Option<Box<dyn StorageSeriesSet>>,
    series: Option<SeriesList>,
    series_subset_bitmap: Vec<bool>,
    series_idx: usize,
    have_reported_cardinality: bool,
}

impl std::fmt::Debug for Selector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Selector")
            .field("time_range", &self.time_range)
            .field("matchers", &self.matchers)
            .field("series_idx", &self.series_idx)
            .finish()
    }
}

impl Selector {
    pub fn new(
        storage: Arc<dyn Storage>,
        time_range: QueryTimeRange,
        matchers: Matchers,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            storage,
            time_range,
            timestamp: None,
            offset_ms: 0,
            matchers,
            eager_load: false,
            skip_histogram_buckets: false,
            expression_position: PositionRange::default(),
            lookback_delta_ms: 0,
            range_ms: 0,
            anchored: false,
            smoothed: false,
            counter_aware: false,
            anchored_resets_changes: false,
            subsets: Vec::new(),
            tracker,
            query_stats: None,
            querier: None,
            series_set: None,
            series: None,
            series_subset_bitmap: Vec::new(),
            series_idx: 0,
            have_reported_cardinality: false,
        }
    }

    pub fn prepare(&mut self) -> Result<(), Error> {
        if self.eager_load {
            self.load_series_set(&self.matchers.clone())?;
        }
        Ok(())
    }

    pub fn series_metadata(
        &mut self,
        matchers: &[crate::types::Matcher],
    ) -> Result<Vec<SeriesMetadata>, Error> {
        if self.series.is_some() {
            return Err("should not call Selector.SeriesMetadata() multiple times".into());
        }

        if !self.eager_load {
            let merged = merge_matchers(&self.matchers, matchers);
            self.load_series_set(&merged)?;
        }

        let mut series = SeriesList::new(Arc::clone(&self.tracker));
        let mut series_set = self.series_set.take();
        if let Some(series_set) = &mut series_set {
            while series_set.next() {
                if let Some(next) = series_set.at() {
                    series.add(next);
                }
            }
            if let Some(err) = series_set.err() {
                return Err(err);
            }
        }

        let metadata = series.to_series_metadata()?;
        self.compute_subset_bitmaps(&metadata)?;
        self.report_cardinality(metadata.len());
        self.series = Some(series);
        self.series_idx = 0;
        Ok(metadata)
    }

    fn compute_subset_bitmaps(&mut self, metadata: &[SeriesMetadata]) -> Result<(), Error> {
        for subset in &mut self.subsets {
            let mut bitmap = crate::types::pool::get_bool_slice(metadata.len(), &self.tracker)?;
            bitmap.truncate(metadata.len());
            let mut match_count = 0u64;
            for (idx, series) in metadata.iter().enumerate() {
                let matches = subset
                    .filter
                    .iter()
                    .all(|matcher| matcher.matches(series.labels.get(&matcher.name)));
                if matches {
                    match_count += 1;
                }
                bitmap[idx] = matches;
            }
            subset.matching_series = bitmap;
            subset.matching_series_count = match_count;
        }
        Ok(())
    }

    fn report_cardinality(&mut self, series_count: usize) {
        self.have_reported_cardinality = true;
        let Some(stats) = &self.query_stats else {
            return;
        };
        let (min_t, max_t) = self.get_queried_time_range();
        stats.add_seen_selector_cardinality(SelectorCardinality {
            matchers: stats_label_matchers(&self.matchers),
            min_t,
            max_t,
            series_count: series_count as u64,
        });
        for subset in &self.subsets {
            stats.add_seen_selector_cardinality(SelectorCardinality {
                matchers: stats_label_matchers(&subset.all_matchers),
                min_t,
                max_t,
                series_count: subset.matching_series_count,
            });
        }
    }

    fn load_series_set(&mut self, matchers: &[crate::types::Matcher]) -> Result<(), Error> {
        if self.series_set.is_some() {
            return Err("should not call Selector.loadSeriesSet() multiple times".into());
        }
        let (start_timestamp, end_timestamp) = self.get_queried_time_range();
        let hints = SelectHints {
            start: start_timestamp,
            end: end_timestamp,
            step: self.time_range.interval_milliseconds,
            range: self.range_ms,
        };
        let prom_matchers: Result<Vec<_>, _> = matchers
            .iter()
            .map(|matcher| matcher.to_prometheus_type())
            .collect();
        let prom_matchers = prom_matchers.map_err(|error| Error::from(error.to_string()))?;
        let mut querier = self.storage.querier(start_timestamp, end_timestamp)?;
        self.series_set = Some(querier.select(&hints, &prom_matchers)?);
        self.querier = Some(querier);
        if !self.subsets.is_empty() {
            self.series_subset_bitmap =
                crate::types::pool::get_bool_slice(self.subsets.len(), &self.tracker)?;
            self.series_subset_bitmap.resize(self.subsets.len(), false);
        }
        Ok(())
    }

    pub fn get_queried_time_range(&self) -> (i64, i64) {
        compute_queried_time_range(
            self.time_range,
            self.timestamp,
            self.range_ms,
            self.offset_ms,
            self.lookback_delta_ms,
            self.anchored,
            self.smoothed,
        )
    }

    pub fn next_series(&mut self) -> Result<(Arc<dyn StorageSeries>, Vec<bool>), Error> {
        // Match Go selector.go:313-323: EOS is returned before the periodic
        // cancellation check, so a completed selector never reports a cancel
        // observed on the empty final call.
        let Some(series) = &mut self.series else {
            return Err(crate::types::EOS);
        };
        if series.is_empty() {
            return Err(crate::types::EOS);
        }
        if self.series_idx.is_multiple_of(128) {
            crate::evaluator::cancellation::check()?;
        }
        for (subset_idx, subset) in self.subsets.iter().enumerate() {
            self.series_subset_bitmap[subset_idx] = subset
                .matching_series
                .get(self.series_idx)
                .copied()
                .unwrap_or(false);
        }
        self.series_idx += 1;
        let next = series.pop().ok_or(crate::types::EOS)?;
        Ok((next, self.series_subset_bitmap.clone()))
    }

    pub fn finished_reading(&mut self) {
        if !self.have_reported_cardinality {
            self.report_cardinality(0);
        }
    }

    pub fn close(&mut self) {
        if let Some(mut series) = self.series.take() {
            series.close();
        }
        if let Some(mut querier) = self.querier.take() {
            let _ = querier.close();
        }
        self.series_set = None;
        for subset in &mut self.subsets {
            crate::types::pool::put_bool_slice(&mut subset.matching_series, &self.tracker);
        }
        self.subsets.clear();
        crate::types::pool::put_bool_slice(&mut self.series_subset_bitmap, &self.tracker);
    }

    pub fn series_subset_bitmap(&self) -> &[bool] {
        &self.series_subset_bitmap
    }

    pub fn new_float_ring(&self) -> FPointRingBuffer {
        FPointRingBuffer::new(Arc::clone(&self.tracker))
    }

    pub fn new_histogram_ring(&self) -> HPointRingBuffer {
        HPointRingBuffer::new(Arc::clone(&self.tracker))
    }
}

fn stats_label_matchers(matchers: &[crate::types::Matcher]) -> Vec<StatsLabelMatcher> {
    matchers
        .iter()
        .map(|matcher| StatsLabelMatcher {
            r#type: matcher.match_type as i64,
            name: matcher.name.clone(),
            value: matcher.value.clone(),
        })
        .collect()
}

pub fn merge_matchers(m1: &[crate::types::Matcher], m2: &[crate::types::Matcher]) -> Matchers {
    if m1.is_empty() {
        return m2.to_vec();
    }
    if m2.is_empty() {
        return m1.to_vec();
    }
    let mut unique: HashSet<crate::types::Matcher> = HashSet::new();
    unique.extend(m1.iter().cloned());
    unique.extend(m2.iter().cloned());
    unique.into_iter().collect()
}

pub fn compute_queried_time_range(
    time_range: QueryTimeRange,
    timestamp: Option<i64>,
    selector_range_ms: i64,
    offset_ms: i64,
    lookback_delta_ms: i64,
    _anchored: bool,
    smoothed: bool,
) -> (i64, i64) {
    let mut start_timestamp = time_range.start_t;
    let mut end_timestamp = time_range.end_t;
    if let Some(timestamp) = timestamp {
        start_timestamp = timestamp;
        end_timestamp = timestamp;
    }
    start_timestamp = start_timestamp - lookback_delta_ms - selector_range_ms - offset_ms + 1;
    end_timestamp -= offset_ms;
    if smoothed {
        end_timestamp += lookback_delta_ms;
    }
    (start_timestamp, end_timestamp)
}

pub const METRIC_NAME_LABEL: &str = METRIC_NAME;
