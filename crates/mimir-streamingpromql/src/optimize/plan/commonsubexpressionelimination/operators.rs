//! Shared filtering support for common-subexpression elimination.
//!
//! Ported from operators.go.

use crate::optimize::plan::model::{LabelMatcher, MatcherType};
use crate::types::data::SeriesMetadata;
use crate::types::operator::Error;
use crate::types::pool::{
    get_bool_slice, get_series_metadata_slice, put_bool_slice, put_series_metadata_slice,
};
use mimir_proto::client::streaming::MemoryConsumptionTracker;

pub fn matcher_matches(matcher: &LabelMatcher, labels: &mimir_tsdb::labels::Labels) -> bool {
    let value = labels.get(&matcher.name);
    match matcher.match_type {
        MatcherType::Equal => value == matcher.value,
        MatcherType::NotEqual => value != matcher.value,
        MatcherType::Regexp => regex::Regex::new(&format!("^(?:{})$", matcher.value))
            .map(|regex| regex.is_match(value))
            .unwrap_or(false),
        MatcherType::NotRegexp => regex::Regex::new(&format!("^(?:{})$", matcher.value))
            .map(|regex| !regex.is_match(value))
            .unwrap_or(false),
    }
}

pub fn matchers_match(matchers: &[LabelMatcher], labels: &mimir_tsdb::labels::Labels) -> bool {
    matchers
        .iter()
        .all(|matcher| matcher_matches(matcher, labels))
}

#[derive(Clone, Debug, Default)]
pub struct Subset {
    pub filters: Vec<LabelMatcher>,
    pub subset_index: usize,
    pub unfiltered_series_bitmap: Vec<bool>,
    pub filtered_series_count: usize,
}

impl Subset {
    pub fn applicable(&self) -> bool {
        !self.filters.is_empty()
    }

    pub fn compute_filter_bitmap(
        &mut self,
        unfiltered_series: &[SeriesMetadata],
        tracker: &MemoryConsumptionTracker,
    ) -> Result<usize, Error> {
        if !self.applicable() {
            self.filtered_series_count = unfiltered_series.len();
            return Ok(0);
        }

        let mut bitmap = get_bool_slice(unfiltered_series.len(), tracker)?;
        bitmap.resize(unfiltered_series.len(), false);
        let mut next_unfiltered = unfiltered_series.len();
        self.filtered_series_count = 0;

        for (idx, series) in unfiltered_series.iter().enumerate() {
            if !matchers_match(&self.filters, &series.labels) {
                continue;
            }

            bitmap[idx] = true;
            self.filtered_series_count += 1;
            if next_unfiltered == unfiltered_series.len() {
                next_unfiltered = idx;
            }
        }

        self.unfiltered_series_bitmap = bitmap;
        Ok(next_unfiltered)
    }

    pub fn should_return_unfiltered_series(&self, index: usize) -> bool {
        if !self.applicable() {
            return true;
        }
        self.unfiltered_series_bitmap
            .get(index)
            .copied()
            .unwrap_or(false)
    }

    pub fn close(&mut self, tracker: &MemoryConsumptionTracker) {
        if !self.unfiltered_series_bitmap.is_empty() {
            put_bool_slice(&mut self.unfiltered_series_bitmap, tracker);
        }
    }
}

pub fn apply_filtering(
    unfiltered_series: &[SeriesMetadata],
    subset: &Subset,
    is_last_consumer: bool,
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<SeriesMetadata>, Error> {
    if !subset.applicable() {
        if is_last_consumer {
            return Ok(unfiltered_series.to_vec());
        }
        return copy_metadata(unfiltered_series, tracker);
    }

    let mut filtered = get_series_metadata_slice(subset.filtered_series_count, tracker)?;
    for (idx, series) in unfiltered_series.iter().enumerate() {
        if subset
            .unfiltered_series_bitmap
            .get(idx)
            .copied()
            .unwrap_or(false)
        {
            crate::types::data::append_series_metadata(
                &mut filtered,
                std::slice::from_ref(series),
                tracker,
            )?;
        }
    }
    Ok(filtered)
}

fn copy_metadata(
    metadata: &[SeriesMetadata],
    tracker: &MemoryConsumptionTracker,
) -> Result<Vec<SeriesMetadata>, Error> {
    let mut copy = get_series_metadata_slice(metadata.len(), tracker)?;
    crate::types::data::append_series_metadata(&mut copy, metadata, tracker)?;
    Ok(copy)
}

pub fn release_metadata(metadata: &mut Vec<SeriesMetadata>, tracker: &MemoryConsumptionTracker) {
    put_series_metadata_slice(metadata, tracker);
}

pub fn model_matcher_to_types(matcher: &LabelMatcher) -> crate::types::Matcher {
    let match_type = match matcher.match_type {
        MatcherType::Equal => mimir_tsdb::matcher::MatchType::Equal,
        MatcherType::NotEqual => mimir_tsdb::matcher::MatchType::NotEqual,
        MatcherType::Regexp => mimir_tsdb::matcher::MatchType::RegexMatch,
        MatcherType::NotRegexp => mimir_tsdb::matcher::MatchType::RegexNotMatch,
    };
    crate::types::Matcher::new(match_type, matcher.name.clone(), matcher.value.clone())
}

pub fn clone_instant_data(
    data: &crate::types::data::InstantVectorSeriesData,
    tracker: &MemoryConsumptionTracker,
) -> Result<crate::types::data::InstantVectorSeriesData, Error> {
    if data.floats.is_empty() && data.histograms.is_empty() {
        return Ok(crate::types::data::InstantVectorSeriesData::default());
    }
    if data.histograms.is_empty() {
        let mut floats = crate::types::pool::get_fpoint_slice(data.floats.len(), tracker)?;
        floats.extend_from_slice(&data.floats);
        return Ok(crate::types::data::InstantVectorSeriesData {
            floats,
            histograms: Vec::new(),
        });
    }
    if data.floats.is_empty() {
        let mut histograms = crate::types::pool::get_hpoint_slice(data.histograms.len(), tracker)?;
        for point in &data.histograms {
            histograms.push(crate::types::data::HPoint {
                t: point.t,
                h: point
                    .h
                    .as_ref()
                    .map(|histogram| std::sync::Arc::new((**histogram).copy())),
            });
        }
        return Ok(crate::types::data::InstantVectorSeriesData {
            floats: Vec::new(),
            histograms,
        });
    }
    data.clone_with_tracker(tracker).map_err(Error::from)
}

pub fn release_instant_data(
    mut data: crate::types::data::InstantVectorSeriesData,
    tracker: &MemoryConsumptionTracker,
) {
    for point in &mut data.histograms {
        point.h = None;
    }
    crate::types::pool::put_fpoint_slice(&mut data.floats, tracker);
    crate::types::pool::put_hpoint_slice(&mut data.histograms, tracker);
}
