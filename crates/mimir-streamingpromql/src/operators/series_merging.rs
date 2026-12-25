//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/series_merging.go.

use mimir_common::gosort;
use mimir_proto::client::streaming::{LimitError, MemoryConsumptionTracker};

use crate::types::{
    pool::{get_fpoint_slice, get_hpoint_slice, put_fpoint_slice, put_hpoint_slice},
    Error, FPoint, HPoint, InstantVectorSeriesData,
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MergeConflict {
    pub first_conflicting_series_index: usize,
    pub second_conflicting_series_index: Option<usize>,
    pub description: String,
    pub timestamp: i64,
}

pub fn merge_series(
    mut data: Vec<InstantVectorSeriesData>,
    mut source_series_indices: Vec<usize>,
    tracker: &MemoryConsumptionTracker,
) -> Result<(InstantVectorSeriesData, Option<MergeConflict>), Error> {
    if data.len() == 1 {
        return Ok((data.pop().unwrap_or_default(), None));
    }
    if data.is_empty() {
        return Ok((InstantVectorSeriesData::default(), None));
    }

    let merged = merge_all(&mut data, &mut source_series_indices, tracker);
    for series in &mut data {
        put_fpoint_slice(&mut series.floats, tracker);
        put_hpoint_slice(&mut series.histograms, tracker);
    }
    merged
}

fn merge_all(
    data: &mut [InstantVectorSeriesData],
    source_series_indices: &mut [usize],
    tracker: &MemoryConsumptionTracker,
) -> Result<(InstantVectorSeriesData, Option<MergeConflict>), Error> {
    let mut merged = InstantVectorSeriesData::default();

    let conflict = merge_one_side::<FPoint>(data, source_series_indices, &mut merged, tracker)?;
    if conflict.is_some() {
        return Ok((InstantVectorSeriesData::default(), conflict));
    }

    let conflict = match merge_one_side::<HPoint>(data, source_series_indices, &mut merged, tracker)
    {
        Ok(None) => find_mixed_conflict(&merged, source_series_indices),
        Ok(conflict) => conflict,
        Err(err) => {
            put_fpoint_slice(&mut merged.floats, tracker);
            return Err(err.into());
        }
    };
    if conflict.is_some() {
        put_fpoint_slice(&mut merged.floats, tracker);
        put_hpoint_slice(&mut merged.histograms, tracker);
        return Ok((InstantVectorSeriesData::default(), conflict));
    }

    Ok((merged, None))
}

fn find_mixed_conflict(
    merged: &InstantVectorSeriesData,
    source_series_indices: &[usize],
) -> Option<MergeConflict> {
    let (floats, histograms) = (&merged.floats, &merged.histograms);
    let (mut float_idx, mut histogram_idx) = (0, 0);
    while float_idx < floats.len() && histogram_idx < histograms.len() {
        let (float_t, histogram_t) = (floats[float_idx].t, histograms[histogram_idx].t);
        if float_t == histogram_t {
            return Some(MergeConflict {
                first_conflicting_series_index: source_series_indices[0],
                second_conflicting_series_index: None,
                description: "both float and histogram samples".to_string(),
                timestamp: float_t,
            });
        }
        if float_t < histogram_t {
            float_idx += 1;
        } else {
            histogram_idx += 1;
        }
    }
    None
}

trait Point: Sized {
    fn t(&self) -> i64;
    fn points(series: &InstantVectorSeriesData) -> &Vec<Self>;
    fn points_mut(series: &mut InstantVectorSeriesData) -> &mut Vec<Self>;
    fn get_slice(len: usize, tracker: &MemoryConsumptionTracker) -> Result<Vec<Self>, LimitError>;
    fn put_slice(slice: &mut Vec<Self>, tracker: &MemoryConsumptionTracker);
}

impl Point for FPoint {
    fn t(&self) -> i64 {
        self.t
    }
    fn points(series: &InstantVectorSeriesData) -> &Vec<Self> {
        &series.floats
    }
    fn points_mut(series: &mut InstantVectorSeriesData) -> &mut Vec<Self> {
        &mut series.floats
    }
    fn get_slice(len: usize, tracker: &MemoryConsumptionTracker) -> Result<Vec<Self>, LimitError> {
        get_fpoint_slice(len, tracker)
    }
    fn put_slice(slice: &mut Vec<Self>, tracker: &MemoryConsumptionTracker) {
        put_fpoint_slice(slice, tracker);
    }
}

impl Point for HPoint {
    fn t(&self) -> i64 {
        self.t
    }
    fn points(series: &InstantVectorSeriesData) -> &Vec<Self> {
        &series.histograms
    }
    fn points_mut(series: &mut InstantVectorSeriesData) -> &mut Vec<Self> {
        &mut series.histograms
    }
    fn get_slice(len: usize, tracker: &MemoryConsumptionTracker) -> Result<Vec<Self>, LimitError> {
        get_hpoint_slice(len, tracker)
    }
    fn put_slice(slice: &mut Vec<Self>, tracker: &MemoryConsumptionTracker) {
        put_hpoint_slice(slice, tracker);
    }
}

struct SideSorter<'a, P> {
    data: &'a mut [InstantVectorSeriesData],
    source_series_indices: &'a mut [usize],
    point: std::marker::PhantomData<P>,
}

impl<P: Point> gosort::Interface for SideSorter<'_, P> {
    fn len(&self) -> usize {
        self.data.len()
    }
    fn less(&self, i: usize, j: usize) -> bool {
        match (
            P::points(&self.data[i]).first(),
            P::points(&self.data[j]).first(),
        ) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(a), Some(b)) => a.t() < b.t(),
        }
    }
    fn swap(&mut self, i: usize, j: usize) {
        self.data.swap(i, j);
        self.source_series_indices.swap(i, j);
    }
}

fn merge_one_side<P: Point>(
    data: &mut [InstantVectorSeriesData],
    source_series_indices: &mut [usize],
    merged: &mut InstantVectorSeriesData,
    tracker: &MemoryConsumptionTracker,
) -> Result<Option<MergeConflict>, LimitError> {
    // Ties decide which series a conflict names, so this must be Go's (unstable) sort.Sort order.
    gosort::sort(&mut SideSorter::<P> {
        data: &mut *data,
        source_series_indices: &mut *source_series_indices,
        point: std::marker::PhantomData,
    });

    let mut remaining = data
        .iter()
        .take_while(|series| !P::points(series).is_empty())
        .count();
    if remaining == 0 {
        return Ok(None);
    }
    if remaining == 1 {
        *P::points_mut(merged) = std::mem::take(P::points_mut(&mut data[0]));
        return Ok(None);
    }

    let data = &mut data[..remaining];
    let merged_size = data.iter().map(|series| P::points(series).len()).sum();
    let have_overlaps = data.windows(2).any(|pair| {
        P::points(&pair[0]).last().map(Point::t) >= P::points(&pair[1]).first().map(Point::t)
    });

    let mut output = P::get_slice(merged_size, tracker)?;
    if !have_overlaps {
        for series in data.iter_mut() {
            output.append(P::points_mut(series));
        }
        *P::points_mut(merged) = output;
        return Ok(None);
    }

    let mut sources: Vec<_> = data
        .iter_mut()
        .map(|series| P::points_mut(series).drain(..))
        .collect();
    while remaining > 1 {
        let mut next_t = i64::MAX;
        let mut next_source = None;
        for (idx, source) in sources.iter().enumerate() {
            let Some(point) = source.as_slice().first() else {
                continue;
            };
            if let Some(first) = next_source.filter(|_| point.t() == next_t) {
                P::put_slice(&mut output, tracker);
                let first: usize = first;
                return Ok(Some(MergeConflict {
                    first_conflicting_series_index: source_series_indices[first],
                    second_conflicting_series_index: Some(source_series_indices[idx]),
                    description: "duplicate series".to_string(),
                    timestamp: next_t,
                }));
            }
            if point.t() < next_t {
                next_t = point.t();
                next_source = Some(idx);
            }
        }
        let Some(source) = next_source.map(|idx| &mut sources[idx]) else {
            break;
        };
        output.extend(source.next());
        if source.as_slice().is_empty() {
            remaining -= 1;
        }
    }
    for source in sources {
        output.extend(source);
    }
    *P::points_mut(merged) = output;
    Ok(None)
}
