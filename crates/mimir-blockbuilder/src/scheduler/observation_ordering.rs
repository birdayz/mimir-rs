//! Observation ordering for startup job import.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler/observation_ordering.go

use crate::schedulerpb::{JobKey, JobSpec};

pub const ERR_OBSERVATION_OFFSET_CYCLE: &str = "observation offsets form a cycle across clusters";

#[derive(Clone, Debug)]
pub struct Observation {
    pub key: JobKey,
    pub spec: JobSpec,
    pub worker_id: String,
    pub complete: bool,
}

#[derive(Clone)]
struct ClusterObservation {
    obs_index: usize,
    start_offset: i64,
}

/// orderObservationsForImport returns observations ordered so that, within each
/// cluster, jobs appear in ascending start-offset order, and a job spanning multiple
/// clusters appears only after every job that precedes it in any of its clusters;
/// equal start offsets impose no ordering.
pub fn order_observations_for_import(
    observations: &[Observation],
    num_clusters: usize,
) -> Result<Vec<usize>, String> {
    if num_clusters <= 1 {
        let mut indices: Vec<usize> = (0..observations.len()).collect();
        indices.sort_by_key(|&i| {
            observations[i]
                .spec
                .ranges()
                .get(&0)
                .map(|r| r.start_offset)
                .unwrap_or(0)
        });
        return Ok(indices);
    }

    let mut observations_by_cluster: Vec<Vec<ClusterObservation>> = vec![Vec::new(); num_clusters];
    for (index, obs) in observations.iter().enumerate() {
        for (cluster_id, cluster_range) in obs.spec.ranges() {
            observations_by_cluster[cluster_id as usize].push(ClusterObservation {
                obs_index: index,
                start_offset: cluster_range.start_offset,
            });
        }
    }
    for entries in &mut observations_by_cluster {
        entries.sort_by_key(|e| e.start_offset);
    }

    let mut next_unemitted = vec![0usize; num_clusters];
    let mut ordered = Vec::with_capacity(observations.len());
    while ordered.len() < observations.len() {
        let mut emitted_this_pass = false;
        for cluster_id in 0..num_clusters {
            let entries = &observations_by_cluster[cluster_id];
            let next = next_unemitted[cluster_id];
            if next >= entries.len() {
                continue;
            }
            let front_offset = entries[next].start_offset;
            let mut chosen = None;
            for entry in entries.iter().skip(next) {
                if entry.start_offset != front_offset {
                    break;
                }
                let candidate = entry.obs_index;
                if can_emit(
                    observations,
                    &observations_by_cluster,
                    &next_unemitted,
                    candidate,
                ) {
                    chosen = Some(candidate);
                    break;
                }
            }
            if let Some(candidate) = chosen {
                ordered.push(candidate);
                emit_candidate(
                    observations,
                    &mut observations_by_cluster,
                    &mut next_unemitted,
                    candidate,
                );
                emitted_this_pass = true;
            }
        }
        if !emitted_this_pass {
            return Err(ERR_OBSERVATION_OFFSET_CYCLE.into());
        }
    }
    Ok(ordered)
}

fn can_emit(
    observations: &[Observation],
    observations_by_cluster: &[Vec<ClusterObservation>],
    next_unemitted: &[usize],
    candidate: usize,
) -> bool {
    for (cluster_id, cluster_range) in observations[candidate].spec.ranges() {
        let entries = &observations_by_cluster[cluster_id as usize];
        let next = next_unemitted[cluster_id as usize];
        if next >= entries.len() || entries[next].start_offset < cluster_range.start_offset {
            return false;
        }
    }
    true
}

fn emit_candidate(
    observations: &[Observation],
    observations_by_cluster: &mut [Vec<ClusterObservation>],
    next_unemitted: &mut [usize],
    candidate: usize,
) {
    for cluster_id in observations[candidate].spec.ranges().keys() {
        let cluster_id = *cluster_id as usize;
        let entries = &mut observations_by_cluster[cluster_id];
        let next = next_unemitted[cluster_id];
        let mut found = None;
        for (i, entry) in entries.iter().enumerate().skip(next) {
            if entry.obs_index == candidate {
                found = Some(i);
                break;
            }
        }
        let i = found.unwrap_or(next);
        entries.swap(next, i);
        next_unemitted[cluster_id] += 1;
    }
}
