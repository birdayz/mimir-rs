//! Per-partition offset tracking and pending/planned job state.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler/partition_state.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use tracing::{info, warn};

use crate::scheduler::metrics::SchedulerMetrics;
pub use crate::scheduler::offset_scanner::OffsetTime;
use crate::schedulerpb::{JobSpec, OffsetRange};

pub const OFFSET_EMPTY: i64 = -1;
pub const BUCKET_BEFORE: i8 = -1;
pub const BUCKET_SAME: i8 = 0;
pub const BUCKET_AFTER: i8 = 1;

pub fn unix_ms(t: DateTime<Utc>) -> i64 {
    t.timestamp_millis()
}

pub fn system_time_from_ms(ms: i64) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(ms)
        .single()
        .unwrap_or_else(Utc::now)
}

#[derive(Clone)]
pub struct JobState {
    pub job_id: String,
    pub spec: JobSpec,
    pub complete: bool,
}

#[derive(Clone)]
pub struct AdvancingOffset {
    off: i64,
    pub name: String,
    metrics: Arc<SchedulerMetrics>,
}

impl AdvancingOffset {
    pub fn new(name: &str, metrics: Arc<SchedulerMetrics>) -> Self {
        Self {
            off: OFFSET_EMPTY,
            name: name.to_string(),
            metrics,
        }
    }

    /// advance moves the offset forward by a single cluster's range.
    pub fn advance(&mut self, job_id: &str, offset_range: OffsetRange) {
        if self.beyond_offset_range(offset_range) {
            tracing::debug!(
                offset_name = %self.name,
                job_id,
                start_offset = offset_range.start_offset,
                end_offset = offset_range.end_offset,
                current_offset = self.off,
                "ignoring historical job"
            );
            return;
        }
        if !self.valid_next_offset_range(offset_range) {
            warn!(
                offset_name = %self.name,
                job_id,
                start_offset = offset_range.start_offset,
                end_offset = offset_range.end_offset,
                current_offset = self.off,
                "gap detected in offset advancement"
            );
            self.metrics
                .job_gap_detected
                .with_label_values(&[&self.name])
                .inc();
        }
        self.off = offset_range.end_offset;
    }

    pub fn offset(&self) -> i64 {
        self.off
    }

    pub fn set(&mut self, offset: i64) {
        self.off = offset;
    }

    pub fn empty(&self) -> bool {
        self.off == OFFSET_EMPTY
    }

    pub fn valid_next_offset_range(&self, offset_range: OffsetRange) -> bool {
        self.off == offset_range.start_offset || self.empty()
    }

    pub fn beyond_offset_range(&self, offset_range: OffsetRange) -> bool {
        !self.empty() && offset_range.end_offset <= self.off
    }
}

#[derive(Clone)]
pub struct SingleClusterOffsets {
    pub start_offset: i64,
    pub end_offset: i64,
    pub committed: AdvancingOffset,
    pub planned: AdvancingOffset,
}

pub fn new_single_cluster_offsets(metrics: Arc<SchedulerMetrics>) -> SingleClusterOffsets {
    SingleClusterOffsets {
        start_offset: OFFSET_EMPTY,
        end_offset: OFFSET_EMPTY,
        committed: AdvancingOffset::new("committed", metrics.clone()),
        planned: AdvancingOffset::new("planned", metrics),
    }
}

pub fn new_single_cluster_offsets_with_context(
    metrics: Arc<SchedulerMetrics>,
    _partition: i32,
    _compartments_enabled: bool,
    _cluster_id: usize,
) -> SingleClusterOffsets {
    new_single_cluster_offsets(metrics)
}

pub fn new_partition_state(
    topic: &str,
    partition: i32,
    num_clusters: usize,
    compartments_enabled: bool,
    metrics: Arc<SchedulerMetrics>,
) -> PartitionState {
    PartitionState::new(
        topic,
        partition,
        num_clusters,
        compartments_enabled,
        metrics,
    )
}

impl SingleClusterOffsets {
    pub fn update_end_offset(&mut self, end: i64) {
        if self.end_offset != OFFSET_EMPTY && end < self.end_offset {
            panic!("end offset went backwards: {end} < {}", self.end_offset);
        }
        if self.start_offset == OFFSET_EMPTY {
            self.start_offset = end;
        }
        self.end_offset = end;
    }
}

#[derive(Clone)]
pub struct PartitionState {
    pub topic: String,
    pub partition: i32,
    pub compartments_enabled: bool,
    pub job_bucket: Option<DateTime<Utc>>,
    pub offsets: Vec<SingleClusterOffsets>,
    pub pending_jobs: Vec<JobSpec>,
    pub planned_jobs: Vec<JobState>,
    pub planned_jobs_map: HashMap<String, usize>,
    pub metrics: Arc<SchedulerMetrics>,
}

impl PartitionState {
    pub fn new(
        topic: &str,
        partition: i32,
        num_clusters: usize,
        compartments_enabled: bool,
        metrics: Arc<SchedulerMetrics>,
    ) -> Self {
        if !compartments_enabled && num_clusters != 1 {
            panic!("compartments disabled but numClusters={num_clusters} (expected 1)");
        }
        let offsets = (0..num_clusters)
            .map(|cluster_id| {
                new_single_cluster_offsets_with_context(
                    metrics.clone(),
                    partition,
                    compartments_enabled,
                    cluster_id,
                )
            })
            .collect();
        Self {
            topic: topic.to_string(),
            partition,
            compartments_enabled,
            job_bucket: None,
            offsets,
            pending_jobs: Vec::new(),
            planned_jobs: Vec::new(),
            planned_jobs_map: HashMap::new(),
            metrics,
        }
    }

    pub fn update_end_offset(&mut self, cluster_id: usize, end: i64) {
        self.offsets[cluster_id].update_end_offset(end);
    }

    pub fn update_time(
        &mut self,
        ts: DateTime<Utc>,
        job_size: Duration,
    ) -> Result<Option<JobSpec>, String> {
        let new_bucket = truncate_time(ts, job_size);
        if self.job_bucket.is_none() {
            self.job_bucket = Some(new_bucket);
            return Ok(None);
        }
        let current = self.job_bucket.unwrap_or(new_bucket);
        match new_bucket.cmp(&current) {
            std::cmp::Ordering::Less => Err(format!(
                "time went backwards: {:?} < {:?} (offsets: {})",
                new_bucket,
                current,
                self.offsets_summary(false, false)
            )),
            std::cmp::Ordering::Equal => Ok(None),
            std::cmp::Ordering::Greater => {
                let mut ranges = HashMap::new();
                for (cluster_id, offsets) in self.offsets.iter_mut().enumerate() {
                    if offsets.start_offset == OFFSET_EMPTY {
                        continue;
                    }
                    if offsets.start_offset < offsets.end_offset {
                        ranges.insert(
                            cluster_id as i32,
                            OffsetRange {
                                start_offset: offsets.start_offset,
                                end_offset: offsets.end_offset,
                            },
                        );
                    }
                    offsets.start_offset = offsets.end_offset;
                }
                self.job_bucket = Some(new_bucket);
                if ranges.is_empty() {
                    return Ok(None);
                }
                if !self.compartments_enabled {
                    let r = ranges[&0];
                    return Ok(Some(JobSpec {
                        topic: self.topic.clone(),
                        partition: self.partition,
                        start_offset: r.start_offset,
                        end_offset: r.end_offset,
                        offset_ranges: HashMap::new(),
                    }));
                }
                Ok(Some(JobSpec {
                    topic: self.topic.clone(),
                    partition: self.partition,
                    start_offset: 0,
                    end_offset: 0,
                    offset_ranges: ranges,
                }))
            }
        }
    }

    pub fn replay_offsets_at_startup(
        &mut self,
        per_cluster: &[Vec<OffsetTime>],
        job_size: Duration,
    ) {
        if per_cluster.len() == 1 {
            for offset in &per_cluster[0] {
                self.update_end_offset(0, offset.offset);
                if let Ok(Some(job)) = self.update_time(offset.time, job_size) {
                    self.add_pending_job(job);
                }
            }
            return;
        }

        let first_time = per_cluster
            .iter()
            .filter_map(|offsets| offsets.first().map(|o| o.time))
            .min();
        let Some(first_time) = first_time else {
            return;
        };
        let mut cursors = vec![0usize; per_cluster.len()];
        let mut boundary = truncate_time(first_time, job_size);
        loop {
            if let Ok(Some(job)) = self.update_time(boundary, job_size) {
                self.add_pending_job(job);
            }
            let next = boundary + job_size;
            let mut remaining = false;
            for (cluster_id, offsets) in per_cluster.iter().enumerate() {
                let mut cursor = cursors[cluster_id];
                while cursor < offsets.len() && offsets[cursor].time < next {
                    self.update_end_offset(cluster_id, offsets[cursor].offset);
                    cursor += 1;
                }
                cursors[cluster_id] = cursor;
                if cursor < offsets.len() {
                    self.update_end_offset(cluster_id, offsets[cursor].offset);
                    remaining = true;
                }
            }
            if !remaining {
                return;
            }
            boundary = next;
        }
    }

    pub fn offsets_summary(&self, include_committed: bool, include_planned: bool) -> String {
        let mut out = String::new();
        for (cluster_id, offsets) in self.offsets.iter().enumerate() {
            if cluster_id > 0 {
                out.push(' ');
            }
            if self.compartments_enabled {
                out.push_str(&format!("{cluster_id}:"));
            }
            out.push_str(&format!(
                "[{},{})",
                offsets.start_offset, offsets.end_offset
            ));
            if include_committed {
                out.push_str(&format!(" committed={}", offsets.committed.offset()));
            }
            if include_planned {
                out.push_str(&format!(" planned={}", offsets.planned.offset()));
            }
        }
        out
    }

    pub fn init_commit(&mut self, cluster_id: usize, commit: i64) {
        self.offsets[cluster_id].committed.set(commit);
        self.offsets[cluster_id].planned.set(commit);
    }

    pub fn add_pending_job(&mut self, job: JobSpec) {
        self.pending_jobs.push(job);
    }

    pub fn add_planned_job(&mut self, id: &str, spec: JobSpec) {
        for (cluster_id, offset_range) in spec.ranges() {
            if self.offsets[cluster_id as usize]
                .planned
                .beyond_offset_range(offset_range)
            {
                panic!(
                    "planned job {id:?} for partition {} is behind the current planned offset: job={:?} current={}",
                    self.partition,
                    spec.ranges(),
                    self.offsets_summary(false, true)
                );
            }
        }
        self.planned_jobs.push(JobState {
            job_id: id.to_string(),
            spec: spec.clone(),
            complete: false,
        });
        self.planned_jobs_map
            .insert(id.to_string(), self.planned_jobs.len() - 1);
        for (cluster_id, offset_range) in spec.ranges() {
            self.offsets[cluster_id as usize]
                .planned
                .advance(id, offset_range);
        }
    }

    pub fn complete_job(&mut self, job_id: &str) -> Result<(), String> {
        let Some(&idx) = self.planned_jobs_map.get(job_id) else {
            return Err("job not found".into());
        };
        self.planned_jobs[idx].complete = true;

        while let Some(front) = self.planned_jobs.first().cloned() {
            if !front.complete {
                break;
            }
            self.planned_jobs.remove(0);
            self.planned_jobs_map.remove(&front.job_id);
            // Reindex shifted entries.
            for (i, js) in self.planned_jobs.iter().enumerate() {
                self.planned_jobs_map.insert(js.job_id.clone(), i);
            }
            for (cluster_id, offset_range) in front.spec.ranges() {
                self.offsets[cluster_id as usize]
                    .committed
                    .advance(&front.job_id, offset_range);
            }
        }
        let _ = idx;
        Ok(())
    }

    pub fn start_offset_empty(&self, cluster_id: usize) -> bool {
        self.offsets[cluster_id].start_offset == OFFSET_EMPTY
    }

    pub fn committed_offset(&self, cluster_id: usize) -> i64 {
        self.offsets[cluster_id].committed.offset()
    }

    pub fn committed_empty(&self, cluster_id: usize) -> bool {
        self.offsets[cluster_id].committed.empty()
    }

    pub fn planned_offset(&self, cluster_id: usize) -> i64 {
        self.offsets[cluster_id].planned.offset()
    }

    pub fn planned_empty(&self, cluster_id: usize) -> bool {
        self.offsets[cluster_id].planned.empty()
    }

    pub fn committed_beyond_spec(&self, spec: &JobSpec) -> SpecBeyond {
        classify_beyond_spec(spec, |cluster_id| {
            &self.offsets[cluster_id as usize].committed
        })
    }

    pub fn planned_beyond_spec(&self, spec: &JobSpec) -> SpecBeyond {
        classify_beyond_spec(spec, |cluster_id| {
            &self.offsets[cluster_id as usize].planned
        })
    }

    pub fn planned_valid_next_spec(&self, spec: &JobSpec) -> bool {
        for (cluster_id, offset_range) in spec.ranges() {
            if !self.offsets[cluster_id as usize]
                .planned
                .valid_next_offset_range(offset_range)
            {
                return false;
            }
        }
        true
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpecBeyond {
    None,
    Some,
    All,
}

pub fn classify_beyond_spec<'a>(
    spec: &JobSpec,
    offset_for: impl Fn(i32) -> &'a AdvancingOffset,
) -> SpecBeyond {
    let mut has_beyond = false;
    let mut has_not_beyond = false;
    for (cluster_id, offset_range) in spec.ranges() {
        if offset_for(cluster_id).beyond_offset_range(offset_range) {
            has_beyond = true;
        } else {
            has_not_beyond = true;
        }
    }
    match (has_beyond, has_not_beyond) {
        (true, true) => SpecBeyond::Some,
        (true, false) => SpecBeyond::All,
        _ => SpecBeyond::None,
    }
}

pub fn truncate_time(t: DateTime<Utc>, d: Duration) -> DateTime<Utc> {
    let ms = unix_ms(t);
    let width = d.as_millis() as i64;
    if width <= 0 {
        return t;
    }
    let truncated = ms.div_euclid(width) * width;
    system_time_from_ms(truncated)
}

#[allow(dead_code)]
fn _log_summary_hint(ps: &PartitionState) {
    info!("{}", ps.offsets_summary(true, true));
}
