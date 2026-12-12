//! Block-builder-scheduler job queue.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/scheduler/jobs.go

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tracing::{debug, info};

use crate::scheduler::metrics::SchedulerMetrics;
use crate::schedulerpb::{JobKey, JobSpec};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JobError {
    NoJobAvailable,
    NotFound,
    NotAssigned,
    BadEpoch,
    AlreadyExists,
    CreationDisallowed(String),
    Message(String),
}

impl std::fmt::Display for JobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            JobError::NoJobAvailable => f.write_str("no job available"),
            JobError::NotFound => f.write_str("job not found"),
            JobError::NotAssigned => f.write_str("job not assigned to given worker"),
            JobError::BadEpoch => f.write_str("bad epoch"),
            JobError::AlreadyExists => f.write_str("job already exists"),
            JobError::CreationDisallowed(e) => write!(f, "job creation policy disallowed job: {e}"),
            JobError::Message(e) => f.write_str(e),
        }
    }
}

impl std::error::Error for JobError {}

pub trait JobCreationPolicy<T>: Send + Sync {
    fn can_create_job(&self, key: &JobKey, spec: &T, existing: &[&T]) -> Result<(), String>;
}

pub struct NoOpJobCreationPolicy;

impl<T> JobCreationPolicy<T> for NoOpJobCreationPolicy {
    fn can_create_job(&self, _key: &JobKey, _spec: &T, _existing: &[&T]) -> Result<(), String> {
        Ok(())
    }
}

/// Allows at most partition_limit in-flight jobs per partition.
pub struct LimitPerPartitionJobCreationPolicy {
    pub partition_limit: usize,
}

impl JobCreationPolicy<JobSpec> for LimitPerPartitionJobCreationPolicy {
    fn can_create_job(
        &self,
        _key: &JobKey,
        spec: &JobSpec,
        existing: &[&JobSpec],
    ) -> Result<(), String> {
        let mut remaining = self.partition_limit as isize - 1; // -1: we're about to add one.
        for existing_spec in existing {
            if existing_spec.topic != spec.topic || existing_spec.partition != spec.partition {
                continue;
            }
            remaining -= 1;
            if remaining < 0 {
                return Err(format!(
                    "partition {} already has {} in-flight jobs (limit {})",
                    spec.partition, self.partition_limit, self.partition_limit
                ));
            }
        }
        Ok(())
    }
}

#[derive(Clone)]
struct Job<T> {
    key: JobKey,
    assignee: String,
    lease_expiry: Instant,
    fail_count: i64,
    spec: T,
}

pub struct JobQueue<T> {
    lease_expiry: Duration,
    creation_policy: Mutex<Arc<dyn JobCreationPolicy<T>>>,
    job_failures_allowed: i64,
    metrics: SchedulerMetrics,

    inner: Mutex<JobQueueInner<T>>,
}

struct JobQueueInner<T> {
    epoch: i64,
    jobs: HashMap<String, Job<T>>,
    unassigned: Vec<String>,
}

impl<T: Clone + Send + Sync + 'static> JobQueue<T> {
    pub fn new(
        lease_expiry: Duration,
        creation_policy: Arc<dyn JobCreationPolicy<T>>,
        job_failures_allowed: i64,
        metrics: SchedulerMetrics,
    ) -> Self {
        Self {
            lease_expiry,
            creation_policy: Mutex::new(creation_policy),
            job_failures_allowed,
            metrics,
            inner: Mutex::new(JobQueueInner {
                epoch: 0,
                jobs: HashMap::new(),
                unassigned: Vec::new(),
            }),
        }
    }

    /// assign assigns the highest-priority unassigned job to the given worker.
    pub fn assign(&self, worker_id: &str) -> Result<(JobKey, T), JobError> {
        if worker_id.is_empty() {
            return Err(JobError::Message("workerID cannot be empty".into()));
        }
        let mut inner = self.inner.lock();
        if inner.unassigned.is_empty() {
            return Err(JobError::NoJobAvailable);
        }
        let id = inner.unassigned.remove(0);
        let epoch = inner.epoch;
        inner.epoch += 1;
        let job = inner
            .jobs
            .get_mut(&id)
            .ok_or_else(|| JobError::Message("job missing from queue".into()))?;
        job.key.epoch = epoch;
        job.assignee = worker_id.to_string();
        job.lease_expiry = Instant::now() + self.lease_expiry;
        info!(job_id = %job.key.id, epoch = job.key.epoch, worker_id, "assigned job");
        Ok((job.key.clone(), job.spec.clone()))
    }

    /// importJob imports a job during recovery.
    pub fn import_job(&self, key: JobKey, worker_id: &str, spec: T) -> Result<(), JobError> {
        if key.id.is_empty() {
            return Err(JobError::Message("jobID cannot be empty".into()));
        }
        if worker_id.is_empty() {
            return Err(JobError::Message("workerID cannot be empty".into()));
        }
        let mut inner = self.inner.lock();
        if key.epoch >= inner.epoch {
            inner.epoch = key.epoch + 1;
        }
        if let Some(j) = inner.jobs.get_mut(&key.id) {
            if key.epoch < j.key.epoch {
                return Err(JobError::BadEpoch);
            }
            if key.epoch == j.key.epoch {
                if j.assignee != worker_id {
                    return Err(JobError::NotAssigned);
                }
            } else {
                j.assignee = worker_id.to_string();
                j.key = key;
                j.spec = spec;
            }
        } else {
            inner.jobs.insert(
                key.id.clone(),
                Job {
                    key,
                    assignee: worker_id.to_string(),
                    lease_expiry: Instant::now() + self.lease_expiry,
                    fail_count: 0,
                    spec,
                },
            );
        }
        Ok(())
    }

    pub fn add(&self, id: &str, spec: T) -> Result<(), JobError> {
        let mut inner = self.inner.lock();
        if inner.jobs.contains_key(id) {
            return Err(JobError::AlreadyExists);
        }
        let existing: Vec<&T> = inner.jobs.values().map(|j| &j.spec).collect();
        if let Err(err) = self.creation_policy.lock().can_create_job(
            &JobKey {
                id: id.to_string(),
                epoch: 0,
            },
            &spec,
            &existing,
        ) {
            return Err(JobError::CreationDisallowed(err));
        }
        inner.jobs.insert(
            id.to_string(),
            Job {
                key: JobKey {
                    id: id.to_string(),
                    epoch: 0,
                },
                assignee: String::new(),
                lease_expiry: Instant::now() + self.lease_expiry,
                fail_count: 0,
                spec,
            },
        );
        inner.unassigned.push(id.to_string());
        info!(job_id = %id, "created job");
        Ok(())
    }

    pub fn renew_lease(&self, key: &JobKey, worker_id: &str) -> Result<(), JobError> {
        if key.id.is_empty() {
            return Err(JobError::Message("jobID cannot be empty".into()));
        }
        if worker_id.is_empty() {
            return Err(JobError::Message("workerID cannot be empty".into()));
        }
        let mut inner = self.inner.lock();
        let j = inner.jobs.get_mut(&key.id).ok_or(JobError::NotFound)?;
        if j.key.epoch != key.epoch {
            return Err(JobError::BadEpoch);
        }
        if j.assignee != worker_id {
            return Err(JobError::NotAssigned);
        }
        j.lease_expiry = Instant::now() + self.lease_expiry;
        debug!(job_id = %key.id, epoch = key.epoch, worker_id, "renewed lease");
        Ok(())
    }

    pub fn complete_job(&self, key: &JobKey, worker_id: &str) -> Result<(), JobError> {
        if key.id.is_empty() {
            return Err(JobError::Message("jobID cannot be empty".into()));
        }
        if worker_id.is_empty() {
            return Err(JobError::Message("workerID cannot be empty".into()));
        }
        let mut inner = self.inner.lock();
        let j = inner.jobs.get(&key.id).ok_or(JobError::NotFound)?;
        if j.key.epoch != key.epoch {
            return Err(JobError::BadEpoch);
        }
        if j.assignee != worker_id {
            return Err(JobError::NotAssigned);
        }
        inner.jobs.remove(&key.id);
        // remove from unassigned list if present
        inner.unassigned.retain(|id| id != &key.id);
        info!(job_id = %key.id, epoch = key.epoch, worker_id, "removed completed job from queue");
        Ok(())
    }

    pub fn clear_expired_leases(&self) {
        let now = Instant::now();
        let mut inner = self.inner.lock();
        let mut expired = Vec::new();
        for j in inner.jobs.values_mut() {
            if !j.assignee.is_empty() && now > j.lease_expiry {
                let prior = std::mem::take(&mut j.assignee);
                j.fail_count += 1;
                expired.push((j.key.id.clone(), j.key.epoch, prior, j.fail_count));
            }
        }
        for (id, epoch, prior, fail_count) in expired {
            // An expired job gets to go to the front of the unassigned list.
            inner.unassigned.insert(0, id.clone());
            if fail_count > self.job_failures_allowed {
                self.metrics.persistent_job_failures.inc();
                tracing::error!(job_id = %id, epoch, assignee = %prior, fail_count, "job failed in a persistent manner");
            } else {
                info!(job_id = %id, epoch, assignee = %prior, "unassigned expired lease");
            }
        }
    }

    pub fn remove_job(&self, key: &JobKey) {
        let mut inner = self.inner.lock();
        if let Some(j) = inner.jobs.remove(&key.id) {
            if j.assignee.is_empty() {
                inner.unassigned.retain(|id| id != &key.id);
            }
        }
        debug!(job_id = %key.id, epoch = key.epoch, "removed job");
    }

    pub fn count(&self) -> usize {
        self.inner.lock().jobs.len()
    }

    pub fn assigned(&self) -> usize {
        self.inner
            .lock()
            .jobs
            .values()
            .filter(|j| !j.assignee.is_empty())
            .count()
    }

    pub fn set_epoch(&self, epoch: i64) {
        self.inner.lock().epoch = epoch;
    }

    #[doc(hidden)]
    pub fn set_lease_expiry_for_test(&self, id: &str, expiry: Instant) {
        if let Some(job) = self.inner.lock().jobs.get_mut(id) {
            job.lease_expiry = expiry;
        }
    }

    #[doc(hidden)]
    pub fn set_creation_policy(&self, policy: Arc<dyn JobCreationPolicy<T>>) {
        *self.creation_policy.lock() = policy;
    }

    pub fn job(&self, id: &str) -> Option<JobSnapshot<T>> {
        let inner = self.inner.lock();
        inner.jobs.get(id).map(|j| JobSnapshot {
            key: j.key.clone(),
            assignee: j.assignee.clone(),
            lease_expiry: j.lease_expiry,
            fail_count: j.fail_count,
            spec: j.spec.clone(),
        })
    }

    pub fn jobs_snapshot(&self) -> Vec<JobSnapshot<T>> {
        self.inner
            .lock()
            .jobs
            .values()
            .map(|j| JobSnapshot {
                key: j.key.clone(),
                assignee: j.assignee.clone(),
                lease_expiry: j.lease_expiry,
                fail_count: j.fail_count,
                spec: j.spec.clone(),
            })
            .collect()
    }
}

#[derive(Clone)]
pub struct JobSnapshot<T> {
    pub key: JobKey,
    pub assignee: String,
    pub lease_expiry: Instant,
    pub fail_count: i64,
    pub spec: T,
}

/// jobIDForSpec builds a stable ID for a job based on its start offsets.
pub fn job_id_for_spec(compartments_enabled: bool, spec: &JobSpec) -> String {
    if !compartments_enabled {
        return format!("{}/{}/{}", spec.topic, spec.partition, spec.start_offset);
    }
    let mut clusters: Vec<i32> = spec.offset_ranges.keys().copied().collect();
    clusters.sort_unstable();
    let mut out = format!("{}/{}/", spec.topic, spec.partition);
    for (i, cluster) in clusters.iter().enumerate() {
        if i > 0 {
            out.push('-');
        }
        let range = &spec.offset_ranges[cluster];
        out.push_str(&format!("{}:{}", cluster, range.start_offset));
    }
    out
}

pub fn err_is(err: &JobError, target: &JobError) -> bool {
    std::mem::discriminant(err) == std::mem::discriminant(target)
}

// Convenience predicates matching Go's errors.Is for the sentinel errors.
pub fn is_no_job_available(err: &JobError) -> bool {
    matches!(err, JobError::NoJobAvailable)
}
pub fn is_not_found(err: &JobError) -> bool {
    matches!(err, JobError::NotFound)
}
pub fn is_not_assigned(err: &JobError) -> bool {
    matches!(err, JobError::NotAssigned)
}
pub fn is_bad_epoch(err: &JobError) -> bool {
    matches!(err, JobError::BadEpoch)
}
pub fn is_already_exists(err: &JobError) -> bool {
    matches!(err, JobError::AlreadyExists)
}
pub fn is_creation_disallowed(err: &JobError) -> bool {
    matches!(err, JobError::CreationDisallowed(_))
}

#[allow(dead_code)]
fn _assert_job_spec_clone(_: &JobSpec) {}
