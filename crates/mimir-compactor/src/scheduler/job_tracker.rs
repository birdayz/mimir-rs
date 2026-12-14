//! Pending/active job tracking, lease lifecycle, retries, and planning.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/job_tracker.go.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use mimir_proto::compactorschedulerpb::LeaseJobResponse;
use parking_lot::Mutex;
use tracing::error;

use super::job::{TrackedCompactionJob, TrackedPlanJob, INFINITE_LEASES, PLAN_JOB_ID};
use super::lane_policy::{Lane, LanePolicy, LaneTransition, RotationTransition};
use super::metrics::{TrackerMetrics, JOB_TYPE_COMPACTION, JOB_TYPE_PLAN};
use super::persistence::{JobPersister, PersistenceError, TrackedJob};

pub trait Clock: Send + Sync {
    fn now(&self) -> SystemTime;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

#[derive(Debug, Clone)]
pub struct MockClock {
    now: Arc<Mutex<SystemTime>>,
}

impl MockClock {
    pub fn new(now: SystemTime) -> Self {
        Self {
            now: Arc::new(Mutex::new(now)),
        }
    }

    pub fn now(&self) -> SystemTime {
        *self.now.lock()
    }

    pub fn set(&self, now: SystemTime) {
        *self.now.lock() = now;
    }

    pub fn advance(&self, duration: Duration) {
        let mut now = self.now.lock();
        *now += duration;
    }
}

impl Clock for MockClock {
    fn now(&self) -> SystemTime {
        MockClock::now(self)
    }
}

#[derive(Clone, Debug)]
pub struct OfferResult {
    pub accepted: usize,
    pub found: bool,
    pub transitions: Vec<LaneTransition>,
}

#[derive(Clone)]
enum ConcreteJob {
    Plan(Arc<TrackedPlanJob>),
    Opaque,
}

struct JobTrackerState {
    pending: HashMap<Lane, VecDeque<Arc<dyn TrackedJob>>>,
    active: VecDeque<Arc<dyn TrackedJob>>,
    is_plan_job_leased: bool,
    incomplete_jobs: HashMap<String, Arc<dyn TrackedJob>>,
    complete_plan_time: Option<SystemTime>,
    complete_compaction_jobs: Vec<Arc<TrackedCompactionJob>>,
    plan_job: Option<Arc<TrackedPlanJob>>,
}

type TrackedJobList = Vec<Arc<dyn TrackedJob>>;

pub struct JobTracker {
    persister: Arc<dyn JobPersister>,
    tenant: String,
    clock: Arc<dyn Clock>,
    lane_policy: Arc<dyn LanePolicy>,
    max_leases: usize,
    repeated_failure_report_threshold: usize,
    metrics: Mutex<TrackerMetrics>,
    state: Mutex<JobTrackerState>,
}

impl JobTracker {
    pub fn new(
        persister: Arc<dyn JobPersister>,
        tenant: impl Into<String>,
        clock: Arc<dyn Clock>,
        lane_policy: Arc<dyn LanePolicy>,
        max_leases: usize,
        repeated_failure_report_threshold: usize,
        metrics: TrackerMetrics,
    ) -> Self {
        let pending = lane_policy
            .all_lanes()
            .into_iter()
            .map(|lane| (lane, VecDeque::new()))
            .collect();
        Self {
            persister,
            tenant: tenant.into(),
            clock,
            lane_policy,
            max_leases,
            repeated_failure_report_threshold,
            metrics: Mutex::new(metrics),
            state: Mutex::new(JobTrackerState {
                pending,
                active: VecDeque::new(),
                is_plan_job_leased: false,
                incomplete_jobs: HashMap::new(),
                complete_plan_time: None,
                complete_compaction_jobs: Vec::new(),
                plan_job: None,
            }),
        }
    }

    fn to_pending_back(
        state: &mut JobTrackerState,
        lane_policy: &dyn LanePolicy,
        job: Arc<dyn TrackedJob>,
    ) {
        let lane = lane_policy.lane_for_job(job.as_ref());
        state
            .incomplete_jobs
            .insert(job.id().to_owned(), job.clone());
        state.pending.entry(lane).or_default().push_back(job);
    }

    fn to_pending_front(
        state: &mut JobTrackerState,
        lane_policy: &dyn LanePolicy,
        job: Arc<dyn TrackedJob>,
    ) -> (Lane, bool) {
        let lane = lane_policy.lane_for_job(job.as_ref());
        let queue = state.pending.entry(lane).or_default();
        let was_empty = queue.is_empty();
        state
            .incomplete_jobs
            .insert(job.id().to_owned(), job.clone());
        queue.push_front(job);
        (lane, was_empty)
    }

    fn copy_current(
        state: &JobTrackerState,
        job: &Arc<dyn TrackedJob>,
    ) -> (Arc<dyn TrackedJob>, ConcreteJob) {
        if job.id() == PLAN_JOB_ID {
            if let Some(plan) = &state.plan_job {
                let copied = Arc::new(plan.copy_job());
                return (copied.clone(), ConcreteJob::Plan(copied));
            }
        } else if let Some(compaction) = job.as_compaction() {
            let copied: Arc<dyn TrackedJob> = Arc::new(compaction.copy_job());
            return (copied, ConcreteJob::Opaque);
        }
        (job.copy_base(), ConcreteJob::Opaque)
    }

    fn store_copy(state: &mut JobTrackerState, copied: ConcreteJob) {
        match copied {
            ConcreteJob::Plan(job) => state.plan_job = Some(job),
            ConcreteJob::Opaque => {}
        }
    }

    pub fn recover_from(
        &self,
        compaction_jobs: Vec<TrackedCompactionJob>,
        plan_job: Option<TrackedPlanJob>,
    ) {
        let mut state = self.state.lock();
        let mut leased: Vec<Arc<dyn TrackedJob>> = Vec::new();
        let mut pending: Vec<Arc<dyn TrackedJob>> = Vec::new();

        if let Some(plan_job) = plan_job {
            let job = Arc::new(plan_job);
            state.plan_job = Some(job.clone());
            if job.is_leased() {
                state.is_plan_job_leased = true;
                leased.push(job);
            } else if job.is_complete() {
                state.complete_plan_time = Some(job.status_time());
            } else {
                pending.push(job);
            }
        }

        for job in compaction_jobs {
            let job = Arc::new(job);
            if job.is_leased() {
                leased.push(job);
            } else if job.is_complete() {
                state.complete_compaction_jobs.push(job);
            } else {
                pending.push(job);
            }
        }

        pending.sort_by_key(|job| job.order());
        for job in pending {
            Self::to_pending_back(&mut state, self.lane_policy.as_ref(), job);
        }

        leased.sort_by_key(|job| job.status_time());
        for job in leased {
            state
                .incomplete_jobs
                .insert(job.id().to_owned(), job.clone());
            state.active.push_back(job);
        }

        let pending_jobs: Vec<Arc<dyn TrackedJob>> = state
            .pending
            .values()
            .flat_map(|jobs| jobs.iter().cloned())
            .collect();
        let leased_jobs: Vec<Arc<dyn TrackedJob>> = state.active.iter().cloned().collect();
        let pending_refs: Vec<&dyn TrackedJob> =
            pending_jobs.iter().map(|job| job.as_ref()).collect();
        let leased_refs: Vec<&dyn TrackedJob> =
            leased_jobs.iter().map(|job| job.as_ref()).collect();
        let metrics = self.metrics.lock();
        metrics.queue.recover(&pending_refs, &leased_refs);
    }

    pub fn lease(&self, lane: Lane) -> Result<(Option<LeaseJobResponse>, bool), PersistenceError> {
        let mut state = self.state.lock();
        let Some(job) = state
            .pending
            .get(&lane)
            .and_then(|jobs| jobs.front())
            .cloned()
        else {
            return Ok((None, false));
        };

        let (copied, concrete) = Self::copy_current(&state, &job);
        copied.mark_leased(self.clock.now());
        self.persister.write_job(copied.clone())?;
        Self::store_copy(&mut state, concrete);

        if let Some(queue) = state.pending.get_mut(&lane) {
            queue.pop_front();
        }
        if copied.id() == PLAN_JOB_ID {
            state.is_plan_job_leased = true;
        }
        state
            .incomplete_jobs
            .insert(copied.id().to_owned(), copied.clone());
        state.active.push_back(copied.clone());
        self.metrics.lock().queue.leased(copied.as_ref());

        let became_empty = state.pending.get(&lane).is_none_or(VecDeque::is_empty);
        Ok((Some(copied.to_lease_response(&self.tenant)), became_empty))
    }

    pub fn is_pending_empty(&self, lane: Lane) -> bool {
        self.state
            .lock()
            .pending
            .get(&lane)
            .is_none_or(VecDeque::is_empty)
    }

    pub fn non_empty_lanes(&self) -> Vec<Lane> {
        let state = self.state.lock();
        self.lane_policy
            .all_lanes()
            .into_iter()
            .filter(|lane| state.pending.get(lane).is_some_and(|jobs| !jobs.is_empty()))
            .collect()
    }

    pub fn remove(
        &self,
        id: &str,
        epoch: i64,
        complete: bool,
    ) -> Result<(bool, Option<Lane>), PersistenceError> {
        let mut state = self.state.lock();
        let Some(job) = state.incomplete_jobs.get(id).cloned() else {
            return Ok((false, None));
        };
        if job.epoch() != epoch {
            return Ok((false, None));
        }

        if state.is_plan_job_leased && id == PLAN_JOB_ID {
            let deletes = self.completed_jobs_with(&state, Some(job.clone()));
            self.persister
                .write_and_delete_jobs(&[], &deletes)
                .map_err(|err| PersistenceError::Message(format!("failed deleting jobs: {err}")))?;
            Self::stop_tracking_complete_compaction_jobs(&mut state);
        } else if state.is_plan_job_leased && complete {
            let Some(compaction) = job.as_compaction() else {
                return Err(PersistenceError::Message(
                    "unexpected job type encountered".into(),
                ));
            };
            let completed = Arc::new(compaction.copy_job());
            completed.mark_complete(self.clock.now());
            let completed_tracked: Arc<dyn TrackedJob> = completed.clone();
            self.persister
                .write_and_delete_jobs(&[completed_tracked], &[])
                .map_err(|err| {
                    PersistenceError::Message(format!("failed writing complete job: {err}"))
                })?;
            state.complete_compaction_jobs.push(completed);
        } else {
            self.persister
                .delete_job(job.clone())
                .map_err(|err| PersistenceError::Message(format!("failed deleting job: {err}")))?;
        }

        state.incomplete_jobs.remove(id);
        if job.is_leased() {
            Self::remove_active(&mut state, id);
            self.metrics.lock().queue.complete(job.as_ref());
            return Ok((true, None));
        }

        let lane = self.lane_policy.lane_for_job(job.as_ref());
        if let Some(queue) = state.pending.get_mut(&lane) {
            Self::remove_from_queue(queue, id);
        }
        self.metrics.lock().queue.drop_pending(job.as_ref());
        let emptied = state
            .pending
            .get(&lane)
            .is_some_and(VecDeque::is_empty)
            .then_some(lane);
        Ok((true, emptied))
    }

    pub fn maintenance(
        &self,
        lease_duration: Duration,
        enforce_lease_expiration: bool,
        plan: bool,
        planning_interval: Duration,
        compaction_wait_period: Duration,
    ) -> Result<Vec<Lane>, PersistenceError> {
        let mut state = self.state.lock();
        let now = self.clock.now();

        let (revive_jobs, delete_jobs) = if enforce_lease_expiration {
            self.compute_lease_expiration(&state, lease_duration, now)
        } else {
            (Vec::new(), Vec::new())
        };
        let plan_job = if plan {
            self.compute_plan(&state, planning_interval, compaction_wait_period, now)
        } else {
            None
        };

        if revive_jobs.is_empty() && delete_jobs.is_empty() && plan_job.is_none() {
            return Ok(Vec::new());
        }

        let mut write_jobs = revive_jobs.clone();
        if let Some(plan_job) = &plan_job {
            write_jobs.push(plan_job.clone());
        }
        self.persister
            .write_and_delete_jobs(&write_jobs, &delete_jobs)
            .map_err(|err| {
                PersistenceError::Message(format!(
                    "failed persisting during job tracker maintenance: {err}"
                ))
            })?;

        let mut became_non_empty = Vec::new();
        for job in revive_jobs {
            self.track_failure(job.as_ref());
            let id = job.id().to_owned();
            if id == PLAN_JOB_ID {
                Self::stop_tracking_complete_compaction_jobs(&mut state);
            }

            Self::remove_active(&mut state, &id);
            let (lane, was_empty) =
                Self::to_pending_front(&mut state, self.lane_policy.as_ref(), job.clone());
            if was_empty {
                became_non_empty.push(lane);
            }
            self.metrics.lock().queue.revive(job.as_ref());
        }

        for job in delete_jobs {
            if job.is_leased() {
                self.track_failure(job.as_ref());
                self.metrics.lock().queue.complete(job.as_ref());
                Self::remove_active(&mut state, job.id());
                state.incomplete_jobs.remove(job.id());
            }
        }

        if let Some(plan_job) = plan_job {
            state.plan_job = Some(plan_job.clone());
            let (lane, was_empty) =
                Self::to_pending_front(&mut state, self.lane_policy.as_ref(), plan_job.clone());
            if was_empty {
                became_non_empty.push(lane);
            }
            self.metrics.lock().queue.pending(plan_job.as_ref());
            state.complete_plan_time = None;
        }

        Ok(became_non_empty)
    }

    fn compute_lease_expiration(
        &self,
        state: &JobTrackerState,
        lease_duration: Duration,
        now: SystemTime,
    ) -> (TrackedJobList, TrackedJobList) {
        let mut revive_jobs = Vec::new();
        let mut delete_jobs = Vec::new();

        for job in &state.active {
            let expired = now
                .duration_since(job.status_time())
                .map(|elapsed| elapsed > lease_duration)
                .unwrap_or(false);
            if !expired {
                break;
            }

            if self.can_retry(job.as_ref()) {
                let (copied, _) = Self::copy_current(state, job);
                copied.clear_lease();
                if copied.id() == PLAN_JOB_ID {
                    delete_jobs.extend(
                        state
                            .complete_compaction_jobs
                            .iter()
                            .map(|job| job.clone() as Arc<dyn TrackedJob>),
                    );
                }
                revive_jobs.push(copied);
            } else {
                delete_jobs.push(job.clone());
            }
        }

        (revive_jobs, delete_jobs)
    }

    fn compute_plan(
        &self,
        state: &JobTrackerState,
        planning_interval: Duration,
        compaction_wait_period: Duration,
        now: SystemTime,
    ) -> Option<Arc<TrackedPlanJob>> {
        if state.incomplete_jobs.contains_key(PLAN_JOB_ID) {
            return None;
        }

        let complete_plan_time = state
            .complete_plan_time
            .unwrap_or_else(super::job::go_zero_time);
        let next_planning_window = next_planning_window(
            complete_plan_time,
            planning_interval,
            compaction_wait_period,
        )?;
        if now < next_planning_window {
            return None;
        }

        Some(Arc::new(TrackedPlanJob::new(now)))
    }

    pub fn renew_lease(&self, id: &str, epoch: i64) -> bool {
        let mut state = self.state.lock();
        let Some(job) = state.incomplete_jobs.get(id).cloned() else {
            return false;
        };
        if !job.is_leased() || job.epoch() != epoch {
            return false;
        }

        job.renew_lease(self.clock.now());
        if let Some(index) = state
            .active
            .iter()
            .position(|candidate| candidate.id() == id)
        {
            if let Some(job) = state.active.remove(index) {
                state.active.push_back(job);
            }
        }
        true
    }

    pub fn cancel_lease(
        &self,
        id: &str,
        epoch: i64,
        interrupted: bool,
    ) -> Result<(bool, Option<Lane>), PersistenceError> {
        let mut state = self.state.lock();
        let Some(job) = state.incomplete_jobs.get(id).cloned() else {
            return Ok((false, None));
        };
        if !job.is_leased() || job.epoch() != epoch {
            return Ok((false, None));
        }

        let revive = interrupted || self.can_retry(job.as_ref());
        let mut became_pending = None;
        if revive {
            let (copied, concrete) = Self::copy_current(&state, &job);
            copied.clear_lease();
            if interrupted {
                copied.decrement_lease_count();
            }

            if copied.id() == PLAN_JOB_ID {
                let deletes = self.completed_jobs_with(&state, None);
                self.persister
                    .write_and_delete_jobs(std::slice::from_ref(&copied), &deletes)?;
            } else {
                self.persister.write_job(copied.clone())?;
            }

            Self::remove_active(&mut state, id);
            let (lane, was_empty) =
                Self::to_pending_front(&mut state, self.lane_policy.as_ref(), copied.clone());
            self.metrics.lock().queue.revive(copied.as_ref());
            if was_empty {
                became_pending = Some(lane);
            }
            Self::store_copy(&mut state, concrete);
        } else {
            self.persister.delete_job(job.clone())?;
            self.metrics.lock().queue.complete(job.as_ref());
            Self::remove_active(&mut state, id);
            state.incomplete_jobs.remove(id);
        }

        if !interrupted {
            self.track_failure(job.as_ref());
        }
        if id == PLAN_JOB_ID {
            Self::stop_tracking_complete_compaction_jobs(&mut state);
        }

        Ok((true, became_pending))
    }

    pub fn offer_compaction_jobs(
        &self,
        jobs: Vec<Arc<TrackedCompactionJob>>,
        plan_job_epoch: i64,
    ) -> Result<OfferResult, PersistenceError> {
        let mut state = self.state.lock();
        let Some(plan_job) = self.check_plan_job_epoch(&state, plan_job_epoch) else {
            return Ok(OfferResult {
                accepted: 0,
                found: false,
                transitions: Vec::new(),
            });
        };

        let mut conflicts: HashSet<Vec<u8>> = HashSet::new();
        if !jobs.is_empty() {
            for job in &state.complete_compaction_jobs {
                add_blocks_to_conflict_map(&mut conflicts, job.as_ref());
            }
            for job in &state.active {
                if let Some(compaction) = job.as_compaction() {
                    add_blocks_to_conflict_map(&mut conflicts, compaction);
                }
            }
        }

        let mut accepted_jobs = Vec::with_capacity(jobs.len() + 1);
        for job in jobs {
            if let Some(previous) = state.incomplete_jobs.get(job.id()) {
                if previous.is_leased() {
                    continue;
                }
            }
            if job_conflicts(&conflicts, job.as_ref()) {
                continue;
            }
            accepted_jobs.push(job);
        }

        let prevent_delete_ids: HashSet<String> = accepted_jobs
            .iter()
            .map(|job| job.id().to_owned())
            .collect();
        let pending_count: usize = state.pending.values().map(VecDeque::len).sum();
        let mut delete_jobs: Vec<Arc<dyn TrackedJob>> =
            Vec::with_capacity(state.complete_compaction_jobs.len() + pending_count);
        for job in &state.complete_compaction_jobs {
            if !prevent_delete_ids.contains(job.id()) {
                delete_jobs.push(job.clone());
            }
        }
        for queue in state.pending.values() {
            for job in queue {
                if !prevent_delete_ids.contains(job.id()) {
                    delete_jobs.push(job.clone());
                }
            }
        }

        let plan_copy = Arc::new(plan_job.copy_job());
        plan_copy.mark_complete(self.clock.now());
        state.plan_job = Some(plan_copy.clone());
        let mut write_jobs: Vec<Arc<dyn TrackedJob>> = accepted_jobs
            .iter()
            .map(|job| job.clone() as Arc<dyn TrackedJob>)
            .collect();
        write_jobs.push(plan_copy.clone());

        self.persister
            .write_and_delete_jobs(&write_jobs, &delete_jobs)
            .map_err(|err| {
                PersistenceError::Message(format!("failed writing offered jobs: {err}"))
            })?;

        state.complete_plan_time = Some(plan_copy.status_time());
        let previous_non_empty = self.non_empty_lane_set(&state);

        let stale_jobs: Vec<Arc<dyn TrackedJob>> = state
            .pending
            .values()
            .flat_map(|jobs| jobs.iter().cloned())
            .collect();
        for job in stale_jobs {
            state.incomplete_jobs.remove(job.id());
            self.metrics.lock().queue.drop_pending(job.as_ref());
        }
        state.pending = self
            .lane_policy
            .all_lanes()
            .into_iter()
            .map(|lane| (lane, VecDeque::new()))
            .collect();
        for job in &accepted_jobs {
            Self::to_pending_back(&mut state, self.lane_policy.as_ref(), job.clone());
            self.metrics.lock().queue.pending(job.as_ref());
        }

        Self::stop_tracking_complete_compaction_jobs(&mut state);
        Self::remove_active(&mut state, PLAN_JOB_ID);
        state.incomplete_jobs.remove(PLAN_JOB_ID);
        self.metrics.lock().queue.complete(plan_job.as_ref());

        let transitions =
            lane_transitions_between(&previous_non_empty, &self.non_empty_lane_set(&state));
        Ok(OfferResult {
            accepted: accepted_jobs.len(),
            found: true,
            transitions,
        })
    }

    fn non_empty_lane_set(&self, state: &JobTrackerState) -> HashSet<Lane> {
        state
            .pending
            .iter()
            .filter_map(|(lane, jobs)| (!jobs.is_empty()).then_some(*lane))
            .collect()
    }

    fn check_plan_job_epoch(
        &self,
        state: &JobTrackerState,
        epoch: i64,
    ) -> Option<Arc<TrackedPlanJob>> {
        let job = state.incomplete_jobs.get(PLAN_JOB_ID)?;
        if !job.is_leased() || job.epoch() != epoch {
            return None;
        }
        state
            .plan_job
            .as_ref()
            .filter(|plan| plan.id() == job.id())
            .cloned()
    }

    pub fn cleanup_metrics(&self) {
        self.metrics.lock().clear();
    }

    pub fn tracked_jobs_for_test(&self) -> (Vec<String>, Vec<String>, Vec<String>) {
        let state = self.state.lock();
        let pending_ids = self
            .lane_policy
            .all_lanes()
            .into_iter()
            .filter_map(|lane| state.pending.get(&lane))
            .flat_map(|jobs| jobs.iter().map(|job| job.id().to_owned()))
            .collect();
        let active = state.active.iter().map(|job| job.id().to_owned()).collect();
        let completed = state
            .complete_compaction_jobs
            .iter()
            .map(|job| job.id().to_owned())
            .collect();
        (pending_ids, active, completed)
    }

    pub fn completion_state_for_test(&self) -> (bool, Option<SystemTime>) {
        let state = self.state.lock();
        (state.is_plan_job_leased, state.complete_plan_time)
    }

    pub fn set_complete_plan_time_for_test(&self, complete_plan_time: Option<SystemTime>) {
        self.state.lock().complete_plan_time = complete_plan_time;
    }

    pub fn incomplete_job_count(&self) -> usize {
        self.state.lock().incomplete_jobs.len()
    }

    pub fn get_job_for_test(&self, id: &str) -> Option<Arc<dyn TrackedJob>> {
        self.state.lock().incomplete_jobs.get(id).cloned()
    }

    fn track_failure(&self, job: &dyn TrackedJob) {
        if self.repeated_failure_report_threshold != INFINITE_LEASES
            && job.num_leases() as usize > self.repeated_failure_report_threshold
        {
            self.metrics.lock().repeated_job_failures.inc();
            error!(
                job_id = job.id(),
                num_leases = job.num_leases(),
                "job is repeatedly failing"
            );
        }
    }

    fn can_retry(&self, job: &dyn TrackedJob) -> bool {
        job.id() == PLAN_JOB_ID
            || self.max_leases == INFINITE_LEASES
            || (job.num_leases() as usize) < self.max_leases
    }

    fn stop_tracking_complete_compaction_jobs(state: &mut JobTrackerState) {
        state.is_plan_job_leased = false;
        state.complete_compaction_jobs.clear();
    }

    fn completed_jobs_with(
        &self,
        state: &JobTrackerState,
        additional: Option<Arc<dyn TrackedJob>>,
    ) -> Vec<Arc<dyn TrackedJob>> {
        let mut jobs: Vec<Arc<dyn TrackedJob>> = state
            .complete_compaction_jobs
            .iter()
            .map(|job| job.clone() as Arc<dyn TrackedJob>)
            .collect();
        jobs.extend(additional);
        jobs
    }

    fn remove_active(state: &mut JobTrackerState, id: &str) -> Option<Arc<dyn TrackedJob>> {
        let index = state.active.iter().position(|job| job.id() == id)?;
        state.active.remove(index)
    }

    fn remove_from_queue(queue: &mut VecDeque<Arc<dyn TrackedJob>>, id: &str) {
        if let Some(index) = queue.iter().position(|job| job.id() == id) {
            queue.remove(index);
        }
    }

    pub fn persister(&self) -> Arc<dyn JobPersister> {
        self.persister.clone()
    }
}

fn add_blocks_to_conflict_map(conflict: &mut HashSet<Vec<u8>>, job: &TrackedCompactionJob) {
    for block in &job.value.blocks {
        conflict.insert(block.clone());
    }
}

fn job_conflicts(conflict: &HashSet<Vec<u8>>, job: &TrackedCompactionJob) -> bool {
    job.value
        .blocks
        .iter()
        .any(|block| conflict.contains(block))
}

fn lane_transitions_between(before: &HashSet<Lane>, after: &HashSet<Lane>) -> Vec<LaneTransition> {
    let mut transitions = Vec::new();
    for lane in after {
        if !before.contains(lane) {
            transitions.push(LaneTransition::add(*lane));
        }
    }
    for lane in before {
        if !after.contains(lane) {
            transitions.push(LaneTransition::remove(*lane));
        }
    }
    transitions
}

fn next_planning_window(
    complete_plan_time: SystemTime,
    planning_interval: Duration,
    compaction_wait_period: Duration,
) -> Option<SystemTime> {
    let interval = i128::try_from(planning_interval.as_nanos()).ok()?;
    let wait = i128::try_from(compaction_wait_period.as_nanos()).ok()?;
    // time.Time.Truncate(d) returns the time unchanged for d <= 0.
    let zero_time_unix_nanos =
        i128::from(super::job::GO_ZERO_UNIX_SECONDS).saturating_mul(1_000_000_000);
    let complete_unix_nanos = match complete_plan_time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(duration) => i128::try_from(duration.as_nanos()).ok()?,
        Err(error) => -i128::try_from(error.duration().as_nanos()).ok()?,
    };
    let complete_from_zero = complete_unix_nanos.saturating_sub(zero_time_unix_nanos);
    let shifted = complete_from_zero.saturating_sub(wait);
    let truncated = if interval > 0 {
        shifted.div_euclid(interval).saturating_mul(interval)
    } else {
        shifted
    };
    let next_from_zero = truncated.saturating_add(interval).saturating_add(wait);
    let unix_nanos = next_from_zero.saturating_add(zero_time_unix_nanos);
    if unix_nanos >= 0 {
        let nanos = u64::try_from(unix_nanos).unwrap_or(u64::MAX);
        Some(SystemTime::UNIX_EPOCH + Duration::from_nanos(nanos))
    } else {
        let nanos = u64::try_from(unix_nanos.saturating_neg()).unwrap_or(u64::MAX);
        Some(SystemTime::UNIX_EPOCH - Duration::from_nanos(nanos))
    }
}

#[allow(dead_code)]
pub(crate) fn lane_transitions_contains(
    transitions: &[LaneTransition],
    lane: Lane,
    kind: RotationTransition,
) -> bool {
    transitions
        .iter()
        .any(|transition| transition.lane == lane && transition.kind == kind)
}

#[allow(dead_code)]
pub(crate) fn job_type(job: &dyn TrackedJob) -> &'static str {
    if job.id() == PLAN_JOB_ID {
        JOB_TYPE_PLAN
    } else {
        JOB_TYPE_COMPACTION
    }
}
