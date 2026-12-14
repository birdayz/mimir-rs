//! Tracked compaction and planning jobs.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/scheduler/job.go.

use std::sync::Arc;
use std::time::SystemTime;

use mimir_proto::compactorschedulerpb::{
    CompactionJob as ProtoCompactionJob, JobKey, JobSpec, JobType, LeaseJobResponse,
    StoredCompactionJob, StoredJobInfo, StoredJobStatus,
};
use parking_lot::Mutex;
use prost::Message;
use rand::Rng;

use super::persistence::PersistenceError;

/// Core job contract shared by the scheduler and persistence layers.
pub trait TrackedJob: Send + Sync {
    fn id(&self) -> &str;
    fn creation_time(&self) -> SystemTime;
    fn status(&self) -> StoredJobStatus;
    fn status_time(&self) -> SystemTime;
    fn is_leased(&self) -> bool;
    fn is_complete(&self) -> bool;
    fn mark_leased(&self, now: SystemTime);
    fn mark_complete(&self, now: SystemTime);
    fn renew_lease(&self, now: SystemTime);
    fn decrement_lease_count(&self);
    fn clear_lease(&self);
    fn num_leases(&self) -> u32;
    fn epoch(&self) -> i64;
    fn serialize(&self) -> Result<Vec<u8>, PersistenceError>;
    fn to_lease_response(&self, tenant: &str) -> LeaseJobResponse;
    fn copy_base(&self) -> Arc<dyn TrackedJob>;
    fn order(&self) -> u32;
    fn as_compaction(&self) -> Option<&TrackedCompactionJob> {
        None
    }
}

pub const GO_ZERO_UNIX_SECONDS: i64 = -62_135_596_800;

pub(crate) fn go_zero_time() -> SystemTime {
    system_time_from_unix(GO_ZERO_UNIX_SECONDS)
}

pub const RESERVED_JOB_ID_LEN: usize = 1;
pub const PLAN_JOB_ID: &str = "p";
pub const INFINITE_LEASES: usize = 0;

#[derive(Clone)]
struct BaseTrackedJob {
    id: String,
    creation_time: SystemTime,
    state: Arc<Mutex<BaseState>>,
}

#[derive(Clone)]
struct BaseState {
    status: StoredJobStatus,
    status_time: SystemTime,
    num_leases: usize,
    epoch: i64,
}

impl BaseTrackedJob {
    fn new(id: String, creation_time: SystemTime) -> Self {
        Self {
            id,
            creation_time,
            state: Arc::new(Mutex::new(BaseState {
                status: StoredJobStatus::STORED_JOB_STATUS_AVAILABLE,
                status_time: go_zero_time(),
                num_leases: 0,
                epoch: rand::thread_rng().gen_range(0..=i64::MAX),
            })),
        }
    }

    fn from_parts(
        id: String,
        creation_time: SystemTime,
        status: StoredJobStatus,
        status_time: SystemTime,
        num_leases: usize,
        epoch: i64,
    ) -> Self {
        Self {
            id,
            creation_time,
            state: Arc::new(Mutex::new(BaseState {
                status,
                status_time,
                num_leases,
                epoch,
            })),
        }
    }

    fn copy(&self) -> Self {
        let state = self.state.lock().clone();
        Self {
            id: self.id.clone(),
            creation_time: self.creation_time,
            state: Arc::new(Mutex::new(state)),
        }
    }

    fn stored_info(&self) -> StoredJobInfo {
        let state = self.state.lock();
        StoredJobInfo {
            creation_time: system_time_to_unix(self.creation_time),
            status: state.status as i32,
            status_time: system_time_to_unix(state.status_time),
            num_leases: i32::try_from(state.num_leases).unwrap_or(i32::MAX),
            epoch: state.epoch,
        }
    }

    fn mutate(&self, f: impl FnOnce(&mut BaseState)) {
        f(&mut self.state.lock());
    }
}

fn system_time_to_unix(t: SystemTime) -> i64 {
    match t.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_secs()).unwrap_or(i64::MAX),
        Err(e) => -i64::try_from(e.duration().as_secs()).unwrap_or(i64::MAX),
    }
}

fn system_time_from_unix(seconds: i64) -> SystemTime {
    if seconds >= 0 {
        SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(seconds as u64)
    } else {
        SystemTime::UNIX_EPOCH - std::time::Duration::from_secs(seconds.unsigned_abs())
    }
}

#[derive(Clone)]
pub struct CompactionJob {
    pub blocks: Vec<Vec<u8>>,
    pub is_split: bool,
}

impl CompactionJob {
    pub fn new(blocks: Vec<Vec<u8>>, is_split: bool) -> Self {
        Self { blocks, is_split }
    }
}

#[derive(Clone)]
pub struct TrackedCompactionJob {
    base: BaseTrackedJob,
    pub value: CompactionJob,
    pub order: u32,
    pub total_block_bytes: u64,
}

impl TrackedCompactionJob {
    pub fn new(
        id: impl Into<String>,
        value: CompactionJob,
        order: u32,
        total_block_bytes: u64,
        creation_time: SystemTime,
    ) -> Self {
        Self {
            base: BaseTrackedJob::new(id.into(), creation_time),
            value,
            order,
            total_block_bytes,
        }
    }

    pub fn copy_job(&self) -> Self {
        Self {
            base: self.base.copy(),
            value: self.value.clone(),
            order: self.order,
            total_block_bytes: self.total_block_bytes,
        }
    }

    pub fn value(&self) -> &CompactionJob {
        &self.value
    }

    pub fn order(&self) -> u32 {
        self.order
    }

    pub fn total_block_bytes(&self) -> u64 {
        self.total_block_bytes
    }

    fn to_proto(&self) -> StoredCompactionJob {
        let state = self.base.state.lock();
        StoredCompactionJob {
            info: Some(StoredJobInfo {
                creation_time: system_time_to_unix(self.base.creation_time),
                status: state.status as i32,
                status_time: system_time_to_unix(state.status_time),
                num_leases: i32::try_from(state.num_leases).unwrap_or(i32::MAX),
                epoch: state.epoch,
            }),
            job: Some(ProtoCompactionJob {
                block_ids: self.value.blocks.clone(),
                split: self.value.is_split,
                total_blocks_bytes: self.total_block_bytes,
            }),
            order: self.order,
        }
    }
}

impl TrackedJob for TrackedCompactionJob {
    fn as_compaction(&self) -> Option<&TrackedCompactionJob> {
        Some(self)
    }

    fn id(&self) -> &str {
        &self.base.id
    }

    fn creation_time(&self) -> SystemTime {
        self.base.creation_time
    }

    fn status(&self) -> StoredJobStatus {
        self.base.state.lock().status
    }

    fn status_time(&self) -> SystemTime {
        self.base.state.lock().status_time
    }

    fn is_leased(&self) -> bool {
        self.status() == StoredJobStatus::STORED_JOB_STATUS_LEASED
    }

    fn is_complete(&self) -> bool {
        self.status() == StoredJobStatus::STORED_JOB_STATUS_COMPLETE
    }

    fn mark_leased(&self, now: SystemTime) {
        self.base.mutate(|state| {
            state.status = StoredJobStatus::STORED_JOB_STATUS_LEASED;
            state.status_time = now;
            state.num_leases = state.num_leases.saturating_add(1);
            state.epoch = state.epoch.wrapping_add(1);
        });
    }

    fn mark_complete(&self, now: SystemTime) {
        self.base.mutate(|state| {
            state.status = StoredJobStatus::STORED_JOB_STATUS_COMPLETE;
            state.status_time = now;
        });
    }

    fn renew_lease(&self, now: SystemTime) {
        self.base.mutate(|state| state.status_time = now);
    }

    fn decrement_lease_count(&self) {
        self.base.mutate(|state| {
            state.num_leases = state.num_leases.saturating_sub(1);
        });
    }

    fn clear_lease(&self) {
        self.base.mutate(|state| {
            state.status = StoredJobStatus::STORED_JOB_STATUS_AVAILABLE;
            state.status_time = go_zero_time();
        });
    }

    fn num_leases(&self) -> u32 {
        u32::try_from(self.base.state.lock().num_leases).unwrap_or(u32::MAX)
    }

    fn epoch(&self) -> i64 {
        self.base.state.lock().epoch
    }

    fn serialize(&self) -> Result<Vec<u8>, PersistenceError> {
        let mut bytes = Vec::new();
        self.to_proto().encode(&mut bytes)?;
        Ok(bytes)
    }

    fn to_lease_response(&self, tenant: &str) -> LeaseJobResponse {
        let state = self.base.state.lock();
        LeaseJobResponse {
            key: Some(JobKey {
                id: self.base.id.clone(),
                epoch: state.epoch,
            }),
            spec: Some(JobSpec {
                tenant: tenant.to_owned(),
                job: Some(ProtoCompactionJob {
                    block_ids: self.value.blocks.clone(),
                    split: self.value.is_split,
                    total_blocks_bytes: self.total_block_bytes,
                }),
                job_type: JobType::JOB_TYPE_COMPACTION as i32,
            }),
        }
    }

    fn copy_base(&self) -> Arc<dyn TrackedJob> {
        Arc::new(self.copy_job())
    }

    fn order(&self) -> u32 {
        self.order
    }
}

#[derive(Clone)]
pub struct TrackedPlanJob {
    base: BaseTrackedJob,
}

impl TrackedPlanJob {
    pub fn new(creation_time: SystemTime) -> Self {
        Self {
            base: BaseTrackedJob::new(PLAN_JOB_ID.to_owned(), creation_time),
        }
    }

    pub fn copy_job(&self) -> Self {
        Self {
            base: self.base.copy(),
        }
    }
}

impl TrackedJob for TrackedPlanJob {
    fn id(&self) -> &str {
        &self.base.id
    }

    fn creation_time(&self) -> SystemTime {
        self.base.creation_time
    }

    fn status(&self) -> StoredJobStatus {
        self.base.state.lock().status
    }

    fn status_time(&self) -> SystemTime {
        self.base.state.lock().status_time
    }

    fn is_leased(&self) -> bool {
        self.status() == StoredJobStatus::STORED_JOB_STATUS_LEASED
    }

    fn is_complete(&self) -> bool {
        self.status() == StoredJobStatus::STORED_JOB_STATUS_COMPLETE
    }

    fn mark_leased(&self, now: SystemTime) {
        self.base.mutate(|state| {
            state.status = StoredJobStatus::STORED_JOB_STATUS_LEASED;
            state.status_time = now;
            state.num_leases = state.num_leases.saturating_add(1);
            state.epoch = state.epoch.wrapping_add(1);
        });
    }

    fn mark_complete(&self, now: SystemTime) {
        self.base.mutate(|state| {
            state.status = StoredJobStatus::STORED_JOB_STATUS_COMPLETE;
            state.status_time = now;
        });
    }

    fn renew_lease(&self, now: SystemTime) {
        self.base.mutate(|state| state.status_time = now);
    }

    fn decrement_lease_count(&self) {
        self.base.mutate(|state| {
            state.num_leases = state.num_leases.saturating_sub(1);
        });
    }

    fn clear_lease(&self) {
        self.base.mutate(|state| {
            state.status = StoredJobStatus::STORED_JOB_STATUS_AVAILABLE;
            state.status_time = go_zero_time();
        });
    }

    fn num_leases(&self) -> u32 {
        u32::try_from(self.base.state.lock().num_leases).unwrap_or(u32::MAX)
    }

    fn epoch(&self) -> i64 {
        self.base.state.lock().epoch
    }

    fn serialize(&self) -> Result<Vec<u8>, PersistenceError> {
        let mut bytes = Vec::new();
        self.base.stored_info().encode(&mut bytes)?;
        Ok(bytes)
    }

    fn to_lease_response(&self, tenant: &str) -> LeaseJobResponse {
        LeaseJobResponse {
            key: Some(JobKey {
                id: PLAN_JOB_ID.to_owned(),
                epoch: self.epoch(),
            }),
            spec: Some(JobSpec {
                tenant: tenant.to_owned(),
                job: None,
                job_type: JobType::JOB_TYPE_PLANNING as i32,
            }),
        }
    }

    fn copy_base(&self) -> Arc<dyn TrackedJob> {
        Arc::new(self.copy_job())
    }

    fn order(&self) -> u32 {
        0
    }
}

pub fn deserialize_plan_job(content: &[u8]) -> Result<TrackedPlanJob, PersistenceError> {
    let info = StoredJobInfo::decode(content)?;
    let status = StoredJobStatus::try_from(info.status)
        .unwrap_or(StoredJobStatus::STORED_JOB_STATUS_UNKNOWN);
    Ok(TrackedPlanJob {
        base: BaseTrackedJob::from_parts(
            PLAN_JOB_ID.to_owned(),
            system_time_from_unix(info.creation_time),
            status,
            system_time_from_unix(info.status_time),
            usize::try_from(info.num_leases.max(0)).unwrap_or(0),
            info.epoch,
        ),
    })
}

pub fn deserialize_compaction_job(
    key: &[u8],
    value: &[u8],
) -> Result<TrackedCompactionJob, PersistenceError> {
    let stored = StoredCompactionJob::decode(value)?;
    let info = stored.info.ok_or_else(|| {
        PersistenceError::CorruptJob("invalid compaction job can not be deserialized".into())
    })?;
    let job = stored.job.ok_or_else(|| {
        PersistenceError::CorruptJob("invalid compaction job can not be deserialized".into())
    })?;
    let status = StoredJobStatus::try_from(info.status)
        .unwrap_or(StoredJobStatus::STORED_JOB_STATUS_UNKNOWN);
    Ok(TrackedCompactionJob {
        base: BaseTrackedJob::from_parts(
            String::from_utf8_lossy(key).into_owned(),
            system_time_from_unix(info.creation_time),
            status,
            system_time_from_unix(info.status_time),
            usize::try_from(info.num_leases.max(0)).unwrap_or(0),
            info.epoch,
        ),
        value: CompactionJob {
            blocks: job.block_ids,
            is_split: job.split,
        },
        order: stored.order,
        total_block_bytes: job.total_blocks_bytes,
    })
}
