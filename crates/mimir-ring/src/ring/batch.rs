//! Quorum-tracked batch RPC execution against keys in the ring.
//!
//! Ported from github.com/grafana/dskit/ring/batch.go

use std::future::Future;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::Arc;

use mimir_proto::grpcutil::error_to_status_code;
use mimir_proto::ringpb::InstanceDesc;
use parking_lot::Mutex;
use tokio::sync::oneshot;

use super::replication_set::SimpleError;
use super::replication_set_tracker::{BoxDynError, ContextError, RingContext};
use super::replication_strategy::{Operation, ReplicationSet};
use super::{Ring, RingError};

/// Replication sets of a batch of keys: distinct instances are stored once and each key lists
/// the slots of its replicas. Instances are deduplicated by `addr`, keeping the first descriptor
/// seen, exactly like the per-instance grouping of `DoBatch`.
#[derive(Debug)]
pub struct BatchReplicationSets {
    /// Distinct replicas referenced by `replicas`.
    pub instances: Vec<InstanceDesc>,
    /// Slots into `instances`; key `k` owns `replicas[offsets[k]..offsets[k + 1]]`.
    pub replicas: Vec<u32>,
    pub offsets: Vec<u32>,
    /// `max_errors` of each key's replication set.
    pub max_errors: Vec<u32>,
}

impl Default for BatchReplicationSets {
    fn default() -> Self {
        Self {
            instances: Vec::new(),
            replicas: Vec::new(),
            offsets: vec![0],
            max_errors: Vec::new(),
        }
    }
}

impl BatchReplicationSets {
    pub fn with_capacity(keys: usize, replication_factor: usize) -> Self {
        let mut offsets = Vec::with_capacity(keys + 1);
        offsets.push(0);
        Self {
            instances: Vec::new(),
            replicas: Vec::with_capacity(keys.saturating_mul(replication_factor)),
            offsets,
            max_errors: Vec::with_capacity(keys),
        }
    }

    /// Number of keys resolved so far.
    pub fn len(&self) -> usize {
        self.max_errors.len()
    }

    pub fn is_empty(&self) -> bool {
        self.max_errors.is_empty()
    }

    /// Slot of the instance with `desc.addr`, cloning `desc` on first sight.
    pub fn intern(&mut self, desc: &InstanceDesc) -> u32 {
        if let Some(pos) = self.instances.iter().position(|d| d.addr == desc.addr) {
            return pos as u32;
        }
        self.instances.push(desc.clone());
        (self.instances.len() - 1) as u32
    }

    /// Closes the current key: its replicas are the slots pushed onto `replicas` since the
    /// previous `end_key`.
    pub fn end_key(&mut self, max_errors: usize) {
        self.offsets.push(self.replicas.len() as u32);
        self.max_errors.push(max_errors as u32);
    }

    /// Replica slots of key `k`.
    pub fn key_replicas(&self, k: usize) -> &[u32] {
        &self.replicas[self.offsets[k] as usize..self.offsets[k + 1] as usize]
    }
}

pub trait DoBatchRing: Send + Sync {
    fn get_replication_set(&self, key: u32, op: Operation) -> Result<ReplicationSet, RingError>;
    fn replication_factor(&self) -> usize;
    fn instances_count(&self) -> usize;

    /// Appends the replication sets of `keys` to `out`, stopping at the first error, with the
    /// same result as calling [`Self::get_replication_set`] per key. Rings that can resolve keys
    /// without cloning an `InstanceDesc` per key (see `Ring::get_batch`) override this.
    fn get_replication_sets(
        &self,
        keys: &[u32],
        op: Operation,
        out: &mut BatchReplicationSets,
    ) -> Result<(), RingError> {
        for &key in keys {
            let rs = self.get_replication_set(key, op)?;
            for desc in &rs.instances {
                let slot = out.intern(desc);
                out.replicas.push(slot);
            }
            out.end_key(rs.max_errors);
        }
        Ok(())
    }
}

impl DoBatchRing for Ring {
    fn get_replication_set(&self, key: u32, op: Operation) -> Result<ReplicationSet, RingError> {
        self.get(key, op)
    }

    fn get_replication_sets(
        &self,
        keys: &[u32],
        op: Operation,
        out: &mut BatchReplicationSets,
    ) -> Result<(), RingError> {
        self.get_batch(keys, op, out)
    }

    fn replication_factor(&self) -> usize {
        self.replication_factor()
    }

    fn instances_count(&self) -> usize {
        self.instances_count()
    }
}

pub type IsClientErrorFn = Arc<dyn Fn(&(dyn std::error::Error + 'static)) -> bool + Send + Sync>;
pub type CleanupFn = Arc<dyn Fn() + Send + Sync>;

pub fn is_http_status_4xx(err: &(dyn std::error::Error + 'static)) -> bool {
    error_to_status_code(Some(err)) / 100 == 4
}

pub struct ItemTracker {
    pub min_success: i32,
    pub max_failures: i32,
    pub succeeded: AtomicI32,
    pub failed_client: AtomicI32,
    pub failed_server: AtomicI32,
    pub remaining: AtomicI32,
    err: Mutex<Option<BoxDynError>>,
}

impl ItemTracker {
    pub fn new(min_success: i32, max_failures: i32, remaining: i32) -> Self {
        Self {
            min_success,
            max_failures,
            succeeded: AtomicI32::new(0),
            failed_client: AtomicI32::new(0),
            failed_server: AtomicI32::new(0),
            remaining: AtomicI32::new(remaining),
            err: Mutex::new(None),
        }
    }

    pub fn record_error(
        &self,
        err: BoxDynError,
        is_client_error: &dyn Fn(&(dyn std::error::Error + 'static)) -> bool,
    ) -> i32 {
        let is_client = is_client_error(err.as_ref());
        *self.err.lock() = Some(err);
        if is_client {
            self.failed_client.fetch_add(1, Ordering::AcqRel) + 1
        } else {
            self.failed_server.fetch_add(1, Ordering::AcqRel) + 1
        }
    }

    pub fn load_err(&self) -> Option<BoxDynError> {
        self.err.lock().clone()
    }
}

pub struct BatchTracker {
    rpcs_pending: AtomicI32,
    rpcs_failed: AtomicI32,
    done_tx: Mutex<Option<oneshot::Sender<()>>>,
    err_tx: Mutex<Option<oneshot::Sender<BoxDynError>>>,
}

impl BatchTracker {
    pub fn new(
        num_items: i32,
    ) -> (
        Arc<Self>,
        oneshot::Receiver<()>,
        oneshot::Receiver<BoxDynError>,
    ) {
        let (done_tx, done_rx) = oneshot::channel();
        let (err_tx, err_rx) = oneshot::channel();
        (
            Arc::new(Self {
                rpcs_pending: AtomicI32::new(num_items),
                rpcs_failed: AtomicI32::new(0),
                done_tx: Mutex::new(Some(done_tx)),
                err_tx: Mutex::new(Some(err_tx)),
            }),
            done_rx,
            err_rx,
        )
    }

    pub fn record(
        &self,
        item_trackers: &[Arc<ItemTracker>],
        err: Option<BoxDynError>,
        is_client_error: &dyn Fn(&(dyn std::error::Error + 'static)) -> bool,
    ) {
        for it in item_trackers {
            self.record_one(it, err.as_ref(), is_client_error);
        }
    }

    /// [`Self::record`] over `item_trackers[i]` for each `i` in `indexes`, for callers that keep
    /// all trackers in one shared slice instead of an `Arc` per item.
    pub fn record_indexed(
        &self,
        item_trackers: &[ItemTracker],
        indexes: &[usize],
        err: Option<BoxDynError>,
        is_client_error: &dyn Fn(&(dyn std::error::Error + 'static)) -> bool,
    ) {
        for &i in indexes {
            self.record_one(&item_trackers[i], err.as_ref(), is_client_error);
        }
    }

    fn record_one(
        &self,
        it: &ItemTracker,
        err: Option<&BoxDynError>,
        is_client_error: &dyn Fn(&(dyn std::error::Error + 'static)) -> bool,
    ) {
        if let Some(e) = err {
            let err_count = it.record_error(Arc::clone(e), is_client_error);
            if (err_count > it.max_failures || it.remaining.fetch_sub(1, Ordering::AcqRel) - 1 == 0)
                && self.rpcs_failed.fetch_add(1, Ordering::AcqRel) + 1 == 1
            {
                if let Some(tx) = self.err_tx.lock().take() {
                    let _ = tx.send(Arc::clone(e));
                }
            }
            return;
        }
        let succeeded = it.succeeded.fetch_add(1, Ordering::AcqRel) + 1;
        if succeeded == it.min_success {
            if self.rpcs_pending.fetch_sub(1, Ordering::AcqRel) - 1 == 0 {
                if let Some(tx) = self.done_tx.lock().take() {
                    let _ = tx.send(());
                }
            }
            return;
        }
        if succeeded < it.min_success
            && it.remaining.fetch_sub(1, Ordering::AcqRel) - 1 == 0
            && self.rpcs_failed.fetch_add(1, Ordering::AcqRel) + 1 == 1
        {
            if let Some(tx) = self.err_tx.lock().take() {
                if let Some(stored) = it.load_err() {
                    let _ = tx.send(stored);
                }
            }
        }
    }
}

#[derive(Clone, Default)]
pub struct DoBatchOptions {
    pub cleanup: Option<CleanupFn>,
    pub is_client_error: Option<IsClientErrorFn>,
}

pub async fn do_batch<F, Fut>(
    ctx: &RingContext,
    op: Operation,
    r: &dyn DoBatchRing,
    keys: &[u32],
    callback: F,
    cleanup: Option<CleanupFn>,
) -> Result<(), BoxDynError>
where
    F: Fn(InstanceDesc, Vec<usize>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), BoxDynError>> + Send + 'static,
{
    do_batch_with_options(
        ctx,
        op,
        r,
        keys,
        callback,
        DoBatchOptions {
            cleanup,
            is_client_error: Some(Arc::new(is_http_status_4xx)),
        },
    )
    .await
}

pub async fn do_batch_with_options<F, Fut>(
    ctx: &RingContext,
    op: Operation,
    r: &dyn DoBatchRing,
    keys: &[u32],
    callback: F,
    opts: DoBatchOptions,
) -> Result<(), BoxDynError>
where
    F: Fn(InstanceDesc, Vec<usize>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), BoxDynError>> + Send + 'static,
{
    let cleanup: CleanupFn = opts.cleanup.unwrap_or_else(|| Arc::new(|| {}));
    let prepared = match prepare_batch(ctx, op, r, keys) {
        Ok(prepared) => prepared,
        Err(err) => {
            cleanup();
            return Err(err);
        }
    };
    run_prepared_batch(
        ctx,
        prepared,
        callback,
        DoBatchOptions {
            cleanup: Some(cleanup),
            is_client_error: opts.is_client_error,
        },
    )
    .await
}

/// One instance of a [`PreparedBatch`] and the indexes (into the batch keys) it receives.
#[derive(Debug)]
pub struct PreparedInstance {
    pub desc: InstanceDesc,
    pub indexes: Vec<usize>,
}

/// The synchronous half of DoBatch: every key's replication set resolved and the keys grouped by
/// instance, with one quorum tracker per key. Run it with [`run_prepared_batch`].
#[derive(Debug)]
pub struct PreparedBatch {
    instances: Vec<PreparedInstance>,
    item_trackers: Vec<ItemTracker>,
}

impl PreparedBatch {
    pub fn instances(&self) -> &[PreparedInstance] {
        &self.instances
    }
}

impl std::fmt::Debug for ItemTracker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ItemTracker")
            .field("min_success", &self.min_success)
            .field("max_failures", &self.max_failures)
            .finish_non_exhaustive()
    }
}

/// Resolves the replication set of every key and groups the keys by instance, without running
/// anything: the synchronous half of [`do_batch_with_options`] (dskit `DoBatchWithOptions` up to
/// the per-instance goroutines). Callers that need the per-instance key sets before sending (for
/// example to serialize each instance's request while borrowed data is alive) prepare first and
/// then call [`run_prepared_batch`].
pub fn prepare_batch(
    ctx: &RingContext,
    op: Operation,
    r: &dyn DoBatchRing,
    keys: &[u32],
) -> Result<PreparedBatch, BoxDynError> {
    let instances_count = r.instances_count();
    if instances_count == 0 {
        return Err(Arc::new(SimpleError(
            "DoBatch: InstancesCount <= 0".to_string(),
        )));
    }

    let expected_per_inst = keys
        .len()
        .saturating_mul(r.replication_factor().saturating_add(1))
        / instances_count;
    // Resolve every key's replication set first (one ring read lock per chunk, no per-key
    // InstanceDesc clone), then group the keys by instance. Cancellation is checked between
    // chunks of 10,000 keys, as upstream checks it every 10,000 keys.
    let mut sets = BatchReplicationSets::with_capacity(keys.len(), r.replication_factor());
    for chunk in keys.chunks(10_000) {
        if let Some(cause) = ctx.cause() {
            return Err(cause);
        }
        r.get_replication_sets(chunk, op, &mut sets)
            .map_err(|e| Arc::new(e) as BoxDynError)?;
    }

    let mut by_slot: Vec<Option<PreparedInstance>> = Vec::new();
    by_slot.resize_with(sets.instances.len(), || None);
    let mut item_trackers: Vec<ItemTracker> = Vec::with_capacity(keys.len());
    for i in 0..sets.len() {
        let replicas = sets.key_replicas(i);
        let max_errors = sets.max_errors[i] as usize;
        let min_success = replicas.len().saturating_sub(max_errors) as i32;
        item_trackers.push(ItemTracker::new(
            min_success,
            max_errors as i32,
            replicas.len() as i32,
        ));
        for &slot in replicas {
            by_slot[slot as usize]
                .get_or_insert_with(|| PreparedInstance {
                    desc: sets.instances[slot as usize].clone(),
                    indexes: Vec::with_capacity(expected_per_inst),
                })
                .indexes
                .push(i);
        }
    }

    if let Some(cause) = ctx.cause() {
        return Err(cause);
    }
    Ok(PreparedBatch {
        instances: by_slot.into_iter().flatten().collect(),
        item_trackers,
    })
}

/// The asynchronous half of DoBatch: runs `callback` once per instance of `prepared` and resolves
/// when every key reached quorum, the first key failed, or `ctx` is done. `opts.cleanup` runs once
/// all callbacks finished.
pub async fn run_prepared_batch<F, Fut>(
    ctx: &RingContext,
    prepared: PreparedBatch,
    callback: F,
    opts: DoBatchOptions,
) -> Result<(), BoxDynError>
where
    F: Fn(InstanceDesc, Vec<usize>) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<(), BoxDynError>> + Send + 'static,
{
    let cleanup: CleanupFn = opts.cleanup.unwrap_or_else(|| Arc::new(|| {}));
    let is_client_error: IsClientErrorFn = opts
        .is_client_error
        .unwrap_or_else(|| Arc::new(is_http_status_4xx));
    let PreparedBatch {
        instances,
        item_trackers,
    } = prepared;

    let (tracker, done_rx, err_rx) = BatchTracker::new(item_trackers.len() as i32);
    let item_trackers: Arc<[ItemTracker]> = item_trackers.into();
    let callback = Arc::new(callback);
    let mut handles = Vec::with_capacity(instances.len());

    let parent_trace = mimir_common::tracing::current_propagation_context();
    for inst in instances {
        let cb = Arc::clone(&callback);
        let trackers = Arc::clone(&item_trackers);
        let tr = Arc::clone(&tracker);
        let ice = Arc::clone(&is_client_error);
        let trace_ctx = parent_trace.clone();
        let tracker_indexes = inst.indexes.clone();
        handles.push(tokio::spawn(async move {
            let res = match trace_ctx {
                Some(tc) => {
                    mimir_common::tracing::with_trace_context(tc, async move {
                        cb(inst.desc, inst.indexes).await
                    })
                    .await
                }
                None => cb(inst.desc, inst.indexes).await,
            };
            tr.record_indexed(&trackers, &tracker_indexes, res.err(), ice.as_ref());
        }));
    }

    tokio::spawn(async move {
        for h in handles {
            let _ = h.await;
        }
        cleanup();
    });

    tokio::select! {
        biased;
        res = err_rx => {
            match res {
                Ok(e) => Err(e),
                Err(_) => Err(Arc::new(SimpleError("batch error channel closed".to_string()))),
            }
        }
        _ = done_rx => Ok(()),
        _ = ctx.done() => {
            Err(ctx.cause().unwrap_or_else(|| Arc::new(ContextError::Canceled)))
        }
    }
}

#[cfg(test)]
mod trace_propagation_tests {
    use super::*;
    use mimir_proto::ringpb::{InstanceDesc, InstanceState};

    struct SingleInstanceBatchRing(InstanceDesc);
    impl DoBatchRing for SingleInstanceBatchRing {
        fn get_replication_set(
            &self,
            _key: u32,
            _op: Operation,
        ) -> Result<ReplicationSet, RingError> {
            Ok(ReplicationSet {
                instances: vec![self.0.clone()],
                max_errors: 0,
                max_unavailable_zones: 0,
                zone_awareness_enabled: false,
                partition_id: 0,
            })
        }
        fn replication_factor(&self) -> usize {
            1
        }
        fn instances_count(&self) -> usize {
            1
        }
    }

    #[tokio::test]
    async fn do_batch_propagates_trace_context_into_spawned_tasks() {
        let ring = SingleInstanceBatchRing(InstanceDesc {
            id: "ing-1".to_string(),
            addr: "127.0.0.1:9095".to_string(),
            state: InstanceState::Active as i32,
            ..Default::default()
        });
        let expected = mimir_common::tracing::TraceContext {
            trace_id: [0xaa; 16],
            span_id: [0xbb; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("vendor=batch".to_string()),
            baggage: Some("region=west".to_string()),
        };
        let observed_entry = Arc::new(parking_lot::Mutex::new(None));
        let observed_future = Arc::new(parking_lot::Mutex::new(None));
        let entry_cb = Arc::clone(&observed_entry);
        let future_cb = Arc::clone(&observed_future);
        mimir_common::tracing::with_trace_context(expected.clone(), async {
            do_batch(
                &RingContext::background(),
                Operation::new(&[InstanceState::Active], &[]),
                &ring,
                &[123u32],
                move |_inst, _idxs| {
                    // Capture synchronously at closure entry BEFORE returning the future!
                    *entry_cb.lock() = mimir_common::tracing::current_propagation_context();
                    let future_cb = Arc::clone(&future_cb);
                    async move {
                        *future_cb.lock() = mimir_common::tracing::current_propagation_context();
                        Ok(())
                    }
                },
                None,
            )
            .await
            .unwrap();
        })
        .await;
        assert_eq!(
            observed_entry.lock().clone(),
            Some(expected.clone()),
            "do_batch must scope trace context at callback closure entry"
        );
        assert_eq!(observed_future.lock().clone(), Some(expected));

        // Baggage-only context (no valid trace/span IDs) must also propagate at entry and inside future.
        let bag_only = mimir_common::tracing::TraceContext {
            baggage: Some("env=bag-only".to_string()),
            ..Default::default()
        };
        let observed_bag_entry = Arc::new(parking_lot::Mutex::new(None));
        let observed_bag_future = Arc::new(parking_lot::Mutex::new(None));
        let bag_entry_cb = Arc::clone(&observed_bag_entry);
        let bag_future_cb = Arc::clone(&observed_bag_future);
        mimir_common::tracing::with_trace_context(bag_only.clone(), async {
            do_batch(
                &RingContext::background(),
                Operation::new(&[InstanceState::Active], &[]),
                &ring,
                &[123u32],
                move |_inst, _idxs| {
                    *bag_entry_cb.lock() = mimir_common::tracing::current_propagation_context();
                    let bag_future_cb = Arc::clone(&bag_future_cb);
                    async move {
                        *bag_future_cb.lock() =
                            mimir_common::tracing::current_propagation_context();
                        Ok(())
                    }
                },
                None,
            )
            .await
            .unwrap();
        })
        .await;
        assert_eq!(observed_bag_entry.lock().clone(), Some(bag_only.clone()));
        assert_eq!(observed_bag_future.lock().clone(), Some(bag_only));
    }
}
