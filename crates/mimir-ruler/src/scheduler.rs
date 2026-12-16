//! Per-group evaluation scheduling.
//!
//! Ported from github.com/prometheus/prometheus/rules/group.go (Group.run)
//! and rules/manager.go (Update, markStale). Every rule group runs in its own
//! task on its own interval, at consistently slotted timestamps
//! (EvalTimestamp), concurrently with every other group.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use tokio::sync::{watch, Notify};
use tokio::task::{AbortHandle, JoinHandle};

use crate::engine::stale_nan;
use crate::manager::{current_unix_millis, DefaultMultiTenantManager};
use crate::notifier::AlertNotifier;
use crate::query::{RulePusher, RuleSample, RuleWrite, TenantRulePusher, TenantRuleQueryable};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TaskStop {
    Running,
    Drain,
    Cancel,
}

struct ScheduledGroup {
    generation: u64,
    stop: watch::Sender<TaskStop>,
    handle: JoinHandle<()>,
}

#[derive(Default)]
pub struct Scheduler {
    tasks: Mutex<HashMap<(String, String), ScheduledGroup>>,
    draining: Mutex<Vec<JoinHandle<()>>>,
    supervisor: Mutex<Option<JoinHandle<()>>>,
    wake: Notify,
}

fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or(0)
}

/// Sleeps until `target_ns` or returns `false` immediately if stopping/cancelled.
async fn sleep_until_ns_or_stop(target_ns: i64, stop_rx: &mut watch::Receiver<TaskStop>) -> bool {
    if *stop_rx.borrow() != TaskStop::Running {
        return false;
    }
    let wait = target_ns - now_ns();
    if wait <= 0 {
        return true;
    }
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_nanos(wait as u64)) => *stop_rx.borrow() == TaskStop::Running,
        _ = stop_rx.changed() => *stop_rx.borrow() == TaskStop::Running,
    }
}

async fn wait_for_cancel(stop_rx: &mut watch::Receiver<TaskStop>) {
    loop {
        if *stop_rx.borrow() == TaskStop::Cancel {
            return;
        }
        if stop_rx.changed().await.is_err() {
            return;
        }
    }
}

impl Scheduler {
    /// Starts the supervisor that keeps exactly one evaluation task per
    /// loaded rule group and flushes stale markers of removed groups.
    pub fn start(
        self: &Arc<Self>,
        manager: Arc<DefaultMultiTenantManager>,
        notifier: Option<Arc<dyn AlertNotifier>>,
    ) {
        let mut sup = self.supervisor.lock();
        if sup.is_some() {
            return;
        }
        let this = Arc::clone(self);
        *sup = Some(tokio::spawn(async move {
            loop {
                this.reconcile(&manager, notifier.clone());
                flush_due_stale_series(&manager, current_unix_millis()).await;
                tokio::select! {
                    _ = this.wake.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                }
            }
        }));
    }

    /// Wakes the supervisor, e.g. right after a rule sync.
    pub fn notify_sync(&self) {
        self.wake.notify_one();
    }

    pub fn stop(&self) {
        if let Some(sup) = self.supervisor.lock().take() {
            sup.abort();
        }
        for (_, task) in self.tasks.lock().drain() {
            let _ = task.stop.send(TaskStop::Cancel);
            task.handle.abort();
        }
        for handle in self.draining.lock().drain(..) {
            handle.abort();
        }
    }

    /// Gracefully stops the scheduler: cancels sleeping group tasks immediately
    /// while giving any in-flight evaluation (and its notification enqueue) up
    /// to `timeout` to finish before aborting remaining tasks.
    pub async fn shutdown(&self, timeout: Duration) {
        let sup = self.supervisor.lock().take();
        if let Some(sup) = sup {
            sup.abort();
            let _ = sup.await;
        }
        let drained: Vec<ScheduledGroup> = self.tasks.lock().drain().map(|(_, t)| t).collect();
        let extra: Vec<JoinHandle<()>> = self.draining.lock().drain(..).collect();
        let mut handles = Vec::with_capacity(drained.len() + extra.len());
        let mut stop_txs = Vec::with_capacity(drained.len());
        let mut abort_handles: Vec<AbortHandle> = Vec::with_capacity(drained.len() + extra.len());
        for task in drained {
            let _ = task.stop.send(TaskStop::Drain);
            stop_txs.push(task.stop);
            abort_handles.push(task.handle.abort_handle());
            handles.push(task.handle);
        }
        for handle in extra {
            abort_handles.push(handle.abort_handle());
            handles.push(handle);
        }
        if handles.is_empty() {
            return;
        }
        if tokio::time::timeout(timeout, futures::future::join_all(handles))
            .await
            .is_err()
        {
            for tx in stop_txs {
                let _ = tx.send(TaskStop::Cancel);
            }
            for abort_handle in abort_handles {
                abort_handle.abort();
            }
        }
    }

    pub fn running_groups(&self) -> usize {
        self.tasks
            .lock()
            .values()
            .filter(|t| !t.handle.is_finished())
            .count()
    }

    fn reconcile(
        &self,
        manager: &Arc<DefaultMultiTenantManager>,
        notifier: Option<Arc<dyn AlertNotifier>>,
    ) {
        let wanted: HashMap<(String, String), u64> = manager
            .user_managers
            .read()
            .iter()
            .flat_map(|(user, m)| {
                m.groups
                    .iter()
                    .map(move |g| ((user.clone(), g.key()), g.generation))
            })
            .collect();
        self.draining.lock().retain(|h| !h.is_finished());
        let mut tasks = self.tasks.lock();
        let to_remove: Vec<(String, String)> = tasks
            .iter()
            .filter_map(|(key, scheduled)| {
                let keep = !scheduled.handle.is_finished()
                    && wanted
                        .get(key)
                        .is_some_and(|&gen| gen == scheduled.generation);
                (!keep).then(|| key.clone())
            })
            .collect();
        let mut replaced_handles: HashMap<(String, String), JoinHandle<()>> = HashMap::new();
        for key in to_remove {
            if let Some(scheduled) = tasks.remove(&key) {
                if wanted.contains_key(&key) {
                    let _ = scheduled.stop.send(TaskStop::Cancel);
                    replaced_handles.insert(key, scheduled.handle);
                } else if !scheduled.handle.is_finished() {
                    let _ = scheduled.stop.send(TaskStop::Drain);
                    self.draining.lock().push(scheduled.handle);
                }
            }
        }
        for (key, generation) in wanted {
            if tasks.contains_key(&key) {
                continue;
            }
            let prev_handle = replaced_handles.remove(&key);
            let m = Arc::clone(manager);
            let n = notifier.clone();
            let (user, group_key) = key.clone();
            let (stop_tx, stop_rx) = watch::channel(TaskStop::Running);
            let handle = tokio::spawn(run_group(
                m,
                n,
                user,
                group_key,
                generation,
                stop_rx,
                prev_handle,
            ));
            tasks.insert(
                key,
                ScheduledGroup {
                    generation,
                    stop: stop_tx,
                    handle,
                },
            );
        }
    }
}

/// The group's effective interval and its first slotted evaluation time
/// (Group.run: EvalTimestamp(now) + interval).
fn group_schedule(
    manager: &DefaultMultiTenantManager,
    user: &str,
    key: &str,
    expected_generation: u64,
    start_ns: i64,
) -> Option<(Duration, i64)> {
    let managers = manager.user_managers.read();
    let group = managers
        .get(user)?
        .groups
        .iter()
        .find(|g| g.key() == key && g.generation == expected_generation)?;
    let interval = group.effective_interval(manager.evaluation_interval);
    let first = group.eval_timestamp_ns(start_ns, interval) + interval.as_nanos() as i64;
    Some((interval, first))
}

/// Group.run for one group, identified by tenant and GroupKey(file, name).
async fn run_group(
    manager: Arc<DefaultMultiTenantManager>,
    notifier: Option<Arc<dyn AlertNotifier>>,
    user: String,
    key: String,
    expected_generation: u64,
    mut stop_rx: watch::Receiver<TaskStop>,
    prev_handle: Option<JoinHandle<()>>,
) {
    if let Some(mut prev) = prev_handle {
        tokio::select! {
            _ = &mut prev => {}
            _ = wait_for_cancel(&mut stop_rx) => {
                prev.abort();
                let _ = prev.await;
                return;
            }
        }
        if *stop_rx.borrow() != TaskStop::Running {
            return;
        }
    }
    let Some((_, mut eval_ts_ns)) =
        group_schedule(&manager, &user, &key, expected_generation, now_ns())
    else {
        return;
    };
    if !sleep_until_ns_or_stop(eval_ts_ns, &mut stop_rx).await {
        return;
    }
    let mut first = true;
    loop {
        if !first {
            let Some((interval, _)) =
                group_schedule(&manager, &user, &key, expected_generation, eval_ts_ns)
            else {
                return;
            };
            let interval_ns = (interval.as_nanos() as i64).max(1);
            if !sleep_until_ns_or_stop(eval_ts_ns + interval_ns, &mut stop_rx).await {
                return;
            }
            let missed = (now_ns() - eval_ts_ns) / interval_ns - 1;
            if missed > 0 {
                let mut managers = manager.user_managers.write();
                if let Some(tenant) = managers.get_mut(&user) {
                    if let Some(g) = tenant
                        .groups
                        .iter_mut()
                        .find(|g| g.key() == key && g.generation == expected_generation)
                    {
                        g.stats.iterations_missed += missed as u64;
                        g.stats.iterations_scheduled += missed as u64;
                        if let Some(handles) = &g.metrics {
                            handles.iterations_missed.inc_by(missed as f64);
                            handles.iterations_scheduled.inc_by(missed as f64);
                        }
                    }
                }
            }
            eval_ts_ns += (missed.max(0) + 1) * interval_ns;
        }
        first = false;
        if !evaluate_group(
            &manager,
            notifier.as_deref(),
            &user,
            &key,
            expected_generation,
            eval_ts_ns,
            &mut stop_rx,
        )
        .await
        {
            return;
        }
        if *stop_rx.borrow() != TaskStop::Running {
            return;
        }
    }
}

/// Checks the group out (leaving a snapshot visible to the API), evaluates
/// it without holding the manager lock, and checks it back in. Returns false
/// once the group no longer exists, has been replaced by a newer generation,
/// or was cancelled.
async fn evaluate_group(
    manager: &Arc<DefaultMultiTenantManager>,
    notifier: Option<&dyn AlertNotifier>,
    user: &str,
    key: &str,
    expected_generation: u64,
    eval_ts_ns: i64,
    stop_rx: &mut watch::Receiver<TaskStop>,
) -> bool {
    if *stop_rx.borrow() == TaskStop::Cancel {
        return false;
    }
    let mut group = {
        let mut managers = manager.user_managers.write();
        let Some(tenant) = managers.get_mut(user) else {
            return false;
        };
        let Some(slot) = tenant
            .groups
            .iter_mut()
            .find(|g| g.key() == key && g.generation == expected_generation)
        else {
            return false;
        };
        let mut snapshot = slot.snapshot();
        snapshot.evaluating = true;
        std::mem::replace(slot, snapshot)
    };
    let handles = group.metrics.clone();
    if let Some(handles) = &handles {
        handles.iterations_scheduled.inc();
    }
    let iteration_start = Instant::now();
    let start_unix_secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0);
    let queryable = crate::query_utils::rule_query_consistency::ReadConsistencyRuleQueryable::new(
        TenantRuleQueryable {
            inner: Arc::clone(&manager.queryable),
            tenant: user.to_string(),
            source_tenants: group.source_tenants.clone(),
            metrics: manager.eval_metrics.clone(),
        },
        manager.limits.ruler_evaluation_consistency_max_delay(user),
    );
    let pusher = if manager.cfg.rule_evaluation_write_enabled {
        manager.pusher.as_ref().map(|p| TenantRulePusher {
            inner: Arc::clone(p),
            tenant: user.to_string(),
            metrics: manager.eval_metrics.clone(),
        })
    } else {
        None
    };
    let cancelled = tokio::select! {
        _ = group.eval(
            &queryable,
            pusher.as_ref().map(|p| p as &dyn crate::query::RulePusher),
            eval_ts_ns.div_euclid(1_000_000),
            manager.evaluation_interval,
            manager.resend_delay,
            &manager.external_url,
        ) => false,
        _ = wait_for_cancel(stop_rx) => true,
    };
    if cancelled || *stop_rx.borrow() == TaskStop::Cancel {
        return false;
    }
    let iteration_secs = iteration_start.elapsed().as_secs_f64();
    if let Some(handles) = &handles {
        handles.iteration_duration.observe(iteration_secs);
        handles.group_last_duration.set(iteration_secs);
        handles.group_last_eval_time.set(start_unix_secs);
    }
    let notifications = std::mem::take(&mut group.notifications);
    group.alerts_to_send.clear();
    let committed = {
        let mut managers = manager.user_managers.write();
        match managers.get_mut(user) {
            Some(tenant) => {
                match tenant
                    .groups
                    .iter_mut()
                    .find(|g| g.key() == key && g.generation == expected_generation)
                {
                    Some(slot) => {
                        *slot = group;
                        true
                    }
                    None => {
                        if let Some(pending) = tenant
                            .pending_stale
                            .iter_mut()
                            .find(|p| p.awaiting_final && p.generation == expected_generation)
                        {
                            let interval = group.effective_interval(manager.evaluation_interval);
                            let now_ms = current_unix_millis();
                            pending.series = group.series_to_mark_stale();
                            pending.stopped_ms = now_ms;
                            pending.due_ms = now_ms + 2 * interval.as_millis() as i64;
                            pending.awaiting_final = false;
                        }
                        false
                    }
                }
            }
            None => false,
        }
    };
    if !committed {
        return false;
    }
    if let Some(notifier) = notifier {
        for (expr, alerts) in notifications {
            if !alerts.is_empty() {
                notifier.send(user, &expr, &alerts).await;
            }
        }
    }
    true
}

/// cleanupStaleSeries for groups removed by a reload (markStale), once their
/// two-interval grace period has passed.
pub async fn flush_due_stale_series(manager: &DefaultMultiTenantManager, now_ms: i64) {
    let due: Vec<(String, crate::manager::PendingStaleSeries)> = {
        let mut managers = manager.user_managers.write();
        let mut due = Vec::new();
        for (user, m) in managers.iter_mut() {
            let (ready, keep): (Vec<_>, Vec<_>) =
                m.pending_stale.drain(..).partition(|p| p.due_ms <= now_ms);
            m.pending_stale = keep;
            due.extend(ready.into_iter().map(|p| (user.clone(), p)));
        }
        due
    };
    let Some(pusher) = manager.pusher.as_ref() else {
        return;
    };
    if !manager.cfg.rule_evaluation_write_enabled {
        return;
    }
    for (user, pending) in due {
        if pending.series.is_empty() {
            continue;
        }
        let ts = pending.stopped_ms - pending.query_offset.as_millis() as i64;
        let samples = pending
            .series
            .into_iter()
            .map(|l| RuleSample::float(l, stale_nan(), ts))
            .collect();
        let pusher = TenantRulePusher {
            inner: Arc::clone(pusher),
            tenant: user.clone(),
            metrics: manager.eval_metrics.clone(),
        };
        if let Err(err) = pusher.push_for_tenant(&user, RuleWrite { samples }).await {
            tracing::warn!(user, %err, "Stale sample appending for previous configuration failed");
        }
    }
}
