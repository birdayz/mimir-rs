//! Core in-memory active-series accounting for one partition.
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/usagetracker/tracker_store.go
//! - github.com/grafana/mimir/pkg/usagetracker/tracker_store_collector.go

use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use parking_lot::RwLock;
use prometheus::core::{Collector, Desc};
use prometheus::{Gauge, Histogram, HistogramOpts};
use tracing::{error, info, warn};

use crate::clock::to_minutes;
use crate::tenantshard::{Factory, Map, Stats, MAX_NUM_SHARDS};

pub const NO_LIMIT: u64 = u64::MAX;

/// Provides the local series limit for a tenant.
pub trait Limiter: Send + Sync {
    fn local_series_limit(&self, user_id: &str) -> u64;
    fn zones_count(&self) -> u64;
}

/// Publishes newly created series to the other usage-tracker instances.
pub trait Events: Send + Sync {
    fn publish_created_series(
        &self,
        tenant_id: &str,
        series: &mut Vec<u64>,
        timestamp: SystemTime,
    ) -> Result<(), String>;
}

pub struct ShardStats {
    pub tenant: String,
    pub shard: usize,
    pub stats: Stats,
}

impl serde::Serialize for ShardStats {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut st = s.serialize_struct("ShardStats", 3)?;
        st.serialize_field("tenant", &self.tenant)?;
        st.serialize_field("shard", &self.shard)?;
        st.serialize_field("stats", &self.stats)?;
        st.end()
    }
}

pub struct TrackedTenant {
    pub series: AtomicU64,
    pub current_limit: AtomicU64,
    pub shards: Vec<Arc<dyn Map>>,
    pub series_created: AtomicU64,
    pub series_removed: AtomicU64,
}

pub struct Inner {
    pub sorted_tenants: Vec<String>,
    pub tenants: HashMap<String, Arc<RwLock<TrackedTenant>>>,
    pub sorted_users_close_to_limit: Vec<String>,
}

pub struct TrackerStore {
    pub(crate) num_shards: i32,
    pub(crate) inner: RwLock<Inner>,
    limiter: Arc<dyn Limiter>,
    events: Arc<dyn Events>,
    new_shard: Factory,
    pub(crate) idle_timeout: Duration,
    pub(crate) user_close_to_limit_percentage_threshold: u64,
    enable_verbose_series_metrics: bool,
    min_time_between_shards_cleanup: Duration,
    pub shard_cleanup_duration: Histogram,
    descs: Vec<Desc>,
}

fn active_series_desc() -> Desc {
    Desc::new(
        "cortex_usage_tracker_active_series".to_string(),
        "Number of active series tracker for each user.".to_string(),
        vec!["user".to_string()],
        std::collections::HashMap::new(),
    )
    .unwrap_or_else(|_| {
        Desc::new(
            String::new(),
            String::new(),
            Vec::new(),
            std::collections::HashMap::new(),
        )
        .expect("empty desc")
    })
}

fn series_created_desc() -> Desc {
    Desc::new(
        "cortex_usage_tracker_series_created_total".to_string(),
        "Total number of series created per user.".to_string(),
        vec!["user".to_string()],
        std::collections::HashMap::new(),
    )
    .unwrap_or_else(|_| {
        Desc::new(
            String::new(),
            String::new(),
            Vec::new(),
            std::collections::HashMap::new(),
        )
        .expect("empty desc")
    })
}

fn series_removed_desc() -> Desc {
    Desc::new(
        "cortex_usage_tracker_series_removed_total".to_string(),
        "Total number of series removed per user.".to_string(),
        vec!["user".to_string()],
        std::collections::HashMap::new(),
    )
    .unwrap_or_else(|_| {
        Desc::new(
            String::new(),
            String::new(),
            Vec::new(),
            std::collections::HashMap::new(),
        )
        .expect("empty desc")
    })
}

impl TrackerStore {
    pub fn new(
        idle_timeout: Duration,
        user_close_to_limit_percentage_threshold: u64,
        limiter: Arc<dyn Limiter>,
        events: Arc<dyn Events>,
        enable_verbose_series_metrics: bool,
        min_time_between_shards_cleanup: Duration,
        new_shard: Factory,
    ) -> Arc<Self> {
        let shard_cleanup_duration = Histogram::with_opts(HistogramOpts::new(
            "cortex_usage_tracker_shard_cleanup_duration_seconds",
            "Time spent cleaning up idle series from a single shard of a single tenant, while holding the shard lock.",
        ))
        .unwrap_or_else(|_| Histogram::with_opts(HistogramOpts::new("invalid", "invalid")).expect("fallback histogram"));
        let mut descs = vec![active_series_desc()];
        if enable_verbose_series_metrics {
            descs.push(series_created_desc());
            descs.push(series_removed_desc());
        }
        Arc::new(TrackerStore {
            num_shards: new_shard.num_shards(),
            inner: RwLock::new(Inner {
                sorted_tenants: Vec::new(),
                tenants: HashMap::new(),
                sorted_users_close_to_limit: Vec::new(),
            }),
            limiter,
            events,
            new_shard,
            idle_timeout,
            user_close_to_limit_percentage_threshold,
            enable_verbose_series_metrics,
            min_time_between_shards_cleanup,
            shard_cleanup_duration,
            descs,
        })
    }

    pub fn num_shards(&self) -> i32 {
        self.num_shards
    }

    pub fn inner_read(&self) -> parking_lot::RwLockReadGuard<'_, Inner> {
        self.inner.read()
    }

    pub fn idle_timeout(&self) -> Duration {
        self.idle_timeout
    }

    pub fn enable_verbose_series_metrics(&self) -> bool {
        self.enable_verbose_series_metrics
    }

    pub fn shard_mask(&self) -> u64 {
        (self.num_shards - 1) as u64
    }

    fn zero_as_no_limit(v: u64) -> u64 {
        if v == 0 {
            NO_LIMIT
        } else {
            v
        }
    }

    pub fn get_or_create_tenant(&self, tenant_id: &str) -> Arc<RwLock<TrackedTenant>> {
        let limit = Self::zero_as_no_limit(self.limiter.local_series_limit(tenant_id));
        let zones_count = self.limiter.zones_count();

        {
            let inner = self.inner.read();
            if let Some(t) = inner.tenants.get(tenant_id) {
                return Arc::clone(t);
            }
        }

        let mut inner = self.inner.write();
        if let Some(t) = inner.tenants.get(tenant_id) {
            return Arc::clone(t);
        }

        let tenant = Arc::new(RwLock::new(TrackedTenant {
            series: AtomicU64::new(0),
            current_limit: AtomicU64::new(current_series_limit(0, limit, zones_count)),
            series_created: AtomicU64::new(0),
            series_removed: AtomicU64::new(0),
            shards: Vec::new(),
        }));
        let mut capacity = (limit / self.num_shards as u64) as i128;
        if limit == NO_LIMIT || limit == 0 {
            capacity = 512;
        } else if capacity > i128::from(u32::MAX) {
            capacity = i128::from(u32::MAX);
        }
        {
            let mut t = tenant.write();
            t.shards = (0..self.num_shards)
                .map(|_| self.new_shard.new_map(capacity as u32))
                .collect();
        }
        inner
            .tenants
            .insert(tenant_id.to_string(), Arc::clone(&tenant));
        match inner.sorted_tenants.binary_search(&tenant_id.to_string()) {
            Ok(_) => panic!("tenant {tenant_id} already exists in the sorted list"),
            Err(i) => inner.sorted_tenants.insert(i, tenant_id.to_string()),
        }
        drop(inner);
        tenant
    }

    pub fn track_series(
        &self,
        tenant_id: &str,
        series: &mut [u64],
        time_now: SystemTime,
    ) -> Result<Vec<u64>, String> {
        let tenant_lock = self.get_or_create_tenant(tenant_id);
        let tenant = tenant_lock.read();
        group_by_modulo_shards(series, self.num_shards as usize);

        let now = to_minutes(time_now);
        let shard_mask = self.shard_mask();
        let mut rejected_refs = Vec::new();
        let mut created_refs = Vec::new();

        let mut i0 = 0;
        for i in 1..=series.len() {
            let shard = (series[i0] & shard_mask) as usize;
            if i == series.len() || shard != (series[i] & shard_mask) as usize {
                let m = &tenant.shards[shard];
                m.with_lock(&mut |m| {
                    for &r in &series[i0..i] {
                        let (created, rejected) = m.put(
                            r,
                            now,
                            Some(&tenant.series),
                            Some(&tenant.current_limit),
                            true,
                        );
                        if created {
                            created_refs.push(r);
                        } else if rejected {
                            rejected_refs.push(r);
                        }
                    }
                });
                i0 = i;
            }
        }

        if self.enable_verbose_series_metrics && !created_refs.is_empty() {
            tenant
                .series_created
                .fetch_add(created_refs.len() as u64, Ordering::Relaxed);
        }
        drop(tenant);

        if created_refs.is_empty() {
            return Ok(rejected_refs);
        }
        if let Err(err) = self
            .events
            .publish_created_series(tenant_id, &mut created_refs, time_now)
        {
            error!(tenant = tenant_id, err = %err, created_len = created_refs.len(), "failed to publish created series");
            return Err(err);
        }
        Ok(rejected_refs)
    }

    pub fn process_created_series_event(
        &self,
        tenant_id: &str,
        series: &mut [u64],
        event_timestamp: SystemTime,
        time_now: SystemTime,
    ) {
        if crate::usagetrackerpb::validate_tenant_id(tenant_id).is_err() {
            warn!(tenant = ?tenant_id, "skipping series created event for invalid tenant ID");
            return;
        }
        if time_now.duration_since(event_timestamp).unwrap_or_default() >= self.idle_timeout {
            return;
        }
        let tenant_lock = self.get_or_create_tenant(tenant_id);
        let tenant = tenant_lock.read();
        group_by_modulo_shards(series, self.num_shards as usize);
        let timestamp = to_minutes(event_timestamp);
        let shard_mask = self.shard_mask();
        let mut i0 = 0;
        for i in 1..=series.len() {
            let shard = (series[i0] & shard_mask) as usize;
            if i == series.len() || shard != (series[i] & shard_mask) as usize {
                let m = &tenant.shards[shard];
                m.with_lock(&mut |m| {
                    for &r in &series[i0..i] {
                        let _ = m.put(r, timestamp, Some(&tenant.series), None, false);
                    }
                });
                i0 = i;
            }
        }
    }

    pub fn cleanup(&self, now: SystemTime) {
        let mut tenants_deleted = 0usize;
        let mut total_series = 0usize;
        let mut series_removed = 0usize;
        let mut total_introduced_delay = Duration::ZERO;
        let t0 = Instant::now();

        let watermark = to_minutes(now - self.idle_timeout);
        let tenants_clone: BTreeMap<String, Arc<RwLock<TrackedTenant>>> = {
            let inner = self.inner.read();
            inner
                .tenants
                .iter()
                .map(|(k, v)| (k.clone(), Arc::clone(v)))
                .collect()
        };
        let total_tenants = tenants_clone.len();
        if total_tenants == 0 {
            return;
        }

        for s in 0..self.num_shards as usize {
            let mut time_after_first_tenant_cleanup: Option<Instant> = None;
            for tenant in tenants_clone.values() {
                let shard = &tenant.read().shards[s];
                let cleanup_start = Instant::now();
                total_series += shard.count();
                let removed = shard.cleanup(watermark, Some(&tenant.read().current_limit));
                let cleanup_end = Instant::now();
                self.shard_cleanup_duration
                    .observe(cleanup_end.duration_since(cleanup_start).as_secs_f64());
                if removed > 0 {
                    tenant
                        .read()
                        .series
                        .fetch_sub(removed as u64, Ordering::Relaxed);
                    series_removed += removed;
                    if self.enable_verbose_series_metrics {
                        tenant
                            .read()
                            .series_removed
                            .fetch_add(removed as u64, Ordering::Relaxed);
                    }
                }
                if time_after_first_tenant_cleanup.is_none() {
                    time_after_first_tenant_cleanup = Some(cleanup_end);
                }
            }
            if let Some(first) = time_after_first_tenant_cleanup {
                let elapsed = first.elapsed();
                if let Some(should_wait) = self
                    .min_time_between_shards_cleanup
                    .checked_sub(elapsed)
                    .filter(|d| !d.is_zero())
                {
                    total_introduced_delay += should_wait;
                    std::thread::sleep(should_wait);
                }
            }
        }

        let deletion_candidates: Vec<String> = tenants_clone
            .iter()
            .filter(|(_, t)| t.read().series.load(Ordering::Relaxed) == 0)
            .map(|(id, _)| id.clone())
            .collect();
        if deletion_candidates.is_empty() {
            return;
        }

        let mut inner = self.inner.write();
        for tenant_id in deletion_candidates {
            let Some(tenant) = inner.tenants.get(&tenant_id).cloned() else {
                continue;
            };
            let t = tenant.write();
            if t.series.load(Ordering::Relaxed) == 0 {
                inner.tenants.remove(&tenant_id);
                match inner.sorted_tenants.binary_search(&tenant_id) {
                    Ok(index) => {
                        inner.sorted_tenants.remove(index);
                    }
                    Err(_) => panic!("tenant {tenant_id} not found in the sorted list"),
                }
                tenants_deleted += 1;
            }
        }
        drop(inner);
        let _ = (total_series, series_removed, total_introduced_delay);
        info!(
            duration_ms = t0.elapsed().as_millis() as u64,
            total_tenants, tenants_deleted, total_series, series_removed, "cleanup finished"
        );
    }

    pub fn update_limits(&self) {
        let (tenants_clone, sorted_tenants) = {
            let inner = self.inner.read();
            (inner.tenants.clone(), inner.sorted_tenants.clone())
        };
        let zones_count = self.limiter.zones_count();
        let mut sorted_close_to_limit = Vec::new();
        for tenant_id in &sorted_tenants {
            let Some(tenant) = tenants_clone.get(tenant_id) else {
                continue;
            };
            let limit = Self::zero_as_no_limit(self.limiter.local_series_limit(tenant_id));
            let series = tenant.read().series.load(Ordering::Relaxed);
            tenant.read().current_limit.store(
                current_series_limit(series, limit, zones_count),
                Ordering::Relaxed,
            );
            if limit != NO_LIMIT {
                let percentage_threshold =
                    limit * self.user_close_to_limit_percentage_threshold / 100;
                if series >= percentage_threshold {
                    sorted_close_to_limit.push(tenant_id.clone());
                }
            }
        }
        self.inner.write().sorted_users_close_to_limit = sorted_close_to_limit;
    }

    pub fn get_sorted_users_close_to_limit(&self) -> Vec<String> {
        self.inner.read().sorted_users_close_to_limit.clone()
    }

    pub fn shard_stats(&self) -> Vec<ShardStats> {
        let tenants_clone = self.inner.read().tenants.clone();
        let mut rows = Vec::with_capacity(tenants_clone.len() * self.num_shards as usize);
        for (tenant_id, tenant) in tenants_clone {
            let tenant = tenant.read();
            for (s, shard) in tenant.shards.iter().enumerate() {
                rows.push(ShardStats {
                    tenant: tenant_id.clone(),
                    shard: s,
                    stats: shard.stats(),
                });
            }
        }
        rows.sort_by(|a, b| a.tenant.cmp(&b.tenant).then_with(|| a.shard.cmp(&b.shard)));
        rows
    }

    pub fn series_counts_for_tests(&self) -> BTreeMap<String, u64> {
        let inner = self.inner.read();
        inner
            .tenants
            .iter()
            .map(|(id, t)| (id.clone(), t.read().series.load(Ordering::Relaxed)))
            .collect()
    }
}

pub fn current_series_limit(series: u64, limit: u64, zones_count: u64) -> u64 {
    if series >= limit {
        return limit;
    }
    let room = limit - series;
    let mut allowance = room / zones_count;
    if zones_count > 1 {
        allowance += room % zones_count;
    }
    series + allowance
}

/// Groups series by shard (hash modulo `num_shards`) in place in O(n).
pub fn group_by_modulo_shards(series: &mut [u64], num_shards: usize) {
    let mut counts = [0usize; MAX_NUM_SHARDS as usize];
    let mut pos = [0usize; MAX_NUM_SHARDS as usize];
    let mask = (num_shards - 1) as u64;
    for &r in series.iter() {
        counts[(r & mask) as usize] += 1;
    }
    for i in 1..num_shards {
        pos[i] = pos[i - 1] + counts[i - 1];
    }
    let mut i = 0;
    while i < series.len() {
        loop {
            let m = (series[i] & mask) as usize;
            if counts[m] == 0 {
                break;
            }
            series.swap(pos[m], i);
            pos[m] += 1;
            counts[m] -= 1;
        }
        i += 1;
    }
}

impl Collector for TrackerStore {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<prometheus::proto::MetricFamily> {
        let mut metrics = Vec::new();
        let mut family = prometheus::proto::MetricFamily::default();
        family.set_name("cortex_usage_tracker_shard_cleanup_duration_seconds".to_string());
        family.set_help(
            "Time spent cleaning up idle series from a single shard of a single tenant, while holding the shard lock."
                .to_string(),
        );
        family.set_field_type(prometheus::proto::MetricType::HISTOGRAM);
        let mut m = prometheus::proto::Metric::default();
        let mut h = prometheus::proto::Histogram::default();
        {
            use prometheus::core::Metric as _;
            let metric = self.shard_cleanup_duration.metric();
            let proto = metric.get_histogram();
            h.set_sample_count(proto.get_sample_count());
            h.set_sample_sum(proto.get_sample_sum());
            for b in proto.get_bucket() {
                let mut bucket = prometheus::proto::Bucket::default();
                bucket.set_cumulative_count(b.get_cumulative_count());
                bucket.set_upper_bound(b.get_upper_bound());
                h.mut_bucket().push(bucket);
            }
        }
        m.set_histogram(h);
        family.mut_metric().push(m);
        metrics.push(family);

        let mut active_family = prometheus::proto::MetricFamily::default();
        active_family.set_name("cortex_usage_tracker_active_series".to_string());
        active_family.set_help("Number of active series tracker for each user.".to_string());
        active_family.set_field_type(prometheus::proto::MetricType::GAUGE);
        let mut created_family = prometheus::proto::MetricFamily::default();
        created_family.set_name("cortex_usage_tracker_series_created_total".to_string());
        created_family.set_help("Total number of series created per user.".to_string());
        created_family.set_field_type(prometheus::proto::MetricType::COUNTER);
        let mut removed_family = prometheus::proto::MetricFamily::default();
        removed_family.set_name("cortex_usage_tracker_series_removed_total".to_string());
        removed_family.set_help("Total number of series removed per user.".to_string());
        removed_family.set_field_type(prometheus::proto::MetricType::COUNTER);

        let inner = self.inner.read();
        for tenant_id in &inner.sorted_tenants {
            let Some(tenant) = inner.tenants.get(tenant_id) else {
                continue;
            };
            let tenant = tenant.read();
            let mut lp = prometheus::proto::LabelPair::default();
            lp.set_name("user".to_string());
            lp.set_value(tenant_id.clone());
            let labels: protobuf::RepeatedField<prometheus::proto::LabelPair> =
                protobuf::RepeatedField::from_vec(vec![lp]);
            let mut am = prometheus::proto::Metric::default();
            am.set_label(labels.clone());
            let mut g = prometheus::proto::Gauge::default();
            g.set_value(tenant.series.load(Ordering::Relaxed) as f64);
            am.set_gauge(g);
            active_family.mut_metric().push(am);
            if self.enable_verbose_series_metrics {
                let mut cm = prometheus::proto::Metric::default();
                cm.set_label(labels.clone());
                let mut c = prometheus::proto::Counter::default();
                c.set_value(tenant.series_created.load(Ordering::Relaxed) as f64);
                cm.set_counter(c);
                created_family.mut_metric().push(cm);
                let mut rm = prometheus::proto::Metric::default();
                rm.set_label(labels);
                let mut rc = prometheus::proto::Counter::default();
                rc.set_value(tenant.series_removed.load(Ordering::Relaxed) as f64);
                rm.set_counter(rc);
                removed_family.mut_metric().push(rm);
            }
        }
        metrics.push(active_family);
        if self.enable_verbose_series_metrics {
            metrics.push(created_family);
            metrics.push(removed_family);
        }
        metrics
    }
}

pub fn zero_as_no_limit(v: u64) -> u64 {
    if v == 0 {
        NO_LIMIT
    } else {
        v
    }
}

pub struct NoopLimiter;
impl Limiter for NoopLimiter {
    fn local_series_limit(&self, _user_id: &str) -> u64 {
        0
    }
    fn zones_count(&self) -> u64 {
        1
    }
}

pub struct NoopEvents;
impl Events for NoopEvents {
    fn publish_created_series(
        &self,
        _tenant_id: &str,
        _series: &mut Vec<u64>,
        _timestamp: SystemTime,
    ) -> Result<(), String> {
        Ok(())
    }
}

pub type SharedTrackerStore = Arc<TrackerStore>;

pub fn shard_cleanup_duration_sample_count(store: &TrackerStore) -> u64 {
    use prometheus::core::Metric as _;
    store
        .shard_cleanup_duration
        .metric()
        .get_histogram()
        .get_sample_count()
}

pub fn active_series_metrics(store: &TrackerStore) -> Vec<(String, u64)> {
    let inner = store.inner.read();
    let mut out = Vec::new();
    for tenant_id in &inner.sorted_tenants {
        if let Some(t) = inner.tenants.get(tenant_id) {
            out.push((tenant_id.clone(), t.read().series.load(Ordering::Relaxed)));
        }
    }
    out
}

#[allow(dead_code)]
fn _assert_send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<TrackerStore>();
    assert_send_sync::<Gauge>();
}
