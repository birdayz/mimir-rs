//! Distributor push middleware primitives.
//!
//! Ported from github.com/grafana/mimir/pkg/distributor/distributor.go
//! (prePushMergeMiddleware, prePushValidationMiddleware,
//! prePushMaxSeriesLimitMiddleware, sendWriteRequestToCompartments) and
//! github.com/grafana/mimir/pkg/distributor/compartments.go.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::SystemTime;

use mimir_common::compartments::TopicRouter;
use mimir_common::tenant::Metadata;
use mimir_config::Overrides;
use mimir_proto::compat::{non_stable_hash, LabelAdapter};
use mimir_proto::cortexpb::{
    self, ErrorCause, LabelPair, MetricMetadata, TimeSeries, WriteRequest,
};
use mimir_proto::timeseries::{PreallocTimeseries, PreallocWriteRequest};
use mimir_tsdb::labels::Labels;
use prometheus::{CounterVec, Opts, Registry};

use crate::compartments::{
    get_compartment_tokens_for_write_request, group_series_hashes_by_read_compartment, UserSeries,
};
use crate::errors::{
    is_ingestion_client_error, ActiveSeriesLimitedError, Error, IngesterPushError,
    PartitionPushError, PushError, ValidationError,
};
use crate::push::PushFunc;
use crate::request::Request;
use crate::validate::{
    clean_and_validate_metadata, discarded_samples_counter, new_exemplar_validation_metrics,
    new_metadata_validation_metrics, new_sample_validation_metrics, new_validation_config,
    validate_exemplar, validate_exemplar_timestamp, validate_labels, validate_sample,
    validate_sample_histogram, ExemplarValidationMetrics, LabelValueTooLongSummaries,
    MetadataValidationMetrics, SampleValidationMetrics, ValidationResult,
    REASON_DUPLICATE_TIMESTAMP, REASON_PER_USER_ACTIVE_SERIES_LIMIT,
};

/// Go PushWrapper.
pub type PushWrapper = Arc<dyn Fn(PushFunc) -> PushFunc + Send + Sync>;

/// Wraps a middleware so request cleanup runs exactly once, matching
/// upstream WithCleanup.
pub fn with_cleanup(
    next: PushFunc,
    wrapper: impl Fn(PushFunc, &mut Request) -> Result<(), PushError> + Send + Sync + 'static,
) -> PushFunc {
    let wrapper = Arc::new(wrapper);
    let next_wrapper: PushFunc = Arc::new({
        let next = Arc::clone(&next);
        move |req: &mut Request| {
            req.needs_cleanup = false;
            next(req)
        }
    });
    Arc::new(move |req: &mut Request| {
        req.needs_cleanup = true;
        let result = wrapper(Arc::clone(&next_wrapper), req);
        if req.needs_cleanup {
            req.clean_up();
        }
        result
    })
}

fn request_body_mut(req: &mut Request) -> Result<&mut WriteRequest, PushError> {
    let err = req.write_request().1.map(str::to_owned);
    if let Some(err) = err {
        return Err(Box::new(crate::errors::MessageError(err)));
    }
    req.request_mut().ok_or_else(|| {
        Box::new(crate::errors::MessageError(
            "missing request body".to_string(),
        )) as PushError
    })
}

// ---------------------------------------------------------------------------
// Merge middleware
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct MergeSeenKey {
    labels_hash: u64,
    created_timestamp: i64,
}

#[derive(Clone, Debug, Default)]
struct MergeSeenEntry {
    index: usize,
    more: Vec<usize>,
}

pub const PRE_PUSH_MERGE_MAX_COLLISION_CANDIDATES: usize = 8;
pub const PRE_PUSH_MERGE_MAX_POOLED_SEEN_ENTRIES: usize = 10_000;

/// Configuration needed by the merge middleware.
pub trait MergeLimits: Send + Sync {
    fn merge_duplicate_timeseries(&self, tenant_id: &str) -> bool;
}

impl MergeLimits for Overrides {
    fn merge_duplicate_timeseries(&self, tenant_id: &str) -> bool {
        self.for_tenant(tenant_id).merge_duplicate_timeseries
    }
}

/// Merges timeseries objects sharing label set and created timestamp. The
/// lookup key is NonStableHash, so collisions compare labels explicitly.
pub fn pre_push_merge_middleware(
    limits: Arc<dyn MergeLimits>,
    tenant_id: impl Into<String>,
) -> PushWrapper {
    let tenant_id = tenant_id.into();
    Arc::new(move |next| {
        let limits = Arc::clone(&limits);
        let tenant_id = tenant_id.clone();
        with_cleanup(next, move |next, req| {
            let body = request_body_mut(req)?;
            if body.timeseries.len() > 1 && limits.merge_duplicate_timeseries(&tenant_id) {
                merge_write_request(body);
            }
            next(req)
        })
    })
}

/// In-place merge used by the middleware and tests.
pub fn merge_write_request(req: &mut WriteRequest) {
    merge_write_request_with_raw(req, &mut Vec::new());
}

pub fn merge_write_request_with_raw(
    req: &mut WriteRequest,
    raw_timeseries: &mut Vec<Option<bytes::Bytes>>,
) {
    let track_raw = raw_timeseries.len() == req.timeseries.len();
    let mut seen: HashMap<MergeSeenKey, MergeSeenEntry> = HashMap::new();
    let mut kept = 0usize;
    for ts_idx in 0..req.timeseries.len() {
        let labels_hash = non_stable_hash_label_pairs(&req.timeseries[ts_idx].labels);
        let key = MergeSeenKey {
            labels_hash,
            created_timestamp: req.timeseries[ts_idx].created_timestamp,
        };

        let mut first_idx = None;
        if let Some(entry) = seen.get(&key) {
            if labels_equal(
                &req.timeseries[entry.index].labels,
                &req.timeseries[ts_idx].labels,
            ) {
                first_idx = Some(entry.index);
            } else {
                first_idx = entry.more.iter().copied().find(|&candidate| {
                    labels_equal(
                        &req.timeseries[candidate].labels,
                        &req.timeseries[ts_idx].labels,
                    )
                });
            }
        }

        let Some(first_idx) = first_idx else {
            match seen.get_mut(&key) {
                None => {
                    seen.insert(
                        key,
                        MergeSeenEntry {
                            index: kept,
                            more: Vec::new(),
                        },
                    );
                }
                Some(entry) if entry.more.len() + 1 < PRE_PUSH_MERGE_MAX_COLLISION_CANDIDATES => {
                    entry.more.push(kept);
                }
                Some(_) => {}
            }
            req.timeseries.swap(kept, ts_idx);
            if track_raw {
                raw_timeseries.swap(kept, ts_idx);
            }
            kept += 1;
            continue;
        };

        // first_idx is always a compacted index < kept <= ts_idx.
        let (left, right) = req.timeseries.split_at_mut(ts_idx);
        let dst = &mut left[first_idx];
        let src = &mut right[0];
        dst.samples.append(&mut src.samples);
        dst.histograms.append(&mut src.histograms);
        dst.exemplars.append(&mut src.exemplars);
        src.samples.clear();
        src.histograms.clear();
        src.exemplars.clear();
        if track_raw {
            raw_timeseries[first_idx] = None;
        }
    }
    req.timeseries.truncate(kept);
    if track_raw {
        raw_timeseries.truncate(kept);
    }
}

/// Merge on the preallocated request representation, invalidating each
/// survivor's marshal cache just like upstream SamplesUpdated().
pub fn merge_prealloc_write_request(req: &mut PreallocWriteRequest) {
    let mut timeseries = std::mem::take(&mut req.write_request.timeseries);
    let mut prealloc: Vec<PreallocTimeseries> = timeseries
        .drain(..)
        .map(|ts| {
            let mut pts = PreallocTimeseries::from_timeseries(
                mimir_proto::timeseries::PoolTimeSeries::from_proto(&ts),
            );
            pts.clear_unmarshal_data();
            pts
        })
        .collect();
    merge_prealloc_timeseries(&mut prealloc);
    req.write_request.timeseries = prealloc
        .into_iter()
        .map(|pts| pts.ts().to_proto())
        .collect();
}

pub fn merge_prealloc_timeseries_public(timeseries: &mut Vec<PreallocTimeseries>) {
    merge_prealloc_timeseries(timeseries);
}

fn merge_prealloc_timeseries(timeseries: &mut Vec<PreallocTimeseries>) {
    let mut seen: HashMap<MergeSeenKey, MergeSeenEntry> = HashMap::new();
    let mut kept = 0usize;
    for ts_idx in 0..timeseries.len() {
        let labels_hash = non_stable_hash(&timeseries[ts_idx].ts().labels);
        let key = MergeSeenKey {
            labels_hash,
            created_timestamp: timeseries[ts_idx].ts().created_timestamp,
        };
        let mut first_idx = None;
        if let Some(entry) = seen.get(&key) {
            if timeseries[entry.index].ts().labels == timeseries[ts_idx].ts().labels {
                first_idx = Some(entry.index);
            } else {
                first_idx = entry.more.iter().copied().find(|&candidate| {
                    timeseries[candidate].ts().labels == timeseries[ts_idx].ts().labels
                });
            }
        }
        let Some(first_idx) = first_idx else {
            match seen.get_mut(&key) {
                None => {
                    seen.insert(
                        key,
                        MergeSeenEntry {
                            index: kept,
                            more: Vec::new(),
                        },
                    );
                }
                Some(entry) if entry.more.len() + 1 < PRE_PUSH_MERGE_MAX_COLLISION_CANDIDATES => {
                    entry.more.push(kept);
                }
                Some(_) => {}
            }
            timeseries.swap(kept, ts_idx);
            kept += 1;
            continue;
        };

        let src = std::mem::take(&mut timeseries[ts_idx].ts_mut().samples);
        timeseries[first_idx].ts_mut().samples.extend(src);
        let src = std::mem::take(&mut timeseries[ts_idx].ts_mut().histograms);
        timeseries[first_idx].ts_mut().histograms.extend(src);
        let src = std::mem::take(&mut timeseries[ts_idx].ts_mut().exemplars);
        timeseries[first_idx].ts_mut().exemplars.extend(src);
        timeseries[first_idx].samples_updated();
    }
    timeseries.truncate(kept);
}

pub fn non_stable_hash_label_pairs(labels: &[cortexpb::LabelPair]) -> u64 {
    let mut buf = [0u8; mimir_proto::compat::NON_STABLE_HASH_FAST_PATH_CAP];
    let mut len = 0usize;
    for (i, label) in labels.iter().enumerate() {
        let name = label.name.as_ref();
        let value = label.value.as_ref();
        let needed = name.len() + value.len() + 2;
        if len + needed >= buf.len() {
            let mut hasher = xxhash_rust::xxh64::Xxh64::new(0);
            hasher.update(&buf[..len]);
            for rem in &labels[i..] {
                hasher.update(rem.name.as_ref());
                hasher.update(&[0xff]);
                hasher.update(rem.value.as_ref());
                hasher.update(&[0xff]);
            }
            return hasher.digest();
        }
        buf[len..len + name.len()].copy_from_slice(name);
        len += name.len();
        buf[len] = 0xff;
        len += 1;
        buf[len..len + value.len()].copy_from_slice(value);
        len += value.len();
        buf[len] = 0xff;
        len += 1;
    }
    xxhash_rust::xxh64::xxh64(&buf[..len], 0)
}

fn labels_equal(a: &[cortexpb::LabelPair], b: &[cortexpb::LabelPair]) -> bool {
    a == b
}

// ---------------------------------------------------------------------------
// Max-series middleware
// ---------------------------------------------------------------------------

/// Usage-tracker operations needed by the max-series middleware.
pub trait UsageTracker: Send + Sync {
    fn can_track_async(&self, user_id: &str) -> bool;
    fn track_series(&self, user_id: &str, series: &[u64]) -> Result<Vec<u64>, String>;
    fn track_series_multi(&self, users: &[UserSeries]) -> Result<Vec<Vec<u64>>, String>;
    fn track_series_async(&self, user_id: &str, series: &[u64]) -> Result<(), String>;

    /// Returns a tracker whose blocking calls give up once `cancel` fires, or `None` when the
    /// implementation never blocks on remote work.
    fn with_cancellation(&self, _cancel: PushCancellation) -> Option<Arc<dyn UsageTracker>> {
        None
    }
}

/// Fires when the owning [`PushCancellationGuard`] is dropped, i.e. when the push future that
/// owns it is dropped.
#[derive(Clone, Default)]
pub struct PushCancellation {
    rx: Option<tokio::sync::watch::Receiver<()>>,
}

pub struct PushCancellationGuard {
    _tx: tokio::sync::watch::Sender<()>,
}

impl PushCancellation {
    pub fn new() -> (PushCancellationGuard, Self) {
        let (tx, rx) = tokio::sync::watch::channel(());
        (PushCancellationGuard { _tx: tx }, Self { rx: Some(rx) })
    }

    pub fn is_cancelled(&self) -> bool {
        self.rx.as_ref().is_some_and(|rx| rx.has_changed().is_err())
    }

    pub async fn cancelled(&self) {
        let Some(rx) = &self.rx else {
            return std::future::pending().await;
        };
        let mut rx = rx.clone();
        while rx.changed().await.is_ok() {}
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct UsageTrackerCalls {
    pub can_track_async: Vec<String>,
    pub track_series: Vec<(String, Vec<u64>)>,
    pub track_series_multi: Vec<Vec<UserSeries>>,
    pub track_series_async: Vec<(String, Vec<u64>)>,
}

pub trait MaxSeriesLimits: Send + Sync {
    fn active_series_limit_response_code(&self, limits_key: &str) -> i64;
}

impl MaxSeriesLimits for Overrides {
    fn active_series_limit_response_code(&self, limits_key: &str) -> i64 {
        Overrides::active_series_limit_response_code(self, limits_key)
    }
}

#[derive(Clone, Debug, Default)]
pub struct MaxSeriesDecision {
    pub tracked_async: bool,
    pub error: Option<ActiveSeriesLimitedError>,
}

#[derive(Clone)]
pub struct MaxSeriesMiddleware {
    pub user_id: String,
    pub limits: Arc<dyn MaxSeriesLimits>,
    pub tracker: Arc<dyn UsageTracker>,
    pub compartment_router: Option<TopicRouter>,
    pub async_usage_tracker_calls: Option<CounterVec>,
    pub async_usage_tracker_calls_with_rejected_series: Option<CounterVec>,
    pub discarded_samples_per_user_series_limit: Option<CounterVec>,
}

impl MaxSeriesMiddleware {
    pub fn new(
        limits: Arc<dyn MaxSeriesLimits>,
        tracker: Arc<dyn UsageTracker>,
        user_id: impl Into<String>,
    ) -> Self {
        Self {
            user_id: user_id.into(),
            limits,
            tracker,
            compartment_router: None,
            async_usage_tracker_calls: None,
            async_usage_tracker_calls_with_rejected_series: None,
            discarded_samples_per_user_series_limit: None,
        }
    }

    /// Runs the active-series limiter and mutates `req` in place, returning
    /// the limit error to surface after the downstream write (if any).
    pub fn pretrack(&self, req: &mut Request) -> Result<MaxSeriesDecision, PushError> {
        self.pretrack_with_raw(req, &mut Vec::new())
    }

    pub fn pretrack_with_raw(
        &self,
        req: &mut Request,
        raw_timeseries: &mut Vec<Option<bytes::Bytes>>,
    ) -> Result<MaxSeriesDecision, PushError> {
        let (tenant_id, metadata) = parse_tenant(&self.user_id)?;
        let limits_key = metadata.with_tenant(&tenant_id);
        let group = req.group.clone();
        let req_body = request_body_mut(req)?;
        if req_body.timeseries.is_empty() {
            return Ok(MaxSeriesDecision::default());
        }
        let hashes: Vec<u64> = req_body
            .timeseries
            .iter()
            .map(|ts| stable_hash_from_label_pairs(&ts.labels))
            .collect();
        let total = hashes.len();
        let (tracked_async, rejected_hashes) = if let Some(router) = &self.compartment_router {
            let groups = group_series_hashes_by_read_compartment(
                router,
                &tenant_id,
                &metadata,
                &req_body.timeseries,
                &hashes,
            );
            track_read_compartment_series(self.tracker.as_ref(), &groups)?
        } else {
            track_tenant_series(self.tracker.as_ref(), &limits_key, &hashes)?
        };

        if tracked_async {
            if let Some(counter) = &self.async_usage_tracker_calls {
                counter.with_label_values(&[&tenant_id]).inc();
            }
            return Ok(MaxSeriesDecision {
                tracked_async: true,
                error: None,
            });
        }

        let mut error = None;
        if !rejected_hashes.is_empty() {
            let discarded_samples = filter_out_rejected_series_with_raw(
                req_body,
                raw_timeseries,
                &hashes,
                &rejected_hashes,
            );
            if let Some(counter) = &self.discarded_samples_per_user_series_limit {
                counter
                    .with_label_values(&[&tenant_id, &group])
                    .inc_by(discarded_samples as f64);
            }
            let code = self.limits.active_series_limit_response_code(&limits_key) as u16;
            error = Some(if self.compartment_router.is_some() {
                ActiveSeriesLimitedError::new_in_read_compartments(
                    total as i64,
                    rejected_hashes.len() as i64,
                    code,
                    discarded_samples,
                )
            } else {
                ActiveSeriesLimitedError::new(
                    total as i64,
                    rejected_hashes.len() as i64,
                    code,
                    discarded_samples,
                )
            });
        }
        Ok(MaxSeriesDecision {
            tracked_async: false,
            error,
        })
    }

    pub fn wrap(&self, next: PushFunc) -> PushFunc {
        let this = self.clone();
        with_cleanup(next, move |next, req| {
            let decision = this.pretrack(req)?;
            if decision.tracked_async {
                return next(req);
            }
            let all_rejected = decision.error.is_some()
                && req
                    .request_mut()
                    .is_none_or(|body| body.timeseries.is_empty());
            if all_rejected {
                return Err(Box::new(decision.error.expect("checked")));
            }
            match next(req) {
                Err(err) => {
                    if let Some(active) = decision.error {
                        if active.is_soft() {
                            if let Some(ing) = err.downcast_ref::<IngesterPushError>() {
                                if ing.is_soft() {
                                    let mut combined = ing.clone();
                                    combined.rejected_samples += active.rejected_samples;
                                    return Err(Box::new(combined));
                                }
                            }
                        }
                    }
                    Err(err)
                }
                Ok(()) => match decision.error {
                    Some(err) => Err(Box::new(err)),
                    None => Ok(()),
                },
            }
        })
    }
}

fn parse_tenant(user_id: &str) -> Result<(String, Metadata), PushError> {
    mimir_common::tenant::parse_with_metadata(user_id)
        .map_err(|e| Box::new(crate::errors::MessageError(e.to_string())) as PushError)
}

fn track_tenant_series(
    tracker: &dyn UsageTracker,
    limits_key: &str,
    hashes: &[u64],
) -> Result<(bool, Vec<u64>), PushError> {
    if tracker.can_track_async(limits_key) {
        let _ = tracker.track_series_async(limits_key, hashes);
        return Ok((true, Vec::new()));
    }
    let rejected = tracker.track_series(limits_key, hashes).map_err(|e| {
        Box::new(crate::errors::MessageError(format!(
            "failed to enforce max series limit: {e}"
        ))) as PushError
    })?;
    Ok((false, rejected))
}

fn track_read_compartment_series(
    tracker: &dyn UsageTracker,
    groups: &[UserSeries],
) -> Result<(bool, Vec<u64>), PushError> {
    if groups
        .iter()
        .all(|group| tracker.can_track_async(&group.user_id))
    {
        for group in groups {
            let _ = tracker.track_series_async(&group.user_id, &group.series);
        }
        return Ok((true, Vec::new()));
    }
    let rejected = tracker.track_series_multi(groups).map_err(|e| {
        Box::new(crate::errors::MessageError(format!(
            "failed to enforce max series limit: {e}"
        ))) as PushError
    })?;
    Ok((false, rejected.into_iter().flatten().collect()))
}

/// Filters rejected series in place, returning the number of discarded
/// samples + histograms.
pub fn filter_out_rejected_series(
    req: &mut WriteRequest,
    hashes: &[u64],
    rejected_hashes: &[u64],
) -> i64 {
    filter_out_rejected_series_with_raw(req, &mut Vec::new(), hashes, rejected_hashes)
}

pub fn filter_out_rejected_series_with_raw(
    req: &mut WriteRequest,
    raw_timeseries: &mut Vec<Option<bytes::Bytes>>,
    hashes: &[u64],
    rejected_hashes: &[u64],
) -> i64 {
    let track_raw = raw_timeseries.len() == req.timeseries.len();
    let rejected: HashSet<u64> = rejected_hashes.iter().copied().collect();
    let mut out = 0usize;
    let mut discarded = 0i64;
    for idx in 0..req.timeseries.len() {
        if !rejected.contains(&hashes.get(idx).copied().unwrap_or_default()) {
            req.timeseries.swap(out, idx);
            if track_raw {
                raw_timeseries.swap(out, idx);
            }
            out += 1;
        } else {
            discarded +=
                (req.timeseries[idx].samples.len() + req.timeseries[idx].histograms.len()) as i64;
        }
    }
    req.timeseries.truncate(out);
    if track_raw {
        raw_timeseries.truncate(out);
    }
    discarded
}

pub fn stable_hash_for_labels(labels: &[LabelAdapter]) -> u64 {
    Labels::from_pairs(labels.iter().map(|l| (l.name.as_str(), l.value.as_str()))).stable_hash()
}

fn stable_hash_from_label_pairs(labels: &[cortexpb::LabelPair]) -> u64 {
    let adapters: Vec<LabelAdapter> = labels.iter().map(Into::into).collect();
    stable_hash_for_labels(&adapters)
}

/// Base tenant ID for async rejection metrics: strips metadata and /rc/N.
pub fn observe_async_usage_tracker_rejection(counter: &CounterVec, tenant_with_metadata: &str) {
    let tenant = tenant_with_metadata
        .split(':')
        .next()
        .unwrap_or(tenant_with_metadata);
    let tenant = tenant.split("/rc/").next().unwrap_or(tenant);
    counter.with_label_values(&[tenant]).inc();
}

// ---------------------------------------------------------------------------
// Validation middleware
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct ValidationMiddleware {
    pub limits: Arc<Overrides>,
    pub user_id: String,
    pub limits_key: String,
    pub metadata: Metadata,
    pub now_ms: i64,
    pub skip_label_validation: bool,
    pub skip_label_count_validation: bool,
    pub max_global_exemplars_per_user: i64,
    pub max_exemplars_per_series_per_request: i64,
    pub native_histograms_ingestion_enabled: bool,
    pub ingestion_rate: f64,
    pub ingestion_burst_size: i64,
    pub sample_metrics: Option<SampleValidationMetrics>,
    pub exemplar_metrics: Option<ExemplarValidationMetrics>,
    pub metadata_metrics: Option<MetadataValidationMetrics>,
    pub discarded_samples: Option<CounterVec>,
    pub incoming_samples_per_request: Option<prometheus::HistogramVec>,
    pub incoming_exemplars_per_request: Option<prometheus::HistogramVec>,
    pub dropped_native_histograms: Option<CounterVec>,
}

impl ValidationMiddleware {
    pub fn new(limits: Arc<Overrides>, user_id: impl Into<String>) -> Self {
        let user_id = user_id.into();
        let (plain_user, metadata) =
            parse_tenant(&user_id).unwrap_or_else(|_| (user_id.clone(), Metadata::default()));
        let limits_key = metadata.with_tenant(&plain_user);
        let tenant_limits = limits.for_tenant(&plain_user);
        Self {
            limits,
            user_id: plain_user.to_string(),
            limits_key,
            metadata,
            now_ms: now_ms(),
            skip_label_validation: false,
            skip_label_count_validation: false,
            max_global_exemplars_per_user: tenant_limits.max_global_exemplars_per_user,
            max_exemplars_per_series_per_request: tenant_limits
                .max_exemplars_per_series_per_request,
            native_histograms_ingestion_enabled: tenant_limits.native_histograms_ingestion_enabled,
            ingestion_rate: tenant_limits.ingestion_rate,
            ingestion_burst_size: tenant_limits.ingestion_burst_size,
            sample_metrics: None,
            exemplar_metrics: None,
            metadata_metrics: None,
            discarded_samples: None,
            incoming_samples_per_request: None,
            incoming_exemplars_per_request: None,
            dropped_native_histograms: None,
        }
    }

    pub fn with_registry(mut self, registry: &Registry) -> Result<Self, prometheus::Error> {
        self.sample_metrics = Some(new_sample_validation_metrics(registry)?);
        self.exemplar_metrics = Some(new_exemplar_validation_metrics(registry)?);
        self.metadata_metrics = Some(new_metadata_validation_metrics(registry)?);
        self.discarded_samples = Some(discarded_samples_counter(
            registry,
            REASON_PER_USER_ACTIVE_SERIES_LIMIT,
        )?);
        let dropped_native_histograms = CounterVec::new(
            Opts::new(
                "cortex_distributor_dropped_native_histograms_total",
                "The total number of native histograms that were silently dropped because native histograms ingestion is disabled.",
            ),
            &["user"],
        )?;
        registry.register(Box::new(dropped_native_histograms.clone()))?;
        self.dropped_native_histograms = Some(dropped_native_histograms);
        Ok(self)
    }

    pub fn wrap(&self, next: PushFunc) -> PushFunc {
        let this = self.clone();
        with_cleanup(next, move |next, req| this.validate(req, next))
    }

    fn validate(&self, req: &mut Request, next: PushFunc) -> Result<(), PushError> {
        let group = req.group.clone();
        let override_scheme = req.name_validation_scheme_override;
        let body = request_body_mut(req)?;
        let mut cfg = new_validation_config(&self.user_id, &self.limits_key, &self.limits);
        if let Some(scheme) = override_scheme {
            cfg.labels.name_validation_scheme = scheme;
        }

        let mut earliest = i64::MAX;
        for ts in &body.timeseries {
            for sample in &ts.samples {
                earliest = earliest.min(sample.timestamp_ms);
            }
            for histogram in &ts.histograms {
                earliest = earliest.min(histogram.timestamp);
            }
        }

        let min_exemplar_ts = if earliest == i64::MAX {
            0
        } else {
            let mut min = earliest - 5 * 60 * 1000;
            if cfg.samples.past_grace_period.as_millis() > 0 {
                min = min.max(
                    self.now_ms
                        - cfg.samples.past_grace_period.as_millis()
                        - cfg.samples.out_of_order_time_window.as_millis(),
                );
            }
            min
        };
        let max_exemplar_ts = self.now_ms + cfg.samples.creation_grace_period.as_millis();

        let mut result = ValidationResult::default();
        let mut rejected_samples_count = 0i64;
        let mut validated_samples = 0usize;
        let mut validated_exemplars = 0usize;
        let mut validated_metadata = 0usize;
        let mut total_samples = 0usize;
        let mut total_exemplars = 0usize;
        let mut remove_indexes = Vec::new();
        let mut summaries = LabelValueTooLongSummaries::default();
        let mut dropped_native_histograms = 0usize;

        for ts_idx in 0..body.timeseries.len() {
            let ts = &mut body.timeseries[ts_idx];
            total_samples += ts.samples.len();
            total_exemplars += ts.exemplars.len();
            if ts.labels.is_empty() {
                remove_indexes.push(ts_idx);
                continue;
            }
            let mut labels = label_adapters(&ts.labels);
            result.reset_counters();
            let valid = validate_series(
                &mut result,
                &self.user_id,
                self.now_ms,
                ts,
                &mut labels,
                &cfg,
                self.skip_label_validation,
                self.skip_label_count_validation,
                min_exemplar_ts,
                max_exemplar_ts,
                &mut summaries,
                self.max_global_exemplars_per_user,
                self.max_exemplars_per_series_per_request,
                self.sample_metrics.as_ref(),
                self.exemplar_metrics.as_ref(),
            );
            ts.labels = label_pairs(&labels);
            if let Some(metrics) = &self.sample_metrics {
                metrics.update(&result.discarded_samples_by_reason, &self.user_id, &group);
            }
            rejected_samples_count += result.rejected_samples;
            if !self.native_histograms_ingestion_enabled {
                dropped_native_histograms += ts.histograms.len();
            }
            if !valid {
                remove_indexes.push(ts_idx);
                continue;
            }
            validated_samples += ts.samples.len() + ts.histograms.len();
            validated_exemplars += ts.exemplars.len();
        }
        if let Some(hist) = &self.incoming_samples_per_request {
            hist.with_label_values(&[&self.user_id])
                .observe(total_samples as f64);
        }
        if let Some(hist) = &self.incoming_exemplars_per_request {
            hist.with_label_values(&[&self.user_id])
                .observe(total_exemplars as f64);
        }
        if dropped_native_histograms > 0 {
            if let Some(counter) = &self.dropped_native_histograms {
                counter
                    .with_label_values(&[&self.user_id])
                    .inc_by(dropped_native_histograms as f64);
            }
        }

        remove_indexes.sort_unstable();
        remove_indexes.dedup();
        for &idx in remove_indexes.iter().rev() {
            body.timeseries.remove(idx);
        }

        let mut first_metadata_err = None;
        let mut remove_metadata = Vec::new();
        if let Some(metrics) = &self.metadata_metrics {
            for (idx, metadata) in body.metadata.iter_mut().enumerate() {
                if let Some(err) =
                    clean_and_validate_metadata(metrics, &cfg.metadata, &self.user_id, metadata)
                {
                    if first_metadata_err.is_none() {
                        first_metadata_err = Some(err);
                    }
                    remove_metadata.push(idx);
                } else {
                    validated_metadata += 1;
                }
            }
        } else {
            validated_metadata = body.metadata.len();
        }
        for idx in remove_metadata.into_iter().rev() {
            body.metadata.remove(idx);
        }

        if validated_samples == 0 && validated_metadata == 0 {
            return first_validation_error(result.into_error(), first_metadata_err);
        }

        let total_n = validated_samples + validated_exemplars + validated_metadata;
        if !self.allow_n(total_n as i64) {
            if let Some(counter) = &self.discarded_samples {
                counter
                    .with_label_values(&[&self.user_id, &group])
                    .inc_by(validated_samples as f64);
            }
            if total_n as i64 > self.ingestion_burst_size {
                return Err(Box::new(
                    crate::errors::IngestionBurstSizeLimitedError::new(
                        self.ingestion_burst_size,
                        total_n as i64,
                    ),
                ));
            }
            return Err(Box::new(crate::errors::IngestionRateLimitedError::new(
                self.ingestion_rate,
                self.ingestion_burst_size,
            )));
        }

        match next(req) {
            Err(err) => {
                if rejected_samples_count > 0 {
                    if let Some(ing) = err.downcast_ref::<IngesterPushError>() {
                        if ing.is_soft() {
                            let mut combined = ing.clone();
                            combined.rejected_samples += rejected_samples_count;
                            return Err(Box::new(combined));
                        }
                    }
                    if let Some(active) = err.downcast_ref::<ActiveSeriesLimitedError>() {
                        if active.is_soft() {
                            let mut combined = *active;
                            combined.rejected_samples += rejected_samples_count;
                            return Err(Box::new(combined));
                        }
                    }
                }
                Err(err)
            }
            Ok(()) => {
                if result.error().is_some() && validated_samples > 0 {
                    return Err(Box::new(ValidationError::new_soft(
                        crate::errors::MessageError(
                            result.error().map(ToString::to_string).unwrap_or_default(),
                        ),
                        rejected_samples_count,
                    )));
                }
                if let Some(err) = result.into_error() {
                    return Err(Box::new(ValidationError::from_arc(Arc::from(err))));
                }
                if let Some(err) = first_metadata_err {
                    return Err(Box::new(ValidationError::from_arc(Arc::from(err))));
                }
                Ok(())
            }
        }
    }

    fn allow_n(&self, n: i64) -> bool {
        if self.ingestion_rate <= 0.0 {
            return true;
        }
        n <= self.ingestion_burst_size.max(self.ingestion_rate as i64)
    }
}

fn first_validation_error(
    series: Option<Box<dyn std::error::Error + Send + Sync>>,
    metadata: Option<Box<dyn std::error::Error + Send + Sync>>,
) -> Result<(), PushError> {
    if let Some(err) = series {
        return Err(Box::new(ValidationError::from_arc(Arc::from(err))));
    }
    if let Some(err) = metadata {
        return Err(Box::new(ValidationError::from_arc(Arc::from(err))));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn validate_series(
    result: &mut ValidationResult,
    user_id: &str,
    now_ms: i64,
    ts: &mut TimeSeries,
    labels: &mut [LabelAdapter],
    cfg: &crate::validate::ValidationConfig,
    skip_label_validation: bool,
    skip_label_count_validation: bool,
    min_exemplar_ts: i64,
    max_exemplar_ts: i64,
    summaries: &mut LabelValueTooLongSummaries,
    max_global_exemplars_per_user: i64,
    max_exemplars_per_series_per_request: i64,
    sample_metrics: Option<&SampleValidationMetrics>,
    exemplar_metrics: Option<&ExemplarValidationMetrics>,
) -> bool {
    let total = (ts.samples.len() + ts.histograms.len()) as i64;
    if !validate_labels(
        result,
        &cfg.labels,
        labels,
        skip_label_validation,
        skip_label_count_validation,
        Some(summaries),
        total,
    ) {
        ts.samples.clear();
        ts.histograms.clear();
        return false;
    }

    validate_samples_and_histograms(result, now_ms, ts, labels, cfg, sample_metrics);
    if result.rejected_samples > 0 && ts.samples.is_empty() && ts.histograms.is_empty() {
        return false;
    }
    if let Some(metrics) = exemplar_metrics {
        validate_exemplars(
            ts,
            user_id,
            min_exemplar_ts,
            max_exemplar_ts,
            max_global_exemplars_per_user,
            max_exemplars_per_series_per_request,
            labels,
            metrics,
        );
    }
    true
}

fn validate_samples_and_histograms(
    result: &mut ValidationResult,
    now_ms: i64,
    ts: &mut TimeSeries,
    labels: &[LabelAdapter],
    cfg: &crate::validate::ValidationConfig,
    _metrics: Option<&SampleValidationMetrics>,
) {
    if !ts.samples.is_empty() {
        let is_ascending = ts
            .samples
            .windows(2)
            .all(|pair| pair[1].timestamp_ms > pair[0].timestamp_ms);
        let mut seen = HashSet::new();
        let mut out = 0usize;
        for idx in 0..ts.samples.len() {
            let sample = ts.samples[idx];
            if !is_ascending && !seen.insert(sample.timestamp_ms) {
                result.increment(REASON_DUPLICATE_TIMESTAMP);
                continue;
            }
            if validate_sample(result, now_ms, &cfg.samples, labels, &sample) {
                ts.samples[out] = sample;
                out += 1;
            }
        }
        ts.samples.truncate(out);
    }

    if !ts.histograms.is_empty() {
        let is_ascending = ts
            .histograms
            .windows(2)
            .all(|pair| pair[1].timestamp > pair[0].timestamp);
        let mut seen = HashSet::new();
        let mut out = 0usize;
        for idx in 0..ts.histograms.len() {
            let mut histogram = ts.histograms[idx].clone();
            if !is_ascending && !seen.insert(histogram.timestamp) {
                result.increment(REASON_DUPLICATE_TIMESTAMP);
                continue;
            }
            let (_, valid) =
                validate_sample_histogram(result, now_ms, &cfg.samples, labels, &mut histogram);
            if valid {
                ts.histograms[out] = histogram;
                out += 1;
            }
        }
        ts.histograms.truncate(out);
    }
}

#[allow(clippy::too_many_arguments)]
fn validate_exemplars(
    ts: &mut TimeSeries,
    user_id: &str,
    min_ts: i64,
    max_ts: i64,
    max_global_exemplars_per_user: i64,
    max_exemplars_per_series_per_request: i64,
    labels: &[LabelAdapter],
    metrics: &ExemplarValidationMetrics,
) {
    if max_global_exemplars_per_user == 0 {
        ts.exemplars.clear();
        return;
    }
    if max_exemplars_per_series_per_request > 0
        && ts.exemplars.len() as i64 > max_exemplars_per_series_per_request
    {
        ts.exemplars
            .truncate(max_exemplars_per_series_per_request as usize);
    }
    let mut idx = 0usize;
    let mut previous_ts = i64::MIN;
    let mut in_order = true;
    while idx < ts.exemplars.len() {
        let exemplar = &ts.exemplars[idx];
        if validate_exemplar(metrics, user_id, labels, exemplar).is_some()
            || !validate_exemplar_timestamp(metrics, user_id, min_ts, max_ts, exemplar)
        {
            let last = ts.exemplars.len() - 1;
            ts.exemplars.swap(idx, last);
            ts.exemplars.pop();
            continue;
        }
        if in_order && previous_ts > exemplar.timestamp_ms {
            in_order = false;
        }
        previous_ts = exemplar.timestamp_ms;
        idx += 1;
    }
    if !in_order {
        ts.exemplars.sort_by_key(|e| e.timestamp_ms);
    }
}

fn label_adapters(labels: &[cortexpb::LabelPair]) -> Vec<LabelAdapter> {
    labels.iter().map(Into::into).collect()
}

fn label_pairs(labels: &[LabelAdapter]) -> Vec<cortexpb::LabelPair> {
    labels.iter().map(Into::into).collect()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or_default()
}

// ---------------------------------------------------------------------------
// Relabel and sort/filter middleware
// ---------------------------------------------------------------------------

/// Per-tenant configuration used by the relabel middleware.
pub trait RelabelLimits: Send + Sync {
    fn metric_relabel_configs(&self, tenant_id: &str) -> Vec<mimir_config::MetricRelabelConfig>;
    fn drop_labels(&self, tenant_id: &str) -> Vec<String>;
    fn name_validation_utf8(&self, tenant_id: &str) -> bool;
}

impl RelabelLimits for Overrides {
    fn metric_relabel_configs(&self, tenant_id: &str) -> Vec<mimir_config::MetricRelabelConfig> {
        self.for_tenant(tenant_id).metric_relabel_configs.clone()
    }

    fn drop_labels(&self, tenant_id: &str) -> Vec<String> {
        self.for_tenant(tenant_id).drop_labels.clone()
    }

    fn name_validation_utf8(&self, tenant_id: &str) -> bool {
        self.name_validation_scheme(tenant_id) == mimir_config::NameValidationScheme::Utf8
    }
}

type RelabelBuilder = std::collections::BTreeMap<Vec<u8>, Vec<u8>>;

fn relabel_set(builder: &mut RelabelBuilder, name: &[u8], value: Vec<u8>) {
    if value.is_empty() {
        builder.remove(name);
    } else {
        builder.insert(name.to_vec(), value);
    }
}

fn relabel_valid_label_name(name: &[u8], utf8: bool) -> bool {
    if utf8 {
        return !name.is_empty() && std::str::from_utf8(name).is_ok();
    }
    let Some((first, rest)) = name.split_first() else {
        return false;
    };
    (first.is_ascii_alphabetic() || *first == b'_')
        && rest.iter().all(|b| b.is_ascii_alphanumeric() || *b == b'_')
}

fn relabel_extract_name(template: &str) -> Option<(&str, &str)> {
    let (brace, body) = match template.strip_prefix("${") {
        Some(rest) => (true, rest),
        None => (false, &template[1..]),
    };
    let end = body
        .char_indices()
        .find(|(_, c)| !(c.is_alphanumeric() || *c == '_'))
        .map_or(body.len(), |(i, _)| i);
    if end == 0 {
        return None;
    }
    let name = &body[..end];
    let rest = &body[end..];
    if brace {
        Some((name, rest.strip_prefix('}')?))
    } else {
        Some((name, rest))
    }
}

/// Go regexp decodes every invalid UTF-8 byte as one U+FFFD rune of width 1. The text is
/// rewritten that way for matching, and match offsets map back to the original bytes.
struct GoText<'a> {
    src: &'a [u8],
    conv: std::borrow::Cow<'a, [u8]>,
    offsets: Option<Vec<usize>>,
}

impl<'a> GoText<'a> {
    fn new(src: &'a [u8]) -> Self {
        if std::str::from_utf8(src).is_ok() {
            return Self {
                src,
                conv: std::borrow::Cow::Borrowed(src),
                offsets: None,
            };
        }
        let mut conv = Vec::with_capacity(src.len() + 8);
        let mut offsets = Vec::with_capacity(src.len() + 8);
        let mut pos = 0usize;
        for chunk in src.utf8_chunks() {
            let valid = chunk.valid();
            offsets.extend(pos..pos + valid.len());
            conv.extend_from_slice(valid.as_bytes());
            pos += valid.len();
            for _ in chunk.invalid() {
                conv.extend_from_slice("\u{FFFD}".as_bytes());
                offsets.extend([pos, pos, pos]);
                pos += 1;
            }
        }
        offsets.push(src.len());
        Self {
            src,
            conv: std::borrow::Cow::Owned(conv),
            offsets: Some(offsets),
        }
    }

    fn slice(&self, start: usize, end: usize) -> &'a [u8] {
        match &self.offsets {
            Some(offsets) => &self.src[offsets[start]..offsets[end]],
            None => &self.src[start..end],
        }
    }

    fn is_match(&self, regex: &regex::bytes::Regex) -> bool {
        regex.is_match(&self.conv)
    }

    fn captures(&self, regex: &regex::bytes::Regex) -> Option<regex::bytes::Captures<'_>> {
        regex.captures(&self.conv)
    }

    fn valid_utf8(&self) -> &str {
        std::str::from_utf8(&self.conv).unwrap_or_default()
    }
}

/// Go regexp: \d \w \s \b are ASCII-only; Rust's default is Unicode.
fn go_regex_pattern(pattern: &str) -> String {
    let mut out = String::with_capacity(pattern.len() + 8);
    let mut chars = pattern.chars().peekable();
    let mut in_class = false;
    while let Some(c) = chars.next() {
        match c {
            '\\' => {
                let Some(next) = chars.next() else {
                    out.push('\\');
                    break;
                };
                let (inner, negated) = match next {
                    'd' => ("0-9", false),
                    'D' => ("0-9", true),
                    'w' => ("0-9A-Za-z_", false),
                    'W' => ("0-9A-Za-z_", true),
                    's' => ("\\t\\n\\f\\r ", false),
                    'S' => ("\\t\\n\\f\\r ", true),
                    'b' if !in_class => {
                        out.push_str("(?-u:\\b)");
                        continue;
                    }
                    'B' if !in_class => {
                        out.push_str("(?-u:\\B)");
                        continue;
                    }
                    other => {
                        out.push('\\');
                        out.push(other);
                        continue;
                    }
                };
                match (in_class, negated) {
                    (true, false) => out.push_str(inner),
                    (true, true) | (false, true) => {
                        out.push_str("[^");
                        out.push_str(inner);
                        out.push(']');
                    }
                    (false, false) => {
                        out.push('[');
                        out.push_str(inner);
                        out.push(']');
                    }
                }
            }
            '[' if in_class => {
                if chars.peek() == Some(&':') {
                    out.push('[');
                    for inner in chars.by_ref() {
                        out.push(inner);
                        if inner == ']' && out.ends_with(":]") {
                            break;
                        }
                    }
                } else {
                    out.push_str("\\[");
                }
            }
            '[' => {
                in_class = true;
                out.push('[');
                if chars.peek() == Some(&'^') {
                    out.push('^');
                    chars.next();
                }
                if chars.peek() == Some(&']') {
                    out.push_str("\\]");
                    chars.next();
                }
            }
            ']' if in_class => {
                in_class = false;
                out.push(']');
            }
            other => out.push(other),
        }
    }
    out
}

fn go_relabel_regex(pattern: &str) -> Option<regex::bytes::Regex> {
    regex::bytes::Regex::new(&format!("^(?s:{})$", go_regex_pattern(pattern))).ok()
}

fn go_simple_case(c: char, upper: bool) -> char {
    let mut mapped = if upper {
        c.to_uppercase().collect::<Vec<_>>()
    } else {
        c.to_lowercase().collect::<Vec<_>>()
    };
    if mapped.len() == 1 {
        return mapped.remove(0);
    }
    if upper {
        return match c {
            '\u{1F80}'..='\u{1F87}' | '\u{1F90}'..='\u{1F97}' | '\u{1FA0}'..='\u{1FA7}' => {
                char::from_u32(c as u32 + 8).unwrap_or(c)
            }
            '\u{1FB3}' => '\u{1FBC}',
            '\u{1FC3}' => '\u{1FCC}',
            '\u{1FF3}' => '\u{1FFC}',
            _ => c,
        };
    }
    if c == '\u{130}' {
        return 'i';
    }
    c
}

/// Go strings.ToLower / strings.ToUpper: per-rune simple mapping, invalid bytes become U+FFFD.
fn go_case_map(val: &[u8], upper: bool) -> Vec<u8> {
    let text = GoText::new(val);
    text.valid_utf8()
        .chars()
        .map(|c| go_simple_case(c, upper))
        .collect::<String>()
        .into_bytes()
}

fn relabel_expand(
    regex: &regex::bytes::Regex,
    caps: &regex::bytes::Captures<'_>,
    text: &GoText<'_>,
    template: &str,
    dst: &mut Vec<u8>,
) {
    let mut template = template;
    while let Some(i) = template.find('$') {
        dst.extend_from_slice(&template.as_bytes()[..i]);
        template = &template[i..];
        if template.as_bytes().get(1) == Some(&b'$') {
            dst.push(b'$');
            template = &template[2..];
            continue;
        }
        let Some((name, rest)) = relabel_extract_name(template) else {
            dst.push(b'$');
            template = &template[1..];
            continue;
        };
        template = rest;
        let numeric_group = name
            .bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| name.parse::<usize>().ok())
            .flatten()
            .filter(|n| *n < 100_000_000 && !(name.starts_with('0') && name.len() > 1));
        let matched = match numeric_group {
            Some(n) => caps.get(n),
            None => regex
                .capture_names()
                .position(|candidate| candidate == Some(name))
                .and_then(|n| caps.get(n)),
        };
        if let Some(m) = matched {
            dst.extend_from_slice(text.slice(m.start(), m.end()));
        }
    }
    dst.extend_from_slice(template.as_bytes());
}

pub fn apply_relabel_configs(
    labels: &[LabelPair],
    tenant_id: &str,
    configs: &[mimir_config::MetricRelabelConfig],
    utf8_names: bool,
) -> Option<Vec<LabelPair>> {
    use crate::distributor::META_LABEL_TENANT_ID;
    use md5::{Digest, Md5};

    let mut builder: RelabelBuilder = labels
        .iter()
        .map(|label| (label.name.to_vec(), label.value.to_vec()))
        .collect();
    builder.insert(
        META_LABEL_TENANT_ID.as_bytes().to_vec(),
        tenant_id.as_bytes().to_vec(),
    );

    for cfg in configs {
        let action = cfg.action.as_deref().unwrap_or("replace");
        let regex_text = cfg.regex.as_deref().unwrap_or("(.*)");
        let Some(regex) = go_relabel_regex(regex_text) else {
            continue;
        };
        let separator = cfg.separator.as_deref().unwrap_or(";").as_bytes();
        let replacement = cfg.replacement.as_deref().unwrap_or("$1");
        let target_label = cfg.target_label.as_deref().unwrap_or("");
        let mut val: Vec<u8> = Vec::new();
        for (i, name) in cfg.source_labels.iter().enumerate() {
            if i > 0 {
                val.extend_from_slice(separator);
            }
            if let Some(v) = builder.get(name.as_bytes()) {
                val.extend_from_slice(v);
            }
        }

        match action {
            "drop" => {
                if GoText::new(&val).is_match(&regex) {
                    return None;
                }
            }
            "keep" => {
                if !GoText::new(&val).is_match(&regex) {
                    return None;
                }
            }
            "dropequal" => {
                if builder
                    .get(target_label.as_bytes())
                    .map_or(&[][..], Vec::as_slice)
                    == val
                {
                    return None;
                }
            }
            "keepequal" => {
                if builder
                    .get(target_label.as_bytes())
                    .map_or(&[][..], Vec::as_slice)
                    != val
                {
                    return None;
                }
            }
            "replace" => {
                let default_regex = cfg.regex.as_deref().is_none_or(|r| r == "(.*)");
                if val.is_empty()
                    && default_regex
                    && !target_label.contains('$')
                    && !replacement.contains('$')
                    && relabel_valid_label_name(target_label.as_bytes(), utf8_names)
                {
                    relabel_set(
                        &mut builder,
                        target_label.as_bytes(),
                        replacement.as_bytes().to_vec(),
                    );
                    continue;
                }
                let text = GoText::new(&val);
                let Some(caps) = text.captures(&regex) else {
                    continue;
                };
                let mut target = Vec::new();
                relabel_expand(&regex, &caps, &text, target_label, &mut target);
                if !relabel_valid_label_name(&target, utf8_names) {
                    continue;
                }
                let mut res = Vec::new();
                relabel_expand(&regex, &caps, &text, replacement, &mut res);
                relabel_set(&mut builder, &target, res);
            }
            "lowercase" => {
                relabel_set(
                    &mut builder,
                    target_label.as_bytes(),
                    go_case_map(&val, false),
                );
            }
            "uppercase" => {
                relabel_set(
                    &mut builder,
                    target_label.as_bytes(),
                    go_case_map(&val, true),
                );
            }
            "hashmod" => {
                if cfg.modulus == 0 {
                    continue;
                }
                let hash = Md5::digest(&val);
                let mut tail = [0u8; 8];
                tail.copy_from_slice(&hash[8..16]);
                let modulo = u64::from_be_bytes(tail) % cfg.modulus;
                relabel_set(
                    &mut builder,
                    target_label.as_bytes(),
                    modulo.to_string().into_bytes(),
                );
            }
            "labelmap" => {
                let mut updates: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
                for (name, value) in &builder {
                    let text = GoText::new(name);
                    if !text.is_match(&regex) {
                        continue;
                    }
                    let mut out = Vec::new();
                    let mut last = 0;
                    for caps in regex.captures_iter(&text.conv) {
                        let Some(whole) = caps.get(0) else { continue };
                        out.extend_from_slice(text.slice(last, whole.start()));
                        relabel_expand(&regex, &caps, &text, replacement, &mut out);
                        last = whole.end();
                    }
                    out.extend_from_slice(text.slice(last, text.conv.len()));
                    updates.push((out, value.clone()));
                }
                for (name, value) in updates {
                    relabel_set(&mut builder, &name, value);
                }
            }
            "labeldrop" => {
                builder.retain(|name, _| !GoText::new(name).is_match(&regex));
            }
            "labelkeep" => {
                builder.retain(|name, _| GoText::new(name).is_match(&regex));
            }
            _ => {}
        }
    }
    builder.remove(META_LABEL_TENANT_ID.as_bytes());
    Some(
        builder
            .into_iter()
            .map(|(name, value)| LabelPair {
                name: name.into(),
                value: value.into(),
            })
            .collect(),
    )
}

/// Drops configured labels and applies metric relabel configs to every series.
pub fn pre_push_relabel_middleware(
    limits: Arc<dyn RelabelLimits>,
    tenant_id: Option<String>,
) -> PushWrapper {
    Arc::new(move |next| {
        let limits = Arc::clone(&limits);
        let tenant_id = tenant_id.clone();
        with_cleanup(next, move |next, req| {
            let Some(user_id) = tenant_id.as_deref() else {
                return Err(
                    Box::new(crate::errors::MessageError("no org id".to_string())) as PushError,
                );
            };
            let drop_labels = limits.drop_labels(user_id);
            let relabel_configs = limits.metric_relabel_configs(user_id);
            if drop_labels.is_empty() && relabel_configs.is_empty() {
                return next(req);
            }
            let body = request_body_mut(req)?;
            relabel_write_request_in_place(
                body,
                user_id,
                &drop_labels,
                &relabel_configs,
                limits.name_validation_utf8(user_id),
            );
            next(req)
        })
    })
}

/// In-place body of [`pre_push_relabel_middleware`].
pub fn relabel_write_request_in_place(
    body: &mut WriteRequest,
    user_id: &str,
    drop_labels: &[String],
    relabel_configs: &[mimir_config::MetricRelabelConfig],
    utf8_names: bool,
) {
    relabel_write_request_in_place_with_raw(
        body,
        &mut Vec::new(),
        user_id,
        drop_labels,
        relabel_configs,
        utf8_names,
    );
}

pub fn relabel_write_request_in_place_with_raw(
    body: &mut WriteRequest,
    raw_timeseries: &mut Vec<Option<bytes::Bytes>>,
    user_id: &str,
    drop_labels: &[String],
    relabel_configs: &[mimir_config::MetricRelabelConfig],
    utf8_names: bool,
) {
    if drop_labels.is_empty() && relabel_configs.is_empty() {
        return;
    }
    let track_raw = raw_timeseries.len() == body.timeseries.len();
    let mut remove = Vec::new();
    for (idx, ts) in body.timeseries.iter_mut().enumerate() {
        if !relabel_configs.is_empty() {
            let Some(mut relabeled) =
                apply_relabel_configs(&ts.labels, user_id, relabel_configs, utf8_names)
            else {
                remove.push(idx);
                continue;
            };
            ts.labels = std::mem::take(&mut relabeled);
            // Go distributor.go:1272 calls ts.SetLabels -> clearUnmarshalData().
            if track_raw {
                raw_timeseries[idx] = None;
            }
        }
        for label in drop_labels {
            let before = ts.labels.len();
            ts.labels
                .retain(|candidate| candidate.name_str().ok() != Some(label.as_str()));
            if track_raw && ts.labels.len() != before {
                raw_timeseries[idx] = None;
            }
        }
        if ts.labels.is_empty() {
            remove.push(idx);
        }
    }
    for idx in remove.into_iter().rev() {
        body.timeseries.remove(idx);
        if track_raw {
            raw_timeseries.remove(idx);
        }
    }
}

/// Sorts label names and removes empty label values from every series, then
/// drops series left without labels.
pub fn pre_push_sort_and_filter_middleware() -> PushWrapper {
    Arc::new(move |next| {
        with_cleanup(next, move |next, req| {
            let body = request_body_mut(req)?;
            sort_and_filter_write_request(body);
            next(req)
        })
    })
}

/// In-place body of [`pre_push_sort_and_filter_middleware`]; only touches series that need it.
pub fn sort_and_filter_write_request(body: &mut WriteRequest) {
    sort_and_filter_write_request_with_raw(body, &mut Vec::new());
}

pub fn sort_and_filter_write_request_with_raw(
    body: &mut WriteRequest,
    raw_timeseries: &mut Vec<Option<bytes::Bytes>>,
) {
    let track_raw = raw_timeseries.len() == body.timeseries.len();
    let mut any_empty_series = false;
    for (idx, ts) in body.timeseries.iter_mut().enumerate() {
        if ts.labels.iter().any(|label| label.value.is_empty()) {
            ts.labels.retain(|label| !label.value.is_empty());
            if track_raw {
                raw_timeseries[idx] = None;
            }
        }
        if !ts.labels.is_sorted_by(|a, b| a.name <= b.name) {
            ts.labels.sort_by(|a, b| a.name.cmp(&b.name));
            if track_raw {
                raw_timeseries[idx] = None;
            }
        }
        any_empty_series |= ts.labels.is_empty();
    }
    if any_empty_series {
        if track_raw {
            let mut kept_ts = Vec::with_capacity(body.timeseries.len());
            let mut kept_raw = Vec::with_capacity(raw_timeseries.len());
            for (ts, raw) in body.timeseries.drain(..).zip(raw_timeseries.drain(..)) {
                if !ts.labels.is_empty() {
                    kept_ts.push(ts);
                    kept_raw.push(raw);
                }
            }
            body.timeseries = kept_ts;
            *raw_timeseries = kept_raw;
        } else {
            body.timeseries.retain(|ts| !ts.labels.is_empty());
        }
    }
}

// ---------------------------------------------------------------------------
// Compartment write fan-out
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq)]
pub struct CompartmentWrite {
    pub compartment_id: usize,
    pub topic: String,
    pub timeseries: Vec<TimeSeries>,
    pub metadata: Vec<MetricMetadata>,
}

pub trait CompartmentWriteSink: Send + Sync {
    fn write(&self, compartment: usize, topic: &str, req: &WriteRequest) -> Result<(), PushError>;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompartmentWriteCancelled;

impl std::fmt::Display for CompartmentWriteCancelled {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("compartment write cancelled")
    }
}

impl std::error::Error for CompartmentWriteCancelled {}

pub trait CancellableCompartmentWriteSink: Send + Sync {
    fn write_cancellable(
        &self,
        compartment: usize,
        topic: &str,
        req: &WriteRequest,
        cancelled: Arc<AtomicBool>,
    ) -> Result<(), PushError>;
}

pub fn compartment_write_requests(
    router: &TopicRouter,
    user_id: &str,
    req: &WriteRequest,
) -> Vec<CompartmentWrite> {
    let (tokens, initial_metadata_index) =
        get_compartment_tokens_for_write_request(router, user_id, req);
    tokens
        .into_iter()
        .map(|ct| {
            let sub = req.for_indexes(&ct.indexes, initial_metadata_index);
            CompartmentWrite {
                compartment_id: ct.compartment_id,
                topic: ct.topic,
                timeseries: sub.timeseries,
                metadata: sub.metadata,
            }
        })
        .collect()
}

/// Writes each compartment independently. Soft errors are collected; a hard
/// error cancels the other in-flight writes through the shared flag.
pub fn write_compartments(
    writes: &[CompartmentWrite],
    sink: &dyn CompartmentWriteSink,
    cleanup: Option<&dyn Fn()>,
) -> Result<(), PushError> {
    let _cleanup = cleanup.map(CleanupGuard);
    let mut soft_errors = Vec::new();
    for write in writes {
        let req = WriteRequest {
            timeseries: write.timeseries.clone(),
            metadata: write.metadata.clone(),
            ..Default::default()
        };
        match sink.write(write.compartment_id, &write.topic, &req) {
            Ok(()) => {}
            Err(err) if is_ingestion_client_error(err.as_ref()) => soft_errors.push(err),
            Err(err) => return Err(err),
        }
    }
    match soft_errors.len() {
        0 => Ok(()),
        _ => Err(join_errors(soft_errors)),
    }
}

/// Concurrent variant used to verify hard-error cancellation. A hard error
/// sets the cancellation flag, then all workers are joined.
pub fn write_compartments_cancellable(
    writes: &[CompartmentWrite],
    sink: &dyn CancellableCompartmentWriteSink,
    cleanup: Option<&dyn Fn()>,
) -> Result<(), PushError> {
    let _cleanup = cleanup.map(CleanupGuard);
    let cancelled = Arc::new(AtomicBool::new(false));
    let mut soft_errors = Vec::new();
    let mut hard_error = None;
    std::thread::scope(|scope| {
        let mut handles = Vec::new();
        for write in writes {
            let cancelled = Arc::clone(&cancelled);
            let req = WriteRequest {
                timeseries: write.timeseries.clone(),
                metadata: write.metadata.clone(),
                ..Default::default()
            };
            handles.push(scope.spawn(move || {
                (
                    write.compartment_id,
                    sink.write_cancellable(write.compartment_id, &write.topic, &req, cancelled),
                )
            }));
        }
        for handle in handles {
            match handle.join() {
                Ok((_, Ok(()))) => {}
                Ok((_, Err(err))) if is_ingestion_client_error(err.as_ref()) => {
                    soft_errors.push(err);
                }
                Ok((_, Err(err))) => {
                    cancelled.store(true, Ordering::SeqCst);
                    if hard_error.is_none() {
                        hard_error = Some(err);
                    }
                }
                Err(_) => {
                    cancelled.store(true, Ordering::SeqCst);
                    if hard_error.is_none() {
                        hard_error = Some(Box::new(crate::errors::MessageError(
                            "compartment writer panicked".to_string(),
                        )));
                    }
                }
            }
        }
    });
    if let Some(err) = hard_error {
        return Err(err);
    }
    match soft_errors.len() {
        0 => Ok(()),
        _ => Err(join_errors(soft_errors)),
    }
}

struct CleanupGuard<'a>(&'a dyn Fn());
impl Drop for CleanupGuard<'_> {
    fn drop(&mut self) {
        (self.0)();
    }
}

fn join_errors(mut errors: Vec<PushError>) -> PushError {
    if errors.len() == 1 {
        return errors
            .pop()
            .unwrap_or_else(|| Box::new(crate::errors::MessageError("unknown error".to_string())));
    }
    let text = errors
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join("; ");
    Box::new(crate::errors::MessageError(text))
}

pub fn partition_push_error(message: impl Into<String>, cause: ErrorCause) -> PushError {
    Box::new(PartitionPushError::new(
        crate::errors::MessageError(message.into()),
        cause,
    ))
}

pub fn hard_partition_error(message: impl Into<String>) -> PushError {
    partition_push_error(message, ErrorCause::Unknown)
}

/// Extracts the read-compartment tenant ID helper used by tests.
pub fn tenant_id_with_compartment(tenant_id: &str, compartment: usize) -> String {
    mimir_common::compartments::tenant_id_with_read_compartment(tenant_id, compartment)
}
