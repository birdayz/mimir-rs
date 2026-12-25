//! Query and write seams for rule evaluation.
//!
//! Ported from github.com/grafana/mimir/pkg/ruler/compat.go. The traits keep
//! the ruler independent from the querier crate, which is wired by mimir-cmd.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use mimir_proto::compat::{
    from_float_histogram_to_histogram_proto, from_histogram_to_histogram_proto, PromFloatHistogram,
    PromHistogram, PromSpan,
};
use mimir_proto::cortexpb::{LabelPair, Sample, TimeSeries, WriteRequest};
use mimir_tsdb::chunkenc::{FloatHistogram, Histogram, HistogramSpan};
use mimir_tsdb::labels::Labels;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct QueryResult {
    pub samples: Vec<RuleSample>,
    pub warnings: Vec<String>,
    pub stats: RuleQueryStats,
}

#[derive(Clone, Debug, PartialEq)]
pub struct RuleSample {
    pub labels: Labels,
    pub value: f64,
    pub histogram: Option<FloatHistogram>,
    pub int_histogram: Option<Histogram>,
    pub timestamp_ms: i64,
}

impl RuleSample {
    pub fn float(labels: Labels, value: f64, timestamp_ms: i64) -> Self {
        Self {
            labels,
            value,
            histogram: None,
            int_histogram: None,
            timestamp_ms,
        }
    }

    pub fn float_histogram(labels: Labels, histogram: FloatHistogram, timestamp_ms: i64) -> Self {
        Self {
            labels,
            value: 0.0,
            histogram: Some(histogram),
            int_histogram: None,
            timestamp_ms,
        }
    }

    pub fn int_histogram(labels: Labels, histogram: Histogram, timestamp_ms: i64) -> Self {
        Self {
            labels,
            value: 0.0,
            histogram: None,
            int_histogram: Some(histogram),
            timestamp_ms,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleQueryStats {
    pub wall_time_ns: u64,
    pub fetched_series: u64,
    pub fetched_chunk_bytes: u64,
    pub fetched_chunks: u64,
    pub sharded_queries: u64,
    pub result_series: u64,
}

/// A raw series returned by a range selector, used to restore alert state.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct RuleSeries {
    pub labels: Labels,
    pub samples: Vec<(i64, f64)>,
}

pub const FAILURE_REASON_SERVER_ERROR: &str = "server_error";
pub const FAILURE_REASON_CLIENT_ERROR: &str = "client_error";

/// `cortex_ruler_{queries,write_requests}{,_failed}_total` (DefaultTenantManagerFactory).
#[derive(Clone)]
pub struct RuleEvalMetrics {
    pub total_writes: prometheus::CounterVec,
    pub failed_writes: prometheus::CounterVec,
    pub total_queries: prometheus::CounterVec,
    pub failed_queries: prometheus::CounterVec,
}

impl RuleEvalMetrics {
    pub fn new(registry: Option<&prometheus::Registry>) -> Self {
        let vec = |name: &str, help: &str, labels: &[&str]| {
            let v = prometheus::CounterVec::new(prometheus::Opts::new(name, help), labels)
                .unwrap_or_else(|_| std::process::abort());
            if let Some(registry) = registry {
                let _ = registry.register(Box::new(v.clone()));
            }
            v
        };
        Self {
            total_writes: vec(
                "cortex_ruler_write_requests_total",
                "Number of write requests to ingesters.",
                &["user"],
            ),
            failed_writes: vec(
                "cortex_ruler_write_requests_failed_total",
                "Number of failed write requests to ingesters.",
                &["user", "reason"],
            ),
            total_queries: vec(
                "cortex_ruler_queries_total",
                "Number of queries executed by ruler.",
                &["user"],
            ),
            failed_queries: vec(
                "cortex_ruler_queries_failed_total",
                "Number of failed queries by ruler.",
                &["user", "reason"],
            ),
        }
    }
}

#[async_trait]
pub trait RuleQueryable: Send + Sync {
    async fn instant_query(&self, query: &str, timestamp_ms: i64) -> Result<QueryResult, String>;

    /// MetricsQueryFunc: the `reason` a failed query is counted under, or None when the error
    /// is not a ruler failure (e.g. canceled queries or user errors on the local querier).
    fn failed_query_reason(&self, _err: &str) -> Option<&'static str> {
        Some(FAILURE_REASON_SERVER_ERROR)
    }

    /// Evaluates a range-selector expression at `timestamp_ms` and returns the
    /// raw matrix. Used by RestoreForState to read `ALERTS_FOR_STATE`.
    async fn select_series(
        &self,
        _query: &str,
        _timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        Err("this queryable does not support selecting series".into())
    }

    /// Tenant-scoped `select_series` used by `TenantRuleQueryable` so
    /// `ALERTS_FOR_STATE` restoration always carries tenant identity.
    async fn select_series_for_tenant(
        &self,
        _tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        self.select_series(query, timestamp_ms).await
    }

    async fn instant_query_for_tenant(
        &self,
        _tenant: &str,
        _source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<QueryResult, String> {
        self.instant_query(query, timestamp_ms).await
    }

    async fn instant_query_with_context(
        &self,
        _ctx: &crate::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<QueryResult, String> {
        self.instant_query(query, timestamp_ms).await
    }

    async fn instant_query_for_tenant_with_context(
        &self,
        _ctx: &crate::query_utils::QueryContext,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<QueryResult, String> {
        self.instant_query_for_tenant(tenant, source_tenants, query, timestamp_ms)
            .await
    }

    async fn select_series_with_context(
        &self,
        _ctx: &crate::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        self.select_series(query, timestamp_ms).await
    }

    async fn select_series_for_tenant_with_context(
        &self,
        _ctx: &crate::query_utils::QueryContext,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        self.select_series_for_tenant(tenant, query, timestamp_ms)
            .await
    }
}

/// Binds a shared queryable to one tenant (and its federated source
/// tenants), as Mimir's per-tenant ManagerFactory does.
pub struct TenantRuleQueryable {
    pub inner: Arc<dyn RuleQueryable>,
    pub tenant: String,
    pub source_tenants: Vec<String>,
    pub metrics: Option<RuleEvalMetrics>,
}

#[async_trait]
impl RuleQueryable for TenantRuleQueryable {
    fn failed_query_reason(&self, err: &str) -> Option<&'static str> {
        self.inner.failed_query_reason(err)
    }

    async fn instant_query(&self, query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        if let Some(metrics) = &self.metrics {
            metrics
                .total_queries
                .with_label_values(&[&self.tenant])
                .inc();
        }
        let result = self
            .inner
            .instant_query_for_tenant(&self.tenant, &self.source_tenants, query, timestamp_ms)
            .await;
        if let (Err(err), Some(metrics)) = (&result, &self.metrics) {
            if let Some(reason) = self.inner.failed_query_reason(err) {
                metrics
                    .failed_queries
                    .with_label_values(&[&self.tenant, reason])
                    .inc();
            }
        }
        result
    }

    async fn select_series(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        self.inner
            .select_series_for_tenant(&self.tenant, query, timestamp_ms)
            .await
    }

    async fn instant_query_with_context(
        &self,
        ctx: &crate::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<QueryResult, String> {
        if let Some(metrics) = &self.metrics {
            metrics
                .total_queries
                .with_label_values(&[&self.tenant])
                .inc();
        }
        let result = self
            .inner
            .instant_query_for_tenant_with_context(
                ctx,
                &self.tenant,
                &self.source_tenants,
                query,
                timestamp_ms,
            )
            .await;
        if let (Err(err), Some(metrics)) = (&result, &self.metrics) {
            if let Some(reason) = self.inner.failed_query_reason(err) {
                metrics
                    .failed_queries
                    .with_label_values(&[&self.tenant, reason])
                    .inc();
            }
        }
        result
    }

    async fn select_series_with_context(
        &self,
        ctx: &crate::query_utils::QueryContext,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        self.inner
            .select_series_for_tenant_with_context(ctx, &self.tenant, query, timestamp_ms)
            .await
    }

    async fn select_series_for_tenant_with_context(
        &self,
        ctx: &crate::query_utils::QueryContext,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        let effective_tenant = if tenant.is_empty() {
            self.tenant.as_str()
        } else {
            tenant
        };
        self.inner
            .select_series_for_tenant_with_context(ctx, effective_tenant, query, timestamp_ms)
            .await
    }

    async fn select_series_for_tenant(
        &self,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        let effective_tenant = if tenant.is_empty() {
            self.tenant.as_str()
        } else {
            tenant
        };
        self.inner
            .select_series_for_tenant(effective_tenant, query, timestamp_ms)
            .await
    }
}

/// Binds a shared pusher to one tenant.
pub struct TenantRulePusher {
    pub inner: Arc<dyn RulePusher>,
    pub tenant: String,
    pub metrics: Option<RuleEvalMetrics>,
}

#[async_trait]
impl RulePusher for TenantRulePusher {
    async fn push(&self, write: RuleWrite) -> Result<RuleWriteResponse, String> {
        self.push_for_tenant(&self.tenant, write).await
    }

    async fn push_classified(&self, write: RuleWrite) -> Result<RuleWriteResponse, (String, bool)> {
        self.push_for_tenant_classified(&self.tenant, write).await
    }

    async fn push_for_tenant(
        &self,
        tenant: &str,
        write: RuleWrite,
    ) -> Result<RuleWriteResponse, String> {
        self.push_for_tenant_classified(tenant, write)
            .await
            .map_err(|(err, _)| err)
    }

    async fn push_for_tenant_classified(
        &self,
        tenant: &str,
        write: RuleWrite,
    ) -> Result<RuleWriteResponse, (String, bool)> {
        let effective_tenant = if tenant.is_empty() {
            self.tenant.as_str()
        } else {
            tenant
        };
        let Some(metrics) = &self.metrics else {
            return self
                .inner
                .push_for_tenant_classified(effective_tenant, write)
                .await;
        };
        metrics
            .total_writes
            .with_label_values(&[effective_tenant])
            .inc();
        let result = self
            .inner
            .push_for_tenant_classified(effective_tenant, write)
            .await;
        if let Err((_, client_error)) = &result {
            let reason = if *client_error {
                FAILURE_REASON_CLIENT_ERROR
            } else {
                FAILURE_REASON_SERVER_ERROR
            };
            metrics
                .failed_writes
                .with_label_values(&[effective_tenant, reason])
                .inc();
        }
        result
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct RuleWrite {
    pub samples: Vec<RuleSample>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RuleWriteResponse {
    pub accepted_samples: u64,
}

#[async_trait]
pub trait RulePusher: Send + Sync {
    async fn push(&self, write: RuleWrite) -> Result<RuleWriteResponse, String>;

    async fn push_for_tenant(
        &self,
        tenant: &str,
        write: RuleWrite,
    ) -> Result<RuleWriteResponse, String>;

    /// Like push, reporting whether a failure is a tenant (client) rejection.
    async fn push_classified(&self, write: RuleWrite) -> Result<RuleWriteResponse, (String, bool)> {
        self.push(write).await.map_err(|err| (err, false))
    }

    /// Like push_for_tenant; a failure also reports whether it is a tenant (client) rejection
    /// (isRulerClientPushError).
    async fn push_for_tenant_classified(
        &self,
        tenant: &str,
        write: RuleWrite,
    ) -> Result<RuleWriteResponse, (String, bool)> {
        self.push_for_tenant(tenant, write)
            .await
            .map_err(|err| (err, false))
    }
}

#[async_trait]
pub trait RuleQueryStatsRecorder: Send + Sync {
    async fn record(&self, user: &str, query: &str, stats: &RuleQueryStats, error: Option<&str>);
}

#[derive(Default)]
pub struct NoopRuleQueryStats;

#[async_trait]
impl RuleQueryStatsRecorder for NoopRuleQueryStats {
    async fn record(
        &self,
        _user: &str,
        _query: &str,
        _stats: &RuleQueryStats,
        _error: Option<&str>,
    ) {
    }
}

#[async_trait]
impl<F, Fut> RuleQueryable for F
where
    F: Fn(&str, i64) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<QueryResult, String>> + Send,
{
    async fn instant_query(&self, query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        self(query, timestamp_ms).await
    }
}

fn check_single_tenant_scope(
    bound_tenant: Option<&str>,
    requested_tenant: &str,
    source_tenants: &[String],
) -> Result<(), String> {
    if requested_tenant.is_empty() && source_tenants.is_empty() {
        return Ok(());
    }
    let Some(bound) = bound_tenant else {
        return Err(format!(
            "tenant-scoped query for {requested_tenant:?} is not supported on an unbound single-tenant queryable"
        ));
    };
    if !requested_tenant.is_empty() && requested_tenant != bound {
        return Err(format!(
            "cross-tenant query denied: queryable is bound to tenant {bound:?}, requested {requested_tenant:?}"
        ));
    }
    if let Some(other) = source_tenants.iter().find(|t| t.as_str() != bound) {
        return Err(format!(
            "cross-tenant federated query denied: queryable is bound to tenant {bound:?}, requested source tenant {other:?}"
        ));
    }
    Ok(())
}

pub struct ClassicRuleQueryable {
    engine: Arc<mimir_promql::engine::Engine>,
    storage: Arc<dyn mimir_promql::engine::Queryable>,
    query_opts: mimir_promql::engine::QueryOpts,
    tenant: Option<String>,
}

impl ClassicRuleQueryable {
    pub fn new(
        engine: Arc<mimir_promql::engine::Engine>,
        storage: Arc<dyn mimir_promql::engine::Queryable>,
    ) -> Self {
        Self {
            engine,
            storage,
            query_opts: mimir_promql::engine::QueryOpts::default(),
            tenant: None,
        }
    }

    pub fn with_options(
        engine: Arc<mimir_promql::engine::Engine>,
        storage: Arc<dyn mimir_promql::engine::Queryable>,
        query_opts: mimir_promql::engine::QueryOpts,
    ) -> Self {
        Self {
            engine,
            storage,
            query_opts,
            tenant: None,
        }
    }

    pub fn with_tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    pub fn tenant(&self) -> Option<&str> {
        self.tenant.as_deref()
    }
}

#[async_trait]
impl RuleQueryable for ClassicRuleQueryable {
    async fn instant_query(&self, query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        let start = std::time::Instant::now();
        let q = self
            .engine
            .new_instant_query(
                Arc::clone(&self.storage),
                Some(self.query_opts.clone()),
                query,
                timestamp_ms,
            )
            .map_err(|e| e.to_string())?;
        let result = mimir_proto::client::streaming::with_unlimited_memory_tracker(async {
            catch_panic(|| q.exec())
        })
        .await?;
        if let Some(error) = result.error {
            return Err(error.to_string());
        }
        let samples = match result.value {
            Some(mimir_promql::engine::Value::Vector(v)) => v
                .into_iter()
                .map(|s| RuleSample {
                    labels: s.metric,
                    value: s.f,
                    histogram: s.h,
                    int_histogram: None,
                    timestamp_ms: s.t,
                })
                .collect(),
            Some(mimir_promql::engine::Value::Scalar(s)) => {
                vec![RuleSample::float(Labels::empty(), s.v, s.t)]
            }
            Some(_) => return Err("rule result is not a vector or scalar".into()),
            None => Vec::new(),
        };
        let engine_stats = q.stats();
        let stats = RuleQueryStats {
            wall_time_ns: start.elapsed().as_nanos() as u64,
            fetched_series: engine_stats.total_samples.max(0) as u64,
            fetched_chunk_bytes: 0,
            fetched_chunks: 0,
            sharded_queries: 0,
            result_series: samples.len() as u64,
        };
        Ok(QueryResult {
            samples,
            warnings: Vec::new(),
            stats,
        })
    }

    async fn select_series(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        let q = self
            .engine
            .new_instant_query(
                Arc::clone(&self.storage),
                Some(self.query_opts.clone()),
                query,
                timestamp_ms,
            )
            .map_err(|e| e.to_string())?;
        let result = mimir_proto::client::streaming::with_unlimited_memory_tracker(async {
            catch_panic(|| q.exec())
        })
        .await?;
        if let Some(error) = result.error {
            return Err(error.to_string());
        }
        match result.value {
            Some(mimir_promql::engine::Value::Matrix(m)) => Ok(m
                .into_iter()
                .map(|s| RuleSeries {
                    labels: s.metric,
                    samples: s.floats.iter().map(|p| (p.t, p.f)).collect(),
                })
                .collect()),
            None => Ok(Vec::new()),
            Some(_) => Err("expected a matrix result".into()),
        }
    }

    async fn select_series_for_tenant(
        &self,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        check_single_tenant_scope(self.tenant.as_deref(), tenant, &[])?;
        self.select_series(query, timestamp_ms).await
    }

    async fn instant_query_for_tenant(
        &self,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<QueryResult, String> {
        check_single_tenant_scope(self.tenant.as_deref(), tenant, source_tenants)?;
        self.instant_query(query, timestamp_ms).await
    }
}

/// Go's handleEvaluationPanic (pkg/streamingpromql/evaluator.go) lets a panic end the process. Here
/// it would only end the task of the rule group, which would then start over from the state before
/// this evaluation, so that no alert after or before the rule could ever fire. Fail the rule instead.
fn catch_panic<T>(exec: impl FnOnce() -> T) -> Result<T, String> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(exec)).map_err(|panic| {
        let message = panic
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| panic.downcast_ref::<&str>().copied())
            .unwrap_or("unknown panic");
        format!("panic during query evaluation: {message}")
    })
}

pub struct StreamingRuleQueryable {
    engine: Arc<mimir_streamingpromql::Engine>,
    storage: Arc<dyn mimir_streamingpromql::operators::selectors::Storage>,
    tenant: Option<String>,
}

impl StreamingRuleQueryable {
    pub fn new(
        engine: Arc<mimir_streamingpromql::Engine>,
        storage: Arc<dyn mimir_streamingpromql::operators::selectors::Storage>,
    ) -> Self {
        Self {
            engine,
            storage,
            tenant: None,
        }
    }

    pub fn with_tenant(mut self, tenant: impl Into<String>) -> Self {
        self.tenant = Some(tenant.into());
        self
    }

    pub fn tenant(&self) -> Option<&str> {
        self.tenant.as_deref()
    }
}

#[async_trait]
impl RuleQueryable for StreamingRuleQueryable {
    async fn instant_query(&self, query: &str, timestamp_ms: i64) -> Result<QueryResult, String> {
        let start = std::time::Instant::now();
        let mut q = self
            .engine
            .new_instant_query(Arc::clone(&self.storage), query, timestamp_ms)
            .map_err(|e| e.to_string())?;
        let result = mimir_proto::client::streaming::with_unlimited_memory_tracker(async {
            catch_panic(|| q.exec())
        })
        .await?;
        if let Some(error) = result.error {
            return Err(error);
        }
        let samples = match result.value {
            mimir_streamingpromql::Value::Vector(v) => v
                .into_iter()
                .map(|s| RuleSample {
                    labels: s.metric,
                    value: s.f,
                    histogram: s.h.map(|h| (*h).clone()),
                    int_histogram: None,
                    timestamp_ms: s.t,
                })
                .collect(),
            mimir_streamingpromql::Value::Scalar(s) => {
                vec![RuleSample::float(Labels::empty(), s.v, s.t)]
            }
            _ => return Err("rule result is not a vector or scalar".into()),
        };
        q.close();
        let stats = RuleQueryStats {
            wall_time_ns: start.elapsed().as_nanos() as u64,
            fetched_series: result.stats.samples.total_samples.max(0) as u64,
            fetched_chunk_bytes: 0,
            fetched_chunks: 0,
            sharded_queries: 0,
            result_series: samples.len() as u64,
        };
        Ok(QueryResult {
            samples,
            warnings: result.warnings,
            stats,
        })
    }

    async fn select_series(
        &self,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        let mut q = self
            .engine
            .new_instant_query(Arc::clone(&self.storage), query, timestamp_ms)
            .map_err(|e| e.to_string())?;
        let result = mimir_proto::client::streaming::with_unlimited_memory_tracker(async {
            catch_panic(|| q.exec())
        })
        .await?;
        q.close();
        if let Some(error) = result.error {
            return Err(error);
        }
        match result.value {
            mimir_streamingpromql::Value::Matrix(m) => Ok(m
                .into_iter()
                .map(|s| RuleSeries {
                    labels: s.metric,
                    samples: s.floats.iter().map(|p| (p.t, p.f)).collect(),
                })
                .collect()),
            _ => Err("expected a matrix result".into()),
        }
    }

    async fn select_series_for_tenant(
        &self,
        tenant: &str,
        query: &str,
        timestamp_ms: i64,
    ) -> Result<Vec<RuleSeries>, String> {
        check_single_tenant_scope(self.tenant.as_deref(), tenant, &[])?;
        self.select_series(query, timestamp_ms).await
    }

    async fn instant_query_for_tenant(
        &self,
        tenant: &str,
        source_tenants: &[String],
        query: &str,
        timestamp_ms: i64,
    ) -> Result<QueryResult, String> {
        check_single_tenant_scope(self.tenant.as_deref(), tenant, source_tenants)?;
        self.instant_query(query, timestamp_ms).await
    }
}

fn to_prom_spans(spans: &[HistogramSpan]) -> Vec<PromSpan> {
    spans
        .iter()
        .map(|s| PromSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect()
}

pub struct DistributorRulePusher<F> {
    user: String,
    push_fn: F,
}

impl<F, Fut> DistributorRulePusher<F>
where
    F: Fn(String, WriteRequest) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<(), String>> + Send,
{
    pub fn new(user: impl Into<String>, push_fn: F) -> Self {
        Self {
            user: user.into(),
            push_fn,
        }
    }

    pub fn user(&self) -> &str {
        &self.user
    }

    fn build_write_request(write: RuleWrite) -> (WriteRequest, u64) {
        let mut series = Vec::with_capacity(write.samples.len());
        for sample in write.samples {
            let mut labels = Vec::new();
            sample.labels.range(|name, value| {
                labels.push(LabelPair::from_strs(name, value));
            });
            let mut ts = TimeSeries {
                labels,
                ..Default::default()
            };
            if let Some(h) = sample.int_histogram {
                let prom_h = PromHistogram {
                    counter_reset_hint: h.counter_reset_hint as i32,
                    schema: h.schema,
                    zero_threshold: h.zero_threshold,
                    zero_count: h.zero_count,
                    count: h.count,
                    sum: h.sum,
                    positive_spans: to_prom_spans(&h.positive_spans),
                    negative_spans: to_prom_spans(&h.negative_spans),
                    positive_buckets: h.positive_buckets,
                    negative_buckets: h.negative_buckets,
                    custom_values: h.custom_values,
                };
                ts.histograms.push(from_histogram_to_histogram_proto(
                    sample.timestamp_ms,
                    &prom_h,
                ));
            } else if let Some(fh) = sample.histogram {
                let prom_fh = PromFloatHistogram {
                    counter_reset_hint: fh.counter_reset_hint as i32,
                    schema: fh.schema,
                    zero_threshold: fh.zero_threshold,
                    zero_count: fh.zero_count,
                    count: fh.count,
                    sum: fh.sum,
                    positive_spans: to_prom_spans(&fh.positive_spans),
                    negative_spans: to_prom_spans(&fh.negative_spans),
                    positive_buckets: fh.positive_buckets,
                    negative_buckets: fh.negative_buckets,
                    custom_values: fh.custom_values,
                };
                ts.histograms.push(from_float_histogram_to_histogram_proto(
                    sample.timestamp_ms,
                    &prom_fh,
                ));
            } else {
                ts.samples.push(Sample {
                    value: sample.value,
                    timestamp_ms: sample.timestamp_ms,
                });
            }
            series.push(ts);
        }
        let len = series.len() as u64;
        let req = WriteRequest {
            timeseries: series,
            source: mimir_proto::cortexpb::write_request::SourceEnum::Rule as i32,
            ..Default::default()
        };
        (req, len)
    }
}

#[async_trait]
impl<F, Fut> RulePusher for DistributorRulePusher<F>
where
    F: Fn(String, WriteRequest) -> Fut + Send + Sync,
    Fut: std::future::Future<Output = Result<(), String>> + Send,
{
    async fn push(&self, write: RuleWrite) -> Result<RuleWriteResponse, String> {
        self.push_for_tenant(&self.user, write).await
    }

    async fn push_for_tenant(
        &self,
        tenant: &str,
        write: RuleWrite,
    ) -> Result<RuleWriteResponse, String> {
        let user_id = if tenant.is_empty() {
            self.user.clone()
        } else {
            tenant.to_string()
        };
        let (req, len) = Self::build_write_request(write);
        (self.push_fn)(user_id, req).await?;
        Ok(RuleWriteResponse {
            accepted_samples: len,
        })
    }
}

#[derive(Default)]
pub struct AtomicRuleQueryStats {
    pub queries: AtomicU64,
    pub failed_queries: AtomicU64,
    pub wall_time_ns: AtomicU64,
    pub zero_fetched_series: AtomicU64,
}

impl AtomicRuleQueryStats {
    pub fn record(&self, stats: &RuleQueryStats, failed: bool, zero_fetched: bool) {
        self.queries.fetch_add(1, Ordering::Relaxed);
        if failed {
            self.failed_queries.fetch_add(1, Ordering::Relaxed);
        }
        self.wall_time_ns
            .fetch_add(stats.wall_time_ns, Ordering::Relaxed);
        if zero_fetched {
            self.zero_fetched_series.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn wall_time(&self) -> Duration {
        Duration::from_nanos(self.wall_time_ns.load(Ordering::Relaxed))
    }
}
