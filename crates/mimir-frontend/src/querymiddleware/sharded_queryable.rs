//! Sharded queryable that executes embedded queries from the query sharding AST.
//!
//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/sharded_queryable.go.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use mimir_promql::Expr;
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::FloatSample;
use mimir_proto::queryrangepb::{PrometheusHeader, PrometheusResponse, SampleStream};

use super::astmapper::embedded::{
    EmbeddedQuery, JsonCodec, EMBEDDED_QUERIES_LABEL_NAME, EMBEDDED_QUERIES_METRIC_NAME,
};
use super::roundtrip::{MetricsQueryHandler, MetricsQueryRequest, MiddlewareError};

type EmbeddedTask = Box<dyn FnOnce() -> Result<Vec<SampleStream>, String> + Send + 'static>;
type PoolTask = Box<dyn FnOnce() + Send + 'static>;
type Panic = Box<dyn std::any::Any + Send + 'static>;

struct PoolState {
    queue: std::collections::VecDeque<PoolTask>,
    idle: usize,
    threads: usize,
}

struct PoolShared {
    state: parking_lot::Mutex<PoolState>,
    wake: parking_lot::Condvar,
}

/// Persistent, lazily grown worker pool. The calling thread always participates in
/// its own batch, so a batch makes progress even when every pool thread is busy.
pub(crate) struct WorkerPool {
    name: &'static str,
    shared: Arc<PoolShared>,
    max_threads: usize,
    min_idle: usize,
}

struct BatchInner<T> {
    jobs: std::collections::VecDeque<(usize, Box<dyn FnOnce() -> T + Send + 'static>)>,
    results: Vec<Option<Result<T, Panic>>>,
    running: usize,
    open: bool,
}

struct Batch<T> {
    inner: parking_lot::Mutex<BatchInner<T>>,
    done: parking_lot::Condvar,
}

impl<T> Batch<T> {
    fn work(&self) {
        loop {
            let (index, job) = {
                let mut inner = self.inner.lock();
                if !inner.open {
                    return;
                }
                let Some(next) = inner.jobs.pop_front() else {
                    return;
                };
                inner.running += 1;
                next
            };
            let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
            let mut inner = self.inner.lock();
            inner.results[index] = Some(outcome);
            inner.running -= 1;
            if inner.running == 0 && inner.jobs.is_empty() {
                self.done.notify_all();
            }
        }
    }
}

impl WorkerPool {
    #[expect(dead_code)]
    pub(crate) fn new(name: &'static str) -> Self {
        let max_threads = std::thread::available_parallelism()
            .map(|n| n.get() * 4)
            .unwrap_or(32)
            .clamp(32, 128);
        Self::with_limits(name, max_threads, max_threads)
    }

    pub(crate) fn with_limits(name: &'static str, min_idle: usize, max_threads: usize) -> Self {
        Self {
            min_idle,
            name,
            shared: Arc::new(PoolShared {
                state: parking_lot::Mutex::new(PoolState {
                    queue: Default::default(),
                    idle: 0,
                    threads: 0,
                }),
                wake: parking_lot::Condvar::new(),
            }),
            max_threads,
        }
    }

    fn submit(&self, task: PoolTask) {
        let min_idle = self.min_idle;
        let mut state = self.shared.state.lock();
        state.queue.push_back(task);
        if state.queue.len() > state.idle && state.threads < self.max_threads {
            state.threads += 1;
            let shared = self.shared.clone();
            let spawned = std::thread::Builder::new()
                .name(self.name.to_string())
                .spawn(move || Self::worker_loop(&shared, min_idle));
            if spawned.is_err() {
                state.threads -= 1;
            }
        }
        drop(state);
        self.shared.wake.notify_one();
    }

    fn worker_loop(shared: &PoolShared, min_idle: usize) {
        let mut state = shared.state.lock();
        loop {
            while let Some(task) = state.queue.pop_front() {
                drop(state);
                task();
                state = shared.state.lock();
            }
            state.idle += 1;
            if state.threads > min_idle {
                let timed_out = shared
                    .wake
                    .wait_for(&mut state, std::time::Duration::from_secs(30))
                    .timed_out();
                state.idle -= 1;
                if timed_out && state.queue.is_empty() && state.threads > min_idle {
                    state.threads -= 1;
                    return;
                }
            } else {
                shared.wake.wait(&mut state);
                state.idle -= 1;
            }
        }
    }

    /// Runs `tasks` with at most `parallelism` concurrent workers (the caller included)
    /// and returns the outcomes in task order. Returns only once no task can run anymore.
    pub(crate) fn run_catching<T: Send + 'static>(
        &self,
        parallelism: usize,
        tasks: Vec<Box<dyn FnOnce() -> T + Send + 'static>>,
    ) -> Vec<Result<T, Panic>> {
        let count = tasks.len();
        if count <= 1 || parallelism <= 1 {
            return tasks
                .into_iter()
                .map(|task| std::panic::catch_unwind(std::panic::AssertUnwindSafe(task)))
                .collect();
        }
        let batch = Arc::new(Batch {
            inner: parking_lot::Mutex::new(BatchInner {
                jobs: tasks.into_iter().enumerate().collect(),
                results: (0..count).map(|_| None).collect(),
                running: 0,
                open: true,
            }),
            done: parking_lot::Condvar::new(),
        });
        let runtime = tokio::runtime::Handle::try_current().ok();
        for _ in 1..count.min(parallelism) {
            let ticket: Arc<Batch<T>> = batch.clone();
            let runtime = runtime.clone();
            let task: PoolTask = Box::new(move || {
                let _entered = runtime.as_ref().map(|rt| rt.enter());
                ticket.work();
            });
            self.submit(task);
        }
        batch.work();
        let mut inner = batch.inner.lock();
        while inner.running > 0 {
            batch.done.wait(&mut inner);
        }
        inner.open = false;
        inner.jobs.clear();
        std::mem::take(&mut inner.results)
            .into_iter()
            .map(|r| r.unwrap_or_else(|| Err(Box::new("worker pool task did not run") as Panic)))
            .collect()
    }

    pub(crate) fn run<T: Send + 'static>(
        &self,
        parallelism: usize,
        tasks: Vec<Box<dyn FnOnce() -> T + Send + 'static>>,
    ) -> Vec<T> {
        self.run_catching(parallelism, tasks)
            .into_iter()
            .map(|r| r.unwrap_or_else(|panic| std::panic::resume_unwind(panic)))
            .collect()
    }
}

pub(crate) static SHARD_POOL: std::sync::LazyLock<WorkerPool> = std::sync::LazyLock::new(|| {
    let cpus = std::thread::available_parallelism()
        .map(usize::from)
        .unwrap_or(8);
    WorkerPool::with_limits(
        "frontend-shard",
        cpus.clamp(4, 16),
        (cpus * 2).clamp(16, 64),
    )
});

pub(crate) fn run_shard_tasks<T: Send + 'static>(
    parallelism: usize,
    tasks: Vec<Box<dyn FnOnce() -> T + Send + 'static>>,
) -> Vec<T> {
    SHARD_POOL.run(parallelism, tasks)
}

pub const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

#[derive(Clone, Debug, Default, PartialEq)]
pub struct EmbeddedSeries {
    pub labels: Vec<LabelAdapter>,
    pub samples: Vec<FloatSample>,
    pub histograms: Vec<mimir_proto::cortexpb::FloatHistogramPair>,
}

#[derive(Clone, Debug, Default)]
pub struct SeriesSet {
    pub series: Vec<EmbeddedSeries>,
    pub index: usize,
    pub err: Option<String>,
}

impl SeriesSet {
    pub fn empty() -> Self {
        Self::default()
    }

    pub fn error(err: impl Into<String>) -> Self {
        Self {
            err: Some(err.into()),
            ..Self::default()
        }
    }

    // Mirrors the upstream Go SeriesSet.Next() API; use as an iterator is not intended.
    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> bool {
        if self.index >= self.series.len() {
            return false;
        }
        self.index += 1;
        true
    }

    pub fn at(&self) -> Option<&EmbeddedSeries> {
        self.series.get(self.index.saturating_sub(1))
    }

    pub fn err(&self) -> Option<&str> {
        self.err.as_deref()
    }
}

#[derive(Clone, Debug, Default)]
pub struct ResponseHeadersTracker {
    headers: Arc<Mutex<BTreeMap<String, Vec<String>>>>,
}

impl ResponseHeadersTracker {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn merge_headers(&self, headers: &[PrometheusHeader]) {
        let mut current = self.headers.lock().unwrap_or_else(|err| err.into_inner());
        for header in headers {
            let values = current.entry(header.name.clone()).or_default();
            for value in &header.values {
                if !values.contains(value) {
                    values.push(value.clone());
                }
            }
        }
    }

    pub fn get_headers(&self) -> Vec<PrometheusHeader> {
        self.headers
            .lock()
            .unwrap_or_else(|err| err.into_inner())
            .iter()
            .map(|(name, values)| PrometheusHeader {
                name: name.clone(),
                values: values.clone(),
            })
            .collect()
    }
}

pub trait AnnotationAccumulator {
    fn add_infos(&self, infos: &[String]);
    fn add_warnings(&self, warnings: &[String]);
}

impl<F> AnnotationAccumulator for F
where
    F: Fn(&[String], &[String]) + Send + Sync,
{
    fn add_infos(&self, _infos: &[String]) {}

    fn add_warnings(&self, _warnings: &[String]) {}
}

#[derive(Clone)]
pub struct ShardedQueryable {
    pub req: MetricsQueryRequest,
    pub handler: Arc<dyn MetricsQueryHandler>,
    pub response_headers: ResponseHeadersTracker,
}

impl ShardedQueryable {
    pub fn new(req: MetricsQueryRequest, handler: Arc<dyn MetricsQueryHandler>) -> Self {
        Self {
            req,
            handler,
            response_headers: ResponseHeadersTracker::new(),
        }
    }

    pub fn querier(&self) -> ShardedQuerier {
        ShardedQuerier {
            req: self.req.clone(),
            handler: self.handler.clone(),
            response_headers: self.response_headers.clone(),
        }
    }

    pub fn get_response_headers(&self) -> Vec<PrometheusHeader> {
        self.response_headers.get_headers()
    }
}

pub struct ShardedQuerier {
    pub req: MetricsQueryRequest,
    pub handler: Arc<dyn MetricsQueryHandler>,
    pub response_headers: ResponseHeadersTracker,
}

impl ShardedQuerier {
    pub fn select(&self, matchers: &[(&str, &str)]) -> SeriesSet {
        let mut is_embedded = false;
        let mut embedded_query = String::new();
        for (name, value) in matchers {
            if *name == "__name__" && *value == EMBEDDED_QUERIES_METRIC_NAME {
                is_embedded = true;
            }
            if *name == EMBEDDED_QUERIES_LABEL_NAME {
                embedded_query = (*value).to_string();
            }
        }
        if !is_embedded {
            return SeriesSet::error(
                "shardedQuerier is expecting embedded queries but didn't find any",
            );
        }
        if embedded_query.is_empty() {
            return SeriesSet::error("missing embedded query");
        }
        let queries = match JsonCodec::decode(&embedded_query) {
            Ok(queries) => queries,
            Err(err) => return SeriesSet::error(err),
        };
        self.handle_embedded_queries(&queries, 0)
    }

    fn handle_embedded_queries(&self, queries: &[EmbeddedQuery], step_ms: i64) -> SeriesSet {
        let tasks: Vec<EmbeddedTask> = queries
            .iter()
            .map(|query| {
                let req = self.req.with_expr(query.expr.clone());
                let handler = self.handler.clone();
                Box::new(move || {
                    let req = req.map_err(|err| err.to_string())?;
                    let response = handler
                        .do_req(&Default::default(), &req)
                        .map_err(|err| err.to_string())?;
                    let Some(prom_response) = response.get_prometheus_response() else {
                        return Err("expected a Prometheus response".to_string());
                    };
                    response_to_samples(prom_response)
                }) as EmbeddedTask
            })
            .collect();
        let results: Vec<Result<Vec<SampleStream>, String>> = SHARD_POOL
            .run_catching(queries.len().min(32), tasks)
            .into_iter()
            .map(|outcome| outcome.unwrap_or_else(|_| Err("embedded query panicked".to_string())))
            .collect();
        let mut streams = Vec::with_capacity(results.len());
        for result in results {
            match result {
                Ok(result) => streams.push(result),
                Err(err) => return SeriesSet::error(err),
            }
        }
        new_series_set_from_embedded_queries_results(&streams, step_ms)
    }
}

pub fn response_to_samples(resp: &PrometheusResponse) -> Result<Vec<SampleStream>, String> {
    if !resp.error.is_empty() {
        return Err(resp.error.clone());
    }
    let Some(data) = &resp.data else {
        return Err("response data is nil".to_string());
    };
    match data.result_type.as_str() {
        "string" | "scalar" | "vector" | "matrix" => Ok(data.result.clone()),
        other => Err(format!(
            "Invalid promql.Value type: [{other}]. Only string, scalar, vector and matrix supported"
        )),
    }
}

pub fn new_series_set_from_embedded_queries_results(
    results: &[Vec<SampleStream>],
    step: i64,
) -> SeriesSet {
    let mut series = Vec::new();
    for result in results {
        for stream in result {
            let mut samples = Vec::with_capacity(stream.samples.len() + 2);
            for (idx, sample) in stream.samples.iter().enumerate() {
                if step > 0
                    && idx > 0
                    && sample.timestamp_ms > stream.samples[idx - 1].timestamp_ms + step
                {
                    samples.push(FloatSample {
                        value: f64::from_bits(STALE_NAN_BITS),
                        timestamp_ms: stream.samples[idx - 1].timestamp_ms + step,
                    });
                }
                samples.push(*sample);
            }
            if !samples.is_empty() && step > 0 {
                let last = samples.last().map(|s| s.timestamp_ms).unwrap_or(0);
                samples.push(FloatSample {
                    value: f64::from_bits(STALE_NAN_BITS),
                    timestamp_ms: last + step,
                });
            }
            let mut histograms = Vec::new();
            for (idx, histogram) in stream.histograms.iter().enumerate() {
                if step > 0
                    && idx > 0
                    && histogram.timestamp_ms > stream.histograms[idx - 1].timestamp_ms + step
                {
                    histograms.push(mimir_proto::cortexpb::FloatHistogramPair {
                        histogram: None,
                        timestamp_ms: stream.histograms[idx - 1].timestamp_ms + step,
                    });
                }
                histograms.push(histogram.clone());
            }
            if !histograms.is_empty() && step > 0 {
                let last = histograms.last().map(|h| h.timestamp_ms).unwrap_or(0);
                histograms.push(mimir_proto::cortexpb::FloatHistogramPair {
                    histogram: None,
                    timestamp_ms: last + step,
                });
            }
            series.push(EmbeddedSeries {
                labels: stream.labels.clone(),
                samples,
                histograms,
            });
        }
    }
    mimir_common::gosort::sort_by(&mut series, |a, b| {
        mimir_proto::compat::compare_label_adapters(&a.labels, &b.labels) < 0
    });
    SeriesSet {
        series,
        index: 0,
        err: None,
    }
}

#[allow(dead_code)]
fn error_from(err: MiddlewareError) -> String {
    err.to_string()
}

#[allow(dead_code)]
fn expr_of(query: &EmbeddedQuery) -> &Expr {
    &query.expr
}
