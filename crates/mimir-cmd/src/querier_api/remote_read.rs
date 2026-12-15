//! Ported from github.com/grafana/mimir/pkg/querier/remote_read.go (RemoteReadHandler) and
//! github.com/prometheus/prometheus/storage/series.go (NewSeriesSetToChunkSet).

use std::io::Read;
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::http::HeaderValue;
use axum::response::Response;
use mimir_querier::remote_read::{
    RemoteChunkMeta, RemoteChunkSeries, RemoteChunkSeriesSet, RemoteReadChunkQuerier, RemoteReadQuerier,
    RemoteReadQueryable, MAX_REMOTE_READ_FRAME_BYTES,
};
use mimir_storage::lazyquery::{Context as LazyContext, Querier, Queryable, SelectHints};
use mimir_storage::series::{Series, SeriesSet, ValueType};
use mimir_tsdb::compact::{series_to_chunk_encoder_encode, DecodedSample, SampleValue};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher;

use super::{http_error, response, ApiRequest};
use crate::targets_querier::{block_on, prom_float_histogram_to_tsdb, with_query_context, QuerierModule};

struct TenantQueryable {
    inner: Arc<dyn Queryable>,
    tenant_id: String,
    propagation: mimir_common::propagation::Context,
}

impl TenantQueryable {
    fn ctx(&self) -> LazyContext {
        LazyContext {
            tenant_id: Some(self.tenant_id.clone()),
            propagation: self.propagation.clone(),
        }
    }
}

struct TenantQuerier {
    inner: Box<dyn Querier>,
    ctx: LazyContext,
}

impl RemoteReadQuerier for TenantQuerier {
    fn select(&self, sort_series: bool, hints: &SelectHints, matchers: &[LabelMatcher]) -> Box<dyn SeriesSet> {
        self.inner.select(&self.ctx, sort_series, Some(hints), matchers)
    }

    fn close(&self) -> Result<(), String> {
        self.inner.close()
    }
}

struct TenantChunkQuerier(TenantQuerier);

impl RemoteReadChunkQuerier for TenantChunkQuerier {
    fn select(
        &self,
        sort_series: bool,
        hints: &SelectHints,
        matchers: &[LabelMatcher],
    ) -> Box<dyn RemoteChunkSeriesSet> {
        Box::new(ChunkSeriesSet {
            inner: self.0.select(sort_series, hints, matchers),
        })
    }

    fn close(&self) -> Result<(), String> {
        self.0.close()
    }
}

impl RemoteReadQueryable for TenantQueryable {
    fn querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn RemoteReadQuerier>, String> {
        Ok(Box::new(TenantQuerier {
            inner: self.inner.querier(mint, maxt)?,
            ctx: self.ctx(),
        }))
    }

    fn chunk_querier(&self, mint: i64, maxt: i64) -> Result<Box<dyn RemoteReadChunkQuerier>, String> {
        Ok(Box::new(TenantChunkQuerier(TenantQuerier {
            inner: self.inner.querier(mint, maxt)?,
            ctx: self.ctx(),
        })))
    }
}

/// storage.NewSeriesSetToChunkSet.
struct ChunkSeriesSet {
    inner: Box<dyn SeriesSet>,
}

impl RemoteChunkSeriesSet for ChunkSeriesSet {
    fn next(&mut self) -> bool {
        self.inner.next()
    }

    fn at(&mut self) -> Option<Arc<dyn RemoteChunkSeries>> {
        self.inner
            .at()
            .map(|series| Arc::new(EncodedSeries(series)) as Arc<dyn RemoteChunkSeries>)
    }

    fn err(&self) -> Option<String> {
        self.inner.err()
    }
}

/// storage.NewSeriesToChunkEncoder.
struct EncodedSeries(Arc<dyn Series>);

impl RemoteChunkSeries for EncodedSeries {
    fn labels(&self) -> Labels {
        self.0.labels()
    }

    fn chunks(&self) -> Result<Vec<RemoteChunkMeta>, String> {
        let mut it = self.0.iterator();
        let mut samples = Vec::new();
        loop {
            let value = match it.next() {
                ValueType::None => break,
                ValueType::Float => {
                    let (_, f) = it.at();
                    SampleValue::Float(f)
                }
                ValueType::Histogram => {
                    let (_, h) = it.at_histogram();
                    SampleValue::Histogram(Box::new(prom_histogram_to_tsdb(&h)))
                }
                ValueType::FloatHistogram => {
                    let (_, h) = it.at_float_histogram();
                    SampleValue::FloatHistogram(Box::new(prom_float_histogram_to_tsdb(&h)))
                }
            };
            samples.push(DecodedSample {
                st: it.at_st(),
                t: it.at_t(),
                value,
            });
        }
        if let Some(err) = it.err() {
            return Err(err);
        }
        let metas = series_to_chunk_encoder_encode(&samples, mimir_tsdb::chunkenc::Encoding::Xor)
            .map_err(|err| err.to_string())?;
        Ok(metas
            .into_iter()
            .filter_map(|meta| {
                meta.chunk.map(|chunk| RemoteChunkMeta {
                    min_time: meta.min_time,
                    max_time: meta.max_time,
                    chunk,
                })
            })
            .collect())
    }
}

fn prom_histogram_to_tsdb(h: &mimir_proto::compat::PromHistogram) -> mimir_tsdb::chunkenc::Histogram {
    use mimir_tsdb::chunkenc::{CounterResetHint, Histogram, HistogramSpan};
    let spans = |spans: &[mimir_proto::compat::PromSpan]| {
        spans
            .iter()
            .map(|s| HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect()
    };
    Histogram {
        counter_reset_hint: match h.counter_reset_hint {
            1 => CounterResetHint::CounterReset,
            2 => CounterResetHint::NotCounterReset,
            3 => CounterResetHint::GaugeType,
            _ => CounterResetHint::UnknownCounterReset,
        },
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: spans(&h.positive_spans),
        negative_spans: spans(&h.negative_spans),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

fn max_concurrency(module: &QuerierModule) -> usize {
    let value = crate::targets::extra_i64(
        &module.config,
        &["querier", "max_concurrent_remote_read_queries"],
        "querier.max-concurrent-remote-read-queries",
        2,
    );
    if value <= 0 {
        0
    } else {
        value as usize
    }
}

struct RemoteReadInflightGuard(Option<prometheus::Gauge>);

impl Drop for RemoteReadInflightGuard {
    fn drop(&mut self) {
        if let Some(gauge) = &self.0 {
            gauge.dec();
        }
    }
}

pub(crate) fn handle_remote_read(module: &Arc<QuerierModule>, tenant: &str, request: &ApiRequest) -> Response {
    let rr_metrics = crate::targets_querier::remote_read_handler_metrics();
    let _inflight = RemoteReadInflightGuard(rr_metrics.as_ref().map(|m| {
        m.queries.inc();
        m.queries.clone()
    }));
    let gate_start = std::time::Instant::now();
    let queryable = TenantQueryable {
        inner: Arc::clone(&module.queryable),
        tenant_id: tenant.to_string(),
        propagation: request.propagation.clone(),
    };
    let concurrency = max_concurrency(module);
    let body = request.body.clone();
    if let Some(metrics) = &rr_metrics {
        metrics
            .gate_wait_duration
            .observe(gate_start.elapsed().as_secs_f64());
    }
    let (mut result, query_ctx) = block_on(with_query_context(async move {
        let query_ctx = mimir_proto::client::streaming::QueryContextSnapshot::capture();
        let response = mimir_querier::remote_read::handle_remote_read_streaming(
            &body,
            &queryable,
            MAX_REMOTE_READ_FRAME_BYTES,
            concurrency,
            mimir_querier::query_context::query_stats(&request.propagation),
        );
        (response, query_ctx)
    }));
    if result.status != 200 {
        let message = String::from_utf8_lossy(&result.body).into_owned();
        return http_error(result.status, message.strip_suffix('\n').unwrap_or(&message));
    }
    let body = if let Some(stream_body) = result.body_stream.take() {
        let stream = futures::stream::try_unfold(
            (stream_body, query_ctx),
            |(mut body, query_ctx)| async move {
                let (res, body, query_ctx) = tokio::task::spawn_blocking(move || {
                    let mut buf = vec![0u8; 64 * 1024];
                    let res = query_ctx.sync_scope(|| body.read(&mut buf));
                    let chunk = res.map(|n| {
                        buf.truncate(n);
                        Bytes::from(buf)
                    });
                    (chunk, body, query_ctx)
                })
                .await
                .map_err(|err| std::io::Error::other(err.to_string()))?;
                match res {
                    Ok(chunk) if chunk.is_empty() => Ok(None),
                    Ok(chunk) => Ok(Some((chunk, (body, query_ctx)))),
                    Err(err) => Err(err),
                }
            },
        );
        Body::from_stream(stream)
    } else {
        Body::from(result.body)
    };
    let mut resp = response(200, None, body);
    for (name, value) in &result.headers {
        if let (Ok(name), Ok(value)) = (
            axum::http::HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            resp.headers_mut().insert(name, value);
        }
    }
    resp
}
