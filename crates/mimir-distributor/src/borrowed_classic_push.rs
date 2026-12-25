//! Zero-copy classic push: after the fused validation and admission shared with the Kafka fast
//! path ([`crate::borrowed_kafka_push`]), serializes each ingester replica's `WriteRequest`
//! straight from the decoded request body and sends those bytes, without materializing a
//! `WriteRequest`, cloning label `Bytes`, or encoding the same series once per replica.
//!
//! Ported from the classic write path in github.com/grafana/mimir/pkg/distributor/distributor.go
//! (`push` -> `send` -> `ingester.Push`). Each ingester receives the bytes the owned path sends:
//! its series and metadata in key order, then `source` and `skip_label_validation`. Cached
//! unmodified RW1 series bytes are reused exactly when the owned path keeps them (unmarshal
//! caching enabled, RW1 input, and exemplars enabled: Go's `ClearExemplars` drops the cache
//! otherwise); every other series is encoded from the borrowed view. Requests the fused pass
//! cannot prove identical to the owned path fall back to it before any side effect.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::{BufMut, Bytes};
use mimir_common::errors::ErrorWithStatus;
use mimir_proto::cortexpb::{MetricMetadata, WriteResponse};
use mimir_proto::zerocopy::BorrowedWriteRequest;
use mimir_ring::ring::batch::{
    is_http_status_4xx, prepare_batch, run_prepared_batch, DoBatchOptions, PreparedBatch,
};
use mimir_ring::ring::replication_set_tracker::{BoxDynError, RingContext};
use mimir_ring::ring::replication_strategy::WRITE_NO_EXTEND;

use crate::borrowed_kafka_push::{BorrowedFastPath, FastTarget};
use crate::distributor::{
    push_to_ingester, Distributor, DoBatchRingAdapter, InflightCleanupGuard, IngesterPayload,
    LazyDeadline, RequestState,
};
use crate::errors::MessageError;

/// Per-replica request bytes plus the resolved batch and the inflight accounting of the request;
/// dropping it (e.g. when the client disconnects) releases the inflight counters.
pub struct PreparedClassicPush {
    user_id: String,
    batch: PreparedBatch,
    /// One request body per entry of `batch.instances()`, in the same order. Replicas owning the
    /// same keys share one buffer.
    bodies: Vec<Bytes>,
    guard: InflightCleanupGuard,
}

impl Distributor {
    /// Whether classic pushes may take the borrowed fast path: classic gRPC push only, with no
    /// asynchronous admission step (reactive limiter, usage tracker) in between.
    pub fn can_use_borrowed_classic_fast_path(&self) -> bool {
        self.borrowed_classic_push_enabled
            && !self.cfg.ingest_storage_enabled
            && !self.cfg.compartments_enabled
            && self.reactive_limiter.is_none()
            && self.usage_tracker.is_none()
    }

    /// Synchronous half of the borrowed classic push: validation, admission and per-replica
    /// serialization. Holds no `await`, so callers may keep thread-local borrows while calling it.
    ///
    /// `borrowed.skip_label_validation` / `skip_label_count_validation` are the *effective*
    /// flags (see [`Self::prepare_borrowed_kafka_push`]).
    pub fn prepare_borrowed_classic_push(
        self: &Arc<Self>,
        user_id: &str,
        borrowed: &BorrowedWriteRequest<'_, '_>,
        is_rw2: bool,
        state: &mut RequestState,
    ) -> BorrowedFastPath {
        self.prepare_borrowed(user_id, borrowed, is_rw2, state, FastTarget::Classic)
    }

    /// The classic tail of the fused fast path, once the request is validated and admitted:
    /// resolves the tenant's ingester replicas (shuffle sharding as the owned path does) and
    /// serializes each replica's request.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_classic_tail(
        self: &Arc<Self>,
        user_id: &str,
        borrowed: &BorrowedWriteRequest<'_, '_>,
        is_rw2: bool,
        tl: &mimir_config::LimitsConfig,
        keys: &[u32],
        initial_metadata_index: usize,
        guard: InflightCleanupGuard,
        _state: &mut RequestState,
    ) -> BorrowedFastPath {
        let subring = self
            .ingesters_ring
            .clone()
            .shuffle_shard(user_id, tl.ingestion_tenant_shard_size.max(0) as usize);
        let batch = match prepare_batch(
            &RingContext::background(),
            WRITE_NO_EXTEND,
            &DoBatchRingAdapter(subring.as_ref()),
            keys,
        ) {
            Ok(batch) => batch,
            Err(err) => {
                drop(guard);
                let wrapped = crate::errors::wrap_push_error("send data to ingesters", err);
                return BorrowedFastPath::EarlyReturn(
                    Err(self.handle_push_error(wrapped.as_ref())),
                );
            }
        };
        let reuse_raw = !is_rw2
            && self.timeseries_unmarshal_caching_enabled()
            && tl.max_global_exemplars_per_user > 0;
        let mut metadata = None;
        let mut bodies: Vec<Bytes> = Vec::with_capacity(batch.instances().len());
        for (n, inst) in batch.instances().iter().enumerate() {
            if let Some(prev) = batch.instances()[..n]
                .iter()
                .position(|p| p.indexes == inst.indexes)
            {
                let shared = bodies[prev].clone();
                bodies.push(shared);
                continue;
            }
            bodies.push(encode_replica_request(
                borrowed,
                &inst.indexes,
                initial_metadata_index,
                reuse_raw,
                &mut metadata,
            ));
        }
        BorrowedFastPath::PreparedClassic(PreparedClassicPush {
            user_id: user_id.to_string(),
            batch,
            bodies,
            guard,
        })
    }

    /// Asynchronous half of the borrowed classic push: sends each replica its prepared request
    /// with the owned path's quorum tracking, remote timeout and error mapping.
    pub async fn finish_borrowed_classic_push(
        &self,
        prepared: PreparedClassicPush,
        _state: &mut RequestState,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        let PreparedClassicPush {
            user_id,
            batch,
            bodies,
            guard,
        } = prepared;
        let by_addr: Arc<HashMap<String, Bytes>> = Arc::new(
            batch
                .instances()
                .iter()
                .zip(bodies)
                .map(|(inst, body)| (inst.desc.addr.clone(), body))
                .collect(),
        );
        let pool = Arc::clone(&self.ingester_pool);
        let req_duration = if self.ingester_pool_instrumented {
            None
        } else {
            self.metrics.ingester_client_request_duration.clone()
        };
        let remote_deadline = LazyDeadline::new(self.cfg.remote_timeout);
        let result = run_prepared_batch(
            &RingContext::background(),
            batch,
            move |instance, _indexes| {
                let body = by_addr.get(&instance.addr).cloned();
                let pool = Arc::clone(&pool);
                let req_duration = req_duration.clone();
                let remote_deadline = remote_deadline.clone();
                let user_id = user_id.clone();
                async move {
                    let Some(body) = body else {
                        return Err(Arc::new(MessageError(format!(
                            "no prepared request for ingester {}",
                            instance.addr
                        ))) as BoxDynError);
                    };
                    push_to_ingester(
                        pool,
                        req_duration,
                        remote_deadline,
                        user_id,
                        instance,
                        IngesterPayload::Encoded(body),
                    )
                    .await
                }
            },
            DoBatchOptions {
                cleanup: Some(Arc::new(|| {})),
                is_client_error: Some(Arc::new(is_http_status_4xx)),
            },
        )
        .await
        .map(|()| WriteResponse::default())
        .map_err(|err| {
            let wrapped = crate::errors::wrap_push_error("send data to ingesters", err);
            self.handle_push_error(wrapped.as_ref())
        });
        drop(guard);
        result
    }
}

#[inline]
fn varint_len(v: u64) -> usize {
    prost::encoding::encoded_len_varint(v)
}

/// One replica's `cortexpb.WriteRequest` for `indexes` (`WriteRequest::for_indexes` semantics:
/// series in index order, `source`, metadata in index order, `skip_label_validation`), written
/// straight from the borrowed request.
pub(crate) fn encode_replica_request(
    borrowed: &BorrowedWriteRequest<'_, '_>,
    indexes: &[usize],
    initial_metadata_index: usize,
    reuse_raw: bool,
    metadata: &mut Option<Vec<MetricMetadata>>,
) -> Bytes {
    use prost::encoding::{encode_key, encode_varint, WireType};

    // Pass 1: message lengths (cached so non-raw series are measured once).
    let mut lens: Vec<usize> = Vec::with_capacity(indexes.len());
    let mut total = 0usize;
    let mut has_metadata = false;
    for &i in indexes {
        if i >= initial_metadata_index {
            has_metadata = true;
            continue;
        }
        let ts = borrowed.timeseries_at(i);
        let len = match ts.raw_bytes() {
            Some(raw) if reuse_raw => raw.len(),
            _ => ts.rw1_encoded_len(),
        };
        lens.push(len);
        total += 1 + varint_len(len as u64) + len;
    }
    if has_metadata && metadata.is_none() {
        *metadata = Some(
            borrowed
                .metadata()
                .map(|m| MetricMetadata {
                    r#type: m.metric_type,
                    metric_family_name: m.metric_family_name.to_owned(),
                    help: m.help.to_owned(),
                    unit: m.unit.to_owned(),
                })
                .collect(),
        );
    }
    let all_metadata: &[MetricMetadata] = metadata.as_deref().unwrap_or(&[]);
    let selected_metadata = || {
        indexes.iter().filter_map(move |&i| {
            i.checked_sub(initial_metadata_index)
                .and_then(|j| all_metadata.get(j))
        })
    };
    if borrowed.source != 0 {
        total += prost::encoding::int32::encoded_len(2, &borrowed.source);
    }
    for m in selected_metadata() {
        total += prost::encoding::message::encoded_len(3, m);
    }
    if borrowed.skip_label_validation {
        total += prost::encoding::bool::encoded_len(1000, &true);
    }

    // Pass 2: write.
    let mut buf: Vec<u8> = Vec::with_capacity(total);
    let mut lens_iter = lens.iter();
    for &i in indexes {
        if i >= initial_metadata_index {
            continue;
        }
        let ts = borrowed.timeseries_at(i);
        let len = lens_iter.next().copied().unwrap_or(0);
        encode_key(1, WireType::LengthDelimited, &mut buf);
        encode_varint(len as u64, &mut buf);
        match ts.raw_bytes() {
            Some(raw) if reuse_raw => buf.put_slice(raw),
            _ => ts.encode_rw1(&mut buf),
        }
    }
    if borrowed.source != 0 {
        prost::encoding::int32::encode(2, &borrowed.source, &mut buf);
    }
    for m in selected_metadata() {
        prost::encoding::message::encode(3, m, &mut buf);
    }
    if borrowed.skip_label_validation {
        prost::encoding::bool::encode(1000, &true, &mut buf);
    }
    debug_assert_eq!(buf.len(), total);
    Bytes::from(buf)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use axum::body::Body;
    use axum::http::Request;
    use mimir_config::LimitsConfig;
    use mimir_proto::cortexpb::{LabelPair, MetricMetadata, Sample, TimeSeries, WriteRequest};
    use mimir_proto::zerocopy::{
        decode_write_request, from_write_request_to_rw2, DecodeOptions, WriteRequestScratch,
    };
    use prost::Message;

    use super::*;
    use crate::distributor::SharedPushRequest;
    use crate::distributor_test_support::{
        generate_test_histogram, make_timeseries, make_write_request, prepare,
        prepare_default_limits, MockIngester, PrepConfig,
    };
    use crate::http_server::HttpPushHandler;
    use crate::push::{PushMetrics, RetryConfig};

    const NOW_MS: i64 = 1_700_000_000_000;

    struct Harness {
        distributor: Arc<Distributor>,
        ingesters: Vec<Arc<MockIngester>>,
        registry: prometheus::Registry,
    }

    fn harness(fast: bool, happy: usize, tweak: impl FnOnce(&mut LimitsConfig)) -> Harness {
        let mut limits = prepare_default_limits();
        tweak(&mut limits);
        let mut prepared = prepare(PrepConfig {
            num_ingesters: 3,
            happy_ingesters: happy,
            replication_factor: 3,
            limits,
            ..Default::default()
        })
        .remove(0);
        prepared.distributor.now = Arc::new(|| UNIX_EPOCH + Duration::from_millis(NOW_MS as u64));
        prepared.distributor.borrowed_classic_push_enabled = fast;
        Harness {
            distributor: Arc::new(prepared.distributor),
            ingesters: prepared.ingesters,
            registry: prepared.registry,
        }
    }

    fn snappy(body: &[u8]) -> Vec<u8> {
        snap::raw::Encoder::new()
            .compress_vec(body)
            .expect("snappy")
    }

    fn wire(req: &WriteRequest, rw2: bool) -> Vec<u8> {
        if rw2 {
            from_write_request_to_rw2(req, 0, None)
                .expect("rw2")
                .encode_to_vec()
        } else {
            req.encode_to_vec()
        }
    }

    fn metrics_snapshot(registry: &prometheus::Registry) -> Vec<String> {
        let mut out = Vec::new();
        for family in registry.gather() {
            let name = family.get_name();
            if name.contains("ingestion_rate_samples_per_second")
                || name.contains("instance_limits")
                // Latency histograms differ in buckets, never in counts; counts are compared.
                || name.contains("latency")
            {
                continue;
            }
            for metric in family.get_metric() {
                let labels: Vec<String> = metric
                    .get_label()
                    .iter()
                    .map(|l| format!("{}={}", l.get_name(), l.get_value()))
                    .collect();
                let value = if metric.has_counter() {
                    format!("{}", metric.get_counter().get_value())
                } else if metric.has_gauge() {
                    format!("{}", metric.get_gauge().get_value())
                } else if metric.has_histogram() {
                    format!("count={}", metric.get_histogram().get_sample_count())
                } else {
                    continue;
                };
                out.push(format!("{name}{{{}}} {value}", labels.join(",")));
            }
        }
        out.sort();
        out
    }

    #[derive(Debug, PartialEq)]
    struct Outcome {
        status: u16,
        headers: Vec<(String, String)>,
        body: String,
        /// Per ingester: sorted wire bodies and message-size headers it received.
        ingesters: Vec<(Vec<Vec<u8>>, Vec<String>)>,
        metrics: Vec<String>,
    }

    async fn push(h: &Harness, raw: &[u8], rw2: bool) -> Outcome {
        let handler = HttpPushHandler {
            distributor: Arc::clone(&h.distributor),
            metrics: Arc::new(PushMetrics::new(None)),
            retry: RetryConfig::default(),
            max_request_size: 4 * 1024 * 1024,
            allow_skip_label_name_validation: false,
            allow_skip_label_count_validation: false,
        };
        let content_type = if rw2 {
            "application/x-protobuf;proto=io.prometheus.write.v2.Request"
        } else {
            "application/x-protobuf"
        };
        let request = Request::builder()
            .method("POST")
            .uri("/api/v1/push")
            .header("x-scope-orgid", "tenant-a")
            .header("content-type", content_type)
            .body(Body::from(snappy(raw)))
            .expect("request");
        let response = handler.push(request).await;
        let status = response.status().as_u16();
        let mut headers: Vec<(String, String)> = response
            .headers()
            .iter()
            .filter(|(k, _)| *k != "retry-after")
            .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
            .collect();
        headers.sort();
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("body");
        // Replicas that are not needed for quorum may still be in flight; let them finish.
        tokio::time::sleep(Duration::from_millis(50)).await;
        let ingesters = h
            .ingesters
            .iter()
            .map(|ing| {
                let mut bodies = ing.wire_bodies.lock().expect("bodies").clone();
                bodies.sort();
                let mut sizes: Vec<String> = ing
                    .push_metadata
                    .lock()
                    .expect("metadata")
                    .iter()
                    .filter_map(|m| {
                        m.get(mimir_proto::grpcutil::METADATA_MESSAGE_SIZE)
                            .and_then(|v| v.to_str().ok())
                            .map(str::to_string)
                    })
                    .collect();
                sizes.sort();
                (bodies, sizes)
            })
            .collect();
        Outcome {
            status,
            headers,
            body: String::from_utf8_lossy(&body).into_owned(),
            ingesters,
            metrics: metrics_snapshot(&h.registry),
        }
    }

    /// Runs `raw` through the fast path and the owned path on identical distributors and
    /// requires identical outcomes. Returns whether the fast path actually prepared the push.
    async fn assert_same(
        raw: &[u8],
        rw2: bool,
        happy: usize,
        tweak: impl Fn(&mut LimitsConfig) + Copy,
        what: &str,
    ) -> bool {
        let fast = harness(true, happy, tweak);
        let owned = harness(false, happy, tweak);
        let prepared = classify(&fast, raw, rw2);
        let got = push(&fast, raw, rw2).await;
        let want = push(&owned, raw, rw2).await;
        assert_eq!(got, want, "{what}");
        prepared
    }

    fn classify(h: &Harness, raw: &[u8], rw2: bool) -> bool {
        let mut scratch = WriteRequestScratch::new();
        let opts = if rw2 {
            DecodeOptions::rw2()
        } else {
            DecodeOptions::classic()
        };
        let borrowed = decode_write_request(raw, opts, &mut scratch).expect("decode");
        // A separate distributor so the admission side effects do not leak into `h`.
        let probe = harness(
            true,
            h.ingesters.iter().filter(|i| i.is_happy()).count(),
            |_| {},
        );
        let mut state = RequestState {
            unmarshal_from_rw2: rw2,
            ..Default::default()
        };
        matches!(
            probe
                .distributor
                .prepare_borrowed_classic_push("tenant-a", &borrowed, rw2, &mut state),
            BorrowedFastPath::PreparedClassic(_)
        )
    }

    fn label(n: &str, v: &str) -> LabelPair {
        LabelPair {
            name: Bytes::copy_from_slice(n.as_bytes()),
            value: Bytes::copy_from_slice(v.as_bytes()),
        }
    }

    fn otel_like_request(series: usize) -> WriteRequest {
        let mut req = WriteRequest::default();
        for i in 0..series {
            req.timeseries.push(TimeSeries {
                labels: vec![
                    label("__name__", &format!("metric_{}", i % 7)),
                    label("container", "app"),
                    label("instance", &format!("10.0.{}.{}:8080", i / 250, i % 250)),
                    label("job", "kubernetes-pods"),
                    label("le", &format!("{}", i % 11)),
                    label("namespace", "monitoring"),
                    label("otel_scope_name", "github.com/open-telemetry/collector"),
                    label("pod", &format!("app-{i:05}")),
                ],
                samples: vec![Sample {
                    value: if i % 5 == 0 { 0.0 } else { i as f64 * 1.5 },
                    timestamp_ms: NOW_MS - 1_000 - i as i64,
                }],
                ..Default::default()
            });
        }
        req
    }

    #[tokio::test]
    async fn fast_path_matches_owned_path() {
        let mut with_md = make_write_request(NOW_MS - 5_000, 40, 6, false, false, "foo");
        with_md.source = 1;
        let mut histos = make_write_request(NOW_MS - 5_000, 10, 0, false, false, "bar");
        for (i, ts) in histos.timeseries.iter_mut().enumerate() {
            ts.histograms.push(generate_test_histogram(
                NOW_MS - 5_000 + i as i64,
                i,
                i % 2 == 1,
            ));
            ts.samples.clear();
        }
        let unsorted = WriteRequest {
            timeseries: vec![make_timeseries(
                &[("__name__", "x"), ("zzz", "1"), ("aaa", "2")],
                &[(NOW_MS - 1_000, 1.0)],
                &[],
                &[],
            )],
            ..Default::default()
        };
        let too_long = WriteRequest {
            timeseries: vec![make_timeseries(
                &[("__name__", "x"), ("v", &"y".repeat(5_000))],
                &[(NOW_MS - 1_000, 1.0)],
                &[],
                &[],
            )],
            ..Default::default()
        };
        let too_old = make_write_request(NOW_MS - 30 * 86_400_000, 5, 0, false, false, "old");
        let metadata_only = WriteRequest {
            metadata: vec![MetricMetadata {
                r#type: 1,
                metric_family_name: "only".into(),
                help: "h".into(),
                unit: "s".into(),
            }],
            ..Default::default()
        };

        let no_tweak = |_: &mut LimitsConfig| {};
        let exemplars_on = |l: &mut LimitsConfig| l.max_global_exemplars_per_user = 100;
        let tiny_rate = |l: &mut LimitsConfig| {
            l.ingestion_rate = 1.0;
            l.ingestion_burst_size = 5;
        };
        let cases: Vec<(&str, WriteRequest, bool)> = vec![
            ("otel-like", otel_like_request(500), true),
            ("metadata", with_md, true),
            ("histograms", histos, true),
            ("metadata-only", metadata_only, true),
            ("unsorted-labels", unsorted, false),
            ("label-too-long", too_long, false),
            // Default limits set no past grace period, so old samples are valid.
            ("too-old", too_old, true),
        ];
        for (name, req, expect_fast) in &cases {
            for rw2 in [false, true] {
                let raw = wire(req, rw2);
                for (tname, tweak) in [
                    ("default", no_tweak as fn(&mut LimitsConfig)),
                    ("exemplars", exemplars_on),
                ] {
                    let what = format!("{name}/rw2={rw2}/{tname}");
                    let fast = assert_same(&raw, rw2, 3, tweak, &what).await;
                    // RW2 requests can carry metadata the classic fused pass rejects; only RW1
                    // expectations are asserted strictly.
                    if !rw2 {
                        assert_eq!(fast, *expect_fast, "{what}: fast path taken");
                    }
                }
                assert_same(
                    &raw,
                    rw2,
                    3,
                    tiny_rate,
                    &format!("{name}/rw2={rw2}/rate-limited"),
                )
                .await;
            }
        }
    }

    #[tokio::test]
    async fn fast_path_matches_owned_path_with_failing_ingesters() {
        let raw = wire(&otel_like_request(200), false);
        for happy in [2, 1, 0] {
            assert!(assert_same(&raw, false, happy, |_| {}, &format!("happy={happy}")).await);
        }
    }

    #[test]
    fn replica_request_matches_owned_materialization() {
        let mut req = otel_like_request(64);
        req.metadata = (0..4)
            .map(|i| MetricMetadata {
                r#type: i,
                metric_family_name: format!("metric_{i}"),
                help: format!("help {i}"),
                unit: String::new(),
            })
            .collect();
        req.source = 2;
        req.skip_label_validation = true;
        let raw = req.encode_to_vec();
        let mut scratch = WriteRequestScratch::new();
        let mut borrowed =
            decode_write_request(&raw, DecodeOptions::classic(), &mut scratch).expect("decode");
        borrowed.skip_label_validation = true;
        let owned = Arc::new(borrowed.to_owned_write_request());
        let raw_series: Arc<[Option<Bytes>]> = borrowed
            .timeseries()
            .map(|ts| ts.raw_bytes().map(Bytes::copy_from_slice))
            .collect::<Vec<_>>()
            .into();
        let imi = owned.timeseries.len();
        let index_sets: Vec<Vec<usize>> = vec![
            (0..imi + 4).collect(),
            vec![3, 1, imi + 2, 7, imi],
            vec![imi + 1],
            vec![0],
        ];
        for indexes in index_sets {
            for reuse_raw in [false, true] {
                let mut md = None;
                let got = encode_replica_request(&borrowed, &indexes, imi, reuse_raw, &mut md);
                let shared = SharedPushRequest {
                    request: Arc::clone(&owned),
                    raw_timeseries: reuse_raw.then(|| Arc::clone(&raw_series)),
                    indexes: indexes.clone().into(),
                    initial_metadata_index: imi,
                    serialized_size: 0,
                };
                let want = if reuse_raw {
                    shared.materialize_prealloc().encode_to_vec()
                } else {
                    shared.materialize().encode_to_vec()
                };
                assert_eq!(
                    got.as_ref(),
                    want.as_slice(),
                    "indexes={indexes:?} raw={reuse_raw}"
                );
            }
        }
    }
}
