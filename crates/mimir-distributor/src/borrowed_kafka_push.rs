//! Zero-allocation Kafka push for ingest storage: validates, hashes and serializes a decoded
//! `BorrowedWriteRequest` straight to Kafka records, without materializing a `WriteRequest`.
//!
//! Ported from the ingest-storage write path in
//! github.com/grafana/mimir/pkg/distributor/distributor.go. Any request the fused pass cannot
//! prove identical to the owned path (relabeling, unsorted labels, exemplars, validation
//! failures, ...) is reported as [`BorrowedFastPath::Fallback`] before any side effect.

use std::cell::RefCell;
use std::sync::Arc;

use mimir_common::errors::ErrorWithStatus;
use mimir_config::LabelValueLengthOverLimitStrategy;
use mimir_proto::cortexpb::{
    histogram::{Count, ZeroCount},
    WriteResponse, MAXIMUM_HISTOGRAM_SCHEMA, MINIMUM_HISTOGRAM_SCHEMA,
    NATIVE_HISTOGRAMS_WITH_CUSTOM_BUCKETS_SCHEMA,
};
use mimir_proto::sharding::shard_by_user;
use mimir_proto::zerocopy::{BorrowedHistogramView, BorrowedWriteRequest};
use mimir_ring::ring::replication_set_tracker::BoxDynError;
use mimir_storage::ingest::{BorrowedPartitionSlice, PreparedPartitionBatch};
use smallvec::SmallVec;

use crate::distributor::{
    fnv1_add_bytes, Distributor, DistributorMetrics, InflightCleanupGuard, PartitionRing,
    PartitionWriter, RequestState,
};
use crate::errors::{
    wrap_deadline_exceeded_push_error, IngestionBurstSizeLimitedError, IngestionRateLimitedError,
    MessageError, RequestRateLimitedError,
};
use crate::push::WriteResponseStats;
use crate::validate::{label_name_bytes_valid, metric_name_bytes_valid};

thread_local! {
    static FAST_KEYS: RefCell<Vec<u32>> = const { RefCell::new(Vec::new()) };
}

const MAX_RETAINED_KEYS: usize = 1 << 20;

pub enum BorrowedFastPath {
    Prepared(PreparedPush),
    /// Classic (gRPC ingester) push, serialized per replica: see `borrowed_classic_push`.
    PreparedClassic(crate::borrowed_classic_push::PreparedClassicPush),
    EarlyReturn(Result<WriteResponse, ErrorWithStatus>),
    Fallback,
}

/// Where a borrowed fast-path push is written once validated and admitted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum FastTarget {
    /// Ingest storage: Kafka records.
    Kafka,
    /// Classic push: one gRPC `Push` per ingester replica.
    Classic,
}

/// Serialized records plus the inflight accounting of the request; dropping it (e.g. when the
/// client disconnects mid-produce) releases the inflight counters.
pub struct PreparedPush {
    batch: PreparedPartitionBatch,
    writer: Arc<dyn PartitionWriter>,
    guard: OwnedInflightGuard,
}

type OwnedInflightGuard = InflightCleanupGuard;

#[inline(always)]
fn varint_len(value: u64) -> usize {
    ((((value | 1).leading_zeros() ^ 63) * 9 + 73) / 64) as usize
}

#[inline(always)]
fn zigzag32(v: i32) -> u64 {
    ((v << 1) ^ (v >> 31)) as u32 as u64
}

#[inline(always)]
fn zigzag64(v: i64) -> u64 {
    ((v << 1) ^ (v >> 63)) as u64
}

/// Size of a length-delimited field with a one-byte key.
#[inline(always)]
fn len_delimited(len: usize) -> usize {
    1 + varint_len(len as u64) + len
}

fn bytes_field(len: usize) -> usize {
    if len == 0 {
        0
    } else {
        len_delimited(len)
    }
}

fn sample_size(value: f64, timestamp_ms: i64) -> usize {
    let mut n = 0;
    if value != 0.0 {
        n += 9;
    }
    if timestamp_ms != 0 {
        n += 1 + varint_len(timestamp_ms as u64);
    }
    n
}

fn span_size(offset: i32, length: u32) -> usize {
    let mut n = 0;
    if offset != 0 {
        n += 1 + varint_len(zigzag32(offset));
    }
    if length != 0 {
        n += 1 + varint_len(length as u64);
    }
    n
}

fn histogram_size(h: &BorrowedHistogramView<'_>) -> usize {
    let mut n = 0;
    match h.count() {
        Some(Count::CountInt(v)) => n += 1 + varint_len(v),
        Some(Count::CountFloat(_)) => n += 9,
        None => {}
    }
    if h.sum() != 0.0 {
        n += 9;
    }
    if h.schema() != 0 {
        n += 1 + varint_len(zigzag32(h.schema()));
    }
    if h.zero_threshold() != 0.0 {
        n += 9;
    }
    match h.zero_count() {
        Some(ZeroCount::ZeroCountInt(v)) => n += 1 + varint_len(v),
        Some(ZeroCount::ZeroCountFloat(_)) => n += 9,
        None => {}
    }
    for spans in [h.negative_spans(), h.positive_spans()] {
        for span in spans {
            n += len_delimited(span_size(span.offset, span.length));
        }
    }
    for deltas in [h.negative_deltas(), h.positive_deltas()] {
        if !deltas.is_empty() {
            let payload: usize = deltas.iter().map(|&d| varint_len(zigzag64(d))).sum();
            n += len_delimited(payload);
        }
    }
    for counts in [h.negative_counts(), h.positive_counts()] {
        if !counts.is_empty() {
            n += len_delimited(counts.len() * 8);
        }
    }
    if h.reset_hint() != 0 {
        n += 1 + varint_len(h.reset_hint() as i64 as u64);
    }
    if h.timestamp() != 0 {
        n += 1 + varint_len(h.timestamp() as u64);
    }
    let custom = h.custom_values();
    if !custom.is_empty() {
        // Field 16 needs a two-byte key.
        n += 1 + len_delimited(custom.len() * 8);
    }
    n
}

fn metadata_size(metric_type: i32, name: &str, help: &str, unit: &str) -> usize {
    let mut n = 0;
    if metric_type != 0 {
        n += 1 + varint_len(metric_type as i64 as u64);
    }
    n += bytes_field(name.len()) + bytes_field(help.len()) + bytes_field(unit.len());
    n
}

#[inline(always)]
fn is_valid_utf8(bytes: &[u8]) -> bool {
    bytes.is_ascii() || std::str::from_utf8(bytes).is_ok()
}

struct FusedStats {
    samples: usize,
    histograms: usize,
    histogram_buckets: usize,
    metadata: usize,
    latest_ts: i64,
    rw1_size: usize,
}

impl Distributor {
    pub fn can_use_borrowed_kafka_fast_path(&self) -> bool {
        self.cfg.ingest_storage_enabled
            && !self.cfg.ingest_storage_send_to_ingesters
            && !self.cfg.compartments_enabled
            && self.reactive_limiter.is_none()
            && self.usage_tracker.is_none()
            && self
                .partition_writer
                .as_ref()
                .is_some_and(|w| w.supports_borrowed_write())
    }

    /// Synchronous half of the borrowed Kafka push: validation, admission and serialization.
    /// Holds no `await`, so callers may keep thread-local borrows while calling it.
    ///
    /// `borrowed.skip_label_validation` / `skip_label_count_validation` are the *effective* flags:
    /// they drive both validation and the serialized Kafka records, so the caller must already
    /// have applied the tenant/header policy to them.
    pub fn prepare_borrowed_kafka_push(
        self: &Arc<Self>,
        user_id: &str,
        borrowed: &BorrowedWriteRequest<'_, '_>,
        is_rw2: bool,
        state: &mut RequestState,
    ) -> BorrowedFastPath {
        self.prepare_borrowed(user_id, borrowed, is_rw2, state, FastTarget::Kafka)
    }

    /// Shared synchronous half of the borrowed fast paths: fused validation, admission, metrics,
    /// then serialization for `target`.
    pub(crate) fn prepare_borrowed(
        self: &Arc<Self>,
        user_id: &str,
        borrowed: &BorrowedWriteRequest<'_, '_>,
        is_rw2: bool,
        state: &mut RequestState,
        target: FastTarget,
    ) -> BorrowedFastPath {
        FAST_KEYS.with(|cell| {
            let mut keys = cell.borrow_mut();
            keys.clear();
            let out =
                self.prepare_borrowed_inner(user_id, borrowed, is_rw2, state, &mut keys, target);
            if keys.capacity() > MAX_RETAINED_KEYS {
                *keys = Vec::new();
            }
            out
        })
    }

    fn prepare_borrowed_inner(
        self: &Arc<Self>,
        user_id: &str,
        borrowed: &BorrowedWriteRequest<'_, '_>,
        is_rw2: bool,
        state: &mut RequestState,
        keys: &mut Vec<u32>,
        target: FastTarget,
    ) -> BorrowedFastPath {
        use BorrowedFastPath::Fallback;

        if self
            .cost_attribution
            .as_ref()
            .and_then(|m| m.sample_tracker(user_id))
            .is_some()
        {
            return Fallback;
        }
        if self
            .ha_dedupe
            .as_ref()
            .is_some_and(|dedupe| dedupe.accept_ha_samples(user_id))
        {
            return Fallback;
        }

        let skip_label_name = borrowed.skip_label_validation;
        let skip_label_count = borrowed.skip_label_count_validation;

        let tl = self.limits.for_tenant(user_id);
        if !tl.drop_labels.is_empty()
            || !tl.metric_relabel_configs.is_empty()
            || tl.merge_duplicate_timeseries
            || tl.label_value_length_over_limit_strategy != LabelValueLengthOverLimitStrategy::Error
            || !tl.blocked_label_names_for_label_value_bytes.is_empty()
            || tl.ingestion_artificial_delay.0 > 0
        {
            return Fallback;
        }
        // Kafka needs a partition ring and writer; checked before any side effect.
        let kafka: Option<(Arc<dyn PartitionRing>, Arc<dyn PartitionWriter>)> = match target {
            FastTarget::Kafka => {
                let rings: Vec<Arc<dyn PartitionRing>> = match &self.ingest_partition_rings {
                    Some(rings) => rings(),
                    None => self.partition_ring.iter().cloned().collect(),
                };
                let Some(ring) = rings.first().cloned() else {
                    return Fallback;
                };
                let Some(writer) = self.partition_writer.clone() else {
                    return Fallback;
                };
                Some((ring, writer))
            }
            FastTarget::Classic => None,
        };

        let scheme = self.limits.name_validation_scheme(user_id);
        let user_hash = shard_by_user(user_id);
        let now_ms = self.now_ms();
        let max_ts = now_ms.saturating_add(tl.creation_grace_period.as_millis());
        let past = tl.past_grace_period.as_millis();
        let ooo = tl.out_of_order_time_window.as_millis();
        let min_ts = if past > 0 {
            Some(now_ms.saturating_sub(past).saturating_sub(ooo))
        } else if tl.enforce_out_of_order_window_on_distributor && ooo > 0 {
            Some(now_ms.saturating_sub(ooo))
        } else {
            None
        };
        let timestamp_ok = |t: i64| t <= max_ts && min_ts.is_none_or(|min| t >= min);
        let utf8_prevalidated = borrowed.is_labels_utf8_validated();
        let max_names = tl.max_label_names_per_series;
        let max_info_names = tl.max_label_names_per_info_series;
        let max_name_len = tl.max_label_name_length;
        let max_value_len = tl.max_label_value_length;
        let bucket_limit = tl.max_native_histogram_buckets;
        let histograms_enabled = tl.native_histograms_ingestion_enabled;

        keys.reserve(borrowed.timeseries_len() + borrowed.metadata_len());
        let mut stats = FusedStats {
            samples: 0,
            histograms: 0,
            histogram_buckets: 0,
            metadata: 0,
            latest_ts: 0,
            rw1_size: 0,
        };

        for ts in borrowed.timeseries() {
            if ts.exemplars().len() > 0 {
                return Fallback;
            }
            let labels = ts.labels();
            let label_count = labels.len();
            if label_count == 0 {
                return Fallback;
            }
            let mut h = user_hash;
            let mut prev: &[u8] = &[];
            let mut has_metric_name = false;
            let mut is_info = false;
            let mut series_size = 0usize;
            for label in labels {
                if label.value.is_empty() || prev >= label.name {
                    return Fallback;
                }
                prev = label.name;
                if skip_label_name {
                    if !utf8_prevalidated && !is_valid_utf8(label.name) {
                        return Fallback;
                    }
                } else if !label_name_bytes_valid(scheme, label.name) {
                    return Fallback;
                }
                if label.name.len() as i64 > max_name_len
                    || label.value.len() as i64 > max_value_len
                {
                    return Fallback;
                }
                if !utf8_prevalidated && !is_valid_utf8(label.value) {
                    return Fallback;
                }
                if label.name == b"__name__" {
                    if !metric_name_bytes_valid(scheme, label.value) {
                        return Fallback;
                    }
                    has_metric_name = true;
                    is_info = label.value.ends_with(b"_info");
                }
                h = fnv1_add_bytes(fnv1_add_bytes(h, label.name), label.value);
                let pair = len_delimited(label.name.len()) + len_delimited(label.value.len());
                series_size += len_delimited(pair);
            }
            if !has_metric_name {
                return Fallback;
            }
            if !skip_label_count
                && label_count as i64 > max_names
                && (!is_info || label_count as i64 > max_info_names)
            {
                return Fallback;
            }

            let samples = ts.samples();
            let mut prev_ts = None::<i64>;
            for sample in samples {
                if prev_ts.is_some_and(|p| p >= sample.timestamp_ms)
                    || !timestamp_ok(sample.timestamp_ms)
                {
                    return Fallback;
                }
                prev_ts = Some(sample.timestamp_ms);
                stats.latest_ts = stats.latest_ts.max(sample.timestamp_ms);
                series_size += len_delimited(sample_size(sample.value, sample.timestamp_ms));
            }
            stats.samples += samples.len();

            let histograms = ts.histograms();
            if histograms.len() > 0 && !histograms_enabled {
                return Fallback;
            }
            let mut prev_ts = None::<i64>;
            let mut histogram_count = 0usize;
            for histogram in histograms {
                let t = histogram.timestamp();
                if prev_ts.is_some_and(|p| p >= t) || !timestamp_ok(t) {
                    return Fallback;
                }
                prev_ts = Some(t);
                let schema = histogram.schema();
                if (!(MINIMUM_HISTOGRAM_SCHEMA..=MAXIMUM_HISTOGRAM_SCHEMA).contains(&schema))
                    && schema != NATIVE_HISTOGRAMS_WITH_CUSTOM_BUCKETS_SCHEMA
                {
                    return Fallback;
                }
                let buckets = histogram.positive_counts().len()
                    + histogram.negative_counts().len()
                    + histogram.positive_deltas().len()
                    + histogram.negative_deltas().len();
                if bucket_limit > 0 && buckets as i64 > bucket_limit {
                    return Fallback;
                }
                stats.histogram_buckets += buckets;
                stats.latest_ts = stats.latest_ts.max(t);
                series_size += len_delimited(histogram_size(&histogram));
                histogram_count += 1;
            }
            stats.histograms += histogram_count;

            let created = ts.created_timestamp();
            if created != 0 {
                series_size += 1 + varint_len(created as u64);
            }
            let charged_series_size = if !is_rw2 && self.timeseries_unmarshal_caching_enabled() {
                ts.raw_bytes().map_or(series_size, <[u8]>::len)
            } else {
                series_size
            };
            stats.rw1_size += len_delimited(charged_series_size);
            keys.push(h);
        }
        let initial_metadata_index = keys.len();

        let validate_metadata = self.metrics.metadata_validation.is_some();
        for m in borrowed.metadata() {
            if validate_metadata {
                let max = tl.max_metadata_length;
                if (tl.enforce_metadata_metric_name && m.metric_family_name.is_empty())
                    || m.help.len() as i64 > max
                    || m.metric_family_name.len() as i64 > max
                    || m.unit.len() as i64 > max
                {
                    return Fallback;
                }
            }
            keys.push(fnv1_add_bytes(user_hash, m.metric_family_name.as_bytes()));
            stats.metadata += 1;
            stats.rw1_size += len_delimited(metadata_size(
                m.metric_type,
                m.metric_family_name,
                m.help,
                m.unit,
            ));
        }

        if borrowed.source != 0 {
            stats.rw1_size += 1 + varint_len(borrowed.source as i64 as u64);
        }
        if skip_label_name {
            stats.rw1_size += 3;
        }
        if skip_label_count {
            stats.rw1_size += 3;
        }

        // Admission, in the order of push_with_state_inner / push_inner.
        if let Err(err) = self.start_push_request(state, 0) {
            return BorrowedFastPath::EarlyReturn(Err(self.handle_push_error(err.as_ref())));
        }
        state.claim_inflight_cleanup();
        let guard = OwnedInflightGuard::new(self, state);
        if let Err(err) = self.check_write_request_size(state, stats.rw1_size as i64) {
            drop(guard);
            return BorrowedFastPath::EarlyReturn(Err(self.handle_push_error(err.as_ref())));
        }
        if !self
            .request_rate_limiter
            .allow_n(std::time::Instant::now(), user_id, 1)
        {
            DistributorMetrics::inc(
                &self.metrics.discarded_requests_rate_limited,
                &[user_id],
                1.0,
            );
            let err = RequestRateLimitedError::new(tl.request_rate, tl.request_burst_size);
            drop(guard);
            return BorrowedFastPath::EarlyReturn(Err(self.handle_push_error(&err)));
        }

        let total_samples = stats.samples + stats.histograms;
        state.write_response_stats = Some(WriteResponseStats {
            samples: stats.samples as i64,
            histograms: stats.histograms as i64,
            exemplars: 0,
        });
        let release = |guard: OwnedInflightGuard, _state: &mut RequestState| {
            drop(guard);
        };

        let m = &*self.metrics;
        let pt = m.per_tenant_metrics(user_id);
        // Go increments receivedRequests in prePushValidationMiddleware, before validation
        // and rate limiting.
        if let Some(c) = pt.received_requests(m) {
            c.inc();
        }
        if let Some(c) = pt.incoming_requests(m, is_rw2) {
            c.inc();
        }
        if let Some(c) = pt.incoming_samples(m) {
            c.inc_by(total_samples as f64);
        }
        if let Some(c) = pt.incoming_exemplars(m) {
            c.inc_by(0.0);
        }
        if let Some(c) = pt.incoming_metadata(m) {
            c.inc_by(stats.metadata as f64);
        }
        if let Some(h) = pt.incoming_samples_per_request(m) {
            h.observe(stats.samples as f64);
        }
        if let Some(h) = pt.incoming_exemplars_per_request(m) {
            h.observe(0.0);
        }

        if stats.latest_ts > 0 {
            if let Some(g) = pt.latest_seen_sample_timestamp_per_user(m) {
                g.set(stats.latest_ts as f64 / 1000.0);
            }
        }
        let labels_histogram = m
            .labels_histogram
            .as_ref()
            .map(|h| h.with_label_values(&[]));
        let sample_delay = pt.sample_delay(m);
        if labels_histogram.is_some() || sample_delay.is_some() {
            for ts in borrowed.timeseries() {
                if let Some(h) = &labels_histogram {
                    h.observe(ts.labels().len() as f64);
                }
                if let Some(d) = sample_delay {
                    for s in ts.samples() {
                        d.observe((now_ms - s.timestamp_ms) as f64 / 1000.0);
                    }
                    for h in ts.histograms() {
                        d.observe((now_ms - h.timestamp()) as f64 / 1000.0);
                    }
                }
            }
        }

        if total_samples == 0 && stats.metadata == 0 {
            release(guard, state);
            return BorrowedFastPath::EarlyReturn(Ok(WriteResponse::default()));
        }

        let total = total_samples + stats.metadata;
        let now = std::time::Instant::now();
        if !self.ingestion_rate_limiter.allow_n(now, user_id, total) {
            let group = if tl.separate_metrics_group_label.is_empty() {
                String::new()
            } else {
                borrowed
                    .timeseries()
                    .next()
                    .and_then(|ts| {
                        ts.labels()
                            .find(|l| l.name == tl.separate_metrics_group_label.as_bytes())
                            .map(|l| std::str::from_utf8(l.value).unwrap_or_default().to_string())
                    })
                    .unwrap_or_default()
            };
            DistributorMetrics::inc(
                &m.discarded_samples_rate_limited,
                &[user_id, group.as_str()],
                total_samples as f64,
            );
            DistributorMetrics::inc(&m.discarded_exemplars_rate_limited, &[user_id], 0.0);
            DistributorMetrics::inc(
                &m.discarded_metadata_rate_limited,
                &[user_id],
                stats.metadata as f64,
            );
            let burst = self.ingestion_rate_limiter.burst(now, user_id) as i64;
            let err: BoxDynError = if total as i64 > burst {
                Arc::new(IngestionBurstSizeLimitedError::new(burst, total as i64))
            } else {
                Arc::new(IngestionRateLimitedError::new(tl.ingestion_rate, burst))
            };
            release(guard, state);
            return BorrowedFastPath::EarlyReturn(Err(self.handle_push_error(err.as_ref())));
        }
        self.ingestion_rate.add(total as i64);

        if let Some(c) = pt.received_samples(m) {
            c.inc_by(total_samples as f64);
        }
        if let Some(c) = pt.received_native_histogram_samples(m) {
            c.inc_by(stats.histograms as f64);
        }
        if let Some(c) = pt.received_native_histogram_buckets(m) {
            c.inc_by(stats.histogram_buckets as f64);
        }
        if let Some(c) = pt.received_exemplars(m) {
            c.inc_by(0.0);
        }
        if let Some(c) = pt.received_metadata(m) {
            c.inc_by(stats.metadata as f64);
        }
        if let Some(c) = pt.received_bytes(m) {
            let req_size = if state.uncompressed_body_size > 0 {
                state.uncompressed_body_size
            } else {
                stats.rw1_size
            };
            c.inc_by(req_size as f64);
        }

        let Some((ring, writer)) = kafka else {
            return self.prepare_classic_tail(
                user_id,
                borrowed,
                is_rw2,
                &tl,
                keys,
                initial_metadata_index,
                guard,
                state,
            );
        };
        let shard_size = tl
            .effective_ingestion_partitions_tenant_write_shard_size()
            .max(0) as usize;
        let batch_ring = match ring.active_partition_batch_ring(user_id, shard_size) {
            Ok(ring) => ring,
            Err(err) => {
                release(guard, state);
                return BorrowedFastPath::EarlyReturn(Err(
                    self.handle_push_error(&MessageError(err))
                ));
            }
        };
        let partition_keys = match batch_ring.get_keys_by_partition(None, keys) {
            Ok(keys) => keys,
            Err(err) => {
                let wrapped = crate::errors::wrap_push_error(
                    "send data to partitions",
                    Arc::new(MessageError(err.to_string())),
                );
                release(guard, state);
                return BorrowedFastPath::EarlyReturn(
                    Err(self.handle_push_error(wrapped.as_ref())),
                );
            }
        };
        let slices: SmallVec<[BorrowedPartitionSlice<'_>; 16]> = partition_keys
            .iter()
            .map(|pk| BorrowedPartitionSlice {
                partition_id: pk.partition_id,
                indexes: &pk.indexes,
            })
            .collect();
        let topic = ring.topic();
        let preserve_raw_rw1 = !is_rw2
            && self.timeseries_unmarshal_caching_enabled()
            && tl.max_global_exemplars_per_user > 0;
        match writer.prepare_borrowed_partitions_with_raw(
            &topic,
            user_id,
            borrowed,
            &slices,
            initial_metadata_index,
            true,
            preserve_raw_rw1,
        ) {
            Ok(batch) => BorrowedFastPath::Prepared(PreparedPush {
                batch,
                writer: Arc::clone(&writer),
                guard,
            }),
            Err(err) => {
                release(guard, state);
                BorrowedFastPath::EarlyReturn(Err(self.map_partitions_write_error(err)))
            }
        }
    }

    fn map_partitions_write_error(&self, err: BoxDynError) -> ErrorWithStatus {
        let err = crate::errors::wrap_partitions_push_error_arc(err);
        let err = wrap_deadline_exceeded_push_error(Box::new(err));
        let wrapped = crate::errors::wrap_push_error("send data to partitions", Arc::from(err));
        self.handle_push_error(wrapped.as_ref())
    }

    /// Asynchronous half of the borrowed Kafka push: produces the prepared records.
    pub async fn finish_borrowed_kafka_push(
        &self,
        prepared: PreparedPush,
        _state: &mut RequestState,
    ) -> Result<WriteResponse, ErrorWithStatus> {
        let PreparedPush {
            batch,
            writer,
            guard,
        } = prepared;
        let result = writer
            .produce_prepared_batch(batch, Some(self.partitions_write_timeout()))
            .await
            .map(|()| WriteResponse::default())
            .map_err(|err| self.map_partitions_write_error(err));
        drop(guard);
        result
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::time::{Duration, UNIX_EPOCH};

    use axum::body::Body;
    use axum::http::Request;
    use mimir_config::LimitsConfig;
    use mimir_proto::cortexpb::{
        histogram, BucketSpan, Histogram, LabelPair, MetricMetadata, TimeSeries, WriteRequest,
    };
    use mimir_proto::zerocopy::{
        decode_write_request, from_write_request_to_rw2, DecodeOptions, WriteRequestScratch,
    };
    use mimir_storage::ingest::{
        KafkaProducer, KafkaProducerClient, ProducerError, Writer, WriterOptions, WriterRecord,
    };
    use prost::Message;

    use super::*;
    use crate::distributor::PartitionWriteRequestOwned;
    use crate::distributor_test_support::{
        generate_test_histogram, make_timeseries, make_write_request, prepare_default_limits,
        prepare_with_partition, PrepConfig,
    };
    use crate::http_server::HttpPushHandler;
    use crate::partition_writer::KafkaPartitionWriter;
    use crate::push::{PushMetrics, RetryConfig};

    const NOW_MS: i64 = 1_700_000_000_000;

    struct CapturingBroker(Arc<Mutex<Vec<WriterRecord>>>);

    impl KafkaProducerClient for CapturingBroker {
        fn produce(
            &self,
            mut record: WriterRecord,
            on_done: Box<dyn FnOnce(WriterRecord, Result<i64, ProducerError>) + Send>,
        ) {
            record.offset = 1;
            self.0.lock().expect("records").push(record.clone());
            on_done(record, Ok(1));
        }
        fn buffered_produce_bytes(&self) -> i64 {
            0
        }
        fn buffered_produce_records(&self) -> i64 {
            0
        }
        fn close(&self) {}
    }

    /// Same Kafka writer, but without borrowed-write support: forces the owned path.
    struct OwnedOnlyWriter(KafkaPartitionWriter);

    impl PartitionWriter for OwnedOnlyWriter {
        fn write_partitions<'a>(
            &'a self,
            topic: &'a str,
            tenant_id: &'a str,
            requests: Vec<PartitionWriteRequestOwned>,
            timeout: Option<Duration>,
        ) -> futures::future::BoxFuture<'a, Result<(), BoxDynError>> {
            self.0.write_partitions(topic, tenant_id, requests, timeout)
        }
    }

    struct Harness {
        distributor: Arc<Distributor>,
        registry: prometheus::Registry,
        records: Arc<Mutex<Vec<WriterRecord>>>,
    }

    fn harness(fast: bool, tweak: impl FnOnce(&mut LimitsConfig)) -> Harness {
        let mut limits = prepare_default_limits();
        tweak(&mut limits);
        let mut prepared = prepare_with_partition(
            PrepConfig {
                limits,
                ..Default::default()
            },
            4,
            1,
            true,
        );
        let prepared = prepared.remove(0);
        let mut distributor = prepared.distributor;
        distributor.cfg.ingest_storage_send_to_ingesters = false;
        distributor.now = Arc::new(|| UNIX_EPOCH + Duration::from_millis(NOW_MS as u64));
        let records = Arc::new(Mutex::new(Vec::new()));
        let producer = KafkaProducer::new(Arc::new(CapturingBroker(Arc::clone(&records))), 0, None);
        let kafka_cfg = mimir_config::KafkaConfig {
            address: mimir_config::StringSliceCSV(vec!["127.0.0.1:9".into()]),
            topic: "ingest".into(),
            ..Default::default()
        };
        let writer = Writer::new(kafka_cfg, None, WriterOptions::default())
            .expect("writer")
            .with_producer(producer);
        let kafka = KafkaPartitionWriter::new(Arc::new(writer));
        distributor.partition_writer = Some(if fast {
            Arc::new(kafka)
        } else {
            Arc::new(OwnedOnlyWriter(kafka))
        });
        Harness {
            distributor: Arc::new(distributor),
            registry: prepared.registry,
            records,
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

    type RecordKey = (i32, Vec<u8>, Vec<u8>, Vec<(String, Vec<u8>)>);

    #[derive(Debug, PartialEq)]
    struct Outcome {
        status: u16,
        headers: Vec<(String, String)>,
        body: String,
        records: Vec<RecordKey>,
        metrics: Vec<String>,
    }

    fn metrics_snapshot(registry: &prometheus::Registry) -> Vec<String> {
        let mut out = Vec::new();
        for family in registry.gather() {
            let name = family.get_name();
            if name.contains("ingestion_rate_samples_per_second")
                || name.contains("instance_limits")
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

    async fn push(h: &Harness, raw: &[u8], rw2: bool) -> Outcome {
        let handler = HttpPushHandler {
            distributor: Arc::clone(&h.distributor),
            metrics: Arc::new(PushMetrics::new(None)),
            retry: RetryConfig::default(),
            max_request_size: 1024 * 1024,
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
        let mut records: Vec<RecordKey> = h
            .records
            .lock()
            .expect("records")
            .iter()
            .map(|r| {
                (
                    r.partition,
                    r.key.to_vec(),
                    r.value.to_vec(),
                    r.headers
                        .iter()
                        .map(|(k, v)| (k.clone(), v.to_vec()))
                        .collect::<Vec<_>>(),
                )
            })
            .collect();
        records.sort();
        Outcome {
            status,
            headers,
            body: String::from_utf8_lossy(&body).into_owned(),
            records,
            metrics: metrics_snapshot(&h.registry),
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Kind {
        Prepared,
        EarlyOk,
        EarlyErr,
        Fallback,
    }

    /// Runs only the synchronous half; also returns the request state and the owned request.
    fn classify(
        h: &Harness,
        raw: &[u8],
        rw2: bool,
        skip_name: bool,
        skip_count: bool,
    ) -> (Kind, RequestState, WriteRequest) {
        let mut scratch = WriteRequestScratch::new();
        let opts = if rw2 {
            DecodeOptions::rw2()
        } else {
            DecodeOptions::classic()
        };
        let mut borrowed = decode_write_request(raw, opts, &mut scratch).expect("decode");
        borrowed.skip_label_validation = skip_name;
        borrowed.skip_label_count_validation = skip_count;
        let owned = borrowed.to_owned_write_request();
        let mut state = RequestState {
            unmarshal_from_rw2: rw2,
            ..Default::default()
        };
        let kind = match h
            .distributor
            .prepare_borrowed_kafka_push("tenant-a", &borrowed, rw2, &mut state)
        {
            BorrowedFastPath::Prepared(_) | BorrowedFastPath::PreparedClassic(_) => Kind::Prepared,
            BorrowedFastPath::EarlyReturn(Ok(_)) => Kind::EarlyOk,
            BorrowedFastPath::EarlyReturn(Err(_)) => Kind::EarlyErr,
            BorrowedFastPath::Fallback => Kind::Fallback,
        };
        (kind, state, owned)
    }

    /// Pushes through the borrowed fast path and the owned path and demands identical results.
    async fn assert_parity(
        name: &str,
        req: &WriteRequest,
        rw2: bool,
        expected: Kind,
        tweak: impl Fn(&mut LimitsConfig) + Copy,
    ) -> Outcome {
        let raw = wire(req, rw2);
        let fast = harness(true, tweak);
        assert!(fast.distributor.can_use_borrowed_kafka_fast_path());
        let probe = harness(true, tweak);
        let (kind, _, _) = classify(&probe, &raw, rw2, false, false);
        assert_eq!(kind, expected, "{name}: classification");
        let slow = harness(false, tweak);
        assert!(!slow.distributor.can_use_borrowed_kafka_fast_path());
        let fast_out = push(&fast, &raw, rw2).await;
        let slow_out = push(&slow, &raw, rw2).await;
        assert_eq!(fast_out, slow_out, "{name}: fast vs owned path");
        for h in [&fast, &slow] {
            assert_eq!(
                h.distributor
                    .inflight_push_requests
                    .load(std::sync::atomic::Ordering::SeqCst),
                0,
                "{name}: inflight requests leaked"
            );
            assert_eq!(
                h.distributor
                    .inflight_push_requests_bytes
                    .load(std::sync::atomic::Ordering::SeqCst),
                0,
                "{name}: inflight bytes leaked"
            );
        }
        fast_out
    }

    fn base_request(histograms: bool, metadata: usize) -> WriteRequest {
        make_write_request(NOW_MS - 1000, 12, metadata, histograms, false, "foo")
    }

    fn no_tweak(_: &mut LimitsConfig) {}

    #[tokio::test]
    async fn rw1_float_matches_owned_path() {
        let out = assert_parity(
            "rw1 float",
            &base_request(false, 0),
            false,
            Kind::Prepared,
            no_tweak,
        )
        .await;
        assert_eq!(out.status, 200, "{out:?}");
        assert!(!out.records.is_empty());
    }

    #[tokio::test]
    async fn disallowed_skip_label_validation_is_not_persisted_to_kafka() {
        for rw2 in [false, true] {
            let mut skipping = base_request(false, 0);
            skipping.skip_label_validation = true;
            skipping.skip_label_count_validation = true;
            let plain = base_request(false, 0);

            let got = assert_parity("skip flags", &skipping, rw2, Kind::Prepared, no_tweak).await;
            assert_eq!(got.status, 200, "{got:?}");
            assert!(!got.records.is_empty());

            let h = harness(true, no_tweak);
            let want = push(&h, &wire(&plain, rw2), rw2).await;
            assert_eq!(
                got.records, want.records,
                "rw2={rw2}: records must not carry skip flags"
            );
        }
    }

    #[tokio::test]
    async fn rw1_float_with_metadata_matches_owned_path() {
        let out = assert_parity(
            "rw1 metadata",
            &base_request(false, 3),
            false,
            Kind::Prepared,
            no_tweak,
        )
        .await;
        assert_eq!(out.status, 200, "{out:?}");
    }

    #[tokio::test]
    async fn rw2_float_with_metadata_stays_on_fast_path() {
        let out = assert_parity(
            "rw2 float",
            &base_request(false, 3),
            true,
            Kind::Prepared,
            no_tweak,
        )
        .await;
        assert_eq!(out.status, 200, "{out:?}");
        let header = |name: &str| {
            out.headers
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.clone())
        };
        assert_eq!(
            header(crate::push::RW20_WRITTEN_SAMPLES_HEADER).as_deref(),
            Some("12")
        );
        assert_eq!(
            header(crate::push::RW20_WRITTEN_HISTOGRAMS_HEADER).as_deref(),
            Some("0")
        );
        assert_eq!(
            header(crate::push::RW20_WRITTEN_EXEMPLARS_HEADER).as_deref(),
            Some("0")
        );
    }

    #[tokio::test]
    async fn rw1_native_histograms_match_owned_path() {
        let mut req = base_request(true, 0);
        for ts in &mut req.timeseries {
            ts.samples.clear();
        }
        let out = assert_parity("rw1 histograms", &req, false, Kind::Prepared, no_tweak).await;
        assert_eq!(out.status, 200, "{out:?}");
    }

    #[tokio::test]
    async fn rw2_native_histograms_with_metadata_match_owned_path() {
        let mut req = base_request(true, 2);
        req.metadata[0].r#type = 3;
        req.metadata[0].unit = "seconds".to_string();
        let out = assert_parity("rw2 histograms", &req, true, Kind::Prepared, no_tweak).await;
        assert_eq!(out.status, 200, "{out:?}");
        let histograms = out
            .headers
            .iter()
            .find(|(k, _)| k == crate::push::RW20_WRITTEN_HISTOGRAMS_HEADER)
            .map(|(_, v)| v.as_str());
        assert_eq!(histograms, Some("12"));
    }

    #[tokio::test]
    async fn requests_needing_cleanup_fall_back_and_match() {
        for rw2 in [false, true] {
            let mut unsorted = base_request(false, 0);
            unsorted.timeseries[0].labels.reverse();
            assert_parity("unsorted", &unsorted, rw2, Kind::Fallback, no_tweak).await;

            let mut invalid = base_request(false, 0);
            invalid.timeseries[1]
                .labels
                .push(LabelPair::from_strs("zz-bad", "v"));
            let out = assert_parity("invalid label", &invalid, rw2, Kind::Fallback, no_tweak).await;
            assert_eq!(out.status, 400, "{out:?}");

            let mut empty_value = base_request(false, 0);
            empty_value.timeseries[2]
                .labels
                .push(LabelPair::from_strs("zzz", ""));
            assert_parity("empty value", &empty_value, rw2, Kind::Fallback, no_tweak).await;

            let mut duplicate = base_request(false, 0);
            let first = duplicate.timeseries[0].labels[1].clone();
            duplicate.timeseries[0].labels.insert(1, first);
            assert_parity("duplicate", &duplicate, rw2, Kind::Fallback, no_tweak).await;

            let mut exemplar = base_request(false, 0);
            exemplar.timeseries[0].exemplars =
                make_write_request(NOW_MS - 1000, 1, 0, false, true, "e")
                    .timeseries
                    .remove(0)
                    .exemplars;
            assert_parity("exemplar", &exemplar, rw2, Kind::Fallback, no_tweak).await;

            let mut future = base_request(false, 0);
            future.timeseries[0].samples[0].timestamp_ms = NOW_MS + 3_600_000;
            assert_parity("future", &future, rw2, Kind::Fallback, no_tweak).await;

            let mut unsorted_samples = base_request(false, 0);
            unsorted_samples.timeseries[0].samples = vec![
                mimir_proto::cortexpb::Sample {
                    value: 1.0,
                    timestamp_ms: NOW_MS - 10,
                },
                mimir_proto::cortexpb::Sample {
                    value: 2.0,
                    timestamp_ms: NOW_MS - 20,
                },
            ];
            assert_parity(
                "ooo samples",
                &unsorted_samples,
                rw2,
                Kind::Fallback,
                no_tweak,
            )
            .await;

            let too_many = base_request(false, 0);
            assert_parity("too many labels", &too_many, rw2, Kind::Fallback, |l| {
                l.max_label_names_per_series = 2;
            })
            .await;
        }
    }

    #[tokio::test]
    async fn tenant_policies_fall_back() {
        let req = base_request(false, 0);
        assert_parity("merge", &req, false, Kind::Fallback, |l| {
            l.merge_duplicate_timeseries = true
        })
        .await;
        assert_parity("drop labels", &req, false, Kind::Fallback, |l| {
            l.drop_labels = vec!["bar".into()]
        })
        .await;
        assert_parity(
            "histograms disabled",
            &base_request(true, 0),
            false,
            Kind::Fallback,
            |l| l.native_histograms_ingestion_enabled = false,
        )
        .await;
    }

    #[tokio::test]
    async fn rate_limited_requests_return_early_and_match() {
        let req = base_request(false, 2);
        for rw2 in [false, true] {
            let out = assert_parity("ingestion rate", &req, rw2, Kind::EarlyErr, |l| {
                l.ingestion_rate = 1.0;
                l.ingestion_burst_size = 1;
            })
            .await;
            assert_eq!(out.status, 429, "{out:?}");
            assert!(out.records.is_empty());
            let limit = |l: &mut LimitsConfig| {
                l.request_rate = 0.001;
                l.request_burst_size = 1;
            };
            let raw = wire(&req, rw2);
            let fast = harness(true, limit);
            let slow = harness(false, limit);
            let mut last = Vec::new();
            for h in [&fast, &slow] {
                let first = push(h, &raw, rw2).await;
                assert_eq!(first.status, 200, "{first:?}");
                last.push(push(h, &raw, rw2).await);
            }
            assert_eq!(last[0].status, 429, "{:?}", last[0]);
            assert_eq!(last[0], last[1], "request rate: fast vs owned path");
        }
    }

    #[tokio::test]
    async fn empty_request_returns_early_and_matches() {
        for rw2 in [false, true] {
            let out = assert_parity(
                "empty",
                &WriteRequest::default(),
                rw2,
                Kind::EarlyOk,
                no_tweak,
            )
            .await;
            assert_eq!(out.status, 200);
            let mut no_samples = base_request(false, 0);
            for ts in &mut no_samples.timeseries {
                ts.samples.clear();
            }
            assert_parity("no samples", &no_samples, rw2, Kind::EarlyOk, no_tweak).await;
        }
    }

    #[tokio::test]
    async fn rw1_size_accounting_matches_prost() {
        let mut req = WriteRequest::default();
        let mut hist_custom = generate_test_histogram(NOW_MS - 5, 3, false);
        hist_custom.schema = -53;
        hist_custom.custom_values = vec![1.0, 2.5, 10.0];
        hist_custom.reset_hint = 3;
        let hist_zero = Histogram {
            schema: 0,
            sum: 0.0,
            zero_threshold: 0.0,
            count: Some(histogram::Count::CountInt(0)),
            zero_count: Some(histogram::ZeroCount::ZeroCountFloat(0.0)),
            positive_spans: vec![
                BucketSpan {
                    offset: -3,
                    length: 0,
                },
                BucketSpan {
                    offset: 0,
                    length: 300,
                },
            ],
            positive_deltas: vec![-1, 1 << 40, 0, -(1 << 33)],
            timestamp: NOW_MS - 1,
            ..Default::default()
        };
        let mut series = make_timeseries(
            &[("__name__", "zero_series"), ("a", "b")],
            &[(0, 0.0)],
            &[],
            &[],
        );
        series.created_timestamp = 12345;
        req.timeseries.push(series);
        req.timeseries.push(make_timeseries(
            &[("__name__", "h_info"), ("l", "v")],
            &[],
            &[],
            &[
                hist_custom,
                hist_zero,
                generate_test_histogram(NOW_MS, 1, true),
            ],
        ));
        req.timeseries.push(make_timeseries(
            &[("__name__", "big"), ("long", &"x".repeat(200))],
            &[(NOW_MS - 3, -1.5), (NOW_MS - 2, f64::NAN), (NOW_MS, 1e300)],
            &[],
            &[],
        ));
        req.timeseries.push(TimeSeries {
            labels: vec![LabelPair::from_strs("__name__", "no_samples")],
            ..Default::default()
        });
        req.metadata = vec![
            MetricMetadata {
                r#type: 0,
                metric_family_name: "m0".into(),
                help: String::new(),
                unit: String::new(),
            },
            MetricMetadata {
                r#type: 7,
                metric_family_name: "m1".into(),
                help: "h".repeat(300),
                unit: "u".into(),
            },
        ];
        req.source = 2;
        for rw2 in [false, true] {
            for (skip_name, skip_count) in
                [(false, false), (true, false), (false, true), (true, true)]
            {
                let h = harness(true, no_tweak);
                let raw = wire(&req, rw2);
                let (kind, state, owned) = classify(&h, &raw, rw2, skip_name, skip_count);
                assert_eq!(
                    kind,
                    Kind::Prepared,
                    "rw2={rw2} skip={skip_name}/{skip_count}"
                );
                assert_eq!(
                    state.write_request_size,
                    owned.encoded_len() as i64,
                    "rw2={rw2} skip={skip_name}/{skip_count}"
                );
            }
        }
    }

    #[test]
    fn fnv1_add_bytes_matches_hash_add_32() {
        let data: Vec<u8> = (0..64u32).map(|i| (i * 37 + 11) as u8).collect();
        for len in 0..=64 {
            for seed in [
                0u32,
                1,
                mimir_proto::sharding::FNV_OFFSET_32,
                u32::MAX,
                0xdead_beef,
            ] {
                assert_eq!(
                    fnv1_add_bytes(seed, &data[..len]),
                    mimir_proto::sharding::hash_add_32(seed, &data[..len]),
                    "len={len}"
                );
            }
        }
    }

    #[test]
    fn varint_len_matches_prost() {
        for v in [
            0u64,
            1,
            127,
            128,
            16383,
            16384,
            u32::MAX as u64,
            1 << 35,
            1 << 56,
            u64::MAX,
        ] {
            assert_eq!(varint_len(v), prost::encoding::encoded_len_varint(v), "{v}");
        }
    }

    #[test]
    fn delete_user_metrics_evicts_per_tenant_cache() {
        let registry = prometheus::Registry::new();
        let metrics = DistributorMetrics::new(Some(&registry));
        let first = metrics.per_tenant_metrics("u1");
        assert!(Arc::ptr_eq(&first, &metrics.per_tenant_metrics("u1")));
        first
            .incoming_samples(&metrics)
            .expect("counter")
            .inc_by(5.0);
        first
            .incoming_requests(&metrics, true)
            .expect("counter")
            .inc();
        let count = || {
            metrics_snapshot(&registry)
                .iter()
                .filter(|l| l.contains("user=u1"))
                .count()
        };
        assert_eq!(count(), 2);
        metrics.delete_user_metrics("u1");
        assert_eq!(count(), 0);
        let second = metrics.per_tenant_metrics("u1");
        assert!(!Arc::ptr_eq(&first, &second));
        assert_eq!(
            second.incoming_samples(&metrics).expect("counter").get(),
            0.0
        );
        assert_eq!(count(), 1);
    }

    #[tokio::test]
    async fn borrowed_fast_path_early_failure_releases_inflight() {
        let h = harness(true, no_tweak);
        let raw = wire(&base_request(false, 0), false);
        let mut scratch = WriteRequestScratch::new();
        let borrowed =
            decode_write_request(&raw, DecodeOptions::classic(), &mut scratch).expect("decode");
        let mut state = RequestState {
            unmarshal_from_rw2: false,
            ..Default::default()
        };
        h.distributor
            .start_push_request(&mut state, 64)
            .expect("admit");
        state.claim_inflight_cleanup();
        struct RejectWriter;
        impl PartitionWriter for RejectWriter {
            fn write_partitions<'a>(
                &'a self,
                _: &'a str,
                _: &'a str,
                _: Vec<PartitionWriteRequestOwned>,
                _: Option<Duration>,
            ) -> futures::future::BoxFuture<'a, Result<(), BoxDynError>> {
                Box::pin(async { Ok(()) })
            }

            fn supports_borrowed_write(&self) -> bool {
                true
            }

            fn prepare_borrowed_partitions_with_raw(
                &self,
                _: &str,
                _: &str,
                _: &mimir_proto::zerocopy::BorrowedWriteRequest<'_, '_>,
                _: &[mimir_storage::ingest::BorrowedPartitionSlice<'_>],
                _: usize,
                _: bool,
                _: bool,
            ) -> Result<mimir_storage::ingest::PreparedPartitionBatch, BoxDynError> {
                Err(Arc::new(MessageError("early failure".into())))
            }
        }
        let mut distributor = (*h.distributor).clone();
        distributor.partition_writer = Some(Arc::new(RejectWriter));
        let h = Harness {
            distributor: Arc::new(distributor),
            registry: h.registry,
            records: h.records,
        };
        let step = h
            .distributor
            .prepare_borrowed_kafka_push("tenant-a", &borrowed, false, &mut state);
        match step {
            BorrowedFastPath::EarlyReturn(_) => {}
            BorrowedFastPath::Prepared(_) | BorrowedFastPath::PreparedClassic(_) => {
                panic!("writer must reject preparation")
            }
            BorrowedFastPath::Fallback => panic!("fast path fell back"),
        }
        for _ in 0..2 {
            h.distributor.finish_push_request(&state);
            assert_eq!(
                h.distributor
                    .inflight_push_requests
                    .load(std::sync::atomic::Ordering::SeqCst),
                0
            );
            assert_eq!(
                h.distributor
                    .inflight_push_requests_bytes
                    .load(std::sync::atomic::Ordering::SeqCst),
                0
            );
        }
    }
}
