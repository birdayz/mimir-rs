//! Block-builder per-tenant TSDB construction and block upload.
//!
//! Ported from github.com/grafana/mimir/pkg/blockbuilder/tsdb.go

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::config::BlockBuilderConfig;
use mimir_config::{BlocksStorageConfig, Overrides};
use mimir_proto::cortexpb::{self, Histogram as ProtoHistogram};
use mimir_proto::zerocopy::{BorrowedHistogramView, BorrowedWriteRequest};
use mimir_storage::shipper::{
    BlockMeta as ShipperBlockMeta, SourceType, ThanosMeta as ShipperThanosMeta,
};
use mimir_storage::{BlockStats, BucketClient, Shipper, ShipperMetrics};
use mimir_tsdb::block::{BlockMeta, BlockMetaCompaction};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, Histogram, HistogramSpan};
use mimir_tsdb::db::{Tsdb, TsdbOptions};
use mimir_tsdb::head::{HeadError, HeadOptions, SeriesLifecycleCallback};
use mimir_tsdb::labels::Labels;
use parking_lot::Mutex;
use tracing::{debug, error, info, warn};

use crate::blockbuilder::metrics::TsdbBuilderMetrics;

pub const ERR_MAX_IN_MEMORY_SERIES_REACHED: &str = "max series for user reached";

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct TsdbTenant {
    pub partition_id: i32,
    pub tenant_id: String,
}

pub struct UserTsdb {
    pub db: Tsdb,
    pub user_id: String,
    pub cfg: Arc<BlockBuilderConfig>,
    pub instance_series_count: Arc<AtomicI64>,
    pub max_global_series_limit: i64,
}

/// Series lifecycle callback used while a tenant TSDB is being built. It mirrors
/// userTSDB.PreCreation/PostCreation/PostDeletion in tsdb.go without requiring the
/// callback to own the TSDB (which would be circular).
struct BuilderLifecycleCallback {
    tenant_series: Arc<AtomicI64>,
    instance_series_count: Arc<AtomicI64>,
    max_global_series_limit: i64,
    /// Series slots claimed in `pre_creation` whose creation has not finished yet. Parallel
    /// ingestion writers claim slots under this lock, so two creations can never both take the
    /// last tenant slot.
    claimed: Mutex<i64>,
}

impl SeriesLifecycleCallback for BuilderLifecycleCallback {
    fn pre_creation(&self, _pairs: &[(&str, &str)]) -> Result<(), HeadError> {
        if self.max_global_series_limit > 0 {
            let mut claimed = self.claimed.lock();
            if self.tenant_series.load(Ordering::Relaxed) + *claimed
                >= self.max_global_series_limit
            {
                return Err(HeadError::MaxInMemorySeriesReached);
            }
            *claimed += 1;
        }
        Ok(())
    }

    fn post_creation(&self, _ref_id: u64, _labels: &Labels) {
        if self.max_global_series_limit > 0 {
            let mut claimed = self.claimed.lock();
            *claimed = (*claimed - 1).max(0);
            self.tenant_series.fetch_add(1, Ordering::Relaxed);
        } else {
            self.tenant_series.fetch_add(1, Ordering::Relaxed);
        }
        self.instance_series_count.fetch_add(1, Ordering::Relaxed);
    }

    fn creation_aborted(&self) {
        if self.max_global_series_limit > 0 {
            let mut claimed = self.claimed.lock();
            *claimed = (*claimed - 1).max(0);
        }
    }

    fn post_deletion(&self, deleted: &[(u64, Labels)]) {
        self.tenant_series
            .fetch_sub(deleted.len() as i64, Ordering::Relaxed);
        self.instance_series_count
            .fetch_sub(deleted.len() as i64, Ordering::Relaxed);
    }
}

pub type VerifyBlockFn =
    Arc<dyn Fn(&Path, i64, i64, bool) -> Result<(), String> + Send + Sync + 'static>;

pub struct TsdbBuilder {
    pub partition_id: i32,
    pub tsdbs: Mutex<HashMap<TsdbTenant, Arc<UserTsdb>>>,
    pub cfg: Arc<BlockBuilderConfig>,
    pub limits: Arc<Overrides>,
    pub metrics: TsdbBuilderMetrics,
    pub series_count: Arc<AtomicI64>,
    /// Block verifier, overridable in tests (Go's verifyBlock field).
    pub verify_block_fn: Mutex<VerifyBlockFn>,
}

pub fn new_tsdb_builder(
    partition_id: i32,
    cfg: Arc<BlockBuilderConfig>,
    limits: Arc<Overrides>,
    metrics: TsdbBuilderMetrics,
) -> TsdbBuilder {
    TsdbBuilder {
        partition_id,
        tsdbs: Mutex::new(HashMap::new()),
        cfg,
        limits,
        metrics,
        series_count: Arc::new(AtomicI64::new(0)),
        verify_block_fn: Mutex::new(Arc::new(verify_block)),
    }
}

fn labels_from_proto(
    labels: &[cortexpb::LabelPair],
) -> Vec<(std::borrow::Cow<'_, str>, std::borrow::Cow<'_, str>)> {
    let mut out: Vec<(std::borrow::Cow<'_, str>, std::borrow::Cow<'_, str>)> = labels
        .iter()
        .map(|l| {
            (
                String::from_utf8_lossy(&l.name),
                String::from_utf8_lossy(&l.value),
            )
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn histogram_from_proto(h: &ProtoHistogram) -> (bool, Option<Histogram>, Option<FloatHistogram>) {
    let is_float = matches!(h.count, Some(cortexpb::histogram::Count::CountFloat(_)));
    let hint = u8::try_from(h.reset_hint)
        .map(CounterResetHint::from_u8)
        .unwrap_or(CounterResetHint::UnknownCounterReset);
    let pos_spans: Vec<HistogramSpan> = h
        .positive_spans
        .iter()
        .map(|s| HistogramSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect();
    let neg_spans: Vec<HistogramSpan> = h
        .negative_spans
        .iter()
        .map(|s| HistogramSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect();
    if is_float {
        let count = match h.count {
            Some(cortexpb::histogram::Count::CountFloat(v)) => v,
            Some(cortexpb::histogram::Count::CountInt(v)) => v as f64,
            None => 0.0,
        };
        let zero_count = match h.zero_count {
            Some(cortexpb::histogram::ZeroCount::ZeroCountFloat(v)) => v,
            Some(cortexpb::histogram::ZeroCount::ZeroCountInt(_)) | None => 0.0,
        };
        (
            true,
            None,
            Some(FloatHistogram {
                counter_reset_hint: hint,
                schema: h.schema,
                zero_threshold: h.zero_threshold,
                zero_count,
                count,
                sum: h.sum,
                positive_spans: pos_spans,
                negative_spans: neg_spans,
                positive_buckets: h.positive_counts.clone(),
                negative_buckets: h.negative_counts.clone(),
                custom_values: h.custom_values.clone(),
            }),
        )
    } else {
        let count = match h.count {
            Some(cortexpb::histogram::Count::CountInt(v)) => v,
            Some(cortexpb::histogram::Count::CountFloat(v)) => v as u64,
            None => 0,
        };
        let zero_count = match h.zero_count {
            Some(cortexpb::histogram::ZeroCount::ZeroCountInt(v)) => v,
            Some(cortexpb::histogram::ZeroCount::ZeroCountFloat(_)) | None => 0,
        };
        (
            false,
            Some(Histogram {
                counter_reset_hint: hint,
                schema: h.schema,
                zero_threshold: h.zero_threshold,
                zero_count,
                count,
                sum: h.sum,
                positive_spans: pos_spans,
                negative_spans: neg_spans,
                positive_buckets: h.positive_deltas.clone(),
                negative_buckets: h.negative_deltas.clone(),
                custom_values: h.custom_values.clone(),
            }),
            None,
        )
    }
}

fn histogram_from_borrowed(
    h: &BorrowedHistogramView<'_>,
) -> (bool, Option<Histogram>, Option<FloatHistogram>) {
    let is_float = matches!(h.count(), Some(cortexpb::histogram::Count::CountFloat(_)));
    let hint = u8::try_from(h.reset_hint())
        .map(CounterResetHint::from_u8)
        .unwrap_or(CounterResetHint::UnknownCounterReset);
    let pos_spans: Vec<HistogramSpan> = h
        .positive_spans()
        .iter()
        .map(|s| HistogramSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect();
    let neg_spans: Vec<HistogramSpan> = h
        .negative_spans()
        .iter()
        .map(|s| HistogramSpan {
            offset: s.offset,
            length: s.length,
        })
        .collect();
    if is_float {
        let count = match h.count() {
            Some(cortexpb::histogram::Count::CountFloat(v)) => v,
            Some(cortexpb::histogram::Count::CountInt(v)) => v as f64,
            None => 0.0,
        };
        let zero_count = match h.zero_count() {
            Some(cortexpb::histogram::ZeroCount::ZeroCountFloat(v)) => v,
            Some(cortexpb::histogram::ZeroCount::ZeroCountInt(_)) | None => 0.0,
        };
        (
            true,
            None,
            Some(FloatHistogram {
                counter_reset_hint: hint,
                schema: h.schema(),
                zero_threshold: h.zero_threshold(),
                zero_count,
                count,
                sum: h.sum(),
                positive_spans: pos_spans,
                negative_spans: neg_spans,
                positive_buckets: h.positive_counts().to_vec(),
                negative_buckets: h.negative_counts().to_vec(),
                custom_values: h.custom_values().to_vec(),
            }),
        )
    } else {
        let count = match h.count() {
            Some(cortexpb::histogram::Count::CountInt(v)) => v,
            Some(cortexpb::histogram::Count::CountFloat(v)) => v as u64,
            None => 0,
        };
        let zero_count = match h.zero_count() {
            Some(cortexpb::histogram::ZeroCount::ZeroCountInt(v)) => v,
            Some(cortexpb::histogram::ZeroCount::ZeroCountFloat(v)) => v as u64,
            None => 0,
        };
        (
            false,
            Some(Histogram {
                counter_reset_hint: hint,
                schema: h.schema(),
                zero_threshold: h.zero_threshold(),
                zero_count,
                count,
                sum: h.sum(),
                positive_spans: pos_spans,
                negative_spans: neg_spans,
                positive_buckets: h.positive_deltas().to_vec(),
                negative_buckets: h.negative_deltas().to_vec(),
                custom_values: h.custom_values().to_vec(),
            }),
            None,
        )
    }
}

fn zero_histogram_for(
    ih: &Option<Histogram>,
    fh: &Option<FloatHistogram>,
) -> (Option<Histogram>, Option<FloatHistogram>) {
    let zih = ih.as_ref().map(|h| Histogram {
        count: 0,
        sum: 0.0,
        zero_count: 0,
        zero_threshold: h.zero_threshold,
        schema: h.schema,
        positive_spans: h.positive_spans.clone(),
        negative_spans: h.negative_spans.clone(),
        positive_buckets: vec![0; h.positive_buckets.len()],
        negative_buckets: vec![0; h.negative_buckets.len()],
        custom_values: h.custom_values.clone(),
        counter_reset_hint: h.counter_reset_hint,
    });
    let zfh = fh.as_ref().map(|h| FloatHistogram {
        count: 0.0,
        sum: 0.0,
        zero_count: 0.0,
        zero_threshold: h.zero_threshold,
        schema: h.schema,
        positive_spans: h.positive_spans.clone(),
        negative_spans: h.negative_spans.clone(),
        positive_buckets: vec![0.0; h.positive_buckets.len()],
        negative_buckets: vec![0.0; h.negative_buckets.len()],
        custom_values: h.custom_values.clone(),
        counter_reset_hint: h.counter_reset_hint,
    });
    (zih, zfh)
}

impl TsdbBuilder {
    pub fn get_or_create_tsdb(&self, tenant: TsdbTenant) -> Result<Arc<UserTsdb>, String> {
        if let Some(db) = self.tsdbs.lock().get(&tenant) {
            return Ok(db.clone());
        }
        let mut tsdbs = self.tsdbs.lock();
        if let Some(db) = tsdbs.get(&tenant) {
            return Ok(db.clone());
        }
        let db = self.new_tsdb(&tenant)?;
        tsdbs.insert(tenant, db.clone());
        Ok(db)
    }

    fn new_tsdb(&self, tenant: &TsdbTenant) -> Result<Arc<UserTsdb>, String> {
        let udir = PathBuf::from(&self.cfg.data_dir)
            .join(tenant.partition_id.to_string())
            .join(&tenant.tenant_id);
        if udir.exists() {
            std::fs::remove_dir_all(&udir).map_err(|e| e.to_string())?;
        }
        std::fs::create_dir_all(&udir).map_err(|e| e.to_string())?;

        let user_limit = self.limits.max_global_series_per_user(&tenant.tenant_id);
        let max_global_series_limit =
            if user_limit <= self.cfg.apply_max_global_series_per_user_below {
                user_limit
            } else {
                0
            };
        let block_ranges = if self.cfg.blocks_storage.tsdb.block_ranges_period.is_empty() {
            vec![Duration::from_secs(2 * 3600).as_millis() as i64]
        } else {
            self.cfg
                .blocks_storage
                .tsdb
                .block_ranges_period
                .iter()
                .map(|d| d.as_millis())
                .collect()
        };
        let block_range = block_ranges[0];

        let float_encoding = match self.limits.float_chunk_encoding_value(&tenant.tenant_id) {
            "xor2" => mimir_tsdb::chunkenc::Encoding::Xor2,
            _ => mimir_tsdb::chunkenc::Encoding::Xor,
        };
        let ooo_window = self
            .limits
            .out_of_order_time_window_nanos(&tenant.tenant_id)
            / 1_000_000;
        let histogram_st = self.limits.histogram_st_encoding_enabled(&tenant.tenant_id);
        let head_opts = HeadOptions {
            chunk_range_ms: block_range,
            stripe_size: self.cfg.blocks_storage.tsdb.stripe_size.max(1) as usize,
            ooo_time_window_ms: ooo_window,
            ooo_cap_max: self
                .cfg
                .blocks_storage
                .tsdb
                .out_of_order_capacity_max
                .max(0) as usize,
            float_chunk_encoding: float_encoding,
            enable_histogram_st_encoding: histogram_st,
            // The block-builder writes created timestamps as separate zero samples,
            // never as start timestamps, so ST storage stays disabled (matching
            // EnableHistogramSTEncoding only in blockbuilder tsdb.go).
            enable_st_storage: false,
            head_chunks_write_buffer_size: self
                .cfg
                .blocks_storage
                .tsdb
                .head_chunks_write_buffer_size_bytes
                .max(0) as usize,
            head_chunks_write_queue_size: self
                .cfg
                .blocks_storage
                .tsdb
                .head_chunks_write_queue_size
                .max(0) as usize,
            ..Default::default()
        };
        let opts = TsdbOptions {
            head: head_opts,
            no_lockfile: true,
            retention_duration_ms: 0,
            enable_bigger_ooo_block_for_old_samples: self
                .cfg
                .blocks_storage
                .tsdb
                .bigger_out_of_order_blocks_for_old_samples,
            ..Default::default()
        };
        let user_id = tenant.tenant_id.clone();
        let lifecycle = Arc::new(BuilderLifecycleCallback {
            tenant_series: Arc::new(AtomicI64::new(0)),
            instance_series_count: self.series_count.clone(),
            max_global_series_limit,
            claimed: Mutex::new(0),
        });
        let mut opts = opts;
        opts.head.series_lifecycle_callback = Some(lifecycle);
        let udb = UserTsdb {
            db: Tsdb::open(&udir, opts).map_err(|e| e.to_string())?,
            user_id: user_id.clone(),
            cfg: self.cfg.clone(),
            instance_series_count: self.series_count.clone(),
            max_global_series_limit,
        };
        udb.db.disable_compactions();
        udb.db.set_block_ranges(block_ranges.clone());
        let _ = udb;
        let arc = Arc::new(udb);
        Ok(arc)
    }

    pub fn push_to_storage_and_release_request(
        &self,
        tenant_id: &str,
        req: &cortexpb::WriteRequest,
    ) -> Result<(), String> {
        if req.timeseries.is_empty() {
            return Ok(());
        }
        let tenant = TsdbTenant {
            partition_id: self.partition_id,
            tenant_id: tenant_id.to_string(),
        };
        let db = self.get_or_create_tsdb(tenant)?;
        let mut app = db.db.appender();
        let native_histograms_enabled = self.limits.native_histograms_ingestion_enabled(tenant_id);
        let mut discarded_samples = 0i64;
        let mut result: Result<(), String> = Ok(());

        for ts in &req.timeseries {
            let labels = labels_from_proto(&ts.labels);
            let pairs: Vec<(&str, &str)> = labels
                .iter()
                .map(|(k, v)| (k.as_ref(), v.as_ref()))
                .collect();
            let mut series_ref: Option<u64> = None;
            let mut ingest_created_timestamp = ts.created_timestamp > 0;

            for s in &ts.samples {
                if ingest_created_timestamp
                    && ts.created_timestamp < s.timestamp_ms
                    && (!native_histograms_enabled
                        || ts.histograms.is_empty()
                        || ts.histograms[0].timestamp >= s.timestamp_ms)
                {
                    match app.append_float_reject_ooo(series_ref, &pairs, ts.created_timestamp, 0.0)
                    {
                        Ok(r) => series_ref = Some(r),
                        Err(err) => {
                            let msg = err.to_string();
                            if !msg.contains("duplicate sample") && !msg.contains("out of order") {
                                warn!(%msg, "failed to store zero float sample for created timestamp");
                                discarded_samples += 1;
                            }
                        }
                    }
                    ingest_created_timestamp = false;
                }
                match app.append_float_with_st(series_ref, &pairs, 0, s.timestamp_ms, s.value) {
                    Ok(r) => series_ref = Some(r),
                    Err(err) => {
                        if !is_soft_error(&err) {
                            result = Err(format!(
                                "failed to process record for tenant {tenant_id}: {err}"
                            ));
                            break;
                        }
                        discarded_samples += 1;
                    }
                }
            }
            if result.is_err() {
                break;
            }
            if !native_histograms_enabled {
                continue;
            }
            for h in &ts.histograms {
                let (is_float, ih, fh) = histogram_from_proto(h);
                if ingest_created_timestamp && ts.created_timestamp < h.timestamp {
                    let (zih, zfh) = zero_histogram_for(&ih, &fh);
                    let append_res = if is_float {
                        app.append_float_histogram_reject_ooo(
                            series_ref,
                            &pairs,
                            ts.created_timestamp,
                            zfh.unwrap_or_default(),
                        )
                    } else {
                        app.append_histogram_reject_ooo(
                            series_ref,
                            &pairs,
                            ts.created_timestamp,
                            zih.unwrap_or_default(),
                        )
                    };
                    match append_res {
                        Ok(r) => series_ref = Some(r),
                        Err(err) => {
                            let msg = err.to_string();
                            if !msg.contains("duplicate sample") && !msg.contains("out of order") {
                                warn!(%msg, "failed to store zero histogram sample for created timestamp");
                                discarded_samples += 1;
                            }
                        }
                    }
                    ingest_created_timestamp = false;
                }
                let append_res = if is_float {
                    app.append_float_histogram(
                        series_ref,
                        &pairs,
                        0,
                        h.timestamp,
                        fh.unwrap_or_default(),
                    )
                } else {
                    app.append_histogram(series_ref, &pairs, 0, h.timestamp, ih.unwrap_or_default())
                };
                match append_res {
                    Ok(r) => series_ref = Some(r),
                    Err(err) => {
                        if !is_soft_error(&err) {
                            result = Err(format!(
                                "failed to process record for tenant {tenant_id}: {err}"
                            ));
                            break;
                        }
                        discarded_samples += 1;
                    }
                }
            }
            if result.is_err() {
                break;
            }
        }

        if discarded_samples > 0 {
            self.metrics
                .process_samples_discarded
                .with_label_values(&[&self.partition_id.to_string()])
                .inc_by(discarded_samples as f64);
        }

        if result.is_err() {
            let _ = app.rollback();
            return result;
        }
        app.commit().map_err(|e| e.to_string())
    }

    /// Zero-copy variant of `push_to_storage_and_release_request` for Kafka ingestion.
    ///
    /// The decoded request borrows the record payload in `WriteRequestScratch`, so appending
    /// directly from it avoids materializing an owned copy of every sample and histogram.
    pub fn push_borrowed_to_storage(
        &self,
        tenant_id: &str,
        req: &BorrowedWriteRequest<'_, '_>,
    ) -> Result<(), String> {
        if req.timeseries_len() == 0 {
            return Ok(());
        }
        let tenant = TsdbTenant {
            partition_id: self.partition_id,
            tenant_id: tenant_id.to_string(),
        };
        let db = self.get_or_create_tsdb(tenant)?;
        let mut app = db.db.appender();
        let native_histograms_enabled = self.limits.native_histograms_ingestion_enabled(tenant_id);
        let mut discarded_samples = 0i64;
        let mut result: Result<(), String> = Ok(());

        for ts in req.timeseries() {
            let mut labels: Vec<(std::borrow::Cow<'_, str>, std::borrow::Cow<'_, str>)> =
                match ts.labels_str() {
                    Some(iter) => iter
                        .map(|(name, value)| {
                            (
                                std::borrow::Cow::Borrowed(name),
                                std::borrow::Cow::Borrowed(value),
                            )
                        })
                        .collect(),
                    None => ts
                        .labels()
                        .map(|label| {
                            (
                                String::from_utf8_lossy(label.name),
                                String::from_utf8_lossy(label.value),
                            )
                        })
                        .collect(),
                };
            labels.sort_by(|a, b| a.0.cmp(&b.0));
            let pairs: Vec<(&str, &str)> = labels
                .iter()
                .map(|(name, value)| (name.as_ref(), value.as_ref()))
                .collect();
            let created_timestamp = ts.created_timestamp();
            let first_histogram_timestamp = ts.histograms().next().map(|h| h.timestamp());
            let has_histograms = first_histogram_timestamp.is_some();
            let mut series_ref: Option<u64> = None;
            let mut ingest_created_timestamp = created_timestamp > 0;

            for s in ts.samples() {
                if ingest_created_timestamp
                    && created_timestamp < s.timestamp_ms
                    && (!native_histograms_enabled
                        || !has_histograms
                        || first_histogram_timestamp.is_some_and(|ts| ts >= s.timestamp_ms))
                {
                    match app.append_float_reject_ooo(series_ref, &pairs, created_timestamp, 0.0) {
                        Ok(r) => series_ref = Some(r),
                        Err(err) => {
                            let msg = err.to_string();
                            if !msg.contains("duplicate sample") && !msg.contains("out of order") {
                                warn!(%msg, "failed to store zero float sample for created timestamp");
                                discarded_samples += 1;
                            }
                        }
                    }
                    ingest_created_timestamp = false;
                }
                match app.append_float_with_st(series_ref, &pairs, 0, s.timestamp_ms, s.value) {
                    Ok(r) => series_ref = Some(r),
                    Err(err) => {
                        if !is_soft_error(&err) {
                            result = Err(format!(
                                "failed to process record for tenant {tenant_id}: {err}"
                            ));
                            break;
                        }
                        discarded_samples += 1;
                    }
                }
            }
            if result.is_err() {
                break;
            }
            if !native_histograms_enabled {
                continue;
            }
            for h in ts.histograms() {
                let (is_float, ih, fh) = histogram_from_borrowed(&h);
                if ingest_created_timestamp && created_timestamp < h.timestamp() {
                    let (zih, zfh) = zero_histogram_for(&ih, &fh);
                    let append_res = if is_float {
                        app.append_float_histogram_reject_ooo(
                            series_ref,
                            &pairs,
                            created_timestamp,
                            zfh.unwrap_or_default(),
                        )
                    } else {
                        app.append_histogram_reject_ooo(
                            series_ref,
                            &pairs,
                            created_timestamp,
                            zih.unwrap_or_default(),
                        )
                    };
                    match append_res {
                        Ok(r) => series_ref = Some(r),
                        Err(err) => {
                            let msg = err.to_string();
                            if !msg.contains("duplicate sample") && !msg.contains("out of order") {
                                warn!(%msg, "failed to store zero histogram sample for created timestamp");
                                discarded_samples += 1;
                            }
                        }
                    }
                    ingest_created_timestamp = false;
                }
                let append_res = if is_float {
                    app.append_float_histogram(
                        series_ref,
                        &pairs,
                        0,
                        h.timestamp(),
                        fh.unwrap_or_default(),
                    )
                } else {
                    app.append_histogram(
                        series_ref,
                        &pairs,
                        0,
                        h.timestamp(),
                        ih.unwrap_or_default(),
                    )
                };
                match append_res {
                    Ok(r) => series_ref = Some(r),
                    Err(err) => {
                        if !is_soft_error(&err) {
                            result = Err(format!(
                                "failed to process record for tenant {tenant_id}: {err}"
                            ));
                            break;
                        }
                        discarded_samples += 1;
                    }
                }
            }
            if result.is_err() {
                break;
            }
        }

        if discarded_samples > 0 {
            self.metrics
                .process_samples_discarded
                .with_label_values(&[&self.partition_id.to_string()])
                .inc_by(discarded_samples as f64);
        }

        if result.is_err() {
            let _ = app.rollback();
            return result;
        }
        app.commit().map_err(|e| e.to_string())
    }

    pub fn notify_pre_commit(&self) -> Result<(), String> {
        Ok(())
    }

    pub fn compact_to_reduce_in_memory_series(&self) -> Result<(), String> {
        let threshold = self
            .cfg
            .blocks_storage
            .tsdb
            .early_head_compaction_min_in_memory_series;
        if threshold <= 0 {
            return Ok(());
        }
        if self.series_count.load(Ordering::Relaxed) < threshold {
            return Ok(());
        }
        let block_range = self
            .cfg
            .blocks_storage
            .tsdb
            .block_ranges_period
            .first()
            .map(|d| d.as_millis())
            .unwrap_or(2 * 3600 * 1000);
        let tsdbs = self.tsdbs.lock();
        // Compact tenants with the most in-memory series first, matching the
        // estimated-series ordering in upstream Go.
        let mut ordered: Vec<(&TsdbTenant, &Arc<UserTsdb>)> = tsdbs.iter().collect();
        ordered.sort_by_key(|(_, db)| std::cmp::Reverse(db.db.head().num_series()));
        for (tenant, db) in ordered {
            if self.series_count.load(Ordering::Relaxed) < threshold {
                break;
            }
            let max_time = db.db.head().max_time().max(db.db.head().max_ooo_time());
            if max_time == i64::MIN {
                continue;
            }
            let before = db.db.head().num_series();
            self.metrics
                .early_compactions_triggered
                .with_label_values(&[&tenant.partition_id.to_string()])
                .inc();
            self.compact_blocks(db, block_range, max_time, true)
                .map_err(|e| {
                    format!(
                        "early head compaction: partition {}, user {}: {e}",
                        tenant.partition_id, tenant.tenant_id
                    )
                })?;
            info!(
                partition = tenant.partition_id,
                user = %tenant.tenant_id,
                before_in_memory_series = before,
                after_in_memory_series = db.db.head().num_series(),
                "early head compaction completed"
            );
        }
        Ok(())
    }

    fn compact_blocks(
        &self,
        db: &UserTsdb,
        block_range: i64,
        max_time: i64,
        truncate_memory: bool,
    ) -> Result<(), String> {
        let mint = db.db.head().min_time();
        let maxt = db.db.head().max_time();
        let mut block_mint = (mint / block_range) * block_range;
        while block_mint <= maxt {
            // compact_head_range takes an exclusive max in this port; Go passes
            // blockMint+blockRange-1 to an inclusive RangeHead, whose block MaxTime is +1.
            let block_maxt = (block_mint + block_range).min(max_time.saturating_add(1));
            let res = if truncate_memory {
                db.db.compact_head_range(block_mint, block_maxt)
            } else {
                db.db
                    .compact_head_range_without_truncation(block_mint, block_maxt)
            };
            res.map_err(|e| e.to_string())?;
            block_mint += block_range;
        }
        db.db.compact_ooo_head().map_err(|e| e.to_string())?;
        Ok(())
    }

    pub fn compact_and_upload<F>(&self, mut upload_blocks: F) -> Result<Vec<BlockMeta>, String>
    where
        F: FnMut(&str, &str, &[BlockMeta]) -> Result<(), String>,
    {
        mimir_common::block_on_for_tests(self.compact_and_upload_async(|tenant, db_dir, metas| {
            let result = upload_blocks(&tenant, &db_dir, &metas);
            async move { result }
        }))
    }

    pub async fn compact_and_upload_async<F, Fut>(
        &self,
        mut upload_blocks: F,
    ) -> Result<Vec<BlockMeta>, String>
    where
        F: FnMut(String, String, Vec<BlockMeta>) -> Fut,
        Fut: std::future::Future<Output = Result<(), String>>,
    {
        let mut result_metas = Vec::new();
        let mut result_err = None;
        let tsdbs = std::mem::take(&mut *self.tsdbs.lock());
        info!(num_tsdb = tsdbs.len(), "compacting and uploading blocks");
        if tsdbs.is_empty() {
            return Ok(Vec::new());
        }
        let block_range = self
            .cfg
            .blocks_storage
            .tsdb
            .block_ranges_period
            .first()
            .map(|d| d.as_millis())
            .unwrap_or(2 * 3600 * 1000);
        for (tenant, db) in tsdbs {
            let partition_str = tenant.partition_id.to_string();
            let start = std::time::Instant::now();
            let mut tenant_err = None;
            if let Err(err) = self.compact_blocks(&db, block_range, i64::MAX, false) {
                tenant_err = Some(err);
            }
            let db_dir = db.db.dir().to_path_buf();
            let mut local_metas = Vec::new();
            if tenant_err.is_none() {
                for block in db.db.blocks() {
                    local_metas.push(block.meta().clone());
                }
            }
            if tenant_err.is_none() && self.cfg.verify_blocks_before_upload {
                if let Err(err) = self.verify_blocks(&db_dir, &local_metas) {
                    tenant_err = Some(err);
                }
            }
            if tenant_err.is_none() && self.cfg.generate_sparse_index_headers {
                if let Err(err) = self.build_sparse_index_headers(&db_dir, &local_metas) {
                    tenant_err = Some(err);
                }
            }
            if tenant_err.is_none() {
                result_metas.extend(local_metas.clone());
            }
            if let Err(err) = db.db.close() {
                if tenant_err.is_none() {
                    tenant_err = Some(err.to_string());
                }
            }
            if tenant_err.is_none() {
                if let Err(err) = upload_blocks(
                    tenant.tenant_id.clone(),
                    db_dir.to_string_lossy().into_owned(),
                    local_metas.clone(),
                )
                .await
                {
                    tenant_err = Some(err);
                }
            }
            if let Err(err) = std::fs::remove_dir_all(&db_dir) {
                if tenant_err.is_none() {
                    tenant_err = Some(err.to_string());
                }
            }
            if let Some(err) = tenant_err {
                self.metrics
                    .compact_and_upload_failed
                    .with_label_values(&[&partition_str])
                    .inc();
                if result_err.is_none() {
                    result_err = Some(err);
                }
            } else {
                self.metrics
                    .compact_and_upload_duration
                    .with_label_values(&[&partition_str])
                    .observe(start.elapsed().as_secs_f64());
                self.metrics
                    .last_successful_compact_and_upload_time
                    .with_label_values(&[&partition_str])
                    .set(unix_seconds_now());
            }
        }
        match result_err {
            Some(err) => Err(err),
            None => Ok(result_metas),
        }
    }

    fn verify_blocks(&self, db_dir: &Path, metas: &[BlockMeta]) -> Result<(), String> {
        let start = std::time::Instant::now();
        let verify = self.verify_block_fn.lock().clone();
        for m in metas {
            let block_dir = db_dir.join(m.ulid.to_string());
            if let Err(err) = verify(&block_dir, m.min_time, m.max_time, false) {
                if err.contains("context canceled") || err.contains("canceled") {
                    // Job cancellation is not a corrupt block.
                    return Err(err);
                }
                self.metrics
                    .block_verification_failed
                    .with_label_values(&[&self.partition_id.to_string()])
                    .inc();
                error!(block = %m.ulid, %err, "block verification failed");
                self.metrics
                    .block_verification_duration
                    .with_label_values(&[&self.partition_id.to_string()])
                    .observe(start.elapsed().as_secs_f64());
                return Err(format!("verify block {}: {err}", m.ulid));
            }
        }
        self.metrics
            .block_verification_duration
            .with_label_values(&[&self.partition_id.to_string()])
            .observe(start.elapsed().as_secs_f64());
        Ok(())
    }

    pub fn build_sparse_index_headers(
        &self,
        db_dir: &Path,
        metas: &[BlockMeta],
    ) -> Result<(), String> {
        let sampling = self
            .cfg
            .blocks_storage
            .bucket_store
            .postings_offsets_in_mem_sampling
            .max(1) as usize;
        for meta in metas {
            let block_dir = db_dir.join(meta.ulid.to_string());
            crate::blockbuilder::sparse_header::build_and_write(&block_dir, sampling)
                .map_err(|err| format!("build sparse index-header for {}: {err}", meta.ulid))?;
            info!(block = %meta.ulid, "built and wrote sparse index-header to disk in protobuf format");
        }
        Ok(())
    }

    pub fn close(&self) -> Result<(), String> {
        let tsdbs = std::mem::take(&mut *self.tsdbs.lock());
        let mut errs = Vec::new();
        for (_, db) in tsdbs {
            if let Err(err) = db.db.close() {
                errs.push(err.to_string());
            }
            let _ = std::fs::remove_dir_all(db.db.dir());
        }
        if errs.is_empty() {
            Ok(())
        } else {
            Err(errs.join("; "))
        }
    }
}

/// Go `softErrProcessor.ProcessErr(err) || errors.Is(err, errMaxInMemorySeriesReached)`,
/// matched on the typed head error (the histogram callback is
/// `globalerror.MapNativeHistogramErr`).
fn is_soft_error(err: &HeadError) -> bool {
    use mimir_tsdb::chunkenc::HistogramErrorKind as K;
    match err {
        HeadError::OutOfBounds
        | HeadError::OutOfOrderSample
        | HeadError::TooOldSample
        | HeadError::DuplicateSampleForTimestamp
        | HeadError::DuplicateSampleWithDetails(_)
        | HeadError::MaxSeriesPerUser
        | HeadError::MaxSeriesPerMetric
        | HeadError::MaxInMemorySeriesReached => true,
        HeadError::HistogramValidation(e) => matches!(
            e.kind,
            K::CountMismatch
                | K::CountNotBigEnough
                | K::NegativeBucketCount
                | K::SpanNegativeOffset
                | K::SpansBucketsMismatch
                | K::CustomBucketsMismatch
                | K::CustomBucketsInvalid
                | K::CustomBucketsInfinite
        ),
        _ => false,
    }
}

fn unix_seconds_now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

/// VerifyBlock equivalent: opens the block and validates index/chunk readability.
pub fn verify_block(
    block_dir: &Path,
    min_time: i64,
    max_time: i64,
    check_chunks: bool,
) -> Result<(), String> {
    let block = mimir_tsdb::block::Block::open(block_dir).map_err(|e| e.to_string())?;
    let meta = block.meta();
    if meta.min_time != min_time || meta.max_time != max_time {
        return Err(format!(
            "block meta time range mismatch: got [{}, {}), expected [{min_time}, {max_time})",
            meta.min_time, meta.max_time
        ));
    }
    let index = block.index();
    let _symbols = index.symbols().map_err(|e| format!("read symbols: {e}"))?;
    if check_chunks {
        let chunks = block.chunks();
        let mut count = 0usize;
        for ref_id in index
            .postings_for_all_values("__name__")
            .map_err(|e| format!("read postings: {e}"))?
        {
            let (_, chunk_metas) = index
                .series(ref_id)
                .map_err(|e| format!("read series: {e}"))?;
            for cm in chunk_metas {
                let _ = chunks
                    .chunk(cm.ref_id)
                    .map_err(|e| format!("read chunk: {e}"))?;
                count += 1;
            }
        }
        debug!(block = %meta.ulid, chunks = count, "verified block chunks");
    }
    Ok(())
}

pub fn block_meta_for_upload(
    meta: &BlockMeta,
    block_dir: &Path,
    out_of_order_external_label_enabled: bool,
) -> ShipperBlockMeta {
    let mut labels = std::collections::BTreeMap::new();
    if meta.compaction.from_out_of_order() && out_of_order_external_label_enabled {
        labels.insert(
            mimir_storage::OUT_OF_ORDER_EXTERNAL_LABEL.to_string(),
            mimir_storage::OUT_OF_ORDER_EXTERNAL_LABEL_VALUE.to_string(),
        );
    }
    let parents: Vec<mimir_storage::BlockDesc> = meta
        .compaction
        .parents
        .iter()
        .map(|p| mimir_storage::BlockDesc {
            ulid: p.ulid,
            min_time: p.min_time,
            max_time: p.max_time,
        })
        .collect();
    ShipperBlockMeta {
        ulid: meta.ulid,
        min_time: meta.min_time,
        max_time: meta.max_time,
        stats: BlockStats {
            num_samples: meta.stats.num_samples,
            num_float_samples: meta.stats.num_float_samples,
            num_histogram_samples: meta.stats.num_histogram_samples,
            num_series: meta.stats.num_series,
            num_chunks: meta.stats.num_chunks,
            num_tombstones: meta.stats.num_tombstones,
        },
        compaction: mimir_storage::BlockMetaCompaction {
            level: meta.compaction.level,
            sources: meta.compaction.sources.clone(),
            deletable: meta.compaction.deletable,
            parents,
            failed: meta.compaction.failed,
            hints: meta.compaction.hints.clone(),
        },
        version: meta.version,
        out_of_order: meta.out_of_order,
        thanos: ShipperThanosMeta {
            version: 0,
            labels,
            downsample: Default::default(),
            source: SourceType::BlockBuilder,
            segment_files: segment_files(block_dir),
            files: Vec::new(),
        },
    }
}

fn segment_files(block_dir: &Path) -> Vec<String> {
    mimir_storage::get_segment_files(block_dir)
}

pub fn make_shipper(
    user_id: &str,
    db_dir: &Path,
    bucket: &BucketClient,
    out_of_order_external_label_enabled: bool,
    metrics: ShipperMetrics,
) -> Shipper {
    Shipper::new_for_user(
        user_id,
        db_dir,
        bucket,
        SourceType::BlockBuilder,
        out_of_order_external_label_enabled,
        metrics,
    )
}

#[allow(dead_code)]
fn _assert_send_sync<T: Send + Sync>() {}
#[allow(dead_code)]
fn _assert_block_meta_compaction_used(_: &BlockMetaCompaction, _: &BlocksStorageConfig) {}

#[cfg(test)]
mod soft_error_tests {
    use super::*;
    use mimir_tsdb::chunkenc::{HistogramErrorKind, HistogramValidationError};

    #[test]
    fn soft_errors_are_matched_by_type_not_text() {
        for soft in [
            HeadError::OutOfBounds,
            HeadError::OutOfOrderSample,
            HeadError::TooOldSample,
            HeadError::DuplicateSampleForTimestamp,
            HeadError::DuplicateSampleWithDetails("duplicate sample for timestamp".into()),
            HeadError::MaxSeriesPerUser,
            HeadError::MaxSeriesPerMetric,
            HeadError::MaxInMemorySeriesReached,
            HeadError::HistogramValidation(HistogramValidationError::sentinel(
                HistogramErrorKind::CountMismatch,
            )),
        ] {
            assert!(is_soft_error(&soft), "{soft}");
        }
        for hard in [
            HeadError::Repair("corrupted histogram chunk out of bounds".into()),
            HeadError::InvalidOption("histogram too old".into()),
            HeadError::Closed,
            HeadError::StNewerThanSample,
            HeadError::HistogramValidation(HistogramValidationError::sentinel(
                HistogramErrorKind::InvalidSchema,
            )),
        ] {
            assert!(!is_soft_error(&hard), "{hard}");
        }
    }
}
