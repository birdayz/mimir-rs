//! Block upload HTTP handlers and upload state machine.
//!
//! Ported from github.com/grafana/mimir/pkg/compactor/block_upload.go

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures::StreamExt;
use mimir_common::tenant::valid_tenant_id;
use mimir_storage::bucket::TenantConfigProvider;
use mimir_storage::shipper::{BlockMeta, META_FILENAME};
use mimir_storage::tsdb_blocks::block::validation::{
    check_block_on_disk, check_max_block_size, check_meta, sanitize_for_upload,
    CheckBlockOnDiskOptions, CheckMetaOptions, MaxBlockInvalidSizeError, UPLOAD_SOURCE,
};
use mimir_storage::{BucketClient, BucketError};
use prometheus::{CounterVec, Opts, Registry};
use serde::{Deserialize, Serialize};
use tracing::{error, info, warn};
use ulid::Ulid;

fn unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

pub const UPLOADING_META_FILENAME: &str = "uploading-meta.json";
pub const VALIDATION_FILENAME: &str = "validation.json";
pub const VALIDATION_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(60);
pub const VALIDATION_HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(5 * 60);
pub const MAXIMUM_META_SIZE_BYTES: usize = 1024 * 1024;
pub const VALIDATION_DIR_PREFIX: &str = "upload";

/// Removes a temporary block-validation directory when dropped, matching Go's
/// `defer c.removeTemporaryBlockDirectory(blockDir)`. Heartbeat failure cancels the
/// validation future in a `select!`, so the download/rename cleanup must not depend on
/// the future reaching its own error arms (block_upload.go:527-567).
pub(crate) struct ValidationDirGuard(std::path::PathBuf);

impl ValidationDirGuard {
    /// Disarms the guard and returns the directory for callers that take over cleanup.
    fn into_path(self) -> std::path::PathBuf {
        let this = std::mem::ManuallyDrop::new(self);
        this.0.clone()
    }
}

impl Drop for ValidationDirGuard {
    fn drop(&mut self) {
        match std::fs::remove_dir_all(&self.0) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                tracing::warn!(
                    %err,
                    path = %self.0.display(),
                    "failed to remove temporary block directory"
                );
            }
        }
    }
}

/// Go: cleanupLeftoverValidationDirectories (block_upload.go:508-524). Removes
/// temporary block-validation directories left behind by a previous run that
/// crashed mid-validation.
pub fn cleanup_leftover_validation_directories(data_dir: &str) {
    let entries = match std::fs::read_dir(data_dir) {
        Ok(entries) => entries,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return,
        Err(err) => {
            tracing::warn!(
                %err,
                dir = %data_dir,
                "failed to read data directory while cleaning up temporary block validation directories"
            );
            return;
        }
    };
    for entry in entries.flatten() {
        if entry.file_type().is_ok_and(|t| t.is_dir())
            && entry
                .file_name()
                .to_string_lossy()
                .starts_with(VALIDATION_DIR_PREFIX)
        {
            if let Err(err) = std::fs::remove_dir_all(entry.path()) {
                tracing::warn!(
                    %err,
                    path = %entry.path().display(),
                    "failed to remove temporary block directory"
                );
            }
        }
    }
}

pub trait BlockUploadConfigProvider: Send + Sync {
    fn compactor_block_upload_enabled(&self, tenant_id: &str) -> bool;
    fn compactor_block_upload_validation_enabled(&self, tenant_id: &str) -> bool;
    fn compactor_block_upload_verify_chunks(&self, tenant_id: &str) -> bool;
    fn compactor_block_upload_max_block_size_bytes(&self, tenant_id: &str) -> i64;
    fn compactor_blocks_retention_period(&self, tenant_id: &str) -> Duration;
}

#[derive(Clone, Debug, Default)]
pub struct StaticBlockUploadConfigProvider {
    pub block_upload_enabled: BTreeMap<String, bool>,
    pub validation_enabled: BTreeMap<String, bool>,
    pub verify_chunks: BTreeMap<String, bool>,
    pub max_block_size_bytes: BTreeMap<String, i64>,
    pub retention_periods: BTreeMap<String, Duration>,
}

impl BlockUploadConfigProvider for StaticBlockUploadConfigProvider {
    fn compactor_block_upload_enabled(&self, tenant_id: &str) -> bool {
        self.block_upload_enabled
            .get(tenant_id)
            .copied()
            .unwrap_or(false)
    }

    fn compactor_block_upload_validation_enabled(&self, tenant_id: &str) -> bool {
        self.validation_enabled
            .get(tenant_id)
            .copied()
            .unwrap_or(false)
    }

    fn compactor_block_upload_verify_chunks(&self, tenant_id: &str) -> bool {
        self.verify_chunks.get(tenant_id).copied().unwrap_or(false)
    }

    fn compactor_block_upload_max_block_size_bytes(&self, tenant_id: &str) -> i64 {
        self.max_block_size_bytes
            .get(tenant_id)
            .copied()
            .unwrap_or(0)
    }

    fn compactor_blocks_retention_period(&self, tenant_id: &str) -> Duration {
        self.retention_periods
            .get(tenant_id)
            .copied()
            .unwrap_or(Duration::ZERO)
    }
}

#[derive(Clone, Debug)]
pub struct BlockUploadSettings {
    pub block_ranges: Vec<Duration>,
    pub data_dir: String,
    pub max_validation_concurrency: i64,
}

impl Default for BlockUploadSettings {
    fn default() -> Self {
        Self {
            block_ranges: vec![
                Duration::from_secs(2 * 3600),
                Duration::from_secs(12 * 3600),
                Duration::from_secs(24 * 3600),
            ],
            data_dir: "./data-compactor/".to_string(),
            max_validation_concurrency: 1,
        }
    }
}

#[derive(Clone)]
pub struct BlockUploadMetrics {
    pub blocks: CounterVec,
    pub bytes: CounterVec,
    pub files: CounterVec,
}

impl BlockUploadMetrics {
    pub fn new(registry: Option<&Registry>) -> Result<Self, prometheus::Error> {
        let blocks = CounterVec::new(
            Opts::new(
                "cortex_block_upload_api_blocks_total",
                "Total number of blocks successfully uploaded and validated using the block upload API.",
            ),
            &["user"],
        )?;
        let bytes = CounterVec::new(
            Opts::new(
                "cortex_block_upload_api_bytes_total",
                "Total number of bytes from successfully uploaded and validated blocks using block upload API.",
            ),
            &["user"],
        )?;
        let files = CounterVec::new(
            Opts::new(
                "cortex_block_upload_api_files_total",
                "Total number of files from successfully uploaded and validated blocks using block upload API.",
            ),
            &["user"],
        )?;
        if let Some(reg) = registry {
            let _ = reg.register(Box::new(blocks.clone()));
            let _ = reg.register(Box::new(bytes.clone()));
            let _ = reg.register(Box::new(files.clone()));
        }
        Ok(Self {
            blocks,
            bytes,
            files,
        })
    }
}

#[derive(Clone)]
pub struct BlockUploadState {
    pub bucket: BucketClient,
    pub cfg_provider: Arc<dyn BlockUploadConfigProvider>,
    pub settings: BlockUploadSettings,
    pub active_validations: Arc<AtomicI64>,
    pub metrics: BlockUploadMetrics,
    pub ready: bool,
    pub multitenancy_enabled: bool,
    pub no_auth_tenant: String,
    /// Go: the `cfgProvider` passed to `bucket.NewUserBucketClient` (per-tenant S3 SSE).
    pub tenant_config_provider: Option<Arc<dyn TenantConfigProvider>>,
}

impl BlockUploadState {
    pub fn new(
        bucket: BucketClient,
        cfg_provider: Arc<dyn BlockUploadConfigProvider>,
        settings: BlockUploadSettings,
    ) -> Self {
        Self {
            bucket,
            cfg_provider,
            settings,
            active_validations: Arc::new(AtomicI64::new(0)),
            metrics: match BlockUploadMetrics::new(None) {
                Ok(metrics) => metrics,
                Err(err) => {
                    tracing::error!(%err, "failed to create block upload metrics");
                    std::process::abort()
                }
            },
            ready: true,
            multitenancy_enabled: true,
            no_auth_tenant: "anonymous".to_string(),
            tenant_config_provider: None,
        }
    }

    pub fn with_tenant_config_provider(mut self, provider: Arc<dyn TenantConfigProvider>) -> Self {
        self.tenant_config_provider = Some(provider);
        self
    }

    pub fn with_metrics(mut self, metrics: BlockUploadMetrics) -> Self {
        self.metrics = metrics;
        self
    }

    pub fn with_active_validations(mut self, active_validations: Arc<AtomicI64>) -> Self {
        self.active_validations = active_validations;
        self
    }

    pub fn with_ready(mut self, ready: bool) -> Self {
        self.ready = ready;
        self
    }

    pub fn with_auth(
        mut self,
        multitenancy_enabled: bool,
        no_auth_tenant: impl Into<String>,
    ) -> Self {
        self.multitenancy_enabled = multitenancy_enabled;
        self.no_auth_tenant = no_auth_tenant.into();
        self
    }

    /// Go `bucket.NewUserBucketClient(tenantID, c.bucketClient, c.cfgProvider)`.
    pub fn user_bucket(&self, tenant_id: &str) -> BucketClient {
        match &self.tenant_config_provider {
            Some(provider) => self
                .bucket
                .for_user_with_config(tenant_id, Arc::clone(provider)),
            None => self.bucket.for_user(tenant_id),
        }
    }

    pub fn parse_block_upload_parameters(
        &self,
        block: &str,
        tenant_id: Option<&str>,
    ) -> Result<(Ulid, String), HttpError> {
        let block_id = Ulid::from_string(block)
            .map_err(|_| HttpError::new(StatusCode::BAD_REQUEST, "invalid block ID"))?;
        let tenant_id = self
            .request_tenant(tenant_id)
            .ok_or_else(|| HttpError::new(StatusCode::BAD_REQUEST, "invalid tenant ID"))?;
        if !self.cfg_provider.compactor_block_upload_enabled(&tenant_id) {
            return Err(HttpError::new(
                StatusCode::BAD_REQUEST,
                "block upload is disabled",
            ));
        }
        Ok((block_id, tenant_id))
    }

    pub fn request_tenant(&self, tenant_id: Option<&str>) -> Option<String> {
        if !self.multitenancy_enabled {
            return Some(self.no_auth_tenant.clone());
        }
        let tenant_id = tenant_id.filter(|t| !t.is_empty())?;
        if valid_tenant_id(tenant_id).is_err() {
            return None;
        }
        Some(tenant_id.to_string())
    }

    pub async fn check_block_state(
        &self,
        user_bucket: &BucketClient,
        block_id: Ulid,
        require_upload_in_progress: bool,
    ) -> Result<(Option<BlockMeta>, Option<ValidationFile>), HttpError> {
        let (state, meta, validation) = self
            .get_block_upload_state(user_bucket, block_id)
            .await
            .map_err(|_| HttpError::internal_server_error())?;
        match state {
            BlockUploadStateKind::Complete => {
                Err(HttpError::new(StatusCode::CONFLICT, "block already exists"))
            }
            BlockUploadStateKind::ValidationInProgress => Err(HttpError::new(
                StatusCode::BAD_REQUEST,
                "block validation in progress",
            )),
            BlockUploadStateKind::UploadNotStarted => {
                if require_upload_in_progress {
                    Err(HttpError::new(
                        StatusCode::NOT_FOUND,
                        "block upload not started",
                    ))
                } else {
                    Ok((None, None))
                }
            }
            BlockUploadStateKind::ValidationStale | BlockUploadStateKind::UploadInProgress => {
                Ok((meta, validation))
            }
            BlockUploadStateKind::ValidationFailed => Err(HttpError::new(
                StatusCode::BAD_REQUEST,
                "block validation failed",
            )),
            BlockUploadStateKind::Unknown => Err(HttpError::internal("unknown block upload state")),
        }
    }

    pub async fn get_block_upload_state(
        &self,
        user_bucket: &BucketClient,
        block_id: Ulid,
    ) -> Result<
        (
            BlockUploadStateKind,
            Option<BlockMeta>,
            Option<ValidationFile>,
        ),
        BucketError,
    > {
        if user_bucket
            .exists(&format!("{block_id}/{META_FILENAME}"))
            .await?
        {
            return Ok((BlockUploadStateKind::Complete, None, None));
        }
        let meta = self.load_uploading_meta(user_bucket, block_id).await?;
        let Some(meta) = meta else {
            return Ok((BlockUploadStateKind::UploadNotStarted, None, None));
        };
        let validation = self.load_validation(user_bucket, block_id).await?;
        let Some(validation) = validation else {
            return Ok((BlockUploadStateKind::UploadInProgress, Some(meta), None));
        };
        if !validation.error.is_empty() {
            return Ok((
                BlockUploadStateKind::ValidationFailed,
                Some(meta),
                Some(validation),
            ));
        }
        if unix_millis().saturating_sub(validation.last_update)
            < VALIDATION_HEARTBEAT_TIMEOUT.as_millis() as i64
        {
            return Ok((
                BlockUploadStateKind::ValidationInProgress,
                Some(meta),
                Some(validation),
            ));
        }
        Ok((
            BlockUploadStateKind::ValidationStale,
            Some(meta),
            Some(validation),
        ))
    }

    pub async fn load_uploading_meta(
        &self,
        user_bucket: &BucketClient,
        block_id: Ulid,
    ) -> Result<Option<BlockMeta>, BucketError> {
        let path = format!("{block_id}/{UPLOADING_META_FILENAME}");
        match user_bucket.download(&path).await {
            Ok(data) => parse_uploaded_meta(&data).map(Some).map_err(|e| {
                BucketError::Config(format!("failed unmarshaling block meta json: {e}"))
            }),
            Err(e) if e.is_not_found() => Ok(None),
            Err(e) => Err(e),
        }
    }

    pub async fn load_validation(
        &self,
        user_bucket: &BucketClient,
        block_id: Ulid,
    ) -> Result<Option<ValidationFile>, BucketError> {
        let path = format!("{block_id}/{VALIDATION_FILENAME}");
        match user_bucket.download(&path).await {
            Ok(data) => serde_json::from_slice(&data).map(Some).map_err(|e| {
                BucketError::Config(format!("failed unmarshaling validation file: {e}"))
            }),
            Err(e) if e.is_not_found() => Ok(None),
            Err(e) => Err(e),
        }
    }
}

impl BlockUploadState {
    pub async fn create_block_upload(
        &self,
        user_bucket: &BucketClient,
        tenant_id: &str,
        block_id: Ulid,
        meta: &mut BlockMeta,
    ) -> Result<(), HttpError> {
        if let Err(err) = sanitize_meta(meta, block_id, self.cfg_provider.as_ref(), tenant_id) {
            return Err(HttpError::new(StatusCode::BAD_REQUEST, err));
        }
        let min_time = system_time_from_millis(meta.min_time);
        let max_time = system_time_from_millis(meta.max_time);
        let retention = self
            .cfg_provider
            .compactor_blocks_retention_period(tenant_id);
        if retention > Duration::ZERO {
            let threshold = SystemTime::now()
                .checked_sub(retention)
                .unwrap_or(SystemTime::UNIX_EPOCH);
            if max_time < threshold {
                return Err(HttpError::new(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    format!(
                        "block max time ({}) older than retention period",
                        format_go_time(max_time)
                    ),
                ));
            }
        }
        let Some(max_range) = self.settings.block_ranges.last().copied() else {
            return Err(HttpError::internal("no block ranges configured"));
        };
        if max_range.is_zero() {
            return Err(HttpError::internal("invalid block range"));
        }
        let block_duration = max_time.duration_since(min_time).unwrap_or(Duration::ZERO);
        if block_duration > max_range {
            return Err(HttpError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!(
                    "block duration ({}) is larger than max configured compactor time range ({})",
                    format_go_duration(block_duration),
                    format_go_duration(max_range)
                ),
            ));
        }
        let truncated = truncate_time(min_time, max_range);
        if max_time > truncated + max_range {
            return Err(HttpError::new(
                StatusCode::UNPROCESSABLE_ENTITY,
                format!(
                    "block time range crosses boundary of configured compactor time range ({})",
                    format_go_duration(max_range)
                ),
            ));
        }
        self.upload_meta(user_bucket, block_id, UPLOADING_META_FILENAME, meta)
            .await
            .map_err(|_| HttpError::internal_server_error())
    }

    pub async fn upload_meta(
        &self,
        user_bucket: &BucketClient,
        block_id: Ulid,
        name: &str,
        meta: &BlockMeta,
    ) -> Result<(), BucketError> {
        let mut value = serde_json::to_value(meta)?;
        if let Some(thanos) = value.get_mut("thanos").and_then(|v| v.as_object_mut()) {
            thanos.insert(
                "source".to_string(),
                serde_json::Value::String(UPLOAD_SOURCE.to_string()),
            );
        }
        let mut encoded = serde_json::to_vec(&value)?;
        encoded.push(b'\n');
        user_bucket
            .upload(&format!("{block_id}/{name}"), Bytes::from(encoded))
            .await
    }

    pub async fn upload_validation(
        &self,
        user_bucket: &BucketClient,
        block_id: Ulid,
        error: &str,
    ) -> Result<(), BucketError> {
        let val = ValidationFile {
            last_update: unix_millis(),
            error: error.to_string(),
        };
        let data = serde_json::to_vec(&val)?;
        user_bucket
            .upload(
                &format!("{block_id}/{VALIDATION_FILENAME}"),
                Bytes::from(data),
            )
            .await
    }

    pub async fn mark_block_complete(
        &self,
        user_bucket: &BucketClient,
        tenant_id: &str,
        block_id: Ulid,
        meta: &BlockMeta,
    ) -> Result<(), String> {
        self.upload_meta(user_bucket, block_id, META_FILENAME, meta)
            .await
            .map_err(|e| e.to_string())?;
        if let Err(err) = user_bucket
            .delete(&format!("{block_id}/{UPLOADING_META_FILENAME}"))
            .await
        {
            warn!(block = %block_id, "failed to delete {UPLOADING_META_FILENAME}: {err}");
        }
        self.metrics.blocks.with_label_values(&[tenant_id]).inc();
        self.metrics
            .bytes
            .with_label_values(&[tenant_id])
            .inc_by(meta.block_bytes() as f64);
        self.metrics
            .files
            .with_label_values(&[tenant_id])
            .inc_by(meta.thanos.files.len() as f64);
        Ok(())
    }

    pub async fn periodic_validation_updater(
        &self,
        user_bucket: &BucketClient,
        block_id: Ulid,
        cancel: tokio::sync::watch::Receiver<bool>,
        interval: Duration,
    ) {
        self.periodic_validation_updater_with_failure(
            user_bucket,
            block_id,
            cancel,
            interval,
            None,
        )
        .await;
    }

    /// Same as periodic_validation_updater, but reports a failed heartbeat
    /// through failed so the caller can cancel in-flight validation like Go's
    /// cancelFn does in validateAndCompleteBlockUpload.
    pub async fn periodic_validation_updater_with_failure(
        &self,
        user_bucket: &BucketClient,
        block_id: Ulid,
        mut cancel: tokio::sync::watch::Receiver<bool>,
        interval: Duration,
        failed: Option<tokio::sync::mpsc::UnboundedSender<String>>,
    ) {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                changed = cancel.changed() => {
                    if changed.is_err() || *cancel.borrow() {
                        return;
                    }
                }
                _ = ticker.tick() => {
                    if let Err(err) = self.upload_validation(user_bucket, block_id, "").await {
                        warn!(block = %block_id, "error during periodic update of validation file: {err}");
                        if let Some(failed) = failed {
                            let _ = failed.send(format!(
                                "periodic update of validation file failed: {err}"
                            ));
                        }
                        return;
                    }
                }
            }
        }
    }

    /// Runs block validation while the heartbeat goroutine refreshes
    /// validation.json, then finalizes the upload. A failed heartbeat cancels
    /// the in-flight validation instead of publishing a block whose heartbeat
    /// already failed (Go validateAndCompleteBlockUpload with cancelFn).
    #[allow(clippy::too_many_arguments)]
    pub async fn validate_with_heartbeat(
        &self,
        user_bucket: &BucketClient,
        tenant_id: &str,
        block_id: Ulid,
        meta: &BlockMeta,
        heartbeat_interval: Duration,
        validation: impl std::future::Future<Output = Result<(), String>> + Send,
    ) {
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);
        let (failed_tx, mut failed_rx) = tokio::sync::mpsc::unbounded_channel::<String>();
        let heartbeat_bucket = user_bucket.clone();
        let heartbeat_state = self.clone();
        let heartbeat = tokio::spawn(async move {
            heartbeat_state
                .periodic_validation_updater_with_failure(
                    &heartbeat_bucket,
                    block_id,
                    cancel_rx,
                    heartbeat_interval,
                    Some(failed_tx),
                )
                .await;
        });
        let validation_result = tokio::select! {
            result = validation => result,
            failure = failed_rx.recv() => Err(failure.unwrap_or_else(|| {
                "periodic update of validation file failed".to_string()
            })),
        };
        let _ = cancel_tx.send(true);
        let _ = heartbeat.await;
        self.validate_and_complete(user_bucket, tenant_id, block_id, meta, || validation_result)
            .await;
    }

    pub async fn validate_and_complete(
        &self,
        user_bucket: &BucketClient,
        tenant_id: &str,
        block_id: Ulid,
        meta: &BlockMeta,
        validation: impl FnOnce() -> Result<(), String> + Send,
    ) {
        if let Err(err) = validation() {
            error!(block = %block_id, "error while validating block: {err}");
            if let Err(upload_err) = self.upload_validation(user_bucket, block_id, &err).await {
                error!(block = %block_id, "error updating validation file after failed block validation: {upload_err}");
            }
            return;
        }
        if let Err(err) = self
            .mark_block_complete(user_bucket, tenant_id, block_id, meta)
            .await
        {
            if let Err(upload_err) = self.upload_validation(user_bucket, block_id, &err).await {
                error!(block = %block_id, "error updating validation file after upload of metadata file failed: {upload_err}");
            }
            return;
        }
        if let Err(err) = user_bucket
            .delete(&format!("{block_id}/{VALIDATION_FILENAME}"))
            .await
        {
            warn!(block = %block_id, "failed to delete {VALIDATION_FILENAME}: {err}");
            return;
        }
        info!(block = %block_id, "successfully completed block upload");
    }

    pub async fn validate_block(
        &self,
        user_bucket: &BucketClient,
        tenant_id: &str,
        block_id: Ulid,
        meta: &BlockMeta,
    ) -> Result<(), String> {
        let max_size = self
            .cfg_provider
            .compactor_block_upload_max_block_size_bytes(tenant_id);
        if let Err(err) = check_max_block_size(&meta.thanos.files, max_size) {
            log_size_error(&err);
            return Err(err.to_string());
        }
        // Go validateBlock defers removeTemporaryBlockDirectory(blockDir) after a
        // successful prepare; guard it so a heartbeat cancellation also cleans up.
        let block_dir = ValidationDirGuard(
            self.prepare_block_for_validation(user_bucket, block_id)
                .await?,
        );
        let index_path = block_dir.0.join("index");
        if let Ok(data) = std::fs::read(&index_path) {
            if data.len() >= 4 {
                let magic = u32::from_be_bytes([data[0], data[1], data[2], data[3]]);
                if magic != mimir_storage::tsdb_blocks::block::index::MAGIC_INDEX {
                    return Err(format!(
                        "error validating block: open index file: invalid magic number {magic:#x}"
                    ));
                }
            }
        }
        check_block_on_disk(
            &block_dir.0,
            Some(meta),
            CheckBlockOnDiskOptions {
                check_chunks: self
                    .cfg_provider
                    .compactor_block_upload_verify_chunks(tenant_id),
                max_block_size_bytes: max_size,
            },
        )
        .map_err(|e| e.to_string())
    }

    pub async fn prepare_block_for_validation(
        &self,
        user_bucket: &BucketClient,
        block_id: Ulid,
    ) -> Result<std::path::PathBuf, String> {
        let path =
            crate::blocks_cleaner::tempdir_in(&self.settings.data_dir, VALIDATION_DIR_PREFIX)
                .map_err(|e| format!("failed to create temporary block directory: {e}"))?;
        // Armed until the directory is fully prepared. If the validation future is
        // dropped mid-download (heartbeat failure), this removes the upload-* dir.
        let dir = ValidationDirGuard(path);
        user_bucket
            .download_dir(
                &block_id.to_string(),
                &block_id.to_string(),
                &dir.0,
                Default::default(),
            )
            .await
            .map_err(|e| format!("failed to download block: {e}"))?;
        std::fs::rename(
            dir.0.join(UPLOADING_META_FILENAME),
            dir.0.join(META_FILENAME),
        )
        .map_err(|e| format!("failed renaming while preparing block for validation: {e}"))?;
        // Ownership moves to the caller, which guards the prepared directory.
        Ok(dir.into_path())
    }

    pub fn cleanup_leftover_validation_directories(&self) {
        cleanup_leftover_validation_directories(&self.settings.data_dir);
    }

    pub fn active_validations(&self) -> i64 {
        self.active_validations.load(Ordering::SeqCst)
    }

    pub fn inc_validations(&self) -> i64 {
        self.active_validations.fetch_add(1, Ordering::SeqCst) + 1
    }

    pub fn dec_validations(&self) {
        self.active_validations.fetch_sub(1, Ordering::SeqCst);
    }

    pub fn set_validations(&self, value: i64) {
        self.active_validations.store(value, Ordering::SeqCst);
    }

    pub fn acquire_validation_guard(&self) -> (ValidationGuard, i64) {
        ValidationGuard::acquire(Arc::clone(&self.active_validations))
    }
}

/// RAII guard for `active_validations` ensuring decrements happen on early return,
/// task cancellation, or panic.
pub struct ValidationGuard {
    active_validations: Arc<AtomicI64>,
}

impl ValidationGuard {
    pub fn acquire(active_validations: Arc<AtomicI64>) -> (Self, i64) {
        let current = active_validations.fetch_add(1, Ordering::SeqCst) + 1;
        (Self { active_validations }, current)
    }
}

impl Drop for ValidationGuard {
    fn drop(&mut self) {
        self.active_validations.fetch_sub(1, Ordering::SeqCst);
    }
}

fn log_size_error(err: &mimir_storage::tsdb_blocks::block::validation::BlockValidationError) {
    if let mimir_storage::tsdb_blocks::block::validation::BlockValidationError::MaxBlockSize(
        MaxBlockInvalidSizeError {
            limit_bytes,
            size_bytes,
        },
    ) = err
    {
        error!(
            limit = limit_bytes,
            size = size_bytes,
            "rejecting block upload for exceeding maximum size"
        );
    }
}

pub fn sanitize_meta(
    meta: &mut BlockMeta,
    block_id: Ulid,
    cfg_provider: &dyn BlockUploadConfigProvider,
    tenant_id: &str,
) -> Result<(), String> {
    sanitize_for_upload(Some(meta), block_id);
    meta.thanos.source = mimir_storage::shipper::SourceType::BlockBuilder;
    check_meta(
        Some(meta),
        CheckMetaOptions {
            max_block_size_bytes: cfg_provider
                .compactor_block_upload_max_block_size_bytes(tenant_id),
        },
    )
    .map_err(|e| e.to_string())
}

/// Exact upstream hexTimeNowNano.
pub fn hex_time_now_nano() -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    hex::encode(nanos.to_be_bytes())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BlockUploadStateKind {
    Unknown,
    Complete,
    UploadNotStarted,
    UploadInProgress,
    ValidationInProgress,
    ValidationFailed,
    ValidationStale,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ValidationFile {
    #[serde(default, alias = "LastUpdate", rename = "LastUpdate")]
    pub last_update: i64,
    #[serde(default, alias = "Error", rename = "Error")]
    pub error: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockUploadStateResult {
    #[serde(rename = "result")]
    pub state: String,
    #[serde(rename = "error", default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

#[derive(Clone, Debug)]
pub struct HttpError {
    pub status: StatusCode,
    pub message: String,
}

impl HttpError {
    pub fn new(status: StatusCode, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(StatusCode::INTERNAL_SERVER_ERROR, message)
    }

    fn internal_server_error() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("internal server error (id {})", hex_time_now_nano()),
        )
    }

    pub fn into_response(self) -> Response {
        (
            self.status,
            format!(
                "{}
",
                self.message
            ),
        )
            .into_response()
    }
}

fn system_time_from_millis(ms: i64) -> SystemTime {
    if ms >= 0 {
        UNIX_EPOCH + Duration::from_millis(ms as u64)
    } else {
        UNIX_EPOCH - Duration::from_millis(ms.unsigned_abs())
    }
}

fn truncate_time(t: SystemTime, d: Duration) -> SystemTime {
    let nanos = d.as_nanos() as i64;
    if nanos == 0 {
        return t;
    }
    let since = t
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as i64)
        .unwrap_or_else(|e| -(e.duration().as_nanos() as i64));
    let truncated = since.div_euclid(nanos) * nanos;
    if truncated >= 0 {
        UNIX_EPOCH + Duration::from_nanos(truncated as u64)
    } else {
        UNIX_EPOCH - Duration::from_nanos((-truncated) as u64)
    }
}

pub fn format_go_time(t: SystemTime) -> String {
    let secs = t
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or_else(|e| -(e.duration().as_secs() as i64));
    match chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0) {
        Some(dt) => dt.format("%Y-%m-%d %H:%M:%S +0000 UTC").to_string(),
        None => "1970-01-01 00:00:00 +0000 UTC".to_string(),
    }
}

fn format_go_duration(d: Duration) -> String {
    let mut rem = d.as_secs();
    let days = rem / 86400;
    rem %= 86400;
    let hours = rem / 3600;
    rem %= 3600;
    let mins = rem / 60;
    let secs = rem % 60;
    let mut out = String::new();
    if days > 0 {
        out.push_str(&format!("{days}d"));
    }
    if hours > 0 {
        out.push_str(&format!("{hours}h"));
    }
    if mins > 0 {
        out.push_str(&format!("{mins}m"));
    }
    if secs > 0 || out.is_empty() {
        out.push_str(&format!("{secs}s"));
    }
    out
}

pub fn tenant_from_headers(headers: &HeaderMap) -> Option<String> {
    headers
        .get("X-Scope-OrgID")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
}

/// Rejects malformed tenant IDs before they are used as object-storage prefixes.
/// dskit's tenant validation excludes path separators and the special "." / ".." IDs.
pub fn validate_tenant_id(tenant_id: &str) -> Result<(), String> {
    valid_tenant_id(tenant_id).map_err(|err| err.to_string())
}

#[derive(Debug, Deserialize)]
pub struct UploadFileQuery {
    pub path: Option<String>,
}

fn parse_uploaded_meta(data: &[u8]) -> Result<BlockMeta, serde_json::Error> {
    let mut value: serde_json::Value = serde_json::from_slice(data)?;
    if let Some(thanos) = value.get_mut("thanos").and_then(|v| v.as_object_mut()) {
        if thanos.get("source").and_then(|v| v.as_str()) == Some(UPLOAD_SOURCE) {
            thanos.insert(
                "source".to_string(),
                serde_json::Value::String("block-builder".to_string()),
            );
        }
    }
    serde_json::from_value(value)
}

pub async fn start_block_upload_handler(
    State(state): State<Arc<BlockUploadState>>,
    Path(block): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if !state.ready {
        return HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "compactor not ready")
            .into_response();
    }
    let tenant = state.request_tenant(tenant_from_headers(&headers).as_deref());
    let (block_id, tenant_id) = match state.parse_block_upload_parameters(&block, tenant.as_deref())
    {
        Ok(v) => v,
        Err(e) => return e.into_response(),
    };
    let user_bucket = state.user_bucket(&tenant_id);
    if let Err(e) = state.check_block_state(&user_bucket, block_id, false).await {
        return e.into_response();
    }
    if body.len() > MAXIMUM_META_SIZE_BYTES {
        return HttpError::new(
            StatusCode::PAYLOAD_TOO_LARGE,
            format!(
                "The block metadata was too large (maximum size allowed is {MAXIMUM_META_SIZE_BYTES} bytes)"
            ),
        )
        .into_response();
    }
    let mut meta: BlockMeta = match parse_uploaded_meta(&body) {
        Ok(m) => m,
        Err(_) => {
            return HttpError::new(StatusCode::BAD_REQUEST, "malformed request body")
                .into_response()
        }
    };
    if let Err(e) = state
        .create_block_upload(&user_bucket, &tenant_id, block_id, &mut meta)
        .await
    {
        return e.into_response();
    }
    info!(block = %block_id, "started block upload");
    StatusCode::OK.into_response()
}

pub async fn upload_block_file_handler(
    State(state): State<Arc<BlockUploadState>>,
    Path(block): Path<String>,
    Query(query): Query<UploadFileQuery>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    if !state.ready {
        return HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "compactor not ready")
            .into_response();
    }
    let tenant = state.request_tenant(tenant_from_headers(&headers).as_deref());
    let (block_id, tenant_id) = match state.parse_block_upload_parameters(&block, tenant.as_deref())
    {
        Ok(v) => v,
        Err(e) => return e.into_response(),
    };
    let Some(path) = query.path.filter(|p| !p.is_empty()) else {
        return HttpError::new(StatusCode::BAD_REQUEST, "missing or invalid file path")
            .into_response();
    };
    if path == META_FILENAME {
        return HttpError::new(
            StatusCode::BAD_REQUEST,
            format!("{META_FILENAME} is not allowed"),
        )
        .into_response();
    }
    if !is_allowed_rel_path(&path) {
        return HttpError::new(StatusCode::BAD_REQUEST, format!("invalid path: {path:?}"))
            .into_response();
    }
    let declared_len = content_length(&headers);
    if declared_len == Some(0) {
        return HttpError::new(StatusCode::BAD_REQUEST, "file cannot be empty").into_response();
    }
    let user_bucket = state.user_bucket(&tenant_id);
    let (meta, _) = match state.check_block_state(&user_bucket, block_id, true).await {
        Ok(v) => v,
        Err(e) => return e.into_response(),
    };
    let Some(meta) = meta else {
        return HttpError::internal("internal error").into_response();
    };
    let size_mismatch = || {
        HttpError::new(
            StatusCode::BAD_REQUEST,
            format!("file size doesn't match {META_FILENAME}"),
        )
        .into_response()
    };
    let mut expected_size = None;
    for file in &meta.thanos.files {
        if file.rel_path == path {
            expected_size = Some(file.size_bytes);
            if declared_len.is_some_and(|len| i64::try_from(len).ok() != Some(file.size_bytes)) {
                return size_mismatch();
            }
        }
    }
    let Some(expected_size) = expected_size else {
        return HttpError::new(StatusCode::BAD_REQUEST, "unexpected file").into_response();
    };
    let Ok(expected_size) = usize::try_from(expected_size) else {
        return size_mismatch();
    };
    let (spooled, written) = match spool_bounded_body(body, expected_size).await {
        Ok(BoundedBody::Complete(file, written)) => (file, written),
        Ok(BoundedBody::TooLarge) => return size_mismatch(),
        Err(err) => {
            warn!(block = %block_id, path, "failed reading block file request body: {err}");
            return HttpError::new(StatusCode::BAD_REQUEST, "failed reading request body")
                .into_response();
        }
    };
    if written == 0 {
        return HttpError::new(StatusCode::BAD_REQUEST, "file cannot be empty").into_response();
    }
    if written != expected_size {
        return size_mismatch();
    }
    if let Err(err) = user_bucket
        .upload_file(&format!("{block_id}/{path}"), &spooled)
        .await
    {
        error!(block = %block_id, path, "failed uploading block file to bucket: {err}");
        return HttpError::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("internal server error (id {})", hex_time_now_nano()),
        )
        .into_response();
    }
    StatusCode::OK.into_response()
}

fn content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(axum::http::header::CONTENT_LENGTH)?
        .to_str()
        .ok()?
        .parse()
        .ok()
}

enum BoundedBody {
    Complete(tempfile::TempPath, usize),
    TooLarge,
}

#[derive(Debug, thiserror::Error)]
enum SpoolError {
    #[error("{0}")]
    Body(#[from] axum::Error),
    #[error("{0}")]
    Io(#[from] std::io::Error),
}

/// Streams the request body frame by frame into a temporary file, never
/// holding more than one frame in memory and stopping as soon as the body
/// exceeds `limit`: the limit is the size the block's meta.json authorizes
/// for this file, not an arbitrary framework default.
async fn spool_bounded_body(body: Body, limit: usize) -> Result<BoundedBody, SpoolError> {
    use tokio::io::AsyncWriteExt;

    let (std_file, path) = tempfile::Builder::new()
        .prefix("block-upload-")
        .tempfile()?
        .into_parts();
    let mut file = tokio::fs::File::from_std(std_file);
    let mut stream = body.into_data_stream();
    let mut written = 0usize;
    while let Some(chunk) = stream.next().await {
        let chunk = chunk?;
        if written.saturating_add(chunk.len()) > limit {
            return Ok(BoundedBody::TooLarge);
        }
        file.write_all(&chunk).await?;
        written += chunk.len();
    }
    file.flush().await?;
    drop(file);
    Ok(BoundedBody::Complete(path, written))
}

pub async fn finish_block_upload_handler(
    State(state): State<Arc<BlockUploadState>>,
    Path(block): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !state.ready {
        return HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "compactor not ready")
            .into_response();
    }
    let tenant = state.request_tenant(tenant_from_headers(&headers).as_deref());
    let (block_id, tenant_id) = match state.parse_block_upload_parameters(&block, tenant.as_deref())
    {
        Ok(v) => v,
        Err(e) => return e.into_response(),
    };
    let user_bucket = state.user_bucket(&tenant_id);
    let (meta, _) = match state.check_block_state(&user_bucket, block_id, true).await {
        Ok(v) => v,
        Err(e) => return e.into_response(),
    };
    let Some(meta) = meta else {
        return HttpError::internal("internal error").into_response();
    };
    if state
        .cfg_provider
        .compactor_block_upload_validation_enabled(&tenant_id)
    {
        let (validation_guard, current) = state.acquire_validation_guard();
        if state.settings.max_validation_concurrency > 0
            && current > state.settings.max_validation_concurrency
        {
            return HttpError::new(
                StatusCode::TOO_MANY_REQUESTS,
                format!(
                    "too many block upload validations in progress, limit is {}",
                    state.settings.max_validation_concurrency
                ),
            )
            .into_response();
        }
        if let Err(_err) = state.upload_validation(&user_bucket, block_id, "").await {
            return HttpError::internal_server_error().into_response();
        }
        let state_clone = Arc::clone(&state);
        tokio::spawn(async move {
            let _validation_guard = validation_guard;
            let validation = state_clone.validate_block(&user_bucket, &tenant_id, block_id, &meta);
            state_clone
                .validate_with_heartbeat(
                    &user_bucket,
                    &tenant_id,
                    block_id,
                    &meta,
                    VALIDATION_HEARTBEAT_INTERVAL,
                    validation,
                )
                .await;
        });
    } else if let Err(_err) = state
        .mark_block_complete(&user_bucket, &tenant_id, block_id, &meta)
        .await
    {
        return HttpError::internal_server_error().into_response();
    }
    StatusCode::OK.into_response()
}

pub async fn get_block_upload_state_handler(
    State(state): State<Arc<BlockUploadState>>,
    Path(block): Path<String>,
    headers: HeaderMap,
) -> Response {
    if !state.ready {
        return HttpError::new(StatusCode::SERVICE_UNAVAILABLE, "compactor not ready")
            .into_response();
    }
    let tenant = state.request_tenant(tenant_from_headers(&headers).as_deref());
    let (block_id, tenant_id) = match state.parse_block_upload_parameters(&block, tenant.as_deref())
    {
        Ok(v) => v,
        Err(e) => return e.into_response(),
    };
    let user_bucket = state.user_bucket(&tenant_id);
    let (state_kind, _, validation) =
        match state.get_block_upload_state(&user_bucket, block_id).await {
            Ok(v) => v,
            Err(_) => return HttpError::internal_server_error().into_response(),
        };
    let result = match state_kind {
        BlockUploadStateKind::Complete => BlockUploadStateResult {
            state: "complete".to_string(),
            error: String::new(),
        },
        BlockUploadStateKind::UploadNotStarted => {
            return HttpError::new(StatusCode::NOT_FOUND, "block doesn't exist").into_response()
        }
        BlockUploadStateKind::ValidationStale | BlockUploadStateKind::UploadInProgress => {
            BlockUploadStateResult {
                state: "uploading".to_string(),
                error: String::new(),
            }
        }
        BlockUploadStateKind::ValidationInProgress => BlockUploadStateResult {
            state: "validating".to_string(),
            error: String::new(),
        },
        BlockUploadStateKind::ValidationFailed => BlockUploadStateResult {
            state: "failed".to_string(),
            error: validation.map(|v| v.error).unwrap_or_default(),
        },
        BlockUploadStateKind::Unknown => {
            return HttpError::internal("unknown block upload state").into_response()
        }
    };
    Json(result).into_response()
}

fn is_allowed_rel_path(path: &str) -> bool {
    if path == "index" {
        return true;
    }
    let Some(rest) = path.strip_prefix("chunks/") else {
        return false;
    };
    rest.len() == 6 && rest.bytes().all(|b| b.is_ascii_digit())
}

pub fn block_upload_routes() -> axum::Router<Arc<BlockUploadState>> {
    use axum::routing::{get, post};
    axum::Router::new()
        .route(
            "/api/v1/upload/block/:block/start",
            post(start_block_upload_handler),
        )
        .route(
            "/api/v1/upload/block/:block/files",
            post(upload_block_file_handler).layer(DefaultBodyLimit::disable()),
        )
        .route(
            "/api/v1/upload/block/:block/finish",
            post(finish_block_upload_handler),
        )
        .route(
            "/api/v1/upload/block/:block/check",
            get(get_block_upload_state_handler),
        )
}

#[cfg(test)]
mod spool_tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn counted_body(chunks: usize, chunk_len: usize, polled: Arc<AtomicUsize>) -> Body {
        let stream = futures::stream::iter(0..chunks).map(move |i| {
            polled.fetch_add(1, Ordering::SeqCst);
            Ok::<_, std::io::Error>(Bytes::from(vec![(i % 251) as u8; chunk_len]))
        });
        Body::from_stream(stream)
    }

    #[tokio::test]
    async fn large_body_is_streamed_to_disk_with_exact_size() {
        let chunk_len = 1 << 20;
        let chunks = 48;
        let polled = Arc::new(AtomicUsize::new(0));
        let body = counted_body(chunks, chunk_len, Arc::clone(&polled));
        let outcome = spool_bounded_body(body, chunks * chunk_len)
            .await
            .expect("spool");
        let BoundedBody::Complete(path, written) = outcome else {
            panic!("expected complete body");
        };
        assert_eq!(written, chunks * chunk_len);
        assert_eq!(polled.load(Ordering::SeqCst), chunks);
        let on_disk = std::fs::metadata(&path).expect("temp file").len();
        assert_eq!(on_disk, (chunks * chunk_len) as u64);
        let bytes = std::fs::read(&path).expect("read back");
        for (i, window) in bytes.chunks(chunk_len).enumerate() {
            assert!(window.iter().all(|b| *b == (i % 251) as u8), "chunk {i}");
        }
        let kept = path.to_path_buf();
        drop(path);
        assert!(!kept.exists(), "temp file must be removed on drop");
    }

    #[tokio::test]
    async fn oversized_body_is_rejected_mid_stream() {
        let polled = Arc::new(AtomicUsize::new(0));
        let body = counted_body(10_000, 1024, Arc::clone(&polled));
        let outcome = spool_bounded_body(body, 3 * 1024 + 10)
            .await
            .expect("spool");
        assert!(matches!(outcome, BoundedBody::TooLarge));
        assert!(
            polled.load(Ordering::SeqCst) <= 4,
            "stream must stop at the first frame over the limit, polled {}",
            polled.load(Ordering::SeqCst)
        );
    }

    #[tokio::test]
    async fn short_body_reports_actual_length() {
        let polled = Arc::new(AtomicUsize::new(0));
        let body = counted_body(2, 100, polled);
        let BoundedBody::Complete(_path, written) =
            spool_bounded_body(body, 1000).await.expect("spool")
        else {
            panic!("expected complete body");
        };
        assert_eq!(written, 200);
    }
}
