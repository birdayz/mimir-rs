//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/blocks/copy/copy.go.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Result};
use mimir_common::tenant::valid_tenant_id;
use mimir_storage::bucket::BucketClient;
use mimir_storage::shipper::{BlockMeta, META_FILENAME};
use mimir_storage::tsdb_blocks::block::markers::{
    is_deletion_mark_filename, is_no_compact_mark_filename, no_compact_mark_filepath,
    MARKERS_PATHNAME,
};
use tokio::sync::Semaphore;
use ulid::Ulid;

use crate::client::backfill::BucketReader;
use crate::env_var::EnvVarNames;
use crate::kingpin::Context;
use crate::log::Logger;

use super::bucket_config::{
    logger, objtools_backend, objtools_bucket, parse_time_flag, validate_objtools, PrefixedLogger,
};
use super::list::block_on;

const BACKFILL_BACKEND: &str = "backfill";
const COPIED_MARK_FILENAME: &str = "copied";

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let logger = logger(ctx);
    let cfg = CopyConfig::from_context(ctx);
    cfg.validate(ctx)?;
    let user_mapping = cfg.parse_user_mapping()?;

    if cfg.clear_copy_markers {
        block_on(clear_copy_markers(ctx, cfg.clone(), logger.clone()))
            .map_err(|err| anyhow!("failed to clear copy markers: {err}"))?;
        logger.info("finished clearing copy markers", &[]);
        return Ok(());
    }

    let metrics = Arc::new(CopyMetrics::new()?);
    let listener = bind_metrics_listener(&cfg.http_listen)
        .map_err(|err| anyhow!("failed to start HTTP server: {err}"))?;
    logger.info(
        &format!("HTTP server listening on {}", cfg.http_listen),
        &[],
    );
    serve_metrics(listener, metrics.registry.clone());

    let _ = PrefixedLogger::new;
    let success = block_on(run_copy(
        ctx,
        cfg.clone(),
        user_mapping.clone(),
        logger.clone(),
        Arc::clone(&metrics),
    ));
    if cfg.copy_period <= Duration::ZERO {
        if success {
            return Ok(());
        }
        return Err(anyhow!("failed to copy blocks"));
    }
    if cfg.copy_period > Duration::ZERO {
        let period = cfg.copy_period;
        loop {
            std::thread::sleep(period);
            let _ = block_on(run_copy(
                ctx,
                cfg.clone(),
                user_mapping.clone(),
                logger.clone(),
                Arc::clone(&metrics),
            ));
        }
    }
    #[allow(unreachable_code)]
    Ok(())
}

#[derive(Clone, Default)]
struct CopyConfig {
    destination_backend: String,
    backfill_address: String,
    backfill_id: String,
    backfill_key: String,
    backfill_auth_token: String,
    backfill_sleep_time: Duration,
    backfill_tls: crate::client::tls_config::TlsConfig,
    min_block_duration: Duration,
    min_time: Option<i64>,
    max_time: Option<i64>,
    tenant_concurrency: usize,
    block_concurrency: usize,
    copy_period: Duration,
    enabled_users: BTreeSet<String>,
    disabled_users: BTreeSet<String>,
    user_mapping_raw: Vec<String>,
    dry_run: bool,
    skip_no_compact_block_duration_check: bool,
    clear_copy_markers: bool,
    http_listen: String,
    client_side_copy: bool,
    same_backend: bool,
}

impl CopyConfig {
    fn from_context(ctx: &Context) -> Self {
        let csv = |name: &str| -> BTreeSet<String> {
            ctx.flag(name)
                .split(',')
                .filter(|v| !v.is_empty())
                .map(str::to_string)
                .collect()
        };
        Self {
            destination_backend: objtools_backend(ctx, "destination"),
            backfill_address: ctx.flag("backfill.address").to_string(),
            backfill_id: ctx.flag("backfill.id").to_string(),
            backfill_key: ctx.flag("backfill.key").to_string(),
            backfill_auth_token: ctx.flag("backfill.auth-token").to_string(),
            backfill_tls: crate::client::tls_config::TlsConfig {
                ca_path: ctx.flag("backfill.tls-ca-path").to_string(),
                cert_path: ctx.flag("backfill.tls-cert-path").to_string(),
                key_path: ctx.flag("backfill.tls-key-path").to_string(),
                server_name: ctx.flag("backfill.tls-server-name").to_string(),
                insecure_skip_verify: ctx.bool("backfill.tls-insecure-skip-verify"),
                cipher_suites: ctx.flag("backfill.tls-cipher-suites").to_string(),
                min_version: ctx.flag("backfill.tls-min-version").to_string(),
            },
            backfill_sleep_time: if ctx.has("backfill.sleep-time") {
                ctx.duration("backfill.sleep-time")
            } else {
                Duration::from_secs(20)
            },
            min_block_duration: ctx.duration("min-block-duration"),
            min_time: parse_time_flag(ctx.flag("min-time")),
            max_time: parse_time_flag(ctx.flag("max-time")),
            tenant_concurrency: if ctx.has("tenant-concurrency") {
                ctx.int("tenant-concurrency").max(0) as usize
            } else {
                5
            },
            block_concurrency: if ctx.has("block-concurrency") {
                ctx.int("block-concurrency").max(0) as usize
            } else {
                5
            },
            copy_period: ctx.duration("copy-period"),
            enabled_users: csv("enabled-users"),
            disabled_users: csv("disabled-users"),
            user_mapping_raw: if ctx.has("user-mapping") {
                ctx.flag("user-mapping")
                    .split(',')
                    .map(str::to_string)
                    .collect()
            } else {
                Vec::new()
            },
            dry_run: ctx.bool("dry-run"),
            skip_no_compact_block_duration_check: ctx.bool("skip-no-compact-block-duration-check"),
            clear_copy_markers: ctx.bool("clear-copy-markers"),
            http_listen: if ctx.has("http-listen-address") {
                ctx.flag("http-listen-address").to_string()
            } else {
                ":8080".to_string()
            },
            client_side_copy: ctx.bool("client-side-copy"),
            same_backend: objtools_backend(ctx, "source") == objtools_backend(ctx, "destination"),
        }
    }

    fn is_backfill(&self) -> bool {
        self.destination_backend == BACKFILL_BACKEND
    }

    fn validate(&self, ctx: &Context) -> Result<()> {
        if self.clear_copy_markers {
            validate_objtools(ctx, "source", false)?;
        } else if self.is_backfill() {
            validate_objtools(ctx, "source", false)?;
            if self.backfill_address.is_empty() {
                return Err(anyhow!(
                    "-backfill.address is required when -destination.backend is set to backfill"
                ));
            }
            if self.backfill_id.is_empty() {
                return Err(anyhow!(
                    "-backfill.id is required when -destination.backend is set to backfill"
                ));
            }
            if let Err(err) = valid_tenant_id(&self.backfill_id) {
                return Err(anyhow!("-backfill.id is invalid: {err}"));
            }
            if !self.backfill_key.is_empty() && !self.backfill_auth_token.is_empty() {
                return Err(anyhow!(
                    "at most one of -backfill.key and -backfill.auth-token can be set"
                ));
            }
            if !self.user_mapping_raw.is_empty() {
                return Err(anyhow!(
                    "-user-mapping cannot be used with -destination.backend=backfill"
                ));
            }
        } else {
            validate_objtools(ctx, "source", false)?;
            validate_objtools(ctx, "destination", false)?;
        }
        if self.tenant_concurrency < 1 {
            return Err(anyhow!("-tenant-concurrency must be positive"));
        }
        if self.block_concurrency < 1 {
            return Err(anyhow!("-block-concurrency must be positive"));
        }
        if self.copy_period < Duration::ZERO {
            return Err(anyhow!("-copy-period must be non-negative"));
        }
        Ok(())
    }

    fn parse_user_mapping(&self) -> Result<BTreeMap<String, String>> {
        let mut mapping = BTreeMap::new();
        for entry in &self.user_mapping_raw {
            let parts: Vec<&str> = entry.split(':').collect();
            if parts.len() != 2 || parts.contains(&"") {
                return Err(anyhow!("invalid user mapping: {entry}"));
            }
            for id in &parts {
                valid_tenant_id(id).map_err(|err| anyhow!(err.to_string()))?;
            }
            if mapping.contains_key(parts[0]) {
                return Err(anyhow!(
                    "multiple user mappings for source user: {}",
                    parts[0]
                ));
            }
            mapping.insert(parts[0].to_string(), parts[1].to_string());
        }
        Ok(mapping)
    }
}

/// Counters of `copy.go::newMetrics`, kept in one registry shared by every copy cycle and
/// served on the configured HTTP listener.
struct CopyMetrics {
    registry: prometheus::Registry,
    cycles_succeeded: prometheus::IntCounter,
    cycles_failed: prometheus::IntCounter,
    blocks_copied: prometheus::IntCounter,
    blocks_copy_failed: prometheus::IntCounter,
    blocks_already_exist: prometheus::IntCounter,
    blocks_invalid: prometheus::IntCounter,
}

impl CopyMetrics {
    fn new() -> Result<Self> {
        let registry = prometheus::Registry::new();
        let counter = |name: &str, help: &str| -> Result<prometheus::IntCounter> {
            let counter = prometheus::IntCounter::new(name, help)?;
            registry.register(Box::new(counter.clone()))?;
            Ok(counter)
        };
        Ok(Self {
            cycles_succeeded: counter(
                "cortex_blocks_copy_successful_cycles_total",
                "Number of successful blocks copy cycles.",
            )?,
            cycles_failed: counter(
                "cortex_blocks_copy_failed_cycles_total",
                "Number of failed blocks copy cycles.",
            )?,
            blocks_copied: counter(
                "cortex_blocks_copy_blocks_copied_total",
                "Number of blocks copied between buckets.",
            )?,
            blocks_copy_failed: counter(
                "cortex_blocks_copy_blocks_failed_total",
                "Number of blocks that failed to copy.",
            )?,
            blocks_already_exist: counter(
                "cortex_blocks_copy_blocks_already_exist_total",
                "Number of blocks that were not copied because they already exist on the destination.",
            )?,
            blocks_invalid: counter(
                "cortex_blocks_copy_blocks_invalid_total",
                "Number of blocks that were rejected as permanently invalid by the destination.",
            )?,
            registry,
        })
    }
}

/// Go's `ListenAndServe(":8080")` listens on every interface; a bind failure is fatal.
fn bind_metrics_listener(addr: &str) -> std::io::Result<std::net::TcpListener> {
    use std::net::ToSocketAddrs;
    if let Some(port) = addr.strip_prefix(':') {
        return std::net::TcpListener::bind(format!("[::]:{port}"))
            .or_else(|_| std::net::TcpListener::bind(format!("0.0.0.0:{port}")));
    }
    let addrs: Vec<_> = addr.to_socket_addrs()?.collect();
    std::net::TcpListener::bind(&addrs[..])
}

fn serve_metrics(listener: std::net::TcpListener, registry: prometheus::Registry) {
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else {
                continue;
            };
            let registry = registry.clone();
            std::thread::spawn(move || handle_metrics_connection(stream, &registry));
        }
    });
}

fn handle_metrics_connection(mut stream: std::net::TcpStream, registry: &prometheus::Registry) {
    use std::io::{Read, Write};
    let timeout = Some(Duration::from_secs(10));
    let _ = stream.set_read_timeout(timeout);
    let _ = stream.set_write_timeout(timeout);
    let mut head = Vec::new();
    let mut chunk = [0u8; 1024];
    while !head.windows(4).any(|window| window == b"\r\n\r\n") && head.len() < 16 * 1024 {
        match stream.read(&mut chunk) {
            Ok(0) | Err(_) => return,
            Ok(read) => head.extend_from_slice(&chunk[..read]),
        }
    }
    let head = String::from_utf8_lossy(&head);
    let mut request_line = head.lines().next().unwrap_or_default().split_whitespace();
    let method = request_line.next().unwrap_or_default();
    let path = request_line
        .next()
        .unwrap_or_default()
        .split('?')
        .next()
        .unwrap_or_default();
    let (status, content_type, body) = if path == "/metrics" && matches!(method, "GET" | "HEAD") {
        let mut body = Vec::new();
        let encoder = prometheus::TextEncoder::new();
        match prometheus::Encoder::encode(&encoder, &registry.gather(), &mut body) {
            Ok(()) => (
                "200 OK",
                prometheus::Encoder::format_type(&encoder).to_string(),
                body,
            ),
            Err(err) => (
                "500 Internal Server Error",
                "text/plain; charset=utf-8".to_string(),
                format!("{err}\n").into_bytes(),
            ),
        }
    } else {
        (
            "404 Not Found",
            "text/plain; charset=utf-8".to_string(),
            b"404 page not found\n".to_vec(),
        )
    };
    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    let _ = stream.write_all(response.as_bytes());
    if method != "HEAD" {
        let _ = stream.write_all(&body);
    }
    let _ = stream.flush();
}

async fn run_copy(
    ctx: &Context,
    cfg: CopyConfig,
    user_mapping: BTreeMap<String, String>,
    logger: Logger,
    metrics: Arc<CopyMetrics>,
) -> bool {
    match copy_blocks(ctx, &cfg, &user_mapping, &logger, &metrics).await {
        Ok(()) => {
            metrics.cycles_succeeded.inc();
            logger.info(
                "finished copying blocks",
                &[("dryRun", cfg.dry_run.to_string())],
            );
            true
        }
        Err(err) => {
            metrics.cycles_failed.inc();
            logger.error(
                "failed to copy blocks",
                &[
                    ("err", err.to_string()),
                    ("dryRun", cfg.dry_run.to_string()),
                ],
            );
            false
        }
    }
}

async fn copy_blocks(
    ctx: &Context,
    cfg: &CopyConfig,
    user_mapping: &BTreeMap<String, String>,
    logger: &Logger,
    metrics: &Arc<CopyMetrics>,
) -> Result<()> {
    let (source_bucket, copier) = make_copier(ctx, cfg, logger).await?;
    let tenants = list_tenants(&source_bucket)
        .await
        .map_err(|err| anyhow!("failed to list tenants: {err}"))?;
    let semaphore = Arc::new(Semaphore::new(cfg.tenant_concurrency));
    let mut handles = Vec::new();
    for tenant in tenants {
        if !allowed(&cfg.enabled_users, &cfg.disabled_users, &tenant) {
            continue;
        }
        let destination = if cfg.is_backfill() {
            cfg.backfill_id.clone()
        } else {
            user_mapping
                .get(&tenant)
                .cloned()
                .unwrap_or_else(|| tenant.clone())
        };
        let source = source_bucket.clone();
        let copier = copier.clone();
        let cfg = cfg.clone();
        let logger = logger.clone();
        let metrics = Arc::clone(metrics);
        let semaphore = Arc::clone(&semaphore);
        handles.push(tokio::spawn(async move {
            let _permit = semaphore.acquire_owned().await.ok();
            copy_tenant(
                source,
                copier,
                &cfg,
                &tenant,
                &destination,
                &logger,
                &metrics,
            )
            .await
        }));
    }
    wait_all(handles).await
}

async fn wait_all(handles: Vec<tokio::task::JoinHandle<Result<()>>>) -> Result<()> {
    let mut first_err = None;
    for handle in handles {
        match handle.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                if first_err.is_none() {
                    first_err = Some(err);
                }
            }
            Err(err) => {
                if first_err.is_none() {
                    first_err = Some(anyhow!(err.to_string()));
                }
            }
        }
    }
    match first_err {
        Some(err) => Err(err),
        None => Ok(()),
    }
}

#[derive(Clone)]
struct Copier {
    name: String,
    dest: Option<BucketClient>,
    backfill: Option<BackfillTarget>,
    server_side: bool,
}

#[derive(Clone)]
struct BackfillTarget {
    address: String,
    id: String,
    key: String,
    auth_token: String,
    sleep_time: Duration,
    tls: crate::client::tls_config::TlsConfig,
}

async fn make_copier(
    ctx: &Context,
    cfg: &CopyConfig,
    logger: &Logger,
) -> Result<(BucketClient, Copier)> {
    let source = objtools_bucket(ctx, "source")?;
    if cfg.is_backfill() {
        return Ok((
            source,
            Copier {
                name: BACKFILL_BACKEND.to_string(),
                dest: None,
                backfill: Some(BackfillTarget {
                    address: cfg.backfill_address.clone(),
                    id: cfg.backfill_id.clone(),
                    key: cfg.backfill_key.clone(),
                    auth_token: cfg.backfill_auth_token.clone(),
                    sleep_time: cfg.backfill_sleep_time,
                    tls: cfg.backfill_tls.clone(),
                }),
                server_side: false,
            },
        ));
    }
    let dest = objtools_bucket(ctx, "destination")?;
    let server_side = use_server_side_copy(cfg, &source, &dest);
    if !cfg.client_side_copy && cfg.same_backend && !server_side {
        logger.warn(
            "server-side copy is only possible within one s3 endpoint, copying objects client-side",
            &[("backend", cfg.destination_backend.clone())],
        );
    }
    Ok((
        source,
        Copier {
            name: dest.name().to_string(),
            dest: Some(dest),
            backfill: None,
            server_side,
        },
    ))
}

async fn copy_tenant(
    source: BucketClient,
    copier: Copier,
    cfg: &CopyConfig,
    source_tenant: &str,
    destination_tenant: &str,
    logger: &Logger,
    metrics: &Arc<CopyMetrics>,
) -> Result<()> {
    let logger = logger.with(&[
        ("sourceTenantID", source_tenant.to_string()),
        ("destinationTenantID", destination_tenant.to_string()),
    ]);
    let blocks = match list_blocks_for_tenant(&source, source_tenant).await {
        Ok(blocks) => blocks,
        Err(err) => {
            logger.error("failed to list blocks for tenant", &[("err", err.to_string())]);
            return Err(anyhow!(
                "failed to list blocks for tenant {source_tenant}: {err}"
            ));
        }
    };
    let markers = match list_block_markers_for_tenant(&source, source_tenant, &copier.name).await {
        Ok(markers) => markers,
        Err(err) => {
            logger.error(
                "failed to list blocks markers for tenant",
                &[("err", err.to_string())],
            );
            return Err(anyhow!(
                "failed to list block markers for tenant {source_tenant}: {err}"
            ));
        }
    };
    let semaphore = Arc::new(Semaphore::new(cfg.block_concurrency));
    let mut handles = Vec::new();
    for block_id in blocks {
        let block_markers = markers.get(&block_id).cloned().unwrap_or_default();
        let source = source.clone();
        let copier = copier.clone();
        let cfg = cfg.clone();
        let logger = logger.clone();
        let metrics = Arc::clone(metrics);
        let semaphore = Arc::clone(&semaphore);
        let source_tenant = source_tenant.to_string();
        let destination_tenant = destination_tenant.to_string();
        handles.push(tokio::spawn(async move {
            let _permit = semaphore.acquire_owned().await.ok();
            copy_block(
                &source,
                &copier,
                &cfg,
                &source_tenant,
                &destination_tenant,
                block_id,
                block_markers,
                &logger,
                &metrics,
            )
            .await
        }));
    }
    wait_all(handles).await
}

#[derive(Clone, Default)]
struct BlockMarkers {
    deletion: bool,
    copied: bool,
    no_compact: bool,
}

#[allow(clippy::too_many_arguments)]
async fn copy_block(
    source: &BucketClient,
    copier: &Copier,
    cfg: &CopyConfig,
    source_tenant: &str,
    destination_tenant: &str,
    block_id: Ulid,
    markers: BlockMarkers,
    logger: &Logger,
    metrics: &Arc<CopyMetrics>,
) -> Result<()> {
    let logger = logger.with(&[("block", block_id.to_string())]);
    if markers.copied {
        logger.debug("skipping block because it has been copied already", &[]);
        return Ok(());
    }
    if let Some(min) = cfg.min_time {
        if (block_id.timestamp_ms() as i64) < min {
            logger.debug(
                "skipping block, block creation time is lower than the configured min time filter",
                &[
                    ("configured_min_time", format_time(min)),
                    (
                        "block_creation_time",
                        format_time(block_id.timestamp_ms() as i64),
                    ),
                ],
            );
            return Ok(());
        }
    }
    let meta = match load_meta_json_file(source, source_tenant, block_id).await {
        Ok(meta) => meta,
        Err(err) => {
            logger.error(
                "skipping block, failed to read meta.json file",
                &[("err", err.to_string())],
            );
            return Err(err);
        }
    };
    let block_min_time = format_time(meta.min_time);
    let block_max_time = format_time(meta.max_time);
    let logger = logger.with(&[
        ("block_min_time", block_min_time),
        ("block_max_time", block_max_time),
    ]);
    if markers.deletion {
        logger.debug("skipping block because it is marked for deletion", &[]);
        return Ok(());
    }
    if let Some(min) = cfg.min_time {
        if meta.min_time < min {
            logger.debug(
                "skipping block, block min time is less than the configured min time filter",
                &[("configured_min_time", format_time(min))],
            );
            return Ok(());
        }
    }
    if let Some(max) = cfg.max_time {
        if meta.max_time > max {
            logger.debug(
                "skipping block, block max time is greater than the configured max time filter",
                &[("configured_max_time", format_time(max))],
            );
            return Ok(());
        }
    }
    let skip_duration = cfg.skip_no_compact_block_duration_check && markers.no_compact;
    if !skip_duration && cfg.min_block_duration > Duration::ZERO {
        let duration = Duration::from_millis((meta.max_time - meta.min_time).max(0) as u64);
        if duration < cfg.min_block_duration {
            logger.debug(
                "skipping block, block duration is less than the configured minimum duration",
                &[
                    ("block_duration", format_duration(duration)),
                    (
                        "configured_min_duration",
                        format_duration(cfg.min_block_duration),
                    ),
                ],
            );
            return Ok(());
        }
    }
    if cfg.dry_run {
        logger.info("would copy block, but skipping due to dry-run", &[]);
        return Ok(());
    }
    logger.info("copying block", &[]);

    let result = copier
        .copy_block(
            source,
            source_tenant,
            destination_tenant,
            block_id,
            &markers,
        )
        .await;
    match result {
        Ok(()) => {
            metrics.blocks_copied.inc();
            logger.info("block copied successfully", &[]);
        }
        Err(err) if err.to_string() == "block already exists" => {
            metrics.blocks_already_exist.inc();
            logger.info(
                "block already exists on destination, writing copy marker",
                &[],
            );
        }
        Err(err) if err.to_string().starts_with("block is invalid") => {
            metrics.blocks_invalid.inc();
            logger.warn(
                "block is permanently invalid and will not be accepted, writing copy marker to skip",
                &[("err", err.to_string())],
            );
        }
        Err(err) => {
            metrics.blocks_copy_failed.inc();
            logger.error("failed to copy block", &[("err", err.to_string())]);
            return Err(err);
        }
    }
    if let Err(err) = upload_copied_marker(source, source_tenant, block_id, &copier.name).await {
        logger.error(
            "failed to upload copied-marker file for block",
            &[("block", block_id.to_string()), ("err", err.to_string())],
        );
        return Err(err);
    }
    Ok(())
}

impl Copier {
    async fn copy_block(
        &self,
        source: &BucketClient,
        source_tenant: &str,
        destination_tenant: &str,
        block_id: Ulid,
        markers: &BlockMarkers,
    ) -> Result<()> {
        if let Some(target) = &self.backfill {
            let bucket = BucketClientReader {
                bucket: source.with_prefix(source_tenant),
                handle: tokio::runtime::Handle::current(),
            };
            let target = target.clone();
            // The backfill client and the bucket bridge block, so the whole upload runs on the
            // blocking pool and drives bucket futures through the runtime handle.
            let result = tokio::task::spawn_blocking(move || {
                let client =
                    crate::client::client::MimirClient::new(crate::client::client::Config {
                        address: target.address.clone(),
                        id: target.id.clone(),
                        key: target.key.clone(),
                        auth_token: target.auth_token.clone(),
                        tls: target.tls.clone(),
                        ..Default::default()
                    })?;
                client.backfill_block(&bucket, block_id, target.sleep_time)
            })
            .await
            .map_err(|err| anyhow!("backfill task failed: {err}"))?;
            return match result {
                Ok(()) => Ok(()),
                Err(err) if err.is_conflict() => {
                    Err(anyhow!("block already exists"))
                }
                Err(err) => Err(anyhow!(err)),
            };
        }
        let dest = self
            .dest
            .as_ref()
            .ok_or_else(|| anyhow!("destination bucket is missing"))?;
        let exists = dest
            .exists(&format!("{destination_tenant}/{block_id}/{META_FILENAME}"))
            .await
            .map_err(|err| {
                anyhow!("failed to check if block already exists on destination: {err}")
            })?;
        if exists {
            return Err(anyhow!("block already exists"));
        }
        copy_single_block(
            source,
            dest,
            source_tenant,
            destination_tenant,
            block_id,
            markers,
            self.server_side,
        )
        .await
    }
}

/// objtools `CopyFunc`: server-side copy unless `-client-side-copy` is set or the buckets are of
/// different backends. Only S3 has a server-side implementation, and it can only read a source
/// that lives on the destination's own S3 endpoint; distinct endpoints are copied client-side.
fn use_server_side_copy(cfg: &CopyConfig, source: &BucketClient, dest: &BucketClient) -> bool {
    !cfg.client_side_copy && cfg.same_backend && source.same_s3_endpoint(dest)
}

async fn copy_single_block(
    source: &BucketClient,
    dest: &BucketClient,
    source_tenant: &str,
    destination_tenant: &str,
    block_id: Ulid,
    markers: &BlockMarkers,
    server_side: bool,
) -> Result<()> {
    let prefix = format!("{source_tenant}/{block_id}");
    let mut paths = source.list_all(&prefix).await.map_err(|err| {
        anyhow!("copySingleBlock: failed to list block files for {source_tenant}/{block_id}: {err}")
    })?;
    let length = paths.len();
    for i in (0..length).rev() {
        if paths[i].ends_with(META_FILENAME) {
            paths.swap(i, length - 1);
            break;
        }
    }
    if markers.no_compact {
        paths.push(format!(
            "{source_tenant}/{}",
            no_compact_mark_filepath(block_id)
        ));
    }
    let cross_tenant = source_tenant != destination_tenant;
    for full_path in paths {
        let destination_name = if cross_tenant {
            let after = full_path.strip_prefix(source_tenant).ok_or_else(|| {
                anyhow!(
                    "unexpected object path that does not begin with sourceTenantID: path={full_path}, sourceTenantID={source_tenant}"
                )
            })?;
            format!("{destination_tenant}{after}")
        } else {
            full_path.clone()
        };
        let copied = if server_side {
            source
                .server_side_copy(&full_path, dest, &destination_name, "")
                .await
                .map_err(anyhow::Error::from)
        } else {
            copy_object(source, dest, &full_path, &destination_name, COPY_PART_SIZE).await
        };
        copied.map_err(|err| anyhow!("copySingleBlock: failed to copy {full_path}: {err}"))?;
    }
    Ok(())
}

const COPY_PART_SIZE: u64 = 16 * 1024 * 1024;

/// Copies one object without holding it in memory: objects larger than `part_size` are
/// streamed by one GET into a spool file (so a concurrent overwrite cannot splice two revisions)
/// that is then uploaded from disk (multipart on S3).
async fn copy_object(
    source: &BucketClient,
    dest: &BucketClient,
    from: &str,
    to: &str,
    part_size: u64,
) -> Result<()> {
    let size = source.attributes(from).await?.size as u64;
    if size <= part_size {
        let data = source.download(from).await?;
        dest.upload(to, data).await?;
        return Ok(());
    }
    let spool = create_private_spool_dir()?;
    let spool_path = spool.path().join("object");
    let written = source.download_to_file(from, &spool_path).await?;
    if written != size {
        return Err(anyhow!(
            "{from} changed while copying: expected {size} bytes, downloaded {written}"
        ));
    }
    dest.upload_file(to, &spool_path).await?;
    Ok(())
}

/// The spool holds a full copy of tenant data, so no other local user may traverse it.
fn create_private_spool_dir() -> std::io::Result<tempfile::TempDir> {
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    builder.permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700));
    builder.tempdir()
}

async fn upload_copied_marker(
    source: &BucketClient,
    tenant: &str,
    block_id: Ulid,
    target_bucket: &str,
) -> Result<()> {
    let object = format!(
        "{tenant}/{}",
        copied_to_bucket_mark_filename(block_id, target_bucket)
    );
    source
        .upload(&object, Vec::new())
        .await
        .map_err(|err| anyhow!("uploadCopiedMarkerFile: {err}"))
}

fn copied_to_bucket_mark_filename(block_id: Ulid, target_bucket: &str) -> String {
    format!("{MARKERS_PATHNAME}/{block_id}-{COPIED_MARK_FILENAME}-{target_bucket}")
}

fn is_copied_to_bucket_mark_filename(name: &str) -> Option<(Ulid, String)> {
    let mut parts = name.splitn(3, '-');
    let first = parts.next()?;
    let second = parts.next()?;
    let target = parts.next()?;
    if second != COPIED_MARK_FILENAME {
        return None;
    }
    let id = Ulid::from_string(first).ok()?;
    Some((id, target.to_string()))
}

async fn list_tenants(bucket: &BucketClient) -> Result<Vec<String>> {
    let mut names = Vec::new();
    for name in bucket.iter_dir("").await? {
        names.push(name.trim_end_matches('/').to_string());
    }
    Ok(names)
}

async fn list_blocks_for_tenant(bucket: &BucketClient, tenant: &str) -> Result<Vec<Ulid>> {
    let mut blocks = Vec::new();
    for name in bucket.iter_dir(tenant).await? {
        let base = name.trim_end_matches('/').rsplit('/').next().unwrap_or("");
        if let Ok(id) = Ulid::from_string(base) {
            blocks.push(id);
        }
    }
    Ok(blocks)
}

async fn list_block_markers_for_tenant(
    bucket: &BucketClient,
    tenant: &str,
    destination_bucket: &str,
) -> Result<BTreeMap<Ulid, BlockMarkers>> {
    let prefix = format!("{tenant}/{MARKERS_PATHNAME}");
    let mut result: BTreeMap<Ulid, BlockMarkers> = BTreeMap::new();
    for name in bucket.iter_dir(&prefix).await? {
        let marker = name.trim_end_matches('/').rsplit('/').next().unwrap_or("");
        let (id, deletion) = is_deletion_mark_filename(marker);
        if deletion {
            result.entry(id).or_default().deletion = true;
        }
        let (id, no_compact) = is_no_compact_mark_filename(marker);
        if no_compact {
            result.entry(id).or_default().no_compact = true;
        }
        if let Some((id, target)) = is_copied_to_bucket_mark_filename(marker) {
            if target == destination_bucket {
                result.entry(id).or_default().copied = true;
            }
        }
    }
    Ok(result)
}

async fn load_meta_json_file(
    bucket: &BucketClient,
    tenant: &str,
    block_id: Ulid,
) -> Result<BlockMeta> {
    let object = format!("{tenant}/{block_id}/{META_FILENAME}");
    let bytes = bucket
        .download(&object)
        .await
        .map_err(|err| anyhow!("failed to read {object}: {err}"))?;
    serde_json::from_slice(&bytes).map_err(|err| anyhow!("read {object}: {err}"))
}

async fn clear_copy_markers(ctx: &Context, cfg: CopyConfig, logger: Logger) -> Result<()> {
    let source = objtools_bucket(ctx, "source")?;
    let tenants = list_tenants(&source)
        .await
        .map_err(|err| anyhow!("failed to list tenants: {err}"))?;
    let semaphore = Arc::new(Semaphore::new(cfg.tenant_concurrency));
    let mut handles = Vec::new();
    for tenant in tenants {
        if !allowed(&cfg.enabled_users, &cfg.disabled_users, &tenant) {
            continue;
        }
        let source = source.clone();
        let cfg = cfg.clone();
        let logger = logger.clone();
        let semaphore = Arc::clone(&semaphore);
        handles.push(tokio::spawn(async move {
            let _permit = semaphore.acquire_owned().await.ok();
            let prefix = format!("{tenant}/{MARKERS_PATHNAME}");
            let names = match source.iter_dir(&prefix).await {
                Ok(names) => names,
                Err(err) => {
                    return Err(anyhow!("failed to list markers for tenant {tenant}: {err}"));
                }
            };
            for name in names {
                let marker = name.trim_end_matches('/').rsplit('/').next().unwrap_or("");
                if is_copied_to_bucket_mark_filename(marker).is_none() {
                    continue;
                }
                let object = format!("{prefix}/{marker}");
                if cfg.dry_run {
                    logger.info(
                        "would delete copy marker, but skipping due to dry-run",
                        &[("tenantID", tenant.clone()), ("marker", object.clone())],
                    );
                    continue;
                }
                logger.info(
                    "deleting copy marker",
                    &[("tenantID", tenant.clone()), ("marker", object.clone())],
                );
                if let Err(err) = source.delete(&object).await {
                    logger.error(
                        "failed to delete copy marker",
                        &[
                            ("tenantID", tenant.clone()),
                            ("marker", object.clone()),
                            ("err", err.to_string()),
                        ],
                    );
                    return Err(anyhow!("failed to delete copy marker {object}: {err}"));
                }
            }
            Ok(())
        }));
    }
    wait_all(handles).await
}

fn allowed(enabled: &BTreeSet<String>, disabled: &BTreeSet<String>, tenant: &str) -> bool {
    if !enabled.is_empty() && !enabled.contains(tenant) {
        return false;
    }
    if disabled.contains(tenant) {
        return false;
    }
    true
}

fn format_time(ms: i64) -> String {
    super::bucket_config::format_rfc3339_nano_ms(ms)
}

fn format_duration(duration: Duration) -> String {
    mimir_config::format_go_duration(duration.as_nanos().min(i64::MAX as u128) as i64)
}

/// Synchronous view of a bucket for the backfill client. It must only be used from a blocking
/// thread; futures are driven through the runtime handle instead of `block_in_place`.
struct BucketClientReader {
    bucket: BucketClient,
    handle: tokio::runtime::Handle,
}

impl BucketReader for BucketClientReader {
    fn get(&self, name: &str) -> Result<Vec<u8>, String> {
        self.handle
            .block_on(self.bucket.download(name))
            .map(|b| b.to_vec())
            .map_err(|err| err.to_string())
    }

    fn attributes(&self, name: &str) -> Result<crate::client::backfill::ObjectAttributes, String> {
        self.handle
            .block_on(self.bucket.attributes(name))
            .map(|attrs| crate::client::backfill::ObjectAttributes {
                size: attrs.size as i64,
            })
            .map_err(|err| err.to_string())
    }

    fn iter(
        &self,
        prefix: &str,
        visit: &mut dyn FnMut(&str) -> Result<(), String>,
    ) -> Result<(), String> {
        for name in self
            .handle
            .block_on(self.bucket.list_all(prefix))
            .map_err(|err| err.to_string())?
        {
            visit(&name)?;
        }
        Ok(())
    }

    fn open(&self, name: &str) -> Result<(Box<dyn std::io::Read + Send>, i64), String> {
        let size = self.attributes(name)?.size;
        let reader = RangedObjectReader {
            bucket: self.bucket.clone(),
            handle: self.handle.clone(),
            name: name.to_string(),
            size: size.max(0) as u64,
            offset: 0,
            part: bytes::Bytes::new(),
        };
        Ok((Box::new(reader), size))
    }
}

/// Reads an object lazily in `COPY_PART_SIZE` ranges so an upload never holds a whole object.
struct RangedObjectReader {
    bucket: BucketClient,
    handle: tokio::runtime::Handle,
    name: String,
    size: u64,
    offset: u64,
    part: bytes::Bytes,
}

impl std::io::Read for RangedObjectReader {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.part.is_empty() {
            if self.offset >= self.size {
                return Ok(0);
            }
            let length = COPY_PART_SIZE.min(self.size - self.offset);
            self.part = self
                .handle
                .block_on(self.bucket.get_range(&self.name, self.offset, length))
                .map_err(std::io::Error::other)?;
            if self.part.is_empty() {
                return Err(std::io::Error::from(std::io::ErrorKind::UnexpectedEof));
            }
            self.offset += self.part.len() as u64;
        }
        let n = buf.len().min(self.part.len());
        buf[..n].copy_from_slice(&self.part[..n]);
        bytes::Buf::advance(&mut self.part, n);
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copied_marker_round_trip() {
        let id = Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        let path = copied_to_bucket_mark_filename(id, "bucket-a");
        assert_eq!(path, "markers/01ARZ3NDEKTSV4RRFFQ69G5FAV-copied-bucket-a");
        assert_eq!(
            is_copied_to_bucket_mark_filename("01ARZ3NDEKTSV4RRFFQ69G5FAV-copied-bucket-a"),
            Some((id, "bucket-a".to_string()))
        );
        assert!(is_copied_to_bucket_mark_filename("bad").is_none());
    }

    #[test]
    fn csv_and_user_filters() {
        let enabled: BTreeSet<String> = ["a".to_string()].into();
        let disabled: BTreeSet<String> = ["b".to_string()].into();
        assert!(allowed(&enabled, &disabled, "a"));
        assert!(!allowed(&enabled, &disabled, "b"));
        assert!(!allowed(&enabled, &disabled, "c"));
        assert!(allowed(&BTreeSet::new(), &BTreeSet::new(), "c"));
    }

    #[test]
    fn objtools_validation_errors() {
        let mut ctx = Context::new(Vec::new());
        ctx.set_flag("source.backend", "s3", true);
        let err = validate_objtools(&ctx, "source", false).unwrap_err();
        assert_eq!(err.to_string(), "s3.source.bucket-name is missing");
        ctx.set_flag("s3.source.bucket-name", "bucket", true);
        ctx.set_flag("s3.source.endpoint", "endpoint", true);
        ctx.set_flag("s3.source.access-key-id", "a", true);
        let err = validate_objtools(&ctx, "source", false).unwrap_err();
        assert!(err.to_string().contains("must be set together"));
    }

    fn scrape(addr: std::net::SocketAddr, path: &str) -> String {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(addr).unwrap();
        write!(stream, "GET {path} HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n").unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    }

    #[test]
    fn metrics_listener_serves_the_shared_registry_across_cycles() {
        let metrics = Arc::new(CopyMetrics::new().unwrap());
        let listener = bind_metrics_listener("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        serve_metrics(listener, metrics.registry.clone());

        let first = scrape(addr, "/metrics");
        assert!(first.starts_with("HTTP/1.1 200 OK"), "{first}");
        assert!(first.contains("cortex_blocks_copy_successful_cycles_total 0"), "{first}");

        metrics.cycles_succeeded.inc();
        metrics.blocks_copied.inc_by(2);
        let second = scrape(addr, "/metrics");
        assert!(second.contains("cortex_blocks_copy_successful_cycles_total 1"), "{second}");
        assert!(second.contains("cortex_blocks_copy_blocks_copied_total 2"), "{second}");

        assert!(scrape(addr, "/other").starts_with("HTTP/1.1 404"));
    }

    #[test]
    fn metrics_listener_bind_failure_is_reported() {
        let held = bind_metrics_listener("127.0.0.1:0").unwrap();
        let addr = held.local_addr().unwrap().to_string();
        assert!(bind_metrics_listener(&addr).is_err());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copy_object_streams_large_objects_in_ranges() {
        let source = BucketClient::new_in_memory("src");
        let dest = BucketClient::new_in_memory("dst");
        let payload: Vec<u8> = (0u8..=250).collect();
        source.upload("t/index", payload.clone()).await.unwrap();
        source.upload("t/small", b"abc".to_vec()).await.unwrap();
        copy_object(&source, &dest, "t/index", "u/index", 16).await.unwrap();
        copy_object(&source, &dest, "t/small", "u/small", 16).await.unwrap();
        assert_eq!(payload, dest.download("u/index").await.unwrap().to_vec());
        assert_eq!(b"abc".to_vec(), dest.download("u/small").await.unwrap().to_vec());
    }

    #[cfg(unix)]
    #[test]
    fn spool_dir_is_private_to_the_owner() {
        use std::os::unix::fs::PermissionsExt;
        let spool = create_private_spool_dir().unwrap();
        let mode = std::fs::metadata(spool.path()).unwrap().permissions().mode();
        assert_eq!(0o700, mode & 0o7777);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copy_object_fails_and_keeps_dest_when_the_size_changes_between_head_and_get() {
        #[derive(Debug)]
        struct GrowingHeadStore(object_store::memory::InMemory);
        impl std::fmt::Display for GrowingHeadStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("GrowingHeadStore")
            }
        }
        #[async_trait::async_trait]
        impl object_store::ObjectStore for GrowingHeadStore {
            async fn put_opts(
                &self,
                location: &object_store::path::Path,
                payload: object_store::PutPayload,
                opts: object_store::PutOptions,
            ) -> object_store::Result<object_store::PutResult> {
                self.0.put_opts(location, payload, opts).await
            }
            async fn put_multipart_opts(
                &self,
                location: &object_store::path::Path,
                opts: object_store::PutMultipartOpts,
            ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
                self.0.put_multipart_opts(location, opts).await
            }
            async fn get_opts(
                &self,
                location: &object_store::path::Path,
                options: object_store::GetOptions,
            ) -> object_store::Result<object_store::GetResult> {
                let head = options.head;
                let mut result = self.0.get_opts(location, options).await?;
                if head {
                    result.meta.size += 5;
                }
                Ok(result)
            }
            async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
                self.0.delete(location).await
            }
            fn list(
                &self,
                prefix: Option<&object_store::path::Path>,
            ) -> futures::stream::BoxStream<'_, object_store::Result<object_store::ObjectMeta>> {
                self.0.list(prefix)
            }
            async fn list_with_delimiter(
                &self,
                prefix: Option<&object_store::path::Path>,
            ) -> object_store::Result<object_store::ListResult> {
                self.0.list_with_delimiter(prefix).await
            }
            async fn copy(
                &self,
                from: &object_store::path::Path,
                to: &object_store::path::Path,
            ) -> object_store::Result<()> {
                self.0.copy(from, to).await
            }
            async fn copy_if_not_exists(
                &self,
                from: &object_store::path::Path,
                to: &object_store::path::Path,
            ) -> object_store::Result<()> {
                self.0.copy_if_not_exists(from, to).await
            }
        }

        let source = BucketClient::from_object_store(
            Arc::new(GrowingHeadStore(object_store::memory::InMemory::new())),
            "src",
            "INMEMORY",
        );
        let dest = BucketClient::new_in_memory("dst");
        source.upload("t/index", (0..100u32).map(|i| i as u8).collect::<Vec<_>>()).await.unwrap();
        dest.upload("u/index", b"keep".to_vec()).await.unwrap();
        let err = copy_object(&source, &dest, "t/index", "u/index", 16).await.unwrap_err();
        assert!(err.to_string().contains("changed while copying"), "{err}");
        assert_eq!(b"keep".to_vec(), dest.download("u/index").await.unwrap().to_vec());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn copy_object_fetches_a_multipart_sized_object_with_one_get() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        #[derive(Debug)]
        struct CountingStore {
            inner: object_store::memory::InMemory,
            gets: AtomicUsize,
            ranged_gets: AtomicUsize,
        }
        impl std::fmt::Display for CountingStore {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("CountingStore")
            }
        }
        #[async_trait::async_trait]
        impl object_store::ObjectStore for CountingStore {
            async fn put_opts(
                &self,
                location: &object_store::path::Path,
                payload: object_store::PutPayload,
                opts: object_store::PutOptions,
            ) -> object_store::Result<object_store::PutResult> {
                self.inner.put_opts(location, payload, opts).await
            }
            async fn put_multipart_opts(
                &self,
                location: &object_store::path::Path,
                opts: object_store::PutMultipartOpts,
            ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
                self.inner.put_multipart_opts(location, opts).await
            }
            async fn get_opts(
                &self,
                location: &object_store::path::Path,
                options: object_store::GetOptions,
            ) -> object_store::Result<object_store::GetResult> {
                if !options.head {
                    self.gets.fetch_add(1, Ordering::SeqCst);
                    if options.range.is_some() {
                        self.ranged_gets.fetch_add(1, Ordering::SeqCst);
                    }
                }
                self.inner.get_opts(location, options).await
            }
            async fn delete(&self, location: &object_store::path::Path) -> object_store::Result<()> {
                self.inner.delete(location).await
            }
            fn list(
                &self,
                prefix: Option<&object_store::path::Path>,
            ) -> futures::stream::BoxStream<'_, object_store::Result<object_store::ObjectMeta>> {
                self.inner.list(prefix)
            }
            async fn list_with_delimiter(
                &self,
                prefix: Option<&object_store::path::Path>,
            ) -> object_store::Result<object_store::ListResult> {
                self.inner.list_with_delimiter(prefix).await
            }
            async fn copy(
                &self,
                from: &object_store::path::Path,
                to: &object_store::path::Path,
            ) -> object_store::Result<()> {
                self.inner.copy(from, to).await
            }
            async fn copy_if_not_exists(
                &self,
                from: &object_store::path::Path,
                to: &object_store::path::Path,
            ) -> object_store::Result<()> {
                self.inner.copy_if_not_exists(from, to).await
            }
        }

        let store = Arc::new(CountingStore {
            inner: object_store::memory::InMemory::new(),
            gets: AtomicUsize::new(0),
            ranged_gets: AtomicUsize::new(0),
        });
        let source = BucketClient::from_object_store(
            Arc::clone(&store) as Arc<dyn object_store::ObjectStore>,
            "src",
            "INMEMORY",
        );
        let dest = BucketClient::new_in_memory("dst");
        let payload: Vec<u8> = (0..100u32).map(|i| i as u8).collect();
        source.upload("t/index", payload.clone()).await.unwrap();
        copy_object(&source, &dest, "t/index", "u/index", 16).await.unwrap();
        assert_eq!(payload, dest.download("u/index").await.unwrap().to_vec());
        assert_eq!(1, store.gets.load(Ordering::SeqCst), "one GET per object, never one per part");
        assert_eq!(0, store.ranged_gets.load(Ordering::SeqCst));
    }

    #[test]
    fn backfill_copy_runs_on_a_current_thread_runtime() {
        use std::io::{Read, Write};
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let requests = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let thread_requests = Arc::clone(&requests);
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(mut stream) = stream else { return };
                let mut buffer = Vec::new();
                let mut chunk = [0u8; 4096];
                let (head_end, length) = loop {
                    let read = stream.read(&mut chunk).unwrap_or(0);
                    if read == 0 {
                        break (0, 0);
                    }
                    buffer.extend_from_slice(&chunk[..read]);
                    if let Some(pos) = buffer.windows(4).position(|w| w == b"\r\n\r\n") {
                        let head = String::from_utf8_lossy(&buffer[..pos]).to_ascii_lowercase();
                        let length = head
                            .lines()
                            .find_map(|l| l.strip_prefix("content-length:").map(|v| v.trim().parse::<usize>().unwrap()))
                            .unwrap_or(0);
                        break (pos + 4, length);
                    }
                };
                while head_end > 0 && buffer.len() < head_end + length {
                    let read = stream.read(&mut chunk).unwrap_or(0);
                    if read == 0 {
                        break;
                    }
                    buffer.extend_from_slice(&chunk[..read]);
                }
                let line = String::from_utf8_lossy(&buffer).lines().next().unwrap_or_default().to_string();
                thread_requests.lock().unwrap().push(line);
                let body = r#"{"result":"complete"}"#;
                let _ = write!(
                    stream,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
            }
        });

        let block_id = Ulid::from_parts(1000, 0);
        let meta = serde_json::to_vec(&crate::client::backfill::BlockMeta {
            ulid: block_id,
            version: crate::client::backfill::TSDB_VERSION_1,
            min_time: 100,
            max_time: 200,
            thanos: Default::default(),
        })
        .unwrap();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let source = BucketClient::new_in_memory("src");
            source.upload(&format!("tenant/{block_id}/meta.json"), meta).await.unwrap();
            source.upload(&format!("tenant/{block_id}/index"), b"index".to_vec()).await.unwrap();
            source.upload(&format!("tenant/{block_id}/chunks/000001"), b"chunk".to_vec()).await.unwrap();
            let copier = Copier {
                name: BACKFILL_BACKEND.to_string(),
                dest: None,
                backfill: Some(BackfillTarget {
                    address,
                    id: "tenant".to_string(),
                    key: String::new(),
                    auth_token: String::new(),
                    sleep_time: Duration::from_millis(0),
                    tls: Default::default(),
                }),
                server_side: false,
            };
            copier
                .copy_block(&source, "tenant", "tenant", block_id, &BlockMarkers::default())
                .await
                .unwrap();
        });
        let lines = requests.lock().unwrap().clone();
        assert!(lines.iter().any(|l| l.contains("/start")), "{lines:?}");
        assert_eq!(2, lines.iter().filter(|l| l.contains("/files?path=")).count(), "{lines:?}");
        assert!(lines.iter().any(|l| l.contains("/finish")), "{lines:?}");
    }

    #[test]
    fn marker_helpers_match_upstream() {
        let id = Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        assert_eq!(
            is_copied_to_bucket_mark_filename("01ARZ3NDEKTSV4RRFFQ69G5FAV-copied-b"),
            Some((id, "b".to_string()))
        );
    }

    fn s3_client(mock: &super::super::s3_versions::mock::MockS3) -> BucketClient {
        BucketClient::from_s3(
            mimir_storage::bucket::s3::S3Bucket::new(
                &mimir_config::S3Config {
                    endpoint: mock.endpoint.clone(),
                    region: "us-east-1".to_string(),
                    bucket_name: "bkt".to_string(),
                    access_key_id: "AKIDEXAMPLE".to_string(),
                    secret_access_key: "secret".to_string(),
                    insecure: true,
                    ..Default::default()
                },
                "mimirtool",
            )
            .unwrap(),
        )
    }

    #[tokio::test]
    async fn s3_to_s3_block_copy_is_a_server_side_copy_that_never_reads_the_objects() {
        let mock = super::super::s3_versions::mock::MockS3::start("bkt", 0);
        let block_id = Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        mock.put(&format!("src/{block_id}/meta.json"), b"{}", 10);
        mock.put(&format!("src/{block_id}/index"), b"index-bytes", 10);
        mock.put(&format!("src/{block_id}/chunks/000001"), b"chunk-bytes", 10);
        mock.put(&format!("src/markers/{block_id}-no-compact-mark.json"), b"mark", 10);
        let client = s3_client(&mock);
        let markers = BlockMarkers {
            no_compact: true,
            ..Default::default()
        };
        copy_single_block(&client, &client, "src", "dst", block_id, &markers, true)
            .await
            .unwrap();
        assert_eq!(Some(b"{}".to_vec()), mock.current(&format!("dst/{block_id}/meta.json")));
        assert_eq!(Some(b"index-bytes".to_vec()), mock.current(&format!("dst/{block_id}/index")));
        assert_eq!(Some(b"chunk-bytes".to_vec()), mock.current(&format!("dst/{block_id}/chunks/000001")));
        assert_eq!(
            Some(b"mark".to_vec()),
            mock.current(&format!("dst/markers/{block_id}-no-compact-mark.json"))
        );
        let mutations = mock.mutations();
        assert_eq!(4, mutations.len(), "{mutations:?}");
        assert!(mutations.iter().all(|line| line.starts_with("PUT dst/")), "{mutations:?}");
        assert!(mutations[2].contains("meta.json"), "meta.json goes last of the block files: {mutations:?}");
        let log = mock.state.lock().unwrap().log.clone();
        assert!(
            log.iter().all(|line| !line.starts_with("GET ") || line.starts_with("GET  ")),
            "object contents must not be downloaded: {log:?}"
        );
    }

    #[tokio::test]
    async fn a_failed_server_side_copy_fails_the_block_copy() {
        let mock = super::super::s3_versions::mock::MockS3::start("bkt", 0);
        let block_id = Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        mock.put(&format!("src/{block_id}/index"), b"index-bytes", 10);
        mock.put(&format!("src/{block_id}/meta.json"), b"{}", 10);
        let client = s3_client(&mock);
        // The no-compact marker is listed in the markers but missing from the bucket.
        let markers = BlockMarkers {
            no_compact: true,
            ..Default::default()
        };
        let err = copy_single_block(&client, &client, "src", "dst", block_id, &markers, true)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("copySingleBlock: failed to copy src/markers/"), "{err}");
    }

    #[tokio::test]
    async fn distinct_s3_endpoints_are_copied_client_side_never_server_side() {
        let source_mock = super::super::s3_versions::mock::MockS3::start("bkt", 0);
        let dest_mock = super::super::s3_versions::mock::MockS3::start("bkt", 0);
        let block_id = Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        for (mock, bytes) in [(&source_mock, "from-source"), (&dest_mock, "from-destination")] {
            mock.put(&format!("src/{block_id}/meta.json"), b"{}", 10);
            mock.put(&format!("src/{block_id}/index"), bytes.as_bytes(), 10);
        }
        let source = s3_client(&source_mock);
        let dest = s3_client(&dest_mock);
        assert!(source.same_s3_endpoint(&source));
        assert!(!source.same_s3_endpoint(&dest));
        let cfg = CopyConfig {
            same_backend: true,
            ..Default::default()
        };
        let server_side = use_server_side_copy(&cfg, &source, &dest);
        assert!(!server_side);
        copy_single_block(&source, &dest, "src", "dst", block_id, &BlockMarkers::default(), server_side)
            .await
            .unwrap();
        assert_eq!(
            Some(b"from-source".to_vec()),
            dest_mock.current(&format!("dst/{block_id}/index")),
            "the destination must receive the source endpoint's bytes"
        );
        assert!(
            dest_mock.mutations().iter().all(|line| line.starts_with("PUT dst/")),
            "{:?}",
            dest_mock.mutations()
        );
    }

    #[test]
    fn server_side_copy_is_selected_only_for_two_s3_buckets_without_client_side_copy() {
        let mock = super::super::s3_versions::mock::MockS3::start("bkt", 0);
        let s3 = s3_client(&mock);
        let memory = BucketClient::new_in_memory("mem");
        let cfg = |client_side_copy, same_backend| CopyConfig {
            client_side_copy,
            same_backend,
            ..Default::default()
        };
        assert!(use_server_side_copy(&cfg(false, true), &s3, &s3));
        assert!(!use_server_side_copy(&cfg(true, true), &s3, &s3), "-client-side-copy wins");
        assert!(!use_server_side_copy(&cfg(false, false), &s3, &s3), "different backends");
        assert!(!use_server_side_copy(&cfg(false, true), &memory, &memory), "no server-side copy outside s3");
        assert!(!use_server_side_copy(&cfg(false, true), &s3, &memory));
    }

    #[tokio::test]
    async fn copy_tenant_logs_tenant_ids_and_millisecond_block_max_time() {
        let source = BucketClient::new_in_memory("src");
        let dest = BucketClient::new_in_memory("dst");
        let block_id = Ulid::from_string("01ARZ3NDEKTSV4RRFFQ69G5FAV").unwrap();
        let meta = serde_json::json!({
            "ulid": block_id.to_string(),
            "minTime": 1_797_333_720_000_i64,
            "maxTime": 1_797_334_260_001_i64,
            "stats": {},
            "compaction": { "level": 1 },
            "version": 1
        });
        source
            .upload(
                &format!("tenant-src/{block_id}/meta.json"),
                bytes::Bytes::from(meta.to_string()),
            )
            .await
            .unwrap();
        source
            .upload(
                &format!("tenant-src/{block_id}/index"),
                bytes::Bytes::from_static(b"idx"),
            )
            .await
            .unwrap();

        let sink = Arc::new(std::sync::Mutex::new(Vec::new()));
        let logger = Logger::new("info").unwrap().with_sink(Arc::clone(&sink));
        let metrics = Arc::new(CopyMetrics::new().unwrap());
        let cfg = CopyConfig {
            block_concurrency: 1,
            ..Default::default()
        };
        let copier = Copier {
            name: "dst".to_string(),
            dest: Some(dest),
            backfill: None,
            server_side: false,
        };
        copy_tenant(
            source,
            copier,
            &cfg,
            "tenant-src",
            "tenant-dst",
            &logger,
            &metrics,
        )
        .await
        .unwrap();

        let output = String::from_utf8(sink.lock().unwrap().clone()).unwrap();
        let copying_line = output
            .lines()
            .find(|line| line.contains(r#"msg="copying block""#))
            .unwrap_or_else(|| panic!("missing copying block log line: {output}"));
        assert!(copying_line.contains("sourceTenantID=tenant-src"), "{copying_line}");
        assert!(copying_line.contains("destinationTenantID=tenant-dst"), "{copying_line}");
        assert!(copying_line.contains(&format!("block={block_id}")), "{copying_line}");
        assert!(
            copying_line.contains("block_max_time=2026-12-15T11:31:00.001Z"),
            "{copying_line}"
        );
    }
}
