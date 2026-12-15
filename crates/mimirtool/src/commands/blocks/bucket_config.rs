//! Bucket configuration and client construction for mimirtool commands.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/bucket/client.go and
//! github.com/grafana/mimir/pkg/util/objtools/bucket.go.

use anyhow::{anyhow, Result};
use mimir_config::{BucketConfig, GoDuration, S3BucketLookupType};
use mimir_storage::bucket::BucketClient;

use crate::kingpin::Context;
use crate::log::Level;

/// go-kit logger with a fixed prefix, matching log.With(logger, ...).
pub(crate) struct PrefixedLogger {
    level: Level,
    enabled: bool,
    prefix: Vec<(&'static str, String)>,
    sink: Option<std::sync::Arc<std::sync::Mutex<Vec<u8>>>>,
}

impl PrefixedLogger {
    pub(crate) fn new(ctx: &Context, prefix: Vec<(&'static str, String)>) -> Self {
        let level = match ctx.flag("log.level") {
            "" => "info",
            level => level,
        };
        match Level::parse(level) {
            Some(level) => Self {
                level,
                enabled: true,
                prefix,
                sink: None,
            },
            None => Self {
                level: Level::Info,
                enabled: false,
                prefix,
                sink: None,
            },
        }
    }

    pub(crate) fn with_sink(
        mut self,
        sink: Option<std::sync::Arc<std::sync::Mutex<Vec<u8>>>>,
    ) -> Self {
        self.sink = sink;
        self
    }

    fn emit(&self, level: Level, msg: Option<&str>, fields: &[(&str, String)]) {
        if !self.enabled || level < self.level {
            return;
        }
        let ts = mimir_common::logging::format_rfc3339_nano_utc(std::time::SystemTime::now());
        let level_str = match level {
            Level::Debug => "debug",
            Level::Info => "info",
            Level::Warn => "warn",
            Level::Error => "error",
        };
        let mut kvs: Vec<(&str, &str)> = vec![("ts", &ts), ("level", level_str)];
        kvs.extend(self.prefix.iter().map(|(k, v)| (*k, v.as_str())));
        if let Some(msg) = msg {
            kvs.push(("msg", msg));
        }
        kvs.extend(fields.iter().map(|(k, v)| (*k, v.as_str())));
        let line = mimir_common::logging::format_logfmt_line(&kvs);
        let trimmed = line.trim_end_matches('\n');
        if let Some(sink) = &self.sink {
            if let Ok(mut buf) = sink.lock() {
                use std::io::Write;
                let _ = writeln!(&mut *buf, "{trimmed}");
            }
        } else {
            eprintln!("{trimmed}");
        }
    }

    pub(crate) fn info(&self, msg: &str, fields: &[(&str, String)]) {
        self.emit(Level::Info, Some(msg), fields);
    }

    pub(crate) fn info_no_msg(&self, fields: &[(&str, String)]) {
        self.emit(Level::Info, None, fields);
    }

    pub(crate) fn error(&self, msg: &str, fields: &[(&str, String)]) {
        self.emit(Level::Error, Some(msg), fields);
    }
}

fn set_string(dst: &mut String, ctx: &Context, name: &str) {
    if ctx.has(name) {
        *dst = ctx.flag(name).to_string();
    }
}

fn set_bool(dst: &mut bool, ctx: &Context, name: &str) {
    if ctx.has(name) {
        *dst = ctx.bool(name);
    }
}

fn set_i64(dst: &mut i64, ctx: &Context, name: &str) {
    if ctx.has(name) {
        *dst = ctx.int(name);
    }
}

fn set_u64(dst: &mut u64, ctx: &Context, name: &str) {
    if ctx.has(name) {
        *dst = ctx.flag(name).parse().unwrap_or(0);
    }
}

fn set_duration(dst: &mut GoDuration, ctx: &Context, name: &str) {
    if ctx.has(name) {
        *dst = GoDuration(ctx.duration_nanos(name));
    }
}

fn set_lookup(dst: &mut S3BucketLookupType, ctx: &Context, name: &str) {
    if ctx.has(name) {
        if let Ok(value) = S3BucketLookupType::parse(ctx.flag(name)) {
            *dst = value;
        }
    }
}

fn set_http(http: &mut mimir_config::BucketHTTPConfig, ctx: &Context, prefix: &str) {
    set_duration(
        &mut http.idle_conn_timeout,
        ctx,
        &format!("{prefix}http.idle-conn-timeout"),
    );
    set_duration(
        &mut http.response_header_timeout,
        ctx,
        &format!("{prefix}http.response-header-timeout"),
    );
    set_bool(
        &mut http.insecure_skip_verify,
        ctx,
        &format!("{prefix}http.insecure-skip-verify"),
    );
    set_duration(
        &mut http.tls_handshake_timeout,
        ctx,
        &format!("{prefix}tls-handshake-timeout"),
    );
    set_duration(
        &mut http.expect_continue_timeout,
        ctx,
        &format!("{prefix}expect-continue-timeout"),
    );
    set_i64(
        &mut http.max_idle_connections,
        ctx,
        &format!("{prefix}max-idle-connections"),
    );
    set_i64(
        &mut http.max_idle_connections_per_host,
        ctx,
        &format!("{prefix}max-idle-connections-per-host"),
    );
    set_i64(
        &mut http.max_connections_per_host,
        ctx,
        &format!("{prefix}max-connections-per-host"),
    );
    set_bool(
        &mut http.force_attempt_http2,
        ctx,
        &format!("{prefix}http.force-attempt-http2"),
    );
    set_string(
        &mut http.tls_ca_path,
        ctx,
        &format!("{prefix}http.tls-ca-path"),
    );
    set_string(
        &mut http.tls_cert_path,
        ctx,
        &format!("{prefix}http.tls-cert-path"),
    );
    set_string(
        &mut http.tls_key_path,
        ctx,
        &format!("{prefix}http.tls-key-path"),
    );
    set_string(
        &mut http.tls_server_name,
        ctx,
        &format!("{prefix}http.tls-server-name"),
    );
}

/// Builds `bucket.Config` from the standard bucket flags (`--backend`, `--s3.*`, ...).
pub(crate) fn standard_bucket_config(ctx: &Context) -> BucketConfig {
    let mut cfg = BucketConfig::default();
    // RegisterFlagsWithPrefix("") uses an empty default directory for the CLI.
    cfg.backend_cfg.filesystem.dir = String::new();
    set_string(&mut cfg.backend_cfg.backend, ctx, "backend");
    set_string(&mut cfg.storage_prefix, ctx, "storage-prefix");
    set_string(&mut cfg.backend_cfg.filesystem.dir, ctx, "filesystem.dir");

    let s3 = &mut cfg.backend_cfg.s3;
    set_string(&mut s3.access_key_id, ctx, "s3.access-key-id");
    set_string(&mut s3.secret_access_key, ctx, "s3.secret-access-key");
    set_string(&mut s3.session_token, ctx, "s3.session-token");
    set_string(&mut s3.bucket_name, ctx, "s3.bucket-name");
    set_string(&mut s3.region, ctx, "s3.region");
    set_string(&mut s3.endpoint, ctx, "s3.endpoint");
    set_bool(&mut s3.insecure, ctx, "s3.insecure");
    set_string(&mut s3.signature_version, ctx, "s3.signature-version");
    set_string(&mut s3.list_objects_version, ctx, "s3.list-objects-version");
    set_string(&mut s3.storage_class, ctx, "s3.storage-class");
    set_bool(
        &mut s3.native_aws_auth_enabled,
        ctx,
        "s3.native-aws-auth-enabled",
    );
    set_u64(&mut s3.part_size, ctx, "s3.part-size");
    set_bool(&mut s3.send_content_md5, ctx, "s3.send-content-md5");
    set_lookup(&mut s3.bucket_lookup_type, ctx, "s3.bucket-lookup-type");
    set_bool(&mut s3.dualstack_enabled, ctx, "s3.dualstack-enabled");
    set_string(&mut s3.sts_endpoint, ctx, "s3.sts-endpoint");
    set_string(&mut s3.sse.sse_type, ctx, "s3.sse.type");
    set_string(&mut s3.sse.kms_key_id, ctx, "s3.sse.kms-key-id");
    set_string(
        &mut s3.sse.kms_encryption_context,
        ctx,
        "s3.sse.kms-encryption-context",
    );
    set_bool(&mut s3.trace.enabled, ctx, "s3.trace.enabled");
    set_http(&mut s3.http, ctx, "s3.");

    let gcs = &mut cfg.backend_cfg.gcs;
    set_string(&mut gcs.bucket_name, ctx, "gcs.bucket-name");
    set_string(&mut gcs.service_account, ctx, "gcs.service-account");
    set_bool(
        &mut gcs.enable_upload_retries,
        ctx,
        "gcs.enable-upload-retries",
    );
    set_i64(&mut gcs.max_retries, ctx, "gcs.max-retries");
    set_http(&mut gcs.http, ctx, "gcs.");

    let azure = &mut cfg.backend_cfg.azure;
    set_string(&mut azure.account_name, ctx, "azure.account-name");
    set_string(&mut azure.account_key, ctx, "azure.account-key");
    set_string(&mut azure.connection_string, ctx, "azure.connection-string");
    set_string(&mut azure.container_name, ctx, "azure.container-name");
    set_string(&mut azure.endpoint_suffix, ctx, "azure.endpoint-suffix");
    set_i64(&mut azure.max_retries, ctx, "azure.max-retries");
    set_string(&mut azure.user_assigned_id, ctx, "azure.user-assigned-id");
    set_http(&mut azure.http, ctx, "azure.");

    let swift = &mut cfg.backend_cfg.swift;
    set_string(
        &mut swift.application_credential_id,
        ctx,
        "swift.application-credential-id",
    );
    set_string(
        &mut swift.application_credential_name,
        ctx,
        "swift.application-credential-name",
    );
    set_string(
        &mut swift.application_credential_secret,
        ctx,
        "swift.application-credential-secret",
    );
    set_i64(&mut swift.auth_version, ctx, "swift.auth-version");
    set_string(&mut swift.auth_url, ctx, "swift.auth-url");
    set_string(&mut swift.username, ctx, "swift.username");
    set_string(&mut swift.user_domain_name, ctx, "swift.user-domain-name");
    set_string(&mut swift.user_domain_id, ctx, "swift.user-domain-id");
    set_string(&mut swift.user_id, ctx, "swift.user-id");
    set_string(&mut swift.password, ctx, "swift.password");
    set_string(&mut swift.domain_id, ctx, "swift.domain-id");
    set_string(&mut swift.domain_name, ctx, "swift.domain-name");
    set_string(&mut swift.project_id, ctx, "swift.project-id");
    set_string(&mut swift.project_name, ctx, "swift.project-name");
    set_string(&mut swift.project_domain_id, ctx, "swift.project-domain-id");
    set_string(
        &mut swift.project_domain_name,
        ctx,
        "swift.project-domain-name",
    );
    set_string(&mut swift.region_name, ctx, "swift.region-name");
    set_string(&mut swift.container_name, ctx, "swift.container-name");
    set_i64(&mut swift.max_retries, ctx, "swift.max-retries");
    set_duration(&mut swift.connect_timeout, ctx, "swift.connect-timeout");
    set_duration(&mut swift.request_timeout, ctx, "swift.request-timeout");
    cfg
}

pub(crate) fn new_bucket_client(cfg: &BucketConfig, component: &str) -> Result<BucketClient> {
    let mut cfg = cfg.clone();
    if cfg.backend_cfg.backend == "filesystem" && cfg.backend_cfg.filesystem.dir.is_empty() {
        cfg.backend_cfg.filesystem.dir = ".".to_string();
    }
    BucketClient::new_client(&cfg, component, None).map_err(|err| match err {
        mimir_storage::bucket::BucketError::UnsupportedBackend(_) => {
            anyhow!("unsupported storage backend")
        }
        mimir_storage::bucket::BucketError::Config(message) => anyhow!(message),
        other => anyhow!(other.to_string()),
    })
}

pub(crate) fn standard_bucket(ctx: &Context) -> Result<BucketClient> {
    let cfg = standard_bucket_config(ctx);
    new_bucket_client(&cfg, "bucket").map_err(|err| anyhow!("failed to create bucket: {err}"))
}

/// `objtools.BucketConfig` used by `blocks copy` and `blocks undelete`.
pub(crate) fn objtools_bucket_config(ctx: &Context, descriptor: &str) -> BucketConfig {
    let mut cfg = BucketConfig::default();
    cfg.backend_cfg.filesystem.dir = String::new();
    let prefix = if descriptor.is_empty() {
        String::new()
    } else {
        format!("{descriptor}.")
    };
    set_string(
        &mut cfg.backend_cfg.backend,
        ctx,
        &format!("{prefix}backend"),
    );

    let s3 = &mut cfg.backend_cfg.s3;
    set_string(&mut s3.bucket_name, ctx, &format!("s3.{prefix}bucket-name"));
    set_string(&mut s3.endpoint, ctx, &format!("s3.{prefix}endpoint"));
    set_string(
        &mut s3.access_key_id,
        ctx,
        &format!("s3.{prefix}access-key-id"),
    );
    set_string(
        &mut s3.secret_access_key,
        ctx,
        &format!("s3.{prefix}secret-access-key"),
    );
    let mut secure = true;
    set_bool(&mut secure, ctx, &format!("s3.{prefix}secure"));
    s3.insecure = !secure;
    set_u64(&mut s3.part_size, ctx, &format!("s3.{prefix}part-size"));

    let gcs = &mut cfg.backend_cfg.gcs;
    set_string(
        &mut gcs.bucket_name,
        ctx,
        &format!("gcs.{prefix}bucket-name"),
    );

    let azure = &mut cfg.backend_cfg.azure;
    set_string(
        &mut azure.container_name,
        ctx,
        &format!("azure.{prefix}container-name"),
    );
    set_string(
        &mut azure.account_name,
        ctx,
        &format!("azure.{prefix}account-name"),
    );
    set_string(
        &mut azure.account_key,
        ctx,
        &format!("azure.{prefix}account-key"),
    );
    cfg
}

pub(crate) fn objtools_backend(ctx: &Context, descriptor: &str) -> String {
    let name = if descriptor.is_empty() {
        "backend".to_string()
    } else {
        format!("{descriptor}.backend")
    };
    if ctx.has(&name) {
        ctx.flag(&name).to_string()
    } else {
        String::new()
    }
}

/// `objtools.BucketConfig.validate(descriptor)`.
pub(crate) fn validate_objtools(
    ctx: &Context,
    descriptor: &str,
    allow_backfill: bool,
) -> Result<()> {
    let prefix = if descriptor.is_empty() {
        String::new()
    } else {
        format!("{descriptor}.")
    };
    let backend = objtools_backend(ctx, descriptor);
    if backend.is_empty() {
        return Err(anyhow!("--{prefix}backend is missing"));
    }
    let flag = |suffix: &str| {
        if descriptor.is_empty() {
            suffix.to_string()
        } else if let Some((kind, rest)) = suffix.split_once('.') {
            format!("{kind}.{descriptor}.{rest}")
        } else {
            format!("{descriptor}.{suffix}")
        }
    };
    match backend.as_str() {
        "azure" => {
            let container = ctx.flag(&format!("azure.{prefix}container-name"));
            let account = ctx.flag(&format!("azure.{prefix}account-name"));
            let key = ctx.flag(&format!("azure.{prefix}account-key"));
            if container.is_empty() {
                return Err(anyhow!(
                    "the Azure container name ({}) is required",
                    flag("azure.container-name")
                ));
            }
            if account.is_empty() {
                return Err(anyhow!(
                    "the Azure storage account name ({}) is required",
                    flag("azure.account-name")
                ));
            }
            if key.is_empty() {
                return Err(anyhow!(
                    "the Azure storage account key ({}) is required",
                    flag("azure.account-key")
                ));
            }
        }
        "gcs" => {
            if ctx.flag(&format!("gcs.{prefix}bucket-name")).is_empty() {
                return Err(anyhow!(
                    "the GCS bucket name provided in ({}) is required",
                    flag("gcs.bucket-name")
                ));
            }
        }
        "s3" => {
            let bucket = ctx.flag(&format!("s3.{prefix}bucket-name"));
            let endpoint = ctx.flag(&format!("s3.{prefix}endpoint"));
            let access = ctx.flag(&format!("s3.{prefix}access-key-id"));
            let secret = ctx.flag(&format!("s3.{prefix}secret-access-key"));
            if bucket.is_empty() {
                return Err(anyhow!("{} is missing", flag("s3.bucket-name")));
            }
            if endpoint.is_empty() {
                return Err(anyhow!("{} is missing", flag("s3.endpoint")));
            }
            if access.is_empty() != secret.is_empty() {
                return Err(anyhow!(
                    "{} and {} must be set together, or both left empty to use credentials from the environment",
                    flag("s3.access-key-id"),
                    flag("s3.secret-access-key")
                ));
            }
        }
        "backfill" if allow_backfill && descriptor == "destination" => {}
        _ => return Err(anyhow!("unknown backend provided in --{prefix}backend")),
    }
    Ok(())
}

pub(crate) fn objtools_bucket(ctx: &Context, descriptor: &str) -> Result<BucketClient> {
    let cfg = objtools_bucket_config(ctx, descriptor);
    new_bucket_client(&cfg, "bucket").map_err(|err| anyhow!("failed to create bucket: {err}"))
}

pub(crate) fn logger(ctx: &Context) -> crate::log::Logger {
    let level = match ctx.flag("log.level") {
        "" => "info",
        level => level,
    };
    crate::log::Logger::new(level).unwrap_or_default()
}

/// Parses `flagext.Time` values accepted by the kingpin model. `None` means the zero time.
pub(crate) fn parse_time_flag(value: &str) -> Option<i64> {
    if value.is_empty() || value == "0" {
        return None;
    }
    if let Ok(date) = chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d") {
        return Some(date.and_hms_opt(0, 0, 0)?.and_utc().timestamp_millis());
    }
    if let Ok(dt) = chrono::NaiveDateTime::parse_from_str(value, "%Y-%m-%dT%H:%M") {
        return Some(dt.and_utc().timestamp_millis());
    }
    chrono::DateTime::parse_from_rfc3339(value)
        .ok()
        .map(|dt| dt.timestamp_millis())
}

pub(crate) fn format_rfc3339_ms(ms: i64) -> String {
    mimir_common::time::format_rfc3339(ms)
}

pub(crate) fn format_rfc3339_nano_ms(ms: i64) -> String {
    let time = if ms >= 0 {
        std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms as u64)
    } else {
        std::time::UNIX_EPOCH - std::time::Duration::from_millis(ms.unsigned_abs())
    };
    mimir_common::logging::format_rfc3339_nano_utc(time)
}

pub(crate) fn format_duration_ms(ms: i64) -> String {
    mimir_config::format_go_duration(ms.saturating_mul(1_000_000))
}

pub(crate) fn format_go_slice<T: std::fmt::Display>(values: &[T]) -> String {
    let mut out = String::from("[");
    for (i, value) in values.iter().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        out.push_str(&value.to_string());
    }
    out.push(']');
    out
}
