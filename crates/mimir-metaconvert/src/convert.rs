//! Bucket traversal and meta.json conversion.
//!
//! Ported from github.com/grafana/mimir/cmd/metaconvert/main.go (convertTenantBlocks,
//! uploadMetadata) and github.com/grafana/mimir/pkg/storage/tsdb/block/{block,meta}.go.

use mimir_common::logging::{LogLevel, Logger};
use mimir_storage::shipper::{download_meta, is_block_dir, BlockMeta};
use serde_json::Value;

use crate::cli::{parse_args, Config, ParseOutcome};
use crate::logging::ConvertLogger;
use crate::meta_json::{encode_meta_json, COMPACTOR_SHARD_ID_EXTERNAL_LABEL, META_FILENAME};

/// convertTenantBlocks from cmd/metaconvert/main.go.
pub async fn convert_tenant_blocks(
    user_bucket_client: &mimir_storage::bucket::BucketClient,
    tenant: &str,
    dry_run: bool,
    logger: &ConvertLogger,
) -> Result<(), anyhow::Error> {
    let logger = logger.with_fields(&[("tenant", tenant)]);

    for dir in user_bucket_client.iter_dir("").await? {
        let (block_id, ok) = is_block_dir(&dir);
        if !ok {
            continue;
        }

        let (mut meta, raw_source) = match download_meta_compat(user_bucket_client, block_id).await
        {
            Ok(v) => v,
            Err(err) => {
                logger.log(
                    LogLevel::Error,
                    &[
                        ("msg", "failed to download meta.json file for block"),
                        ("block", &block_id.to_string()),
                        ("err", &err),
                    ],
                );
                continue;
            }
        };

        // block.ReadMeta normalizes nil labels to an empty map, but DownloadMeta (used by
        // metaconvert) does not, so do it here exactly like main.go.
        let mut updated = false;
        let mut labels: Vec<String> = meta.thanos.labels.keys().cloned().collect();
        labels.sort();

        for label in labels {
            if label == COMPACTOR_SHARD_ID_EXTERNAL_LABEL {
                continue;
            }
            let value = meta.thanos.labels.get(&label).cloned().unwrap_or_default();
            logger.log(
                LogLevel::Warn,
                &[
                    ("msg", "removing unknown label"),
                    ("block", &block_id.to_string()),
                    ("label", &label),
                    ("value", &value),
                ],
            );
            updated = true;
            meta.thanos.labels.remove(&label);
        }

        if !updated {
            logger.log(
                LogLevel::Info,
                &[
                    ("msg", "no changes required"),
                    ("block", &block_id.to_string()),
                ],
            );
            continue;
        }

        if dry_run {
            logger.log(
                LogLevel::Warn,
                &[
                    ("msg", "changes required, not uploading back due to dry run"),
                    ("block", &block_id.to_string()),
                ],
            );
            continue;
        }

        logger.log(
            LogLevel::Info,
            &[
                ("msg", "changes required, uploading meta.json file"),
                ("block", &block_id.to_string()),
            ],
        );

        let path = format!("{block_id}/{META_FILENAME}");
        if let Err(err) =
            upload_metadata_with_source(user_bucket_client, &meta, &path, raw_source.as_deref())
                .await
        {
            return Err(anyhow::anyhow!(
                "failed to upload meta.json for block {block_id}: {err}"
            ));
        }

        logger.log(
            LogLevel::Info,
            &[
                ("msg", "meta.json file uploaded successfully"),
                ("block", &block_id.to_string()),
            ],
        );
    }
    Ok(())
}

/// Downloads meta.json, preserving the raw "ingester" source string that Go's open-ended
/// block.SourceType accepts but the mimir_storage::shipper::SourceType enum rejects.
async fn download_meta_compat(
    bucket: &mimir_storage::bucket::BucketClient,
    block_id: ulid::Ulid,
) -> Result<(BlockMeta, Option<String>), String> {
    match download_meta(bucket, block_id).await {
        Ok(meta) => Ok((meta, None)),
        Err(primary) => {
            // block.DownloadMeta in Go only runs json.Unmarshal into an open-ended SourceType.
            // Retry once with the source string normalized so all other fields are still parsed
            // with the production BlockMeta type; the original source is preserved on upload.
            let raw = bucket
                .download(&format!("{block_id}/{META_FILENAME}"))
                .await
                .map_err(|_| primary.to_string())?;
            let mut value: Value = serde_json::from_slice(&raw).map_err(|_| primary.to_string())?;
            let source = value
                .pointer("/thanos/source")
                .and_then(Value::as_str)
                .map(str::to_owned);
            normalize_go_meta_defaults(&mut value);
            if let Some(thanos) = value.get_mut("thanos").and_then(Value::as_object_mut) {
                if let Some(raw_source) = source.as_ref() {
                    thanos.insert("source".to_string(), Value::String(raw_source.clone()));
                }
                // mimir_storage::shipper::SourceType is a closed enum, while Go's
                // block.SourceType is an open string. Parse all other fields with a valid
                // placeholder; the raw source is re-inserted on upload.
                if let Some(Value::String(s)) = thanos.get("source") {
                    if !is_known_source(s) {
                        thanos.insert("source".to_string(), Value::String(String::new()));
                    }
                }
            }
            let meta: BlockMeta = serde_json::from_value(value).map_err(|_| primary.to_string())?;
            Ok((meta, source))
        }
    }
}

fn is_known_source(s: &str) -> bool {
    matches!(
        s,
        "" | "receive"
            | "compactor"
            | "compactor.repair"
            | "bucket.repair"
            | "block-builder"
            | "split-blocks"
            | "test"
    )
}

/// Go's json.Unmarshal does not require any field to be present. Populate the fields that are
/// required by the Rust struct with Go's zero values so a missing field is not an error.
fn normalize_go_meta_defaults(value: &mut Value) {
    let Some(obj) = value.as_object_mut() else {
        return;
    };
    obj.entry("ulid")
        .or_insert_with(|| Value::String("00000000000000000000000000".to_string()));
    obj.entry("minTime").or_insert_with(|| Value::from(0));
    obj.entry("maxTime").or_insert_with(|| Value::from(0));
    obj.entry("version").or_insert_with(|| Value::from(0));
    obj.entry("thanos")
        .or_insert_with(|| Value::Object(Default::default()));
}

/// uploadMetadata from cmd/metaconvert/main.go.
pub async fn upload_metadata(
    bkt: &mimir_storage::bucket::BucketClient,
    meta: &BlockMeta,
    path: &str,
) -> Result<(), anyhow::Error> {
    upload_metadata_with_source(bkt, meta, path, None).await
}

async fn upload_metadata_with_source(
    bkt: &mimir_storage::bucket::BucketClient,
    meta: &BlockMeta,
    path: &str,
    raw_source: Option<&str>,
) -> Result<(), anyhow::Error> {
    let body = match raw_source {
        Some(source) => crate::meta_json::encode_meta_json_with_source(meta, source)
            .map_err(anyhow::Error::from)?,
        None => encode_meta_json(meta).map_err(anyhow::Error::from)?,
    };
    bkt.upload(path, bytes::Bytes::from(body)).await?;
    Ok(())
}

/// main from cmd/metaconvert/main.go.
pub fn run() -> i32 {
    let args: Vec<String> = std::env::args().collect();
    let prog = args.first().map(String::as_str).unwrap_or("metaconvert");
    let rest = if args.len() > 1 { &args[1..] } else { &[] };

    let cfg = match parse_args(prog, rest) {
        ParseOutcome::Run(cfg) => *cfg,
        ParseOutcome::Exit { code, stderr } => {
            eprint!("{stderr}");
            return code;
        }
    };

    let min_level = match cfg.log_level {
        mimir_config::LogLevel::Debug => LogLevel::Debug,
        mimir_config::LogLevel::Info => LogLevel::Info,
        mimir_config::LogLevel::Warn => LogLevel::Warn,
        mimir_config::LogLevel::Error => LogLevel::Error,
    };
    let format = if cfg.log_format == "json" {
        mimir_common::logging::LogFormat::Json
    } else {
        mimir_common::logging::LogFormat::Logfmt
    };
    let logger = ConvertLogger::new(format, min_level, Box::new(std::io::stderr()));

    if cfg.tenant.is_empty() {
        eprintln!(
            "Use -tenant parameter to specify tenant, or -h to get list of available options."
        );
        return 1;
    }

    if let Err(err) = cfg.bucket.validate() {
        eprintln!("Bucket config is invalid: {}", config_error_text(&err));
        return 1;
    }

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("Failed to create bucket client: {err}");
            return 1;
        }
    };

    runtime.block_on(async {
        let bucket =
            match mimir_storage::bucket::BucketClient::new_client(&cfg.bucket, "metaconvert", None)
            {
                Ok(bucket) => bucket,
                Err(err) => {
                    eprintln!("Failed to create bucket client: {err}");
                    return 1;
                }
            };
        let user_bucket = bucket.for_user(&cfg.tenant);
        if let Err(err) =
            convert_tenant_blocks(&user_bucket, &cfg.tenant, cfg.dry_run, &logger).await
        {
            eprintln!("Update of meta.json files failed: {err:#}");
            return 1;
        }
        0
    })
}

pub fn config_error_text(err: &mimir_config::ConfigError) -> String {
    match err {
        mimir_config::ConfigError::Validation(msg) => msg.clone(),
        other => other.to_string(),
    }
}

#[allow(dead_code)]
fn _config_fields(_: &Config) {}
