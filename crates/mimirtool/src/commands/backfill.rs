//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/backfill.go.

use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::backfill::verify::run::VerifyLogger;
use crate::backfill::verify::{
    BatchVerifier, DuplicateDayVerifier, MetaCheckVerifier, OverlappingBlockVerifier,
    SingleUTCDayVerifier, Verifier, WellFormedVerifier,
};
use crate::client::backfill::{BucketReader, ObjectAttributes};
use crate::client::client::{Config, MimirClient};
use crate::env_var::EnvVarNames;
use crate::kingpin::Context;
use crate::log::Logger;
use anyhow::{anyhow, Result};
use ulid::Ulid;


#[derive(Clone, Debug)]
pub struct BackfillCommand {
    pub address: String,
    pub user: String,
    pub id: String,
    pub key: String,
    pub auth_token: String,
    pub sleep_time: Duration,
    pub verify_blocks: bool,
    pub dry_run: bool,
    pub fail_fast: bool,
    pub deep_verification: bool,
    pub single_block_per_day: bool,
    pub verify_concurrency: usize,
    pub extra_headers: BTreeMap<String, String>,
    pub sigv4: crate::client::sigv4::SigV4Config,
}

impl Default for BackfillCommand {
    fn default() -> Self {
        Self {
            address: String::new(),
            user: String::new(),
            id: String::new(),
            key: String::new(),
            auth_token: String::new(),
            sleep_time: Duration::from_secs(20),
            verify_blocks: false,
            dry_run: false,
            fail_fast: true,
            deep_verification: true,
            single_block_per_day: false,
            verify_concurrency: 0,
            extra_headers: BTreeMap::new(),
            sigv4: Default::default(),
        }
    }
}

pub fn run(ctx: &Context, _env: &EnvVarNames) -> Result<()> {
    let block_dirs = ctx.args("block-dir").to_vec();
    if block_dirs.is_empty() {
        return Err(anyhow!("required argument 'block-dir' not provided"));
    }
    let mut extra_headers = BTreeMap::new();
    for entry in ctx.flags("extra-headers") {
        if let Some((key, value)) = entry.split_once('=') {
            extra_headers.insert(key.to_string(), value.to_string());
        }
    }
    let command = BackfillCommand {
        address: ctx.flag("address").to_string(),
        user: ctx.flag("user").to_string(),
        id: ctx.flag("id").to_string(),
        key: ctx.flag("key").to_string(),
        auth_token: ctx.flag("auth-token").to_string(),
        sleep_time: if ctx.has("sleep-time") {
            ctx.duration("sleep-time")
        } else {
            Duration::from_secs(20)
        },
        verify_blocks: ctx.bool("verify"),
        dry_run: ctx.bool("dry-run"),
        fail_fast: if ctx.has("fail-fast") {
            ctx.bool("fail-fast")
        } else {
            true
        },
        deep_verification: if ctx.has("deep-verification") {
            ctx.bool("deep-verification")
        } else {
            true
        },
        single_block_per_day: ctx.bool("single-block-per-day"),
        verify_concurrency: ctx.int("verify-concurrency").max(0) as usize,
        extra_headers,
        sigv4: sigv4_from_context(ctx),
    };
    command.run(&block_dirs)
}

fn sigv4_from_context(ctx: &Context) -> crate::client::sigv4::SigV4Config {
    crate::client::sigv4::SigV4Config {
        region: ctx.flag("sigv4-region").to_string(),
        access_key: ctx.flag("sigv4-access-key").to_string(),
        secret_key: ctx.flag("sigv4-secret-key").to_string(),
        profile: ctx.flag("sigv4-profile").to_string(),
        assume_role_arn: ctx.flag("sigv4-assume-role-arn").to_string(),
        external_id: ctx.flag("sigv4-external-id").to_string(),
        use_fips_sts_endpoint: ctx.bool("sigv4-use-fips-sts-endpoint"),
        service_name: ctx.flag("sigv4-service-name").to_string(),
    }
}

impl BackfillCommand {
    pub fn run(&self, block_dirs: &[String]) -> Result<()> {
        let logger = logger_for(self);
        logger.info(
            "Backfilling",
            &[("blocks", block_dirs.join(",")), ("user", self.id.clone())],
        );
        let verifier = if self.verify_blocks || self.dry_run {
            Some(self.verifier())
        } else {
            None
        };
        self.backfill_with_options(block_dirs, verifier, &logger)
    }

    fn verifier(&self) -> Verifier {
        let mut verifier = Verifier::new()
            .with_fail_fast(self.fail_fast)
            .with_concurrency(self.verify_concurrency)
            .with_block_check(Box::new(MetaCheckVerifier::new()))
            .with_block_check(Box::new(SingleUTCDayVerifier::new()));
        let batch: Box<dyn BatchVerifier> = if self.single_block_per_day {
            Box::new(DuplicateDayVerifier::new())
        } else {
            Box::new(OverlappingBlockVerifier::new())
        };
        verifier = verifier.with_batch_check(batch);
        verifier.with_block_check(Box::new(WellFormedVerifier::new(self.deep_verification)))
    }

    fn client(&self) -> Result<MimirClient> {
        MimirClient::new(Config {
            address: self.address.clone(),
            id: self.id.clone(),
            user: self.user.clone(),
            key: self.key.clone(),
            auth_token: self.auth_token.clone(),
            extra_headers: self.extra_headers.clone(),
            sigv4: self.sigv4.clone(),
            ..Default::default()
        })
        .map_err(anyhow::Error::msg)
    }

    fn backfill_with_options(
        &self,
        blocks: &[String],
        verifier: Option<Verifier>,
        logger: &VerifyLogger,
    ) -> Result<()> {
        if let Some(verifier) = &verifier {
            let report = verifier.run_with_logger(blocks, logger);
            if report.has_failures() {
                for failure in report.failures() {
                    let mut prefix = Vec::new();
                    if !failure.block_ulid.is_empty() {
                        prefix.push(("block", failure.block_ulid.clone()));
                    } else if !failure.block_dir.is_empty() {
                        prefix.push(("blockdir", failure.block_dir.clone()));
                    }
                    if !failure.shard.is_empty() {
                        prefix.push(("shard", failure.shard.clone()));
                    }
                    logger.error_prefixed(
                        &prefix,
                        &[("check", failure.check.clone())],
                        &failure.err,
                    );
                }
                return Err(anyhow!(report
                    .err()
                    .unwrap_or_else(|| "verification failed".to_string())));
            }
        }
        if self.dry_run {
            if verifier.is_some() {
                logger.info(
                    "dry-run: verification passed, skipping uploads",
                    &[("blocks", blocks.len().to_string())],
                );
            } else {
                logger.info("dry-run with verification disabled, doing nothing", &[]);
            }
            return Ok(());
        }

        if self.address.is_empty() || self.id.is_empty() {
            let mut missing = Vec::new();
            if self.address.is_empty() {
                missing.push("--address");
            }
            if self.id.is_empty() {
                missing.push("--id");
            }
            return Err(anyhow!(
                "{} required unless --dry-run is set",
                missing.join(" and ")
            ));
        }
        let client = self.client()?;
        let mut succeeded = 0usize;
        let mut failed = 0usize;
        let mut already_exists = 0usize;
        for block in blocks {
            let path = Path::new(block);
            let dir = path.parent().unwrap_or_else(|| Path::new("."));
            let bucket = match LocalBlockBucket::new(dir) {
                Ok(bucket) => bucket,
                Err(err) => {
                    logger.error(
                        "failed to create filesystem bucket",
                        &[("path", block.clone()), ("err", err.to_string())],
                    );
                    failed += 1;
                    continue;
                }
            };
            let block_id = match path
                .file_name()
                .and_then(|name| name.to_str())
                .ok_or_else(|| "".to_string())
                .and_then(|name| Ulid::from_string(name).map_err(|err| err.to_string()))
            {
                Ok(id) => id,
                Err(err) => {
                    logger.error(
                        "failed to parse block ID from path",
                        &[("path", block.clone()), ("err", err)],
                    );
                    failed += 1;
                    continue;
                }
            };
            let (level, enabled) = logger.level_enabled();
            let result = client.backfill_block_with_log_level_and_path(
                &bucket,
                block_id,
                self.sleep_time,
                level,
                enabled,
                Some(block.as_str()),
            );
            match result {
                Ok(()) => succeeded += 1,
                Err(err) if err.is_conflict() => {
                    logger.with_prefix(
                        crate::log::Level::Warn,
                        &[("path", block.clone())],
                        "block already exists on the server",
                        &[],
                    );
                    already_exists += 1;
                }
                Err(err) => {
                    logger.with_prefix(
                        crate::log::Level::Error,
                        &[("path", block.clone())],
                        "failed uploading block",
                        &[("err", err.to_string())],
                    );
                    failed += 1;
                }
            }
        }
        logger.info(
            "finished uploading blocks",
            &[
                ("succeeded", succeeded.to_string()),
                ("already_exists", already_exists.to_string()),
                ("failed", failed.to_string()),
            ],
        );
        if failed > 0 {
            return Err(anyhow!("blocks failed to upload {failed} block(s)"));
        }
        Ok(())
    }
}

fn logger_for(_command: &BackfillCommand) -> VerifyLogger {
    VerifyLogger::new("info")
}

struct LocalBlockBucket {
    root: PathBuf,
}

impl LocalBlockBucket {
    fn new(root: &Path) -> Result<Self, String> {
        if !root.exists() {
            return Err(format!("{}", root.display()));
        }
        Ok(Self {
            root: root.to_path_buf(),
        })
    }

    fn path(&self, name: &str) -> PathBuf {
        self.root.join(name)
    }
}

impl BucketReader for LocalBlockBucket {
    fn get(&self, name: &str) -> Result<Vec<u8>, String> {
        std::fs::read(self.path(name)).map_err(|err| err.to_string())
    }

    fn attributes(&self, name: &str) -> Result<ObjectAttributes, String> {
        // objstore filesystem: errors.Wrapf(os.Stat err, "stat %s", file).
        let path = self.path(name);
        let shown = path.display().to_string();
        let meta = std::fs::metadata(&path).map_err(|err| {
            format!("stat {shown}: {}", mimir_config::error::go_path_error("stat", &shown, &err))
        })?;
        Ok(ObjectAttributes {
            size: meta.len() as i64,
        })
    }

    fn iter(
        &self,
        prefix: &str,
        visit: &mut dyn FnMut(&str) -> Result<(), String>,
    ) -> Result<(), String> {
        let path = self.path(prefix);
        let mut names = Vec::new();
        for entry in std::fs::read_dir(path).map_err(|err| err.to_string())? {
            let entry = entry.map_err(|err| err.to_string())?;
            if entry.file_type().map_err(|err| err.to_string())?.is_file() {
                names.push(format!(
                    "{}/{}",
                    prefix.trim_end_matches('/'),
                    entry.file_name().to_string_lossy()
                ));
            }
        }
        names.sort();
        for name in names {
            visit(&name)?;
        }
        Ok(())
    }

    fn open(&self, name: &str) -> Result<(Box<dyn Read + Send>, i64), String> {
        let file = std::fs::File::open(self.path(name)).map_err(|err| err.to_string())?;
        let size = file.metadata().map_err(|err| err.to_string())?.len() as i64;
        Ok((Box::new(file), size))
    }
}

pub fn logger_for_test() -> Logger {
    Logger::new("info").unwrap_or_default()
}
