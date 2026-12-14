//! Ported from github.com/grafana/mimir/pkg/mimirtool/client/backfill.go.

use std::collections::BTreeMap;
use std::io::{Cursor, Read};

use serde::{Deserialize, Deserializer, Serialize, Serializer};
use ulid::Ulid;

use crate::client::client::{path_escape, ClientError, MimirClient};
use crate::client::client_compat::check_response_error;
use crate::log::Logger;

mod ulid_serde {
    use serde::{Deserialize, Deserializer};
    use ulid::Ulid;

    pub fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Ulid, D::Error> {
        let value = String::deserialize(deserializer)?;
        Ulid::from_string(&value).map_err(serde::de::Error::custom)
    }
}

fn is_zero_i64(value: &i64) -> bool {
    *value == 0
}

pub const META_FILENAME: &str = "meta.json";
pub const INDEX_FILENAME: &str = "index";
pub const CHUNKS_DIRNAME: &str = "chunks";
pub const UPLOAD_BLOCK_PREFIX: &str = "/api/v1/upload/block";
pub const TSDB_VERSION_1: i32 = 1;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BlockFile {
    #[serde(default)]
    pub rel_path: String,
    #[serde(default, skip_serializing_if = "is_zero_i64")]
    pub size_bytes: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ThanosDownsample {
    #[serde(default)]
    pub resolution: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ThanosMeta {
    #[serde(default, skip_serializing_if = "is_zero_i32")]
    pub version: i32,
    #[serde(default)]
    pub labels: Option<BTreeMap<String, String>>,
    #[serde(default)]
    pub downsample: ThanosDownsample,
    #[serde(default)]
    pub source: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub segment_files: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<BlockFile>,
    #[doc(hidden)]
    #[serde(skip)]
    pub top_stats: Option<serde_json::Value>,
    #[doc(hidden)]
    #[serde(skip)]
    pub top_compaction: Option<serde_json::Value>,
    #[doc(hidden)]
    #[serde(skip)]
    pub top_out_of_order: Option<bool>,
}

fn is_zero_i32(value: &i32) -> bool {
    *value == 0
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct BlockMeta {
    pub ulid: Ulid,
    pub min_time: i64,
    pub max_time: i64,
    pub version: i32,
    pub thanos: ThanosMeta,
}

impl BlockMeta {
    pub fn validate(&self) -> Result<(), String> {
        if self.version != TSDB_VERSION_1 {
            return Err(format!(
                "only version 1 of meta.json is supported, found: {}",
                self.version
            ));
        }
        Ok(())
    }
}

impl Serialize for BlockMeta {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("Meta", 8)?;
        state.serialize_field("ulid", &self.ulid.to_string())?;
        state.serialize_field("minTime", &self.min_time)?;
        state.serialize_field("maxTime", &self.max_time)?;
        state.serialize_field(
            "stats",
            &self
                .thanos
                .top_stats
                .clone()
                .unwrap_or_else(|| serde_json::json!({})),
        )?;
        state.serialize_field(
            "compaction",
            &self
                .thanos
                .top_compaction
                .clone()
                .unwrap_or_else(|| serde_json::json!({"level": 0})),
        )?;
        state.serialize_field("version", &self.version)?;
        state.serialize_field(
            "out_of_order",
            &self.thanos.top_out_of_order.unwrap_or(false),
        )?;
        state.serialize_field("thanos", &self.thanos)?;
        state.end()
    }
}

impl<'de> Deserialize<'de> for BlockMeta {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct RawBlockMeta {
            #[serde(default, deserialize_with = "ulid_serde::deserialize")]
            ulid: Ulid,
            #[serde(default, rename = "minTime")]
            min_time: i64,
            #[serde(default, rename = "maxTime")]
            max_time: i64,
            #[serde(default)]
            stats: Option<serde_json::Value>,
            #[serde(default)]
            compaction: Option<serde_json::Value>,
            #[serde(default)]
            version: i32,
            #[serde(default)]
            out_of_order: Option<bool>,
            #[serde(default)]
            thanos: ThanosMeta,
        }
        let raw = RawBlockMeta::deserialize(deserializer)?;
        let mut thanos = raw.thanos;
        thanos.top_stats = raw.stats;
        thanos.top_compaction = raw.compaction;
        thanos.top_out_of_order = raw.out_of_order;
        Ok(Self {
            ulid: raw.ulid,
            min_time: raw.min_time,
            max_time: raw.max_time,
            version: raw.version,
            thanos,
        })
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ObjectAttributes {
    pub size: i64,
}

/// The subset of thanos objstore.BucketReader used by backfill.
pub trait BucketReader {
    fn get(&self, name: &str) -> Result<Vec<u8>, String>;
    fn attributes(&self, name: &str) -> Result<ObjectAttributes, String>;
    fn iter(
        &self,
        prefix: &str,
        visit: &mut dyn FnMut(&str) -> Result<(), String>,
    ) -> Result<(), String>;

    fn open(&self, name: &str) -> Result<(Box<dyn Read + Send>, i64), String> {
        let data = self.get(name)?;
        let size = data.len() as i64;
        Ok((Box::new(Cursor::new(data)), size))
    }
}

#[derive(Clone, Debug, Default)]
pub struct InMemoryBucket {
    pub objects: BTreeMap<String, Vec<u8>>,
}

impl InMemoryBucket {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn upload(&mut self, name: &str, data: Vec<u8>) {
        self.objects.insert(name.to_string(), data);
    }
}

impl BucketReader for InMemoryBucket {
    fn get(&self, name: &str) -> Result<Vec<u8>, String> {
        self.objects
            .get(name)
            .cloned()
            .ok_or_else(|| format!("object {name} not found"))
    }

    fn attributes(&self, name: &str) -> Result<ObjectAttributes, String> {
        self.objects
            .get(name)
            .map(|data| ObjectAttributes {
                size: data.len() as i64,
            })
            .ok_or_else(|| format!("object {name} not found"))
    }

    fn iter(
        &self,
        prefix: &str,
        visit: &mut dyn FnMut(&str) -> Result<(), String>,
    ) -> Result<(), String> {
        for name in self.objects.keys() {
            if name.starts_with(prefix) {
                visit(name)?;
            }
        }
        Ok(())
    }
}

fn parent_join(parent: &str, child: &str) -> String {
    if parent.is_empty() {
        child.to_string()
    } else {
        format!("{parent}/{child}")
    }
}

fn block_meta_path(block_id: &Ulid) -> String {
    parent_join(&block_id.to_string(), META_FILENAME)
}

/// Reads meta.json from the bucket and replaces thanos.files with the list of
/// files from the block in the bucket, like Go's GetBlockMeta.
pub fn get_block_meta(bucket: &dyn BucketReader, block_id: Ulid) -> Result<BlockMeta, String> {
    let block_prefix = block_id.to_string();
    let meta_path = block_meta_path(&block_id);
    let data = bucket
        .get(&meta_path)
        .map_err(|err| format!("failed to read {meta_path:?}: {err}"))?;
    let mut block_meta: BlockMeta = serde_json::from_slice(&data)
        .map_err(|err| format!("failed to decode {meta_path:?}: {err}"))?;
    block_meta.validate()?;

    let mut files = vec![BlockFile {
        rel_path: META_FILENAME.to_string(),
        size_bytes: 0,
    }];
    let index_path = parent_join(&block_prefix, INDEX_FILENAME);
    let attrs = bucket
        .attributes(&index_path)
        .map_err(|err| format!("failed to get attributes for {index_path:?}: {err}"))?;
    files.push(BlockFile {
        rel_path: INDEX_FILENAME.to_string(),
        size_bytes: attrs.size,
    });

    let chunks_prefix = parent_join(&block_prefix, CHUNKS_DIRNAME);
    bucket
        .iter(&chunks_prefix, &mut |name| {
            let rel_path = name
                .strip_prefix(&format!("{block_prefix}/"))
                .unwrap_or(name)
                .to_string();
            let attrs = bucket
                .attributes(name)
                .map_err(|err| format!("failed to get attributes for {name:?}: {err}"))?;
            files.push(BlockFile {
                rel_path,
                size_bytes: attrs.size,
            });
            Ok(())
        })
        .map_err(|err| format!("failed to list chunks in {chunks_prefix:?}: {err}"))?;

    block_meta.thanos.files = files;
    Ok(block_meta)
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct UploadResult {
    #[serde(default, rename = "result")]
    pub state: String,
    #[serde(default)]
    pub error: String,
}

pub(crate) struct ClientLogger {
    level: crate::log::Level,
    enabled: bool,
    block: String,
}

impl ClientLogger {
    fn new(level: crate::log::Level, enabled: bool, block: Ulid) -> Self {
        Self {
            level,
            enabled,
            block: block.to_string(),
        }
    }

    fn log(&self, level: crate::log::Level, msg: &str, fields: &[(&str, String)]) {
        if !self.enabled || level < self.level {
            return;
        }
        let ts = mimir_common::logging::format_rfc3339_nano_utc(std::time::SystemTime::now());
        let level_str = match level {
            crate::log::Level::Debug => "debug",
            crate::log::Level::Info => "info",
            crate::log::Level::Warn => "warn",
            crate::log::Level::Error => "error",
        };
        let mut kvs: Vec<(&str, &str)> = vec![
            ("ts", &ts),
            ("level", level_str),
            ("block", &self.block),
            ("msg", msg),
        ];
        kvs.extend(fields.iter().map(|(k, v)| (*k, v.as_str())));
        eprintln!(
            "{}",
            mimir_common::logging::format_logfmt_line(&kvs).trim_end_matches('\n')
        );
    }

    fn info(&self, msg: &str, fields: &[(&str, String)]) {
        self.log(crate::log::Level::Info, msg, fields);
    }

    fn warn(&self, msg: &str, fields: &[(&str, String)]) {
        self.log(crate::log::Level::Warn, msg, fields);
    }

    fn debug(&self, msg: &str, fields: &[(&str, String)]) {
        self.log(crate::log::Level::Debug, msg, fields);
    }
}

enum RequestBody {
    Bytes(Vec<u8>),
    Stream(Box<dyn Read + Send>, u64),
}

impl MimirClient {
    pub fn get_block_meta(
        &self,
        bucket: &dyn BucketReader,
        block_id: Ulid,
    ) -> Result<BlockMeta, String> {
        get_block_meta(bucket, block_id)
    }

    pub fn backfill_block(
        &self,
        bucket: &dyn BucketReader,
        block_id: Ulid,
        sleep_time: std::time::Duration,
    ) -> Result<(), ClientError> {
        self.backfill_block_with_logger(bucket, block_id, sleep_time, &Logger::default())
    }

    pub fn backfill_block_with_logger(
        &self,
        bucket: &dyn BucketReader,
        block_id: Ulid,
        sleep_time: std::time::Duration,
        logger: &Logger,
    ) -> Result<(), ClientError> {
        self.backfill_block_impl(
            bucket,
            block_id,
            sleep_time,
            crate::log::Level::Info,
            logger.enabled(),
        )
    }

    pub fn backfill_block_with_log_level(
        &self,
        bucket: &dyn BucketReader,
        block_id: Ulid,
        sleep_time: std::time::Duration,
        level: crate::log::Level,
        enabled: bool,
    ) -> Result<(), ClientError> {
        self.backfill_block_impl(bucket, block_id, sleep_time, level, enabled)
    }

    fn backfill_block_impl(
        &self,
        bucket: &dyn BucketReader,
        block_id: Ulid,
        sleep_time: std::time::Duration,
        level: crate::log::Level,
        enabled: bool,
    ) -> Result<(), ClientError> {
        let block_meta = get_block_meta(bucket, block_id)?;
        let logger = ClientLogger::new(level, enabled, block_id);
        let logger = &logger;
        let block_id = block_meta.ulid;
        let block_path = format!(
            "{}/{}",
            UPLOAD_BLOCK_PREFIX,
            path_escape(&block_id.to_string())
        );
        let block_field = [("block", block_id.to_string())];

        logger.info(
            "making request to start block upload",
            &[("file", META_FILENAME.to_string())],
        );
        let mut payload = serde_json::to_vec(&block_meta)
            .map_err(|err| format!("failed to JSON encode payload: {err}"))?;
        payload.push(b'\n');
        let response = self
            .do_backfill_request(
                reqwest::Method::POST,
                &format!("{block_path}/start"),
                Some(RequestBody::Bytes(payload)),
            )
            .map_err(|err| err.wrap("request to start block upload failed"))?;
        consume_response(response)?;

        for file in &block_meta.thanos.files {
            if file.rel_path == META_FILENAME {
                continue;
            }
            self.upload_block_file(
                bucket,
                block_id,
                file,
                &format!("{block_path}/files"),
                logger,
            )?;
        }

        loop {
            match self.do_backfill_request(
                reqwest::Method::POST,
                &format!("{block_path}/finish"),
                None,
            ) {
                Ok(response) => {
                    consume_response(response)?;
                    break;
                }
                Err(err) => {
                    if !err.to_string().contains("too many requests") {
                        return Err(err.wrap("request to finish block upload failed"));
                    }
                    logger.warn("will sleep and try again", &[("err", err.to_string())]);
                    std::thread::sleep(sleep_time);
                }
            }
        }

        loop {
            let upload_result = self
                .get_block_upload(&format!("{block_path}/check"))
                .map_err(|err| err.wrap("failed to check state of block upload"))?;
            logger.debug(
                "checked block upload state",
                &[("state", upload_result.state.clone())],
            );
            if upload_result.state == "complete" {
                logger.info("block uploaded successfully", &block_field);
                return Ok(());
            }
            if upload_result.state == "failed" {
                return Err(ClientError::new(format!(
                    "block is invalid: block validation failed: {}",
                    upload_result.error
                )));
            }
            std::thread::sleep(sleep_time);
        }
    }

    fn upload_block_file(
        &self,
        bucket: &dyn BucketReader,
        block_id: Ulid,
        file: &BlockFile,
        endpoint: &str,
        logger: &ClientLogger,
    ) -> Result<(), ClientError> {
        let object_name = parent_join(&block_id.to_string(), &file.rel_path);
        let (reader, _) = bucket
            .open(&object_name)
            .map_err(|err| format!("failed to read {object_name:?} from bucket: {err}"))?;
        logger.info(
            "uploading block file",
            &[
                ("file", file.rel_path.clone()),
                ("size", file.size_bytes.to_string()),
            ],
        );
        let upload_path = format!("{endpoint}?path={}", query_escape(file.rel_path.as_bytes()));
        let response = self
            .do_backfill_request(
                reqwest::Method::POST,
                &upload_path,
                Some(RequestBody::Stream(reader, file.size_bytes.max(0) as u64)),
            )
            .map_err(|err| err.wrap(format!("request to upload file {object_name:?} failed")))?;
        consume_response(response)
    }

    fn get_block_upload(&self, path: &str) -> Result<UploadResult, ClientError> {
        let response = self.do_backfill_request(reqwest::Method::GET, path, None)?;
        let body = response.text().map_err(|err| err.to_string())?;
        Ok(serde_json::from_str(&body).map_err(|err| err.to_string())?)
    }

    fn do_backfill_request(
        &self,
        method: reqwest::Method,
        path: &str,
        body: Option<RequestBody>,
    ) -> Result<reqwest::blocking::Response, ClientError> {
        let url = self.build_url(path)?;
        let response = match body {
            None => self.request(method.clone(), path, None)?,
            Some(RequestBody::Bytes(bytes)) => self.request(method.clone(), path, Some(bytes))?,
            Some(RequestBody::Stream(reader, len)) => {
                if self.signer.is_some() {
                    let mut bytes = Vec::new();
                    let mut reader = reader;
                    reader
                        .read_to_end(&mut bytes)
                        .map_err(|err| err.to_string())?;
                    self.request(method.clone(), path, Some(bytes))?
                } else {
                    let mut request = self.http_client.request(method.clone(), url.clone());
                    if !self.user.is_empty() {
                        request = request.basic_auth(&self.user, Some(&self.key));
                    } else if !self.key.is_empty() {
                        request = request.basic_auth(&self.id, Some(&self.key));
                    } else if !self.auth_token.is_empty() {
                        request = request.bearer_auth(&self.auth_token);
                    }
                    for (key, value) in &self.extra_headers {
                        request = request.header(key, value);
                    }
                    request
                        .header("X-Scope-OrgID", &self.id)
                        .header("User-Agent", crate::client::client::user_agent())
                        .body(reqwest::blocking::Body::sized(reader, len))
                        .send()
                        .map_err(|err| err.to_string())?
                }
            }
        };
        let status = response.status();
        if status.as_u16() == 413 || status.as_u16() == 422 {
            let body = response.text().unwrap_or_default();
            return Err(ClientError::new(format!(
                "block is invalid: {method} {url}: {body}"
            )));
        }
        if !status.is_success() {
            let body = response.text().unwrap_or_default();
            let err = check_response_error(status, &body).unwrap_err();
            return Err(err.wrap(format!("{method} request to {url} failed")));
        }
        Ok(response)
    }
}

fn query_escape(bytes: &[u8]) -> String {
    let mut result = String::new();
    for byte in bytes {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            result.push(*byte as char);
        } else if *byte == b' ' {
            result.push('+');
        } else {
            result.push('%');
            result.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
            result.push(char::from(b"0123456789ABCDEF"[(byte & 15) as usize]));
        }
    }
    result
}

fn consume_response(response: reqwest::blocking::Response) -> Result<(), ClientError> {
    let status = response.status();
    let body = response.text().map_err(|err| err.to_string())?;
    check_response_error(status, &body)
}

pub fn get_block_meta_from_json(meta_json: &str) -> Result<BlockMeta, String> {
    let meta: BlockMeta = serde_json::from_str(meta_json).map_err(|err| err.to_string())?;
    meta.validate()?;
    Ok(meta)
}

pub fn get_block_meta_json(meta_json: &str) -> Result<(), String> {
    get_block_meta_from_json(meta_json).map(|_| ())
}

pub fn backfill_block(block_dir: &str) -> Result<(), String> {
    let block_dir = block_dir.trim_end_matches('/');
    if block_dir.is_empty() {
        return Err("block directory is empty".to_string());
    }
    let meta_path = std::path::Path::new(block_dir).join(META_FILENAME);
    let content = std::fs::read_to_string(meta_path).map_err(|err| err.to_string())?;
    get_block_meta_json(&content)
}
