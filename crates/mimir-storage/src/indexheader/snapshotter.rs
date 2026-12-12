//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/snapshotter.go

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};
use std::time::Duration;

use mimir_common::logging::{LogLevel, Logger};
use mimir_common::multierror::{MultiError, NonNilMultiError};
use mimir_common::services::{
    timer_service, BoxFuture, Listener, ListenerHandle, ManagedBasicService, RunningFn, Service,
    ServiceContext, ServiceError, State,
};
use ring::digest;
use serde::de::{self, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use thiserror::Error;
use ulid::Ulid;

pub const LAZY_LOADED_HEADERS_LIST_FILE_NAME: &str = "lazy-loaded.json";
const SHA256_OUTPUT_LEN: usize = 32;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnapshotterConfig {
    pub persist_interval: Duration,
    pub path: PathBuf,
    pub user_id: String,
}

pub trait BlocksLoader: Send + Sync {
    fn loaded_blocks(&self) -> Vec<Ulid>;
}

impl<F> BlocksLoader for F
where
    F: Fn() -> Vec<Ulid> + Send + Sync,
{
    fn loaded_blocks(&self) -> Vec<Ulid> {
        self()
    }
}

impl<T: BlocksLoader + ?Sized> BlocksLoader for Arc<T> {
    fn loaded_blocks(&self) -> Vec<Ulid> {
        (**self).loaded_blocks()
    }
}

#[derive(Debug, Error)]
pub enum SnapshotterError {
    #[error("{0}")]
    Json(#[from] serde_json::Error),
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("{0}")]
    Restore(#[from] NonNilMultiError),
    #[error("invalid block ID {block_id:?} in index headers snapshot: {source}")]
    InvalidUlid {
        block_id: String,
        #[source]
        source: ulid::DecodeError,
    },
}

#[derive(Debug, Error)]
#[error("reading list of index headers from snapshot: {0}")]
struct SnapshotReadError(#[from] SnapshotDecodeError);

#[derive(Debug, Error)]
#[error("removing the lazy-loaded index-header snapshot: {0}")]
struct SnapshotRemoveError(#[from] io::Error);

#[derive(Debug, Error)]
enum SnapshotDecodeError {
    #[error("{0}")]
    Io(#[from] io::Error),
    #[error("{0}")]
    Json(#[from] serde_json::Error),
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct IndexHeadersSnapshot {
    index_header_last_used_time: BTreeMap<String, i64>,
    user_id: String,
}

impl<'de> Deserialize<'de> for IndexHeadersSnapshot {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        deserializer.deserialize_any(IndexHeadersSnapshotVisitor)
    }
}

struct IndexHeadersSnapshotVisitor;

impl<'de> Visitor<'de> for IndexHeadersSnapshotVisitor {
    type Value = IndexHeadersSnapshot;

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("index headers snapshot")
    }

    fn visit_unit<E>(self) -> Result<Self::Value, E>
    where
        E: de::Error,
    {
        Ok(IndexHeadersSnapshot::default())
    }

    fn visit_map<A>(self, mut map_access: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut index_header_last_used_time: BTreeMap<String, i64> = BTreeMap::new();
        let mut user_id = String::new();

        while let Some(key) = map_access.next_key::<String>()? {
            if key == "index_header_last_used_time"
                || key.eq_ignore_ascii_case("index_header_last_used_time")
            {
                let entries = map_access.next_value::<Option<BTreeMap<String, Option<i64>>>>()?;
                match entries {
                    Some(entries) => {
                        for (block_id, timestamp) in entries {
                            match timestamp {
                                Some(timestamp) => {
                                    index_header_last_used_time.insert(block_id, timestamp);
                                }
                                None => {
                                    index_header_last_used_time.entry(block_id).or_insert(0);
                                }
                            }
                        }
                    }
                    None => index_header_last_used_time.clear(),
                }
            } else if key == "user_id" || key.eq_ignore_ascii_case("user_id") {
                if let Some(value) = map_access.next_value::<Option<String>>()? {
                    user_id = value;
                }
            } else {
                map_access.next_value::<de::IgnoredAny>()?;
            }
        }

        let mut parsed = BTreeMap::new();
        for (block_id, timestamp) in index_header_last_used_time {
            let id = Ulid::from_string(&block_id).map_err(|err| {
                <A::Error as de::Error>::custom(format!("invalid ULID {block_id:?}: {err}"))
            })?;
            parsed.insert(id.to_string(), timestamp);
        }

        Ok(IndexHeadersSnapshot {
            index_header_last_used_time: parsed,
            user_id,
        })
    }
}

fn load_index_headers_snapshot(
    file_name: &Path,
    snapshot: &mut IndexHeadersSnapshot,
) -> Result<(), SnapshotDecodeError> {
    let data = fs::read(file_name)?;
    let parsed: IndexHeadersSnapshot = serde_json::from_slice(&data)?;
    *snapshot = parsed;
    Ok(())
}

fn push_go_json_string(out: &mut Vec<u8>, value: &str) {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    out.push(b'"');
    for ch in value.chars() {
        match ch {
            '"' => out.extend_from_slice(b"\""),
            '\\' => out.extend_from_slice(b"\\"),
            '\u{08}' => out.extend_from_slice(b"\\b"),
            '\u{0c}' => out.extend_from_slice(b"\\f"),
            '\n' => out.extend_from_slice(b"\n"),
            '\r' => out.extend_from_slice(b"\r"),
            '\t' => out.extend_from_slice(b"\t"),
            '<' => out.extend_from_slice(b"\\u003c"),
            '>' => out.extend_from_slice(b"\\u003e"),
            '&' => out.extend_from_slice(b"\\u0026"),
            '\u{2028}' => out.extend_from_slice(b"\\u2028"),
            '\u{2029}' => out.extend_from_slice(b"\\u2029"),
            c if (c as u32) < 0x20 => {
                let code = c as usize;
                out.extend_from_slice(b"\\u00");
                out.push(HEX[(code >> 4) & 0x0f]);
                out.push(HEX[code & 0x0f]);
            }
            c => {
                let mut buf = [0u8; 4];
                out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            }
        }
    }
    out.push(b'"');
}

fn marshal_index_headers_snapshot(snapshot: &IndexHeadersSnapshot) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(b"{\"index_header_last_used_time\":{");
    let mut first = true;
    for (block_id, timestamp) in &snapshot.index_header_last_used_time {
        if !first {
            out.push(b',');
        }
        first = false;
        push_go_json_string(&mut out, block_id);
        out.push(b':');
        out.extend_from_slice(timestamp.to_string().as_bytes());
    }
    out.extend_from_slice(b"},\"user_id\":");
    push_go_json_string(&mut out, &snapshot.user_id);
    out.push(b'}');
    out
}

fn snapshot_checksum(data: &[u8]) -> [u8; SHA256_OUTPUT_LEN] {
    let digest = digest::digest(&digest::SHA256, data);
    let mut checksum = [0u8; SHA256_OUTPUT_LEN];
    checksum.copy_from_slice(digest.as_ref());
    checksum
}

pub struct Snapshotter<L: BlocksLoader> {
    logger: Arc<dyn Logger>,
    conf: SnapshotterConfig,
    blocks_loader: parking_lot::Mutex<L>,
    last_checksum: parking_lot::Mutex<[u8; SHA256_OUTPUT_LEN]>,
    service: Arc<ManagedBasicService>,
}

impl<L: BlocksLoader + 'static> Snapshotter<L> {
    pub fn new(logger: Arc<dyn Logger>, conf: SnapshotterConfig, blocks_loader: L) -> Arc<Self> {
        Arc::new_cyclic(|weak| {
            let service = build_service(weak.clone(), conf.persist_interval);
            Self {
                logger,
                conf,
                blocks_loader: parking_lot::Mutex::new(blocks_loader),
                last_checksum: parking_lot::Mutex::new([0; SHA256_OUTPUT_LEN]),
                service,
            }
        })
    }

    pub fn config(&self) -> &SnapshotterConfig {
        &self.conf
    }

    pub fn service_handle(&self) -> Arc<dyn Service> {
        self.service.clone()
    }

    #[doc(hidden)]
    pub fn set_blocks_loader(&self, blocks_loader: L) {
        *self.blocks_loader.lock() = blocks_loader;
    }

    pub fn persist_loaded_blocks(&self) -> Result<(), SnapshotterError> {
        let loaded_blocks = self.blocks_loader.lock().loaded_blocks();
        let mut index_header_last_used_time = BTreeMap::new();
        for block_id in loaded_blocks {
            index_header_last_used_time.insert(block_id.to_string(), 1);
        }
        let snapshot = IndexHeadersSnapshot {
            index_header_last_used_time,
            user_id: self.conf.user_id.clone(),
        };
        let data = marshal_index_headers_snapshot(&snapshot);
        let checksum = snapshot_checksum(&data);
        if *self.last_checksum.lock() == checksum {
            let user_id = self.conf.user_id.as_str();
            self.logger.log(
                LogLevel::Debug,
                &[
                    (
                        "msg",
                        "skipping persistence of index headers snapshot as data hasn't changed",
                    ),
                    ("user", user_id),
                ],
            );
            return Ok(());
        }

        let final_path = self.conf.path.join(LAZY_LOADED_HEADERS_LIST_FILE_NAME);
        mimir_common::atomicfs::create_file(final_path, data.as_slice())?;
        *self.last_checksum.lock() = checksum;
        Ok(())
    }

    fn persist_best_effort(&self) {
        if let Err(err) = self.persist_loaded_blocks() {
            let err = err.to_string();
            self.logger.log(
                LogLevel::Warn,
                &[
                    ("msg", "failed to persist list of lazy-loaded index headers"),
                    ("err", err.as_str()),
                ],
            );
        }
    }
}

impl<L: BlocksLoader + 'static> Service for Snapshotter<L> {
    fn service_name(&self) -> String {
        self.service.service_name()
    }

    fn start_async(&self, parent_ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.service.start_async(parent_ctx)
    }

    fn await_running(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running()
    }

    fn await_running_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_running_ctx(ctx)
    }

    fn stop_async(&self) {
        self.service.stop_async();
    }

    fn await_terminated(&self) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated()
    }

    fn await_terminated_ctx(&self, ctx: ServiceContext) -> BoxFuture<'_, Result<(), ServiceError>> {
        self.service.await_terminated_ctx(ctx)
    }

    fn failure_case(&self) -> Option<ServiceError> {
        self.service.failure_case()
    }

    fn state(&self) -> State {
        self.service.state()
    }

    fn add_listener(&self, listener: Arc<dyn Listener>) -> ListenerHandle {
        self.service.add_listener(listener)
    }
}

fn build_service<L: BlocksLoader + 'static>(
    weak: Weak<Snapshotter<L>>,
    interval: Duration,
) -> Arc<ManagedBasicService> {
    if interval.is_zero() {
        let running: RunningFn = Box::new(|ctx: ServiceContext| {
            Box::pin(async move {
                ctx.canceled().await;
                Ok(())
            })
        });
        return ManagedBasicService::new(None, Some(running), None);
    }

    timer_service(
        interval,
        None,
        move |_ctx: ServiceContext| {
            let weak = weak.clone();
            Box::pin(async move {
                if let Some(snapshotter) = weak.upgrade() {
                    snapshotter.persist_best_effort();
                }
                Ok::<(), ServiceError>(())
            })
        },
        None,
    )
}

pub fn restore_loaded_blocks(
    directory: impl AsRef<Path>,
) -> Result<HashSet<Ulid>, SnapshotterError> {
    let file_name = directory.as_ref().join(LAZY_LOADED_HEADERS_LIST_FILE_NAME);
    let mut snapshot = IndexHeadersSnapshot::default();
    let mut multi_error = MultiError::default();

    if let Err(err) = load_index_headers_snapshot(&file_name, &mut snapshot) {
        if matches!(&err, SnapshotDecodeError::Io(io_err) if io_err.kind() == io::ErrorKind::NotFound)
        {
            return Ok(HashSet::new());
        }
        multi_error.add(Arc::new(SnapshotReadError(err)));
        if let Err(err) = fs::remove_file(&file_name) {
            multi_error.add(Arc::new(SnapshotRemoveError(err)));
        }
    }

    let mut result = HashSet::with_capacity(snapshot.index_header_last_used_time.len());
    for block_id in snapshot.index_header_last_used_time.keys() {
        let id = Ulid::from_string(block_id).map_err(|source| SnapshotterError::InvalidUlid {
            block_id: block_id.clone(),
            source,
        })?;
        result.insert(id);
    }

    if let Some(err) = multi_error.into_err() {
        return Err(SnapshotterError::Restore(err));
    }
    Ok(result)
}
