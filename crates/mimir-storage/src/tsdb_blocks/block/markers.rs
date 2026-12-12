//! Block marker path helpers and the global-markers bucket wrapper.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/block/global_markers.go and
//! global_markers_bucket_client.go.

use std::collections::HashSet;

use bytes::Bytes;
use ulid::Ulid;

use crate::bucket::{BucketClient, BucketError, ObjectUploadOptions};
use crate::shipper::{is_block_dir, DELETION_MARK_FILENAME, NO_COMPACT_MARK_FILENAME};

pub const MARKERS_PATHNAME: &str = "markers";

fn mark_filepath(block_id: Ulid, mark_filename: &str) -> String {
    format!("{MARKERS_PATHNAME}/{block_id}-{mark_filename}")
}

fn is_mark_filename(name: &str, mark_filename: &str) -> (Ulid, bool) {
    let Some((first, second)) = name.split_once('-') else {
        return (Ulid::nil(), false);
    };
    if second != mark_filename {
        return (Ulid::nil(), false);
    }
    match Ulid::from_string(go_base(first)) {
        Ok(id) => (id, true),
        Err(_) => (Ulid::nil(), false),
    }
}

/// Path of a block deletion mark in the markers location, relative to the tenant location.
pub fn deletion_mark_filepath(block_id: Ulid) -> String {
    mark_filepath(block_id, DELETION_MARK_FILENAME)
}

pub fn is_deletion_mark_filename(name: &str) -> (Ulid, bool) {
    is_mark_filename(name, DELETION_MARK_FILENAME)
}

/// Path of a no-compact mark in the markers location, relative to the tenant location.
pub fn no_compact_mark_filepath(block_id: Ulid) -> String {
    mark_filepath(block_id, NO_COMPACT_MARK_FILENAME)
}

pub fn is_no_compact_mark_filename(name: &str) -> (Ulid, bool) {
    is_mark_filename(name, NO_COMPACT_MARK_FILENAME)
}

/// Lists blocks having a deletion mark in the global markers location.
pub async fn list_block_deletion_marks(bkt: &BucketClient) -> Result<HashSet<Ulid>, BucketError> {
    let mut discovered = HashSet::new();
    for name in bkt.iter_dir(&format!("{MARKERS_PATHNAME}/")).await? {
        let (id, ok) = is_deletion_mark_filename(go_base(&name));
        if ok {
            discovered.insert(id);
        }
    }
    Ok(discovered)
}

/// Go `path.Base`.
fn go_base(p: &str) -> &str {
    if p.is_empty() {
        return ".";
    }
    let trimmed = p.trim_end_matches('/');
    if trimmed.is_empty() {
        return "/";
    }
    match trimmed.rfind('/') {
        Some(i) => &trimmed[i + 1..],
        None => trimmed,
    }
}

/// Go `path.Clean`.
fn go_clean(p: &str) -> String {
    if p.is_empty() {
        return ".".to_string();
    }
    let rooted = p.starts_with('/');
    let mut out: Vec<&str> = Vec::new();
    for seg in p.split('/') {
        match seg {
            "" | "." => {}
            ".." => {
                if matches!(out.last(), Some(&last) if last != "..") {
                    out.pop();
                } else if !rooted {
                    out.push("..");
                }
            }
            s => out.push(s),
        }
    }
    let joined = out.join("/");
    match (rooted, joined.is_empty()) {
        (true, _) => format!("/{joined}"),
        (false, true) => ".".to_string(),
        (false, false) => joined,
    }
}

/// Go `path.Dir`.
fn go_dir(p: &str) -> String {
    let split = p.rfind('/').map(|i| i + 1).unwrap_or(0);
    go_clean(&p[..split])
}

fn is_mark(name: &str, mark_filename: &str) -> (Ulid, bool) {
    if go_base(name) != mark_filename {
        return (Ulid::nil(), false);
    }
    is_block_dir(&go_dir(name))
}

pub fn is_deletion_mark(name: &str) -> (Ulid, bool) {
    is_mark(name, DELETION_MARK_FILENAME)
}

pub fn is_no_compact_mark(name: &str) -> (Ulid, bool) {
    is_mark(name, NO_COMPACT_MARK_FILENAME)
}

/// Returns the global mark path when `name` is a block-local mark file, otherwise an empty string.
pub fn get_global_mark_path_from_block_mark(name: &str) -> String {
    let (id, ok) = is_deletion_mark(name);
    if ok {
        return go_clean(&format!(
            "{}/../{}",
            go_dir(name),
            deletion_mark_filepath(id)
        ));
    }
    let (id, ok) = is_no_compact_mark(name);
    if ok {
        return go_clean(&format!(
            "{}/../{}",
            go_dir(name),
            no_compact_mark_filepath(id)
        ));
    }
    String::new()
}

/// Upload options a bucket can advertise (Thanos `objstore.ObjectUploadOptionType`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ObjectUploadOptionType {
    ContentType,
    IfNotExists,
    IfMatch,
    IfNotMatch,
}

/// Drops the conditional options, which the global markers wrapper cannot honour across two objects.
pub fn filter_supported_upload_options(
    parent: &[ObjectUploadOptionType],
) -> Vec<ObjectUploadOptionType> {
    parent
        .iter()
        .copied()
        .filter(|o| {
            !matches!(
                o,
                ObjectUploadOptionType::IfNotExists
                    | ObjectUploadOptionType::IfMatch
                    | ObjectUploadOptionType::IfNotMatch
            )
        })
        .collect()
}

/// Bucket client which stores markers in a per-tenant global location too.
#[derive(Debug, Clone)]
pub struct GlobalMarkersBucket {
    parent: BucketClient,
}

impl GlobalMarkersBucket {
    pub fn new(parent: BucketClient) -> Self {
        Self { parent }
    }

    pub fn inner(&self) -> &BucketClient {
        &self.parent
    }

    pub fn name(&self) -> &str {
        self.parent.name()
    }

    pub fn provider(&self) -> &str {
        self.parent.provider()
    }

    pub fn prefix(&self) -> Option<&str> {
        self.parent.prefix()
    }

    pub fn supported_object_upload_options(&self) -> Vec<ObjectUploadOptionType> {
        filter_supported_upload_options(&[
            ObjectUploadOptionType::ContentType,
            ObjectUploadOptionType::IfNotExists,
            ObjectUploadOptionType::IfMatch,
            ObjectUploadOptionType::IfNotMatch,
        ])
    }

    pub async fn upload(&self, name: &str, data: &[u8]) -> Result<(), BucketError> {
        self.upload_with_options(name, data, ObjectUploadOptions::default())
            .await
    }

    pub async fn upload_with_options(
        &self,
        name: &str,
        data: &[u8],
        opts: ObjectUploadOptions,
    ) -> Result<(), BucketError> {
        if opts.condition.is_some() {
            return Err(BucketError::UploadOptionInvalid(
                "upload option is not supported by the global markers bucket".to_string(),
            ));
        }
        let global = get_global_mark_path_from_block_mark(name);
        let body = Bytes::copy_from_slice(data);
        self.parent
            .upload_with_options(name, body.clone(), opts.clone())
            .await?;
        if global.is_empty() {
            return Ok(());
        }
        self.parent.upload_with_options(&global, body, opts).await
    }

    pub async fn delete(&self, name: &str) -> Result<(), BucketError> {
        let err1 = match self.parent.delete(name).await {
            Ok(()) => None,
            Err(e) if e.is_not_found() => Some(e),
            Err(e) => return Err(e),
        };
        let global = get_global_mark_path_from_block_mark(name);
        if global.is_empty() {
            return err1.map_or(Ok(()), Err);
        }
        let err2 = match self.parent.delete(&global).await {
            Err(e) if !e.is_not_found() => Some(e),
            _ => None,
        };
        match (err1, err2) {
            (Some(e), _) => Err(e),
            (None, Some(e)) => Err(e),
            (None, None) => Ok(()),
        }
    }

    pub async fn exists(&self, name: &str) -> Result<bool, BucketError> {
        let global = get_global_mark_path_from_block_mark(name);
        if global.is_empty() {
            return self.parent.exists(name).await;
        }
        let r1 = self.parent.exists(name).await;
        let r2 = self.parent.exists(&global).await;
        Ok(r1? && r2?)
    }

    pub async fn download(&self, name: &str) -> Result<Bytes, BucketError> {
        self.parent.download(name).await
    }

    pub async fn get(&self, name: &str) -> Result<Bytes, BucketError> {
        self.parent.download(name).await
    }

    pub async fn get_range(
        &self,
        name: &str,
        offset: u64,
        length: u64,
    ) -> Result<Bytes, BucketError> {
        self.parent.get_range(name, offset, length).await
    }

    pub async fn attributes(
        &self,
        name: &str,
    ) -> Result<crate::bucket::ObjectAttributes, BucketError> {
        self.parent.attributes(name).await
    }

    pub async fn iter_dir(&self, dir: &str) -> Result<Vec<String>, BucketError> {
        self.parent.iter_dir(dir).await
    }

    pub async fn list_all(&self, prefix: &str) -> Result<Vec<String>, BucketError> {
        self.parent.list_all(prefix).await
    }
}
