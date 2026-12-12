//! Index-header on-disk filename/version management.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/versions.go.

use super::{OnDiskIndexHeader, BINARY_FORMAT_V1, INDEX_HEADER_FILENAME};
use std::fs;
use std::path::{Path, PathBuf};

fn parse_index_header_filename(name: &str) -> Option<i32> {
    let suffix = name.strip_prefix(INDEX_HEADER_FILENAME)?;
    if suffix.is_empty() {
        return Some(BINARY_FORMAT_V1);
    }
    let version = suffix.strip_prefix("-v")?;
    if version.is_empty() || !version.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    version.parse::<i32>().ok()
}

/// Go: indexHeaderFilename.
pub fn index_header_filename(version: i32) -> String {
    if version == BINARY_FORMAT_V1 {
        INDEX_HEADER_FILENAME.to_string()
    } else {
        format!("{INDEX_HEADER_FILENAME}-v{version}")
    }
}

/// Go: indexHeaderPath.
pub fn index_header_path(block_dir: impl AsRef<Path>, version: i32) -> PathBuf {
    block_dir.as_ref().join(index_header_filename(version))
}

/// Go: IndexHeadersOnDisk.
pub fn index_headers_on_disk(
    block_dir: impl AsRef<Path>,
) -> std::io::Result<Vec<OnDiskIndexHeader>> {
    let block_dir = block_dir.as_ref();
    let mut headers = Vec::new();
    for entry in fs::read_dir(block_dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            continue;
        }
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let Some(version) = parse_index_header_filename(&name) else {
            continue;
        };
        let metadata = entry.metadata()?;
        headers.push(OnDiskIndexHeader {
            version,
            path: block_dir.join(name.as_ref()),
            info: metadata,
        });
    }
    Ok(headers)
}

/// Go: removeIndexHeaders.
pub fn remove_index_headers(
    block_dir: impl AsRef<Path>,
    headers: &[OnDiskIndexHeader],
) -> Result<(), IndexHeaderError> {
    let block_dir = block_dir.as_ref();
    for header in headers {
        if header.path.parent() != Some(block_dir) {
            return Err(IndexHeaderError::InvalidData(format!(
                "index-header {} is not located within block directory {}",
                header.path.display(),
                block_dir.display()
            )));
        }
        match fs::remove_file(&header.path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                return Err(IndexHeaderError::Io(format!(
                    "remove leftover index-header {}: {e}",
                    header.path.display()
                )))
            }
        }
    }
    Ok(())
}

use super::IndexHeaderError;
