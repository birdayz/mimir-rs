//! Byte-compatible index-header writer.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/binary_writer.go.

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use mimir_tsdb::index::IndexToc;

use super::header::{
    IndexHeaderError, Result, BINARY_FORMAT_V1, BINARY_FORMAT_V2, BINARY_TOC_LEN, HEADER_LEN,
    INDEX_FILENAME, INDEX_FORMAT_V2, MAGIC_INDEX,
};
use super::versions::index_header_path;
use crate::bucket::{BucketClient, BucketError};

const MAX_INDEX_HEADER_SIZE: u64 = 16 * u32::MAX as u64;
const INDEX_TOC_BYTES: usize = 6 * 8 + 4;

fn io_err(err: impl std::fmt::Display) -> IndexHeaderError {
    IndexHeaderError::Io(err.to_string())
}

fn invalid(err: impl std::fmt::Display) -> IndexHeaderError {
    IndexHeaderError::InvalidData(err.to_string())
}

/// Go: FileWriter.
pub struct FileWriter {
    file: BufWriter<File>,
    pos: u64,
    name: PathBuf,
}

impl FileWriter {
    pub fn new(name: impl AsRef<Path>, buffer_size: usize) -> Result<Self> {
        let name = name.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&name)
            .map_err(io_err)?;
        Ok(Self {
            file: BufWriter::with_capacity(buffer_size.max(1), file),
            pos: 0,
            name,
        })
    }

    pub fn pos(&self) -> u64 {
        self.pos
    }

    pub fn write(&mut self, bufs: &[&[u8]]) -> Result<()> {
        for buf in bufs {
            self.file.write_all(buf).map_err(io_err)?;
            self.pos = self.pos.saturating_add(buf.len() as u64);
            if self.pos > MAX_INDEX_HEADER_SIZE {
                return Err(IndexHeaderError::InvalidData(format!(
                    "{} exceeding max size of 64GiB",
                    self.name.display()
                )));
            }
        }
        Ok(())
    }

    pub fn flush(&mut self) -> Result<()> {
        self.file.flush().map_err(io_err)
    }

    pub fn write_at(&mut self, buf: &[u8], pos: u64) -> Result<()> {
        self.flush()?;
        let file = self.file.get_mut();
        file.seek(SeekFrom::Start(pos)).map_err(io_err)?;
        file.write_all(buf).map_err(io_err)?;
        Ok(())
    }

    pub fn add_padding(&mut self, size: usize) -> Result<()> {
        if size == 0 {
            return Ok(());
        }
        let rem = self.pos % size as u64;
        if rem == 0 {
            return Ok(());
        }
        let padding = vec![0u8; size - rem as usize];
        self.write(&[&padding])
    }

    pub fn close(mut self) -> Result<()> {
        self.flush()?;
        self.file.get_ref().sync_all().map_err(io_err)?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BinaryTOC {
    pub symbols: u64,
    pub postings_offset_table: u64,
}

/// Go: binaryWriter.
struct BinaryWriter {
    file: FileWriter,
    toc: BinaryTOC,
}

impl BinaryWriter {
    fn new(path: &Path, version: i32) -> Result<Self> {
        let _ = fs::remove_file(path);
        let mut file = FileWriter::new(path, 32 * 1024)?;
        let mut buf = Vec::with_capacity(64);
        buf.extend_from_slice(&MAGIC_INDEX.to_be_bytes());
        buf.push(version as u8);
        file.write(&[&buf])?;
        Ok(Self {
            file,
            toc: BinaryTOC::default(),
        })
    }

    fn add_index_meta(&mut self, index_version: i32, postings_list_end: u64) -> Result<()> {
        let mut buf = Vec::with_capacity(9);
        buf.push(index_version as u8);
        buf.extend_from_slice(&postings_list_end.to_be_bytes());
        self.file.write(&[&buf])
    }

    fn symbols_writer(&mut self) -> &mut Self {
        self.toc.symbols = self.file.pos();
        self
    }

    fn posting_offsets_writer(&mut self) -> &mut Self {
        self.toc.postings_offset_table = self.file.pos();
        self
    }

    fn write_toc(&mut self) -> Result<()> {
        let mut buf = Vec::with_capacity(BINARY_TOC_LEN);
        buf.extend_from_slice(&self.toc.symbols.to_be_bytes());
        buf.extend_from_slice(&self.toc.postings_offset_table.to_be_bytes());
        let crc = crc32c::crc32c(&buf);
        buf.extend_from_slice(&crc.to_be_bytes());
        self.file.write(&[&buf])
    }

    fn write_section(&mut self, bytes: &[u8]) -> Result<()> {
        self.file.write(&[bytes])
    }

    fn finish(mut self) -> Result<()> {
        self.file.flush()?;
        self.file.close()
    }
}

fn validate_version(version: i32) -> Result<()> {
    if version != BINARY_FORMAT_V1 && version != BINARY_FORMAT_V2 {
        return Err(IndexHeaderError::InvalidData(format!(
            "unknown index-header version {version}"
        )));
    }
    Ok(())
}

/// Go: writeIndexHeaderFile. symbols and postings_offsets are complete
/// sections including their length prefix and CRC.
pub fn write_index_header_file(
    block_dir: impl AsRef<Path>,
    version: i32,
    index_version: i32,
    postings_list_end: u64,
    symbols: &[u8],
    postings_offsets: Option<&[u8]>,
) -> Result<PathBuf> {
    validate_version(version)?;
    if index_version != INDEX_FORMAT_V2 {
        return Err(IndexHeaderError::UnsupportedIndexVersion(index_version));
    }
    if version == BINARY_FORMAT_V2 && postings_offsets.is_some() {
        return Err(IndexHeaderError::InvalidData(
            "index-header v2 must not contain a postings offsets table".to_string(),
        ));
    }
    let block_dir = block_dir.as_ref();
    fs::create_dir_all(block_dir).map_err(io_err)?;
    let filename = index_header_path(block_dir, version);
    let tmp = PathBuf::from(format!("{}.tmp", filename.display()));

    let mut writer = BinaryWriter::new(&tmp, version)?;
    writer.add_index_meta(index_version, postings_list_end)?;
    writer.symbols_writer();
    writer.write_section(symbols)?;
    if let Some(postings) = postings_offsets {
        writer.posting_offsets_writer();
        writer.write_section(postings)?;
    }
    writer.write_toc()?;
    writer.finish()?;
    fs::rename(&tmp, &filename).map_err(io_err)?;
    Ok(filename)
}

/// Builds an index-header from raw Prometheus TSDB index bytes.
pub fn write_index_header_from_index(
    index_bytes: &[u8],
    block_dir: impl AsRef<Path>,
    version: i32,
) -> Result<PathBuf> {
    validate_version(version)?;
    let (index_version, toc) = parse_index(index_bytes)?;
    let symbols = slice_range(index_bytes, toc.symbols, toc.series)?;
    let postings = if version == BINARY_FORMAT_V2 {
        None
    } else {
        Some(slice_range(
            index_bytes,
            toc.postings_table,
            index_bytes.len() as u64,
        )?)
    };
    write_index_header_file(
        block_dir,
        version,
        index_version,
        toc.label_indices_table,
        symbols,
        postings,
    )
}

fn parse_index(index_bytes: &[u8]) -> Result<(i32, IndexToc)> {
    if index_bytes.len() < HEADER_LEN + INDEX_TOC_BYTES {
        return Err(IndexHeaderError::InvalidData(
            "index file too short".to_string(),
        ));
    }
    let magic = u32::from_be_bytes([
        index_bytes[0],
        index_bytes[1],
        index_bytes[2],
        index_bytes[3],
    ]);
    if magic != mimir_tsdb::index::MAGIC_INDEX {
        return Err(IndexHeaderError::InvalidData(format!(
            "invalid magic number {magic:x}"
        )));
    }
    let index_version = index_bytes[4] as i32;
    if index_version != INDEX_FORMAT_V2 {
        return Err(IndexHeaderError::UnsupportedIndexVersion(index_version));
    }
    let toc = IndexToc::parse(index_bytes).map_err(|e| invalid(e.to_string()))?;
    Ok((index_version, toc))
}

fn slice_range(bytes: &[u8], start: u64, end: u64) -> Result<&[u8]> {
    let start = usize::try_from(start)
        .map_err(|_| IndexHeaderError::InvalidData("offset overflow".into()))?;
    let end = usize::try_from(end)
        .map_err(|_| IndexHeaderError::InvalidData("offset overflow".into()))?;
    if start > end || end > bytes.len() {
        return Err(IndexHeaderError::InvalidData(format!(
            "invalid section range [{start}, {end}) for {} bytes",
            bytes.len()
        )));
    }
    Ok(&bytes[start..end])
}

/// Go: WriteBinary. bkt is rooted at the tenant's TSDB path.
pub async fn write_binary(
    bkt: &BucketClient,
    block_id: ulid::Ulid,
    block_dir: impl AsRef<Path>,
    version: i32,
) -> Result<PathBuf> {
    let object = format!("{}/{INDEX_FILENAME}", block_id);
    let attrs = bkt.attributes(&object).await.map_err(bucket_err)?;
    let header = bkt.get_range(&object, 0, 5).await.map_err(bucket_err)?;
    if header.len() != 5
        || u32::from_be_bytes([header[0], header[1], header[2], header[3]])
            != mimir_tsdb::index::MAGIC_INDEX
    {
        return Err(IndexHeaderError::InvalidData("invalid index magic".into()));
    }
    if header[4] as i32 != INDEX_FORMAT_V2 {
        return Err(IndexHeaderError::UnsupportedIndexVersion(header[4] as i32));
    }
    let toc_offset = attrs
        .size
        .checked_sub(INDEX_TOC_BYTES as u64)
        .ok_or_else(|| IndexHeaderError::InvalidData("index too small".into()))?;
    let toc_bytes = bkt
        .get_range(&object, toc_offset, INDEX_TOC_BYTES as u64)
        .await
        .map_err(bucket_err)?;
    let toc = IndexToc::parse(&toc_bytes).map_err(|e| invalid(e.to_string()))?;
    let symbols = bkt
        .get_range(&object, toc.symbols, toc.series.saturating_sub(toc.symbols))
        .await
        .map_err(bucket_err)?;
    let postings = if version == BINARY_FORMAT_V2 {
        None
    } else {
        Some(
            bkt.get_range(
                &object,
                toc.postings_table,
                attrs.size.saturating_sub(toc.postings_table),
            )
            .await
            .map_err(bucket_err)?,
        )
    };
    write_index_header_file(
        block_dir,
        version,
        INDEX_FORMAT_V2,
        toc.label_indices_table,
        &symbols,
        postings.as_deref(),
    )
}

fn bucket_err(err: BucketError) -> IndexHeaderError {
    IndexHeaderError::Io(err.to_string())
}

/// Go: buildV2FromV1.
pub fn build_v2_from_v1(
    v1_path: impl AsRef<Path>,
    block_dir: impl AsRef<Path>,
    v1_toc: &super::header::TOCCompat,
) -> Result<PathBuf> {
    let bytes = fs::read(v1_path).map_err(io_err)?;
    let symbols = slice_range(&bytes, v1_toc.symbols, v1_toc.postings_offset_table)?;
    write_index_header_file(
        block_dir,
        BINARY_FORMAT_V2,
        v1_toc.index_version,
        v1_toc.postings_list_end,
        symbols,
        None,
    )
}

/// Writes a binary index-header to memory. Useful for conformance fixtures.
pub fn build_index_header_bytes(index_bytes: &[u8], version: i32) -> Result<Vec<u8>> {
    validate_version(version)?;
    let (index_version, toc) = parse_index(index_bytes)?;
    let symbols = slice_range(index_bytes, toc.symbols, toc.series)?;
    let postings = if version == BINARY_FORMAT_V2 {
        None
    } else {
        Some(slice_range(
            index_bytes,
            toc.postings_table,
            index_bytes.len() as u64,
        )?)
    };

    let mut out = Vec::new();
    out.extend_from_slice(&MAGIC_INDEX.to_be_bytes());
    out.push(version as u8);
    out.push(index_version as u8);
    out.extend_from_slice(&toc.label_indices_table.to_be_bytes());
    let symbols_offset = out.len() as u64;
    out.extend_from_slice(symbols);
    let postings_offset = if let Some(postings) = postings {
        let off = out.len() as u64;
        out.extend_from_slice(postings);
        off
    } else {
        0
    };
    let toc_start = out.len();
    out.extend_from_slice(&symbols_offset.to_be_bytes());
    out.extend_from_slice(&postings_offset.to_be_bytes());
    let crc = crc32c::crc32c(&out[toc_start..]);
    out.extend_from_slice(&crc.to_be_bytes());
    Ok(out)
}
