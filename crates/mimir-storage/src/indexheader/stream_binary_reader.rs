//! Streaming index-header reader.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/stream_binary_reader.go.

use std::collections::HashMap;
use std::fs;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use async_trait::async_trait;
use flate2::read::MultiGzDecoder;
use flate2::write::GzEncoder;
use flate2::Compression;
use parking_lot::Mutex;

use super::binary_writer::{build_v2_from_v1, write_index_header_file};
use super::encoding::{
    BucketDecbufFactory, BucketRead, Crc32Table, DecbufFactory, EncodingError,
    FilePoolDecbufFactory, FilePoolMetrics, IntoBucketRead,
};
use super::header::{
    IndexHeaderError, LabelFilter, Result, SymbolsReader, TOCCompat, BINARY_FORMAT_V1,
    BINARY_FORMAT_V2, BINARY_TOC_LEN, INDEX_FILENAME, INDEX_FORMAT_V2, INDEX_TOC_LEN, MAGIC_INDEX,
    SPARSE_INDEX_HEADER_FILENAME,
};
use super::index::{
    indexheaderpb, new_postings_offsets_table_reader, new_symbols_table_reader,
    sparse_postings_offsets_table_from_proto, sparse_postings_offsets_table_to_proto,
    sparse_symbols_from_proto, sparse_symbols_to_proto, sparse_values_from_postings_offsets_table,
    sparse_values_from_symbols_table, PostingListOffset, PostingsOffsetsTable, SparseSymbols,
    SparseTableOffsetsForLabel, SymbolsTable, SymbolsTableReaderV2,
};
use super::versions::{index_header_path, index_headers_on_disk, remove_index_headers};

/// Go: valueSymbolsCacheSize.
pub const VALUE_SYMBOLS_CACHE_SIZE: usize = 1024;

/// Go: StreamBinaryReaderMetrics.
pub struct StreamBinaryReaderMetrics {
    pub file_pool: Arc<FilePoolMetrics>,
}

impl Default for StreamBinaryReaderMetrics {
    fn default() -> Self {
        Self {
            file_pool: Arc::new(FilePoolMetrics::default()),
        }
    }
}

impl StreamBinaryReaderMetrics {
    /// Go: NewStreamBinaryReaderMetrics.
    pub fn new(registry: Option<&prometheus::Registry>) -> Self {
        let mut file_pool = FilePoolMetrics::default();
        file_pool.open_count = named_counter(
            "indexheader_file_handle_unpooled_open_total",
            "Total number of times index-header file has been opened instead of using a pooled handle.",
            file_pool.open_count,
        );
        file_pool.pooled_open_count = named_counter(
            "indexheader_file_handle_pooled_open_total",
            "Total number of times a pooled index-header file handle has been used instead of opened.",
            file_pool.pooled_open_count,
        );
        file_pool.close_count = named_counter(
            "indexheader_file_handle_unpooled_close_total",
            "Total number of times index-header file has been closed instead of returning the handle to the pool.",
            file_pool.close_count,
        );
        file_pool.pooled_close_count = named_counter(
            "indexheader_file_handle_pooled_close_total",
            "Total number of times pooled index-header file handle has been returned to the pool instead of closed.",
            file_pool.pooled_close_count,
        );
        if let Some(registry) = registry {
            let _ = registry.register(Box::new(file_pool.open_count.clone()));
            let _ = registry.register(Box::new(file_pool.pooled_open_count.clone()));
            let _ = registry.register(Box::new(file_pool.close_count.clone()));
            let _ = registry.register(Box::new(file_pool.pooled_close_count.clone()));
        }
        Self {
            file_pool: Arc::new(file_pool),
        }
    }
}

fn named_counter(
    name: &str,
    help: &str,
    fallback: prometheus::IntCounter,
) -> prometheus::IntCounter {
    prometheus::IntCounter::new(name, help).unwrap_or(fallback)
}

#[derive(Clone, Debug, Default)]
struct CachedSymbol {
    index: u32,
    symbol: String,
}

/// Go: StreamBinaryReader.
pub struct StreamBinaryReader {
    index_header_version: i32,
    symbols_toc: TOCCompat,
    postings_offsets_toc: TOCCompat,
    symbols_decbuf_factory: Arc<dyn DecbufFactory>,
    postings_offsets_decbuf_factory: Arc<dyn DecbufFactory>,
    symbols_table: SymbolsTable,
    postings_offset_table: Arc<dyn PostingsOffsetsTable>,
    sparse_sample_factor: usize,
    postings_offsets_remote: bool,
    name_symbols: Arc<HashMap<u32, String>>,
    value_symbols: Mutex<[CachedSymbol; VALUE_SYMBOLS_CACHE_SIZE]>,
    closed: AtomicBool,
}

fn check_not_closed(closed: &AtomicBool) -> Result<()> {
    if closed.load(Ordering::Acquire) {
        Err(IndexHeaderError::Closed)
    } else {
        Ok(())
    }
}

impl StreamBinaryReader {
    pub async fn new(
        block_id: ulid::Ulid,
        bkt: Arc<dyn BucketRead>,
        dir: impl AsRef<Path>,
        cfg: super::header::Config,
        sparse_sample_factor: usize,
        metrics: Arc<StreamBinaryReaderMetrics>,
    ) -> Result<Self> {
        Self::new_inner(
            block_id,
            bkt,
            dir.as_ref(),
            cfg,
            sparse_sample_factor,
            metrics,
        )
        .await
    }

    pub async fn new_with_bucket(
        block_id: ulid::Ulid,
        bkt: impl IntoBucketRead,
        dir: impl AsRef<Path>,
        cfg: super::header::Config,
        sparse_sample_factor: usize,
        metrics: Arc<StreamBinaryReaderMetrics>,
    ) -> Result<Self> {
        Self::new(
            block_id,
            bkt.into_bucket_read(),
            dir,
            cfg,
            sparse_sample_factor,
            metrics,
        )
        .await
    }

    async fn new_inner(
        block_id: ulid::Ulid,
        bkt: Arc<dyn BucketRead>,
        dir: &Path,
        cfg: super::header::Config,
        sparse_sample_factor: usize,
        metrics: Arc<StreamBinaryReaderMetrics>,
    ) -> Result<Self> {
        if sparse_sample_factor == 0 {
            return Err(IndexHeaderError::InvalidData(
                "sparse index-header sampling rate not set".into(),
            ));
        }
        cfg.validate()?;
        let local_block_dir = dir.join(block_id.to_string());
        fs::create_dir_all(&local_block_dir)
            .map_err(|e| IndexHeaderError::Io(format!("cannot create local block dir: {e}")))?;

        let (mut sparse_symbols, mut sparse_postings_offsets, sparse_header_loaded) =
            match download_and_load_sparse_header(
                Arc::clone(&bkt),
                block_id,
                dir,
                sparse_sample_factor,
            )
            .await
            {
                Ok((symbols, postings)) => (symbols, postings, true),
                Err(_) => (SparseSymbols::default(), HashMap::new(), false),
            };

        let headers = index_headers_on_disk(&local_block_dir).unwrap_or_default();
        let local_index_header_path = index_header_path(&local_block_dir, cfg.version);
        if !local_index_header_path.exists() {
            build_required_index_header(
                Arc::clone(&bkt),
                block_id,
                &local_block_dir,
                cfg.version,
                &headers,
                &metrics,
            )
            .await?;
            let _ = remove_index_headers(&local_block_dir, &headers);
        }

        let mut file_pool_factory = Arc::new(FilePoolDecbufFactory::new(
            &local_index_header_path,
            cfg.max_idle_file_handles as usize,
            Arc::clone(&metrics.file_pool),
        ));
        let (mut index_header_toc, mut index_header_version) =
            match toc_from_index_header(file_pool_factory.as_ref()) {
                Ok(v) => v,
                Err(err) => (TOCCompat::default(), err_to_version(&err)),
            };

        if index_header_version != cfg.version || index_header_toc.index_version != INDEX_FORMAT_V2
        {
            let _ = file_pool_factory.close();
            let _ = remove_index_headers(&local_block_dir, &headers);
            let _ = fs::remove_file(&local_index_header_path);
            write_binary_from_bucket(Arc::clone(&bkt), block_id, &local_block_dir, cfg.version)
                .await
                .map_err(|e| {
                    IndexHeaderError::InvalidData(format!("failed to write index header: {e}"))
                })?;
            file_pool_factory = Arc::new(FilePoolDecbufFactory::new(
                &local_index_header_path,
                cfg.max_idle_file_handles as usize,
                Arc::clone(&metrics.file_pool),
            ));
            match toc_from_index_header(file_pool_factory.as_ref()) {
                Ok(v) => (index_header_toc, index_header_version) = v,
                Err(err) => {
                    return Err(IndexHeaderError::InvalidData(format!(
                        "failed to read table of contents from index-header on disk after recreate from bucket block index: {err}"
                    )));
                }
            }
        }
        if index_header_version != cfg.version {
            return Err(IndexHeaderError::InvalidData(format!(
                "index-header version on disk {index_header_version} does not match requested version {}",
                cfg.version
            )));
        }

        let symbols_decbuf_factory: Arc<dyn DecbufFactory> = file_pool_factory.clone();
        let symbols_toc = index_header_toc;
        let (postings_offsets_toc, postings_offsets_decbuf_factory, postings_offsets_remote) =
            if cfg.version == BINARY_FORMAT_V2 {
                let bucket_block_index_path = format!("{block_id}/{INDEX_FILENAME}");
                let bucket_factory = Arc::new(BucketDecbufFactory::new(
                    Arc::clone(&bkt),
                    &bucket_block_index_path,
                ));
                let index_attrs = bkt
                    .attributes(&bucket_block_index_path)
                    .await
                    .map_err(bucket_error)?;
                let bucket_toc = toc_from_bucket_tsdb_index(
                    bkt.as_ref(),
                    &bucket_block_index_path,
                    index_attrs.size,
                )
                .await?;
                (bucket_toc, bucket_factory as Arc<dyn DecbufFactory>, true)
            } else {
                (index_header_toc, symbols_decbuf_factory.clone(), false)
            };

        if !sparse_header_loaded {
            let (symbols, postings) = build_in_memory_sparse_header_from_index_header(
                &symbols_toc,
                symbols_decbuf_factory.as_ref(),
                &postings_offsets_toc,
                postings_offsets_decbuf_factory.as_ref(),
                sparse_sample_factor,
                cfg.verify_on_load,
            )?;
            sparse_symbols = symbols;
            sparse_postings_offsets = postings;
            let proto = indexheaderpb::Sparse {
                symbols: Some(sparse_symbols_to_proto(&sparse_symbols)),
                postings_offset_table: Some(sparse_postings_offsets_table_to_proto(
                    &sparse_postings_offsets,
                    sparse_sample_factor,
                )),
            };
            let sparse_path = local_block_dir.join(SPARSE_INDEX_HEADER_FILENAME);
            let _ = write_sparse_header_proto_to_disk(&sparse_path, &proto);
        }

        let postings_offset_table = new_postings_offsets_table_reader(
            postings_offsets_toc.index_version,
            Arc::clone(&postings_offsets_decbuf_factory),
            postings_offsets_toc.postings_offset_table as usize,
            sparse_postings_offsets,
            sparse_sample_factor,
        )
        .map_err(index_error)?;
        let label_names = postings_offset_table.label_names().map_err(index_error)?;
        let symbols_table = new_symbols_table_reader(
            symbols_toc.index_version,
            Arc::clone(&symbols_decbuf_factory),
            symbols_toc.symbols as usize,
            sparse_symbols,
        )
        .map_err(index_error)?;

        let mut name_symbols = HashMap::with_capacity(label_names.len());
        symbols_table
            .for_each_symbol(&label_names, |sym, offset| {
                name_symbols.insert(offset, sym.to_string());
                Ok(())
            })
            .map_err(index_error)?;

        Ok(Self {
            index_header_version,
            symbols_toc,
            postings_offsets_toc,
            symbols_decbuf_factory,
            postings_offsets_decbuf_factory,
            symbols_table,
            postings_offset_table,
            sparse_sample_factor,
            postings_offsets_remote,
            name_symbols: Arc::new(name_symbols),
            value_symbols: Mutex::new(std::array::from_fn(|_| CachedSymbol::default())),
            closed: AtomicBool::new(false),
        })
    }

    pub fn index_header_version(&self) -> i32 {
        self.index_header_version
    }

    pub fn postings_offsets_are_remote(&self) -> bool {
        self.postings_offsets_remote
    }

    pub fn sparse_sample_factor(&self) -> usize {
        self.sparse_sample_factor
    }

    pub fn postings_offsets_in_mem_sampling(&self) -> usize {
        self.postings_offset_table
            .postings_offsets_in_mem_sampling()
    }

    pub fn sparse_postings_offsets(&self) -> HashMap<String, SparseTableOffsetsForLabel> {
        self.postings_offset_table
            .sparse_postings_offsets()
            .unwrap_or_default()
    }

    pub fn toc(&self) -> &TOCCompat {
        &self.symbols_toc
    }

    pub fn postings_offsets_toc(&self) -> &TOCCompat {
        &self.postings_offsets_toc
    }

    pub async fn index_version(&self) -> Result<i32> {
        check_not_closed(&self.closed)?;
        Ok(self.symbols_toc.index_version)
    }

    pub async fn postings_offset(&self, name: &str, value: &str) -> Result<super::header::Range> {
        self.postings_offset_sync(name, value)
    }

    pub fn postings_offset_sync(&self, name: &str, value: &str) -> Result<super::header::Range> {
        check_not_closed(&self.closed)?;
        let (range, found) = self
            .postings_offset_table
            .postings_offset(name, value)
            .map_err(index_error)?;
        if !found {
            return Err(IndexHeaderError::NotFoundRange);
        }
        Ok(super::header::Range {
            start: range.start,
            end: range.end,
        })
    }

    pub async fn lookup_symbol(&self, offset: u32) -> Result<String> {
        self.lookup_symbol_sync(offset)
    }

    pub fn lookup_symbol_sync(&self, offset: u32) -> Result<String> {
        check_not_closed(&self.closed)?;
        if let Some(symbol) = self.name_symbols.get(&offset) {
            return Ok(symbol.clone());
        }
        let cache_index = (offset as usize) % VALUE_SYMBOLS_CACHE_SIZE;
        {
            let cache = self.value_symbols.lock();
            let cached = &cache[cache_index];
            if cached.index == offset && !cached.symbol.is_empty() {
                return Ok(cached.symbol.clone());
            }
        }
        let symbol = self.symbols_table.lookup(offset).map_err(index_error)?;
        let mut cache = self.value_symbols.lock();
        cache[cache_index].index = offset;
        cache[cache_index].symbol = symbol.clone();
        Ok(symbol)
    }

    pub async fn symbols_reader(&self) -> Result<Arc<dyn SymbolsReader>> {
        check_not_closed(&self.closed)?;
        Ok(Arc::new(CachedLabelNamesSymbolsReader {
            label_names: Arc::clone(&self.name_symbols),
            inner: Mutex::new(self.symbols_table.reader()),
        }))
    }

    pub async fn label_values_offsets(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<Arc<dyn LabelFilter>>,
    ) -> Result<Vec<PostingListOffset>> {
        let offsets = self.label_values_offsets_sync(name, prefix, None)?;
        Ok(match filter {
            Some(filter) => filter_postings_ref(&offsets, filter.as_ref()),
            None => offsets,
        })
    }

    pub fn label_values_offsets_sync(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Vec<PostingListOffset>> {
        self.label_values_offsets_with_context(&|| false, name, prefix, filter)
    }

    pub fn label_values_offsets_with_context(
        &self,
        is_cancelled: &dyn Fn() -> bool,
        name: &str,
        prefix: &str,
        filter: Option<&dyn Fn(&str) -> bool>,
    ) -> Result<Vec<PostingListOffset>> {
        check_not_closed(&self.closed)?;
        self.postings_offset_table
            .label_values_offsets_with_context(is_cancelled, name, prefix, filter)
            .map_err(index_error)
    }

    pub async fn label_names(&self) -> Result<Vec<String>> {
        self.label_names_sync()
    }

    pub fn label_names_sync(&self) -> Result<Vec<String>> {
        check_not_closed(&self.closed)?;
        self.postings_offset_table
            .label_names()
            .map_err(index_error)
    }

    pub async fn close(&self) -> Result<()> {
        self.close_sync()
    }

    pub fn close_sync(&self) -> Result<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Err(IndexHeaderError::Closed);
        }
        let mut errors = Vec::new();
        if let Err(err) = self.symbols_decbuf_factory.close() {
            errors.push(format!(
                "symbols decbuf factory: {}",
                index_error_from_encoding(&err)
            ));
        }
        if !Arc::ptr_eq(
            &self.symbols_decbuf_factory,
            &self.postings_offsets_decbuf_factory,
        ) {
            if let Err(err) = self.postings_offsets_decbuf_factory.close() {
                errors.push(format!(
                    "postings offsets decbuf factory: {}",
                    index_error_from_encoding(&err)
                ));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(IndexHeaderError::Other(errors.join("; ")))
        }
    }
}

#[async_trait]
impl super::header::Reader for StreamBinaryReader {
    async fn close(&self) -> Result<()> {
        StreamBinaryReader::close(self).await
    }
    async fn index_version(&self) -> Result<i32> {
        StreamBinaryReader::index_version(self).await
    }
    async fn postings_offset(&self, name: &str, value: &str) -> Result<super::header::Range> {
        StreamBinaryReader::postings_offset(self, name, value).await
    }
    async fn lookup_symbol(&self, offset: u32) -> Result<String> {
        StreamBinaryReader::lookup_symbol(self, offset).await
    }
    async fn symbols_reader(&self) -> Result<Arc<dyn SymbolsReader>> {
        StreamBinaryReader::symbols_reader(self).await
    }
    async fn label_values_offsets(
        &self,
        name: &str,
        prefix: &str,
        filter: Option<Arc<dyn LabelFilter>>,
    ) -> Result<Vec<PostingListOffset>> {
        let offsets = self.label_values_offsets_with_context(&|| false, name, prefix, None)?;
        Ok(match filter {
            Some(filter) => filter_postings_ref(&offsets, filter.as_ref()),
            None => offsets,
        })
    }
    async fn label_names(&self) -> Result<Vec<String>> {
        StreamBinaryReader::label_names(self).await
    }
}

fn filter_postings_ref(
    offsets: &[PostingListOffset],
    filter: &dyn LabelFilter,
) -> Vec<PostingListOffset> {
    let mut filtered = Vec::with_capacity(offsets.len());
    for offset in offsets {
        let keep = filter.matches(offset.label_value.as_str());
        if keep {
            filtered.push(offset.clone());
        }
    }
    filtered
}

/// Go: cachedLabelNamesSymbolsReader.
pub struct CachedLabelNamesSymbolsReader {
    label_names: Arc<HashMap<u32, String>>,
    inner: Mutex<SymbolsTableReaderV2>,
}

impl SymbolsReader for CachedLabelNamesSymbolsReader {
    fn read(&self, offset: u32) -> Result<String> {
        if let Some(symbol) = self.label_names.get(&offset) {
            return Ok(symbol.clone());
        }
        let mut inner = self.inner.lock();
        super::index::SymbolsReader::read(&mut *inner, offset).map_err(index_error)
    }

    fn close(&self) -> Result<()> {
        let mut inner = self.inner.lock();
        super::index::SymbolsReader::close(&mut *inner).map_err(index_error)
    }
}

/// Go: TOCFromIndexHeader.
pub fn toc_from_index_header(decbuf_factory: &dyn DecbufFactory) -> Result<(TOCCompat, i32)> {
    let mut decbuf = decbuf_factory.new_raw_decbuf();
    if let Some(err) = decbuf.err() {
        return Err(encoding_error("cannot create decoding buffer", err));
    }
    let index_header_size = decbuf.len();
    let magic = decbuf.be32();
    if magic != MAGIC_INDEX {
        return Err(IndexHeaderError::InvalidData(format!(
            "invalid magic number {magic:x}"
        )));
    }
    let index_header_version = decbuf.byte() as i32;
    match index_header_version {
        BINARY_FORMAT_V1 | BINARY_FORMAT_V2 => {
            let index_version = decbuf.byte() as i32;
            if index_version != INDEX_FORMAT_V2 {
                return Err(IndexHeaderError::UnsupportedIndexVersion(index_version));
            }
            let postings_list_end = decbuf.be64();
            if let Some(err) = decbuf.err() {
                return Err(encoding_error("cannot read version and index version", err));
            }
            let toc_offset = index_header_size
                .checked_sub(BINARY_TOC_LEN)
                .ok_or_else(|| IndexHeaderError::InvalidData("index-header too short".into()))?;
            decbuf.reset_at(toc_offset);
            if let Some(err) = decbuf.err() {
                return Err(encoding_error("seek to TOC", err));
            }
            decbuf.check_crc32(&Crc32Table::castagnoli());
            if let Some(err) = decbuf.err() {
                return Err(encoding_error("TOC checksum", err));
            }
            decbuf.reset_at(toc_offset);
            if let Some(err) = decbuf.err() {
                return Err(encoding_error("seek to TOC", err));
            }
            let symbols = decbuf.be64();
            let postings_offset_table = decbuf.be64();
            if let Some(err) = decbuf.err() {
                return Err(encoding_error("read TOC", err));
            }
            if (index_header_version == BINARY_FORMAT_V2) != (postings_offset_table == 0) {
                return Err(IndexHeaderError::InvalidData(format!(
                    "index-header format version {index_header_version} has offset {postings_offset_table} for postings offsets table"
                )));
            }
            Ok((
                TOCCompat {
                    index_version,
                    symbols,
                    postings_list_end,
                    postings_offset_table,
                },
                index_header_version,
            ))
        }
        _ => Err(IndexHeaderError::UnsupportedIndexHeaderVersion(
            index_header_version,
        )),
    }
}

/// Go: TOCFromBucketTSDBIndex.
pub async fn toc_from_bucket_tsdb_index(
    bkt: &dyn BucketRead,
    index_path: &str,
    index_size: u64,
) -> Result<TOCCompat> {
    let header = bkt
        .get_range(index_path, 0, 5)
        .await
        .map_err(bucket_error)?;
    if header.len() != 5 {
        return Err(IndexHeaderError::InvalidData(
            "read index file header: short read".into(),
        ));
    }
    let magic = u32::from_be_bytes([header[0], header[1], header[2], header[3]]);
    if magic != mimir_tsdb::index::MAGIC_INDEX {
        return Err(IndexHeaderError::InvalidData(format!(
            "invalid magic number {magic:x}"
        )));
    }
    let index_version = header[4] as i32;
    if index_version != INDEX_FORMAT_V2 {
        return Err(IndexHeaderError::UnsupportedIndexVersion(index_version));
    }
    let toc_offset = index_size
        .checked_sub(INDEX_TOC_LEN as u64)
        .ok_or_else(|| IndexHeaderError::InvalidData("index too small".into()))?;
    let toc_bytes = bkt
        .get_range(index_path, toc_offset, INDEX_TOC_LEN as u64)
        .await
        .map_err(bucket_error)?;
    let toc = mimir_tsdb::index::IndexToc::parse(&toc_bytes)
        .map_err(|e| IndexHeaderError::InvalidData(format!("parse index TOC: {e}")))?;
    Ok(TOCCompat {
        index_version,
        symbols: toc.symbols,
        postings_list_end: toc.label_indices_table,
        postings_offset_table: toc.postings_table,
    })
}

/// Go: buildInMemorySparseHeaderFromIndexHeader.
pub fn build_in_memory_sparse_header_from_index_header(
    symbols_toc: &TOCCompat,
    symbols_factory: &dyn DecbufFactory,
    postings_toc: &TOCCompat,
    postings_factory: &dyn DecbufFactory,
    sparse_sample_factor: usize,
    do_checksum: bool,
) -> Result<(SparseSymbols, HashMap<String, SparseTableOffsetsForLabel>)> {
    let sparse_symbols = sparse_values_from_symbols_table(
        symbols_factory,
        symbols_toc.symbols as usize,
        do_checksum,
    )
    .map_err(index_error)?;
    let sparse_postings = sparse_values_from_postings_offsets_table(
        postings_factory,
        postings_toc.postings_offset_table as usize,
        postings_toc.postings_list_end,
        sparse_sample_factor,
        do_checksum,
    )
    .map_err(index_error)?;
    Ok((sparse_symbols, sparse_postings))
}

/// Go: LoadSparseIndexHeaderFromDisk.
pub fn load_sparse_index_header_from_disk(
    block_id: ulid::Ulid,
    dir: impl AsRef<Path>,
    sparse_sample_factor: usize,
) -> Result<(SparseSymbols, HashMap<String, SparseTableOffsetsForLabel>)> {
    let path = dir
        .as_ref()
        .join(block_id.to_string())
        .join(SPARSE_INDEX_HEADER_FILENAME);
    let bytes = fs::read(path).map_err(|e| IndexHeaderError::Io(e.to_string()))?;
    load_sparse_header(&bytes, sparse_sample_factor)
}

/// Go: DownloadAndLoadSparseHeader.
pub async fn download_and_load_sparse_header(
    bkt: Arc<dyn BucketRead>,
    block_id: ulid::Ulid,
    dir: impl AsRef<Path>,
    sparse_sample_factor: usize,
) -> Result<(SparseSymbols, HashMap<String, SparseTableOffsetsForLabel>)> {
    let local_block_dir = dir.as_ref().join(block_id.to_string());
    let local_sparse_path = local_block_dir.join(SPARSE_INDEX_HEADER_FILENAME);
    let gzip_bytes = match fs::read(&local_sparse_path) {
        Ok(bytes) => bytes,
        Err(_) => {
            let object_path = format!("{block_id}/{SPARSE_INDEX_HEADER_FILENAME}");
            let bytes = bkt
                .with_expected_not_found()
                .get(&object_path)
                .await
                .map_err(bucket_error)?;
            let _ = write_bytes_atomically(&local_sparse_path, &bytes);
            bytes.to_vec()
        }
    };
    load_sparse_header(&gzip_bytes, sparse_sample_factor)
}

/// Go: loadSparseHeader.
pub fn load_sparse_header(
    gzip_bytes: &[u8],
    sparse_sample_factor: usize,
) -> Result<(SparseSymbols, HashMap<String, SparseTableOffsetsForLabel>)> {
    let bytes = unzip_sparse_header(gzip_bytes)?;
    let proto = indexheaderpb::Sparse::unmarshal(&bytes).map_err(|e| {
        IndexHeaderError::InvalidData(format!(
            "failed to unmarshall zipped sparse index-header to proto: {e}"
        ))
    })?;
    let symbols_proto = proto.symbols.ok_or_else(|| {
        IndexHeaderError::InvalidData("sparse index-header has no symbols".into())
    })?;
    let sparse_symbols = sparse_symbols_from_proto(&symbols_proto).map_err(index_error)?;
    let postings_proto = proto.postings_offset_table.ok_or_else(|| {
        IndexHeaderError::InvalidData("sparse index-header has no postings offset table".into())
    })?;
    let sparse_postings =
        sparse_postings_offsets_table_from_proto(&postings_proto, sparse_sample_factor)
            .map_err(index_error)?;
    Ok((sparse_symbols, sparse_postings))
}

/// Go: unzipSparseHeader.
pub fn unzip_sparse_header(gzip_bytes: &[u8]) -> Result<Vec<u8>> {
    let mut decoder = MultiGzDecoder::new(gzip_bytes);
    let mut out = Vec::new();
    decoder
        .read_to_end(&mut out)
        .map_err(|e| IndexHeaderError::Io(format!("failed to unzip sparse index-header: {e}")))?;
    Ok(out)
}

/// Go: gzipSparseHeaderProto.
pub fn gzip_sparse_header_proto(proto: &indexheaderpb::Sparse) -> Result<Vec<u8>> {
    let bytes = proto.marshal().map_err(index_error)?;
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(&bytes)
        .map_err(|e| IndexHeaderError::Io(format!("failed to gzip sparse index-header: {e}")))?;
    encoder.finish().map_err(|e| {
        IndexHeaderError::Io(format!(
            "failed to close sparse index-header gzip writer: {e}"
        ))
    })
}

/// Go: writeSparseHeaderProtoToDisk.
pub fn write_sparse_header_proto_to_disk(
    path: impl AsRef<Path>,
    proto: &indexheaderpb::Sparse,
) -> Result<()> {
    let gzipped = gzip_sparse_header_proto(proto)?;
    write_bytes_atomically(path.as_ref(), &gzipped)
}

fn write_bytes_atomically(path: &Path, bytes: &[u8]) -> Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| IndexHeaderError::InvalidData("path has no parent".into()))?;
    fs::create_dir_all(parent).map_err(|e| IndexHeaderError::Io(e.to_string()))?;
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, bytes).map_err(|e| IndexHeaderError::Io(e.to_string()))?;
    fs::rename(&tmp, path).map_err(|e| IndexHeaderError::Io(e.to_string()))?;
    Ok(())
}

async fn build_required_index_header(
    bkt: Arc<dyn BucketRead>,
    block_id: ulid::Ulid,
    local_block_dir: &Path,
    required_version: i32,
    headers: &[super::header::OnDiskIndexHeader],
    metrics: &Arc<StreamBinaryReaderMetrics>,
) -> Result<()> {
    if required_version == BINARY_FORMAT_V2 {
        if let Some((v1_path, v1_toc)) = usable_v1_header(headers, metrics) {
            if build_v2_from_v1(v1_path, local_block_dir, &v1_toc).is_ok() {
                return Ok(());
            }
        }
    }
    write_binary_from_bucket(bkt, block_id, local_block_dir, required_version)
        .await
        .map(|_| ())
}

fn usable_v1_header(
    headers: &[super::header::OnDiskIndexHeader],
    metrics: &Arc<StreamBinaryReaderMetrics>,
) -> Option<(PathBuf, TOCCompat)> {
    for header in headers {
        if header.version != BINARY_FORMAT_V1 {
            continue;
        }
        let factory = FilePoolDecbufFactory::new(&header.path, 1, Arc::clone(&metrics.file_pool));
        let (toc, version) = match toc_from_index_header(&factory) {
            Ok(v) => v,
            Err(_) => {
                let _ = factory.close();
                return None;
            }
        };
        let close_result = factory.close();
        if close_result.is_err() || version != BINARY_FORMAT_V1 {
            return None;
        }
        return Some((header.path.clone(), toc));
    }
    None
}

async fn write_binary_from_bucket(
    bkt: Arc<dyn BucketRead>,
    block_id: ulid::Ulid,
    block_dir: &Path,
    version: i32,
) -> Result<PathBuf> {
    let object = format!("{block_id}/{INDEX_FILENAME}");
    let attrs = bkt.attributes(&object).await.map_err(bucket_error)?;
    let header = bkt.get_range(&object, 0, 5).await.map_err(bucket_error)?;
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
        .checked_sub(INDEX_TOC_LEN as u64)
        .ok_or_else(|| IndexHeaderError::InvalidData("index too small".into()))?;
    let toc_bytes = bkt
        .get_range(&object, toc_offset, INDEX_TOC_LEN as u64)
        .await
        .map_err(bucket_error)?;
    let toc = mimir_tsdb::index::IndexToc::parse(&toc_bytes)
        .map_err(|e| IndexHeaderError::InvalidData(format!("parse index TOC: {e}")))?;
    let symbols = bkt
        .get_range(&object, toc.symbols, toc.series.saturating_sub(toc.symbols))
        .await
        .map_err(bucket_error)?;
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
            .map_err(bucket_error)?,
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

fn bucket_error(err: crate::bucket::BucketError) -> IndexHeaderError {
    IndexHeaderError::Io(err.to_string())
}

fn encoding_error(context: &str, err: &EncodingError) -> IndexHeaderError {
    IndexHeaderError::InvalidData(format!("{context}: {err}"))
}

fn index_error_from_encoding(err: &EncodingError) -> IndexHeaderError {
    IndexHeaderError::InvalidData(err.to_string())
}

fn index_error(err: super::index::IndexError) -> IndexHeaderError {
    match err {
        super::index::IndexError::ContextCanceled => IndexHeaderError::Canceled,
        super::index::IndexError::SymbolNotFound(_) => IndexHeaderError::SymbolNotFound,
        super::index::IndexError::UnknownIndexVersion(v) => {
            IndexHeaderError::UnsupportedIndexVersion(v)
        }
        other => IndexHeaderError::InvalidData(other.to_string()),
    }
}

fn err_to_version(err: &IndexHeaderError) -> i32 {
    match err {
        IndexHeaderError::UnsupportedIndexHeaderVersion(v) => *v,
        _ => 0,
    }
}

/// Go: NewStreamBinaryReader.
pub async fn new_stream_binary_reader(
    block_id: ulid::Ulid,
    bkt: Arc<dyn BucketRead>,
    dir: impl AsRef<Path>,
    cfg: super::header::Config,
    sparse_sample_factor: usize,
    metrics: Arc<StreamBinaryReaderMetrics>,
) -> Result<StreamBinaryReader> {
    StreamBinaryReader::new(block_id, bkt, dir, cfg, sparse_sample_factor, metrics).await
}

/// Context-aware constructor.
pub async fn new_stream_binary_reader_with_context(
    block_id: ulid::Ulid,
    bkt: Arc<dyn BucketRead>,
    dir: impl AsRef<Path>,
    cfg: super::header::Config,
    sparse_sample_factor: usize,
    metrics: Arc<StreamBinaryReaderMetrics>,
    is_cancelled: Option<Arc<dyn Fn() -> bool + Send + Sync>>,
) -> Result<StreamBinaryReader> {
    if is_cancelled.as_ref().is_some_and(|f| f()) {
        return Err(IndexHeaderError::Canceled);
    }
    StreamBinaryReader::new(block_id, bkt, dir, cfg, sparse_sample_factor, metrics).await
}
