//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/index/symbols.go.
//!
//! Symbols table and sequential symbol reader for TSDB index format v2.

use std::fmt;
use std::sync::Arc;

use super::encoding::{Decbuf, DecbufFactory};
use super::sparse_symbols::{num_sampled_symbols, SparseSymbols};
use super::{IndexError, INDEX_FORMAT_V2};

pub use super::sparse_symbols::SYMBOL_FACTOR;

/// Go: ErrSymbolNotFound.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ErrSymbolNotFound;

impl fmt::Display for ErrSymbolNotFound {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("symbol not found")
    }
}

impl std::error::Error for ErrSymbolNotFound {}

/// Go: errReverseSymbolsReader.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ErrReverseSymbolsReader;

impl fmt::Display for ErrReverseSymbolsReader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("trying to read symbol at earlier position")
    }
}

impl std::error::Error for ErrReverseSymbolsReader {}

fn symbol_not_found(detail: impl Into<String>) -> IndexError {
    IndexError::SymbolNotFound(detail.into())
}

fn reverse_symbols_reader(at: u32, requested: u32) -> IndexError {
    IndexError::ReverseSymbolsReader { at, requested }
}

// Go wraps the per-symbol error with %w so errors.Is(err, ErrSymbolNotFound)
// keeps working. Preserve that cause through the SymbolNotFound variant.
fn cannot_lookup(sym: &str, err: IndexError) -> IndexError {
    match err {
        IndexError::SymbolNotFound(inner) => {
            IndexError::SymbolNotFound(format!("cannot lookup {sym:?}: symbol not found: {inner}"))
        }
        other => IndexError::Other(format!("cannot lookup {sym:?}: {other}")),
    }
}

/// Sampled in-memory symbols table.
///
/// The table itself stays in the index-header file/object; only every
/// SYMBOL_FACTOR-th symbol offset is retained in sparse_symbols.
#[derive(Clone)]
pub struct SymbolsTable {
    table_offset: usize,
    decbuf_factory: Arc<dyn DecbufFactory>,
    sparse_symbols: SparseSymbols,
}

impl fmt::Debug for SymbolsTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SymbolsTable")
            .field("table_offset", &self.table_offset)
            .field("sparse_symbols", &self.sparse_symbols)
            .finish_non_exhaustive()
    }
}

/// Go: NewSymbolsTableReader.
pub fn new_symbols_table_reader(
    index_version: i32,
    decbuf_factory: Arc<dyn DecbufFactory>,
    table_offset: usize,
    sparse_symbols: SparseSymbols,
) -> Result<SymbolsTable, IndexError> {
    if index_version != INDEX_FORMAT_V2 {
        return Err(IndexError::UnknownIndexVersion(index_version));
    }
    Ok(SymbolsTable {
        table_offset,
        decbuf_factory,
        sparse_symbols,
    })
}

impl SymbolsTable {
    /// Returns the sampled in-memory representation used by this table.
    pub fn sparse_symbols(&self) -> &SparseSymbols {
        &self.sparse_symbols
    }

    /// Total number of symbols in the table.
    pub fn count(&self) -> usize {
        self.sparse_symbols.count()
    }

    /// Number of symbol offsets retained in memory.
    pub fn num_offsets(&self) -> usize {
        self.sparse_symbols.num_offsets()
    }

    fn sampled_offset(&self, i: usize) -> Result<usize, IndexError> {
        if i >= self.sparse_symbols.num_offsets() {
            return Err(IndexError::InvalidSize);
        }
        Ok(self.sparse_symbols.table_offset(i))
    }

    /// Go: SymbolsTable.Lookup.
    pub fn lookup(&self, o: u32) -> Result<String, IndexError> {
        let mut d = self
            .decbuf_factory
            .new_decbuf_at_unchecked(self.table_offset);
        let result = self.lookup_with(&mut d, o);
        let close_result = d.close();
        match (result, close_result) {
            (Err(err), _) => Err(err),
            (Ok(_), Err(err)) => Err(IndexError::from(err)),
            (Ok(sym), Ok(())) => Ok(sym),
        }
    }

    fn lookup_with(&self, d: &mut Decbuf, o: u32) -> Result<String, IndexError> {
        if let Some(err) = d.err() {
            return Err(err.into());
        }
        if o as usize >= self.sparse_symbols.count() {
            return Err(symbol_not_found(format!("symbol offset {o}")));
        }
        d.reset_at(self.sampled_offset((o / SYMBOL_FACTOR) as usize)?);
        let mut sym = String::new();
        d.skip_and_append_uvarint_str(o % SYMBOL_FACTOR, &mut sym);
        if let Some(err) = d.err() {
            return Err(err.into());
        }
        Ok(sym)
    }

    /// Go: SymbolsTable.ReverseLookup.
    pub fn reverse_lookup(&self, sym: &str) -> Result<u32, IndexError> {
        if self.sparse_symbols.num_offsets() == 0 {
            return Err(IndexError::NoSymbolsForReverse(sym.to_string()));
        }
        let mut d = self
            .decbuf_factory
            .new_decbuf_at_unchecked(self.table_offset);
        let result = self.reverse_lookup_with(sym, &mut d);
        let close_result = d.close();
        match (result, close_result) {
            (Err(err), _) => Err(err),
            (Ok(_), Err(err)) => Err(IndexError::from(err)),
            (Ok(offset), Ok(())) => Ok(offset),
        }
    }

    /// Go: SymbolsTable.ForEachSymbol.
    pub fn for_each_symbol<S, F>(&self, syms: &[S], mut f: F) -> Result<(), IndexError>
    where
        S: AsRef<str>,
        F: FnMut(&str, u32) -> Result<(), IndexError>,
    {
        if self.sparse_symbols.num_offsets() == 0 {
            return Err(IndexError::NoSymbols);
        }
        let mut d = self
            .decbuf_factory
            .new_decbuf_at_unchecked(self.table_offset);
        let result = self.for_each_symbol_with(syms, &mut f, &mut d);
        let close_result = d.close();
        match (result, close_result) {
            (Err(err), _) => Err(err),
            (Ok(()), Err(err)) => Err(IndexError::from(err)),
            (Ok(()), Ok(())) => Ok(()),
        }
    }

    fn for_each_symbol_with<S, F>(
        &self,
        syms: &[S],
        f: &mut F,
        d: &mut Decbuf,
    ) -> Result<(), IndexError>
    where
        S: AsRef<str>,
        F: FnMut(&str, u32) -> Result<(), IndexError>,
    {
        if let Some(err) = d.err() {
            return Err(err.into());
        }
        for sym in syms {
            let sym = sym.as_ref();
            let offset = self
                .reverse_lookup_with(sym, d)
                .map_err(|err| cannot_lookup(sym, err))?;
            f(sym, offset)?;
        }
        Ok(())
    }

    fn reverse_lookup_with(&self, sym: &str, d: &mut Decbuf) -> Result<u32, IndexError> {
        if let Some(err) = d.err() {
            return Err(err.into());
        }

        // Find the first sampled symbol greater than the requested symbol,
        // then step back one sampled group.
        let num_offsets = self.sparse_symbols.num_offsets();
        let mut lo = 0usize;
        let mut hi = num_offsets;
        let sym_bytes = sym.as_bytes();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            d.reset_at(self.sampled_offset(mid)?);
            if d.unsafe_uvarint_bytes().unwrap_or_default() > sym_bytes {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        let mut i = lo;
        i = i.saturating_sub(1);

        d.reset_at(self.sampled_offset(i)?);
        let mut res = i * SYMBOL_FACTOR as usize;
        let mut last_symbol: Vec<u8> = Vec::new();
        let count = self.sparse_symbols.count();
        while d.err().is_none() && res <= count {
            last_symbol = d.unsafe_uvarint_bytes().unwrap_or_default().to_vec();
            if last_symbol.as_slice() >= sym_bytes {
                break;
            }
            res += 1;
        }
        if let Some(err) = d.err() {
            if err.is_invalid_size() {
                return Err(symbol_not_found(format!("{sym:?}")));
            }
            return Err(err.into());
        }
        if last_symbol.as_slice() != sym_bytes {
            return Err(symbol_not_found(format!("{sym:?}")));
        }
        Ok(res as u32)
    }

    /// Go: SymbolsTable.Reader.
    pub fn reader(&self) -> SymbolsTableReaderV2 {
        let mut d = self
            .decbuf_factory
            .new_decbuf_at_unchecked(self.table_offset);
        let start = if self.sparse_symbols.num_offsets() == 0 {
            0
        } else {
            self.sparse_symbols.table_offset(0)
        };
        d.reset_at(start);
        SymbolsTableReaderV2 {
            d,
            at_symbol: 0,
            sparse_symbols: self.sparse_symbols.clone(),
        }
    }
}

/// Go: SymbolsReader.
pub trait SymbolsReader {
    fn read(&mut self, o: u32) -> Result<String, IndexError>;
    fn close(&mut self) -> Result<(), IndexError>;
}

/// Sequential reader over the symbols table.
///
/// Read must be called with non-decreasing symbol IDs; going backwards is
/// reported with ErrReverseSymbolsReader.
#[derive(Debug)]
pub struct SymbolsTableReaderV2 {
    d: Decbuf,
    at_symbol: u32,
    sparse_symbols: SparseSymbols,
}

impl SymbolsTableReaderV2 {
    pub fn new(decbuf: Decbuf, at_symbol: u32, sparse_symbols: SparseSymbols) -> Self {
        Self {
            d: decbuf,
            at_symbol,
            sparse_symbols,
        }
    }

    pub fn at_symbol(&self) -> u32 {
        self.at_symbol
    }

    pub fn sparse_symbols(&self) -> &SparseSymbols {
        &self.sparse_symbols
    }

    /// Appends symbol `o` directly into `out`, preserving exact `SymbolsTableReaderV2::read`
    /// ordering, reset, and error semantics.
    #[inline]
    pub fn read_into(&mut self, o: u32, out: &mut String) -> Result<(), IndexError> {
        if let Some(err) = self.d.err() {
            return Err(err.into());
        }
        if o < self.at_symbol {
            return Err(reverse_symbols_reader(self.at_symbol, o));
        }
        if o as usize >= self.sparse_symbols.count() {
            return Err(symbol_not_found(o.to_string()));
        }

        let target_offset_idx = o / SYMBOL_FACTOR;
        let current_offset_idx = self.at_symbol / SYMBOL_FACTOR;
        if target_offset_idx > current_offset_idx {
            let idx = target_offset_idx as usize;
            if idx >= self.sparse_symbols.num_offsets() {
                return Err(IndexError::InvalidSize);
            }
            self.d.reset_at(self.sparse_symbols.table_offset(idx));
            self.at_symbol = target_offset_idx * SYMBOL_FACTOR;
        }
        let skip = o - self.at_symbol;
        self.d.skip_and_append_uvarint_str(skip, out);
        self.at_symbol = o + 1;
        if let Some(err) = self.d.err() {
            return Err(err.into());
        }
        Ok(())
    }

    /// Reads a monotonically increasing batch of symbol offsets into a single packed `String`
    /// buffer (`out_data`) and boundary index slice (`out_bounds` of length `offsets.len() + 1`).
    pub fn read_batch_into(
        &mut self,
        offsets: &[u32],
        cached: Option<&std::collections::HashMap<u32, String>>,
        out_data: &mut String,
        out_bounds: &mut Vec<usize>,
    ) -> Result<(), IndexError> {
        match cached {
            Some(map) => {
                let mut cache = HashMapBatchCache(map);
                self.read_batch_into_with_cache(offsets, &mut cache, out_data, out_bounds)
            }
            None => {
                let mut cache = NoBatchCache;
                self.read_batch_into_with_cache(offsets, &mut cache, out_data, out_bounds)
            }
        }
    }

    /// Reads a monotonically increasing batch of symbol offsets using a pre-sorted
    /// `(offset, symbol)` cache slice via a monotonic cursor (zero SipHash probes).
    pub fn read_batch_into_sorted_cache(
        &mut self,
        offsets: &[u32],
        sorted_cached: &[(u32, String)],
        out_data: &mut String,
        out_bounds: &mut Vec<usize>,
    ) -> Result<(), IndexError> {
        let mut cache = SortedSliceBatchCache {
            sorted: sorted_cached,
            idx: 0,
            prev: 0,
        };
        self.read_batch_into_with_cache(offsets, &mut cache, out_data, out_bounds)
    }

    fn read_batch_into_with_cache<C: SymbolBatchCache>(
        &mut self,
        offsets: &[u32],
        cache: &mut C,
        out_data: &mut String,
        out_bounds: &mut Vec<usize>,
    ) -> Result<(), IndexError> {
        use crate::indexheader::encoding::decode_uvarint;

        out_data.clear();
        out_bounds.clear();
        out_bounds.reserve(offsets.len() + 1);
        out_bounds.push(0);

        let total_count = self.sparse_symbols.count();
        let num_sampled = self.sparse_symbols.num_offsets();
        let mut idx = 0usize;
        while idx < offsets.len() {
            if let Some(sym) = cache.lookup(offsets[idx]) {
                out_data.push_str(sym);
                out_bounds.push(out_data.len());
                idx += 1;
                continue;
            }
            if self.d.err().is_none() {
                if let Some(r) = self.d.reader_mut() {
                    let base_off = r.offset();
                    let buf = r.buffered_slice();
                    if !buf.is_empty() {
                        let mut pos = 0usize;
                        let mut at_sym = self.at_symbol;
                        loop {
                            let o = offsets[idx];
                            if o < at_sym || (o as usize) >= total_count {
                                break;
                            }
                            let target_grp = o / SYMBOL_FACTOR;
                            let current_grp = at_sym / SYMBOL_FACTOR;
                            let mut next_pos = pos;
                            let mut next_at = at_sym;
                            if target_grp > current_grp {
                                let g = target_grp as usize;
                                if g >= num_sampled {
                                    break;
                                }
                                let target_off = self.sparse_symbols.table_offset(g);
                                let Some(rel) = target_off.checked_sub(base_off) else {
                                    break;
                                };
                                if rel >= buf.len() {
                                    break;
                                }
                                next_pos = rel;
                                next_at = target_grp * SYMBOL_FACTOR;
                            }
                            let mut skip = o - next_at;
                            let mut ok = true;
                            while skip > 0 {
                                if next_pos >= buf.len() {
                                    ok = false;
                                    break;
                                }
                                let b0 = buf[next_pos];
                                let (l, n) = if b0 < 0x80 {
                                    (b0 as usize, 1usize)
                                } else {
                                    let (x, n) = decode_uvarint(&buf[next_pos..]);
                                    if n > 0 && x <= usize::MAX as u64 {
                                        (x as usize, n as usize)
                                    } else {
                                        ok = false;
                                        break;
                                    }
                                };
                                let Some(after) =
                                    next_pos.checked_add(n).and_then(|v| v.checked_add(l))
                                else {
                                    ok = false;
                                    break;
                                };
                                if after > buf.len() {
                                    ok = false;
                                    break;
                                }
                                next_pos = after;
                                skip -= 1;
                            }
                            if !ok || next_pos >= buf.len() {
                                break;
                            }
                            let b0 = buf[next_pos];
                            let (l, n) = if b0 < 0x80 {
                                (b0 as usize, 1usize)
                            } else {
                                let (x, n) = decode_uvarint(&buf[next_pos..]);
                                if n > 0 && x <= usize::MAX as u64 {
                                    (x as usize, n as usize)
                                } else {
                                    break;
                                }
                            };
                            let Some(end) = next_pos.checked_add(n).and_then(|v| v.checked_add(l))
                            else {
                                break;
                            };
                            if end > buf.len() {
                                break;
                            }
                            let bytes = &buf[next_pos + n..end];
                            match mimir_tsdb::encoding::from_utf8_simd(bytes) {
                                Ok(s) => out_data.push_str(s),
                                Err(_) => out_data.push_str(&String::from_utf8_lossy(bytes)),
                            }
                            out_bounds.push(out_data.len());
                            pos = end;
                            at_sym = o + 1;
                            idx += 1;
                            while idx < offsets.len() {
                                if let Some(sym) = cache.lookup(offsets[idx]) {
                                    out_data.push_str(sym);
                                    out_bounds.push(out_data.len());
                                    idx += 1;
                                } else {
                                    break;
                                }
                            }
                            if idx >= offsets.len() {
                                break;
                            }
                        }
                        if pos > 0 {
                            r.consume_buffered(pos);
                            self.at_symbol = at_sym;
                        }
                        if idx >= offsets.len() {
                            break;
                        }
                    }
                }
            }
            self.read_into(offsets[idx], out_data)?;
            out_bounds.push(out_data.len());
            idx += 1;
        }
        Ok(())
    }
}

trait SymbolBatchCache {
    fn lookup(&mut self, offset: u32) -> Option<&str>;
}

struct NoBatchCache;

impl SymbolBatchCache for NoBatchCache {
    #[inline(always)]
    fn lookup(&mut self, _offset: u32) -> Option<&str> {
        None
    }
}

struct HashMapBatchCache<'a>(&'a std::collections::HashMap<u32, String>);

impl SymbolBatchCache for HashMapBatchCache<'_> {
    #[inline(always)]
    fn lookup(&mut self, offset: u32) -> Option<&str> {
        self.0.get(&offset).map(String::as_str)
    }
}

struct SortedSliceBatchCache<'a> {
    sorted: &'a [(u32, String)],
    idx: usize,
    prev: u32,
}

impl SymbolBatchCache for SortedSliceBatchCache<'_> {
    #[inline(always)]
    fn lookup(&mut self, offset: u32) -> Option<&str> {
        if offset < self.prev {
            self.idx = 0;
        }
        self.prev = offset;
        while self.idx < self.sorted.len() && self.sorted[self.idx].0 < offset {
            self.idx += 1;
        }
        if self.idx < self.sorted.len() && self.sorted[self.idx].0 == offset {
            Some(self.sorted[self.idx].1.as_str())
        } else {
            None
        }
    }
}

impl SymbolsReader for SymbolsTableReaderV2 {
    /// Go: SymbolsTableReaderV2.Read.
    fn read(&mut self, o: u32) -> Result<String, IndexError> {
        let mut sym = String::new();
        self.read_into(o, &mut sym)?;
        Ok(sym)
    }

    fn close(&mut self) -> Result<(), IndexError> {
        self.d.close().map_err(IndexError::from)
    }
}

/// Convenience helper mirroring the sampled-symbol count used when
/// constructing sparse symbol state.
pub fn sampled_symbols_count(total_symbols: usize) -> usize {
    num_sampled_symbols(total_symbols)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::indexheader::index::sparse_symbols::sparse_values_from_symbols_table;
    use crate::indexheader::index::InMemoryDecbufFactory;

    const TEST_SYMBOLS: usize = 100;

    fn uvarint(mut v: usize, out: &mut Vec<u8>) {
        while v >= 0x80 {
            out.push((v as u8) | 0x80);
            v >>= 7;
        }
        out.push(v as u8);
    }

    fn uvarint_str(s: &str, out: &mut Vec<u8>) {
        uvarint(s.len(), out);
        out.extend_from_slice(s.as_bytes());
    }

    /// Builds the same layout as upstream TestSymbolsV2.
    fn test_symbols_table() -> (Vec<u8>, usize, Vec<String>) {
        let mut buf = Vec::new();
        uvarint_str("something", &mut buf); // Prefix to simulate a larger buffer.
        let symbols_start = buf.len();
        buf.extend_from_slice(&204u32.to_be_bytes()); // Length of symbols table.
        buf.extend_from_slice(&(TEST_SYMBOLS as u32).to_be_bytes());
        let mut symbols = Vec::with_capacity(TEST_SYMBOLS);
        for i in 0..TEST_SYMBOLS {
            let sym = char::from_u32(i as u32).unwrap().to_string();
            uvarint_str(&sym, &mut buf);
            symbols.push(sym);
        }
        let checksum = crc32c::crc32c(&buf[symbols_start + 4..]);
        buf.extend_from_slice(&checksum.to_be_bytes());
        (buf, symbols_start, symbols)
    }

    fn table() -> (SymbolsTable, Vec<String>) {
        let (bytes, symbols_start, symbols) = test_symbols_table();
        let factory = InMemoryDecbufFactory::new(bytes);
        let sparse = sparse_values_from_symbols_table(&factory, symbols_start, true).unwrap();
        assert_eq!(sparse.num_offsets(), 4);
        assert_eq!(sparse.count(), TEST_SYMBOLS);
        let table =
            new_symbols_table_reader(INDEX_FORMAT_V2, Arc::new(factory), symbols_start, sparse)
                .unwrap();
        (table, symbols)
    }

    // Upstream: pkg/storage/indexheader/index/symbols_test.go::TestSymbolsV2
    #[test]
    fn test_symbols_v2_lookup() {
        let (s, symbols) = table();
        for (i, expected) in symbols.iter().enumerate() {
            assert_eq!(s.lookup(i as u32).unwrap(), *expected);
        }
        let err = s.lookup(TEST_SYMBOLS as u32).unwrap_err();
        assert!(err.is_symbol_not_found(), "{err:?}");
        assert_eq!(err.to_string(), "symbol not found: symbol offset 100");
    }

    // Upstream: pkg/storage/indexheader/index/symbols_test.go::TestSymbolsV2
    #[test]
    fn test_symbols_v2_reverse_lookup() {
        let (s, symbols) = table();
        for (i, sym) in symbols.iter().enumerate().rev() {
            assert_eq!(s.reverse_lookup(sym).unwrap(), i as u32);
        }
        let err = s.reverse_lookup("d").unwrap_err();
        assert!(err.is_symbol_not_found(), "{err:?}");
        assert_eq!(err.to_string(), "symbol not found: \"d\"");
    }

    // Upstream: pkg/storage/indexheader/index/symbols_test.go::TestSymbolsV2
    #[test]
    fn test_symbols_v2_for_each_symbol() {
        let (s, symbols) = table();
        let mut requested = Vec::new();
        let mut actual = std::collections::BTreeMap::new();
        for sym in symbols.iter().rev() {
            requested.push(sym.clone());
        }
        s.for_each_symbol(&requested, |sym, offset| {
            actual.insert(offset, sym.to_string());
            Ok(())
        })
        .unwrap();
        let expected: std::collections::BTreeMap<u32, String> = symbols
            .iter()
            .enumerate()
            .map(|(i, sym)| (i as u32, sym.clone()))
            .collect();
        assert_eq!(actual, expected);
    }

    // Upstream: pkg/storage/indexheader/index/symbols_test.go::TestSymbolsV2
    #[test]
    fn test_symbols_v2_read_iterate_all_symbols() {
        let (s, symbols) = table();
        let mut r = s.reader();
        for (i, expected) in symbols.iter().enumerate() {
            assert_eq!(r.read(i as u32).unwrap(), *expected);
        }
        assert!(r.close().is_ok());
    }

    // Upstream: pkg/storage/indexheader/index/symbols_test.go::TestSymbolsV2
    #[test]
    fn test_symbols_v2_read_two_distant_symbols() {
        let (s, _) = table();
        let mut r = s.reader();
        assert_eq!(r.read(7).unwrap(), "");
        assert_eq!(r.read(97).unwrap(), "a");
        assert!(r.close().is_ok());
    }

    // Upstream: pkg/storage/indexheader/index/symbols_test.go::TestSymbolsV2
    #[test]
    fn test_symbols_v2_read_two_symbols_reverse_order() {
        let (s, _) = table();
        let mut r = s.reader();
        assert!(r.read(20).is_ok());
        let err = r.read(10).unwrap_err();
        assert!(err.is_reverse_symbols_reader(), "{err:?}");
        assert_eq!(
            err.to_string(),
            "trying to read symbol at earlier position: at 21 requesting 10"
        );
        assert!(r.close().is_ok());
    }

    #[test]
    fn test_new_symbols_table_reader_rejects_unknown_version() {
        let (bytes, symbols_start, _) = test_symbols_table();
        let factory = InMemoryDecbufFactory::new(bytes);
        let sparse = sparse_values_from_symbols_table(&factory, symbols_start, true).unwrap();
        let err =
            new_symbols_table_reader(1, Arc::new(factory), symbols_start, sparse).unwrap_err();
        assert_eq!(err, IndexError::UnknownIndexVersion(1));
    }

    #[test]
    fn test_reverse_lookup_no_symbols() {
        let table = new_symbols_table_reader(
            INDEX_FORMAT_V2,
            Arc::new(InMemoryDecbufFactory::new(Vec::<u8>::new())),
            0,
            SparseSymbols::default(),
        )
        .unwrap();
        let err = table.reverse_lookup("x").unwrap_err();
        assert_eq!(err, IndexError::NoSymbolsForReverse("x".to_string()));
        assert_eq!(err.to_string(), "unknown symbol \"x\" - no symbols");
        assert_eq!(
            table.for_each_symbol(&["x".to_string()], |_, _| Ok(())),
            Err(IndexError::NoSymbols)
        );
    }

    #[test]
    fn bench_symbols_table_reader_v2_file_scan() {
        use crate::indexheader::encoding::FilePoolDecbufFactory;
        use std::time::Instant;

        let num_symbols = 8_192usize;
        let mut buf = Vec::with_capacity(num_symbols * 24);
        let symbols_start = 0usize;
        buf.extend_from_slice(&0u32.to_be_bytes());
        buf.extend_from_slice(&(num_symbols as u32).to_be_bytes());
        let mut expected = Vec::with_capacity(num_symbols);
        for i in 0..num_symbols {
            let sym = format!("label_value_segment_{i:05}_prod_cluster");
            uvarint_str(&sym, &mut buf);
            expected.push(sym);
        }
        let body_len = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&body_len.to_be_bytes());
        let checksum = crc32c::crc32c(&buf[4..]);
        buf.extend_from_slice(&checksum.to_be_bytes());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("symbols.bin");
        std::fs::write(&path, &buf).unwrap();
        let factory = Arc::new(FilePoolDecbufFactory::from_path(&path, 4));
        let sparse =
            sparse_values_from_symbols_table(factory.as_ref(), symbols_start, true).unwrap();
        let table =
            new_symbols_table_reader(INDEX_FORMAT_V2, factory.clone(), symbols_start, sparse)
                .unwrap();

        let offsets: Vec<u32> = (0..num_symbols as u32).step_by(3).collect();
        let rounds: usize = std::env::var("PERF_W2_BENCH_ROUNDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .filter(|&n| n > 0)
            .unwrap_or(1);

        // Unconditional correctness verification in all build profiles (debug and release).
        {
            let mut r_scalar = table.reader();
            for &o in &offsets {
                assert_eq!(r_scalar.read(o).unwrap(), expected[o as usize]);
            }
            r_scalar.close().unwrap();

            let mut verify_data = String::new();
            let mut verify_bounds = Vec::new();
            let mut r_batch = table.reader();
            r_batch
                .read_batch_into(&offsets, None, &mut verify_data, &mut verify_bounds)
                .unwrap();
            assert_eq!(verify_bounds.len(), offsets.len() + 1);
            for (idx, &o) in offsets.iter().enumerate() {
                assert_eq!(
                    &verify_data[verify_bounds[idx]..verify_bounds[idx + 1]],
                    expected[o as usize]
                );
            }
            r_batch.close().unwrap();
        }

        let t0 = Instant::now();
        let mut total_bytes = 0usize;
        for _ in 0..rounds {
            let mut r = table.reader();
            for &o in &offsets {
                let sym = r.read(o).unwrap();
                total_bytes += sym.len();
            }
            r.close().unwrap();
        }
        let elapsed = t0.elapsed();
        assert!(total_bytes > 0);
        let mut batch_data = String::new();
        let mut batch_bounds = Vec::new();
        let t1 = Instant::now();
        let mut batch_bytes = 0usize;
        for _ in 0..rounds {
            let mut r = table.reader();
            r.read_batch_into(&offsets, None, &mut batch_data, &mut batch_bounds)
                .unwrap();
            assert_eq!(batch_bounds.len(), offsets.len() + 1);
            batch_bytes += batch_data.len();
            r.close().unwrap();
        }
        let batch_elapsed = t1.elapsed();
        assert_eq!(batch_bytes, total_bytes);
        for (idx, &o) in offsets.iter().enumerate() {
            assert_eq!(
                &batch_data[batch_bounds[idx]..batch_bounds[idx + 1]],
                expected[o as usize]
            );
        }
        eprintln!(
            "[BENCH symbols_v2_read] read={:.2}ms ({:.1} ns/sym) batch={:.2}ms ({:.1} ns/sym) rounds={rounds} syms={}",
            elapsed.as_secs_f64() * 1000.0,
            elapsed.as_nanos() as f64 / (rounds * offsets.len()) as f64,
            batch_elapsed.as_secs_f64() * 1000.0,
            batch_elapsed.as_nanos() as f64 / (rounds * offsets.len()) as f64,
            offsets.len(),
        );
        factory.close().unwrap();
    }

    #[test]
    fn test_symbols_v2_read_batch_cached_continuation_and_edge_cases() {
        use crate::indexheader::encoding::FilePoolDecbufFactory;
        use std::collections::HashMap;

        fn push_uvarint(mut v: u64, out: &mut Vec<u8>) {
            while v >= 0x80 {
                out.push(((v as u8) & 0x7f) | 0x80);
                v >>= 7;
            }
            out.push(v as u8);
        }

        // Build > 2*SYMBOL_FACTOR symbols including empty, multi-byte varint length (>=128), and invalid UTF-8.
        let num_symbols = (SYMBOL_FACTOR as usize) * 4 + 17;
        let mut buf = Vec::new();
        buf.extend_from_slice(&0u32.to_be_bytes());
        buf.extend_from_slice(&(num_symbols as u32).to_be_bytes());

        let long_sym = "L".repeat(200);
        for i in 0..num_symbols {
            let raw: Vec<u8> = match i {
                0 => Vec::new(),                    // empty symbol
                5 => long_sym.as_bytes().to_vec(),  // 2-byte varint length
                11 => b"bad\xff\xfe_utf8".to_vec(), // lossy UTF-8 conversion
                _ => format!("sym_{i:04}_payload").into_bytes(),
            };
            push_uvarint(raw.len() as u64, &mut buf);
            buf.extend_from_slice(&raw);
        }
        let body_len = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&body_len.to_be_bytes());
        let checksum = crc32c::crc32c(&buf[4..]);
        buf.extend_from_slice(&checksum.to_be_bytes());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("symbols_edge.bin");
        std::fs::write(&path, &buf).unwrap();
        let factory = Arc::new(FilePoolDecbufFactory::from_path(&path, 4));
        let sparse = sparse_values_from_symbols_table(factory.as_ref(), 0, true).unwrap();
        let table = new_symbols_table_reader(INDEX_FORMAT_V2, factory.clone(), 0, sparse).unwrap();

        // Populate cache with offsets both outside and inside buffered scans and at sample boundaries.
        let mut cached = HashMap::new();
        let mut ref_r = table.reader();
        let mut all_expected = Vec::with_capacity(num_symbols);
        for i in 0..num_symbols as u32 {
            all_expected.push(ref_r.read(i).unwrap());
        }
        ref_r.close().unwrap();

        for &c in &[
            0u32,
            3,
            11,
            SYMBOL_FACTOR,
            SYMBOL_FACTOR + 2,
            SYMBOL_FACTOR * 2 + 5,
        ] {
            cached.insert(c, all_expected[c as usize].clone());
        }

        let batch1: Vec<u32> = vec![
            0,
            1,
            3,
            5,
            11,
            12,
            SYMBOL_FACTOR - 1,
            SYMBOL_FACTOR,
            SYMBOL_FACTOR + 1,
            SYMBOL_FACTOR + 2,
        ];
        let batch2: Vec<u32> = vec![
            SYMBOL_FACTOR + 4,
            SYMBOL_FACTOR * 2,
            SYMBOL_FACTOR * 2 + 5,
            SYMBOL_FACTOR * 3 + 1,
            (num_symbols - 3) as u32,
        ];
        let follow_scalar = (num_symbols - 1) as u32;

        let mut r = table.reader();
        let mut data = String::new();
        let mut bounds = Vec::new();

        r.read_batch_into(&batch1, Some(&cached), &mut data, &mut bounds)
            .unwrap();
        assert_eq!(bounds.len(), batch1.len() + 1);
        for (i, &o) in batch1.iter().enumerate() {
            assert_eq!(
                &data[bounds[i]..bounds[i + 1]],
                all_expected[o as usize],
                "batch1 off {o}"
            );
        }

        // Consecutive batch on the same reader must continue from exact cursor position.
        r.read_batch_into(&batch2, Some(&cached), &mut data, &mut bounds)
            .unwrap();
        assert_eq!(bounds.len(), batch2.len() + 1);
        for (i, &o) in batch2.iter().enumerate() {
            assert_eq!(
                &data[bounds[i]..bounds[i + 1]],
                all_expected[o as usize],
                "batch2 off {o}"
            );
        }

        // Following scalar read on the same reader must also land on the exact symbol.
        assert_eq!(
            r.read(follow_scalar).unwrap(),
            all_expected[follow_scalar as usize]
        );
        r.close().unwrap();
        factory.close().unwrap();
    }

    #[test]
    fn test_symbols_v2_read_batch_sorted_cache_equivalence() {
        use crate::indexheader::encoding::FilePoolDecbufFactory;
        use std::collections::HashMap;

        fn push_uvarint(mut v: u64, out: &mut Vec<u8>) {
            while v >= 0x80 {
                out.push(((v as u8) & 0x7f) | 0x80);
                v >>= 7;
            }
            out.push(v as u8);
        }

        let num_symbols = (SYMBOL_FACTOR as usize) * 4 + 23;
        let mut buf = Vec::new();
        buf.extend_from_slice(&0u32.to_be_bytes());
        buf.extend_from_slice(&(num_symbols as u32).to_be_bytes());
        for i in 0..num_symbols {
            let raw: Vec<u8> = match i {
                0 => Vec::new(),
                7 => b"bad\xff\xfe_utf8".to_vec(),
                29 => "long_".repeat(50).into_bytes(),
                _ => format!("sym_{i:04}_val").into_bytes(),
            };
            push_uvarint(raw.len() as u64, &mut buf);
            buf.extend_from_slice(&raw);
        }
        let body_len = (buf.len() - 4) as u32;
        buf[0..4].copy_from_slice(&body_len.to_be_bytes());
        let checksum = crc32c::crc32c(&buf[4..]);
        buf.extend_from_slice(&checksum.to_be_bytes());

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("symbols_sorted_cache.bin");
        std::fs::write(&path, &buf).unwrap();
        let factory = Arc::new(FilePoolDecbufFactory::from_path(&path, 4));
        let sparse = sparse_values_from_symbols_table(factory.as_ref(), 0, true).unwrap();
        let table = new_symbols_table_reader(INDEX_FORMAT_V2, factory.clone(), 0, sparse).unwrap();

        let mut all_expected = Vec::with_capacity(num_symbols);
        let mut ref_r = table.reader();
        for i in 0..num_symbols as u32 {
            all_expected.push(ref_r.read(i).unwrap());
        }
        ref_r.close().unwrap();

        let sparse_keys = vec![
            0u32,
            7,
            15,
            SYMBOL_FACTOR,
            SYMBOL_FACTOR + 3,
            (num_symbols - 1) as u32,
        ];
        let dense_keys: Vec<u32> = (0..num_symbols as u32).step_by(2).collect();
        let all_keys: Vec<u32> = (0..num_symbols as u32).collect();
        let batch1: Vec<u32> = vec![
            0,
            1,
            7,
            8,
            15,
            29,
            SYMBOL_FACTOR - 1,
            SYMBOL_FACTOR,
            SYMBOL_FACTOR + 3,
        ];
        let batch2: Vec<u32> = vec![
            SYMBOL_FACTOR + 4,
            SYMBOL_FACTOR * 2,
            SYMBOL_FACTOR * 3 + 2,
            (num_symbols - 2) as u32,
        ];

        for (label, keys, dup_adj) in [
            ("all_miss", vec![], false),
            ("sparse", sparse_keys, false),
            ("dense", dense_keys, false),
            ("all_hit", all_keys, false),
            (
                "duplicate_adjacent",
                vec![0, 7, 7, SYMBOL_FACTOR, SYMBOL_FACTOR],
                true,
            ),
        ] {
            let mut map = HashMap::new();
            let mut sorted: Vec<(u32, String)> = Vec::new();
            for &k in &keys {
                map.insert(k, all_expected[k as usize].clone());
                sorted.push((k, all_expected[k as usize].clone()));
            }
            if !dup_adj {
                sorted.sort_unstable_by_key(|&(k, _)| k);
            }

            let mut r_hash = table.reader();
            let mut r_sorted = table.reader();
            let (mut d_h, mut b_h) = (String::new(), Vec::new());
            let (mut d_s, mut b_s) = (String::new(), Vec::new());

            for batch in [&batch1, &batch2] {
                r_hash
                    .read_batch_into(batch, Some(&map), &mut d_h, &mut b_h)
                    .unwrap();
                r_sorted
                    .read_batch_into_sorted_cache(batch, &sorted, &mut d_s, &mut b_s)
                    .unwrap();
                assert_eq!(d_s, d_h, "case={label}");
                assert_eq!(b_s, b_h, "case={label}");
            }
            let tail = (num_symbols - 1) as u32;
            assert_eq!(r_sorted.read(tail).unwrap(), r_hash.read(tail).unwrap());
            r_hash.close().unwrap();
            r_sorted.close().unwrap();
        }
        factory.close().unwrap();
    }

    #[test]
    fn test_sorted_slice_batch_cache_resets_on_non_monotonic_offsets() {
        let sorted = vec![
            (1u32, "one".to_string()),
            (5, "five".to_string()),
            (10, "ten".to_string()),
            (20, "twenty".to_string()),
        ];
        let mut cache = SortedSliceBatchCache {
            sorted: &sorted,
            idx: 0,
            prev: 0,
        };
        assert_eq!(cache.lookup(10), Some("ten"));
        assert_eq!(cache.lookup(20), Some("twenty"));
        // Non-monotonic jump backwards resets cursor and still finds earlier entries.
        assert_eq!(cache.lookup(5), Some("five"));
        assert_eq!(cache.lookup(1), Some("one"));
        // Miss advances past 5, then jumping backwards to 2 resets cursor cleanly.
        assert_eq!(cache.lookup(7), None);
        assert_eq!(cache.lookup(2), None);
        assert_eq!(cache.lookup(1), Some("one"));
        assert_eq!(cache.lookup(20), Some("twenty"));

        // Also exercise through read_batch_into_sorted_cache with non-monotonic cached hits.
        let (table, symbols) = table();
        let cached: Vec<(u32, String)> = [0u32, 7, 25, 64, 97]
            .into_iter()
            .map(|o| (o, symbols[o as usize].clone()))
            .collect();
        let mut r = table.reader();
        let mut data = String::new();
        let mut bounds = Vec::new();
        let batch = [97u32, 7, 64, 0, 25, 7];
        r.read_batch_into_sorted_cache(&batch, &cached, &mut data, &mut bounds)
            .unwrap();
        assert_eq!(bounds.len(), batch.len() + 1);
        for (i, &o) in batch.iter().enumerate() {
            assert_eq!(&data[bounds[i]..bounds[i + 1]], symbols[o as usize]);
        }
        r.close().unwrap();
    }
}
