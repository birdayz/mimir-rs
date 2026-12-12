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
        // Walk until we find the one we want.
        for _ in (1..=o % SYMBOL_FACTOR).rev() {
            d.skip_uvarint_bytes();
        }
        let sym = d.uvarint_str();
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
}

impl SymbolsReader for SymbolsTableReaderV2 {
    /// Go: SymbolsTableReaderV2.Read.
    fn read(&mut self, o: u32) -> Result<String, IndexError> {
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
            // Only reset to a bigger offset: resetting backwards would make
            // remote readers re-read data they have already consumed.
            let idx = target_offset_idx as usize;
            if idx >= self.sparse_symbols.num_offsets() {
                return Err(IndexError::InvalidSize);
            }
            self.d.reset_at(self.sparse_symbols.table_offset(idx));
            self.at_symbol = target_offset_idx * SYMBOL_FACTOR;
        }
        for _ in (1..=o - self.at_symbol).rev() {
            self.d.skip_uvarint_bytes();
            self.at_symbol += 1;
        }
        let sym = self.d.uvarint_str();
        self.at_symbol += 1;
        if let Some(err) = self.d.err() {
            return Err(err.into());
        }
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
}
