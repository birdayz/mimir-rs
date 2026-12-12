//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/index/sparse_symbols.go.

use super::encoding::DecbufFactory;
use super::sparse_pb;
use super::IndexError;

/// The table gets initialized with every `symbolFactor`-th symbol.
pub const SYMBOL_FACTOR: u32 = 32;

/// Sampled in-memory representation of the symbols table.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SparseSymbols {
    pub(crate) count: usize,
    pub(crate) offsets: Vec<usize>,
}

impl SparseSymbols {
    pub fn new(count: usize, offsets: Vec<usize>) -> Self {
        Self { count, offsets }
    }

    pub fn count(&self) -> usize {
        self.count
    }

    pub fn num_offsets(&self) -> usize {
        self.offsets.len()
    }

    /// Relative offset of the i-th sampled symbol from the symbols table start.
    pub fn table_offset(&self, i: usize) -> usize {
        self.offsets[i]
    }

    pub fn append_offset(&mut self, table_off: i64) -> Result<(), IndexError> {
        let off = usize::try_from(table_off).map_err(|_| IndexError::InvalidSize)?;
        self.offsets.push(off);
        Ok(())
    }
}

/// Returns the number of sampled symbols retained for a table with
/// `total_symbols` entries.
pub fn num_sampled_symbols(total_symbols: usize) -> usize {
    total_symbols.div_ceil(SYMBOL_FACTOR as usize)
}

/// Reads the symbols table and records every `symbolFactor`-th symbol offset.
pub fn sparse_values_from_symbols_table(
    decbuf_factory: &dyn DecbufFactory,
    table_offset: usize,
    do_checksum: bool,
) -> Result<SparseSymbols, IndexError> {
    let mut decbuf = if do_checksum {
        let table = super::encoding::Crc32Table::castagnoli();
        decbuf_factory.new_decbuf_at_checked(table_offset, Some(&table))
    } else {
        decbuf_factory.new_decbuf_at_unchecked(table_offset)
    };
    if let Some(err) = decbuf.err() {
        return Err(IndexError::other(format!(
            "init symbol table decoding buffer: {err}"
        )));
    }

    let mut sparse = SparseSymbols {
        count: decbuf.be32int(),
        offsets: Vec::new(),
    };
    sparse.offsets.reserve(num_sampled_symbols(sparse.count));

    let mut seen = 0;
    while decbuf.err().is_none() && seen < sparse.count {
        if seen % SYMBOL_FACTOR as usize == 0 {
            sparse.append_offset(decbuf.offset() as i64)?;
        }
        decbuf.skip_uvarint_bytes();
        seen += 1;
    }
    if let Some(err) = decbuf.err() {
        return Err(err.into());
    }
    let close_result = decbuf.close();
    match close_result {
        Err(err) => Err(err.into()),
        Ok(()) => Ok(sparse),
    }
}

/// Converts the in-memory sparse symbols to their protobuf representation.
pub fn sparse_symbols_to_proto(sparse: &SparseSymbols) -> sparse_pb::Symbols {
    let offsets = (0..sparse.num_offsets())
        .map(|i| sparse.table_offset(i) as i64)
        .collect();
    sparse_pb::Symbols {
        offsets,
        symbols_count: sparse.count as i64,
    }
}

/// Converts the protobuf representation to in-memory sparse symbols.
pub fn sparse_symbols_from_proto(proto: &sparse_pb::Symbols) -> Result<SparseSymbols, IndexError> {
    let mut sparse = SparseSymbols {
        count: usize::try_from(proto.symbols_count).map_err(|_| IndexError::InvalidSize)?,
        offsets: Vec::with_capacity(proto.offsets.len()),
    };
    for &offset in &proto.offsets {
        sparse.append_offset(offset)?;
    }
    Ok(sparse)
}

/// Marker used by the top-level module so `Arc<dyn DecbufFactory>` stays cheap
/// for the reader APIs.
pub type SharedDecbufFactory = std::sync::Arc<dyn DecbufFactory>;
