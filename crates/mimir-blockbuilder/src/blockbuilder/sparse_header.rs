//! Sparse index-header generation for freshly compacted blocks.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/sparse_header.go
//! and pkg/storage/indexheader/index/sparse_{symbols,postings}.go.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write;
use std::path::Path;

use flate2::write::GzEncoder;
use flate2::Compression;
use prost::Message;

const SYMBOL_FACTOR: usize = 32;
const INDEX_TOC_LEN: usize = 6 * 8 + 4;

#[derive(Clone, PartialEq, Message)]
pub struct Sparse {
    #[prost(message, optional, tag = "1")]
    pub symbols: Option<Symbols>,
    #[prost(message, optional, tag = "2")]
    pub postings_offset_table: Option<PostingOffsetTable>,
}

#[derive(Clone, PartialEq, Message)]
pub struct Symbols {
    #[prost(int64, repeated, packed = "true", tag = "1")]
    pub offsets: Vec<i64>,
    #[prost(int64, tag = "2")]
    pub symbols_count: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct PostingOffsetTable {
    #[prost(btree_map = "string, message", tag = "1")]
    pub postings: BTreeMap<String, PostingValueOffsets>,
    #[prost(int64, tag = "2")]
    pub posting_offset_in_memory_sampling: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct PostingValueOffsets {
    #[prost(message, repeated, tag = "1")]
    pub offsets: Vec<PostingOffset>,
    #[prost(int64, tag = "2")]
    pub last_val_offset: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct PostingOffset {
    #[prost(string, tag = "1")]
    pub value: String,
    #[prost(int64, tag = "2")]
    pub table_off: i64,
}

pub fn build_and_write(block_dir: &Path, sampling: usize) -> Result<(), String> {
    let sampling = sampling.max(1);
    let index_path = block_dir.join("index");
    let bytes = fs::read(&index_path).map_err(|e| format!("read index: {e}"))?;
    if bytes.len() < INDEX_TOC_LEN + 5 {
        return Err("index too small".into());
    }

    let toc = parse_toc(&bytes)?;
    let symbol_offsets = sparse_symbols(&bytes, toc.symbols as usize)?;
    let postings = sparse_postings(
        &bytes,
        toc.postings_table as usize,
        toc.label_indices_table as usize,
        sampling,
    )?;

    let sparse = Sparse {
        symbols: Some(Symbols {
            offsets: symbol_offsets
                .iter()
                .map(|&offset| i64::try_from(offset).unwrap_or(i64::MAX))
                .collect(),
            symbols_count: i64::try_from(symbol_count(&bytes, toc.symbols as usize)?)
                .unwrap_or(i64::MAX),
        }),
        postings_offset_table: Some(PostingOffsetTable {
            postings: postings
                .into_iter()
                .map(|(name, table)| {
                    (
                        name,
                        PostingValueOffsets {
                            offsets: table
                                .offsets
                                .into_iter()
                                .map(|(value, offset)| PostingOffset {
                                    value,
                                    table_off: i64::try_from(offset).unwrap_or(i64::MAX),
                                })
                                .collect(),
                            last_val_offset: i64::try_from(table.last_val_offset)
                                .unwrap_or(i64::MAX),
                        },
                    )
                })
                .collect(),
            posting_offset_in_memory_sampling: i64::try_from(sampling).unwrap_or(i64::MAX),
        }),
    };

    let mut encoded = Vec::new();
    sparse
        .encode(&mut encoded)
        .map_err(|e| format!("encode sparse index-header: {e}"))?;
    let tmp = block_dir.join("sparse-index-header.tmp");
    let final_path = block_dir.join(mimir_storage::SPARSE_INDEX_HEADER_FILENAME);
    {
        let file = fs::File::create(&tmp).map_err(|e| format!("create sparse header: {e}"))?;
        let mut encoder = GzEncoder::new(file, Compression::default());
        encoder
            .write_all(&encoded)
            .map_err(|e| format!("gzip sparse header: {e}"))?;
        encoder
            .finish()
            .map_err(|e| format!("finish sparse header: {e}"))?;
    }
    fs::rename(&tmp, &final_path).map_err(|e| format!("rename sparse header: {e}"))?;
    Ok(())
}

#[derive(Clone, Copy)]
struct Toc {
    symbols: u64,
    label_indices_table: u64,
    postings_table: u64,
}

fn parse_toc(bytes: &[u8]) -> Result<Toc, String> {
    let start = bytes
        .len()
        .checked_sub(INDEX_TOC_LEN)
        .ok_or_else(|| "index too small for TOC".to_string())?;
    let toc = &bytes[start..];
    let payload = &toc[..48];
    let expected = u32::from_be_bytes(toc[48..52].try_into().map_err(|_| "bad TOC checksum")?);
    let actual = crc32c::crc32c(payload);
    if expected != actual {
        return Err(format!(
            "index TOC checksum mismatch: expected {expected:#x}, actual {actual:#x}"
        ));
    }
    Ok(Toc {
        symbols: u64::from_be_bytes(payload[0..8].try_into().map_err(|_| "bad symbols offset")?),
        label_indices_table: u64::from_be_bytes(
            payload[24..32]
                .try_into()
                .map_err(|_| "bad label indices table offset")?,
        ),
        postings_table: u64::from_be_bytes(
            payload[40..48]
                .try_into()
                .map_err(|_| "bad postings table offset")?,
        ),
    })
}

fn table_payload(bytes: &[u8], offset: usize) -> Result<&[u8], String> {
    let payload_start = offset
        .checked_add(4)
        .ok_or_else(|| "table offset overflow".to_string())?;
    if payload_start > bytes.len() {
        return Err("table offset past end of index".into());
    }
    let len = u32::from_be_bytes(
        bytes[offset..payload_start]
            .try_into()
            .map_err(|_| "short table length")?,
    ) as usize;
    let payload_end = payload_start
        .checked_add(len)
        .ok_or_else(|| "table length overflow".to_string())?;
    let crc_end = payload_end
        .checked_add(4)
        .ok_or_else(|| "table checksum overflow".to_string())?;
    if crc_end > bytes.len() {
        return Err("table extends past end of index".into());
    }
    let payload = &bytes[payload_start..payload_end];
    let expected = u32::from_be_bytes(
        bytes[payload_end..crc_end]
            .try_into()
            .map_err(|_| "short table checksum")?,
    );
    let actual = crc32c::crc32c(payload);
    if expected != actual {
        return Err(format!(
            "table checksum mismatch: expected {expected:#x}, actual {actual:#x}"
        ));
    }
    Ok(payload)
}

fn symbol_count(bytes: &[u8], offset: usize) -> Result<usize, String> {
    let payload = table_payload(bytes, offset)?;
    if payload.len() < 4 {
        return Err("short symbols table".into());
    }
    Ok(u32::from_be_bytes(payload[..4].try_into().map_err(|_| "short symbol count")?) as usize)
}

fn sparse_symbols(bytes: &[u8], offset: usize) -> Result<Vec<usize>, String> {
    let payload = table_payload(bytes, offset)?;
    let mut dec = mimir_tsdb::encoding::Decbuf::new(payload);
    let count = dec.be32().map_err(|e| e.to_string())? as usize;
    let mut offsets = Vec::with_capacity(count.div_ceil(SYMBOL_FACTOR));
    for seen in 0..count {
        if seen % SYMBOL_FACTOR == 0 {
            let consumed = payload
                .len()
                .checked_sub(dec.remaining().len())
                .ok_or_else(|| "symbol cursor underflow".to_string())?;
            offsets.push(
                4usize
                    .checked_add(consumed)
                    .ok_or_else(|| "symbol offset overflow".to_string())?,
            );
        }
        dec.uvarint_bytes().map_err(|e| e.to_string())?;
    }
    Ok(offsets)
}

struct SparseTable {
    offsets: Vec<(String, usize)>,
    last_val_offset: usize,
}

fn sparse_postings(
    bytes: &[u8],
    offset: usize,
    postings_list_end: usize,
    sampling: usize,
) -> Result<BTreeMap<String, SparseTable>, String> {
    struct RawEntry {
        name: String,
        value: String,
        table_offset: usize,
        posting_offset: usize,
    }

    let payload = table_payload(bytes, offset)?;
    let mut dec = mimir_tsdb::encoding::Decbuf::new(payload);
    let mut remaining = dec.be32().map_err(|e| e.to_string())? as usize;
    let mut entries = Vec::new();

    while remaining > 0 {
        let consumed = payload
            .len()
            .checked_sub(dec.remaining().len())
            .ok_or_else(|| "postings cursor underflow".to_string())?;
        let key_count = dec.uvarint().map_err(|e| e.to_string())?;
        if key_count != 2 {
            return Err(format!(
                "unexpected key length for posting table {key_count}"
            ));
        }
        let name = dec.uvarint_str().map_err(|e| e.to_string())?.to_string();
        let value = dec.uvarint_str().map_err(|e| e.to_string())?.to_string();
        let posting_offset = dec.uvarint64().map_err(|e| e.to_string())? as usize;
        entries.push(RawEntry {
            name,
            value,
            table_offset: 4usize
                .checked_add(consumed)
                .ok_or_else(|| "postings offset overflow".to_string())?,
            posting_offset,
        });
        remaining -= 1;
    }

    let mut tables: BTreeMap<String, SparseTable> = BTreeMap::new();
    let mut groups: Vec<(String, Vec<RawEntry>)> = Vec::new();
    for entry in entries {
        if let Some((name, values)) = groups.last_mut() {
            if name == &entry.name {
                values.push(entry);
                continue;
            }
        }
        if groups.iter().any(|(name, _)| name == &entry.name) {
            return Err(format!(
                "non-contiguous label name {:?} in postings offset table",
                entry.name
            ));
        }
        groups.push((entry.name.clone(), vec![entry]));
    }

    for idx in 0..groups.len() {
        let (name, values) = &groups[idx];
        let mut offsets = Vec::new();
        for (value_idx, entry) in values.iter().enumerate() {
            if value_idx % sampling == 0 || value_idx + 1 == values.len() {
                offsets.push((entry.value.clone(), entry.table_offset));
            }
        }
        let last_val_offset = groups
            .get(idx + 1)
            .and_then(|(_, next)| next.first())
            .map(|entry| entry.posting_offset.saturating_sub(4))
            .unwrap_or_else(|| postings_list_end.saturating_sub(4));
        tables.insert(
            name.clone(),
            SparseTable {
                offsets,
                last_val_offset,
            },
        );
    }
    Ok(tables)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_proto_roundtrip() -> Result<(), Box<dyn std::error::Error>> {
        let mut sparse = Sparse {
            symbols: Some(Symbols {
                offsets: vec![4, 17],
                symbols_count: 40,
            }),
            postings_offset_table: Some(PostingOffsetTable {
                postings: BTreeMap::new(),
                posting_offset_in_memory_sampling: 32,
            }),
        };
        sparse
            .postings_offset_table
            .as_mut()
            .ok_or("missing table")?
            .postings
            .insert(
                "job".into(),
                PostingValueOffsets {
                    offsets: vec![PostingOffset {
                        value: "api".into(),
                        table_off: 8,
                    }],
                    last_val_offset: 1234,
                },
            );
        let mut encoded = Vec::new();
        sparse.encode(&mut encoded)?;
        assert_eq!(Sparse::decode(encoded.as_slice())?, sparse);
        Ok(())
    }
}
