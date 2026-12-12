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

#[derive(Debug)]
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
    let sampling = sampling.max(1);
    let payload = table_payload(bytes, offset)?;
    let mut dec = mimir_tsdb::encoding::Decbuf::new(payload);
    let mut remaining = dec.be32().map_err(|e| e.to_string())? as usize;
    let mut tables: BTreeMap<String, SparseTable> = BTreeMap::new();
    let mut current_name: Option<String> = None;
    let mut values_for_current_key = 0usize;
    let mut last_value = String::new();
    let mut last_table_offset = 0usize;
    let mut last_value_sampled = false;

    while remaining > 0 {
        let consumed = payload
            .len()
            .checked_sub(dec.remaining().len())
            .ok_or_else(|| "postings cursor underflow".to_string())?;
        let table_offset = 4usize
            .checked_add(consumed)
            .ok_or_else(|| "postings offset overflow".to_string())?;
        let key_count = dec.uvarint().map_err(|e| e.to_string())?;
        if key_count != 2 {
            return Err(format!(
                "unexpected key length for posting table {key_count}"
            ));
        }
        let name = dec.uvarint_str().map_err(|e| e.to_string())?;
        let value = dec.uvarint_str().map_err(|e| e.to_string())?;
        let posting_offset = dec.uvarint64().map_err(|e| e.to_string())? as usize;

        if current_name.as_deref() != Some(name) {
            if let Some(previous) = current_name.take() {
                finish_label_table(
                    &mut tables,
                    &previous,
                    &last_value,
                    last_table_offset,
                    last_value_sampled,
                    posting_offset.saturating_sub(4),
                )?;
            }
            if tables.contains_key(name) {
                return Err(format!(
                    "non-contiguous label name {name:?} in postings offset table"
                ));
            }
            current_name = Some(name.to_string());
            values_for_current_key = 0;
            tables.insert(
                name.to_string(),
                SparseTable {
                    offsets: Vec::new(),
                    last_val_offset: 0,
                },
            );
        }

        if values_for_current_key.is_multiple_of(sampling) {
            if let Some(table) = current_name.as_ref().and_then(|name| tables.get_mut(name)) {
                table.offsets.push((value.to_string(), table_offset));
            }
            last_value_sampled = true;
        } else {
            last_value_sampled = false;
        }
        last_value = value.to_string();
        last_table_offset = table_offset;
        values_for_current_key += 1;
        remaining -= 1;
    }

    if let Some(name) = current_name {
        finish_label_table(
            &mut tables,
            &name,
            &last_value,
            last_table_offset,
            last_value_sampled,
            postings_list_end.saturating_sub(4),
        )?;
    }
    Ok(tables)
}

fn finish_label_table(
    tables: &mut BTreeMap<String, SparseTable>,
    name: &str,
    last_value: &str,
    last_table_offset: usize,
    last_value_sampled: bool,
    last_val_offset: usize,
) -> Result<(), String> {
    let table = tables
        .get_mut(name)
        .ok_or_else(|| format!("missing sparse table for label {name:?}"))?;
    if !last_value_sampled {
        table
            .offsets
            .push((last_value.to_string(), last_table_offset));
    }
    table.last_val_offset = last_val_offset;
    Ok(())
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

    fn put_uvarint_test_helper(out: &mut Vec<u8>, mut value: usize) {
        while value >= 0x80 {
            out.push((value as u8) | 0x80);
            value >>= 7;
        }
        out.push(value as u8);
    }

    fn encode_postings_table(entries: &[(&str, &str, u64)]) -> (Vec<u8>, usize) {
        let mut payload = Vec::new();
        payload.extend_from_slice(&(entries.len() as u32).to_be_bytes());
        for (name, value, offset) in entries {
            put_uvarint_test_helper(&mut payload, 2);
            put_uvarint_test_helper(&mut payload, name.len());
            payload.extend_from_slice(name.as_bytes());
            put_uvarint_test_helper(&mut payload, value.len());
            payload.extend_from_slice(value.as_bytes());
            put_uvarint_test_helper(&mut payload, *offset as usize);
        }
        let payload_end = 4 + payload.len();
        let mut out = Vec::new();
        out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        out.extend_from_slice(&payload);
        out.extend_from_slice(&crc32c::crc32c(&payload).to_be_bytes());
        (out, payload_end + 4)
    }

    #[test]
    fn sparse_postings_streams_and_samples_last_value() {
        let (table, end) = encode_postings_table(&[
            ("__name__", "a", 100),
            ("__name__", "b", 200),
            ("__name__", "c", 300),
            ("__name__", "d", 400),
            ("job", "api", 500),
            ("job", "web", 600),
        ]);
        let parsed = sparse_postings(&table, 0, end + 50, 3).unwrap();
        let name = parsed.get("__name__").unwrap();
        assert_eq!(
            name.offsets,
            vec![("a".to_string(), 8), ("d".to_string(), 49),]
        );
        assert_eq!(name.last_val_offset, 496);
        let job = parsed.get("job").unwrap();
        assert_eq!(
            job.offsets,
            vec![("api".to_string(), 63), ("web".to_string(), 74),]
        );
        assert_eq!(job.last_val_offset, end + 50 - 4);
    }

    #[test]
    fn sparse_postings_rejects_non_contiguous_names() {
        let (table, end) = encode_postings_table(&[("a", "1", 10), ("b", "2", 20), ("a", "3", 30)]);
        let err = sparse_postings(&table, 0, end, 1).unwrap_err();
        assert!(err.contains("non-contiguous"), "{err}");
    }
}
