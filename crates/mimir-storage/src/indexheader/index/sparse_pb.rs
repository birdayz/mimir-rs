//! Ported from github.com/grafana/mimir/pkg/storage/indexheader/indexheaderpb/sparse.pb.go
//! (generated from sparse.proto).
//!
//! Hand-written proto3 wire codec. The byte layout matches gogo/protobuf's
//! generated `Marshal` methods for all five messages. Map entries are emitted
//! in lexicographically sorted key order; gogo's generated marshaler uses Go
//! map iteration order, so single-entry maps and any deterministic/sorted
//! encoding are byte-identical. For multi-entry maps the set of bytes is
//! identical and decoding is compatible regardless of entry order.

use std::collections::BTreeMap;

use super::IndexError;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Sparse {
    pub symbols: Option<Symbols>,
    pub postings_offset_table: Option<PostingOffsetTable>,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Symbols {
    pub offsets: Vec<i64>,
    pub symbols_count: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PostingOffsetTable {
    pub postings: BTreeMap<String, PostingValueOffsets>,
    pub posting_offset_in_memory_sampling: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PostingValueOffsets {
    pub offsets: Vec<PostingOffset>,
    pub last_val_offset: i64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PostingOffset {
    pub value: String,
    pub table_off: i64,
}

impl Sparse {
    pub fn marshal(&self) -> Result<Vec<u8>, IndexError> {
        let mut out = Vec::new();
        self.encode(&mut out)?;
        Ok(out)
    }

    pub fn unmarshal(data: &[u8]) -> Result<Self, IndexError> {
        let mut msg = Self::default();
        let mut cursor = Cursor::new(data);
        while !cursor.is_empty() {
            let (field, wire) = cursor.tag()?;
            match (field, wire) {
                (1, 2) => {
                    let bytes = cursor.bytes()?;
                    msg.symbols = Some(Symbols::unmarshal(bytes)?);
                }
                (2, 2) => {
                    let bytes = cursor.bytes()?;
                    msg.postings_offset_table = Some(PostingOffsetTable::unmarshal(bytes)?);
                }
                _ => cursor.skip_field(wire)?,
            }
        }
        Ok(msg)
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<(), IndexError> {
        if let Some(symbols) = &self.symbols {
            let bytes = symbols.marshal()?;
            put_tag(out, 1, 2);
            put_len(out, bytes.len())?;
            out.extend_from_slice(&bytes);
        }
        if let Some(table) = &self.postings_offset_table {
            let bytes = table.marshal()?;
            put_tag(out, 2, 2);
            put_len(out, bytes.len())?;
            out.extend_from_slice(&bytes);
        }
        Ok(())
    }
}

impl Symbols {
    pub fn marshal(&self) -> Result<Vec<u8>, IndexError> {
        let mut out = Vec::new();
        if !self.offsets.is_empty() {
            let mut packed = Vec::new();
            for &offset in &self.offsets {
                put_varint(&mut packed, offset as u64);
            }
            put_tag(&mut out, 1, 2);
            put_len(&mut out, packed.len())?;
            out.extend_from_slice(&packed);
        }
        if self.symbols_count != 0 {
            put_tag(&mut out, 2, 0);
            put_varint(&mut out, self.symbols_count as u64);
        }
        Ok(out)
    }

    pub fn unmarshal(data: &[u8]) -> Result<Self, IndexError> {
        let mut msg = Self::default();
        let mut cursor = Cursor::new(data);
        while !cursor.is_empty() {
            let (field, wire) = cursor.tag()?;
            match (field, wire) {
                (1, 0) => msg.offsets.push(cursor.varint()? as i64),
                (1, 2) => {
                    let mut packed = Cursor::new(cursor.bytes()?);
                    while !packed.is_empty() {
                        msg.offsets.push(packed.varint()? as i64);
                    }
                }
                (2, 0) => msg.symbols_count = cursor.varint()? as i64,
                _ => cursor.skip_field(wire)?,
            }
        }
        Ok(msg)
    }
}

impl PostingOffsetTable {
    pub fn marshal(&self) -> Result<Vec<u8>, IndexError> {
        let mut out = Vec::new();
        for (name, offsets) in &self.postings {
            let value = offsets.marshal()?;
            let mut entry = Vec::new();
            put_tag(&mut entry, 1, 2);
            put_len(&mut entry, name.len())?;
            entry.extend_from_slice(name.as_bytes());
            put_tag(&mut entry, 2, 2);
            put_len(&mut entry, value.len())?;
            entry.extend_from_slice(&value);
            put_tag(&mut out, 1, 2);
            put_len(&mut out, entry.len())?;
            out.extend_from_slice(&entry);
        }
        if self.posting_offset_in_memory_sampling != 0 {
            put_tag(&mut out, 2, 0);
            put_varint(&mut out, self.posting_offset_in_memory_sampling as u64);
        }
        Ok(out)
    }

    pub fn unmarshal(data: &[u8]) -> Result<Self, IndexError> {
        let mut msg = Self::default();
        let mut cursor = Cursor::new(data);
        while !cursor.is_empty() {
            let (field, wire) = cursor.tag()?;
            match (field, wire) {
                (1, 2) => {
                    let mut entry = Cursor::new(cursor.bytes()?);
                    let mut name = String::new();
                    let mut value = PostingValueOffsets::default();
                    while !entry.is_empty() {
                        let (entry_field, entry_wire) = entry.tag()?;
                        match (entry_field, entry_wire) {
                            (1, 2) => name = entry.string()?,
                            (2, 2) => value = PostingValueOffsets::unmarshal(entry.bytes()?)?,
                            _ => entry.skip_field(entry_wire)?,
                        }
                    }
                    msg.postings.insert(name, value);
                }
                (2, 0) => {
                    msg.posting_offset_in_memory_sampling = cursor.varint()? as i64;
                }
                _ => cursor.skip_field(wire)?,
            }
        }
        Ok(msg)
    }
}

impl PostingValueOffsets {
    pub fn marshal(&self) -> Result<Vec<u8>, IndexError> {
        let mut out = Vec::new();
        for offset in &self.offsets {
            let bytes = offset.marshal()?;
            put_tag(&mut out, 1, 2);
            put_len(&mut out, bytes.len())?;
            out.extend_from_slice(&bytes);
        }
        if self.last_val_offset != 0 {
            put_tag(&mut out, 2, 0);
            put_varint(&mut out, self.last_val_offset as u64);
        }
        Ok(out)
    }

    pub fn unmarshal(data: &[u8]) -> Result<Self, IndexError> {
        let mut msg = Self::default();
        let mut cursor = Cursor::new(data);
        while !cursor.is_empty() {
            let (field, wire) = cursor.tag()?;
            match (field, wire) {
                (1, 2) => msg.offsets.push(PostingOffset::unmarshal(cursor.bytes()?)?),
                (2, 0) => msg.last_val_offset = cursor.varint()? as i64,
                _ => cursor.skip_field(wire)?,
            }
        }
        Ok(msg)
    }
}

impl PostingOffset {
    pub fn marshal(&self) -> Result<Vec<u8>, IndexError> {
        let mut out = Vec::new();
        if !self.value.is_empty() {
            put_tag(&mut out, 1, 2);
            put_len(&mut out, self.value.len())?;
            out.extend_from_slice(self.value.as_bytes());
        }
        if self.table_off != 0 {
            put_tag(&mut out, 2, 0);
            put_varint(&mut out, self.table_off as u64);
        }
        Ok(out)
    }

    pub fn unmarshal(data: &[u8]) -> Result<Self, IndexError> {
        let mut msg = Self::default();
        let mut cursor = Cursor::new(data);
        while !cursor.is_empty() {
            let (field, wire) = cursor.tag()?;
            match (field, wire) {
                (1, 2) => msg.value = cursor.string()?,
                (2, 0) => msg.table_off = cursor.varint()? as i64,
                _ => cursor.skip_field(wire)?,
            }
        }
        Ok(msg)
    }
}

fn put_tag(out: &mut Vec<u8>, field: u32, wire: u64) {
    put_varint(out, ((field as u64) << 3) | wire);
}

fn put_len(out: &mut Vec<u8>, len: usize) -> Result<(), IndexError> {
    let len = u64::try_from(len).map_err(|_| IndexError::InvalidSize)?;
    put_varint(out, len);
    Ok(())
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        out.push((value as u8 & 0x7f) | 0x80);
        value >>= 7;
    }
    out.push(value as u8);
}

struct Cursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn is_empty(&self) -> bool {
        self.pos == self.data.len()
    }

    fn varint(&mut self) -> Result<u64, IndexError> {
        let mut value = 0u64;
        for shift in (0..70).step_by(7) {
            let Some(&byte) = self.data.get(self.pos) else {
                return Err(IndexError::InvalidSize);
            };
            self.pos += 1;
            if shift == 63 && byte > 1 {
                return Err(IndexError::InvalidVarint);
            }
            value |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(value);
            }
        }
        Err(IndexError::InvalidVarint)
    }

    fn tag(&mut self) -> Result<(u32, u64), IndexError> {
        let tag = self.varint()?;
        let field = u32::try_from(tag >> 3).map_err(|_| IndexError::InvalidVarint)?;
        if field == 0 {
            return Err(IndexError::InvalidVarint);
        }
        Ok((field, tag & 7))
    }

    fn bytes(&mut self) -> Result<&'a [u8], IndexError> {
        let len = self.varint()?;
        let len = usize::try_from(len).map_err(|_| IndexError::InvalidSize)?;
        let end = self.pos.checked_add(len).ok_or(IndexError::InvalidSize)?;
        let bytes = self
            .data
            .get(self.pos..end)
            .ok_or(IndexError::InvalidSize)?;
        self.pos = end;
        Ok(bytes)
    }

    fn string(&mut self) -> Result<String, IndexError> {
        String::from_utf8(self.bytes()?.to_vec()).map_err(|_| IndexError::InvalidUtf8)
    }

    fn skip_field(&mut self, wire: u64) -> Result<(), IndexError> {
        match wire {
            0 => {
                self.varint()?;
                Ok(())
            }
            1 => {
                let end = self.pos.checked_add(8).ok_or(IndexError::InvalidSize)?;
                if end > self.data.len() {
                    return Err(IndexError::InvalidSize);
                }
                self.pos = end;
                Ok(())
            }
            2 => {
                self.bytes()?;
                Ok(())
            }
            5 => {
                let end = self.pos.checked_add(4).ok_or(IndexError::InvalidSize)?;
                if end > self.data.len() {
                    return Err(IndexError::InvalidSize);
                }
                self.pos = end;
                Ok(())
            }
            _ => Err(IndexError::InvalidVarint),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn symbols_matches_gogo_protobuf_bytes() {
        let msg = Symbols {
            offsets: vec![4, 68, -7],
            symbols_count: 100,
        };
        let hex = "0a0c0444f9ffffffffffffffff011064";
        assert_eq!(hex, hex_encode(&msg.marshal().unwrap()));
        assert_eq!(msg, Symbols::unmarshal(&hex_decode(hex)).unwrap());
    }

    #[test]
    fn posting_offset_matches_gogo_protobuf_bytes() {
        let msg = PostingOffset {
            value: "foo".into(),
            table_off: 300,
        };
        assert_eq!("0a03666f6f10ac02", hex_encode(&msg.marshal().unwrap()));
        assert_eq!(
            msg,
            PostingOffset::unmarshal(&hex_decode("0a03666f6f10ac02")).unwrap()
        );
    }

    #[test]
    fn posting_value_offsets_matches_gogo_protobuf_bytes() {
        let msg = PostingValueOffsets {
            offsets: vec![
                PostingOffset {
                    value: "bar".into(),
                    table_off: 100,
                },
                PostingOffset {
                    value: "baz".into(),
                    table_off: 200,
                },
            ],
            last_val_offset: 12345,
        };
        let hex = "0a070a0362617210640a080a0362617a10c80110b960";
        assert_eq!(hex, hex_encode(&msg.marshal().unwrap()));
        assert_eq!(
            msg,
            PostingValueOffsets::unmarshal(&hex_decode(hex)).unwrap()
        );
    }

    #[test]
    fn posting_offset_table_matches_gogo_protobuf_bytes() {
        let mut postings = BTreeMap::new();
        postings.insert(
            "__name__".to_string(),
            PostingValueOffsets {
                offsets: vec![
                    PostingOffset {
                        value: "0".into(),
                        table_off: 0,
                    },
                    PostingOffset {
                        value: "1".into(),
                        table_off: 1,
                    },
                    PostingOffset {
                        value: "31".into(),
                        table_off: 31,
                    },
                ],
                last_val_offset: 12345,
            },
        );
        let msg = PostingOffsetTable {
            postings,
            posting_offset_in_memory_sampling: 32,
        };
        let hex = "0a230a085f5f6e616d655f5f12170a030a01300a050a013110010a060a023331101f10b9601020";
        assert_eq!(hex, hex_encode(&msg.marshal().unwrap()));
        assert_eq!(
            msg,
            PostingOffsetTable::unmarshal(&hex_decode(hex)).unwrap()
        );
    }

    #[test]
    fn sparse_matches_gogo_protobuf_bytes() {
        let mut postings = BTreeMap::new();
        postings.insert(
            "job".to_string(),
            PostingValueOffsets {
                offsets: vec![PostingOffset {
                    value: "foo".into(),
                    table_off: 500,
                }],
                last_val_offset: 596,
            },
        );
        let msg = Sparse {
            symbols: Some(Symbols {
                offsets: vec![4, 68, 132],
                symbols_count: 100,
            }),
            postings_offset_table: Some(PostingOffsetTable {
                postings,
                posting_offset_in_memory_sampling: 2,
            }),
        };
        let hex = "0a080a0404448401106412180a140a036a6f62120d0a080a03666f6f10f40310d4041002";
        assert_eq!(hex, hex_encode(&msg.marshal().unwrap()));
        assert_eq!(msg, Sparse::unmarshal(&hex_decode(hex)).unwrap());
    }

    #[test]
    fn packed_offsets_accept_unpacked_wire_representation() {
        let msg = Symbols::unmarshal(&hex_decode("080408441064")).unwrap();
        assert_eq!(
            msg,
            Symbols {
                offsets: vec![4, 68],
                symbols_count: 100
            }
        );
    }

    fn hex_encode(bytes: &[u8]) -> String {
        bytes.iter().map(|b| format!("{b:02x}")).collect()
    }

    fn hex_decode(hex: &str) -> Vec<u8> {
        (0..hex.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).unwrap())
            .collect()
    }
}
