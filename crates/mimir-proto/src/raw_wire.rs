//! Shared safe protobuf wire reader used by the zero-copy response decoders.

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
pub struct RawDecodeError {
    message: String,
}

impl RawDecodeError {
    #[inline]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

pub type RawDecodeResult<T> = Result<T, RawDecodeError>;

/// Matches prost 0.13.5's default recursion limit.
pub const RECURSION_LIMIT: usize = 100;

#[inline]
pub fn enter_nested_message(remaining_depth: usize) -> RawDecodeResult<usize> {
    remaining_depth
        .checked_sub(1)
        .ok_or_else(|| RawDecodeError::new("recursion limit reached"))
}

#[inline]
pub fn check_field_wire_type(
    tag: u32,
    actual: WireType,
    expected: WireType,
) -> RawDecodeResult<()> {
    if actual == expected {
        Ok(())
    } else {
        Err(RawDecodeError::new(format!(
            "invalid wire type for field {tag}: {actual:?} (expected {expected:?})"
        )))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum WireType {
    Varint = 0,
    SixtyFourBit = 1,
    LengthDelimited = 2,
    StartGroup = 3,
    EndGroup = 4,
    ThirtyTwoBit = 5,
}

impl TryFrom<u64> for WireType {
    type Error = RawDecodeError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::Varint),
            1 => Ok(Self::SixtyFourBit),
            2 => Ok(Self::LengthDelimited),
            3 => Ok(Self::StartGroup),
            4 => Ok(Self::EndGroup),
            5 => Ok(Self::ThirtyTwoBit),
            _ => Err(RawDecodeError::new(format!(
                "invalid wire type value: {value}"
            ))),
        }
    }
}

/// Returns the number of bytes required to encode `v` as an unsigned protobuf varint.
#[inline(always)]
pub const fn varint_len(v: u64) -> usize {
    let bits = 64usize - (v | 1).leading_zeros() as usize;
    (bits * 9 + 64) >> 6
}

#[derive(Clone, Copy, Debug)]
pub struct WireCursor<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> WireCursor<'a> {
    #[inline]
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, pos: 0 }
    }

    #[inline]
    pub fn is_empty(&self) -> bool {
        self.pos >= self.buf.len()
    }

    #[inline]
    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.pos)
    }

    #[inline]
    pub fn read_varint(&mut self) -> RawDecodeResult<u64> {
        let mut value = 0u64;
        let limit = self.remaining().min(10);
        for count in 0..limit {
            let byte = self.buf[self.pos];
            self.pos += 1;
            value |= u64::from(byte & 0x7f) << (count * 7);
            if byte <= 0x7f {
                if count == 9 && byte >= 0x02 {
                    return Err(RawDecodeError::new("invalid varint"));
                }
                return Ok(value);
            }
        }
        Err(RawDecodeError::new("invalid varint"))
    }

    #[inline]
    pub fn read_key(&mut self) -> RawDecodeResult<(u32, WireType)> {
        let key = self.read_varint()?;
        if key > u64::from(u32::MAX) {
            return Err(RawDecodeError::new(format!("invalid key value: {key}")));
        }
        let wire_type = WireType::try_from(key & 0x07)?;
        let tag = key as u32 >> 3;
        if tag == 0 {
            return Err(RawDecodeError::new("invalid tag value: 0"));
        }
        Ok((tag, wire_type))
    }

    #[inline]
    pub fn read_len_delimited(&mut self) -> RawDecodeResult<&'a [u8]> {
        let len = self.read_varint()?;
        let len = usize::try_from(len)
            .map_err(|_| RawDecodeError::new("length delimiter exceeds maximum usize value"))?;
        if len > self.remaining() {
            return Err(RawDecodeError::new("buffer underflow"));
        }
        let start = self.pos;
        self.pos += len;
        Ok(&self.buf[start..self.pos])
    }

    pub fn skip_field(
        &mut self,
        wire_type: WireType,
        tag: u32,
        remaining_depth: usize,
    ) -> RawDecodeResult<()> {
        if remaining_depth == 0 {
            return Err(RawDecodeError::new("recursion limit reached"));
        }
        match wire_type {
            WireType::Varint => {
                self.read_varint()?;
            }
            WireType::SixtyFourBit => self.skip_bytes(8)?,
            WireType::LengthDelimited => {
                let len = self.read_varint()?;
                let len = usize::try_from(len).map_err(|_| {
                    RawDecodeError::new("length delimiter exceeds maximum usize value")
                })?;
                self.skip_bytes(len)?;
            }
            WireType::StartGroup => loop {
                let (inner_tag, inner_wire_type) = self.read_key()?;
                if inner_wire_type == WireType::EndGroup {
                    if inner_tag != tag {
                        return Err(RawDecodeError::new("unexpected end group tag"));
                    }
                    break;
                }
                let nested_depth = enter_nested_message(remaining_depth)?;
                self.skip_field(inner_wire_type, inner_tag, nested_depth)?;
            },
            WireType::EndGroup => {
                return Err(RawDecodeError::new("unexpected end group tag"));
            }
            WireType::ThirtyTwoBit => self.skip_bytes(4)?,
        }
        Ok(())
    }

    #[inline]
    fn skip_bytes(&mut self, len: usize) -> RawDecodeResult<()> {
        if len > self.remaining() {
            return Err(RawDecodeError::new("buffer underflow"));
        }
        self.pos += len;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_matches_prost_boundaries_and_rejects_overflow() {
        let mut values = vec![0, 1, 127, 128, u64::MAX - 1, u64::MAX];
        for shift in 1..64 {
            let p = 1u64 << shift;
            values.extend([p - 1, p, p + 1]);
        }
        for value in values {
            let mut encoded = Vec::new();
            prost::encoding::encode_varint(value, &mut encoded);
            let mut cursor = WireCursor::new(&encoded);
            assert_eq!(cursor.read_varint().unwrap(), value, "value={value}");
            assert!(cursor.is_empty());
            assert_eq!(encoded.len(), varint_len(value));
        }

        let mut too_long = vec![0x80; 11];
        too_long[10] = 0;
        assert!(WireCursor::new(&too_long).read_varint().is_err());
        let overflow = [0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02];
        assert!(WireCursor::new(&overflow).read_varint().is_err());
        assert!(WireCursor::new(&[0x80]).read_varint().is_err());
    }

    #[test]
    fn skips_all_wire_types_and_nested_groups() {
        let bytes = [
            0x08, 0x96, 0x01, // field 1 varint
            0x11, 1, 2, 3, 4, 5, 6, 7, 8, // field 2 fixed64
            0x1a, 3, b'a', b'b', b'c', // field 3 bytes
            0x23, 0x28, 1, 0x24, // field 4 group { field 5 varint }
            0x2d, 1, 2, 3, 4, // field 5 fixed32
        ];
        let mut cursor = WireCursor::new(&bytes);
        assert_eq!(cursor.read_key().unwrap(), (1, WireType::Varint));
        cursor.skip_field(WireType::Varint, 1, 100).unwrap();
        assert_eq!(cursor.read_key().unwrap(), (2, WireType::SixtyFourBit));
        cursor.skip_field(WireType::SixtyFourBit, 2, 100).unwrap();
        assert_eq!(cursor.read_key().unwrap(), (3, WireType::LengthDelimited));
        cursor
            .skip_field(WireType::LengthDelimited, 3, 100)
            .unwrap();
        assert_eq!(cursor.read_key().unwrap(), (4, WireType::StartGroup));
        cursor.skip_field(WireType::StartGroup, 4, 100).unwrap();
        assert_eq!(cursor.read_key().unwrap(), (5, WireType::ThirtyTwoBit));
        cursor.skip_field(WireType::ThirtyTwoBit, 5, 100).unwrap();
        assert!(cursor.is_empty());
        assert!(WireCursor::new(&[0x1a, 5, b'a'])
            .read_len_delimited()
            .is_err());
    }
}
