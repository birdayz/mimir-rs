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

#[cold]
#[inline(never)]
fn invalid_tag_value(tag: u32) -> RawDecodeError {
    RawDecodeError::new(format!("invalid tag value: {tag}"))
}

#[cold]
#[inline(never)]
fn invalid_wire_type_value(value: u64) -> RawDecodeError {
    RawDecodeError::new(format!("invalid wire type value: {value}"))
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

    #[inline(always)]
    pub fn read_varint(&mut self) -> RawDecodeResult<u64> {
        let Some(&first) = self.buf.get(self.pos) else {
            return Err(RawDecodeError::new("invalid varint"));
        };
        if first < 0x80 {
            self.pos += 1;
            return Ok(u64::from(first));
        }
        self.read_varint_slow()
    }

    #[cold]
    #[inline(never)]
    fn read_varint_slow(&mut self) -> RawDecodeResult<u64> {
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

    /// Reads a protobuf field key. Protobuf tags below 16 fit in one byte; the overwhelmingly
    /// common case is handled here without constructing the generic varint loop or formatting
    /// the error paths.
    #[inline(always)]
    pub fn read_key(&mut self) -> RawDecodeResult<(u32, WireType)> {
        let Some(&first) = self.buf.get(self.pos) else {
            return Err(RawDecodeError::new("invalid varint"));
        };
        if first < 0x80 {
            self.pos += 1;
            let key = u32::from(first);
            let tag = key >> 3;
            let wire_type = match key & 0x07 {
                0 => WireType::Varint,
                1 => WireType::SixtyFourBit,
                2 => WireType::LengthDelimited,
                3 => WireType::StartGroup,
                4 => WireType::EndGroup,
                5 => WireType::ThirtyTwoBit,
                other => return Err(invalid_wire_type_value(u64::from(other))),
            };
            if tag == 0 {
                return Err(invalid_tag_value(0));
            }
            return Ok((tag, wire_type));
        }
        self.read_key_slow()
    }

    #[cold]
    #[inline(never)]
    fn read_key_slow(&mut self) -> RawDecodeResult<(u32, WireType)> {
        let key = self.read_varint()?;
        if key > u64::from(u32::MAX) {
            return Err(RawDecodeError::new(format!("invalid key value: {key}")));
        }
        let wire_type = WireType::try_from(key & 0x07)?;
        let tag = key as u32 >> 3;
        if tag == 0 {
            return Err(invalid_tag_value(0));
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
    fn read_key_fast_path_matches_generic_varint_for_single_byte_tags() {
        for key in 1u8..0x80 {
            let bytes = [key];
            let mut fast = WireCursor::new(&bytes);
            let mut slow = WireCursor::new(&bytes);
            let expected = (|| {
                let key = slow.read_varint()?;
                let wire_type = WireType::try_from(key & 0x07)?;
                let tag = key as u32 >> 3;
                if tag == 0 {
                    return Err(RawDecodeError::new("invalid tag value: 0"));
                }
                Ok((tag, wire_type))
            })();
            assert_eq!(fast.read_key(), expected, "key byte {key:#x}");
            assert_eq!(fast.remaining(), 0, "key byte {key:#x}");
        }
    }

    #[test]
    fn read_key_handles_one_byte_multi_byte_field_zero_invalid_and_truncated_keys() {
        // One-byte tags, every valid wire type.
        for (key, tag, expected) in [
            (0x08, 1, WireType::Varint),
            (0x09, 1, WireType::SixtyFourBit),
            (0x0a, 1, WireType::LengthDelimited),
            (0x0b, 1, WireType::StartGroup),
            (0x0c, 1, WireType::EndGroup),
            (0x0d, 1, WireType::ThirtyTwoBit),
            (0x7d, 15, WireType::ThirtyTwoBit),
        ] {
            let bytes = [key];
            let mut cursor = WireCursor::new(&bytes);
            assert_eq!(cursor.read_key().unwrap(), (tag, expected), "key={key:#x}");
            assert!(cursor.is_empty());
        }

        // Multi-byte varint keys: field 16 (wire type 2 => 0x82 0x01) and a large field.
        let mut cursor = WireCursor::new(&[0x82, 0x01]);
        assert_eq!(cursor.read_key().unwrap(), (16, WireType::LengthDelimited));
        assert!(cursor.is_empty());
        let max_valid_key = u64::from(!7u32);
        let mut encoded = Vec::new();
        prost::encoding::encode_varint(max_valid_key, &mut encoded);
        let mut cursor = WireCursor::new(&encoded);
        assert_eq!(cursor.read_key().unwrap(), (0x1fff_ffff, WireType::Varint));
        assert!(cursor.is_empty());

        // Field zero is invalid for both the one-byte and multi-byte forms.
        for bytes in [&[0x00][..], &[0x80, 0x00][..]] {
            let mut cursor = WireCursor::new(bytes);
            let err = cursor.read_key().unwrap_err();
            assert_eq!(err.to_string(), "invalid tag value: 0", "bytes={bytes:?}");
        }

        // Invalid wire types 6 and 7 in one-byte keys.
        for key in [0x06, 0x07, 0x0e, 0x0f] {
            let bytes = [key];
            let mut cursor = WireCursor::new(&bytes);
            assert!(cursor.read_key().is_err(), "key={key:#x}");
            assert!(cursor.is_empty(), "errored key must still be consumed");
        }
        // A high-bit multi-byte key that is truncated before the varint completes.
        for (bytes, expected) in [
            (&[0x86][..], "invalid varint"),
            (&[0x87, 0x01][..], "invalid wire type value: 7"),
        ] {
            let mut cursor = WireCursor::new(bytes);
            assert_eq!(cursor.read_key().unwrap_err().to_string(), expected);
        }
        let bytes = [0x06];
        let mut cursor = WireCursor::new(&bytes);
        let err = cursor.read_key().unwrap_err();
        assert_eq!(err.to_string(), "invalid wire type value: 6");
        let bytes = [0x07];
        let mut cursor = WireCursor::new(&bytes);
        let err = cursor.read_key().unwrap_err();
        assert_eq!(err.to_string(), "invalid wire type value: 7");

        // Truncated multi-byte varint and an empty buffer both fail without panicking.
        for bytes in [&[][..], &[0x80][..], &[0x80, 0x80][..]] {
            let mut cursor = WireCursor::new(bytes);
            let err = cursor.read_key().unwrap_err();
            assert_eq!(err.to_string(), "invalid varint", "bytes={bytes:?}");
        }

        // Key varint overflow and u32-overflow handling.
        let mut cursor =
            WireCursor::new(&[0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x02]);
        assert!(cursor.read_key().is_err());
        let mut encoded = Vec::new();
        prost::encoding::encode_varint(u64::from(u32::MAX) + 1, &mut encoded);
        let mut cursor = WireCursor::new(&encoded);
        let err = cursor.read_key().unwrap_err();
        assert_eq!(
            err.to_string(),
            format!("invalid key value: {}", u64::from(u32::MAX) + 1)
        );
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
