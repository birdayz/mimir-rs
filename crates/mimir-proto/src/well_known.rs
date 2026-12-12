//! Helpers for gogoproto `stdtime` / `stdduration` well-known types.
//!
//! Ported from github.com/gogo/protobuf/types/timestamp_gogo.go and
//! github.com/gogo/protobuf/types/duration_gogo.go.

use prost::Message;

/// A `google.protobuf.Duration` whose Rust representation is nanoseconds.
///
/// The Go counterpart is `time.Duration` with `gogoproto.stdduration`.
/// Encoding always emits the field, including zero, matching gogo's
/// `StdDurationMarshalTo` call sites in generated code.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GoDuration(pub i64);

/// A `google.protobuf.Timestamp` whose Rust representation is Unix nanoseconds.
///
/// The Go counterpart is `time.Time` with `gogoproto.stdtime`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct GoTimestamp(pub i64);

impl Message for GoDuration {
    fn encode_raw(&self, buf: &mut impl bytes::BufMut) {
        let d = self.0;
        let seconds = d / 1_000_000_000;
        let nanos = (d % 1_000_000_000) as i32;
        if seconds != 0 {
            prost::encoding::int64::encode(1, &seconds, buf);
        }
        if nanos != 0 {
            prost::encoding::int32::encode(2, &nanos, buf);
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut impl bytes::Buf,
        ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError> {
        let mut seconds = self.0 / 1_000_000_000;
        let mut nanos = (self.0 % 1_000_000_000) as i32;
        match tag {
            1 => prost::encoding::int64::merge(wire_type, &mut seconds, buf, ctx)?,
            2 => prost::encoding::int32::merge(wire_type, &mut nanos, buf, ctx)?,
            _ => prost::encoding::skip_field(wire_type, tag, buf, ctx)?,
        }
        self.0 = seconds
            .checked_mul(1_000_000_000)
            .and_then(|v| v.checked_add(i64::from(nanos)))
            .ok_or_else(|| prost::DecodeError::new("duration out of range"))?;
        Ok(())
    }

    fn encoded_len(&self) -> usize {
        let d = self.0;
        let seconds = d / 1_000_000_000;
        let nanos = (d % 1_000_000_000) as i32;
        (if seconds != 0 {
            prost::encoding::int64::encoded_len(1, &seconds)
        } else {
            0
        }) + (if nanos != 0 {
            prost::encoding::int32::encoded_len(2, &nanos)
        } else {
            0
        })
    }

    fn clear(&mut self) {
        self.0 = 0;
    }
}

impl Message for GoTimestamp {
    fn encode_raw(&self, buf: &mut impl bytes::BufMut) {
        let secs = self.0.div_euclid(1_000_000_000);
        let nanos = self.0.rem_euclid(1_000_000_000) as i32;
        if secs != 0 {
            prost::encoding::int64::encode(1, &secs, buf);
        }
        if nanos != 0 {
            prost::encoding::int32::encode(2, &nanos, buf);
        }
    }

    fn merge_field(
        &mut self,
        tag: u32,
        wire_type: prost::encoding::WireType,
        buf: &mut impl bytes::Buf,
        ctx: prost::encoding::DecodeContext,
    ) -> Result<(), prost::DecodeError> {
        let mut seconds = self.0.div_euclid(1_000_000_000);
        let mut nanos = self.0.rem_euclid(1_000_000_000) as i32;
        match tag {
            1 => prost::encoding::int64::merge(wire_type, &mut seconds, buf, ctx)?,
            2 => prost::encoding::int32::merge(wire_type, &mut nanos, buf, ctx)?,
            _ => prost::encoding::skip_field(wire_type, tag, buf, ctx)?,
        }
        self.0 = seconds
            .checked_mul(1_000_000_000)
            .and_then(|v| v.checked_add(i64::from(nanos)))
            .ok_or_else(|| prost::DecodeError::new("timestamp out of range"))?;
        Ok(())
    }

    fn encoded_len(&self) -> usize {
        let secs = self.0.div_euclid(1_000_000_000);
        let nanos = self.0.rem_euclid(1_000_000_000) as i32;
        (if secs != 0 {
            prost::encoding::int64::encoded_len(1, &secs)
        } else {
            0
        }) + (if nanos != 0 {
            prost::encoding::int32::encoded_len(2, &nanos)
        } else {
            0
        })
    }

    fn clear(&mut self) {
        self.0 = 0;
    }
}

pub fn duration_from_nanos(d: i64) -> prost_types::Duration {
    prost_types::Duration {
        seconds: d / 1_000_000_000,
        nanos: (d % 1_000_000_000) as i32,
    }
}

pub fn duration_to_nanos(d: &prost_types::Duration) -> Option<i64> {
    d.seconds
        .checked_mul(1_000_000_000)
        .and_then(|v| v.checked_add(i64::from(d.nanos)))
}

pub fn timestamp_from_unix_nanos(t: i64) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: t.div_euclid(1_000_000_000),
        nanos: t.rem_euclid(1_000_000_000) as i32,
    }
}

pub fn timestamp_to_unix_nanos(t: &prost_types::Timestamp) -> Option<i64> {
    t.seconds
        .checked_mul(1_000_000_000)
        .and_then(|v| v.checked_add(i64::from(t.nanos)))
}
