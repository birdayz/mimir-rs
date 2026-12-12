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

/// Unix nanoseconds for Go's zero `time.Time` (year 1, UTC).
pub const GO_ZERO_UNIX_NANOS: i128 = -62_135_596_800_i128 * 1_000_000_000;

/// A `google.protobuf.Timestamp` whose Rust representation is Unix nanoseconds.
///
/// The Go counterpart is `time.Time` with `gogoproto.stdtime`. The i128
/// representation covers every protobuf-valid timestamp, including Go's year-1
/// zero time, which does not fit in an i64 nanosecond count. `go_zero` keeps
/// Go's zero `time.Time` distinct from an explicitly set Unix-epoch instant so
/// required stdtime fields marshal like gogo/protobuf.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GoTimestamp {
    pub nanos_since_unix_epoch: i128,
    pub go_zero: bool,
}

impl GoTimestamp {
    pub const GO_ZERO: Self = Self {
        nanos_since_unix_epoch: GO_ZERO_UNIX_NANOS,
        go_zero: true,
    };
    pub const UNIX_EPOCH: Self = Self {
        nanos_since_unix_epoch: 0,
        go_zero: false,
    };

    pub fn from_unix_seconds(seconds: i64, nanos: i32) -> Self {
        Self {
            nanos_since_unix_epoch: i128::from(seconds) * 1_000_000_000 + i128::from(nanos),
            go_zero: false,
        }
    }

    pub fn seconds(&self) -> i64 {
        let seconds = self.nanos_since_unix_epoch.div_euclid(1_000_000_000);
        if seconds > i128::from(i64::MAX) {
            i64::MAX
        } else if seconds < i128::from(i64::MIN) {
            i64::MIN
        } else {
            seconds as i64
        }
    }

    pub fn nanos(&self) -> i32 {
        self.nanos_since_unix_epoch.rem_euclid(1_000_000_000) as i32
    }

    pub fn is_go_zero(&self) -> bool {
        self.go_zero
    }
}

impl From<i128> for GoTimestamp {
    fn from(nanos: i128) -> Self {
        Self {
            nanos_since_unix_epoch: nanos,
            go_zero: false,
        }
    }
}

impl Default for GoTimestamp {
    fn default() -> Self {
        Self::UNIX_EPOCH
    }
}

impl Message for GoTimestamp {
    fn encode_raw(&self, buf: &mut impl bytes::BufMut) {
        let secs = self.seconds();
        let nanos = self.nanos();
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
        let mut seconds = self.seconds();
        let mut nanos = self.nanos();
        match tag {
            1 => prost::encoding::int64::merge(wire_type, &mut seconds, buf, ctx)?,
            2 => prost::encoding::int32::merge(wire_type, &mut nanos, buf, ctx)?,
            _ => prost::encoding::skip_field(wire_type, tag, buf, ctx)?,
        }
        self.nanos_since_unix_epoch = i128::from(seconds) * 1_000_000_000 + i128::from(nanos);
        self.go_zero = seconds == -62_135_596_800 && nanos == 0;
        Ok(())
    }

    fn encoded_len(&self) -> usize {
        let secs = self.seconds();
        let nanos = self.nanos();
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
        *self = Self::UNIX_EPOCH;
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
    GoTimestamp::from(i128::from(t)).as_prost_timestamp()
}

impl GoTimestamp {
    pub fn as_prost_timestamp(&self) -> prost_types::Timestamp {
        prost_types::Timestamp {
            seconds: self.seconds(),
            nanos: self.nanos(),
        }
    }
}

pub fn timestamp_to_unix_nanos(t: &prost_types::Timestamp) -> Option<i64> {
    t.seconds
        .checked_mul(1_000_000_000)
        .and_then(|v| v.checked_add(i64::from(t.nanos)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_timestamp_defaults_to_unix_epoch() {
        let decoded = GoTimestamp::decode(&[][..]).unwrap();
        assert_eq!(decoded, GoTimestamp::UNIX_EPOCH);
        assert_eq!(decoded.seconds(), 0);
        assert_eq!(decoded.nanos(), 0);
    }

    #[test]
    fn go_zero_timestamp_roundtrips_year_one() {
        let zero = GoTimestamp::GO_ZERO;
        assert_eq!(zero.seconds(), -62_135_596_800);
        assert_eq!(zero.nanos(), 0);
        let mut buf = Vec::new();
        zero.encode(&mut buf).unwrap();
        assert_eq!(
            buf,
            vec![0x08, 0x80, 0x92, 0xb8, 0xc3, 0x98, 0xfe, 0xff, 0xff, 0xff, 0x01]
        );
        let decoded = GoTimestamp::decode(buf.as_slice()).unwrap();
        assert_eq!(decoded.seconds(), -62_135_596_800);
        assert_eq!(decoded.nanos(), 0);
        assert!(decoded.go_zero);
        assert_eq!(
            GoTimestamp::from_unix_seconds(-62_135_596_800, 0),
            GoTimestamp::from_unix_seconds(-62_135_596_800, 0)
        );
        assert_eq!(GoTimestamp::default(), GoTimestamp::UNIX_EPOCH);
        assert_eq!(GoTimestamp::from_unix_seconds(0, 0).seconds(), 0);
        let unix = GoTimestamp::decode(&[][..]).unwrap();
        assert_eq!(unix, GoTimestamp::UNIX_EPOCH);
        let nanos_only = GoTimestamp::decode(&[0x10, 0x01][..]).unwrap();
        assert_eq!(nanos_only, GoTimestamp::from_unix_seconds(0, 1));
    }

    #[test]
    fn resolved_at_can_use_explicit_go_zero_time() {
        let alert = crate::rulerpb::AlertStateDesc {
            resolved_at: GoTimestamp::GO_ZERO,
            ..Default::default()
        };
        assert_eq!(alert.resolved_at.seconds(), -62_135_596_800);
        assert_eq!(alert.resolved_at.nanos(), 0);
        assert!(alert.resolved_at.is_go_zero());
    }
}
