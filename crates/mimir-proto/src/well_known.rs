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

/// Encode/decode a non-nullable gogoproto `stdtime` field with presence semantics.
///
/// Go's generated code always emits required stdtime fields. A missing field
/// therefore means Go's zero `time.Time` (year 1), while an explicitly present
/// but empty Timestamp message means the Unix epoch.
pub fn merge_go_stdtime(
    wire_type: prost::encoding::WireType,
    field: &mut GoTimestamp,
    buf: &mut impl bytes::Buf,
) -> Result<(), prost::DecodeError> {
    if wire_type != prost::encoding::WireType::LengthDelimited {
        return Err(prost::DecodeError::new("invalid wire type for stdtime"));
    }
    let len = prost::encoding::decode_varint(buf)? as usize;
    if len > buf.remaining() {
        return Err(prost::DecodeError::new("buffer underflow"));
    }
    let mut bytes = buf.copy_to_bytes(len);
    let mut decoded = GoTimestamp::UNIX_EPOCH;
    decoded.merge(&mut bytes)?;
    *field = decoded;
    Ok(())
}

/// Implement `prost::Message` for a parent struct containing non-nullable
/// gogoproto `stdtime` fields. `timestamp` fields default to Go year-1 and use
/// `merge_go_stdtime` so explicit empty messages stay distinct from omission.
#[macro_export]
macro_rules! go_stdtime_message {
    ($name:ident { $($field:ident : $kind:ident = $tag:literal),* $(,)? }) => {
        impl ::core::default::Default for $name {
            fn default() -> Self {
                Self {
                    $($field: $crate::go_stdtime_message!(@default $kind),)*
                }
            }
        }
        impl ::core::fmt::Debug for $name {
            fn fmt(&self, f: &mut ::core::fmt::Formatter<'_>) -> ::core::fmt::Result {
                f.debug_struct(stringify!($name)).finish_non_exhaustive()
            }
        }
        impl prost::Message for $name {
            fn encode_raw(&self, buf: &mut impl prost::bytes::BufMut) {
                $(
                    $crate::go_stdtime_message!(@encode self.$field, $kind, $tag, buf);
                )*
            }
            fn merge_field(
                &mut self,
                tag: u32,
                wire_type: prost::encoding::WireType,
                buf: &mut impl prost::bytes::Buf,
                ctx: prost::encoding::DecodeContext,
            ) -> Result<(), prost::DecodeError> {
                match tag {
                    $(
                        $tag => $crate::go_stdtime_message!(@merge self.$field, $kind, wire_type, buf, ctx),
                    )*
                    _ => prost::encoding::skip_field(wire_type, tag, buf, ctx),
                }
            }
            fn encoded_len(&self) -> usize {
                0 $(+ $crate::go_stdtime_message!(@len self.$field, $kind, $tag))*
            }
            fn clear(&mut self) {
                *self = Self::default();
            }
        }
    };
    (@default timestamp) => { $crate::well_known::GoTimestamp::GO_ZERO };
    (@default $kind:ident) => { ::core::default::Default::default() };
    (@encode $field:expr, str, $tag:literal, $buf:expr) => {
        if !$field.is_empty() {
            prost::encoding::string::encode($tag, &$field, $buf);
        }
    };
    (@encode $field:expr, bool, $tag:literal, $buf:expr) => {
        if $field {
            prost::encoding::bool::encode($tag, &$field, $buf);
        }
    };
    (@encode $field:expr, double, $tag:literal, $buf:expr) => {
        if $field != 0.0 {
            prost::encoding::double::encode($tag, &$field, $buf);
        }
    };
    (@encode $field:expr, msg, $tag:literal, $buf:expr) => {
        prost::encoding::message::encode($tag, &$field, $buf);
    };
    (@encode $field:expr, timestamp, $tag:literal, $buf:expr) => {
        prost::encoding::message::encode($tag, &$field, $buf);
    };
    (@encode $field:expr, opt, $tag:literal, $buf:expr) => {
        if let Some(value) = &$field {
            prost::encoding::message::encode($tag, value, $buf);
        }
    };
    (@encode $field:expr, rep, $tag:literal, $buf:expr) => {
        for value in &$field {
            prost::encoding::message::encode($tag, value, $buf);
        }
    };
    (@merge $field:expr, str, $wire:expr, $buf:expr, $ctx:expr) => {
        prost::encoding::string::merge($wire, &mut $field, $buf, $ctx)
    };
    (@merge $field:expr, bool, $wire:expr, $buf:expr, $ctx:expr) => {
        prost::encoding::bool::merge($wire, &mut $field, $buf, $ctx)
    };
    (@merge $field:expr, double, $wire:expr, $buf:expr, $ctx:expr) => {
        prost::encoding::double::merge($wire, &mut $field, $buf, $ctx)
    };
    (@merge $field:expr, msg, $wire:expr, $buf:expr, $ctx:expr) => {
        prost::encoding::message::merge($wire, &mut $field, $buf, $ctx)
    };
    (@merge $field:expr, timestamp, $wire:expr, $buf:expr, $ctx:expr) => {
        $crate::well_known::merge_go_stdtime($wire, &mut $field, $buf)
    };
    (@merge $field:expr, opt, $wire:expr, $buf:expr, $ctx:expr) => {
        prost::encoding::message::merge(
            $wire,
            $field.get_or_insert_with(::core::default::Default::default),
            $buf,
            $ctx,
        )
    };
    (@merge $field:expr, rep, $wire:expr, $buf:expr, $ctx:expr) => {
        prost::encoding::message::merge_repeated($wire, &mut $field, $buf, $ctx)
    };
    (@len $field:expr, str, $tag:literal) => {
        if $field.is_empty() { 0 } else { prost::encoding::string::encoded_len($tag, &$field) }
    };
    (@len $field:expr, bool, $tag:literal) => {
        if $field { prost::encoding::bool::encoded_len($tag, &$field) } else { 0 }
    };
    (@len $field:expr, double, $tag:literal) => {
        if $field != 0.0 { prost::encoding::double::encoded_len($tag, &$field) } else { 0 }
    };
    (@len $field:expr, msg, $tag:literal) => {
        prost::encoding::message::encoded_len($tag, &$field)
    };
    (@len $field:expr, timestamp, $tag:literal) => {
        prost::encoding::message::encoded_len($tag, &$field)
    };
    (@len $field:expr, opt, $tag:literal) => {
        $field.as_ref().map_or(0, |value| prost::encoding::message::encoded_len($tag, value))
    };
    (@len $field:expr, rep, $tag:literal) => {
        prost::encoding::message::encoded_len_repeated($tag, &$field)
    };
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
        assert_eq!(GoTimestamp::default(), GoTimestamp::UNIX_EPOCH);
        assert_eq!(GoTimestamp::from_unix_seconds(0, 0).seconds(), 0);
        let unix = GoTimestamp::decode(&[][..]).unwrap();
        assert_eq!(unix, GoTimestamp::UNIX_EPOCH);
        let nanos_only = GoTimestamp::decode(&[0x10, 0x01][..]).unwrap();
        assert_eq!(nanos_only, GoTimestamp::from_unix_seconds(0, 1));
    }

    #[test]
    fn subquery_details_timestamp_is_nullable() {
        use crate::streamingpromqlpb::core::SubqueryDetails;
        let omitted = SubqueryDetails {
            offset: crate::well_known::GoDuration::default(),
            ..Default::default()
        };
        assert_eq!(omitted.timestamp, None);
        let wire = omitted.encode_to_vec();
        assert!(
            !wire.starts_with(&[0x0a]),
            "omitted timestamp must not be written: {wire:?}"
        );
        let decoded = SubqueryDetails::decode(wire.as_slice()).unwrap();
        assert_eq!(decoded.timestamp, None);
        assert_eq!(decoded.encode_to_vec(), wire);

        let decoded = SubqueryDetails::decode(&[][..]).unwrap();
        assert_eq!(decoded.timestamp, None, "missing field must not become year 1");

        let epoch = SubqueryDetails::decode(&[0x0a, 0x00][..]).unwrap();
        assert_eq!(epoch.timestamp, Some(GoTimestamp::UNIX_EPOCH));
        let at = SubqueryDetails {
            timestamp: Some(GoTimestamp::from_unix_seconds(1_700_000_000, 5)),
            ..Default::default()
        };
        let back = SubqueryDetails::decode(at.encode_to_vec().as_slice()).unwrap();
        assert_eq!(back.timestamp, at.timestamp);

        let alert = crate::rulerpb::AlertStateDesc::decode(&[][..]).unwrap();
        assert!(alert.active_at.is_go_zero(), "ruler stdtime stays non-nullable");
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
