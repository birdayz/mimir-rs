//! Differential tests for W7E whole-span UTF-8 label-span decode paths.

use bytes::Bytes;
use mimir_proto::prost::encoding::{encode_key, encode_varint, WireType as ProstWireType};
use mimir_proto::prost::Message;
use mimir_proto::query_stream_dec::RawQueryStreamFrame;
use mimir_proto::storepb;
use mimir_proto::storepb_dec::RawSeriesResponse;
use rand::{Rng, SeedableRng};

fn ld(field: u32, payload: &[u8], out: &mut Vec<u8>) {
    encode_key(field, ProstWireType::LengthDelimited, out);
    encode_varint(payload.len() as u64, out);
    out.extend_from_slice(payload);
}

fn vi(field: u32, value: u64, out: &mut Vec<u8>) {
    encode_key(field, ProstWireType::Varint, out);
    encode_varint(value, out);
}

const UTF8_INVALID: &str = "invalid string value: data is not UTF-8 encoded";
type BytePairs = Vec<Vec<(Vec<u8>, Vec<u8>)>>;

#[derive(Clone)]
struct FuzzLabel {
    name: Vec<u8>,
    value: Vec<u8>,
    repeated_name: Option<Vec<u8>>,
    prefix_unknown: Vec<u8>,
    suffix_unknown: Vec<u8>,
}

fn random_bytes(rng: &mut rand::rngs::StdRng, len: usize) -> Vec<u8> {
    let alphabet: &[&[u8]] = &[
        b"a",
        b"Z",
        b"0",
        "é".as_bytes(),
        "€".as_bytes(),
        "🦀".as_bytes(),
        b"-",
        b"_",
    ];
    let mut out = Vec::with_capacity(len);
    while out.len() < len {
        let part = alphabet[rng.gen_range(0..alphabet.len())];
        if out.len() + part.len() > len {
            break;
        }
        out.extend_from_slice(part);
    }
    while out.len() < len {
        out.push(b'a');
    }
    out
}

fn make_fuzz_label(rng: &mut rand::rngs::StdRng, long: bool) -> FuzzLabel {
    let name_len = rng.gen_range(0..=14);
    let name = random_bytes(rng, name_len);
    let value_len = if long {
        [127, 128, 200, 300][rng.gen_range(0..4)]
    } else {
        rng.gen_range(0..=42)
    };
    let value = random_bytes(rng, value_len);
    let repeated_name = if rng.gen_range(0..4) == 0 {
        let len = rng.gen_range(0..=12);
        Some(random_bytes(rng, len))
    } else {
        None
    };
    let mut prefix_unknown = Vec::new();
    if rng.gen_range(0..3) == 0 {
        let len = rng.gen_range(0..=5);
        ld(16, &random_bytes(rng, len), &mut prefix_unknown);
    }
    let mut suffix_unknown = Vec::new();
    if rng.gen_range(0..3) == 0 {
        let value = rng.gen_range(0..=300);
        vi(17, value, &mut suffix_unknown);
    }
    FuzzLabel {
        name,
        value,
        repeated_name,
        prefix_unknown,
        suffix_unknown,
    }
}

fn fuzz_label_payload(label: &FuzzLabel) -> Vec<u8> {
    let mut out = Vec::new();
    if let Some(first) = &label.repeated_name {
        ld(1, first, &mut out);
    }
    out.extend_from_slice(&label.prefix_unknown);
    ld(1, &label.name, &mut out);
    ld(2, &label.value, &mut out);
    out.extend_from_slice(&label.suffix_unknown);
    out
}

fn store_fuzz_frame(labels_per_series: &[Vec<FuzzLabel>]) -> Vec<u8> {
    let mut batch = Vec::new();
    for labels in labels_per_series {
        let mut series = Vec::new();
        for label in labels {
            ld(1, &fuzz_label_payload(label), &mut series);
        }
        ld(1, &series, &mut batch);
    }
    vi(2, 1, &mut batch);
    let mut frame = Vec::new();
    ld(5, &batch, &mut frame);
    frame
}

fn query_fuzz_frame(labels_per_series: &[Vec<FuzzLabel>]) -> Vec<u8> {
    let mut frame = Vec::new();
    for labels in labels_per_series {
        let mut series = Vec::new();
        for label in labels {
            ld(1, &fuzz_label_payload(label), &mut series);
        }
        vi(2, 3, &mut series);
        ld(3, &series, &mut frame);
    }
    vi(4, 1, &mut frame);
    frame
}

fn legacy_store_pairs(batch_payload: &[u8]) -> Result<BytePairs, String> {
    let mut pairs = Vec::new();
    let mut ranges = Vec::new();
    RawSeriesResponse::decode_all_series_pairs_from_batch_payload(
        batch_payload,
        &mut pairs,
        &mut ranges,
    )
    .map_err(|err| err.to_string())?;
    Ok(ranges
        .into_iter()
        .map(|range| {
            pairs[range]
                .iter()
                .map(|(name, value)| (name.as_bytes().to_vec(), value.as_bytes().to_vec()))
                .collect()
        })
        .collect())
}

fn raw_store_pairs(raw: &RawSeriesResponse) -> Result<BytePairs, String> {
    let mut pairs = Vec::new();
    let mut ranges = Vec::new();
    raw.decode_all_series_pairs(&mut pairs, &mut ranges)
        .map_err(|err| err.to_string())?;
    Ok(ranges
        .into_iter()
        .map(|range| {
            pairs[range]
                .iter()
                .map(|(name, value)| (name.as_bytes().to_vec(), value.as_bytes().to_vec()))
                .collect()
        })
        .collect())
}

fn legacy_query_pairs(frame: &[u8]) -> Result<BytePairs, String> {
    let mut cursor = mimir_proto::raw_wire::WireCursor::new(frame);
    let mut out = Vec::new();
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key().map_err(|err| err.to_string())?;
        match tag {
            3 => {
                mimir_proto::raw_wire::check_field_wire_type(
                    tag,
                    wire_type,
                    mimir_proto::raw_wire::WireType::LengthDelimited,
                )
                .map_err(|err| err.to_string())?;
                let payload = cursor.read_len_delimited().map_err(|err| err.to_string())?;
                out.push(legacy_query_series(payload)?);
            }
            _ => cursor
                .skip_field(wire_type, tag, mimir_proto::raw_wire::RECURSION_LIMIT)
                .map_err(|err| err.to_string())?,
        }
    }
    Ok(out)
}

#[allow(clippy::type_complexity)]
fn legacy_query_series(payload: &[u8]) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
    let mut cursor = mimir_proto::raw_wire::WireCursor::new(payload);
    let mut out = Vec::new();
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key().map_err(|err| err.to_string())?;
        match tag {
            1 => {
                mimir_proto::raw_wire::check_field_wire_type(
                    tag,
                    wire_type,
                    mimir_proto::raw_wire::WireType::LengthDelimited,
                )
                .map_err(|err| err.to_string())?;
                let label = cursor.read_len_delimited().map_err(|err| err.to_string())?;
                let (name, value) = legacy_query_label(label).map_err(|err| err.to_string())?;
                out.push((name.to_vec(), value.to_vec()));
            }
            _ => cursor
                .skip_field(wire_type, tag, mimir_proto::raw_wire::RECURSION_LIMIT - 1)
                .map_err(|err| err.to_string())?,
        }
    }
    Ok(out)
}

fn legacy_query_label(payload: &[u8]) -> Result<(&[u8], &[u8]), String> {
    let mut cursor = mimir_proto::raw_wire::WireCursor::new(payload);
    let mut name = &b""[..];
    let mut value = &b""[..];
    while !cursor.is_empty() {
        let (tag, wire_type) = cursor.read_key().map_err(|err| err.to_string())?;
        match tag {
            1 => {
                mimir_proto::raw_wire::check_field_wire_type(
                    tag,
                    wire_type,
                    mimir_proto::raw_wire::WireType::LengthDelimited,
                )
                .map_err(|err| err.to_string())?;
                name = cursor.read_len_delimited().map_err(|err| err.to_string())?;
            }
            2 => {
                mimir_proto::raw_wire::check_field_wire_type(
                    tag,
                    wire_type,
                    mimir_proto::raw_wire::WireType::LengthDelimited,
                )
                .map_err(|err| err.to_string())?;
                value = cursor.read_len_delimited().map_err(|err| err.to_string())?;
            }
            _ => cursor
                .skip_field(wire_type, tag, mimir_proto::raw_wire::RECURSION_LIMIT - 2)
                .map_err(|err| err.to_string())?,
        }
    }
    simdutf8::basic::from_utf8(name)
        .map_err(|_| "invalid UTF-8 in QueryStream label name".to_string())?;
    simdutf8::basic::from_utf8(value)
        .map_err(|_| "invalid UTF-8 in QueryStream label value".to_string())?;
    Ok((name, value))
}

fn raw_query_pairs(raw: &RawQueryStreamFrame) -> Result<BytePairs, String> {
    let mut pairs = Vec::new();
    let mut ranges = Vec::new();
    raw.decode_all_series_pairs(&mut pairs, &mut ranges)
        .map_err(|err| err.to_string())?;
    Ok(ranges
        .into_iter()
        .map(|range| {
            pairs[range]
                .iter()
                .map(|(name, value)| (name.as_bytes().to_vec(), value.as_bytes().to_vec()))
                .collect()
        })
        .collect())
}

#[test]
fn store_series_span_utf8_matches_prost_and_legacy() {
    let mut rng = rand::rngs::StdRng::seed_from_u64(0x7e51_5eed);
    let mut frames_with_long = 0;
    for _ in 0..2_000 {
        let series_count = rng.gen_range(1..=5);
        let mut series = Vec::with_capacity(series_count);
        for _ in 0..series_count {
            let mut labels = Vec::with_capacity(10);
            for _ in 0..10 {
                labels.push(make_fuzz_label(&mut rng, false));
            }
            series.push(labels);
        }
        let frame = store_fuzz_frame(&series);
        let batch_payload = {
            let mut cursor = mimir_proto::raw_wire::WireCursor::new(&frame);
            let (tag, wire_type) = cursor.read_key().unwrap();
            assert_eq!(
                (tag, wire_type),
                (5, mimir_proto::raw_wire::WireType::LengthDelimited)
            );
            cursor.read_len_delimited().unwrap()
        };
        let prost = storepb::SeriesResponse::decode(frame.as_slice());
        let raw = RawSeriesResponse::decode(Bytes::from(frame.clone()));
        match (&prost, &raw) {
            (Ok(prost), Ok(raw)) => {
                assert_eq!(raw.encoded_len(), prost.encoded_len());
                let raw_pairs = raw_store_pairs(raw).unwrap();
                let legacy_pairs = legacy_store_pairs(batch_payload).unwrap();
                assert_eq!(raw_pairs, legacy_pairs);
                for (index, expected) in legacy_pairs.iter().enumerate() {
                    let mut single = Vec::new();
                    raw.decode_series_pairs(index, &mut single).unwrap();
                    let single: Vec<_> = single
                        .into_iter()
                        .map(|(name, value)| (name.as_bytes().to_vec(), value.as_bytes().to_vec()))
                        .collect();
                    assert_eq!(&single, expected);
                }
            }
            (Err(prost_err), Err(raw_err)) => {
                assert_eq!(raw_err.to_string(), UTF8_INVALID);
                assert!(prost_err.to_string().contains("invalid string value"));
            }
            _ => panic!("raw/prost accept mismatch: prost={prost:?} raw={raw:?}"),
        }
        if rng.gen_range(0..10) == 0 {
            frames_with_long += 1;
            let mut series = Vec::with_capacity(series_count);
            for _ in 0..series_count {
                let mut labels = Vec::with_capacity(10);
                for _ in 0..10 {
                    labels.push(make_fuzz_label(&mut rng, true));
                }
                series.push(labels);
            }
            let frame = store_fuzz_frame(&series);
            let batch_payload = {
                let mut cursor = mimir_proto::raw_wire::WireCursor::new(&frame);
                let (_, _) = cursor.read_key().unwrap();
                cursor.read_len_delimited().unwrap()
            };
            let prost = storepb::SeriesResponse::decode(frame.as_slice());
            let raw = RawSeriesResponse::decode(Bytes::from(frame.clone()));
            match (&prost, &raw) {
                (Ok(prost), Ok(raw)) => {
                    assert_eq!(raw.encoded_len(), prost.encoded_len());
                    assert_eq!(
                        raw_store_pairs(raw).unwrap(),
                        legacy_store_pairs(batch_payload).unwrap()
                    );
                }
                (Err(_), Err(_)) => {}
                _ => panic!("raw/prost accept mismatch on long frame"),
            }
        }
    }
    assert!(frames_with_long > 0);
}

#[test]
fn store_series_boundary_miss_rejects_like_prost() {
    let mut label = Vec::new();
    ld(1, b"a\xC3", &mut label);
    label.extend_from_slice(&[0x82, 0x01, 0x00]);
    ld(2, b"v", &mut label);
    let mut series = Vec::new();
    ld(1, &label, &mut series);
    let mut batch = Vec::new();
    ld(1, &series, &mut batch);
    let mut frame = Vec::new();
    ld(5, &batch, &mut frame);
    let expected = storepb::SeriesResponse::decode(frame.as_slice()).unwrap_err();
    assert!(expected.to_string().contains("invalid string value"));
    let err = RawSeriesResponse::decode(Bytes::from(frame)).unwrap_err();
    assert_eq!(err.to_string(), UTF8_INVALID);

    let mut label = Vec::new();
    ld(1, b"n", &mut label);
    ld(2, b"v\xC3", &mut label);
    label.extend_from_slice(&[0x82, 0x01, 0x00]);
    let mut series = Vec::new();
    ld(1, &label, &mut series);
    let mut batch = Vec::new();
    ld(1, &series, &mut batch);
    let mut frame = Vec::new();
    ld(5, &batch, &mut frame);
    assert!(storepb::SeriesResponse::decode(frame.as_slice()).is_err());
    assert_eq!(
        RawSeriesResponse::decode(Bytes::from(frame))
            .unwrap_err()
            .to_string(),
        UTF8_INVALID
    );

    let mut label = Vec::new();
    ld(1, b"bad\xC3", &mut label);
    ld(1, b"good", &mut label);
    ld(2, b"v", &mut label);
    let mut series = Vec::new();
    ld(1, &label, &mut series);
    let mut batch = Vec::new();
    ld(1, &series, &mut batch);
    let mut frame = Vec::new();
    ld(5, &batch, &mut frame);
    assert!(storepb::SeriesResponse::decode(frame.as_slice()).is_err());
    assert_eq!(
        RawSeriesResponse::decode(Bytes::from(frame))
            .unwrap_err()
            .to_string(),
        UTF8_INVALID
    );
}

#[test]
fn query_stream_span_utf8_matches_legacy() {
    let mut rng = rand::rngs::StdRng::seed_from_u64(0x7e51_c0de);
    for _ in 0..2_000 {
        let series_count = rng.gen_range(1..=5);
        let mut series = Vec::with_capacity(series_count);
        for _ in 0..series_count {
            let mut labels = Vec::with_capacity(10);
            for _ in 0..10 {
                let long = rng.gen_range(0..10) == 0;
                labels.push(make_fuzz_label(&mut rng, long));
            }
            series.push(labels);
        }
        let frame = query_fuzz_frame(&series);
        let legacy = legacy_query_pairs(&frame);
        let raw = RawQueryStreamFrame::decode(Bytes::from(frame.clone())).unwrap();
        let actual = raw_query_pairs(&raw);
        match (&legacy, &actual) {
            (Ok(legacy), Ok(actual)) => {
                assert_eq!(actual, legacy);
                for (index, expected) in legacy.iter().enumerate() {
                    let mut single = Vec::new();
                    raw.decode_series_pairs(index, &mut single).unwrap();
                    let single: Vec<_> = single
                        .into_iter()
                        .map(|(name, value)| (name.as_bytes().to_vec(), value.as_bytes().to_vec()))
                        .collect();
                    assert_eq!(&single, expected);
                }
            }
            (Err(legacy), Err(actual)) => assert_eq!(actual, legacy),
            _ => panic!("query span mismatch: legacy={legacy:?} actual={actual:?}"),
        }
    }

    let mut label = Vec::new();
    ld(1, b"a\xC3", &mut label);
    label.extend_from_slice(&[0x82, 0x01, 0x00]);
    ld(2, b"v", &mut label);
    let mut series = Vec::new();
    ld(1, &label, &mut series);
    let mut frame = Vec::new();
    ld(3, &series, &mut frame);
    let raw = RawQueryStreamFrame::decode(Bytes::from(frame.clone())).unwrap();
    assert_eq!(
        raw.decode_all_series_pairs(&mut Vec::new(), &mut Vec::new())
            .unwrap_err()
            .to_string(),
        "invalid UTF-8 in QueryStream label name"
    );
    assert_eq!(
        legacy_query_pairs(&frame).unwrap_err(),
        "invalid UTF-8 in QueryStream label name"
    );
}

#[test]
fn query_stream_label_spans_parallel_to_ranges() {
    let mut rng = rand::rngs::StdRng::seed_from_u64(0x7e51_9a91);
    for _ in 0..1_000 {
        let series_count = rng.gen_range(1..=6);
        let mut series = Vec::with_capacity(series_count);
        for _ in 0..series_count {
            let mut labels = Vec::with_capacity(8);
            for _ in 0..8 {
                labels.push(make_fuzz_label(&mut rng, false));
            }
            series.push(labels);
        }
        let raw = RawQueryStreamFrame::decode(Bytes::from(query_fuzz_frame(&series))).unwrap();
        let parsed = raw.parsed();
        assert_eq!(parsed.label_spans.len(), parsed.label_ranges.len());
        for (span, range) in parsed.label_spans.iter().zip(&parsed.label_ranges) {
            assert!(range.start <= span.name.start);
            assert!(span.name.end <= range.end);
            assert!(range.start <= span.value.start);
            assert!(span.value.end <= range.end);
        }
    }
}
