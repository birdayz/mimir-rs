//! Kafka ingest_storage record serialization & zero-copy deserialization (versions 0, 1, 2).
//!
//! Ported from:
//! - github.com/grafana/mimir/pkg/storage/ingest/version.go
//! - github.com/grafana/mimir/pkg/storage/ingest/writer.go

use std::cell::RefCell;
use std::collections::HashMap as StdHashMap;

use bytes::Bytes;
use mimir_proto::cortexpb;
use mimir_proto::prost::Message;
use mimir_proto::symbols::{
    v2_common_symbol_ref, v2_common_symbols, CommonSymbols, FastSymbolsTable, LATEST_RECORD_VERSION,
    MIN_PREALLOCATED_SYMBOLS_PER_REQUEST, RECORD_VERSION_HEADER_KEY, V2_RECORD_SYMBOL_OFFSET,
};
use mimir_proto::zerocopy::{
    decode_write_request, encode_write_request_rw2_split_raw_bytes, from_write_request_to_rw2,
    BorrowedMetadata, BorrowedWriteRequest, DecodeError, DecodeOptions, EncodeRw2Error, WriteRequestScratch,
};
use thiserror::Error;

pub const PRODUCER_BATCH_MAX_BYTES: usize = 16_000_000;
pub const MAX_PRODUCER_RECORD_DATA_BYTES_LIMIT: usize = PRODUCER_BATCH_MAX_BYTES - 16_384;
pub const MIN_PRODUCER_RECORD_DATA_BYTES_LIMIT: usize = 1024 * 1024;

#[derive(Debug, Error)]
pub enum RecordCodecError {
    #[error("unknown record version {0}")]
    UnknownVersion(i64),
    #[error("received a record with an unsupported version: {0}, max supported version: {LATEST_RECORD_VERSION}")]
    UnsupportedVersion(i32),
    #[error("rw2 encode error: {0}")]
    EncodeRw2(#[from] EncodeRw2Error),
    #[error("protobuf decode error: {0}")]
    Decode(#[from] DecodeError),
    #[error("protobuf encode error: {0}")]
    ProstEncode(#[from] mimir_proto::prost::EncodeError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordVersion {
    V0 = 0,
    V1 = 1,
    V2 = 2,
}

impl RecordVersion {
    pub fn from_i64(v: i64) -> Result<Self, RecordCodecError> {
        match v {
            0 => Ok(RecordVersion::V0),
            1 => Ok(RecordVersion::V1),
            2 => Ok(RecordVersion::V2),
            other => Err(RecordCodecError::UnknownVersion(other)),
        }
    }

    pub fn as_u32(self) -> u32 {
        self as u32
    }
}

pub fn validate_record_version(version: i64) -> Result<(), RecordCodecError> {
    RecordVersion::from_i64(version).map(|_| ())
}

pub fn record_version_header(version: RecordVersion) -> [u8; 4] {
    record_version_header_raw(version.as_u32())
}

pub fn record_version_header_raw(version: u32) -> [u8; 4] {
    version.to_be_bytes()
}

/// Extracts the record version from Kafka record headers.
/// Returns `0` if the `Version` header is absent (matching `ParseRecordVersion` in `version.go`).
pub fn parse_record_version<'a>(headers: impl IntoIterator<Item = (&'a str, &'a [u8])>) -> i32 {
    for (k, v) in headers {
        if k == RECORD_VERSION_HEADER_KEY && v.len() >= 4 {
            return u32::from_be_bytes([v[0], v[1], v[2], v[3]]) as i32;
        }
    }
    0
}

#[derive(Debug, Clone)]
pub struct SerializedKafkaRecord {
    pub topic: String,
    pub partition: i32,
    pub key: Bytes,
    pub value: Bytes,
    pub headers: Vec<(String, Bytes)>,
}

/// Converts a `cortexpb::WriteRequest` into one or more serialized Kafka records for version 0, 1, or 2.
#[derive(Debug, Clone, Copy)]
pub struct RecordSerializer {
    pub version: RecordVersion,
}

impl RecordSerializer {
    pub fn new(version: RecordVersion) -> Self {
        Self { version }
    }

    pub fn from_i64(version: i64) -> Result<Self, RecordCodecError> {
        Ok(Self::new(RecordVersion::from_i64(version)?))
    }

    /// Serializes `req` into Kafka records, splitting if needed to stay under `max_size` bytes.
    /// Returns `(records, original_input_size_bytes)`.
    pub fn to_records(
        self,
        topic: &str,
        partition_id: int_or_i32!(),
        tenant_id: &str,
        req: &cortexpb::WriteRequest,
        max_size: usize,
    ) -> Result<(Vec<SerializedKafkaRecord>, usize), RecordCodecError> {
        self.to_records_with_raw(topic, partition_id, tenant_id, req, None, max_size)
    }

    pub fn to_records_with_raw(
        self,
        topic: &str,
        partition_id: int_or_i32!(),
        tenant_id: &str,
        req: &cortexpb::WriteRequest,
        raw_timeseries: Option<&[Option<Bytes>]>,
        max_size: usize,
    ) -> Result<(Vec<SerializedKafkaRecord>, usize), RecordCodecError> {
        if req.timeseries.is_empty() && req.metadata.is_empty() && req.timeseries_rw2.is_empty() {
            if !req.symbols_rw2.is_empty() && self.version == RecordVersion::V2 {
                return Err(RecordCodecError::EncodeRw2(EncodeRw2Error::AlreadyRw2));
            }
            return Ok((Vec::new(), req.encoded_len()));
        }

        let key = Bytes::copy_from_slice(tenant_id.as_bytes());
        let raw_opt = raw_timeseries.filter(|raw| {
            raw.len() == req.timeseries.len() && raw.iter().any(Option::is_some)
        });

        match self.version {
            RecordVersion::V0 => {
                let (payloads, input_size) = match raw_opt {
                    Some(raw) => serialize_rw1_split_with_raw(req, raw, max_size)?,
                    None => {
                        let input_size = req.encoded_len();
                        (serialize_rw1_split(req, input_size, max_size)?, input_size)
                    }
                };
                let records = payloads
                    .into_iter()
                    .map(|value| SerializedKafkaRecord {
                        topic: topic.to_owned(),
                        partition: partition_id,
                        key: key.clone(),
                        value,
                        headers: Vec::new(),
                    })
                    .collect();
                Ok((records, input_size))
            }
            RecordVersion::V1 => {
                let (payloads, input_size) = match raw_opt {
                    Some(raw) => serialize_rw1_split_with_raw(req, raw, max_size)?,
                    None => {
                        let input_size = req.encoded_len();
                        (serialize_rw1_split(req, input_size, max_size)?, input_size)
                    }
                };
                let hdr_val = Bytes::from_static(&[0, 0, 0, 1]);
                let records = payloads
                    .into_iter()
                    .map(|value| SerializedKafkaRecord {
                        topic: topic.to_owned(),
                        partition: partition_id,
                        key: key.clone(),
                        value,
                        headers: vec![(RECORD_VERSION_HEADER_KEY.to_string(), hdr_val.clone())],
                    })
                    .collect();
                Ok((records, input_size))
            }
            RecordVersion::V2 => {
                let (payloads, streamed_size) = serialize_rw2_split(req, max_size)?;
                let input_size = streamed_size.unwrap_or_else(|| req.encoded_len());
                let hdr_val = Bytes::from_static(&[0, 0, 0, 2]);
                let records = payloads
                    .into_iter()
                    .map(|value| SerializedKafkaRecord {
                        topic: topic.to_owned(),
                        partition: partition_id,
                        key: key.clone(),
                        value,
                        headers: vec![(RECORD_VERSION_HEADER_KEY.to_string(), hdr_val.clone())],
                    })
                    .collect();
                Ok((records, input_size))
            }
        }
    }

    /// Serializes a subset of series & metadata from a zero-copy `BorrowedWriteRequest`
    /// directly into Kafka record(s), without materializing `cortexpb::WriteRequest`.
    /// `indexes` are indices into `0..initial_metadata_index` (timeseries) and
    /// `initial_metadata_index..` (metadata, offset by `initial_metadata_index`).
    ///
    /// Output is identical to `to_owned_write_request().for_indexes(..)` + [`Self::to_records`].
    #[allow(clippy::too_many_arguments)]
    pub fn borrowed_to_records(
        self,
        topic: &str,
        partition_id: i32,
        tenant_id: &str,
        req: &BorrowedWriteRequest<'_, '_>,
        indexes: &[usize],
        initial_metadata_index: usize,
        max_size: usize,
        labels_prevalidated_utf8: bool,
    ) -> Result<(Vec<SerializedKafkaRecord>, usize), RecordCodecError> {
        self.borrowed_to_records_with_raw(
            topic,
            partition_id,
            tenant_id,
            req,
            indexes,
            initial_metadata_index,
            max_size,
            labels_prevalidated_utf8,
            false,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub fn borrowed_to_records_with_raw(
        self,
        topic: &str,
        partition_id: i32,
        tenant_id: &str,
        req: &BorrowedWriteRequest<'_, '_>,
        indexes: &[usize],
        initial_metadata_index: usize,
        max_size: usize,
        labels_prevalidated_utf8: bool,
        preserve_raw_rw1: bool,
    ) -> Result<(Vec<SerializedKafkaRecord>, usize), RecordCodecError> {
        if indexes.is_empty() {
            return Ok((Vec::new(), 0));
        }
        if self.version == RecordVersion::V2 {
            match stream_encode_rw2_borrowed(
                req,
                indexes,
                initial_metadata_index,
                max_size,
                labels_prevalidated_utf8,
            ) {
                Ok((Some(buf), input_size)) => {
                    let record = SerializedKafkaRecord {
                        topic: topic.to_owned(),
                        partition: partition_id,
                        key: Bytes::copy_from_slice(tenant_id.as_bytes()),
                        value: Bytes::from(buf),
                        headers: vec![(
                            RECORD_VERSION_HEADER_KEY.to_string(),
                            Bytes::from_static(&[0, 0, 0, 2]),
                        )],
                    };
                    return Ok((vec![record], input_size));
                }
                Ok((None, _)) | Err(EncodeRw2Error::InvalidUtf8) => {}
                Err(e) => return Err(RecordCodecError::EncodeRw2(e)),
            }
        }
        let mut owned = cortexpb::WriteRequest {
            source: req.source,
            skip_label_validation: req.skip_label_validation,
            ..Default::default()
        };
        let capture_raw = self.version != RecordVersion::V2 && preserve_raw_rw1;
        let mut raw_timeseries: Vec<Option<Bytes>> = Vec::new();
        let mut md_all: Option<Vec<BorrowedMetadata<'_>>> = None;
        for &i in indexes {
            if i >= initial_metadata_index {
                let all = md_all.get_or_insert_with(|| req.metadata().collect());
                let m = all[i - initial_metadata_index];
                owned.metadata.push(cortexpb::MetricMetadata {
                    r#type: m.metric_type,
                    metric_family_name: m.metric_family_name.to_owned(),
                    help: m.help.to_owned(),
                    unit: m.unit.to_owned(),
                });
            } else {
                let bts = req.timeseries_at(i);
                if capture_raw {
                    raw_timeseries.push(bts.raw_bytes().map(Bytes::copy_from_slice));
                }
                owned.timeseries.push(bts.to_owned_timeseries());
            }
        }
        self.to_records_with_raw(
            topic,
            partition_id,
            tenant_id,
            &owned,
            capture_raw.then_some(raw_timeseries.as_slice()),
            max_size,
        )
    }
}

macro_rules! int_or_i32 {
    () => {
        i32
    };
}
use int_or_i32;

fn new_partial_write_request(req: &cortexpb::WriteRequest) -> cortexpb::WriteRequest {
    cortexpb::WriteRequest {
        source: req.source,
        skip_label_validation: req.skip_label_validation,
        skip_label_count_validation: req.skip_label_count_validation,
        ..Default::default()
    }
}

#[inline]
fn embedded_message_field_size(message_size: usize) -> usize {
    1 + message_size + mimir_proto::prost::length_delimiter_len(message_size)
}

/// Splits a RW1 `WriteRequest` into partial requests each <= `max_size` bytes (best effort).
/// Ported 1:1 from `mimirpb.SplitWriteRequestByMaxMarshalSize`.
pub fn split_write_request_by_max_marshal_size(
    req: &cortexpb::WriteRequest,
    req_size: usize,
    max_size: usize,
) -> Vec<cortexpb::WriteRequest> {
    if max_size == 0 || req_size <= max_size {
        return vec![req.clone()];
    }

    let ts_reqs = split_timeseries_by_max_marshal_size(req, req_size, max_size);
    let md_reqs = split_metadata_by_max_marshal_size(req, max_size);

    if md_reqs.is_empty() {
        return ts_reqs;
    }
    if ts_reqs.is_empty() {
        return md_reqs;
    }
    let mut merged = Vec::with_capacity(ts_reqs.len() + md_reqs.len());
    merged.extend(ts_reqs);
    merged.extend(md_reqs);
    merged
}

fn split_timeseries_by_max_marshal_size(
    req: &cortexpb::WriteRequest,
    req_size: usize,
    max_size: usize,
) -> Vec<cortexpb::WriteRequest> {
    if req.timeseries.is_empty() {
        return Vec::new();
    }
    let md_size: usize = req
        .metadata
        .iter()
        .map(|m| embedded_message_field_size(m.encoded_len()))
        .sum();
    let req_size_without_md = req_size.saturating_sub(md_size);
    if req_size_without_md <= max_size {
        let mut partial = new_partial_write_request(req);
        partial.timeseries = req.timeseries.clone();
        return vec![partial];
    }

    let mut out = Vec::new();
    let mut next_req = new_partial_write_request(req);
    let mut next_req_size = next_req.encoded_len();

    for ts in &req.timeseries {
        let series_field_size = embedded_message_field_size(ts.encoded_len());
        if next_req_size + series_field_size > max_size && !next_req.timeseries.is_empty() {
            out.push(next_req);
            next_req = new_partial_write_request(req);
            next_req_size = next_req.encoded_len();
        }
        next_req_size += series_field_size;
        next_req.timeseries.push(ts.clone());
    }
    if !next_req.timeseries.is_empty() {
        out.push(next_req);
    }
    out
}

fn split_metadata_by_max_marshal_size(
    req: &cortexpb::WriteRequest,
    max_size: usize,
) -> Vec<cortexpb::WriteRequest> {
    if req.metadata.is_empty() {
        return Vec::new();
    }
    let base = new_partial_write_request(req);
    let base_size = base.encoded_len();
    let md_size: usize = req
        .metadata
        .iter()
        .map(|m| embedded_message_field_size(m.encoded_len()))
        .sum();
    if base_size + md_size <= max_size {
        let mut partial = base;
        partial.metadata = req.metadata.clone();
        return vec![partial];
    }

    let mut out = Vec::new();
    let mut next_req = base.clone();
    let mut next_req_size = base_size;

    for m in &req.metadata {
        let md_field_size = embedded_message_field_size(m.encoded_len());
        if next_req_size + md_field_size > max_size && !next_req.metadata.is_empty() {
            out.push(next_req);
            next_req = base.clone();
            next_req_size = base_size;
        }
        next_req_size += md_field_size;
        next_req.metadata.push(m.clone());
    }
    if !next_req.metadata.is_empty() {
        out.push(next_req);
    }
    out
}

fn resolve_ref<'a>(
    r: u32,
    symbols: &'a [String],
    common_symbols: &'a [String],
    offset: u32,
) -> &'a str {
    if r < offset {
        common_symbols.get(r as usize).map(String::as_str).unwrap_or("")
    } else {
        symbols
            .get((r - offset) as usize)
            .map(String::as_str)
            .unwrap_or("")
    }
}

fn resolved_symbol_size(r: u32, symbols: &[String], offset: u32) -> usize {
    if r == 0 {
        return 1 + mimir_proto::prost::length_delimiter_len(0);
    }
    if r < offset {
        return 0;
    }
    let l = symbols.get((r - offset) as usize).map(String::len).unwrap_or(0);
    1 + l + mimir_proto::prost::length_delimiter_len(l)
}

fn max_rw2_series_size_after_resymbolization(
    ts: &cortexpb::TimeSeriesRw2,
    symbols: &[String],
    offset: u32,
) -> (usize, usize) {
    let highest_possible = symbols.len() as u64 + offset as u64;
    let sym_upper = 1 + mimir_proto::prost::length_delimiter_len(highest_possible as usize);
    let mut series_size = ts.encoded_len();
    if ts.metadata.is_none() {
        // Go `TimeSeriesRW2.Metadata` is non-nullable (`(gogoproto.nullable) = false`), so Go's
        // `ts.Size()` always includes 2 bytes (`0x2a, 0x00`) for an empty `MetadataRW2`.
        series_size += 2;
    }
    let mut syms_size = 0usize;

    for &r in &ts.labels_refs {
        series_size += sym_upper.saturating_sub(mimir_proto::prost::length_delimiter_len(r as usize));
        syms_size += resolved_symbol_size(r, symbols, offset);
    }
    for ex in &ts.exemplars {
        for &r in &ex.labels_refs {
            series_size +=
                sym_upper.saturating_sub(mimir_proto::prost::length_delimiter_len(r as usize));
            syms_size += resolved_symbol_size(r, symbols, offset);
        }
    }
    let (help_ref, unit_ref) = ts
        .metadata
        .as_ref()
        .map_or((0, 0), |md| (md.help_ref, md.unit_ref));
    series_size +=
        sym_upper.saturating_sub(mimir_proto::prost::length_delimiter_len(help_ref as usize));
    syms_size += resolved_symbol_size(help_ref, symbols, offset);
    series_size +=
        sym_upper.saturating_sub(mimir_proto::prost::length_delimiter_len(unit_ref as usize));
    syms_size += resolved_symbol_size(unit_ref, symbols, offset);
    (series_size, syms_size)
}

fn resymbolize_timeseries_rw2(
    ts: &cortexpb::TimeSeriesRw2,
    orig_symbols: &[String],
    symbols: &mut FastSymbolsTable<'_>,
    common_symbols: &CommonSymbols,
) -> cortexpb::TimeSeriesRw2 {
    let offset = symbols.offset();
    let common_slice = common_symbols.get_slice();

    let labels_refs = ts
        .labels_refs
        .iter()
        .map(|&r| symbols.symbolize(resolve_ref(r, orig_symbols, common_slice, offset)))
        .collect();

    let exemplars = ts
        .exemplars
        .iter()
        .map(|ex| {
            let ex_refs = ex
                .labels_refs
                .iter()
                .map(|&r| symbols.symbolize(resolve_ref(r, orig_symbols, common_slice, offset)))
                .collect();
            cortexpb::ExemplarRw2 {
                labels_refs: ex_refs,
                value: ex.value,
                timestamp: ex.timestamp,
            }
        })
        .collect();

    let metadata = ts.metadata.map(|md| cortexpb::MetadataRw2 {
        r#type: md.r#type,
        help_ref: symbols.symbolize(resolve_ref(md.help_ref, orig_symbols, common_slice, offset)),
        unit_ref: symbols.symbolize(resolve_ref(md.unit_ref, orig_symbols, common_slice, offset)),
    });

    cortexpb::TimeSeriesRw2 {
        labels_refs,
        samples: ts.samples.clone(),
        histograms: ts.histograms.clone(),
        exemplars,
        metadata,
        created_timestamp: ts.created_timestamp,
    }
}

/// Splits an RW2 `WriteRequest` into partial RW2 requests each <= `max_size` bytes (best effort),
/// re-symbolizing each chunk against `common_symbols` and `offset`.
/// Ported 1:1 from `mimirpb.SplitWriteRequestByMaxMarshalSizeRW2`.
pub fn split_write_request_by_max_marshal_size_rw2(
    req: &cortexpb::WriteRequest,
    req_size: usize,
    max_size: usize,
    offset: u32,
    common_symbols: &CommonSymbols,
) -> Vec<cortexpb::WriteRequest> {
    if max_size == 0 || req_size <= max_size {
        return vec![req.clone()];
    }
    if req.timeseries_rw2.is_empty() {
        return Vec::new();
    }

    let mut out = Vec::new();
    let mut next_symbols = FastSymbolsTable::new(MIN_PREALLOCATED_SYMBOLS_PER_REQUEST);
    next_symbols.configure_common_symbols(offset, Some(common_symbols));

    let mut next_req = new_partial_write_request(req);
    let mut next_req_size = next_req.encoded_len();
    let mut next_req_symbols_size = 0usize;

    for ts in &req.timeseries_rw2 {
        let (series_size, syms_size) =
            max_rw2_series_size_after_resymbolization(ts, &req.symbols_rw2, offset);
        let series_field_size = embedded_message_field_size(series_size);

        if next_req_size + series_field_size + syms_size > max_size
            && !next_req.timeseries_rw2.is_empty()
        {
            next_req.symbols_rw2 = next_symbols.symbols();
            out.push(next_req);

            next_req = new_partial_write_request(req);
            next_req_size = next_req.encoded_len();
            next_req_symbols_size = 0;
            next_symbols.reset();
            next_symbols.configure_common_symbols(offset, Some(common_symbols));
        }

        let new_ts = resymbolize_timeseries_rw2(ts, &req.symbols_rw2, &mut next_symbols, common_symbols);
        next_req_size += embedded_message_field_size(new_ts.encoded_len());
        let new_syms_size = next_symbols.symbols_size_proto();
        next_req_size += new_syms_size.saturating_sub(next_req_symbols_size);
        next_req_symbols_size = new_syms_size;
        next_req.timeseries_rw2.push(new_ts);
    }

    if !next_req.timeseries_rw2.is_empty() {
        next_req.symbols_rw2 = next_symbols.symbols();
        out.push(next_req);
    }

    out
}

fn serialize_rw1_split(
    req: &cortexpb::WriteRequest,
    req_size: usize,
    max_size: usize,
) -> Result<Vec<Bytes>, RecordCodecError> {
    if max_size == 0 || req_size <= max_size {
        let mut buf = Vec::with_capacity(req_size);
        req.encode(&mut buf)?;
        return Ok(vec![Bytes::from(buf)]);
    }
    let parts = split_write_request_by_max_marshal_size(req, req_size, max_size);
    let mut out = Vec::with_capacity(parts.len());
    for part in parts {
        let mut buf = Vec::with_capacity(part.encoded_len());
        part.encode(&mut buf)?;
        out.push(Bytes::from(buf));
    }
    Ok(out)
}

fn prealloc_message_for_request(
    req: &cortexpb::WriteRequest,
    raw_timeseries: &[Option<Bytes>],
) -> cortexpb::PreallocWriteRequestMessage {
    let timeseries = req
        .timeseries
        .iter()
        .enumerate()
        .map(|(i, ts)| match raw_timeseries.get(i).and_then(Option::as_ref) {
            Some(raw) => cortexpb::PreallocSeriesWire::Raw(raw.clone()),
            None => cortexpb::PreallocSeriesWire::Owned(ts.clone()),
        })
        .collect();
    cortexpb::PreallocWriteRequestMessage {
        timeseries,
        source: req.source,
        metadata: req.metadata.clone(),
        skip_label_validation: req.skip_label_validation,
        skip_label_count_validation: req.skip_label_count_validation,
    }
}

fn serialize_rw1_split_with_raw(
    req: &cortexpb::WriteRequest,
    raw_timeseries: &[Option<Bytes>],
    max_size: usize,
) -> Result<(Vec<Bytes>, usize), RecordCodecError> {
    let full = prealloc_message_for_request(req, raw_timeseries);
    let req_size = full.encoded_len();
    if max_size == 0 || req_size <= max_size {
        let mut buf = Vec::with_capacity(req_size);
        full.encode(&mut buf)?;
        return Ok((vec![Bytes::from(buf)], req_size));
    }

    let mut out = Vec::new();
    if !req.timeseries.is_empty() {
        let md_size: usize = req
            .metadata
            .iter()
            .map(|m| embedded_message_field_size(m.encoded_len()))
            .sum();
        let req_size_without_md = req_size.saturating_sub(md_size);
        if req_size_without_md <= max_size {
            let mut partial = full;
            partial.metadata.clear();
            let mut buf = Vec::with_capacity(partial.encoded_len());
            partial.encode(&mut buf)?;
            out.push(Bytes::from(buf));
        } else {
            let base = cortexpb::PreallocWriteRequestMessage {
                timeseries: Vec::new(),
                source: req.source,
                metadata: Vec::new(),
                skip_label_validation: req.skip_label_validation,
                skip_label_count_validation: req.skip_label_count_validation,
            };
            let base_len = base.encoded_len();
            let mut next = base.clone();
            let mut next_size = base_len;
            for (i, ts) in req.timeseries.iter().enumerate() {
                let wire = match raw_timeseries.get(i).and_then(Option::as_ref) {
                    Some(raw) => cortexpb::PreallocSeriesWire::Raw(raw.clone()),
                    None => cortexpb::PreallocSeriesWire::Owned(ts.clone()),
                };
                let series_len = match &wire {
                    cortexpb::PreallocSeriesWire::Raw(raw) => raw.len(),
                    cortexpb::PreallocSeriesWire::Owned(ts) => ts.encoded_len(),
                };
                let series_field_size = embedded_message_field_size(series_len);
                if next_size + series_field_size > max_size && !next.timeseries.is_empty() {
                    let mut buf = Vec::with_capacity(next.encoded_len());
                    next.encode(&mut buf)?;
                    out.push(Bytes::from(buf));
                    next = base.clone();
                    next_size = base_len;
                }
                next_size += series_field_size;
                next.timeseries.push(wire);
            }
            if !next.timeseries.is_empty() {
                let mut buf = Vec::with_capacity(next.encoded_len());
                next.encode(&mut buf)?;
                out.push(Bytes::from(buf));
            }
        }
    }

    for part in split_metadata_by_max_marshal_size(req, max_size) {
        let mut buf = Vec::with_capacity(part.encoded_len());
        part.encode(&mut buf)?;
        out.push(Bytes::from(buf));
    }
    Ok((out, req_size))
}

const SCRATCH_RETAIN_BYTES: usize = 1 << 20;
const SYM_SLOTS_INITIAL: usize = 256;

#[derive(Clone, Copy)]
struct SymSlot {
    /// Offset of the symbol bytes inside `sym_proto`.
    off: u32,
    len: u32,
    id: u32,
    hash: u32,
    /// Slot is live only when `gen == Rw2EncodeScratch::cur_gen`.
    gen: u32,
}

const EMPTY_SLOT: SymSlot = SymSlot {
    off: 0,
    len: 0,
    id: 0,
    hash: 0,
    gen: 0,
};

#[inline(always)]
fn push_varint_u32(buf: &mut Vec<u8>, v: u32) {
    if v < 0x80 {
        buf.push(v as u8);
    } else if v < 0x4000 {
        buf.extend_from_slice(&[(v as u8) | 0x80, (v >> 7) as u8]);
    } else {
        push_varint_u64(buf, v as u64);
    }
}

#[inline(always)]
fn push_varint_u64(buf: &mut Vec<u8>, v: u64) {
    if v < 0x80 {
        buf.push(v as u8);
    } else if v < 0x4000 {
        buf.extend_from_slice(&[(v as u8) | 0x80, (v >> 7) as u8]);
    } else {
        mimir_proto::prost::encoding::encode_varint(v, buf);
    }
}

#[inline(always)]
fn varint_len(v: usize) -> usize {
    mimir_proto::prost::length_delimiter_len(v)
}

/// RW1 size of a `bytes` field with a one byte tag (0 when empty).
#[inline(always)]
fn rw1_bytes_field_len(n: usize) -> usize {
    if n == 0 {
        0
    } else {
        1 + varint_len(n) + n
    }
}

/// RW1 size of one embedded `LabelPair` field (tag 1 of `TimeSeries`/`Exemplar`).
#[inline(always)]
fn rw1_label_pair_field_len(name_len: usize, value_len: usize) -> usize {
    let l = rw1_bytes_field_len(name_len) + rw1_bytes_field_len(value_len);
    1 + varint_len(l) + l
}

#[inline(always)]
fn rw1_embedded_field_len(l: usize) -> usize {
    1 + varint_len(l) + l
}

#[inline(always)]
fn rw1_metadata_field_len(r#type: i32, name: usize, help: usize, unit: usize) -> usize {
    let mut l = rw1_bytes_field_len(name) + rw1_bytes_field_len(help) + rw1_bytes_field_len(unit);
    if r#type != 0 {
        l += 1 + mimir_proto::prost::encoding::encoded_len_varint(r#type as i64 as u64);
    }
    rw1_embedded_field_len(l)
}

#[inline(always)]
fn rw1_exemplar_len(labels_len: usize, value: f64, timestamp_ms: i64) -> usize {
    let mut l = labels_len;
    if value != 0.0 {
        l += 9;
    }
    if timestamp_ms != 0 {
        l += 1 + mimir_proto::prost::encoding::encoded_len_varint(timestamp_ms as u64);
    }
    l
}

#[inline(always)]
fn push_packed_field(dst: &mut Vec<u8>, packed: &[u8]) {
    if !packed.is_empty() {
        dst.push(0x0a);
        push_varint_u32(dst, packed.len() as u32);
        dst.extend_from_slice(packed);
    }
}

struct Rw2EncodeScratch {
    sym_slots: Vec<SymSlot>,
    cur_gen: u32,
    sym_count: u32,
    sym_proto: Vec<u8>,
    ts_proto: Vec<u8>,
    ts_body: Vec<u8>,
    ex_body: Vec<u8>,
    refs_bytes: Vec<u8>,
    ex_refs_bytes: Vec<u8>,
}

impl Rw2EncodeScratch {
    fn new() -> Self {
        Self {
            sym_slots: vec![EMPTY_SLOT; SYM_SLOTS_INITIAL],
            cur_gen: 1,
            sym_count: 0,
            sym_proto: Vec::new(),
            ts_proto: Vec::new(),
            ts_body: Vec::new(),
            ex_body: Vec::new(),
            refs_bytes: Vec::new(),
            ex_refs_bytes: Vec::new(),
        }
    }

    /// Drops oversized buffers so a huge request does not pin memory on this thread.
    fn trim(&mut self) {
        if self.sym_slots.len() > 1 << 16 {
            self.sym_slots = vec![EMPTY_SLOT; SYM_SLOTS_INITIAL];
            self.cur_gen = 1;
        }
        for v in [
            &mut self.sym_proto,
            &mut self.ts_proto,
            &mut self.ts_body,
            &mut self.ex_body,
            &mut self.refs_bytes,
            &mut self.ex_refs_bytes,
        ] {
            if v.capacity() > SCRATCH_RETAIN_BYTES {
                *v = Vec::new();
            }
        }
    }

    fn reset(&mut self) {
        self.cur_gen = self.cur_gen.wrapping_add(1);
        if self.cur_gen == 0 {
            self.sym_slots.fill(EMPTY_SLOT);
            self.cur_gen = 1;
        }
        self.sym_count = 0;
        self.sym_proto.clear();
        self.ts_proto.clear();
        self.ts_body.clear();
        self.ex_body.clear();
        self.refs_bytes.clear();
        self.ex_refs_bytes.clear();
        // Symbol 0 is always the empty string.
        self.sym_proto.extend_from_slice(&[0x22, 0x00]);
    }

    #[inline(always)]
    fn hash(b: &[u8]) -> u64 {
        const K: u64 = 0x517c_c1b7_2722_0a95;
        #[inline(always)]
        fn mix(h: u64, w: u64) -> u64 {
            (h.rotate_left(5) ^ w).wrapping_mul(K)
        }
        #[inline(always)]
        fn r64(b: &[u8], at: usize) -> u64 {
            u64::from_le_bytes(b[at..at + 8].try_into().unwrap())
        }
        #[inline(always)]
        fn r32(b: &[u8], at: usize) -> u64 {
            u32::from_le_bytes(b[at..at + 4].try_into().unwrap()) as u64
        }
        let len = b.len();
        let mut h = (len as u64).wrapping_mul(K);
        if len <= 16 {
            let (x, y) = if len >= 8 {
                (r64(b, 0), r64(b, len - 8))
            } else if len >= 4 {
                (r32(b, 0), r32(b, len - 4))
            } else if len > 0 {
                (
                    b[0] as u64 | (b[len / 2] as u64) << 8 | (b[len - 1] as u64) << 16,
                    0,
                )
            } else {
                (0, 0)
            };
            h = mix(h, x);
            h = mix(h, y);
        } else {
            let mut i = 0;
            while i + 8 <= len {
                h = mix(h, r64(b, i));
                i += 8;
            }
            h = mix(h, r64(b, len - 8));
        }
        h ^= h >> 32;
        h = h.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        h ^ (h >> 29)
    }

    fn grow(&mut self) {
        let new_len = self.sym_slots.len() * 2;
        let mask = new_len - 1;
        let mut new_slots = vec![EMPTY_SLOT; new_len];
        for s in self.sym_slots.iter().filter(|s| s.gen == self.cur_gen) {
            let mut i = s.hash as usize & mask;
            while new_slots[i].gen == self.cur_gen {
                i = (i + 1) & mask;
            }
            new_slots[i] = *s;
        }
        self.sym_slots = new_slots;
    }

    #[inline(always)]
    fn intern_impl(&mut self, b: &[u8], validate: bool) -> Result<u32, EncodeRw2Error> {
        if b.is_empty() {
            return Ok(0);
        }
        if let Some(r) = v2_common_symbol_ref(b) {
            return Ok(r);
        }
        let mask = self.sym_slots.len() - 1;
        let h = Self::hash(b) as u32;
        let mut i = h as usize & mask;
        loop {
            let s = self.sym_slots[i];
            if s.gen != self.cur_gen {
                break;
            }
            if s.hash == h
                && s.len as usize == b.len()
                && &self.sym_proto[s.off as usize..s.off as usize + b.len()] == b
            {
                return Ok(s.id);
            }
            i = (i + 1) & mask;
        }
        if validate && !b.is_ascii() && std::str::from_utf8(b).is_err() {
            return Err(EncodeRw2Error::InvalidUtf8);
        }
        self.sym_proto.push(0x22);
        push_varint_u32(&mut self.sym_proto, b.len() as u32);
        let off = self.sym_proto.len() as u32;
        self.sym_proto.extend_from_slice(b);
        let id = V2_RECORD_SYMBOL_OFFSET + 1 + self.sym_count;
        self.sym_count += 1;
        self.sym_slots[i] = SymSlot {
            off,
            len: b.len() as u32,
            id,
            hash: h,
            gen: self.cur_gen,
        };
        if (self.sym_count as usize) * 2 > self.sym_slots.len() {
            self.grow();
        }
        Ok(id)
    }

    /// Interns `b` against the V2 common symbols and the per-record table.
    /// Returns `Err` on invalid UTF-8.
    #[inline]
    fn intern(&mut self, b: &[u8]) -> Result<u32, EncodeRw2Error> {
        self.intern_impl(b, true)
    }

    /// Like [`Self::intern`] for callers that already validated `b` as UTF-8.
    #[inline]
    fn intern_prevalidated(&mut self, b: &[u8]) -> u32 {
        match self.intern_impl(b, false) {
            Ok(id) => id,
            Err(_) => unreachable!("prevalidated intern cannot fail"),
        }
    }

    #[inline]
    fn intern_flag(&mut self, b: &[u8], prevalidated: bool) -> Result<u32, EncodeRw2Error> {
        self.intern_impl(b, !prevalidated)
    }

    fn intern_metadata_parts(&mut self, r#type: i32, help: &str, unit: &str) -> cortexpb::MetadataRw2 {
        let help_ref = self.intern_prevalidated(help.as_bytes());
        let unit_ref = self.intern_prevalidated(unit.as_bytes());
        cortexpb::MetadataRw2 {
            r#type,
            help_ref,
            unit_ref,
        }
    }

    fn flush_series(&mut self) {
        self.ts_proto.push(0x2a);
        push_varint_u32(&mut self.ts_proto, self.ts_body.len() as u32);
        self.ts_proto.extend_from_slice(&self.ts_body);
        self.ts_body.clear();
    }

    #[inline]
    fn push_unmatched_metadata(&mut self, r#type: i32, name: &str, help: &str, unit: &str) {
        let name_ref = self.intern_prevalidated(name.as_bytes());
        self.refs_bytes.clear();
        self.refs_bytes.push(1);
        push_varint_u32(&mut self.refs_bytes, name_ref);
        let md = self.intern_metadata_parts(r#type, help, unit);
        push_packed_field(&mut self.ts_body, &self.refs_bytes);
        mimir_proto::prost::encoding::message::encode(5, &md, &mut self.ts_body);
        self.flush_series();
    }

    /// Encodes the series and metadata of `req`; returns the RW1 encoded size of the
    /// `timeseries` and `metadata` fields.
    fn encode_request(&mut self, req: &cortexpb::WriteRequest) -> Result<usize, EncodeRw2Error> {
        use mimir_proto::prost::encoding::{self as enc, encode_key, WireType};

        let mut rw1_size = 0usize;
        let mut metadata_map: StdHashMap<&[u8], usize> = StdHashMap::new();
        let mut matched: Vec<bool> = Vec::new();
        if !req.metadata.is_empty() && !req.timeseries.is_empty() {
            metadata_map.reserve(req.metadata.len());
            matched.resize(req.metadata.len(), false);
            for (i, m) in req.metadata.iter().enumerate() {
                if let Some(&seen) = metadata_map.get(m.metric_family_name.as_bytes()) {
                    if req.metadata[i] == req.metadata[seen] {
                        matched[i] = true;
                    }
                } else {
                    metadata_map.insert(m.metric_family_name.as_bytes(), i);
                }
            }
        }

        for ts in &req.timeseries {
            let mut metric_name: &[u8] = b"";
            self.refs_bytes.clear();
            let mut rw1_len = 0usize;
            for l in &ts.labels {
                if l.name.as_ref() == b"__name__" {
                    metric_name = l.value.as_ref();
                }
                let n = self.intern(&l.name)?;
                let v = self.intern(&l.value)?;
                push_varint_u32(&mut self.refs_bytes, n);
                push_varint_u32(&mut self.refs_bytes, v);
                rw1_len += rw1_label_pair_field_len(l.name.len(), l.value.len());
            }

            let mut md = cortexpb::MetadataRw2::default();
            if !metadata_map.is_empty() {
                if let Some(&idx) = metadata_map.get(metric_name) {
                    let m = &req.metadata[idx];
                    md = self.intern_metadata_parts(m.r#type, &m.help, &m.unit);
                    matched[idx] = true;
                }
            }

            push_packed_field(&mut self.ts_body, &self.refs_bytes);
            enc::message::encode_repeated(2, &ts.samples, &mut self.ts_body);
            enc::message::encode_repeated(3, &ts.histograms, &mut self.ts_body);
            for s in &ts.samples {
                rw1_len += rw1_embedded_field_len(s.encoded_len());
            }
            for h in &ts.histograms {
                rw1_len += rw1_embedded_field_len(h.encoded_len());
            }
            for ex in &ts.exemplars {
                self.ex_refs_bytes.clear();
                let mut ex_labels_len = 0usize;
                for l in &ex.labels {
                    let n = self.intern(&l.name)?;
                    let v = self.intern(&l.value)?;
                    push_varint_u32(&mut self.ex_refs_bytes, n);
                    push_varint_u32(&mut self.ex_refs_bytes, v);
                    ex_labels_len += rw1_label_pair_field_len(l.name.len(), l.value.len());
                }
                rw1_len += rw1_embedded_field_len(rw1_exemplar_len(
                    ex_labels_len,
                    ex.value,
                    ex.timestamp_ms,
                ));
                self.ex_body.clear();
                push_packed_field(&mut self.ex_body, &self.ex_refs_bytes);
                if ex.value != 0.0 {
                    enc::double::encode(2, &ex.value, &mut self.ex_body);
                }
                if ex.timestamp_ms != 0 {
                    enc::int64::encode(3, &ex.timestamp_ms, &mut self.ex_body);
                }
                encode_key(4, WireType::LengthDelimited, &mut self.ts_body);
                push_varint_u32(&mut self.ts_body, self.ex_body.len() as u32);
                self.ts_body.extend_from_slice(&self.ex_body);
            }
            enc::message::encode(5, &md, &mut self.ts_body);
            if ts.created_timestamp != 0 {
                enc::int64::encode(6, &ts.created_timestamp, &mut self.ts_body);
                rw1_len += 1 + mimir_proto::prost::encoding::encoded_len_varint(ts.created_timestamp as u64);
            }
            rw1_size += rw1_embedded_field_len(rw1_len);
            self.flush_series();
        }

        for (i, m) in req.metadata.iter().enumerate() {
            rw1_size += rw1_metadata_field_len(
                m.r#type,
                m.metric_family_name.len(),
                m.help.len(),
                m.unit.len(),
            );
            if !matched.is_empty() && matched[i] {
                continue;
            }
            self.push_unmatched_metadata(m.r#type, &m.metric_family_name, &m.help, &m.unit);
        }
        Ok(rw1_size)
    }

    /// Like [`Self::encode_request`] for the `indexes` subset of a borrowed request
    /// (`WriteRequest::for_indexes` semantics).
    fn encode_borrowed(
        &mut self,
        req: &BorrowedWriteRequest<'_, '_>,
        indexes: &[usize],
        initial_metadata_index: usize,
        prevalidated: bool,
    ) -> Result<usize, EncodeRw2Error> {
        use mimir_proto::prost::encoding::{self as enc, encode_key, WireType};

        let mut rw1_size = 0usize;
        let mut md_items: Vec<BorrowedMetadata<'_>> = Vec::new();
        if indexes.iter().any(|&i| i >= initial_metadata_index) {
            let all: Vec<BorrowedMetadata<'_>> = req.metadata().collect();
            for &i in indexes {
                if i >= initial_metadata_index {
                    md_items.push(all[i - initial_metadata_index]);
                }
            }
        }
        let has_ts = indexes.len() > md_items.len();

        let mut metadata_map: StdHashMap<&[u8], usize> = StdHashMap::new();
        let mut matched: Vec<bool> = Vec::new();
        if !md_items.is_empty() && has_ts {
            metadata_map.reserve(md_items.len());
            matched.resize(md_items.len(), false);
            for (i, m) in md_items.iter().enumerate() {
                if let Some(&seen) = metadata_map.get(m.metric_family_name.as_bytes()) {
                    if md_items[i] == md_items[seen] {
                        matched[i] = true;
                    }
                } else {
                    metadata_map.insert(m.metric_family_name.as_bytes(), i);
                }
            }
        }

        for &ix in indexes {
            if ix >= initial_metadata_index {
                continue;
            }
            let ts = req.timeseries_at(ix);
            let mut metric_name: &[u8] = b"";
            self.refs_bytes.clear();
            let mut rw1_len = 0usize;
            for l in ts.labels() {
                if l.name == b"__name__" {
                    metric_name = l.value;
                }
                let n = self.intern_flag(l.name, prevalidated)?;
                let v = self.intern_flag(l.value, prevalidated)?;
                push_varint_u32(&mut self.refs_bytes, n);
                push_varint_u32(&mut self.refs_bytes, v);
                rw1_len += rw1_label_pair_field_len(l.name.len(), l.value.len());
            }

            let mut md = cortexpb::MetadataRw2::default();
            if !metadata_map.is_empty() {
                if let Some(&idx) = metadata_map.get(metric_name) {
                    let m = md_items[idx];
                    md = self.intern_metadata_parts(m.metric_type, m.help, m.unit);
                    matched[idx] = true;
                }
            }

            push_packed_field(&mut self.ts_body, &self.refs_bytes);
            let samples = ts.samples();
            enc::message::encode_repeated(2, samples, &mut self.ts_body);
            for s in samples {
                rw1_len += rw1_embedded_field_len(s.encoded_len());
            }
            for h in ts.histograms() {
                let oh = h.to_owned_histogram();
                enc::message::encode(3, &oh, &mut self.ts_body);
                rw1_len += rw1_embedded_field_len(oh.encoded_len());
            }
            for ex in ts.exemplars() {
                self.ex_refs_bytes.clear();
                let mut ex_labels_len = 0usize;
                for l in ex.labels() {
                    let n = self.intern_flag(l.name, prevalidated)?;
                    let v = self.intern_flag(l.value, prevalidated)?;
                    push_varint_u32(&mut self.ex_refs_bytes, n);
                    push_varint_u32(&mut self.ex_refs_bytes, v);
                    ex_labels_len += rw1_label_pair_field_len(l.name.len(), l.value.len());
                }
                let (value, timestamp_ms) = (ex.value(), ex.timestamp_ms());
                rw1_len += rw1_embedded_field_len(rw1_exemplar_len(ex_labels_len, value, timestamp_ms));
                self.ex_body.clear();
                push_packed_field(&mut self.ex_body, &self.ex_refs_bytes);
                if value != 0.0 {
                    enc::double::encode(2, &value, &mut self.ex_body);
                }
                if timestamp_ms != 0 {
                    enc::int64::encode(3, &timestamp_ms, &mut self.ex_body);
                }
                encode_key(4, WireType::LengthDelimited, &mut self.ts_body);
                push_varint_u32(&mut self.ts_body, self.ex_body.len() as u32);
                self.ts_body.extend_from_slice(&self.ex_body);
            }
            enc::message::encode(5, &md, &mut self.ts_body);
            let created = ts.created_timestamp();
            if created != 0 {
                enc::int64::encode(6, &created, &mut self.ts_body);
                rw1_len += 1 + mimir_proto::prost::encoding::encoded_len_varint(created as u64);
            }
            rw1_size += rw1_embedded_field_len(rw1_len);
            self.flush_series();
        }

        for (i, m) in md_items.iter().enumerate() {
            rw1_size += rw1_metadata_field_len(
                m.metric_type,
                m.metric_family_name.len(),
                m.help.len(),
                m.unit.len(),
            );
            if !matched.is_empty() && matched[i] {
                continue;
            }
            self.push_unmatched_metadata(m.metric_type, m.metric_family_name, m.help, m.unit);
        }
        Ok(rw1_size)
    }

    /// Assembles the final RW2 payload; `None` when it exceeds `max_size`.
    fn assemble(
        &self,
        source: i32,
        skip_label_validation: bool,
        skip_label_count_validation: bool,
        max_size: usize,
    ) -> Option<Vec<u8>> {
        use mimir_proto::prost::encoding as enc;
        let prefix_len = if source != 0 {
            enc::int32::encoded_len(2, &source)
        } else {
            0
        };
        let suffix_len = if skip_label_validation {
            enc::bool::encoded_len(1000, &true)
        } else {
            0
        } + if skip_label_count_validation {
            enc::bool::encoded_len(1001, &true)
        } else {
            0
        };
        let total = prefix_len + self.sym_proto.len() + self.ts_proto.len() + suffix_len;
        if max_size > 0 && total > max_size {
            return None;
        }
        let mut out = Vec::with_capacity(total);
        if source != 0 {
            enc::int32::encode(2, &source, &mut out);
        }
        out.extend_from_slice(&self.sym_proto);
        out.extend_from_slice(&self.ts_proto);
        if skip_label_validation {
            enc::bool::encode(1000, &true, &mut out);
        }
        if skip_label_count_validation {
            enc::bool::encode(1001, &true, &mut out);
        }
        debug_assert_eq!(out.len(), total);
        Some(out)
    }
}

/// RW1 encoded size of the `source` and skip flag fields.
fn rw1_envelope_len(source: i32, skip_label_validation: bool, skip_label_count_validation: bool) -> usize {
    use mimir_proto::prost::encoding as enc;
    let mut n = 0;
    if source != 0 {
        n += enc::int32::encoded_len(2, &source);
    }
    if skip_label_validation {
        n += enc::bool::encoded_len(1000, &true);
    }
    if skip_label_count_validation {
        n += enc::bool::encoded_len(1001, &true);
    }
    n
}

thread_local! {
    static RW2_SCRATCH: RefCell<Rw2EncodeScratch> = RefCell::new(Rw2EncodeScratch::new());
}

/// Single-pass RW1 -> RW2 (Kafka V2) encoder, byte-identical to
/// `from_write_request_to_rw2` + `encode`. Returns `(None, _)` when the encoded size
/// exceeds `max_size` (the caller then splits). The second element is the RW1 encoded size of
/// `req`.
fn stream_encode_rw2(
    req: &cortexpb::WriteRequest,
    max_size: usize,
) -> Result<(Option<Vec<u8>>, usize), EncodeRw2Error> {
    if !req.symbols_rw2.is_empty() || !req.timeseries_rw2.is_empty() {
        return Err(EncodeRw2Error::AlreadyRw2);
    }
    RW2_SCRATCH.with(|cell| {
        let mut guard = cell.borrow_mut();
        let sc = &mut *guard;
        sc.reset();
        let res = (|| {
            let body = sc.encode_request(req)?;
            let input_size = body
                + rw1_envelope_len(
                    req.source,
                    req.skip_label_validation,
                    req.skip_label_count_validation,
                );
            Ok((
                sc.assemble(
                    req.source,
                    req.skip_label_validation,
                    req.skip_label_count_validation,
                    max_size,
                ),
                input_size,
            ))
        })();
        sc.trim();
        res
    })
}

/// Streams the `indexes` subset of `req` into one RW2 payload. Mirrors
/// `req.to_owned_write_request().for_indexes(..)`, which does not carry
/// `skip_label_count_validation`.
fn stream_encode_rw2_borrowed(
    req: &BorrowedWriteRequest<'_, '_>,
    indexes: &[usize],
    initial_metadata_index: usize,
    max_size: usize,
    prevalidated: bool,
) -> Result<(Option<Vec<u8>>, usize), EncodeRw2Error> {
    RW2_SCRATCH.with(|cell| {
        let mut guard = cell.borrow_mut();
        let sc = &mut *guard;
        sc.reset();
        let res = (|| {
            let body = sc.encode_borrowed(req, indexes, initial_metadata_index, prevalidated)?;
            let input_size = body + rw1_envelope_len(req.source, req.skip_label_validation, false);
            Ok((
                sc.assemble(req.source, req.skip_label_validation, false, max_size),
                input_size,
            ))
        })();
        sc.trim();
        res
    })
}

/// Returns the payloads plus the RW1 input size when the streaming path computed it.
fn serialize_rw2_split(
    req: &cortexpb::WriteRequest,
    max_size: usize,
) -> Result<(Vec<Bytes>, Option<usize>), RecordCodecError> {
    match stream_encode_rw2(req, max_size) {
        Ok((Some(buf), size)) => return Ok((vec![Bytes::from(buf)], Some(size))),
        Ok((None, _)) => {}
        Err(EncodeRw2Error::InvalidUtf8) => {
            let raw_parts = encode_write_request_rw2_split_raw_bytes(
                req,
                max_size,
                V2_RECORD_SYMBOL_OFFSET,
                Some(v2_common_symbols()),
            )?;
            return Ok((raw_parts.into_iter().map(Bytes::from).collect(), None));
        }
        Err(e) => return Err(RecordCodecError::EncodeRw2(e)),
    }
    match from_write_request_to_rw2(req, V2_RECORD_SYMBOL_OFFSET, Some(v2_common_symbols())) {
        Ok(rw2) => {
            let rw2_size = rw2.encoded_len();
            if max_size == 0 || rw2_size <= max_size {
                let mut buf = Vec::with_capacity(rw2_size);
                rw2.encode(&mut buf)?;
                return Ok((vec![Bytes::from(buf)], None));
            }
            let parts = split_write_request_by_max_marshal_size_rw2(
                &rw2,
                rw2_size,
                max_size,
                V2_RECORD_SYMBOL_OFFSET,
                v2_common_symbols(),
            );
            let mut out = Vec::with_capacity(parts.len());
            for part in parts {
                let mut buf = Vec::with_capacity(part.encoded_len());
                part.encode(&mut buf)?;
                out.push(Bytes::from(buf));
            }
            Ok((out, None))
        }
        Err(EncodeRw2Error::InvalidUtf8) => {
            let raw_parts = encode_write_request_rw2_split_raw_bytes(
                req,
                max_size,
                V2_RECORD_SYMBOL_OFFSET,
                Some(v2_common_symbols()),
            )?;
            Ok((raw_parts.into_iter().map(Bytes::from).collect(), None))
        }
        Err(e) => Err(RecordCodecError::EncodeRw2(e)),
    }
}

/// Zero-copy deserializes a Kafka record payload of version 0, 1, or 2 directly into `scratch`.
/// Ported from `DeserializeRecordContent` in `pkg/storage/ingest/version.go`.
pub fn deserialize_record_content<'a, 's>(
    content: &'a [u8],
    version: i32,
    scratch: &'s mut WriteRequestScratch,
) -> Result<BorrowedWriteRequest<'a, 's>, RecordCodecError> {
    match version {
        0 | 1 => Ok(decode_write_request(
            content,
            DecodeOptions::classic(),
            scratch,
        )?),
        2 => Ok(decode_write_request(
            content,
            DecodeOptions::kafka_v2(),
            scratch,
        )?),
        other => Err(RecordCodecError::UnsupportedVersion(other)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_write_request() -> cortexpb::WriteRequest {
        cortexpb::WriteRequest {
            timeseries: vec![cortexpb::TimeSeries {
                labels: vec![
                    cortexpb::LabelPair::from_static("__name__", "up"),
                    cortexpb::LabelPair::from_static("job", "prometheus"),
                ],
                samples: vec![cortexpb::Sample {
                    value: 1.0,
                    timestamp_ms: 1_700_000_000_000,
                }],
                ..Default::default()
            }],
            ..Default::default()
        }
    }

    #[test]
    fn test_serialize_and_deserialize_v0_v1_v2() {
        let req = sample_write_request();
        let mut scratch = WriteRequestScratch::new();

        for ver in [RecordVersion::V0, RecordVersion::V1, RecordVersion::V2] {
            let (recs, orig_size) = RecordSerializer::new(ver)
                .to_records("ingest", 3, "tenant-a", &req, MAX_PRODUCER_RECORD_DATA_BYTES_LIMIT)
                .unwrap();
            assert_eq!(recs.len(), 1);
            assert!(orig_size > 0);
            let rec = &recs[0];
            assert_eq!(rec.topic, "ingest");
            assert_eq!(rec.partition, 3);
            assert_eq!(rec.key.as_ref(), b"tenant-a");

            let parsed_ver = parse_record_version(
                rec.headers.iter().map(|(k, v)| (k.as_str(), v.as_ref())),
            );
            assert_eq!(parsed_ver, ver as i32);

            let decoded =
                deserialize_record_content(&rec.value, parsed_ver, &mut scratch).unwrap();
            assert_eq!(decoded.to_owned_write_request(), req);
        }
    }

    fn reference_rw2_bytes(req: &cortexpb::WriteRequest) -> Vec<u8> {
        let rw2 =
            from_write_request_to_rw2(req, V2_RECORD_SYMBOL_OFFSET, Some(v2_common_symbols()))
                .unwrap();
        rw2.encode_to_vec()
    }

    fn assert_stream_matches(req: &cortexpb::WriteRequest) {
        let expected = reference_rw2_bytes(req);
        let got = serialize_rw2_split(req, 0).unwrap().0;
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].as_ref(), expected.as_slice());
        let got = serialize_rw2_split(req, expected.len()).unwrap().0;
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].as_ref(), expected.as_slice());
        let got = serialize_rw2_split(req, MAX_PRODUCER_RECORD_DATA_BYTES_LIMIT).unwrap().0;
        assert_eq!(got[0].as_ref(), expected.as_slice());
    }

    fn rich_request() -> cortexpb::WriteRequest {
        let mk = |n: &str, v: &str| cortexpb::LabelPair::from_strs(n, v);
        let mut req = cortexpb::WriteRequest {
            source: 1,
            skip_label_validation: true,
            skip_label_count_validation: true,
            ..Default::default()
        };
        for i in 0..40 {
            let mut ts = cortexpb::TimeSeries {
                labels: vec![
                    mk("__name__", if i % 3 == 0 { "metric_a" } else { "metric_b" }),
                    mk("job", "api"),
                    mk("instance", &format!("host-{}", i % 7)),
                    mk("uni", "héllo wörld ✓"),
                    mk("", ""),
                ],
                samples: vec![
                    cortexpb::Sample { value: 0.0, timestamp_ms: 0 },
                    cortexpb::Sample { value: -0.0, timestamp_ms: 5 },
                    cortexpb::Sample { value: f64::NAN, timestamp_ms: -7 },
                    cortexpb::Sample { value: 1.5, timestamp_ms: 1_700_000_000_000 + i },
                ],
                created_timestamp: if i % 2 == 0 { 0 } else { 123_456 },
                ..Default::default()
            };
            if i % 4 == 0 {
                ts.exemplars = vec![
                    cortexpb::Exemplar {
                        labels: vec![mk("trace_id", &format!("t{i}")), mk("job", "api")],
                        value: 0.0,
                        timestamp_ms: 0,
                    },
                    cortexpb::Exemplar {
                        labels: vec![],
                        value: -0.0,
                        timestamp_ms: 9,
                    },
                    cortexpb::Exemplar {
                        labels: vec![mk("a", "b")],
                        value: 2.5,
                        timestamp_ms: -1,
                    },
                ];
            }
            if i % 5 == 0 {
                ts.histograms = vec![cortexpb::Histogram {
                    sum: 12.5,
                    schema: -3,
                    zero_threshold: 0.001,
                    positive_deltas: vec![1, -2, 3],
                    timestamp: 77,
                    ..Default::default()
                }];
            }
            req.timeseries.push(ts);
        }
        req.metadata = vec![
            cortexpb::MetricMetadata {
                r#type: 1,
                metric_family_name: "metric_a".into(),
                help: "help for a".into(),
                unit: "seconds".into(),
            },
            cortexpb::MetricMetadata {
                r#type: 1,
                metric_family_name: "metric_a".into(),
                help: "help for a".into(),
                unit: "seconds".into(),
            },
            cortexpb::MetricMetadata {
                r#type: 2,
                metric_family_name: "metric_a".into(),
                help: "different".into(),
                unit: "".into(),
            },
            cortexpb::MetricMetadata {
                r#type: 3,
                metric_family_name: "unmatched_metric".into(),
                help: "unmatched help".into(),
                unit: "bytes".into(),
            },
            cortexpb::MetricMetadata {
                r#type: 0,
                metric_family_name: "metric_b".into(),
                help: "".into(),
                unit: "".into(),
            },
        ];
        req
    }

    #[test]
    fn streaming_rw2_matches_reference_encoding() {
        assert_stream_matches(&rich_request());
        assert_stream_matches(&sample_write_request());

        let mut no_flags = rich_request();
        no_flags.source = 0;
        no_flags.skip_label_validation = false;
        no_flags.skip_label_count_validation = false;
        assert_stream_matches(&no_flags);

        let mut rule = rich_request();
        rule.source = 2;
        rule.skip_label_count_validation = false;
        assert_stream_matches(&rule);

        let mut no_md = rich_request();
        no_md.metadata.clear();
        assert_stream_matches(&no_md);

        let mut md_only = rich_request();
        md_only.timeseries.clear();
        assert_stream_matches(&md_only);

        // Many unique symbols force the intern table to grow.
        let mut many = cortexpb::WriteRequest::default();
        for i in 0..3000 {
            many.timeseries.push(cortexpb::TimeSeries {
                labels: vec![
                    cortexpb::LabelPair::from_strs("__name__", "m"),
                    cortexpb::LabelPair::from_strs(format!("l{i}"), format!("value-number-{i}")),
                ],
                samples: vec![cortexpb::Sample { value: 1.0, timestamp_ms: i }],
                ..Default::default()
            });
        }
        assert_stream_matches(&many);
        // Scratch reuse must not leak state between calls.
        assert_stream_matches(&sample_write_request());
    }

    #[test]
    fn streaming_rw2_splits_above_max_size_and_roundtrips() {
        let req = rich_request();
        let full = reference_rw2_bytes(&req).len();
        let recs = serialize_rw2_split(&req, full / 3).unwrap().0;
        assert!(recs.len() > 1);
        let expected =
            from_write_request_to_rw2(&req, V2_RECORD_SYMBOL_OFFSET, Some(v2_common_symbols()))
                .unwrap();
        let parts = split_write_request_by_max_marshal_size_rw2(
            &expected,
            full,
            full / 3,
            V2_RECORD_SYMBOL_OFFSET,
            v2_common_symbols(),
        );
        assert_eq!(recs.len(), parts.len());
        for (r, p) in recs.iter().zip(&parts) {
            assert_eq!(r.as_ref(), p.encode_to_vec().as_slice());
        }
    }

    #[test]
    fn streaming_rw2_invalid_utf8_falls_back_and_rejects_rw2_input() {
        let req = cortexpb::WriteRequest {
            timeseries: vec![cortexpb::TimeSeries {
                labels: vec![cortexpb::LabelPair {
                    name: Bytes::from_static(b"k\xff"),
                    value: Bytes::from_static(b"v\xfe"),
                }],
                samples: vec![cortexpb::Sample { value: 1.0, timestamp_ms: 1 }],
                ..Default::default()
            }],
            ..Default::default()
        };
        let got = serialize_rw2_split(&req, 0).unwrap().0;
        let want = encode_write_request_rw2_split_raw_bytes(
            &req,
            0,
            V2_RECORD_SYMBOL_OFFSET,
            Some(v2_common_symbols()),
        )
        .unwrap();
        assert_eq!(got.len(), want.len());
        assert_eq!(got[0].as_ref(), want[0].as_slice());

        let rw2 = cortexpb::WriteRequest {
            timeseries_rw2: vec![cortexpb::TimeSeriesRw2::default()],
            ..Default::default()
        };
        assert!(matches!(
            serialize_rw2_split(&rw2, 0),
            Err(RecordCodecError::EncodeRw2(EncodeRw2Error::AlreadyRw2))
        ));
    }

    #[test]
    fn test_record_splitting() {
        let mut req = cortexpb::WriteRequest::default();
        for i in 0..20 {
            req.timeseries.push(cortexpb::TimeSeries {
                labels: vec![
                    cortexpb::LabelPair::from_static("__name__", "metric_a"),
                    cortexpb::LabelPair {
                        name: Bytes::from_static(b"idx"),
                        value: Bytes::from(format!("series_{i:04}")),
                    },
                ],
                samples: vec![cortexpb::Sample {
                    value: i as f64,
                    timestamp_ms: 1000 + i,
                }],
                ..Default::default()
            });
        }
        for ver in [RecordVersion::V1, RecordVersion::V2] {
            let (recs, _) = RecordSerializer::new(ver)
                .to_records("ingest", 0, "t1", &req, 200)
                .unwrap();
            assert!(recs.len() > 1);
            let mut scratch = WriteRequestScratch::new();
            let mut total_series = 0;
            for rec in &recs {
                let v = parse_record_version(
                    rec.headers.iter().map(|(k, v)| (k.as_str(), v.as_ref())),
                );
                let dec = deserialize_record_content(&rec.value, v, &mut scratch).unwrap();
                total_series += dec.timeseries_len();
            }
            assert_eq!(total_series, 20);
        }
    }

    #[test]
    fn test_max_rw2_series_size_accounts_for_empty_metadata_and_symbols_size_proto() {
        let ts = cortexpb::TimeSeriesRw2 {
            labels_refs: vec![1, 65],
            samples: vec![cortexpb::Sample {
                value: 1.0,
                timestamp_ms: 1000,
            }],
            metadata: None,
            ..Default::default()
        };
        let symbols = vec!["".to_string(), "foo".to_string()];
        let (series_size, syms_size) =
            max_rw2_series_size_after_resymbolization(&ts, &symbols, 64);
        // Must include +2 for missing MetadataRW2 (0x2a 0x00) and 2*(sym_upper-1) + 4 for syms.
        let sym_upper = 1 + mimir_proto::prost::length_delimiter_len(symbols.len() + 64);
        assert!(series_size >= ts.encoded_len() + 2 + 2 * (sym_upper - 1));
        // help_ref=0 (2 bytes) + unit_ref=0 (2 bytes) + "foo" (5 bytes) = 9 bytes.
        assert_eq!(syms_size, 9);

        let mut table = FastSymbolsTable::new(10);
        table.configure_common_symbols(64, Some(v2_common_symbols()));
        assert_eq!(table.symbols_size_proto(), 0);
        table.symbolize("foo");
        // Tag 4 (1) + len varint (1) + "foo" (3) = 5 bytes, excluding "".
        assert_eq!(table.symbols_size_proto(), 5);
    }

    #[test]
    fn d1_6_v2_serializer_preserves_non_utf8_bytes_and_rejects_symbols_rw2() {
        // Non-empty symbols_rw2 with empty timeseries_rw2 must still be rejected as AlreadyRw2.
        let rw2_symbols_only = cortexpb::WriteRequest {
            symbols_rw2: vec!["".to_string(), "sym".to_string()],
            ..Default::default()
        };
        let err = RecordSerializer::new(RecordVersion::V2)
            .to_records("ingest", 0, "t1", &rw2_symbols_only, 1024)
            .unwrap_err();
        assert!(
            matches!(err, RecordCodecError::EncodeRw2(EncodeRw2Error::AlreadyRw2)),
            "expected AlreadyRw2, got {err:?}"
        );

        // Non-UTF-8 label and exemplar bytes in RW1 must be preserved verbatim through V2 encoding/decoding.
        let bad_val = &[b'v', b'a', b'l', b'_', 0xff, 0xfe];
        let bad_ex_val = &[b'e', b'x', b'_', 0x80, 0x81];
        let req = cortexpb::WriteRequest {
            timeseries: vec![cortexpb::TimeSeries {
                labels: vec![
                    cortexpb::LabelPair::from_static("__name__", "non_utf8_metric"),
                    cortexpb::LabelPair {
                        name: Bytes::from_static(b"lbl\xfe"),
                        value: Bytes::from_static(bad_val),
                    },
                ],
                samples: vec![cortexpb::Sample {
                    value: 3.25,
                    timestamp_ms: 42_000,
                }],
                exemplars: vec![cortexpb::Exemplar {
                    labels: vec![cortexpb::LabelPair {
                        name: Bytes::from_static(b"trace\xff"),
                        value: Bytes::from_static(bad_ex_val),
                    }],
                    value: 1.0,
                    timestamp_ms: 42_000,
                }],
                ..Default::default()
            }],
            skip_label_validation: true,
            ..Default::default()
        };
        let (recs, _) = RecordSerializer::new(RecordVersion::V2)
            .to_records("ingest", 0, "t1", &req, 1024 * 1024)
            .unwrap();
        assert_eq!(recs.len(), 1);
        let mut scratch = WriteRequestScratch::new();
        let dec = deserialize_record_content(&recs[0].value, 2, &mut scratch).unwrap();
        let ts = dec.timeseries().next().unwrap();
        let lbls: Vec<(&[u8], &[u8])> = ts.labels().map(|l| (l.name, l.value)).collect();
        assert_eq!(
            lbls,
            vec![(&b"__name__"[..], &b"non_utf8_metric"[..]), (&b"lbl\xfe"[..], &bad_val[..])]
        );
        let ex = ts.exemplars().next().unwrap();
        let ex_lbls: Vec<(&[u8], &[u8])> = ex.labels().map(|l| (l.name, l.value)).collect();
        assert_eq!(ex_lbls, vec![(&b"trace\xff"[..], &bad_ex_val[..])]);
    }

    fn decode_rw1<'a, 's>(
        bytes: &'a [u8],
        scratch: &'s mut WriteRequestScratch,
    ) -> BorrowedWriteRequest<'a, 's> {
        deserialize_record_content(bytes, 1, scratch).unwrap()
    }

    fn assert_borrowed_matches(
        b: &BorrowedWriteRequest<'_, '_>,
        indexes: &[usize],
        init_md: usize,
        max_size: usize,
    ) {
        let owned = b.to_owned_write_request();
        let ser = RecordSerializer::new(RecordVersion::V2);
        let (got, got_size) = ser
            .borrowed_to_records(
                "t",
                3,
                "tenant",
                b,
                indexes,
                init_md,
                max_size,
                b.is_labels_utf8_validated(),
            )
            .unwrap();
        if indexes.is_empty() {
            assert!(got.is_empty());
            assert_eq!(got_size, 0);
            return;
        }
        let sub = owned.for_indexes(indexes, init_md);
        let (want, want_size) = ser.to_records("t", 3, "tenant", &sub, max_size).unwrap();
        assert_eq!(got_size, want_size, "input size {indexes:?}");
        assert_eq!(got.len(), want.len());
        for (g, w) in got.iter().zip(&want) {
            assert_eq!(g.topic, w.topic);
            assert_eq!(g.partition, w.partition);
            assert_eq!(g.key, w.key);
            assert_eq!(g.headers, w.headers);
            assert_eq!(g.value, w.value, "value {indexes:?}");
        }
        assert_eq!(want_size, sub.encoded_len());
    }

    fn partition_indexes(n_ts: usize, n_md: usize, parts: usize) -> Vec<Vec<usize>> {
        let mut out = vec![Vec::new(); parts];
        for i in 0..n_ts {
            out[i % parts].push(i);
        }
        for j in 0..n_md {
            out[(j * 3 + 1) % parts].push(n_ts + j);
        }
        out
    }

    #[test]
    fn borrowed_to_records_matches_materialized_rw1_and_rw2_decoded() {
        let req = rich_request();
        let rw1 = req.encode_to_vec();
        let rw2 = reference_rw2_bytes(&req);
        let mut s1 = WriteRequestScratch::new();
        let mut s2 = WriteRequestScratch::new();
        let b1 = decode_rw1(&rw1, &mut s1);
        let b2 = deserialize_record_content(&rw2, 2, &mut s2).unwrap();
        assert!(b2.is_labels_utf8_validated());
        for b in [&b1, &b2] {
            let n_ts = b.timeseries_len();
            let n_md = b.metadata_len();
            assert!(n_ts >= 40 && n_md >= 1);
            for parts in [1usize, 4, 7] {
                for idx in partition_indexes(n_ts, n_md, parts) {
                    assert_borrowed_matches(b, &idx, n_ts, 0);
                    assert_borrowed_matches(b, &idx, n_ts, MAX_PRODUCER_RECORD_DATA_BYTES_LIMIT);
                }
            }
            let all: Vec<usize> = (0..n_ts + n_md).collect();
            assert_borrowed_matches(b, &all, n_ts, 0);
            assert_borrowed_matches(b, &[], n_ts, 0);
            assert_borrowed_matches(b, &[n_ts, n_ts + 3], n_ts, 0);
            assert_borrowed_matches(b, &[n_ts + 4, 2, n_ts + 1, 0], n_ts, 0);
            assert_borrowed_matches(b, &[0], n_ts, 0);
            // >max_size falls back to the split path
            assert_borrowed_matches(b, &all, n_ts, 600);
        }
    }

    #[test]
    fn borrowed_to_records_flag_variants_and_plain() {
        for tweak in 0..4 {
            let mut req = rich_request();
            match tweak {
                0 => {
                    req.source = 0;
                    req.skip_label_validation = false;
                    req.skip_label_count_validation = false;
                }
                1 => req.source = 2,
                2 => req.metadata.clear(),
                _ => req.timeseries.clear(),
            }
            let rw1 = req.encode_to_vec();
            let mut s = WriteRequestScratch::new();
            let b = decode_rw1(&rw1, &mut s);
            let n_ts = b.timeseries_len();
            let n_md = b.metadata_len();
            for idx in partition_indexes(n_ts, n_md, 4) {
                assert_borrowed_matches(&b, &idx, n_ts, 0);
            }
        }
        let req = sample_write_request();
        let rw1 = req.encode_to_vec();
        let mut s = WriteRequestScratch::new();
        let b = decode_rw1(&rw1, &mut s);
        assert_borrowed_matches(&b, &[0], 1, 0);
    }

    #[test]
    fn borrowed_to_records_unique_symbols_grow_table() {
        let mut many = cortexpb::WriteRequest::default();
        for i in 0..3000 {
            many.timeseries.push(cortexpb::TimeSeries {
                labels: vec![
                    cortexpb::LabelPair::from_strs("__name__", "m"),
                    cortexpb::LabelPair::from_strs(format!("l{i}"), format!("value-number-{i}")),
                ],
                samples: vec![cortexpb::Sample { value: 1.0, timestamp_ms: i }],
                ..Default::default()
            });
        }
        let rw1 = many.encode_to_vec();
        let mut s = WriteRequestScratch::new();
        let b = decode_rw1(&rw1, &mut s);
        let all: Vec<usize> = (0..3000).collect();
        assert_borrowed_matches(&b, &all, 3000, 0);
        assert_borrowed_matches(&b, &all, 3000, 20_000);
    }

    #[test]
    fn borrowed_to_records_invalid_utf8_falls_back_exactly() {
        let mut req = rich_request();
        req.timeseries[1].labels[2] = cortexpb::LabelPair {
            name: Bytes::from_static(b"bad"),
            value: Bytes::from_static(&[0xff, 0xfe, b'x']),
        };
        let rw1 = req.encode_to_vec();
        let mut s = WriteRequestScratch::new();
        let b = decode_rw1(&rw1, &mut s);
        assert!(!b.is_labels_utf8_validated());
        let n_ts = b.timeseries_len();
        let idx: Vec<usize> = (0..n_ts + b.metadata_len()).collect();
        assert_borrowed_matches(&b, &idx, n_ts, 0);
        assert_borrowed_matches(&b, &[1, 2], n_ts, 0);
    }

    #[test]
    fn borrowed_to_records_v0_v1_delegate() {
        let req = rich_request();
        let rw1 = req.encode_to_vec();
        let mut s = WriteRequestScratch::new();
        let b = decode_rw1(&rw1, &mut s);
        let n_ts = b.timeseries_len();
        let idx = [0usize, 5, n_ts + 1];
        for v in [RecordVersion::V0, RecordVersion::V1] {
            let ser = RecordSerializer::new(v);
            let (got, gs) = ser
                .borrowed_to_records("t", 1, "x", &b, &idx, n_ts, 0, false)
                .unwrap();
            let sub = b.to_owned_write_request().for_indexes(&idx, n_ts);
            let (want, ws) = ser.to_records("t", 1, "x", &sub, 0).unwrap();
            assert_eq!(gs, ws);
            assert_eq!(got.len(), want.len());
            assert_eq!(got[0].value, want[0].value);
            assert_eq!(got[0].headers, want[0].headers);
        }
    }

    #[test]
    fn to_records_v2_input_size_equals_encoded_len() {
        let ser = RecordSerializer::new(RecordVersion::V2);
        for req in [rich_request(), sample_write_request()] {
            let (_, size) = ser.to_records("t", 0, "x", &req, 0).unwrap();
            assert_eq!(size, req.encoded_len());
            let (_, size) = ser.to_records("t", 0, "x", &req, 700).unwrap();
            assert_eq!(size, req.encoded_len());
        }
    }

    #[test]
    fn v0_v1_metadata_only_record_size_respects_max_size_with_shorter_raw_series() {
        // Canonical prost encodes repeated sint64 positive_deltas (field 12) as packed:
        // tag 0x62 + len 0x01 + zigzag(1)=0x02 (3 bytes).
        // Valid unpacked proto3 wire encoding is tag 0x60 + zigzag(1)=0x02 (2 bytes) — 1 byte shorter.
        let unpacked_hist = [0x60u8, 0x02]; // field 12 varint (unpacked sint64), zigzag(1) = 2
        let mut raw_ts = vec![(4 << 3) | 2, unpacked_hist.len() as u8]; // TimeSeries.histograms field 4
        raw_ts.extend_from_slice(&unpacked_hist);

        let ts = cortexpb::TimeSeries::decode(raw_ts.as_slice()).unwrap();
        assert_eq!(ts.histograms.len(), 1);
        assert_eq!(ts.histograms[0].positive_deltas, vec![1]);
        assert!(
            raw_ts.len() < ts.encoded_len(),
            "expected unpacked raw series ({}) to be shorter than canonical ({})",
            raw_ts.len(),
            ts.encoded_len()
        );

        let m1 = cortexpb::MetricMetadata {
            r#type: 1,
            metric_family_name: "metric_alpha".to_string(),
            help: "help alpha payload".to_string(),
            unit: "bytes".to_string(),
        };
        let m2 = cortexpb::MetricMetadata {
            r#type: 2,
            metric_family_name: "metric_beta".to_string(),
            help: "help beta payload".to_string(),
            unit: "seconds".to_string(),
        };

        let md_only = cortexpb::WriteRequest {
            metadata: vec![m1.clone(), m2.clone()],
            ..Default::default()
        };
        let md_only_size = md_only.encoded_len();
        // Boundary: the two metadata entries together total max_size + 1.
        let max_size = md_only_size - 1;
        assert!(
            embedded_message_field_size(raw_ts.len()) <= max_size,
            "single series should fit in max_size"
        );

        let req = cortexpb::WriteRequest {
            timeseries: vec![ts.clone()],
            metadata: vec![m1.clone(), m2.clone()],
            ..Default::default()
        };
        let raw_slots = [Some(Bytes::from(raw_ts))];

        for version in [RecordVersion::V0, RecordVersion::V1] {
            let (records, _) = RecordSerializer::new(version)
                .to_records_with_raw("ingest", 0, "tenant-a", &req, Some(&raw_slots), max_size)
                .unwrap();
            assert_eq!(
                records.len(),
                3,
                "version={version:?}: expected 1 series + 2 split metadata records, got {}",
                records.len()
            );
            let mut decoded_series = Vec::new();
            let mut decoded_md = Vec::new();
            for rec in &records {
                assert!(
                    rec.value.len() <= max_size,
                    "version={version:?}: emitted record len {} exceeded max_size {max_size}",
                    rec.value.len()
                );
                let part = cortexpb::WriteRequest::decode(rec.value.as_ref()).unwrap();
                decoded_series.extend(part.timeseries);
                decoded_md.extend(part.metadata);
            }
            assert_eq!(decoded_series, vec![ts.clone()]);
            assert_eq!(decoded_md, vec![m1.clone(), m2.clone()]);
        }
    }
}
