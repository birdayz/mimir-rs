//! Ported from github.com/grafana/mimir/pkg/mimirtool/commands/remote_read.go.

use std::path::Path;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::{DateTime, Utc};
use mimir_promql::labels::{LabelMatcher, MatchType, METRIC_NAME};
use mimir_promql::{new_parser, Options, Parser};
use mimir_tsdb::chunkenc::{EncodedChunk, Encoding, FloatHistogram, Histogram};
use mimir_tsdb::compact::{decode_chunk_samples, BlockWriter, SampleValue};
use mimir_tsdb::db::{Tsdb, TsdbOptions, TsdbReadOnly};
use mimir_tsdb::labels::Labels;
use mimir_tsdb::matcher::LabelMatcher as TsdbLabelMatcher;
use mimir_tsdb::querier::QuerySeries;
use ulid::Ulid;
use url::Url;

use crate::env_var::EnvVarNames;
use crate::kingpin::Context as KingpinContext;
use crate::log::Logger;

#[allow(non_upper_case_globals)]
pub const DefaultChunkedReadLimit: u64 = 50_000_000;
pub const DEFAULT_CHUNKED_READ_LIMIT: u64 = DefaultChunkedReadLimit;
pub const DEFAULT_BLOCK_DURATION: Duration = Duration::from_secs(2 * 60 * 60);
const SAMPLES_CONTENT_TYPE: &str = "application/x-protobuf";
const CHUNKED_CONTENT_TYPE: &str =
    "application/x-streamed-protobuf; proto=prometheus.ChunkedReadResponse";

/// Prompb wire types used by the remote read protocol and the local test server.
pub mod prompb {
    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    #[repr(i32)]
    #[allow(non_camel_case_types)]
    pub enum LabelMatcherType {
        #[default]
        LabelMatcher_EQ = 0,
        LabelMatcher_NEQ = 1,
        LabelMatcher_RE = 2,
        LabelMatcher_NRE = 3,
    }

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    #[repr(i32)]
    #[allow(non_camel_case_types)]
    pub enum ChunkEncoding {
        #[default]
        Chunk_UNKNOWN = 0,
        Chunk_XOR = 1,
        Chunk_HISTOGRAM = 2,
        Chunk_FLOAT_HISTOGRAM = 3,
        Chunk_XOR2 = 4,
        Chunk_HISTOGRAM_ST = 5,
        Chunk_FLOAT_HISTOGRAM_ST = 6,
    }

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    #[repr(i32)]
    #[allow(non_camel_case_types)]
    pub enum ReadRequestResponseType {
        #[default]
        ReadRequest_SAMPLES = 0,
        ReadRequest_STREAMED_XOR_CHUNKS = 1,
    }

    #[derive(Clone, Debug, Default, PartialEq)]
    pub struct ReadRequest {
        pub queries: Vec<Query>,
        pub accepted_response_types: Vec<i32>,
    }

    #[derive(Clone, Debug, Default, PartialEq)]
    pub struct Query {
        pub start_timestamp_ms: i64,
        pub end_timestamp_ms: i64,
        pub matchers: Vec<LabelMatcher>,
    }

    #[derive(Clone, Debug, Default, PartialEq)]
    pub struct LabelMatcher {
        pub r#type: i32,
        pub name: String,
        pub value: String,
    }

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub struct Label {
        pub name: String,
        pub value: String,
    }

    #[derive(Clone, Copy, Debug, Default, PartialEq)]
    pub struct Sample {
        pub value: f64,
        pub timestamp: i64,
    }

    #[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
    #[repr(i32)]
    #[allow(non_camel_case_types)]
    pub enum HistogramResetHint {
        #[default]
        Histogram_UNKNOWN = 0,
        Histogram_YES = 1,
        Histogram_NO = 2,
        Histogram_GAUGE = 3,
    }

    #[derive(Clone, Debug, Default, PartialEq)]
    pub struct BucketSpan {
        pub offset: i32,
        pub length: u32,
    }

    #[derive(Clone, Debug, Default, PartialEq)]
    pub struct Histogram {
        pub count_int: Option<u64>,
        pub count_float: Option<f64>,
        pub sum: f64,
        pub schema: i32,
        pub zero_threshold: f64,
        pub zero_count_int: Option<u64>,
        pub zero_count_float: Option<f64>,
        pub negative_spans: Vec<BucketSpan>,
        pub negative_deltas: Vec<i64>,
        pub negative_counts: Vec<f64>,
        pub positive_spans: Vec<BucketSpan>,
        pub positive_deltas: Vec<i64>,
        pub positive_counts: Vec<f64>,
        pub reset_hint: i32,
        pub timestamp: i64,
        pub custom_values: Vec<f64>,
    }

    #[derive(Clone, Debug, Default, PartialEq)]
    pub struct TimeSeries {
        pub labels: Vec<Label>,
        pub samples: Vec<Sample>,
        pub histograms: Vec<Histogram>,
    }

    #[derive(Clone, Debug, Default, PartialEq)]
    pub struct QueryResult {
        pub timeseries: Vec<TimeSeries>,
    }

    #[derive(Clone, Debug, Default, PartialEq)]
    pub struct ReadResponse {
        pub results: Vec<QueryResult>,
    }

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub struct Chunk {
        pub min_time_ms: i64,
        pub max_time_ms: i64,
        pub r#type: i32,
        pub data: Vec<u8>,
    }

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub struct ChunkedSeries {
        pub labels: Vec<Label>,
        pub chunks: Vec<Chunk>,
    }

    #[derive(Clone, Debug, Default, PartialEq, Eq)]
    pub struct ChunkedReadResponse {
        pub chunked_series: Vec<ChunkedSeries>,
        pub query_index: i64,
    }

    impl Label {
        pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
            Self {
                name: name.into(),
                value: value.into(),
            }
        }
    }

    pub fn encode_to_vec<M: ProtoMessage>(message: &M) -> Vec<u8> {
        let mut out = Vec::new();
        message.encode(&mut out);
        out
    }

    pub fn decode_from_slice<M: ProtoMessage>(input: &[u8]) -> Result<M, String> {
        let mut message = M::default();
        message.decode(input)?;
        Ok(message)
    }

    pub trait ProtoMessage: Default {
        fn encode(&self, out: &mut Vec<u8>);
        fn decode(&mut self, input: &[u8]) -> Result<(), String>;
    }

    fn put_varint(mut value: u64, out: &mut Vec<u8>) {
        while value >= 0x80 {
            out.push((value as u8) | 0x80);
            value >>= 7;
        }
        out.push(value as u8);
    }

    fn put_key(field: u32, wire_type: u8, out: &mut Vec<u8>) {
        put_varint((u64::from(field) << 3) | u64::from(wire_type), out);
    }

    fn put_int64(field: u32, value: i64, out: &mut Vec<u8>) {
        put_key(field, 0, out);
        put_varint(value as u64, out);
    }

    fn put_bytes(field: u32, value: &[u8], out: &mut Vec<u8>) {
        put_key(field, 2, out);
        put_varint(value.len() as u64, out);
        out.extend_from_slice(value);
    }

    fn put_string(field: u32, value: &str, out: &mut Vec<u8>) {
        put_bytes(field, value.as_bytes(), out);
    }

    fn put_message<M: ProtoMessage>(field: u32, value: &M, out: &mut Vec<u8>) {
        let mut nested = Vec::new();
        value.encode(&mut nested);
        put_bytes(field, &nested, out);
    }

    fn read_varint(input: &[u8], pos: &mut usize) -> Result<u64, String> {
        let mut result = 0u64;
        for shift in (0..70).step_by(7) {
            let byte = *input
                .get(*pos)
                .ok_or_else(|| "unexpected EOF".to_string())?;
            *pos += 1;
            if shift == 63 && byte > 1 {
                return Err("varint overflow".to_string());
            }
            result |= u64::from(byte & 0x7f) << shift;
            if byte < 0x80 {
                return Ok(result);
            }
        }
        Err("varint overflow".to_string())
    }

    fn read_key(input: &[u8], pos: &mut usize) -> Result<(u32, u8), String> {
        let key = read_varint(input, pos)?;
        Ok(((key >> 3) as u32, (key & 7) as u8))
    }

    fn skip_field(input: &[u8], pos: &mut usize, wire_type: u8) -> Result<(), String> {
        match wire_type {
            0 => {
                read_varint(input, pos)?;
            }
            1 => *pos += 8,
            2 => {
                let len = read_varint(input, pos)? as usize;
                *pos = pos
                    .checked_add(len)
                    .ok_or_else(|| "length overflow".to_string())?;
            }
            5 => *pos += 4,
            _ => return Err(format!("unsupported wire type {wire_type}")),
        }
        if *pos > input.len() {
            return Err("unexpected EOF".to_string());
        }
        Ok(())
    }

    fn read_bytes(input: &[u8], pos: &mut usize) -> Result<Vec<u8>, String> {
        let len = read_varint(input, pos)? as usize;
        let end = pos
            .checked_add(len)
            .ok_or_else(|| "length overflow".to_string())?;
        if end > input.len() {
            return Err("unexpected EOF".to_string());
        }
        let out = input[*pos..end].to_vec();
        *pos = end;
        Ok(out)
    }

    fn read_string(input: &[u8], pos: &mut usize) -> Result<String, String> {
        String::from_utf8(read_bytes(input, pos)?).map_err(|err| err.to_string())
    }

    fn read_message<M: ProtoMessage>(input: &[u8], pos: &mut usize) -> Result<M, String> {
        let bytes = read_bytes(input, pos)?;
        let mut message = M::default();
        message.decode(&bytes)?;
        Ok(message)
    }

    impl ProtoMessage for ReadRequest {
        fn encode(&self, out: &mut Vec<u8>) {
            for query in &self.queries {
                put_message(1, query, out);
            }
            if !self.accepted_response_types.is_empty() {
                let mut packed = Vec::new();
                for value in &self.accepted_response_types {
                    put_varint(*value as u64, &mut packed);
                }
                put_bytes(2, &packed, out);
            }
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.queries.push(read_message(input, &mut pos)?),
                    2 if wire == 0 => self
                        .accepted_response_types
                        .push(read_varint(input, &mut pos)? as i32),
                    2 => {
                        let bytes = read_bytes(input, &mut pos)?;
                        let mut packed_pos = 0;
                        while packed_pos < bytes.len() {
                            self.accepted_response_types
                                .push(read_varint(&bytes, &mut packed_pos)? as i32);
                        }
                    }
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for Query {
        fn encode(&self, out: &mut Vec<u8>) {
            put_int64(1, self.start_timestamp_ms, out);
            put_int64(2, self.end_timestamp_ms, out);
            for matcher in &self.matchers {
                put_message(3, matcher, out);
            }
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.start_timestamp_ms = read_varint(input, &mut pos)? as i64,
                    2 => self.end_timestamp_ms = read_varint(input, &mut pos)? as i64,
                    3 => self.matchers.push(read_message(input, &mut pos)?),
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for LabelMatcher {
        fn encode(&self, out: &mut Vec<u8>) {
            put_varint(1 << 3, out);
            put_varint(self.r#type as u64, out);
            put_string(2, &self.name, out);
            put_string(3, &self.value, out);
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.r#type = read_varint(input, &mut pos)? as i32,
                    2 => self.name = read_string(input, &mut pos)?,
                    3 => self.value = read_string(input, &mut pos)?,
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for Label {
        fn encode(&self, out: &mut Vec<u8>) {
            put_string(1, &self.name, out);
            put_string(2, &self.value, out);
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.name = read_string(input, &mut pos)?,
                    2 => self.value = read_string(input, &mut pos)?,
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for Sample {
        fn encode(&self, out: &mut Vec<u8>) {
            put_key(1, 1, out);
            out.extend_from_slice(&self.value.to_bits().to_le_bytes());
            put_int64(2, self.timestamp, out);
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => {
                        if pos + 8 > input.len() {
                            return Err("unexpected EOF".to_string());
                        }
                        let mut bytes = [0u8; 8];
                        bytes.copy_from_slice(&input[pos..pos + 8]);
                        self.value = f64::from_bits(u64::from_le_bytes(bytes));
                        pos += 8;
                    }
                    2 => self.timestamp = read_varint(input, &mut pos)? as i64,
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for TimeSeries {
        fn encode(&self, out: &mut Vec<u8>) {
            for label in &self.labels {
                put_message(1, label, out);
            }
            for sample in &self.samples {
                put_message(2, sample, out);
            }
            for histogram in &self.histograms {
                put_message(4, histogram, out);
            }
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.labels.push(read_message(input, &mut pos)?),
                    2 => self.samples.push(read_message(input, &mut pos)?),
                    4 => self.histograms.push(read_message(input, &mut pos)?),
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    fn zigzag32(value: u32) -> i32 {
        ((value >> 1) as i32) ^ -((value & 1) as i32)
    }

    fn zigzag64(value: u64) -> i64 {
        ((value >> 1) as i64) ^ -((value & 1) as i64)
    }

    fn put_fixed64(field: u32, value: f64, out: &mut Vec<u8>) {
        put_key(field, 1, out);
        out.extend_from_slice(&value.to_bits().to_le_bytes());
    }

    fn read_fixed64(input: &[u8], pos: &mut usize) -> Result<f64, String> {
        let end = pos.checked_add(8).ok_or_else(|| "length overflow".to_string())?;
        if end > input.len() {
            return Err("unexpected EOF".to_string());
        }
        let mut bytes = [0u8; 8];
        bytes.copy_from_slice(&input[*pos..end]);
        *pos = end;
        Ok(f64::from_bits(u64::from_le_bytes(bytes)))
    }

    impl ProtoMessage for BucketSpan {
        fn encode(&self, out: &mut Vec<u8>) {
            put_key(1, 0, out);
            put_varint(
                u64::from(((self.offset as u32) << 1) ^ ((self.offset >> 31) as u32)),
                out,
            );
            put_varint(2 << 3, out);
            put_varint(self.length as u64, out);
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.offset = zigzag32(read_varint(input, &mut pos)? as u32),
                    2 => self.length = read_varint(input, &mut pos)? as u32,
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for Histogram {
        fn encode(&self, out: &mut Vec<u8>) {
            if let Some(value) = self.count_int {
                put_key(1, 0, out);
                put_varint(value, out);
            }
            if let Some(value) = self.count_float {
                put_fixed64(2, value, out);
            }
            if self.sum != 0.0 {
                put_fixed64(3, self.sum, out);
            }
            if self.schema != 0 {
                put_key(4, 0, out);
                put_varint(
                    u64::from(((self.schema as u32) << 1) ^ ((self.schema >> 31) as u32)),
                    out,
                );
            }
            if self.zero_threshold != 0.0 {
                put_fixed64(5, self.zero_threshold, out);
            }
            if let Some(value) = self.zero_count_int {
                put_key(6, 0, out);
                put_varint(value, out);
            }
            if let Some(value) = self.zero_count_float {
                put_fixed64(7, value, out);
            }
            for span in &self.negative_spans {
                put_message(8, span, out);
            }
            if !self.negative_deltas.is_empty() {
                let mut packed = Vec::new();
                for value in &self.negative_deltas {
                    let zz = ((*value as u64) << 1) ^ ((*value >> 63) as u64);
                    put_varint(zz, &mut packed);
                }
                put_bytes(9, &packed, out);
            }
            if !self.negative_counts.is_empty() {
                let mut packed = Vec::new();
                for value in &self.negative_counts {
                    packed.extend_from_slice(&value.to_bits().to_le_bytes());
                }
                put_bytes(10, &packed, out);
            }
            for span in &self.positive_spans {
                put_message(11, span, out);
            }
            if !self.positive_deltas.is_empty() {
                let mut packed = Vec::new();
                for value in &self.positive_deltas {
                    let zz = ((*value as u64) << 1) ^ ((*value >> 63) as u64);
                    put_varint(zz, &mut packed);
                }
                put_bytes(12, &packed, out);
            }
            if !self.positive_counts.is_empty() {
                let mut packed = Vec::new();
                for value in &self.positive_counts {
                    packed.extend_from_slice(&value.to_bits().to_le_bytes());
                }
                put_bytes(13, &packed, out);
            }
            if self.reset_hint != 0 {
                put_key(14, 0, out);
                put_varint(self.reset_hint as u64, out);
            }
            if self.timestamp != 0 {
                put_int64(15, self.timestamp, out);
            }
            if !self.custom_values.is_empty() {
                let mut packed = Vec::new();
                for value in &self.custom_values {
                    packed.extend_from_slice(&value.to_bits().to_le_bytes());
                }
                put_bytes(16, &packed, out);
            }
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.count_int = Some(read_varint(input, &mut pos)?),
                    2 => self.count_float = Some(read_fixed64(input, &mut pos)?),
                    3 => self.sum = read_fixed64(input, &mut pos)?,
                    4 => self.schema = zigzag32(read_varint(input, &mut pos)? as u32),
                    5 => self.zero_threshold = read_fixed64(input, &mut pos)?,
                    6 => self.zero_count_int = Some(read_varint(input, &mut pos)?),
                    7 => self.zero_count_float = Some(read_fixed64(input, &mut pos)?),
                    8 => self.negative_spans.push(read_message(input, &mut pos)?),
                    9 if wire == 0 => {
                        self.negative_deltas
                            .push(zigzag64(read_varint(input, &mut pos)?));
                    }
                    9 => {
                        let bytes = read_bytes(input, &mut pos)?;
                        let mut packed_pos = 0;
                        while packed_pos < bytes.len() {
                            self.negative_deltas
                                .push(zigzag64(read_varint(&bytes, &mut packed_pos)?));
                        }
                    }
                    10 => {
                        let bytes = read_bytes(input, &mut pos)?;
                        if bytes.len() % 8 != 0 {
                            return Err("unexpected EOF".to_string());
                        }
                        for chunk in bytes.as_chunks::<8>().0 {
                            self.negative_counts.push(f64::from_bits(u64::from_le_bytes(
                                *chunk,
                            )));
                        }
                    }
                    11 => self.positive_spans.push(read_message(input, &mut pos)?),
                    12 if wire == 0 => {
                        self.positive_deltas
                            .push(zigzag64(read_varint(input, &mut pos)?));
                    }
                    12 => {
                        let bytes = read_bytes(input, &mut pos)?;
                        let mut packed_pos = 0;
                        while packed_pos < bytes.len() {
                            self.positive_deltas
                                .push(zigzag64(read_varint(&bytes, &mut packed_pos)?));
                        }
                    }
                    13 => {
                        let bytes = read_bytes(input, &mut pos)?;
                        if bytes.len() % 8 != 0 {
                            return Err("unexpected EOF".to_string());
                        }
                        for chunk in bytes.as_chunks::<8>().0 {
                            self.positive_counts.push(f64::from_bits(u64::from_le_bytes(
                                *chunk,
                            )));
                        }
                    }
                    14 => self.reset_hint = read_varint(input, &mut pos)? as i32,
                    15 => self.timestamp = read_varint(input, &mut pos)? as i64,
                    16 => {
                        let bytes = read_bytes(input, &mut pos)?;
                        if bytes.len() % 8 != 0 {
                            return Err("unexpected EOF".to_string());
                        }
                        for chunk in bytes.as_chunks::<8>().0 {
                            self.custom_values.push(f64::from_bits(u64::from_le_bytes(
                                *chunk,
                            )));
                        }
                    }
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for QueryResult {
        fn encode(&self, out: &mut Vec<u8>) {
            for series in &self.timeseries {
                put_message(1, series, out);
            }
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.timeseries.push(read_message(input, &mut pos)?),
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for ReadResponse {
        fn encode(&self, out: &mut Vec<u8>) {
            for result in &self.results {
                put_message(1, result, out);
            }
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.results.push(read_message(input, &mut pos)?),
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for Chunk {
        fn encode(&self, out: &mut Vec<u8>) {
            put_int64(1, self.min_time_ms, out);
            put_int64(2, self.max_time_ms, out);
            put_key(3, 0, out);
            put_varint(self.r#type as u64, out);
            put_bytes(4, &self.data, out);
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.min_time_ms = read_varint(input, &mut pos)? as i64,
                    2 => self.max_time_ms = read_varint(input, &mut pos)? as i64,
                    3 => self.r#type = read_varint(input, &mut pos)? as i32,
                    4 => self.data = read_bytes(input, &mut pos)?,
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for ChunkedSeries {
        fn encode(&self, out: &mut Vec<u8>) {
            for label in &self.labels {
                put_message(1, label, out);
            }
            for chunk in &self.chunks {
                put_message(2, chunk, out);
            }
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.labels.push(read_message(input, &mut pos)?),
                    2 => self.chunks.push(read_message(input, &mut pos)?),
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }

    impl ProtoMessage for ChunkedReadResponse {
        fn encode(&self, out: &mut Vec<u8>) {
            for series in &self.chunked_series {
                put_message(1, series, out);
            }
            put_int64(2, self.query_index, out);
        }

        fn decode(&mut self, input: &[u8]) -> Result<(), String> {
            let mut pos = 0;
            while pos < input.len() {
                let (field, wire) = read_key(input, &mut pos)?;
                match field {
                    1 => self.chunked_series.push(read_message(input, &mut pos)?),
                    2 => self.query_index = read_varint(input, &mut pos)? as i64,
                    _ => skip_field(input, &mut pos, wire)?,
                }
            }
            Ok(())
        }
    }
}

use prompb::{decode_from_slice, encode_to_vec};
pub use prompb::{
    Chunk, ChunkedReadResponse, ChunkedSeries, Label, Query, ReadRequest, ReadResponse, Sample,
    TimeSeries,
};

/// selectorFlag implements kingpin.Value for parsing metric selectors into label matchers.
#[derive(Clone, Debug)]
pub struct SelectorFlag {
    pub selectors: Vec<Vec<LabelMatcher>>,
}

impl SelectorFlag {
    #[allow(clippy::new_ret_no_self)]
    pub fn new(selectors: &mut Vec<Vec<LabelMatcher>>) -> SelectorFlagRef<'_> {
        SelectorFlagRef { selectors }
    }

    pub fn set(&mut self, value: &str) -> Result<()> {
        set_selector(&mut self.selectors, value)
    }

    pub fn string(&self) -> String {
        selector_string(&self.selectors)
    }
}

pub struct SelectorFlagRef<'a> {
    pub selectors: &'a mut Vec<Vec<LabelMatcher>>,
}

impl SelectorFlagRef<'_> {
    pub fn set(&mut self, value: &str) -> Result<()> {
        set_selector(self.selectors, value)
    }

    pub fn string(&self) -> String {
        selector_string(self.selectors)
    }
}

pub fn parse_selectors(selectors: &[&str]) -> Result<Vec<Vec<LabelMatcher>>> {
    let mut result = Vec::new();
    for selector in selectors {
        result.push(parse_selector(selector)?);
    }
    Ok(result)
}

fn parse_selector(selector: &str) -> Result<Vec<LabelMatcher>> {
    let parser = new_parser(Options::default());
    let (matchers, err) = parser.parse_metric_selector(selector);
    if let Err(err) = err {
        return Err(anyhow!("error parsing selector '{selector}': {err}"));
    }
    matchers.ok_or_else(|| anyhow!("error parsing selector '{selector}': no matchers"))
}

fn set_selector(selectors: &mut Vec<Vec<LabelMatcher>>, value: &str) -> Result<()> {
    selectors.push(parse_selector(value)?);
    Ok(())
}

fn selector_string(selectors: &[Vec<LabelMatcher>]) -> String {
    selectors
        .iter()
        .map(|matchers| {
            let mut sorted = matchers.clone();
            sorted.sort_by(|a, b| a.name.cmp(&b.name));
            let inner = sorted
                .iter()
                .map(|m| m.to_string())
                .collect::<Vec<_>>()
                .join(",");
            format!("{{{inner}}}")
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn matcher_to_prompb(matcher: &LabelMatcher) -> prompb::LabelMatcher {
    let r#type = match matcher.match_type {
        MatchType::Equal => prompb::LabelMatcherType::LabelMatcher_EQ,
        MatchType::NotEqual => prompb::LabelMatcherType::LabelMatcher_NEQ,
        MatchType::RegexMatch => prompb::LabelMatcherType::LabelMatcher_RE,
        MatchType::RegexNotMatch => prompb::LabelMatcherType::LabelMatcher_NRE,
    };
    prompb::LabelMatcher {
        r#type: r#type as i32,
        name: matcher.name.clone(),
        value: matcher.value.clone(),
    }
}

fn labels_to_prompb(labels: &Labels) -> Vec<Label> {
    labels
        .iter()
        .map(|(name, value)| Label::new(name, value))
        .collect()
}

fn labels_from_prompb(labels: &[Label]) -> Labels {
    Labels::from_labels(
        labels
            .iter()
            .map(|l| mimir_tsdb::labels::Label::new(l.name.clone(), l.value.clone()))
            .collect(),
    )
}

fn decode_raw_snappy(input: &[u8]) -> Result<Vec<u8>> {
    mimir_proto::s2::decode(input).map_err(|err| anyhow!("snappy decode: {err}"))
}

fn encode_raw_snappy(input: &[u8]) -> Vec<u8> {
    mimir_proto::s2::encode_snappy(input)
}

#[derive(Clone, Debug, PartialEq)]
pub enum RemoteReadValue {
    Float(f64),
    Histogram(Box<Histogram>),
    FloatHistogram(Box<FloatHistogram>),
}

#[derive(Clone, Debug, PartialEq)]
pub struct RemoteReadSample {
    pub timestamp: i64,
    pub value: RemoteReadValue,
}

#[derive(Clone, Debug)]
pub struct RemoteReadSeries {
    pub labels: Labels,
    pub samples: Vec<RemoteReadSample>,
    pub chunks: Vec<(i64, i64, Vec<u8>, i32)>,
    /// Inclusive query window applied to chunk samples, like Prometheus' `chunkedSeriesIterator`.
    pub mint: i64,
    pub maxt: i64,
}

impl RemoteReadSeries {
    pub fn new(labels: Labels) -> Self {
        Self {
            labels,
            samples: Vec::new(),
            chunks: Vec::new(),
            mint: i64::MIN,
            maxt: i64::MAX,
        }
    }

    pub fn with_time_range(mut self, mint: i64, maxt: i64) -> Self {
        self.mint = mint;
        self.maxt = maxt;
        self
    }

    pub fn add_sample(&mut self, timestamp: i64, value: f64) {
        self.samples.push(RemoteReadSample {
            timestamp,
            value: RemoteReadValue::Float(value),
        });
    }

    pub fn add_histogram(&mut self, timestamp: i64, histogram: Histogram) {
        self.samples.push(RemoteReadSample {
            timestamp,
            value: RemoteReadValue::Histogram(Box::new(histogram)),
        });
    }

    pub fn add_float_histogram(&mut self, timestamp: i64, histogram: FloatHistogram) {
        self.samples.push(RemoteReadSample {
            timestamp,
            value: RemoteReadValue::FloatHistogram(Box::new(histogram)),
        });
    }

    pub fn add_chunk(&mut self, min_time: i64, max_time: i64, data: Vec<u8>, encoding: i32) {
        self.chunks.push((min_time, max_time, data, encoding));
    }

    pub fn iter_samples(&self) -> Result<Vec<(i64, f64)>> {
        Ok(self
            .iter_values()?
            .into_iter()
            .filter_map(|sample| match sample.value {
                RemoteReadValue::Float(value) => Some((sample.timestamp, value)),
                _ => None,
            })
            .collect())
    }

    pub fn iter_values(&self) -> Result<Vec<RemoteReadSample>> {
        let mut out = self.samples.clone();
        for (_, _, data, encoding) in &self.chunks {
            let encoding = match encoding {
                1 => Encoding::Xor,
                2 => Encoding::Histogram,
                3 => Encoding::FloatHistogram,
                4 => Encoding::Xor2,
                5 => Encoding::HistogramSt,
                6 => Encoding::FloatHistogramSt,
                _ => return Err(anyhow!("unknown chunk encoding {encoding}")),
            };
            let chunk = EncodedChunk::from_bytes(encoding, data.clone())
                .map_err(|err| anyhow!("decode chunk: {err}"))?;
            for sample in decode_chunk_samples(&chunk).map_err(|err| anyhow!("{err}"))? {
                if sample.t < self.mint || sample.t > self.maxt {
                    continue;
                }
                let value = match sample.value {
                    SampleValue::Float(value) => RemoteReadValue::Float(value),
                    SampleValue::Histogram(value) => RemoteReadValue::Histogram(value),
                    SampleValue::FloatHistogram(value) => {
                        RemoteReadValue::FloatHistogram(value)
                    }
                };
                out.push(RemoteReadSample {
                    timestamp: sample.t,
                    value,
                });
            }
        }
        out.sort_by_key(|sample| sample.timestamp);
        Ok(out)
    }
}

/// A source of series that is pulled one at a time, so a streamed response never has to be
/// held in memory as a whole.
trait SeriesStream: Send {
    fn next_series(&mut self) -> Result<Option<RemoteReadSeries>>;
}

#[derive(Default)]
pub struct SeriesSet {
    buffered: std::collections::VecDeque<RemoteReadSeries>,
    stream: Option<Box<dyn SeriesStream>>,
    current: Option<RemoteReadSeries>,
    err: Option<String>,
}

impl std::fmt::Debug for SeriesSet {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SeriesSet")
            .field("buffered", &self.buffered.len())
            .field("streaming", &self.stream.is_some())
            .field("err", &self.err)
            .finish()
    }
}

impl SeriesSet {
    pub fn new(series: Vec<RemoteReadSeries>) -> Self {
        Self {
            buffered: series.into(),
            stream: None,
            current: None,
            err: None,
        }
    }

    fn streaming(stream: Box<dyn SeriesStream>) -> Self {
        Self {
            buffered: Default::default(),
            stream: Some(stream),
            current: None,
            err: None,
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> bool {
        if self.err.is_some() {
            return false;
        }
        if let Some(series) = self.buffered.pop_front() {
            self.current = Some(series);
            return true;
        }
        let Some(stream) = self.stream.as_mut() else {
            self.current = None;
            return false;
        };
        match stream.next_series() {
            Ok(Some(series)) => {
                self.current = Some(series);
                true
            }
            Ok(None) => {
                self.stream = None;
                self.current = None;
                false
            }
            Err(err) => {
                self.stream = None;
                self.current = None;
                self.err = Some(err.to_string());
                false
            }
        }
    }

    pub fn at(&self) -> Option<&RemoteReadSeries> {
        self.current.as_ref()
    }

    pub fn err(&self) -> Option<&str> {
        self.err.as_deref()
    }
}

type QueryFn = Box<dyn Fn(DateTime<Utc>, DateTime<Utc>) -> Result<SeriesSet> + Send + Sync>;

#[derive(Clone, Debug)]
pub struct RemoteReadCommand {
    pub address: String,
    pub remote_read_path: String,
    pub tenant_id: String,
    pub api_key: String,
    pub api_user: String,
    pub tls_ca_path: String,
    pub tls_cert_path: String,
    pub tls_key_path: String,
    pub tls_insecure_skip_verify: bool,
    pub read_timeout: Duration,
    pub tsdb_path: String,
    pub selectors: Vec<Vec<LabelMatcher>>,
    pub from: String,
    pub to: String,
    pub read_size_limit: u64,
    pub block_duration: Duration,
    pub use_chunks: bool,
    pub logger: Logger,
}

impl Default for RemoteReadCommand {
    fn default() -> Self {
        let now = Utc::now();
        Self {
            address: String::new(),
            remote_read_path: "/prometheus/api/v1/read".to_string(),
            tenant_id: String::new(),
            api_key: String::new(),
            api_user: String::new(),
            tls_ca_path: String::new(),
            tls_cert_path: String::new(),
            tls_key_path: String::new(),
            tls_insecure_skip_verify: false,
            read_timeout: Duration::from_secs(30),
            tsdb_path: String::new(),
            selectors: Vec::new(),
            from: (now - chrono::Duration::hours(1)).to_rfc3339(),
            to: now.to_rfc3339(),
            read_size_limit: DefaultChunkedReadLimit,
            block_duration: DEFAULT_BLOCK_DURATION,
            use_chunks: true,
            logger: Logger::default(),
        }
    }
}

impl RemoteReadCommand {
    pub fn read_client(&self) -> Result<RemoteReadClient> {
        let address = Url::parse(&self.address)
            .or_else(|_| Url::parse(&format!("http://{}", self.address)))
            .context("parse address")?;
        let url = if self.remote_read_path.starts_with('/') {
            address.join(&self.remote_read_path)?
        } else {
            let path = Url::parse(&self.remote_read_path).context("parse remote read path")?;
            address.join(path.as_str())?
        };
        let http = self.http_client()?;
        self.logger.info(
            "created remote read client",
            &[("endpoint", redacted_url(&url))],
        );
        Ok(RemoteReadClient {
            url: url.to_string(),
            tenant_id: self.tenant_id.clone(),
            api_user: if self.api_user.is_empty() {
                self.tenant_id.clone()
            } else {
                self.api_user.clone()
            },
            api_key: self.api_key.clone(),
            timeout: self.read_timeout,
            read_size_limit: self.read_size_limit,
            use_chunks: self.use_chunks,
            logger: self.logger.clone(),
            http,
        })
    }

    /// Mirrors the `config_util.TLSConfig{CAFile, CertFile, KeyFile, InsecureSkipVerify}` that
    /// `remote.NewReadClient` receives; the client is built once and shared by every read.
    fn http_client(&self) -> Result<reqwest::blocking::Client> {
        let mut builder = reqwest::blocking::Client::builder()
            .timeout(effective_timeout(self.read_timeout))
            .http1_only()
            .no_proxy();
        if !self.tls_cert_path.is_empty() && self.tls_key_path.is_empty() {
            return Err(anyhow!(
                "exactly one of key or key_file must be configured when a client certificate is configured"
            ));
        }
        if !self.tls_key_path.is_empty() && self.tls_cert_path.is_empty() {
            return Err(anyhow!(
                "exactly one of cert or cert_file must be configured when a client key is configured"
            ));
        }
        let tls = crate::client::tls_config::TlsConfig {
            ca_path: self.tls_ca_path.clone(),
            cert_path: self.tls_cert_path.clone(),
            key_path: self.tls_key_path.clone(),
            insecure_skip_verify: self.tls_insecure_skip_verify,
            ..Default::default()
        };
        if let Some(resolved) = tls.get_tls_config()? {
            builder = builder.use_preconfigured_tls((*resolved.config).clone());
        }
        Ok(builder.build()?)
    }

    pub fn parse_args_and_prepare_client(&self) -> Result<(QueryFn, DateTime<Utc>, DateTime<Utc>)> {
        let from = DateTime::parse_from_rfc3339(&self.from)
            .map(|value| value.with_timezone(&Utc))
            .map_err(|err| anyhow!("error parsing from: '{}' value: {err}", self.from))?;
        let to = DateTime::parse_from_rfc3339(&self.to)
            .map(|value| value.with_timezone(&Utc))
            .map_err(|err| anyhow!("error parsing to: '{}' value: {err}", self.to))?;
        if self.selectors.is_empty() {
            return Err(anyhow!("at least one selector must be specified"));
        }
        let client = self.read_client()?;
        let selectors = self.selectors.clone();
        let logger = self.logger.clone();
        let query = move |query_from: DateTime<Utc>, query_to: DateTime<Utc>| {
            logger.info(
                "querying time",
                &[
                    (
                        "from",
                        query_from.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                    ),
                    (
                        "to",
                        query_to.to_rfc3339_opts(chrono::SecondsFormat::Secs, true),
                    ),
                    ("selectors", selectors.len().to_string()),
                ],
            );
            for (index, matchers) in selectors.iter().enumerate() {
                logger.debug(
                    "selector",
                    &[
                        ("index", (index + 1).to_string()),
                        ("matchers", selector_string(std::slice::from_ref(matchers))),
                    ],
                );
            }
            client.read_multiple(&selectors, query_from, query_to)
        };
        Ok((Box::new(query), from, to))
    }

    #[allow(clippy::type_complexity)]
    pub fn prepare(
        &self,
    ) -> Result<(
        Box<dyn Fn() -> Result<SeriesSet> + Send + Sync>,
        DateTime<Utc>,
        DateTime<Utc>,
    )> {
        let (query, from, to) = self.parse_args_and_prepare_client()?;
        Ok((Box::new(move || query(from, to)), from, to))
    }

    pub fn export(&mut self) -> Result<Vec<Ulid>> {
        if self.block_duration.is_zero() {
            return Err(anyhow!("block duration must be greater than zero"));
        }
        let (query, from, to) = self.parse_args_and_prepare_client()?;
        let tsdb_path = if self.tsdb_path.is_empty() {
            // os.MkdirTemp("", "mimirtool-tsdb")
            let mut path = std::env::temp_dir();
            path.push(format!(
                "mimirtool-tsdb{}",
                Utc::now().timestamp_subsec_nanos() ^ std::process::id()
            ));
            std::fs::create_dir(&path)?;
            let path = path.to_string_lossy().into_owned();
            self.logger.info("created TSDB", &[("path", path.clone())]);
            path
        } else if !Path::new(&self.tsdb_path).exists() {
            std::fs::create_dir(&self.tsdb_path)?;
            self.logger.info("created TSDB", &[("path", self.tsdb_path.clone())]);
            self.tsdb_path.clone()
        } else {
            self.logger.info("using existing TSDB", &[("path", self.tsdb_path.clone())]);
            self.tsdb_path.clone()
        };
        self.tsdb_path = tsdb_path;
        let mut blocks = Vec::new();
        let block_ms = self.block_duration.as_millis() as i64;
        let from_ms = from.timestamp_millis();
        let to_ms = to.timestamp_millis();
        let mut block_start = align_to_start_of_block(from_ms, block_ms);
        while block_start <= to_ms {
            let query_start = block_start.max(from_ms);
            let query_end = (block_start + block_ms - 1).min(to_ms);
            let series = query(
                DateTime::from_timestamp_millis(query_start).unwrap_or(from),
                DateTime::from_timestamp_millis(query_end).unwrap_or(to),
            )?;
            if let Some(block) = create_block(series, &self.tsdb_path, self.block_duration)? {
                blocks.push(block);
            }
            block_start += block_ms;
        }
        let wal_path = Path::new(&self.tsdb_path).join("wal");
        if !wal_path.exists() {
            std::fs::create_dir_all(wal_path)?;
        }
        Ok(blocks)
    }

    pub fn dump(&self) -> Result<Vec<(Labels, i64, RemoteReadValue)>> {
        let mut out = Vec::new();
        self.dump_each(&mut |labels, timestamp, value| {
            out.push((labels.clone(), timestamp, value.clone()));
            Ok(())
        })?;
        Ok(out)
    }

    /// Hands every sample to `emit` as its series arrives instead of collecting the result.
    pub fn dump_each(
        &self,
        emit: &mut dyn FnMut(&Labels, i64, &RemoteReadValue) -> Result<()>,
    ) -> Result<()> {
        let (query, _, _) = self.prepare()?;
        let mut series = query()?;
        while series.next() {
            if let Some(series) = series.at() {
                for sample in series.iter_values()? {
                    emit(&series.labels, sample.timestamp, &sample.value)?;
                }
            }
        }
        if let Some(err) = series.err() {
            return Err(anyhow!(err.to_string()));
        }
        Ok(())
    }

    pub fn stats(&self) -> Result<String> {
        let (query, _, _) = self.prepare()?;
        let mut series = query()?;
        let mut sample_count = 0i64;
        let mut series_count = 0usize;
        let mut min_time = i64::MAX;
        let mut max_time = i64::MIN;
        let mut stale_nan = 0i64;
        let mut nan = 0i64;
        while series.next() {
            if let Some(series) = series.at() {
                series_count += 1;
                for sample in series.iter_values()? {
                    sample_count += 1;
                    min_time = min_time.min(sample.timestamp);
                    max_time = max_time.max(sample.timestamp);
                    let value = match sample.value {
                        RemoteReadValue::Float(value) => value,
                        RemoteReadValue::Histogram(histogram) => histogram.sum,
                        RemoteReadValue::FloatHistogram(histogram) => histogram.sum,
                    };
                    if value.is_nan() {
                        nan += 1;
                    }
                    if value.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS {
                        stale_nan += 1;
                    }
                }
            }
        }
        if let Some(err) = series.err() {
            return Err(anyhow!(err.to_string()));
        }
        let (min_time, max_time, duration) = if sample_count == 0 {
            (0, 0, Duration::ZERO)
        } else {
            (
                min_time,
                max_time,
                Duration::from_millis(max_time.saturating_sub(min_time).max(0) as u64),
            )
        };
        let headers = [
            "MIN TIME",
            "MAX TIME",
            "DURATION",
            "NUM SAMPLES",
            "NUM SERIES",
            "NUM STALE NAN VALUES",
            "NUM NAN VALUES",
        ];
        let row = vec![
            format_go_time(min_time),
            format_go_time(max_time),
            format_stats_duration(duration),
            sample_count.to_string(),
            series_count.to_string(),
            stale_nan.to_string(),
            nan.to_string(),
        ];
        Ok(tabwriter_table(&headers, &[row]))
    }

    pub fn dump_line(labels: &Labels, timestamp: i64, value: &RemoteReadValue) -> String {
        let stale = match value {
            RemoteReadValue::Float(value) => {
                value.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
            }
            RemoteReadValue::Histogram(histogram) => {
                histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
            }
            RemoteReadValue::FloatHistogram(histogram) => {
                histogram.sum.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
            }
        };
        let value = match value {
            RemoteReadValue::Float(value) => format_go_g(*value),
            RemoteReadValue::Histogram(histogram) => histogram.to_string(),
            RemoteReadValue::FloatHistogram(histogram) => histogram.to_string(),
        };
        format!(
            "{labels} {value} {timestamp}{}",
            if stale { " # StaleNaN" } else { "" }
        )
    }

    pub fn print_blocks(&self, blocks: &[Ulid]) -> Result<()> {
        let db = TsdbReadOnly::open(&self.tsdb_path, None)
            .map_err(|err| anyhow!("open db: {err}"))?;
        let mut rows = Vec::new();
        for block in blocks {
            let block = db
                .block(&block.to_string())
                .map_err(|err| anyhow!("read block {}: {err}", block))?;
            let meta = block.meta();
            rows.push(vec![
                meta.ulid.to_string(),
                format_block_time(meta.min_time),
                format_block_time(meta.max_time),
                format_go_duration(Duration::from_millis(
                    (meta.max_time - meta.min_time).max(0) as u64,
                )),
                meta.stats.num_samples.to_string(),
                meta.stats.num_chunks.to_string(),
                meta.stats.num_series.to_string(),
                format_bytes(block.size()),
            ]);
        }
        let headers = [
            "BLOCK ULID",
            "MIN TIME",
            "MAX TIME",
            "DURATION",
            "NUM SAMPLES",
            "NUM CHUNKS",
            "NUM SERIES",
            "SIZE",
        ];
        let table = tabwriter_table(&headers, &rows);
        for line in table.lines() {
            self.logger.info(line, &[]);
        }
        Ok(())
    }
}

#[derive(Clone, Debug)]
pub struct RemoteReadClient {
    pub url: String,
    pub tenant_id: String,
    pub api_user: String,
    pub api_key: String,
    pub timeout: Duration,
    pub read_size_limit: u64,
    pub use_chunks: bool,
    pub logger: Logger,
    http: reqwest::blocking::Client,
}

impl RemoteReadClient {
    pub fn read_multiple(
        &self,
        selectors: &[Vec<LabelMatcher>],
        from: DateTime<Utc>,
        to: DateTime<Utc>,
    ) -> Result<SeriesSet> {
        let mut queries = Vec::with_capacity(selectors.len());
        for matchers in selectors {
            queries.push(Query {
                start_timestamp_ms: from.timestamp_millis(),
                end_timestamp_ms: to.timestamp_millis(),
                matchers: matchers.iter().map(matcher_to_prompb).collect(),
            });
        }
        let request = ReadRequest {
            queries,
            accepted_response_types: if self.use_chunks {
                vec![
                    prompb::ReadRequestResponseType::ReadRequest_STREAMED_XOR_CHUNKS as i32,
                    prompb::ReadRequestResponseType::ReadRequest_SAMPLES as i32,
                ]
            } else {
                vec![prompb::ReadRequestResponseType::ReadRequest_SAMPLES as i32]
            },
        };
        let body = encode_raw_snappy(&encode_to_vec(&request));
        let mut builder = self
            .http
            .post(&self.url)
            .header("Content-Encoding", "snappy")
            .header("Accept-Encoding", "snappy")
            .header("Content-Type", SAMPLES_CONTENT_TYPE)
            .header("User-Agent", crate::client::client::user_agent())
            .header("X-Prometheus-Remote-Read-Version", "0.1.0")
            .body(body);
        if !self.tenant_id.is_empty() {
            builder = builder.header("X-Scope-OrgID", &self.tenant_id);
        }
        if !self.api_key.is_empty() || !self.api_user.is_empty() {
            builder = builder.basic_auth(&self.api_user, Some(&self.api_key));
        }
        let response = match builder.send() {
            Ok(response) => response,
            Err(err) => {
                let err = crate::client::logging::go_transport_error("POST", &self.url, &err);
                return Err(anyhow!("error sending request: {err}"));
            }
        };
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().unwrap_or_default();
            return Err(anyhow!(
                "remote server {} returned http status {}: {}",
                self.url,
                status,
                body.trim()
            ));
        }
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .to_string();
        if content_type.starts_with(SAMPLES_CONTENT_TYPE) {
            let bytes = response.bytes()?;
            self.decode_samples_response(&bytes, selectors.len())
        } else if content_type.starts_with(CHUNKED_CONTENT_TYPE) {
            let mint = from.timestamp_millis();
            let maxt = to.timestamp_millis();
            Ok(SeriesSet::streaming(Box::new(ChunkedSeriesStream::new(
                Box::new(response),
                self.read_size_limit,
                mint,
                maxt,
            ))))
        } else {
            Err(anyhow!("unsupported content type: {content_type}"))
        }
    }

    fn decode_samples_response(&self, bytes: &[u8], query_count: usize) -> Result<SeriesSet> {
        let decoded = decode_raw_snappy(bytes)?;
        let response: ReadResponse = decode_from_slice(&decoded).map_err(|err| anyhow!(err))?;
        if response.results.len() != query_count {
            return Err(anyhow!(
                "responses: want {query_count}, got {}",
                response.results.len()
            ));
        }
        let mut results = Vec::with_capacity(response.results.len());
        for result in response.results {
            let mut series = Vec::with_capacity(result.timeseries.len());
            for ts in result.timeseries {
                let mut item = RemoteReadSeries::new(labels_from_prompb(&ts.labels));
                for sample in ts.samples {
                    item.add_sample(sample.timestamp, sample.value);
                }
                for histogram in ts.histograms {
                    let timestamp = histogram.timestamp;
                    if histogram.count_float.is_some() {
                        item.add_float_histogram(
                            timestamp,
                            prompb_histogram_to_float_histogram(&histogram),
                        );
                    } else {
                        item.add_histogram(timestamp, prompb_histogram_to_histogram(&histogram));
                    }
                }
                series.push(item);
            }
            results.push(series);
        }
        Ok(SeriesSet::new(combine_query_results(results)))
    }
}

/// Ports `combineQueryResults(results, sortSeries=true)`: every result is sorted by label set,
/// then several results are merged with `storage.NewMergeSeriesSet(..., ChainedSeriesMerge)`,
/// so equal label sets become one series with one sample per timestamp.
fn combine_query_results(mut results: Vec<Vec<RemoteReadSeries>>) -> Vec<RemoteReadSeries> {
    for series in &mut results {
        series.sort_by(|a, b| a.labels.iter().cmp(b.labels.iter()));
    }
    if results.len() <= 1 {
        return results.pop().unwrap_or_default();
    }
    let mut sets: Vec<std::collections::VecDeque<RemoteReadSeries>> =
        results.into_iter().map(Into::into).collect();
    let mut merged = Vec::new();
    loop {
        let mut smallest: Option<Labels> = None;
        for set in &sets {
            if let Some(head) = set.front() {
                let lesser = smallest
                    .as_ref()
                    .is_none_or(|current| head.labels.iter().cmp(current.iter()).is_lt());
                if lesser {
                    smallest = Some(head.labels.clone());
                }
            }
        }
        let Some(smallest) = smallest else {
            break;
        };
        let mut combined: Option<RemoteReadSeries> = None;
        for set in &mut sets {
            if let Some(series) = set.pop_front_if(|head| head.labels == smallest) {
                match combined.as_mut() {
                    None => combined = Some(series),
                    Some(target) => target.samples.extend(series.samples),
                }
            }
        }
        if let Some(mut series) = combined {
            series.samples.sort_by_key(|sample| sample.timestamp);
            series.samples.dedup_by_key(|sample| sample.timestamp);
            merged.push(series);
        }
    }
    merged
}

/// Reads `prometheus.ChunkedReadResponse` frames straight from the HTTP body: the frame size
/// limit is enforced before a payload is allocated and only the active series is retained.
struct ChunkedSeriesStream {
    reader: std::io::BufReader<Box<dyn std::io::Read + Send>>,
    read_size_limit: u64,
    mint: i64,
    maxt: i64,
    frame: std::collections::VecDeque<ChunkedSeries>,
}

impl ChunkedSeriesStream {
    fn new(
        reader: Box<dyn std::io::Read + Send>,
        read_size_limit: u64,
        mint: i64,
        maxt: i64,
    ) -> Self {
        Self {
            reader: std::io::BufReader::new(reader),
            read_size_limit,
            mint,
            maxt,
            frame: Default::default(),
        }
    }

    fn next_frame(&mut self) -> Result<Option<ChunkedReadResponse>> {
        let Some(size) = read_uvarint(&mut self.reader)? else {
            return Ok(None);
        };
        if size > self.read_size_limit {
            return Err(anyhow!(
                "chunkedReader: message size exceeded the limit {} bytes; got: {} bytes",
                self.read_size_limit,
                size
            ));
        }
        let mut crc = [0u8; 4];
        read_frame_bytes(&mut self.reader, &mut crc)?;
        let mut payload = Vec::new();
        std::io::Read::read_to_end(&mut std::io::Read::take(&mut self.reader, size), &mut payload)
            .map_err(|err| anyhow!("chunkedReader: {err}"))?;
        if payload.len() as u64 != size {
            return Err(anyhow!("chunkedReader: unexpected EOF"));
        }
        if crc32c::crc32c(&payload) != u32::from_be_bytes(crc) {
            return Err(anyhow!("chunkedReader: corrupted frame; checksum mismatch"));
        }
        decode_from_slice(&payload)
            .map(Some)
            .map_err(|err| anyhow!(err))
    }
}

impl SeriesStream for ChunkedSeriesStream {
    /// Like `chunkedSeriesSet`, every `ChunkedSeries` is its own series, even when consecutive
    /// frames carry the same label set.
    fn next_series(&mut self) -> Result<Option<RemoteReadSeries>> {
        loop {
            if let Some(chunked) = self.frame.pop_front() {
                let mut item = RemoteReadSeries::new(labels_from_prompb(&chunked.labels))
                    .with_time_range(self.mint, self.maxt);
                for chunk in chunked.chunks {
                    item.add_chunk(
                        chunk.min_time_ms,
                        chunk.max_time_ms,
                        chunk.data,
                        chunk.r#type,
                    );
                }
                return Ok(Some(item));
            }
            match self.next_frame()? {
                Some(response) => self.frame.extend(response.chunked_series),
                None => return Ok(None),
            }
        }
    }
}

fn read_frame_bytes(reader: &mut impl std::io::Read, buf: &mut [u8]) -> Result<()> {
    reader.read_exact(buf).map_err(|err| {
        if err.kind() == std::io::ErrorKind::UnexpectedEof {
            anyhow!("chunkedReader: unexpected EOF")
        } else {
            anyhow!("chunkedReader: {err}")
        }
    })
}

fn prompb_histogram_to_histogram(histogram: &prompb::Histogram) -> Histogram {
    Histogram {
        counter_reset_hint: match histogram.reset_hint {
            1 => mimir_tsdb::chunkenc::CounterResetHint::CounterReset,
            2 => mimir_tsdb::chunkenc::CounterResetHint::NotCounterReset,
            3 => mimir_tsdb::chunkenc::CounterResetHint::GaugeType,
            _ => mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset,
        },
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count: histogram.zero_count_int.unwrap_or(0),
        count: histogram.count_int.unwrap_or(0),
        sum: histogram.sum,
        positive_spans: histogram
            .positive_spans
            .iter()
            .map(|span| mimir_tsdb::chunkenc::HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: histogram
            .negative_spans
            .iter()
            .map(|span| mimir_tsdb::chunkenc::HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets: histogram.positive_deltas.clone(),
        negative_buckets: histogram.negative_deltas.clone(),
        custom_values: histogram.custom_values.clone(),
    }
}

fn prompb_histogram_to_float_histogram(histogram: &prompb::Histogram) -> FloatHistogram {
    let mut positive_buckets = histogram.positive_counts.clone();
    if positive_buckets.is_empty() && !histogram.positive_deltas.is_empty() {
        let mut current = 0i64;
        for &delta in &histogram.positive_deltas {
            current = current.wrapping_add(delta);
            positive_buckets.push(current as f64);
        }
    }
    let mut negative_buckets = histogram.negative_counts.clone();
    if negative_buckets.is_empty() && !histogram.negative_deltas.is_empty() {
        let mut current = 0i64;
        for &delta in &histogram.negative_deltas {
            current = current.wrapping_add(delta);
            negative_buckets.push(current as f64);
        }
    }
    FloatHistogram {
        counter_reset_hint: match histogram.reset_hint {
            1 => mimir_tsdb::chunkenc::CounterResetHint::CounterReset,
            2 => mimir_tsdb::chunkenc::CounterResetHint::NotCounterReset,
            3 => mimir_tsdb::chunkenc::CounterResetHint::GaugeType,
            _ => mimir_tsdb::chunkenc::CounterResetHint::UnknownCounterReset,
        },
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count: histogram.zero_count_float.unwrap_or(0.0),
        count: histogram.count_float.unwrap_or(0.0),
        sum: histogram.sum,
        positive_spans: histogram
            .positive_spans
            .iter()
            .map(|span| mimir_tsdb::chunkenc::HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_spans: histogram
            .negative_spans
            .iter()
            .map(|span| mimir_tsdb::chunkenc::HistogramSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_buckets,
        negative_buckets,
        custom_values: histogram.custom_values.clone(),
    }
}

fn tabwriter_table(headers: &[&str], rows: &[Vec<String>]) -> String {
    let mut widths = vec![0usize; headers.len()];
    for (index, header) in headers.iter().enumerate() {
        widths[index] = header.len();
    }
    for row in rows {
        for (index, value) in row.iter().enumerate() {
            widths[index] = widths[index].max(value.len());
        }
    }
    // Go text/tabwriter.NewWriter(output, 13, 0, 2, ' ', 0):
    // column width is max(max_cell_len + padding(2), minwidth(13)).
    for width in &mut widths {
        *width = (*width + 2).max(13);
    }
    let mut out = String::new();
    let mut render = |row: &[String]| {
        for (index, value) in row.iter().enumerate() {
            out.push_str(value);
            if index + 1 < row.len() {
                let padding = widths[index].saturating_sub(value.len());
                out.push_str(&" ".repeat(padding));
            }
        }
        out.push('\n');
    };
    let header_row = headers.iter().map(|value| (*value).to_string()).collect::<Vec<_>>();
    render(&header_row);
    for row in rows {
        render(row);
    }
    while out.ends_with('\n') {
        out.pop();
    }
    out
}

fn format_go_time(timestamp_ms: i64) -> String {
    let secs = timestamp_ms.div_euclid(1000);
    let millis = timestamp_ms.rem_euclid(1000);
    DateTime::from_timestamp(secs, (millis as u32) * 1_000_000)
        .map(|time| {
            let formatted = time.format("%Y-%m-%d %H:%M:%S").to_string();
            if millis == 0 {
                format!("{formatted} +0000 UTC")
            } else {
                let frac = format!("{millis:03}");
                format!("{formatted}.{} +0000 UTC", frac.trim_end_matches('0'))
            }
        })
        .unwrap_or_default()
}

fn format_stats_duration(duration: Duration) -> String {
    format_go_duration(duration)
}

fn format_go_duration(duration: Duration) -> String {
    mimir_config::format_go_duration(duration.as_nanos().min(i64::MAX as u128) as i64)
}

fn format_go_g(value: f64) -> String {
    if value.is_nan() {
        return "NaN".to_string();
    }
    if value.is_infinite() {
        return if value.is_sign_positive() {
            "+Inf".to_string()
        } else {
            "-Inf".to_string()
        };
    }
    if value == 0.0 {
        return if value.is_sign_negative() {
            "-0".to_string()
        } else {
            "0".to_string()
        };
    }
    let scientific = format!("{value:e}");
    let Some((mantissa, exponent)) = scientific.split_once('e') else {
        return scientific;
    };
    let Ok(exponent) = exponent.parse::<i32>() else {
        return scientific;
    };
    if !(-4..6).contains(&exponent) {
        return if exponent >= 0 {
            format!("{mantissa}e+{exponent:02}")
        } else {
            format!("{mantissa}e-{:02}", exponent.unsigned_abs())
        };
    }
    let (sign, digits) = match mantissa.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", mantissa),
    };
    let digits: String = digits.chars().filter(|&ch| ch != '.').collect();
    let decimal = exponent + 1;
    if decimal <= 0 {
        format!("{sign}0.{}{digits}", "0".repeat((-decimal) as usize))
    } else if decimal as usize >= digits.len() {
        format!("{sign}{digits}{}", "0".repeat(decimal as usize - digits.len()))
    } else {
        let decimal = decimal as usize;
        format!("{sign}{}.{}", &digits[..decimal], &digits[decimal..])
    }
}

fn redacted_url(url: &Url) -> String {
    let mut redacted = url.clone();
    if redacted.password().is_some() {
        let _ = redacted.set_password(Some("xxxxx"));
    }
    redacted.to_string()
}

/// Go `binary.ReadUvarint`: `None` is a clean end of stream before the first byte.
fn read_uvarint(reader: &mut impl std::io::Read) -> Result<Option<u64>> {
    let mut value = 0u64;
    for index in 0..10 {
        let mut byte = [0u8; 1];
        match reader.read_exact(&mut byte) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof && index == 0 => {
                return Ok(None);
            }
            Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
                return Err(anyhow!("chunkedReader: unexpected EOF"));
            }
            Err(err) => return Err(anyhow!("chunkedReader: {err}")),
        }
        if byte[0] < 0x80 {
            value |= u64::from(byte[0]) << (index * 7);
            return Ok(Some(value));
        }
        value |= u64::from(byte[0] & 0x7f) << (index * 7);
    }
    Err(anyhow!("chunkedReader: invalid uvarint"))
}

fn align_to_start_of_block(timestamp_ms: i64, block_ms: i64) -> i64 {
    block_ms * (timestamp_ms.div_euclid(block_ms))
}

pub fn create_block(
    mut series: SeriesSet,
    output_dir: &str,
    block_duration: Duration,
) -> Result<Option<Ulid>> {
    let writer = BlockWriter::new(output_dir, (block_duration.as_millis() as i64) * 2)
        .map_err(|err| anyhow!("create block writer: {err}"))?;
    let mut wrote_any = false;
    while series.next() {
        if let Some(err) = series.err() {
            return Err(anyhow!("read next series: {err}"));
        }
        let Some(item) = series.at() else {
            continue;
        };
        let pairs: Vec<(&str, &str)> = item.labels.iter().collect();
        let mut app = writer.appender();
        let mut series_ref = None;
        let mut series_wrote_any = false;
        for sample in item.iter_values()? {
            match sample.value {
                RemoteReadValue::Float(value) => {
                    series_ref = Some(
                        app.append_float(series_ref, &pairs, sample.timestamp, value)
                            .map_err(|err| anyhow!("append sample: {err}"))?,
                    );
                }
                RemoteReadValue::Histogram(histogram) => {
                    series_ref = Some(
                        app.append_histogram(
                            series_ref,
                            &pairs,
                            0,
                            sample.timestamp,
                            *histogram,
                        )
                        .map_err(|err| anyhow!("append sample: {err}"))?,
                    );
                }
                RemoteReadValue::FloatHistogram(histogram) => {
                    series_ref = Some(
                        app.append_float_histogram(
                            series_ref,
                            &pairs,
                            0,
                            sample.timestamp,
                            *histogram,
                        )
                        .map_err(|err| anyhow!("append sample: {err}"))?,
                    );
                }
            }
            series_wrote_any = true;
        }
        if let Some(err) = series.err() {
            return Err(anyhow!("read series data: {err}"));
        }
        if !series_wrote_any {
            continue;
        }
        app.commit().map_err(|err| anyhow!("commit: {err}"))?;
        wrote_any = true;
    }
    if let Some(err) = series.err() {
        return Err(anyhow!("read next series: {err}"));
    }
    let block = if wrote_any {
        writer.flush().map_err(|err| anyhow!("flush: {err}"))?
    } else {
        None
    };
    writer.close().map_err(|err| anyhow!("{err}"))?;
    Ok(block)
}

pub fn query_all_samples(tsdb_path: &str, metric_name: &str) -> Result<(Vec<TimeSeries>, usize)> {
    let db = Tsdb::open(tsdb_path, TsdbOptions::default())?;
    let matcher = TsdbLabelMatcher::new(MatchType::Equal, METRIC_NAME, metric_name)?;
    let series = db.querier(0, i64::MAX).select(true, &[matcher])?;
    let mut out = Vec::new();
    let mut total = 0usize;
    for item in series {
        let (samples, histograms) = samples_from_query_series(&item);
        total += samples.len() + histograms.len();
        out.push(TimeSeries {
            labels: labels_to_prompb(&item.labels),
            samples,
            histograms,
        });
    }
    db.close()?;
    Ok((out, total))
}

fn samples_from_query_series(series: &QuerySeries) -> (Vec<Sample>, Vec<prompb::Histogram>) {
    let mut samples = Vec::new();
    let mut histograms = Vec::new();
    for sample in &series.samples {
        match &sample.value {
            SampleValue::Float(value) => samples.push(Sample {
                value: *value,
                timestamp: sample.t,
            }),
            SampleValue::Histogram(histogram) => {
                histograms.push(histogram_to_prompb(sample.t, histogram));
            }
            SampleValue::FloatHistogram(histogram) => {
                histograms.push(float_histogram_to_prompb(sample.t, histogram));
            }
        }
    }
    (samples, histograms)
}

fn histogram_to_prompb(timestamp: i64, histogram: &Histogram) -> prompb::Histogram {
    prompb::Histogram {
        count_int: Some(histogram.count),
        count_float: None,
        sum: histogram.sum,
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count_int: Some(histogram.zero_count),
        zero_count_float: None,
        negative_spans: histogram
            .negative_spans
            .iter()
            .map(|span| prompb::BucketSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_deltas: histogram.negative_buckets.clone(),
        negative_counts: Vec::new(),
        positive_spans: histogram
            .positive_spans
            .iter()
            .map(|span| prompb::BucketSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_deltas: histogram.positive_buckets.clone(),
        positive_counts: Vec::new(),
        reset_hint: histogram.counter_reset_hint as i32,
        timestamp,
        custom_values: histogram.custom_values.clone(),
    }
}

fn float_histogram_to_prompb(timestamp: i64, histogram: &FloatHistogram) -> prompb::Histogram {
    prompb::Histogram {
        count_int: None,
        count_float: Some(histogram.count),
        sum: histogram.sum,
        schema: histogram.schema,
        zero_threshold: histogram.zero_threshold,
        zero_count_int: None,
        zero_count_float: Some(histogram.zero_count),
        negative_spans: histogram
            .negative_spans
            .iter()
            .map(|span| prompb::BucketSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        negative_deltas: Vec::new(),
        negative_counts: histogram.negative_buckets.clone(),
        positive_spans: histogram
            .positive_spans
            .iter()
            .map(|span| prompb::BucketSpan {
                offset: span.offset,
                length: span.length,
            })
            .collect(),
        positive_deltas: Vec::new(),
        positive_counts: histogram.positive_buckets.clone(),
        reset_hint: histogram.counter_reset_hint as i32,
        timestamp,
        custom_values: histogram.custom_values.clone(),
    }
}

pub fn sample_count_in_all_blocks(tsdb_path: &str) -> Result<u64> {
    let db = TsdbReadOnly::open(tsdb_path, None)?;
    let mut total = 0u64;
    for block in db.blocks()? {
        total += block.meta().stats.num_samples;
    }
    Ok(total)
}

pub fn open_block_count(tsdb_path: &str) -> Result<usize> {
    let db = TsdbReadOnly::open(tsdb_path, None)?;
    Ok(db.blocks()?.len())
}

fn format_block_time(timestamp_ms: i64) -> String {
    DateTime::from_timestamp(timestamp_ms.div_euclid(1000), 0)
        .map(|time| time.format("%Y-%m-%d %H:%M:%S +0000 UTC").to_string())
        .unwrap_or_default()
}

fn format_bytes(bytes: u64) -> String {
    mimir_config::HumanBytes(bytes).to_string()
}

pub fn effective_timeout(timeout: Duration) -> Option<Duration> {
    if timeout.is_zero() {
        None
    } else {
        Some(timeout)
    }
}

pub fn run(ctx: &KingpinContext, _env: &EnvVarNames) -> Result<()> {
    let tsdb_path = {
        ctx.flag("tsdb-path").to_string()
    };
    let mut cmd = RemoteReadCommand {
        address: ctx.flag("address").to_string(),
        remote_read_path: if ctx.flag("remote-read-path").is_empty() {
            "/prometheus/api/v1/read".to_string()
        } else {
            ctx.flag("remote-read-path").to_string()
        },
        tenant_id: ctx.flag("id").to_string(),
        api_user: ctx.flag("user").to_string(),
        api_key: ctx.flag("key").to_string(),
        tls_ca_path: ctx.flag("tls-ca-path").to_string(),
        tls_cert_path: ctx.flag("tls-cert-path").to_string(),
        tls_key_path: ctx.flag("tls-key-path").to_string(),
        tls_insecure_skip_verify: ctx.bool("tls-insecure-skip-verify"),
        read_timeout: ctx.duration("read-timeout"),
        tsdb_path,
        from: if ctx.flag("from").is_empty() {
            (Utc::now() - chrono::Duration::hours(1)).to_rfc3339()
        } else {
            ctx.flag("from").to_string()
        },
        to: if ctx.flag("to").is_empty() {
            Utc::now().to_rfc3339()
        } else {
            ctx.flag("to").to_string()
        },
        read_size_limit: ctx
            .flag("read-size-limit")
            .parse()
            .unwrap_or(DefaultChunkedReadLimit),
        block_duration: if ctx.command.get(1).map(String::as_str) == Some("export") {
            ctx.duration("block-duration")
        } else {
            DEFAULT_BLOCK_DURATION
        },
        use_chunks: ctx.bool("use-chunks"),
        selectors: Vec::new(),
        logger: Logger::new(match ctx.flag("log.level") {
            "" => "info",
            level => level,
        })
        .unwrap_or_default(),
    };
    let selector_values;
    let selectors = if ctx.flags("selector").is_empty() {
        selector_values = vec!["up".to_string()];
        &selector_values
    } else {
        ctx.flags("selector")
    };
    for selector in selectors {
        cmd.selectors.push(parse_selector(selector)?);
    }
    match ctx.command.as_slice() {
        [_, command] if command == "export" => {
            let blocks = cmd.export()?;
            cmd.print_blocks(&blocks)
        }
        [_, command] if command == "dump" => {
            cmd.dump_each(&mut |labels, timestamp, value| {
                println!("{}", RemoteReadCommand::dump_line(labels, timestamp, value));
                Ok(())
            })
        }
        [_, command] if command == "stats" => {
            let stats = cmd.stats()?;
            for line in stats.lines() {
                cmd.logger.info(line, &[]);
            }
            Ok(())
        }
        [_, command, ..] => Err(anyhow!("unknown remote-read subcommand: {command}")),
        _ => Err(anyhow!(
            "remote-read requires a subcommand: export, dump, or stats"
        )),
    }
}

#[cfg(test)]
mod formatting_tests {
    use super::*;

    #[test]
    fn duration_and_bytes_match_go_remote_read() {
        assert_eq!(format_go_duration(Duration::from_millis(540_001)), "9m0.001s");
        assert_eq!(format_stats_duration(Duration::from_millis(540_001)), "9m0.001s");
        assert_eq!(format_go_duration(Duration::from_secs(0)), "0s");
        assert_eq!(format_go_duration(Duration::from_millis(250)), "250ms");
        assert_eq!(format_bytes(0), "0B");
        assert_eq!(format_bytes(1024), "1KiB");
        assert_eq!(format_bytes(1024 + 51), "1KiB51B");
        assert_eq!(format_bytes(1024 * 1024 + 5), "1MiB5B");
    }

    #[test]
    fn tabwriter_uses_go_minwidth_13_padding_2_without_rounding() {
        let headers = [
            "MIN TIME",
            "MAX TIME",
            "DURATION",
            "NUM SAMPLES",
            "NUM SERIES",
            "NUM STALE NAN VALUES",
            "NUM NAN VALUES",
        ];
        let row = vec![
            "2026-12-15 11:22:00 +0000 UTC".to_string(),
            "2026-12-15 11:31:00 +0000 UTC".to_string(),
            "9m0s".to_string(),
            "40".to_string(),
            "4".to_string(),
            "0".to_string(),
            "0".to_string(),
        ];
        let table = tabwriter_table(&headers, &[row]);
        let lines: Vec<&str> = table.lines().collect();
        assert_eq!(lines.len(), 2);
        // Column 0 is 29 chars -> width 29 + 2 = 31 (NOT rounded to 39).
        assert_eq!(
            lines[0],
            "MIN TIME                       MAX TIME                       DURATION     NUM SAMPLES  NUM SERIES   NUM STALE NAN VALUES  NUM NAN VALUES"
        );
        assert_eq!(
            lines[1],
            "2026-12-15 11:22:00 +0000 UTC  2026-12-15 11:31:00 +0000 UTC  9m0s         40           4            0                     0"
        );
    }

    #[test]
    fn format_go_time_trims_trailing_fractional_zeros() {
        assert_eq!(format_go_time(0), "1970-01-01 00:00:00 +0000 UTC");
        assert_eq!(format_go_time(1), "1970-01-01 00:00:00.001 +0000 UTC");
        assert_eq!(format_go_time(100), "1970-01-01 00:00:00.1 +0000 UTC");
        assert_eq!(format_go_time(120), "1970-01-01 00:00:00.12 +0000 UTC");
    }
}
