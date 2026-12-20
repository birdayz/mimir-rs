//! W8-ChunkCtor unit tests: owned/borrowed receive paths and the Go sort parity fix.

use std::sync::{Arc, Mutex};

use crate::batch::{new_chunk_merge_iterator_owned, ChunkSlice};
use crate::block::{
    new_block_querier_series_iterator, new_block_querier_series_iterator_from_aggr_chunks,
};
use crate::block_streaming::{sort_aggr_chunks_by_min_time, ChunkStreamReader, StreamError};
use crate::distributor_queryable::{chunks_from_wire, chunks_from_wire_owned};
use bytes::Bytes;
use mimir_common::errors::{go_find, go_is_context, CancellationError, ContextError, PlainError};
use mimir_proto::client::streaming::LimitError;
use mimir_proto::ingesterpb::Chunk as IngesterChunk;
use mimir_proto::storepb::{AggrChunk, Chunk as StoreChunk};
use mimir_storage::chunk::{new_for_encoding, Encoding, SamplePair, ValueType};
use mimir_storage::series::{Labels, Series, SeriesIterator};
use mimir_tsdb::chunkenc::{self, CounterResetHeader, FloatHistogram, Histogram};

#[derive(Debug, Clone, PartialEq)]
enum ObservedValue {
    Float { t: i64, st: i64, bits: u64 },
    Histogram { t: i64, st: i64, h: HistObs },
    FloatHistogram { t: i64, st: i64, h: FloatHistObs },
}

#[derive(Debug, Clone, PartialEq)]
struct HistObs {
    hint: i32,
    schema: i32,
    zero_threshold: u64,
    zero_count: u64,
    count: u64,
    sum: u64,
    positive_spans: Vec<(i32, u32)>,
    positive_buckets: Vec<i64>,
    negative_spans: Vec<(i32, u32)>,
    negative_buckets: Vec<i64>,
    custom_values: Vec<u64>,
}

impl HistObs {
    fn of(h: &mimir_proto::compat::PromHistogram) -> Self {
        Self {
            hint: h.counter_reset_hint,
            schema: h.schema,
            zero_threshold: h.zero_threshold.to_bits(),
            zero_count: h.zero_count,
            count: h.count,
            sum: h.sum.to_bits(),
            positive_spans: h
                .positive_spans
                .iter()
                .map(|s| (s.offset, s.length))
                .collect(),
            positive_buckets: h.positive_buckets.clone(),
            negative_spans: h
                .negative_spans
                .iter()
                .map(|s| (s.offset, s.length))
                .collect(),
            negative_buckets: h.negative_buckets.clone(),
            custom_values: h.custom_values.iter().map(|v| v.to_bits()).collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct FloatHistObs {
    hint: i32,
    schema: i32,
    zero_threshold: u64,
    zero_count: u64,
    count: u64,
    sum: u64,
    positive_spans: Vec<(i32, u32)>,
    positive_buckets: Vec<u64>,
    negative_spans: Vec<(i32, u32)>,
    negative_buckets: Vec<u64>,
    custom_values: Vec<u64>,
}

impl FloatHistObs {
    fn of(h: &mimir_proto::compat::PromFloatHistogram) -> Self {
        Self {
            hint: h.counter_reset_hint,
            schema: h.schema,
            zero_threshold: h.zero_threshold.to_bits(),
            zero_count: h.zero_count.to_bits(),
            count: h.count.to_bits(),
            sum: h.sum.to_bits(),
            positive_spans: h
                .positive_spans
                .iter()
                .map(|s| (s.offset, s.length))
                .collect(),
            positive_buckets: h.positive_buckets.iter().map(|v| v.to_bits()).collect(),
            negative_spans: h
                .negative_spans
                .iter()
                .map(|s| (s.offset, s.length))
                .collect(),
            negative_buckets: h.negative_buckets.iter().map(|v| v.to_bits()).collect(),
            custom_values: h.custom_values.iter().map(|v| v.to_bits()).collect(),
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
struct Observed {
    values: Vec<ObservedValue>,
    err: Option<String>,
}

fn observe(it: &mut dyn SeriesIterator) -> Observed {
    let mut values = Vec::new();
    loop {
        let vt = it.next();
        if vt == ValueType::None {
            break;
        }
        let st = it.at_st();
        values.push(match vt {
            ValueType::Float => {
                let (t, v) = it.at();
                ObservedValue::Float {
                    t,
                    st,
                    bits: v.to_bits(),
                }
            }
            ValueType::Histogram => {
                let (t, h) = it.at_histogram();
                ObservedValue::Histogram {
                    t,
                    st,
                    h: HistObs::of(&h),
                }
            }
            ValueType::FloatHistogram => {
                let (t, h) = it.at_float_histogram();
                ObservedValue::FloatHistogram {
                    t,
                    st,
                    h: FloatHistObs::of(&h),
                }
            }
            ValueType::None => unreachable!(),
        });
    }
    Observed {
        values,
        err: it.err().map(|err| err.to_string()),
    }
}

fn labels() -> Labels {
    Labels::from_pairs([
        ("__name__", "w8_chunkctor"),
        ("job", "test"),
        ("instance", "a"),
    ])
}

fn sample_int_hist(i: i64) -> Histogram {
    Histogram {
        schema: 1,
        zero_threshold: 0.001,
        zero_count: (i as u64 + 1) * 2,
        count: (i as u64 + 1) * 10,
        sum: (i as f64 + 1.0) * 42.25,
        positive_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 3,
        }],
        positive_buckets: vec![i + 2, 1, 3],
        negative_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 2,
        }],
        negative_buckets: vec![i + 1, 0],
        ..Default::default()
    }
}

fn sample_float_hist(i: i64) -> FloatHistogram {
    FloatHistogram {
        schema: 1,
        zero_threshold: 0.001,
        zero_count: (i as f64 + 1.0) * 2.5,
        count: (i as f64 + 1.0) * 10.5,
        sum: (i as f64 + 1.0) * 42.125,
        positive_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 3,
        }],
        positive_buckets: vec![(i as f64) + 2.5, 1.25, 3.0],
        negative_spans: vec![chunkenc::HistogramSpan {
            offset: 0,
            length: 2,
        }],
        negative_buckets: vec![(i as f64) + 1.0, 0.5],
        ..Default::default()
    }
}

fn raw_xor(samples: &[(i64, f64)]) -> (i32, Bytes) {
    let mut chunk = new_for_encoding(Encoding::PrometheusXorChunk).unwrap();
    for &(t, v) in samples {
        chunk
            .add(SamplePair {
                timestamp: t,
                value: v,
            })
            .unwrap();
    }
    (
        mimir_proto::storepb::chunk::Encoding::Chunk_XOR as i32,
        Bytes::from(chunk.marshal().unwrap()),
    )
}

fn raw_xor2(samples: &[(i64, i64, f64)]) -> (i32, Bytes) {
    let mut c = chunkenc::Xor2Chunk::new();
    {
        let mut app = c.appender().unwrap();
        for &(st, t, v) in samples {
            app.append(st, t, v).unwrap();
        }
    }
    (
        mimir_proto::storepb::chunk::Encoding::Chunk_XOR2 as i32,
        Bytes::copy_from_slice(c.as_bytes()),
    )
}

fn raw_hist(samples: &[(i64, Histogram)], st: bool) -> (i32, Bytes) {
    if st {
        let mut c = chunkenc::HistogramStChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (idx, (t, h)) in samples.iter().enumerate() {
                app.append_histogram(None, t - 500 - idx as i64, *t, h, true)
                    .unwrap();
            }
            app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
        }
        (
            mimir_proto::storepb::chunk::Encoding::Chunk_HistogramST as i32,
            Bytes::copy_from_slice(c.as_bytes()),
        )
    } else {
        let mut c = chunkenc::HistogramChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (t, h) in samples {
                app.append_histogram(None, 0, *t, h, true).unwrap();
            }
            app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
        }
        (
            mimir_proto::storepb::chunk::Encoding::Chunk_Histogram as i32,
            Bytes::copy_from_slice(c.as_bytes()),
        )
    }
}

fn raw_fhist(samples: &[(i64, FloatHistogram)], st: bool) -> (i32, Bytes) {
    if st {
        let mut c = chunkenc::FloatHistogramStChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (idx, (t, h)) in samples.iter().enumerate() {
                app.append_float_histogram(None, t - 500 - idx as i64, *t, h, true)
                    .unwrap();
            }
            app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
        }
        (
            mimir_proto::storepb::chunk::Encoding::Chunk_FloatHistogramST as i32,
            Bytes::copy_from_slice(c.as_bytes()),
        )
    } else {
        let mut c = chunkenc::FloatHistogramChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (t, h) in samples {
                app.append_float_histogram(None, 0, *t, h, true).unwrap();
            }
            app.set_counter_reset_header(CounterResetHeader::NotCounterReset);
        }
        (
            mimir_proto::storepb::chunk::Encoding::Chunk_FloatHistogram as i32,
            Bytes::copy_from_slice(c.as_bytes()),
        )
    }
}

fn mixed_store_chunks() -> Vec<AggrChunk> {
    let base = 1_700_000_000_000i64;
    let mut chunks = Vec::new();
    for replica in 0..3i64 {
        let offset = replica * 1_000;
        let (xor_type, xor) = raw_xor(
            &(0..4)
                .map(|i| (base + i * 15_000, replica as f64 * 100.0 + i as f64))
                .collect::<Vec<_>>(),
        );
        let (xor2_type, xor2) = raw_xor2(
            &(0..4)
                .map(|i| {
                    (
                        base + i * 15_000 - 500,
                        base + i * 15_000,
                        replica as f64 * 200.0 + i as f64,
                    )
                })
                .collect::<Vec<_>>(),
        );
        let hist_samples: Vec<(i64, Histogram)> = (0..4)
            .map(|i| (base + i * 15_000, sample_int_hist(replica * 10 + i)))
            .collect();
        let fhist_samples: Vec<(i64, FloatHistogram)> = (0..4)
            .map(|i| (base + i * 15_000, sample_float_hist(replica * 10 + i)))
            .collect();
        let (hist_type, hist) = raw_hist(&hist_samples, false);
        let (hist_st_type, hist_st) = raw_hist(&hist_samples, true);
        let (fhist_type, fhist) = raw_fhist(&fhist_samples, false);
        let (fhist_st_type, fhist_st) = raw_fhist(&fhist_samples, true);
        for (i, (r#type, data)) in [
            (xor_type, xor),
            (xor2_type, xor2),
            (hist_type, hist),
            (hist_st_type, hist_st),
            (fhist_type, fhist),
            (fhist_st_type, fhist_st),
        ]
        .into_iter()
        .enumerate()
        {
            let min_time = base + offset + i as i64 * 1_000;
            chunks.push(AggrChunk {
                min_time,
                max_time: min_time + 3 * 15_000,
                raw: StoreChunk { r#type, data },
            });
        }
    }
    chunks
}

fn store_type_to_storage_encoding(raw_type: i32) -> i32 {
    match raw_type {
        0 => Encoding::PrometheusXorChunk as i32,
        1 => Encoding::PrometheusHistogramChunk as i32,
        2 => Encoding::PrometheusFloatHistogramChunk as i32,
        3 => Encoding::PrometheusXor2Chunk as i32,
        4 => Encoding::PrometheusHistogramSTChunk as i32,
        5 => Encoding::PrometheusFloatHistogramSTChunk as i32,
        other => other,
    }
}

fn wire_chunks() -> Vec<IngesterChunk> {
    mixed_store_chunks()
        .into_iter()
        .map(|chunk| IngesterChunk {
            start_timestamp_ms: chunk.min_time,
            end_timestamp_ms: chunk.max_time,
            encoding: store_type_to_storage_encoding(chunk.raw.r#type),
            data: chunk.raw.data,
        })
        .collect()
}

fn compare_store_paths(chunks: &[AggrChunk]) -> (Observed, Observed) {
    let owned = {
        let mut it = new_block_querier_series_iterator(None, labels(), chunks.to_vec());
        observe(it.as_mut())
    };
    let borrowed = {
        let mut it = new_block_querier_series_iterator_from_aggr_chunks(labels(), chunks);
        observe(it.as_mut())
    };
    (owned, borrowed)
}

#[test]
fn adapt_owned_equals_borrowed() {
    for count in 1..=40usize {
        let chunks: Vec<AggrChunk> = mixed_store_chunks().into_iter().take(count).collect();
        let (owned, borrowed) = compare_store_paths(&chunks);
        assert_eq!(owned, borrowed, "count={count}");
    }
    // Unknown raw type and unknown storage encoding byte produce identical errors.
    let mut bad_raw_type = mixed_store_chunks();
    bad_raw_type[0].raw.r#type = 99;
    assert_eq!(
        compare_store_paths(&bad_raw_type).0,
        compare_store_paths(&bad_raw_type).1
    );
    let mut valid_but_different = mixed_store_chunks();
    valid_but_different[0].raw.r#type =
        mimir_proto::storepb::chunk::Encoding::Chunk_Histogram as i32;
    assert_eq!(
        compare_store_paths(&valid_but_different).0,
        compare_store_paths(&valid_but_different).1
    );
}

#[test]
fn chunks_from_wire_owned_equals_borrowed() {
    let chunks = wire_chunks();
    let owned = chunks_from_wire_owned(&labels(), chunks.clone()).unwrap();
    let borrowed = chunks_from_wire(&labels(), &chunks).unwrap();
    assert_eq!(owned.len(), borrowed.len());
    let mut owned_it = new_chunk_merge_iterator_owned(labels(), owned);
    let mut borrowed_it = new_chunk_merge_iterator_owned(labels(), borrowed);
    assert_eq!(observe(owned_it.as_mut()), observe(borrowed_it.as_mut()));

    let mut bad = chunks.clone();
    bad[0].encoding = 99;
    let owned_err = chunks_from_wire_owned(&labels(), bad.clone()).unwrap_err();
    let borrowed_err = chunks_from_wire(&labels(), &bad).unwrap_err();
    assert_eq!(owned_err.to_string(), borrowed_err.to_string());
}

#[test]
fn sort_aggr_chunks_strictly_increasing_is_identity() {
    let mut chunks: Vec<AggrChunk> = (0..32)
        .map(|i| AggrChunk {
            min_time: i * 10,
            max_time: i * 10 + 1,
            raw: StoreChunk {
                r#type: i as i32,
                data: Bytes::new(),
            },
        })
        .collect();
    let before = chunks.clone();
    sort_aggr_chunks_by_min_time(&mut chunks);
    assert_eq!(chunks, before);
}

#[test]
fn sort_aggr_chunks_matches_gosort() {
    let mut seed = 0xDEAD_BEEF_1234_5678u64;
    let mut next = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for n in 0..80usize {
        for _ in 0..20 {
            let mut chunks: Vec<AggrChunk> = (0..n)
                .map(|i| AggrChunk {
                    min_time: (next() % 11) as i64,
                    max_time: i as i64,
                    raw: StoreChunk {
                        r#type: i as i32,
                        data: Bytes::new(),
                    },
                })
                .collect();
            let mut direct = chunks.clone();
            sort_aggr_chunks_by_min_time(&mut chunks);
            mimir_common::gosort::sort_by(&mut direct, |a, b| a.min_time < b.min_time);
            assert_eq!(chunks, direct, "n={n}");
        }
    }
}

#[derive(Clone)]
struct FakeReader {
    chunks: Vec<Vec<AggrChunk>>,
}

impl ChunkStreamReader for FakeReader {
    fn get_chunks(&self, series_index: u64) -> Result<Vec<AggrChunk>, StreamError> {
        Ok(self.chunks[series_index as usize].clone())
    }
}

struct FailingReader {
    err: StreamError,
    calls: Mutex<Vec<u64>>,
}

impl ChunkStreamReader for FailingReader {
    fn get_chunks(&self, series_index: u64) -> Result<Vec<AggrChunk>, StreamError> {
        self.calls.lock().unwrap().push(series_index);
        Err(self.err.clone())
    }
}

fn first_index_error(err: StreamError) -> (mimir_storage::series::StorageError, Vec<u64>) {
    let reader = Arc::new(FailingReader {
        err,
        calls: Mutex::new(Vec::new()),
    });
    let series =
        crate::block_streaming::BlockStreamingQuerierSeries::new(labels(), 0, 0, reader.clone());
    let mut iterator = series.iterator();
    assert_eq!(iterator.next(), ValueType::None);
    let storage_err = iterator.err().expect("first get_chunks error");
    let calls = reader.calls.lock().unwrap().clone();
    (storage_err, calls)
}

#[test]
fn block_streaming_first_index_error_preserves_typed_chain() {
    let (canceled, calls) = first_index_error(StreamError::from_error(Arc::new(
        CancellationError::new(ContextError::Canceled),
    )));
    assert_eq!(calls, vec![0], "only the first index may be fetched");
    assert!(
        go_is_context(&canceled, ContextError::Canceled),
        "typed cancellation lost: {canceled:?}"
    );
    assert!(go_find::<CancellationError>(&canceled).is_some());
    assert!(
        go_find::<PlainError>(&canceled).is_none(),
        "typed error was flattened to PlainError"
    );

    let (limited, calls) = first_index_error(StreamError::from_error(Arc::new(LimitError(
        "too many chunks".to_string(),
    ))));
    assert_eq!(calls, vec![0], "only the first index may be fetched");
    assert!(
        go_find::<LimitError>(&limited).is_some(),
        "typed limit error lost: {limited:?}"
    );
    assert!(
        go_find::<PlainError>(&limited).is_none(),
        "typed error was flattened to PlainError"
    );
}

#[test]
fn block_streaming_owned_path_matches_direct_merge() {
    let mut all = mixed_store_chunks();
    let ranges = 3usize;
    let mut per_index = vec![Vec::new(); ranges];
    for (i, chunk) in all.drain(..).enumerate() {
        per_index[i % ranges].push(chunk);
    }
    let series = crate::block_streaming::BlockStreamingQuerierSeries::new(
        labels(),
        0,
        ranges - 1,
        Arc::new(FakeReader {
            chunks: per_index.clone(),
        }),
    );
    let mut from_stream = series.iterator();
    let mut direct = new_block_querier_series_iterator(None, labels(), {
        let mut chunks: Vec<AggrChunk> = per_index.into_iter().flatten().collect();
        sort_aggr_chunks_by_min_time(&mut chunks);
        chunks
    });
    assert_eq!(observe(from_stream.as_mut()), observe(direct.as_mut()));

    // Single strictly-increasing index: the fast path must not reorder.
    let single: Vec<AggrChunk> = mixed_store_chunks()
        .into_iter()
        .take(8)
        .enumerate()
        .map(|(i, mut chunk)| {
            chunk.min_time = i as i64 * 100_000;
            chunk.max_time = chunk.min_time + 1_000;
            chunk
        })
        .collect();
    let expected = {
        let mut it = new_block_querier_series_iterator(None, labels(), single.clone());
        observe(it.as_mut())
    };
    let series = crate::block_streaming::BlockStreamingQuerierSeries::new(
        labels(),
        0,
        0,
        Arc::new(FakeReader {
            chunks: vec![single],
        }),
    );
    let mut got = series.iterator();
    assert_eq!(observe(got.as_mut()), expected);
}

#[test]
fn chunk_slice_accepts_arc_without_reboxing() {
    let bytes = Bytes::from(vec![0, 1, 2, 3]);
    let data = mimir_storage::chunk::prometheus_chunk::new_arc_from_encoding_id_and_bytes(
        Encoding::PrometheusXorChunk as u8,
        bytes.clone(),
    )
    .unwrap();
    let slice = ChunkSlice::new(1, 2, data);
    assert_eq!(slice.data.as_bytes(), bytes.as_ref());
}

#[test]
fn accumulate_chunks_owned_matches_accumulate_chunks() {
    use mimir_proto::client::mimir_util::{accumulate_chunks, accumulate_chunks_owned};

    let all = wire_chunks();
    assert!(all.len() >= 18);

    let expected_empty = accumulate_chunks(Vec::new(), &all[..6]);
    let got_empty = accumulate_chunks_owned(Vec::new(), all[..6].to_vec());
    assert_eq!(got_empty, expected_empty);

    let r1 = all[..8].to_vec();
    let r2 = [all[2..10].to_vec(), all[..2].to_vec()].concat();
    let r3 = [all[5..14].to_vec(), all[1..4].to_vec()].concat();
    let mut expected = accumulate_chunks(Vec::new(), &r1);
    expected = accumulate_chunks(expected, &r2);
    expected = accumulate_chunks(expected, &r3);

    let mut got = accumulate_chunks_owned(Vec::new(), r1);
    got = accumulate_chunks_owned(got, r2);
    got = accumulate_chunks_owned(got, r3);
    assert_eq!(got, expected);

    let got_tail = accumulate_chunks_owned(got.clone(), Vec::new());
    assert_eq!(got_tail, got);
}
