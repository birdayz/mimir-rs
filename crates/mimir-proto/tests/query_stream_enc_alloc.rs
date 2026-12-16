//! Capacity and no-reallocation regression tests for hand-rolled
//! QueryStreamResponse encoding.
//!
//! These tests are intentionally 100% safe: buffer identity is observed through
//! BytesMut::as_ptr() and BytesMut::capacity(), and tightness is asserted
//! against the encoded wire length.

use bytes::BytesMut;
use mimir_proto::ingesterpb;
use mimir_proto::query_stream_enc::{
    encode_metrics_for_label_matchers_response, encode_metrics_for_label_matchers_slice,
    encode_query_stream_chunks_batch, encode_query_stream_timeseries_batch,
    encode_query_stream_timeseries_slice, estimate_query_stream_chunks_batch_len,
    estimate_query_stream_timeseries_batch_len, QueryStreamBatchBuilder, RawChunk,
};
use prost::Message;

const CAPACITY_SLACK: usize = 64 * 1024;

fn assert_tight_capacity(buf: &BytesMut) {
    assert!(buf.capacity() >= buf.len());
    assert!(
        buf.capacity() <= buf.len().saturating_mul(2).saturating_add(CAPACITY_SLACK),
        "capacity {} is not tight for wire length {}",
        buf.capacity(),
        buf.len()
    );
}

fn encode_stringlabels(pairs: &[(&[u8], &[u8])]) -> Vec<u8> {
    let mut buf = Vec::with_capacity(256);
    for &(k, v) in pairs {
        for part in [k, v] {
            if part.len() < 255 {
                buf.push(part.len() as u8);
            } else {
                buf.push(255);
                buf.push((part.len() & 0xff) as u8);
                buf.push(((part.len() >> 8) & 0xff) as u8);
                buf.push(((part.len() >> 16) & 0xff) as u8);
            }
            buf.extend_from_slice(part);
        }
    }
    buf
}

fn make_series(series_count: usize) -> Vec<Vec<u8>> {
    (0..series_count)
        .map(|i| {
            let metric = [
                "http_server_requests_total",
                "grpc_server_handled_total",
                "process_cpu_seconds_total",
            ][i % 3];
            let instance = format!("10.42.{}.{}:8080", (i >> 8) & 0xff, i & 0xff);
            let job = format!("prod-{}/service", ["api", "checkout", "auth"][i % 3]);
            let pod = format!("svc-{}-{:05}", ["api", "checkout", "auth"][i % 3], i);
            encode_stringlabels(&[
                (b"__name__", metric.as_bytes()),
                (b"cluster", b"prod-us-east-1"),
                (b"container", b"application"),
                (b"instance", instance.as_bytes()),
                (b"job", job.as_bytes()),
                (b"namespace", b"prod-monitoring"),
                (b"pod", pod.as_bytes()),
                (b"status_code", b"200"),
                (b"region", b"us-east-1"),
                (b"shard", b"0001"),
            ])
        })
        .collect()
}

fn make_short_series(series_count: usize) -> Vec<Vec<u8>> {
    (0..series_count)
        .map(|i| {
            let pod = format!("p{i}");
            encode_stringlabels(&[
                (b"__name__", b"up"),
                (b"job", b"api"),
                (b"pod", pod.as_bytes()),
            ])
        })
        .collect()
}

#[test]
fn timeseries_batch_is_tightly_sized_without_realloc() {
    for series in [make_series(10_000), make_short_series(10_000)] {
        let input: Vec<(&[u8], i64)> = series
            .iter()
            .map(|sl| (sl.as_slice(), 3i64))
            .collect();
        let mut dst = BytesMut::new();
        encode_query_stream_timeseries_slice(&mut dst, &input, true).unwrap();
        assert_tight_capacity(&dst);
        let decoded = ingesterpb::QueryStreamResponse::decode(&dst[..]).unwrap();
        assert_eq!(decoded.streaming_series.len(), 10_000);
        assert!(decoded.is_end_of_series_stream);
    }
}

#[test]
fn timeseries_slice_is_tightly_sized() {
    let series = make_series(10_000);
    let input: Vec<(&[u8], i64)> = series
        .iter()
        .map(|sl| (sl.as_slice(), 3i64))
        .collect();
    let mut dst = BytesMut::new();
    encode_query_stream_timeseries_slice(&mut dst, &input, true).unwrap();
    assert_tight_capacity(&dst);
    let decoded = ingesterpb::QueryStreamResponse::decode(&dst[..]).unwrap();
    assert_eq!(decoded.streaming_series.len(), 10_000);
    assert!(decoded.is_end_of_series_stream);
}

#[test]
fn metrics_batch_is_tightly_sized_without_realloc() {
    for series in [make_short_series(10_000), make_series(10_000)] {
        let input: Vec<&[u8]> = series.iter().map(|sl| sl.as_slice()).collect();
        let mut dst = BytesMut::new();
        encode_metrics_for_label_matchers_slice(&mut dst, &input).unwrap();
        assert_tight_capacity(&dst);
        let decoded = ingesterpb::MetricsForLabelMatchersResponse::decode(&dst[..]).unwrap();
        assert_eq!(decoded.metric.len(), 10_000);
    }
}

#[test]
fn metrics_slice_is_tightly_sized() {
    let series = make_series(10_000);
    let input: Vec<&[u8]> = series.iter().map(|sl| sl.as_slice()).collect();
    let mut dst = BytesMut::new();
    encode_metrics_for_label_matchers_slice(&mut dst, &input).unwrap();
    assert_tight_capacity(&dst);
    let decoded = ingesterpb::MetricsForLabelMatchersResponse::decode(&dst[..]).unwrap();
    assert_eq!(decoded.metric.len(), 10_000);
}

#[test]
fn chunks_batch_is_tightly_sized_without_realloc() {
    let data = vec![0xabu8; 128];
    let chunks = [
        RawChunk {
            encoding: 1,
            min_timestamp_ms: 1_700_000_000_000,
            max_timestamp_ms: 1_700_000_600_000,
            data: &data,
        },
        RawChunk {
            encoding: 1,
            min_timestamp_ms: 1_700_000_600_001,
            max_timestamp_ms: 1_700_001_200_000,
            data: &data,
        },
    ];
    let entries: Vec<(u64, &[RawChunk<'_>])> =
        (0..10_000u64).map(|i| (i, chunks.as_slice())).collect();
    let mut dst = BytesMut::new();
    encode_query_stream_chunks_batch(&mut dst, &entries);
    assert_tight_capacity(&dst);
    let decoded = ingesterpb::QueryStreamResponse::decode(&dst[..]).unwrap();
    assert_eq!(decoded.streaming_series_chunks.len(), 10_000);
}

#[test]
fn large_first_chunk_entry_does_not_scale_batch_capacity() {
    let large_data = vec![0x5au8; 100 * 1024];
    let tiny_data = vec![0xa5u8; 10];
    let large = [RawChunk {
        encoding: 0,
        min_timestamp_ms: 0,
        max_timestamp_ms: 0,
        data: &large_data,
    }];
    let tiny = [RawChunk {
        encoding: 0,
        min_timestamp_ms: 0,
        max_timestamp_ms: 0,
        data: &tiny_data,
    }];
    let mut entries: Vec<(u64, &[RawChunk<'_>])> = Vec::with_capacity(10_001);
    entries.push((0, &large));
    entries.extend((1..=10_000u64).map(|i| (i, tiny.as_slice())));

    let estimate = estimate_query_stream_chunks_batch_len(&entries);
    assert!(
        estimate <= 1024 * 1024,
        "length-only estimate must stay O(actual chunks), got {estimate}"
    );

    let mut dst = BytesMut::new();
    encode_query_stream_chunks_batch(&mut dst, &entries);
    assert!(
        dst.capacity() <= 1024 * 1024,
        "capacity {} must not scale the 100 KiB first entry over 10k tiny entries",
        dst.capacity()
    );
    assert_tight_capacity(&dst);
    let decoded = ingesterpb::QueryStreamResponse::decode(&dst[..]).unwrap();
    assert_eq!(decoded.streaming_series_chunks.len(), 10_001);
    assert_eq!(decoded.streaming_series_chunks[0].chunks[0].data.len(), 100 * 1024);
    assert_eq!(decoded.streaming_series_chunks[1].chunks[0].data.len(), 10);
    assert_eq!(
        decoded.streaming_series_chunks[10_000].chunks[0].data.len(),
        10
    );
}

#[test]
fn builder_pointer_and_capacity_are_stable_after_first_entry() {
    let series = make_series(10_000);
    let estimate = estimate_query_stream_timeseries_batch_len(
        series.iter().map(|sl| (sl.as_slice(), 3i64)),
        true,
    );

    let mut builder = QueryStreamBatchBuilder::new();
    builder.reserve(estimate);
    builder.push_series_stringlabels(&series[0], 3).unwrap();
    let first_ptr = builder.as_bytes().as_ptr();
    let first_capacity = builder.capacity();
    for sl in &series[1..] {
        builder.push_series_stringlabels(sl, 3).unwrap();
    }
    builder.set_end_of_series_stream();

    assert_eq!(
        builder.as_bytes().as_ptr(),
        first_ptr,
        "10k-series batch must not move its buffer after the first entry"
    );
    assert_eq!(
        builder.capacity(),
        first_capacity,
        "10k-series batch must not grow capacity after the first entry"
    );

    let wire = builder.finish();
    let decoded = ingesterpb::QueryStreamResponse::decode(&wire[..]).unwrap();
    assert_eq!(decoded.streaming_series.len(), 10_000);
    assert!(decoded.is_end_of_series_stream);
}

#[test]
fn builder_reserve_prevents_reallocation_across_batches() {
    let series = make_series(128);
    let expected = mimir_proto::query_stream_enc::query_stream_timeseries_batch_len(
        series.iter().map(|sl| (sl.as_slice(), 3i64)),
        true,
    )
    .unwrap();
    let estimate = estimate_query_stream_timeseries_batch_len(
        series.iter().map(|sl| (sl.as_slice(), 3i64)),
        true,
    );

    let mut builder = QueryStreamBatchBuilder::new();
    builder.reserve(estimate);
    let cap_after_first_reserve = builder.capacity();
    for sl in &series {
        builder.push_series_stringlabels(sl, 3).unwrap();
    }
    builder.set_end_of_series_stream();
    assert_eq!(
        builder.capacity(),
        cap_after_first_reserve,
        "first batch must not grow after estimate reserve"
    );
    let first = builder.finish();
    builder.reserve(estimate);
    let cap_after_second_reserve = builder.capacity();
    for sl in &series {
        builder.push_series_stringlabels(sl, 3).unwrap();
    }
    builder.set_end_of_series_stream();
    assert_eq!(
        builder.capacity(),
        cap_after_second_reserve,
        "second batch must not grow after estimate reserve"
    );
    assert_eq!(first.len(), expected);
    let decoded = ingesterpb::QueryStreamResponse::decode(&first[..]).unwrap();
    assert_eq!(decoded.streaming_series.len(), 128);
}

#[test]
fn non_clone_iterators_are_accepted_by_both_batch_encoders() {
    struct OneShot<I>(I);

    impl<I: Iterator> Iterator for OneShot<I> {
        type Item = I::Item;

        fn next(&mut self) -> Option<Self::Item> {
            self.0.next()
        }

        fn size_hint(&self) -> (usize, Option<usize>) {
            self.0.size_hint()
        }
    }

    let series = make_short_series(8);
    let mut index = 0usize;
    let timeseries = OneShot(std::iter::from_fn(|| {
        let sl = series.get(index)?;
        index += 1;
        Some((sl.as_slice(), index as i64))
    }));
    let mut dst = BytesMut::new();
    encode_query_stream_timeseries_batch(&mut dst, timeseries, true).unwrap();
    let decoded = ingesterpb::QueryStreamResponse::decode(&dst[..]).unwrap();
    assert_eq!(decoded.streaming_series.len(), 8);
    assert_eq!(decoded.streaming_series[7].chunk_count, 8);
    assert!(decoded.is_end_of_series_stream);

    let mut index = 0usize;
    let metrics = OneShot(std::iter::from_fn(|| {
        let sl = series.get(index)?;
        index += 1;
        Some(sl.as_slice())
    }));
    let mut dst = BytesMut::new();
    encode_metrics_for_label_matchers_response(&mut dst, metrics).unwrap();
    let decoded = ingesterpb::MetricsForLabelMatchersResponse::decode(&dst[..]).unwrap();
    assert_eq!(decoded.metric.len(), 8);
}

#[test]
fn chunk_iter_encoder_matches_slice_encoder() {
    let data_a = vec![0x11u8; 37];
    let data_b = vec![0x22u8; 4096];
    let raw = [
        RawChunk {
            encoding: 4,
            min_timestamp_ms: 1_700_000_000_000,
            max_timestamp_ms: 1_700_000_060_000,
            data: &data_a,
        },
        RawChunk {
            encoding: 5,
            min_timestamp_ms: -1,
            max_timestamp_ms: i64::MAX,
            data: &data_b,
        },
    ];
    let mut a = BytesMut::new();
    mimir_proto::query_stream_enc::encode_query_stream_series_chunks(&mut a, u64::MAX, &raw);
    let mut b = BytesMut::new();
    mimir_proto::query_stream_enc::encode_query_stream_series_chunks_iter(
        &mut b,
        u64::MAX,
        raw.iter().copied(),
    );
    assert_eq!(&a[..], &b[..]);
    let decoded = ingesterpb::QueryStreamResponse::decode(&a[..]).unwrap();
    assert_eq!(decoded.streaming_series_chunks.len(), 1);
    assert_eq!(decoded.streaming_series_chunks[0].chunks.len(), 2);
    assert_eq!(decoded.streaming_series_chunks[0].chunks[1].data.len(), 4096);
}
