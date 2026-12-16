//! Allocation-count regression tests for hand-rolled QueryStreamResponse encoding.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

use bytes::BytesMut;
use mimir_proto::query_stream_enc::{
    encode_metrics_for_label_matchers_response, encode_query_stream_chunks_batch,
    encode_query_stream_timeseries_batch, QueryStreamBatchBuilder, RawChunk,
};
use mimir_proto::ingesterpb;
use prost::Message;

thread_local! {
    static COUNT_ALLOCS: Cell<bool> = const { Cell::new(false) };
    static ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
}

struct CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        COUNT_ALLOCS.with(|c| {
            if c.get() {
                ALLOC_COUNT.with(|n| n.set(n.get() + 1));
            }
        });
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

fn count_allocs<R>(f: impl FnOnce() -> R) -> (R, usize) {
    ALLOC_COUNT.with(|n| n.set(0));
    COUNT_ALLOCS.with(|c| c.set(true));
    let res = f();
    COUNT_ALLOCS.with(|c| c.set(false));
    (res, ALLOC_COUNT.with(|n| n.get()))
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

#[test]
fn timeseries_batch_allocates_exactly_one_buffer_of_wire_size() {
    let series = make_series(10_000);
    let (wire, allocs) = count_allocs(|| {
        let mut dst = BytesMut::new();
        encode_query_stream_timeseries_batch(
            &mut dst,
            series.iter().map(|sl| (sl.as_slice(), 3i64)),
            true,
        )
        .unwrap();
        dst
    });
    assert_eq!(allocs, 1, "exact upfront reserve must allocate exactly once");
    assert_eq!(wire.capacity(), wire.len());
    assert_eq!(
        ingesterpb::QueryStreamResponse::decode(&wire[..])
            .unwrap()
            .streaming_series
            .len(),
        10_000
    );
}

#[test]
fn metrics_batch_allocates_exactly_one_buffer_of_wire_size() {
    let series = make_series(10_000);
    let (wire, allocs) = count_allocs(|| {
        let mut dst = BytesMut::new();
        encode_metrics_for_label_matchers_response(
            &mut dst,
            series.iter().map(|sl| sl.as_slice()),
        )
        .unwrap();
        dst
    });
    assert_eq!(allocs, 1);
    assert_eq!(wire.capacity(), wire.len());
    assert_eq!(
        ingesterpb::MetricsForLabelMatchersResponse::decode(&wire[..])
            .unwrap()
            .metric
            .len(),
        10_000
    );
}

#[test]
fn chunks_batch_allocates_exactly_one_buffer_of_wire_size() {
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
    let (wire, allocs) = count_allocs(|| {
        let mut dst = BytesMut::new();
        encode_query_stream_chunks_batch(&mut dst, &entries);
        dst
    });
    assert_eq!(allocs, 1);
    assert_eq!(wire.capacity(), wire.len());
    assert_eq!(
        ingesterpb::QueryStreamResponse::decode(&wire[..])
            .unwrap()
            .streaming_series_chunks
            .len(),
        10_000
    );
}

#[test]
fn builder_reserve_prevents_reallocation_across_finish() {
    let series = make_series(128);
    let expected = mimir_proto::query_stream_enc::query_stream_timeseries_batch_len(
        series.iter().map(|sl| (sl.as_slice(), 3i64)),
        true,
    )
    .unwrap();

    // A tiny initial capacity grows geometrically when no exact reserve is provided.
    let (_, baseline_allocs) = count_allocs(|| {
        let mut builder = QueryStreamBatchBuilder::with_capacity(64);
        for sl in &series {
            builder.push_series_stringlabels(sl, 3).unwrap();
        }
        builder.set_end_of_series_stream();
        builder.finish()
    });
    assert!(baseline_allocs >= 2);

    // Reserving the exact batch size up front means one allocation for the first
    // batch and one (exact-size) allocation for each subsequent batch after finish().
    let (first, allocs) = count_allocs(|| {
        let mut builder = QueryStreamBatchBuilder::new();
        builder.reserve(expected);
        let cap_after_first_reserve = builder.capacity();
        for sl in &series {
            builder.push_series_stringlabels_reserved(sl, 3).unwrap();
        }
        builder.set_end_of_series_stream();
        assert_eq!(
            builder.capacity(),
            cap_after_first_reserve,
            "first batch must not grow after exact reserve"
        );
        let first = builder.finish();
        builder.reserve(expected);
        let cap_after_second_reserve = builder.capacity();
        for sl in &series {
            builder.push_series_stringlabels_reserved(sl, 3).unwrap();
        }
        builder.set_end_of_series_stream();
        assert_eq!(
            builder.capacity(),
            cap_after_second_reserve,
            "second batch must not grow after exact reserve"
        );
        first
    });
    // Two exact batch allocations plus one shared-promotion allocation for the
    // first freeze(). No realloc happens while pushing either batch.
    assert_eq!(allocs, 3);
    assert_eq!(first.len(), expected);
    let decoded = ingesterpb::QueryStreamResponse::decode(&first[..]).unwrap();
    assert_eq!(decoded.streaming_series.len(), 128);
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
