//! Allocation regression tests for hand-rolled QueryStreamResponse /
//! MetricsForLabelMatchersResponse encoding.
//!
//! A counting global allocator records, per test thread, every allocation and
//! reallocation made while a closure runs, so these tests fail if an encoder
//! grows its buffer after the caller's single up-front reservation.

use bytes::BytesMut;
use mimir_proto::ingesterpb;
use mimir_proto::query_stream_enc::{
    encode_metrics_for_label_matchers_response, encode_query_stream_chunks_batch,
    encode_query_stream_timeseries_batch, estimate_metrics_for_label_matchers_response_len,
    estimate_query_stream_timeseries_batch_len, series_chunks_payload_len,
    series_chunks_payload_len_iter, QueryStreamBatchBuilder, RawChunk,
};
use prost::Message;
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;

struct CountingAlloc;

thread_local! {
    static COUNTING: Cell<bool> = const { Cell::new(false) };
    static ALLOCS: Cell<usize> = const { Cell::new(0) };
    static REALLOCS: Cell<usize> = const { Cell::new(0) };
}

fn bump(counter: &'static std::thread::LocalKey<Cell<usize>>) {
    let _ = COUNTING.try_with(|on| {
        if on.get() {
            let _ = counter.try_with(|c| c.set(c.get() + 1));
        }
    });
}

// SAFETY: forwards every call unchanged to the system allocator; the
// thread-local counters are const-initialised Cells and never allocate.
unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        bump(&ALLOCS);
        unsafe { System.alloc(layout) }
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        bump(&ALLOCS);
        unsafe { System.alloc_zeroed(layout) }
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        bump(&REALLOCS);
        unsafe { System.realloc(ptr, layout, new_size) }
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        unsafe { System.dealloc(ptr, layout) }
    }
}

#[global_allocator]
static GLOBAL: CountingAlloc = CountingAlloc;

#[derive(Debug, PartialEq, Eq)]
struct Counts {
    allocs: usize,
    reallocs: usize,
}

/// Runs `f` and returns the allocations/reallocations it made on this thread.
fn count<R>(f: impl FnOnce() -> R) -> (R, Counts) {
    ALLOCS.with(|c| c.set(0));
    REALLOCS.with(|c| c.set(0));
    COUNTING.with(|c| c.set(true));
    let r = f();
    COUNTING.with(|c| c.set(false));
    let counts = Counts {
        allocs: ALLOCS.with(Cell::get),
        reallocs: REALLOCS.with(Cell::get),
    };
    (r, counts)
}

const ONE_ALLOC: Counts = Counts {
    allocs: 1,
    reallocs: 0,
};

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

fn chunk_fixture(data: &[u8]) -> [RawChunk<'_>; 2] {
    [
        RawChunk {
            encoding: 1,
            min_timestamp_ms: 1_700_000_000_000,
            max_timestamp_ms: 1_700_000_600_000,
            data,
        },
        RawChunk {
            encoding: 1,
            min_timestamp_ms: -1,
            max_timestamp_ms: i64::MAX,
            data,
        },
    ]
}

/// Mirrors the ingester MetricsForLabelMatchers handler: size from the
/// estimate, then feed the iterator encoder.
#[test]
fn metrics_production_path_allocates_once() {
    for series in [make_series(10_000), make_short_series(10_000), make_series(1)] {
        let (out, counts) = count(|| {
            let mut out = BytesMut::with_capacity(estimate_metrics_for_label_matchers_response_len(
                series.iter().map(Vec::as_slice),
            ));
            encode_metrics_for_label_matchers_response(&mut out, series.iter().map(Vec::as_slice))
                .unwrap();
            out
        });
        assert_eq!(counts, ONE_ALLOC);
        let decoded = ingesterpb::MetricsForLabelMatchersResponse::decode(&out[..]).unwrap();
        assert_eq!(decoded.metric.len(), series.len());
    }
}

/// Negative control: without the estimate pre-size the same encode grows, so
/// the counter above really observes reallocation.
#[test]
fn counter_detects_growth_without_presize() {
    let series = make_series(10_000);
    let (_, counts) = count(|| {
        let mut out = BytesMut::new();
        encode_metrics_for_label_matchers_response(&mut out, series.iter().map(Vec::as_slice))
            .unwrap();
        out
    });
    assert!(counts.reallocs > 0, "{counts:?}");
}

#[test]
fn timeseries_batch_iterator_encoder_allocates_once_when_presized() {
    for series in [make_series(10_000), make_short_series(10_000)] {
        let (out, counts) = count(|| {
            let input = series.iter().map(|sl| (sl.as_slice(), 3i64));
            let mut out = BytesMut::with_capacity(estimate_query_stream_timeseries_batch_len(
                input.clone(),
                true,
            ));
            encode_query_stream_timeseries_batch(&mut out, input, true).unwrap();
            out
        });
        assert_eq!(counts, ONE_ALLOC);
        let decoded = ingesterpb::QueryStreamResponse::decode(&out[..]).unwrap();
        assert_eq!(decoded.streaming_series.len(), 10_000);
        assert!(decoded.is_end_of_series_stream);
    }
}

#[test]
fn chunks_batch_allocates_once() {
    let data = vec![0xabu8; 128];
    let chunks = chunk_fixture(&data);
    for n in [1u64, 10_000] {
        let entries: Vec<(u64, &[RawChunk<'_>])> =
            (0..n).map(|i| (i, chunks.as_slice())).collect();
        let (out, counts) = count(|| {
            let mut out = BytesMut::new();
            encode_query_stream_chunks_batch(&mut out, &entries);
            out
        });
        assert_eq!(counts, ONE_ALLOC, "n={n}");
        let decoded = ingesterpb::QueryStreamResponse::decode(&out[..]).unwrap();
        assert_eq!(decoded.streaming_series_chunks.len(), n as usize);
    }
}

/// Mirrors the ingester single-message QueryStream fast path: one builder
/// allocation sized for the label message plus the exact chunk message, then
/// labels, finish(), chunks via the iterator writer, finish(). The only other
/// allocation allowed is the small shared header `BytesMut::split` creates
/// on the first finish(); the buffer itself must never grow.
#[test]
fn fast_path_label_and_chunk_messages_share_one_buffer() {
    let series = make_series(128);
    let data = vec![0x5au8; 200];
    let chunks = chunk_fixture(&data);
    let ((labels_msg, chunks_msg), counts) = count(|| {
        let label_est = estimate_query_stream_timeseries_batch_len(
            series.iter().map(|sl| (sl.as_slice(), chunks.len() as i64)),
            true,
        );
        let chunk_wire: usize = (0..series.len() as u64)
            .map(|i| {
                let p = series_chunks_payload_len(i, &chunks);
                1 + mimir_proto::query_stream_enc::varint_len(p as u64) + p
            })
            .sum();
        let mut builder = QueryStreamBatchBuilder::with_capacity(label_est + chunk_wire);
        for sl in &series {
            builder.push_series_stringlabels(sl, chunks.len() as i64).unwrap();
        }
        builder.set_end_of_series_stream();
        let labels_msg = builder.finish();
        for i in 0..series.len() as u64 {
            let iter = chunks.iter().copied();
            let len = series_chunks_payload_len_iter(i, iter.clone());
            builder.push_series_chunks_iter_with_len(i, len, iter);
        }
        (labels_msg, builder.finish())
    });
    assert_eq!(counts.reallocs, 0, "{counts:?}");
    assert!(counts.allocs <= 2, "{counts:?}");
    // Both messages live back to back in the single allocation.
    assert_eq!(
        labels_msg.as_ptr().wrapping_add(labels_msg.len()),
        chunks_msg.as_ptr()
    );
    let labels = ingesterpb::QueryStreamResponse::decode(&labels_msg[..]).unwrap();
    assert_eq!(labels.streaming_series.len(), 128);
    let chunks = ingesterpb::QueryStreamResponse::decode(&chunks_msg[..]).unwrap();
    assert_eq!(chunks.streaming_series_chunks.len(), 128);
}

/// Streaming label batches: reserve the batch estimate after each finish(),
/// then each 128-series batch is written into exactly one fresh allocation.
#[test]
fn builder_reserve_per_batch_allocates_once_per_batch() {
    let series = make_series(128);
    let estimate = estimate_query_stream_timeseries_batch_len(
        series.iter().map(|sl| (sl.as_slice(), 3i64)),
        true,
    );
    let mut builder = QueryStreamBatchBuilder::new();
    let mut first = None;
    for round in 0..3 {
        let (msg, counts) = count(|| {
            builder.reserve(estimate);
            for sl in &series {
                builder.push_series_stringlabels(sl, 3).unwrap();
            }
            builder.set_end_of_series_stream();
            builder.finish()
        });
        // finish() on a fresh Vec-backed buffer adds one small shared header.
        assert_eq!(counts.reallocs, 0, "round {round}: {counts:?}");
        assert!(counts.allocs <= 2, "round {round}: {counts:?}");
        let first = first.get_or_insert_with(|| msg.clone());
        assert_eq!(&msg[..], &first[..]);
    }
    let decoded = ingesterpb::QueryStreamResponse::decode(&first.unwrap()[..]).unwrap();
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
