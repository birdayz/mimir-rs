//! Rust-only regression coverage for `StreamingXorIterator::batch`
//! (upstream Go reference: vendor/github.com/prometheus/prometheus/tsdb/chunkenc/xor.go).
//!
//! The scalar scan path is the oracle. Truncated chunks are compared by the
//! complete decoder state, not just the visible sample and terminal error.

use super::*;
use std::sync::Arc;

fn build(samples: &[(i64, f64)]) -> Arc<chunkenc::EncodedChunk> {
    let mut c = chunkenc::XorChunk::new();
    {
        let mut app = c.appender().unwrap();
        for &(t, v) in samples {
            app.append(0, t, v).unwrap();
        }
    }
    Arc::new(chunkenc::EncodedChunk::Xor(c))
}

fn truncated(full: &chunkenc::EncodedChunk, len: usize) -> Arc<chunkenc::EncodedChunk> {
    Arc::new(chunkenc::EncodedChunk::Xor(chunkenc::XorChunk::from_bytes(
        full.as_bytes()[..len].to_vec(),
    )))
}

fn bits(sp: SamplePair) -> (i64, u64) {
    (sp.timestamp, sp.value.to_bits())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct XorStateSnapshot {
    byte_pos: usize,
    bit_buf: u64,
    valid_bits: u8,
    num_total: u16,
    num_read: u16,
    leading: u8,
    trailing: u8,
    t: i64,
    val: u64,
    t_delta: u64,
    has_current: bool,
    err: Option<ChunkError>,
}

fn state(it: &StreamingXorIterator) -> XorStateSnapshot {
    XorStateSnapshot {
        byte_pos: it.st.byte_pos,
        bit_buf: it.st.bit_buf,
        valid_bits: it.st.valid_bits,
        num_total: it.st.num_total,
        num_read: it.st.num_read,
        leading: it.st.leading,
        trailing: it.st.trailing,
        t: it.st.t,
        val: it.st.val.to_bits(),
        t_delta: it.st.t_delta,
        has_current: it.st.has_current,
        err: it.st.err.clone(),
    }
}

fn datasets() -> Vec<Vec<(i64, f64)>> {
    vec![
        vec![],
        vec![(1_000, 1.5)],
        vec![(1_000, 1.5), (2_000, 2.5)],
        (0..120).map(|i| (i * 15_000, i as f64)).collect(),
        // Non-constant timestamp deltas: 14-bit, 17-bit, 20-bit and 64-bit DoD jumps.
        vec![
            (1_000, 1.0),
            (2_000, 1.0),
            (3_005, 1.5),
            (4_005, 1.5),
            (15_000, 2.25),
            (15_001, -3.5),
            (100_000, 42.0),
            (100_000 + 200_000, 42.0),
            (100_000 + 200_000 + 2_000_000, 1e12),
            (100_000 + 200_000 + 2_000_000 + 1, 1e-12),
            (i64::MAX / 4, -0.0),
        ],
        (0..60)
            .map(|i| {
                let jitter = match i % 5 {
                    0 => 0,
                    1 => 37,
                    2 => 5_000,
                    3 => 70_000,
                    _ => 900_000,
                };
                (10_000 + i * 15_000 + jitter, (i as f64) * 1.375 - 10.0)
            })
            .collect(),
        vec![
            (1, f64::NAN),
            (2, f64::from_bits(0x7ff0_0000_0000_0002)),
            (3, 0.0),
            (4, f64::INFINITY),
            (5, f64::NEG_INFINITY),
            (6, -0.0),
            (7, f64::MIN_POSITIVE),
        ],
    ]
}

fn assert_batches_match_scans(chunk: &Arc<chunkenc::EncodedChunk>, size: usize, context: &str) {
    let mut batched = StreamingXorIterator::new(Arc::clone(chunk));
    let mut reference = StreamingXorIterator::new(Arc::clone(chunk));
    let mut steps = 0;
    let step_budget = chunk.num_samples() + 2;
    loop {
        steps += 1;
        assert!(steps <= step_budget, "{context}: scan/batch stalled");
        let expected_vt = reference.scan();
        assert_eq!(batched.scan(), expected_vt, "{context}");
        assert_eq!(state(&batched), state(&reference), "{context}: after scan");
        assert_eq!(batched.timestamp(), reference.timestamp(), "{context}");
        assert_eq!(bits(batched.value()), bits(reference.value()), "{context}");
        if expected_vt == ValueType::None {
            break;
        }

        let batch = batched.batch(size, expected_vt);
        assert_eq!(batch.index, 0, "{context}");
        let mut expected = Vec::new();
        let mut cursor = reference.clone();
        while expected.len() < size {
            expected.push(bits(cursor.value()));
            if expected.len() >= size || cursor.scan() == ValueType::None {
                break;
            }
        }
        assert_eq!(batch.length, expected.len(), "{context}: size={size}");
        for (idx, &(t, v)) in expected.iter().enumerate() {
            assert_eq!(
                (batch.timestamps[idx], batch.values[idx].to_bits()),
                (t, v),
                "{context}: size={size} index={idx}"
            );
        }
        assert_eq!(
            state(&batched),
            state(&cursor),
            "{context}: after batch size={size}"
        );
        assert_eq!(bits(batched.value()), bits(cursor.value()), "{context}");
        assert_eq!(batched.timestamp(), cursor.timestamp(), "{context}");
        assert_eq!(batched.err(), cursor.err(), "{context}");
        reference = cursor;
    }
}

#[test]
fn streaming_batch_matches_scan_across_sizes_cursor_and_truncation() {
    for samples in datasets() {
        let chunk = build(&samples);
        for size in [0usize, 1, 2, 3, 12] {
            assert_batches_match_scans(&chunk, size, "intact");
        }
    }

    let full = build(
        &(0..60)
            .map(|i| (i * 1000, i as f64 * 1.25))
            .collect::<Vec<_>>(),
    );
    for cut in 0..full.as_bytes().len() {
        let chunk = truncated(&full, cut);
        for size in [0usize, 1, 2, 3, 12] {
            assert_batches_match_scans(&chunk, size, &format!("cut={cut}"));
        }
    }

    let irregular = build(
        &(0..50)
            .map(|i| {
                let gap = match i % 4 {
                    0 => 100,
                    1 => 4_500,
                    2 => 90_000,
                    _ => 1_500_000,
                };
                (1_000 + i * 1_000 + gap, ((i * 7) as f64).sin())
            })
            .collect::<Vec<_>>(),
    );
    for cut in 1..irregular.as_bytes().len() {
        let chunk = truncated(&irregular, cut);
        for size in [0usize, 1, 2, 3, 12] {
            assert_batches_match_scans(&chunk, size, &format!("irregular cut={cut} size={size}"));
        }
    }
}
