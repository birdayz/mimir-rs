//! Perf Wave 6E tests for the growing, per-thread reused `SymbolTable` and the pre-encoded
//! `PackedSymbols` label assembly used by the batched series decode.
//!
//! Ported from github.com/grafana/mimir/pkg/storegateway/bucket_index_reader.go
//! (`singlePassStringify`) and bucket_index_reader_test.go; label bytes from
//! github.com/prometheus/prometheus/model/labels/labels_stringlabels.go.

use super::*;
use std::time::Instant;

/// 1,024 series x 10 labels over a few hundred names/values.
fn low_cardinality_pairs() -> Vec<(u32, u32)> {
    let mut pairs = Vec::with_capacity(10_240);
    for series in 0..1_024u32 {
        for label in 0..10u32 {
            let name = 16 + label * 40;
            let value = 1_000 + (label * 97 + (series * (label + 1)) % 150) * 24;
            pairs.push((name, value));
        }
    }
    pairs
}

/// 10,000 unique values plus a handful of names.
fn high_cardinality_pairs() -> Vec<(u32, u32)> {
    (0..10_000u32)
        .map(|i| {
            (
                8 + (i % 5) * 4,
                100_000 + i.wrapping_mul(2_654_435_761) % 9_000_000,
            )
        })
        .collect()
}

/// 5,000 series x 10 labels where `pod` and `instance` are unique per series, like a
/// Kubernetes metric batch.
fn wide_batch_pairs() -> Vec<(u32, u32)> {
    let mut pairs = Vec::with_capacity(50_000);
    for series in 0..5_000u32 {
        for label in 0..10u32 {
            let name = 16 + label * 40;
            let value = match label {
                3 => 1_000_000 + series * 48,
                4 => 2_000_000 + series * 40,
                _ => 1_000 + (label * 13 + series % 7) * 24,
            };
            pairs.push((name, value));
        }
    }
    pairs
}

fn sorted_unique(pairs: &[(u32, u32)]) -> Vec<u32> {
    let mut out: Vec<u32> = pairs.iter().flat_map(|&(a, b)| [a, b]).collect();
    out.sort_unstable();
    out.dedup();
    out
}

fn occupied(table: &SymbolTable) -> usize {
    table.slots.iter().filter(|s| s[0] != EMPTY_SLOT).count()
}

fn assert_table(pairs: &[(u32, u32)]) -> SymbolTable {
    let table = SymbolTable::build(pairs).unwrap();
    let expected = sorted_unique(pairs);
    assert_eq!(table.offsets(), expected.as_slice());
    for (rank, offset) in expected.iter().enumerate() {
        assert_eq!(Some(rank), table.index_of(*offset), "offset {offset}");
    }
    assert!(table.slots.len().is_power_of_two());
    assert!(
        expected.len() * 2 < table.slots.len(),
        "load factor above 50%: {} keys in {} slots",
        expected.len(),
        table.slots.len()
    );
    assert_eq!(occupied(&table), expected.len());
    table
}

/// Sizes depend on the thread's spare, so sizing checks run on a fresh thread.
fn on_fresh_thread<T: Send + 'static>(f: impl FnOnce() -> T + Send + 'static) -> T {
    std::thread::spawn(f).join().unwrap()
}

#[test]
fn tables_are_sized_to_the_unique_count_not_the_pair_count() {
    for pairs in [
        low_cardinality_pairs(),
        high_cardinality_pairs(),
        wide_batch_pairs(),
    ] {
        let (slots, unique) = on_fresh_thread(move || {
            let table = assert_table(&pairs);
            (table.slots.len(), table.offsets().len())
        });
        let want = (2 * unique + 1)
            .next_power_of_two()
            .max(SYMBOL_TABLE_INITIAL_SLOTS);
        assert_eq!(slots, want, "{unique} unique symbols");
    }
    let small = on_fresh_thread(|| SymbolTable::build(&[(1, 2), (3, 4)]).unwrap().slots.len());
    assert_eq!(small, 16);
}

#[test]
fn growth_boundaries_preserve_dedup_and_ranks() {
    for unique in [
        1usize, 7, 8, 9, 255, 256, 511, 512, 513, 1_023, 1_024, 2_047, 2_048, 2_049, 4_097,
    ] {
        let pairs: Vec<(u32, u32)> = (0..unique as u32)
            .map(|i| {
                (
                    i.wrapping_mul(0x9E37_79B1) >> 3,
                    i.wrapping_mul(0x9E37_79B1) >> 3,
                )
            })
            .chain((0..unique as u32).map(|i| (i.wrapping_mul(0x9E37_79B1) >> 3, 0)))
            .collect();
        assert_table(&pairs);
    }
    let table = assert_table(&vec![(5, 5); 50_000]);
    assert_eq!(table.offsets(), &[5]);
}

#[test]
fn structured_offsets_survive_rehash() {
    let pairs: Vec<(u32, u32)> = (0..600u32).map(|i| (i << 22, (i << 22) | 1)).collect();
    assert_table(&pairs);
    let pairs: Vec<(u32, u32)> = (0..9_000u32).map(|i| (i * 16, i * 16 + 8)).collect();
    assert_table(&pairs);
}

#[test]
fn dropped_tables_leave_an_empty_spare_that_is_reused() {
    on_fresh_thread(|| {
        let big = assert_table(&wide_batch_pairs());
        let big_offsets = big.offsets().to_vec();
        let big_len = big.slots.len();
        drop(big);

        let small = assert_table(&[(3, 9), (9, 3), (11, 12)]);
        assert_eq!(small.slots.len(), big_len, "the spare must be reused");
        for offset in big_offsets {
            if ![3, 9, 11, 12].contains(&offset) {
                assert_eq!(small.index_of(offset), None, "stale offset {offset}");
            }
        }
        drop(small);

        let again = assert_table(&low_cardinality_pairs());
        assert_eq!(again.slots.len(), big_len);
    });
}

#[test]
fn spare_retention_is_capped_at_65536_slots() {
    on_fresh_thread(|| {
        // 40,000 distinct values plus one name needs 131,072 slots, above the cap, so the
        // dropped buffer must be freed rather than retained in TLS.
        let pairs: Vec<(u32, u32)> = (0..40_000u32).map(|i| (1, 100 + i)).collect();
        let oversized = SymbolTable::build(&pairs).unwrap();
        assert_eq!(oversized.slots.len(), 131_072);
        drop(oversized);
        assert!(
            SPARE_SYMBOL_SLOTS.with(|spare| spare.borrow().is_empty()),
            "oversized table must be freed, not retained"
        );

        let retained = SymbolTable::build(&[(3, 9), (9, 3), (11, 12)]).unwrap();
        let retained_len = retained.slots.len();
        drop(retained);
        assert_eq!(
            SPARE_SYMBOL_SLOTS.with(|spare| spare.borrow().len()),
            retained_len
        );

        let reused = SymbolTable::build(&[(7, 8)]).unwrap();
        assert_eq!(reused.slots.len(), retained_len, "the spare must be reused");
    });
}

#[test]
fn failed_builds_leave_a_clean_spare() {
    on_fresh_thread(|| {
        drop(assert_table(&high_cardinality_pairs()));
        let err = SymbolTable::build(&[(1, 2), (3, 4), (5, EMPTY_SLOT), (6, 7)]);
        assert!(err.is_err());
        let table = assert_table(&[(7, 8)]);
        for offset in [1, 2, 3, 4, 5] {
            assert_eq!(table.index_of(offset), None);
        }
        assert_eq!(occupied(&table), 2);
    });
}

#[test]
fn empty_input_builds_an_empty_table() {
    let table = SymbolTable::build(&[]).unwrap();
    assert!(table.offsets().is_empty());
    assert!(table.slots.is_empty());
    assert_eq!(table.index_of(0), None);
}

fn packed(strs: &[String]) -> PackedSymbols {
    let mut data = String::new();
    let mut bounds = vec![0];
    for s in strs {
        data.push_str(s);
        bounds.push(data.len());
    }
    PackedSymbols::new(data, bounds)
}

#[test]
fn labels_from_symbols_are_bit_identical_to_from_sorted_slice() {
    let symbols: Vec<String> = vec![
        "__name__".to_string(),
        "a".repeat(254),
        "b".repeat(255),
        "cluster".to_string(),
        String::new(),
        "http_requests_total".to_string(),
        "job".to_string(),
        "z".repeat(1_000),
        "αβγ".to_string(),
    ];
    let offsets: Vec<u32> = (0..symbols.len() as u32).map(|i| 10 + i * 13).collect();
    let series: Vec<Vec<(usize, usize)>> = vec![
        vec![(0, 5), (3, 8), (6, 4)],
        vec![(6, 1), (0, 5), (3, 2)],
        vec![(2, 7), (1, 7)],
        vec![(4, 4)],
        vec![(8, 0), (0, 8)],
        vec![(7, 2), (6, 6), (3, 3), (0, 0)],
    ];
    let sym_pairs: Vec<(u32, u32)> = series
        .iter()
        .flatten()
        .map(|&(n, v)| (offsets[n], offsets[v]))
        .collect();
    let table = SymbolTable::build(&sym_pairs).unwrap();
    let by_rank: Vec<String> = table
        .offsets()
        .iter()
        .map(|o| symbols[offsets.iter().position(|x| x == o).unwrap()].clone())
        .collect();
    let resolved = packed(&by_rank);
    let strs = resolved.strs();
    let mut scratch = Vec::new();
    let mut start = 0;
    for labels in &series {
        let end = start + labels.len();
        let got = BucketIndexReader::labels_from_symbols(
            &sym_pairs[start..end],
            &table,
            &strs,
            &resolved.encoded,
            &mut scratch,
        )
        .unwrap();
        let mut want: Vec<(&str, &str)> = labels
            .iter()
            .map(|&(n, v)| (symbols[n].as_str(), symbols[v].as_str()))
            .collect();
        want.sort_by(|a, b| a.0.cmp(b.0));
        let want = Labels::from_sorted_slice(&want);
        assert_eq!(got.as_bytes(), want.as_bytes(), "series {labels:?}");
        assert_eq!(got.hash(), want.hash());
        start = end;
    }
}

#[test]
fn packed_symbols_pre_encode_each_symbol_once() {
    let resolved = packed(&["".to_string(), "job".to_string(), "x".repeat(300)]);
    assert_eq!(resolved.encoded.len(), 3);
    assert_eq!(resolved.encoded.encoded(0), &[0]);
    assert_eq!(resolved.encoded.encoded(1), b"\x03job");
    assert_eq!(&resolved.encoded.encoded(2)[..4], &[255, 44, 1, 0]);
    assert!(PackedSymbols::empty().encoded.is_empty());
}

/// The `SymbolTable::build` this wave replaced: a freshly allocated, filled slot array of
/// `4 * pairs` slots per batch. Returns the slot count and the sorted unique offsets.
fn build_full_size(sym_pairs: &[(u32, u32)]) -> (usize, Vec<u32>) {
    let cap = sym_pairs
        .len()
        .saturating_mul(4)
        .next_power_of_two()
        .max(16);
    let mask = cap - 1;
    let shift = 32 - cap.trailing_zeros();
    let home = |offset: u32| (offset.wrapping_mul(0x9E37_79B1) >> shift) as usize;
    let mut slots = vec![[EMPTY_SLOT, 0u32]; cap];
    let mut unique: Vec<u32> = Vec::new();
    for &(name, value) in sym_pairs {
        for offset in [name, value] {
            let mut at = home(offset);
            loop {
                let key = slots[at][0];
                if key == offset {
                    break;
                }
                if key == EMPTY_SLOT {
                    slots[at][0] = offset;
                    unique.push(offset);
                    break;
                }
                at = (at + 1) & mask;
            }
        }
    }
    unique.sort_unstable();
    for (rank, &offset) in unique.iter().enumerate() {
        let mut at = home(offset);
        while slots[at][0] != offset {
            at = (at + 1) & mask;
        }
        slots[at][1] = rank as u32;
    }
    (std::hint::black_box(slots).len(), unique)
}

#[test]
fn bench_symbol_table_build() {
    let rounds = std::env::var("PERF_W6E_SYMTAB_ROUNDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .filter(|&n: &usize| n > 0)
        .unwrap_or(5);
    for (name, pairs) in [
        ("1024x10_low_card", low_cardinality_pairs()),
        ("10k_unique", high_cardinality_pairs()),
        ("5000x10_wide", wide_batch_pairs()),
    ] {
        let expected = sorted_unique(&pairs).len();
        let mut reused = Vec::with_capacity(rounds);
        let mut full = Vec::with_capacity(rounds);
        for _ in 0..rounds {
            let start = Instant::now();
            let table = SymbolTable::build(std::hint::black_box(&pairs)).unwrap();
            assert_eq!(table.offsets().len(), expected);
            drop(table);
            reused.push(start.elapsed().as_nanos());
            let start = Instant::now();
            let (_, unique) = build_full_size(std::hint::black_box(&pairs));
            full.push(start.elapsed().as_nanos());
            assert_eq!(unique.len(), expected);
        }
        reused.sort_unstable();
        full.sort_unstable();
        println!(
            "[BENCH w6e symtab] case={name} pairs={} unique={expected} rounds={rounds} reused_median_ns={} full_size_median_ns={}",
            pairs.len(),
            reused[rounds / 2],
            full[rounds / 2],
        );
    }
}
