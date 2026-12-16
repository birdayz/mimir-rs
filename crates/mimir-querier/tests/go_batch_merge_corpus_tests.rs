//! Replays scenarios recorded from the real upstream `pkg/querier/batch` public iterator
//! (`NewChunkMergeIterator`) against `mimir_querier::batch`: chunk bytes, Next/Seek sequences and
//! every observed sample (float bits, histogram counts, sums and counter-reset hints) come from Go.
//! Regenerate with `fixtures/go_batch_merge/gen_corpus_test.go`.

use mimir_querier::batch::{new_chunk_merge_iterator_owned, ChunkSlice};
use mimir_storage::chunk::prometheus_chunk::new_from_encoding_id_and_bytes;
use mimir_storage::chunk::ValueType;
use mimir_storage::series::{Labels, SeriesIterator};
use serde_json::Value;

#[derive(Debug, PartialEq)]
enum Observed {
    None,
    Float(i64, u64),
    Histogram(i64, u64, u64, i32, Vec<u64>),
    FloatHistogram(i64, u64, u64, i32, Vec<u64>),
}

fn decode_hex(hex: &str) -> Vec<u8> {
    (0..hex.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
        .collect()
}

fn u64_of(value: &Value, key: &str) -> u64 {
    value[key].as_u64().unwrap_or_else(|| panic!("{key} in {value}"))
}

fn go_observation(value: &Value) -> Observed {
    let t = value["t"].as_i64().expect("t");
    let hint = value["hint"].as_i64().expect("hint") as i32;
    let buckets: Vec<u64> = value["buckets"]
        .as_array()
        .map(|b| b.iter().map(|x| x.as_u64().expect("bucket")).collect())
        .unwrap_or_default();
    match value["vt"].as_i64().expect("vt") {
        0 => Observed::None,
        1 => Observed::Float(t, u64_of(value, "v")),
        2 => Observed::Histogram(t, u64_of(value, "count"), u64_of(value, "sum"), hint, buckets),
        3 => Observed::FloatHistogram(t, u64_of(value, "count"), u64_of(value, "sum"), hint, buckets),
        other => panic!("value type {other}"),
    }
}

fn rust_observation(it: &dyn SeriesIterator, vt: ValueType) -> Observed {
    match vt {
        ValueType::None => Observed::None,
        ValueType::Float => {
            let (t, v) = it.at();
            assert_eq!(t, it.at_t());
            Observed::Float(t, v.to_bits())
        }
        ValueType::Histogram => {
            let (t, h) = it.at_histogram();
            assert_eq!(t, it.at_t());
            Observed::Histogram(
                t,
                h.count,
                h.sum.to_bits(),
                h.counter_reset_hint,
                h.positive_buckets.iter().map(|&b| b as u64).collect(),
            )
        }
        ValueType::FloatHistogram => {
            let (t, h) = it.at_float_histogram();
            assert_eq!(t, it.at_t());
            Observed::FloatHistogram(
                t,
                h.count.to_bits(),
                h.sum.to_bits(),
                h.counter_reset_hint,
                h.positive_buckets.iter().map(|b| b.to_bits()).collect(),
            )
        }
    }
}

#[test]
fn batch_merge_matches_go_public_iterator_corpus() {
    let raw = include_str!("fixtures/go_batch_merge/corpus.json");
    let scenarios: Vec<Value> = serde_json::from_str(raw).expect("corpus parses");
    assert!(scenarios.len() > 100, "corpus unexpectedly small");
    let mut named = 0;
    for (index, scenario) in scenarios.iter().enumerate() {
        let name = scenario["name"].as_str().expect("name");
        if name != "random" {
            named += 1;
        }
        let chunks: Vec<ChunkSlice> = scenario["chunks"]
            .as_array()
            .expect("chunks")
            .iter()
            .map(|c| {
                let data = new_from_encoding_id_and_bytes(
                    c["enc"].as_u64().expect("enc") as u8,
                    &decode_hex(c["data"].as_str().expect("data")),
                )
                .expect("chunk loads");
                ChunkSlice::new(c["from"].as_i64().expect("from"), c["through"].as_i64().expect("through"), data)
            })
            .collect();
        let mut it = new_chunk_merge_iterator_owned(Labels::default(), chunks);
        let ops = scenario["ops"].as_array().expect("ops");
        let expect = scenario["expect"].as_array().expect("expect");
        assert!(expect.len() <= ops.len());
        for (step, want) in expect.iter().enumerate() {
            let op = &ops[step];
            let vt = if op["seek"].as_bool().expect("seek") {
                it.seek(op["t"].as_i64().expect("t"))
            } else {
                it.next()
            };
            assert_eq!(
                rust_observation(it.as_ref(), vt),
                go_observation(want),
                "scenario {index} ({name}) step {step} op {op}"
            );
        }
        assert_eq!(it.err().is_some(), scenario["err"].as_bool().expect("err"), "scenario {index} ({name})");
    }
    assert_eq!(named, 5, "the five pinned Astra scenarios must be present");
}
