//! W43-B: open (newest) head chunks must be re-encoded like Go during head compaction.
//!
//! Upstream: prometheus/tsdb/head_read.go (appendSeriesChunks exposes the open head chunk with
//! MaxTime = math.MaxInt64) and prometheus/tsdb/querier.go (populateCurrForSingleChunk re-encodes
//! chunks that extend past the compaction range). Re-encoding an integer histogram chunk resets a
//! CounterReset/NotCounterReset header (0x80/0x40) to Unknown (0x00), while Gauge (0xC0) survives.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::time::Duration;

use mimir_conformance::oracle::{
    ensure_go_oracle_built, invoke_oracle, ChunkSampleJson, LabelJson, SpanJson,
};
use mimir_tsdb::block::Block;
use mimir_tsdb::chunkenc::{CounterResetHint, Encoding, Histogram, HistogramSpan};
use mimir_tsdb::db::{Tsdb, TsdbOptions};
use serde::{Deserialize, Serialize};
use ulid::Ulid;

const METRIC: &str = "w43b_open_chunk_hist";
const COMPACT_MAX_T: i64 = 14;

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct StHistogramJson {
    #[serde(default)]
    st: i64,
    timestamp_ms: i64,
    schema: i32,
    zero_threshold: f64,
    #[serde(default)]
    zero_count: u64,
    #[serde(default)]
    zero_count_float: f64,
    #[serde(default)]
    count: u64,
    #[serde(default)]
    count_float: f64,
    sum: f64,
    reset_hint: u32,
    #[serde(default)]
    is_float: bool,
    #[serde(default)]
    positive_spans: Vec<SpanJson>,
    #[serde(default)]
    positive_deltas: Vec<i64>,
    #[serde(default)]
    positive_counts: Vec<f64>,
    #[serde(default)]
    negative_spans: Vec<SpanJson>,
    #[serde(default)]
    negative_deltas: Vec<i64>,
    #[serde(default)]
    negative_counts: Vec<f64>,
    #[serde(default)]
    custom_values: Vec<f64>,
}

#[derive(Debug, Clone, Serialize)]
struct StSeriesFixtureJson {
    labels: Vec<LabelJson>,
    samples: Vec<ChunkSampleJson>,
    histograms: Vec<StHistogramJson>,
}

#[derive(Debug, Clone, Serialize)]
struct StBatchFixtureJson {
    series: Vec<StSeriesFixtureJson>,
}

#[derive(Debug, Serialize)]
struct GoFixtureRequest {
    dir: String,
    enable_st_storage: bool,
    float_chunk_encoding: String,
    enable_histogram_st_encoding: bool,
    samples_per_chunk: usize,
    batches: Vec<StBatchFixtureJson>,
    #[serde(skip_serializing_if = "Option::is_none")]
    compact_head_before_ms: Option<i64>,
}

#[derive(Debug, Deserialize)]
struct WriteStTsdbFixtureResponse {
    status: String,
    #[serde(default)]
    blocks: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RawChunk {
    min_time: i64,
    max_time: i64,
    encoding: u8,
    bytes: Vec<u8>,
}

fn hist(t: i64, reset_hint: u32, count: u64, bucket: i64, sum: f64) -> StHistogramJson {
    StHistogramJson {
        st: 0,
        timestamp_ms: t,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 0,
        count,
        sum,
        reset_hint,
        is_float: false,
        positive_spans: vec![SpanJson {
            offset: 0,
            length: 1,
        }],
        positive_deltas: vec![bucket],
        negative_spans: Vec::new(),
        negative_deltas: Vec::new(),
        custom_values: Vec::new(),
        ..Default::default()
    }
}

fn series(s: &str, histograms: Vec<StHistogramJson>) -> StSeriesFixtureJson {
    StSeriesFixtureJson {
        labels: vec![
            LabelJson {
                name: "__name__".to_string(),
                value: METRIC.to_string(),
            },
            LabelJson {
                name: "s".to_string(),
                value: s.to_string(),
            },
        ],
        samples: Vec::new(),
        histograms,
    }
}

fn fixture_batches() -> Vec<StBatchFixtureJson> {
    // s=a: explicit CounterReset hint on the first sample -> raw head chunk header 0x80.
    let a = (0..3)
        .map(|i| {
            hist(
                i,
                if i == 0 { 1 } else { 2 },
                10 + i as u64,
                10 + i,
                10.0 + i as f64,
            )
        })
        .collect();

    // s=b: monotonic chunk [0,5] with header 0x00, then a counter drop at t=6 cuts a new
    // open chunk [6,14] whose raw head header is 0x80.
    let mut b = Vec::new();
    for t in 0..=5 {
        b.push(hist(t, 0, 10 + t as u64, 10 + t, 10.0 + t as f64));
    }
    for t in 6..=14 {
        let count = (t - 5) as u64;
        b.push(hist(t, 0, count, count as i64, count as f64));
    }

    // s=g: gauge histograms stay 0xC0 through re-encoding.
    let g = (0..=14).map(|t| hist(t, 3, 5, 5, 5.0)).collect();

    vec![StBatchFixtureJson {
        series: vec![series("a", a), series("b", b), series("g", g)],
    }]
}

fn series_label(series: &StSeriesFixtureJson) -> &str {
    &series
        .labels
        .iter()
        .find(|l| l.name == "s")
        .expect("s label")
        .value
}

fn to_rust_hist(h: &StHistogramJson) -> Histogram {
    Histogram {
        counter_reset_hint: CounterResetHint::from_u8(h.reset_hint as u8),
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h
            .positive_spans
            .iter()
            .map(|s| HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        negative_spans: h
            .negative_spans
            .iter()
            .map(|s| HistogramSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect(),
        positive_buckets: h.positive_deltas.clone(),
        negative_buckets: h.negative_deltas.clone(),
        custom_values: h.custom_values.clone(),
    }
}

fn rust_options() -> TsdbOptions {
    let mut opts = TsdbOptions {
        no_lockfile: true,
        ..Default::default()
    };
    opts.head.enable_st_storage = false;
    opts.head.float_chunk_encoding = Encoding::Xor;
    opts.head.enable_histogram_st_encoding = false;
    opts.head.samples_per_chunk = 120;
    opts.head.chunk_range_ms = 7_200_000;
    opts
}

fn open_and_append(dir: &Path) -> (Tsdb, Vec<u64>) {
    let db = Tsdb::open_with_reload_interval(dir, rust_options(), Duration::ZERO)
        .expect("Rust Tsdb::open");
    let mut refs = Vec::new();
    let batches = fixture_batches();
    let mut app = db.appender();
    for series in &batches[0].series {
        let pairs = [("__name__", METRIC), ("s", series_label(series))];
        let mut series_ref = None;
        for h in &series.histograms {
            series_ref = Some(
                app.append_histogram(series_ref, &pairs, h.st, h.timestamp_ms, to_rust_hist(h))
                    .expect("append histogram"),
            );
        }
        refs.push(series_ref.expect("series has samples"));
    }
    app.commit().expect("commit");
    (db, refs)
}

fn compact_rust_range_inclusive(dir: &std::path::Path) -> Vec<Ulid> {
    let (db, _refs) = open_and_append(dir);
    let uid = db
        .compact_head_range_inclusive(0, COMPACT_MAX_T)
        .expect("compact_head_range_inclusive")
        .expect("block");
    db.close().expect("close");
    vec![uid]
}

fn compact_rust_selected(dir: &std::path::Path) -> Vec<Ulid> {
    let (db, refs) = open_and_append(dir);
    let ulids = db
        .compact_selected_series(&refs)
        .expect("compact_selected_series (compact_head_view_locked)");
    db.close().expect("close");
    ulids
}

fn read_series_chunks(dir: &std::path::Path, ulids: &[Ulid]) -> BTreeMap<String, Vec<RawChunk>> {
    let mut out: BTreeMap<String, Vec<RawChunk>> = BTreeMap::new();
    for uid in ulids {
        let block = Block::open(dir.join(uid.to_string())).expect("open block");
        let index = block.index();
        for ref_id in index.postings("s", &["a", "b", "g"]).expect("postings") {
            let (labels, chunks) = index.series(ref_id).expect("series");
            let s = labels.get("s").to_string();
            let entry = out.entry(s).or_default();
            for chunk in chunks {
                let (encoding, bytes) = block
                    .chunks()
                    .chunk_raw(chunk.ref_id)
                    .expect("raw chunk bytes");
                entry.push(RawChunk {
                    min_time: chunk.min_time,
                    max_time: chunk.max_time,
                    encoding: encoding.as_u8(),
                    bytes: bytes.to_vec(),
                });
            }
        }
    }
    for chunks in out.values_mut() {
        chunks.sort_by_key(|c| (c.min_time, c.max_time, c.encoding));
    }
    out
}

fn reset_header(chunk: &RawChunk) -> u8 {
    chunk.bytes[2] & 0xC0
}

fn assert_raw_head_chunks(db: &Tsdb, refs: &[u64]) {
    let expected: BTreeMap<&str, Vec<(i64, i64, u8)>> = BTreeMap::from([
        ("a", vec![(0, 2, 0x80)]),
        ("b", vec![(0, 5, 0x00), (6, COMPACT_MAX_T, 0x80)]),
        ("g", vec![(0, COMPACT_MAX_T, 0xC0)]),
    ]);
    for (s, ref_id) in ["a", "b", "g"].iter().zip(refs) {
        let mut chunks = Vec::new();
        let mut tombs = Vec::new();
        db.head()
            .load_series_in_order_chunks_into(*ref_id, 0, COMPACT_MAX_T, &mut chunks, &mut tombs)
            .expect("load raw head chunks");
        let mut got: Vec<(i64, i64, u8)> = chunks
            .iter()
            .map(|c| {
                let bytes = c.chunk.as_ref().expect("chunk bytes").as_bytes();
                (c.min_time, c.max_time, bytes[2] & 0xC0)
            })
            .collect();
        got.sort_unstable();
        assert_eq!(&got, &expected[*s], "s={s} raw head chunks");
    }
}

fn assert_fixture_shape(chunks: &BTreeMap<String, Vec<RawChunk>>) {
    assert_eq!(chunks.len(), 3, "expected s=a, s=b, s=g: {chunks:?}");

    let a = &chunks["a"];
    assert_eq!(a.len(), 1, "s=a must stay one chunk: {a:?}");
    assert_eq!(reset_header(&a[0]), 0x00, "s=a re-encoded header");

    let b = &chunks["b"];
    assert_eq!(b.len(), 2, "s=b must have closed + open chunks: {b:?}");
    assert_eq!((b[0].min_time, b[0].max_time), (0, 5));
    assert_eq!((b[1].min_time, b[1].max_time), (6, COMPACT_MAX_T));
    assert_eq!(reset_header(&b[0]), 0x00, "s=b closed header");
    assert_eq!(reset_header(&b[1]), 0x00, "s=b re-encoded open header");

    let g = &chunks["g"];
    assert_eq!(g.len(), 1, "s=g must stay one chunk: {g:?}");
    assert_eq!(reset_header(&g[0]), 0xC0, "s=g gauge header");
}

#[test]
fn w43b_open_head_chunk_max_time_is_restored_to_last_sample() {
    let tmp = tempfile::tempdir().expect("tempdir");
    let dir = tmp.path().join("tsdb");
    fs::create_dir_all(&dir).expect("mkdir");
    let (db, _refs) = open_and_append(&dir);

    let uid = db
        .compact_head_range_inclusive(0, i64::MAX)
        .expect("compact_head_range_inclusive")
        .expect("block");
    db.close().expect("close");

    let block = Block::open(dir.join(uid.to_string())).expect("open block");
    let index = block.index();
    let mut saw = BTreeMap::new();
    for ref_id in index.postings("s", &["a", "b", "g"]).expect("postings") {
        let (labels, chunks) = index.series(ref_id).expect("series");
        saw.insert(labels.get("s").to_string(), chunks);
    }
    // None of these series has an i64::MAX sample, so open-head metadata must not leak
    // the MaxInt64 sentinel into the persisted index.
    assert_eq!(saw["a"][0].max_time, 2);
    assert_eq!(saw["b"][0].max_time, 5);
    assert_eq!(saw["b"][1].max_time, COMPACT_MAX_T);
    assert_eq!(saw["g"][0].max_time, COMPACT_MAX_T);
    assert!(saw.values().flatten().all(|c| c.max_time != i64::MAX));
}

#[test]
fn w43b_open_head_chunk_compaction_matches_go_byte_for_byte() {
    ensure_go_oracle_built().expect("go-oracle");
    let batches = fixture_batches();

    // Prove the fixture really creates the raw head headers whose open-chunk forms differ
    // from Go's post-compaction encoding; otherwise the byte comparison below would be vacuous.
    let tmp_raw = tempfile::tempdir().expect("tempdir raw head");
    let raw_dir = tmp_raw.path().join("tsdb");
    fs::create_dir_all(&raw_dir).expect("mkdir raw head");
    let (raw_db, raw_refs) = open_and_append(&raw_dir);
    assert_raw_head_chunks(&raw_db, &raw_refs);
    raw_db.close().expect("close raw head");

    let tmp_go = tempfile::tempdir().expect("tempdir go");
    let go_dir = tmp_go.path().join("tsdb");
    fs::create_dir_all(&go_dir).expect("mkdir go");
    let go_write: WriteStTsdbFixtureResponse = invoke_oracle(
        "write-st-tsdb-fixture",
        &GoFixtureRequest {
            dir: go_dir.display().to_string(),
            enable_st_storage: false,
            float_chunk_encoding: "xor".to_string(),
            enable_histogram_st_encoding: false,
            samples_per_chunk: 120,
            batches,
            compact_head_before_ms: Some(COMPACT_MAX_T),
        },
    )
    .expect("go write-st-tsdb-fixture");
    assert_eq!(go_write.status, "ok");
    assert_eq!(go_write.blocks.len(), 1, "Go blocks: {:?}", go_write.blocks);
    let go_ulids: Vec<Ulid> = go_write
        .blocks
        .iter()
        .map(|s| Ulid::from_string(s).expect("Go ULID"))
        .collect();
    let go_chunks = read_series_chunks(&go_dir, &go_ulids);
    assert_fixture_shape(&go_chunks);

    let tmp_range = tempfile::tempdir().expect("tempdir range");
    let range_dir = tmp_range.path().join("tsdb");
    fs::create_dir_all(&range_dir).expect("mkdir range");
    let range_ulids = compact_rust_range_inclusive(&range_dir);
    assert_eq!(range_ulids.len(), 1, "range block count");
    let rust_range = read_series_chunks(&range_dir, &range_ulids);
    assert_fixture_shape(&rust_range);
    assert_eq!(
        rust_range, go_chunks,
        "compact_head_range_inclusive chunks must match Go byte-for-byte"
    );

    let tmp_view = tempfile::tempdir().expect("tempdir view");
    let view_dir = tmp_view.path().join("tsdb");
    fs::create_dir_all(&view_dir).expect("mkdir view");
    let view_ulids = compact_rust_selected(&view_dir);
    assert_eq!(view_ulids.len(), 1, "selected-series block count");
    let rust_view = read_series_chunks(&view_dir, &view_ulids);
    assert_fixture_shape(&rust_view);
    assert_eq!(
        rust_view, go_chunks,
        "compact_head_view_locked (compact_selected_series) chunks must match Go byte-for-byte"
    );
}
