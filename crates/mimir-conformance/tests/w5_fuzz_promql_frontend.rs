//! Wave 5 stateful differential fuzz: classic PromQL vs StreamingPromQL (MQE)
//! vs the Go oracle (Prometheus engine + Mimir MQE), plus query-frontend
//! sharding / interval-splitting / results-cache differential fuzzing.
//!
//! Everything is deterministic: seeded SplitMix64 drives dataset and query
//! generation. Floats cross the Go boundary as raw IEEE-754 bits
//! (`prom-query-exact`) so NaN, -NaN, StaleNaN, +-Inf and -0 are compared
//! bit-for-bit (NaN payloads are canonicalised; StaleNaN must never leak).
//! Any mismatch is a Rust bug; the oracle is never weakened.

mod w4_tier1_support;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_streamingpromql::operators::selectors::StorageSeries;
use mimir_streamingpromql::types::{FPoint, HPoint};
use mimir_streamingpromql::{
    Engine as MimirEngine, EngineOptions as MimirEngineOptions, MemorySeries, MemoryStorage,
    QueryLimits, StorageSample, Value as MimirValue,
};
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, HistogramSpan, STALE_NAN_BITS};
use mimir_tsdb::labels::Labels;
use serde::Deserialize;
use serde_json::{json, Value as Json};
use w4_tier1_support::{invoke_oracle, oracle_bin_ready};

static TOTAL_PROMQL_CASES: AtomicUsize = AtomicUsize::new(0);

// ---------------------------------------------------------------------------
// Deterministic RNG
// ---------------------------------------------------------------------------

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed ^ 0x9E37_79B9_7F4A_7C15)
    }
    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next_u64() % n.max(1)
    }
    fn range(&mut self, lo: i64, hi: i64) -> i64 {
        lo + self.below((hi - lo + 1) as u64) as i64
    }
    fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len() as u64) as usize]
    }
}

// ---------------------------------------------------------------------------
// Dataset
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, Default)]
struct GenHist {
    t: i64,
    schema: i32,
    zero_threshold: f64,
    zero_count: u64,
    pos_spans: Vec<(i32, u32)>,
    pos: Vec<u64>,
    neg_spans: Vec<(i32, u32)>,
    neg: Vec<u64>,
    sum: f64,
    hint: u32,
    float: bool,
    custom: Vec<f64>,
    /// Stored as it is, instead of what the fields above describe.
    exact: Option<FloatHistogram>,
}

impl GenHist {
    fn exact(t: i64, h: FloatHistogram) -> Self {
        Self {
            t,
            float: true,
            exact: Some(h),
            ..Default::default()
        }
    }

    fn count(&self) -> u64 {
        self.zero_count + self.pos.iter().sum::<u64>() + self.neg.iter().sum::<u64>()
    }

    fn to_float_histogram(&self) -> FloatHistogram {
        if let Some(h) = &self.exact {
            return h.clone();
        }
        let spans = |s: &[(i32, u32)]| {
            s.iter()
                .map(|&(offset, length)| HistogramSpan { offset, length })
                .collect::<Vec<_>>()
        };
        FloatHistogram {
            counter_reset_hint: CounterResetHint::from_u8(self.hint as u8),
            schema: self.schema,
            zero_threshold: self.zero_threshold,
            zero_count: self.zero_count as f64,
            count: self.count() as f64,
            sum: self.sum,
            positive_spans: spans(&self.pos_spans),
            negative_spans: spans(&self.neg_spans),
            positive_buckets: self.pos.iter().map(|&c| c as f64).collect(),
            negative_buckets: self.neg.iter().map(|&c| c as f64).collect(),
            custom_values: self.custom.clone(),
        }
    }

    fn to_oracle_json(&self) -> Json {
        if self.float {
            let h = self.to_float_histogram();
            let spans = |s: &[HistogramSpan]| {
                s.iter()
                    .map(|s| json!({"offset": s.offset, "length": s.length}))
                    .collect::<Vec<_>>()
            };
            return json!({
                "timestamp_ms": self.t, "schema": h.schema,
                "zero_threshold": h.zero_threshold,
                "zero_count_float": h.zero_count,
                "count_float": h.count,
                "sum": h.sum, "reset_hint": h.counter_reset_hint as u32, "is_float": true,
                "positive_spans": spans(&h.positive_spans),
                "positive_counts": h.positive_buckets,
                "negative_spans": spans(&h.negative_spans),
                "negative_counts": h.negative_buckets,
                "custom_values": h.custom_values,
            });
        }
        let spans = |s: &[(i32, u32)]| {
            s.iter()
                .map(|&(offset, length)| json!({"offset": offset, "length": length}))
                .collect::<Vec<_>>()
        };
        let deltas = |c: &[u64]| {
            let mut prev = 0i64;
            c.iter()
                .map(|&v| {
                    let d = v as i64 - prev;
                    prev = v as i64;
                    d
                })
                .collect::<Vec<_>>()
        };
        json!({
            "timestamp_ms": self.t, "schema": self.schema,
            "zero_threshold": self.zero_threshold,
            "zero_count": self.zero_count, "count": self.count(),
            "sum": self.sum, "reset_hint": self.hint, "is_float": false,
            "positive_spans": spans(&self.pos_spans),
            "positive_deltas": deltas(&self.pos),
            "negative_spans": spans(&self.neg_spans),
            "negative_deltas": deltas(&self.neg),
            "custom_values": self.custom,
        })
    }
}

#[derive(Clone, Debug, Default)]
struct GenSeries {
    labels: Vec<(String, String)>,
    floats: Vec<(i64, u64)>,
    hists: Vec<GenHist>,
}

impl GenSeries {
    fn new(pairs: &[(&str, &str)]) -> Self {
        Self {
            labels: pairs
                .iter()
                .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
                .collect(),
            ..Default::default()
        }
    }
    fn oracle_json(&self) -> Json {
        json!({
            "labels": self.labels.iter().map(|(n, v)| json!({"name": n, "value": v})).collect::<Vec<_>>(),
            "floats": self.floats.iter().map(|&(t, bits)| json!({"t": t, "bits": bits})).collect::<Vec<_>>(),
            "histograms": self.hists.iter().map(GenHist::to_oracle_json).collect::<Vec<_>>(),
        })
    }
    fn rust_labels(&self) -> Labels {
        Labels::from_pairs(self.labels.iter().map(|(k, v)| (k.as_str(), v.as_str())))
    }
}

const JOBS: [&str; 3] = ["a", "b", "c"];
const INSTS: [&str; 4] = ["i1", "i2", "i3", "i4"];
const HORIZON_MS: i64 = 600_000;

fn specials() -> Vec<u64> {
    vec![
        f64::NAN.to_bits(),
        0xFFF8_0000_0000_0001, // -NaN with payload
        0x7FF8_0000_0000_0001,
        f64::INFINITY.to_bits(),
        f64::NEG_INFINITY.to_bits(),
        (-0.0f64).to_bits(),
        0.0f64.to_bits(),
        STALE_NAN_BITS,
        1.0f64.to_bits(),
        (-1.0f64).to_bits(),
        1e308f64.to_bits(),
        (-1e308f64).to_bits(),
        5e-324f64.to_bits(),
        2.5f64.to_bits(),
    ]
}

fn timeline(rng: &mut Rng, interval: i64, gap_pct: u64) -> Vec<i64> {
    let mut ts = Vec::new();
    let mut t = 0;
    while t <= HORIZON_MS {
        if !rng.chance(gap_pct) {
            ts.push(t);
        }
        t += interval;
    }
    ts
}

fn gen_hist_series(rng: &mut Rng, kind: u64, interval: i64, gap_pct: u64) -> Vec<GenHist> {
    let span_options: [Vec<(i32, u32)>; 4] = [
        vec![(0, 3)],
        vec![(0, 2), (2, 2)],
        vec![(-1, 4)],
        vec![(1, 1), (0, 3)],
    ];
    let mut schema = *rng.pick(&[0, 0, 1, -1, 2]);
    let pos_spans = rng.pick(&span_options).clone();
    let nbuckets: u32 = pos_spans.iter().map(|s| s.1).sum();
    let neg_spans: Vec<(i32, u32)> = if rng.chance(40) { vec![(0, 2)] } else { vec![] };
    let nneg: u32 = neg_spans.iter().map(|s| s.1).sum();
    let float = kind.is_multiple_of(2);
    let gauge = kind % 5 == 4;
    let custom = kind % 7 == 6;
    let mut pos: Vec<u64> = (0..nbuckets).map(|_| rng.below(4)).collect();
    let mut neg: Vec<u64> = (0..nneg).map(|_| rng.below(3)).collect();
    let mut zero = rng.below(3);
    let mut out = Vec::new();
    let mut flipped = false;
    let ts = timeline(rng, interval, gap_pct);
    for (i, t) in ts.iter().enumerate() {
        let mut hint = 0;
        if gauge {
            hint = 3;
            pos = (0..nbuckets).map(|_| rng.below(9)).collect();
            neg = (0..nneg).map(|_| rng.below(5)).collect();
            zero = rng.below(5);
        } else if rng.chance(8) {
            pos = (0..nbuckets).map(|_| rng.below(3)).collect();
            neg = (0..nneg).map(|_| rng.below(2)).collect();
            zero = rng.below(2);
            hint = 1;
        } else {
            for c in pos.iter_mut().chain(neg.iter_mut()) {
                *c += rng.below(4);
            }
            zero += rng.below(2);
            if rng.chance(30) {
                hint = 2;
            }
        }
        if kind % 3 == 1 && !flipped && i > ts.len() / 2 {
            schema = if schema == 0 { 1 } else { 0 };
            flipped = true;
        }
        let (zt, sch, nb, cv) = if custom {
            (0.0, -53, vec![], vec![1.0, 5.0, 10.0])
        } else {
            (
                if schema >= 0 { 0.001 } else { 0.0 },
                schema,
                neg.clone(),
                vec![],
            )
        };
        let (pos_s, neg_s, zc) = if custom {
            (vec![(0, 4)], vec![], 0)
        } else {
            (pos_spans.clone(), neg_spans.clone(), zero)
        };
        let pos_v: Vec<u64> = if custom {
            (0..4).map(|k| pos.get(k).copied().unwrap_or(0)).collect()
        } else {
            pos.clone()
        };
        let total = zc + pos_v.iter().sum::<u64>() + nb.iter().sum::<u64>();
        out.push(GenHist {
            t: *t,
            schema: sch,
            zero_threshold: zt,
            zero_count: zc,
            pos_spans: pos_s,
            pos: pos_v,
            neg_spans: neg_s,
            neg: nb,
            sum: total as f64 * 1.25 - 3.0,
            hint,
            float,
            custom: cv,
            exact: None,
        });
    }
    out
}

fn gen_dataset(rng: &mut Rng) -> Vec<GenSeries> {
    let mut out = Vec::new();
    let interval = *rng.pick(&[15_000i64, 30_000]);
    for job in JOBS {
        for inst in INSTS {
            if rng.chance(25) {
                continue;
            }
            let gap = *rng.pick(&[0u64, 0, 10, 40]);
            let mut s = GenSeries::new(&[("__name__", "g"), ("job", job), ("inst", inst)]);
            let mut v = rng.range(-5, 20) as f64;
            for t in timeline(rng, interval, gap) {
                v += rng.range(-3, 4) as f64 * if rng.chance(20) { 0.25 } else { 1.0 };
                s.floats.push((t, v.to_bits()));
            }
            out.push(s);
            let mut c = GenSeries::new(&[("__name__", "c"), ("job", job), ("inst", inst)]);
            let mut v = rng.range(0, 50) as f64;
            for t in timeline(rng, interval, gap) {
                if rng.chance(6) {
                    v = rng.range(0, 5) as f64;
                } else {
                    v += rng.range(0, 12) as f64;
                }
                c.floats.push((t, v.to_bits()));
            }
            out.push(c);
        }
    }
    let sp = specials();
    for k in 0..6 {
        let mut s = GenSeries::new(&[
            ("__name__", "e"),
            ("kind", &k.to_string()),
            ("job", *rng.pick(&JOBS)),
        ]);
        for t in timeline(rng, interval, 20) {
            s.floats.push((t, *rng.pick(&sp)));
        }
        out.push(s);
    }
    for job in JOBS {
        let mut s = GenSeries::new(&[("__name__", "sparse"), ("job", job)]);
        for _ in 0..3 {
            let t = rng.range(0, HORIZON_MS / 1000) * 1000;
            if !s.floats.iter().any(|(x, _)| *x == t) {
                s.floats.push((t, (rng.range(1, 9) as f64).to_bits()));
            }
        }
        s.floats.sort();
        out.push(s);
    }
    out.push(GenSeries::new(&[("__name__", "empty"), ("job", "z")]));
    let mut u = GenSeries::new(&[("__name__", "utf8_指标"), ("标签", "值"), ("job", "ü")]);
    for t in timeline(rng, interval, 10) {
        u.floats.push((t, (rng.range(-3, 30) as f64).to_bits()));
    }
    out.push(u);
    for job in ["a", "b"] {
        let bounds = ["0.1", "0.5", "1", "5", "+Inf"];
        let ts = timeline(rng, interval, 0);
        let mut cum = [0u64; 5];
        let mut sum = 0.0;
        let mut rows: Vec<(i64, [u64; 5], f64)> = Vec::new();
        for t in &ts {
            let mut acc = 0;
            for slot in cum.iter_mut() {
                acc += rng.below(4);
                *slot += acc;
            }
            for k in 1..5 {
                if cum[k] < cum[k - 1] {
                    cum[k] = cum[k - 1];
                }
            }
            sum += rng.below(5) as f64 * 0.75;
            rows.push((*t, cum, sum));
        }
        for (k, b) in bounds.iter().enumerate() {
            let mut s = GenSeries::new(&[("__name__", "hb_bucket"), ("job", job), ("le", b)]);
            for (t, cum, _) in &rows {
                s.floats.push((*t, (cum[k] as f64).to_bits()));
            }
            out.push(s);
        }
        let mut cnt = GenSeries::new(&[("__name__", "hb_count"), ("job", job)]);
        let mut sm = GenSeries::new(&[("__name__", "hb_sum"), ("job", job)]);
        for (t, cum, sum) in &rows {
            cnt.floats.push((*t, (cum[4] as f64).to_bits()));
            sm.floats.push((*t, sum.to_bits()));
        }
        out.push(cnt);
        out.push(sm);
    }
    for (i, job) in JOBS.iter().enumerate() {
        let mut h = GenSeries::new(&[("__name__", "h"), ("job", job)]);
        h.hists = gen_hist_series(rng, i as u64 * 2, interval, 10);
        out.push(h);
        let mut hi = GenSeries::new(&[("__name__", "hi"), ("job", job)]);
        hi.hists = gen_hist_series(rng, i as u64 * 2 + 1, interval, 10);
        out.push(hi);
    }
    let mut hg = GenSeries::new(&[("__name__", "hg"), ("job", "g")]);
    hg.hists = gen_hist_series(rng, 4, interval, 0);
    out.push(hg);
    for job in ["a", "b"] {
        let mut nh = GenSeries::new(&[("__name__", "nhcb"), ("job", job)]);
        nh.hists = gen_hist_series(rng, 6 + if job == "a" { 0 } else { 7 }, interval, 10);
        out.push(nh);
    }
    let mut mixed = GenSeries::new(&[("__name__", "mixed"), ("job", "a")]);
    let ts = timeline(rng, interval, 0);
    let hs = gen_hist_series(rng, 2, interval, 0);
    for (i, t) in ts.iter().enumerate() {
        if i < ts.len() / 2 {
            mixed.floats.push((*t, (i as f64).to_bits()));
        } else if let Some(h) = hs.get(i) {
            mixed.hists.push(h.clone());
        }
    }
    out.push(mixed);
    out
}

// ---------------------------------------------------------------------------
// Exact result model (shared by the Go oracle JSON and both Rust engines)
// ---------------------------------------------------------------------------

const CANON_NAN: u64 = 0x7FF8_0000_0000_0001;

fn canon(bits: u64) -> u64 {
    let v = f64::from_bits(bits);
    if v.is_nan() && bits != STALE_NAN_BITS {
        CANON_NAN
    } else {
        bits
    }
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
struct XSpan {
    offset: i32,
    length: u32,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
struct XHist {
    t: i64,
    schema: i32,
    zero_threshold: u64,
    zero_count: u64,
    count: u64,
    sum: u64,
    reset_hint: u32,
    #[serde(default)]
    pos_spans: Vec<XSpan>,
    #[serde(default)]
    pos_buckets: Vec<u64>,
    #[serde(default)]
    neg_spans: Vec<XSpan>,
    #[serde(default)]
    neg_buckets: Vec<u64>,
    #[serde(default)]
    custom: Vec<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
struct XPoint {
    t: i64,
    bits: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
struct XSample {
    #[serde(default)]
    metric: BTreeMap<String, String>,
    #[serde(default)]
    t: i64,
    #[serde(default)]
    bits: u64,
    #[serde(default)]
    h: Option<XHist>,
    #[serde(default)]
    drop_name: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
struct XSeries {
    #[serde(default)]
    metric: BTreeMap<String, String>,
    #[serde(default)]
    floats: Vec<XPoint>,
    #[serde(default)]
    hists: Vec<XHist>,
    #[serde(default)]
    drop_name: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
struct XResult {
    #[serde(rename = "type", default)]
    kind: String,
    #[serde(default)]
    error: String,
    #[serde(default)]
    warnings: Vec<String>,
    #[serde(default)]
    infos: Vec<String>,
    #[serde(default)]
    vector: Vec<XSample>,
    #[serde(default)]
    matrix: Vec<XSeries>,
    #[serde(default)]
    scalar: Option<XSample>,
    #[serde(default)]
    str_value: String,
}

#[derive(Deserialize)]
struct XResponse {
    results: Vec<XResult>,
}

impl XHist {
    /// None if a value is not finite: JSON cannot carry it to Go.
    fn to_finite_float_histogram(&self) -> Option<FloatHistogram> {
        let value = |bits: u64| Some(f64::from_bits(bits)).filter(|v| v.is_finite());
        let values = |bits: &[u64]| bits.iter().map(|&b| value(b)).collect::<Option<Vec<_>>>();
        let spans = |s: &[XSpan]| {
            s.iter()
                .map(|s| HistogramSpan {
                    offset: s.offset,
                    length: s.length,
                })
                .collect::<Vec<_>>()
        };
        Some(FloatHistogram {
            counter_reset_hint: CounterResetHint::from_u8(self.reset_hint as u8),
            schema: self.schema,
            zero_threshold: value(self.zero_threshold)?,
            zero_count: value(self.zero_count)?,
            count: value(self.count)?,
            sum: value(self.sum)?,
            positive_spans: spans(&self.pos_spans),
            negative_spans: spans(&self.neg_spans),
            positive_buckets: values(&self.pos_buckets)?,
            negative_buckets: values(&self.neg_buckets)?,
            custom_values: values(&self.custom)?,
        })
    }

    fn canonicalise(&mut self) {
        self.zero_threshold = canon(self.zero_threshold);
        self.zero_count = canon(self.zero_count);
        self.count = canon(self.count);
        self.sum = canon(self.sum);
        for b in self
            .pos_buckets
            .iter_mut()
            .chain(self.neg_buckets.iter_mut())
            .chain(self.custom.iter_mut())
        {
            *b = canon(*b);
        }
    }
}

/// Which part of the order of a result is compared.
#[derive(Clone, Debug, PartialEq)]
enum Order {
    All,
    /// An instant `topk` or `bottomk` returns its groups in map order and the series of a group in
    /// heap order: streamingpromql/operators/aggregations/topkbottomk/instant_query.go,
    /// SeriesMetadata.
    WithinGroups {
        grouping: Vec<String>,
        without: bool,
    },
    /// Series are sorted by their labels. Only info() returns several series with the same labels in
    /// map order, one per group of info series: streamingpromql/operators/functions/info.go,
    /// combineLabels.
    None {
        info: bool,
    },
}

fn canonicalise(mut r: XResult, order: &Order) -> XResult {
    if r.error.starts_with("unexpected inner operator type for ") {
        r.error = without_pointers(&r.error);
    }
    r.warnings.sort();
    r.infos.sort();
    for s in &mut r.vector {
        s.bits = canon(s.bits);
        if let Some(h) = &mut s.h {
            h.canonicalise();
        }
    }
    if let Some(s) = &mut r.scalar {
        s.bits = canon(s.bits);
    }
    for s in &mut r.matrix {
        for p in &mut s.floats {
            p.bits = canon(p.bits);
        }
        for h in &mut s.hists {
            h.canonicalise();
        }
        s.floats.sort_by_key(|p| p.t);
        s.hists.sort_by_key(|h| h.t);
    }
    match order {
        Order::All => {}
        Order::WithinGroups { grouping, without } => r.vector.sort_by_cached_key(|s| {
            let mut group = s.metric.clone();
            group.retain(|name, _| {
                grouping.contains(name) != *without && !(*without && name == "__name__")
            });
            group
        }),
        Order::None { info } => {
            r.vector
                .sort_by(|a, b| a.metric.cmp(&b.metric).then(a.t.cmp(&b.t)));
            r.matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
            if *info {
                r.vector
                    .sort_by_cached_key(|s| (s.metric.clone(), format!("{s:?}")));
                r.matrix
                    .sort_by_cached_key(|s| (s.metric.clone(), format!("{s:?}")));
            }
        }
    }
    r
}

/// Go formats the plan node of this error with `%+v` (planning/core/drop_name.go,
/// MaterializeDropName), which prints the address of the inner node.
fn without_pointers(text: &str) -> String {
    let mut parts = text.split("0x");
    let mut out = parts.next().unwrap_or_default().to_string();
    for part in parts {
        out.push_str("0xPTR");
        out.push_str(part.trim_start_matches(|c: char| c.is_ascii_hexdigit()));
    }
    out
}

fn labels_to_map(labels: &Labels) -> BTreeMap<String, String> {
    labels
        .iter()
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .collect()
}

fn xhist(t: i64, h: &FloatHistogram) -> XHist {
    let spans = |s: &[HistogramSpan]| {
        s.iter()
            .map(|s| XSpan {
                offset: s.offset,
                length: s.length,
            })
            .collect::<Vec<_>>()
    };
    let bits = |b: &[f64]| b.iter().map(|v| v.to_bits()).collect::<Vec<_>>();
    XHist {
        t,
        schema: h.schema,
        zero_threshold: h.zero_threshold.to_bits(),
        zero_count: h.zero_count.to_bits(),
        count: h.count.to_bits(),
        sum: h.sum.to_bits(),
        reset_hint: h.counter_reset_hint as u32,
        pos_spans: spans(&h.positive_spans),
        pos_buckets: bits(&h.positive_buckets),
        neg_spans: spans(&h.negative_spans),
        neg_buckets: bits(&h.negative_buckets),
        custom: bits(&h.custom_values),
    }
}

fn fmt_bits(bits: u64) -> String {
    let v = f64::from_bits(bits);
    if bits == STALE_NAN_BITS {
        "StaleNaN".into()
    } else {
        format!("{v:e}")
    }
}

fn fmt_hist(h: &XHist) -> String {
    format!(
        "H{{t={} schema={} zt={} zc={} count={} sum={} hint={} pos={:?}{:?} neg={:?}{:?} custom={:?}}}",
        h.t,
        h.schema,
        fmt_bits(h.zero_threshold),
        fmt_bits(h.zero_count),
        fmt_bits(h.count),
        fmt_bits(h.sum),
        h.reset_hint,
        h.pos_spans.iter().map(|s| (s.offset, s.length)).collect::<Vec<_>>(),
        h.pos_buckets.iter().map(|b| fmt_bits(*b)).collect::<Vec<_>>(),
        h.neg_spans.iter().map(|s| (s.offset, s.length)).collect::<Vec<_>>(),
        h.neg_buckets.iter().map(|b| fmt_bits(*b)).collect::<Vec<_>>(),
        h.custom.iter().map(|b| fmt_bits(*b)).collect::<Vec<_>>(),
    )
}

fn fmt_sample(s: &XSample) -> String {
    match &s.h {
        Some(h) => format!(
            "{:?}@{} {} drop={}",
            s.metric,
            s.t,
            fmt_hist(h),
            s.drop_name
        ),
        None => format!(
            "{:?}@{} {} drop={}",
            s.metric,
            s.t,
            fmt_bits(s.bits),
            s.drop_name
        ),
    }
}

fn fmt_series(s: &XSeries) -> String {
    let f: Vec<String> = s
        .floats
        .iter()
        .map(|p| format!("{}:{}", p.t, fmt_bits(p.bits)))
        .collect();
    let h: Vec<String> = s.hists.iter().map(fmt_hist).collect();
    format!(
        "{:?} floats=[{}] hists=[{}] drop={}",
        s.metric,
        f.join(" "),
        h.join(" "),
        s.drop_name
    )
}

fn describe_diff(a: &XResult, b: &XResult) -> String {
    let mut out = Vec::new();
    if a.kind != b.kind || a.error != b.error {
        out.push(format!(
            "kind/error: {:?}/{:?} != {:?}/{:?}",
            a.kind, a.error, b.kind, b.error
        ));
    }
    if a.warnings != b.warnings {
        out.push(format!("warnings: {:?} != {:?}", a.warnings, b.warnings));
    }
    if a.infos != b.infos {
        out.push(format!("infos: {:?} != {:?}", a.infos, b.infos));
    }
    if a.str_value != b.str_value {
        out.push(format!("string: {:?} != {:?}", a.str_value, b.str_value));
    }
    if a.scalar != b.scalar {
        out.push(format!(
            "scalar: {:?} != {:?}",
            a.scalar.as_ref().map(fmt_sample),
            b.scalar.as_ref().map(fmt_sample)
        ));
    }
    if a.vector != b.vector && std::env::var("W5_PROBE_FULL").is_ok() {
        out.push(format!(
            "  rust-all {:?}",
            a.vector
                .iter()
                .map(|s| format!("{:?}={}", s.metric, fmt_bits(s.bits)))
                .collect::<Vec<_>>()
        ));
        out.push(format!(
            "  go-all   {:?}",
            b.vector
                .iter()
                .map(|s| format!("{:?}={}", s.metric, fmt_bits(s.bits)))
                .collect::<Vec<_>>()
        ));
    }
    if a.vector != b.vector {
        out.push(format!(
            "vector len {} vs {}",
            a.vector.len(),
            b.vector.len()
        ));
        for (x, y) in a.vector.iter().zip(&b.vector) {
            if x != y {
                out.push(format!(
                    "  rust {}
  go   {}",
                    fmt_sample(x),
                    fmt_sample(y)
                ));
                break;
            }
        }
    }
    if a.matrix != b.matrix {
        out.push(format!(
            "matrix len {} vs {}",
            a.matrix.len(),
            b.matrix.len()
        ));
        for (x, y) in a.matrix.iter().zip(&b.matrix) {
            if x != y {
                out.push(format!(
                    "  rust {}
  go   {}",
                    fmt_series(x),
                    fmt_series(y)
                ));
                break;
            }
        }
    }
    out.join("\n")
}

// ---------------------------------------------------------------------------
// Rust engines
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Q {
    expr: String,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
    instant: bool,
    delayed: bool,
}

impl Q {
    fn oracle_json(&self) -> Json {
        json!({
            "expr": self.expr, "start_ms": self.start_ms, "end_ms": self.end_ms,
            "step_ms": self.step_ms, "instant": self.instant,
            "delayed_name_removal": self.delayed,
        })
    }
    /// Go's result order is only deterministic for the sort family and k-aggregations, whose
    /// instant-query output follows heap / sort order; everything else comes out of map iteration.
    fn order(&self) -> Order {
        let parsed = parse(&self.expr).ok();
        let top = parsed.as_ref().map(without_parens);
        if self.keeps_order() {
            return Order::All;
        }
        match top {
            Some(mimir_promql::Expr::Aggregate(a)) if self.instant && is_topk(a.op) => {
                Order::WithinGroups {
                    grouping: a.grouping.clone(),
                    without: a.without,
                }
            }
            top => Order::None {
                info: top.is_some_and(calls_info),
            },
        }
    }
    fn keeps_order(&self) -> bool {
        let e = self.expr.trim_start();
        let single_group = !e.contains(" by") && !e.contains("without");
        self.instant
            && (e.starts_with("sort")
                || (single_group
                    && ["topk", "bottomk", "limitk", "limit_ratio"]
                        .iter()
                        .any(|p| e.starts_with(p))))
    }
}

/// Parses `expr` with the options that both Go and Rust engines run with here.
fn parse(expr: &str) -> Result<mimir_promql::Expr, String> {
    use mimir_promql::parse::{new_parser, Options, Parser};
    let parser = new_parser(Options {
        enable_unquoted_utf8_names: true,
        ..mimir_promql::promqlext::new_promql_parser_options()
    });
    match parser.parse_expr(expr) {
        (Some(parsed), Ok(())) => Ok(parsed),
        (_, error) => Err(format!("cannot parse {expr:?}: {error:?}")),
    }
}

fn without_parens(mut expr: &mimir_promql::Expr) -> &mimir_promql::Expr {
    while let mimir_promql::Expr::Paren(p) = expr {
        expr = &p.expr;
    }
    expr
}

fn is_topk(op: mimir_promql::ItemType) -> bool {
    matches!(
        op,
        mimir_promql::ItemType::TopK | mimir_promql::ItemType::BottomK
    )
}

fn calls_info(expr: &mimir_promql::Expr) -> bool {
    matches!(expr, mimir_promql::Expr::Call(c) if c.func.name == "info")
        || expr.children().iter().any(calls_info)
}

fn build_mimir_storage(series: &[GenSeries]) -> Arc<MemoryStorage> {
    let mut out = Vec::new();
    for s in series {
        let mut samples = Vec::new();
        for &(t, bits) in &s.floats {
            samples.push(StorageSample::Float(FPoint::new(t, f64::from_bits(bits))));
        }
        for h in &s.hists {
            samples.push(StorageSample::Histogram(HPoint::new(
                h.t,
                Some(Arc::new(h.to_float_histogram())),
            )));
        }
        samples.sort_by_key(|sample| match sample {
            StorageSample::Float(p) => p.t,
            StorageSample::Histogram(p) => p.t,
        });
        out.push(Arc::new(MemorySeries {
            labels: s.rust_labels(),
            samples,
        }) as Arc<dyn StorageSeries>);
    }
    Arc::new(MemoryStorage::new(out))
}

/// The two optimization pass sets MQE runs with: the ones Go's flags enable by default, and all of
/// them (Go `NewTestEngineOpts`). The oracle engine of the same name uses the same set.
const MQE_ENGINES: [&str; 2] = ["mimir-flag-defaults", "mimir"];

fn rust_mimir_result(engine: &str, q: &Q, series: &[GenSeries]) -> XResult {
    let storage = build_mimir_storage(series);
    let all_passes = engine == "mimir";
    let options = MimirEngineOptions {
        lookback_delta_ms: 5 * 60 * 1000,
        enable_delayed_name_removal: q.delayed,
        enable_narrow_binary_selectors: all_passes,
        enable_propagate_matchers: all_passes,
        ..MimirEngineOptions::default()
    };
    let limits = QueryLimits {
        enable_delayed_name_removal: q.delayed,
        ..QueryLimits::default()
    };
    let engine = MimirEngine::new(options, limits).expect("mimir engine");
    let query = if q.instant {
        engine.new_instant_query(storage, &q.expr, q.start_ms)
    } else {
        engine.new_range_query(storage, &q.expr, q.start_ms, q.end_ms, q.step_ms)
    };
    let mut out = XResult::default();
    let mut query = match query {
        Ok(query) => query,
        Err(error) => {
            out.kind = "error".into();
            out.error = error;
            return out;
        }
    };
    let result = query.exec();
    query.close();
    if let Some(error) = result.error {
        out.kind = "error".into();
        out.error = error;
        return out;
    }
    out.warnings = result.warnings;
    out.infos = result.infos;
    match result.value {
        MimirValue::Vector(samples) => {
            out.kind = "vector".into();
            out.vector = samples
                .into_iter()
                .map(|s| XSample {
                    metric: labels_to_map(&s.metric),
                    t: s.t,
                    bits: s.f.to_bits(),
                    h: s.h.as_deref().map(|h| xhist(s.t, h)),
                    drop_name: false,
                })
                .collect();
        }
        MimirValue::Matrix(series) => {
            out.kind = "matrix".into();
            out.matrix = series
                .into_iter()
                .map(|s| XSeries {
                    metric: labels_to_map(&s.metric),
                    floats: s
                        .floats
                        .into_iter()
                        .map(|p| XPoint {
                            t: p.t,
                            bits: p.f.to_bits(),
                        })
                        .collect(),
                    hists: s
                        .histograms
                        .into_iter()
                        .map(|p| xhist(p.t, p.h.as_deref().unwrap_or(&FloatHistogram::default())))
                        .collect(),
                    drop_name: false,
                })
                .collect();
        }
        MimirValue::Scalar(s) => {
            out.kind = "scalar".into();
            out.scalar = Some(XSample {
                t: s.t,
                bits: s.v.to_bits(),
                ..Default::default()
            });
        }
        MimirValue::String(s) => {
            out.kind = "string".into();
            out.str_value = s.v;
        }
    }
    out
}

fn rust_prom_result(q: &Q, series: &[GenSeries]) -> XResult {
    use mimir_promql::engine::{Engine, EngineOpts, StaticSeries, StorageSample, StorageSeries};

    let mut storage_series = Vec::new();
    for s in series {
        let mut samples = Vec::new();
        for &(t, bits) in &s.floats {
            samples.push(StorageSample {
                t,
                st: 0,
                f: f64::from_bits(bits),
                h: None,
                fh: None,
            });
        }
        for h in &s.hists {
            samples.push(StorageSample {
                t: h.t,
                st: 0,
                f: 0.0,
                h: None,
                fh: Some(h.to_float_histogram()),
            });
        }
        samples.sort_by_key(|s| s.t);
        storage_series.push(Box::new(StorageSeries::new(s.rust_labels(), samples))
            as Box<dyn mimir_promql::engine::StorageSeriesTrait>);
    }
    let queryable = Arc::new(StaticSeries::new(storage_series));
    let engine = Engine::new(EngineOpts {
        max_samples: 10_000_000,
        timeout: Duration::from_secs(100),
        lookback_delta: Duration::from_secs(300),
        enable_at_modifier: true,
        enable_negative_offset: true,
        enable_delayed_name_removal: q.delayed,
        enable_experimental_functions: true,
        enable_binop_fill_modifiers: true,
        enable_unquoted_utf8_names: true,
        no_step_subquery_interval_fn: Arc::new(|_| 60_000),
        ..EngineOpts::default()
    });
    let result = if q.instant {
        engine.new_instant_query(queryable, None, &q.expr, q.start_ms)
    } else {
        engine.new_range_query(queryable, None, &q.expr, q.start_ms, q.end_ms, q.step_ms)
    };
    let mut out = XResult::default();
    let query = match result {
        Ok(q) => q,
        Err(error) => {
            out.kind = "error".into();
            out.error = error.to_string();
            return out;
        }
    };
    let result = query.exec();
    query.close();
    let mut warnings = result.warnings;
    let (warn, info) = warnings.as_strings(&q.expr, 0, 0);
    out.warnings = warn;
    out.infos = info;
    if let Some(error) = result.error {
        out.kind = "error".into();
        out.error = error.to_string();
        return out;
    }
    match result.value {
        Some(mimir_promql::engine::Value::Vector(samples)) => {
            out.kind = "vector".into();
            out.vector = samples
                .into_iter()
                .map(|s| XSample {
                    metric: labels_to_map(&s.metric),
                    t: s.t,
                    bits: s.f.to_bits(),
                    h: s.h.as_ref().map(|h| xhist(s.t, h)),
                    drop_name: s.drop_name,
                })
                .collect();
        }
        Some(mimir_promql::engine::Value::Matrix(series)) => {
            out.kind = "matrix".into();
            out.matrix = series
                .into_iter()
                .map(|s| XSeries {
                    metric: labels_to_map(&s.metric),
                    floats: s
                        .floats
                        .into_iter()
                        .map(|p| XPoint {
                            t: p.t,
                            bits: p.f.to_bits(),
                        })
                        .collect(),
                    hists: s.histograms.into_iter().map(|p| xhist(p.t, &p.h)).collect(),
                    drop_name: s.drop_name,
                })
                .collect();
        }
        Some(mimir_promql::engine::Value::Scalar(s)) => {
            out.kind = "scalar".into();
            out.scalar = Some(XSample {
                t: s.t,
                bits: s.v.to_bits(),
                ..Default::default()
            });
        }
        Some(mimir_promql::engine::Value::String(s)) => {
            out.kind = "string".into();
            out.str_value = s.v;
        }
        None => {}
    }
    out
}

/// Evaluates `queries` on the Go oracle. An oracle that cannot be invoked, or whose reply cannot
/// be decoded or does not cover every query, fails the test: a missing Go result must never turn
/// into a skipped comparison.
fn go_results(engine: &str, series: &[GenSeries], queries: &[Q]) -> Vec<XResult> {
    let request = |chunk: &[Q]| {
        json!({
            "engine": engine,
            "series": series.iter().map(GenSeries::oracle_json).collect::<Vec<_>>(),
            "queries": chunk.iter().map(Q::oracle_json).collect::<Vec<_>>(),
        })
    };
    let mut out = Vec::with_capacity(queries.len());
    for chunk in queries.chunks(40) {
        let resp: XResponse = match invoke_oracle("prom-query-exact", &request(chunk)) {
            Ok(resp) => resp,
            Err(batch_err) => {
                // Find the query that breaks the oracle before failing.
                for q in chunk {
                    if let Err(e) = invoke_oracle::<_, XResponse>(
                        "prom-query-exact",
                        &request(std::slice::from_ref(q)),
                    ) {
                        panic!("go oracle ({engine}) failed on {:?}: {e:#}", q.expr);
                    }
                }
                panic!(
                    "go oracle ({engine}) failed on a batch of {} queries: {batch_err:#}",
                    chunk.len()
                );
            }
        };
        assert_eq!(
            chunk.len(),
            resp.results.len(),
            "go oracle ({engine}) answered {} of {} queries",
            resp.results.len(),
            chunk.len()
        );
        out.extend(resp.results);
    }
    out
}

#[derive(Default)]
struct Tally {
    /// Queries whose Go and Rust results were compared.
    cases: usize,
    go_engines_agree: usize,
    go_both_error: usize,
    /// Compared queries on which Go's own result changes between runs (Go assembles range
    /// function results from a map, so aggregations over order-sensitive values are unstable).
    go_nondeterministic: usize,
    /// Those of them on which no Go run gave the Rust result, but `explained_by_map_order` did.
    go_order_proven: usize,
    /// Those that crash Go, see `crashes_go_on_empty_label_name`.
    go_crashes: usize,
    failures: Vec<String>,
}

/// Go walks a map of two entries in the less likely order one time in eight.
const GO_STABILITY_RUNS: usize = 100;

/// `oracle_bin_ready` only checks that the binary was built; this checks that its
/// `prom-query-exact` command answers, so an incompatible oracle cannot go unnoticed.
fn oracle_answers_prom_query_exact() {
    let probe = Q {
        expr: "vector(1)".into(),
        start_ms: 0,
        end_ms: 0,
        step_ms: 60_000,
        instant: true,
        delayed: false,
    };
    for engine in ["prometheus"].into_iter().chain(MQE_ENGINES) {
        let results = go_results(engine, &[], std::slice::from_ref(&probe));
        assert_eq!(1, results.len(), "{engine}");
        assert_eq!(
            "vector", results[0].kind,
            "{engine}: unexpected probe answer {:?}",
            results[0].kind
        );
    }
}

#[derive(Clone, Copy)]
enum GoStability {
    Stable,
    /// Go's result changes between runs, and one of its results is the Rust one.
    UnstableWithRustResult,
    UnstableWithoutRustResult,
}

/// Repeats `q` on Go to find out whether its result changes; `known` is a run already made.
fn go_stability(
    engine: &str,
    series: &[GenSeries],
    q: &Q,
    known: &XResult,
    rust: &XResult,
    order: &Order,
) -> GoStability {
    let mut stable = true;
    for _ in 0..GO_STABILITY_RUNS {
        let again = go_results(engine, series, std::slice::from_ref(q)).remove(0);
        let again = canonicalise(again, order);
        if again == *rust {
            return GoStability::UnstableWithRustResult;
        }
        stable &= again == *known;
    }
    if stable {
        GoStability::Stable
    } else {
        GoStability::UnstableWithoutRustResult
    }
}

const ALL_ENGINES: [&str; 3] = ["prometheus", MQE_ENGINES[0], MQE_ENGINES[1]];

fn rust_result(engine: &str, q: &Q, series: &[GenSeries]) -> XResult {
    if engine == "prometheus" {
        return rust_prom_result(q, series);
    }
    std::panic::catch_unwind(|| rust_mimir_result(engine, q, series)).unwrap_or_else(|payload| {
        let message = payload
            .downcast_ref::<String>()
            .map(String::as_str)
            .or_else(|| payload.downcast_ref::<&str>().copied())
            .unwrap_or_default();
        XResult {
            kind: "error".into(),
            error: format!("panic: {message}"),
            ..Default::default()
        }
    })
}

/// TSDB-backed queriers hand series out sorted by label set; both Go queryables do the same.
fn sorted_series(series: &[GenSeries]) -> Vec<GenSeries> {
    let mut sorted = series.to_vec();
    sorted.sort_by_cached_key(GenSeries::rust_labels);
    sorted
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Steps {
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
}

impl Steps {
    fn last_ms(self) -> i64 {
        self.start_ms + (self.end_ms - self.start_ms) / self.step_ms * self.step_ms
    }
}

/// How the proof evaluates a query on the Rust engine.
type RustEval<'a> = &'a dyn Fn(&str, &Q, &[GenSeries]) -> XResult;

/// Whether Go returns the series of `expr` in map order.
///
/// MQE:
/// - `count_values`: streamingpromql/operators/aggregations/count_values.go, SeriesMetadata.
/// - `topk` and `bottomk` with several groups at a single step: streamingpromql/operators/
///   aggregations/topkbottomk/instant_query.go, SeriesMetadata. With several steps, range_query.go
///   sorts the groups by the index of their last series, which no two groups share.
///
/// Prometheus, vendored promql:
/// - `count_values` and functions over classic histograms: engine.go, aggregationCountValues, and
///   functions.go, which ranges over signatureToMetricWithBuckets.
/// - `info`: info.go, combineWithInfoSeries, which has no shortcut for a single step.
/// - Over several steps, what assembles its result from a map of series: engine.go, rangeEval and
///   the k-aggregations of rangeEvalAgg. The other aggregations, and functions of a range vector
///   keep the order of their input. For `label_replace` and `label_join` see
///   `MapOrderProof::merges_series`.
fn returns_map_order(engine: &str, expr: &mimir_promql::Expr, steps: Steps) -> bool {
    use mimir_promql::{Expr, ItemType, ValueType};
    match expr {
        Expr::Aggregate(a) if a.op == ItemType::CountValues => true,
        Expr::Aggregate(a) if engine == "prometheus" => {
            (is_topk(a.op) || matches!(a.op, ItemType::LimitK | ItemType::LimitRatio))
                && !is_evaluated_at_one_step(engine, expr, steps)
        }
        Expr::Aggregate(a) => {
            is_topk(a.op)
                && (a.without || !a.grouping.is_empty())
                && is_evaluated_at_one_step(engine, expr, steps)
        }
        _ if engine != "prometheus" || expr.value_type() != ValueType::Vector => false,
        Expr::Call(c) => match c.func.name.as_str() {
            "histogram_quantile" | "histogram_quantiles" | "histogram_fraction" | "info" => true,
            "label_replace" | "label_join" => false,
            _ => {
                c.args.0.iter().all(|a| a.value_type() != ValueType::Matrix)
                    && !is_evaluated_at_one_step(engine, expr, steps)
            }
        },
        Expr::Binary(_) => !is_evaluated_at_one_step(engine, expr, steps),
        _ => false,
    }
}

/// Go evaluates a step invariant expression at a single step, also in a range query:
/// streamingpromql/planning/core/step_invariant_expression.go, ChildrenTimeRange.
///
/// MQE counts the steps. Prometheus takes its shortcuts only if the end is the start, and the end of
/// a subquery is not aligned to its step: vendored promql/engine.go, rangeEval and subqueryTimeRange.
fn is_evaluated_at_one_step(engine: &str, expr: &mimir_promql::Expr, steps: Steps) -> bool {
    let mut expr = expr.clone();
    let has_one_step = if engine == "prometheus" {
        steps.end_ms == steps.start_ms
    } else {
        steps.end_ms - steps.start_ms < steps.step_ms
    };
    has_one_step
        || mimir_streamingpromql::expression::preprocess_expr(
            &mut expr,
            steps.start_ms,
            steps.end_ms,
            steps.step_ms,
        )
        .is_ok_and(|()| matches!(expr, mimir_promql::Expr::StepInvariant(_)))
}

/// The names of the metrics that `explained_by_map_order` puts in place of expressions.
const MAP_ORDERED_METRIC: &str = "map_ordered_";

/// The label that shows the metric name of a series which is dropped at the end of the query.
const VISIBLE_NAME: &str = "visible_name";

/// `q` with the metric name of each series also in `VISIBLE_NAME`.
///
/// With delayed name removal, names are dropped once, from the result of the whole query: vendored
/// promql/engine.go, Eval and cleanupMetricLabels, and streamingpromql/planning.go,
/// insertDropNameOperator. `label_replace` runs before that. It keeps the order of the series, and
/// whether their name is dropped unless it writes the name itself: vendored promql/functions.go,
/// evalLabelReplace, and streamingpromql/operators/functions/label.go.
fn with_visible_names(q: &Q) -> Q {
    Q {
        expr: format!(
            r#"label_replace({}, "{VISIBLE_NAME}", "$1", "__name__", "(.*)")"#,
            q.expr
        ),
        ..q.clone()
    }
}

/// The result of `with_visible_names` as it was before names were dropped.
fn restore_names(mut r: XResult) -> XResult {
    let vector = r
        .vector
        .iter_mut()
        .map(|s| (&mut s.metric, &mut s.drop_name));
    let matrix = r
        .matrix
        .iter_mut()
        .map(|s| (&mut s.metric, &mut s.drop_name));
    for (metric, drop_name) in vector.chain(matrix) {
        if let Some(name) = metric.remove(VISIBLE_NAME) {
            *drop_name = !metric.contains_key("__name__");
            metric.insert("__name__".into(), name);
        }
    }
    r
}

/// `pos`, extended until its parentheses are balanced: the position of a duration expression does not
/// include all of them.
fn balance_parens(text: &str, mut pos: std::ops::Range<usize>) -> std::ops::Range<usize> {
    loop {
        let count = |paren| text[pos.clone()].matches(paren).count();
        let extended = match count('(').cmp(&count(')')) {
            std::cmp::Ordering::Equal => return pos,
            std::cmp::Ordering::Greater => text[pos.end..]
                .find(')')
                .map(|i| pos.start..pos.end + i + 1),
            std::cmp::Ordering::Less => text[..pos.start].rfind('(').map(|i| i..pos.end),
        };
        let Some(extended) = extended else {
            return pos;
        };
        pos = extended;
    }
}

struct MapOrderProof<'a> {
    engine: &'a str,
    series: &'a [GenSeries],
    query: &'a Q,
    rust: RustEval<'a>,
    /// What stands in the query in place of expressions. Their series are unique, so Go keeps their
    /// order.
    replacements: &'a [String],
}

impl MapOrderProof<'_> {
    fn text(&self, expr: &mimir_promql::Expr) -> &str {
        let pos = expr.position_range();
        &self.query.expr[pos.start as usize..pos.end as usize]
    }

    fn is_replacement(&self, expr: &mimir_promql::Expr) -> bool {
        self.replacements.iter().any(|r| r == self.text(expr))
    }

    /// How many expressions below `expr` could still be replaced.
    fn replaceable_exprs(&self, expr: &mimir_promql::Expr) -> usize {
        use mimir_promql::Expr;
        if self.is_replacement(expr) {
            return 0;
        }
        let children = expr.children();
        usize::from(matches!(
            expr,
            Expr::Aggregate(_) | Expr::Binary(_) | Expr::Call(_)
        )) + children
            .iter()
            .map(|c| self.replaceable_exprs(c))
            .sum::<usize>()
    }

    /// The results of `queries` before names are dropped.
    fn go_with_names(&self, queries: &[Q]) -> Vec<XResult> {
        let visible: Vec<_> = queries.iter().map(with_visible_names).collect();
        let delayed = self.query.delayed;
        go_results(
            self.engine,
            self.series,
            if delayed { &visible } else { queries },
        )
        .into_iter()
        .zip(queries)
        .map(|(r, q)| canonicalise(restore_names(r), &q.order()))
        .collect()
    }

    /// The result of `q` before names are dropped.
    fn rust_with_names(&self, q: &Q) -> XResult {
        let series = sorted_series(self.series);
        let r = if self.query.delayed {
            restore_names((self.rust)(self.engine, &with_visible_names(q), &series))
        } else {
            (self.rust)(self.engine, q, &series)
        };
        canonicalise(r, &q.order())
    }

    /// The step that Go evaluates `step()` with, which is the one of the whole query also within a
    /// subquery, and zero for an instant query: vendored promql/engine.go, PreprocessExpr.
    fn context_step_ms(&self) -> i64 {
        if self.query.instant {
            0
        } else {
            self.query.step_ms
        }
    }

    fn duration_ms(&self, expr: &mimir_promql::Expr, allow_negative: bool) -> Result<i64, String> {
        let range_ms = self.query.end_ms - self.query.start_ms;
        mimir_promql::engine::durations::calculate_duration(
            Duration::from_millis(self.context_step_ms() as u64),
            Duration::from_millis(range_ms as u64),
            expr,
            allow_negative,
        )
        .map(|ns| ns / 1_000_000)
    }

    /// The steps that `subquery` is evaluated at if its parent is evaluated at `steps`: vendored
    /// promql/engine.go, subqueryEvaluationTimes, and streamingpromql/planning/core/subquery.go,
    /// SubqueryChildrenTimeRange. Without a step in the range, the result ends before it starts.
    fn subquery_steps(
        &self,
        subquery: &mimir_promql::SubqueryExpr,
        steps: Steps,
    ) -> Result<Steps, String> {
        let offset = match &subquery.original_offset_expr {
            Some(expr) => self.duration_ms(expr, true)?,
            None => subquery.original_offset_ns / 1_000_000,
        };
        let step = match &subquery.step_expr {
            Some(expr) => self.duration_ms(expr, false)?,
            None if subquery.step_ns == 0 => 60_000,
            None => subquery.step_ns / 1_000_000,
        };
        let range = match &subquery.range_expr {
            Some(expr) => self.duration_ms(expr, false)?,
            None => subquery.range_ns / 1_000_000,
        };
        let (start, end) = subquery
            .timestamp
            .map_or((steps.start_ms, steps.last_ms()), |t| (t, t));
        Ok(Steps {
            start_ms: ((start - offset - range).div_euclid(step) + 1) * step,
            end_ms: end - offset,
            step_ms: step,
        })
    }

    /// Checks `subquery_steps` against the steps that Go evaluates a subquery with the same range,
    /// step, offset and timestamp at.
    fn check_subquery_steps(&self, subquery: &mimir_promql::SubqueryExpr) -> Result<(), String> {
        let modifiers = &self.query.expr
            [subquery.expr.position_range().end as usize..subquery.end_pos as usize];
        let queries = ["min_over_time", "max_over_time", "count_over_time"].map(|f| Q {
            expr: format!("{f}(vector(time()){modifiers})"),
            ..self.query.clone()
        });
        let mut go = Vec::new();
        for (query, result) in queries.iter().zip(go_results(self.engine, &[], &queries)) {
            if result.kind == "error" {
                return Err(format!("{:?} returns {:?}", query.expr, result.error));
            }
            let points = result.matrix.iter().flat_map(|s| &s.floats);
            let mut values: BTreeMap<i64, f64> =
                points.map(|p| (p.t, f64::from_bits(p.bits))).collect();
            values.extend(result.vector.iter().map(|s| (s.t, f64::from_bits(s.bits))));
            go.push(values);
        }
        let mut t = self.query.start_ms;
        while t <= self.query.end_ms {
            let steps = Steps {
                start_ms: t,
                end_ms: t,
                step_ms: self.query.step_ms,
            };
            let inner = self.subquery_steps(subquery, steps)?;
            let want = (inner.start_ms <= inner.end_ms).then(|| {
                let last = inner.last_ms();
                let count = (last - inner.start_ms) / inner.step_ms + 1;
                [
                    inner.start_ms as f64 / 1000.0,
                    last as f64 / 1000.0,
                    count as f64,
                ]
            });
            let got: Vec<_> = go.iter().filter_map(|v| v.get(&t).copied()).collect();
            if got != want.map_or(Vec::new(), Vec::from) {
                return Err(format!(
                    "first, last and number of steps of {modifiers:?} at {t}: {got:?} in Go, not {want:?}"
                ));
            }
            t += self.query.step_ms;
        }
        Ok(())
    }

    /// Where `expr` depends on the start, end or step of the query, and the value there.
    fn context_values(
        &self,
        expr: &mimir_promql::Expr,
        values: &mut Vec<(mimir_promql::PositionRange, String)>,
    ) -> Result<(), String> {
        use mimir_promql::Expr;
        let mut durations = Vec::new();
        match expr {
            Expr::VectorSelector(v) => durations.push((&v.original_offset_expr, true)),
            Expr::MatrixSelector(m) => durations.push((&m.range_expr, false)),
            Expr::Subquery(s) => durations.extend([
                (&s.original_offset_expr, true),
                (&s.step_expr, false),
                (&s.range_expr, false),
            ]),
            Expr::Call(c) if matches!(c.func.name.as_str(), "start" | "end" | "range" | "step") => {
                let mut value = expr.clone();
                mimir_streamingpromql::expression::preprocess_expr(
                    &mut value,
                    self.query.start_ms,
                    self.query.end_ms,
                    self.context_step_ms(),
                )?;
                let Expr::NumberLiteral(value) = value else {
                    return Err(format!("{}() is not constant", c.func.name));
                };
                values.push((expr.position_range(), value.val.to_string()));
            }
            _ => {}
        }
        for (duration, allow_negative) in durations {
            if let Some(duration) = duration {
                let ms = self.duration_ms(duration, allow_negative)?;
                values.push((duration.position_range(), format!("{ms}ms")));
            }
        }
        for child in expr.children() {
            self.context_values(&child, values)?;
        }
        Ok(())
    }

    /// `text`, a part of the query, with the values of what depends on the start, end and step of the
    /// query, so that it can be evaluated with others.
    fn without_context(&self, text: &str) -> Result<String, String> {
        let mut values = Vec::new();
        self.context_values(&parse(text)?, &mut values)?;
        values.sort_by_key(|(pos, _)| std::cmp::Reverse(pos.start));
        let mut out = text.to_string();
        for (pos, value) in values {
            let pos = balance_parens(text, pos.start as usize..pos.end as usize);
            out.replace_range(pos, &value);
        }
        let mut left = Vec::new();
        self.context_values(&parse(&out)?, &mut left)?;
        if left.is_empty() {
            Ok(out)
        } else {
            Err(format!("{out:?} still depends on the query"))
        }
    }

    /// Checks that `text` returns the same on Go and Rust within the query, and that `replacement`
    /// returns the same too.
    fn check_without_context(
        &self,
        text: &str,
        replacement: &str,
        steps: Steps,
    ) -> Result<(), String> {
        let queries = [text, replacement].map(|part| Q {
            expr: format!("last_over_time(({part})[{0}ms:{0}ms])", steps.step_ms),
            ..self.query.clone()
        });
        let rust = self.rust_with_names(&queries[0]);
        let [mut go, mut replaced] =
            <[XResult; 2]>::try_from(self.go_with_names(&queries)).expect("one result per query");
        if go != rust || go.kind == "error" {
            return Err(format!(
                "{:?} differs or fails: {}",
                queries[0].expr,
                describe_diff(&rust, &go)
            ));
        }
        // Annotations contain positions, which the replacement moves.
        for r in [&mut go, &mut replaced] {
            r.warnings.clear();
            r.infos.clear();
        }
        if go != replaced {
            return Err(format!(
                "{:?} is not {:?} in Go: {}",
                queries[1].expr,
                queries[0].expr,
                describe_diff(&replaced, &go)
            ));
        }
        Ok(())
    }

    /// The expression at `pos` of the query, as a query of its own at `steps`.
    fn part(&self, pos: std::ops::Range<usize>, steps: Steps) -> Result<Q, String> {
        let text = &self.query.expr[pos];
        let query_steps = Steps {
            start_ms: self.query.start_ms,
            end_ms: self.query.end_ms,
            step_ms: self.query.step_ms,
        };
        let mut expr = text.to_string();
        if self.query.instant || steps != query_steps {
            expr = self.without_context(text)?;
            if expr != text {
                self.check_without_context(text, &expr, steps)?;
            }
        }
        Ok(Q {
            expr,
            start_ms: steps.start_ms,
            end_ms: steps.end_ms,
            step_ms: steps.step_ms,
            instant: false,
            delayed: self.query.delayed,
        })
    }

    /// `label_replace` and `label_join` return one series for each of their input, in the same order,
    /// unless label sets collide. Prometheus then merges the series through a map: vendored
    /// promql/engine.go, mergeSeriesWithSameLabelset.
    fn merges_series(&self, expr: &mimir_promql::Expr, steps: Steps) -> Result<bool, String> {
        let mimir_promql::Expr::Call(call) = expr else {
            return Ok(false);
        };
        if self.engine != "prometheus"
            || !matches!(call.func.name.as_str(), "label_replace" | "label_join")
        {
            return Ok(false);
        }
        let part = |expr: &mimir_promql::Expr| {
            let pos = expr.position_range();
            self.part(pos.start as usize..pos.end as usize, steps)
        };
        let parts = [part(&call.args.0[0])?, part(expr)?];
        let results = self.go_with_names(&parts);
        if results[0].kind == "error" {
            // It returns the error of its operand and merges nothing.
            return Ok(false);
        }
        for (part, result) in parts.iter().zip(&results) {
            if result.kind != "matrix" {
                return Err(format!("{:?} returns {:?}", part.expr, result.error));
            }
        }
        Ok(results[1].matrix.len() < results[0].matrix.len())
    }
}

/// The innermost expression below `expr` that Go returns in map order, with the steps it is
/// evaluated at.
fn innermost_map_ordered(
    proof: &MapOrderProof,
    expr: &mimir_promql::Expr,
    steps: Steps,
) -> Result<Option<(std::ops::Range<usize>, Steps)>, String> {
    if proof.is_replacement(expr) {
        return Ok(None);
    }
    let mut child_steps = steps;
    if let mimir_promql::Expr::Subquery(s) = expr {
        if s.range_expr.is_some() || s.step_expr.is_some() || s.original_offset_expr.is_some() {
            proof.check_subquery_steps(s)?;
        }
        child_steps = proof.subquery_steps(s, steps)?;
        if child_steps.start_ms > child_steps.end_ms {
            return Ok(None);
        }
    }
    for child in expr.children() {
        if let Some(found) = innermost_map_ordered(proof, &child, child_steps)? {
            return Ok(Some(found));
        }
    }
    if !returns_map_order(proof.engine, expr, steps) && !proof.merges_series(expr, steps)? {
        return Ok(None);
    }
    let pos = expr.position_range();
    Ok(Some((pos.start as usize..pos.end as usize, steps)))
}

/// `matrix` with the labels the series have once names are dropped, sorted by them. Without delayed
/// name removal, Go sets `drop_name` too but does not drop names at the end of the query.
fn with_final_labels(mut matrix: Vec<XSeries>, delayed: bool) -> Vec<XSeries> {
    for s in &mut matrix {
        if std::mem::take(&mut s.drop_name) && delayed {
            s.metric.remove("__name__");
        }
    }
    matrix.sort_by(|a, b| a.metric.cmp(&b.metric));
    matrix
}

/// `matrix`, where no series without a name has it dropped later.
fn without_unused_drops(mut matrix: Vec<XSeries>) -> Vec<XSeries> {
    for s in &mut matrix {
        s.drop_name &= s.metric.contains_key("__name__");
    }
    matrix
}

/// Proves that Go and Rust differ on `q` only because Go returns some series in map order.
///
/// Evaluates each such expression on its own and compares it regardless of order, stores its
/// result as a metric, and puts that metric in its place. Storage has one order, so once all of
/// them are replaced Go and Rust must agree on the rest of the query exactly. The order within the
/// groups of `topk` and `bottomk` is not random, so it is compared before it is lost.
fn explained_by_map_order(
    engine: &str,
    series: &[GenSeries],
    q: &Q,
    rust: RustEval,
) -> Result<(), String> {
    let at = |t: i64| format!("@ {}.{:03}", t / 1000, t % 1000);
    let mut q_now = q.clone();
    q_now.expr = q
        .expr
        .replace("@ start()", &at(q.start_ms))
        .replace("@ end()", &at(q.end_ms));
    let mut series = series.to_vec();
    let order = q.order();
    let mut replaceable = usize::MAX;
    let mut replacements = Vec::new();
    for n in 0.. {
        let expr = parse(&q_now.expr)?;
        let proof = MapOrderProof {
            engine,
            series: &series,
            query: &q_now,
            rust,
            replacements: &replacements,
        };
        let left = proof.replaceable_exprs(&expr);
        if left >= replaceable {
            return Err(format!(
                "no progress after {n} replacements: {:?}",
                q_now.expr
            ));
        }
        replaceable = left;
        let steps = Steps {
            start_ms: q.start_ms,
            end_ms: q.end_ms,
            step_ms: q.step_ms,
        };
        let top = without_parens(&expr).position_range();
        let top = top.start as usize..top.end as usize;
        let found = innermost_map_ordered(&proof, &expr, steps)?
            .filter(|(range, _)| *range != top || !matches!(order, Order::WithinGroups { .. }));
        let Some((range, steps)) = found else {
            if n == 0 {
                return Err("nothing in this query is known to return map order".into());
            }
            break;
        };
        let part = proof.part(range.clone(), steps)?;
        let go = proof.go_with_names(std::slice::from_ref(&part)).remove(0);
        let got = proof.rust_with_names(&part);
        if go != got {
            return Err(format!(
                "{:?} differs on its own: {}",
                part.expr,
                describe_diff(&got, &go)
            ));
        }
        if n > 0 && go.kind == "error" {
            // The whole query fails with this error, now that its operands have one order.
            break;
        }
        if go.kind != "matrix" {
            return Err(format!("{:?} returns {:?}", part.expr, go.error));
        }
        let once = Q {
            end_ms: steps.start_ms,
            instant: true,
            ..part.clone()
        };
        if let Order::WithinGroups { .. } = once.order() {
            let go = proof.go_with_names(std::slice::from_ref(&once)).remove(0);
            let got = proof.rust_with_names(&once);
            if go != got {
                return Err(format!(
                    "{:?} differs within a group: {}",
                    once.expr,
                    describe_diff(&got, &go)
                ));
            }
        }
        let name = format!("{MAP_ORDERED_METRIC}{n}");
        let mut restored = std::collections::BTreeSet::new();
        let mut keeps_a_name = false;
        let returns_histograms = go.matrix.iter().any(|s| !s.hists.is_empty());
        // Names that are dropped at the end of the query are visible to the rest of it.
        let is_dropped_later = |s: &&XSeries| s.drop_name && s.metric.contains_key("__name__");
        let mut dropped_later = go.matrix.iter().filter(is_dropped_later).peekable();
        let mut carries_names = q.delayed && dropped_later.peek().is_some();
        // The replacement negates twice to have names dropped, which turns histograms into gauges.
        if carries_names
            && dropped_later
                .flat_map(|s| &s.hists)
                .any(|h| h.reset_hint != CounterResetHint::GaugeType as u32)
        {
            let mut rest = q_now.expr.clone();
            rest.replace_range(range.clone(), "");
            if rest.contains("__name__") || calls_info(&expr) {
                return Err(format!(
                    "cannot carry the names of the histograms of {:?}",
                    part.expr
                ));
            }
            carries_names = false;
        }
        let expected = if carries_names {
            without_unused_drops(go.matrix.clone())
        } else {
            with_final_labels(go.matrix.clone(), q.delayed)
        };
        for s in go.matrix {
            let mut labels = s.metric.clone();
            let drop_name = q.delayed && s.drop_name;
            if drop_name && !carries_names {
                labels.remove("__name__");
            }
            if let Some(labels) = restored.replace(labels) {
                return Err(format!(
                    "{:?} returns several series with the labels {labels:?}",
                    part.expr
                ));
            }
            let mut hists = Vec::new();
            for h in &s.hists {
                let Some(exact) = h.to_finite_float_histogram() else {
                    return Err(format!(
                        "{:?} returns a histogram that JSON cannot carry",
                        part.expr
                    ));
                };
                hists.push(GenHist::exact(h.t, exact));
            }
            let mut labels = s.metric;
            if let Some(original) = labels.insert("__name__".into(), name.clone()) {
                if carries_names && drop_name {
                    labels.insert("dropped_name".into(), original);
                } else if !drop_name {
                    labels.insert("original_name".into(), original);
                    keeps_a_name = true;
                }
            }
            let mut stored = GenSeries {
                labels: labels.into_iter().collect(),
                hists,
                ..Default::default()
            };
            let values: BTreeMap<i64, u64> = s.floats.iter().map(|p| (p.t, p.bits)).collect();
            let mut t = steps.start_ms;
            while t <= steps.end_ms {
                if !stored.hists.iter().any(|h| h.t == t) {
                    stored
                        .floats
                        .push((t, values.get(&t).copied().unwrap_or(STALE_NAN_BITS)));
                }
                t += steps.step_ms;
            }
            series.push(stored);
        }
        // Negation works in place and has the name of every series dropped later: vendored
        // promql/engine.go, eval of a UnaryExpr. Writing a name undoes that.
        let input = if carries_names {
            format!(
                r#"label_replace(-(-label_replace({name}, "__name__", "$1", "dropped_name", "(.*)")), "dropped_name", "", "", "")"#
            )
        } else {
            name
        };
        // Without a name to restore, this removes the one of the stored metric. It is left out if all
        // names are dropped later: MQE undoes that for every series, also where the regex does not
        // match (streamingpromql/operators/functions/label.go, LabelReplaceFactory).
        let names = if carries_names { "(.+)" } else { "(.*)" };
        let replacement = if carries_names && !keeps_a_name {
            input
        } else {
            format!(
                r#"label_replace(label_replace({input}, "__name__", "$1", "original_name", "{names}"), "original_name", "", "", "")"#
            )
        };
        if returns_histograms || carries_names {
            let stored = Q {
                expr: replacement.clone(),
                ..part.clone()
            };
            let proof = MapOrderProof {
                engine,
                series: &series,
                query: &q_now,
                rust,
                replacements: &replacements,
            };
            let go = proof.go_with_names(std::slice::from_ref(&stored)).remove(0);
            let got = proof.rust_with_names(&stored);
            for (side, r) in [("Go", go), ("Rust", got)] {
                let read = if carries_names {
                    without_unused_drops(r.matrix)
                } else {
                    with_final_labels(r.matrix, q.delayed)
                };
                if r.kind != "matrix" || read != expected {
                    return Err(format!(
                        "{side} does not read back the series of {:?}: {}",
                        part.expr, r.error
                    ));
                }
            }
        }
        q_now.expr.replace_range(range, &replacement);
        replacements.push(replacement);
    }
    let go = go_results(engine, &series, std::slice::from_ref(&q_now)).remove(0);
    let go = canonicalise(go, &order);
    let got = rust(engine, &q_now, &sorted_series(&series));
    let got = canonicalise(got, &order);
    if go == got {
        return Ok(());
    }
    Err(format!(
        "{:?} differs: {}",
        q_now.expr,
        describe_diff(&got, &go)
    ))
}

/// Go adds the quantile label without checking its name (operators/functions/histogram_function.go,
/// HistogramQuantilesFunction.SeriesMetadata). Dropping the metric name of such a series indexes the
/// first byte of every label name (labels_stringlabels.go, DropReserved), which panics on "".
fn crashes_go_on_empty_label_name(q: &Q, go: &XResult) -> bool {
    go.error == "panic: runtime error: index out of range [0] with length 0"
        && parse(&q.expr).is_ok_and(|expr| !empty_quantile_labels(&expr).is_empty())
}

fn empty_quantile_labels(expr: &mimir_promql::Expr) -> Vec<std::ops::Range<usize>> {
    use mimir_promql::Expr;
    let children = expr.children();
    let mut found: Vec<_> = children.iter().flat_map(empty_quantile_labels).collect();
    match (expr, children.get(1)) {
        (Expr::Call(c), Some(Expr::StringLiteral(label)))
            if c.func.name == "histogram_quantiles" && label.val.is_empty() =>
        {
            found.push(label.pos_range.start as usize..label.pos_range.end as usize);
        }
        _ => {}
    }
    found
}

/// What Go returns with "z" as the quantile label, as if that label had no name. The query keeps
/// its length, and so the positions in annotations. Order is not kept: "" and "z" sort differently.
fn go_result_for_empty_label_name(
    engine: &str,
    series: &[GenSeries],
    q: &Q,
    order: &Order,
) -> XResult {
    let mut named = q.clone();
    let expr = parse(&q.expr).expect("Go evaluated this query");
    for label in empty_quantile_labels(&expr) {
        let with_separator = label.start..label.end + 2;
        assert_eq!(r#""", "#, &q.expr[with_separator.clone()]);
        named.expr.replace_range(with_separator, r#""z","#);
    }
    let mut r = go_results(engine, series, std::slice::from_ref(&named)).remove(0);
    let metrics = r.vector.iter_mut().map(|s| &mut s.metric);
    for metric in metrics.chain(r.matrix.iter_mut().map(|s| &mut s.metric)) {
        if let Some(quantile) = metric.remove("z") {
            metric.insert(String::new(), quantile);
        }
    }
    without_labels_in_error(canonicalise(r, order))
}

fn without_labels_in_error(mut r: XResult) -> XResult {
    let parts = r.error.split('{');
    r.error = parts
        .map(|part| part.split_once('}').map_or(part, |(_, rest)| rest))
        .collect();
    r
}

fn run_differential(label: &str, series: &[GenSeries], queries: &[Q], tally: &mut Tally) {
    run_differential_on(&ALL_ENGINES, label, series, queries, tally);
}

fn run_differential_on(
    engines: &[&str],
    label: &str,
    series: &[GenSeries],
    queries: &[Q],
    tally: &mut Tally,
) {
    let go: Vec<_> = engines
        .iter()
        .map(|engine| (*engine, go_results(engine, series, queries)))
        .collect();
    let sorted = sorted_series(series);
    for (i, q) in queries.iter().enumerate() {
        tally.cases += 1;
        let order = q.order();
        let go: Vec<_> = go
            .iter()
            .map(|(engine, results)| (*engine, canonicalise(results[i].clone(), &order)))
            .collect();
        if go.get(1).is_some_and(|second| second.1 == go[0].1) {
            tally.go_engines_agree += 1;
            if go[0].1.kind == "error" {
                tally.go_both_error += 1;
            }
        }
        let mut unstable = false;
        for (engine, go) in &go {
            let rust = canonicalise(rust_result(engine, q, &sorted), &order);
            if rust == *go {
                continue;
            }
            if crashes_go_on_empty_label_name(q, go) {
                let by_labels = Order::None {
                    info: parse(&q.expr).is_ok_and(|expr| calls_info(&expr)),
                };
                if without_labels_in_error(canonicalise(rust.clone(), &by_labels))
                    == go_result_for_empty_label_name(engine, series, q, &by_labels)
                {
                    tally.go_crashes += 1;
                    continue;
                }
            }
            let proof = match go_stability(engine, series, q, go, &rust, &order) {
                GoStability::Stable => Err("Go is stable".to_string()),
                GoStability::UnstableWithRustResult => Ok(()),
                GoStability::UnstableWithoutRustResult => {
                    let proof = explained_by_map_order(engine, series, q, &rust_result);
                    tally.go_order_proven += usize::from(proof.is_ok());
                    proof
                }
            };
            let Err(reason) = proof else {
                unstable = true;
                continue;
            };
            let group = if *engine == "prometheus" {
                "PROM-ENGINE"
            } else {
                "MQE"
            };
            tally.failures.push(format!(
                "{group} DIVERGENCE {label} {:?} instant={} start={} end={} step={} delayed={} engine={engine} ({reason})\n{}",
                q.expr, q.instant, q.start_ms, q.end_ms, q.step_ms, q.delayed,
                describe_diff(&rust, go)
            ));
        }
        if unstable {
            tally.go_nondeterministic += 1;
        }
    }
}

// ---------------------------------------------------------------------------
// Query generator
// ---------------------------------------------------------------------------

struct QueryGen<'a> {
    rng: &'a mut Rng,
}

const GAUGES: [&str; 6] = ["g", "g", "e", "sparse", "empty", "utf8_指标"];
const COUNTERS: [&str; 3] = ["c", "c", "hb_bucket"];
const HISTS: [&str; 5] = ["h", "hi", "hg", "nhcb", "mixed"];

impl QueryGen<'_> {
    fn matchers(&mut self, metric: &str) -> String {
        if metric == "utf8_指标" {
            return if self.rng.chance(50) {
                "{标签=\"值\"}".into()
            } else {
                String::new()
            };
        }
        match self.rng.below(9) {
            0 => format!("{{job=\"{}\"}}", self.rng.pick(&JOBS)),
            1 => "{job=~\"a|b\"}".into(),
            2 => format!("{{job!=\"{}\"}}", self.rng.pick(&JOBS)),
            3 => "{inst=~\"i[12]\"}".into(),
            4 => "{job=\"a\",inst!~\"i3.*\"}".into(),
            5 => "{nonexistent=\"\"}".into(),
            _ => String::new(),
        }
    }

    fn modifiers(&mut self) -> String {
        let mut s = String::new();
        let at = match self.rng.below(10) {
            0 => " @ 300",
            1 => " @ start()",
            2 => " @ end()",
            3 => " @ 123.456",
            _ => "",
        };
        let off = match self.rng.below(10) {
            0 => " offset 1m",
            1 => " offset -1m",
            2 => " offset 90s",
            3 => " offset -30s",
            _ => "",
        };
        if self.rng.chance(50) {
            s.push_str(at);
            s.push_str(off);
        } else {
            s.push_str(off);
            s.push_str(at);
        }
        s
    }

    fn vsel(&mut self, pool: &[&str]) -> String {
        let m = *self.rng.pick(pool);
        let mm = self.matchers(m);
        if m == "utf8_指标" && mm.is_empty() && self.rng.chance(30) {
            return format!("{{\"utf8_指标\"}}{}", self.modifiers());
        }
        format!("{m}{mm}{}", self.modifiers())
    }

    fn msel(&mut self, pool: &[&str]) -> String {
        let m = *self.rng.pick(pool);
        let mm = self.matchers(m);
        let range = *self.rng.pick(&["30s", "1m", "90s", "2m", "3m", "5m"]);
        format!("{m}{mm}[{range}]{}", self.modifiers())
    }

    fn subquery(&mut self, depth: u32) -> String {
        let inner = self.inst_vec(depth.saturating_sub(1).min(1));
        let range = *self.rng.pick(&["3m", "5m", "10m", "150s"]);
        let step = *self.rng.pick(&["30s", "1m", "2m", "", "45s"]);
        format!("({inner})[{range}:{step}]{}", self.modifiers())
    }

    fn range_vec(&mut self, pool: &[&str], depth: u32) -> String {
        if depth > 0 && self.rng.chance(30) {
            self.subquery(depth)
        } else {
            self.msel(pool)
        }
    }

    fn scalar_lit(&mut self) -> String {
        self.rng
            .pick(&[
                "0", "1", "2", "-1", "0.5", "3", "1e3", "Inf", "-Inf", "NaN", "0.9", "0.25", "10",
                "time()", "pi()", "-0", "100",
            ])
            .to_string()
    }

    fn scalar_expr(&mut self, depth: u32) -> String {
        if depth == 0 || self.rng.chance(50) {
            return self.scalar_lit();
        }
        match self.rng.below(4) {
            0 => format!("scalar({})", self.inst_vec(depth - 1)),
            1 => {
                let op = *self
                    .rng
                    .pick(&["+", "-", "*", "/", "%", "^", "==bool", ">bool", "<=bool"]);
                format!(
                    "({} {op} {})",
                    self.scalar_expr(depth - 1),
                    self.scalar_expr(depth - 1)
                )
            }
            2 => format!(
                "({} atan2 {})",
                self.scalar_expr(depth - 1),
                self.scalar_expr(depth - 1)
            ),
            _ => format!("scalar(sum({}))", self.vsel(&GAUGES)),
        }
    }

    fn range_fn(&mut self, depth: u32) -> String {
        let one_arg = [
            "rate",
            "irate",
            "increase",
            "delta",
            "idelta",
            "deriv",
            "avg_over_time",
            "sum_over_time",
            "count_over_time",
            "min_over_time",
            "max_over_time",
            "mad_over_time",
            "changes",
            "resets",
            "absent_over_time",
            "present_over_time",
            "stddev_over_time",
            "stdvar_over_time",
            "last_over_time",
            "first_over_time",
        ];
        let pool: Vec<&str> = if self.rng.chance(60) {
            COUNTERS.to_vec()
        } else {
            GAUGES.to_vec()
        };
        match self.rng.below(12) {
            0 => {
                let phi = *self.rng.pick(&["0", "0.5", "0.9", "1", "1.5", "-1", "NaN"]);
                format!(
                    "quantile_over_time({phi}, {})",
                    self.range_vec(&pool, depth)
                )
            }
            1 => {
                let s = *self.rng.pick(&["0", "60", "-60", "3600"]);
                format!("predict_linear({}, {s})", self.range_vec(&pool, depth))
            }
            2 => {
                let f = *self
                    .rng
                    .pick(&["double_exponential_smoothing", "holt_winters"]);
                let sf = *self.rng.pick(&["0.1", "0.5", "0.9", "1.5"]);
                let tf = *self.rng.pick(&["0.1", "0.5", "0.9", "-1"]);
                format!("{f}({}, {sf}, {tf})", self.range_vec(&pool, depth))
            }
            _ => {
                let f = *self.rng.pick(&one_arg);
                format!("{f}({})", self.range_vec(&pool, depth))
            }
        }
    }

    fn grouping(&mut self) -> String {
        match self.rng.below(8) {
            0 => " by (job)".into(),
            1 => " by (job, inst)".into(),
            2 => " without (inst)".into(),
            3 => " by ()".into(),
            4 => " without (job, inst)".into(),
            5 => " by (le)".into(),
            _ => String::new(),
        }
    }

    fn aggregation(&mut self, depth: u32) -> String {
        let op = *self.rng.pick(&[
            "sum",
            "avg",
            "min",
            "max",
            "count",
            "stddev",
            "stdvar",
            "group",
            "topk",
            "bottomk",
            "quantile",
            "count_values",
            "limitk",
            "limit_ratio",
        ]);
        let inner = self.inst_vec(depth.saturating_sub(1));
        let g = self.grouping();
        let param = match op {
            "topk" | "bottomk" | "limitk" => Some(
                self.rng
                    .pick(&["1", "2", "3", "0", "-1", "100"])
                    .to_string(),
            ),
            "quantile" => Some(
                self.rng
                    .pick(&["0", "0.5", "0.9", "1", "1.5", "-0.5", "NaN"])
                    .to_string(),
            ),
            "limit_ratio" => Some(
                self.rng
                    .pick(&["0.5", "0.1", "1", "-0.5", "0", "2"])
                    .to_string(),
            ),
            "count_values" => Some(
                self.rng
                    .pick(&["\"v\"", "\"job\"", "\"bad-name\""])
                    .to_string(),
            ),
            _ => None,
        };
        let args = match param {
            Some(p) => format!("{p}, {inner}"),
            None => inner,
        };
        if self.rng.chance(25) && !g.is_empty() {
            format!("{op}({args}){g}")
        } else {
            format!("{op}{g} ({args})")
        }
    }

    fn binary(&mut self, depth: u32) -> String {
        let aligned = self.rng.chance(60);
        let ops = [
            "+", "-", "*", "/", "%", "^", "atan2", "==", "!=", "<", "<=", ">", ">=", "and", "or",
            "unless",
        ];
        let op = *self.rng.pick(&ops);
        let set_op = matches!(op, "and" | "or" | "unless");
        let cmp = matches!(op, "==" | "!=" | "<" | "<=" | ">" | ">=");
        let bool_mod = if cmp && !set_op && self.rng.chance(40) {
            " bool"
        } else {
            ""
        };
        if self.rng.chance(20) {
            let v = self.inst_vec(depth.saturating_sub(1));
            let s = self.scalar_expr(1);
            return if self.rng.chance(50) {
                format!("({v} {op}{bool_mod} {s})")
            } else {
                format!("({s} {op}{bool_mod} {v})")
            };
        }
        let (lhs, rhs, matching) = if aligned {
            match self.rng.below(4) {
                0 => (
                    self.vsel(&["g", "c"]),
                    self.vsel(&["g", "c"]),
                    self.rng
                        .pick(&[
                            "",
                            " ignoring(inst)",
                            " on(job, inst)",
                            " on()",
                            " ignoring(__name__)",
                        ])
                        .to_string(),
                ),
                1 => (
                    self.vsel(&["g", "c"]),
                    format!("sum by (job) ({})", self.vsel(&["g", "c"])),
                    self.rng
                        .pick(&[
                            " on(job)",
                            " on(job) group_left",
                            " on(job) group_left(inst)",
                            " ignoring(inst) group_left",
                        ])
                        .to_string(),
                ),
                2 => (
                    format!("max by (job) ({})", self.vsel(&["g", "c"])),
                    self.vsel(&["g", "c"]),
                    self.rng
                        .pick(&[
                            " on(job) group_right",
                            " on(job) group_right(inst)",
                            " ignoring(inst) group_right",
                        ])
                        .to_string(),
                ),
                _ => (
                    format!("sum by (job) ({})", self.vsel(&["g", "c", "e"])),
                    format!("avg by (job) ({})", self.vsel(&["g", "c"])),
                    self.rng
                        .pick(&["", " on(job)", " ignoring(job)", " on()"])
                        .to_string(),
                ),
            }
        } else {
            let m = self
                .rng
                .pick(&[
                    "",
                    " on(job)",
                    " ignoring(inst)",
                    " on(job) group_left",
                    " on(job) group_right",
                    " on() group_left",
                    " ignoring(__name__, inst) group_right(inst)",
                ])
                .to_string();
            (
                self.inst_vec(depth.saturating_sub(1)),
                self.inst_vec(depth.saturating_sub(1)),
                m,
            )
        };
        let matching = if set_op {
            matching.split(" group_").next().unwrap_or("").to_string()
        } else {
            matching
        };
        format!("({lhs} {op}{bool_mod}{matching} {rhs})")
    }

    fn hist_fn(&mut self, depth: u32) -> String {
        let hsel = |s: &mut Self| s.vsel(&HISTS);
        let hrate = |s: &mut Self| {
            let f = *s.rng.pick(&[
                "rate",
                "increase",
                "irate",
                "delta",
                "idelta",
                "resets",
                "changes",
                "avg_over_time",
                "sum_over_time",
                "last_over_time",
                "count_over_time",
            ]);
            let m = s.msel(&["h", "hi", "hg", "nhcb", "mixed"]);
            format!("{f}({m})")
        };
        let inner = match self.rng.below(5) {
            0 => hsel(self),
            1 => hrate(self),
            2 => format!("sum{} ({})", self.grouping(), hrate(self)),
            3 => format!("avg{} ({})", self.grouping(), hsel(self)),
            _ => format!(
                "{} {} {}",
                hsel(self),
                self.rng.pick(&["+", "-", "*", "/"]),
                self.rng.pick(&["2", "h", "0", "NaN"])
            ),
        };
        match self.rng.below(12) {
            0 => format!(
                "histogram_quantile({}, {inner})",
                self.rng.pick(&["0", "0.5", "0.9", "1", "1.5", "-1", "NaN"])
            ),
            1 => format!("histogram_count({inner})"),
            2 => format!("histogram_sum({inner})"),
            3 => format!("histogram_avg({inner})"),
            4 => format!(
                "histogram_fraction({}, {}, {inner})",
                self.rng.pick(&["0", "1", "-1", "0.5"]),
                self.rng.pick(&["1", "5", "Inf", "10"])
            ),
            5 => format!("histogram_stddev({inner})"),
            6 => format!("histogram_stdvar({inner})"),
            7 => {
                let b = *self.rng.pick(&["hb_bucket", "hb_bucket{job=\"a\"}"]);
                let rf = *self.rng.pick(&["rate", "increase"]);
                let g = *self
                    .rng
                    .pick(&["by (le)", "by (le, job)", "by (job)", "without (job)"]);
                format!(
                    "histogram_quantile({}, sum {g} ({rf}({b}[2m])))",
                    self.rng.pick(&["0.5", "0.9", "0.99", "0", "1", "1.5"])
                )
            }
            8 => format!("histogram_quantile(0.5, {})", self.vsel(&["hb_bucket"])),
            9 => "histogram_fraction(0, 1, sum by (le) (rate(hb_bucket[2m])))".to_string(),
            _ => {
                let _ = depth;
                inner
            }
        }
    }

    fn inst_vec(&mut self, depth: u32) -> String {
        if depth == 0 {
            return match self.rng.below(5) {
                0 | 1 => self.vsel(&["g", "c", "e", "sparse"]),
                2 => self.range_fn(0),
                3 => self.vsel(&GAUGES),
                _ => self.vsel(&["c", "g"]),
            };
        }
        match self.rng.below(24) {
            0 | 1 => self.vsel(&GAUGES),
            2..=5 => self.range_fn(depth),
            6..=8 => self.aggregation(depth),
            9..=11 => self.binary(depth),
            12 => {
                let f = *self.rng.pick(&[
                    "abs", "ceil", "floor", "sgn", "ln", "exp", "sqrt", "log2", "log10", "sin",
                    "cos", "tan", "deg", "rad", "asin", "acos", "atan", "sinh", "cosh", "tanh",
                ]);
                format!("{f}({})", self.inst_vec(depth - 1))
            }
            13 => {
                let to = *self.rng.pick(&["", ", 0.5", ", 5", ", 0", ", NaN", ", -2"]);
                format!("round({}{to})", self.inst_vec(depth - 1))
            }
            14 => {
                let f = *self.rng.pick(&["clamp", "clamp_min", "clamp_max"]);
                let lo = *self.rng.pick(&["0", "-5", "5", "NaN", "Inf"]);
                let hi = *self.rng.pick(&["10", "3", "-1", "NaN", "-Inf"]);
                let args = match f {
                    "clamp" => format!("{lo}, {hi}"),
                    "clamp_min" => lo.to_string(),
                    _ => hi.to_string(),
                };
                format!("{f}({}, {args})", self.inst_vec(depth - 1))
            }
            15 => {
                let f =
                    *self
                        .rng
                        .pick(&["sort", "sort_desc", "sort_by_label", "sort_by_label_desc"]);
                let extra = if f.contains("label") {
                    *self.rng.pick(&[
                        ", \"job\"",
                        ", \"job\", \"inst\"",
                        ", \"inst\", \"job\"",
                        ", \"nonexistent\"",
                    ])
                } else {
                    ""
                };
                format!("{f}({}{extra})", self.inst_vec(depth - 1))
            }
            16 => {
                let dst = *self.rng.pick(&["dst", "job", "__name__", "bad-name"]);
                let re = *self.rng.pick(&["(.*)", "(a)", "(.+)-(.+)", "x", "[", "^$"]);
                let rep = *self.rng.pick(&["$1", "x", "1y", "$2", "", "$0"]);
                let src = *self.rng.pick(&["job", "inst", "__name__", "nope"]);
                format!(
                    "label_replace({}, \"{dst}\", \"{rep}\", \"{src}\", \"{re}\")",
                    self.inst_vec(depth - 1)
                )
            }
            17 => {
                let dst = *self.rng.pick(&["dst", "job", "__name__"]);
                let srcs = *self.rng.pick(&[
                    "",
                    ", \"job\"",
                    ", \"job\", \"inst\"",
                    ", \"nope\", \"job\"",
                ]);
                let sep = *self.rng.pick(&["-", "", ","]);
                format!(
                    "label_join({}, \"{dst}\", \"{sep}\"{srcs})",
                    self.inst_vec(depth - 1)
                )
            }
            18 => self.hist_fn(depth),
            19 => {
                let f = *self.rng.pick(&["absent", "timestamp", "-", "+"]);
                if f == "-" || f == "+" {
                    format!("({f}{})", self.inst_vec(depth - 1))
                } else {
                    format!("{f}({})", self.inst_vec(depth - 1))
                }
            }
            20 => format!("vector({})", self.scalar_expr(1)),
            21 => format!(
                "{}({})",
                self.rng.pick(&[
                    "day_of_week",
                    "hour",
                    "minute",
                    "month",
                    "year",
                    "day_of_month",
                    "day_of_year",
                    "days_in_month"
                ]),
                self.inst_vec(depth - 1)
            ),
            22 => self.aggregation(depth.saturating_sub(1)),
            _ => format!("({})", self.inst_vec(depth - 1)),
        }
    }

    fn top_level(&mut self) -> (String, bool) {
        match self.rng.below(30) {
            0 => (self.scalar_expr(2), false),
            1 => ("\"a string\"".to_string(), false),
            2 => (self.msel(&COUNTERS), true),
            3 => (self.subquery(1), true),
            _ => {
                let d = self.rng.below(3) as u32 + 1;
                (self.inst_vec(d), false)
            }
        }
    }
}

/// Series for what only `ExtendedQueryGen` queries: info metrics whose data labels change over time,
/// and metrics that carry the identifying labels `info()` joins on.
fn gen_extended_series(rng: &mut Rng) -> Vec<GenSeries> {
    let mut out = Vec::new();
    let interval = 30_000;
    for job in ["a", "b"] {
        for instance in ["x", "y"] {
            let ids = [("job", job), ("instance", instance)];
            let with = |name: &str, extra: &[(&str, &str)]| {
                GenSeries::new(&[&[("__name__", name)], &ids[..], extra].concat())
            };
            let mut requests = with("requests_total", &[("code", *rng.pick(&["200", "500"]))]);
            let mut v = 0.0;
            for t in timeline(rng, interval, 10) {
                v += rng.range(0, 9) as f64;
                requests.floats.push((t, v.to_bits()));
            }
            out.push(requests);
            let mut latency = with("latency", &[]);
            latency.hists = gen_hist_series(rng, 1 + out.len() as u64 % 4, interval, 10);
            out.push(latency);

            let change = rng.range(4, 16) * interval;
            for (k, version) in ["1.0", "2.0"].iter().enumerate() {
                let mut target = with("target_info", &[("version", version), ("env", "prod")]);
                for t in timeline(rng, interval, 0) {
                    let first = t < change;
                    if first == (k == 0) {
                        target.floats.push((t, 1.0f64.to_bits()));
                    } else if k == 0 && t == change && rng.chance(50) {
                        target.floats.push((t, STALE_NAN_BITS));
                    }
                }
                out.push(target);
            }
            if rng.chance(70) {
                let mut build = with("build_info", &[("branch", *rng.pick(&["main", "dev"]))]);
                for t in timeline(rng, interval, 30) {
                    build.floats.push((t, 1.0f64.to_bits()));
                }
                out.push(build);
            }
        }
    }
    out
}

/// Generates what `QueryGen` never produces. It wraps `QueryGen` instead of extending it, so that
/// the seeds of recorded differences keep their queries.
struct ExtendedQueryGen<'a> {
    rng: &'a mut Rng,
}

impl ExtendedQueryGen<'_> {
    fn pick(&mut self, items: &[&str]) -> String {
        self.rng.pick(items).to_string()
    }

    fn base(&mut self) -> QueryGen<'_> {
        QueryGen { rng: self.rng }
    }

    fn top_level(&mut self) -> String {
        if self.rng.chance(6) {
            return self.scalar();
        }
        let inner = self.vector();
        self.wrap(inner)
    }

    fn operand(&mut self) -> String {
        match self.rng.below(6) {
            0 => self.vector(),
            1 => self.info_metric(),
            2 => {
                let g = self.pick(&["by (job)", "by (job, inst)", "without (inst)"]);
                format!("sum {g} ({})", self.base().vsel(&["g", "c", "e"]))
            }
            3 => self.base().inst_vec(1),
            _ => self.base().vsel(&["g", "c", "e", "sparse", "mixed"]),
        }
    }

    fn info_metric(&mut self) -> String {
        let m = self.pick(&["requests_total", "latency", "target_info", "build_info"]);
        let mm = self.pick(&["", "", "{job=\"a\"}", "{instance=\"x\"}"]);
        format!("{m}{mm}{}", self.base().modifiers())
    }

    fn vector(&mut self) -> String {
        match self.rng.below(16) {
            0..=3 => self.fill(),
            4..=5 => self.info(),
            6 => {
                let quantiles = 1 + self.rng.below(4);
                let phis: Vec<_> = (0..quantiles)
                    .map(|_| {
                        self.pick(&["0", "0.1", "0.5", "0.9", "0.99", "1", "1.5", "-1", "NaN"])
                    })
                    .collect();
                let label = self.pick(&["q", "q", "q", "le", "job", "__name__", ""]);
                let inner = self.histogram();
                format!(
                    "histogram_quantiles({inner}, \"{label}\", {})",
                    phis.join(", ")
                )
            }
            7..=8 => {
                let op = self.pick(&["</", ">/"]);
                let bound = self.scalar_literal();
                match self.rng.below(5) {
                    0 => format!("({} {op} {})", self.histogram(), self.operand()),
                    1 => format!("({bound} {op} {})", self.histogram()),
                    2 => format!("({} {op} on(job) {})", self.histogram(), self.histogram()),
                    _ => format!("({} {op} {bound})", self.histogram()),
                }
            }
            9 => {
                let f = self.pick(&["acosh", "asinh", "atanh", "start_timestamp"]);
                format!("{f}({})", self.operand())
            }
            10..=12 => self.range_function(),
            13 => {
                let op = self.pick(&["bitand", "bitor", "bitxor"]);
                format!("({} {op} {})", self.operand(), self.operand())
            }
            14 => {
                let names =
                    self.pick(&["g|c", "g|e", "h.*", "c|requests_total", ".+_info", "nope"]);
                format!("{{__name__=~\"{names}\"}}{}", self.base().modifiers())
            }
            _ => {
                let op = self.pick(&["+", "*", "<", ">bool", "^"]);
                format!("({} {op} {})", self.operand(), self.scalar())
            }
        }
    }

    fn wrap(&mut self, inner: String) -> String {
        let g = self.pick(&[
            "",
            " by (job)",
            " without (inst)",
            " by (job, instance)",
            " by ()",
        ]);
        match self.rng.below(22) {
            0 => format!("sum{g} ({inner})"),
            1 => format!("avg{g} ({inner})"),
            2 => format!("count{g} ({inner})"),
            3 => format!("topk{g} (scalar(count(g)) - 3, {inner})"),
            4 => format!("quantile{g} (scalar(sum(sparse)) / 10, {inner})"),
            5 => format!("count_values{g} (\"v\", {inner})"),
            6 => format!("limitk{g} (2, {inner})"),
            7 => format!("max_over_time(({inner})[5m:1m])"),
            8 => format!("last_over_time(({inner})[{}:30s])", self.duration()),
            9 => format!(
                "sort_by_label({inner} or {}, \"kind\", \"inst\")",
                self.operand()
            ),
            10 => format!("sort_desc({inner})"),
            11 => format!("timestamp({inner})"),
            12 => format!("histogram_count({inner})"),
            13 => format!("({inner}) + on(job) group_left sum by (job) (c)"),
            14 => format!("-({inner})"),
            15 => format!("absent({inner})"),
            _ => inner,
        }
    }

    fn fill(&mut self) -> String {
        let op = self.pick(&[
            "+", "-", "*", "/", "%", "^", "atan2", "==", "!=", "<", "<=", ">", ">=", "==bool",
            ">bool", "!=bool", "</", ">/",
        ]);
        let matching = self.pick(&[
            "",
            "",
            " on(job)",
            " on(job, inst)",
            " on()",
            " ignoring(inst)",
            " ignoring(__name__)",
            " ignoring(__name__, inst)",
            " on(__name__, job)",
            " on(job) group_left",
            " on(job) group_right(inst)",
        ]);
        let values = [
            "0", "1", "-1", "0.5", "NaN", "Inf", "-Inf", "1m", "0x10", "-2.5e3",
        ];
        let (a, b) = (self.pick(&values), self.pick(&values));
        let modifier = match self.rng.below(5) {
            0 => format!("fill_left({a})"),
            1 => format!("fill_right({a})"),
            2 => format!("fill_left({a}) fill_right({b})"),
            3 => format!("fill_right({a}) fill_left({b})"),
            _ => format!("fill({a})"),
        };
        let (lhs, rhs) = match self.rng.below(4) {
            0 => (self.operand(), self.operand()),
            1 => (self.histogram(), self.histogram()),
            _ => (
                self.base().vsel(&["g", "c", "sparse"]),
                self.base().vsel(&["g", "c", "sparse", "empty"]),
            ),
        };
        format!("({lhs} {op}{matching} {modifier} {rhs})")
    }

    fn info(&mut self) -> String {
        let inner = match self.rng.below(5) {
            0 => format!(
                "rate({})",
                self.pick(&["requests_total[2m]", "latency[2m]"])
            ),
            1 => self.operand(),
            _ => self.info_metric(),
        };
        let selector = self.pick(&[
            "",
            "",
            ", {version=~\".+\"}",
            ", {version=\"2.0\"}",
            ", {env=\"prod\"}",
            ", {__name__=\"build_info\"}",
            ", {__name__=~\".+_info\"}",
            ", {__name__=~\".+_info\", branch=\"main\"}",
            ", {__name__!=\"target_info\"}",
            ", {nonexistent=~\".+\"}",
            ", {nonexistent=\"\"}",
            ", {job=\"a\"}",
        ]);
        format!("info({inner}{selector})")
    }

    fn histogram(&mut self) -> String {
        match self.rng.below(6) {
            0 => format!("rate({}[2m])", self.pick(&["h", "hi", "nhcb", "latency"])),
            1 => format!(
                "sum by (job) ({})",
                self.pick(&["h", "hi", "hg", "latency"])
            ),
            2 => format!("rate({}[2m])", self.pick(&["hb_bucket", "c"])),
            3 => self.base().vsel(&["hb_bucket", "g", "latency"]),
            _ => self.base().vsel(&HISTS),
        }
    }

    fn duration(&mut self) -> String {
        self.pick(&[
            "30s + 1m",
            "2 * 45s",
            "(1m + 15s) * 2",
            "3m / 2",
            "5m % 2m",
            "2 ^ 7",
            "max_of(30s, 1m)",
            "min_of(5m, 90s)",
            "max_of(step(), 1m)",
            "step() + 1m",
            "range()",
            "range() + 1m",
            "-(-90s)",
            "90",
            "0x3c",
            "1m30s",
        ])
    }

    fn range_function(&mut self) -> String {
        let metric = self.pick(&["c", "g", "e", "h", "hi", "nhcb", "mixed", "requests_total"]);
        let range = if self.rng.chance(50) {
            self.duration()
        } else {
            self.pick(&["1m", "2m", "5m"])
        };
        let offset = match self.rng.below(5) {
            0 => format!(
                " offset {}",
                self.pick(&[
                    "(30s + 1m)",
                    "step()",
                    "-step()",
                    "max_of(30s, step())",
                    "-(1m)",
                    "60"
                ])
            ),
            _ => String::new(),
        };
        match self.rng.below(6) {
            0..=2 => {
                let f = self.pick(&[
                    "rate",
                    "increase",
                    "delta",
                    "changes",
                    "resets",
                    "rate",
                    "increase",
                    "last_over_time",
                ]);
                let modifier = self.pick(&["smoothed", "anchored"]);
                format!("{f}({metric}[{range}] {modifier}{offset})")
            }
            3 => {
                let modifier = self.pick(&["smoothed", "smoothed", "anchored"]);
                format!("{metric} {modifier}{offset}")
            }
            4 => {
                let f = self.pick(&[
                    "ts_of_first_over_time",
                    "ts_of_last_over_time",
                    "ts_of_max_over_time",
                    "ts_of_min_over_time",
                ]);
                format!("{f}({metric}[{range}]{offset})")
            }
            _ => {
                let strategy = self.pick(&["", ", 0", ", 1", ", 2", ", 3"]);
                match self.rng.below(3) {
                    0 => format!("integral({metric}[{range}]{offset}{strategy})"),
                    _ => format!("avg_over_time({metric}[{range}]{offset})"),
                }
            }
        }
    }

    fn scalar_literal(&mut self) -> String {
        self.pick(&[
            "0", "1", "-1", "0.5", "2", "5", "-0.5", "10", "Inf", "-Inf", "NaN", "1e-3",
        ])
    }

    fn scalar(&mut self) -> String {
        let (a, b) = (self.scalar_literal(), self.scalar_literal());
        match self.rng.below(7) {
            0 => format!("max_of({a}, {b})"),
            1 => format!("min_of(scalar(sum(g)), {b})"),
            2 => self.pick(&["start()", "end()", "step()", "range()"]),
            3 => self.pick(&["0x1F", "1_000", "5m", "1h30m"]),
            4 => format!("-scalar({})", self.base().vsel(&["g", "sparse"])),
            5 => format!("({a} </ {b})"),
            _ => a,
        }
    }
}

fn gen_queries(rng: &mut Rng, count: usize) -> Vec<Q> {
    gen_queries_with(rng, count, |rng| QueryGen { rng }.top_level())
}

fn gen_queries_with(
    rng: &mut Rng,
    count: usize,
    mut generate: impl FnMut(&mut Rng) -> (String, bool),
) -> Vec<Q> {
    let mut out = Vec::new();
    while out.len() < count {
        let (expr, matrix_only) = generate(rng);
        let delayed = rng.chance(20);
        let want_range = !matrix_only && rng.chance(45);
        if want_range {
            let step = *rng.pick(&[15_000i64, 30_000, 60_000, 90_000]);
            let start = *rng.pick(&[0i64, 60_000, 150_000, 301_000]);
            let end = start + step * rng.range(1, 8);
            out.push(Q {
                expr,
                start_ms: start,
                end_ms: end,
                step_ms: step,
                instant: false,
                delayed,
            });
        } else {
            let t = *rng.pick(&[
                0i64, 60_000, 120_000, 300_000, 305_000, 450_000, 600_000, 720_000,
            ]);
            out.push(Q {
                expr,
                start_ms: t,
                end_ms: t,
                step_ms: 60_000,
                instant: true,
                delayed,
            });
        }
    }
    out
}

fn run_fuzz(name: &str, seed: u64, datasets: usize, per_dataset: usize) {
    run_fuzz_on(&ALL_ENGINES, false, name, seed, datasets, per_dataset);
}

fn run_fuzz_on(
    engines: &[&str],
    extended: bool,
    name: &str,
    seed: u64,
    datasets: usize,
    per_dataset: usize,
) {
    oracle_bin_ready();
    oracle_answers_prom_query_exact();
    let mut rng = Rng::new(seed);
    let mut tally = Tally::default();
    for d in 0..datasets {
        let mut series = gen_dataset(&mut rng);
        let queries = if extended {
            series.extend(gen_extended_series(&mut rng));
            gen_queries_with(&mut rng, per_dataset, |rng| {
                (ExtendedQueryGen { rng }.top_level(), false)
            })
        } else {
            gen_queries(&mut rng, per_dataset)
        };
        run_differential_on(
            engines,
            &format!("{name}[ds{d}]"),
            &series,
            &queries,
            &mut tally,
        );
    }
    TOTAL_PROMQL_CASES.fetch_add(tally.cases, Ordering::SeqCst);
    eprintln!(
        "{name}: cases={} go-engines-agree={} (both-error={}) go-nondeterministic={} (order-proven={}) go-crashes={} failures={}",
        tally.cases,
        tally.go_engines_agree,
        tally.go_both_error,
        tally.go_nondeterministic,
        tally.go_order_proven,
        tally.go_crashes,
        tally.failures.len()
    );
    assert_eq!(
        datasets * per_dataset,
        tally.cases,
        "{name}: every generated query must be compared against Go"
    );
    assert!(tally.cases > 0, "{name}: no query was compared");
    assert!(
        tally.go_nondeterministic * 10 <= tally.cases,
        "{name}: too many cases ({}) where Go itself is unstable",
        tally.go_nondeterministic
    );
    if !tally.failures.is_empty() {
        let shown: Vec<_> = tally.failures.iter().take(60).cloned().collect();
        panic!(
            "{} divergence(s) in {name}:\n{}",
            tally.failures.len(),
            shown.join("\n")
        );
    }
}

#[test]
fn fuzz_promql_classic_vs_mqe_vs_go_seed_a() {
    run_fuzz("seed_a", 0xA11CE, 4, 80);
}

#[test]
fn fuzz_promql_classic_vs_mqe_vs_go_seed_b() {
    run_fuzz("seed_b", 0xB0B, 4, 80);
}

/// Queries reduced from seeds on which the Rust MQE once differed from Go, grouped by cause.
const MQE_REGRESSION_QUERIES: &[&str] = &[
    // Duplicate series on the "one" side of a grouped match.
    "c - ignoring(__name__, inst) group_right(inst) sparse",
    "g atan2 ignoring(__name__, inst) group_right(inst) c",
    // Which series a one-to-one conflict names.
    "c > on() c",
    "g * on(job) sum by (job) (g)",
    "sum by (job) (c) - on(job) e",
    "g offset 1m == on() c{job=~\"a|b\"}",
    // Counter reset collisions are not reported by binary operations.
    "h - h",
    "hi - h",
    "h @ 123.456 + h",
    "histogram_quantile(-1, h offset 1m - h)",
    // timestamp() of a sorted selector returns the values in a range of one step.
    "timestamp(sort_by_label(c, \"inst\"))",
    "timestamp(sort_by_label_desc(sort_by_label(h, \"job\"), \"inst\"))",
    "timestamp(sort_by_label(-c, \"inst\"))",
    "timestamp(sort(c))",
    "last_over_time(timestamp(sort_by_label(c, \"inst\"))[30s:1m])",
    // Histograms without buckets, with NaN counts, or with a NaN zero bucket.
    "nhcb * NaN",
    "info(nhcb * NaN, {__name__=\"build_info\"})",
    "nhcb @ end() * NaN",
    "nhcb @ start() / 0",
    "-avg_over_time(nhcb[1m] @ start())",
    "last_over_time((nhcb * NaN)[3m:1m])",
    "idelta((nhcb / 0)[5m:30s])",
    "irate((nhcb / 0)[5m:30s])",
    "sum_over_time((nhcb / 0)[5m:30s])",
    "avg_over_time((nhcb / 0)[5m:30s])",
    "histogram_quantile(0, h / 0)",
    "histogram_quantile(0.5, hi / 0)",
    "histogram_quantile(0.9, h / 0)",
    "histogram_quantile(0, mixed * NaN)",
    "histogram_quantile(0.9, nhcb * NaN)",
    "histogram_fraction(0, 5, h / 0)",
    "histogram_fraction(-1, 5, nhcb * NaN)",
    "count_values(\"v\", nhcb @ start() / 0)",
    // Label rewrites followed by a function that drops the metric name.
    "log10(label_join(label_join(c, \"__name__\", \"\", \"job\"), \"job\", \"-\"))",
    "deg(label_join(c, \"__name__\", \",\", \"job\", \"inst\"))",
    "abs(label_replace({__name__=~\"g|c\"}, \"job\", \"x\", \"\", \"\"))",
    "topk(3, label_join(g, \"__name__\", \"-\", \"nope\", \"job\")) without (job, inst)",
    "month(g offset 1m or ignoring(inst) c)",
    // Sample timestamps of a step invariant selector.
    "timestamp(+g @ end())",
    "timestamp((g @ 123.456))",
    "timestamp(g @ start())",
    // Position of an annotation that both an operator and its operand raise.
    "quantile(1.5, quantile by (job) (1.5, g))",
    "quantile(1.5, quantile_over_time(1.5, g[5m]))",
    "topk(1, sum(h) + sum(h) > 0)",
    // Orderings that depend on Go's sort algorithm or on a non-transitive comparison.
    "sort_by_label_desc(e or c, \"job\", \"inst\")",
    "sort_by_label(e or c, \"job\", \"inst\")",
    "sort(e or c * 0)",
    "sort_desc(e or c * 0)",
    "quantile_over_time(0.5, e[5m])",
    "quantile(0.5, e or c * 0 or -(g * 0))",
    // Expressions the planner proves empty.
    "sort(vector(time()) + on() (vector(0) == 1))",
    "sort(vector(time()) + on() (vector(1) == 1))",
    "sort(vector(time()) + on() (vector(0) == bool 1))",
    "g and on() (vector(1) == 1)",
    "g or (vector(0) == 1)",
    "g unless (c{job=\"a\",job=\"b\"})",
    "sort(g{job=\"b\"} ^ on(job) sum by (job) (c{job=\"c\"}))",
    "sort(timestamp(g) < 0)",
    "absent(rate(c{job=\"a\",job=\"b\"}[1m]))",
    "g{job=\"a\",job!=\"a\"}",
    // Selectors narrowed by the other side of a binary operation.
    "avg(c) * on(job) group_left vector(2)",
    "vector(2) unless on(job) stdvar(c)",
    "max by (job) (c{job=\"a\"}) > ignoring(inst) quantile by (job) (2, g)",
    "count_values(\"job\", g) + on(job) sum by (job) (c)",
    "label_replace(g, \"job\", \"b\", \"job\", \".*\") * on(job, inst) c",
    // Errors of duration expressions, and the order they are evaluated in.
    "rate(c[range()])",
    "g offset (30s / (step() - step()))",
    "max_over_time(g[(1m - 2m):(1m - 3m)])",
    // Duplicate quantiles only matter at steps where a group has samples.
    "histogram_quantiles(rate(h[1m]), \"q\", 0.5, 0.5)",
    "histogram_quantiles(g, \"q\", 0.1, 0.1)",
    // Go panics on a label without a name when it drops the metric name.
    "histogram_quantiles(h, \"\", 0.5, 0.9)",
    "histogram_quantiles(h, \"\", 0.5) or label_join(g, \"__name__\", \"\", \"nope\", \"job\")",
    "-scalar(g @ end())",
    "-(-scalar(g))",
    // Errors of right groups that only a fill modifier evaluates.
    "sum by (job) (g{job=\"a\"}) + on(job) fill_right(0) g{job!=\"a\"}",
    "g{job=\"a\"} + on(job) fill_right(0) (g + on(job) g)",
    "topk by (job) (2, g) and limitk(1, topk by (job) (1, g))",
    // Order within the groups, also for equal values and NaN.
    "topk by (job) (3, g)",
    "bottomk without (inst) (3, e or c * 0)",
    "limitk(1, topk by (job) (2, g @ 300))",
    // Float texts.
    "sum({__name__=~\"h|nhcb\"})",
    "avg(rate({__name__=~\"h|nhcb\"}[2m]))",
    "count_values(\"v\", exp(g) * 1e10)",
    "count_values(\"v\", g * 0 + 101390447851464.125)",
    "count_values(\"v\", h * 101390447851464.125)",
    "count_values(\"v\", hi * 101390447851464.125)",
    "quantile(1000000, g)",
    "quantile(-1e-7, g)",
    "quantile(Inf, g)",
    "limit_ratio(1.0000001e7, g)",
    "quantile_over_time(-Inf, g[1m])",
];

#[test]
fn only_order_that_is_random_in_go_is_ignored() {
    let q = |expr: &str, instant: bool| Q {
        expr: expr.into(),
        start_ms: 0,
        end_ms: if instant { 0 } else { 300_000 },
        step_ms: 60_000,
        instant,
        delayed: false,
    };
    let sample = |job: &str, inst: &str, value: f64| XSample {
        metric: [("job", job), ("inst", inst)]
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .into(),
        bits: value.to_bits(),
        ..Default::default()
    };
    let same = |q: &Q, a: &[XSample], b: &[XSample]| {
        let [a, b] = [a, b].map(|vector| XResult {
            vector: vector.to_vec(),
            ..Default::default()
        });
        canonicalise(a, &q.order()) == canonicalise(b, &q.order())
    };

    let (a1, a2) = (sample("a", "1", 5.0), sample("a", "2", 4.0));
    let (b1, b2) = (sample("b", "1", 7.0), sample("b", "2", 6.0));
    let first = [a1.clone(), a2.clone(), b1.clone(), b2.clone()];
    let other_group_order = [b1.clone(), b2.clone(), a1.clone(), a2.clone()];
    let other_series_order = [a2, a1, b1, b2];
    for expr in [
        "topk by (job) (2, g)",
        "(bottomk(2, g) by (job))",
        "topk without (inst) (2, g)",
    ] {
        assert!(same(&q(expr, true), &first, &other_group_order), "{expr}");
        assert!(!same(&q(expr, true), &first, &other_series_order), "{expr}");
    }
    let expr = "topk(4, sum by (job, inst) (g))";
    assert!(!same(&q(expr, true), &first, &other_group_order));

    let duplicates = [sample("a", "1", 1.0), sample("a", "1", 2.0)];
    let swapped = [duplicates[1].clone(), duplicates[0].clone()];
    assert!(same(&q("-(info(g))", true), &duplicates, &swapped));
    assert!(!same(&q("-(g_info)", true), &duplicates, &swapped));

    let map_ordered_in = |engine: &str, expr: &str, instant: bool| {
        let q = q(expr, instant);
        let expr = parse(expr).unwrap();
        let steps = Steps {
            start_ms: q.start_ms,
            end_ms: q.end_ms,
            step_ms: q.step_ms,
        };
        returns_map_order(engine, &expr, steps)
    };
    let map_ordered = |expr: &str, instant: bool| map_ordered_in("mimir", expr, instant);
    assert!(map_ordered("topk by (job) (2, g)", true));
    assert!(!map_ordered("topk by (job) (2, g)", false));
    assert!(map_ordered("topk by (job) (2, g @ 300)", false));
    assert!(!map_ordered("topk(2, g)", true));
    for expr in ["abs(g)", "g + c", "topk(2, g)"] {
        assert!(map_ordered_in("prometheus", expr, false), "{expr}");
        assert!(!map_ordered_in("prometheus", expr, true), "{expr}");
    }
    for instant in [false, true] {
        assert!(map_ordered_in("prometheus", "info(g)", instant));
    }
    for expr in [
        "sum by (job) (g)",
        "rate(c[1m])",
        "label_replace(g, \"a\", \"b\", \"c\", \"d\")",
    ] {
        assert!(!map_ordered_in("prometheus", expr, false), "{expr}");
    }
    assert!(map_ordered_in(
        "prometheus",
        "histogram_quantile(0.5, h)",
        true
    ));
}

#[test]
fn map_order_proof_follows_prometheus() {
    oracle_bin_ready();
    let mut series = Vec::new();
    for (name, inst, t) in [
        ("a", "1", 0),
        ("a", "2", 600_000),
        ("b", "1", 0),
        ("b", "2", 0),
    ] {
        let mut s = GenSeries::new(&[("__name__", name), ("inst", inst)]);
        s.floats.push((t, 1.0f64.to_bits()));
        series.push(s);
    }
    let q = |expr: &str| Q {
        expr: expr.into(),
        start_ms: 0,
        end_ms: 900_000,
        step_ms: 60_000,
        instant: false,
        delayed: false,
    };
    let merges = |expr: &str| {
        let query = q(expr);
        let steps = Steps {
            start_ms: query.start_ms,
            end_ms: query.end_ms,
            step_ms: query.step_ms,
        };
        let proof = MapOrderProof {
            engine: "prometheus",
            series: &series,
            query: &query,
            rust: &rust_result,
            replacements: &[],
        };
        let expr = parse(expr).unwrap();
        proof.merges_series(&expr, steps)
    };
    assert_eq!(Ok(true), merges(r#"label_replace(a, "inst", "", "", "")"#));
    assert_eq!(Ok(true), merges(r#"label_join(a, "inst", "", "nope")"#));
    assert_eq!(Ok(false), merges(r#"label_replace(b, "x", "y", "", "")"#));
    assert!(merges(r#"label_replace(b, "inst", "", "", "")"#).is_err());

    let explain =
        |expr: &str| explained_by_map_order("prometheus", &series, &q(expr), &rust_result);
    assert_eq!(
        Ok(()),
        explain(r#"limitk(1, label_replace(abs(b), "x", "y", "", ""))"#)
    );
    assert_eq!(
        Ok(()),
        explain(r#"limitk(1, label_replace(a, "inst", "", "", ""))"#)
    );
    assert_eq!(Ok(()), explain("limitk(1, abs(b) or utf8_指标)"));
    let error = explain(r#"label_replace(b, "x", "y", "", "")"#).unwrap_err();
    assert!(error.contains("nothing in this query"), "{error}");
    // Both subqueries have one step, but only the second one ends at it.
    assert_eq!(
        Ok(()),
        explain("limitk(1, last_over_time(abs(b)[3m:2m] @ 180))")
    );
    let error = explain("limitk(1, last_over_time(abs(b)[1m:2m] @ 120))").unwrap_err();
    assert!(error.contains("nothing in this query"), "{error}");
}

#[test]
fn map_order_proof_evaluates_duration_expressions() {
    oracle_bin_ready();
    let mut series = Vec::new();
    for (i, (job, inst)) in [("a", "1"), ("a", "2"), ("b", "1"), ("b", "2")]
        .iter()
        .enumerate()
    {
        let mut s = GenSeries::new(&[("__name__", "g"), ("job", job), ("inst", inst)]);
        for n in 0..40 {
            let value = (n / 2 * 10 + i as i64) as f64;
            s.floats.push((n * 15_000, value.to_bits()));
        }
        series.push(s);
    }
    let q = |expr: &str, instant: bool| Q {
        expr: expr.into(),
        start_ms: 301_000,
        end_ms: if instant { 301_000 } else { 505_000 },
        step_ms: 60_000,
        instant,
        delayed: false,
    };

    for modifiers in [
        "[max_of(30s, 1m):30s]",
        "[range() + 1s:step() / 2]",
        "[(1m + 15s) * 2:20s] offset -(step() + 1m)",
        "[2m:45s] offset (step() - 90s)",
        "[1m % 50s:] offset max_of(step(), 30s)",
        "[2m + 5s:45s] @ 123.456 offset (step() + 30s)",
    ] {
        for (engine, instant) in ALL_ENGINES
            .iter()
            .flat_map(|e| [false, true].map(|i| (*e, i)))
        {
            let query = q(&format!("sum_over_time(g{modifiers})"), instant);
            let proof = MapOrderProof {
                engine,
                series: &series,
                query: &query,
                rust: &rust_result,
                replacements: &[],
            };
            let mimir_promql::Expr::Call(call) = parse(&query.expr).unwrap() else {
                panic!("{:?} is not a call", query.expr);
            };
            let mimir_promql::Expr::Subquery(subquery) = &call.args.0[0] else {
                panic!("{:?} has no subquery", query.expr);
            };
            let checked = proof.check_subquery_steps(subquery);
            if instant && modifiers.contains("/ 2]") {
                let error = checked.unwrap_err();
                assert!(error.contains("must be greater than 0"), "{error}");
            } else {
                assert_eq!(Ok(()), checked, "{modifiers} {engine} {instant}");
            }
        }
    }

    let part = "sum_over_time(g[max_of(30s, 2m)] offset -(step() / 2)) + step() + end() - start()";
    let query = q(
        &format!("last_over_time(({part})[max_of(30s, 1m):30s] offset step())"),
        false,
    );
    let proof = MapOrderProof {
        engine: "mimir",
        series: &series,
        query: &query,
        rust: &rust_result,
        replacements: &[],
    };
    let mimir_promql::Expr::Call(call) = parse(&query.expr).unwrap() else {
        panic!("{:?} is not a call", query.expr);
    };
    let mimir_promql::Expr::Subquery(subquery) = &call.args.0[0] else {
        panic!("{:?} has no subquery", query.expr);
    };
    let query_steps = Steps {
        start_ms: query.start_ms,
        end_ms: query.end_ms,
        step_ms: query.step_ms,
    };
    let steps = proof.subquery_steps(subquery, query_steps).unwrap();
    // The last step of the query is 481, not its end.
    let expected = Steps {
        start_ms: 210_000,
        end_ms: 421_000,
        step_ms: 30_000,
    };
    assert_eq!(expected, steps);
    let pos = query.expr.find(part).unwrap();
    assert_eq!(
        "sum_over_time(g[120000ms] offset -30000ms) + 60 + 505 - 301",
        proof.part(pos..pos + part.len(), steps).unwrap().expr
    );

    let explain = |expr: &str, instant: bool, rust: RustEval| {
        explained_by_map_order("mimir", &series, &q(expr, instant), rust)
    };
    let fails_in_subquery = r#"last_over_time((sum by (job) (g) atan2 on(job) count_values by (job) ("v", g))[max_of(30s, 1m):30s])"#;
    let picks_in_subquery =
        r#"count_over_time((limitk(1, count_values("v", g)))[max_of(30s, 2m):30s])"#;
    let context_in_part = r#"last_over_time((limitk(1, count_values("v", sum_over_time(g[max_of(30s, 2m)] offset -(step() / 2)) + step() + end() - start())))[step():step() / 2])"#;
    let nested = r#"max_over_time((sum_over_time((limitk(1, count_values("v", g + range())))[step():step() / 4]))[range() / 2:step() / 2] offset (step() - 90s))"#;
    for expr in [
        fails_in_subquery,
        picks_in_subquery,
        context_in_part,
        nested,
    ] {
        assert_eq!(Ok(()), explain(expr, false, &rust_result), "{expr}");
    }
    assert_eq!(Ok(()), explain(fails_in_subquery, true, &rust_result));
    let error = explain(nested, true, &rust_result).unwrap_err();
    assert!(error.contains("duration must be greater than 0"), "{error}");

    let wrong_max_of = |engine: &str, q: &Q, series: &[GenSeries]| {
        let expr = q.expr.replace("max_of(30s, 2m)", "min_of(30s, 2m)");
        rust_result(engine, &Q { expr, ..q.clone() }, series)
    };
    for expr in [picks_in_subquery, context_in_part] {
        let error = explain(expr, false, &wrong_max_of).unwrap_err();
        assert!(error.contains("differs"), "{error}");
    }
}

fn regression_cases(exprs: &[&str]) -> Vec<Q> {
    let ranges = [
        (0, 0, true),
        (300_000, 300_000, true),
        (720_000, 720_000, true),
        (0, 300_000, false),
        (300_000, 300_000, false),
    ];
    exprs
        .iter()
        .flat_map(|expr| {
            ranges.iter().flat_map(move |&(start_ms, end_ms, instant)| {
                [false, true].map(|delayed| Q {
                    expr: (*expr).to_string(),
                    start_ms,
                    end_ms,
                    step_ms: 60_000,
                    instant,
                    delayed,
                })
            })
        })
        .collect()
}

#[test]
fn mqe_regression_queries_match_go() {
    oracle_bin_ready();
    oracle_answers_prom_query_exact();
    let mut tally = Tally::default();
    let queries = regression_cases(MQE_REGRESSION_QUERIES);
    let mut rng = Rng::new(0x4E47);
    for d in 0..3 {
        let series = gen_dataset(&mut rng);
        run_differential_on(
            &MQE_ENGINES,
            &format!("regression[ds{d}]"),
            &series,
            &queries,
            &mut tally,
        );
    }
    assert_eq!(3 * queries.len(), tally.cases);
    assert_no_failures(&tally);
}

fn assert_no_failures(tally: &Tally) {
    assert!(
        tally.failures.is_empty(),
        "{} divergence(s):\n{}",
        tally.failures.len(),
        tally.failures.join("\n")
    );
}

/// Sweep seeds 32640016830 and 413150020084: `limitk` and `avg` see histograms in map order.
#[test]
fn map_order_proof_stores_histograms() {
    oracle_bin_ready();
    let mut rng = Rng::new(32_640_016_830);
    let mut series = Vec::new();
    for (i, (job, inst)) in [
        ("a", "1"),
        ("a", "2"),
        ("a", "3"),
        ("b", "1"),
        ("b", "2"),
        ("b", "3"),
    ]
    .iter()
    .enumerate()
    {
        let mut s = GenSeries::new(&[("__name__", "h"), ("job", job), ("inst", inst)]);
        s.hists = gen_hist_series(&mut rng, i as u64 % 2, 15_000, 40);
        series.push(s);
    }
    let q = |expr: &str| Q {
        expr: expr.into(),
        start_ms: 0,
        end_ms: 600_000,
        step_ms: 60_000,
        instant: false,
        delayed: false,
    };
    let explain =
        |expr: &str, rust: RustEval| explained_by_map_order("prometheus", &series, &q(expr), rust);
    let exprs = [
        "avg by (job) (h * 0.3)",
        "limitk by (job) (2, h * 0.3)",
        "limitk by (job) (2, info(h * 0.3))",
        "avg by (job) (h * 0.3 or on(job, inst) count_over_time(h[1m]))",
    ];
    for expr in exprs {
        assert_eq!(Ok(()), explain(expr, &rust_result), "{expr}");
    }

    type AppliesTo = fn(&str) -> bool;
    let checks: [(AppliesTo, &str); 3] = [
        (|e| !e.contains(MAP_ORDERED_METRIC), "differs on its own"),
        (
            |e| e.starts_with("label_replace("),
            "Rust does not read back",
        ),
        (
            |e| e.contains(MAP_ORDERED_METRIC) && !e.starts_with("label_replace("),
            " differs",
        ),
    ];
    let changes: [fn(&mut XHist); 5] = [
        |h| h.schema += 1,
        |h| h.pos_spans[0].offset += 1,
        |h| h.pos_buckets[0] ^= 1,
        |h| h.custom.push(1),
        |h| h.reset_hint ^= 1,
    ];
    for expr in exprs {
        for (applies, expected) in checks {
            for change in changes {
                let wrong = |engine: &str, q: &Q, series: &[GenSeries]| {
                    let mut r = rust_result(engine, q, series);
                    if applies(&q.expr) {
                        let h = r.matrix.iter_mut().find_map(|s| s.hists.last_mut());
                        change(h.expect("the result has histograms"));
                    }
                    r
                };
                let error = explain(expr, &wrong).unwrap_err();
                assert!(error.contains(expected), "{expr}: {error}");
            }
        }
    }

    let h = xhist(0, &series[0].hists[0].to_float_histogram());
    assert!(h.to_finite_float_histogram().is_some());
    let nan = XHist {
        sum: CANON_NAN,
        ..h
    };
    assert!(nan.to_finite_float_histogram().is_none());
}

/// Sweep seed 37460018546: `limitk` picks among series that differ only in a name which is dropped
/// later. Whether the query fails depends on what it picks.
#[test]
fn map_order_proof_carries_names_that_are_dropped_later() {
    oracle_bin_ready();
    let mut series = Vec::new();
    for (i, (name, job)) in [
        ("ha", "a"),
        ("hb", "a"),
        ("hc", "a"),
        ("ha", "b"),
        ("hb", "b"),
        ("g", "a"),
        ("g", "b"),
    ]
    .iter()
    .enumerate()
    {
        let mut s = GenSeries::new(&[("__name__", name), ("job", job)]);
        for n in 0..12 {
            s.floats
                .push((n * 60_000, ((n + 1) as f64 * (i + 1) as f64).to_bits()));
        }
        series.push(s);
    }
    let q = |expr: &str| Q {
        expr: expr.into(),
        start_ms: 0,
        end_ms: 600_000,
        step_ms: 60_000,
        instant: false,
        delayed: true,
    };
    let explain =
        |expr: &str, rust: RustEval| explained_by_map_order("prometheus", &series, &q(expr), rust);
    let part = r#"({__name__=~"h.*"} + start())"#;
    let exprs = [
        format!("limitk by (job) (1, {part})"),
        format!("limitk by (job) (2, {part})"),
        format!("limitk by (__name__) (1, {part})"),
        format!("limitk by (job) (1, {part} or g)"),
        format!(r#"label_replace(limitk by (job) (2, {part}), "was", "$1", "__name__", "(.*)")"#),
    ];
    for expr in &exprs {
        assert_eq!(Ok(()), explain(expr, &rust_result), "{expr}");
    }
    let alone = go_results("prometheus", &series, &[q(part)]).remove(0);
    assert_eq!(
        "vector cannot contain metrics with the same labelset",
        alone.error
    );

    let drops_names_early = |engine: &str, q: &Q, series: &[GenSeries]| {
        let delayed = q.delayed && !q.expr.contains("limitk");
        rust_result(
            engine,
            &Q {
                delayed,
                ..q.clone()
            },
            series,
        )
    };
    let wrong_name = |engine: &str, q: &Q, series: &[GenSeries]| {
        let mut r = rust_result(engine, q, series);
        if !q.expr.contains("limitk") {
            let s = r.matrix.last_mut().expect("the part returns series");
            s.metric.insert(VISIBLE_NAME.into(), "other".into());
        }
        r
    };
    let keeps_name = |engine: &str, q: &Q, series: &[GenSeries]| {
        let mut r = rust_result(engine, q, series);
        if !q.expr.contains("limitk") && q.expr.contains(MAP_ORDERED_METRIC) {
            let s = r.matrix.last_mut().expect("the part returns series");
            let name = s.metric[VISIBLE_NAME].clone();
            s.metric.insert("__name__".into(), name);
        }
        r
    };
    let wrongs: [(RustEval, &str); 3] = [
        (&drops_names_early, "limitk by (job) (2, (label_replace("),
        (&wrong_name, "differs on its own"),
        (&keeps_name, "Rust does not read back"),
    ];
    for (wrong, expected) in wrongs {
        let error = explain(&exprs[1], wrong).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
}

/// Sweep seed 314090039303: `sort` keeps equal values in the map order of `bottomk`. In MQE,
/// writing `__name__` with `label_replace` has no name dropped any more, also where nothing matches.
#[test]
fn map_order_proof_carries_names_on_mqe() {
    oracle_bin_ready();
    let mut series = Vec::new();
    for job in ["a", "b", "c"] {
        for inst in ["1", "2", "3", "4"] {
            let mut s = GenSeries::new(&[("__name__", "g"), ("job", job), ("inst", inst)]);
            for n in 0..4 {
                s.floats.push((n * 60_000, (n as f64).to_bits()));
            }
            series.push(s);
        }
    }
    let explain = |rust: RustEval| {
        let q = Q {
            expr: "sort(bottomk(1, quantile_over_time(1.5, g[3m])) by (job, inst))".into(),
            start_ms: 180_000,
            end_ms: 180_000,
            step_ms: 60_000,
            instant: true,
            delayed: true,
        };
        explained_by_map_order("mimir", &series, &q, rust)
    };
    assert_eq!(Ok(()), explain(&rust_result));

    let other_order = |engine: &str, q: &Q, series: &[GenSeries]| {
        let mut r = rust_result(engine, q, series);
        if q.expr.contains("sort(") {
            r.vector.swap(0, 1);
        }
        r
    };
    let error = explain(&other_order).unwrap_err();
    assert!(error.contains(" differs: "), "{error}");
}

/// Sweep seed 37460018546: without delayed name removal, the quantiles in `__name__` stay.
#[test]
fn map_order_proof_keeps_names_without_delayed_removal() {
    oracle_bin_ready();
    let mut series = Vec::new();
    for job in ["a", "b"] {
        for (i, le) in ["1", "2", "4", "+Inf"].iter().enumerate() {
            let mut s = GenSeries::new(&[("__name__", "b"), ("job", job), ("le", le)]);
            for n in 0..10 {
                s.floats
                    .push((n * 60_000, (((n + 1) * (i as i64 + 1)) as f64).to_bits()));
            }
            series.push(s);
        }
    }
    let explain = |rust: RustEval| {
        let q = Q {
            expr: r#"limitk by (job) (2, histogram_quantiles(b, "__name__", 0.1, 0.5, 0.9))"#
                .into(),
            start_ms: 0,
            end_ms: 540_000,
            step_ms: 60_000,
            instant: false,
            delayed: false,
        };
        explained_by_map_order("prometheus", &series, &q, rust)
    };
    assert_eq!(Ok(()), explain(&rust_result));

    let loses_name = |engine: &str, q: &Q, series: &[GenSeries]| {
        let mut r = rust_result(engine, q, series);
        if q.expr.contains("limitk") {
            r.matrix[0].metric.remove("__name__");
        }
        r
    };
    let error = explain(&loses_name).unwrap_err();
    assert!(error.contains("differs"), "{error}");

    let flagged = XSeries {
        metric: [("__name__".to_string(), "0.1".to_string())].into(),
        drop_name: true,
        ..Default::default()
    };
    let named = |delayed| {
        with_final_labels(vec![flagged.clone()], delayed)[0]
            .metric
            .len()
    };
    assert_eq!((1, 0), (named(false), named(true)));
}

/// Sweep seed 436940017308: the operand of `label_replace` fails, with two of the series that
/// `count_values` returns in map order.
#[test]
fn map_order_proof_accepts_the_error_of_a_replaced_operand() {
    oracle_bin_ready();
    let mut series = Vec::new();
    for i in 0..6 {
        let inst = i.to_string();
        for (name, value) in [("g", i as f64 * 1.5), ("e", 1.0)] {
            let mut s = GenSeries::new(&[("__name__", name), ("inst", &inst)]);
            s.floats.push((0, value.to_bits()));
            series.push(s);
        }
    }
    let explain = |rust: RustEval| {
        let q = Q {
            expr: r#"label_replace((count_values by () ("v", g) atan2 on(job) group_right e), "__name__", "1y", "nope", "(a)")"#.into(),
            start_ms: 0,
            end_ms: 0,
            step_ms: 60_000,
            instant: true,
            delayed: false,
        };
        explained_by_map_order("prometheus", &series, &q, rust)
    };
    assert_eq!(Ok(()), explain(&rust_result));

    let wrong_side = |engine: &str, q: &Q, series: &[GenSeries]| {
        let mut r = rust_result(engine, q, series);
        r.error = r.error.replace("left hand-side", "right hand-side");
        r
    };
    let error = explain(&wrong_side).unwrap_err();
    assert!(error.contains(" differs: "), "{error}");
}

/// Sweep seed 1600199: `topk` picks among equal values in the map order of `info`.
#[test]
fn map_order_explains_ties_from_info_at_one_step() {
    oracle_bin_ready();
    let mut rng = Rng::new(1_600_199);
    let mut series = gen_dataset(&mut rng);
    series.extend(gen_extended_series(&mut rng));
    let q = Q {
        expr: "topk by () (scalar(count(g)) - 3, \
               info((c{job!=\"a\"} - ignoring(__name__) fill_left(1m) c)))"
            .into(),
        start_ms: 600_000,
        end_ms: 600_000,
        step_ms: 60_000,
        instant: true,
        delayed: false,
    };
    assert_eq!(
        Ok(()),
        explained_by_map_order("prometheus", &series, &q, &rust_result)
    );
}

/// Sweep seeds on which the Rust MQE once differed from Go, one per cause.
#[test]
fn mqe_regression_seeds_match_go() {
    oracle_bin_ready();
    oracle_answers_prom_query_exact();
    let mut tally = Tally::default();
    for seed in [
        100_001, 100_017, 100_038, 100_245, 100_541, 100_619, 100_916, 101_176, 101_323, 101_586,
        101_592, 101_715,
    ] {
        let mut rng = Rng::new(seed);
        for d in 0..3 {
            let series = gen_dataset(&mut rng);
            let queries = gen_queries(&mut rng, 80);
            run_differential_on(
                &MQE_ENGINES,
                &format!("sweep{seed}[ds{d}]"),
                &series,
                &queries,
                &mut tally,
            );
        }
    }
    assert_eq!(12 * 3 * 80, tally.cases);
    assert_no_failures(&tally);
}

/// Queries over the series of `gen_extended_series`.
const MQE_INFO_REGRESSION_QUERIES: &[&str] = &[
    "info(requests_total offset -1m)",
    "info(build_info offset -1m, {job=\"a\"})",
    "info(sum_over_time(requests_total[1m:30s] offset -1m), {version=~\".+\"})",
    "info(rate(requests_total[2m]), {nonexistent=\"\"})",
    "max_over_time(info(rate(requests_total[2m]), {nonexistent=\"\"})[5m:1m])",
];

#[test]
fn mqe_info_regression_queries_match_go() {
    oracle_bin_ready();
    let mut tally = Tally::default();
    let queries = regression_cases(MQE_INFO_REGRESSION_QUERIES);
    let mut rng = Rng::new(0x1F0);
    for d in 0..3 {
        let series = gen_extended_series(&mut rng);
        let label = format!("info-regression[ds{d}]");
        run_differential_on(&MQE_ENGINES, &label, &series, &queries, &mut tally);
    }
    assert_eq!(3 * queries.len(), tally.cases);
    assert_no_failures(&tally);
}

/// Queries on which the classic engine once differed from Go, grouped by cause.
const CLASSIC_REGRESSION_QUERIES: &[&str] = &[
    // Operators without a scalar form.
    "5 </ 5",
    "g + (scalar(g) >/ 1)",
    // The second quantile sees the classic buckets as the first one left them.
    "histogram_quantiles(hb_bucket or label_replace(hb_bucket, \"le\", \"1.0\", \"le\", \"1\"), \"q\", 0.1, 0.9)",
    // The info about repaired buckets, and how often Go counts it.
    "histogram_quantile(0.9, -hb_bucket)",
    "histogram_quantiles(-hb_bucket / 1000, \"q\", 0.1, 0.9)",
    // Numbers in warnings and errors.
    "quantile(1000000, g)",
    "quantile(-0.00001, g)",
    "topk(1e30, g)",
    // info() merges the steps of a series, keeps labels the series already has, and names info
    // series with histogram samples.
    "last_over_time(info(requests_total)[2m:30s])",
    "last_over_time(info(build_info{job=\"a\"}, {version=\"2.0\"})[1m:30s])",
    "info(label_replace(requests_total, \"version\", \"x\", \"\", \"\"))",
    "info(requests_total, {__name__=~\"target_info|latency\"})",
    // timestamp() of several metrics.
    "timestamp({__name__=~\"g|c\"})",
    // The extremes of an aggregation parameter that is NaN at some steps.
    "quantile(scalar(sum(sparse)) / 10, g)",
    "quantile(scalar(sum(sparse)) / -10, g)",
    "limit_ratio(scalar(count(g)) / 4, g)",
    "topk(-1e30, g)",
    "topk(-Inf, g)",
    "bottomk(-1e20, g)",
    "limitk(-1e20, g)",
    "topk((time() - 60) * 1e20, g)",
    // Warnings of an instant query whose series only collide once their names are dropped.
    "histogram_quantiles(h, \"q\", -1, -1) or g",
    // A counter that starts below zero is not extrapolated to zero.
    "rate((h * (time() - 150))[5m:1m])",
    "increase((hi * (time() - 150))[5m:1m])",
    // A histogram series and a float series that collide once their names are dropped.
    "-(sum by (__name__, job) (h) or on(__name__) sum by (__name__, job) (g))",
    "-(sum by (__name__, job) (g) or on(__name__) sum by (__name__, job) (h))",
    // Dropping the metric name of a series that has a label without a name.
    "histogram_quantiles(h, \"\", 0.5, 0.9)",
    "-histogram_quantiles(h, \"\", 0.5)",
    "start_timestamp(histogram_quantiles(h, \"\", 0.5))",
    // Copies of histograms with custom buckets have no zero bucket.
    "-(nhcb * Inf)",
    "irate((nhcb * Inf)[2m:30s])",
    // An average whose sum overflows.
    "avg(rate(hi[2m]) or label_replace(rate(hi[2m]) / 0, \"inst\", \"x\", \"\", \"\"))",
    "avg by () (rate(hi[2m]) / on(job) group_right(inst) fill(0) mixed)",
];

#[test]
fn classic_regression_queries_match_go() {
    oracle_bin_ready();
    let mut tally = Tally::default();
    let queries = regression_cases(CLASSIC_REGRESSION_QUERIES);
    let mut rng = Rng::new(0xC1A5);
    for d in 0..3 {
        let mut series = gen_dataset(&mut rng);
        series.extend(gen_extended_series(&mut rng));
        let label = format!("classic-regression[ds{d}]");
        run_differential_on(&["prometheus"], &label, &series, &queries, &mut tally);
    }
    assert_eq!(3 * queries.len(), tally.cases);
    assert_no_failures(&tally);
}

/// Whether a histogram after a gap gets a detected reset hint depends on whether the window before
/// the gap ends exactly at a sample.
#[test]
fn reset_hints_after_a_gap_match_go() {
    oracle_bin_ready();
    let new = |name: &str, float: bool, samples: &[(i64, u64, u32)]| {
        let mut s = GenSeries::new(&[("__name__", name)]);
        s.hists = samples
            .iter()
            .map(|&(t, zero_count, hint)| GenHist {
                t,
                zero_threshold: 0.001,
                zero_count,
                sum: zero_count as f64,
                hint,
                float,
                ..Default::default()
            })
            .collect();
        s
    };
    let mut series = Vec::new();
    for (kind, float) in [("int", false), ("float", true)] {
        for first in [110_000, 120_000, 125_000, 150_000] {
            let samples = [
                (first, 1, 0),
                (165_000, 2, 0),
                (180_000, 1, 1),
                (240_000, 3, 0),
            ];
            series.push(new(&format!("{kind}_{first}"), float, &samples));
        }
    }
    let exprs: Vec<_> = series
        .iter()
        .flat_map(|s| {
            let name = &s.labels[0].1;
            ["sum_over_time", "avg_over_time", "rate", "last_over_time"]
                .into_iter()
                .flat_map(move |f| {
                    ["30s", "1m", "90s"]
                        .map(|range| format!("histogram_count({f}({name}[{range}]))"))
                })
        })
        .collect();
    let queries = regression_cases(&exprs.iter().map(String::as_str).collect::<Vec<_>>());
    let mut tally = Tally::default();
    run_differential("reset-hints", &series, &queries, &mut tally);
    assert_eq!(queries.len(), tally.cases);
    assert_no_failures(&tally);
}

/// A small Go map iterates in insertion order from a random start. All these orders of the groups
/// give one result here, and the order of their labels gives another one.
#[test]
fn map_ordered_groups_keep_the_input_order_like_go() {
    oracle_bin_ready();
    let new = |name: &str, i: usize, group: &str, v: f64| {
        let i = i.to_string();
        let mut s = GenSeries::new(&[("__name__", name), ("a", &i), ("group", group)]);
        s.floats = (0..=5).map(|step| (step * 60_000, v.to_bits())).collect();
        s
    };
    let values = [4.0, 12.25, 30.25, 20.25, 6.25, 6.25, 1.0, 2.25, 20.25, 0.0];
    let mut series: Vec<_> = (0..10).map(|i| new("m", i, "a", values[i])).collect();
    let groups = ["a", "b", "c", "d", "e", "g", "f", "h"];
    let values = [1.0, 1.0, 1.0, 1.0, 2.0, 2.0, 1.0, 1.0];
    series.extend((0..8).map(|i| new("n", i, groups[i], values[i])));
    let queries = regression_cases(&[
        "stddev(count_values(\"v\", m))",
        "stddev(topk by (group) (1, n))",
        "stddev(bottomk by (group) (1, n))",
    ]);
    let mut tally = Tally::default();
    run_differential("map-ordered-groups", &series, &queries, &mut tally);
    assert_eq!(queries.len(), tally.cases);
    assert_no_failures(&tally);
}

#[test]
fn fuzz_mqe_extended_syntax_vs_go() {
    run_fuzz_on(&MQE_ENGINES, true, "extended", 0xE87, 4, 80);
}

#[test]
fn fuzz_classic_extended_syntax_vs_go() {
    run_fuzz_on(&["prometheus"], true, "classic-extended", 0xE87, 4, 80);
}

#[test]
fn fuzz_promql_seeds_that_found_classic_engine_bugs() {
    for seed in [100662, 100675, 101234, 101442, 101806, 101815, 200007] {
        run_fuzz(&format!("sweep{seed}"), seed, 3, 80);
    }
}

#[test]
fn fuzz_promql_exploratory_sweep() {
    let n: u64 = std::env::var("W5_SWEEP")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let base: u64 = std::env::var("W5_SWEEP_BASE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1000);
    let extended = std::env::var("W5_SWEEP_EXTENDED").is_ok_and(|v| v == "1");
    let engines: &[&str] = match std::env::var("W5_SWEEP_ENGINES").as_deref() {
        Ok("mqe") => &MQE_ENGINES,
        Ok("prometheus") => &["prometheus"],
        _ => &ALL_ENGINES,
    };
    let mut failures = Vec::new();
    for i in 0..n {
        let seed = base + i;
        let r = std::panic::catch_unwind(|| {
            run_fuzz_on(engines, extended, &format!("sweep{seed}"), seed, 3, 80)
        });
        if let Err(e) = r {
            let msg = e.downcast_ref::<String>().cloned().unwrap_or_default();
            failures.push(msg);
        }
    }
    if !failures.is_empty() {
        panic!("{}", failures.join("\n"));
    }
}

#[test]
fn fuzz_promql_classic_vs_mqe_vs_go_seed_c() {
    run_fuzz("seed_c", 0xC0FFEE, 4, 80);
}

fn math_values(rng: &mut Rng, n: usize) -> Vec<u64> {
    let mut out = Vec::new();
    let sp = specials();
    let pi = std::f64::consts::PI;
    while out.len() < n {
        let v = match rng.below(14) {
            0 => rng.range(-20, 20) as f64,
            1 => rng.range(-40, 40) as f64 / 2.0,
            2 => (rng.next_u64() as f64 / u64::MAX as f64 - 0.5) * 20.0,
            3 => (rng.next_u64() as f64 / u64::MAX as f64 - 0.5) * 2000.0,
            4 => (rng.next_u64() as f64 / u64::MAX as f64 - 0.5) * 2.0,
            5 => (rng.next_u64() as f64 / u64::MAX as f64) * 1500.0 - 750.0,
            6 => (rng.range(-8, 8) as f64) * pi / 2.0,
            7 => (rng.range(-8, 8) as f64) * pi / 2.0 + 1e-9,
            8 => f64::from_bits(rng.next_u64()),
            9 => rng.range(1, 1_000_000) as f64 * 1e-6,
            10 => (rng.next_u64() as f64 / u64::MAX as f64) * 1e15,
            11 => (rng.next_u64() as f64 / u64::MAX as f64 - 0.5) * 1e300,
            12 => f64::from_bits(*rng.pick(&sp)),
            _ => 2f64.powi(rng.range(-60, 60) as i32),
        };
        out.push(v.to_bits());
    }
    out
}

fn math_series(rng: &mut Rng, name: &str, n: usize) -> GenSeries {
    let mut s = GenSeries::new(&[("__name__", name), ("k", "1")]);
    for (i, bits) in math_values(rng, n).into_iter().enumerate() {
        s.floats.push((i as i64 * 1000, bits));
    }
    s
}

#[test]
fn fuzz_promql_math_functions_bit_exact() {
    oracle_bin_ready();
    oracle_answers_prom_query_exact();
    let mut tally = Tally::default();
    let mut expected_cases = 0usize;
    for round in 0..3u64 {
        let mut rng = Rng::new(0x3A7C_u64 ^ round.wrapping_mul(0x1234_5678_9ABC));
        let n = 400usize;
        let series = vec![math_series(&mut rng, "m", n), math_series(&mut rng, "n", n)];
        let end = (n as i64 - 1) * 1000;
        let mut queries = Vec::new();
        let unary = [
            "abs", "ceil", "floor", "exp", "sqrt", "ln", "log2", "log10", "sin", "cos", "tan",
            "asin", "acos", "atan", "sinh", "cosh", "tanh", "asinh", "acosh", "atanh", "deg",
            "rad", "sgn", "round",
        ];
        for f in unary {
            queries.push(format!("{f}(m)"));
        }
        for op in ["^", "atan2", "%", "+", "-", "*", "/"] {
            queries.push(format!("m {op} ignoring(__name__) n"));
        }
        queries.push("round(m, 0.1)".into());
        queries.push("round(m, 7)".into());
        queries.push("clamp(m, -5, 5)".into());
        queries.push("m ^ 0.5".into());
        queries.push("m ^ 2".into());
        queries.push("2 ^ m".into());
        queries.push("m ^ -1.5".into());
        expected_cases += queries.len();
        for q in queries {
            let q = Q {
                expr: q,
                start_ms: 0,
                end_ms: end,
                step_ms: 1000,
                instant: false,
                delayed: false,
            };
            run_differential(&format!("math[r{round}]"), &series, &[q], &mut tally);
        }
    }
    TOTAL_PROMQL_CASES.fetch_add(tally.cases, Ordering::SeqCst);
    eprintln!(
        "math: cases={} failures={}",
        tally.cases,
        tally.failures.len()
    );
    assert!(expected_cases > 0);
    assert_eq!(
        expected_cases, tally.cases,
        "math: every query must be compared against Go"
    );
    if !tally.failures.is_empty() {
        let shown: Vec<_> = tally.failures.iter().take(40).cloned().collect();
        panic!(
            "{} divergence(s) in math:\n{}",
            tally.failures.len(),
            shown.join("\n")
        );
    }
}
#[test]
fn fuzz_promql_parse_errors_vs_go() {
    let n: u64 = std::env::var("W5_PARSE_SWEEP")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(2);
    let base: u64 = std::env::var("W5_PARSE_BASE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(1);
    let mut failures = Vec::new();
    let mut errors = 0usize;
    for seed in base..base + n {
        let mut rng = Rng::new(seed);
        let queries: Vec<Q> = gen_queries(&mut rng, 400)
            .into_iter()
            .map(|mut q| {
                q.expr = mutate_tokens(&mut rng, &q.expr);
                q
            })
            .collect();
        let (e, f) = parse_differences(&queries);
        errors += e;
        failures.extend(f);
    }
    eprintln!("parse: errors={errors} failures={}", failures.len());
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// yacc reports the error of a rule before the lexer error of the next token if it reduces the rule
/// without a lookahead, so pair every such rule with the lexer errors that can follow it.
#[test]
fn fuzz_promql_parse_error_order_vs_go() {
    let rules = [
        "foo @ 1 @ 2",
        "foo @ 1 @ end()",
        "foo[5m] @ 1 @ 2",
        "foo[5m:1m] @ 1 @ start()",
        "sum(foo) @ 1",
        "sum(foo) @ start()",
        "foo @ Inf",
        "foo @ 1e40",
        "foo offset 5m offset 5m",
        "foo offset 5m offset -5m",
        "foo offset 5m offset step()",
        "foo offset 5m offset (1m + 1m)",
        "foo offset 5m offset (5m)",
        "foo offset 5m offset -(5m)",
        "foo offset 5m offset min(1m, 2m)",
        "foo offset (5m)",
        "foo offset (5m) + 1m",
        "foo offset (5m) * 2",
        "foo offset (5m) + bar",
        "foo offset -(5m) + 1m",
        "foo offset 5m + 1m",
        "foo offset step() + 1m",
        "foo offset min_of(1m, 2m) + 1m",
        "foo offset -step() * 2",
        "foo offset 5m offset (1m) + 2m",
        "foo offset (99999999999999y)",
        "foo offset -(99999999999999y)",
        "foo[5m] offset (5m)",
        "foo[5m:1m] offset (5m) - 1m",
        "foo[(5m) + 1m]",
        "foo[-(5m)]",
        "foo[5m + step()]",
        "foo[2^2]",
        "foo[2^-2:1m]",
        "foo offset 5m offset min_of(1m, 2m)",
        "foo offset 5m offset max_of(step(), range())",
        "foo offset 5m offset -step()",
        "sum(foo) offset 5m",
        "foo offset 99999999999999y",
        "foo offset -99999999999999y",
        "sum(foo)[5m]",
        "foo @ 1 [5m]",
        "foo offset 1m [5m]",
        "foo[0m]",
        "foo[-5m]",
        "foo[0]",
        "foo[5m:0m]",
        "foo[5m / 0]",
        "foo[5m % 0]",
        "foo[1m:5m / 0]",
        "foo[(5m / 0)]",
        "foo[99999999999999y]",
        "foo anchored smoothed",
        "foo[5m] smoothed anchored",
        "sum(foo) anchored",
        "sum(foo) smoothed",
        "foo[5m:1m] anchored",
        "foo[5m:1m] smoothed",
        "sum(foo, foo)",
        "sum by (x) (foo, foo)",
        "sum(foo, foo) by (x)",
        "sum()",
        "sum by (x) ()",
        "sum() by (x)",
        "topk(foo)",
        "topk without (x) (foo)",
        "topk(foo) without (x)",
        "sum by (\"\") (foo)",
        "sum(foo) by (\"\")",
        "sum by (x, \"\"",
        "sum(foo,)",
        "sum by (x) (foo,)",
        "nope(foo)",
        "nope()",
        "abs(foo,)",
        "step(foo)",
        "foo + on(\"\") bar",
        "foo + ignoring(\"\")",
        "foo + on(x) group_left(\"\")",
        "foo + fill(99999999999999y)",
        "foo + fill(-99999999999999y)",
        "foo{x=~\"(\"",
        "foo{x=~\"(\"}",
        "foo{\"a\", \"b\"}",
        "foo{x + \"a\"",
        "\"\\z\"",
        "{\"\\z\"",
        "{}",
        "foo{__name__=\"bar\"}",
        "99999999999999y",
        "0x",
        "1e",
        "0x1f",
        "0x1_f",
        "0xfffffffffffffffff",
        "0b101",
        "0b12",
        "0o17",
        "0o18",
        "017",
        "09",
        "1_000",
        "1__0",
        "1_",
        "1_000.5",
        "99999999999999999999",
        "1e999",
        "1.5e-3",
        ".5",
        "1.",
        "sum by (\"a\\u0301\\x01\") (foo)",
        "foo{\"\\x01\"=\"\\u200b\"}",
        "-\"a\"",
        "-foo[5m]",
        "1 and 2",
        "foo and bool bar",
        "foo + bool bar",
        "foo + on(x) 1",
        "1 + on(x) foo",
        "foo and on(x) group_left bar",
        "foo + on(x) group_left(x) bar",
    ];
    let followers = [
        "",
        ")",
        "]",
        "}",
        " )",
        " ]",
        " $",
        " \"x",
        " 'x",
        " 5mm",
        " \u{1}",
        " \u{a0}",
        " \u{200b}",
        " \\",
        " \"\\z\"",
        " ~",
        " !",
        " ;",
        " a:b:$",
        " by )",
        " + )",
        ", )",
        " @ )",
        " offset )",
        " [ )",
        " [5m )",
        " [5m] )",
        " foo",
        " 1",
        " (",
        " {",
        " [",
    ];
    let mut exprs = Vec::new();
    for rule in rules {
        for follower in followers {
            for prefix in ["", "(", "abs(", "sum(", "foo + "] {
                exprs.push(format!("{prefix}{rule}{follower}"));
            }
        }
    }
    let queries: Vec<Q> = exprs
        .into_iter()
        .map(|expr| Q {
            expr,
            start_ms: 0,
            end_ms: 0,
            step_ms: 60_000,
            instant: true,
            delayed: false,
        })
        .collect();
    let (errors, failures) = parse_differences(&queries);
    eprintln!("parse order: errors={errors} failures={}", failures.len());
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

/// The number of queries that Go rejects, and the queries where the Rust result is different.
fn parse_differences(queries: &[Q]) -> (usize, Vec<String>) {
    let parser = mimir_promql::new_parser(mimir_promql::Options {
        enable_unquoted_utf8_names: true,
        ..mimir_promql::promqlext::new_promql_parser_options()
    });
    let mut errors = 0;
    let mut failures = Vec::new();
    for (q, go) in queries.iter().zip(go_parse_results(queries)) {
        errors += usize::from(go.is_err());
        let rust = match mimir_promql::Parser::parse_expr(&parser, &q.expr) {
            (_, Err(e)) => Err(e.to_string()),
            (expr, Ok(())) => Ok(expr.map(|e| e.to_string()).unwrap_or_default()),
        };
        if rust != go {
            failures.push(format!(
                "PARSE DIVERGENCE {:?}\n rust={rust:?}\n go  ={go:?}",
                q.expr
            ));
        }
    }
    (errors, failures)
}

/// The printed expression, or the error, that Go's parser returns.
fn go_parse_results(queries: &[Q]) -> Vec<Result<String, String>> {
    let request = json!({"queries": queries.iter().map(Q::oracle_json).collect::<Vec<_>>()});
    let resp: Json = invoke_oracle("prom-parser-check", &request).expect("go parser oracle");
    let results = resp["results"].as_array().expect("results");
    assert_eq!(queries.len(), results.len());
    results
        .iter()
        .map(|r| {
            let text = |v: &Json| v.as_str().unwrap_or_default().to_string();
            if r["type"] == "ok" {
                Ok(text(&r["string"]["f"]))
            } else {
                Err(text(&r["error"]))
            }
        })
        .collect()
}

fn mutate_tokens(rng: &mut Rng, expr: &str) -> String {
    let mut tokens: Vec<String> = Vec::new();
    for c in expr.chars() {
        let word = |c: char| c.is_alphanumeric() || c == '_' || c == '.';
        match tokens.last_mut() {
            Some(t) if word(c) && t.chars().all(word) => t.push(c),
            _ => tokens.push(c.to_string()),
        }
    }
    let extra = [
        "(",
        ")",
        "[",
        "]",
        "{",
        "}",
        ",",
        "+",
        "by",
        "on",
        "foo",
        "1",
        "5m",
        "\"s\"",
        "@",
        "offset",
        ":",
        "=",
        "=~",
        "bool",
        "group_left",
        "sum",
        "rate",
        "-",
        "and",
        "start",
    ];
    for _ in 0..rng.range(1, 2) {
        let i = rng.below(tokens.len() as u64) as usize;
        match rng.below(4) {
            0 if tokens.len() > 1 => {
                tokens.remove(i);
            }
            1 => {
                let t = format!(" {} ", rng.pick(&extra));
                tokens.insert(i, t);
            }
            2 => tokens[i] = format!(" {} ", rng.pick(&extra)),
            _ => tokens.truncate(i.max(1)),
        }
    }
    tokens.concat()
}

#[test]
fn fuzz_promql_float_text_vs_go() {
    oracle_bin_ready();
    let mut rng = Rng::new(0xF10A7);
    let instant = |expr: String| Q {
        expr,
        start_ms: 0,
        end_ms: 0,
        step_ms: 60_000,
        instant: true,
        delayed: false,
    };
    // Few significant bits below the last shortest decimal digit: many of them are exact ties.
    let values: Vec<f64> = (0..20_000)
        .map(|i| match i % 4 {
            0 => (rng.next_u64() >> 11) as f64 / 2f64.powi(rng.range(1, 12) as i32),
            1 => (rng.next_u64() >> 11) as f64 * 2f64.powi(rng.range(1, 30) as i32),
            2 => {
                (rng.next_u64() >> rng.range(11, 62)) as f64 * 2f64.powi(rng.range(-90, 90) as i32)
            }
            _ => f64::from_bits(rng.next_u64() >> 1),
        })
        .filter(|v| v.is_finite())
        .collect();
    let mut failures = Vec::new();
    for (chunk, values) in values.chunks(1000).enumerate() {
        let series: Vec<GenSeries> = values
            .iter()
            .enumerate()
            .map(|(i, v)| {
                let mut s = GenSeries::new(&[("__name__", "m"), ("id", &i.to_string())]);
                s.floats = vec![(0, v.to_bits())];
                s
            })
            .collect();
        let q = instant("count_values by (id) (\"v\", m)".into());
        let go = canonicalise(
            go_results("prometheus", &series, std::slice::from_ref(&q)).remove(0),
            &Order::None { info: false },
        );
        let rust = canonicalise(rust_prom_result(&q, &series), &Order::None { info: false });
        if rust != go {
            failures.push(format!("chunk {chunk}\n{}", describe_diff(&rust, &go)));
        }
        let literals: Vec<Q> = values.iter().map(|v| instant(format!("{v:e}"))).collect();
        failures.extend(parse_differences(&literals).1);
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn fuzz_promql_classic_sort_order_vs_go() {
    oracle_bin_ready();
    let mut rng = Rng::new(0x50F7);
    let names = [
        "",
        "a",
        "b",
        "a1",
        "a01",
        "a2",
        "a10",
        "1",
        "01",
        "10",
        "2b",
        "02b",
        "b-1",
        "b-",
        "é1",
        "é10",
        "99999999999999999999",
        "99999999999999999998",
        "a1b",
        "a1b2",
    ];
    let values = [
        f64::NAN,
        0.0,
        -0.0,
        1.0,
        1.0,
        2.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
    ];
    let mut failures = Vec::new();
    for round in 0..40 {
        let count = *rng.pick(&[2i64, 5, 12, 13, 30, 60, 120]);
        let mut series: Vec<GenSeries> = (0..count)
            .map(|i| {
                let id = i.to_string();
                let mut pairs = vec![("__name__", "m"), ("id", id.as_str())];
                for label in ["x", "y"] {
                    let v = *rng.pick(&names);
                    if !v.is_empty() {
                        pairs.push((label, v));
                    }
                }
                let mut s = GenSeries::new(&pairs);
                s.floats = (0..20)
                    .map(|j| (j * 1000, rng.pick(&values).to_bits()))
                    .collect();
                s
            })
            .collect();
        series.sort_by_cached_key(GenSeries::rust_labels);
        let queries: Vec<Q> = [
            "sort(m)",
            "sort_desc(m)",
            "sort_by_label(m, \"x\")",
            "sort_by_label_desc(m, \"x\")",
            "sort_by_label(m, \"y\", \"x\")",
            "sort_by_label_desc(m, \"y\", \"x\")",
            "quantile(0.5, m)",
            "quantile_over_time(0.4, m[20s])",
            "topk(3, m)",
            "bottomk(3, m)",
        ]
        .iter()
        .map(|e| Q {
            expr: (*e).to_string(),
            start_ms: 19_000,
            end_ms: 19_000,
            step_ms: 60_000,
            instant: true,
            delayed: false,
        })
        .collect();
        let go = go_results("prometheus", &series, &queries);
        for (q, go) in queries.iter().zip(go) {
            let go = canonicalise(go, &q.order());
            let rust = canonicalise(rust_prom_result(q, &series), &q.order());
            if rust != go {
                failures.push(format!(
                    "round {round} n={count} {}\n{}",
                    q.expr,
                    describe_diff(&rust, &go)
                ));
            }
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

// ===========================================================================
// Query-frontend differential fuzz: unsharded direct vs sharded + split + cached
// ===========================================================================

use mimir_cache::InstrumentedMockCache;
use mimir_frontend::querymiddleware::codec::Codec;
use mimir_frontend::querymiddleware::limits::MockLimits;
use mimir_frontend::querymiddleware::roundtrip::{
    Config as FeConfig, MiddlewareError, RoundTripper,
};
use mimir_frontend::querymiddleware::tripperware::TripperwareBuilder;
use mimir_proto::compat::LabelAdapter;
use mimir_proto::cortexpb::{self, FloatHistogramPair, FloatSample};
use mimir_proto::queryrangepb::{PrometheusData, PrometheusResponse, SampleStream};

static TOTAL_FRONTEND_CASES: AtomicUsize = AtomicUsize::new(0);
const SHARD_LABEL: &str = "__query_shard__";

struct ShardedStore {
    series: Arc<Vec<GenSeries>>,
}

struct ShardedQuerier {
    series: Arc<Vec<GenSeries>>,
}

impl mimir_promql::engine::Queryable for ShardedStore {
    fn querier(
        &self,
        _mint: i64,
        _maxt: i64,
    ) -> Result<Box<dyn mimir_promql::engine::Querier>, String> {
        Ok(Box::new(ShardedQuerier {
            series: self.series.clone(),
        }))
    }
}

impl mimir_promql::engine::Querier for ShardedQuerier {
    fn select(
        &self,
        _sort: bool,
        matchers: &[mimir_tsdb::matcher::LabelMatcher],
    ) -> Box<dyn mimir_promql::engine::storage::SeriesSet> {
        use mimir_promql::engine::{StorageSample, StorageSeries, StorageSeriesTrait};
        let mut shard: Option<(u64, u64)> = None;
        let mut rest = Vec::new();
        for m in matchers {
            if m.name == SHARD_LABEL {
                let (idx, count) =
                    mimir_frontend::querymiddleware::querysharding::parse_shard_id_label_value(
                        &m.value,
                    )
                    .expect("valid shard selector");
                shard = Some((idx, count));
            } else {
                rest.push(m);
            }
        }
        let mut out: Vec<Box<dyn StorageSeriesTrait>> = Vec::new();
        for s in self.series.iter() {
            let labels = s.rust_labels();
            if !rest.iter().all(|m| m.matches(labels.get(&m.name))) {
                continue;
            }
            if let Some((idx, count)) = shard {
                if labels.hash() % count != idx {
                    continue;
                }
            }
            let mut samples: Vec<StorageSample> = Vec::new();
            for &(t, bits) in &s.floats {
                samples.push(StorageSample {
                    t,
                    st: 0,
                    f: f64::from_bits(bits),
                    h: None,
                    fh: None,
                });
            }
            for h in &s.hists {
                samples.push(StorageSample {
                    t: h.t,
                    st: 0,
                    f: 0.0,
                    h: None,
                    fh: Some(h.to_float_histogram()),
                });
            }
            samples.sort_by_key(|x| x.t);
            out.push(Box::new(StorageSeries::new(labels, samples)));
        }
        out.sort_by(|a, b| a.labels().cmp(b.labels()));
        Box::new(mimir_promql::engine::storage::VecSeriesSet::new(out))
    }
}

fn fe_proto_hist(h: &FloatHistogram) -> cortexpb::FloatHistogram {
    let span = |s: &HistogramSpan| cortexpb::BucketSpan {
        offset: s.offset,
        length: s.length,
    };
    cortexpb::FloatHistogram {
        counter_reset_hint: h.counter_reset_hint as u32,
        schema: h.schema,
        zero_threshold: h.zero_threshold,
        zero_count: h.zero_count,
        count: h.count,
        sum: h.sum,
        positive_spans: h.positive_spans.iter().map(span).collect(),
        negative_spans: h.negative_spans.iter().map(span).collect(),
        positive_buckets: h.positive_buckets.clone(),
        negative_buckets: h.negative_buckets.clone(),
        custom_values: h.custom_values.clone(),
    }
}

fn fe_labels(l: &Labels) -> Vec<LabelAdapter> {
    l.to_vec()
        .into_iter()
        .map(|l| LabelAdapter::new(l.name, l.value))
        .collect()
}

fn fe_params(req: &http::Request<Vec<u8>>) -> std::collections::HashMap<String, String> {
    let mut out = std::collections::HashMap::new();
    if let Some(q) = req.uri().query() {
        for (k, v) in url::form_urlencoded::parse(q.as_bytes()) {
            out.insert(k.into_owned(), v.into_owned());
        }
    }
    for (k, v) in url::form_urlencoded::parse(req.body()) {
        out.insert(k.into_owned(), v.into_owned());
    }
    out
}

fn fe_ms(v: &str) -> i64 {
    (v.parse::<f64>().expect("numeric timestamp") * 1000.0).round() as i64
}

fn fe_json_error(status: u16, kind: &str, msg: &str) -> http::Response<Vec<u8>> {
    http::Response::builder()
        .status(status)
        .header("content-type", "application/json")
        .body(
            serde_json::to_vec(&json!({"status": "error", "errorType": kind, "error": msg}))
                .unwrap(),
        )
        .unwrap()
}

/// Downstream "querier": evaluates the (possibly shard-selected) query with the classic engine.
fn fe_downstream(series: Arc<Vec<GenSeries>>, calls: Arc<AtomicUsize>) -> Arc<dyn RoundTripper> {
    Arc::new(
        move |req: &http::Request<Vec<u8>>| -> Result<http::Response<Vec<u8>>, MiddlewareError> {
            use mimir_promql::engine::{Engine, EngineOpts, Value};
            calls.fetch_add(1, Ordering::SeqCst);
            let p = fe_params(req);
            let query = p.get("query").cloned().unwrap_or_default();
            let engine = Engine::new(EngineOpts {
                max_samples: 10_000_000,
                timeout: Duration::from_secs(100),
                lookback_delta: Duration::from_secs(300),
                enable_at_modifier: true,
                enable_negative_offset: true,
                enable_experimental_functions: true,
                enable_binop_fill_modifiers: true,
                enable_unquoted_utf8_names: true,
                enable_delayed_name_removal: false,
                no_step_subquery_interval_fn: Arc::new(|_| 60_000),
                ..EngineOpts::default()
            });
            let store = Arc::new(ShardedStore {
                series: series.clone(),
            });
            let is_range = req.uri().path().ends_with("query_range");
            let built = if is_range {
                engine.new_range_query(
                    store,
                    None,
                    &query,
                    fe_ms(&p["start"]),
                    fe_ms(&p["end"]),
                    (p["step"].parse::<f64>().unwrap() * 1000.0) as i64,
                )
            } else {
                engine.new_instant_query(store, None, &query, fe_ms(&p["time"]))
            };
            let q = match built {
                Ok(q) => q,
                Err(e) => return Ok(fe_json_error(400, "bad_data", &e.to_string())),
            };
            let mut result = q.exec();
            q.close();
            if let Some(e) = result.error {
                return Ok(fe_json_error(422, "execution", &e.to_string()));
            }
            let value = result.value.take().expect("value");
            let (result_type, streams) = match value {
                Value::Vector(v) => (
                    "vector",
                    v.into_iter()
                        .map(|s| {
                            let mut st = SampleStream {
                                labels: fe_labels(&s.metric),
                                ..Default::default()
                            };
                            match s.h {
                                Some(h) => st.histograms.push(FloatHistogramPair {
                                    timestamp_ms: s.t,
                                    histogram: Some(fe_proto_hist(&h)),
                                }),
                                None => st.samples.push(FloatSample {
                                    timestamp_ms: s.t,
                                    value: s.f,
                                }),
                            }
                            st
                        })
                        .collect::<Vec<_>>(),
                ),
                Value::Matrix(m) => (
                    "matrix",
                    m.into_iter()
                        .map(|s| SampleStream {
                            labels: fe_labels(&s.metric),
                            samples: s
                                .floats
                                .iter()
                                .map(|p| FloatSample {
                                    timestamp_ms: p.t,
                                    value: p.f,
                                })
                                .collect(),
                            histograms: s
                                .histograms
                                .iter()
                                .map(|p| FloatHistogramPair {
                                    timestamp_ms: p.t,
                                    histogram: Some(fe_proto_hist(&p.h)),
                                })
                                .collect(),
                        })
                        .collect(),
                ),
                Value::Scalar(s) => (
                    "scalar",
                    vec![SampleStream {
                        samples: vec![FloatSample {
                            timestamp_ms: s.t,
                            value: s.v,
                        }],
                        ..Default::default()
                    }],
                ),
                Value::String(_) => {
                    return Ok(fe_json_error(
                        400,
                        "bad_data",
                        "string results are not supported by the harness",
                    ))
                }
            };
            let (warnings, infos) = result.warnings.as_strings(&query, 0, 0);
            let body = mimir_frontend::querymiddleware::codec_protobuf::encode_query_response(
                &PrometheusResponse {
                    status: "success".into(),
                    data: Some(PrometheusData {
                        result_type: result_type.into(),
                        result: streams,
                    }),
                    warnings,
                    infos,
                    ..Default::default()
                },
            )
            .map_err(MiddlewareError::internal)?;
            Ok(http::Response::builder()
                .header(
                    "content-type",
                    mimir_frontend::querymiddleware::codec_protobuf::PROTOBUF_CONTENT_TYPE,
                )
                .body(body)
                .unwrap())
        },
    )
}

#[derive(Clone)]
struct FeCase {
    expr: String,
    range: Option<(i64, i64, i64)>,
    instant_t: i64,
    no_store: bool,
    exact: bool,
}

fn fe_request(case: &FeCase, range_override: Option<(i64, i64, i64)>) -> http::Request<Vec<u8>> {
    let sec = |ms: i64| format!("{}", ms as f64 / 1000.0);
    let mut b = http::Request::builder()
        .header("X-Scope-OrgID", "tenant-a")
        .header("Accept", "application/json");
    if case.no_store {
        b = b.header("Cache-Control", "no-store");
    }
    let q = url::form_urlencoded::byte_serialize(case.expr.as_bytes()).collect::<String>();
    let uri = match range_override.or(case.range) {
        Some((s, e, st)) => format!(
            "/prometheus/api/v1/query_range?query={q}&start={}&end={}&step={}",
            sec(s),
            sec(e),
            sec(st)
        ),
        None => format!(
            "/prometheus/api/v1/query?query={q}&time={}",
            sec(case.instant_t)
        ),
    };
    b.uri(uri).body(Vec::new()).unwrap()
}

fn fe_limits(sharded: bool) -> Arc<MockLimits> {
    Arc::new(MockLimits {
        total_shards: if sharded { 4 } else { 0 },
        max_query_parallelism: 8,
        results_cache_ttl: Duration::from_secs(3600),
        results_cache_out_of_order_window_ttl: Duration::from_secs(3600),
        enabled_promql_experimental_functions: vec!["all".into()],
        enabled_promql_binop_fill_modifiers: vec!["all".into()],
        ..Default::default()
    })
}

fn fe_tripperware(
    sharded: bool,
    series: Arc<Vec<GenSeries>>,
    calls: Arc<AtomicUsize>,
    cache: Option<Arc<InstrumentedMockCache>>,
) -> (
    Arc<dyn RoundTripper>,
    Arc<parking_lot::Mutex<mimir_frontend::querymiddleware::querysharding::QueryShardingCounters>>,
) {
    let config = FeConfig {
        split_queries_by_interval: if sharded {
            Duration::from_secs(150)
        } else {
            Duration::ZERO
        },
        cache_results: sharded && cache.is_some(),
        sharded_queries: sharded,
        engine: mimir_frontend::querymiddleware::roundtrip::EngineOptions {
            mimir_query_engine: fe_engine() == "mimir",
            ..Default::default()
        },
        ..Default::default()
    };
    let mut b = TripperwareBuilder::new(
        config,
        fe_limits(sharded),
        Codec::new(
            Duration::from_secs(300),
            mimir_frontend::querymiddleware::codec::FORMAT_PROTOBUF,
            &[],
        ),
    );
    if let Some(c) = cache {
        b = b.with_cache(Some(c));
    }
    let counters = b.sharding_counters.clone();
    let rt = b.build()(fe_downstream(series, calls));
    (rt, counters)
}

type FeOutcome = Result<(u16, Vec<u8>), String>;

fn fe_do(rt: &Arc<dyn RoundTripper>, req: &http::Request<Vec<u8>>) -> FeOutcome {
    match rt.round_trip(req) {
        Ok(resp) => Ok((resp.status().as_u16(), resp.body().clone())),
        Err(e) => {
            let e =
                e.into_api_error(mimir_frontend::querymiddleware::roundtrip::APIErrorType::None);
            Err(format!("{}: {}", e.error_type.as_str(), e.message))
        }
    }
}

fn fe_num_eq(a: &str, b: &str) -> bool {
    if a == b {
        return true;
    }
    let (Ok(x), Ok(y)) = (a.parse::<f64>(), b.parse::<f64>()) else {
        return false;
    };
    if x.is_nan() && y.is_nan() {
        return true;
    }
    if x.is_infinite() || y.is_infinite() {
        return x == y;
    }
    (x - y).abs() <= 1e-9 * x.abs().max(y.abs()).max(1.0)
}

/// Sharded responses drop the "(line:col)" suffix of annotations because the positions refer to the
/// rewritten query; the direct response keeps them.
fn fe_strip_positions(mut v: Json) -> Json {
    for key in ["warnings", "infos"] {
        if let Some(Json::Array(items)) = v.get_mut(key) {
            for item in items.iter_mut() {
                if let Json::String(s) = item {
                    if let Some(idx) = s.rfind(" (") {
                        if s.ends_with(')')
                            && s[idx + 2..s.len() - 1]
                                .split(':')
                                .all(|p| p.chars().all(|c| c.is_ascii_digit()))
                        {
                            s.truncate(idx);
                        }
                    }
                }
            }
            // Which operand pair triggers a counter-reset collision depends on how sharding partitions the series.
            items.retain(|i| {
                !i.as_str()
                    .is_some_and(|s| s.contains("conflicting counter resets"))
            });
            items.sort_by_key(|i| i.to_string());
            items.dedup();
            if items.is_empty() {
                if let Some(obj) = v.as_object_mut() {
                    obj.remove(key);
                }
            }
        }
    }
    v
}

fn fe_sorted(v: &Json) -> Json {
    match v {
        Json::Array(items) => {
            let mut items: Vec<Json> = items.iter().map(fe_sorted).collect();
            if items.iter().all(|i| i.get("metric").is_some()) {
                items.sort_by_key(|i| i["metric"].to_string());
            }
            Json::Array(items)
        }
        Json::Object(m) => Json::Object(m.iter().map(|(k, v)| (k.clone(), fe_sorted(v))).collect()),
        other => other.clone(),
    }
}

fn fe_json_eq(a: &Json, b: &Json, approx: bool) -> bool {
    match (a, b) {
        (Json::String(x), Json::String(y)) => {
            // Sharding reorders the operands of min/max/sum, so the sign of a zero result is unspecified.
            let norm = |s: &str| {
                if s == "-0" {
                    "0".to_string()
                } else {
                    s.to_string()
                }
            };
            let (x, y) = (norm(x), norm(y));
            if approx {
                fe_num_eq(&x, &y)
            } else {
                x == y
            }
        }
        (Json::Array(x), Json::Array(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| fe_json_eq(p, q, approx))
        }
        (Json::Object(x), Json::Object(y)) => {
            x.len() == y.len()
                && x.iter()
                    .all(|(k, v)| y.get(k).is_some_and(|w| fe_json_eq(v, w, approx)))
        }
        _ => a == b,
    }
}

/// Returns None when equal, otherwise a description of the divergence.
fn fe_compare(want: &FeOutcome, got: &FeOutcome, exact: bool, ordered: bool) -> Option<String> {
    match (want, got) {
        (Ok((ws, wb)), Ok((gs, gb))) => {
            if ws != gs {
                return Some(format!(
                    "status {ws} != {gs}: want={} got={}",
                    String::from_utf8_lossy(wb),
                    String::from_utf8_lossy(gb)
                ));
            }
            if exact && wb == gb {
                return None;
            }
            let (Ok(wj), Ok(gj)) = (
                serde_json::from_slice::<Json>(wb),
                serde_json::from_slice::<Json>(gb),
            ) else {
                return (wb != gb).then(|| "non-JSON bodies differ".to_string());
            };
            let (wj, gj) = (fe_strip_positions(wj), fe_strip_positions(gj));
            let (wj, gj) = if ordered {
                (wj, gj)
            } else {
                (fe_sorted(&wj), fe_sorted(&gj))
            };
            if fe_json_eq(&wj, &gj, !exact) {
                None
            } else {
                Some(format!(
                    "body differs:\n want={}\n got ={}",
                    String::from_utf8_lossy(wb)
                        .chars()
                        .take(900)
                        .collect::<String>(),
                    String::from_utf8_lossy(gb)
                        .chars()
                        .take(900)
                        .collect::<String>()
                ))
            }
        }
        (Err(w), Err(g)) => {
            // The pair of series named in a duplicate-match error depends on operand order.
            let head = |s: &str| s.split(" [").next().unwrap_or(s).to_string();
            let dup = w.contains("found duplicate series for the match group");
            let differs = if dup { head(w) != head(g) } else { w != g };
            differs.then(|| format!("error text differs:\n want={w}\n got ={g}"))
        }
        (w, g) => Some(format!(
            "outcome kind differs: want={:?} got={:?}",
            w.as_ref().map(|x| x.0).map_err(|e| e.clone()),
            g.as_ref().map(|x| x.0).map_err(|e| e.clone())
        )),
    }
}

const FE_TEMPLATES: &[(&str, bool)] = &[
    ("sum(g)", true),
    ("sum by (job) (g)", true),
    ("sum without (inst) (g)", true),
    ("count(g)", true),
    ("count by (job) (c)", true),
    ("min(g)", true),
    ("max by (job) (g)", true),
    ("group by (job) (g)", true),
    ("avg(g)", false),
    ("avg by (job) (g)", false),
    ("sum(g) / count(g)", false),
    ("sum(rate(c[2m]))", false),
    ("sum by (job) (rate(c[2m]))", false),
    ("sum by (job) (increase(c[3m]))", false),
    ("max(rate(c[1m]))", false),
    ("topk(2, rate(c[2m]))", false),
    ("bottomk(3, rate(c[3m]))", false),
    ("topk by (job) (1, avg_over_time(g[2m]))", false),
    ("quantile(0.5, g)", true),
    ("quantile by (job) (0.9, g)", true),
    ("stddev(g)", false),
    ("stdvar by (job) (g)", false),
    ("count_values(\"v\", g)", true),
    (
        "histogram_quantile(0.9, sum by (le) (rate(hb_bucket[2m])))",
        false,
    ),
    (
        "histogram_quantile(0.5, sum by (le, job) (rate(hb_bucket[2m])))",
        false,
    ),
    ("sum(rate(h[2m]))", false),
    ("histogram_quantile(0.9, sum(rate(h[2m])))", false),
    ("histogram_sum(sum(rate(h{job=~\"a|b\"}[2m])))", false),
    ("sum(g offset 1m)", true),
    ("sum(g @ 300)", true),
    ("sum(g @ start())", true),
    ("sum(g offset -30s) + sum(c)", true),
    ("sum(g) > 10", true),
    ("sum by (job) (g) > bool 10", true),
    ("sum by (job) (g) and sum by (job) (c)", true),
    ("sum by (job) (g) or sum by (job) (c)", true),
    ("sum by (job) (g) unless on(job) sum by (job) (e)", true),
    ("sum(max_over_time(g[2m]))", true),
    ("max_over_time(sum(g)[3m:30s])", true),
    ("sum_over_time(sum(g)[2m:])", true),
    ("sum(last_over_time(c[90s]))", true),
    ("vector(1) + sum(g)", true),
    ("time() - sum(timestamp(g))", true),
    ("scalar(sum(g)) * 2", true),
    (
        "label_replace(sum by (job) (g), \"x\", \"$1\", \"job\", \"(.*)\")",
        true,
    ),
    ("clamp_min(sum(g), 3)", true),
    ("abs(sum(g) - 100)", true),
    ("sort(sum by (job) (g))", true),
    ("sort_desc(sum by (job, inst) (c))", true),
    ("sum(g{job=~\"a|b\"})", true),
    ("count(g{inst!=\"i1\"}) by (job)", true),
    ("sum(e)", true),
    ("max(e)", true),
    ("min by (kind) (e)", true),
    ("count(sparse)", true),
    ("sum(sparse offset 2m)", true),
    ("sum(empty)", true),
    ("sum(utf8_指标)", true),
    ("absent(nonexistent)", true),
    ("absent(sum(g))", true),
    ("vector(5)", true),
    ("time()", true),
    ("2 + 3", true),
    ("sum(rate(g[1m])) by (job)", false),
    ("sum(changes(g[2m]))", true),
    ("sum(resets(c[3m]))", true),
    ("sum(deriv(g[3m]))", false),
    ("avg_over_time(sum(g)[2m:30s])", false),
    ("sum(g) by (job) / ignoring(job) group_left sum(g)", false),
];

fn fe_gen_cases(rng: &mut Rng, random_count: usize) -> Vec<FeCase> {
    let mut cases = Vec::new();
    let range_for = |rng: &mut Rng| -> (i64, i64, i64) {
        let step = *rng.pick(&[30_000i64, 60_000]);
        let start = step * rng.range(0, 4);
        let end = start + step * rng.range(3, 9);
        (start, end, step)
    };
    for (expr, exact) in FE_TEMPLATES {
        for instant in [false, true] {
            let r = range_for(rng);
            cases.push(FeCase {
                expr: (*expr).to_string(),
                range: (!instant).then_some(r),
                instant_t: *rng.pick(&[0i64, 120_000, 300_000, 450_000, 600_000, 720_000]),
                no_store: rng.chance(15),
                exact: *exact,
            });
        }
    }
    let mut qrng = rng.clone();
    for _ in 0..random_count {
        let (expr, matrix_only) = QueryGen { rng: &mut qrng }.top_level();
        // topk/bottomk/limit* break ties by evaluation order, which sharding legitimately changes.
        if matrix_only
            || expr.starts_with('"')
            || ["topk", "bottomk", "limitk", "limit_ratio"]
                .iter()
                .any(|f| expr.contains(f))
        {
            continue;
        }
        let r = range_for(rng);
        cases.push(FeCase {
            expr,
            range: rng.chance(60).then_some(r),
            instant_t: *rng.pick(&[0i64, 120_000, 300_000, 450_000, 600_000]),
            no_store: rng.chance(15),
            exact: false,
        });
    }
    // Queries of which one embedded query fails. BAD only fails when it is evaluated, and it can be
    // sharded. If one side cannot be sharded, Go sends the whole query downstream.
    for expr in [
        "sum(nonexistent) + sum(BAD)",
        "sum(BAD) + sum(nonexistent)",
        "sum(c) + sum(BAD)",
        "sum(BAD) * on() group_left sum(nonexistent)",
        "sum(nonexistent) * on() group_left sum(BAD)",
        "topk(0, sum by (job) (BAD))",
        "sum(BAD) unless sum(nonexistent)",
        "sum(nonexistent) unless sum(BAD)",
        "sum(BAD) and sum(nonexistent)",
        "sum(nonexistent) and sum(BAD)",
        "sum(nonexistent) or sum(BAD)",
        "sum(BAD) or sum(nonexistent)",
        "sum(nonexistent) > scalar(sum(BAD))",
        "histogram_quantile(scalar(sum(BAD)), sum by (le) (nonexistent))",
        // Returns the embedded queries in a label.
        "absent(e @ 300 <= -1e308)",
    ] {
        for range in [None, Some((60_000, 300_000, 60_000))] {
            cases.push(FeCase {
                expr: expr.replace("BAD", r#"label_replace(c, "x", "$1", "job", "(")"#),
                range,
                instant_t: 300_000,
                no_store: true,
                exact: true,
            });
        }
    }
    cases
}

const FE_SHARDS: usize = 4;
const FE_SPLIT_INTERVAL: Duration = Duration::from_secs(150);

struct FeReplay<'a> {
    desc: String,
    case: &'a FeCase,
    range: Option<(i64, i64, i64)>,
    request: Json,
    sharding_changes_result: bool,
    direct: Json,
    sharded: Json,
}

#[derive(Deserialize)]
struct FeGoResponse {
    status: u16,
    body: String,
    #[serde(default)]
    error: String,
}

#[derive(Deserialize)]
struct FeGoResponses {
    responses: Vec<FeGoResponse>,
}

/// The query-frontend engine evaluating the sharded queries: "mimir" (Go's default) or "prometheus".
fn fe_engine() -> String {
    std::env::var("W5_FE_ENGINE").unwrap_or_else(|_| "mimir".into())
}

fn fe_oracle_request(req: &http::Request<Vec<u8>>) -> Json {
    let headers: BTreeMap<&str, &str> = req
        .headers()
        .iter()
        .map(|(k, v)| (k.as_str(), v.to_str().unwrap()))
        .collect();
    json!({"uri": req.uri().to_string(), "headers": headers})
}

fn fe_go_outcomes(series: &[GenSeries], requests: &[Json], sharded: bool) -> Vec<Json> {
    let resp: FeGoResponses = invoke_oracle(
        "frontend-query-exact",
        &json!({
            "series": series.iter().map(GenSeries::oracle_json).collect::<Vec<_>>(),
            "shards": if sharded { FE_SHARDS } else { 0 },
            "split_interval_ms": if sharded { FE_SPLIT_INTERVAL.as_millis() as u64 } else { 0 },
            "cache": sharded,
            "engine": fe_engine(),
            "requests": requests,
        }),
    )
    .expect("go frontend oracle");
    assert_eq!(requests.len(), resp.responses.len());
    resp.responses
        .into_iter()
        .map(|r| {
            fe_normalise(&if r.error.is_empty() {
                Ok((r.status, r.body.into_bytes()))
            } else {
                Err(r.error)
            })
        })
        .collect()
}

/// Go collects annotations in maps, so their order is random; everything else is compared as is.
fn fe_normalise(outcome: &FeOutcome) -> Json {
    match outcome {
        Err(e) => json!({ "error": e }),
        Ok((status, body)) => {
            let mut body: Json = serde_json::from_slice(body)
                .unwrap_or_else(|_| json!(String::from_utf8_lossy(body)));
            for key in ["warnings", "infos"] {
                if let Some(Json::Array(items)) = body.get_mut(key) {
                    items.sort_by_key(|i| i.to_string());
                }
            }
            json!({"status": status, "body": body})
        }
    }
}

/// Go's `count_values` orders its groups by map iteration.
fn fe_unordered(outcome: &Json) -> Json {
    let mut outcome = outcome.clone();
    if let Some(Json::Array(result)) = outcome.pointer_mut("/body/data/result") {
        result.sort_by_key(|r| r.to_string());
    }
    outcome
}

/// The ranges that Go splits a range query into: querymiddleware/split_and_cache.go,
/// splitQueryByInterval.
fn fe_splits((start, end, step): (i64, i64, i64)) -> Vec<(i64, i64, i64)> {
    let interval = FE_SPLIT_INTERVAL.as_millis() as i64;
    let mut splits = Vec::new();
    let mut from = start;
    while from <= end {
        let next = (from / interval + 1) * interval;
        let mut to = next - (next - from) % step;
        if to == next {
            to -= step;
        }
        to = to.min(end);
        if to + step == end {
            to = end;
        }
        splits.push((from, to, step));
        from = to + step;
    }
    splits
}

/// Go runs the splits of a query in parallel and returns the error that comes first:
/// querymiddleware/split_and_cache.go, doRequests. So if several splits fail, each of their errors
/// is right, although Go nearly always returns the same one.
fn fe_fails_in_several_splits(
    series: &[GenSeries],
    case: &FeCase,
    range: Option<(i64, i64, i64)>,
    rust: &Json,
    go: &Json,
) -> bool {
    let Some((start, end, step)) = range else {
        return false;
    };
    if rust.get("error").is_none() || go.get("error").is_none() {
        return false;
    }
    let at = |t: i64| format!("@ {}.{:03}", t / 1000, t % 1000);
    let case = FeCase {
        expr: case
            .expr
            .replace("@ start()", &at(start))
            .replace("@ end()", &at(end)),
        ..*case
    };
    let requests: Vec<Json> = fe_splits((start, end, step))
        .into_iter()
        .map(|split| fe_oracle_request(&fe_request(&case, Some(split))))
        .collect();
    let errors = fe_go_outcomes(series, &requests, true);
    errors.contains(rust) && errors.contains(go)
}

fn fe_run(name: &str, seed: u64, random_count: usize) {
    let mut rng = Rng::new(seed);
    // The ±Inf / 1e308 edge series make sums depend on operand order, which sharding changes by design.
    let series = Arc::new(
        gen_dataset(&mut rng)
            .into_iter()
            .filter(|s| !s.labels.iter().any(|(k, v)| k == "__name__" && v == "e"))
            .collect::<Vec<_>>(),
    );
    let cases = fe_gen_cases(&mut rng, random_count);
    let baseline_calls = Arc::new(AtomicUsize::new(0));
    let sharded_calls = Arc::new(AtomicUsize::new(0));
    let cache = Arc::new(InstrumentedMockCache::new());
    let (direct, _) = fe_tripperware(false, series.clone(), baseline_calls.clone(), None);
    let (full, counters) = fe_tripperware(
        true,
        series.clone(),
        sharded_calls.clone(),
        Some(cache.clone()),
    );
    let mut failures = Vec::new();
    let mut executed = 0usize;
    let mut replays = Vec::new();
    for case in &cases {
        let ordered = case.expr.trim_start().starts_with("sort");
        let mut ranges = vec![case.range];
        if let Some((s, e, st)) = case.range {
            // Same query again (full cache hit), then a shifted, partially overlapping window.
            ranges.push(case.range);
            ranges.push(Some((s + 2 * st, e + 3 * st, st)));
        }
        for range in ranges {
            let req = &fe_request(case, range);
            let want = fe_do(&direct, req);
            let got = fe_do(&full, req);
            executed += 1;
            replays.push(FeReplay {
                desc: format!("{:?} {} no_store={}", case.expr, req.uri(), case.no_store),
                case,
                range,
                request: fe_oracle_request(req),
                sharding_changes_result: fe_compare(&want, &got, case.exact, ordered).is_some(),
                direct: fe_normalise(&want),
                sharded: fe_normalise(&got),
            });
        }
    }
    let requests: Vec<Json> = replays.iter().map(|r| r.request.clone()).collect();
    let go_direct = fe_go_outcomes(&series, &requests, false);
    let go_sharded = fe_go_outcomes(&series, &requests, true);
    let mut unstable = 0usize;
    let mut unmatched = 0usize;
    for (i, r) in replays.iter().enumerate() {
        for (path, sharded, rust, go) in [
            ("DIRECT", false, &r.direct, &go_direct[i]),
            ("SHARDED", true, &r.sharded, &go_sharded[i]),
        ] {
            if rust == go {
                continue;
            }
            let mut go_varies = false;
            let mut go_matches = false;
            let mut seen = vec![go.to_string()];
            for _ in 0..GO_STABILITY_RUNS {
                let again = fe_go_outcomes(&series, &requests[..=i], sharded).swap_remove(i);
                go_varies |= again != *go;
                if !seen.contains(&again.to_string()) {
                    seen.push(again.to_string());
                }
                go_matches |=
                    again == *rust || (go_varies && fe_unordered(&again) == fe_unordered(rust));
            }
            if go_matches
                || (sharded && fe_fails_in_several_splits(&series, r.case, r.range, rust, go))
            {
                unstable += 1;
                continue;
            }
            if go_varies {
                unmatched += 1;
                eprintln!(
                    "GO UNSTABLE, RUST NOT SEEN {path} {name} {}\n rust={rust}\n go ({} results)={}",
                    r.desc,
                    seen.len(),
                    seen[..seen.len().min(3)].join("\n    ")
                );
                continue;
            }
            failures.push(format!(
                "FRONTEND {path} DIVERGENCE {name} {}\n rust={}\n go  ={}",
                r.desc,
                rust.to_string().chars().take(1500).collect::<String>(),
                go.to_string().chars().take(1500).collect::<String>()
            ));
        }
    }
    let changed = replays.iter().filter(|r| r.sharding_changes_result).count();
    TOTAL_FRONTEND_CASES.fetch_add(executed, Ordering::SeqCst);
    let c = counters.lock();
    eprintln!(
        "{name}: executed={executed} sharding-changes-result={changed} go-nondeterministic={unstable} go-nondeterministic-unmatched={unmatched} sharding attempts={} successes={} sharded_queries={} downstream: direct={} sharded={} cache fetch={} store={} failures={}",
        c.sharding_attempts, c.sharding_successes, c.sharded_queries,
        baseline_calls.load(Ordering::SeqCst), sharded_calls.load(Ordering::SeqCst),
        cache.count_fetch_calls(), cache.count_store_calls(), failures.len()
    );
    assert!(
        c.sharding_successes > 20,
        "the harness must actually shard queries, got {}",
        c.sharding_successes
    );
    assert!(
        cache.count_store_calls() > 5,
        "the harness must actually populate the results cache"
    );
    if !failures.is_empty() {
        let shown: Vec<_> = failures.iter().take(30).cloned().collect();
        panic!(
            "{} frontend divergence(s):\n{}",
            failures.len(),
            shown.join("\n")
        );
    }
}

#[test]
fn fuzz_frontend_sharded_split_cached_equals_unsharded_seed_a() {
    fe_run("fe_a", 0xFE01, 60);
}

#[test]
fn fuzz_frontend_sharded_split_cached_equals_unsharded_seed_b() {
    fe_run("fe_b", 0xFE02, 60);
}

#[test]
fn any_error_of_the_splits_is_accepted() {
    oracle_bin_ready();
    let mut series = Vec::new();
    // The duplicate of the first split is gone in the second one.
    for (inst, stale_at) in [("1", None), ("2", Some(150_000)), ("3", None)] {
        let mut s = GenSeries::new(&[("__name__", "g"), ("inst", inst)]);
        for t in (0..=300_000).step_by(30_000) {
            let is_stale = stale_at.is_some_and(|at| t >= at);
            s.floats.push((
                t,
                if is_stale {
                    STALE_NAN_BITS
                } else {
                    1.0f64.to_bits()
                },
            ));
        }
        series.push(s);
    }
    let case = FeCase {
        expr: "vector(1) * on() g".into(),
        range: None,
        instant_t: 0,
        no_store: true,
        exact: true,
    };
    let range = (0, 300_000, 60_000);
    assert_eq!(
        vec![(0, 120_000, 60_000), (180_000, 300_000, 60_000)],
        fe_splits(range)
    );
    let requests: Vec<Json> = fe_splits(range)
        .into_iter()
        .map(|split| fe_oracle_request(&fe_request(&case, Some(split))))
        .collect();
    let errors = fe_go_outcomes(&series, &requests, true);
    assert_ne!(errors[0], errors[1]);
    let accepts =
        |rust: &Json| fe_fails_in_several_splits(&series, &case, Some(range), rust, &errors[1]);
    assert!(errors.iter().all(accepts), "{errors:?}");
    assert!(!accepts(&json!({ "error": "execution: another one" })));
    assert!(!accepts(&json!({ "status": 200, "body": {} })));
}

#[test]
fn fuzz_frontend_float_text_vs_go() {
    oracle_bin_ready();
    let mut rng = Rng::new(0xF10A8);
    // Few significant bits: many of these lie exactly between two shortest decimals.
    let values: Vec<f64> = (0..20_000)
        .map(|i| {
            let bits = match i % 3 {
                0 => rng.next_u64() >> 11,
                1 => rng.next_u64() >> rng.range(40, 63),
                _ => 1,
            };
            bits as f64 * 2f64.powi(rng.range(-90, 40) as i32)
        })
        .collect();
    for values in values.chunks(1000) {
        let mut s = GenSeries::new(&[("__name__", "m")]);
        s.floats = (0..)
            .zip(values)
            .map(|(i, v)| (i * 1000, v.to_bits()))
            .collect();
        let series = Arc::new(vec![s]);
        let request = fe_request(
            &FeCase {
                expr: "m".into(),
                range: Some((0, 999_000, 1000)),
                instant_t: 0,
                no_store: true,
                exact: true,
            },
            None,
        );
        let calls = Arc::new(AtomicUsize::new(0));
        let (rt, _) = fe_tripperware(false, series.clone(), calls, None);
        let rust = fe_normalise(&fe_do(&rt, &request));
        let go = fe_go_outcomes(&series, &[fe_oracle_request(&request)], false).remove(0);
        let points = |r: &Json| r["body"]["data"]["result"][0]["values"].clone();
        let (rust_points, go_points) = (points(&rust), points(&go));
        assert_eq!(Some(1000), go_points.as_array().map(Vec::len), "{go}");
        let differs: Vec<_> = rust_points
            .as_array()
            .into_iter()
            .flatten()
            .zip(go_points.as_array().unwrap())
            .filter(|(rust, go)| rust != go)
            .collect();
        assert!(differs.is_empty(), "rust, go: {differs:?}");
        assert_eq!(rust, go);
    }
}

#[test]
fn fuzz_frontend_exploratory_sweep() {
    let n: u64 = std::env::var("W5_FE_SWEEP")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let base: u64 = std::env::var("W5_FE_BASE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(5000);
    let mut failures = Vec::new();
    for i in 0..n {
        let seed = base + i;
        if let Err(e) = std::panic::catch_unwind(|| fe_run(&format!("fesweep{seed}"), seed, 150)) {
            failures.push(e.downcast_ref::<String>().cloned().unwrap_or_default());
        }
    }
    if !failures.is_empty() {
        panic!("{}", failures.join("\n"));
    }
}
