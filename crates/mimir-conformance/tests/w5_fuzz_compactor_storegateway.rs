//! Wave 5 stateful differential fuzz suite for the compactor and the store-gateway.
//!
//! Every scenario is a deterministic, seeded multi-tenant, multi-phase block workload
//! (overlapping replicas, adjacent / unaligned blocks across the [30m, 6h, 24h] ranges, float
//! series, integer / float / custom-bucket native histograms, mixed-type series, out-of-order
//! blocks, no-compact marks, pre-existing old deletion marks, single-sample blocks, UTF-8 label
//! names and values, high-cardinality label sets). The Rust MultitenantCompactor (split-and-merge
//! planner + bucket compactor) and BlocksCleaner (bucket-index updater) run on a filesystem
//! bucket and every state transition is verified against the real Go code via target/go-oracle:
//!
//! - every live block is opened by Go tsdb.OpenBlock and walked series by series, chunk by chunk
//!   (index order, chunk bounds, strictly increasing samples, meta stats, Mimir
//!   block.GatherBlockHealthStats);
//! - the Go TSDB read of the live blocks must equal the generator's ground truth bit for bit
//!   (nothing lost, nothing duplicated, StaleNaN / -0.0 / Inf preserved, histograms identical);
//! - the Rust-written bucket index is read back by Go bucketindex.ReadIndex and must list exactly
//!   the live blocks and deletion marks; global markers are checked for every marked block;
//! - split-and-merge shard assignment is checked with Go labels.StableHash;
//! - the Rust store-gateway (bucket caches on mock memcached, lazy and eager index headers,
//!   cold and warm, concurrent) is queried and every Series, LabelNames and LabelValues answer
//!   is diffed against a Go TSDB query over the same live blocks.
//!
//! Upstream references:
//! - github.com/grafana/mimir/pkg/compactor/{compactor,bucket_compactor,split_merge_*,blocks_cleaner}.go
//! - github.com/grafana/mimir/pkg/storegateway/{bucket,bucket_stores,series_refs}.go
//! - github.com/prometheus/prometheus/tsdb/compact.go

#![allow(
    clippy::too_many_arguments,
    clippy::type_complexity,
    clippy::result_large_err
)]

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use mimir_compactor::blocks_cleaner::{
    BlocksCleaner, BlocksCleanerConfig, StaticCleanerConfigProvider,
};
use mimir_compactor::compactor::{
    MultitenantCompactor, MultitenantCompactorDeps, StaticMultitenantConfigProvider,
};
use mimir_compactor::config::{Config as CompactorConfig, DurationList};
use mimir_config::GoDuration;
use mimir_conformance::oracle::{invoke_oracle, HistogramJson, LabelJson};
use mimir_storage::shipper::{
    BlockMeta as ShipperBlockMeta, DeletionMark, NoCompactReason, SourceType,
};
use mimir_storage::tsdb_blocks::bucketindex::read_index;
use mimir_storage::BucketClient;
use mimir_tsdb::block::BlockMetaCompaction as TsdbCompaction;
use mimir_tsdb::chunkenc::histogram_model::HistogramSpan;
use mimir_tsdb::chunkenc::{CounterResetHint, FloatHistogram, Histogram};
use mimir_tsdb::compact::{
    encode_samples_into_chunks, write_block_from_series, CompactionSeries, DecodedSample,
    SampleValue,
};
use mimir_tsdb::labels::Labels;
use prometheus::Registry;
use serde::{Deserialize, Serialize};
use ulid::Ulid;

const T0: i64 = 1_699_920_000_000; // 24h aligned
const MIN: i64 = 60_000;
const M30: i64 = 30 * MIN;
const H2: i64 = 120 * MIN;
const H6: i64 = 360 * MIN;
const H24: i64 = 1_440 * MIN;
const STALE_NAN_BITS: u64 = 0x7ff0_0000_0000_0002;

// ---------------------------------------------------------------------------------------------
// Deterministic PRNG
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Rng {
    state: u64,
}

impl Rng {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, n: usize) -> usize {
        assert!(n > 0);
        (self.next_u64() % n as u64) as usize
    }

    fn range(&mut self, lo: i64, hi_inclusive: i64) -> i64 {
        lo + (self.next_u64() % ((hi_inclusive - lo + 1) as u64)) as i64
    }

    fn chance(&mut self, num: u64, den: u64) -> bool {
        self.next_u64() % den < num
    }

    fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }
}

fn mix(a: u64, b: u64, c: u64) -> u64 {
    let mut z = a ^ b.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ c.wrapping_mul(0xc2b2_ae3d_27d4_eb4f);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

// ---------------------------------------------------------------------------------------------
// Canonical, bit-exact sample representation shared by the model and Go dumps
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
enum Canon {
    F(u64),
    H(HC),
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct HC {
    float: bool,
    schema: i32,
    zero_threshold: u64,
    zero_count: u64,
    count: u64,
    sum: u64,
    /// (bucket index, value) of every non-empty positive / negative bucket. A TSDB chunk widens the layout of
    /// the samples it holds (zero-count buckets are added) whenever a later sample needs more buckets, so only
    /// the non-empty buckets are comparable between the model and what is read back.
    pos: Vec<(i64, u64)>,
    neg: Vec<(i64, u64)>,
    custom: Vec<u64>,
}

/// Spans plus (delta encoded when !absolute) bucket values -> non-empty (index, value bits) buckets.
fn buckets_of(
    spans: &[(i32, u32)],
    values: &[u64],
    delta_encoded: bool,
    float: bool,
) -> Vec<(i64, u64)> {
    let mut out = Vec::new();
    let mut idx = 0i64;
    let mut at = 0usize;
    let mut abs = 0i64;
    for (offset, len) in spans {
        idx += i64::from(*offset);
        for _ in 0..*len {
            let raw = values[at];
            at += 1;
            let bits = if delta_encoded {
                abs += raw as i64;
                abs as u64
            } else {
                raw
            };
            let empty = if float {
                f64::from_bits(bits) == 0.0
            } else {
                bits == 0
            };
            if !empty {
                out.push((idx, bits));
            }
            idx += 1;
        }
    }
    assert_eq!(at, values.len(), "spans do not cover the bucket values");
    out
}

fn spans(s: &[HistogramSpan]) -> Vec<(i32, u32)> {
    s.iter().map(|s| (s.offset, s.length)).collect()
}

fn canon(v: &SampleValue) -> Canon {
    match v {
        SampleValue::Float(f) => Canon::F(f.to_bits()),
        SampleValue::Histogram(h) => Canon::H(HC {
            float: false,
            schema: h.schema,
            zero_threshold: h.zero_threshold.to_bits(),
            zero_count: h.zero_count,
            count: h.count,
            sum: h.sum.to_bits(),
            pos: buckets_of(
                &spans(&h.positive_spans),
                &h.positive_buckets
                    .iter()
                    .map(|v| *v as u64)
                    .collect::<Vec<_>>(),
                true,
                false,
            ),
            neg: buckets_of(
                &spans(&h.negative_spans),
                &h.negative_buckets
                    .iter()
                    .map(|v| *v as u64)
                    .collect::<Vec<_>>(),
                true,
                false,
            ),
            custom: h.custom_values.iter().map(|v| v.to_bits()).collect(),
        }),
        SampleValue::FloatHistogram(h) => Canon::H(HC {
            float: true,
            schema: h.schema,
            zero_threshold: h.zero_threshold.to_bits(),
            zero_count: h.zero_count.to_bits(),
            count: h.count.to_bits(),
            sum: h.sum.to_bits(),
            pos: buckets_of(
                &spans(&h.positive_spans),
                &h.positive_buckets
                    .iter()
                    .map(|v| v.to_bits())
                    .collect::<Vec<_>>(),
                false,
                true,
            ),
            neg: buckets_of(
                &spans(&h.negative_spans),
                &h.negative_buckets
                    .iter()
                    .map(|v| v.to_bits())
                    .collect::<Vec<_>>(),
                false,
                true,
            ),
            custom: h.custom_values.iter().map(|v| v.to_bits()).collect(),
        }),
    }
}

fn canon_from_go(h: &HistogramJson) -> Canon {
    let sp = |s: &[mimir_conformance::oracle::SpanJson]| {
        s.iter().map(|s| (s.offset, s.length)).collect::<Vec<_>>()
    };
    if h.is_float {
        Canon::H(HC {
            float: true,
            schema: h.schema,
            zero_threshold: h.zero_threshold.to_bits(),
            zero_count: h.zero_count_float.to_bits(),
            count: h.count_float.to_bits(),
            sum: h.sum.to_bits(),
            pos: buckets_of(
                &sp(&h.positive_spans),
                &h.positive_counts
                    .iter()
                    .map(|v| v.to_bits())
                    .collect::<Vec<_>>(),
                false,
                true,
            ),
            neg: buckets_of(
                &sp(&h.negative_spans),
                &h.negative_counts
                    .iter()
                    .map(|v| v.to_bits())
                    .collect::<Vec<_>>(),
                false,
                true,
            ),
            custom: h.custom_values.iter().map(|v| v.to_bits()).collect(),
        })
    } else {
        Canon::H(HC {
            float: false,
            schema: h.schema,
            zero_threshold: h.zero_threshold.to_bits(),
            zero_count: h.zero_count,
            count: h.count,
            sum: h.sum.to_bits(),
            pos: buckets_of(
                &sp(&h.positive_spans),
                &h.positive_deltas
                    .iter()
                    .map(|v| *v as u64)
                    .collect::<Vec<_>>(),
                true,
                false,
            ),
            neg: buckets_of(
                &sp(&h.negative_spans),
                &h.negative_deltas
                    .iter()
                    .map(|v| *v as u64)
                    .collect::<Vec<_>>(),
                true,
                false,
            ),
            custom: h.custom_values.iter().map(|v| v.to_bits()).collect(),
        })
    }
}

type SKey = Vec<(String, String)>;
type Samples = BTreeMap<i64, Canon>;
type Truth = BTreeMap<SKey, Samples>;

fn skey_str(k: &SKey) -> String {
    let parts: Vec<String> = k.iter().map(|(n, v)| format!("{n}={v:?}")).collect();
    format!("{{{}}}", parts.join(","))
}

// ---------------------------------------------------------------------------------------------
// Series and sample generation
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Float,
    Hist,
    FloatHist,
    Nhcb,
    Mixed,
}

#[derive(Clone, Debug)]
struct HParams {
    schema: i32,
    zero_threshold: f64,
    reset_period: i64,
    pos_spans: Vec<HistogramSpan>,
    pos_a: Vec<u64>,
    neg_spans: Vec<HistogramSpan>,
    neg_a: Vec<u64>,
    zero_a: u64,
    custom: Vec<f64>,
    /// Gauge histograms: non-monotonic counts and the GaugeType counter reset hint.
    gauge: bool,
    /// Odd epochs use a wider layout (the last span grows by one bucket), so the bucket layout changes
    /// together with the counter reset at every epoch boundary.
    alt_extra: u64,
}

#[derive(Clone, Debug)]
struct SeriesDef {
    id: u64,
    labels: SKey,
    kind: Kind,
    interval: i64,
    offset: i64,
    hp: HParams,
}

fn gen_spans(rng: &mut Rng, total_hint: usize) -> (Vec<HistogramSpan>, usize) {
    let nspans = 1 + rng.below(2);
    let mut spans = Vec::new();
    let mut total = 0;
    for i in 0..nspans {
        let len = 1 + rng.below(total_hint.max(1));
        let offset = if i == 0 {
            rng.range(-3, 3) as i32
        } else {
            1 + rng.below(3) as i32
        };
        spans.push(HistogramSpan {
            offset,
            length: len as u32,
        });
        total += len;
    }
    (spans, total)
}

fn gen_hparams(rng: &mut Rng, nhcb: bool) -> HParams {
    let reset_period = *rng.pick(&[10 * MIN, 45 * MIN, 3 * 60 * MIN, H24]);
    if nhcb {
        let custom = vec![0.5, 1.0, 2.5, 5.0, 10.0, 25.0];
        let len = 1 + rng.below(custom.len());
        let pos_a: Vec<u64> = (0..len).map(|_| 1 + rng.below(6) as u64).collect();
        return HParams {
            schema: -53,
            zero_threshold: 0.0,
            reset_period,
            pos_spans: vec![HistogramSpan {
                offset: 0,
                length: len as u32,
            }],
            pos_a,
            neg_spans: vec![],
            neg_a: vec![],
            zero_a: 0,
            custom,
            gauge: false,
            alt_extra: 0,
        };
    }
    let schema = *rng.pick(&[0, 1, 2, -1, 3]);
    let zero_threshold = *rng.pick(&[0.0, 0.001, 1e-9]);
    let (pos_spans, npos) = gen_spans(rng, 4);
    let pos_a = (0..npos).map(|_| 1 + rng.below(7) as u64).collect();
    let (neg_spans, neg_a) = if rng.chance(1, 3) {
        let (s, n) = gen_spans(rng, 3);
        (s, (0..n).map(|_| 1 + rng.below(5) as u64).collect())
    } else {
        (vec![], vec![])
    };
    let gauge = rng.chance(1, 5);
    let alt_extra = 1 + rng.below(6) as u64;
    HParams {
        schema,
        zero_threshold,
        reset_period,
        pos_spans,
        pos_a,
        neg_spans,
        neg_a,
        zero_a: rng.below(4) as u64,
        custom: vec![],
        gauge,
        alt_extra,
    }
}

/// Positive layout and absolute counts at timestamp t.
fn pos_layout(hp: &HParams, t: i64, k: u64) -> (Vec<HistogramSpan>, Vec<u64>) {
    let wide = hp.schema != -53 && t.div_euclid(hp.reset_period).rem_euclid(2) == 1;
    let mut spans = hp.pos_spans.clone();
    let mut counts: Vec<u64> = hp.pos_a.iter().map(|a| a * k).collect();
    if wide {
        if let Some(last) = spans.last_mut() {
            last.length += 1;
        }
        counts.push(hp.alt_extra * k);
    }
    (spans, counts)
}

fn scale_k(hp: &HParams, t: i64) -> u64 {
    let epoch = t.div_euclid(hp.reset_period);
    if hp.gauge {
        1 + mix(hp.zero_a, hp.alt_extra, t as u64) % 9
    } else {
        ((t - epoch * hp.reset_period) / 1000 + 1) as u64
    }
}

fn delta_encode(abs: &[u64]) -> Vec<i64> {
    let mut prev = 0i64;
    abs.iter()
        .map(|c| {
            let d = *c as i64 - prev;
            prev = *c as i64;
            d
        })
        .collect()
}

fn int_hist(hp: &HParams, t: i64) -> Histogram {
    let k = scale_k(hp, t);
    let (pos_spans, pos) = pos_layout(hp, t, k);
    let neg: Vec<u64> = hp.neg_a.iter().map(|a| a * k).collect();
    let zero = hp.zero_a * k;
    let count = zero + pos.iter().sum::<u64>() + neg.iter().sum::<u64>();
    Histogram {
        counter_reset_hint: if hp.gauge {
            CounterResetHint::GaugeType
        } else {
            CounterResetHint::UnknownCounterReset
        },
        schema: hp.schema,
        zero_threshold: hp.zero_threshold,
        zero_count: zero,
        count,
        sum: count as f64 * 1.25 + k as f64 * 0.5,
        positive_spans: pos_spans,
        negative_spans: hp.neg_spans.clone(),
        positive_buckets: delta_encode(&pos),
        negative_buckets: delta_encode(&neg),
        custom_values: hp.custom.clone(),
    }
}

fn float_hist(hp: &HParams, t: i64) -> FloatHistogram {
    let ku = scale_k(hp, t);
    let k = ku as f64;
    let (pos_spans, pos_int) = pos_layout(hp, t, ku);
    let pos: Vec<f64> = pos_int.iter().map(|c| *c as f64 + 0.5).collect();
    let neg: Vec<f64> = hp.neg_a.iter().map(|a| *a as f64 * k + 0.25).collect();
    let zero = hp.zero_a as f64 * k;
    let count = zero + pos.iter().sum::<f64>() + neg.iter().sum::<f64>();
    FloatHistogram {
        counter_reset_hint: if hp.gauge {
            CounterResetHint::GaugeType
        } else {
            CounterResetHint::UnknownCounterReset
        },
        schema: hp.schema,
        zero_threshold: hp.zero_threshold,
        zero_count: zero,
        count,
        sum: count * 1.5,
        positive_spans: pos_spans,
        negative_spans: hp.neg_spans.clone(),
        positive_buckets: pos,
        negative_buckets: neg,
        custom_values: hp.custom.clone(),
    }
}

fn float_value(h: u64) -> f64 {
    match h % 71 {
        0 => f64::from_bits(STALE_NAN_BITS),
        1 => 0.0,
        2 => -0.0,
        3 => f64::INFINITY,
        4 => f64::NEG_INFINITY,
        5 => f64::from_bits(0x7ff8_0000_0000_0001),
        6 => f64::MIN_POSITIVE / 4.0,
        7 => f64::MAX,
        _ => ((h >> 8) % 4_000_000) as f64 / 16.0 - 100_000.0,
    }
}

fn value_at(seed: u64, s: &SeriesDef, t: i64) -> SampleValue {
    let kind = match s.kind {
        Kind::Mixed => match t.div_euclid(20 * MIN).rem_euclid(3) {
            0 => Kind::Float,
            1 => Kind::Hist,
            _ => Kind::FloatHist,
        },
        k => k,
    };
    match kind {
        Kind::Float => SampleValue::Float(float_value(mix(seed, s.id, t as u64))),
        Kind::Hist | Kind::Nhcb => SampleValue::Histogram(Box::new(int_hist(&s.hp, t))),
        Kind::FloatHist => SampleValue::FloatHistogram(Box::new(float_hist(&s.hp, t))),
        Kind::Mixed => unreachable!(),
    }
}

fn sorted_labels(mut pairs: Vec<(String, String)>) -> SKey {
    pairs.sort();
    pairs.dedup_by(|a, b| a.0 == b.0);
    pairs
}

fn gen_series(
    rng: &mut Rng,
    n: usize,
    utf8: bool,
    highcard: bool,
    kinds_hist: bool,
) -> Vec<SeriesDef> {
    let names = [
        "http_requests_total",
        "process_cpu_seconds",
        "go_gc_duration",
        "node_load1",
        "up",
        "latency_bucket",
    ];
    let jobs = ["api", "worker", "db", "gateway"];
    let utf_jobs = ["日本語", "émoji-😀", "über"];
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    let mut i = 0u64;
    while out.len() < n && i < n as u64 * 10 {
        i += 1;
        let name = if utf8 && rng.chance(1, 5) {
            "µ_métric_ünï".to_string()
        } else {
            rng.pick(&names).to_string()
        };
        let job = if utf8 && rng.chance(1, 3) {
            rng.pick(&utf_jobs).to_string()
        } else {
            rng.pick(&jobs).to_string()
        };
        let mut pairs = vec![
            ("__name__".to_string(), name),
            ("job".to_string(), job),
            (
                "instance".to_string(),
                format!("host-{}.example:{}", rng.below(9), 9100 + rng.below(3)),
            ),
        ];
        if highcard {
            pairs.push(("pod".to_string(), format!("pod-{:05}", out.len())));
        }
        if rng.chance(1, 3) {
            pairs.push((
                "env".to_string(),
                rng.pick(&["prod", "staging", "dev"]).to_string(),
            ));
        }
        if rng.chance(1, 4) {
            pairs.push(("zone".to_string(), format!("zone-{}", rng.below(4))));
        }
        if rng.chance(1, 12) {
            pairs.push(("long".to_string(), "x".repeat(120 + rng.below(100))));
        }
        if rng.chance(1, 12) {
            pairs.push((
                "weird".to_string(),
                "a \"quoted\" \\ back\tslash".to_string(),
            ));
        }
        if utf8 && rng.chance(1, 6) {
            pairs.push(("名前".to_string(), format!("値-{}", rng.below(5))));
        }
        let labels = sorted_labels(pairs);
        if !seen.insert(labels.clone()) {
            continue;
        }
        let kind = if !kinds_hist {
            Kind::Float
        } else {
            match rng.below(20) {
                0..=9 => Kind::Float,
                10..=12 => Kind::Hist,
                13..=15 => Kind::FloatHist,
                16..=17 => Kind::Nhcb,
                _ => Kind::Mixed,
            }
        };
        let interval = *rng.pick(&[30_000i64, 60_000, 60_000, 120_000, 300_000]);
        let id = out.len() as u64 + 1;
        // Some series hit the exact block boundaries: first sample at the block min time, last at max time - 1.
        let offset = match id % 5 {
            0 => 0,
            1 => interval - 1,
            _ => (id as i64 * 7_919) % interval,
        };
        out.push(SeriesDef {
            id,
            labels,
            kind,
            interval,
            offset,
            hp: gen_hparams(rng, kind == Kind::Nhcb),
        });
    }
    out
}

// ---------------------------------------------------------------------------------------------
// Block / scenario plan
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct BlockSpec {
    mint: i64,
    maxt: i64,
    sids: Vec<usize>,
    ooo: bool,
    keep_permille: u64,
    salt: u64,
    level: i32,
    no_compact: bool,
    premark_old_deletion: bool,
    single: Option<(usize, i64)>,
}

#[derive(Clone, Debug)]
struct TenantPlan {
    id: String,
    series: Vec<SeriesDef>,
    phases: Vec<Vec<BlockSpec>>,
    shards: i64,
    groups: i64,
}

#[derive(Clone, Debug)]
struct Plan {
    tenants: Vec<TenantPlan>,
}

fn plain_block(mint: i64, maxt: i64, sids: Vec<usize>, keep_permille: u64, salt: u64) -> BlockSpec {
    BlockSpec {
        mint,
        maxt,
        sids,
        ooo: false,
        keep_permille,
        salt,
        level: 1,
        no_compact: false,
        premark_old_deletion: false,
        single: None,
    }
}

fn gen_phase(rng: &mut Rng, nseries: usize, slot: i64, tenant_kind: usize) -> Vec<BlockSpec> {
    let w0 = T0 + slot * H6;
    let mut blocks: Vec<BlockSpec> = Vec::new();
    let all: Vec<usize> = (0..nseries).collect();
    let pick_series = |rng: &mut Rng| -> Vec<usize> {
        if tenant_kind == 1 || rng.chance(3, 5) {
            all.clone()
        } else {
            let mut v: Vec<usize> = all.iter().copied().filter(|_| rng.chance(3, 4)).collect();
            if v.is_empty() {
                v.push(rng.below(nseries));
            }
            v
        }
    };
    let piece = *rng.pick(&[10 * MIN, 15 * MIN, M30, M30, M30]);
    let aligned = rng.chance(2, 3);
    let skew = if aligned {
        0
    } else {
        rng.range(1, piece / 2 / 1000 - 1) * 1000
    };
    let coverage = rng.range(35, 100);
    let mut t = w0 + skew;
    while t + piece <= w0 + H6 {
        if rng.range(0, 99) < coverage {
            let replicas = if rng.chance(1, 8) {
                3
            } else if rng.chance(2, 5) {
                2
            } else {
                1
            };
            let sids = pick_series(rng);
            let salt_base = rng.next_u64();
            let no_compact = rng.chance(1, 14);
            for r in 0..replicas {
                let keep = if r == 0 {
                    1000
                } else {
                    rng.range(700, 1000) as u64
                };
                let mut b = plain_block(
                    t,
                    t + piece,
                    sids.clone(),
                    keep,
                    salt_base.wrapping_add(r as u64),
                );
                b.no_compact = no_compact && r == 0;
                blocks.push(b);
            }
            if rng.chance(1, 12) {
                // long-expired deletion mark on a replica that carries no unique data
                let mut b = plain_block(t, t + piece, sids.clone(), 1000, salt_base);
                b.premark_old_deletion = true;
                blocks.push(b);
            }
        }
        t += piece;
    }
    if rng.chance(1, 3) {
        let start = w0 + rng.range(0, 2) * H2;
        let keep = rng.range(600, 1000) as u64;
        blocks.push(plain_block(
            start,
            start + H2,
            pick_series(rng),
            keep,
            rng.next_u64(),
        ));
    }
    // out-of-order blocks overlap the in-order ones with samples on a shifted grid
    if rng.chance(1, 2) {
        let start = w0 + rng.range(0, 8) * M30;
        let len = *rng.pick(&[M30, H2]);
        let keep = rng.range(300, 1000) as u64;
        let mut b = plain_block(
            start,
            (start + len).min(w0 + H6),
            pick_series(rng),
            keep,
            rng.next_u64(),
        );
        b.ooo = true;
        blocks.push(b);
    }
    if rng.chance(1, 3) {
        let sid = rng.below(nseries);
        let mut b = plain_block(w0, w0 + M30, vec![sid], 1000, 0);
        b.single = Some((sid, w0 + rng.range(0, 29) * MIN + 7));
        blocks.push(b);
    }
    blocks
}

fn gen_plan(seed: u64) -> Plan {
    let mut rng = Rng::new(mix(0x5eed, seed, 1));
    let specs: [(&str, usize, bool, bool, bool, usize, i64, i64); 3] = [
        ("tenant-a", 14 + rng.below(14), false, false, true, 0, 4, 8),
        ("tenant-b", 60 + rng.below(60), true, true, true, 1, 4, 8),
        ("tenant-c", 8 + rng.below(8), true, false, false, 2, 2, 3),
    ];
    let mut tenants = Vec::new();
    for (id, n, utf8, highcard, hist, tk, shards, groups) in specs {
        let series = gen_series(&mut rng, n, utf8, highcard, hist);
        let nphases = 2 + rng.below(2);
        let mut phases = Vec::new();
        for p in 0..nphases {
            let slot = if rng.chance(1, 5) {
                rng.range(0, 3)
            } else {
                p as i64
            };
            phases.push(gen_phase(&mut rng, series.len(), slot, tk));
        }
        tenants.push(TenantPlan {
            id: id.to_string(),
            series,
            phases,
            shards,
            groups,
        });
    }
    Plan { tenants }
}

fn grid(s: &SeriesDef, ooo: bool, mint: i64, maxt: i64) -> impl Iterator<Item = i64> + '_ {
    let base = s.offset + if ooo { s.interval / 2 } else { 0 };
    let first_k = (mint - base).div_euclid(s.interval);
    let first_k = if base + first_k * s.interval >= mint {
        first_k
    } else {
        first_k + 1
    };
    (first_k..)
        .map(move |k| base + k * s.interval)
        .take_while(move |t| *t < maxt)
}

fn block_samples(
    seed: u64,
    tp: &TenantPlan,
    b: &BlockSpec,
) -> Vec<(usize, Vec<(i64, SampleValue)>)> {
    let mut out = Vec::new();
    for &si in &b.sids {
        let s = &tp.series[si];
        let mut v = Vec::new();
        if let Some((sid, t)) = b.single {
            if sid == si {
                v.push((t, value_at(seed, s, t)));
            }
        } else {
            for t in grid(s, b.ooo, b.mint, b.maxt) {
                if mix(seed ^ b.salt, s.id, t as u64) % 1000 < b.keep_permille {
                    v.push((t, value_at(seed, s, t)));
                }
            }
        }
        if !v.is_empty() {
            out.push((si, v));
        }
    }
    out
}

fn add_to_truth(truth: &mut Truth, tp: &TenantPlan, block: &[(usize, Vec<(i64, SampleValue)>)]) {
    for (si, samples) in block {
        let entry = truth.entry(tp.series[*si].labels.clone()).or_default();
        for (t, v) in samples {
            let c = canon(v);
            if let Some(prev) = entry.insert(*t, c.clone()) {
                assert_eq!(prev, c, "generator produced conflicting values at t={t}");
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Go oracle wrappers
// ---------------------------------------------------------------------------------------------

#[derive(Serialize)]
struct VerifyBlockReq<'a> {
    dir: &'a str,
}

#[derive(Deserialize, Debug)]
struct VerifyBlockResp {
    ulid: String,
    min_time: i64,
    max_time: i64,
    meta_num_series: u64,
    meta_num_chunks: u64,
    meta_num_samples: u64,
    actual_num_series: u64,
    actual_num_samples: u64,
    health_err: String,
    #[serde(default)]
    critical_err: String,
    #[serde(default)]
    issue347_err: String,
    #[serde(default)]
    symbol_table_size: u64,
    #[serde(default)]
    index_format: i64,
    #[serde(default)]
    total_series: i64,
    #[serde(default)]
    out_of_order_series: i64,
    #[serde(default)]
    out_of_order_chunks: i64,
    #[serde(default)]
    duplicated_chunks: i64,
    #[serde(default)]
    outside_chunks: i64,
    #[serde(default)]
    complete_outside_chunks: i64,
    #[serde(default)]
    issue347_outside_chunks: i64,
    #[serde(default)]
    out_of_order_labels: i64,
    issues: Vec<String>,
}

#[derive(Serialize, Clone, Debug)]
struct QMatcher {
    #[serde(rename = "type")]
    typ: i32,
    name: String,
    value: String,
}

#[derive(Serialize, Clone, Debug)]
struct Query {
    kind: &'static str,
    min_time: i64,
    max_time: i64,
    matchers: Vec<QMatcher>,
    label: String,
}

#[derive(Serialize)]
struct QueryReq<'a> {
    dir: &'a str,
    queries: &'a [Query],
}

#[derive(Deserialize, Debug)]
struct QSeries {
    labels: Vec<LabelJson>,
    #[serde(default)]
    samples: Option<Vec<[i64; 2]>>,
    #[serde(default)]
    histograms: Option<Vec<HistogramJson>>,
}

#[derive(Deserialize, Debug)]
struct QResult {
    #[serde(default)]
    series: Vec<QSeries>,
    #[serde(default)]
    values: Option<Vec<String>>,
    #[serde(default)]
    err: String,
}

#[derive(Deserialize, Debug)]
struct QueryResp {
    block_ulids: Vec<String>,
    results: Vec<QResult>,
}

fn go_verify_block(dir: &Path) -> VerifyBlockResp {
    invoke_oracle(
        "w5-verify-block",
        &VerifyBlockReq {
            dir: dir.to_str().unwrap(),
        },
    )
    .unwrap_or_else(|e| panic!("go w5-verify-block {}: {e:#}", dir.display()))
}

fn go_verify_block_raw(dir: &Path) -> VerifyBlockResp {
    go_verify_block(dir)
}

fn go_query(dir: &Path, queries: &[Query]) -> QueryResp {
    invoke_oracle(
        "w5-tsdb-query",
        &QueryReq {
            dir: dir.to_str().unwrap(),
            queries,
        },
    )
    .unwrap_or_else(|e| panic!("go w5-tsdb-query {}: {e:#}", dir.display()))
}

fn qseries_to_entry(s: &QSeries) -> (SKey, Samples) {
    let key: SKey = s
        .labels
        .iter()
        .map(|l| (l.name.clone(), l.value.clone()))
        .collect();
    let mut samples = Samples::new();
    for [t, bits] in s.samples.as_deref().unwrap_or(&[]) {
        assert!(
            samples.insert(*t, Canon::F(*bits as u64)).is_none(),
            "go returned duplicate timestamp {t} for {}",
            skey_str(&key)
        );
    }
    for h in s.histograms.as_deref().unwrap_or(&[]) {
        assert!(
            samples.insert(h.timestamp_ms, canon_from_go(h)).is_none(),
            "go returned duplicate histogram timestamp {} for {}",
            h.timestamp_ms,
            skey_str(&key)
        );
    }
    (key, samples)
}

fn select_all_query() -> Query {
    Query {
        kind: "select",
        min_time: i64::MIN,
        max_time: i64::MAX,
        matchers: vec![QMatcher {
            typ: 2,
            name: "__name__".into(),
            value: ".*".into(),
        }],
        label: String::new(),
    }
}

fn go_dump(dir: &Path) -> Truth {
    let resp = go_query(dir, &[select_all_query()]);
    let r = &resp.results[0];
    assert!(r.err.is_empty(), "go select-all error: {}", r.err);
    let mut out = Truth::new();
    for s in &r.series {
        let (k, v) = qseries_to_entry(s);
        assert!(
            out.insert(k.clone(), v).is_none(),
            "go returned series {} twice",
            skey_str(&k)
        );
    }
    out
}

fn first_diff(label: &str, want: &Truth, got: &Truth) -> Option<String> {
    for (k, w) in want {
        match got.get(k) {
            None => {
                return Some(format!(
                    "{label}: series {} missing ({} samples expected)",
                    skey_str(k),
                    w.len()
                ))
            }
            Some(g) => {
                for (t, wv) in w {
                    match g.get(t) {
                        None => {
                            return Some(format!(
                                "{label}: series {} lost sample t={t}",
                                skey_str(k)
                            ))
                        }
                        Some(gv) if gv != wv => {
                            return Some(format!(
                            "{label}: series {} t={t} value differs:\n want {wv:?}\n  got {gv:?}",
                            skey_str(k)
                        ))
                        }
                        _ => {}
                    }
                }
                if let Some(t) = g.keys().find(|t| !w.contains_key(t)) {
                    return Some(format!(
                        "{label}: series {} has unexpected extra sample t={t}",
                        skey_str(k)
                    ));
                }
            }
        }
    }
    got.keys()
        .find(|k| !want.contains_key(*k))
        .map(|k| format!("{label}: unexpected extra series {}", skey_str(k)))
}

fn assert_same(label: &str, want: &Truth, got: &Truth) {
    if let Some(d) = first_diff(label, want, got) {
        let ws: usize = want.values().map(|s| s.len()).sum();
        let gs: usize = got.values().map(|s| s.len()).sum();
        panic!(
            "{d}\n(want {} series / {ws} samples, got {} series / {gs} samples)",
            want.len(),
            got.len()
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Bucket helpers
// ---------------------------------------------------------------------------------------------

fn copy_dir(src: &Path, dst: &Path) {
    std::fs::create_dir_all(dst).unwrap();
    for e in std::fs::read_dir(src).unwrap() {
        let e = e.unwrap();
        let to = dst.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy_dir(&e.path(), &to);
        } else {
            std::fs::copy(e.path(), to).unwrap();
        }
    }
}

/// The entries of a tenant's bucket directory, which does not exist if none of its planned blocks
/// had samples.
fn tenant_dir_entries(root_dir: &Path, tenant: &str) -> Vec<std::fs::DirEntry> {
    match std::fs::read_dir(root_dir.join(tenant)) {
        Ok(entries) => entries.map(|e| e.unwrap()).collect(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
        Err(e) => panic!("reading the bucket of {tenant}: {e}"),
    }
}

fn tenant_block_ids(root_dir: &Path, tenant: &str) -> BTreeSet<Ulid> {
    let mut out = BTreeSet::new();
    for e in tenant_dir_entries(root_dir, tenant) {
        if let Ok(id) = Ulid::from_string(&e.file_name().to_string_lossy()) {
            if e.path().join("meta.json").exists() {
                out.insert(id);
            }
        }
    }
    out
}

fn marked_ids(root_dir: &Path, tenant: &str, mark: &str) -> BTreeSet<Ulid> {
    let mut out = BTreeSet::new();
    for e in tenant_dir_entries(root_dir, tenant) {
        if let Ok(id) = Ulid::from_string(&e.file_name().to_string_lossy()) {
            if e.path().join(mark).exists() {
                out.insert(id);
            }
        }
    }
    out
}

fn global_marker_ids(root_dir: &Path, tenant: &str, suffix: &str) -> BTreeSet<Ulid> {
    let mut out = BTreeSet::new();
    let Ok(rd) = std::fs::read_dir(root_dir.join(tenant).join("markers")) else {
        return out;
    };
    for e in rd {
        let name = e.unwrap().file_name().to_string_lossy().to_string();
        if let Some(id) = name.strip_suffix(suffix) {
            out.insert(Ulid::from_string(id).unwrap_or_else(|_| panic!("bad marker name {name}")));
        }
    }
    out
}

/// Copies the given blocks of a tenant into a fresh directory so Go can open it as a TSDB.
fn snapshot_blocks(root_dir: &Path, tenant: &str, ids: &BTreeSet<Ulid>, into: &Path) {
    let _ = std::fs::remove_dir_all(into);
    std::fs::create_dir_all(into.join("wal")).unwrap();
    for id in ids {
        copy_dir(
            &root_dir.join(tenant).join(id.to_string()),
            &into.join(id.to_string()),
        );
    }
}

// ---------------------------------------------------------------------------------------------
// Scenario execution
// ---------------------------------------------------------------------------------------------

struct Counters {
    scenarios: usize,
    blocks_uploaded: usize,
    blocks_verified: usize,
    samples_checked: usize,
    series_checked: usize,
    sg_series_queries: usize,
    sg_label_queries: usize,
    sg_series_compared: usize,
    sparse_headers: usize,
}

fn now_secs() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64
}

async fn upload_spec_block(
    seed: u64,
    tp: &TenantPlan,
    spec: &BlockSpec,
    user_bucket: &BucketClient,
    stage: &Path,
    truth: &mut Truth,
) -> Option<Ulid> {
    let data = block_samples(seed, tp, spec);
    if data.is_empty() {
        return None;
    }
    let mut series = Vec::new();
    for (si, samples) in &data {
        let decoded: Vec<DecodedSample> = samples
            .iter()
            .map(|(t, v)| DecodedSample {
                st: 0,
                t: *t,
                value: v.clone(),
            })
            .collect();
        let chunks = encode_samples_into_chunks(&decoded, 120).expect("encode chunks");
        let labels = &tp.series[*si].labels;
        series.push(CompactionSeries {
            labels: Labels::from_pairs(labels.iter().map(|(n, v)| (n.as_str(), v.as_str()))),
            chunks,
            tombstones: Vec::new(),
        });
    }
    let meta = write_block_from_series(
        stage,
        spec.mint,
        spec.maxt,
        series,
        TsdbCompaction {
            level: spec.level,
            ..Default::default()
        },
        spec.ooo,
        0,
    )
    .expect("write block")?;
    let dir = stage.join(meta.ulid.to_string());
    let mut shipped = ShipperBlockMeta::read_from_dir(&dir).expect("read written meta");
    shipped.compaction.sources = vec![meta.ulid];
    shipped.thanos.source = SourceType::Receive;
    shipped
        .thanos
        .labels
        .insert("__org_id__".into(), tp.id.clone());
    if spec.ooo {
        shipped
            .thanos
            .labels
            .insert("__out_of_order__".into(), "true".into());
        shipped.out_of_order = true;
    }
    mimir_storage::shipper::upload_block(user_bucket, &dir, Some(shipped))
        .await
        .expect("upload block");
    std::fs::remove_dir_all(&dir).unwrap();
    if !spec.premark_old_deletion {
        add_to_truth(truth, tp, &data);
    }
    let id = meta.ulid;
    if spec.no_compact {
        mimir_compactor::global_markers::mark_for_no_compact(
            user_bucket,
            id,
            NoCompactReason::Manual,
            "fuzz",
            &[],
        )
        .await
        .expect("mark no-compact");
    }
    if spec.premark_old_deletion {
        let mark = DeletionMark {
            id,
            version: 1,
            details: "fuzz-old".into(),
            deletion_time: now_secs() - 48 * 3600,
        };
        let bytes = serde_json::to_vec(&mark).unwrap();
        user_bucket
            .upload(&format!("{id}/deletion-mark.json"), bytes.clone())
            .await
            .unwrap();
        user_bucket
            .upload(&format!("markers/{id}-deletion-mark.json"), bytes)
            .await
            .unwrap();
    }
    Some(id)
}

fn compactor_config(data_dir: &Path, symbol_threshold: u64, sparse_rate: usize) -> CompactorConfig {
    let mut cfg = CompactorConfig {
        block_ranges: DurationList(vec![
            GoDuration::from_millis(M30),
            GoDuration::from_millis(H6),
            GoDuration::from_millis(H24),
        ]),
        data_dir: data_dir.to_string_lossy().into_owned(),
        first_level_compaction_wait_period: GoDuration::ZERO,
        first_level_compaction_ooo_wait_period: GoDuration::ZERO,
        first_level_compaction_skip_future_max_time: false,
        compaction_concurrency: 2,
        compaction_retries: 1,
        max_compaction_time: GoDuration::ZERO,
        block_symbol_table_size_threshold: symbol_threshold,
        sparse_index_headers_sampling_rate: sparse_rate as i64,
        ..CompactorConfig::default()
    };
    cfg.retry_min_backoff = GoDuration::ZERO;
    cfg.retry_max_backoff = GoDuration::ZERO;
    cfg
}

struct Harness {
    root: BucketClient,
    root_dir: PathBuf,
    work: PathBuf,
    compactor: Arc<MultitenantCompactor>,
    cleaner_provider: Arc<StaticCleanerConfigProvider>,
}

impl Harness {
    fn new(tmp: &Path, plan: &Plan) -> Self {
        Self::new_with_options(tmp, plan, 0, 0)
    }

    fn new_with_options(
        tmp: &Path,
        plan: &Plan,
        symbol_threshold: u64,
        sparse_rate: usize,
    ) -> Self {
        let root_dir = tmp.join("bucket");
        std::fs::create_dir_all(&root_dir).unwrap();
        let root = BucketClient::new_filesystem(&root_dir).unwrap();
        let mut provider = StaticMultitenantConfigProvider::default();
        let cleaner_provider = Arc::new(StaticCleanerConfigProvider::default());
        for t in &plan.tenants {
            provider.set_split_and_merge_shards(&t.id, t.shards);
            provider.set_split_groups(&t.id, t.groups);
            cleaner_provider.set_split_and_merge_shards(&t.id, t.shards);
            cleaner_provider.set_split_groups(&t.id, t.groups);
        }
        let deps = MultitenantCompactorDeps::new(root.clone(), Arc::new(provider));
        let compactor = MultitenantCompactor::new(
            compactor_config(&tmp.join("compactor"), symbol_threshold, sparse_rate),
            Arc::new(Registry::new()),
            deps,
        )
        .unwrap();
        Self {
            root,
            root_dir,
            work: tmp.to_path_buf(),
            compactor,
            cleaner_provider,
        }
    }

    fn cleaner(&self, delay: Duration) -> BlocksCleaner {
        BlocksCleaner::new(
            BlocksCleanerConfig {
                deletion_delay: delay,
                compaction_block_ranges: vec![M30, H6, H24],
                ..BlocksCleanerConfig::default()
            },
            self.root.clone(),
            Arc::new(|_| Ok(true)),
            self.cleaner_provider.clone(),
            None,
        )
    }
}

struct TenantState {
    live: BTreeSet<Ulid>,
    marked: BTreeSet<Ulid>,
    no_compact: BTreeSet<Ulid>,
}

fn tenant_state(h: &Harness, tenant: &str) -> TenantState {
    let all = tenant_block_ids(&h.root_dir, tenant);
    let marked = marked_ids(&h.root_dir, tenant, "deletion-mark.json");
    let no_compact = marked_ids(&h.root_dir, tenant, "no-compact-mark.json");
    TenantState {
        live: all.difference(&marked).copied().collect(),
        marked,
        no_compact,
    }
}

async fn check_bucket_index(h: &Harness, tenant: &str, label: &str) {
    let all = tenant_block_ids(&h.root_dir, tenant);
    let marked = marked_ids(&h.root_dir, tenant, "deletion-mark.json");
    let idx = read_index(&h.root, tenant).await;
    if !h.root_dir.join(tenant).exists() {
        assert!(
            idx.is_err(),
            "{label}: {tenant} has a bucket index but no bucket directory"
        );
        return;
    }
    let idx = idx.unwrap_or_else(|e| panic!("{label}: read bucket index of {tenant}: {e}"));
    let idx_blocks: BTreeSet<Ulid> = idx.blocks.iter().map(|b| b.id).collect();
    let idx_marks: BTreeSet<Ulid> = idx.block_deletion_marks.iter().map(|m| m.id).collect();
    assert_eq!(
        idx_blocks, all,
        "{label}: {tenant} bucket-index blocks differ from blocks in the bucket"
    );
    assert_eq!(
        idx_marks, marked,
        "{label}: {tenant} bucket-index deletion marks differ from deletion-mark.json files"
    );
    let gm = global_marker_ids(&h.root_dir, tenant, "-deletion-mark.json");
    for id in &marked {
        assert!(
            gm.contains(id),
            "{label}: {tenant} block {id} is marked for deletion but has no global marker"
        );
    }
    let gnc = global_marker_ids(&h.root_dir, tenant, "-no-compact-mark.json");
    for id in marked_ids(&h.root_dir, tenant, "no-compact-mark.json") {
        assert!(
            gnc.contains(&id),
            "{label}: {tenant} block {id} is no-compact but has no global marker"
        );
    }

    #[derive(Serialize)]
    struct Req<'a> {
        dir: &'a str,
        user_id: &'a str,
    }
    #[derive(Deserialize)]
    struct Resp {
        block_ulids: Option<Vec<String>>,
        mark_ulids: Option<Vec<String>>,
    }
    let go: Resp = invoke_oracle(
        "bucket-index-read",
        &Req {
            dir: h.root_dir.to_str().unwrap(),
            user_id: tenant,
        },
    )
    .unwrap_or_else(|e| panic!("{label}: go bucket-index-read {tenant}: {e:#}"));
    let go_blocks: BTreeSet<String> = go.block_ulids.unwrap_or_default().into_iter().collect();
    let go_marks: BTreeSet<String> = go.mark_ulids.unwrap_or_default().into_iter().collect();
    assert_eq!(
        go_blocks,
        idx_blocks
            .iter()
            .map(|u| u.to_string())
            .collect::<BTreeSet<_>>(),
        "{label}: {tenant} go/rust bucket-index blocks"
    );
    assert_eq!(
        go_marks,
        idx_marks
            .iter()
            .map(|u| u.to_string())
            .collect::<BTreeSet<_>>(),
        "{label}: {tenant} go/rust bucket-index marks"
    );
}

fn verify_live_blocks(
    h: &Harness,
    tenant: &str,
    st: &TenantState,
    label: &str,
    symbol_threshold: u64,
    sparse_rate: usize,
    counters: &mut Counters,
) {
    for id in &st.live {
        let dir = h.root_dir.join(tenant).join(id.to_string());
        let v = go_verify_block(&dir);
        counters.blocks_verified += 1;
        // Rust GatherBlockHealthStats must agree with Go on every counter, including the symbol table size.
        let m = ShipperBlockMeta::read_from_dir(&dir).unwrap();
        let rs =
            mimir_compactor::bucket_compactor::gather_block_health(&dir, m.min_time, m.max_time)
                .unwrap();
        assert_eq!(
            (
                i64::from(rs.index_format),
                rs.symbol_table_size,
                rs.total_series,
                rs.out_of_order_series,
                rs.out_of_order_chunks,
                rs.duplicated_chunks,
                rs.outside_chunks,
                rs.complete_outside_chunks,
                rs.issue_347_outside_chunks,
                rs.out_of_order_labels
            ),
            (
                v.index_format,
                v.symbol_table_size,
                v.total_series,
                v.out_of_order_series,
                v.out_of_order_chunks,
                v.duplicated_chunks,
                v.outside_chunks,
                v.complete_outside_chunks,
                v.issue347_outside_chunks,
                v.out_of_order_labels
            ),
            "{label}: {tenant}/{id} rust vs go block health stats"
        );
        // Compactor outputs above the symbol table threshold are preemptively marked no-compact; nothing else is.
        let produced_by_compactor = !matches!(m.thanos.source, SourceType::Receive);
        let sparse_path = dir.join("sparse-index-header");
        if sparse_rate > 0 && produced_by_compactor {
            assert!(sparse_path.exists(), "{label}: {tenant}/{id} compactor output has no sparse-index-header (sampling rate {sparse_rate})");
            check_sparse_index_header(&dir, sparse_rate, &format!("{label}: {tenant}/{id}"));
            counters.sparse_headers += 1;
        } else {
            assert!(
                !sparse_path.exists(),
                "{label}: {tenant}/{id} unexpected sparse-index-header"
            );
        }
        let marker = dir.join("no-compact-mark.json");
        let preemptive = marker.exists()
            && serde_json::from_slice::<serde_json::Value>(&std::fs::read(&marker).unwrap())
                .unwrap()["reason"]
                == "preemptive";
        if symbol_threshold > 0 && produced_by_compactor {
            assert_eq!(
                preemptive,
                v.symbol_table_size > symbol_threshold,
                "{label}: {tenant}/{id} preemptive no-compact mark vs go symbol table size {} (threshold {symbol_threshold})",
                v.symbol_table_size
            );
        } else {
            assert!(
                !preemptive,
                "{label}: {tenant}/{id} was marked preemptive without a threshold hit"
            );
        }
        assert_eq!(v.ulid, id.to_string());
        assert!(
            v.issues.is_empty(),
            "{label}: {tenant}/{id} go block verification issues: {:#?}",
            v.issues
        );
        assert_eq!(
            v.actual_num_series, v.meta_num_series,
            "{label}: {tenant}/{id} meta series"
        );
        assert_eq!(
            v.actual_num_samples, v.meta_num_samples,
            "{label}: {tenant}/{id} meta samples"
        );
        assert!(
            v.meta_num_chunks > 0 && v.min_time < v.max_time,
            "{label}: {tenant}/{id} degenerate block"
        );
        let meta = ShipperBlockMeta::read_from_dir(&dir).unwrap();
        assert!(
            v.health_err.is_empty() || meta.out_of_order,
            "{label}: {tenant}/{id} go GatherBlockHealthStats: {}",
            v.health_err
        );
        if let Some(shard) = meta.thanos.labels.get("__compactor_shard_id__") {
            let (idx, count) = parse_shard(shard);
            check_block_shard(&dir, idx, count);
        }
    }
}

#[derive(Deserialize, PartialEq, Debug)]
struct SparseOffsetJson {
    value: String,
    table_off: i64,
}

#[derive(Deserialize, PartialEq, Debug)]
struct SparsePostingJson {
    offsets: Option<Vec<SparseOffsetJson>>,
    last_val_offset: i64,
}

#[derive(Deserialize, PartialEq, Debug)]
struct SparseJson {
    symbols_count: i64,
    symbol_offsets: Option<Vec<i64>>,
    postings: BTreeMap<String, SparsePostingJson>,
    sampling_factor: i64,
    #[serde(default)]
    error: String,
}

impl SparseJson {
    /// Go encodes empty slices as null in one command and as [] in the other.
    fn normalized(mut self) -> Self {
        self.symbol_offsets.get_or_insert_with(Vec::new);
        for p in self.postings.values_mut() {
            p.offsets.get_or_insert_with(Vec::new);
        }
        self
    }
}

/// The sparse index-header written by the Rust compactor must equal the one Go builds from the same index.
fn check_sparse_index_header(dir: &Path, factor: usize, what: &str) {
    #[derive(Serialize)]
    struct ReadReq {
        sparse_path: String,
        sparse_factor: usize,
    }
    #[derive(Serialize)]
    struct BuildReq {
        index_path: String,
        sparse_factor: usize,
    }
    let got: SparseJson = invoke_oracle(
        "w4-sparse-read",
        &ReadReq {
            sparse_path: dir
                .join("sparse-index-header")
                .to_string_lossy()
                .into_owned(),
            sparse_factor: factor,
        },
    )
    .unwrap_or_else(|e| panic!("{what}: go w4-sparse-read: {e:#}"));
    assert!(
        got.error.is_empty(),
        "{what}: go cannot load the rust sparse index-header: {}",
        got.error
    );
    let want: SparseJson = invoke_oracle(
        "w5-sparse-build",
        &BuildReq {
            index_path: dir.join("index").to_string_lossy().into_owned(),
            sparse_factor: factor,
        },
    )
    .unwrap_or_else(|e| panic!("{what}: go w5-sparse-build: {e:#}"));
    assert_eq!(
        got.normalized(),
        want.normalized(),
        "{what}: sparse index-header differs from the one go builds (sampling rate {factor})"
    );
}

fn parse_shard(v: &str) -> (u64, u64) {
    let parts: Vec<&str> = v.split('_').collect();
    assert!(parts.len() == 3 && parts[1] == "of", "bad shard id {v}");
    (
        parts[0].parse::<u64>().unwrap() - 1,
        parts[2].parse().unwrap(),
    )
}

fn check_block_shard(dir: &Path, index: u64, count: u64) {
    let snap = tempfile::tempdir().unwrap();
    std::fs::create_dir_all(snap.path().join("wal")).unwrap();
    copy_dir(dir, &snap.path().join(dir.file_name().unwrap()));
    let dump = go_dump(snap.path());
    let keys: Vec<&SKey> = dump.keys().collect();
    for (k, s) in keys.iter().zip(stable_shards(&keys, count)) {
        assert_eq!(
            s,
            index,
            "series {} sits in shard {}_of_{count} but go StableHash says shard {}",
            skey_str(k),
            index + 1,
            s + 1
        );
    }
}

async fn run_scenario(seed: u64, counters: &mut Counters) {
    let plan = gen_plan(seed);
    let tmp = tempfile::tempdir().unwrap();
    let symbol_threshold: u64 = if seed % 4 == 3 { 1_500 } else { 0 };
    let sparse_rate: usize = match seed % 6 {
        1 | 5 => 32,
        3 => 8,
        _ => 0,
    };
    let h = Harness::new_with_options(tmp.path(), &plan, symbol_threshold, sparse_rate);
    let mut truths: BTreeMap<String, Truth> = BTreeMap::new();
    let mut uploaded: BTreeMap<String, BTreeSet<Ulid>> = BTreeMap::new();
    let mut premarked: BTreeMap<String, BTreeSet<Ulid>> = BTreeMap::new();
    let max_phases = plan.tenants.iter().map(|t| t.phases.len()).max().unwrap();
    let mut cleaner_keep = h.cleaner(Duration::from_secs(12 * 3600));
    let mut cleaner_purge = h.cleaner(Duration::ZERO);
    let caches = Arc::new(Caches {
        index: MockMemcached::start(),
        chunks: MockMemcached::start(),
        metadata: MockMemcached::start(),
    });
    let variant = [
        Variant::Plain,
        Variant::Memcached,
        Variant::EagerIndexHeader,
    ][(seed % 3) as usize];
    let stores = Arc::new(
        BucketStores::new(h.root.clone())
            .try_with_bucket_store_config(bucket_store_config(variant, &caches))
            .unwrap_or_else(|e| panic!("store-gateway config: {e}"))
            .with_sync_dir(h.work.join("sg-sync-main").to_string_lossy().into_owned()),
    );

    for phase in 0..max_phases {
        let label = format!("seed {seed} phase {phase}");
        for tp in &plan.tenants {
            let Some(specs) = tp.phases.get(phase) else {
                continue;
            };
            let user_bucket = h.compactor.user_bucket(&tp.id);
            let stage = h.work.join("stage");
            std::fs::create_dir_all(&stage).unwrap();
            let truth = truths.entry(tp.id.clone()).or_default();
            for spec in specs {
                if let Some(id) =
                    upload_spec_block(seed, tp, spec, &user_bucket, &stage, truth).await
                {
                    counters.blocks_uploaded += 1;
                    uploaded.entry(tp.id.clone()).or_default().insert(id);
                    if spec.premark_old_deletion {
                        premarked.entry(tp.id.clone()).or_default().insert(id);
                    }
                }
            }
        }

        // The Go TSDB read of every block we uploaded must already equal the model (validates the generator).
        for tp in &plan.tenants {
            let Some(truth) = truths.get(&tp.id) else {
                continue;
            };
            let snap = h.work.join("snap-in");
            snapshot_blocks(
                &h.root_dir,
                &tp.id,
                &tenant_block_ids(&h.root_dir, &tp.id),
                &snap,
            );
            assert_same(
                &format!("{label} {} inputs (go read)", tp.id),
                truth,
                &go_dump(&snap),
            );
        }

        let before: BTreeMap<String, TenantState> = plan
            .tenants
            .iter()
            .map(|t| (t.id.clone(), tenant_state(&h, &t.id)))
            .collect();
        for tp in &plan.tenants {
            h.compactor
                .compact_user(&tp.id)
                .await
                .unwrap_or_else(|e| panic!("{label}: compact {}: {e}", tp.id));
        }
        cleaner_keep
            .run_cleanup()
            .await
            .unwrap_or_else(|e| panic!("{label}: cleanup(keep): {e}"));

        for tp in &plan.tenants {
            check_bucket_index(&h, &tp.id, &format!("{label} after compaction")).await;
            let st = tenant_state(&h, &tp.id);
            for id in &before[&tp.id].no_compact {
                assert!(
                    !st.marked.contains(id),
                    "{label}: {} no-compact block {id} was compacted away",
                    tp.id
                );
                assert!(
                    st.live.contains(id),
                    "{label}: {} no-compact block {id} disappeared",
                    tp.id
                );
            }
            let ids_before = tenant_block_ids(&h.root_dir, &tp.id);
            h.compactor.compact_user(&tp.id).await.unwrap();
            assert_eq!(
                tenant_block_ids(&h.root_dir, &tp.id),
                ids_before,
                "{label}: {} second compaction pass changed the bucket",
                tp.id
            );
            let snap = h.work.join("snap-live");
            snapshot_blocks(&h.root_dir, &tp.id, &st.live, &snap);
            let truth = &truths[&tp.id];
            assert_same(
                &format!("{label} {} live blocks (go read)", tp.id),
                truth,
                &go_dump(&snap),
            );
            counters.series_checked += truth.len();
            counters.samples_checked += truth.values().map(|s| s.len()).sum::<usize>();
            verify_live_blocks(
                &h,
                &tp.id,
                &st,
                &label,
                symbol_threshold,
                sparse_rate,
                counters,
            );
        }

        cleaner_purge
            .run_cleanup()
            .await
            .unwrap_or_else(|e| panic!("{label}: cleanup(purge): {e}"));
        for tp in &plan.tenants {
            check_bucket_index(&h, &tp.id, &format!("{label} after purge")).await;
            let st = tenant_state(&h, &tp.id);
            assert!(
                st.marked.is_empty(),
                "{label}: {} purge left deletion-marked blocks {:?}",
                tp.id,
                st.marked
            );
            // Lineage: compaction.sources of the live blocks must account for every block that was merged away.
            let all = uploaded.get(&tp.id).cloned().unwrap_or_default();
            let gone_premarked = premarked.get(&tp.id).cloned().unwrap_or_default();
            let mut covered: BTreeSet<Ulid> = BTreeSet::new();
            for id in &st.live {
                let m =
                    ShipperBlockMeta::read_from_dir(h.root_dir.join(&tp.id).join(id.to_string()))
                        .unwrap();
                for src in &m.compaction.sources {
                    assert!(
                        all.contains(src),
                        "{label}: {}/{id} lists unknown source {src}",
                        tp.id
                    );
                    covered.insert(*src);
                }
                let mut sorted = m.compaction.sources.clone();
                sorted.sort();
                sorted.dedup();
                assert_eq!(
                    sorted, m.compaction.sources,
                    "{label}: {}/{id} sources must be sorted and unique",
                    tp.id
                );
            }
            for src in &all {
                if gone_premarked.contains(src) || st.live.contains(src) {
                    continue;
                }
                assert!(covered.contains(src), "{label}: {} block {src} was merged away but no live block carries it in compaction.sources", tp.id);
            }
            let snap = h.work.join("snap-purged");
            snapshot_blocks(
                &h.root_dir,
                &tp.id,
                &tenant_block_ids(&h.root_dir, &tp.id),
                &snap,
            );
            assert_same(
                &format!("{label} {} after purge (go read)", tp.id),
                &truths[&tp.id],
                &go_dump(&snap),
            );
        }

        // Store-gateway: incremental sync of the new bucket state, then differential queries.
        caches.metadata.flush();
        {
            let stores = stores.clone();
            tokio::task::spawn_blocking(move || {
                if phase == 0 {
                    stores
                        .initial_sync()
                        .unwrap_or_else(|e| panic!("store-gateway initial sync: {e}"));
                } else {
                    stores
                        .sync_blocks()
                        .unwrap_or_else(|e| panic!("store-gateway sync: {e}"));
                }
            })
            .await
            .unwrap();
        }
        for tp in &plan.tenants {
            let st = tenant_state(&h, &tp.id);
            let snap = h.work.join(format!("sg-snap-{}", tp.id));
            snapshot_blocks(&h.root_dir, &tp.id, &st.live, &snap);
            let stores = stores.clone();
            let tenant = tp.id.clone();
            let label = format!("{label} sg[{variant:?}]");
            let live = st.live.clone();
            let mut sgc = SgCounters {
                series_queries: 0,
                label_queries: 0,
                series: 0,
            };
            let sgc = tokio::task::spawn_blocking(move || {
                let mut rng = Rng::new(mix(seed, phase as u64, 77));
                let threads = std::env::var("W5_SG_THREADS")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(4);
                check_store_gateway(
                    &stores, &tenant, &snap, &live, &mut rng, &label, threads, &mut sgc,
                );
                sgc
            })
            .await
            .unwrap();
            counters.sg_series_queries += sgc.series_queries;
            counters.sg_label_queries += sgc.label_queries;
            counters.sg_series_compared += sgc.series;
        }
    }

    let fds_before_close = open_fds();
    if variant == Variant::Memcached {
        let (ih, _, is) = caches.index.snapshot();
        let (ch, _, cs) = caches.chunks.snapshot();
        let (mh, mm, ms) = caches.metadata.snapshot();
        eprintln!("seed {seed} metadata cache: hits={mh} misses={mm} sets={ms}");
        eprintln!("seed {seed} memcached traffic: index hits={ih} sets={is}; chunks hits={ch} sets={cs}; metadata sets={ms}");
        assert!(
            is > 0 && cs > 0 && ms > 0,
            "seed {seed}: a bucket cache saw no writes (index={is} chunks={cs} metadata={ms})"
        );
        assert!(
            ih > 0 && ch > 0,
            "seed {seed}: warm queries never hit the index/chunks cache (index={ih} chunks={ch})"
        );

        // A second store-gateway with empty local state but the same warm remote caches must answer identically.
        let before = (caches.index.snapshot().0, caches.chunks.snapshot().0);
        let stores2 = Arc::new(
            BucketStores::new(h.root.clone())
                .try_with_bucket_store_config(bucket_store_config(variant, &caches))
                .unwrap_or_else(|e| panic!("store-gateway config: {e}"))
                .with_sync_dir(h.work.join("sg-sync-warm").to_string_lossy().into_owned()),
        );
        {
            let stores2 = stores2.clone();
            tokio::task::spawn_blocking(move || {
                stores2
                    .initial_sync()
                    .unwrap_or_else(|e| panic!("warm store-gateway sync: {e}"))
            })
            .await
            .unwrap();
        }
        for tp in &plan.tenants {
            let st = tenant_state(&h, &tp.id);
            let snap = h.work.join(format!("sg-snap-warm-{}", tp.id));
            snapshot_blocks(&h.root_dir, &tp.id, &st.live, &snap);
            let (stores2, tenant, live) = (stores2.clone(), tp.id.clone(), st.live.clone());
            let label = format!("seed {seed} warm-cache store-gateway");
            let mut sgc = SgCounters {
                series_queries: 0,
                label_queries: 0,
                series: 0,
            };
            let sgc = tokio::task::spawn_blocking(move || {
                let mut rng = Rng::new(mix(seed, 99, 5));
                check_store_gateway(
                    &stores2, &tenant, &snap, &live, &mut rng, &label, 4, &mut sgc,
                );
                sgc
            })
            .await
            .unwrap();
            counters.sg_series_queries += sgc.series_queries;
            counters.sg_label_queries += sgc.label_queries;
            counters.sg_series_compared += sgc.series;
        }
        let after = (caches.index.snapshot().0, caches.chunks.snapshot().0);
        assert!(
            after.0 > before.0 && after.1 > before.1,
            "seed {seed}: the second store-gateway never read from the shared warm caches"
        );
        let stores2 = stores2.clone();
        tokio::task::spawn_blocking(move || {
            stores2
                .close_all()
                .unwrap_or_else(|e| panic!("closing the warm store-gateway: {e}"))
        })
        .await
        .unwrap();
    }
    {
        // A stopping service closes every tenant store and with it every index-header reader and file handle.
        let stores = stores.clone();
        tokio::task::spawn_blocking(move || {
            stores
                .close_all()
                .unwrap_or_else(|e| panic!("closing the store-gateway: {e}"))
        })
        .await
        .unwrap();
    }
    if std::env::var("W5_FD_TRACE").is_ok() {
        eprintln!(
            "seed {seed}: open fds before closing the store-gateway {fds_before_close}, after {}",
            open_fds()
        );
    }
    counters.scenarios += 1;
}

/// The lanes run as threads of one test process and every loaded block keeps index-header and chunk file
/// handles open, exactly like a store-gateway does; production runs with a large nofile limit, so the
/// test process gets the hard limit too instead of the usual soft limit of 1024.
fn raise_nofile_limit() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        let mut lim = libc::rlimit {
            rlim_cur: 0,
            rlim_max: 0,
        };
        // SAFETY: plain libc calls on a stack-allocated struct.
        unsafe {
            if libc::getrlimit(libc::RLIMIT_NOFILE, &mut lim) == 0 && lim.rlim_cur < lim.rlim_max {
                lim.rlim_cur = lim.rlim_max.min(1 << 20);
                libc::setrlimit(libc::RLIMIT_NOFILE, &lim);
            }
        }
    });
}

fn open_fds() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .map(|d| d.count())
        .unwrap_or(0)
}

fn scenario_count(default: usize) -> usize {
    std::env::var("W5_FUZZ_SCENARIOS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Runs scenarios [first + lane * per_lane, first + (lane + 1) * per_lane). The lanes are separate
/// tests so that cargo runs them in parallel.
fn run_main_lane(lane: u64) {
    raise_nofile_limit();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let mut counters = Counters {
        scenarios: 0,
        blocks_uploaded: 0,
        blocks_verified: 0,
        samples_checked: 0,
        series_checked: 0,
        sg_series_queries: 0,
        sg_label_queries: 0,
        sg_series_compared: 0,
        sparse_headers: 0,
    };
    let first: u64 = std::env::var("W5_FUZZ_FIRST_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let per_lane = scenario_count(5) as u64;
    for seed in first + lane * per_lane..first + (lane + 1) * per_lane {
        rt.block_on(run_scenario(seed, &mut counters));
    }
    eprintln!(
        "w5 compactor fuzz lane {lane}: {} scenarios, {} blocks uploaded, {} live blocks verified by go, {} series / {} samples compared bit-exact; \
         {} sparse index-headers equal go's; store-gateway: {} series queries ({} series), {} label queries diffed against go",
        counters.scenarios,
        counters.blocks_uploaded,
        counters.blocks_verified,
        counters.series_checked,
        counters.samples_checked,
        counters.sparse_headers,
        counters.sg_series_queries,
        counters.sg_series_compared,
        counters.sg_label_queries
    );
}

#[test]
fn w5_fuzz_compactor_split_merge_bucket_index_go_verification_lane0() {
    run_main_lane(0);
}

#[test]
fn w5_fuzz_compactor_split_merge_bucket_index_go_verification_lane1() {
    run_main_lane(1);
}

#[test]
fn w5_fuzz_compactor_split_merge_bucket_index_go_verification_lane2() {
    run_main_lane(2);
}

#[test]
fn w5_fuzz_compactor_split_merge_bucket_index_go_verification_lane3() {
    run_main_lane(3);
}

// ---------------------------------------------------------------------------------------------
// Mock memcached (text protocol) with per-command counters
// ---------------------------------------------------------------------------------------------

#[derive(Default)]
struct McStats {
    hits: std::sync::atomic::AtomicU64,
    misses: std::sync::atomic::AtomicU64,
    sets: std::sync::atomic::AtomicU64,
}

struct MockMemcached {
    addr: String,
    stats: Arc<McStats>,
    store: Arc<parking_lot::Mutex<BTreeMap<String, (u32, Vec<u8>)>>>,
    shutdown: Arc<tokio::sync::Notify>,
}

impl Drop for MockMemcached {
    fn drop(&mut self) {
        self.shutdown.notify_one();
    }
}

impl MockMemcached {
    fn start() -> Self {
        use std::sync::atomic::Ordering;
        use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
        let (tx, rx) = std::sync::mpsc::channel();
        let stats = Arc::new(McStats::default());
        let thread_stats = stats.clone();
        let store: Arc<parking_lot::Mutex<BTreeMap<String, (u32, Vec<u8>)>>> = Arc::default();
        let thread_store = store.clone();
        let shutdown = Arc::new(tokio::sync::Notify::new());
        let thread_shutdown = shutdown.clone();
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                tx.send(listener.local_addr().unwrap().to_string()).unwrap();
                let store = thread_store;
                loop {
                    let mut sock = tokio::select! {
                        _ = thread_shutdown.notified() => return,
                        accepted = listener.accept() => accepted.unwrap().0,
                    };
                    let store = store.clone();
                    let stats = thread_stats.clone();
                    tokio::spawn(async move {
                        let (rd, mut wr) = sock.split();
                        let mut rd = BufReader::new(rd);
                        loop {
                            let mut line = Vec::new();
                            match rd.read_until(b'\n', &mut line).await {
                                Ok(0) | Err(_) => return,
                                Ok(_) => {}
                            }
                            let line = String::from_utf8_lossy(&line).trim_end().to_string();
                            let parts: Vec<&str> = line.split(' ').collect();
                            match parts[0] {
                                "get" | "gets" => {
                                    let mut out = Vec::new();
                                    for key in &parts[1..] {
                                        let found = store.lock().get(*key).cloned();
                                        match found {
                                            Some((flags, value)) => {
                                                stats.hits.fetch_add(1, Ordering::Relaxed);
                                                let cas =
                                                    if parts[0] == "gets" { " 1" } else { "" };
                                                out.extend_from_slice(
                                                    format!(
                                                        "VALUE {key} {flags} {}{cas}\r\n",
                                                        value.len()
                                                    )
                                                    .as_bytes(),
                                                );
                                                out.extend_from_slice(&value);
                                                out.extend_from_slice(b"\r\n");
                                            }
                                            None => {
                                                stats.misses.fetch_add(1, Ordering::Relaxed);
                                            }
                                        }
                                    }
                                    out.extend_from_slice(b"END\r\n");
                                    let _ = wr.write_all(&out).await;
                                }
                                "set" | "add" => {
                                    let key = parts[1].to_string();
                                    let flags: u32 = parts[2].parse().unwrap_or(0);
                                    let len: usize = parts[4].parse().unwrap_or(0);
                                    let mut value = vec![0u8; len + 2];
                                    if rd.read_exact(&mut value).await.is_err() {
                                        return;
                                    }
                                    value.truncate(len);
                                    let stored = {
                                        let mut s = store.lock();
                                        if parts[0] == "add" && s.contains_key(&key) {
                                            false
                                        } else {
                                            s.insert(key, (flags, value));
                                            true
                                        }
                                    };
                                    if stored {
                                        stats.sets.fetch_add(1, Ordering::Relaxed);
                                    }
                                    let _ = wr
                                        .write_all(if stored {
                                            b"STORED\r\n"
                                        } else {
                                            b"NOT_STORED\r\n"
                                        })
                                        .await;
                                }
                                "delete" => {
                                    let removed = store.lock().remove(parts[1]).is_some();
                                    let _ = wr
                                        .write_all(if removed {
                                            b"DELETED\r\n"
                                        } else {
                                            b"NOT_FOUND\r\n"
                                        })
                                        .await;
                                }
                                "touch" => {
                                    let _ = wr.write_all(b"TOUCHED\r\n").await;
                                }
                                "flush_all" => {
                                    store.lock().clear();
                                    let _ = wr.write_all(b"OK\r\n").await;
                                }
                                "version" => {
                                    let _ = wr.write_all(b"VERSION 1.6.0\r\n").await;
                                }
                                "quit" => return,
                                other => {
                                    let _ = wr
                                        .write_all(
                                            format!("ERROR unsupported {other}\r\n").as_bytes(),
                                        )
                                        .await;
                                }
                            }
                        }
                    });
                }
            });
        });
        Self {
            addr: rx.recv().unwrap(),
            stats,
            store,
            shutdown,
        }
    }

    /// Models TTL expiry of everything cached so far.
    fn flush(&self) {
        self.store.lock().clear();
    }

    fn snapshot(&self) -> (u64, u64, u64) {
        use std::sync::atomic::Ordering;
        (
            self.stats.hits.load(Ordering::Relaxed),
            self.stats.misses.load(Ordering::Relaxed),
            self.stats.sets.load(Ordering::Relaxed),
        )
    }
}

struct Caches {
    index: MockMemcached,
    chunks: MockMemcached,
    metadata: MockMemcached,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Variant {
    Plain,
    Memcached,
    EagerIndexHeader,
}

fn bucket_store_config(variant: Variant, caches: &Caches) -> mimir_config::BucketStoreConfig {
    // small limiter batches
    let mut cfg = mimir_config::BucketStoreConfig {
        tenant_sync_concurrency: 2,
        streaming_series_batch_size: 7,
        ..Default::default()
    };
    if matches!(variant, Variant::Memcached | Variant::EagerIndexHeader) {
        let set = |m: &mut mimir_config::MemcachedClientConfig, addr: &str| {
            m.addresses = addr.to_string();
            m.timeout = GoDuration::from_secs(5);
            m.max_idle_connections = 8;
        };
        if variant == Variant::Memcached {
            cfg.index_cache.backend = "memcached".into();
            set(&mut cfg.index_cache.memcached, &caches.index.addr);
            cfg.metadata_cache.backend = "memcached".into();
            set(&mut cfg.metadata_cache.memcached, &caches.metadata.addr);
        }
        cfg.chunks_cache.backend = "memcached".into();
        set(&mut cfg.chunks_cache.memcached, &caches.chunks.addr);
    }
    if variant == Variant::EagerIndexHeader {
        cfg.index_header.lazy_loading_enabled = false;
        cfg.index_header.verify_on_load = true;
    }
    cfg
}

// ---------------------------------------------------------------------------------------------
// Store-gateway response handling
// ---------------------------------------------------------------------------------------------

use mimir_proto::storepb;
use mimir_storegateway::bucket_stores::BucketStores;

struct SgSeriesResult {
    series: Vec<(SKey, Vec<storepb::AggrChunk>)>,
    queried_blocks: BTreeSet<String>,
    chunk_batches: Vec<(usize, usize, usize)>, // (encoded bytes, bytes of all but last entry, entries)
}

fn lm(typ: i32, name: &str, value: &str) -> storepb::LabelMatcher {
    storepb::LabelMatcher {
        r#type: typ,
        name: name.into(),
        value: value.into(),
    }
}

fn to_sg_matchers(ms: &[QMatcher]) -> Vec<storepb::LabelMatcher> {
    ms.iter().map(|m| lm(m.typ, &m.name, &m.value)).collect()
}

fn assemble_series(resps: Vec<storepb::SeriesResponse>, skip_chunks: bool) -> SgSeriesResult {
    use storepb::series_response::Result as R;
    let mut series: Vec<(SKey, Vec<storepb::AggrChunk>)> = Vec::new();
    let mut hints = None;
    let mut ended = false;
    let mut chunk_batches = Vec::new();
    let mut next_index = 0u64;
    let mut saw_estimate = false;
    for r in resps {
        match r.result.expect("empty series response") {
            R::ResponseHints(h) => {
                assert!(hints.replace(h).is_none(), "multiple response hints");
            }
            R::StreamingSeries(b) => {
                assert!(!ended, "streaming series after end-of-series-stream");
                for s in b.series {
                    let key: SKey = s.labels.into_iter().map(|l| (l.name, l.value)).collect();
                    if let Some((prev, _)) = series.last() {
                        assert!(
                            prev < &key,
                            "series not strictly sorted: {} then {}",
                            skey_str(prev),
                            skey_str(&key)
                        );
                    }
                    series.push((key, Vec::new()));
                }
                ended |= b.is_end_of_series_stream;
            }
            R::StreamingChunksEstimate(_) => {
                assert!(ended, "chunks estimate before end of series stream");
                assert!(!saw_estimate, "duplicate chunks estimate");
                saw_estimate = true;
            }
            R::StreamingChunks(b) => {
                assert!(saw_estimate, "chunks before the estimate");
                let sizes: Vec<usize> = b.series.iter().map(prost::Message::encoded_len).collect();
                let total: usize = sizes.iter().sum();
                let all_but_last = total - sizes.last().copied().unwrap_or(0);
                chunk_batches.push((total, all_but_last, sizes.len()));
                for sc in b.series {
                    assert_eq!(
                        sc.series_index, next_index,
                        "streaming chunk series_index out of order"
                    );
                    next_index += 1;
                    series[sc.series_index as usize].1 = sc.chunks;
                }
            }
            R::Stats(_) | R::Warning(_) => {}
        }
    }
    assert!(ended, "no end-of-series-stream message");
    if skip_chunks {
        assert!(
            chunk_batches.is_empty(),
            "skip_chunks response carried chunks"
        );
    } else {
        assert!(
            series.iter().all(|(_, c)| !c.is_empty()),
            "a streamed series had no chunks"
        );
        assert_eq!(
            next_index as usize,
            series.len(),
            "not every series got a chunks entry"
        );
    }
    let queried_blocks = hints
        .expect("no response hints")
        .queried_blocks
        .into_iter()
        .map(|b| b.id)
        .collect();
    SgSeriesResult {
        series,
        queried_blocks,
        chunk_batches,
    }
}

fn decode_sg_chunk(c: &storepb::AggrChunk) -> Vec<DecodedSample> {
    use mimir_tsdb::chunkenc::{EncodedChunk, Encoding};
    let enc = match storepb::chunk::Encoding::try_from(c.raw.r#type).expect("chunk encoding") {
        storepb::chunk::Encoding::Chunk_XOR => Encoding::Xor,
        storepb::chunk::Encoding::Chunk_Histogram => Encoding::Histogram,
        storepb::chunk::Encoding::Chunk_FloatHistogram => Encoding::FloatHistogram,
        storepb::chunk::Encoding::Chunk_XOR2 => Encoding::Xor2,
        storepb::chunk::Encoding::Chunk_HistogramST => Encoding::HistogramSt,
        storepb::chunk::Encoding::Chunk_FloatHistogramST => Encoding::FloatHistogramSt,
    };
    let chunk = EncodedChunk::from_bytes(enc, c.raw.data.to_vec()).expect("sg chunk bytes");
    mimir_tsdb::querier::chunk_to_samples(&chunk).expect("decode sg chunk")
}

/// Decodes and merges the chunks of every series, trimmed to [mint, maxt]. Replica blocks may
/// deliver the same timestamp twice; it must carry the same value.
fn sg_to_truth(res: &SgSeriesResult, mint: i64, maxt: i64) -> Truth {
    let mut out = Truth::new();
    for (key, chunks) in &res.series {
        let mut samples = Samples::new();
        for c in chunks {
            let decoded = decode_sg_chunk(c);
            assert!(!decoded.is_empty(), "empty chunk for {}", skey_str(key));
            assert_eq!(
                decoded.first().unwrap().t,
                c.min_time,
                "{}: chunk min_time header",
                skey_str(key)
            );
            assert_eq!(
                decoded.last().unwrap().t,
                c.max_time,
                "{}: chunk max_time header",
                skey_str(key)
            );
            for d in decoded {
                if d.t < mint || d.t > maxt {
                    continue;
                }
                let v = canon(&d.value);
                if let Some(prev) = samples.insert(d.t, v.clone()) {
                    assert_eq!(
                        prev,
                        v,
                        "{}: replica chunks disagree at t={}",
                        skey_str(key),
                        d.t
                    );
                }
            }
        }
        if !samples.is_empty() {
            out.insert(key.clone(), samples);
        }
    }
    out
}

fn go_matchers_str(ms: &[QMatcher]) -> String {
    ms.iter()
        .map(|m| {
            format!(
                "{}{}{:?}",
                m.name,
                ["=", "!=", "=~", "!~"][m.typ as usize],
                m.value
            )
        })
        .collect::<Vec<_>>()
        .join(",")
}

fn go_truth_from(r: &QResult) -> Truth {
    assert!(r.err.is_empty(), "go query error: {}", r.err);
    let mut out = Truth::new();
    for s in &r.series {
        let (k, v) = qseries_to_entry(s);
        out.insert(k, v);
    }
    out
}

fn qm(typ: i32, name: &str, value: &str) -> QMatcher {
    QMatcher {
        typ,
        name: name.into(),
        value: value.into(),
    }
}

fn gen_matchers(rng: &mut Rng, keys: &[&SKey]) -> Vec<QMatcher> {
    let k = keys[rng.below(keys.len())];
    let get = |n: &str| k.iter().find(|(a, _)| a == n).map(|(_, v)| v.clone());
    let name = get("__name__").unwrap();
    let job = get("job").unwrap_or_default();
    match rng.below(18) {
        0 => vec![qm(0, "__name__", &name)],
        1 => vec![qm(
            2,
            "__name__",
            &format!("{}.*", name.chars().take(3).collect::<String>()),
        )],
        2 => vec![qm(2, "__name__", ".+"), qm(1, "job", &job)],
        3 => vec![
            qm(2, "__name__", ".+"),
            qm(
                3,
                "job",
                &format!("{}.*", job.chars().take(2).collect::<String>()),
            ),
        ],
        4 => vec![qm(0, "job", &job), qm(2, "instance", "host-[1-4].*")],
        5 => vec![qm(0, "__name__", &name), qm(0, "zone", "")],
        6 => vec![qm(2, "__name__", ".+"), qm(2, "env", "prod|dev")],
        7 => vec![qm(2, "pod", "pod-000[0-4].*")],
        8 => vec![qm(0, "__name__", "no_such_metric")],
        9 => vec![qm(1, "job", "api")],
        10 => vec![qm(0, "job", &job), qm(0, "__name__", &name)],
        11 => vec![qm(2, "__name__", ".*")],
        12 => vec![qm(2, "__name__", "(?i)HTTP.*|UP")],
        13 => vec![qm(2, "job", "\\pL+"), qm(2, "__name__", ".+")],
        14 => vec![
            qm(2, "instance", "host-.\\.example:91.0"),
            qm(3, "zone", "zone-1|zone-3"),
        ],
        15 => vec![qm(2, "name", "")]
            .into_iter()
            .chain([qm(2, "__name__", "[a-z_]+total|node_.*")])
            .collect(),
        16 => match k.iter().find(|(n, v)| !n.is_ascii() || !v.is_ascii()) {
            Some((n, v)) => vec![qm(0, n, v)],
            None => vec![qm(2, "job", "(日本語|über|émoji-.*)")],
        },
        _ => vec![
            qm(2, "__name__", ".+"),
            qm(1, "long", ""),
            qm(3, "weird", ".*quoted.*"),
        ],
    }
}

fn gen_range(rng: &mut Rng) -> (i64, i64) {
    match rng.below(5) {
        0 => (i64::MIN, i64::MAX),
        1 => (T0, T0 + H24),
        _ => {
            let a = T0 + rng.range(0, 24 * 60 - 1) * MIN;
            let len = rng.range(1, 300) * MIN;
            (a, a + len)
        }
    }
}

fn sg_range(mint: i64, maxt: i64) -> (i64, i64) {
    (mint, maxt)
}

fn series_request(
    mint: i64,
    maxt: i64,
    ms: &[QMatcher],
    skip_chunks: bool,
    batch: u64,
) -> storepb::SeriesRequest {
    let (min_time, max_time) = sg_range(mint, maxt);
    storepb::SeriesRequest {
        min_time,
        max_time,
        matchers: to_sg_matchers(ms),
        skip_chunks,
        streaming_chunks_batch_size: batch,
        ..Default::default()
    }
}

struct SgCounters {
    series_queries: usize,
    label_queries: usize,
    series: usize,
}

fn stable_shards(keys: &[&SKey], shards: u64) -> Vec<u64> {
    #[derive(Serialize)]
    struct Req {
        labels: Vec<Vec<LabelJson>>,
        shards: u64,
    }
    #[derive(Deserialize)]
    struct Resp {
        shard: Vec<u64>,
    }
    let resp: Resp = invoke_oracle(
        "w5-shard-of",
        &Req {
            labels: keys
                .iter()
                .map(|k| {
                    k.iter()
                        .map(|(n, v)| LabelJson {
                            name: n.clone(),
                            value: v.clone(),
                        })
                        .collect()
                })
                .collect(),
            shards,
        },
    )
    .unwrap();
    resp.shard
}

/// Runs a batch of queries through the store-gateway and diffs everything against Go.
fn check_store_gateway(
    stores: &Arc<BucketStores>,
    tenant: &str,
    snap: &Path,
    live: &BTreeSet<Ulid>,
    rng: &mut Rng,
    label: &str,
    threads: usize,
    sgc: &mut SgCounters,
) {
    let truth_all = go_dump(snap);
    if truth_all.is_empty() {
        return;
    }
    let keys: Vec<&SKey> = truth_all.keys().collect();

    // ---- queries shared by Go and the store-gateway
    let mut queries: Vec<Query> = Vec::new();
    for _ in 0..14 {
        let (mint, maxt) = gen_range(rng);
        queries.push(Query {
            kind: "select",
            min_time: mint,
            max_time: maxt,
            matchers: gen_matchers(rng, &keys),
            label: String::new(),
        });
    }
    for _ in 0..4 {
        let (mint, maxt) = gen_range(rng);
        queries.push(Query {
            kind: "label_names",
            min_time: mint,
            max_time: maxt,
            matchers: if rng.chance(1, 2) {
                gen_matchers(rng, &keys)
            } else {
                vec![]
            },
            label: String::new(),
        });
    }
    for _ in 0..6 {
        let (mint, maxt) = gen_range(rng);
        let lab = rng
            .pick(&[
                "__name__",
                "job",
                "instance",
                "env",
                "zone",
                "pod",
                "名前",
                "nonexistent",
            ])
            .to_string();
        queries.push(Query {
            kind: "label_values",
            min_time: mint,
            max_time: maxt,
            matchers: if rng.chance(1, 2) {
                gen_matchers(rng, &keys)
            } else {
                vec![]
            },
            label: lab,
        });
    }
    let go = go_query(snap, &queries);
    assert_eq!(go.results.len(), queries.len());
    let live_ids: BTreeSet<String> = live.iter().map(|u| u.to_string()).collect();
    assert_eq!(
        go.block_ulids.iter().cloned().collect::<BTreeSet<_>>(),
        live_ids,
        "{label}: go sees a different block set"
    );

    let run_pass = |pass: &str| {
        let stores = stores.clone();
        let queries = queries.clone();
        let tenant = tenant.to_string();
        let n = queries.len();
        let work = move |qi: usize| -> Vec<(
            usize,
            String,
            Result<(Truth, Vec<String>, Vec<usize>), String>,
        )> {
            let q = &queries[qi];
            let mut out = Vec::new();
            match q.kind {
                "select" => {
                    let batch = [0u64, 1, 3, 50][qi % 4];
                    let resp = stores.series(
                        &tenant,
                        &series_request(q.min_time, q.max_time, &q.matchers, false, batch),
                    );
                    out.push((qi, "series".to_string(), resp.map(|r| {
                        let res = assemble_series(r, false);
                        let sizes = res.chunk_batches.iter().map(|b| b.0).collect::<Vec<_>>();
                        for (total, but_last, entries) in &res.chunk_batches {
                            assert!(*but_last <= 1024 * 1024, "chunks batch of {entries} entries ({total} bytes) exceeds 1 MiB before its last entry");
                        }
                        (sg_to_truth(&res, q.min_time, q.max_time), res.series.iter().map(|(k, _)| skey_str(k)).collect(), sizes)
                    })));
                }
                "label_names" => {
                    let resp = stores.label_names(
                        &tenant,
                        &storepb::LabelNamesRequest {
                            start: q.min_time,
                            end: q.max_time,
                            matchers: to_sg_matchers(&q.matchers),
                            ..Default::default()
                        },
                    );
                    out.push((
                        qi,
                        "names".to_string(),
                        resp.map(|r| (Truth::new(), r.names, vec![])),
                    ));
                }
                _ => {
                    let resp = stores.label_values(
                        &tenant,
                        &storepb::LabelValuesRequest {
                            label: q.label.clone(),
                            start: q.min_time,
                            end: q.max_time,
                            matchers: to_sg_matchers(&q.matchers),
                            ..Default::default()
                        },
                    );
                    out.push((
                        qi,
                        "values".to_string(),
                        resp.map(|r| (Truth::new(), r.values, vec![])),
                    ));
                }
            }
            out
        };
        let results: Vec<_> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..threads)
                .map(|t| {
                    let work = &work;
                    let rt_handle = std::env::var("W5_SG_ENTER")
                        .ok()
                        .map(|_| tokio::runtime::Handle::current());
                    scope.spawn(move || {
                        let _guard = rt_handle.as_ref().map(|h| h.enter());
                        (t..n).step_by(threads).flat_map(work).collect::<Vec<_>>()
                    })
                })
                .collect();
            handles
                .into_iter()
                .flat_map(|h| h.join().unwrap())
                .collect()
        });
        let _ = pass;
        results
    };

    for pass in ["cold", "warm"] {
        let results = run_pass(pass);
        assert_eq!(results.len(), queries.len());
        for (qi, kind, res) in results {
            let q = &queries[qi];
            let ctx = format!(
                "{label} [{pass}] {tenant} {} {{{}}} [{}, {}]",
                q.kind,
                go_matchers_str(&q.matchers),
                q.min_time,
                q.max_time
            );
            let g = &go.results[qi];
            match kind.as_str() {
                "series" => {
                    sgc.series_queries += 1;
                    let (sg_truth, _, _) =
                        res.unwrap_or_else(|e| panic!("{ctx}: store-gateway error: {e}"));
                    let want = go_truth_from(g);
                    sgc.series += want.len();
                    assert_same(&ctx, &want, &sg_truth);
                }
                _ => {
                    sgc.label_queries += 1;
                    let (_, got, _) =
                        res.unwrap_or_else(|e| panic!("{ctx}: store-gateway error: {e}"));
                    assert!(g.err.is_empty(), "{ctx}: go error {}", g.err);
                    let mut want = g.values.clone().unwrap_or_default();
                    want.sort();
                    assert_eq!(got, want, "{ctx}: label results differ (sg vs go)");
                }
            }
        }
    }

    // ---- label limits: the first N of the sorted result
    for (qi, q) in queries.iter().enumerate() {
        if q.kind == "select" {
            continue;
        }
        let mut want = go.results[qi].values.clone().unwrap_or_default();
        want.sort();
        if want.len() < 2 {
            continue;
        }
        let limit = 1 + rng.below(want.len() - 1);
        let got = if q.kind == "label_names" {
            stores
                .label_names(
                    tenant,
                    &storepb::LabelNamesRequest {
                        start: q.min_time,
                        end: q.max_time,
                        matchers: to_sg_matchers(&q.matchers),
                        limit: limit as i64,
                        ..Default::default()
                    },
                )
                .map(|r| r.names)
        } else {
            stores
                .label_values(
                    tenant,
                    &storepb::LabelValuesRequest {
                        label: q.label.clone(),
                        start: q.min_time,
                        end: q.max_time,
                        matchers: to_sg_matchers(&q.matchers),
                        limit: limit as i64,
                        ..Default::default()
                    },
                )
                .map(|r| r.values)
        };
        let got = got.unwrap_or_else(|e| panic!("{label} {tenant} {} limit {limit}: {e}", q.kind));
        assert_eq!(
            got,
            want[..limit].to_vec(),
            "{label} {tenant} {} {{{}}} limit {limit}",
            q.kind,
            go_matchers_str(&q.matchers)
        );
    }

    // ---- skip_chunks, limit, shards and block matchers on one unsharded reference query
    let (mint, maxt) = (T0, T0 + H24);
    let ms = vec![qm(2, "__name__", ".+")];
    let full = {
        let r = stores
            .series(tenant, &series_request(mint, maxt, &ms, false, 0))
            .expect("series");
        assemble_series(r, false)
    };
    let full_keys: Vec<SKey> = full.series.iter().map(|(k, _)| k.clone()).collect();
    let skip = assemble_series(
        stores
            .series(tenant, &series_request(mint, maxt, &ms, true, 0))
            .expect("skip chunks"),
        true,
    );
    assert_eq!(
        skip.series
            .iter()
            .map(|(k, _)| k.clone())
            .collect::<Vec<_>>(),
        full_keys,
        "{label}: skip_chunks series differ"
    );
    assert_eq!(skip.queried_blocks, full.queried_blocks);

    if full_keys.len() > 2 {
        let lim = 1 + rng.below(full_keys.len() - 1);
        let mut req = series_request(mint, maxt, &ms, true, 0);
        req.limit = lim as i64;
        let limited = assemble_series(stores.series(tenant, &req).expect("limit"), true);
        assert_eq!(
            limited
                .series
                .iter()
                .map(|(k, _)| k.clone())
                .collect::<Vec<_>>(),
            full_keys[..lim].to_vec(),
            "{label}: series limit {lim} must return the first {lim} series"
        );
    }

    // __query_shard__: partitions the unsharded result, assignment equals Go StableHash
    let count = 2 + rng.below(4) as u64;
    let key_refs: Vec<&SKey> = full_keys.iter().collect();
    let expected_shard = stable_shards(&key_refs, count);
    let mut seen = 0usize;
    for idx in 0..count {
        let mut sms = ms.clone();
        sms.push(qm(0, "__query_shard__", &format!("{}_of_{count}", idx + 1)));
        let got = assemble_series(
            stores
                .series(tenant, &series_request(mint, maxt, &sms, true, 0))
                .expect("shard"),
            true,
        );
        let want: Vec<SKey> = full_keys
            .iter()
            .zip(&expected_shard)
            .filter(|(_, s)| **s == idx)
            .map(|(k, _)| k.clone())
            .collect();
        assert_eq!(
            got.series
                .iter()
                .map(|(k, _)| k.clone())
                .collect::<Vec<_>>(),
            want,
            "{label}: query shard {}_of_{count}",
            idx + 1
        );
        seen += want.len();
    }
    assert_eq!(
        seen,
        full_keys.len(),
        "{label}: shards must partition the series"
    );

    // __block_id: only the selected blocks are queried and only their data is returned
    if live.len() > 1 {
        let ids: Vec<Ulid> = live.iter().copied().filter(|_| rng.chance(1, 2)).collect();
        if !ids.is_empty() {
            let sub = snap.parent().unwrap().join(format!(
                "{}-sub",
                snap.file_name().unwrap().to_string_lossy()
            ));
            let id_set: BTreeSet<Ulid> = ids.iter().copied().collect();
            let src_root = snap;
            let _ = std::fs::remove_dir_all(&sub);
            std::fs::create_dir_all(sub.join("wal")).unwrap();
            for id in &ids {
                copy_dir(&src_root.join(id.to_string()), &sub.join(id.to_string()));
            }
            let pattern = ids
                .iter()
                .map(|u| u.to_string())
                .collect::<Vec<_>>()
                .join("|");
            let mut req = series_request(i64::MIN, i64::MAX, &ms, false, 0);
            req.request_hints = Some(storepb::SeriesRequestHints {
                block_matchers: vec![lm(2, "__block_id", &pattern)],
            });
            let got = assemble_series(stores.series(tenant, &req).expect("block matcher"), false);
            let want = go_dump(&sub);
            assert_same(
                &format!("{label} {tenant} block matcher {pattern}"),
                &want,
                &sg_to_truth(&got, i64::MIN, i64::MAX),
            );
            let queried: BTreeSet<Ulid> = got
                .queried_blocks
                .iter()
                .map(|b| Ulid::from_string(b).unwrap())
                .collect();
            assert_eq!(queried, id_set, "{label}: queried blocks hint");
        }
    }

    // chunk framing and index consistency of a full-range read
    let all = sg_to_truth(&full, i64::MIN, i64::MAX);
    assert_same(&format!("{label} {tenant} full read"), &truth_all, &all);
}

// ---------------------------------------------------------------------------------------------
// Local compaction with tombstones, vertical overlap and series splitting vs Go
// ---------------------------------------------------------------------------------------------

use mimir_compactor::bucket_compactor::{BlocksCompactor, TsdbCompactor};
use mimir_tsdb::chunkenc::Encoding;
use mimir_tsdb::tombstones::{write_tombstones_file, Interval, MemTombstones};

fn write_local_block(
    seed: u64,
    tp: &TenantPlan,
    spec: &BlockSpec,
    dir: &Path,
    rng: &mut Rng,
) -> Option<(PathBuf, Truth)> {
    let data = block_samples(seed, tp, spec);
    if data.is_empty() {
        return None;
    }
    let mut series = Vec::new();
    let mut model: Truth = Truth::new();
    for (si, samples) in &data {
        let decoded: Vec<DecodedSample> = samples
            .iter()
            .map(|(t, v)| DecodedSample {
                st: 0,
                t: *t,
                value: v.clone(),
            })
            .collect();
        series.push(CompactionSeries {
            labels: Labels::from_pairs(
                tp.series[*si]
                    .labels
                    .iter()
                    .map(|(n, v)| (n.as_str(), v.as_str())),
            ),
            chunks: encode_samples_into_chunks(&decoded, 120).expect("encode chunks"),
            tombstones: Vec::new(),
        });
        let entry = model.entry(tp.series[*si].labels.clone()).or_default();
        for (t, v) in samples {
            entry.insert(*t, canon(v));
        }
    }
    let meta = write_block_from_series(
        dir,
        spec.mint,
        spec.maxt,
        series,
        TsdbCompaction {
            level: 1,
            ..Default::default()
        },
        spec.ooo,
        0,
    )
    .expect("write block")?;
    let bdir = dir.join(meta.ulid.to_string());
    if rng.chance(3, 4) {
        // Tombstones are keyed by series ref: resolve the refs through the block index.
        let block = mimir_tsdb::block::Block::open(&bdir).expect("open block");
        let refs = block.index().postings("", &[""]).expect("all postings");
        let stones = MemTombstones::new();
        let ndel = 1 + rng.below(3.min(refs.len()));
        for _ in 0..ndel {
            let r = refs[rng.below(refs.len())];
            let (labels, _) = block.index().series(r).expect("series");
            let a = spec.mint + rng.range(0, (spec.maxt - spec.mint) - 1);
            let b = (a + rng.range(0, (spec.maxt - spec.mint) / 2)).min(spec.maxt - 1);
            stones.add_interval(r, Interval::new(a, b));
            let key: SKey = labels
                .iter()
                .map(|(n, v)| (n.to_string(), v.to_string()))
                .collect();
            if let Some(samples) = model.get_mut(&key) {
                samples.retain(|t, _| *t < a || *t > b);
            }
        }
        drop(block);
        write_tombstones_file(&bdir, &stones).expect("write tombstones");
    }
    model.retain(|_, s| !s.is_empty());
    Some((bdir, model))
}

struct LocalCounters {
    scenarios: usize,
    blocks: usize,
    shard_outputs: usize,
}

async fn run_local_scenario(seed: u64, counters: &mut LocalCounters) {
    let mut rng = Rng::new(mix(0xB10C, seed, 3));
    let nseries = 6 + rng.below(20);
    let highcard = rng.chance(1, 3);
    let series = gen_series(&mut rng, nseries, true, highcard, true);
    let tp = TenantPlan {
        id: "tenant-a".into(),
        series,
        phases: vec![],
        shards: 0,
        groups: 0,
    };
    let tmp = tempfile::tempdir().unwrap();
    let inputs = tmp.path().join("inputs");
    std::fs::create_dir_all(inputs.join("wal")).unwrap();

    let mut dirs = Vec::new();
    let mut expected = Truth::new();
    let nblocks = 2 + rng.below(4);
    for _ in 0..nblocks {
        let mint = T0 + rng.range(0, 3) * M30;
        let maxt = mint + *rng.pick(&[M30, 2 * M30, H2]);
        let sids: Vec<usize> = (0..tp.series.len()).filter(|_| rng.chance(3, 4)).collect();
        let mut spec = plain_block(
            mint,
            maxt,
            if sids.is_empty() { vec![0] } else { sids },
            rng.range(500, 1000) as u64,
            rng.next_u64(),
        );
        spec.ooo = rng.chance(1, 5);
        if let Some((dir, model)) = write_local_block(seed, &tp, &spec, &inputs, &mut rng) {
            for (k, samples) in model {
                let e = expected.entry(k).or_default();
                for (t, v) in samples {
                    if let Some(prev) = e.insert(t, v.clone()) {
                        assert_eq!(prev, v);
                    }
                }
            }
            dirs.push(dir);
            counters.blocks += 1;
        }
    }
    expected.retain(|_, s| !s.is_empty());
    assert_same(
        &format!("local seed {seed} inputs with tombstones (go read)"),
        &expected,
        &go_dump(&inputs),
    );

    let encoding = if rng.chance(1, 3) {
        Encoding::Xor2
    } else {
        Encoding::Xor
    };
    let compactor = TsdbCompactor::new(vec![H24], encoding, None);

    // vertical merge into one block
    let out = tmp.path().join("merged");
    std::fs::create_dir_all(out.join("wal")).unwrap();
    let ids = compactor
        .compact(&out, &dirs, &[])
        .await
        .unwrap_or_else(|e| panic!("local seed {seed}: compact: {e}"));
    assert_eq!(
        ids.len(),
        usize::from(!expected.is_empty()),
        "local seed {seed}: compaction output count (expected series: {})",
        expected.len()
    );
    for id in &ids {
        let v = go_verify_block(&out.join(id.to_string()));
        assert!(
            v.issues.is_empty(),
            "local seed {seed}: merged block go issues: {:#?}",
            v.issues
        );
        assert!(
            v.health_err.is_empty(),
            "local seed {seed}: merged block go health: {}",
            v.health_err
        );
    }
    assert_same(
        &format!("local seed {seed} merged ({encoding:?}) (go read)"),
        &expected,
        &go_dump(&out),
    );

    // split into shards
    let shards = 1 + rng.below(4) as u64;
    let out = tmp.path().join("split");
    std::fs::create_dir_all(out.join("wal")).unwrap();
    let ids = compactor
        .compact_with_splitting(&out, &dirs, &[], shards)
        .await
        .unwrap_or_else(|e| panic!("local seed {seed}: split: {e}"));
    assert_eq!(
        ids.len(),
        shards as usize,
        "local seed {seed}: one output slot per shard"
    );
    let mut union = Truth::new();
    for (idx, id) in ids.iter().enumerate() {
        if *id == Ulid::nil() {
            continue;
        }
        counters.shard_outputs += 1;
        let bdir = out.join(id.to_string());
        let v = go_verify_block(&bdir);
        assert!(
            v.issues.is_empty(),
            "local seed {seed}: shard {idx} go issues: {:#?}",
            v.issues
        );
        assert!(
            v.health_err.is_empty(),
            "local seed {seed}: shard {idx} go health: {}",
            v.health_err
        );
        let snap = tmp.path().join(format!("shard-{idx}"));
        snapshot_blocks(&out, "", &BTreeSet::new(), &snap);
        copy_dir(&bdir, &snap.join(id.to_string()));
        let dump = go_dump(&snap);
        let keys: Vec<&SKey> = dump.keys().collect();
        for (k, sh) in keys.iter().zip(stable_shards(&keys, shards)) {
            assert_eq!(
                sh,
                idx as u64,
                "local seed {seed}: series {} landed in shard {idx} but go StableHash says {sh}",
                skey_str(k)
            );
        }
        for (k, samples) in dump {
            assert!(
                union.insert(k.clone(), samples).is_none(),
                "local seed {seed}: series {} present in two shards",
                skey_str(&k)
            );
        }
    }
    assert_same(
        &format!("local seed {seed} split into {shards} shards (union, go read)"),
        &expected,
        &union,
    );
    counters.scenarios += 1;
}

#[test]
fn w5_fuzz_local_compaction_tombstones_overlap_and_split_vs_go() {
    raise_nofile_limit();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut counters = LocalCounters {
        scenarios: 0,
        blocks: 0,
        shard_outputs: 0,
    };
    let first: u64 = std::env::var("W5_FUZZ_FIRST_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    for seed in first..first + scenario_count(40) as u64 {
        rt.block_on(run_local_scenario(seed, &mut counters));
    }
    eprintln!(
        "w5 local compaction fuzz: {} scenarios, {} blocks (most with tombstones), {} shard outputs verified by go",
        counters.scenarios, counters.blocks, counters.shard_outputs
    );
}

// ---------------------------------------------------------------------------------------------
// Store-gateway: 1 MiB chunk-batch framing and per-query limits vs Go
// ---------------------------------------------------------------------------------------------

fn big_series(n: usize, rng: &mut Rng) -> Vec<SeriesDef> {
    (0..n)
        .map(|i| {
            let id = i as u64 + 1;
            SeriesDef {
                id,
                labels: sorted_labels(vec![
                    ("__name__".into(), "big_metric".into()),
                    ("i".into(), format!("{i:05}")),
                    (
                        "pod".into(),
                        format!("pod-{:016x}-{:016x}", rng.next_u64(), rng.next_u64()),
                    ),
                ]),
                kind: Kind::Float,
                interval: 120_000,
                offset: 0,
                hp: gen_hparams(rng, false),
            }
        })
        .collect()
}

#[test]
fn w5_fuzz_store_gateway_chunk_batch_framing_and_limits_vs_go() {
    raise_nofile_limit();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    let mut rng = Rng::new(0xB16);
    let n = 3600usize;
    let tp = TenantPlan {
        id: "tenant-big".into(),
        series: big_series(n, &mut rng),
        phases: vec![],
        shards: 0,
        groups: 0,
    };
    let tmp = tempfile::tempdir().unwrap();
    let root_dir = tmp.path().join("bucket");
    std::fs::create_dir_all(&root_dir).unwrap();
    let root = BucketClient::new_filesystem(&root_dir).unwrap();
    let user_bucket = root.for_user(&tp.id);
    let all: Vec<usize> = (0..n).collect();
    let mut truth = Truth::new();
    let stage = tmp.path().join("stage");
    std::fs::create_dir_all(&stage).unwrap();
    rt.block_on(async {
        // two overlapping replicas: every series ends up with two chunks (different ranges of samples)
        for (keep, salt) in [(1000u64, 1u64), (900, 2)] {
            let spec = plain_block(T0, T0 + H2, all.clone(), keep, salt);
            upload_spec_block(7, &tp, &spec, &user_bucket, &stage, &mut truth)
                .await
                .expect("upload");
        }
        let (idx, partials) =
            mimir_storage::tsdb_blocks::bucketindex::Updater::new(&user_bucket, "", 1, 1)
                .update_index(None)
                .await
                .unwrap();
        assert!(partials.is_empty());
        mimir_storage::tsdb_blocks::bucketindex::write_index(&user_bucket, "", &idx)
            .await
            .unwrap();
    });

    let make_stores: Arc<
        dyn Fn(Option<mimir_config::LimitsConfig>, &str) -> Arc<BucketStores> + Send + Sync,
    > = {
        let root = root.clone();
        let base = tmp.path().to_path_buf();
        Arc::new(move |limits, name| {
            let mut stores = BucketStores::new(root.clone())
                .try_with_bucket_store_config(mimir_config::BucketStoreConfig::default())
                .unwrap()
                .with_sync_dir(base.join(name).to_string_lossy().into_owned());
            if let Some(l) = limits {
                stores = stores.with_limits(Arc::new(mimir_config::Overrides::new(l)));
            }
            let stores = Arc::new(stores);
            stores.initial_sync().unwrap();
            stores
        })
    };

    let stores = {
        let make_stores = make_stores.clone();
        rt.block_on(async {
            tokio::task::spawn_blocking(move || make_stores(None, "sg-big"))
                .await
                .unwrap()
        })
    };
    let ms = vec![qm(0, "__name__", "big_metric")];
    let (full, total_chunks) = {
        let stores = stores.clone();
        let ms = ms.clone();
        rt.block_on(async {
            tokio::task::spawn_blocking(move || {
                let r = assemble_series(
                    stores
                        .series(
                            "tenant-big",
                            &series_request(i64::MIN, i64::MAX, &ms, false, 1_000_000),
                        )
                        .unwrap(),
                    false,
                );
                let chunks: usize = r.series.iter().map(|(_, c)| c.len()).sum();
                (r, chunks)
            })
            .await
            .unwrap()
        })
    };
    assert_eq!(full.series.len(), n);
    assert!(
        total_chunks >= 2 * n - n / 2,
        "replica blocks must contribute separate chunks ({total_chunks})"
    );

    // 1 MiB batching: a batch is flushed as soon as it grows past 1 MiB, never before.
    let mib = 1024 * 1024;
    assert!(
        full.chunk_batches.len() > 1,
        "{} bytes of chunks must be split into several batches",
        full.chunk_batches.iter().map(|b| b.0).sum::<usize>()
    );
    for (i, (total, but_last, entries)) in full.chunk_batches.iter().enumerate() {
        assert!(
            *but_last <= mib,
            "batch {i}: {entries} entries, {but_last} bytes before the last entry exceeds 1 MiB"
        );
        if i + 1 < full.chunk_batches.len() {
            assert!(
                *total > mib,
                "batch {i} was flushed at {total} bytes, below the 1 MiB target"
            );
        }
    }
    assert_eq!(full.chunk_batches.iter().map(|b| b.2).sum::<usize>(), n);

    // The full response equals Go's TSDB read of the same blocks.
    let snap = tmp.path().join("snap-big");
    snapshot_blocks(
        &root_dir,
        "tenant-big",
        &tenant_block_ids(&root_dir, "tenant-big"),
        &snap,
    );
    assert_same(
        "big tenant full read vs go",
        &go_dump(&snap),
        &sg_to_truth(&full, i64::MIN, i64::MAX),
    );

    // Per-query limits: Reserve fails exactly when the running total exceeds the limit.
    let ms2 = ms.clone();
    let try_limits = move |series_limit: usize, chunks_limit: usize, name: &str| {
        let l = mimir_config::LimitsConfig {
            max_fetched_series_per_query: series_limit as i64,
            max_fetched_chunks_per_query: chunks_limit as i64,
            ..Default::default()
        };
        let stores = make_stores(Some(l), name);
        stores.series(
            "tenant-big",
            &series_request(i64::MIN, i64::MAX, &ms2, false, 500),
        )
    };
    let r = rt.block_on(async {
        tokio::task::spawn_blocking(move || {
            let ok = try_limits(n, total_chunks, "sg-lim-ok");
            let series_over = try_limits(n - 1, 0, "sg-lim-series");
            let chunks_over = try_limits(0, total_chunks - 1, "sg-lim-chunks");
            (
                ok.map(|r| r.len()),
                series_over.map(|r| r.len()),
                chunks_over.map(|r| r.len()),
            )
        })
        .await
        .unwrap()
    });
    assert!(
        r.0.is_ok(),
        "limits equal to the usage must pass: {:?}",
        r.0
    );
    let e = r.1.expect_err("series limit n-1 must fail");
    assert!(
        e.contains(&format!(
            "the query exceeded the maximum number of series (limit: {} series)",
            n - 1
        )),
        "{e}"
    );
    let e = r.2.expect_err("chunks limit total-1 must fail");
    assert!(
        e.contains(&format!(
            "the query exceeded the maximum number of chunks (limit: {} chunks)",
            total_chunks - 1
        )),
        "{e}"
    );
    eprintln!(
        "w5 store-gateway framing/limits: {n} series, {total_chunks} chunks, {} batches",
        full.chunk_batches.len()
    );
}

// ---------------------------------------------------------------------------------------------
// Unhealthy blocks: the compactor must classify them exactly like Go (BucketCompactor.Compact)
// ---------------------------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BadKind {
    Issue347,
    CompleteOutside,
    PartialOutside,
}

async fn run_unhealthy_scenario(seed: u64, kind: BadKind, blocks_checked: &mut usize) {
    let mut rng = Rng::new(mix(0xBAD, seed, kind as u64));
    let nseries = 8 + rng.below(8);
    let series = gen_series(&mut rng, nseries, false, false, false);
    let tp = TenantPlan {
        id: "tenant-a".into(),
        series,
        phases: vec![],
        shards: 4,
        groups: 8,
    };
    let plan = Plan {
        tenants: vec![tp.clone()],
    };
    let tmp = tempfile::tempdir().unwrap();
    let h = Harness::new(tmp.path(), &plan);
    let user_bucket = h.compactor.user_bucket(&tp.id);
    let stage = h.work.join("stage");
    std::fs::create_dir_all(&stage).unwrap();
    let mut truth = Truth::new();
    let all: Vec<usize> = (0..tp.series.len()).collect();
    for i in 0..4 {
        let spec = plain_block(
            T0 + i * M30,
            T0 + (i + 1) * M30,
            all.clone(),
            1000,
            seed + i as u64,
        );
        upload_spec_block(seed, &tp, &spec, &user_bucket, &stage, &mut truth)
            .await
            .expect("healthy block");
    }

    // The bad block lives alone in its own 6h window.
    let bad_mint = T0 + 2 * H6;
    let bad_maxt = bad_mint + M30;
    let spec = plain_block(bad_mint, bad_maxt, all.clone(), 1000, 4242);
    let data = block_samples(seed, &tp, &spec);
    let mut series_in: Vec<CompactionSeries> = Vec::new();
    for (si, samples) in &data {
        let decoded: Vec<DecodedSample> = samples
            .iter()
            .map(|(t, v)| DecodedSample {
                st: 0,
                t: *t,
                value: v.clone(),
            })
            .collect();
        series_in.push(CompactionSeries {
            labels: Labels::from_pairs(
                tp.series[*si]
                    .labels
                    .iter()
                    .map(|(n, v)| (n.as_str(), v.as_str())),
            ),
            chunks: encode_samples_into_chunks(&decoded, 120).unwrap(),
            tombstones: Vec::new(),
        });
    }
    let special_labels = [("__name__", "issue347"), ("job", "x")];
    let write_maxt = if kind == BadKind::Issue347 {
        let decoded: Vec<DecodedSample> = [bad_maxt, bad_maxt + 30_000]
            .iter()
            .map(|t| DecodedSample {
                st: 0,
                t: *t,
                value: SampleValue::Float(*t as f64),
            })
            .collect();
        series_in.push(CompactionSeries {
            labels: Labels::from_pairs(special_labels),
            chunks: encode_samples_into_chunks(&decoded, 120).unwrap(),
            tombstones: Vec::new(),
        });
        bad_maxt + 60_000
    } else {
        bad_maxt
    };
    let meta = write_block_from_series(
        &stage,
        bad_mint,
        write_maxt,
        series_in,
        TsdbCompaction {
            level: 1,
            ..Default::default()
        },
        false,
        0,
    )
    .unwrap()
    .unwrap();
    let bad_id = meta.ulid;
    let bdir = stage.join(bad_id.to_string());
    let mut shipped = ShipperBlockMeta::read_from_dir(&bdir).unwrap();
    shipped.compaction.sources = vec![bad_id];
    shipped.thanos.source = SourceType::Receive;
    match kind {
        BadKind::Issue347 => shipped.max_time = bad_maxt,
        BadKind::CompleteOutside => {
            shipped.min_time += 3 * H6;
            shipped.max_time += 3 * H6;
        }
        BadKind::PartialOutside => shipped.max_time = bad_mint + M30 / 2,
    }
    mimir_storage::shipper::upload_block(&user_bucket, &bdir, Some(shipped))
        .await
        .unwrap();
    add_to_truth(&mut truth, &tp, &data);
    let mut expected = truth.clone();

    // Go must classify the block the way the test intends.
    let dl = tmp.path().join("bad-block");
    std::fs::create_dir_all(&dl).unwrap();
    copy_dir(
        &h.root_dir.join(&tp.id).join(bad_id.to_string()),
        &dl.join(bad_id.to_string()),
    );
    let v = go_verify_block_raw(&dl.join(bad_id.to_string()));
    match kind {
        BadKind::Issue347 => assert!(
            !v.issue347_err.is_empty() && v.critical_err.is_empty(),
            "{kind:?}: go classification {v:?}"
        ),
        _ => assert!(
            !v.critical_err.is_empty(),
            "{kind:?}: go classification {v:?}"
        ),
    }

    h.compactor
        .compact_user(&tp.id)
        .await
        .unwrap_or_else(|e| panic!("seed {seed} {kind:?}: go handles this block without failing the compaction run, got: {e}"));
    h.cleaner(Duration::from_secs(12 * 3600))
        .run_cleanup()
        .await
        .unwrap();
    check_bucket_index(&h, &tp.id, &format!("seed {seed} {kind:?}")).await;
    let st = tenant_state(&h, &tp.id);
    match kind {
        BadKind::Issue347 => {
            assert!(
                st.marked.contains(&bad_id),
                "seed {seed}: the broken block must be marked for deletion after its repair"
            );
            let live_repair = st.live.iter().any(|id| id != &bad_id);
            assert!(live_repair);
        }
        _ => {
            assert!(
                st.live.contains(&bad_id) && st.no_compact.contains(&bad_id),
                "seed {seed} {kind:?}: unhealthy block must stay and be marked no-compact"
            );
            let mark: serde_json::Value = serde_json::from_slice(
                &std::fs::read(
                    h.root_dir
                        .join(&tp.id)
                        .join(bad_id.to_string())
                        .join("no-compact-mark.json"),
                )
                .unwrap(),
            )
            .unwrap();
            assert_eq!(
                mark["reason"], "critical",
                "seed {seed} {kind:?}: no-compact reason"
            );
        }
    }
    h.cleaner(Duration::ZERO).run_cleanup().await.unwrap();
    check_bucket_index(&h, &tp.id, &format!("seed {seed} {kind:?} purged")).await;
    let st = tenant_state(&h, &tp.id);
    let snap = h.work.join("snap-final");
    snapshot_blocks(&h.root_dir, &tp.id, &st.live, &snap);
    expected.retain(|k, _| !k.iter().any(|(n, v)| n == "__name__" && v == "issue347"));
    let dump = go_dump(&snap);
    assert_same(
        &format!("seed {seed} {kind:?} final live blocks"),
        &expected,
        &dump,
    );
    for id in &st.live {
        if kind != BadKind::Issue347 && *id == bad_id {
            continue;
        }
        let v = go_verify_block(&h.root_dir.join(&tp.id).join(id.to_string()));
        assert!(
            v.issues.is_empty() && v.health_err.is_empty(),
            "seed {seed} {kind:?}: live block {id}: {:?} {}",
            v.issues,
            v.health_err
        );
        *blocks_checked += 1;
    }
}

#[test]
fn w5_fuzz_compactor_unhealthy_blocks_classified_like_go() {
    raise_nofile_limit();
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let mut checked = 0;
    let mut runs = 0;
    let first: u64 = std::env::var("W5_FUZZ_FIRST_SEED")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    for seed in first..first + scenario_count(4) as u64 {
        for kind in [
            BadKind::Issue347,
            BadKind::CompleteOutside,
            BadKind::PartialOutside,
        ] {
            rt.block_on(run_unhealthy_scenario(seed, kind, &mut checked));
            runs += 1;
        }
    }
    eprintln!("w5 unhealthy-block fuzz: {runs} scenarios, {checked} blocks verified by go");
}
