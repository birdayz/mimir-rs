//! Randomized Go-vs-Rust conformance of label matchers.
//!
//! - `regex_matchers_agree_with_go` evaluates generated regexes with Go `labels.NewMatcher` and
//!   with the `LabelMatcher` the query path uses. Go's matcher contradicts the standard library
//!   `regexp` for some case-insensitive patterns (`(?i)s.*` does not match `"\u{17f}a"`, because
//!   grafana/regexp compares the prefix by byte length). There Rust may agree with either; such
//!   answers are counted in the output.
//! - `unicode_classes_agree_with_go` checks every `\p{..}` class at every boundary of every class.
//! - `random_queries_agree_with_go_ingester` sends the same generated requests to a Go and a Rust
//!   ingester process holding the same series in compacted blocks and in the head, over every read
//!   RPC that takes matchers, and compares the complete responses. Where Go's matcher contradicts
//!   `regexp`, Rust may answer like a Go ingester that matches with `regexp`; also counted.
//!
//! `MATCHER_FUZZ_SEED`, `MATCHER_FUZZ_PATTERNS` and `MATCHER_FUZZ_QUERIES` scale a run up.

#![allow(clippy::result_large_err)]

use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
use bytes::Bytes;
use mimir_common::block_on_for_tests;
use mimir_conformance::oracle::invoke_oracle;
use mimir_conformance::twin::{free_tcp_ports, start_mimir, wait_ready, Impl};
use mimir_proto::ingesterpb::ingester_client::IngesterClient;
use mimir_proto::{cortexpb, ingesterpb};
use mimir_tsdb::chunkenc::{EncodedChunk, Encoding};
use mimir_tsdb::compact::{decode_chunk_samples, SampleValue};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use serde::{Deserialize, Serialize};
use tokio_stream::StreamExt;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;

const TENANT: &str = "matcher-fuzz";

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1)
    }

    fn below(&mut self, n: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        ((self.0 >> 11) % n as u64) as usize
    }

    fn chance(&mut self, percent: usize) -> bool {
        self.below(100) < percent
    }

    fn pick<'a>(&mut self, xs: &[&'a str]) -> &'a str {
        xs[self.below(xs.len())]
    }
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

/// Literals the generated values and patterns share, so that patterns match often enough.
const ATOMS: &[&str] = &[
    "a",
    "b",
    "ab",
    "B",
    "A",
    "k",
    "K",
    "\u{212a}",
    "s",
    "\u{17f}",
    "\u{e9}",
    "\u{c9}",
    "\u{3c3}",
    "\u{3c2}",
    "-",
    "1",
    "42",
    "a.b",
    "\u{1f680}",
];

fn regex_escape(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        if r"\.+*?()|[]{}^$".contains(c) {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

fn gen_pattern(rng: &mut Rng, depth: usize) -> String {
    let mut out = String::new();
    for _ in 0..1 + rng.below(4) {
        let item = match rng.below(if depth == 0 { 8 } else { 11 }) {
            0..=2 => regex_escape(rng.pick(ATOMS)),
            3..=5 => rng.pick(&[".*", ".+", ".?", ".", ".*", ".+"]).to_string(),
            6 => rng
                .pick(&[
                    "[ab]",
                    "[^a]",
                    "[a-k]",
                    "[[:upper:]]",
                    r"\d",
                    r"\D",
                    r"\w",
                    r"\W",
                    r"\s",
                    r"\S",
                    r"\pL",
                    r"\p{Lu}",
                    r"\P{Greek}",
                    "[^\n]",
                    r"[\w-]",
                ])
                .to_string(),
            7 => rng
                .pick(&[
                    "^", "$", r"\b", r"\B", r"\A", r"\z", r"\Qa.b\E", r"\Q\E", r"\n", r"\x{e9}",
                    r"\x41", "",
                ])
                .to_string(),
            _ => {
                let open = rng.pick(&["(", "(", "(?:", "(?i:", "(?s:", "(?-s:", "(?m:", "(?P<n>"]);
                let alts: Vec<String> = (0..1 + rng.below(4))
                    .map(|_| {
                        if rng.chance(10) {
                            String::new()
                        } else {
                            gen_pattern(rng, depth - 1)
                        }
                    })
                    .collect();
                format!("{open}{})", alts.join("|"))
            }
        };
        out.push_str(&item);
        if rng.chance(12) {
            out.push_str(rng.pick(&[
                "*", "+", "?", "{0}", "{1}", "{2}", "{1,2}", "{2,}", "+?", "*?", "{",
            ]));
        }
    }
    out
}

fn gen_regex(rng: &mut Rng) -> String {
    let flags = rng.pick(&["", "", "", "", "(?i)", "(?i)", "(?-s)", "(?m)"]);
    let body = match rng.below(10) {
        // Long alternations switch to map- and prefix-based matching at 16 values.
        0 => {
            let suffix = rng.pick(&["", "", ".*", ".+"]);
            (0..14 + rng.below(8))
                .map(|_| {
                    let v = [rng.pick(ATOMS), rng.pick(ATOMS), rng.pick(ATOMS)].concat();
                    format!("{}{suffix}", regex_escape(&v))
                })
                .collect::<Vec<_>>()
                .join("|")
        }
        1 | 2 => (0..1 + rng.below(4))
            .map(|_| gen_pattern(rng, 1))
            .collect::<Vec<_>>()
            .join("|"),
        _ => gen_pattern(rng, 2),
    };
    format!("{flags}{body}")
}

/// Patterns as found in dashboards and alerts, and ones that exercise parser corner cases.
const CORPUS: &[&str] = &[
    ".*",
    ".+",
    "",
    "|",
    "^$",
    "foo|",
    "|foo",
    "5..",
    "[45]..",
    "4..|5..",
    "2..|3..|404",
    ".*error.*",
    "(?i).*error.*",
    ".*(error|fail|panic).*",
    "(?i)(prod|staging)-.+",
    "prod-(eu|us)-(west|east)-[0-9]+",
    "api-gateway-.*",
    "pod-[a-z0-9]{8,10}-[a-z0-9]{5}",
    "^kube-.*$",
    "kube-(proxy|dns|system).*",
    r"10\.0\.\d+\.\d+:9090",
    "node_(cpu|memory)_.+_total",
    "[^/]+",
    "/api/v1/(query|query_range)(/.*)?",
    "(GET|POST|PUT)",
    "!~",
    "a.b.c",
    r"a\.b\.c",
    "foo.*bar.*baz",
    ".*foo.*|.*bar.*",
    "(.*foo.*|.*bar.*)",
    ".*-.*-.*",
    "(?:a|b|c|d|e)x",
    "foo-(a|b)|bar-(c|d)",
    "(?i:foo)bar",
    "foo(?i:bar)",
    "(?i)foo.*|bar.*",
    "(?s).*\n.*",
    "(?-s).+",
    "(?m)^a$",
    "(a|b|)c",
    "(a+)+",
    "(a*)*b",
    "(?:(?:a{1,3}){1,3}){1,3}",
    "a{1000}",
    "a{1001}",
    "((a{100}){10}){2}",
    "x{2}{3}",
    "a**",
    "a++",
    "a??",
    "(?U)a+",
    "(?U)a+?",
    "(?P<a>x)",
    "(?<a>x)",
    "(?P<a>x)(?P<a>y)",
    "(?=a)",
    r"\1",
    r"\pN+",
    r"\p{^L}",
    r"\PL",
    r"\p{Foo}",
    r"\C",
    r"\x{10FFFF}",
    r"\x{110000}",
    r"\x4",
    r"\077",
    r"\8",
    r"\Qa.b\E+",
    r"\Qab",
    r"a\E",
    "[a-]",
    "[]a]",
    "[^]a]",
    "[a-b-c]",
    "[[:alpha:]_]",
    "[[:foo:]]",
    "[z-a]",
    r"[\d-z]",
    r"[\Qa\E]",
    "[a&&b]",
    "[a--b]",
    "[a~~b]",
    "[[a]b]",
    "[#]",
    "a #b",
    "(?x)a b",
    "(?u)a",
    "(?i-i)a",
    "(?i)[^k]",
    "(?i)[k-s]+",
    r"(?i)\w",
    r"(?i)\W",
    r"\b",
    r"a\bb",
    r"\ba.*",
    "a$b",
    "a^b",
    "$^",
    r"\z",
    r"\Z",
    r"a\z|b",
    "{",
    "a{",
    "a{,2}",
    "a{2,1}",
    "a{ 1}",
    "}",
    "]",
    ")",
    "(",
    "(?i)stra\u{df}e.*",
    "\u{fb01}.*",
    "(?i)\u{130}.*",
    "(?i)\u{1c5}",
];

/// Fragments inserted by [`mutate_pattern`].
const TOKENS: &[&str] = &[
    "*",
    "+",
    "?",
    "|",
    "(",
    ")",
    "(?:",
    "(?i:",
    "(?i)",
    "(?-s)",
    "(?U)",
    "[",
    "]",
    "[^",
    "^",
    "$",
    ".",
    ".*",
    ".+",
    r"\",
    r"\Q",
    r"\E",
    r"\Q\E",
    r"\b",
    r"\B",
    r"\A",
    r"\z",
    r"\d",
    r"\W",
    r"\pL",
    "{",
    "}",
    "{2}",
    "{0,1}",
    "{3,}",
    "-",
    "&&",
    "--",
    "~~",
    "[:alpha:]",
    "\n",
    " ",
    "#",
    "\u{212a}",
    "\u{17f}",
    "\u{3c2}",
    "\u{e9}",
    "\u{301}",
    "a",
    "k",
    "S",
];

/// A corpus pattern or two after up to four random edits, often syntactically invalid.
fn mutate_pattern(rng: &mut Rng) -> String {
    let mut p: Vec<char> = rng.pick(CORPUS).chars().collect();
    if rng.chance(30) {
        let at = rng.below(p.len() + 1);
        let other = if rng.chance(50) {
            rng.pick(CORPUS).to_string()
        } else {
            gen_pattern(rng, 1)
        };
        p.splice(at..at, other.chars());
    }
    for _ in 0..rng.below(5) {
        let at = rng.below(p.len() + 1);
        let end = (at + rng.below(4)).min(p.len());
        match rng.below(4) {
            0 => drop(p.drain(at..end)),
            1 => {
                let copy = p[at..end].to_vec();
                p.splice(at..at, copy);
            }
            _ => drop(p.splice(at..at, rng.pick(TOKENS).chars())),
        }
    }
    p.into_iter().collect()
}

#[derive(Serialize)]
struct RegexFuzzRequest<'a> {
    seed: u64,
    samples: usize,
    inputs: &'a [String],
    patterns: &'a [String],
}

#[derive(Deserialize)]
struct RegexFuzzCase {
    error: String,
    matches: String,
    std_matches: String,
    /// Strings Go derived from the pattern, most of which match it.
    samples: Vec<String>,
    sample_matches: String,
    std_sample_matches: String,
    set_matches: Vec<String>,
    prefix: String,
    optimized: bool,
}

#[derive(Deserialize)]
struct RegexFuzzResponse {
    cases: Vec<RegexFuzzCase>,
}

/// Whether `pattern` contains a `\x{D800}`..`\x{DFFF}` escape. No label value contains a surrogate, but
/// where Go turns one into a string it becomes U+FFFD, and only its fast paths do that: Go matches
/// `a\x{DFFF}.*` against `"a\u{fffd}"`, but not `(?i)a\x{DFFF}.*`.
fn has_surrogate(pattern: &str) -> bool {
    pattern.split(r"\x{").skip(1).any(|rest| {
        rest.split_once('}')
            .and_then(|(hex, _)| u32::from_str_radix(hex, 16).ok())
            .is_some_and(|r| (0xD800..=0xDFFF).contains(&r))
    })
}

#[test]
fn regex_matchers_agree_with_go() {
    let seed = env_u64("MATCHER_FUZZ_SEED", 1);
    let total = env_u64("MATCHER_FUZZ_PATTERNS", 40_000) as usize;
    let mut rng = Rng::new(seed);
    let mut bad = Vec::new();
    let mut bad_count = 0usize;
    let (mut valid, mut comparisons, mut positive) = (0usize, 0usize, 0usize);
    let (mut go_bugs, mut surrogates) = (0usize, 0usize);
    let (mut set_diff, mut prefix_diff, mut optimized_diff) = (0usize, 0usize, 0usize);
    let mut done = 0;
    while done < total {
        let inputs: Vec<String> = (0..256)
            .map(|_| {
                let mut s: String = (0..rng.below(6)).map(|_| rng.pick(ATOMS)).collect();
                if rng.chance(8) {
                    s.push('\n');
                    s.push_str(rng.pick(ATOMS));
                }
                s
            })
            .collect();
        let patterns: Vec<String> = (0..2_000.min(total - done))
            .map(|_| {
                if rng.chance(35) {
                    mutate_pattern(&mut rng)
                } else {
                    gen_regex(&mut rng)
                }
            })
            .collect();
        done += patterns.len();
        let go: RegexFuzzResponse = invoke_oracle(
            "regex-fuzz-check",
            &RegexFuzzRequest {
                seed: seed.wrapping_add(done as u64),
                samples: 24,
                inputs: &inputs,
                patterns: &patterns,
            },
        )
        .unwrap();
        assert_eq!(go.cases.len(), patterns.len());
        for (p, go) in patterns.iter().zip(&go.cases) {
            let mut report = |what: String| {
                bad_count += 1;
                if bad.len() < 40 {
                    bad.push(what);
                }
            };
            let built = catch_unwind(|| LabelMatcher::new(MatchType::RegexMatch, "x", p.as_str()));
            let Ok(built) = built else {
                report(format!("{p:?}: rust panics while compiling it"));
                continue;
            };
            let m = match built {
                Ok(m) if go.error.is_empty() => m,
                Ok(_) => {
                    report(format!(
                        "{p:?}: go rejects it ({}), rust accepts it",
                        go.error
                    ));
                    continue;
                }
                Err(e) if go.error.is_empty() => {
                    report(format!("{p:?}: go accepts it, rust rejects it ({e})"));
                    continue;
                }
                Err(_) => continue,
            };
            valid += 1;
            let mut check = |inputs: &[String], bits: &str, std_bits: &str| {
                let (bits, std_bits) = (B64.decode(bits).unwrap(), B64.decode(std_bits).unwrap());
                for (i, s) in inputs.iter().enumerate() {
                    let want = bits[i / 8] >> (i % 8) & 1 == 1;
                    let std_want = std_bits[i / 8] >> (i % 8) & 1 == 1;
                    comparisons += 1;
                    positive += usize::from(want);
                    match catch_unwind(AssertUnwindSafe(|| m.matches(s))) {
                        Ok(got) if got == want => {}
                        Ok(got) if got == std_want => go_bugs += 1,
                        Ok(false) if has_surrogate(p) && s.contains('\u{fffd}') => surrogates += 1,
                        got => {
                            report(format!(
                                "{} on {}: go={want} rust={got:?}",
                                p.escape_debug(),
                                s.escape_unicode()
                            ));
                            break;
                        }
                    }
                }
            };
            check(&inputs, &go.matches, &go.std_matches);
            check(&go.samples, &go.sample_matches, &go.std_sample_matches);
            let mut rust_set = m.set_matches().unwrap_or_default().to_vec();
            let mut go_set = go.set_matches.clone();
            rust_set.sort();
            go_set.sort();
            set_diff += usize::from(rust_set != go_set);
            prefix_diff += usize::from(m.prefix() != go.prefix);
            optimized_diff += usize::from(m.is_regex_optimized() != go.optimized);
        }
    }
    println!(
        "seed={seed} patterns={done} valid={valid} comparisons={comparisons} positive={positive} \
         mismatches={bad_count} agrees_with_std_not_go={go_bugs} surrogates={surrogates}; optimizer differences: set_matches={set_diff} \
         prefix={prefix_diff} optimized={optimized_diff}"
    );
    assert!(
        bad.is_empty(),
        "{bad_count} patterns disagree with Go (seed {seed}):\n{}",
        bad.join("\n")
    );
    assert!(
        valid * 5 > done * 2,
        "too few valid patterns: {valid} of {done}"
    );
    assert!(positive * 50 > comparisons, "patterns hardly ever match");
}

#[derive(Deserialize)]
struct UnicodeClasses {
    names: Vec<String>,
    boundaries: Vec<String>,
}

#[test]
fn unicode_classes_agree_with_go() {
    let classes: UnicodeClasses = invoke_oracle("unicode-classes", &()).unwrap();
    let inputs = &classes.boundaries;
    let mut patterns: Vec<String> = Vec::new();
    for n in &classes.names {
        for p in [
            format!(r"\p{{{n}}}"),
            format!(r"\P{{{n}}}"),
            format!(r"[\p{{{n}}}_]"),
            format!(r"[^\P{{{n}}}a]"),
        ] {
            patterns.push(format!("(?i){p}"));
            patterns.push(p);
        }
    }
    let mut bad = Vec::new();
    let (mut comparisons, mut go_bugs) = (0usize, 0usize);
    for chunk in patterns.chunks(200) {
        let go: RegexFuzzResponse = invoke_oracle(
            "regex-fuzz-check",
            &RegexFuzzRequest {
                seed: 0,
                samples: 0,
                inputs,
                patterns: chunk,
            },
        )
        .unwrap();
        for (p, go) in chunk.iter().zip(&go.cases) {
            assert_eq!(go.error, "", "{p}");
            let m = LabelMatcher::new(MatchType::RegexMatch, "x", p.as_str()).unwrap();
            let bits = B64.decode(&go.matches).unwrap();
            let std_bits = B64.decode(&go.std_matches).unwrap();
            let bit = |bits: &[u8], i: usize| bits[i / 8] >> (i % 8) & 1 == 1;
            let wrong: Vec<String> = inputs
                .iter()
                .enumerate()
                .filter(|(i, s)| {
                    let got = m.matches(s);
                    let differs = got != bit(&bits, *i);
                    let go_bug = differs && got == bit(&std_bits, *i);
                    go_bugs += usize::from(go_bug);
                    // Go has no folding table for LC, so only there it leaves out this mark, which
                    // folds to a letter. `regex` cannot express that inside a class.
                    let known = p.starts_with("(?i)") && p.contains("{LC}") && *s == "\u{345}";
                    differs && !go_bug && !known
                })
                .map(|(_, s)| s.escape_unicode().to_string())
                .collect();
            comparisons += inputs.len();
            if !wrong.is_empty() {
                let first: String = wrong.iter().take(8).cloned().collect();
                bad.push(format!("{p}: {} runes differ, e.g. {first}", wrong.len()));
            }
        }
    }
    println!(
        "classes={} patterns={} comparisons={comparisons} mismatches={} \
         agrees_with_std_not_go={go_bugs}",
        classes.names.len(),
        patterns.len(),
        bad.len()
    );
    assert!(
        bad.is_empty(),
        "{} of {} class patterns disagree with Go:\n{}",
        bad.len(),
        patterns.len(),
        bad[..bad.len().min(60)].join("\n")
    );
}

fn with_org<T>(msg: T) -> tonic::Request<T> {
    let mut r = tonic::Request::new(msg);
    r.metadata_mut()
        .insert("x-scope-orgid", MetadataValue::from_static(TENANT));
    r
}

fn yaml(http_port: u16, grpc_port: u16, dir: &Path) -> String {
    format!(
        r#"target: ingester
multitenancy_enabled: true
server:
  http_listen_address: 127.0.0.1
  http_listen_port: {http_port}
  grpc_listen_address: 127.0.0.1
  grpc_listen_port: {grpc_port}
  log_level: warn
ingester:
  ring:
    instance_id: matcher-fuzz-0
    instance_addr: 127.0.0.1
    instance_port: {grpc_port}
    kvstore:
      store: inmemory
    replication_factor: 1
    min_ready_duration: 0s
    final_sleep: 0s
  partition_ring:
    kvstore:
      store: inmemory
    min_partition_owners_count: 1
    min_partition_owners_duration: 0s
  active_series_metrics_enabled: true
blocks_storage:
  backend: filesystem
  filesystem:
    dir: {bucket}
  tsdb:
    dir: {tsdb}
    ship_interval: 1h
    block_ranges_period: [20m]
    head_compaction_interval: 1s
limits:
  out_of_order_time_window: 30m
  max_global_series_per_user: 0
  ingestion_rate: 1000000
  ingestion_burst_size: 2000000
  cardinality_analysis_enabled: true
  past_grace_period: 3h
"#,
        bucket = dir.join("bucket").display(),
        tsdb = dir.join("tsdb").display(),
    )
}

const LABEL_NAMES: &[&str] = &["__name__", "pod", "ns", "env", "uid", "mix", "absent"];
const ENVS: &[&str] = &[
    "prod", "Prod", "PROD", "dev", "st\u{e9}", "ST\u{c9}", "a\nb",
];

fn series_labels(i: usize) -> Vec<(&'static str, String)> {
    let mut rng = Rng::new(i as u64 + 7);
    let mut l = vec![
        ("__name__", format!("metric_{}", i % 5)),
        (
            "uid",
            format!("u{:x}", (i as u64).wrapping_mul(0x9E37_79B9) & 0xff_ffff),
        ),
    ];
    if !i.is_multiple_of(7) {
        l.push(("pod", format!("pod-{:03}", i / 5)));
    }
    if !i.is_multiple_of(3) {
        l.push(("ns", format!("ns-{}", i % 11)));
    }
    if i % 4 != 1 {
        l.push(("env", ENVS[i % ENVS.len()].to_string()));
    }
    if i.is_multiple_of(2) {
        // Without the runes on which Go contradicts itself, see the module documentation.
        let mix: String = (0..1 + rng.below(3)).map(|_| rng.pick(ATOMS)).collect();
        l.push((
            "mix",
            mix.replace(['\u{212a}', '\u{17f}', '\u{3c2}', '\u{3c3}'], "z"),
        ));
    }
    l.sort();
    l
}

const WINDOWS: usize = 4;
const SERIES: usize = 700;

/// Series `i` is absent from one window in five, so blocks and head hold different series.
fn in_window(i: usize, w: usize) -> bool {
    !(i / 3 + w).is_multiple_of(5)
}

fn push_request(w: usize, ts: i64) -> cortexpb::WriteRequest {
    let timeseries = (0..SERIES)
        .filter(|&i| in_window(i, w))
        .map(|i| cortexpb::TimeSeries {
            labels: series_labels(i)
                .into_iter()
                .map(|(n, v)| cortexpb::LabelPair {
                    name: Bytes::from_static(n.as_bytes()),
                    value: Bytes::from(v),
                })
                .collect(),
            samples: (0..3)
                .map(|k| cortexpb::Sample {
                    value: (i * 10 + w) as f64 + k as f64 / 4.0,
                    timestamp_ms: ts + k * 15_000,
                })
                .collect(),
            ..Default::default()
        })
        .collect();
    cortexpb::WriteRequest {
        timeseries,
        source: cortexpb::write_request::SourceEnum::Api as i32,
        ..Default::default()
    }
}

fn gen_value_regex(rng: &mut Rng, name: &str) -> String {
    match rng.below(12) {
        0 => ".*".into(),
        1 => ".+".into(),
        2 => String::new(),
        3 => gen_regex(rng),
        4 => format!("(?i){}", regex_escape(rng.pick(ENVS))),
        5 => format!(".*{}.*", rng.below(30)),
        6 => format!(".+{:x}.+", rng.below(256)),
        7 => format!("{}|", existing_value(rng, name)),
        8 => (0..2 + rng.below(20))
            .map(|_| regex_escape(&existing_value(rng, name)))
            .collect::<Vec<_>>()
            .join("|"),
        9 => format!(
            "{}.*",
            rng.pick(&["pod-0", "pod-", "ns-1", "metric_", "u1", "p", "(?i)PR"])
        ),
        10 => format!("[^{}].*", rng.pick(&["p", "a-m", "u", "0-9"])),
        _ => {
            let v = existing_value(rng, name);
            let cut = v
                .char_indices()
                .map(|(i, _)| i)
                .nth(rng.below(4))
                .unwrap_or(0);
            format!("{}.+", regex_escape(&v[..cut]))
        }
    }
}

fn existing_value(rng: &mut Rng, name: &str) -> String {
    let labels = series_labels(rng.below(SERIES));
    labels
        .into_iter()
        .find(|(n, _)| *n == name)
        .map_or_else(String::new, |(_, v)| v)
}

fn gen_matchers(rng: &mut Rng) -> Vec<ingesterpb::LabelMatcher> {
    let n = if rng.chance(2) { 0 } else { 1 + rng.below(4) };
    let mut out: Vec<ingesterpb::LabelMatcher> = (0..n)
        .map(|_| {
            let name = rng.pick(LABEL_NAMES);
            let t = [
                ingesterpb::MatchType::Equal,
                ingesterpb::MatchType::NotEqual,
                ingesterpb::MatchType::RegexMatch,
                ingesterpb::MatchType::RegexNoMatch,
            ][rng.below(4)];
            let regex = matches!(
                t,
                ingesterpb::MatchType::RegexMatch | ingesterpb::MatchType::RegexNoMatch
            );
            let value = if regex {
                gen_value_regex(rng, name)
            } else if rng.chance(30) {
                String::new()
            } else {
                existing_value(rng, name)
            };
            ingesterpb::LabelMatcher {
                r#type: t as i32,
                name: name.to_string(),
                value,
            }
        })
        .collect();
    if rng.chance(60) {
        out.insert(
            rng.below(out.len() + 1),
            ingesterpb::LabelMatcher {
                r#type: ingesterpb::MatchType::Equal as i32,
                name: "__name__".into(),
                value: format!("metric_{}", rng.below(5)),
            },
        );
    }
    out
}

#[derive(Clone, Debug)]
enum Query {
    Stream(ingesterpb::QueryRequest),
    LabelNames(ingesterpb::LabelNamesRequest),
    LabelValues(ingesterpb::LabelValuesRequest),
    Metrics(ingesterpb::MetricsForLabelMatchersRequest),
    NamesAndValues(ingesterpb::LabelNamesAndValuesRequest),
    Cardinality(ingesterpb::LabelValuesCardinalityRequest),
    ActiveSeries(ingesterpb::ActiveSeriesRequest),
}

const RPCS: [&str; 7] = [
    "QueryStream",
    "LabelNames",
    "LabelValues",
    "MetricsForLabelMatchers",
    "LabelNamesAndValues",
    "LabelValuesCardinality",
    "ActiveSeries",
];

fn gen_query(rng: &mut Rng, t0: i64, window_ms: i64) -> (usize, Query) {
    let mut matchers = gen_matchers(rng);
    let end_all = t0 + WINDOWS as i64 * window_ms;
    let (start, end) = match rng.below(4) {
        0 => (t0, end_all),
        1 => (end_all - window_ms, end_all),
        2 => (t0, t0 + window_ms / 2),
        _ => {
            let a = t0 + rng.below(WINDOWS * 20) as i64 * 60_000;
            (a, a + rng.below(45) as i64 * 60_000)
        }
    };
    let method = rng.below(2) as i32;
    let rpc = [0, 0, 0, 0, 1, 2, 2, 3, 4, 5, 6][rng.below(11)];
    let q = match rpc {
        0 => {
            if rng.chance(35) {
                let n = [2, 3, 16][rng.below(3)];
                matchers.push(ingesterpb::LabelMatcher {
                    r#type: ingesterpb::MatchType::Equal as i32,
                    name: "__query_shard__".into(),
                    value: format!("{}_of_{n}", 1 + rng.below(n)),
                });
            }
            Query::Stream(ingesterpb::QueryRequest {
                start_timestamp_ms: start,
                end_timestamp_ms: end,
                matchers,
                streaming_chunks_batch_size: [1, 64, 256][rng.below(3)],
            })
        }
        1 => Query::LabelNames(ingesterpb::LabelNamesRequest {
            start_timestamp_ms: start,
            end_timestamp_ms: end,
            matchers: Some(ingesterpb::LabelMatchers { matchers }),
            limit: 0,
        }),
        2 => Query::LabelValues(ingesterpb::LabelValuesRequest {
            label_name: rng.pick(LABEL_NAMES).to_string(),
            start_timestamp_ms: start,
            end_timestamp_ms: end,
            matchers: Some(ingesterpb::LabelMatchers { matchers }),
            limit: 0,
        }),
        3 => {
            let mut matchers_set = vec![ingesterpb::LabelMatchers { matchers }];
            if rng.chance(30) {
                matchers_set.push(ingesterpb::LabelMatchers {
                    matchers: gen_matchers(rng),
                });
            }
            Query::Metrics(ingesterpb::MetricsForLabelMatchersRequest {
                start_timestamp_ms: start,
                end_timestamp_ms: end,
                matchers_set,
                limit: 0,
            })
        }
        4 => Query::NamesAndValues(ingesterpb::LabelNamesAndValuesRequest {
            matchers,
            count_method: method,
        }),
        5 => Query::Cardinality(ingesterpb::LabelValuesCardinalityRequest {
            label_names: vec![
                rng.pick(LABEL_NAMES).to_string(),
                rng.pick(LABEL_NAMES).to_string(),
            ],
            matchers,
            count_method: method,
        }),
        _ => Query::ActiveSeries(ingesterpb::ActiveSeriesRequest {
            matchers,
            r#type: 0,
        }),
    };
    (rpc, q)
}

type LabelVec = Vec<(String, String)>;

/// (start, end, samples as (timestamp, value bits))
type Chunk = (i64, i64, Vec<(i64, u64)>);

/// A complete response. Chunks of a series are sorted because their order across blocks is
/// whatever order Go's merge heap yields equal series in.
#[derive(Debug, PartialEq)]
enum Answer {
    /// Series in response order.
    Series(Vec<(LabelVec, Vec<Chunk>)>),
    Strings(Vec<String>),
    Labels(Vec<LabelVec>),
    Values(BTreeMap<String, Vec<String>>),
    Counts(BTreeMap<String, BTreeMap<String, u64>>),
    Error(i32, String),
}

impl Answer {
    fn is_empty(&self) -> bool {
        match self {
            Self::Series(v) => v.is_empty(),
            Self::Strings(v) => v.is_empty(),
            Self::Labels(v) => v.is_empty(),
            Self::Values(v) => v.is_empty(),
            Self::Counts(v) => v.values().all(BTreeMap::is_empty),
            Self::Error(..) => false,
        }
    }

    /// The text around the first difference to `other`.
    fn brief(&self, other: &Self) -> String {
        let (s, o) = (format!("{self:?}"), format!("{other:?}"));
        let at = s.chars().zip(o.chars()).take_while(|(a, b)| a == b).count();
        let n = match self {
            Self::Series(v) => v.len(),
            Self::Strings(v) => v.len(),
            Self::Labels(v) => v.len(),
            Self::Values(v) => v.len(),
            Self::Counts(v) => v.len(),
            Self::Error(..) => 0,
        };
        let near: String = s.chars().skip(at.saturating_sub(250)).take(500).collect();
        format!("{n} items ..{near}")
    }
}

fn labels_of(l: Vec<cortexpb::LabelPair>) -> LabelVec {
    l.into_iter()
        .map(|p| {
            (
                String::from_utf8_lossy(&p.name).into_owned(),
                String::from_utf8_lossy(&p.value).into_owned(),
            )
        })
        .collect()
}

async fn ask(c: &mut IngesterClient<Channel>, q: &Query) -> Result<Answer, tonic::Status> {
    Ok(match q.clone() {
        Query::Stream(r) => {
            let mut stream = c.query_stream(with_org(r)).await?.into_inner();
            let mut out = Vec::new();
            while let Some(msg) = stream.next().await {
                let msg = msg?;
                for s in msg.streaming_series {
                    out.push((labels_of(s.labels), Vec::<Chunk>::new()));
                }
                for sc in msg.streaming_series_chunks {
                    let chunks = &mut out[sc.series_index as usize].1;
                    for ch in sc.chunks {
                        assert_eq!(ch.encoding, 4, "only float XOR chunks were pushed");
                        let enc =
                            EncodedChunk::from_bytes(Encoding::Xor, ch.data.to_vec()).unwrap();
                        let samples = decode_chunk_samples(&enc)
                            .unwrap()
                            .into_iter()
                            .map(|s| match s.value {
                                SampleValue::Float(v) => (s.t, v.to_bits()),
                                _ => panic!("only floats were pushed"),
                            })
                            .collect();
                        chunks.push((ch.start_timestamp_ms, ch.end_timestamp_ms, samples));
                    }
                }
            }
            for (_, chunks) in &mut out {
                chunks.sort();
            }
            Answer::Series(out)
        }
        Query::LabelNames(r) => {
            Answer::Strings(c.label_names(with_org(r)).await?.into_inner().label_names)
        }
        Query::LabelValues(r) => {
            Answer::Strings(c.label_values(with_org(r)).await?.into_inner().label_values)
        }
        Query::Metrics(r) => {
            let r = c.metrics_for_label_matchers(with_org(r)).await?;
            let mut v: Vec<LabelVec> = r
                .into_inner()
                .metric
                .into_iter()
                .map(|m| labels_of(m.labels))
                .collect();
            v.sort();
            Answer::Labels(v)
        }
        Query::NamesAndValues(r) => {
            let mut stream = c.label_names_and_values(with_org(r)).await?.into_inner();
            let mut out: BTreeMap<String, Vec<String>> = BTreeMap::new();
            while let Some(msg) = stream.next().await {
                for i in msg?.items {
                    out.entry(i.label_name).or_default().extend(i.values);
                }
            }
            out.values_mut().for_each(|v| v.sort());
            Answer::Values(out)
        }
        Query::Cardinality(r) => {
            let mut stream = c.label_values_cardinality(with_org(r)).await?.into_inner();
            let mut out: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new();
            while let Some(msg) = stream.next().await {
                for i in msg?.items {
                    let e = out.entry(i.label_name).or_default();
                    for (v, n) in i.label_value_series {
                        *e.entry(v).or_default() += n;
                    }
                }
            }
            Answer::Counts(out)
        }
        Query::ActiveSeries(r) => {
            let mut stream = c.active_series(with_org(r)).await?.into_inner();
            let mut v: Vec<LabelVec> = Vec::new();
            while let Some(msg) = stream.next().await {
                v.extend(msg?.metric.into_iter().map(|m| labels_of(m.labels)));
            }
            v.sort();
            Answer::Labels(v)
        }
    })
}

async fn answer(c: &mut IngesterClient<Channel>, q: &Query) -> Answer {
    match ask(c, q).await {
        Ok(a) => a,
        Err(s) => Answer::Error(s.code() as i32, s.message().to_string()),
    }
}

async fn blocks_loaded(http: &reqwest::Client, port: u16) -> f64 {
    let m = http
        .get(format!("http://127.0.0.1:{port}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    m.lines()
        .filter(|l| l.starts_with("cortex_ingester_tsdb_blocks_loaded"))
        .filter_map(|l| l.split_whitespace().last()?.parse::<f64>().ok())
        .sum()
}

fn matchers_mut(q: &mut Query) -> Vec<&mut ingesterpb::LabelMatcher> {
    let sets = match q {
        Query::Stream(r) => return r.matchers.iter_mut().collect(),
        Query::NamesAndValues(r) => return r.matchers.iter_mut().collect(),
        Query::Cardinality(r) => return r.matchers.iter_mut().collect(),
        Query::ActiveSeries(r) => return r.matchers.iter_mut().collect(),
        Query::LabelNames(r) => r.matchers.as_mut_slice(),
        Query::LabelValues(r) => r.matchers.as_mut_slice(),
        Query::Metrics(r) => r.matchers_set.as_mut_slice(),
    };
    sets.iter_mut().flat_map(|s| &mut s.matchers).collect()
}

/// Whether `rust` is what Go answers once every regex on which its matcher contradicts the standard
/// library `regexp` is replaced by the list of the label values that `regexp` matches.
async fn agrees_with_std_not_go(
    go: &mut IngesterClient<Channel>,
    q: &Query,
    rust: &Answer,
) -> bool {
    let mut q = q.clone();
    let mut replaced = false;
    for m in matchers_mut(&mut q) {
        if m.r#type != ingesterpb::MatchType::RegexMatch as i32
            && m.r#type != ingesterpb::MatchType::RegexNoMatch as i32
        {
            continue;
        }
        // The empty value stands for series without the label.
        let mut values = vec![String::new()];
        for (name, value) in (0..SERIES).flat_map(series_labels) {
            if name == m.name {
                values.push(value);
            }
        }
        values.sort();
        values.dedup();
        let request = RegexFuzzRequest {
            seed: 0,
            samples: 0,
            inputs: &values,
            patterns: std::slice::from_ref(&m.value),
        };
        let checked: RegexFuzzResponse = invoke_oracle("regex-fuzz-check", &request).unwrap();
        let case = &checked.cases[0];
        if !case.error.is_empty() || case.matches == case.std_matches {
            continue;
        }
        let bits = B64.decode(&case.std_matches).unwrap();
        let matched: Vec<String> = values
            .iter()
            .enumerate()
            .filter(|(i, _)| bits[i / 8] >> (i % 8) & 1 == 1)
            .map(|(_, v)| regex_escape(v))
            .collect();
        m.value = if matched.is_empty() {
            "no such value".into()
        } else {
            matched.join("|")
        };
        replaced = true;
    }
    replaced && answer(go, &q).await == *rust
}

#[derive(Default)]
struct Tally {
    asked: [usize; RPCS.len()],
    non_empty: [usize; RPCS.len()],
    errors: usize,
    bad: [usize; RPCS.len()],
    agrees_with_std_not_go: usize,
    samples: Vec<String>,
}

#[test]
fn random_queries_agree_with_go_ingester() {
    let seed = env_u64("MATCHER_FUZZ_SEED", 1);
    let total = env_u64("MATCHER_FUZZ_QUERIES", 30_000) as usize;
    block_on_for_tests(async {
        let tmp = tempfile::tempdir().unwrap();
        let http = reqwest::Client::new();
        let window_ms = 20 * 60 * 1000i64;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_millis() as i64;
        let t0 = now - now % window_ms - (WINDOWS as i64 - 1) * window_ms;

        let mut procs = Vec::new();
        let mut clients = Vec::new();
        let mut http_ports = Vec::new();
        for which in [Impl::Go, Impl::Rust] {
            let dir = tmp.path().join(which.name());
            std::fs::create_dir_all(dir.join("tsdb")).unwrap();
            std::fs::create_dir_all(dir.join("bucket")).unwrap();
            let ports = free_tcp_ports(2);
            let mut p = start_mimir(
                which,
                "matcher-fuzz",
                &dir,
                &yaml(ports[0], ports[1], &dir),
                &[],
            );
            wait_ready(&http, &mut p, ports[0], Duration::from_secs(60)).await;
            let ch = Channel::from_shared(format!("http://127.0.0.1:{}", ports[1]))
                .unwrap()
                .connect()
                .await
                .unwrap();
            let mut c = IngesterClient::new(ch);
            for w in 0..WINDOWS {
                let ts = t0 + w as i64 * window_ms + 5_000;
                c.push(with_org(push_request(w, ts))).await.unwrap();
            }
            procs.push(p);
            clients.push(c);
            http_ports.push(ports[0]);
        }

        // Queries must not race head compaction, which changes the chunk layout.
        let deadline = Instant::now() + Duration::from_secs(90);
        let mut stable = 0;
        let mut last = (0.0, 0.0);
        while stable < 6 {
            assert!(Instant::now() < deadline, "blocks did not settle: {last:?}");
            tokio::time::sleep(Duration::from_millis(1_000)).await;
            let cur = (
                blocks_loaded(&http, http_ports[0]).await,
                blocks_loaded(&http, http_ports[1]).await,
            );
            let settled = cur == last && cur.0 == cur.1 && cur.0 >= 2.0;
            stable = if settled { stable + 1 } else { 0 };
            last = cur;
        }

        let workers = 8;
        let mut tasks = Vec::new();
        for w in 0..workers {
            let (mut go, mut rust) = (clients[0].clone(), clients[1].clone());
            tasks.push(tokio::spawn(async move {
                let mut rng = Rng::new(seed.wrapping_mul(1_000).wrapping_add(w));
                let mut t = Tally::default();
                for _ in 0..total / workers as usize {
                    let (rpc, q) = gen_query(&mut rng, t0, window_ms);
                    let (g, r) = tokio::join!(answer(&mut go, &q), answer(&mut rust, &q));
                    t.asked[rpc] += 1;
                    t.errors += usize::from(matches!(g, Answer::Error(..)));
                    t.non_empty[rpc] += usize::from(!g.is_empty());
                    if g != r && agrees_with_std_not_go(&mut go, &q, &r).await {
                        t.agrees_with_std_not_go += 1;
                    } else if g != r {
                        t.bad[rpc] += 1;
                        if t.samples.len() < 4 {
                            t.samples.push(format!(
                                "{q:?}\n    go:   {}\n    rust: {}",
                                g.brief(&r),
                                r.brief(&g)
                            ));
                        }
                    }
                }
                t
            }));
        }
        let mut sum = Tally::default();
        for t in tasks {
            let t = t.await.unwrap();
            for i in 0..RPCS.len() {
                sum.asked[i] += t.asked[i];
                sum.non_empty[i] += t.non_empty[i];
                sum.bad[i] += t.bad[i];
            }
            sum.errors += t.errors;
            sum.agrees_with_std_not_go += t.agrees_with_std_not_go;
            sum.samples.extend(t.samples);
        }
        println!(
            "seed={seed} blocks={} errors={} agrees_with_std_not_go={}",
            last.0, sum.errors, sum.agrees_with_std_not_go
        );
        for (i, rpc) in RPCS.iter().enumerate() {
            println!(
                "{rpc}: asked={} non_empty={} mismatches={}",
                sum.asked[i], sum.non_empty[i], sum.bad[i]
            );
        }
        for p in &mut procs {
            assert!(p.try_wait().is_none(), "process exited:\n{}", p.log());
        }
        assert!(
            sum.samples.is_empty(),
            "{} responses differ from Go (seed {seed}):\n{}",
            sum.bad.iter().sum::<usize>(),
            sum.samples.join("\n")
        );
        for (i, rpc) in RPCS.iter().enumerate() {
            assert!(
                sum.non_empty[i] * 5 > sum.asked[i],
                "{rpc}: too few non-empty answers to be meaningful"
            );
        }
    });
}
