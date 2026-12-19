use std::hint::black_box;
use std::sync::Arc;

use criterion::{criterion_group, criterion_main, BatchSize, Criterion, Throughput};
use mimir_tsdb::chunkenc::bstream::{BitReader, BitStream};
use mimir_tsdb::chunkenc::histogram::HistogramChunk;
use mimir_tsdb::chunkenc::histogram_model::{
    CounterResetHint, FloatHistogram, Histogram, HistogramSpan,
};
use mimir_tsdb::chunkenc::varbit::{put_varbit_int, put_varbit_uint, read_varbit_int, read_varbit_uint};
use mimir_tsdb::chunkenc::{
    FloatHistogramChunk, FloatHistogramStChunk, HistogramStChunk, Xor2Chunk, XorChunk,
};
use mimir_tsdb::head::{hash_sorted_pairs, Head, HeadOptions, SeriesEntry};
use mimir_tsdb::labels::{append_stringlabel_pair, SymbolLabels};
use mimir_tsdb::matcher::{LabelMatcher, MatchType};
use mimir_tsdb::postings::MemPostings;
use mimir_tsdb::querier::{LazyStreamEvent, TsdbQuerier};
use mimir_tsdb::record::{RecordEncoder, RefSample};
use mimir_tsdb::symbols::SymbolTable;
use mimir_tsdb::wlog::{compress_wal_record, CompressionType, WlogWriter};

fn make_series_labels(count: usize) -> Vec<Vec<(String, String)>> {
    (0..count)
        .map(|i| {
            vec![
                ("__name__".to_string(), "http_requests_total".to_string()),
                ("cluster".to_string(), "prod-us-east-1".to_string()),
                (
                    "instance".to_string(),
                    format!("10.42.{}.{}:8080", (i >> 8) & 0xff, i & 0xff),
                ),
                ("job".to_string(), "api".to_string()),
                ("namespace".to_string(), format!("ns-{}", i % 10)),
                ("pod".to_string(), format!("pod-{i:05}")),
            ]
        })
        .collect()
}

fn make_sample_histogram(iter: u64) -> Histogram {
    Histogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 5 + iter,
        count: 31 + iter * 5,
        sum: 12.5 + (iter as f64) * 1.5,
        positive_spans: vec![HistogramSpan {
            offset: 0,
            length: 4,
        }],
        negative_spans: Vec::new(),
        positive_buckets: vec![5 + iter as i64, 3, -2, 1],
        negative_buckets: Vec::new(),
        custom_values: Vec::new(),
    }
}

fn bench_head_appender(c: &mut Criterion) {
    let mut group = c.benchmark_group("tsdb_hot_paths/head_appender");
    let series_count = 1_000usize;
    let owned_labels = make_series_labels(series_count);

    group.throughput(Throughput::Elements(series_count as u64));

    group.bench_function("cold_create_1k_series", |b| {
        b.iter_batched(
            || {
                let dir = tempfile::tempdir().expect("tempdir");
                let head = Head::open(dir.path(), HeadOptions::default(), i64::MIN).expect("open");
                (dir, head)
            },
            |(_dir, head)| {
                let mut app = head.appender_with_capacity(series_count);
                for (i, lbls) in owned_labels.iter().enumerate() {
                    let pairs: Vec<(&str, &str)> =
                        lbls.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
                    let r = app
                        .append_float(None, &pairs, 1_700_000_000_000, i as f64)
                        .expect("append_float");
                    black_box(r);
                }
                app.commit().expect("commit");
            },
            BatchSize::PerIteration,
        );
    });

    // Warm in-order float append using pre-cached SeriesEntry + prehashed encoded labels
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let head = Head::open(dir.path(), HeadOptions::default(), i64::MIN).expect("open");
        let mut cached_entries: Vec<(Option<Arc<SeriesEntry>>, u64, Vec<u8>)> =
            Vec::with_capacity(series_count);
        {
            let mut app = head.appender_with_capacity(series_count);
            for (i, lbls) in owned_labels.iter().enumerate() {
                let pairs: Vec<(&str, &str)> =
                    lbls.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
                let mut encoded = Vec::with_capacity(128);
                for &(k, v) in &pairs {
                    append_stringlabel_pair(&mut encoded, k.as_bytes(), v.as_bytes());
                }
                let h = hash_sorted_pairs(&pairs);
                app.append_float(None, &pairs, 1_700_000_000_000, i as f64)
                    .expect("seed append");
                cached_entries.push((None, h, encoded));
            }
            app.commit().expect("seed commit");
        }
        for (i, lbls) in owned_labels.iter().enumerate() {
            let pairs: Vec<(&str, &str)> =
                lbls.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
            cached_entries[i].0 = head.get_entry_by_sorted_pairs(&pairs);
        }

        let mut ts = 1_700_000_015_000i64;
        group.bench_function("warm_in_order_float_append_1k_series", |b| {
            b.iter(|| {
                ts += 15_000;
                let mut app = head.appender_with_capacity(series_count);
                for (i, (entry, hash, encoded)) in cached_entries.iter_mut().enumerate() {
                    let r = app
                        .append_float_with_entry_prehashed_encoded(
                            entry,
                            *hash,
                            encoded,
                            0,
                            ts,
                            (i as f64) * 1.1,
                            false,
                        )
                        .expect("warm append");
                    black_box(r);
                }
                app.commit().expect("commit");
            });
        });
    }

    // Native histogram append (warm 1k series)
    {
        let dir = tempfile::tempdir().expect("tempdir");
        let head = Head::open(dir.path(), HeadOptions::default(), i64::MIN).expect("open");
        let mut refs = Vec::with_capacity(series_count);
        {
            let mut app = head.appender_with_capacity(series_count);
            let h0 = make_sample_histogram(0);
            for lbls in &owned_labels {
                let pairs: Vec<(&str, &str)> =
                    lbls.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
                let r = app
                    .append_histogram(None, &pairs, 0, 1_700_000_000_000, h0.clone())
                    .expect("seed hist");
                refs.push(r);
            }
            app.commit().expect("seed hist commit");
        }
        let mut ts = 1_700_000_015_000i64;
        let mut step = 1u64;
        group.bench_function("native_histogram_append_1k_series", |b| {
            b.iter(|| {
                ts += 15_000;
                step += 1;
                let hist = make_sample_histogram(step);
                let mut app = head.appender_with_capacity(series_count);
                for (i, lbls) in owned_labels.iter().enumerate() {
                    let pairs: Vec<(&str, &str)> =
                        lbls.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
                    let r = app
                        .append_histogram(Some(refs[i]), &pairs, 0, ts, hist.clone())
                        .expect("append_histogram");
                    black_box(r);
                }
                app.commit().expect("commit");
            });
        });
    }

    group.finish();
}

fn bench_chunk_encoding(c: &mut Criterion) {
    let mut group = c.benchmark_group("tsdb_hot_paths/chunk_encode");
    let samples_per_chunk = 120usize;
    group.throughput(Throughput::Elements(samples_per_chunk as u64));

    group.bench_function("xor_chunk_encode_120_samples", |b| {
        b.iter(|| {
            let mut chunk = XorChunk::new();
            let mut app = chunk.appender().expect("xor appender");
            for i in 0..samples_per_chunk {
                app.append(
                    0,
                    1_700_000_000_000 + (i as i64) * 15_000,
                    (i as f64) * 1.25,
                )
                .expect("xor append");
            }
            black_box(chunk.num_samples());
        });
    });

    let hist_samples: Vec<Histogram> = (0..samples_per_chunk)
        .map(|i| make_sample_histogram(i as u64))
        .collect();
    group.bench_function("histogram_chunk_encode_120_samples", |b| {
        b.iter(|| {
            let mut chunk = HistogramChunk::new();
            let mut app = chunk.appender().expect("hist appender");
            for (i, h) in hist_samples.iter().enumerate() {
                app.append_histogram(None, 0, 1_700_000_000_000 + (i as i64) * 15_000, h, false)
                    .expect("hist append");
            }
            black_box(chunk.num_samples());
        });
    });

    group.finish();
}

fn bench_parallel_wal_precompressed_log(c: &mut Criterion) {
    let mut group = c.benchmark_group("tsdb_hot_paths/wal");
    let enc = RecordEncoder::new(false);
    let records: Vec<Vec<u8>> = (0..32)
        .map(|batch_idx| {
            let samples: Vec<RefSample> = (0..250)
                .map(|i| RefSample {
                    ref_id: (batch_idx * 250 + i) as u64,
                    st: 0,
                    t: 1_700_000_000_000 + (i as i64) * 15_000,
                    v: (i as f64) * 1.5,
                })
                .collect();
            enc.samples(&samples, Vec::new())
        })
        .collect();
    let total_raw_bytes: usize = records.iter().map(|r| r.len()).sum();

    let dir = tempfile::tempdir().expect("tempdir");
    let mut writer =
        WlogWriter::with_segment_size(dir.path(), 128 * 1024 * 1024, CompressionType::Snappy)
            .expect("WlogWriter");

    group.throughput(Throughput::Bytes(total_raw_bytes as u64));
    group.bench_function("parallel_precompress_and_log_precompressed_32_recs", |b| {
        b.iter(|| {
            let pre: Vec<(Vec<u8>, bool)> = std::thread::scope(|s| {
                let handles: Vec<_> = records
                    .chunks(8)
                    .map(|chunk| {
                        s.spawn(move || {
                            let mut out = Vec::with_capacity(chunk.len());
                            for r in chunk {
                                let mut buf = Vec::with_capacity(r.len());
                                let compressed =
                                    compress_wal_record(r, CompressionType::Snappy, &mut buf)
                                        .expect("compress_wal_record");
                                if compressed {
                                    out.push((buf, true));
                                } else {
                                    out.push((r.clone(), false));
                                }
                            }
                            out
                        })
                    })
                    .collect();
                handles
                    .into_iter()
                    .flat_map(|h| h.join().expect("join"))
                    .collect()
            });
            let refs: Vec<(&[u8], bool)> = pre.iter().map(|(b, c)| (b.as_slice(), *c)).collect();
            writer
                .log_precompressed(black_box(&refs))
                .expect("log_precompressed");
        });
    });

    group.finish();
}

fn bench_sort_lazy_entries_28k(c: &mut Criterion) {
    let mut group = c.benchmark_group("tsdb_hot_paths/querier");
    let series_count = 28_000usize;
    let dir = tempfile::tempdir().expect("tempdir");
    let head = Head::open(dir.path(), HeadOptions::default(), i64::MIN).expect("open");

    {
        let mut app = head.appender_with_capacity(series_count);
        for k in 0..series_count {
            // Permute pod index so entries are not already sorted in insertion order
            let shuffled = (k.wrapping_mul(7_919)) % series_count;
            let pod = format!("pod-{shuffled:05}");
            let instance = format!("10.42.{}.{}:8080", (shuffled >> 8) & 0xff, shuffled & 0xff);
            let pairs = [
                ("__name__", "http_requests_total"),
                ("cluster", "prod-us-east-1"),
                ("instance", instance.as_str()),
                ("job", "api"),
                ("pod", pod.as_str()),
            ];
            app.append_float(None, &pairs, 1_700_000_000_000, k as f64)
                .expect("append");
        }
        app.commit().expect("commit");
    }

    let matchers = [LabelMatcher::new(MatchType::Equal, "job", "api").expect("matcher")];
    let q = TsdbQuerier::new(
        Some(&head),
        Vec::new(),
        1_699_999_000_000,
        1_700_001_000_000,
    );
    let prepared = q
        .prepare_select_chunks(&matchers, false)
        .expect("prepare_select_chunks");

    group.throughput(Throughput::Elements(series_count as u64));
    group.bench_function("sort_lazy_entries_28k_series", |b| {
        b.iter(|| {
            let mut seen = 0usize;
            q.stream_prepared_chunks_lazy(prepared.clone(), &matchers, true, None, |ev| match ev {
                LazyStreamEvent::Series(_, _) => {
                    seen += 1;
                    Ok(true)
                }
                LazyStreamEvent::SeriesEnd => Ok(false),
                LazyStreamEvent::SeriesChunks(_, _) => Ok(true),
            })
            .expect("stream_prepared_chunks_lazy");
            black_box(seen);
        });
    });

    group.finish();
}

fn bench_mem_postings_direct_u32(c: &mut Criterion) {
    let mut group = c.benchmark_group("tsdb_hot_paths/mem_postings");
    let series_count = 50_000usize;
    let mut syms = SymbolTable::with_capacity(series_count + 64, series_count * 16);
    let postings = MemPostings::new_unordered();

    let namespaces = [
        "prod-api",
        "prod-checkout",
        "prod-auth",
        "prod-billing",
        "prod-search",
    ];
    let statuses = ["200", "201", "400", "404", "500"];
    for k in 0..series_count {
        let pod = format!("pod-{}", k / 10);
        let ns = namespaces[k % namespaces.len()];
        let status = statuses[(k / 5) % statuses.len()];
        let sl = SymbolLabels::from_pairs(
            &mut syms,
            [
                ("__name__", "http_requests_total"),
                ("cluster", "prod-us-east-1"),
                ("namespace", ns),
                ("pod", pod.as_str()),
                ("status_code", status),
            ],
        );
        postings.add((k + 1) as u64, &sl);
    }
    postings.ensure_order_parallel();

    let matchers_eq = [
        LabelMatcher::new(MatchType::Equal, "__name__", "http_requests_total").expect("m1"),
        LabelMatcher::new(MatchType::Equal, "namespace", "prod-api").expect("m2"),
        LabelMatcher::new(MatchType::Equal, "status_code", "200").expect("m3"),
    ];
    let matchers_neg = [
        LabelMatcher::new(MatchType::Equal, "__name__", "http_requests_total").expect("m1"),
        LabelMatcher::new(MatchType::Equal, "namespace", "prod-api").expect("m2"),
        LabelMatcher::new(MatchType::NotEqual, "status_code", "500").expect("m3"),
    ];

    group.throughput(Throughput::Elements(series_count as u64));

    group.bench_function("direct_u32_intersect_eq_50k", |b| {
        b.iter(|| {
            let refs = postings
                .postings_for_matchers(&syms, black_box(&matchers_eq))
                .expect("postings_for_matchers");
            black_box(refs.len());
        });
    });

    group.bench_function("direct_u32_intersect_and_subtract_50k", |b| {
        b.iter(|| {
            let refs = postings
                .postings_for_matchers(&syms, black_box(&matchers_neg))
                .expect("postings_for_matchers");
            black_box(refs.len());
        });
    });

    group.finish();
}

fn make_bench_histogram(iter: u64) -> Histogram {
    let mut buckets = vec![5 + iter as i64, 3, -2, 1, 2, -1];
    if iter % 17 == 0 {
        buckets = vec![1 << 25, -(1 << 25), 1 << 40, -3, 7, 2];
    }
    Histogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 5 + iter,
        count: 31 + iter * 5,
        sum: 12.5 + (iter as f64) * 1.5,
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 4,
            },
            HistogramSpan {
                offset: 2,
                length: 2,
            },
        ],
        negative_spans: Vec::new(),
        positive_buckets: buckets,
        negative_buckets: Vec::new(),
        custom_values: Vec::new()
    }
}

fn make_bench_float_histogram(iter: u64) -> FloatHistogram {
    FloatHistogram {
        counter_reset_hint: CounterResetHint::NotCounterReset,
        schema: 0,
        zero_threshold: 0.001,
        zero_count: 5.0 + iter as f64,
        count: 31.0 + iter as f64 * 5.0,
        sum: 12.5 + (iter as f64) * 1.5,
        positive_spans: vec![
            HistogramSpan {
                offset: 0,
                length: 4,
            },
            HistogramSpan {
                offset: 2,
                length: 2,
            },
        ],
        negative_spans: Vec::new(),
        positive_buckets: vec![5.0 + iter as f64, 3.0, -2.0, 1.0, 2.0, -1.0],
        negative_buckets: Vec::new(),
        custom_values: Vec::new()
    }
}

fn bench_varbit_decode(c: &mut Criterion) {
    let mut group = c.benchmark_group("varbit_decode");
    let count = 100_000u64;
    group.throughput(Throughput::Elements(count));

    let mut mixed = BitStream::new();
    let mut uniform = BitStream::new();
    let mut unsigned = BitStream::new();
    let mut seed = 0x9e37_79b9_7f4a_7c15u64;
    let mut rand = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    for i in 0..count {
        let pick = rand() % 100;
        let value = match pick {
            0..=69 => 0,
            70..=87 => ((rand() % 7) as i64) - 3,
            88..=95 => ((rand() % 63) as i64) - 31,
            96..=98 => match rand() % 2 {
                0 => ((rand() & 0x1ff) as i64) - 255,
                _ => ((rand() & 0xfff) as i64) - 2047,
            },
            _ => match rand() % 4 {
                0 => ((rand() & 0x3ffff) as i64) - 131071,
                1 => ((rand() & 0x1ff_ffff) as i64) - 16777215,
                2 => ((rand() & 0x00ff_ffff_ffff_ffff) as i64) - 36028797018963967,
                _ => rand() as i64,
            },
        };
        put_varbit_int(&mut mixed, value);
        put_varbit_uint(&mut unsigned, value as u64);
        let u = match (i % 9) as u8 {
            0 => 0,
            1 => rand() & 0x7,
            2 => rand() & 0x3f,
            3 => rand() & 0x1ff,
            4 => rand() & 0xfff,
            5 => rand() & 0x3ffff,
            6 => rand() & 0x1ff_ffff,
            7 => rand() & 0x00ff_ffff_ffff_ffff,
            _ => rand(),
        };
        put_varbit_int(&mut uniform, u as i64);
    }
    let mixed_bytes = mixed.into_bytes();
    let uniform_bytes = uniform.into_bytes();
    let unsigned_bytes = unsigned.into_bytes();

    group.bench_function("varbit_decode_mixed_100k", |b| {
        b.iter(|| {
            let mut br = BitReader::new(&mixed_bytes);
            let mut sum = 0i64;
            for _ in 0..count {
                sum = sum.wrapping_add(read_varbit_int(&mut br).unwrap());
            }
            black_box(sum);
        });
    });
    group.bench_function("varbit_decode_uniform_buckets_100k", |b| {
        b.iter(|| {
            let mut br = BitReader::new(&uniform_bytes);
            let mut sum = 0i64;
            for _ in 0..count {
                sum = sum.wrapping_add(read_varbit_int(&mut br).unwrap());
            }
            black_box(sum);
        });
    });
    group.bench_function("varbit_decode_uint_100k", |b| {
        b.iter(|| {
            let mut br = BitReader::new(&unsigned_bytes);
            let mut sum = 0u64;
            for _ in 0..count {
                sum = sum.wrapping_add(read_varbit_uint(&mut br).unwrap());
            }
            black_box(sum);
        });
    });
    group.finish();
}

fn bench_chunk_decode(c: &mut Criterion) {
    let mut group = c.benchmark_group("varbit_decode");
    let samples = 120usize;
    group.throughput(Throughput::Elements(samples as u64));
    let hist_samples: Vec<Histogram> = (0..samples as u64).map(make_bench_histogram).collect();
    let float_samples: Vec<FloatHistogram> =
        (0..samples as u64).map(make_bench_float_histogram).collect();

    let mut hist = HistogramChunk::new();
    let mut hist_st = HistogramStChunk::new();
    let mut float_hist = FloatHistogramChunk::new();
    let mut float_hist_st = FloatHistogramStChunk::new();
    let mut xor = XorChunk::new();
    let mut xor2 = Xor2Chunk::new();
    {
        let mut app = hist.appender().unwrap();
        let mut app_st = hist_st.appender().unwrap();
        for (i, h) in hist_samples.iter().enumerate() {
            let t = 1_700_000_000_000 + (i as i64) * 15_000;
            app.append_histogram(None, 0, t, h, false).unwrap();
            app_st
                .append_histogram(None, t - 17, t, h, false)
                .unwrap();
        }
    }
    {
        let mut app = float_hist.appender().unwrap();
        let mut app_st = float_hist_st.appender().unwrap();
        for (i, h) in float_samples.iter().enumerate() {
            let t = 1_700_000_000_000 + (i as i64) * 15_000;
            app.append_float_histogram(None, 0, t, h, false).unwrap();
            app_st
                .append_float_histogram(None, t - 19, t, h, false)
                .unwrap();
        }
    }
    {
        let mut app = xor.appender().unwrap();
        let mut app2 = xor2.appender().unwrap();
        for i in 0..samples {
            let t = 1_700_000_000_000 + (i as i64) * 15_000;
            let v = if i % 23 == 0 {
                f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS)
            } else {
                (i as f64) * 1.25
            };
            app.append(0, t, v).unwrap();
            app2.append(t - 23, t, v).unwrap();
        }
    }
    let hist_bytes = hist.as_bytes().to_vec();
    let hist_st_bytes = hist_st.as_bytes().to_vec();
    let float_bytes = float_hist.as_bytes().to_vec();
    let float_st_bytes = float_hist_st.as_bytes().to_vec();
    let xor_bytes = xor.as_bytes().to_vec();
    let xor2_bytes = xor2.as_bytes().to_vec();

    group.bench_function("histogram_chunk_decode_120x6", |b| {
        b.iter(|| {
            let chunk = HistogramChunk::from_bytes(hist_bytes.clone());
            let mut it = chunk.iter();
            let mut sum = 0i64;
            while let Some(t) = it.next_sample().unwrap() {
                sum = sum.wrapping_add(t);
            }
            black_box(sum);
        });
    });
    group.bench_function("histogram_st_chunk_decode_120x6", |b| {
        b.iter(|| {
            let chunk = HistogramStChunk::from_bytes(hist_st_bytes.clone());
            let mut it = chunk.iter();
            let mut sum = 0i64;
            while let Some(t) = it.next_sample().unwrap() {
                sum = sum.wrapping_add(t).wrapping_add(it.at_st());
            }
            black_box(sum);
        });
    });
    group.bench_function("float_histogram_chunk_decode_120x6", |b| {
        b.iter(|| {
            let chunk = FloatHistogramChunk::from_bytes(float_bytes.clone());
            let mut it = chunk.iter();
            let mut sum = 0i64;
            while let Some(t) = it.next_sample().unwrap() {
                sum = sum.wrapping_add(t);
            }
            black_box(sum);
        });
    });
    group.bench_function("float_histogram_st_chunk_decode_120x6", |b| {
        b.iter(|| {
            let chunk = FloatHistogramStChunk::from_bytes(float_st_bytes.clone());
            let mut it = chunk.iter();
            let mut sum = 0i64;
            while let Some(t) = it.next_sample().unwrap() {
                sum = sum.wrapping_add(t).wrapping_add(it.at_st());
            }
            black_box(sum);
        });
    });
    group.bench_function("xor_chunk_decode_120", |b| {
        b.iter(|| {
            let chunk = XorChunk::from_bytes(xor_bytes.clone());
            let mut it = chunk.iter();
            let mut sum = 0i64;
            while let Some((t, _)) = it.next_sample().unwrap() {
                sum = sum.wrapping_add(t);
            }
            black_box(sum);
        });
    });
    group.bench_function("xor2_chunk_decode_120", |b| {
        b.iter(|| {
            let chunk = Xor2Chunk::from_bytes(xor2_bytes.clone());
            let mut it = chunk.iter();
            let mut sum = 0i64;
            while let Some((t, _)) = it.next_sample().unwrap() {
                sum = sum.wrapping_add(t);
            }
            black_box(sum);
        });
    });
    group.finish();
}

criterion_group!(
    benches,
    bench_head_appender,
    bench_chunk_encoding,
    bench_parallel_wal_precompressed_log,
    bench_sort_lazy_entries_28k,
    bench_mem_postings_direct_u32,
    bench_varbit_decode,
    bench_chunk_decode
);
criterion_main!(benches);
