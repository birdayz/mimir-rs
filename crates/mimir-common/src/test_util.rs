//! Test helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/util/test/unindent.go
//! (plus [`free_test_port`], a Rust-only test harness helper).

/// Allocates a free TCP listener port from `15000..32000` — strictly below Linux's default
/// ephemeral range (`32768..60999`) so outgoing client connections of this or any other
/// process cannot steal the port between the probe and the server's own bind, which a
/// `bind("127.0.0.1:0")`-then-drop probe is prone to.
///
/// Other test processes cannot get the same port: this process keeps a lock file for it until it
/// exits.
pub fn free_test_port() -> u16 {
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicU32, Ordering};
    use std::sync::Mutex;

    const LOW: u32 = 15_000;
    const SPAN: u32 = 17_000;
    static NEXT: AtomicU32 = AtomicU32::new(0);
    static LOCKS: Mutex<Vec<std::fs::File>> = Mutex::new(Vec::new());

    let lock_dir = std::env::temp_dir().join("mimir-test-ports");
    std::fs::create_dir_all(&lock_dir).expect("creating the port lock directory");
    let offset = (std::process::id().wrapping_mul(997)) % SPAN;
    for _ in 0..SPAN {
        let port = (LOW + (offset + NEXT.fetch_add(1, Ordering::Relaxed)) % SPAN) as u16;
        let lock = std::fs::File::create(lock_dir.join(port.to_string()));
        let lock = lock.expect("creating a port lock file");
        // Before the probe, whose own binds would make the server of the port's owner fail.
        if lock.try_lock().is_err() {
            continue;
        }
        let free = TcpListener::bind(("127.0.0.1", port)).is_ok()
            && TcpListener::bind(("0.0.0.0", port)).is_ok()
            && TcpListener::bind(("::", port)).is_ok();
        if free {
            LOCKS.lock().expect("port locks").push(lock);
            return port;
        }
    }
    panic!("no free TCP ports available in {LOW}..{}", LOW + SPAN);
}

pub fn unindent(s: &str) -> String {
    let lines: Vec<&str> = s.split('\n').collect();
    let mut out = Vec::with_capacity(lines.len());
    let mut remove_spaces = 0usize;
    let mut space_character = b' ';
    for line in lines {
        if line.is_empty() {
            out.push(String::new());
            continue;
        }
        let bytes = line.as_bytes();
        if bytes[0] != b' ' && bytes[0] != b'\t' {
            return s.to_string();
        }
        if remove_spaces == 0 {
            if bytes[0] == b'\t' {
                space_character = b'\t';
            }
            remove_spaces = bytes.iter().take_while(|&&b| b == space_character).count();
            if remove_spaces == 0 {
                return s.to_string();
            }
        }
        if bytes.len() < remove_spaces {
            if bytes.iter().all(|&b| b == space_character) {
                out.push(String::new());
                continue;
            }
            panic!("non empty line is shorter than the indentation");
        }
        for &b in bytes.iter().take(remove_spaces) {
            if b != space_character {
                panic!("line does not start with the same space characters");
            }
        }
        out.push(line[remove_spaces..].to_string());
    }
    out.join("\n")
}

pub mod histogram {
    //! Ported from github.com/grafana/mimir/pkg/util/test/histogram.go
    use mimir_proto::compat::{
        from_float_histogram_to_sample_histogram, PromFloatHistogram, PromHistogram,
        PromSampleHistogram, PromSpan,
    };
    use mimir_proto::cortexpb;

    pub fn generate_test_histogram(i: i64) -> PromHistogram {
        PromHistogram {
            count: 12 + (i * 9) as u64,
            zero_count: 2 + i as u64,
            zero_threshold: 0.001,
            sum: 18.4 * ((i + 1) as f64),
            schema: 1,
            positive_spans: vec![
                PromSpan {
                    offset: 0,
                    length: 2,
                },
                PromSpan {
                    offset: 1,
                    length: 2,
                },
            ],
            positive_buckets: vec![i + 1, 1, -1, 0],
            negative_spans: vec![
                PromSpan {
                    offset: 0,
                    length: 2,
                },
                PromSpan {
                    offset: 1,
                    length: 2,
                },
            ],
            negative_buckets: vec![i + 1, 1, -1, 0],
            custom_values: Vec::new(),
            counter_reset_hint: 0,
        }
    }

    /// Prometheus Histogram.ToFloat(nil): bucket deltas become absolute counts.
    pub fn histogram_to_float(h: &PromHistogram) -> PromFloatHistogram {
        let cumulative = |buckets: &[i64]| {
            let mut sum = 0.0;
            buckets
                .iter()
                .map(|&b| {
                    sum += b as f64;
                    sum
                })
                .collect::<Vec<_>>()
        };
        PromFloatHistogram {
            count: h.count as f64,
            zero_count: h.zero_count as f64,
            zero_threshold: h.zero_threshold,
            sum: h.sum,
            schema: h.schema,
            positive_spans: h.positive_spans.clone(),
            positive_buckets: cumulative(&h.positive_buckets),
            negative_spans: h.negative_spans.clone(),
            negative_buckets: cumulative(&h.negative_buckets),
            custom_values: h.custom_values.clone(),
            counter_reset_hint: h.counter_reset_hint,
        }
    }

    pub fn generate_test_float_histogram(i: i64) -> PromFloatHistogram {
        PromFloatHistogram {
            count: 12.0 + ((i * 9) as f64),
            zero_count: 2.0 + (i as f64),
            zero_threshold: 0.001,
            sum: 18.4 * ((i + 1) as f64),
            schema: 1,
            positive_spans: vec![
                PromSpan {
                    offset: 0,
                    length: 2,
                },
                PromSpan {
                    offset: 1,
                    length: 2,
                },
            ],
            positive_buckets: vec![
                (i + 1) as f64,
                (i + 2) as f64,
                (i + 1) as f64,
                (i + 1) as f64,
            ],
            negative_spans: vec![
                PromSpan {
                    offset: 0,
                    length: 2,
                },
                PromSpan {
                    offset: 1,
                    length: 2,
                },
            ],
            negative_buckets: vec![
                (i + 1) as f64,
                (i + 2) as f64,
                (i + 1) as f64,
                (i + 1) as f64,
            ],
            custom_values: Vec::new(),
            counter_reset_hint: 0,
        }
    }

    pub fn generate_test_sample_histogram(i: i64) -> PromSampleHistogram {
        PromSampleHistogram {
            count: (12 + i * 9) as f64,
            sum: 18.4 * ((i + 1) as f64),
            buckets: vec![
                bucket(1, -4.0, -2.82842712474619, (1 + i) as f64),
                bucket(1, -2.82842712474619, -2.0, (1 + i) as f64),
                bucket(
                    1,
                    -f64::from_bits(0x3ff6_a09e_667f_3bcc),
                    -1.0,
                    (2 + i) as f64,
                ),
                bucket(1, -1.0, -0.7071067811865475, (1 + i) as f64),
                bucket(3, -0.001, 0.001, (2 + i) as f64),
                bucket(0, 0.7071067811865475, 1.0, (1 + i) as f64),
                bucket(
                    0,
                    1.0,
                    f64::from_bits(0x3ff6_a09e_667f_3bcc),
                    (2 + i) as f64,
                ),
                bucket(0, 2.0, 2.82842712474619, (1 + i) as f64),
                bucket(0, 2.82842712474619, 4.0, (1 + i) as f64),
            ],
        }
    }

    fn bucket(
        boundaries: i32,
        lower: f64,
        upper: f64,
        count: f64,
    ) -> mimir_proto::compat::PromHistogramBucket {
        mimir_proto::compat::PromHistogramBucket {
            boundaries,
            lower,
            upper,
            count,
        }
    }

    /// Convert a mimir SampleHistogram to the Prometheus model shape.
    pub fn from_mimir_sample_to_prom_histogram(
        src: &cortexpb::SampleHistogram,
    ) -> PromSampleHistogram {
        PromSampleHistogram {
            count: src.count,
            sum: src.sum,
            buckets: src
                .buckets
                .iter()
                .map(|b| mimir_proto::compat::PromHistogramBucket {
                    boundaries: b.boundaries,
                    lower: b.lower,
                    upper: b.upper,
                    count: b.count,
                })
                .collect(),
        }
    }

    /// Convert Prometheus FloatHistogram to a mimir SampleHistogram, then to
    /// the Prometheus model shape used by the test's final equality check.
    pub fn sample_from_float(h: &PromFloatHistogram) -> PromSampleHistogram {
        let sh = from_float_histogram_to_sample_histogram(h);
        from_mimir_sample_to_prom_histogram(&sh)
    }
}
