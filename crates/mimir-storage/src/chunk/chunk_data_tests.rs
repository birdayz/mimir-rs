#[cfg(test)]
mod tests {
    use std::panic::{catch_unwind, AssertUnwindSafe};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::Arc;

    use bytes::Bytes;
    use mimir_tsdb::chunkenc::{
        self, CounterResetHeader, FloatHistogram, Histogram, Xor2Chunk, XorChunk,
    };

    use super::super::{decode_tsdb_chunk, ChunkData, ChunkRef};
    use crate::chunk::iterator::{
        new_streaming_iterator, ChunkError, EncodedChunk, Iterator, ValueType, BATCH_SIZE,
    };
    use crate::chunk::prometheus_chunk::{
        new_arc_from_encoding_id_and_bytes, new_from_encoding_id_and_bytes,
        PrometheusFloatHistogramChunk, PrometheusFloatHistogramSTChunk, PrometheusHistogramChunk,
        PrometheusHistogramSTChunk, PrometheusXor2Chunk, PrometheusXorChunk,
    };
    use crate::chunk::{new_for_encoding, Encoding};

    fn tsdb_to_storage_id(encoding: chunkenc::Encoding) -> u8 {
        match encoding {
            chunkenc::Encoding::Xor => 4,
            chunkenc::Encoding::Histogram => 5,
            chunkenc::Encoding::FloatHistogram => 6,
            chunkenc::Encoding::Xor2 => 7,
            chunkenc::Encoding::HistogramSt => 8,
            chunkenc::Encoding::FloatHistogramSt => 9,
            chunkenc::Encoding::None => 0,
        }
    }

    fn tsdb_encoding(id: u8) -> chunkenc::Encoding {
        match id {
            4 => chunkenc::Encoding::Xor,
            5 => chunkenc::Encoding::Histogram,
            6 => chunkenc::Encoding::FloatHistogram,
            7 => chunkenc::Encoding::Xor2,
            8 => chunkenc::Encoding::HistogramSt,
            9 => chunkenc::Encoding::FloatHistogramSt,
            _ => panic!("bad test encoding {id}"),
        }
    }

    fn sample_int_hist(i: i64, schema: i32, stale: bool) -> Histogram {
        if stale {
            return Histogram {
                schema,
                sum: chunkenc::stale_nan(),
                ..Default::default()
            };
        }
        if schema == chunkenc::CUSTOM_BUCKETS_SCHEMA {
            return Histogram {
                schema,
                count: (i as u64 + 1) * 5,
                sum: (i as f64 + 1.0) * 12.5,
                positive_spans: vec![chunkenc::HistogramSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_buckets: vec![i + 1, 2, 1],
                custom_values: vec![0.1, 0.5, 1.0],
                ..Default::default()
            };
        }
        Histogram {
            schema,
            zero_threshold: 0.001,
            zero_count: (i as u64 + 1) * 2,
            count: (i as u64 + 1) * 10,
            sum: (i as f64 + 1.0) * 42.25,
            positive_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 3,
            }],
            positive_buckets: vec![i + 2, 1, 3],
            negative_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            }],
            negative_buckets: vec![i + 1, 0],
            ..Default::default()
        }
    }

    fn sample_float_hist(i: i64, schema: i32, stale: bool) -> FloatHistogram {
        if stale {
            return FloatHistogram {
                schema,
                sum: chunkenc::stale_nan(),
                ..Default::default()
            };
        }
        if schema == chunkenc::CUSTOM_BUCKETS_SCHEMA {
            return FloatHistogram {
                schema,
                count: (i as f64 + 1.0) * 5.5,
                sum: (i as f64 + 1.0) * 12.75,
                positive_spans: vec![chunkenc::HistogramSpan {
                    offset: 0,
                    length: 3,
                }],
                positive_buckets: vec![(i as f64) + 1.5, 2.25, 1.75],
                custom_values: vec![0.1, 0.5, 1.0],
                ..Default::default()
            };
        }
        FloatHistogram {
            schema,
            zero_threshold: 0.001,
            zero_count: (i as f64 + 1.0) * 2.5,
            count: (i as f64 + 1.0) * 10.5,
            sum: (i as f64 + 1.0) * 42.125,
            positive_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 3,
            }],
            positive_buckets: vec![(i as f64) + 2.5, 1.25, 3.0],
            negative_spans: vec![chunkenc::HistogramSpan {
                offset: 0,
                length: 2,
            }],
            negative_buckets: vec![(i as f64) + 1.0, 0.5],
            ..Default::default()
        }
    }

    fn build_xor(samples: &[(i64, f64)]) -> Vec<u8> {
        let mut c = XorChunk::new();
        {
            let mut app = c.appender().unwrap();
            for &(t, v) in samples {
                app.append(0, t, v).unwrap();
            }
        }
        c.as_bytes().to_vec()
    }

    fn build_xor2(samples: &[(i64, i64, f64)]) -> Vec<u8> {
        let mut c = Xor2Chunk::new();
        {
            let mut app = c.appender().unwrap();
            for &(st, t, v) in samples {
                app.append(st, t, v).unwrap();
            }
        }
        c.as_bytes().to_vec()
    }

    fn build_hist(samples: &[(i64, Histogram)], cr: CounterResetHeader) -> Vec<u8> {
        let mut c = chunkenc::HistogramChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (t, h) in samples {
                app.append_histogram(None, 0, *t, h, true).unwrap();
            }
            app.set_counter_reset_header(cr);
        }
        c.as_bytes().to_vec()
    }

    fn build_hist_st(samples: &[(i64, i64, Histogram)], cr: CounterResetHeader) -> Vec<u8> {
        let mut c = chunkenc::HistogramStChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (st, t, h) in samples {
                app.append_histogram(None, *st, *t, h, true).unwrap();
            }
            app.set_counter_reset_header(cr);
        }
        c.as_bytes().to_vec()
    }

    fn build_fhist(samples: &[(i64, FloatHistogram)], cr: CounterResetHeader) -> Vec<u8> {
        let mut c = chunkenc::FloatHistogramChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (t, h) in samples {
                app.append_float_histogram(None, 0, *t, h, true).unwrap();
            }
            app.set_counter_reset_header(cr);
        }
        c.as_bytes().to_vec()
    }

    fn build_fhist_st(samples: &[(i64, i64, FloatHistogram)], cr: CounterResetHeader) -> Vec<u8> {
        let mut c = chunkenc::FloatHistogramStChunk::new();
        {
            let mut app = c.appender().unwrap();
            for (st, t, h) in samples {
                app.append_float_histogram(None, *st, *t, h, true).unwrap();
            }
            app.set_counter_reset_header(cr);
        }
        c.as_bytes().to_vec()
    }

    fn corpus() -> Vec<(chunkenc::Encoding, Vec<u8>)> {
        let int_samples: Vec<(i64, Histogram)> = (0..20)
            .map(|i| (10_000 + i * 15_000, sample_int_hist(i, 1, i == 19)))
            .collect();
        let int_st_samples: Vec<(i64, i64, Histogram)> = (0..20)
            .map(|i| {
                (
                    10_000 + i * 15_000 - 500,
                    10_000 + i * 15_000,
                    sample_int_hist(i, 1, i == 19),
                )
            })
            .collect();
        let float_samples: Vec<(i64, FloatHistogram)> = (0..20)
            .map(|i| (10_000 + i * 15_000, sample_float_hist(i, 1, i == 19)))
            .collect();
        let float_st_samples: Vec<(i64, i64, FloatHistogram)> = (0..20)
            .map(|i| {
                (
                    10_000 + i * 15_000 - 500,
                    10_000 + i * 15_000,
                    sample_float_hist(i, 1, i == 19),
                )
            })
            .collect();
        let mut out = vec![
            (
                chunkenc::Encoding::Xor,
                build_xor(
                    &(0..30)
                        .map(|i| {
                            (
                                1_000 + i * 15_000,
                                f64::from_bits(0x3ff0_0000_0000_0000 + i as u64),
                            )
                        })
                        .collect::<Vec<_>>(),
                ),
            ),
            (
                chunkenc::Encoding::Xor2,
                build_xor2(
                    &(0..30)
                        .map(|i| (1_000 + i * 15_000 - 500, 1_000 + i * 15_000, i as f64 * 1.5))
                        .collect::<Vec<_>>(),
                ),
            ),
        ];
        for cr in [
            CounterResetHeader::UnknownCounterReset,
            CounterResetHeader::CounterReset,
            CounterResetHeader::NotCounterReset,
            CounterResetHeader::GaugeType,
        ] {
            for schema in [-2, 0, 3, 8, 9, 40, chunkenc::CUSTOM_BUCKETS_SCHEMA] {
                let int_samples: Vec<(i64, Histogram)> = (0..8)
                    .map(|i| (10_000 + i * 15_000, sample_int_hist(i, schema, false)))
                    .collect();
                let float_samples: Vec<(i64, FloatHistogram)> = (0..8)
                    .map(|i| (10_000 + i * 15_000, sample_float_hist(i, schema, false)))
                    .collect();
                out.push((chunkenc::Encoding::Histogram, build_hist(&int_samples, cr)));
                out.push((
                    chunkenc::Encoding::FloatHistogram,
                    build_fhist(&float_samples, cr),
                ));
                let int_st: Vec<(i64, i64, Histogram)> = int_samples
                    .iter()
                    .map(|(t, h)| (*t - 500, *t, h.clone()))
                    .collect();
                let float_st: Vec<(i64, i64, FloatHistogram)> = float_samples
                    .iter()
                    .map(|(t, h)| (*t - 500, *t, h.clone()))
                    .collect();
                out.push((chunkenc::Encoding::HistogramSt, build_hist_st(&int_st, cr)));
                out.push((
                    chunkenc::Encoding::FloatHistogramSt,
                    build_fhist_st(&float_st, cr),
                ));
            }
        }
        out.push((
            chunkenc::Encoding::Histogram,
            build_hist(&int_samples, CounterResetHeader::GaugeType),
        ));
        out.push((
            chunkenc::Encoding::HistogramSt,
            build_hist_st(&int_st_samples, CounterResetHeader::GaugeType),
        ));
        out.push((
            chunkenc::Encoding::FloatHistogram,
            build_fhist(&float_samples, CounterResetHeader::GaugeType),
        ));
        out.push((
            chunkenc::Encoding::FloatHistogramSt,
            build_fhist_st(&float_st_samples, CounterResetHeader::GaugeType),
        ));
        out
    }

    #[derive(Debug, Clone, PartialEq)]
    struct HistObs {
        hint: i32,
        schema: i32,
        zero_threshold: u64,
        zero_count: u64,
        count: u64,
        sum: u64,
        positive_spans: Vec<(i32, u32)>,
        positive_buckets: Vec<i64>,
        negative_spans: Vec<(i32, u32)>,
        negative_buckets: Vec<i64>,
        custom_values: Vec<u64>,
    }

    impl HistObs {
        fn of(h: &Histogram) -> Self {
            Self {
                hint: h.counter_reset_hint as i32,
                schema: h.schema,
                zero_threshold: h.zero_threshold.to_bits(),
                zero_count: h.zero_count,
                count: h.count,
                sum: h.sum.to_bits(),
                positive_spans: h
                    .positive_spans
                    .iter()
                    .map(|s| (s.offset, s.length))
                    .collect(),
                positive_buckets: h.positive_buckets.clone(),
                negative_spans: h
                    .negative_spans
                    .iter()
                    .map(|s| (s.offset, s.length))
                    .collect(),
                negative_buckets: h.negative_buckets.clone(),
                custom_values: h.custom_values.iter().map(|v| v.to_bits()).collect(),
            }
        }
    }

    #[derive(Debug, Clone, PartialEq)]
    struct FloatHistObs {
        hint: i32,
        schema: i32,
        zero_threshold: u64,
        zero_count: u64,
        count: u64,
        sum: u64,
        positive_spans: Vec<(i32, u32)>,
        positive_buckets: Vec<u64>,
        negative_spans: Vec<(i32, u32)>,
        negative_buckets: Vec<u64>,
        custom_values: Vec<u64>,
    }

    impl FloatHistObs {
        fn of(h: &FloatHistogram) -> Self {
            Self {
                hint: h.counter_reset_hint as i32,
                schema: h.schema,
                zero_threshold: h.zero_threshold.to_bits(),
                zero_count: h.zero_count.to_bits(),
                count: h.count.to_bits(),
                sum: h.sum.to_bits(),
                positive_spans: h
                    .positive_spans
                    .iter()
                    .map(|s| (s.offset, s.length))
                    .collect(),
                positive_buckets: h.positive_buckets.iter().map(|v| v.to_bits()).collect(),
                negative_spans: h
                    .negative_spans
                    .iter()
                    .map(|s| (s.offset, s.length))
                    .collect(),
                negative_buckets: h.negative_buckets.iter().map(|v| v.to_bits()).collect(),
                custom_values: h.custom_values.iter().map(|v| v.to_bits()).collect(),
            }
        }
    }

    #[derive(Debug, Clone, PartialEq)]
    enum ValueObs {
        Float { t: i64, st: i64, bits: u64 },
        Histogram { t: i64, st: i64, h: HistObs },
        FloatHistogram { t: i64, st: i64, h: FloatHistObs },
    }

    #[derive(Debug, PartialEq)]
    struct ScanObs {
        values: Vec<ValueObs>,
        err: Option<ChunkError>,
    }

    fn observe_current(it: &mut dyn Iterator, vt: ValueType) -> ValueObs {
        let t = it.timestamp();
        let st = it.at_st();
        match vt {
            ValueType::Float => ValueObs::Float {
                t,
                st,
                bits: it.value().value.to_bits(),
            },
            ValueType::Histogram => ValueObs::Histogram {
                t,
                st,
                h: HistObs::of(&it.at_histogram().1),
            },
            ValueType::FloatHistogram => ValueObs::FloatHistogram {
                t,
                st,
                h: FloatHistObs::of(&it.at_float_histogram().1),
            },
            ValueType::None => panic!("observe at end"),
        }
    }

    fn scan_obs(it: &mut dyn Iterator) -> ScanObs {
        let mut values = Vec::new();
        loop {
            let vt = it.scan();
            if vt == ValueType::None {
                break;
            }
            values.push(observe_current(it, vt));
        }
        ScanObs {
            values,
            err: it.err(),
        }
    }

    fn sample_times(it: &mut dyn Iterator) -> Vec<i64> {
        let mut times = vec![i64::MIN, i64::MIN + 1, -1, 0, 1, i64::MAX - 1, i64::MAX];
        loop {
            let vt = it.scan();
            if vt == ValueType::None {
                break;
            }
            let t = it.timestamp();
            times.extend([t.saturating_sub(1), t, t.saturating_add(1)]);
        }
        times.sort_unstable();
        times.dedup();
        times
    }

    #[derive(Debug, PartialEq)]
    struct FindObs {
        vt: ValueType,
        value: Option<ValueObs>,
        err: Option<ChunkError>,
    }

    #[derive(Debug, PartialEq)]
    struct BatchObs {
        vt: ValueType,
        index: isize,
        length: usize,
        timestamps: Vec<i64>,
        values: Vec<u64>,
        histograms: Vec<HistObs>,
        float_histograms: Vec<FloatHistObs>,
        err: Option<ChunkError>,
    }

    fn batch_obs(it: &mut dyn Iterator, size: usize) -> (ValueType, Option<BatchObs>) {
        let vt = it.scan();
        if vt == ValueType::None {
            return (vt, None);
        }
        let batch = it.batch(size, vt);
        (
            vt,
            Some(BatchObs {
                vt: batch.value_type,
                index: batch.index,
                length: batch.length,
                timestamps: batch.timestamps[..batch.length].to_vec(),
                values: batch.values[..batch.length]
                    .iter()
                    .map(|v| v.to_bits())
                    .collect(),
                histograms: batch.histogram_values.iter().map(HistObs::of).collect(),
                float_histograms: batch
                    .float_histogram_values
                    .iter()
                    .map(FloatHistObs::of)
                    .collect(),
                err: it.err(),
            }),
        )
    }

    fn panic_text(payload: Box<dyn std::any::Any + Send>) -> String {
        if let Some(s) = payload.downcast_ref::<&str>() {
            (*s).to_string()
        } else if let Some(s) = payload.downcast_ref::<String>() {
            s.clone()
        } else {
            "panic".to_string()
        }
    }

    fn caught<T>(f: impl FnOnce() -> T) -> Result<T, String> {
        catch_unwind(AssertUnwindSafe(f)).map_err(panic_text)
    }

    fn check_same(context: &str, owned: &dyn EncodedChunk, shared: &dyn EncodedChunk) {
        assert_eq!(owned.encoding(), shared.encoding(), "{context}: encoding");
        assert_eq!(owned.len(), shared.len(), "{context}: len");
        assert_eq!(owned.as_bytes(), shared.as_bytes(), "{context}: bytes");
        assert_eq!(owned.marshal(), shared.marshal(), "{context}: marshal");

        let owned_times = {
            let mut it = owned.new_iterator(None);
            caught(|| sample_times(it.as_mut()))
                .unwrap_or_else(|p| panic!("{context}: owned sample times panic: {p}"))
        };
        let shared_times = {
            let mut it = shared.new_iterator(None);
            caught(|| sample_times(it.as_mut()))
                .unwrap_or_else(|p| panic!("{context}: shared sample times panic: {p}"))
        };
        assert_eq!(owned_times, shared_times, "{context}: sample times");

        let owned_scan = {
            let mut it = owned.new_iterator(None);
            caught(|| scan_obs(it.as_mut()))
        };
        let shared_scan = {
            let mut it = shared.new_iterator(None);
            caught(|| scan_obs(it.as_mut()))
        };
        assert_eq!(owned_scan, shared_scan, "{context}: scan");

        for t in owned_times {
            let owned_find = {
                let mut it = owned.new_iterator(None);
                caught(|| {
                    let vt = it.find_at_or_after(t);
                    FindObs {
                        vt,
                        value: (vt != ValueType::None).then(|| observe_current(it.as_mut(), vt)),
                        err: it.err(),
                    }
                })
            };
            let shared_find = {
                let mut it = shared.new_iterator(None);
                caught(|| {
                    let vt = it.find_at_or_after(t);
                    FindObs {
                        vt,
                        value: (vt != ValueType::None).then(|| observe_current(it.as_mut(), vt)),
                        err: it.err(),
                    }
                })
            };
            assert_eq!(owned_find, shared_find, "{context}: find_at_or_after({t})");
        }

        for size in 1..=BATCH_SIZE {
            let owned_batch = {
                let mut it = owned.new_iterator(None);
                caught(|| batch_obs(it.as_mut(), size))
            };
            let shared_batch = {
                let mut it = shared.new_iterator(None);
                caught(|| batch_obs(it.as_mut(), size))
            };
            assert_eq!(owned_batch, shared_batch, "{context}: batch({size})");
        }
    }

    #[test]
    fn shared_equals_owned_all_encodings_every_truncation() {
        let mut xorshift = 0x243F_6A88_85A3_08D3u64;
        let mut next = || {
            xorshift ^= xorshift << 13;
            xorshift ^= xorshift >> 7;
            xorshift ^= xorshift << 17;
            xorshift
        };

        let mut cases: Vec<(chunkenc::Encoding, Vec<u8>)> = corpus();
        for _ in 0..1_000 {
            let len = (next() % 96) as usize;
            let mut bytes = vec![0u8; len];
            for b in &mut bytes {
                *b = next() as u8;
            }
            let encoding = match next() % 6 {
                0 => chunkenc::Encoding::Xor,
                1 => chunkenc::Encoding::Xor2,
                2 => chunkenc::Encoding::Histogram,
                3 => chunkenc::Encoding::HistogramSt,
                4 => chunkenc::Encoding::FloatHistogram,
                _ => chunkenc::Encoding::FloatHistogramSt,
            };
            cases.push((encoding, bytes));
        }

        for (encoding, bytes) in cases {
            let id = tsdb_to_storage_id(encoding);
            for cut in 0..=bytes.len() {
                let owned = new_from_encoding_id_and_bytes(id, &bytes[..cut]).unwrap();
                let shared =
                    new_arc_from_encoding_id_and_bytes(id, Bytes::copy_from_slice(&bytes[..cut]))
                        .unwrap();
                let context = format!("encoding={encoding:?} cut={cut} len={}", bytes.len());
                check_same(&context, owned.as_ref(), shared.as_ref());
            }
        }
    }

    #[test]
    fn shared_is_zero_copy() {
        let source = Bytes::from(build_xor(&[(1_000, 1.0), (2_000, 2.0)]));
        let mut keepalive = source.clone();
        let wrapper = new_arc_from_encoding_id_and_bytes(4, source).unwrap();
        assert_eq!(wrapper.as_bytes().as_ptr(), keepalive.as_ptr());
        assert_eq!(wrapper.as_bytes().len(), keepalive.len());
        assert!(!keepalive.is_unique());

        let clone = wrapper.clone();
        let iter = wrapper.new_iterator(None);
        assert!(!keepalive.is_unique());
        drop(iter);
        drop(clone);
        drop(wrapper);
        assert!(keepalive.is_unique());

        let wrapper = new_arc_from_encoding_id_and_bytes(4, keepalive.clone()).unwrap();
        let iter = wrapper.new_iterator(None);
        assert!(!keepalive.is_unique());
        drop(iter);
        drop(wrapper);
        assert!(keepalive.is_unique());
        keepalive = keepalive.slice(..);
        assert!(keepalive.is_unique());
    }

    fn observe_chunk_values(it: &mut dyn Iterator) -> Vec<ValueObs> {
        let mut out = Vec::new();
        loop {
            let vt = it.scan();
            if vt == ValueType::None {
                break;
            }
            out.push(observe_current(it, vt));
        }
        out
    }

    #[derive(Debug)]
    struct TrackingResetIterator {
        inner: Box<dyn Iterator>,
        accepted: Arc<AtomicUsize>,
        rejected: Arc<AtomicUsize>,
    }

    impl Iterator for TrackingResetIterator {
        fn scan(&mut self) -> ValueType {
            self.inner.scan()
        }
        fn find_at_or_after(&mut self, time: i64) -> ValueType {
            self.inner.find_at_or_after(time)
        }
        fn value(&self) -> crate::chunk::SamplePair {
            self.inner.value()
        }
        fn at_histogram(&mut self) -> (i64, Histogram) {
            self.inner.at_histogram()
        }
        fn at_float_histogram(&mut self) -> (i64, FloatHistogram) {
            self.inner.at_float_histogram()
        }
        fn timestamp(&self) -> i64 {
            self.inner.timestamp()
        }
        fn at_st(&self) -> i64 {
            self.inner.at_st()
        }
        fn batch(&mut self, size: usize, value_type: ValueType) -> crate::chunk::Batch {
            self.inner.batch(size, value_type)
        }
        fn err(&self) -> Option<ChunkError> {
            self.inner.err()
        }
        fn reset_chunk(&mut self, chunk: &ChunkData) -> bool {
            let ok = self.inner.reset_chunk(chunk);
            if ok {
                self.accepted.fetch_add(1, Ordering::Relaxed);
            } else {
                self.rejected.fetch_add(1, Ordering::Relaxed);
            }
            ok
        }
    }

    fn owned_chunk(id: u8, bytes: &[u8]) -> ChunkData {
        ChunkData::Owned(Arc::new(
            decode_tsdb_chunk(tsdb_encoding(id), bytes).unwrap(),
        ))
    }

    fn shared_chunk(id: u8, bytes: Vec<u8>) -> ChunkData {
        ChunkData::shared(tsdb_encoding(id), Bytes::from(bytes)).unwrap()
    }

    #[test]
    fn reset_chunk_reuse_across_variants() {
        let xor = build_xor(&[(1_000, 1.0), (2_000, 2.0)]);
        let xor2 = build_xor2(&[(500, 1_000, 10.0), (500, 2_000, 20.0)]);
        let hist = build_hist(
            &[(1_000, sample_int_hist(0, 1, false))],
            CounterResetHeader::NotCounterReset,
        );
        let hist_st = build_hist_st(
            &[(500, 1_000, sample_int_hist(1, 1, false))],
            CounterResetHeader::NotCounterReset,
        );

        for (first, second, compatible) in [
            (shared_chunk(4, xor.clone()), owned_chunk(4, &xor), true),
            (owned_chunk(4, &xor), shared_chunk(4, xor.clone()), true),
            (shared_chunk(7, xor2.clone()), owned_chunk(7, &xor2), true),
            (
                shared_chunk(8, hist.clone()),
                owned_chunk(8, &hist_st),
                true,
            ),
            (
                owned_chunk(8, &hist),
                shared_chunk(8, hist_st.clone()),
                true,
            ),
            (
                shared_chunk(4, xor.clone()),
                shared_chunk(7, xor2.clone()),
                false,
            ),
            (owned_chunk(7, &xor2), shared_chunk(8, hist.clone()), false),
            (shared_chunk(8, hist.clone()), owned_chunk(4, &xor), false),
        ] {
            let accepted = Arc::new(AtomicUsize::new(0));
            let rejected = Arc::new(AtomicUsize::new(0));
            let reference_chunk = second.clone();
            let wrapped: Box<dyn Iterator> = Box::new(TrackingResetIterator {
                inner: new_streaming_iterator(first, None),
                accepted: Arc::clone(&accepted),
                rejected: Arc::clone(&rejected),
            });
            let mut reused = new_streaming_iterator(second, Some(wrapped));
            assert_eq!(
                accepted.load(Ordering::Relaxed),
                usize::from(compatible),
                "compatible={compatible}"
            );
            assert_eq!(
                rejected.load(Ordering::Relaxed),
                usize::from(!compatible),
                "compatible={compatible}"
            );
            if compatible {
                let mut fresh = new_streaming_iterator(reference_chunk, None);
                let got = observe_chunk_values(reused.as_mut());
                let want = observe_chunk_values(fresh.as_mut());
                assert_eq!(got, want);
            }
        }
    }

    #[test]
    fn shared_copy_on_write_add_matches_unmarshal_then_add() {
        #[derive(Debug, PartialEq)]
        enum AddOutcome {
            Ok(Vec<u8>, Option<Vec<u8>>),
            Err(String),
        }

        fn run(
            encoding: Encoding,
            shared: bool,
            bytes: &Bytes,
            adds: usize,
        ) -> (AddOutcome, Bytes) {
            let mut chunk = new_for_encoding(encoding).unwrap();
            if shared {
                chunk.unmarshal_from_bytes(bytes.clone()).unwrap();
            } else {
                chunk.unmarshal_from_buf(bytes).unwrap();
            }
            let mut overflow = None;
            let mut result = Ok(());
            for i in 0..adds {
                let t = 20_000 + i as i64 * 15_000;
                let added = match encoding {
                    Encoding::PrometheusXorChunk | Encoding::PrometheusXor2Chunk => {
                        chunk.add(crate::chunk::SamplePair {
                            timestamp: t,
                            value: 100.0 + i as f64,
                        })
                    }
                    Encoding::PrometheusHistogramChunk | Encoding::PrometheusHistogramSTChunk => {
                        let h = sample_int_hist(i as i64 + 3, 1, false);
                        chunk.add_histogram(t, &h)
                    }
                    Encoding::PrometheusFloatHistogramChunk
                    | Encoding::PrometheusFloatHistogramSTChunk => {
                        let h = sample_float_hist(i as i64 + 3, 1, false);
                        chunk.add_float_histogram(t, &h)
                    }
                };
                match added {
                    Ok(Some(extra)) => overflow = Some(extra.marshal().unwrap()),
                    Ok(None) => {}
                    Err(err) => {
                        result = Err(err.to_string());
                        break;
                    }
                }
            }
            (
                match result {
                    Ok(()) => AddOutcome::Ok(chunk.marshal().unwrap(), overflow),
                    Err(err) => AddOutcome::Err(err),
                },
                bytes.clone(),
            )
        }

        for (tsdb_encoding, bytes) in corpus() {
            let Some(encoding) = Encoding::from_tsdb(tsdb_encoding) else {
                continue;
            };
            let bytes = Bytes::from(bytes);
            for adds in [0, 1, 3, 8] {
                let (shared, shared_src) = run(encoding, true, &bytes, adds);
                let (owned, _) = run(encoding, false, &bytes, adds);
                assert_eq!(shared, owned, "encoding={encoding:?} adds={adds}");
                assert_eq!(shared_src, bytes, "source bytes mutated");
            }
        }
    }

    macro_rules! check_raw {
        ($ty:ident, $bytes:expr) => {{
            let mut owned = $ty::new();
            owned.unmarshal_from_buf($bytes).unwrap();
            let mut shared = $ty::new();
            shared
                .unmarshal_from_bytes(Bytes::copy_from_slice($bytes))
                .unwrap();
            assert_eq!(shared.raw().as_ref(), owned.raw().as_ref(), "raw");
            assert_eq!(shared.into_raw(), owned.into_raw(), "into_raw");
        }};
    }

    #[test]
    fn raw_and_into_raw_materialize_shared() {
        for (encoding, bytes) in corpus() {
            match encoding {
                chunkenc::Encoding::Xor => check_raw!(PrometheusXorChunk, &bytes),
                chunkenc::Encoding::Xor2 => check_raw!(PrometheusXor2Chunk, &bytes),
                chunkenc::Encoding::Histogram => check_raw!(PrometheusHistogramChunk, &bytes),
                chunkenc::Encoding::HistogramSt => {
                    check_raw!(PrometheusHistogramSTChunk, &bytes)
                }
                chunkenc::Encoding::FloatHistogram => {
                    check_raw!(PrometheusFloatHistogramChunk, &bytes)
                }
                chunkenc::Encoding::FloatHistogramSt => {
                    check_raw!(PrometheusFloatHistogramSTChunk, &bytes)
                }
                chunkenc::Encoding::None => unreachable!(),
            }
        }
        let mut shared = PrometheusXorChunk::new();
        shared.unmarshal_from_bytes(Bytes::new()).unwrap();
        assert_eq!(shared.raw().num_samples(), 0);
    }

    #[test]
    fn unknown_encoding_ids_same_error() {
        for id in 0..=u8::MAX {
            let borrowed = new_from_encoding_id_and_bytes(id, &[0, 1, 2, 3]);
            let shared = new_arc_from_encoding_id_and_bytes(id, Bytes::from_static(&[0, 1, 2, 3]));
            assert_eq!(borrowed.is_err(), shared.is_err(), "id={id}");
            match (borrowed, shared) {
                (Err(a), Err(b)) => assert_eq!(a.to_string(), b.to_string(), "id={id}"),
                (Ok(a), Ok(b)) => {
                    assert_eq!(a.encoding(), b.encoding(), "id={id}");
                    assert_eq!(a.as_bytes(), b.as_bytes(), "id={id}");
                }
                _ => unreachable!(),
            }
        }
    }

    #[test]
    fn chunk_data_size_and_conversion() {
        assert_eq!(std::mem::size_of::<ChunkData>(), 40);
        let bytes = Bytes::from(build_xor(&[(1, 1.0)]));
        let shared = ChunkData::shared(chunkenc::Encoding::Xor, bytes.clone()).unwrap();
        assert_eq!(shared.as_bytes(), bytes.as_ref());
        assert_eq!(shared.encoding(), chunkenc::Encoding::Xor);
        assert_eq!(shared.num_samples(), 1);
        let tsdb = shared.to_tsdb();
        assert_eq!(tsdb.as_bytes(), bytes.as_ref());
        let owned = ChunkData::from(tsdb);
        assert!(matches!(owned, ChunkData::Owned(_)));
        assert!(ChunkData::shared(chunkenc::Encoding::None, Bytes::new()).is_err());
    }

    #[test]
    fn chunk_ref_shared_parity_and_take_iterator() {
        assert_eq!(std::mem::size_of::<ChunkRef>(), 40);

        for (tsdb_enc, raw) in corpus() {
            let mimir_enc = Encoding::from_tsdb(tsdb_enc).unwrap();
            let id = mimir_enc as u8;
            let bytes = Bytes::from(raw);
            let ptr = bytes.as_ptr();

            let shared = ChunkRef::from_encoding_id_and_bytes(id, bytes.clone()).unwrap();
            let dynamic =
                ChunkRef::from(new_arc_from_encoding_id_and_bytes(id, bytes.clone()).unwrap());

            assert_eq!(shared.encoding(), mimir_enc);
            assert_eq!(shared.encoding(), dynamic.encoding());
            assert_eq!(shared.len(), dynamic.len());
            assert_eq!(shared.is_empty(), dynamic.is_empty());
            assert_eq!(shared.as_bytes(), dynamic.as_bytes());
            assert_eq!(
                shared.as_bytes().as_ptr(),
                ptr,
                "zero-copy alias violated for {id}"
            );
            assert_eq!(shared.marshal().unwrap(), dynamic.marshal().unwrap());

            let boxed = shared.clone_box();
            assert_eq!(boxed.encoding(), mimir_enc);
            assert_eq!(boxed.as_bytes(), bytes.as_ref());

            let mut it_shared = shared.new_iterator(None);
            let mut it_dyn = dynamic.new_iterator(None);
            assert_eq!(scan_obs(it_shared.as_mut()), scan_obs(it_dyn.as_mut()));

            let mut owned = shared.clone();
            let mut it_taken = owned.take_iterator(None);
            assert!(
                owned.as_bytes().is_empty(),
                "take_iterator must leave empty Bytes::new() behind"
            );
            let mut it_ref = dynamic.new_iterator(None);
            assert_eq!(scan_obs(it_taken.as_mut()), scan_obs(it_ref.as_mut()));

            let as_arc = shared.into_arc();
            assert_eq!(as_arc.encoding(), mimir_enc);
            assert_eq!(as_arc.as_bytes(), bytes.as_ref());
        }

        for id in 0..=u8::MAX {
            let expected =
                new_arc_from_encoding_id_and_bytes(id, Bytes::from_static(&[0, 1, 2, 3]));
            let actual =
                ChunkRef::from_encoding_id_and_bytes(id, Bytes::from_static(&[0, 1, 2, 3]));
            assert_eq!(expected.is_err(), actual.is_err(), "id={id}");
            if let (Err(a), Err(b)) = (expected, actual) {
                assert_eq!(a.to_string(), b.to_string(), "id={id}");
            }
        }
    }
}
