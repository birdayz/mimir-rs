//! W8 varbit fast-path vs frozen bit-serial reference, over real chunk encodings.

use mimir_tsdb::chunkenc::bstream::BitReader;
use mimir_tsdb::chunkenc::float_histogram::FloatHistogramChunk;
use mimir_tsdb::chunkenc::float_histogram_st::FloatHistogramStChunk;
use mimir_tsdb::chunkenc::histogram::HistogramChunk;

use mimir_tsdb::chunkenc::histogram_model::{
    is_known_schema, CounterResetHeader, CounterResetHint, FloatHistogram, Histogram,
    HistogramSpan, CUSTOM_BUCKETS_SCHEMA,
};
use mimir_tsdb::chunkenc::st::{StDecoder, HISTOGRAM_ST_SAMPLE_COUNT_MASK};

use mimir_tsdb::chunkenc::{ChunkError, Xor2Chunk};

#[derive(Clone)]
struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }

    fn range(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn signed_deltas(counts: &[i64]) -> Vec<i64> {
    let mut out = Vec::with_capacity(counts.len());
    let mut prev = 0i64;
    for &count in counts {
        out.push(count.wrapping_sub(prev));
        prev = count;
    }
    out
}

fn gen_int(rng: &mut Rng, _t: i64) -> Histogram {
    let schema = match rng.range(8) {
        0 => -4,
        1 => -1,
        2 => 0,
        3 => 1,
        4 => 2,
        5 => 5,
        6 => 8,
        _ => -53,
    };
    let stale = rng.range(41) == 0;
    let num_spans = if stale { 0 } else { 1 + rng.range(4) as usize };
    let mut spans = Vec::new();
    let mut counts = Vec::new();
    let mut offset = -3i32;
    let mut running = 0i64;
    for i in 0..num_spans {
        let length = 1 + rng.range(3) as u32;
        spans.push(HistogramSpan { offset, length });
        offset += length as i32 + 1;
        for _ in 0..length {
            let value = match rng.range(9) {
                0 => 0,
                1 => 1,
                2 => 4,
                3 => 32,
                4 => 1 << 25,
                5 => -(1 << 25),
                6 => 1 << 40,
                _ => rng.next() as i64,
            };
            running = running.wrapping_add(value);
            counts.push(running);
        }
        let _ = i;
    }
    let buckets = signed_deltas(&counts);
    let (zero_threshold, zero_count, count) = if schema == CUSTOM_BUCKETS_SCHEMA {
        (
            0.0,
            0,
            counts
                .iter()
                .fold(0u64, |acc, &v| acc.wrapping_add(v.max(0) as u64)),
        )
    } else {
        (
            0.001,
            rng.range(10),
            counts
                .iter()
                .fold(0u64, |acc, &v| acc.wrapping_add(v.max(0) as u64))
                .wrapping_add(5),
        )
    };
    Histogram {
        counter_reset_hint: match rng.range(5) {
            0 => CounterResetHint::UnknownCounterReset,
            1 => CounterResetHint::CounterReset,
            2 => CounterResetHint::NotCounterReset,
            3 => CounterResetHint::GaugeType,
            _ => CounterResetHint::NotCounterReset,
        },
        schema,
        zero_threshold,
        zero_count,
        count,
        sum: if stale {
            f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS)
        } else {
            rng.next() as f64
        },
        positive_spans: spans,
        positive_buckets: buckets,
        negative_spans: Vec::new(),
        negative_buckets: Vec::new(),
        custom_values: if schema == CUSTOM_BUCKETS_SCHEMA {
            vec![0.1, 0.5, 1.0, 5.0]
        } else {
            Vec::new()
        },
    }
}

fn gen_float(rng: &mut Rng) -> FloatHistogram {
    let h = gen_int(rng, 0);
    h.to_float()
}

fn gen_int_chunk(rng: &mut Rng, st: bool) -> (Vec<u8>, usize) {
    let mut chunk = if st {
        let mut c = mimir_tsdb::chunkenc::HistogramStChunk::new();
        let t0 = 1_700_000_000_000i64;
        let mut app = c.appender().unwrap();
        let n = 1 + rng.range(40) as i64;
        for i in 0..n {
            let h = gen_int(rng, t0 + i * 1000);
            app.append_histogram(None, t0 + i * 1000 - 7, t0 + i * 1000, &h, false)
                .unwrap();
        }
        drop(app);
        let bytes = c.as_bytes().to_vec();
        return (bytes, n as usize);
    } else {
        HistogramChunk::new()
    };
    let t0 = 1_700_000_000_000i64;
    let mut app = chunk.appender().unwrap();
    let n = 1 + rng.range(40) as i64;
    for i in 0..n {
        let h = gen_int(rng, t0 + i * 1000);
        app.append_histogram(None, 0, t0 + i * 1000, &h, false)
            .unwrap();
    }
    drop(app);
    (chunk.as_bytes().to_vec(), n as usize)
}

fn gen_float_chunk(rng: &mut Rng, st: bool) -> (Vec<u8>, usize) {
    if st {
        let mut c = FloatHistogramStChunk::new();
        let t0 = 1_700_000_000_000i64;
        let mut app = c.appender().unwrap();
        let n = 1 + rng.range(40) as i64;
        for i in 0..n {
            let h = gen_float(rng);
            app.append_float_histogram(None, t0 + i * 1000 - 11, t0 + i * 1000, &h, false)
                .unwrap();
        }
        drop(app);
        return (c.as_bytes().to_vec(), n as usize);
    }
    let mut chunk = FloatHistogramChunk::new();
    let t0 = 1_700_000_000_000i64;
    let mut app = chunk.appender().unwrap();
    let n = 1 + rng.range(40) as i64;
    for i in 0..n {
        let h = gen_float(rng);
        app.append_float_histogram(None, 0, t0 + i * 1000, &h, false)
            .unwrap();
    }
    drop(app);
    (chunk.as_bytes().to_vec(), n as usize)
}

fn gen_xor2_chunk(rng: &mut Rng) -> (Vec<u8>, usize) {
    let mut chunk = Xor2Chunk::new();
    let mut app = chunk.appender().unwrap();
    let t0 = 1_700_000_000_000i64;
    let n = 1 + rng.range(40) as i64;
    let mut value = 0.0f64;
    for i in 0..n {
        if i % 11 == 7 {
            value = f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS);
        } else {
            value += (rng.range(1000) as f64) / 8.0;
        }
        app.append(t0 + i * 1000 - 13, t0 + i * 1000, value)
            .unwrap();
    }
    (chunk.as_bytes().to_vec(), n as usize)
}

fn read_varbit_int_slow(br: &mut BitReader<'_>) -> Result<i64, ChunkError> {
    let mut d = 0u8;
    for _ in 0..8 {
        d <<= 1;
        if !br.read_bit()? {
            break;
        }
        d |= 1;
    }
    let sz = match d {
        0b0 => return Ok(0),
        0b10 => 3,
        0b110 => 6,
        0b1110 => 9,
        0b11110 => 12,
        0b111110 => 18,
        0b1111110 => 25,
        0b11111110 => 56,
        0b11111111 => return Ok(br.read_bits(64)? as i64),
        other => return Err(ChunkError::InvalidVarbitPattern(other)),
    };
    let mut bits = br.read_bits(sz)?;
    if bits > (1u64 << (sz - 1)) {
        bits = bits.wrapping_sub(1u64 << sz);
    }
    Ok(bits as i64)
}

fn read_varbit_uint_slow(br: &mut BitReader<'_>) -> Result<u64, ChunkError> {
    let mut d = 0u8;
    for _ in 0..8 {
        d <<= 1;
        if !br.read_bit()? {
            break;
        }
        d |= 1;
    }
    let sz = match d {
        0b0 => return Ok(0),
        0b10 => 3,
        0b110 => 6,
        0b1110 => 9,
        0b11110 => 12,
        0b111110 => 18,
        0b1111110 => 25,
        0b11111110 => 56,
        0b11111111 => return br.read_bits(64),
        other => return Err(ChunkError::InvalidVarbitPattern(other)),
    };
    br.read_bits(sz)
}

fn xor_read(
    br: &mut BitReader<'_>,
    value: &mut f64,
    leading: &mut u8,
    trailing: &mut u8,
) -> Result<(), ChunkError> {
    if !br.read_bit()? {
        return Ok(());
    }
    let (_new_leading, new_trailing, mbits) = if !br.read_bit()? {
        let mb = 64u8.wrapping_sub(*leading).wrapping_sub(*trailing);
        (*leading, *trailing, mb)
    } else {
        let nl = br.read_bits(5)? as u8;
        let mut mb = br.read_bits(6)? as u8;
        if mb == 0 {
            mb = 64;
        }
        let nt = 64u8.wrapping_sub(nl).wrapping_sub(mb);
        *leading = nl;
        *trailing = nt;
        (nl, nt, mb)
    };
    let bits = br.read_bits(mbits)?;
    let vbits = value.to_bits() ^ bits.checked_shl(u32::from(new_trailing)).unwrap_or(0);
    *value = f64::from_bits(vbits);
    Ok(())
}

fn count_spans(spans: &[HistogramSpan]) -> Option<usize> {
    spans
        .iter()
        .try_fold(0usize, |acc, span| acc.checked_add(span.length as usize))
}

fn counter_reset_hint_from_header(crh: CounterResetHeader, num_read: u16) -> CounterResetHint {
    if crh == CounterResetHeader::GaugeType {
        CounterResetHint::GaugeType
    } else if num_read > 1 {
        CounterResetHint::NotCounterReset
    } else {
        CounterResetHint::UnknownCounterReset
    }
}

fn is_stale_nan(v: f64) -> bool {
    v.to_bits() == mimir_tsdb::chunkenc::STALE_NAN_BITS
}

fn read_st_header(b: &[u8]) -> (bool, u8) {
    let b = b.first().copied().unwrap_or(0);
    ((b & 0x80) != 0, b & 0x7f)
}

type RefIntLayout = (i32, f64, Vec<HistogramSpan>, Vec<HistogramSpan>, Vec<f64>);

fn ref_int_layout(br: &mut BitReader<'_>) -> Result<RefIntLayout, ChunkError> {
    let z_threshold = {
        let b = br.read_byte()?;
        match b {
            0 => 0.0,
            255 => f64::from_bits(br.read_bits(64)?),
            other => f64::from_bits((u64::from(other) + 779) << 52),
        }
    };
    let schema = read_varbit_int_slow(br)? as i32;
    let read_spans = |br: &mut BitReader<'_>| -> Result<Vec<HistogramSpan>, ChunkError> {
        let num = read_varbit_uint_slow(br)?;
        if num > (br.remaining_bits() / 2) as u64 {
            return Err(ChunkError::UnexpectedEof);
        }
        let num = usize::try_from(num).map_err(|_| ChunkError::InvalidChunk)?;
        let mut spans = Vec::with_capacity(num.min(4096));
        for _ in 0..num {
            let length = read_varbit_uint_slow(br)? as u32;
            let offset = read_varbit_int_slow(br)? as i32;
            spans.push(HistogramSpan { offset, length });
        }
        Ok(spans)
    };
    let p_spans = read_spans(br)?;
    let n_spans = read_spans(br)?;
    let custom_values = if schema == CUSTOM_BUCKETS_SCHEMA {
        let num = read_varbit_uint_slow(br)?;
        if num > (br.remaining_bits() / 2) as u64 {
            return Err(ChunkError::UnexpectedEof);
        }
        let num = usize::try_from(num).map_err(|_| ChunkError::InvalidChunk)?;
        let mut values = Vec::with_capacity(num.min(4096));
        for _ in 0..num {
            let v = read_varbit_uint_slow(br)?;
            if v == 0 {
                values.push(f64::from_bits(br.read_bits(64)?));
            } else {
                values.push((v - 1) as f64 / 1000.0);
            }
        }
        values
    } else {
        Vec::new()
    };
    Ok((schema, z_threshold, p_spans, n_spans, custom_values))
}

fn ref_int_next(
    br: &mut BitReader<'_>,
    st: &mut State,
    st_dec: &mut StDecoder,
) -> Result<Option<i64>, ChunkError> {
    if st.num_read == st.num_total {
        return Ok(None);
    }
    if st.num_read == 0 {
        let (schema, zt, ps, ns, cv) = ref_int_layout(br)?;
        if !is_known_schema(schema) {
            return Err(ChunkError::UnknownSchema(schema));
        }
        st.schema = schema;
        st.zt = zt;
        st.ps = ps;
        st.ns = ns;
        st.custom = cv;
        let (Some(num_p), Some(num_n)) = (count_spans(&st.ps), count_spans(&st.ns)) else {
            return Err(ChunkError::InvalidChunk);
        };
        let Some(total) = num_p.checked_add(num_n) else {
            return Err(ChunkError::InvalidChunk);
        };
        if total > br.remaining_bits() || total > 1_000_000 {
            return Err(ChunkError::InvalidChunk);
        }
        st.p = vec![0; num_p];
        st.p_delta = vec![0; num_p];
        st.n = vec![0; num_n];
        st.n_delta = vec![0; num_n];
        st.t = read_varbit_int_slow(br)?;
        st.cnt = read_varbit_uint_slow(br)?;
        st.zcnt = read_varbit_uint_slow(br)?;
        st.sum = f64::from_bits(br.read_bits(64)?);
        for slot in st.p.iter_mut().take(num_p) {
            *slot = read_varbit_int_slow(br)?;
        }
        for slot in st.n.iter_mut().take(num_n) {
            *slot = read_varbit_int_slow(br)?;
        }
        st.num_read += 1;
        return Ok(Some(st.t));
    }
    let t_dod = read_varbit_int_slow(br)?;
    st.t_delta = st.t_delta.wrapping_add(t_dod);
    st.t = st.t.wrapping_add(st.t_delta);
    let cnt_dod = read_varbit_int_slow(br)?;
    st.cnt_delta = st.cnt_delta.wrapping_add(cnt_dod);
    st.cnt = (st.cnt as i64).wrapping_add(st.cnt_delta) as u64;
    let z_dod = read_varbit_int_slow(br)?;
    st.z_delta = st.z_delta.wrapping_add(z_dod);
    st.zcnt = (st.zcnt as i64).wrapping_add(st.z_delta) as u64;
    xor_read(br, &mut st.sum, &mut st.leading, &mut st.trailing)?;
    if is_stale_nan(st.sum) {
        st.num_read += 1;
        return Ok(Some(st.t));
    }
    for i in 0..st.p.len() {
        let dod = read_varbit_int_slow(br)?;
        st.p_delta[i] = st.p_delta[i].wrapping_add(dod);
        st.p[i] = st.p[i].wrapping_add(st.p_delta[i]);
    }
    for i in 0..st.n.len() {
        let dod = read_varbit_int_slow(br)?;
        st.n_delta[i] = st.n_delta[i].wrapping_add(dod);
        st.n[i] = st.n[i].wrapping_add(st.n_delta[i]);
    }
    let _ = st_dec;
    st.num_read += 1;
    Ok(Some(st.t))
}

#[derive(Clone)]
struct State {
    num_total: u16,
    num_read: u16,
    counter_reset_header: CounterResetHeader,
    schema: i32,
    zt: f64,
    ps: Vec<HistogramSpan>,
    ns: Vec<HistogramSpan>,
    custom: Vec<f64>,
    t: i64,
    t_delta: i64,
    cnt: u64,
    cnt_delta: i64,
    zcnt: u64,
    z_delta: i64,
    p: Vec<i64>,
    n: Vec<i64>,
    p_delta: Vec<i64>,
    n_delta: Vec<i64>,
    sum: f64,
    leading: u8,
    trailing: u8,
}

impl State {
    fn new(num_total: u16, crh: CounterResetHeader) -> Self {
        Self {
            num_total,
            num_read: 0,
            counter_reset_header: crh,
            schema: 0,
            zt: 0.0,
            ps: Vec::new(),
            ns: Vec::new(),
            custom: Vec::new(),
            t: i64::MIN,
            t_delta: 0,
            cnt: 0,
            cnt_delta: 0,
            zcnt: 0,
            z_delta: 0,
            p: Vec::new(),
            n: Vec::new(),
            p_delta: Vec::new(),
            n_delta: Vec::new(),
            sum: 0.0,
            leading: 0,
            trailing: 0,
        }
    }

    fn histogram(&self) -> Histogram {
        if is_stale_nan(self.sum) {
            return Histogram {
                sum: f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS),
                ..Default::default()
            };
        }
        Histogram {
            counter_reset_hint: counter_reset_hint_from_header(
                self.counter_reset_header,
                self.num_read,
            ),
            schema: self.schema,
            zero_threshold: self.zt,
            zero_count: self.zcnt,
            count: self.cnt,
            sum: self.sum,
            positive_spans: self.ps.clone(),
            negative_spans: self.ns.clone(),
            positive_buckets: self.p.clone(),
            negative_buckets: self.n.clone(),
            custom_values: self.custom.clone(),
        }
    }
}

fn ref_float_next(br: &mut BitReader<'_>, st: &mut FloatState) -> Result<Option<i64>, ChunkError> {
    if st.num_read == st.num_total {
        return Ok(None);
    }
    if st.num_read == 0 {
        let (schema, zt, ps, ns, cv) = ref_int_layout(br)?;
        if !is_known_schema(schema) {
            return Err(ChunkError::UnknownSchema(schema));
        }
        st.schema = schema;
        st.zt = zt;
        st.ps = ps;
        st.ns = ns;
        st.custom = cv;
        let (Some(num_p), Some(num_n)) = (count_spans(&st.ps), count_spans(&st.ns)) else {
            return Err(ChunkError::InvalidChunk);
        };
        let Some(total) = num_p.checked_add(num_n) else {
            return Err(ChunkError::InvalidChunk);
        };
        if total > br.remaining_bits() / 64 || total > 1_000_000 {
            return Err(ChunkError::InvalidChunk);
        }
        st.p = vec![0.0; num_p];
        st.p_lead = vec![0; num_p];
        st.p_trail = vec![0; num_p];
        st.n = vec![0.0; num_n];
        st.n_lead = vec![0; num_n];
        st.n_trail = vec![0; num_n];
        st.t = read_varbit_int_slow(br)?;
        st.cnt = f64::from_bits(br.read_bits(64)?);
        st.zcnt = f64::from_bits(br.read_bits(64)?);
        st.sum = f64::from_bits(br.read_bits(64)?);
        for slot in st.p.iter_mut().take(num_p) {
            *slot = f64::from_bits(br.read_bits(64)?);
        }
        for slot in st.n.iter_mut().take(num_n) {
            *slot = f64::from_bits(br.read_bits(64)?);
        }
        st.num_read += 1;
        return Ok(Some(st.t));
    }
    let dod = read_varbit_int_slow(br)?;
    st.t_delta = st.t_delta.wrapping_add(dod);
    st.t = st.t.wrapping_add(st.t_delta);
    xor_read(br, &mut st.cnt, &mut st.cnt_lead, &mut st.cnt_trail)?;
    xor_read(br, &mut st.zcnt, &mut st.zcnt_lead, &mut st.zcnt_trail)?;
    xor_read(br, &mut st.sum, &mut st.sum_lead, &mut st.sum_trail)?;
    if is_stale_nan(st.sum) {
        st.num_read += 1;
        return Ok(Some(st.t));
    }
    for i in 0..st.p.len() {
        xor_read(br, &mut st.p[i], &mut st.p_lead[i], &mut st.p_trail[i])?;
    }
    for i in 0..st.n.len() {
        xor_read(br, &mut st.n[i], &mut st.n_lead[i], &mut st.n_trail[i])?;
    }
    st.num_read += 1;
    Ok(Some(st.t))
}

struct FloatState {
    num_total: u16,
    num_read: u16,
    counter_reset_header: CounterResetHeader,
    schema: i32,
    zt: f64,
    ps: Vec<HistogramSpan>,
    ns: Vec<HistogramSpan>,
    custom: Vec<f64>,
    t: i64,
    t_delta: i64,
    cnt: f64,
    cnt_lead: u8,
    cnt_trail: u8,
    zcnt: f64,
    zcnt_lead: u8,
    zcnt_trail: u8,
    sum: f64,
    sum_lead: u8,
    sum_trail: u8,
    p: Vec<f64>,
    n: Vec<f64>,
    p_lead: Vec<u8>,
    p_trail: Vec<u8>,
    n_lead: Vec<u8>,
    n_trail: Vec<u8>,
}

impl FloatState {
    fn new(num_total: u16, crh: CounterResetHeader) -> Self {
        Self {
            num_total,
            num_read: 0,
            counter_reset_header: crh,
            schema: 0,
            zt: 0.0,
            ps: Vec::new(),
            ns: Vec::new(),
            custom: Vec::new(),
            t: i64::MIN,
            t_delta: 0,
            cnt: 0.0,
            cnt_lead: 0,
            cnt_trail: 0,
            zcnt: 0.0,
            zcnt_lead: 0,
            zcnt_trail: 0,
            sum: 0.0,
            sum_lead: 0,
            sum_trail: 0,
            p: Vec::new(),
            n: Vec::new(),
            p_lead: Vec::new(),
            p_trail: Vec::new(),
            n_lead: Vec::new(),
            n_trail: Vec::new(),
        }
    }

    fn histogram(&self) -> FloatHistogram {
        if is_stale_nan(self.sum) {
            return FloatHistogram {
                sum: f64::from_bits(mimir_tsdb::chunkenc::STALE_NAN_BITS),
                ..Default::default()
            };
        }
        FloatHistogram {
            counter_reset_hint: counter_reset_hint_from_header(
                self.counter_reset_header,
                self.num_read,
            ),
            schema: self.schema,
            zero_threshold: self.zt,
            zero_count: self.zcnt,
            count: self.cnt,
            sum: self.sum,
            positive_spans: self.ps.clone(),
            negative_spans: self.ns.clone(),
            positive_buckets: self.p.clone(),
            negative_buckets: self.n.clone(),
            custom_values: self.custom.clone(),
        }
    }
}

fn cmp_err<T>(
    got: &Result<Option<T>, ChunkError>,
    want: &Result<Option<T>, ChunkError>,
    context: &str,
) {
    match (got, want) {
        (Ok(Some(_)), Ok(Some(_))) | (Ok(None), Ok(None)) => {}
        (Err(g), Err(w)) => assert_eq!(g.to_string(), w.to_string(), "{context} error"),
        (Ok(Some(_)), _) => panic!("{context}: fast Ok(Some), slow is Ok(None)/Err"),
        (Ok(None), _) => panic!("{context}: fast Ok(None), slow is Ok(Some)/Err"),
        (Err(g), _) => panic!("{context}: fast Err({g}), slow is Ok"),
    }
}

fn scan_int(raw: &[u8], label: &str) {
    let fast_chunk = mimir_tsdb::chunkenc::HistogramChunk::from_bytes(raw.to_vec());
    let mut fast = fast_chunk.iter();
    let mut br = BitReader::new(raw.get(3..).unwrap_or(&[]));
    let mut slow = State::new(
        if raw.len() < 3 {
            0
        } else {
            u16::from_be_bytes(raw[..2].try_into().unwrap())
        },
        CounterResetHeader::from_header_byte(*raw.get(2).unwrap_or(&0)),
    );
    let mut st_dec = StDecoder::default();
    let mut steps = 0usize;
    loop {
        let got = fast.next_sample();
        let want = ref_int_next(&mut br, &mut slow, &mut st_dec);
        match (&got, &want) {
            (Ok(Some(gt)), Ok(Some(wt))) => {
                assert_eq!(gt, wt, "{label} t step={steps}");
                let (_, gh) = fast.at_histogram();
                let wh = slow.histogram();
                assert_eq!(gh, wh, "{label} histogram step={steps}");
            }
            (Ok(None), Ok(None)) => break,
            _ => {
                cmp_err(
                    &got.map(|v| v.map(|_| ())),
                    &want.map(|v| v.map(|_| ())),
                    label,
                );
                break;
            }
        }
        steps += 1;
        if steps > 10_000 {
            panic!("{label}: runaway");
        }
    }
}

fn scan_int_st(raw: &[u8], label: &str) {
    let fast_chunk = mimir_tsdb::chunkenc::HistogramStChunk::from_bytes(raw.to_vec());
    let mut fast = fast_chunk.iter();
    let mut br = BitReader::new(raw.get(3..).unwrap_or(&[]));
    let mut slow = State::new(
        if raw.len() < 3 {
            0
        } else {
            u16::from_be_bytes(raw[..2].try_into().unwrap()) & HISTOGRAM_ST_SAMPLE_COUNT_MASK
        },
        CounterResetHeader::from_header_byte(*raw.first().unwrap_or(&0)),
    );
    let (first_st_known, first_st_change_on) = read_st_header(raw.get(2..).unwrap_or(&[0]));
    let mut st_dec = StDecoder {
        st: 0,
        st_diff: 0,
        first_st_change_on,
        first_st_known,
    };
    let mut steps = 0usize;
    loop {
        let prev_t = slow.t;
        let got = fast.next_sample();
        let want = ref_int_next(&mut br, &mut slow, &mut st_dec);
        let want = match want {
            Ok(Some(t)) => st_dec
                .decode(&mut br, slow.num_read, t, prev_t)
                .map(|_| Some(t)),
            other => other,
        };
        match (&got, &want) {
            (Ok(Some(gt)), Ok(Some(wt))) => {
                assert_eq!(gt, wt, "{label} t step={steps}");
                assert_eq!(fast.at_st(), st_dec.st, "{label} st step={steps}");
                let (_, gh) = fast.at_histogram();
                let wh = slow.histogram();
                assert_eq!(gh, wh, "{label} histogram step={steps}");
            }
            (Ok(None), Ok(None)) => break,
            _ => {
                cmp_err(
                    &got.map(|v| v.map(|_| ())),
                    &want.map(|v| v.map(|_| ())),
                    label,
                );
                break;
            }
        }
        steps += 1;
        if steps > 10_000 {
            panic!("{label}: runaway");
        }
    }
}

fn scan_float(raw: &[u8], label: &str) {
    let fast_chunk = FloatHistogramChunk::from_bytes(raw.to_vec());
    let mut fast = fast_chunk.iter();
    let mut br = BitReader::new(raw.get(3..).unwrap_or(&[]));
    let mut slow = FloatState::new(
        if raw.len() < 3 {
            0
        } else {
            u16::from_be_bytes(raw[..2].try_into().unwrap())
        },
        CounterResetHeader::from_header_byte(*raw.get(2).unwrap_or(&0)),
    );
    let mut steps = 0usize;
    loop {
        let got = fast.next_sample();
        let want = ref_float_next(&mut br, &mut slow);
        match (&got, &want) {
            (Ok(Some(gt)), Ok(Some(wt))) => {
                assert_eq!(gt, wt, "{label} t step={steps}");
                let (_, gh) = fast.at_float_histogram();
                let wh = slow.histogram();
                assert_eq!(gh, wh, "{label} float histogram step={steps}");
            }
            (Ok(None), Ok(None)) => break,
            _ => {
                cmp_err(
                    &got.map(|v| v.map(|_| ())),
                    &want.map(|v| v.map(|_| ())),
                    label,
                );
                break;
            }
        }
        steps += 1;
        if steps > 10_000 {
            panic!("{label}: runaway");
        }
    }
}

fn scan_float_st(raw: &[u8], label: &str) {
    let fast_chunk = FloatHistogramStChunk::from_bytes(raw.to_vec());
    let mut fast = fast_chunk.iter();
    let mut br = BitReader::new(raw.get(3..).unwrap_or(&[]));
    let mut slow = FloatState::new(
        if raw.len() < 3 {
            0
        } else {
            u16::from_be_bytes(raw[..2].try_into().unwrap()) & HISTOGRAM_ST_SAMPLE_COUNT_MASK
        },
        CounterResetHeader::from_header_byte(*raw.first().unwrap_or(&0)),
    );
    let (first_st_known, first_st_change_on) = read_st_header(raw.get(2..).unwrap_or(&[0]));
    let mut st_dec = StDecoder {
        st: 0,
        st_diff: 0,
        first_st_change_on,
        first_st_known,
    };
    let mut steps = 0usize;
    loop {
        let prev_t = slow.t;
        let got = fast.next_sample();
        let want = ref_float_next(&mut br, &mut slow);
        let want = match want {
            Ok(Some(t)) => st_dec
                .decode(&mut br, slow.num_read, t, prev_t)
                .map(|_| Some(t)),
            other => other,
        };
        match (&got, &want) {
            (Ok(Some(gt)), Ok(Some(wt))) => {
                assert_eq!(gt, wt, "{label} t step={steps}");
                assert_eq!(fast.at_st(), st_dec.st, "{label} st step={steps}");
                let (_, gh) = fast.at_float_histogram();
                let wh = slow.histogram();
                assert_eq!(gh, wh, "{label} float histogram step={steps}");
            }
            (Ok(None), Ok(None)) => break,
            _ => {
                cmp_err(
                    &got.map(|v| v.map(|_| ())),
                    &want.map(|v| v.map(|_| ())),
                    label,
                );
                break;
            }
        }
        steps += 1;
        if steps > 10_000 {
            panic!("{label}: runaway");
        }
    }
}

#[test]
fn histogram_chunk_decode_fast_varbit_matches_slow() {
    let mut rng = Rng(0x1234_5678_9abc_def0);
    let mut truncation_points = 0usize;
    let mut ok_full = 0usize;
    for case in 0..400usize {
        let (int_bytes, int_n) = gen_int_chunk(&mut rng, false);
        let (intst_bytes, intst_n) = gen_int_chunk(&mut rng, true);
        let (float_bytes, float_n) = gen_float_chunk(&mut rng, false);
        let (floatst_bytes, floatst_n) = gen_float_chunk(&mut rng, true);
        let (xor2_bytes, _xor2_n) = gen_xor2_chunk(&mut rng);
        assert!(int_n > 0 && intst_n > 0 && float_n > 0 && floatst_n > 0);
        for len in 0..=int_bytes.len() {
            scan_int(&int_bytes[..len], &format!("int case={case} len={len}"));
            truncation_points += 1;
            if len == int_bytes.len() {
                ok_full += 1;
            }
        }
        for len in 0..=intst_bytes.len() {
            scan_int_st(&intst_bytes[..len], &format!("intst case={case} len={len}"));
            truncation_points += 1;
        }
        for len in 0..=float_bytes.len() {
            scan_float(&float_bytes[..len], &format!("float case={case} len={len}"));
            truncation_points += 1;
        }
        for len in 0..=floatst_bytes.len() {
            scan_float_st(
                &floatst_bytes[..len],
                &format!("floatst case={case} len={len}"),
            );
            truncation_points += 1;
        }
        let _ = xor2_bytes;
    }
    assert!(truncation_points > 100_000);
    assert_eq!(ok_full, 400);
}
