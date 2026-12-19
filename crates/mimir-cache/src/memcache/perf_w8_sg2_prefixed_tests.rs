//! Wave 8-SG2: prefixed-id `gets` parser, wire and arena differential tests.
//!
//! Ported from github.com/grafana/mimir/pkg/storage/tsdb/indexcache/remote.go
//! (`FetchMultiSeriesForRefs`), vendor/github.com/grafana/dskit/cache/memcached_client.go
//! (`getMulti` / `getMultiSingle`), github.com/grafana/gomemcache/memcache
//! (`scanGetResponseLine`, `parseGetResponse`).

use super::perf_w6e_header_tests::{client_for, reference_scan};
use super::*;
use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const PREFIX: &[u8] = b"S:tenant-1:01J9ZQ4X8V3M2K7N5P6R1T0WAB:";

type Responder = dyn Fn(&[u8], usize) -> Vec<u8> + Send + Sync;

fn xorshift64(state: &mut u64) -> u64 {
    let mut x = *state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    *state = x;
    x
}

fn old_scan(line: &[u8]) -> Option<(Vec<u8>, u32, usize, u64)> {
    if line.len() < 8 || !line.starts_with(b"VALUE ") || !line.ends_with(b"\r\n") {
        return None;
    }
    let body = &line[6..line.len() - 2];
    let key_end = body.iter().position(|&b| b == b' ')?;
    let rest = &body[key_end + 1..];
    let flags_end = rest.iter().position(|&b| b == b' ')?;
    let flags = parse_ascii_u64(&rest[..flags_end], u64::from(u32::MAX))? as u32;
    let rest = &rest[flags_end + 1..];
    let (size, cas) = match rest.iter().position(|&b| b == b' ') {
        Some(i) => (&rest[..i], Some(&rest[i + 1..])),
        None => (rest, None),
    };
    let size = usize::try_from(parse_ascii_u64(size, u64::from(u32::MAX))?).ok()?;
    let cas_id = match cas {
        Some(cas) => parse_ascii_u64(cas, u64::MAX)?,
        None => 0,
    };
    Some((body[..key_end].to_vec(), flags, size, cas_id))
}

#[test]
fn scan_split_is_behaviour_preserving() {
    let mut lines: Vec<Vec<u8>> = vec![
        b"VALUE k 0 5\r\n".to_vec(),
        b"VALUE k 0 5 42\r\n".to_vec(),
        b"VALUE k +0 5\r\n".to_vec(),
        b"VALUE k 0 +5\r\n".to_vec(),
        b"VALUE k 0 5 +6\r\n".to_vec(),
        b"VALUE k -1 5\r\n".to_vec(),
        b"VALUE k 0 -5\r\n".to_vec(),
        b"VALUE k 0 5 -6\r\n".to_vec(),
        b"VALUE k 4294967296 5\r\n".to_vec(),
        b"VALUE k 0 4294967296\r\n".to_vec(),
        b"VALUE k 0 5 18446744073709551616\r\n".to_vec(),
        b"VALUE k 0 5 18446744073709551615\r\n".to_vec(),
        b"VALUE k 0 5\r\n".to_vec(),
        b"VALUE k 0 5 \r\n".to_vec(),
        b"VALUE k 0 \r\n".to_vec(),
        b"VALUE k  5\r\n".to_vec(),
        b"VALUE k\r\n".to_vec(),
        b"VALUE \xff\xfe 0 5\r\n".to_vec(),
        b"VALUE k\xc3 0 5 1\r\n".to_vec(),
        b"VALUE k 0 5\n".to_vec(),
        b"VALUE k 0 5".to_vec(),
        b"END\r\n".to_vec(),
        b"".to_vec(),
    ];
    let fields: &[&[u8]] = &[
        b"",
        b"0",
        b"1",
        b"00",
        b"42",
        b"4294967295",
        b"4294967296",
        b"+1",
        b"-1",
        b"x",
        b"1 ",
        b" 1",
        b"\xff",
    ];
    for key in [b"".as_slice(), b"k", b"a:b:c", b"\xc3\xa9", b"\xc3"] {
        for flags in fields {
            for size in fields {
                for cas in [None, Some(&b""[..]), Some(&b"7"[..])]
                    .into_iter()
                    .chain(fields.iter().map(|f| Some(*f)))
                {
                    let mut line = b"VALUE ".to_vec();
                    line.extend_from_slice(key);
                    line.push(b' ');
                    line.extend_from_slice(flags);
                    line.push(b' ');
                    line.extend_from_slice(size);
                    if let Some(cas) = cas {
                        line.push(b' ');
                        line.extend_from_slice(cas);
                    }
                    line.extend_from_slice(b"\r\n");
                    lines.push(line);
                }
            }
        }
    }
    for line in lines {
        let got = scan_get_response_fields_raw(&line)
            .map(|(key, flags, size, cas)| (key.to_vec(), flags, size, cas));
        assert_eq!(
            got,
            old_scan(&line),
            "line {:?}",
            String::from_utf8_lossy(&line)
        );
        if let Ok(text) = std::str::from_utf8(&line) {
            let reference = reference_scan(text.as_bytes())
                .map(|(key, flags, size, cas)| (key.into_bytes(), flags, size, cas));
            let has_plus = line.windows(2).any(|w| w == b" +");
            let want = if has_plus { None } else { reference };
            assert_eq!(got, want, "reference line {text:?}");
        }
    }
}

fn decimal(id: u64) -> Vec<u8> {
    let mut out = Vec::new();
    push_decimal_u64(&mut out, id);
    out
}

fn line_for(key: &[u8], flags: &str, size: &str, cas: Option<&str>) -> Vec<u8> {
    let mut line = b"VALUE ".to_vec();
    line.extend_from_slice(key);
    line.extend_from_slice(format!(" {flags} {size}").as_bytes());
    if let Some(cas) = cas {
        line.push(b' ');
        line.extend_from_slice(cas.as_bytes());
    }
    line.extend_from_slice(b"\r\n");
    line
}

fn assert_fast_implies_full(line: &[u8]) {
    if let Some((id, key_len, size)) = scan_expected_prefixed_id(line, PREFIX) {
        let (key, _, full_size, _) =
            scan_get_response_fields_raw(line).expect("fast scan must imply full scan");
        let mut expected_key = PREFIX.to_vec();
        expected_key.extend_from_slice(&decimal(id));
        assert_eq!(key, expected_key.as_slice());
        assert_eq!(size, full_size);
        assert_eq!(key_len, PREFIX.len() + decimal(id).len());
    }
}

#[test]
fn expected_scan_implies_full_scan() {
    for id in [0, 1, 9, 10, 99, 100, u64::MAX] {
        for (flags, size, cas) in [
            ("0", "0", None),
            ("7", "5", Some("42")),
            ("4294967295", "4294967295", Some("18446744073709551615")),
        ] {
            let key = [PREFIX, &decimal(id)].concat();
            let line = line_for(&key, flags, size, cas);
            let got = scan_expected_prefixed_id(&line, PREFIX);
            assert_eq!(got, Some((id, key.len(), size.parse().unwrap())));
            assert_fast_implies_full(&line);
        }
    }

    let mut bad = Vec::new();
    for suffix in [&b"00"[..], b"01", b"18446744073709551616", b"12x", b""] {
        bad.push(line_for(&[PREFIX, suffix].concat(), "0", "1", None));
    }
    let mut short_prefix = PREFIX.to_vec();
    short_prefix.pop();
    bad.push(line_for(
        &[short_prefix.as_slice(), b"12"].concat(),
        "0",
        "1",
        None,
    ));
    let mut different = PREFIX.to_vec();
    different[3] ^= 1;
    bad.push(line_for(
        &[different.as_slice(), b"12"].concat(),
        "0",
        "1",
        None,
    ));
    let key = [PREFIX, b"12"].concat();
    let mut two_spaces = b"VALUE ".to_vec();
    two_spaces.extend_from_slice(&key);
    two_spaces.extend_from_slice(b"  0 1\r\n");
    bad.push(two_spaces);
    bad.push(b"VALUE S:tenant-1:01J9ZQ4X8V3M2K7N5P6R1T0WAB:12 0 1\n".to_vec());
    bad.push(line_for(&key, "+0", "1", None));
    bad.push(line_for(&key, "0", "+1", None));
    bad.push(line_for(&key, "0", "1", Some("+1")));
    let mut non_utf8 = b"VALUE ".to_vec();
    non_utf8.extend_from_slice(PREFIX);
    non_utf8.extend_from_slice(b"\xff 0 1\r\n");
    bad.push(non_utf8);
    for line in bad {
        assert_eq!(
            scan_expected_prefixed_id(&line, PREFIX),
            None,
            "line {:?}",
            String::from_utf8_lossy(&line)
        );
        assert_fast_implies_full(&line);
    }
}

#[test]
fn expected_scan_is_complete() {
    let mut seed = 0x5eed_cafe_f00d_d15e;
    for _ in 0..200_000 {
        let id = xorshift64(&mut seed);
        let key = [PREFIX, &decimal(id)].concat();
        let mut line = line_for(&key, "0", "23", Some("9"));
        match xorshift64(&mut seed) % 3 {
            0 => {
                let at = xorshift64(&mut seed) as usize % line.len();
                line[at] ^= (xorshift64(&mut seed) as u8).max(1);
            }
            1 => {
                let at = xorshift64(&mut seed) as usize % (line.len() + 1);
                line.insert(at, xorshift64(&mut seed) as u8);
            }
            _ => {
                let at = xorshift64(&mut seed) as usize % line.len();
                line.remove(at);
            }
        }
        if let Some((full_key, _, size, _)) = scan_get_response_fields_raw(&line) {
            if let Some(suffix) = full_key.strip_prefix(PREFIX) {
                let mut canonical = None;
                let mut value = 0u64;
                let mut valid = !suffix.is_empty();
                for (index, &byte) in suffix.iter().enumerate() {
                    let digit = byte.wrapping_sub(b'0');
                    if digit > 9 || (index == 0 && byte == b'0' && suffix.len() > 1) {
                        valid = false;
                        break;
                    }
                    let Some(next) = value
                        .checked_mul(10)
                        .and_then(|value| value.checked_add(u64::from(digit)))
                    else {
                        valid = false;
                        break;
                    };
                    value = next;
                }
                if valid {
                    canonical = Some(value);
                }
                if let Some(id) = canonical {
                    let mut expected_key = PREFIX.to_vec();
                    expected_key.extend_from_slice(&decimal(id));
                    if full_key == expected_key.as_slice() {
                        assert_eq!(
                            scan_expected_prefixed_id(&line, PREFIX),
                            Some((id, full_key.len(), size)),
                            "line {:?}",
                            String::from_utf8_lossy(&line)
                        );
                    }
                }
            }
        }
        assert_fast_implies_full(&line);
    }
}

#[test]
fn push_decimal_matches_format() {
    let mut ids: Vec<u64> = (0..=10_000).collect();
    ids.extend([u64::MAX, u64::MAX - 1]);
    for k in 1..=19 {
        let power = 10u64.pow(k);
        ids.push(power);
        ids.push(power - 1);
    }
    for id in ids {
        assert_eq!(decimal(id), id.to_string().as_bytes(), "id {id}");
    }

    let mut expected_bytes = Vec::new();
    let mut expected_spans = Vec::new();
    for &id in &[0u64, 1, 9, 10, 99, 100, u64::MAX] {
        let start = u32::try_from(expected_bytes.len()).unwrap_or(u32::MAX);
        expected_bytes.extend_from_slice(PREFIX);
        let digits = id.to_string();
        expected_bytes.extend_from_slice(digits.as_bytes());
        let key_len = u32::try_from(PREFIX.len() + digits.len()).unwrap_or(u32::MAX);
        expected_spans.push((start, key_len));
    }
    assert_eq!(
        prefixed_id_keys(PREFIX, &[0, 1, 9, 10, 99, 100, u64::MAX]),
        (expected_bytes, expected_spans)
    );
}

fn raw_map(mut raw: RawMultiValues) -> HashMap<Vec<u8>, Vec<u8>> {
    raw.dedup_last_wins();
    raw.entries
        .iter()
        .map(|entry| (raw.key(entry).to_vec(), raw.value(entry).to_vec()))
        .collect()
}

#[test]
fn id_value_arena_to_raw_equals_old_push_sequence() {
    let mut seed = 0x1234_5678_9abc_def0;
    for _ in 0..1_000 {
        let mut arena = IdValueArena::default();
        let mut raw = RawMultiValues::default();
        let mut id = xorshift64(&mut seed) % 8;
        for _ in 0..xorshift64(&mut seed) % 20 {
            let value_len = xorshift64(&mut seed) as usize % 40;
            let value: Vec<u8> = (0..value_len)
                .map(|_| xorshift64(&mut seed) as u8)
                .collect();
            arena.push(id, &value);
            let mut key = PREFIX.to_vec();
            key.extend_from_slice(&decimal(id));
            raw.push(&key, &value);
            id += 1 + xorshift64(&mut seed) % 5;
        }
        let converted = arena.to_raw(PREFIX);
        assert_eq!(raw_map(converted), raw_map(raw));
    }
}

#[test]
fn prefixed_values_extend_matches_raw_extend() {
    let mut seed = 0x0bad_f00d_dead_beef;
    for _ in 0..1_000 {
        let make_ordered = |seed: &mut u64| {
            let mut arena = IdValueArena::default();
            let mut id = xorshift64(seed) % 8;
            for _ in 0..xorshift64(seed) % 10 {
                let value_len = xorshift64(seed) as usize % 30;
                let value: Vec<u8> = (0..value_len).map(|_| xorshift64(seed) as u8).collect();
                arena.push(id, &value);
                id += 1 + xorshift64(seed) % 5;
            }
            arena
        };
        let make_raw = |seed: &mut u64| {
            let mut raw = RawMultiValues::default();
            for _ in 0..xorshift64(seed) % 10 {
                let id = xorshift64(seed) % 15;
                let value_len = xorshift64(seed) as usize % 30;
                let value: Vec<u8> = (0..value_len).map(|_| xorshift64(seed) as u8).collect();
                let mut key = PREFIX.to_vec();
                key.extend_from_slice(&decimal(id));
                raw.push(&key, &value);
            }
            raw
        };
        let a = make_ordered(&mut seed);
        let b = make_ordered(&mut seed);
        let raw_a = make_raw(&mut seed);
        let raw_b = make_raw(&mut seed);

        let mut ordered = PrefixedIdValues::Ordered(a.clone());
        ordered.extend(PrefixedIdValues::Ordered(b.clone()), PREFIX);
        assert!(matches!(ordered, PrefixedIdValues::Ordered(_)));
        let mut expected = a.to_raw(PREFIX);
        expected.extend(b.to_raw(PREFIX));
        assert_eq!(raw_map(ordered.into_raw(PREFIX)), raw_map(expected));

        let mut mixed = PrefixedIdValues::Ordered(a.clone());
        mixed.extend(PrefixedIdValues::Raw(raw_b.clone()), PREFIX);
        assert!(matches!(mixed, PrefixedIdValues::Raw(_)));
        let mut expected = a.to_raw(PREFIX);
        expected.extend(raw_b);
        assert_eq!(raw_map(mixed.into_raw(PREFIX)), raw_map(expected));

        let mut mixed = PrefixedIdValues::Raw(raw_a.clone());
        mixed.extend(PrefixedIdValues::Ordered(b.clone()), PREFIX);
        let mut expected = raw_a;
        expected.extend(b.to_raw(PREFIX));
        assert_eq!(raw_map(mixed.into_raw(PREFIX)), raw_map(expected));
    }
}

struct Fake {
    addr: std::net::SocketAddr,
    requests: Arc<std::sync::Mutex<Vec<Vec<u8>>>>,
    accepts: Arc<AtomicUsize>,
    task: JoinHandle<()>,
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[derive(Clone, Copy)]
enum WritePlan {
    Whole,
    Chunks(usize),
    CloseAfter,
}

async fn spawn_fake(responder: Arc<Responder>, plan: WritePlan) -> Fake {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let accepts = Arc::new(AtomicUsize::new(0));
    let server_requests = Arc::clone(&requests);
    let server_accepts = Arc::clone(&accepts);
    let task = tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            server_accepts.fetch_add(1, Ordering::SeqCst);
            let requests = Arc::clone(&server_requests);
            let responder = Arc::clone(&responder);
            tokio::spawn(async move {
                let _ = socket.set_nodelay(true);
                let mut reader = tokio::io::BufReader::new(socket);
                let mut line = Vec::new();
                let mut call = 0usize;
                loop {
                    line.clear();
                    if reader.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    requests.lock().unwrap().push(line.clone());
                    let response = responder(&line, call);
                    call += 1;
                    let write_result = match plan {
                        WritePlan::Whole => reader.get_mut().write_all(&response).await,
                        WritePlan::Chunks(chunk) => {
                            let mut result = Ok(());
                            for part in response.chunks(chunk) {
                                result = reader.get_mut().write_all(part).await;
                                if result.is_err() {
                                    break;
                                }
                                let _ = reader.get_mut().flush().await;
                            }
                            result
                        }
                        WritePlan::CloseAfter => {
                            let result = reader.get_mut().write_all(&response).await;
                            let _ = reader.get_mut().shutdown().await;
                            result
                        }
                    };
                    if write_result.is_err() {
                        return;
                    }
                    let _ = reader.get_mut().flush().await;
                    if matches!(plan, WritePlan::CloseAfter) {
                        return;
                    }
                }
            });
        }
    });
    Fake {
        addr,
        requests,
        accepts,
        task,
    }
}

fn hit_response(line: &[u8], value_len: usize) -> Vec<u8> {
    let mut out = Vec::new();
    for key in String::from_utf8_lossy(line).trim_end().split(' ').skip(1) {
        out.extend_from_slice(format!("VALUE {key} 0 {value_len}\r\n").as_bytes());
        out.extend(std::iter::repeat_n(b'v', value_len));
        out.extend_from_slice(b"\r\n");
    }
    out.extend_from_slice(b"END\r\n");
    out
}

fn fixed(response: Vec<u8>) -> impl Fn(&[u8], usize) -> Vec<u8> + Send + Sync + 'static {
    move |_, _| response.clone()
}

fn requests(fake: &Fake) -> Vec<Vec<u8>> {
    fake.requests.lock().unwrap().clone()
}

fn assert_same_result(
    old: Result<RawMultiValues, MemcacheError>,
    new: Result<PrefixedIdValues, MemcacheError>,
    expected: &str,
) {
    match (old, new) {
        (Ok(mut old), Ok(new)) => {
            assert_eq!(
                match &new {
                    PrefixedIdValues::Ordered(_) => "Ordered",
                    PrefixedIdValues::Raw(_) => "Raw",
                },
                expected
            );
            old.dedup_last_wins();
            let mut new = new.into_raw(PREFIX);
            new.dedup_last_wins();
            let old_len = old.len();
            let new_len = new.len();
            assert_eq!(old_len, new_len);
            assert_eq!(old.value_bytes(), new.value_bytes());
            assert_eq!(raw_map(old), raw_map(new));
        }
        (Err(old), Err(new)) => {
            assert_eq!(expected, "Err", "expected error, got {new:?}");
            assert_eq!(std::mem::discriminant(&old), std::mem::discriminant(&new));
            assert_eq!(old.to_string(), new.to_string());
        }
        (old, new) => panic!("result mismatch: old={old:?} new={new:?}"),
    }
}

async fn run_pair(
    ids: &[u64],
    responder: impl Fn(&[u8], usize) -> Vec<u8> + Send + Sync + 'static,
    plan: WritePlan,
    expected: &str,
) {
    let responder: Arc<Responder> = Arc::new(responder);
    let old_fake = spawn_fake(Arc::clone(&responder), plan).await;
    let new_fake = spawn_fake(responder, plan).await;
    let old_client = client_for(old_fake.addr);
    let new_client = client_for(new_fake.addr);
    let ctx = CacheContext::background();
    let (key_bytes, key_spans) = prefixed_id_keys(PREFIX, ids);
    let old = old_client
        .get_multi_raw(&ctx, &key_bytes, &key_spans, &[])
        .await;
    let new = new_client
        .get_multi_prefixed_ids(&ctx, std::str::from_utf8(PREFIX).unwrap(), ids, &[])
        .await;
    assert_same_result(old, new, expected);
    let old = old_client
        .get_multi_raw(&ctx, &key_bytes, &key_spans, &[])
        .await;
    let new = new_client
        .get_multi_prefixed_ids(&ctx, std::str::from_utf8(PREFIX).unwrap(), ids, &[])
        .await;
    let second_expected = match &new {
        Ok(PrefixedIdValues::Ordered(_)) => "Ordered",
        Ok(PrefixedIdValues::Raw(_)) => "Raw",
        Err(_) => "Err",
    };
    assert_same_result(old, new, second_expected);
    assert_eq!(requests(&old_fake), requests(&new_fake));
    assert_eq!(
        old_fake.accepts.load(Ordering::SeqCst),
        new_fake.accepts.load(Ordering::SeqCst)
    );
    old_client.close();
    new_client.close();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_ordered_hits_and_misses() {
    let mut response = Vec::new();
    for id in 0..500u64 {
        if id % 5 != 0 {
            response.extend_from_slice(
                format!(
                    "VALUE {}{} 0 470\r\n",
                    std::str::from_utf8(PREFIX).unwrap(),
                    id
                )
                .as_bytes(),
            );
            response.extend(std::iter::repeat_n(b'v', 470));
            response.extend_from_slice(b"\r\n");
        }
    }
    response.extend_from_slice(b"END\r\n");
    run_pair(
        &(0..500).collect::<Vec<_>>(),
        fixed(response),
        WritePlan::Whole,
        "Ordered",
    )
    .await;

    let mut response = Vec::new();
    for id in 0..500u64 {
        if id % 5 != 0 {
            response.extend_from_slice(
                format!(
                    "VALUE {}{} 0 470\r\n",
                    std::str::from_utf8(PREFIX).unwrap(),
                    id
                )
                .as_bytes(),
            );
            response.extend(std::iter::repeat_n(b'v', 470));
            response.extend_from_slice(b"\r\n");
        }
    }
    response.extend_from_slice(b"END\r\n");
    run_pair(
        &(0..500).collect::<Vec<_>>(),
        fixed(response),
        WritePlan::Chunks(1),
        "Ordered",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_duplicate_out_of_order_and_foreign_fall_back_to_raw() {
    let p = std::str::from_utf8(PREFIX).unwrap();
    let mut duplicate = Vec::new();
    for (id, value) in [(0, "a"), (1, "f"), (2, "b"), (1, "l"), (3, "c")] {
        duplicate.extend_from_slice(format!("VALUE {p}{id} 0 1\r\n{value}\r\n").as_bytes());
    }
    duplicate.extend_from_slice(b"END\r\n");
    run_pair(&[0, 1, 2, 3], fixed(duplicate), WritePlan::Whole, "Raw").await;

    let swapped = format!("VALUE {p}2 0 1\r\nb\r\nVALUE {p}1 0 1\r\na\r\nEND\r\n").into_bytes();
    run_pair(&[1, 2], fixed(swapped), WritePlan::Whole, "Raw").await;

    let foreign_end =
        format!("VALUE {p}1 0 1\r\na\r\nVALUE foreign 0 1\r\nx\r\nEND\r\n").into_bytes();
    run_pair(&[1], fixed(foreign_end), WritePlan::Whole, "Raw").await;
    let foreign_start =
        format!("VALUE foreign 0 1\r\nx\r\nVALUE {p}1 0 1\r\na\r\nEND\r\n").into_bytes();
    run_pair(&[1], fixed(foreign_start), WritePlan::Whole, "Raw").await;

    let suffix = format!("VALUE {p}123 0 1\r\nc\r\nVALUE {p}12 0 1\r\nb\r\nEND\r\n").into_bytes();
    run_pair(&[12, 123], fixed(suffix), WritePlan::Whole, "Raw").await;
    let suffix = format!("VALUE {p}123 0 1\r\nc\r\nEND\r\n").into_bytes();
    run_pair(&[12], fixed(suffix), WritePlan::Whole, "Raw").await;

    let mut non_utf8 = format!("VALUE {p}1 0 1\r\na\r\n").into_bytes();
    non_utf8.extend_from_slice(b"VALUE \xff\xfe 0 1\r\nx\r\nEND\r\n");
    run_pair(&[1], fixed(non_utf8), WritePlan::Whole, "Raw").await;

    let non_canonical = format!("VALUE {p}012 0 1\r\nx\r\nEND\r\n").into_bytes();
    run_pair(&[12], fixed(non_canonical), WritePlan::Whole, "Raw").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_errors_release_and_straddle_match_raw() {
    let p = std::str::from_utf8(PREFIX).unwrap();
    let mut server_error = Vec::new();
    for id in 0..3 {
        server_error.extend_from_slice(format!("VALUE {p}{id} 0 1\r\nv\r\n").as_bytes());
    }
    server_error.extend_from_slice(b"SERVER_ERROR busy\r\n");
    let responder = move |_line: &[u8], call: usize| {
        if call == 0 {
            server_error.clone()
        } else {
            b"END\r\n".to_vec()
        }
    };
    run_pair(&[0, 1, 2, 3], responder, WritePlan::Whole, "Err").await;

    let malformed = format!("VALUE {p}0 0 abc\r\n").into_bytes();
    run_pair(&[0], fixed(malformed), WritePlan::Whole, "Err").await;

    let value = vec![b'x'; 200_000];
    let mut huge = format!("VALUE {p}0 0 {}\r\n", value.len()).into_bytes();
    huge.extend_from_slice(&value);
    huge.extend_from_slice(b"\r\nEND\r\n");
    run_pair(&[0], fixed(huge), WritePlan::Chunks(7_919), "Ordered").await;

    let bad_crlf = format!("VALUE {p}0 0 2\r\nhiXX").into_bytes();
    run_pair(&[0], fixed(bad_crlf), WritePlan::Whole, "Err").await;

    let eof = format!("VALUE {p}0 0 5\r\nab").into_bytes();
    run_pair(&[0], fixed(eof), WritePlan::CloseAfter, "Err").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_empty_malformed_long_and_unsorted_ids() {
    let p = std::str::from_utf8(PREFIX).unwrap();
    let fake = spawn_fake(Arc::new(fixed(b"END\r\n".to_vec())), WritePlan::Whole).await;
    let client = client_for(fake.addr);
    let values = client
        .get_multi_prefixed_ids(&CacheContext::background(), p, &[], &[])
        .await
        .unwrap();
    assert!(matches!(values, PrefixedIdValues::Ordered(values) if values.entries.is_empty()));
    assert_eq!(fake.accepts.load(Ordering::SeqCst), 0);
    client.close();

    let old_fake = spawn_fake(Arc::new(fixed(b"END\r\n".to_vec())), WritePlan::Whole).await;
    let new_fake = spawn_fake(Arc::new(fixed(b"END\r\n".to_vec())), WritePlan::Whole).await;
    let old_client = client_for(old_fake.addr);
    let new_client = client_for(new_fake.addr);
    let (key_bytes, key_spans) = prefixed_id_keys(PREFIX, &[1]);
    let old = old_client
        .get_multi_raw(&CacheContext::background(), &key_bytes, &key_spans, &[])
        .await;
    let new = new_client
        .get_multi_prefixed_ids(
            &CacheContext::background(),
            std::str::from_utf8(PREFIX).unwrap(),
            &[1],
            &[],
        )
        .await;
    assert_same_result(old, new, "Ordered");
    old_client.close();
    new_client.close();

    let bad_prefix = "S:ten ant:";
    let fake = spawn_fake(Arc::new(fixed(b"END\r\n".to_vec())), WritePlan::Whole).await;
    let client = client_for(fake.addr);
    let err = client
        .get_multi_prefixed_ids(&CacheContext::background(), bad_prefix, &[1], &[])
        .await
        .unwrap_err();
    assert_eq!(err, MemcacheError::MalformedKey);
    assert_eq!(fake.accepts.load(Ordering::SeqCst), 0);
    client.close();

    let long_prefix = "S:".to_string() + &"x".repeat(229);
    let fake = spawn_fake(Arc::new(fixed(b"END\r\n".to_vec())), WritePlan::Whole).await;
    let client = client_for(fake.addr);
    let err = client
        .get_multi_prefixed_ids(&CacheContext::background(), &long_prefix, &[u64::MAX], &[])
        .await
        .unwrap_err();
    assert_eq!(err, MemcacheError::MalformedKey);
    assert_eq!(fake.accepts.load(Ordering::SeqCst), 0);
    client.close();

    let make_response = |line: &[u8], _call: usize| hit_response(line, 3);
    run_pair(&[1, 2], make_response, WritePlan::Whole, "Ordered").await;
    // Long-prefix success must use the raw path as well.
    let make_long = {
        let long_prefix = long_prefix.clone();
        move |line: &[u8], _call: usize| {
            let mut response = Vec::new();
            for key in String::from_utf8_lossy(line).trim_end().split(' ').skip(1) {
                assert!(key.starts_with(&long_prefix));
                let value = b"ok";
                response.extend_from_slice(format!("VALUE {key} 0 {}\r\n", value.len()).as_bytes());
                response.extend_from_slice(value);
                response.extend_from_slice(b"\r\n");
            }
            response.extend_from_slice(b"END\r\n");
            response
        }
    };
    let old_fake = spawn_fake(Arc::new(make_long.clone()), WritePlan::Whole).await;
    let new_fake = spawn_fake(Arc::new(make_long), WritePlan::Whole).await;
    let old_client = client_for(old_fake.addr);
    let new_client = client_for(new_fake.addr);
    let (key_bytes, key_spans) = prefixed_id_keys(long_prefix.as_bytes(), &[1, 2]);
    let old = old_client
        .get_multi_raw(&CacheContext::background(), &key_bytes, &key_spans, &[])
        .await;
    let new = new_client
        .get_multi_prefixed_ids(&CacheContext::background(), &long_prefix, &[1, 2], &[])
        .await;
    assert_same_result(old, new, "Raw");
    assert_eq!(requests(&old_fake), requests(&new_fake));
    old_client.close();
    new_client.close();

    let duplicate_ids = format!("VALUE {p}5 0 1\r\nv\r\nEND\r\n").into_bytes();
    run_pair(&[5, 5], fixed(duplicate_ids), WritePlan::Whole, "Raw").await;
    let unsorted = hit_response(format!("gets {p}3 {p}1\r\n").as_bytes(), 2);
    run_pair(&[3, 1], fixed(unsorted), WritePlan::Whole, "Raw").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn wire_two_servers_keep_request_order_and_per_server_hits() {
    let make_response = |line: &[u8], _call: usize| hit_response(line, 12);
    let old_a = spawn_fake(Arc::new(make_response), WritePlan::Whole).await;
    let old_b = spawn_fake(Arc::new(make_response), WritePlan::Whole).await;
    let new_a = spawn_fake(Arc::new(make_response), WritePlan::Whole).await;
    let new_b = spawn_fake(Arc::new(make_response), WritePlan::Whole).await;
    let addrs = [old_a.addr.to_string(), old_b.addr.to_string()];
    let list = Arc::new(ServerList::new());
    list.set_servers(&addrs).unwrap();
    let old_client = Client::unstarted(list, 1);
    let addrs = [new_a.addr.to_string(), new_b.addr.to_string()];
    let list = Arc::new(ServerList::new());
    list.set_servers(&addrs).unwrap();
    let new_client = Client::unstarted(list, 1);

    let ids: Vec<u64> = (0..500).collect();
    let (key_bytes, key_spans) = prefixed_id_keys(PREFIX, &ids);
    let mut old = old_client
        .get_multi_raw(&CacheContext::background(), &key_bytes, &key_spans, &[])
        .await
        .unwrap();
    let mut new = new_client
        .get_multi_prefixed_ids(
            &CacheContext::background(),
            std::str::from_utf8(PREFIX).unwrap(),
            &ids,
            &[],
        )
        .await
        .unwrap();
    assert!(matches!(new, PrefixedIdValues::Ordered(_)));
    old.dedup_last_wins();
    new.dedup_last_wins();
    assert_eq!(raw_map(old), raw_map(new.into_raw(PREFIX)));
    assert_eq!(requests(&old_a), requests(&new_a));
    assert_eq!(requests(&old_b), requests(&new_b));
    let mut per_server = Vec::new();
    for request in requests(&new_a).into_iter().chain(requests(&new_b)) {
        let line = String::from_utf8(request).unwrap();
        let ids: Vec<u64> = line
            .trim_end()
            .split(' ')
            .skip(1)
            .map(|key| {
                key.strip_prefix(std::str::from_utf8(PREFIX).unwrap())
                    .unwrap()
                    .parse()
                    .unwrap()
            })
            .collect();
        assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
        per_server.extend(ids);
    }
    per_server.sort_unstable();
    assert_eq!(per_server, ids);
    old_client.close();
    new_client.close();
}
