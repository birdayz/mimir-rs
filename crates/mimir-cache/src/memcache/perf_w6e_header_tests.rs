//! Perf Wave 6E tests for the byte-level get response header scanner and the generic
//! `parse_get_response` callback.
//!
//! Ported from github.com/grafana/gomemcache/memcache/memcache.go (`scanGetResponseLine`,
//! `parseGetResponse`) and memcache_test.go; `strconv.ParseUint(s, 10, bits)` semantics from
//! Go `strconv/atoi.go`.

use super::*;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn ok(line: &str) -> (String, u32, usize, u64) {
    let (key, flags, size, cas) = scan_get_response_header(line.as_bytes())
        .unwrap_or_else(|e| panic!("{line:?} must parse, got {e:?}"));
    (key.to_string(), flags, size, cas)
}

fn rejected(line: &[u8]) {
    let err = scan_get_response_header(line).expect_err("line must be rejected");
    let want = format!(
        "memcache: unexpected line in get response: {:?}",
        String::from_utf8_lossy(line)
    );
    match err {
        MemcacheError::Other(msg) => assert_eq!(msg, want),
        other => panic!("unexpected error variant {other:?}"),
    }
}

/// The scanner this wave replaced (`str::from_utf8` + `cut` + `str::parse`), kept as a
/// differential reference. It accepted a leading `+`, which Go `strconv.ParseUint` rejects.
pub(super) fn reference_scan(line: &[u8]) -> Option<(String, u32, usize, u64)> {
    fn cut(s: &str) -> (&str, &str, bool) {
        match s.find(' ') {
            Some(i) => (&s[..i], &s[i + 1..], true),
            None => (s, "", false),
        }
    }
    if !line.starts_with(b"VALUE ") || !line.ends_with(b"\r\n") || line.len() < 8 {
        return None;
    }
    let s = std::str::from_utf8(&line[6..line.len() - 2]).ok()?;
    let (key, rest, found) = cut(s);
    if !found {
        return None;
    }
    let (flags, rest, found) = cut(rest);
    if !found {
        return None;
    }
    let flags = flags.parse::<u32>().ok()?;
    let (size, rest, found) = cut(rest);
    let size = size.parse::<u32>().ok()? as usize;
    if !found {
        return Some((key.to_string(), flags, size, 0));
    }
    Some((key.to_string(), flags, size, rest.parse::<u64>().ok()?))
}

#[test]
fn scan_header_valid_lines_with_and_without_cas() {
    assert_eq!(ok("VALUE foo 0 5\r\n"), ("foo".to_string(), 0, 5, 0));
    assert_eq!(ok("VALUE foo 7 5 42\r\n"), ("foo".to_string(), 7, 5, 42));
    assert_eq!(ok("VALUE  0 0\r\n"), (String::new(), 0, 0, 0));
    assert_eq!(ok("VALUE k 007 0010 0\r\n"), ("k".to_string(), 7, 10, 0));
    assert_eq!(
        ok("VALUE S:tenant-1:01J9ZQ4X8V3M2K7N5P6R1T0WAB:00000000000000000042 0 16000 99\r\n"),
        (
            "S:tenant-1:01J9ZQ4X8V3M2K7N5P6R1T0WAB:00000000000000000042".to_string(),
            0,
            16000,
            99
        )
    );
    assert_eq!(ok("VALUE ключ 1 2 3\r\n"), ("ключ".to_string(), 1, 2, 3));
}

#[test]
fn scan_header_max_values_and_overflow() {
    let max = format!("VALUE k {} {} {}\r\n", u32::MAX, u32::MAX, u64::MAX);
    assert_eq!(
        ok(&max),
        ("k".to_string(), u32::MAX, u32::MAX as usize, u64::MAX)
    );
    rejected(format!("VALUE k {} 1\r\n", u64::from(u32::MAX) + 1).as_bytes());
    rejected(format!("VALUE k 0 {}\r\n", u64::from(u32::MAX) + 1).as_bytes());
    rejected(format!("VALUE k 0 1 {}0\r\n", u64::MAX).as_bytes());
    rejected(b"VALUE k 0 1 18446744073709551616\r\n");
    rejected(format!("VALUE k 0 {}\r\n", usize::MAX - 1).as_bytes());
    rejected(b"VALUE k 0 99999999999999999999999999\r\n");
}

#[test]
fn scan_header_rejects_signs_and_non_digits_like_go_parse_uint() {
    for line in [
        "VALUE k +0 1\r\n",
        "VALUE k 0 +1\r\n",
        "VALUE k 0 1 +2\r\n",
        "VALUE k -1 1\r\n",
        "VALUE k 0 -1\r\n",
        "VALUE k 0 1 -2\r\n",
        "VALUE k 1_0 1\r\n",
        "VALUE k 0 0x10\r\n",
        "VALUE k 0 1a\r\n",
        "VALUE k 0 1 2a\r\n",
        "VALUE k 0 ١\r\n",
        "VALUE k 0 1.5\r\n",
    ] {
        rejected(line.as_bytes());
    }
}

#[test]
fn scan_header_rejects_missing_empty_and_extra_fields() {
    for line in [
        "VALUE k\r\n",
        "VALUE k 0\r\n",
        "VALUE k  5\r\n",
        "VALUE k 0 \r\n",
        "VALUE k 0 5 \r\n",
        "VALUE k 0 5 1 \r\n",
        "VALUE k 0 5 1 2\r\n",
        "VALUE k 0  5\r\n",
        "VALUE \r\n",
        "VALUE k 0 5\t\r\n",
        "VALUE k 0 5\r\r\n",
    ] {
        rejected(line.as_bytes());
    }
}

#[test]
fn scan_header_rejects_server_errors_truncation_and_bad_framing() {
    for line in [
        &b"SERVER_ERROR out of memory\r\n"[..],
        b"CLIENT_ERROR bad command line format\r\n",
        b"ERROR\r\n",
        b"END\r\n",
        b"VALUE k 0 5",
        b"VALUE k 0 5\n",
        b"VALUE k 0 5\r",
        b"VALUE",
        b"VALUE ",
        b"VALUE\r\n",
        b"VALUE \r",
        b"value k 0 5\r\n",
        b" VALUE k 0 5\r\n",
        b"",
    ] {
        rejected(line);
    }
}

#[test]
fn scan_header_rejects_invalid_utf8_keys() {
    rejected(b"VALUE \xff\xfe 0 5\r\n");
    rejected(b"VALUE k\xc3 0 5 1\r\n");
    rejected(b"VALUE \xed\xa0\x80 0 5\r\n");
}

#[test]
fn scan_header_matches_reference_scanner_on_generated_lines() {
    let fields: &[&[u8]] = &[
        b"",
        b"0",
        b"1",
        b"00",
        b"42",
        b"4294967295",
        b"4294967296",
        b"18446744073709551615",
        b"18446744073709551616",
        b"+1",
        b"-1",
        b"x",
        b"1 ",
        b" 1",
        b"\xff",
    ];
    let keys: &[&[u8]] = &[b"", b"k", b"a:b:c", b"\xc3\xa9", b"\xc3"];
    let mut checked = 0usize;
    for key in keys {
        for flags in fields {
            for size in fields {
                for cas in [None, Some(&b""[..]), Some(&b"7"[..]), Some(&b"+7"[..])]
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
                    let got = scan_get_response_header(&line)
                        .ok()
                        .map(|(k, f, s, c)| (k.to_string(), f, s, c));
                    let has_plus = line.windows(2).any(|w| w == b" +");
                    let want = if has_plus {
                        None
                    } else {
                        reference_scan(&line)
                    };
                    assert_eq!(got, want, "line {:?}", String::from_utf8_lossy(&line));
                    checked += 1;
                }
            }
        }
    }
    assert!(checked > 10_000, "{checked}");
}

struct RecordingAllocator {
    requests: Mutex<Vec<usize>>,
    puts: AtomicUsize,
}

impl Allocator for RecordingAllocator {
    fn get(&self, size: usize) -> Vec<u8> {
        self.requests.lock().push(size);
        Vec::with_capacity(size)
    }

    fn put(&self, _buf: Vec<u8>) {
        self.puts.fetch_add(1, Ordering::SeqCst);
    }
}

pub(super) async fn serve_once(resp: Vec<u8>) -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let resp = Arc::new(resp);
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let resp = Arc::clone(&resp);
            tokio::spawn(async move {
                let _ = socket.set_nodelay(true);
                let mut reader = tokio::io::BufReader::new(socket);
                let mut line = Vec::new();
                loop {
                    line.clear();
                    if reader.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    if reader.get_mut().write_all(&resp).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

pub(super) fn client_for(addr: std::net::SocketAddr) -> Client {
    let list = Arc::new(ServerList::new());
    list.set_servers(&[addr.to_string()]).unwrap();
    let mut client = Client::unstarted(list, 1);
    client.timeout = Duration::from_secs(5);
    client.max_idle_conns = 4;
    client
}

#[tokio::test]
async fn get_multi_value_pairs_returns_exact_values_and_requests_read_size() {
    let values: Vec<(String, Vec<u8>)> = (0..64)
        .map(|i| {
            let value: Vec<u8> = (0..(i * 7 + 1)).map(|j| (i * 31 + j) as u8).collect();
            (format!("key-{i}"), value)
        })
        .collect();
    let mut resp = Vec::new();
    for (i, (key, value)) in values.iter().enumerate() {
        if i % 2 == 0 {
            resp.extend_from_slice(format!("VALUE {key} {i} {}\r\n", value.len()).as_bytes());
        } else {
            resp.extend_from_slice(
                format!("VALUE {key} {i} {} {}\r\n", value.len(), i * 1000).as_bytes(),
            );
        }
        resp.extend_from_slice(value);
        resp.extend_from_slice(b"\r\n");
    }
    resp.extend_from_slice(b"END\r\n");
    let client = client_for(serve_once(resp).await);
    let alloc = Arc::new(RecordingAllocator {
        requests: Mutex::new(Vec::new()),
        puts: AtomicUsize::new(0),
    });
    let keys: Vec<String> = values.iter().map(|(k, _)| k.clone()).collect();
    let ctx = CacheContext::background();
    let got = client
        .get_multi_value_pairs(&ctx, &keys, &[with_allocator(alloc.clone())])
        .await
        .unwrap();
    assert_eq!(got, values);

    let requests = alloc.requests.lock().clone();
    assert_eq!(requests.len(), values.len());
    for (req, (_, value)) in requests.iter().zip(&values) {
        assert_eq!(
            *req,
            value.len() + 2,
            "allocation request for a {}-byte value",
            value.len()
        );
    }
    assert_eq!(alloc.puts.load(Ordering::SeqCst), 0);

    let items = client.get_multi(&ctx, &keys, &[]).await.unwrap();
    for (i, (key, value)) in values.iter().enumerate() {
        let item = &items[key];
        assert_eq!(&item.value, value);
        assert_eq!(item.flags, i as u32);
        assert_eq!(item.cas_id, if i % 2 == 0 { 0 } else { (i * 1000) as u64 });
    }
    client.close();
}

#[tokio::test]
async fn raw_server_error_is_consumed_so_the_same_pooled_connection_can_be_reused() {
    use tokio::io::AsyncBufReadExt;

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let accepts = Arc::new(AtomicUsize::new(0));
    let server_accepts = Arc::clone(&accepts);
    let server = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            server_accepts.fetch_add(1, Ordering::SeqCst);
            tokio::spawn(async move {
                let mut reader = tokio::io::BufReader::new(socket);
                let mut line = Vec::new();
                let mut call = 0usize;
                loop {
                    line.clear();
                    if reader.read_until(b'\n', &mut line).await.unwrap_or(0) == 0 {
                        return;
                    }
                    call += 1;
                    let response: &[u8] = match call {
                        1 => b"SERVER_ERROR busy\r\n",
                        2 => b"VALUE k 0 5\r\nvalue\r\nEND\r\n",
                        _ => return,
                    };
                    if reader.get_mut().write_all(response).await.is_err() {
                        return;
                    }
                }
            });
        }
    });

    let client = client_for(addr);
    let keys = vec![b"k".to_vec()];
    let mut key_bytes = Vec::new();
    let mut spans = Vec::new();
    for key in &keys {
        spans.push((key_bytes.len() as u32, key.len() as u32));
        key_bytes.extend_from_slice(key);
    }

    let err = client
        .get_multi_raw(&CacheContext::background(), &key_bytes, &spans, &[])
        .await
        .unwrap_err();
    assert!(
        matches!(&err, MemcacheError::ServerError(msg) if msg == ": busy"),
        "{err:?}"
    );

    let raw = client
        .get_multi_raw(&CacheContext::background(), &key_bytes, &spans, &[])
        .await
        .unwrap();
    assert_eq!(raw.entries.len(), 1);
    assert_eq!(raw.key(&raw.entries[0]), b"k");
    assert_eq!(raw.value(&raw.entries[0]), b"value");
    assert_eq!(accepts.load(Ordering::SeqCst), 1);
    client.close();
    server.abort();
}

#[tokio::test]
async fn raw_get_multi_reads_values_that_straddle_tcp_reads_across_64_kib() {
    let value: Vec<u8> = (0..200_000usize)
        .map(|i| (i.wrapping_mul(31) >> 3) as u8)
        .collect();
    let mut resp = Vec::new();
    resp.extend_from_slice(format!("VALUE k 0 {}\r\n", value.len()).as_bytes());
    resp.extend_from_slice(&value);
    resp.extend_from_slice(b"\r\nEND\r\n");

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = [0u8; 8];
        let mut read = 0usize;
        while read < request.len() {
            let n = tokio::io::AsyncReadExt::read(&mut socket, &mut request[read..])
                .await
                .unwrap();
            if n == 0 {
                return;
            }
            read += n;
        }
        for chunk in resp.chunks(7_919) {
            let _ = socket.write_all(chunk).await;
            let _ = socket.flush().await;
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    });

    let client = client_for(addr);
    let key_bytes = b"k".to_vec();
    let spans = [(0u32, 1u32)];
    let raw = client
        .get_multi_raw(&CacheContext::background(), &key_bytes, &spans, &[])
        .await
        .unwrap();
    assert_eq!(raw.entries.len(), 1);
    assert_eq!(raw.value(&raw.entries[0]), value);
    client.close();
    server.await.unwrap();
}

#[test]
fn raw_header_keeps_non_utf8_keys_instead_of_failing_the_batch() {
    let (key, flags, size, cas) = scan_get_response_fields_raw(b"VALUE \xff\xfe 0 5\r\n").unwrap();
    assert_eq!(key, b"\xff\xfe");
    assert_eq!((flags, size, cas), (0, 5, 0));
    assert!(scan_get_response_header(b"VALUE \xff\xfe 0 5\r\n").is_err());

    let (key, _, _, _) = scan_get_response_fields_raw(b"VALUE \xc3 0 5 1\r\n").unwrap();
    assert_eq!(key, b"\xc3");
    let (key, _, _, _) = scan_get_response_fields_raw(b"VALUE key 0 5\r\n").unwrap();
    assert_eq!(key, b"key");
}

#[test]
fn raw_multi_values_keep_last_duplicate_and_distinct_value_bytes() {
    let mut raw = RawMultiValues::default();
    raw.push(b"a", b"first");
    raw.push(b"b", b"b-value");
    raw.push(b"a", b"last");
    assert_eq!(raw.value_bytes(), 5 + 7 + 4);
    raw.dedup_last_wins();
    assert_eq!(raw.entries.len(), 2);
    let map: HashMap<&[u8], &[u8]> = raw
        .entries
        .iter()
        .map(|entry| (raw.key(entry), raw.value(entry)))
        .collect();
    assert_eq!(map[b"a".as_slice()], b"last");
    assert_eq!(map[b"b".as_slice()], b"b-value");
    assert_eq!(raw.value_bytes(), 4 + 7);
}

#[tokio::test]
async fn raw_get_multi_preserves_key_bytes_and_duplicate_records_without_utf8_failure() {
    let mut resp = Vec::new();
    resp.extend_from_slice(b"VALUE S:t:b:1 0 3\r\none\r\n");
    resp.extend_from_slice(b"VALUE S:t:b:1 0 3\r\ntwo\r\n");
    resp.extend_from_slice(b"VALUE \xff\xfe 0 3\r\nraw\r\n");
    resp.extend_from_slice(b"END\r\n");
    let client = client_for(serve_once(resp).await);
    let keys = [
        b"S:t:b:1".to_vec(),
        b"S:t:b:1".to_vec(),
        b"\xff\xfe".to_vec(),
    ];
    let mut key_bytes = Vec::new();
    let mut spans = Vec::new();
    for key in &keys {
        spans.push((key_bytes.len() as u32, key.len() as u32));
        key_bytes.extend_from_slice(key);
    }
    let mut raw = client
        .get_multi_raw(&CacheContext::background(), &key_bytes, &spans, &[])
        .await
        .unwrap();
    assert_eq!(raw.entries.len(), 3);
    assert_eq!(raw.key(&raw.entries[2]), b"\xff\xfe");
    raw.dedup_last_wins();
    assert_eq!(raw.entries.len(), 2);
    let mut seen = HashMap::new();
    for entry in &raw.entries {
        seen.insert(raw.key(entry).to_vec(), raw.value(entry).to_vec());
    }
    assert_eq!(seen[b"S:t:b:1".as_slice()], b"two");
    assert_eq!(seen[b"\xff\xfe".as_slice()], b"raw");
    client.close();
}

#[tokio::test]
async fn raw_path_matches_string_path_on_duplicate_and_foreign_responses() {
    let values = [
        ("S:t:b:1", "first"),
        ("S:t:b:2", "second"),
        ("S:t:b:1", "last"),
        ("foreign", "ignored"),
    ];
    let mut resp = Vec::new();
    for (key, value) in values {
        resp.extend_from_slice(format!("VALUE {key} 0 {}\r\n", value.len()).as_bytes());
        resp.extend_from_slice(value.as_bytes());
        resp.extend_from_slice(b"\r\n");
    }
    resp.extend_from_slice(b"END\r\n");

    let client = client_for(serve_once(resp.clone()).await);
    let keys = vec![
        "S:t:b:1".to_string(),
        "S:t:b:2".to_string(),
        "S:t:b:1".to_string(),
    ];
    let string_pairs = client
        .get_multi_value_pairs(&CacheContext::background(), &keys, &[])
        .await
        .unwrap();
    client.close();

    let client = client_for(serve_once(resp).await);
    let mut key_bytes = Vec::new();
    let mut spans = Vec::new();
    for key in &keys {
        spans.push((key_bytes.len() as u32, key.len() as u32));
        key_bytes.extend_from_slice(key.as_bytes());
    }
    let mut raw = client
        .get_multi_raw(&CacheContext::background(), &key_bytes, &spans, &[])
        .await
        .unwrap();
    client.close();
    raw.dedup_last_wins();

    let expected: HashMap<Vec<u8>, Vec<u8>> = string_pairs
        .iter()
        .map(|(key, value)| (key.as_bytes().to_vec(), value.clone()))
        .collect();
    assert_eq!(raw.entries.len(), expected.len());
    for entry in &raw.entries {
        assert_eq!(
            raw.value(entry),
            expected[raw.key(entry)].as_slice(),
            "key {:?}",
            String::from_utf8_lossy(raw.key(entry))
        );
    }
}

#[tokio::test]
async fn get_rejects_value_not_followed_by_crlf_and_surfaces_server_errors() {
    let client = client_for(serve_once(b"VALUE k 0 2\r\nhiXX".to_vec()).await);
    let err = client.get("k", &[]).await.unwrap_err();
    assert!(
        matches!(&err, MemcacheError::Other(m) if m == "memcache: corrupt get result: line is not followed by CRLF"),
        "{err:?}"
    );
    client.close();

    let client = client_for(serve_once(b"SERVER_ERROR out of memory\r\n".to_vec()).await);
    let err = client.get("k", &[]).await.unwrap_err();
    assert!(
        matches!(&err, MemcacheError::ServerError(m) if m.contains("out of memory")),
        "{err:?}"
    );
    client.close();

    let client = client_for(serve_once(b"VALUE k 0 +2\r\nhi\r\nEND\r\n".to_vec()).await);
    let err = client.get("k", &[]).await.unwrap_err();
    assert!(
        matches!(&err, MemcacheError::Other(m) if m == "memcache: unexpected line in get response: \"VALUE k 0 +2\\r\\n\""),
        "{err:?}"
    );
    client.close();
}
