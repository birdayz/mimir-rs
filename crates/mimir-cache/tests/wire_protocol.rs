//! Mock TCP Memcached server integration tests verifying full wire protocol
//! round-trips (get/gets/set/add/cas/delete/incr/decr/touch/flush_all), batched
//! gets, compression and jump-hash server selection.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use mimir_cache::compression::{decode_value, encode_value, Codec};
use mimir_cache::memcache::{Item, MemcacheClient, MemcacheError, ServerList, ServerSelector};
use mimir_cache::memcached_server_selector::MemcachedJumpHashSelector;
use parking_lot::Mutex;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

#[derive(Clone, Debug)]
struct Entry {
    value: Vec<u8>,
    flags: u32,
    expiration: i32,
    cas: u64,
}

#[derive(Default)]
struct Store {
    entries: HashMap<String, Entry>,
    next_cas: u64,
}

impl Store {
    fn get(&self, key: &str) -> Option<Entry> {
        self.entries.get(key).cloned()
    }

    fn insert(&mut self, key: String, value: Vec<u8>, flags: u32, expiration: i32) -> u64 {
        self.next_cas += 1;
        let cas = self.next_cas;
        self.entries.insert(
            key,
            Entry {
                value,
                flags,
                expiration,
                cas,
            },
        );
        cas
    }

    fn remove(&mut self, key: &str) -> bool {
        self.entries.remove(key).is_some()
    }

    fn flush(&mut self) {
        self.entries.clear();
    }
}

async fn serve_conn(mut socket: TcpStream, store: Arc<Mutex<Store>>) {
    let (read, mut write) = socket.split();
    let mut reader = BufReader::new(read);
    loop {
        let mut line = Vec::new();
        let read = match reader.read_until(b'\n', &mut line).await {
            Ok(0) | Err(_) => return,
            Ok(read) => read,
        };
        let _ = read;
        let line = String::from_utf8_lossy(&line).trim_end().to_string();
        let parts: Vec<&str> = line.split(' ').collect();
        let command = parts[0];
        match command {
            "get" | "gets" => {
                let wants_cas = command == "gets";
                let mut response = Vec::new();
                {
                    let store = store.lock();
                    for key in &parts[1..] {
                        if let Some(entry) = store.get(key) {
                            if wants_cas {
                                let header = format!(
                                    "VALUE {} {} {} {}\r\n",
                                    key,
                                    entry.flags,
                                    entry.value.len(),
                                    entry.cas
                                );
                                response.extend_from_slice(header.as_bytes());
                            } else {
                                let header = format!(
                                    "VALUE {} {} {}\r\n",
                                    key,
                                    entry.flags,
                                    entry.value.len()
                                );
                                response.extend_from_slice(header.as_bytes());
                            }
                            response.extend_from_slice(&entry.value);
                            response.extend_from_slice(b"\r\n");
                        }
                    }
                }
                response.extend_from_slice(b"END\r\n");
                let _ = write.write_all(&response).await;
            }
            "set" | "add" | "replace" | "append" | "prepend" | "cas" => {
                let key = parts[1].to_string();
                let flags: u32 = parts[2].parse().unwrap_or(0);
                let expiration: i32 = parts[3].parse().unwrap_or(0);
                let bytes: usize = parts[4].parse().unwrap_or(0);
                let cas_token: Option<u64> = if command == "cas" {
                    parts.get(5).and_then(|v| v.parse().ok())
                } else {
                    None
                };
                let mut value = vec![0u8; bytes];
                if reader.read_exact(&mut value).await.is_err() {
                    return;
                }
                let mut crlf = [0u8; 2];
                if reader.read_exact(&mut crlf).await.is_err() {
                    return;
                }
                let response = {
                    let mut store = store.lock();
                    match command {
                        "set" => {
                            store.insert(key, value, flags, expiration);
                            "STORED\r\n".to_string()
                        }
                        "add" => {
                            if store.entries.contains_key(&key) {
                                "NOT_STORED\r\n".to_string()
                            } else {
                                store.insert(key, value, flags, expiration);
                                "STORED\r\n".to_string()
                            }
                        }
                        "replace" => {
                            if store.entries.contains_key(&key) {
                                store.insert(key, value, flags, expiration);
                                "STORED\r\n".to_string()
                            } else {
                                "NOT_STORED\r\n".to_string()
                            }
                        }
                        "cas" => match store.entries.get(&key) {
                            None => "NOT_FOUND\r\n".to_string(),
                            Some(existing) if Some(existing.cas) != cas_token => {
                                "EXISTS\r\n".to_string()
                            }
                            Some(_) => {
                                store.insert(key, value, flags, expiration);
                                "STORED\r\n".to_string()
                            }
                        },
                        _ => "ERROR\r\n".to_string(),
                    }
                };
                let _ = write.write_all(response.as_bytes()).await;
            }
            "delete" => {
                let key = parts[1];
                let removed = store.lock().remove(key);
                let _ = write
                    .write_all(if removed {
                        b"DELETED\r\n"
                    } else {
                        b"NOT_FOUND\r\n"
                    })
                    .await;
            }
            "incr" | "decr" => {
                let key = parts[1];
                let delta: u64 = parts[2].parse().unwrap_or(0);
                let response = {
                    let mut store = store.lock();
                    match store.entries.get_mut(key) {
                        None => b"NOT_FOUND\r\n".to_vec(),
                        Some(entry) => {
                            let mut current: u64 =
                                String::from_utf8_lossy(&entry.value).parse().unwrap_or(0);
                            if command == "incr" {
                                current = current.wrapping_add(delta);
                            } else {
                                current = current.saturating_sub(delta);
                            }
                            entry.value = current.to_string().into_bytes();
                            format!("{current}\r\n").into_bytes()
                        }
                    }
                };
                let _ = write.write_all(&response).await;
            }
            "touch" => {
                let key = parts[1];
                let expiration: i32 = parts[2].parse().unwrap_or(0);
                let response = {
                    let mut store = store.lock();
                    match store.entries.get_mut(key) {
                        None => b"NOT_FOUND\r\n".to_vec(),
                        Some(entry) => {
                            entry.expiration = expiration;
                            b"TOUCHED\r\n".to_vec()
                        }
                    }
                };
                let _ = write.write_all(&response).await;
            }
            "flush_all" => {
                store.lock().flush();
                let _ = write.write_all(b"OK\r\n").await;
            }
            "version" => {
                let _ = write.write_all(b"VERSION 1.6.0\r\n").await;
            }
            _ => {
                let _ = write.write_all(b"ERROR\r\n").await;
            }
        }
        let _ = write.flush().await;
    }
}

async fn start_server() -> (SocketAddr, Arc<Mutex<Store>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let store = Arc::new(Mutex::new(Store::default()));
    let server_store = Arc::clone(&store);
    tokio::spawn(async move {
        loop {
            let (socket, _) = match listener.accept().await {
                Ok(pair) => pair,
                Err(_) => return,
            };
            let store = Arc::clone(&server_store);
            tokio::spawn(async move {
                serve_conn(socket, store).await;
            });
        }
    });
    (addr, store)
}

fn server_list(addr: SocketAddr) -> Arc<ServerList> {
    let list = Arc::new(ServerList::new());
    list.set_servers(&[addr.to_string()]).unwrap();
    list
}

async fn connect_with_retry(addr: SocketAddr) -> Arc<MemcacheClient> {
    let mut last_err = None;
    for _ in 0..50 {
        let client = MemcacheClient::new_from_selector(server_list(addr));
        match client
            .set(&Item {
                key: "__probe".to_string(),
                value: b"1".to_vec(),
                ..Item::default()
            })
            .await
        {
            Ok(()) => return client,
            Err(err) => {
                last_err = Some(err);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    }
    panic!("server did not become ready: {last_err:?}");
}

// Upstream: github.com/grafana/gomemcache/memcache/memcache_test.go::testWithClient
#[tokio::test]
async fn wire_protocol_round_trips() {
    let (addr, store) = start_server().await;
    let client = connect_with_retry(addr).await;

    client
        .set(&Item {
            key: "foo".to_string(),
            value: b"bar".to_vec(),
            expiration: 60,
            ..Item::default()
        })
        .await
        .unwrap();
    let got = client.get("foo", &[]).await.unwrap();
    assert_eq!(b"bar".to_vec(), got.value);

    let multi = client
        .get_multi(
            &mimir_cache::CacheContext::background(),
            &["foo".to_string(), "missing".to_string()],
            &[],
        )
        .await
        .unwrap();
    assert_eq!(1, multi.len());
    assert_ne!(0, multi["foo"].cas_id);

    assert!(client
        .add(&Item {
            key: "foo".to_string(),
            value: b"baz".to_vec(),
            ..Item::default()
        })
        .await
        .is_err());
    client
        .add(&Item {
            key: "new".to_string(),
            value: b"value".to_vec(),
            ..Item::default()
        })
        .await
        .unwrap();

    let item = client.get("new", &[]).await.unwrap();
    client
        .compare_and_swap(&Item {
            key: "new".to_string(),
            value: b"updated".to_vec(),
            cas_id: item.cas_id,
            ..Item::default()
        })
        .await
        .unwrap();
    assert_eq!(
        b"updated".to_vec(),
        client.get("new", &[]).await.unwrap().value
    );
    let err = client
        .compare_and_swap(&Item {
            key: "new".to_string(),
            value: b"stale".to_vec(),
            cas_id: item.cas_id,
            ..Item::default()
        })
        .await
        .unwrap_err();
    assert!(err.is(&MemcacheError::CASConflict));

    client.delete("new").await.unwrap();
    assert!(client.get("new", &[]).await.is_err());

    client
        .set(&Item {
            key: "counter".to_string(),
            value: b"2".to_vec(),
            ..Item::default()
        })
        .await
        .unwrap();
    assert_eq!(3, client.increment("counter", 1).await.unwrap());
    assert_eq!(1, client.decrement("counter", 2).await.unwrap());
    assert_eq!(0, client.decrement("counter", 10).await.unwrap());

    client.touch("counter", 20).await.unwrap();
    assert_eq!(20, store.lock().entries["counter"].expiration);

    let keys: Vec<String> = (0..20).map(|i| format!("batch-{i}")).collect();
    for key in &keys {
        client
            .set(&Item {
                key: key.clone(),
                value: key.as_bytes().to_vec(),
                ..Item::default()
            })
            .await
            .unwrap();
    }
    let multi = client
        .get_multi(&mimir_cache::CacheContext::background(), &keys, &[])
        .await
        .unwrap();
    assert_eq!(keys.len(), multi.len());

    client.flush_all().await.unwrap();
    assert!(client.get("foo", &[]).await.is_err());

    client.close();
    client.close();
}

// Upstream: github.com/grafana/dskit/cache/jump_hash.go::jumpHash
#[test]
fn jump_hash_is_stable_and_in_range() {
    for key in 0..1000u64 {
        let first = mimir_cache::jump_hash(key, 17);
        let second = mimir_cache::jump_hash(key, 17);
        assert_eq!(first, second);
        assert!((0..17).contains(&first));
    }
    let mut moved = 0;
    for key in 0..1000u64 {
        if mimir_cache::jump_hash(key, 17) != mimir_cache::jump_hash(key, 16) {
            moved += 1;
        }
    }
    assert!(moved < 300);
}

// Upstream: github.com/grafana/dskit/cache/memcached_server_selector.go::MemcachedJumpHashSelector
#[test]
fn jump_hash_selector_uses_natural_order() {
    let selector = MemcachedJumpHashSelector::new();
    selector
        .set_servers(&[
            "127.0.0.1:11212".to_string(),
            "127.0.0.1:11211".to_string(),
            "127.0.0.1:11213".to_string(),
        ])
        .unwrap();
    let addrs = selector.addrs();
    assert_eq!(
        vec![
            "127.0.0.1:11211".to_string(),
            "127.0.0.1:11212".to_string(),
            "127.0.0.1:11213".to_string(),
        ],
        addrs.iter().map(|a| a.as_string()).collect::<Vec<_>>()
    );
    let picked = selector.pick_server("some-key").unwrap();
    assert!(addrs.iter().any(|a| a.as_string() == picked.as_string()));
}

// Upstream: github.com/grafana/dskit/cache/compression.go::SnappyCache
#[test]
fn compression_round_trips_all_codecs() {
    let value = b"the quick brown fox jumps over the lazy dog".repeat(8);
    for codec in [Codec::None, Codec::Snappy, Codec::S2, Codec::Zstd] {
        let encoded = encode_value(codec, &value);
        let decoded = decode_value(&encoded).unwrap();
        assert_eq!(value, decoded);
    }
}
