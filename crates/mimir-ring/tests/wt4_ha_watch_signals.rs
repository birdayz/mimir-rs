//! Session signals of `KvClient::watch_prefix_ready` that the HA tracker's supervised watch relies
//! on: removals are delivered, and a store switch ends the session. Plain `watch_prefix` keeps
//! dskit's behaviour of neither.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use mimir_common::services::ServiceContext;
use mimir_config::ingester::MultiKVConfig;
use mimir_config::GoDuration;
use mimir_ring::kv::etcd::EtcdKv;
use mimir_ring::kv::inmemory::InMemoryKv;
use mimir_ring::kv::multi::{MultiKv, NamedKvClient};
use mimir_ring::kv::{is_key_deleted, CasOutcome, Codec, KvClient, StringCodec};

fn codec() -> Arc<dyn Codec> {
    Arc::new(StringCodec)
}

async fn put(kv: &dyn KvClient, key: &str, value: &str) {
    let value = value.to_string();
    kv.cas(key, Box::new(move |_| Ok(CasOutcome::Update(Box::new(value.clone())))))
        .await
        .unwrap();
}

async fn until(what: &str, cond: impl Fn() -> bool) {
    for _ in 0..500 {
        if cond() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("timed out waiting for {what}");
}

/// Runs a prefix watch (supervised or plain) and counts the removals it reports.
fn watch(
    kv: Arc<dyn KvClient>,
    supervised: bool,
    ctx: ServiceContext,
) -> (Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let deleted = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&deleted);
    let f: mimir_ring::kv::WatchPrefixFn = Box::new(move |_, v| {
        if is_key_deleted(v.as_ref()) {
            counter.fetch_add(1, Ordering::SeqCst);
        }
        true
    });
    let handle = tokio::spawn(async move {
        if supervised {
            kv.watch_prefix_ready("p/", ctx, Box::new(|| {}), f).await;
        } else {
            kv.watch_prefix("p/", ctx, f).await;
        }
    });
    (deleted, handle)
}

#[tokio::test]
async fn removals_reach_supervised_watches_only() {
    let (etcd, mock) = EtcdKv::new_in_memory_client(codec());
    let inmemory = Arc::new(InMemoryKv::new(codec()));
    let etcd = Arc::new(etcd);
    for (name, kv) in [
        ("inmemory", Arc::clone(&inmemory) as Arc<dyn KvClient>),
        ("etcd", Arc::clone(&etcd) as Arc<dyn KvClient>),
    ] {
        put(kv.as_ref(), "p/a", "1").await;
        put(kv.as_ref(), "p/b", "1").await;
        let ctx = ServiceContext::background();
        let (supervised_deleted, supervised) = watch(Arc::clone(&kv), true, ctx.clone());
        let (plain_deleted, plain) = watch(Arc::clone(&kv), false, ctx.clone());
        tokio::time::sleep(Duration::from_millis(100)).await;

        if name == "etcd" {
            mock.delete("p/a", false);
        } else {
            kv.delete("p/a").await.unwrap();
        }
        until(&format!("{name}: removal delivered"), || {
            supervised_deleted.load(Ordering::SeqCst) == 1
        })
        .await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(0, plain_deleted.load(Ordering::SeqCst), "{name}: plain watch");

        ctx.cancel();
        supervised.await.unwrap();
        plain.await.unwrap();
    }
}

#[tokio::test]
async fn primary_switch_ends_supervised_watches_only() {
    let multi = MultiKv::with_registerer_and_options(
        MultiKVConfig {
            primary: "one".to_string(),
            secondary: "two".to_string(),
            mirror_enabled: false,
            mirror_timeout: GoDuration::from_secs(1),
        },
        vec![
            NamedKvClient {
                name: "one".to_string(),
                client: Arc::new(InMemoryKv::new(codec())),
            },
            NamedKvClient {
                name: "two".to_string(),
                client: Arc::new(InMemoryKv::new(codec())),
            },
        ],
        Some(codec()),
        None,
        None,
    );
    let ctx = ServiceContext::background();
    let (_, supervised) = watch(Arc::clone(&multi) as Arc<dyn KvClient>, true, ctx.clone());
    let (_, plain) = watch(Arc::clone(&multi) as Arc<dyn KvClient>, false, ctx.clone());
    tokio::time::sleep(Duration::from_millis(100)).await;

    assert!(multi.set_new_primary_client("two").unwrap());
    tokio::time::timeout(Duration::from_secs(5), supervised)
        .await
        .expect("a supervised watch must end on a primary switch so its caller resnapshots")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!plain.is_finished(), "a plain watch follows the new primary");

    ctx.cancel();
    plain.await.unwrap();
}
