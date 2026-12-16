//! Wiring regression tests for the ruler target: they run the production module builder, router
//! and rule store rather than the predicates behind them.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use mimir_common::logging::Logger;
use mimir_config::{LimitsConfig, MimirConfig, NameValidationScheme, Overrides};
use mimir_ruler::manager::RulesLimits;
use prometheus::Registry;
use tower::ServiceExt as _;

use super::*;
use crate::targets_runtime::{build, WaveConfig};

struct NopLogger;
impl Logger for NopLogger {
    fn log(&self, _level: mimir_common::logging::LogLevel, _kvs: &[(&str, &str)]) {}
}

fn cfg_from_yaml(yaml: &str) -> MimirConfig {
    let mut cfg = MimirConfig::default();
    cfg.load_config_from_bytes(yaml.as_bytes(), false).unwrap();
    cfg
}

fn ruler_yaml(dir: &std::path::Path, remote_query: bool, remote_write: bool, write_enabled: bool) -> String {
    let mut ruler = format!(
        "  enable_api: true
  rule_path: {}
  rule_evaluation_write_enabled: {write_enabled}
  ring:
    instance_id: \"\"
    instance_addr: \"\"
    kvstore:
      store: inmemory
",
        dir.join("mapped").display()
    );
    if remote_query {
        ruler.push_str("  query_frontend:\n    address: query-frontend:9095\n");
    }
    if remote_write {
        ruler.push_str("  distributor:\n    address: distributor:9095\n");
    }
    format!(
        "target: ruler
ruler:
{ruler}ruler_storage:
  backend: filesystem
  filesystem:
    dir: {}
blocks_storage:
  backend: filesystem
  filesystem:
    dir: {}
  bucket_store:
    sync_dir: {}
  tsdb:
    dir: {}
store_gateway:
  sharding_ring:
    kvstore:
      store: inmemory
ingester:
  ring:
    kvstore:
      store: inmemory
",
        dir.join("storage").display(),
        dir.join("blocks").display(),
        dir.join("sync").display(),
        dir.join("tsdb").display()
    )
}

async fn build_ruler(cfg: &MimirConfig) -> anyhow::Result<crate::targets_runtime::WaveTargets> {
    build_ruler_with_ring(cfg, None).await
}

fn in_memory_ingester_ring(cfg: &MimirConfig) -> Arc<mimir_ring::ring::Ring> {
    let kv = mimir_ring::kv::build_kv_client_with_multi_config_provider(
        &cfg.ingester.ring.kvstore,
        mimir_ring::ring::model::ring_desc_codec(),
        None,
        None::<&mimir_ring::kv::Registerer>,
        None,
    )
    .unwrap();
    mimir_ring::ring::Ring::with_store_and_strategy(
        mimir_ring::ring::RingSettings::try_from_config(&cfg.ingester.ring).unwrap(),
        "ingester",
        "ring",
        kv,
        Arc::new(mimir_ring::ring::replication_strategy::DefaultReplicationStrategy),
        None,
    )
    .unwrap()
}

async fn build_ruler_with_ring(
    cfg: &MimirConfig,
    ingester_ring: Option<Arc<mimir_ring::ring::Ring>>,
) -> anyhow::Result<crate::targets_runtime::WaveTargets> {
    let registry = Registry::new();
    let logger: Arc<dyn Logger> = Arc::new(NopLogger);
    build(WaveConfig {
        cfg,
        overrides: Overrides::new(LimitsConfig::default()),
        runtime_config: None,
        memberlist: None,
        ingester_ring,
        ingester_partition_ring: None,
        ingester_partition_ring_watchers: None,
        registry: &registry,
        logger,
        grpc_port: 9095,
        ingester_cost_attribution: false,
    })
    .await
}

fn service_names(targets: &crate::targets_runtime::WaveTargets) -> Vec<String> {
    let ruler = targets.ruler.as_ref().expect("ruler module");
    let mut names = vec![MODULE_NAME.to_string()];
    names.extend(ruler.extra_services.iter().map(|(name, _)| name.clone()));
    if targets.distributor.is_some() {
        names.push("distributor".to_string());
    }
    names
}

// Go `rulerDeps` (pkg/mimir/modules.go): a ruler with a remote query-frontend and a remote
// distributor depends on neither the distributor service, the ingester rings nor the
// store-queryable.
#[tokio::test]
async fn remote_query_frontend_and_distributor_ruler_starts_only_the_ruler() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg_from_yaml(&ruler_yaml(dir.path(), true, true, true));
    assert!(!crate::app::needs_ingester_rings(&cfg));
    let targets = build_ruler(&cfg).await.unwrap_or_else(|e| panic!("{e:#}"));
    assert!(targets.distributor.is_none());
    assert!(targets.querier.is_none());
    assert_eq!(service_names(&targets), vec![MODULE_NAME.to_string()]);
}

// A remote query-frontend with local rule-evaluation writes still needs the distributor, hence the
// ingester ring; building without it fails exactly where Go's module graph would require it.
#[tokio::test]
async fn remote_query_frontend_with_local_writes_requires_the_distributor() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg_from_yaml(&ruler_yaml(dir.path(), true, false, true));
    assert!(crate::app::needs_ingester_rings(&cfg));
    let err = build_ruler(&cfg).await.err().expect("distributor required");
    assert!(
        err.to_string().contains("distributor requires the ingester ring"),
        "{err:#}"
    );
}

#[tokio::test]
async fn remote_query_frontend_without_writes_starts_only_the_ruler() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg_from_yaml(&ruler_yaml(dir.path(), true, false, false));
    assert!(!crate::app::needs_ingester_rings(&cfg));
    let targets = build_ruler(&cfg).await.unwrap_or_else(|e| panic!("{e:#}"));
    assert!(targets.distributor.is_none());
    assert_eq!(service_names(&targets), vec![MODULE_NAME.to_string()]);
}

#[tokio::test]
async fn local_query_ruler_requires_distributor_and_store_queryable() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = cfg_from_yaml(&ruler_yaml(dir.path(), false, false, true));
    assert!(crate::app::needs_ingester_rings(&cfg));
    assert!(ruler_needs_store_queryable(&cfg));
    let err = build_ruler(&cfg).await.err().expect("distributor required");
    assert!(
        err.to_string().contains("distributor requires the ingester ring"),
        "{err:#}"
    );

    let targets = build_ruler_with_ring(&cfg, Some(in_memory_ingester_ring(&cfg)))
        .await
        .unwrap_or_else(|e| panic!("{e:#}"));
    assert!(targets.distributor.is_some());
    assert!(targets.querier.is_none());
    let names = service_names(&targets);
    assert!(names.contains(&"store-queryable".to_string()), "{names:?}");
    assert!(names.contains(&"distributor".to_string()), "{names:?}");
}

async fn remote_ruler_router(dir: &std::path::Path) -> axum::Router {
    let cfg = cfg_from_yaml(&ruler_yaml(dir, true, true, true));
    let mut targets = build_ruler(&cfg).await.unwrap_or_else(|e| panic!("{e:#}"));
    let module = targets.ruler.take().expect("ruler module");
    module.ruler.start();
    router(&module, true)
}

async fn send(
    app: &axum::Router,
    method: &str,
    uri: &str,
    org: Option<&str>,
    accept_encoding: Option<&str>,
    body: String,
) -> axum::response::Response {
    let mut req = Request::builder().method(method).uri(uri);
    if let Some(org) = org {
        req = req.header("X-Scope-OrgID", org);
    }
    if let Some(enc) = accept_encoding {
        req = req.header(header::ACCEPT_ENCODING, enc);
    }
    app.clone()
        .oneshot(req.body(Body::from(body)).unwrap())
        .await
        .unwrap()
}

fn vary(resp: &axum::response::Response) -> Vec<String> {
    resp.headers()
        .get_all(header::VARY)
        .iter()
        .map(|v| v.to_str().unwrap().to_string())
        .collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ruler_routes_reject_missing_org_with_401_and_unmatched_routes_keep_their_status() {
    let dir = tempfile::tempdir().unwrap();
    let app = remote_ruler_router(dir.path()).await;

    for uri in [
        "/prometheus/api/v1/rules",
        "/prometheus/api/v1/alerts",
        "/prometheus/config/v1/rules",
        "/prometheus/config/v1/rules/ns",
        "/prometheus/config/v1/rules/ns/group",
    ] {
        for org in [None, Some("")] {
            let resp = send(&app, "GET", uri, org, None, String::new()).await;
            assert_eq!(resp.status(), StatusCode::UNAUTHORIZED, "{uri} org={org:?}");
            assert_eq!(
                resp.headers().get(header::CONTENT_TYPE).unwrap(),
                "text/plain; charset=utf-8",
                "{uri}"
            );
            assert!(vary(&resp).iter().any(|v| v.contains("Accept-Encoding")), "{uri}");
            let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
            assert_eq!(&body[..], b"no org id\n", "{uri}");
        }
    }

    // Authentication only applies once a route and method matched.
    let resp = send(&app, "PUT", "/prometheus/config/v1/rules/ns", None, None, String::new()).await;
    assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
    let resp = send(&app, "GET", "/prometheus/config/v1/rules/a/b/c", None, None, String::new()).await;
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    let resp = send(&app, "POST", "/prometheus/api/v1/rules", None, None, String::new()).await;
    assert_eq!(resp.status(), StatusCode::METHOD_NOT_ALLOWED);
}

// Unmatched config routes answer 404/405 without ever polling the request body.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unmatched_config_requests_do_not_read_an_unbounded_body() {
    let dir = tempfile::tempdir().unwrap();
    let app = remote_ruler_router(dir.path()).await;

    for (method, uri, status) in [
        ("PUT", "/prometheus/config/v1/rules/ns", StatusCode::METHOD_NOT_ALLOWED),
        ("POST", "/prometheus/config/v1/rules", StatusCode::METHOD_NOT_ALLOWED),
        ("GET", "/prometheus/config/v1/rules/a/b/c", StatusCode::NOT_FOUND),
    ] {
        let endless = futures::stream::repeat_with(|| {
            Ok::<_, std::convert::Infallible>(bytes::Bytes::from_static(&[b'x'; 1024]))
        });
        let req = Request::builder()
            .method(method)
            .uri(uri)
            .body(Body::from_stream(endless))
            .unwrap();
        let resp = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            app.clone().oneshot(req),
        )
        .await
        .unwrap_or_else(|_| panic!("{method} {uri} waited for its body"))
        .unwrap();
        assert_eq!(resp.status(), status, "{method} {uri}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ruler_routes_are_gzip_wrapped_and_vary_on_accept_encoding() {
    let dir = tempfile::tempdir().unwrap();
    let app = remote_ruler_router(dir.path()).await;

    for ns in 0..8 {
        let mut group = String::from("name: big\nrules:\n");
        for i in 0..20 {
            group.push_str(&format!(
                "- record: job:metric_{i}:sum\n  expr: sum(up{{job=\"j{i}\"}})\n"
            ));
        }
        let resp = send(
            &app,
            "POST",
            &format!("/prometheus/config/v1/rules/ns{ns}"),
            Some("tenant"),
            None,
            group,
        )
        .await;
        let status = resp.status();
        let body = axum::body::to_bytes(resp.into_body(), usize::MAX).await.unwrap();
        assert_eq!(status, StatusCode::ACCEPTED, "{}", String::from_utf8_lossy(&body));
    }

    for uri in [
        "/prometheus/api/v1/rules",
        "/prometheus/config/v1/rules",
        "/prometheus/api/v1/alerts",
    ] {
        let resp = send(&app, "GET", uri, Some("tenant"), None, String::new()).await;
        assert_eq!(resp.status(), StatusCode::OK, "{uri}");
        assert!(vary(&resp).iter().any(|v| v.contains("Accept-Encoding")), "{uri}");
        assert!(resp.headers().get(header::CONTENT_ENCODING).is_none(), "{uri}");
    }

    let resp = send(
        &app,
        "GET",
        "/prometheus/config/v1/rules",
        Some("tenant"),
        Some("gzip"),
        String::new(),
    )
    .await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get(header::CONTENT_ENCODING).unwrap(), "gzip");
    assert!(vary(&resp).iter().any(|v| v.contains("Accept-Encoding")));
}

#[test]
fn ruler_limits_resolve_unset_tenant_scheme_through_the_global_scheme() {
    let tenant = |scheme| LimitsConfig {
        ruler_max_rule_evaluation_results: 7,
        name_validation_scheme: scheme,
        ..LimitsConfig::default()
    };
    let limits = |default, tenant_scheme| RulerLimits {
        overrides: Overrides::with_static_map(
            LimitsConfig {
                name_validation_scheme: default,
                ..LimitsConfig::default()
            },
            HashMap::from([("tenant".to_string(), tenant(tenant_scheme))]),
        ),
    };
    use mimir_tsdb::labels::ValidationScheme::{Legacy, Utf8};
    use NameValidationScheme as S;
    assert_eq!(limits(S::Utf8, S::Unset).name_validation_scheme("tenant"), Utf8);
    assert_eq!(limits(S::Utf8, S::Utf8).name_validation_scheme("tenant"), Utf8);
    assert_eq!(limits(S::Utf8, S::Legacy).name_validation_scheme("tenant"), Legacy);
    assert_eq!(limits(S::Legacy, S::Unset).name_validation_scheme("tenant"), Legacy);
    assert_eq!(limits(S::Unset, S::Unset).name_validation_scheme("tenant"), Legacy);
    assert_eq!(limits(S::Legacy, S::Utf8).name_validation_scheme("tenant"), Utf8);
    assert_eq!(limits(S::Utf8, S::Legacy).name_validation_scheme("other"), Utf8);
}

#[derive(Default)]
struct FakeS3 {
    lists: Vec<(String, String)>,
    other: Vec<String>,
}

fn pct_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 3 <= b.len() {
            if let Ok(v) = u8::from_str_radix(&s[i + 1..i + 3], 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn s3_list_response(state: &mut FakeS3, target: &str, keys: &[&str]) -> String {
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    let q: HashMap<String, String> = query
        .split('&')
        .filter(|s| !s.is_empty())
        .map(|kv| {
            let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
            (k.to_string(), pct_decode(v))
        })
        .collect();
    let xml = |body: &str| {
        format!(
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    if q.contains_key("location") {
        return xml("<?xml version=\"1.0\" encoding=\"UTF-8\"?><LocationConstraint xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\">test</LocationConstraint>");
    }
    let key = path.trim_start_matches('/').split_once('/').map(|x| x.1).unwrap_or("");
    if !key.is_empty() {
        state.other.push(target.to_string());
        return "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n".to_string();
    }
    let prefix = q.get("prefix").cloned().unwrap_or_default();
    let delimiter = q.get("delimiter").cloned().unwrap_or_default();
    state.lists.push((prefix.clone(), delimiter.clone()));
    let mut contents = String::new();
    let mut prefixes = std::collections::BTreeSet::new();
    for k in keys.iter().filter(|k| k.starts_with(&prefix)) {
        let rest = &k[prefix.len()..];
        if !delimiter.is_empty() {
            if let Some(i) = rest.find(&delimiter) {
                prefixes.insert(format!("{prefix}{}", &rest[..i + 1]));
                continue;
            }
        }
        contents.push_str(&format!(
            "<Contents><Key>{k}</Key><LastModified>2006-01-02T15:04:05.000Z</LastModified><Size>1</Size></Contents>"
        ));
    }
    let cps: String = prefixes
        .iter()
        .map(|p| format!("<CommonPrefixes><Prefix>{p}</Prefix></CommonPrefixes>"))
        .collect();
    xml(&format!(
        "<ListBucketResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Name>b</Name><Prefix>{prefix}</Prefix><IsTruncated>false</IsTruncated>{contents}{cps}</ListBucketResult>"
    ))
}

async fn fake_s3(state: Arc<Mutex<FakeS3>>, keys: &'static [&'static str]) -> String {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 8192];
                loop {
                    let end = loop {
                        if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                            break pos;
                        }
                        match sock.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => buf.extend_from_slice(&tmp[..n]),
                        }
                    };
                    let head = String::from_utf8_lossy(&buf[..end]).into_owned();
                    buf.drain(..end + 4);
                    let first = head.lines().next().unwrap_or("");
                    let mut parts = first.split(' ');
                    let method = parts.next().unwrap_or("");
                    let target = parts.next().unwrap_or("");
                    let out = if method == "GET" {
                        s3_list_response(&mut state.lock().unwrap(), target, keys)
                    } else {
                        "HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n".to_string()
                    };
                    if sock.write_all(out.as_bytes()).await.is_err() {
                        return;
                    }
                }
            });
        }
    });
    addr
}

// Go `BucketRuleStore.ListAllUsers` is one non-recursive `Iter` of the rules prefix: the S3
// request carries prefix=rules/ and delimiter=/, tenants come from CommonPrefixes (plus direct
// objects), and nothing lists every rule group.
#[tokio::test]
async fn production_rule_store_lists_tenants_with_one_delimited_s3_request() {
    const KEYS: &[&str] = &[
        "rules/user-a/bnM=/ZzE=",
        "rules/user-a/bnM=/Zzc=",
        "rules/user-b/bnM=/ZzE=",
        "rules/foo",
    ];
    let state = Arc::new(Mutex::new(FakeS3::default()));
    let addr = fake_s3(Arc::clone(&state), KEYS).await;
    let cfg = cfg_from_yaml(&format!(
        "target: ruler
ruler_storage:
  backend: s3
  s3:
    endpoint: {addr}
    bucket_name: rules-bucket
    region: test
    access_key_id: id
    secret_access_key: secret
    insecure: true
"
    ));
    let registry = Registry::new();
    let store = rule_store(&cfg, &registry).unwrap();
    let users = store
        .list_all_users(Options { disable_cache: true })
        .await
        .unwrap();
    assert_eq!(users, vec!["foo".to_string(), "user-a".to_string(), "user-b".to_string()]);

    let state = state.lock().unwrap();
    assert_eq!(state.lists, vec![("rules/".to_string(), "/".to_string())], "{:?}", state.other);

    let families = registry.gather();
    let ops = families
        .iter()
        .find(|f| f.get_name() == "thanos_objstore_bucket_operations_total")
        .expect("bucket operations metric");
    let iter = ops
        .get_metric()
        .iter()
        .find(|m| {
            m.get_label()
                .iter()
                .any(|l| l.get_name() == "operation" && l.get_value() == "iter")
        })
        .expect("iter series");
    assert!(iter.get_counter().get_value() >= 1.0);
    assert!(
        iter.get_label()
            .iter()
            .any(|p| p.get_name() == "component" && p.get_value() == "ruler-storage"),
        "{:?}",
        iter.get_label()
    );
}
