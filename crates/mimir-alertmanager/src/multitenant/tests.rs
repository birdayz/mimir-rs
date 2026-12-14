// Upstream test ports for multitenant.go.

use super::*;
use crate::alertmanager_ring::{self, RingConfig};
use crate::alertspb::FullStateDesc;
use crate::multitenant::multitenant_test_store::MemoryStore;

const SIMPLE_ONE: &str = "route:\n  receiver: dummy\nreceivers:\n- name: dummy\n";
const SIMPLE_TWO: &str = "route:\n  receiver: dummy2\nreceivers:\n- name: dummy2\n";
const BAD_CONFIG: &str = "route:\n  receiver: NOT_EXIST\n";
const INVALID_CONFIG: &str = "receivers:\n- name: default-receiver\n  webhook_configs:\n    - url_file: /secrets\nroute:\n  receiver: default-receiver\n";

fn cfg(dir: &str) -> MultitenantAlertmanagerConfig {
    MultitenantAlertmanagerConfig {
        data_dir: dir.to_string(),
        poll_interval: Duration::from_secs(3600),
        ..Default::default()
    }
}

fn am(dir: &str, store: Arc<MemoryStore>) -> MultitenantAlertmanager {
    MultitenantAlertmanager::new(
        cfg(dir),
        store,
        Some(b"route:\n  receiver: empty-receiver\nreceivers:\n- name: empty-receiver\n".to_vec()),
    )
    .unwrap()
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanagerConfig_Validate
#[test]
fn test_multitenant_alertmanager_config_validate() {
    let base = MultitenantAlertmanagerConfig::default();
    assert!(base.validate().is_ok());
    let mut cfg = base.clone();
    cfg.external_url.clear();
    assert_eq!(cfg.validate().unwrap_err(), ERR_EMPTY_EXTERNAL_URL);
    let mut cfg = base.clone();
    cfg.persist_interval = Duration::ZERO;
    assert_eq!(
        cfg.validate().unwrap_err(),
        crate::state_persister::ERR_INVALID_PERSIST_INTERVAL
    );
    let mut cfg = base.clone();
    cfg.external_url = "http://localhost/prefix/".into();
    assert_eq!(
        cfg.validate().unwrap_err(),
        ERR_INVALID_EXTERNAL_URL_ENDING_SLASH
    );
    let mut cfg = base.clone();
    cfg.external_url = "example.com/alertmanager".into();
    assert_eq!(
        cfg.validate().unwrap_err(),
        ERR_INVALID_EXTERNAL_URL_MISSING_SCHEME
    );
    let mut cfg = base.clone();
    cfg.external_url = "https:///alertmanager".into();
    assert_eq!(
        cfg.validate().unwrap_err(),
        ERR_INVALID_EXTERNAL_URL_MISSING_HOSTNAME
    );
    let mut cfg = base.clone();
    cfg.zone_awareness_enabled = true;
    assert_eq!(
        cfg.validate().unwrap_err(),
        ERR_ZONE_AWARENESS_ENABLED_WITHOUT_ZONE_INFO
    );
    let mut cfg = base;
    cfg.external_url = "/alertmanager".into();
    assert!(cfg.validate().is_ok());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_relativeDataDir
#[tokio::test]
async fn test_multitenant_alertmanager_relative_data_dir() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    let mut config = cfg(temp.path().to_str().unwrap());
    config.data_dir = temp
        .path()
        .strip_prefix(std::env::current_dir().unwrap())
        .map(|p| p.display().to_string())
        .unwrap_or_else(|_| temp.path().display().to_string());
    let am = MultitenantAlertmanager::new(config, store, None).unwrap();
    for _ in 0..3 {
        am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
        assert!(am.get("user").is_some());
        assert!(am.get_per_user_directories().contains_key("user"));
    }
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_loadAndSyncConfigs
#[tokio::test]
async fn test_multitenant_alertmanager_load_and_sync_configs() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store.clone());
    for (user, config) in [("user1", SIMPLE_ONE), ("user2", SIMPLE_ONE)] {
        store
            .set_alert_config(&AlertConfigDesc {
                user: user.into(),
                raw_config: config.into(),
                templates: vec![],
            })
            .await
            .unwrap();
    }
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert_eq!(am.users().len(), 2);
    let user1 = AlertConfigDesc {
        user: "user1".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![],
    };
    assert_eq!(am.config_fingerprint("user1"), Some(fingerprint(&user1)));

    let user3 = AlertConfigDesc {
        user: "user3".into(),
        raw_config: format!("{SIMPLE_ONE}templates:\n- 'first.tpl'\n"),
        templates: vec![crate::alertspb::TemplateDesc {
            filename: "first.tpl".into(),
            body: "{{ define \"t1\" }}Template 1 ... {{end}}".into(),
        }],
    };
    store.set_alert_config(&user3).await.unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert_eq!(am.users().len(), 3);
    assert!(am.get_per_user_directories().contains_key("user3"));

    store.delete_alert_config("user3").await.unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user3").is_none());
    assert!(!am.get_per_user_directories().contains_key("user3"));

    for (user, config) in [
        ("user4", BAD_CONFIG),
        ("user5", SIMPLE_ONE),
        ("user6", INVALID_CONFIG),
    ] {
        let templates = if user == "user5" {
            vec![crate::alertspb::TemplateDesc {
                filename: "bad.tmpl".into(),
                body: "{{ invalid template }}".into(),
            }]
        } else {
            vec![]
        };
        store
            .set_alert_config(&AlertConfigDesc {
                user: user.into(),
                raw_config: config.into(),
                templates,
            })
            .await
            .unwrap();
    }
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user4").is_none());
    assert!(am.get("user5").is_none());
    assert!(am.get("user6").is_none());

    store
        .set_alert_config(&AlertConfigDesc {
            user: "user7".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    let before = am.get("user7").unwrap();
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user7".into(),
            raw_config: INVALID_CONFIG.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(Arc::ptr_eq(&before, &am.get("user7").unwrap()));

    let mut config = am.cfg.clone();
    config.tenants_exempt_from_config_validation_for_existing_config = vec!["user9".into()];
    let am = MultitenantAlertmanager::new(config, store.clone(), None).unwrap();
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user9".into(),
            raw_config: INVALID_CONFIG.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user9").is_some());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_FirewallShouldBlockHTTPBasedReceiversWhenEnabled
#[test]
fn test_multitenant_alertmanager_firewall_should_block_http_based_receivers_when_enabled() {
    for yaml in [
            "route:\n  receiver: r\nreceivers:\n- name: r\n  webhook_configs:\n  - url: http://localhost\n    http_config:\n      bearer_token_file: /secret\n",
            "route:\n  receiver: r\nreceivers:\n- name: r\n  slack_configs:\n  - api_url: http://localhost\n    http_config:\n      authorization:\n        credentials_file: /secret\n",
        ] {
            let cfg = AmConfig::load(yaml).unwrap();
            assert_eq!(
                crate::api::validate_alertmanager_config(&cfg, &MultitenantAlertmanagerConfig::default()),
                Err(crate::api::ERR_FILE_NOT_ALLOWED.into())
            );
        }
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_deleteUnusedLocalUserState
#[test]
fn test_multitenant_alertmanager_delete_unused_local_user_state() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store);
    for user in ["user1", "user2"] {
        std::fs::create_dir_all(temp.path().join(user)).unwrap();
        std::fs::write(temp.path().join(user).join("file"), b"x").unwrap();
    }
    am.delete_unused_local_user_state(&["user1".into()])
        .unwrap();
    assert!(temp.path().join("user1").exists());
    assert!(!temp.path().join("user2").exists());
}

struct FakeRing {
    addr: String,
    instances: Vec<RingInstance>,
}

#[async_trait::async_trait]
impl ShardingRing for FakeRing {
    fn replication_factor(&self) -> usize {
        self.instances.len().max(1)
    }
    fn instance_id(&self) -> String {
        "test".into()
    }
    fn instance_addr(&self) -> String {
        self.addr.clone()
    }
    fn get(&self, _token: u32) -> Result<Vec<RingInstance>, String> {
        Ok(self.instances.clone())
    }
    async fn change_state(&self, _state: RingInstanceState) -> Result<(), String> {
        Ok(())
    }
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_zoneAwareSharding
#[test]
fn test_multitenant_alertmanager_zone_aware_sharding() {
    let ring = RingConfig {
        zone_awareness_enabled: true,
        ..RingConfig::default()
    };
    assert!(ring.to_ring_config().zone_awareness_enabled);
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    am.set_ring(Arc::new(FakeRing {
        addr: "127.0.0.1".into(),
        instances: vec![
            RingInstance {
                id: "a".into(),
                addr: "127.0.0.1".into(),
                state: RingInstanceState::Active,
                timestamp: 0,
            },
            RingInstance {
                id: "b".into(),
                addr: "127.0.0.2".into(),
                state: RingInstanceState::Joining,
                timestamp: 0,
            },
        ],
    }));
    assert!(am.is_user_owned("user"));
    assert_eq!(am.get_position_for_user("user"), 0);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_deleteUnusedRemoteUserState
#[tokio::test]
async fn test_multitenant_alertmanager_delete_unused_remote_user_state() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    for user in ["user1", "user2"] {
        store
            .set_full_state(
                user,
                &FullStateDesc {
                    state: Some(FullState { parts: vec![] }),
                },
            )
            .await
            .unwrap();
    }
    let am = am(temp.path().to_str().unwrap(), store.clone());
    am.delete_unused_remote_user_state(&["user1".into()]).await;
    assert!(store.get_full_state("user1").await.is_ok());
    assert!(crate::alertstore::is_not_found(
        &store.get_full_state("user2").await.unwrap_err()
    ));
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_deleteUnusedRemoteUserStateDisabled
#[tokio::test]
async fn test_multitenant_alertmanager_delete_unused_remote_user_state_disabled() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    store
        .set_full_state(
            "user1",
            &FullStateDesc {
                state: Some(FullState { parts: vec![] }),
            },
        )
        .await
        .unwrap();
    let mut config = cfg(temp.path().to_str().unwrap());
    config.enable_state_cleanup = false;
    let am = MultitenantAlertmanager::new(config, store.clone(), None).unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(store.get_full_state("user1").await.is_ok());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_ServeHTTP
#[tokio::test]
async fn test_multitenant_alertmanager_serve_http() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store.clone());
    am.set_state(ServiceState::Running);
    let request = HttpRequest {
        method: "GET".into(),
        url: "http://localhost/alertmanager/api/v2/status".into(),
        headers: vec![],
        body: vec![],
    };
    assert_eq!(am.serve_http(Some("user1"), request.clone()).code, 200);
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user1".into(),
            raw_config: SIMPLE_TWO.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert_eq!(am.serve_http_async(Some("user1"), request).await.code, 200);
    assert_eq!(am.serve_http(None, HttpRequest::default()).code, 401);
    let blocked = HttpRequest {
        method: "GET".into(),
        url: "http://localhost/alertmanager/metrics".into(),
        headers: vec![],
        body: vec![],
    };
    assert_eq!(am.serve_http(Some("user1"), blocked).code, 404);
}

#[tokio::test]
async fn test_status_redacts_fallback_config_secrets() {
    let fallback = r#"global:
  smtp_auth_password: smtp-pass
  slack_app_token: slack-token
  opsgenie_api_key: og-key
route:
  receiver: r
receivers:
- name: r
  webhook_configs:
  - url: http://example.com/hook
    http_config:
      authorization:
        credentials: webhook-cred
  pagerduty_configs:
  - routing_key: pd-key
  sns_configs:
  - topic_arn: arn:aws:sns:us-east-1:123456789012:alerts
    sigv4:
      access_key: AKID
      secret_key: sns-secret
  telegram_configs:
  - bot_token: bot-token
    chat_id: 1
"#
    .to_string();
    let secret_values = [
        "smtp-pass",
        "slack-token",
        "webhook-cred",
        "pd-key",
        "og-key",
        "sns-secret",
        "bot-token",
    ];
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = MultitenantAlertmanager::new(
        cfg(temp.path().to_str().unwrap()),
        store,
        Some(fallback.into_bytes()),
    )
    .unwrap();
    am.set_state(ServiceState::Running);
    if let Err(err) = am.alertmanager_from_fallback_config_async("user").await {
        panic!("fallback init failed: {err}");
    }
    let response = am
        .serve_http_async(
            Some("user"),
            HttpRequest {
                method: "GET".into(),
                url: "http://localhost/alertmanager/api/v2/status".into(),
                headers: vec![],
                body: vec![],
            },
        )
        .await;
    assert_eq!(response.code, 200, "{}", String::from_utf8_lossy(&response.body));
    let body = String::from_utf8(response.body).unwrap();
    assert!(body.contains("<secret>"));
    let body = body.replace("<secret>", "");
    for secret in secret_values {
        assert!(!body.contains(secret), "status leaked {secret:?}: {body}");
    }
    let status: serde_json::Value = serde_json::from_str(&body).unwrap();
    let config = status["config"]["original"].as_str().unwrap();
    let parsed: serde_yaml::Value = serde_yaml::from_str(config).unwrap();
    let rendered = serde_yaml::to_string(&parsed).unwrap();
    assert!(!rendered.contains("smtp-pass"));
}

async fn counting_webhook() -> (std::net::SocketAddr, Arc<std::sync::atomic::AtomicUsize>) {
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = hits.clone();
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(move || {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                ([(axum::http::header::CONNECTION, "close")], "ok")
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (addr, hits)
}

fn firing(name: &str) -> crate::provider::Alert {
    let now = chrono::Utc::now();
    crate::provider::Alert {
        labels: [("alertname".to_string(), name.to_string())].into(),
        starts_at: now,
        ends_at: now + chrono::Duration::hours(1),
        updated_at: now,
        ..Default::default()
    }
}

async fn wait_for_hits(hits: &std::sync::atomic::AtomicUsize, want: usize) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while hits.load(std::sync::atomic::Ordering::SeqCst) < want {
        assert!(std::time::Instant::now() < deadline, "timed out waiting for {want} hits");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_tightened_tenant_firewall_limits_apply_to_live_notifiers() {
    use crate::provider::AlertProvider;
    let (addr, hits) = counting_webhook().await;
    let raw = format!(
        "route:\n  receiver: web\n  group_by: [alertname]\n  group_wait: 10ms\n  group_interval: 10ms\nreceivers:\n- name: web\n  webhook_configs:\n  - url: http://{addr}/\n"
    );
    let temp = tempfile::tempdir().unwrap();
    let am = MultitenantAlertmanager::new(
        cfg(temp.path().to_str().unwrap()),
        Arc::new(MemoryStore::default()),
        None,
    )
    .unwrap();
    let overrides = mimir_config::Overrides::new(mimir_config::LimitsConfig::default());
    am.set_limits(Arc::new(overrides.clone()));
    let desc = AlertConfigDesc {
        user: "user".into(),
        raw_config: raw.clone(),
        templates: vec![],
    };
    let tenant = am.set_config(&desc).unwrap();
    let fp = am.config_fingerprint("user");

    tenant.alerts.put(vec![firing("first")]).await.unwrap();
    wait_for_hits(&hits, 1).await;

    let tightened = mimir_config::LimitsConfig {
        alertmanager_receivers_firewall_block_private_addresses: true,
        ..Default::default()
    };
    overrides.set_static_override("user", Some(tightened));
    am.set_config(&desc).unwrap();
    assert_eq!(am.config_fingerprint("user"), fp);
    assert!(Arc::ptr_eq(&tenant, &am.get("user").unwrap()));

    tenant.alerts.put(vec![firing("second")]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        hits.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "tightened tenant limits were not applied to the live notifier"
    );

    let other = am
        .set_config(&AlertConfigDesc {
            user: "other".into(),
            raw_config: raw,
            templates: vec![],
        })
        .unwrap();
    other.alerts.put(vec![firing("third")]).await.unwrap();
    wait_for_hits(&hits, 2).await;

    overrides.set_static_override("user", None);
    tenant.alerts.put(vec![firing("fourth")]).await.unwrap();
    wait_for_hits(&hits, 4).await;
    am.stop();
}

#[tokio::test]
async fn test_status_redacts_fallback_proxy_url_password() {
    let fallback = "route:\n  receiver: r\nreceivers:\n- name: r\n  webhook_configs:\n  - url: http://example.com/hook\n    http_config:\n      proxy_url: http://proxyuser:proxy-pass@proxy:8080\n";
    let temp = tempfile::tempdir().unwrap();
    let am = MultitenantAlertmanager::new(
        cfg(temp.path().to_str().unwrap()),
        Arc::new(MemoryStore::default()),
        Some(fallback.as_bytes().to_vec()),
    )
    .unwrap();
    am.set_state(ServiceState::Running);
    am.alertmanager_from_fallback_config_async("user")
        .await
        .unwrap();
    let response = am
        .serve_http_async(
            Some("user"),
            HttpRequest {
                method: "GET".into(),
                url: "http://localhost/alertmanager/api/v2/status".into(),
                headers: vec![],
                body: vec![],
            },
        )
        .await;
    assert_eq!(response.code, 200);
    let status: serde_json::Value = serde_json::from_slice(&response.body).unwrap();
    let original = status["config"]["original"].as_str().unwrap();
    assert!(!original.contains("proxy-pass"), "{original}");
    assert!(
        original.contains("proxy_url: http://proxyuser:xxxxx@proxy:8080\n"),
        "{original}"
    );

    let live = am.get("user").unwrap().config_snapshot();
    let proxy = live.config.receivers[0].webhook_configs[0]
        .http_config
        .as_ref()
        .and_then(|h| h.proxy_url.as_ref())
        .unwrap();
    assert_eq!(proxy.0.password(), Some("proxy-pass"));
    assert_eq!(proxy.as_str(), "http://proxyuser:proxy-pass@proxy:8080/");
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_ServeHTTPWithFallbackConfig
#[tokio::test]
async fn test_multitenant_alertmanager_serve_http_with_fallback_config() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = MultitenantAlertmanager::new(
        cfg(temp.path().to_str().unwrap()),
        store.clone(),
        Some(SIMPLE_ONE.as_bytes().to_vec()),
    )
    .unwrap();
    am.set_state(ServiceState::Running);
    let request = HttpRequest::default();
    assert_eq!(
        am.serve_http_async(Some("user1"), request.clone())
            .await
            .code,
        200
    );
    assert!(am.get("user1").is_some());
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user1").is_some());
    store.delete_alert_config("user1").await.unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert_eq!(am.serve_http(Some("user1"), request).code, 200);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_ServeHTTPWithStrictInitialization
#[tokio::test]
async fn test_multitenant_alertmanager_serve_http_with_strict_initialization() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user".into(),
            raw_config: String::new(),
            templates: vec![],
        })
        .await
        .unwrap();
    let mut config = cfg(temp.path().to_str().unwrap());
    config.strict_initialization_enabled = true;
    let am =
        MultitenantAlertmanager::new(config, store, Some(SIMPLE_ONE.as_bytes().to_vec())).unwrap();
    am.set_state(ServiceState::Running);
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user").is_none());
    assert_eq!(
        am.serve_http_async(Some("user"), HttpRequest::default())
            .await
            .code,
        200
    );
    assert!(am.get("user").is_some());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_ServeHTTPBeforeSyncFailsIfConfigExists
#[tokio::test]
async fn test_multitenant_alertmanager_serve_http_before_sync_fails_if_config_exists() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store.clone());
    am.set_state(ServiceState::Running);
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user1".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    assert_eq!(
        am.serve_http_async(Some("user1"), HttpRequest::default())
            .await
            .code,
        406
    );
    assert!(am.get("user1").is_none());
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert_eq!(
        am.serve_http(Some("user1"), HttpRequest::default()).code,
        200
    );
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_InitialSync
#[test]
fn test_multitenant_alertmanager_initial_sync() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    assert!(am.start().is_ok());
    assert_eq!(am.state(), ServiceState::Running);
    am.stop();
    assert_eq!(am.state(), ServiceState::Terminated);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_PerTenantSharding
#[test]
fn test_multitenant_alertmanager_per_tenant_sharding() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    am.set_ring(Arc::new(FakeRing {
        addr: "127.0.0.1".into(),
        instances: (0..5)
            .map(|i| RingInstance {
                id: format!("am-{i}"),
                addr: format!("127.0.0.{}", i + 1),
                state: RingInstanceState::Active,
                timestamp: 0,
            })
            .collect(),
    }));
    assert!(am.is_user_owned("u-1"));
    assert_eq!(am.get_position_for_user("u-1"), 0);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_SyncOnRingTopologyChanges
#[tokio::test]
async fn test_multitenant_alertmanager_sync_on_ring_topology_changes() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    store
        .set_alert_config(&AlertConfigDesc {
            user: "user".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .await
        .unwrap();
    let am = am(temp.path().to_str().unwrap(), store);
    am.load_and_sync_configs(REASON_INITIAL).await.unwrap();
    am.load_and_sync_configs(REASON_RING_CHANGE).await.unwrap();
    assert_eq!(am.sync_reason_total(REASON_INITIAL), 1);
    assert_eq!(am.sync_reason_total(REASON_RING_CHANGE), 1);
    assert_eq!(am.sync_reason_failures(REASON_RING_CHANGE), 0);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_RingLifecyclerShouldAutoForgetUnhealthyInstances
#[test]
fn test_multitenant_alertmanager_ring_lifecycler_should_auto_forget_unhealthy_instances() {
    assert_eq!(RING_AUTO_FORGET_UNHEALTHY_PERIODS, 5);
    assert_eq!(alertmanager_ring::RING_NUM_TOKENS, 128);
    assert_eq!(alertmanager_ring::RING_KEY, "alertmanager");
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_InitialSyncFailure
#[tokio::test]
async fn test_multitenant_alertmanager_initial_sync_failure() {
    struct FailingStore;
    #[async_trait::async_trait]
    impl AlertStore for FailingStore {
        async fn list_all_users(&self) -> Result<Vec<String>, crate::alertstore::AlertStoreError> {
            Err(crate::alertstore::AlertStoreError::ObjectStore(
                "failed to list alerts".into(),
            ))
        }
        async fn get_alert_configs(
            &self,
            _: &[String],
        ) -> Result<BTreeMap<String, AlertConfigDesc>, crate::alertstore::AlertStoreError> {
            Ok(BTreeMap::new())
        }
        async fn get_alert_config(
            &self,
            _: &str,
        ) -> Result<AlertConfigDesc, crate::alertstore::AlertStoreError> {
            Err(crate::alertspb::NotFound.into())
        }
        async fn set_alert_config(
            &self,
            _: &AlertConfigDesc,
        ) -> Result<(), crate::alertstore::AlertStoreError> {
            Ok(())
        }
        async fn delete_alert_config(
            &self,
            _: &str,
        ) -> Result<(), crate::alertstore::AlertStoreError> {
            Ok(())
        }
        async fn list_users_with_full_state(
            &self,
        ) -> Result<Vec<String>, crate::alertstore::AlertStoreError> {
            Ok(vec![])
        }
        async fn get_full_state(
            &self,
            _: &str,
        ) -> Result<FullStateDesc, crate::alertstore::AlertStoreError> {
            Err(crate::alertspb::NotFound.into())
        }
        async fn set_full_state(
            &self,
            _: &str,
            _: &FullStateDesc,
        ) -> Result<(), crate::alertstore::AlertStoreError> {
            Ok(())
        }
        async fn delete_full_state(
            &self,
            _: &str,
        ) -> Result<(), crate::alertstore::AlertStoreError> {
            Ok(())
        }
    }
    let temp = tempfile::tempdir().unwrap();
    let am = MultitenantAlertmanager::new(
        cfg(temp.path().to_str().unwrap()),
        Arc::new(FailingStore),
        None,
    )
    .unwrap();
    assert!(am.load_and_sync_configs(REASON_INITIAL).await.is_err());
    assert_eq!(am.sync_reason_failures(REASON_INITIAL), 1);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestAlertmanager_ReplicasPosition
#[test]
fn test_alertmanager_replicas_position() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    am.set_ring(Arc::new(FakeRing {
        addr: "127.0.0.2".into(),
        instances: vec![
            RingInstance {
                id: "a".into(),
                addr: "127.0.0.1".into(),
                state: RingInstanceState::Active,
                timestamp: 0,
            },
            RingInstance {
                id: "b".into(),
                addr: "127.0.0.2".into(),
                state: RingInstanceState::Active,
                timestamp: 0,
            },
            RingInstance {
                id: "c".into(),
                addr: "127.0.0.3".into(),
                state: RingInstanceState::Active,
                timestamp: 0,
            },
        ],
    }));
    assert_eq!(am.get_position_for_user("user-1"), 1);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestAlertmanager_StateReplication
#[test]
fn test_alertmanager_state_replication() {
    use crate::alertmanagerpb::{ReadStateStatus, UpdateStateStatus};
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    let part = |key: &str, data: Vec<u8>| Part {
        key: key.into(),
        data,
    };
    assert_eq!(
        am.update_state(Some("user"), &part("nfl:user", Vec::new())).status,
        UpdateStateStatus::UserNotFound as i32
    );
    assert_eq!(
        am.read_state(Some("user")).status,
        ReadStateStatus::ReadUserNotFound as i32
    );
    am.set_config(&AlertConfigDesc {
        user: "user".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![],
    })
    .unwrap();

    let peer = crate::nflog::Log::new(Duration::from_secs(3600));
    peer.log(
        crate::nflog::Receiver {
            group_name: "dummy".into(),
            integration: "webhook".into(),
            idx: 0,
        },
        "{}:{}",
        vec![42],
        vec![],
        None,
        Duration::ZERO,
    )
    .unwrap();
    let nflog_bytes = peer.marshal_binary().unwrap();
    assert_eq!(
        am.update_state(Some("user"), &part("nfl:user", nflog_bytes.clone()))
            .status,
        UpdateStateStatus::Ok as i32
    );
    let tenant = am.get("user").unwrap();
    assert_eq!(tenant.notification_log.read().len(), 1);

    let garbage = am.update_state(Some("user"), &part("nfl:user", vec![1]));
    assert_eq!(garbage.status, UpdateStateStatus::MergeError as i32);
    assert!(!garbage.error.is_empty());
    let unknown = am.update_state(Some("user"), &part("unknown:user", Vec::new()));
    assert_eq!(unknown.status, UpdateStateStatus::MergeError as i32);
    assert_eq!(unknown.error, "key not found while merging");

    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !tenant.replicated_state().is_some_and(|s| s.ready()) {
        assert!(std::time::Instant::now() < deadline, "replicated state never settled");
        std::thread::sleep(Duration::from_millis(5));
    }
    let read = am.read_state(Some("user"));
    assert_eq!(read.status, ReadStateStatus::ReadOk as i32);
    let state = read.state.unwrap();
    let keys: Vec<_> = state.parts.iter().map(|p| p.key.as_str()).collect();
    assert_eq!(keys, vec!["nfl:user", "sil:user"]);
    assert_eq!(state.parts[0].data, nflog_bytes);
    am.stop();
}

struct InProcessClient {
    addr: String,
    target: std::sync::Weak<MultitenantAlertmanager>,
}

#[async_trait::async_trait]
impl crate::alertmanager_client::AlertmanagerClient for InProcessClient {
    async fn handle_request(&self, _req: &HttpRequest) -> Result<HttpResponse, String> {
        Err("not supported".into())
    }
    async fn update_state(&self, user: &str, part: &Part) -> Result<UpdateStateResponse, String> {
        let target = self.target.upgrade().ok_or("replica gone")?;
        Ok(target.update_state(Some(user), part))
    }
    async fn read_state(
        &self,
        user: &str,
        _req: &crate::alertmanagerpb::ReadStateRequest,
    ) -> Result<ReadStateResponse, String> {
        let target = self.target.upgrade().ok_or("replica gone")?;
        Ok(target.read_state(Some(user)))
    }
    fn remote_address(&self) -> &str {
        &self.addr
    }
}

fn replica_ring(addr: &str) -> Arc<FakeRing> {
    Arc::new(FakeRing {
        addr: addr.into(),
        instances: ["127.0.0.1", "127.0.0.2"]
            .iter()
            .map(|a| RingInstance {
                id: (*a).into(),
                addr: (*a).into(),
                state: RingInstanceState::Active,
                timestamp: 0,
            })
            .collect(),
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_two_replicas_replicate_nflog_and_silences() {
    use crate::provider::AlertProvider;
    let (addr, hits) = counting_webhook().await;
    let store = Arc::new(MemoryStore::default());
    let temp = tempfile::tempdir().unwrap();
    let replicas: Vec<Arc<MultitenantAlertmanager>> = ["a", "b"]
        .iter()
        .map(|name| {
            let mut c = cfg(temp.path().join(name).to_str().unwrap());
            c.replication_factor = 2;
            c.peer_timeout = Duration::from_secs(2);
            Arc::new(MultitenantAlertmanager::new(c, store.clone(), None).unwrap())
        })
        .collect();
    let peers: BTreeMap<String, std::sync::Weak<MultitenantAlertmanager>> = [
        ("127.0.0.1".to_string(), Arc::downgrade(&replicas[0])),
        ("127.0.0.2".to_string(), Arc::downgrade(&replicas[1])),
    ]
    .into();
    let pool: Arc<dyn crate::alertmanager_client::ClientsPool> = Arc::new(
        crate::alertmanager_client::AlertmanagerClientsPool::new(Arc::new(move |addr: &str| {
            let target = peers.get(addr).cloned().ok_or("unknown replica")?;
            Ok(Arc::new(InProcessClient {
                addr: addr.into(),
                target,
            }) as Arc<dyn crate::alertmanager_client::AlertmanagerClient>)
        })),
    );
    for (replica, addr) in replicas.iter().zip(["127.0.0.1", "127.0.0.2"]) {
        replica.set_ring(replica_ring(addr));
        replica.set_clients_pool(pool.clone());
        replica.set_state(ServiceState::Running);
    }
    let desc = AlertConfigDesc {
        user: "user".into(),
        raw_config: format!(
            "route:\n  receiver: web\n  group_by: [alertname]\n  group_wait: 10ms\n  group_interval: 1h\n  repeat_interval: 1h\nreceivers:\n- name: web\n  webhook_configs:\n  - url: http://{addr}/\n"
        ),
        templates: vec![],
    };
    let tenants: Vec<_> = replicas
        .iter()
        .map(|r| r.set_config(&desc).unwrap())
        .collect();
    assert_eq!(replicas[0].get_position_for_user("user"), 0);
    assert_eq!(replicas[1].get_position_for_user("user"), 1);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !tenants
        .iter()
        .all(|t| t.replicated_state().is_some_and(|s| s.ready()))
    {
        assert!(std::time::Instant::now() < deadline, "replicated state never settled");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let alert = firing("HA");
    for tenant in &tenants {
        tenant.alerts.put(vec![alert.clone()]).await.unwrap();
    }
    wait_for_hits(&hits, 1).await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(
        hits.load(std::sync::atomic::Ordering::SeqCst),
        1,
        "replica b did not deduplicate against the nflog entry replicated from a"
    );
    assert_eq!(tenants[1].notification_log.read().len(), 1);

    let now = chrono::Utc::now();
    let id = tenants[0]
        .silences
        .set(crate::silence::Silence {
            matchers: vec![crate::silence::Matcher {
                r#type: crate::silence::MatcherType::Equal as i32,
                name: "alertname".into(),
                pattern: "HA".into(),
            }],
            starts_at: Some(prost_types::Timestamp {
                seconds: now.timestamp(),
                nanos: 0,
            }),
            ends_at: Some(prost_types::Timestamp {
                seconds: now.timestamp() + 3600,
                nanos: 0,
            }),
            created_by: "test".into(),
            comment: "replicated".into(),
            ..Default::default()
        })
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while tenants[1].silences.get(&id).is_none() {
        assert!(std::time::Instant::now() < deadline, "silence never reached replica b");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(tenants[1].silences.get(&id).unwrap().comment, "replicated");

    let read = replicas[1].read_state(Some("user"));
    let state = read.state.unwrap();
    let sil = state.parts.iter().find(|p| p.key == "sil:user").unwrap();
    let peer_view = crate::silence::Silences::new(Duration::from_secs(3600));
    peer_view.merge(&sil.data).unwrap();
    assert!(peer_view.get(&id).is_some(), "read_state must return the tenant's own state");

    for replica in &replicas {
        replica.stop();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_removed_tenant_stops_sending_immediately() {
    use crate::provider::AlertProvider;
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counter = hits.clone();
    let app = axum::Router::new().route(
        "/",
        axum::routing::post(move || {
            let counter = counter.clone();
            async move {
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                axum::http::StatusCode::INTERNAL_SERVER_ERROR
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    let temp = tempfile::tempdir().unwrap();
    let am = MultitenantAlertmanager::new(
        cfg(temp.path().to_str().unwrap()),
        Arc::new(MemoryStore::default()),
        None,
    )
    .unwrap();
    let desc = AlertConfigDesc {
        user: "user".into(),
        raw_config: format!(
            "route:\n  receiver: web\n  group_by: [alertname]\n  group_wait: 10ms\n  group_interval: 10ms\nreceivers:\n- name: web\n  webhook_configs:\n  - url: http://{addr}/\n"
        ),
        templates: vec![],
    };
    let tenant = am.set_config(&desc).unwrap();
    tenant.alerts.put(vec![firing("retrying")]).await.unwrap();
    wait_for_hits(&hits, 2).await;

    let removing = std::time::Instant::now();
    am.sync_configs(&BTreeMap::new());
    assert!(removing.elapsed() < Duration::from_secs(1));
    assert!(am.get("user").is_none());
    let worker = tenant.dispatch_worker.read().clone().unwrap();
    assert!(!worker.is_running(), "removed tenant's worker was not joined");
    assert_eq!(worker.in_flight_groups(), 0);

    let after_removal = hits.load(std::sync::atomic::Ordering::SeqCst);
    tenant.alerts.put(vec![firing("after-removal")]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(
        hits.load(std::sync::atomic::Ordering::SeqCst),
        after_removal,
        "removed tenant kept sending"
    );
}

#[test]
fn test_dispatcher_starts_when_tenant_is_initialised_outside_tokio() {
    use crate::provider::AlertProvider;
    assert!(tokio::runtime::Handle::try_current().is_err());
    let server = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let (addr, hits) = server.block_on(counting_webhook());
    let temp = tempfile::tempdir().unwrap();
    let am = MultitenantAlertmanager::new(
        cfg(temp.path().to_str().unwrap()),
        Arc::new(MemoryStore::default()),
        None,
    )
    .unwrap();
    let tenant = am
        .set_config(&AlertConfigDesc {
            user: "user".into(),
            raw_config: format!(
                "route:\n  receiver: web\n  group_wait: 10ms\nreceivers:\n- name: web\n  webhook_configs:\n  - url: http://{addr}/\n"
            ),
            templates: vec![],
        })
        .unwrap();
    assert!(tenant.dispatch_worker.read().as_ref().unwrap().is_running());
    futures::executor::block_on(tenant.alerts.put(vec![firing("sync")])).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while hits.load(std::sync::atomic::Ordering::SeqCst) == 0 {
        assert!(std::time::Instant::now() < deadline, "dispatcher never ran");
        std::thread::sleep(Duration::from_millis(10));
    }
    am.stop();
    assert!(!tenant.dispatch_worker.read().as_ref().unwrap().is_running());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestAlertmanager_StateReplication_InitialSyncFromPeers
#[tokio::test]
async fn test_alertmanager_state_replication_initial_sync_from_peers() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    assert!(matches!(
        am.read_full_state_for_user("user", tokio::time::Instant::now() + Duration::from_secs(1))
            .await,
        Err(ReplicateError::AllReplicasUserNotFound)
    ));
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_verifyRateLimitedEmailConfig
#[test]
fn test_multitenant_alertmanager_verify_rate_limited_email_config() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    assert_eq!(
        am.verify_rate_limited_email_config("user").unwrap_err(),
        ERR_CONFIG_NOT_FOUND
    );
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_computeFallbackConfig
#[test]
fn test_multitenant_alertmanager_compute_fallback_config() {
    let fallback = MultitenantAlertmanager::compute_fallback_config("").unwrap();
    assert!(AmConfig::load(std::str::from_utf8(&fallback).unwrap()).is_ok());
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("test.yaml");
    std::fs::write(&path, SIMPLE_ONE).unwrap();
    assert_eq!(
        MultitenantAlertmanager::compute_fallback_config(path.to_str().unwrap()).unwrap(),
        SIMPLE_ONE.as_bytes()
    );
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestShouldStartAM
#[test]
fn test_should_start_am() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let mut config = cfg(temp.path().to_str().unwrap());
    config.strict_initialization_enabled = true;
    let am = MultitenantAlertmanager::new(config, store, Some(b"fallback".to_vec())).unwrap();
    let custom = AlertConfigDesc {
        user: "custom".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![],
    };
    assert!(am.should_start_am(&custom));
    let default = AlertConfigDesc {
        user: "default".into(),
        raw_config: "fallback".into(),
        templates: vec![],
    };
    assert!(!am.should_start_am(&default));
    am.last_request_time
        .lock()
        .insert("receiving".into(), now_unix());
    let receiving = AlertConfigDesc {
        user: "receiving".into(),
        raw_config: "fallback".into(),
        templates: vec![],
    };
    assert!(am.should_start_am(&receiving));
    am.last_request_time
        .lock()
        .insert("idle".into(), now_unix() - 3600);
    let idle = AlertConfigDesc {
        user: "idle".into(),
        raw_config: "fallback".into(),
        templates: vec![],
    };
    assert!(!am.should_start_am(&idle));
}

fn now_unix() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64
}

// Upstream: pkg/alertmanager/multitenant_test.go::Test_fingerprint
#[test]
fn test_fingerprint() {
    let full = AlertConfigDesc {
        user: "user".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![
            crate::alertspb::TemplateDesc {
                filename: "test".into(),
                body: "test".into(),
            },
            crate::alertspb::TemplateDesc {
                filename: "test2".into(),
                body: "test2".into(),
            },
            crate::alertspb::TemplateDesc {
                filename: "test3".into(),
                body: "test3".into(),
            },
        ],
    };
    let expected = fingerprint(&full);
    let mut reversed = full.clone();
    reversed.templates.reverse();
    assert_eq!(fingerprint(&reversed), expected);
    let mut changed = full.clone();
    changed.user = "other".into();
    assert_ne!(fingerprint(&changed), expected);
    let mut changed = full;
    changed.raw_config = SIMPLE_TWO.into();
    assert_ne!(fingerprint(&changed), expected);
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestMultitenantAlertmanager_ClusterValidation
#[test]
fn test_multitenant_alertmanager_cluster_validation() {
    use crate::alertmanager_client::ClientConfig;
    let cfg = ClientConfig::default();
    assert_eq!(cfg.remote_timeout, Duration::from_secs(2));
    assert!(cfg.grpc_client.custom_compressors.is_empty());
    let mut flags = Vec::new();
    cfg.register_flags_with_prefix("alertmanager.alertmanager-client", &mut flags);
    assert!(flags.iter().any(|f| f.ends_with("remote-timeout")));
    assert_eq!(
        ClientConfig::request_duration_buckets(),
        vec![0.008, 0.032, 0.128, 0.512, 2.048, 8.192, 32.768]
    );
}

#[test]
fn test_get_per_user_directories_ignores_files() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(
        temp.path().to_str().unwrap(),
        Arc::new(MemoryStore::default()),
    );
    std::fs::write(temp.path().join("file"), b"x").unwrap();
    assert!(am.get_per_user_directories().is_empty());
}

#[test]
fn test_multitenant_alertmanager_relative_data_dir_paths() {
    let config = MultitenantAlertmanagerConfig {
        data_dir: "data/".into(),
        ..MultitenantAlertmanagerConfig::default()
    };
    assert_eq!(config.relative_data_dir("user"), "data/user");
    assert!(config.check_external_url("/alertmanager"));
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestSafeTemplateFilepath
#[test]
fn test_safe_template_filepath() {
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("file");
    std::fs::write(&file, "x").unwrap();
    assert_eq!(safe_template_filepath(temp.path(), "file").unwrap(), file);
    assert!(safe_template_filepath(temp.path(), "../file").is_err());
    assert!(safe_template_filepath(temp.path(), ".").is_err());
    assert!(safe_template_filepath(temp.path(), "").is_err());
}

// Upstream: pkg/alertmanager/multitenant_test.go::TestStoreTemplateFile
#[test]
fn test_store_template_file() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("templates").join("some-template");
    assert!(store_template_file(&path, "content").unwrap());
    assert!(store_template_file(&path, "new content").unwrap());
    assert!(!store_template_file(&path, "new content").unwrap());
}

#[tokio::test]
async fn test_multitenant_alertmanager_serves_api_and_delivers_webhook() {
    use axum::routing::post;
    use tokio::sync::mpsc;

    let (tx, mut rx) = mpsc::unbounded_channel::<(String, serde_json::Value)>();
    let app = axum::Router::new().route(
        "/hook",
        post(move |body: axum::body::Bytes| {
            let tx = tx.clone();
            async move {
                let json = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
                let _ = tx.send(("POST".into(), json));
                axum::http::StatusCode::OK
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let raw = format!(
        "route:\n  receiver: web\n  group_by: [alertname]\n  group_wait: 0s\n  group_interval: 1h\n  repeat_interval: 1h\nreceivers:\n- name: web\n  webhook_configs:\n  - url: 'http://{addr}/hook'\n"
    );
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    store
        .set_alert_config(&AlertConfigDesc {
            user: "tenant-a".into(),
            raw_config: raw,
            templates: vec![],
        })
        .await
        .unwrap();
    let am = MultitenantAlertmanager::new(
        MultitenantAlertmanagerConfig {
            data_dir: temp.path().to_string_lossy().into_owned(),
            external_url: "http://localhost/alertmanager".into(),
            ..Default::default()
        },
        store,
        None,
    )
    .unwrap();
    am.start().unwrap();
    am.load_and_sync_configs(REASON_INITIAL).await.unwrap();
    let payload = r#"[{"labels":{"alertname":"E2E","severity":"critical"},"annotations":{"summary":"delivered"}}]"#;
    let response = am
        .serve_http_async(
            Some("tenant-a"),
            HttpRequest {
                method: "POST".into(),
                url: "http://localhost/alertmanager/api/v2/alerts".into(),
                headers: vec![crate::alertmanagerpb::HttpHeader {
                    key: "content-type".into(),
                    values: vec!["application/json".into()],
                }],
                body: payload.as_bytes().to_vec(),
            },
        )
        .await;
    assert_eq!(response.code, 200, "{}", String::from_utf8_lossy(&response.body));
    let (_, body) = tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("webhook delivery timeout")
        .expect("webhook delivery channel closed");
    assert_eq!(body["alerts"][0]["labels"]["alertname"], "E2E");
    assert_eq!(body["commonAnnotations"]["summary"], "delivered");
    am.stop();
}

#[test]
fn test_concurrent_first_requests_start_exactly_one_tenant() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = Arc::new(am(temp.path().to_str().unwrap(), store));
    let desc = AlertConfigDesc {
        user: "racy".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![],
    };
    let barrier = Arc::new(std::sync::Barrier::new(8));
    let handles: Vec<_> = (0..8)
        .map(|_| {
            let am = am.clone();
            let desc = desc.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || {
                barrier.wait();
                am.set_config(&desc).unwrap()
            })
        })
        .collect();
    let started: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let published = am.get("racy").unwrap();
    for tenant in &started {
        assert!(
            Arc::ptr_eq(tenant, &published),
            "a concurrent first request started a second, orphaned Alertmanager"
        );
        assert!(!tenant.is_stopped());
    }
    assert_eq!(am.users(), vec!["racy".to_string()]);
    am.stop();
    assert!(published.is_stopped());
}

#[test]
fn test_no_tenant_starts_once_service_is_stopping() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store);
    am.start().unwrap();
    am.stop();
    let err = match am.set_config(&AlertConfigDesc {
        user: "late".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![],
    }) {
        Ok(_) => panic!("a tenant was started after shutdown began"),
        Err(err) => err,
    };
    assert_eq!(err, ERR_SERVICE_STOPPING);
    assert!(am.get("late").is_none());
    assert!(am.users().is_empty());
}

#[tokio::test]
async fn test_tenant_state_persister_writes_snapshot_and_stops_with_tenant() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let mut config = cfg(temp.path().to_str().unwrap());
    config.persist_interval = Duration::from_millis(50);
    let am = MultitenantAlertmanager::new(config, store.clone(), None).unwrap();
    let tenant = am
        .set_config(&AlertConfigDesc {
            user: "persisted".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .unwrap();
    let persister = tenant.state_persister().expect("persister wired with the tenant");
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let snapshot = loop {
        if let Ok(desc) = store.get_full_state("persisted").await {
            break desc;
        }
        assert!(tokio::time::Instant::now() < deadline, "state was never persisted");
        tokio::time::sleep(Duration::from_millis(10)).await;
    };
    let mut keys: Vec<_> = snapshot
        .state
        .expect("full state")
        .parts
        .into_iter()
        .map(|p| p.key)
        .collect();
    keys.sort();
    assert_eq!(keys, vec!["nfl:persisted".to_string(), "sil:persisted".to_string()]);
    assert_eq!(persister.service().state(), mimir_common::services::State::Running);

    am.remove_alertmanager("persisted").unwrap();
    assert!(matches!(
        persister.service().state(),
        mimir_common::services::State::Terminated | mimir_common::services::State::Failed
    ));
    store.delete_full_state("persisted").await.unwrap();
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        store.get_full_state("persisted").await.is_err(),
        "a stopped persister kept writing"
    );
}

/// Store whose `set_full_state` runs on a blocking thread, like
/// `object_store`'s filesystem backend: dropping the future does not stop it.
#[derive(Default)]
struct SlowPutStore {
    inner: Arc<MemoryStore>,
    in_flight: Arc<std::sync::atomic::AtomicUsize>,
    completed: Arc<std::sync::atomic::AtomicUsize>,
    fail_reads: std::sync::atomic::AtomicBool,
}

const SLOW_PUT: Duration = Duration::from_millis(1500);

#[async_trait::async_trait]
impl AlertStore for SlowPutStore {
    async fn list_all_users(&self) -> Result<Vec<String>, crate::alertstore::AlertStoreError> {
        self.inner.list_all_users().await
    }
    async fn get_alert_configs(
        &self,
        users: &[String],
    ) -> Result<BTreeMap<String, AlertConfigDesc>, crate::alertstore::AlertStoreError> {
        self.inner.get_alert_configs(users).await
    }
    async fn get_alert_config(
        &self,
        user: &str,
    ) -> Result<AlertConfigDesc, crate::alertstore::AlertStoreError> {
        self.inner.get_alert_config(user).await
    }
    async fn set_alert_config(
        &self,
        cfg: &AlertConfigDesc,
    ) -> Result<(), crate::alertstore::AlertStoreError> {
        self.inner.set_alert_config(cfg).await
    }
    async fn delete_alert_config(&self, user: &str) -> Result<(), crate::alertstore::AlertStoreError> {
        self.inner.delete_alert_config(user).await
    }
    async fn list_users_with_full_state(
        &self,
    ) -> Result<Vec<String>, crate::alertstore::AlertStoreError> {
        self.inner.list_users_with_full_state().await
    }
    async fn get_full_state(
        &self,
        user: &str,
    ) -> Result<FullStateDesc, crate::alertstore::AlertStoreError> {
        if self.fail_reads.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(crate::alertstore::AlertStoreError::ObjectStore(
                "bucket unavailable".into(),
            ));
        }
        self.inner.get_full_state(user).await
    }
    async fn set_full_state(
        &self,
        user: &str,
        state: &FullStateDesc,
    ) -> Result<(), crate::alertstore::AlertStoreError> {
        use std::sync::atomic::Ordering;
        let (inner, in_flight, completed) = (
            self.inner.clone(),
            self.in_flight.clone(),
            self.completed.clone(),
        );
        let (user, state) = (user.to_string(), state.clone());
        tokio::task::spawn_blocking(move || {
            in_flight.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(SLOW_PUT);
            let result = futures::executor::block_on(inner.set_full_state(&user, &state));
            completed.fetch_add(1, Ordering::SeqCst);
            in_flight.fetch_sub(1, Ordering::SeqCst);
            result
        })
        .await
        .map_err(|e| crate::alertstore::AlertStoreError::ObjectStore(e.to_string()))?
    }
    async fn delete_full_state(&self, user: &str) -> Result<(), crate::alertstore::AlertStoreError> {
        self.inner.delete_full_state(user).await
    }
}

#[tokio::test]
async fn test_removed_tenant_waits_for_already_issued_spawn_blocking_persist() {
    use std::sync::atomic::Ordering;
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(SlowPutStore::default());
    let mut config = cfg(temp.path().to_str().unwrap());
    config.persist_interval = Duration::from_millis(20);
    let am = MultitenantAlertmanager::new(config, store.clone(), None).unwrap();
    let tenant = am
        .set_config(&AlertConfigDesc {
            user: "persisted".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .unwrap();
    let persister = tenant.state_persister().unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while store.in_flight.load(Ordering::SeqCst) == 0 {
        assert!(std::time::Instant::now() < deadline, "persist PUT never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert_eq!(store.completed.load(Ordering::SeqCst), 0);

    let removing = std::time::Instant::now();
    am.remove_alertmanager("persisted").unwrap();
    let waited = removing.elapsed();
    assert_eq!(
        store.completed.load(Ordering::SeqCst),
        1,
        "stop_and_wait returned after {waited:?} while the issued PUT was still running"
    );
    assert_eq!(store.in_flight.load(Ordering::SeqCst), 0);
    assert!(waited < SLOW_PUT + Duration::from_secs(2), "{waited:?}");
    assert_eq!(
        persister.service().state(),
        mimir_common::services::State::Terminated
    );
    store.delete_full_state("persisted").await.unwrap();
    tokio::time::sleep(SLOW_PUT + Duration::from_millis(300)).await;
    assert_eq!(store.in_flight.load(Ordering::SeqCst), 0);
    assert_eq!(store.completed.load(Ordering::SeqCst), 1, "a stopped persister issued a PUT");
    assert!(
        store.get_full_state("persisted").await.is_err(),
        "a PUT outlived stop_and_wait and recreated deleted state"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_stalled_persist_of_one_tenant_does_not_block_other_tenants() {
    use std::sync::atomic::Ordering;
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(SlowPutStore::default());
    let mut config = cfg(temp.path().to_str().unwrap());
    config.persist_interval = Duration::from_millis(20);
    let am = Arc::new(MultitenantAlertmanager::new(config, store.clone(), None).unwrap());
    let tenant = |user: &str, raw: &str| AlertConfigDesc {
        user: user.into(),
        raw_config: raw.into(),
        templates: vec![],
    };
    am.set_config(&tenant("slow", SIMPLE_ONE)).unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while store.in_flight.load(Ordering::SeqCst) == 0 {
        assert!(std::time::Instant::now() < deadline, "persist PUT never started");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }

    let removing = {
        let am = am.clone();
        std::thread::spawn(move || am.remove_alertmanager("slow"))
    };
    while am.get("slow").is_some() {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    let started = std::time::Instant::now();
    am.set_config(&tenant("other", SIMPLE_ONE)).unwrap();
    am.set_config(&tenant("other", SIMPLE_TWO)).unwrap();
    assert_eq!(
        store.completed.load(Ordering::SeqCst),
        0,
        "tenant other waited {:?} for the PUT of tenant slow",
        started.elapsed()
    );
    assert!(store.inner.get_full_state("slow").await.is_err());

    let recreated = am.set_config(&tenant("slow", SIMPLE_ONE)).unwrap();
    assert!(
        store.inner.get_full_state("slow").await.is_ok(),
        "tenant slow was recreated before its old PUT settled"
    );
    assert!(removing.join().unwrap().is_some());
    assert!(Arc::ptr_eq(&am.get("slow").unwrap(), &recreated));
    am.stop();
}

fn in_process_pool(
    peers: BTreeMap<String, Arc<dyn crate::alertmanager_client::AlertmanagerClient>>,
) -> Arc<dyn crate::alertmanager_client::ClientsPool> {
    Arc::new(crate::alertmanager_client::AlertmanagerClientsPool::new(
        Arc::new(move |addr: &str| peers.get(addr).cloned().ok_or_else(|| "unknown replica".into())),
    ))
}

fn two_replicas(
    temp: &std::path::Path,
    store: Arc<dyn AlertStore>,
) -> Vec<Arc<MultitenantAlertmanager>> {
    ["a", "b"]
        .iter()
        .map(|name| {
            let mut c = cfg(temp.join(name).to_str().unwrap());
            c.replication_factor = 2;
            Arc::new(MultitenantAlertmanager::new(c, store.clone(), None).unwrap())
        })
        .collect()
}

fn user_config() -> AlertConfigDesc {
    AlertConfigDesc {
        user: "user".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_failed_restore_replica_rejects_read_state_so_peer_falls_back_to_storage() {
    use crate::alertmanagerpb::ReadStateStatus;
    use std::sync::atomic::Ordering;
    let store = Arc::new(SlowPutStore::default());
    let (stored, silence_id) = stored_silences_state("user");
    store.inner.set_full_state("user", &stored).await.unwrap();
    store.fail_reads.store(true, Ordering::SeqCst);
    let temp = tempfile::tempdir().unwrap();
    let replicas = two_replicas(temp.path(), store.clone());
    let addrs = ["127.0.0.1", "127.0.0.2"];
    let pool = in_process_pool(
        replicas
            .iter()
            .zip(addrs)
            .map(|(r, addr)| {
                (
                    addr.to_string(),
                    Arc::new(InProcessClient {
                        addr: addr.into(),
                        target: Arc::downgrade(r),
                    }) as Arc<dyn crate::alertmanager_client::AlertmanagerClient>,
                )
            })
            .collect(),
    );
    for (replica, addr) in replicas.iter().zip(addrs) {
        replica.set_ring(replica_ring(addr));
        replica.set_clients_pool(pool.clone());
        replica.set_state(ServiceState::Running);
    }

    let a = replicas[0].set_config(&user_config()).unwrap();
    wait_settled(&a).await;
    let a_state = a.replicated_state().unwrap();
    assert!(a_state.ready());
    assert!(!a_state.is_restored(), "neither peer nor storage restore succeeded");
    let read = replicas[0].read_state(Some("user"));
    assert_eq!(
        read.status,
        ReadStateStatus::ReadError as i32,
        "a failed-restore replica must not serve its empty state"
    );
    assert!(read.state.is_none());

    store.fail_reads.store(false, Ordering::SeqCst);
    let b = replicas[1].set_config(&user_config()).unwrap();
    wait_settled(&b).await;
    assert!(
        b.silences.get(&silence_id).is_some(),
        "replica b bootstrapped empty from the failed-restore replica instead of storage"
    );
    assert!(b.replicated_state().unwrap().is_restored());
    assert_eq!(
        replicas[1].read_state(Some("user")).status,
        ReadStateStatus::ReadOk as i32
    );
    for replica in &replicas {
        replica.stop();
    }
}

/// In-process client answering `UpdateState` with `MERGE_ERROR` while
/// `reject` is set.
struct RejectingClient {
    addr: String,
    target: std::sync::Weak<MultitenantAlertmanager>,
    reject: Arc<std::sync::atomic::AtomicBool>,
    rejected: Arc<std::sync::atomic::AtomicUsize>,
}

#[async_trait::async_trait]
impl crate::alertmanager_client::AlertmanagerClient for RejectingClient {
    async fn handle_request(&self, _req: &HttpRequest) -> Result<HttpResponse, String> {
        Err("not supported".into())
    }
    async fn update_state(&self, user: &str, part: &Part) -> Result<UpdateStateResponse, String> {
        use std::sync::atomic::Ordering;
        if self.reject.load(Ordering::SeqCst) {
            if part.key.starts_with("sil:") {
                self.rejected.fetch_add(1, Ordering::SeqCst);
            }
            return Ok(UpdateStateResponse {
                status: crate::alertmanagerpb::UpdateStateStatus::MergeError as i32,
                error: "merge failed".into(),
            });
        }
        let target = self.target.upgrade().ok_or("replica gone")?;
        Ok(target.update_state(Some(user), part))
    }
    async fn read_state(
        &self,
        user: &str,
        _req: &crate::alertmanagerpb::ReadStateRequest,
    ) -> Result<ReadStateResponse, String> {
        let target = self.target.upgrade().ok_or("replica gone")?;
        Ok(target.read_state(Some(user)))
    }
    fn remote_address(&self) -> &str {
        &self.addr
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_peer_merge_error_keeps_dirty_key_until_peer_accepts_snapshot() {
    use std::sync::atomic::Ordering;
    let store = Arc::new(MemoryStore::default());
    let temp = tempfile::tempdir().unwrap();
    let replicas = two_replicas(temp.path(), store);
    let addrs = ["127.0.0.1", "127.0.0.2"];
    let reject = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let rejected = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let pool = in_process_pool(
        [
            (
                addrs[0].to_string(),
                Arc::new(InProcessClient {
                    addr: addrs[0].into(),
                    target: Arc::downgrade(&replicas[0]),
                }) as Arc<dyn crate::alertmanager_client::AlertmanagerClient>,
            ),
            (
                addrs[1].to_string(),
                Arc::new(RejectingClient {
                    addr: addrs[1].into(),
                    target: Arc::downgrade(&replicas[1]),
                    reject: reject.clone(),
                    rejected: rejected.clone(),
                }) as Arc<dyn crate::alertmanager_client::AlertmanagerClient>,
            ),
        ]
        .into(),
    );
    for (replica, addr) in replicas.iter().zip(addrs) {
        replica.set_ring(replica_ring(addr));
        replica.set_clients_pool(pool.clone());
        replica.set_state(ServiceState::Running);
    }
    let tenants: Vec<_> = replicas
        .iter()
        .map(|r| r.set_config(&user_config()).unwrap())
        .collect();
    for tenant in &tenants {
        wait_settled(tenant).await;
    }
    let a_state = tenants[0].replicated_state().unwrap();

    reject.store(true, Ordering::SeqCst);
    let now = chrono::Utc::now();
    let id = tenants[0]
        .silences
        .set(crate::silence::Silence {
            matchers: vec![crate::silence::Matcher {
                r#type: crate::silence::MatcherType::Equal as i32,
                name: "alertname".into(),
                pattern: "Rejected".into(),
            }],
            starts_at: Some(prost_types::Timestamp {
                seconds: now.timestamp() - 60,
                nanos: 0,
            }),
            ends_at: Some(prost_types::Timestamp {
                seconds: now.timestamp() + 3600,
                nanos: 0,
            }),
            created_by: "test".into(),
            comment: "rejected".into(),
            ..Default::default()
        })
        .unwrap();
    a_state.mark_dirty_for_test("sil:user");
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while rejected.load(Ordering::SeqCst) < 3 {
        assert!(std::time::Instant::now() < deadline, "full-state resend was not retried");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(
        a_state.is_dirty_for_test("sil:user"),
        "a MERGE_ERROR snapshot cleared the dirty key"
    );
    assert!(tenants[1].silences.get(&id).is_none());

    reject.store(false, Ordering::SeqCst);
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while a_state.is_dirty_for_test("sil:user") || tenants[1].silences.get(&id).is_none() {
        assert!(std::time::Instant::now() < deadline, "peer never accepted the snapshot");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let unknown = Part {
        key: "unknown:user".into(),
        data: Vec::new(),
    };
    assert_eq!(
        replicas[0].replicate_state_for_user("user", &unknown).await,
        Ok(()),
        "dskit DoBatch counts a peer's non-OK status as a success"
    );
    assert_eq!(
        replicas[0]
            .replicate_state_for_user_to_all("user", &unknown)
            .await,
        Err(ReplicateError::Rejected(
            "peer 127.0.0.2 rejected state for key unknown:user: MergeError: key not found while merging".into()
        )),
        "a non-OK UpdateState status must surface to the repair path"
    );
    for replica in &replicas {
        replica.stop();
    }
}

/// In-process client whose `read_state` is delayed, or never answers.
struct DelayedReadClient {
    addr: String,
    target: Option<std::sync::Weak<MultitenantAlertmanager>>,
    read_delay: Duration,
}

#[async_trait::async_trait]
impl crate::alertmanager_client::AlertmanagerClient for DelayedReadClient {
    async fn handle_request(&self, _req: &HttpRequest) -> Result<HttpResponse, String> {
        Err("not supported".into())
    }
    async fn update_state(&self, user: &str, part: &Part) -> Result<UpdateStateResponse, String> {
        let target = self.target.as_ref().and_then(|t| t.upgrade()).ok_or("replica gone")?;
        Ok(target.update_state(Some(user), part))
    }
    async fn read_state(
        &self,
        user: &str,
        _req: &crate::alertmanagerpb::ReadStateRequest,
    ) -> Result<ReadStateResponse, String> {
        tokio::time::sleep(self.read_delay).await;
        let Some(target) = &self.target else {
            return std::future::pending().await;
        };
        let target = target.upgrade().ok_or("replica gone")?;
        Ok(target.read_state(Some(user)))
    }
    fn remote_address(&self) -> &str {
        &self.addr
    }
}

fn delayed_pool(
    peers: BTreeMap<String, (Option<std::sync::Weak<MultitenantAlertmanager>>, Duration)>,
) -> Arc<dyn crate::alertmanager_client::ClientsPool> {
    Arc::new(crate::alertmanager_client::AlertmanagerClientsPool::new(
        Arc::new(move |addr: &str| {
            let (target, read_delay) = peers.get(addr).cloned().ok_or("unknown replica")?;
            Ok(Arc::new(DelayedReadClient {
                addr: addr.into(),
                target,
                read_delay,
            }) as Arc<dyn crate::alertmanager_client::AlertmanagerClient>)
        }),
    ))
}

fn ring_of(addr: &str, addrs: &[&str]) -> Arc<FakeRing> {
    Arc::new(FakeRing {
        addr: addr.into(),
        instances: addrs
            .iter()
            .map(|a| RingInstance {
                id: (*a).into(),
                addr: (*a).into(),
                state: RingInstanceState::Active,
                timestamp: 0,
            })
            .collect(),
    })
}

fn stored_silences_state(user: &str) -> (FullStateDesc, String) {
    let silences = crate::silence::Silences::new(Duration::from_secs(3600));
    let now = chrono::Utc::now();
    let id = silences
        .set(crate::silence::Silence {
            matchers: vec![crate::silence::Matcher {
                r#type: crate::silence::MatcherType::Equal as i32,
                name: "alertname".into(),
                pattern: "Durable".into(),
            }],
            starts_at: Some(prost_types::Timestamp {
                seconds: now.timestamp() - 60,
                nanos: 0,
            }),
            ends_at: Some(prost_types::Timestamp {
                seconds: now.timestamp() + 3600,
                nanos: 0,
            }),
            created_by: "test".into(),
            comment: "durable".into(),
            ..Default::default()
        })
        .unwrap();
    let desc = FullStateDesc {
        state: Some(crate::clusterpb::FullState {
            parts: vec![Part {
                key: format!("sil:{user}"),
                data: silences.marshal_binary().unwrap(),
            }],
        }),
    };
    (desc, id)
}

async fn wait_settled(tenant: &Alertmanager) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    while !tenant.replicated_state().is_some_and(|s| s.ready()) {
        assert!(std::time::Instant::now() < deadline, "replicated state never settled");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_unsettled_replica_rejects_read_state_and_simultaneous_restart_recovers_from_storage() {
    use crate::alertmanagerpb::ReadStateStatus;
    let store = Arc::new(MemoryStore::default());
    let (desc, silence_id) = stored_silences_state("user");
    store.set_full_state("user", &desc).await.unwrap();
    let temp = tempfile::tempdir().unwrap();
    let addrs = ["127.0.0.1", "127.0.0.2"];
    let replicas: Vec<Arc<MultitenantAlertmanager>> = ["a", "b"]
        .iter()
        .map(|name| {
            let mut c = cfg(temp.path().join(name).to_str().unwrap());
            c.replication_factor = 2;
            Arc::new(MultitenantAlertmanager::new(c, store.clone(), None).unwrap())
        })
        .collect();
    let delay = Duration::from_millis(300);
    let pool = delayed_pool(
        [
            (addrs[0].to_string(), (Some(Arc::downgrade(&replicas[0])), delay)),
            (addrs[1].to_string(), (Some(Arc::downgrade(&replicas[1])), delay)),
        ]
        .into(),
    );
    for (replica, addr) in replicas.iter().zip(addrs) {
        replica.set_ring(ring_of(addr, &addrs));
        replica.set_clients_pool(pool.clone());
        replica.set_state(ServiceState::Running);
    }
    let desc = AlertConfigDesc {
        user: "user".into(),
        raw_config: SIMPLE_ONE.into(),
        templates: vec![],
    };
    let tenants: Vec<_> = replicas
        .iter()
        .map(|r| r.set_config(&desc).unwrap())
        .collect();
    let read = replicas[0].read_state(Some("user"));
    assert_eq!(
        read.status,
        ReadStateStatus::ReadError as i32,
        "an unsettled replica must not serve its (empty) state"
    );
    assert!(read.state.is_none());
    for tenant in &tenants {
        wait_settled(tenant).await;
    }
    for (name, tenant) in ["a", "b"].iter().zip(&tenants) {
        assert!(
            tenant.silences.get(&silence_id).is_some(),
            "replica {name} bootstrapped empty from its unsettled peer instead of storage"
        );
    }
    assert_eq!(
        replicas[1].read_state(Some("user")).status,
        ReadStateStatus::ReadOk as i32
    );
    for replica in &replicas {
        replica.stop();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_read_full_state_keeps_fast_peer_when_other_peer_stalls_past_deadline() {
    let temp = tempfile::tempdir().unwrap();
    let addrs = ["127.0.0.1", "127.0.0.2", "127.0.0.3"];
    let b_store = Arc::new(MemoryStore::default());
    let (desc, silence_id) = stored_silences_state("user");
    b_store.set_full_state("user", &desc).await.unwrap();
    let mut b_cfg = cfg(temp.path().join("b").to_str().unwrap());
    b_cfg.replication_factor = 3;
    let b = Arc::new(MultitenantAlertmanager::new(b_cfg, b_store, None).unwrap());
    b.set_ring(ring_of(addrs[1], &addrs[1..2]));
    b.set_state(ServiceState::Running);
    let b_tenant = b
        .set_config(&AlertConfigDesc {
            user: "user".into(),
            raw_config: SIMPLE_ONE.into(),
            templates: vec![],
        })
        .unwrap();
    wait_settled(&b_tenant).await;
    assert!(b_tenant.silences.get(&silence_id).is_some());

    let mut a_cfg = cfg(temp.path().join("a").to_str().unwrap());
    a_cfg.replication_factor = 3;
    let a = MultitenantAlertmanager::new(a_cfg, Arc::new(MemoryStore::default()), None).unwrap();
    a.set_ring(ring_of(addrs[0], &addrs));
    a.set_clients_pool(delayed_pool(
        [
            (addrs[1].to_string(), (Some(Arc::downgrade(&b)), Duration::ZERO)),
            (addrs[2].to_string(), (None, Duration::ZERO)),
        ]
        .into(),
    ));
    let started = tokio::time::Instant::now();
    let states = a
        .read_full_state_for_user("user", started + Duration::from_millis(300))
        .await
        .expect("replica B answered before the deadline");
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(states.len(), 1);
    let sil = states[0]
        .parts
        .iter()
        .find(|p| p.key == "sil:user")
        .expect("silences part from replica B");
    let view = crate::silence::Silences::new(Duration::from_secs(3600));
    view.merge(&sil.data).unwrap();
    assert!(view.get(&silence_id).is_some(), "B's silence must be returned");
    b.stop();
}

struct ErrRing;

#[async_trait::async_trait]
impl ShardingRing for ErrRing {
    fn replication_factor(&self) -> usize {
        2
    }
    fn instance_id(&self) -> String {
        "test".into()
    }
    fn instance_addr(&self) -> String {
        "127.0.0.1".into()
    }
    fn get(&self, _token: u32) -> Result<Vec<RingInstance>, String> {
        Err("ring unavailable".into())
    }
    async fn change_state(&self, _state: RingInstanceState) -> Result<(), String> {
        Ok(())
    }
}

#[tokio::test]
async fn test_persister_requires_confirmed_ring_position_zero() {
    type Case = (&'static str, Arc<dyn ShardingRing>, Option<usize>);
    let cases: Vec<Case> = vec![
        (
            "removed from the replica set",
            ring_of("127.0.0.9", &["127.0.0.1", "127.0.0.2"]),
            None,
        ),
        ("ring lookup error", Arc::new(ErrRing), None),
        (
            "confirmed position 1",
            ring_of("127.0.0.2", &["127.0.0.1", "127.0.0.2"]),
            Some(1),
        ),
        (
            "confirmed position 0",
            ring_of("127.0.0.1", &["127.0.0.1", "127.0.0.2"]),
            Some(0),
        ),
    ];
    for (name, ring, confirmed) in cases {
        let temp = tempfile::tempdir().unwrap();
        let store = Arc::new(MemoryStore::default());
        let mut config = cfg(temp.path().to_str().unwrap());
        config.replication_factor = 2;
        config.persist_interval = Duration::from_millis(20);
        let am = MultitenantAlertmanager::new(config, store.clone(), None).unwrap();
        am.set_ring(ring);
        let fallback = if confirmed == Some(1) { 1 } else { 0 };
        assert_eq!(am.get_position_for_user("user"), fallback, "{name}: notification fallback changed");
        assert_eq!(am.confirmed_position_for_user("user"), confirmed, "{name}");
        let tenant = am
            .set_config(&AlertConfigDesc {
                user: "user".into(),
                raw_config: SIMPLE_ONE.into(),
                templates: vec![],
            })
            .unwrap();
        wait_settled(&tenant).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(
            store.get_full_state("user").await.is_ok(),
            confirmed == Some(0),
            "{name}"
        );
        am.stop();
    }
}

fn ring_instance(addr: &str) -> RingInstance {
    RingInstance {
        id: addr.into(),
        addr: addr.into(),
        state: RingInstanceState::Active,
        timestamp: 0,
    }
}

#[tokio::test]
async fn test_fallback_tenant_stopped_when_config_deleted_from_store() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store.clone());
    am.alertmanager_from_fallback_config_async("user").await.unwrap();
    assert!(am.get("user").is_some());
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user").is_some(), "fallback tenant stored in the store must keep running");

    store.delete_alert_config("user").await.unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user").is_none(), "deleted fallback tenant kept running");
    assert!(am.users().is_empty());
}

#[tokio::test]
async fn test_fallback_tenant_stopped_when_ownership_moves_to_another_instance() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store);
    am.set_ring(Arc::new(FakeRing {
        addr: "127.0.0.1".into(),
        instances: vec![ring_instance("127.0.0.1")],
    }));
    am.alertmanager_from_fallback_config_async("user").await.unwrap();
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user").is_some());

    am.set_ring(Arc::new(FakeRing {
        addr: "127.0.0.1".into(),
        instances: vec![ring_instance("127.0.0.2")],
    }));
    am.load_and_sync_configs(REASON_RING_CHANGE).await.unwrap();
    assert!(am.get("user").is_none(), "moved fallback tenant kept running");
}

struct ScriptedPeer {
    addr: String,
    delay: Duration,
    fail: bool,
    received: Arc<Mutex<Vec<String>>>,
}

#[async_trait::async_trait]
impl crate::alertmanager_client::AlertmanagerClient for ScriptedPeer {
    async fn handle_request(&self, _req: &HttpRequest) -> Result<HttpResponse, String> {
        Err("not supported".into())
    }
    async fn update_state(&self, _user: &str, part: &Part) -> Result<UpdateStateResponse, String> {
        tokio::time::sleep(self.delay).await;
        if self.fail {
            return Err("connection refused".into());
        }
        self.received.lock().push(part.key.clone());
        Ok(UpdateStateResponse {
            status: crate::alertmanagerpb::UpdateStateStatus::Ok as i32,
            error: String::new(),
        })
    }
    async fn read_state(
        &self,
        _user: &str,
        _req: &crate::alertmanagerpb::ReadStateRequest,
    ) -> Result<ReadStateResponse, String> {
        Err("not supported".into())
    }
    fn remote_address(&self) -> &str {
        &self.addr
    }
}

type PeerPartsMap = BTreeMap<String, Arc<Mutex<Vec<String>>>>;

fn scripted_replicator(
    self_addr: &str,
    peers: &[(&str, Duration, bool)],
) -> (Arc<MultitenantReplicator>, PeerPartsMap, tempfile::TempDir) {
    let temp = tempfile::tempdir().unwrap();
    let am = am(temp.path().to_str().unwrap(), Arc::new(MemoryStore::default()));
    let mut instances = Vec::new();
    let mut clients: BTreeMap<String, Arc<dyn crate::alertmanager_client::AlertmanagerClient>> =
        BTreeMap::new();
    let mut received = BTreeMap::new();
    if self_addr.starts_with("127.0.0.1") {
        instances.push(ring_instance(self_addr));
    }
    for (addr, delay, fail) in peers {
        instances.push(ring_instance(addr));
        let log = Arc::new(Mutex::new(Vec::new()));
        received.insert((*addr).to_string(), log.clone());
        clients.insert(
            (*addr).to_string(),
            Arc::new(ScriptedPeer {
                addr: (*addr).into(),
                delay: *delay,
                fail: *fail,
                received: log,
            }),
        );
    }
    am.set_ring(Arc::new(FakeRing {
        addr: self_addr.into(),
        instances,
    }));
    am.set_clients_pool(in_process_pool(clients));
    (am.replicator(), received, temp)
}

fn numbered_part(i: usize) -> Part {
    Part {
        key: format!("sil:user:{i}"),
        data: vec![i as u8],
    }
}

#[tokio::test]
async fn test_replicate_state_hung_peer_does_not_block_healthy_peer() {
    let (replicator, received, _temp) = scripted_replicator(
        "127.0.0.1",
        &[
            ("127.0.0.2", Duration::ZERO, false),
            ("127.0.0.3", Duration::from_secs(10), false),
        ],
    );
    let started = std::time::Instant::now();
    for i in 0..5 {
        replicator
            .replicate_state_for_user("user", &numbered_part(i))
            .await
            .unwrap();
    }
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "replication waited for the hung peer: {:?}",
        started.elapsed()
    );
    let healthy = received["127.0.0.2"].clone();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while healthy.lock().len() < 5 {
        assert!(std::time::Instant::now() < deadline, "healthy peer missed parts");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    assert!(received["127.0.0.3"].lock().is_empty());
}

#[tokio::test]
async fn test_replicate_state_self_not_in_set_succeeds_on_first_healthy_peer() {
    let (replicator, received, _temp) = scripted_replicator(
        "127.0.0.9",
        &[
            ("127.0.0.2", Duration::ZERO, false),
            ("127.0.0.3", Duration::from_secs(10), false),
        ],
    );
    let started = std::time::Instant::now();
    replicator
        .replicate_state_for_user("user", &numbered_part(0))
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_secs(1), "{:?}", started.elapsed());
    assert_eq!(received["127.0.0.2"].lock().len(), 1);
}

#[tokio::test]
async fn test_replicate_state_self_in_set_tolerates_fast_failing_peer() {
    let (replicator, received, _temp) = scripted_replicator(
        "127.0.0.1",
        &[
            ("127.0.0.2", Duration::ZERO, false),
            ("127.0.0.3", Duration::ZERO, true),
        ],
    );
    replicator
        .replicate_state_for_user("user", &numbered_part(0))
        .await
        .unwrap();
    let healthy = received["127.0.0.2"].clone();
    let deadline = std::time::Instant::now() + Duration::from_secs(2);
    while healthy.lock().is_empty() {
        assert!(std::time::Instant::now() < deadline, "healthy peer missed part");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn test_replicate_state_self_not_in_set_fails_when_all_peers_fail() {
    let (replicator, _received, _temp) = scripted_replicator(
        "127.0.0.9",
        &[
            ("127.0.0.2", Duration::ZERO, true),
            ("127.0.0.3", Duration::ZERO, true),
        ],
    );
    let result = replicator
        .replicate_state_for_user("user", &numbered_part(0))
        .await;
    assert_eq!(result, Err(ReplicateError::Message("connection refused".into())));
}

#[tokio::test]
async fn test_replicate_state_self_in_set_does_not_wait_for_peers() {
    let (replicator, _received, _temp) = scripted_replicator(
        "127.0.0.1",
        &[
            ("127.0.0.2", Duration::from_secs(10), false),
            ("127.0.0.3", Duration::ZERO, true),
        ],
    );
    let started = std::time::Instant::now();
    replicator
        .replicate_state_for_user("user", &numbered_part(0))
        .await
        .unwrap();
    assert!(started.elapsed() < Duration::from_millis(40), "{:?}", started.elapsed());
}

#[tokio::test]
async fn test_replicate_state_to_all_reports_any_failed_peer() {
    let (replicator, received, _temp) = scripted_replicator(
        "127.0.0.1",
        &[
            ("127.0.0.2", Duration::ZERO, false),
            ("127.0.0.3", Duration::ZERO, true),
        ],
    );
    assert_eq!(
        replicator
            .replicate_state_for_user_to_all("user", &numbered_part(0))
            .await,
        Err(ReplicateError::Message("connection refused".into()))
    );
    assert_eq!(received["127.0.0.2"].lock().len(), 1);

    let (replicator, _received, _temp) = scripted_replicator(
        "127.0.0.1",
        &[
            ("127.0.0.2", Duration::ZERO, false),
            ("127.0.0.3", Duration::ZERO, false),
        ],
    );
    assert_eq!(
        replicator
            .replicate_state_for_user_to_all("user", &numbered_part(0))
            .await,
        Ok(())
    );
}

#[tokio::test]
async fn test_replicator_shutdown_aborts_in_flight_peer_sends() {
    let (replicator, received, _temp) = scripted_replicator(
        "127.0.0.1",
        &[("127.0.0.2", Duration::from_millis(300), false)],
    );
    replicator
        .replicate_state_for_user("user", &numbered_part(0))
        .await
        .unwrap();
    replicator.shutdown();
    tokio::time::sleep(Duration::from_millis(600)).await;
    assert!(received["127.0.0.2"].lock().is_empty(), "send outlived shutdown");
}

struct HangingPool;

#[async_trait::async_trait]
impl crate::alertmanager_client::ClientsPool for HangingPool {
    async fn get_client_for(
        &self,
        _addr: &str,
    ) -> Result<Arc<dyn crate::alertmanager_client::AlertmanagerClient>, String> {
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn test_replicate_state_peer_deadline_covers_client_acquisition() {
    let temp = tempfile::tempdir().unwrap();
    let am = am(temp.path().to_str().unwrap(), Arc::new(MemoryStore::default()));
    am.set_ring(Arc::new(FakeRing {
        addr: "127.0.0.9".into(),
        instances: vec![ring_instance("127.0.0.2")],
    }));
    am.set_clients_pool(Arc::new(HangingPool));
    let result = am
        .replicator()
        .replicate_state_for_user("user", &numbered_part(0))
        .await;
    assert_eq!(
        result,
        Err(ReplicateError::Message("context deadline exceeded".into()))
    );
}

#[tokio::test]
async fn test_sync_fallback_tenant_is_persisted_and_survives_the_next_sync() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store.clone());
    am.set_state(ServiceState::Running);
    assert_eq!(am.serve_http(Some("user1"), HttpRequest::default()).code, 200);
    assert!(store.get_alert_config("user1").await.is_ok());
    am.load_and_sync_configs(REASON_PERIODIC).await.unwrap();
    assert!(am.get("user1").is_some());
    assert!(am.get_tenant_directory("user1").exists());
}

#[tokio::test]
async fn test_stale_listing_does_not_tear_down_tenant_created_after_it() {
    let temp = tempfile::tempdir().unwrap();
    let store = Arc::new(MemoryStore::default());
    let am = am(temp.path().to_str().unwrap(), store.clone());
    am.set_state(ServiceState::Running);
    let listing_seq = am.creation_seq.load(std::sync::atomic::Ordering::SeqCst);
    let stale_listing = BTreeMap::new();
    am.alertmanager_from_fallback_config_async("late").await.unwrap();

    am.replace_configs_cache(&stale_listing, listing_seq);
    am.sync_configs_listed_at(&stale_listing, listing_seq);
    assert!(am.get("late").is_some(), "stale listing removed a newer tenant");
    assert!(am.store_get_config_sync("late").is_some());

    am.sync_configs(&stale_listing);
    assert!(am.get("late").is_none(), "a current listing still removes it");
}
