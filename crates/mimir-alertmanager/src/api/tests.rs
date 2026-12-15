// Upstream test ports for api.go.

use super::*;
use crate::api::api_test_store::MemoryStore;

const VALID: &str = "route:\n  receiver: r\nreceivers:\n- name: r\n";
const SIMPLE: &str = "route:\n  receiver: dummy\nreceivers:\n- name: dummy\n";

struct Limits {
    config_size: usize,
    templates: usize,
    template_size: usize,
}

impl ConfigLimits for Limits {
    fn alertmanager_max_config_size(&self, _user: &str) -> usize {
        self.config_size
    }
    fn alertmanager_max_templates_count(&self, _user: &str) -> usize {
        self.templates
    }
    fn alertmanager_max_template_size(&self, _user: &str) -> usize {
        self.template_size
    }
}

#[derive(Default)]
struct ApiCfg {
    sns: bool,
}
impl AlertmanagerApiConfig for ApiCfg {
    fn utf8_migration_logging(&self) -> bool {
        false
    }
    fn require_explicit_sns_receiver_credentials(&self) -> bool {
        self.sns
    }
}

fn config(payload: &str) -> Vec<u8> {
    format!(
        "alertmanager_config: |\n{}",
        payload
            .lines()
            .map(|line| format!("  {line}\n"))
            .collect::<String>()
    )
    .into_bytes()
}

// Upstream: pkg/alertmanager/api_test.go::TestAMConfigValidationAPI
#[tokio::test]
async fn test_am_config_validation_api() {
    let store = MemoryStore::default();
    let limits = Limits {
        config_size: 0,
        templates: 0,
        template_size: 0,
    };
    let cfg = ApiCfg::default();
    let resp = set_user_config(&store, Some("testing"), &config(VALID), &limits, &cfg).await;
    assert_eq!(resp.status, 201);

    let bad = "route:\n  receiver: missing\nreceivers:\n- name: r\n";
    let resp = set_user_config(&store, Some("testing"), &config(bad), &limits, &cfg).await;
    assert_eq!(resp.status, 400);
    assert!(String::from_utf8_lossy(&resp.body).contains("undefined receiver"));

    let file_cfg = "global:\n  http_config:\n    bearer_token_file: /secret\nroute:\n  receiver: r\nreceivers:\n- name: r\n";
    let resp = set_user_config(&store, Some("testing"), &config(file_cfg), &limits, &cfg).await;
    assert_eq!(resp.status, 400);
    assert_eq!(
        String::from_utf8_lossy(&resp.body).trim(),
        format!("error validating Alertmanager config: {ERR_FILE_NOT_ALLOWED}")
    );

    let template = "alertmanager_config: |\n  route:\n    receiver: r\n  receivers:\n  - name: r\ntemplate_files:\n  \"bad.tmpl\": \"{{ invalid Go template }}\"\n".to_string();
    let resp = set_user_config(&store, Some("testing"), template.as_bytes(), &limits, &cfg).await;
    assert_eq!(resp.status, 400);
    assert!(String::from_utf8_lossy(&resp.body).contains("invalid"));

    let unclosed = "alertmanager_config: |\n  route:\n    receiver: r\n  receivers:\n  - name: r\ntemplate_files:\n  \"bad.tmpl\": \"{{ if .Broken\"\n";
    let resp = set_user_config(&store, Some("testing"), unclosed.as_bytes(), &limits, &cfg).await;
    assert_eq!(resp.status, 400);
    assert_eq!(
        String::from_utf8_lossy(&resp.body).trim(),
        "error validating Alertmanager config: template: bad.tmpl:1: unclosed action"
    );

    let multiline_bad = "alertmanager_config: |\n  route:\n    receiver: r\n  receivers:\n  - name: r\ntemplate_files:\n  \"multi.tmpl\": |\n    {{ define \"ok\" }}hi{{ end }}\n    {{ define \"bad\" }}\n    {{ unknownFunc .Status }}\n    {{ end }}\n";
    let resp =
        set_user_config(&store, Some("testing"), multiline_bad.as_bytes(), &limits, &cfg).await;
    assert_eq!(resp.status, 400);
    assert_eq!(
        String::from_utf8_lossy(&resp.body).trim(),
        "error validating Alertmanager config: template: multi.tmpl:3: function \"unknownFunc\" not defined"
    );

    // F20/F63: earlier semantic error must beat later syntax error in config admission.
    let competing = "alertmanager_config: |\n  route:\n    receiver: r\n  receivers:\n  - name: r\ntemplate_files:\n  \"order.tmpl\": \"{{ earlyBad }} {{ if .Unclosed\"\n";
    let resp = set_user_config(&store, Some("testing"), competing.as_bytes(), &limits, &cfg).await;
    assert_eq!(resp.status, 400);
    assert_eq!(
        String::from_utf8_lossy(&resp.body).trim(),
        "error validating Alertmanager config: template: order.tmpl:1: function \"earlyBad\" not defined"
    );

    let route = "alertmanager_config: |\n  route:\n    receiver: r\n  receivers:\n  - name: r\n";
    for (files, templates, want) in [
        ("\"/absolute/filepath\": \"t\"", "", r#"invalid template name "/absolute/filepath": the template name cannot contain any path"#),
        ("\"../filepath\": \"t\"", "", r#"invalid template name "../filepath": the template name cannot contain any path"#),
        ("\"sub/x.tmpl\": \"t\"", "", r#"invalid template name "sub/x.tmpl": the template name cannot contain any path"#),
        ("\"good.tpl\": \"good\"\n  \".\": \"bad\"", "", r#"invalid template name ".""#),
        ("", "  templates:\n  - \"/\"\n", r#"invalid template name "/": the template name cannot contain any path"#),
        ("", "  templates:\n  - \"///\"\n", r#"invalid template name "///": the template name cannot contain any path"#),
        ("", "  templates:\n  - \"../filepath\"\n", r#"invalid template name "../filepath": the template name cannot contain any path"#),
    ] {
        let mut body = format!("{route}{templates}");
        if !files.is_empty() {
            body.push_str(&format!("template_files:\n  {files}\n"));
        }
        let resp = set_user_config(&store, Some("testing"), body.as_bytes(), &limits, &cfg).await;
        assert_eq!(resp.status, 400, "{body}");
        assert_eq!(
            String::from_utf8_lossy(&resp.body).trim(),
            format!("error validating Alertmanager config: {want}"),
            "{body}"
        );
    }

    let sns = ApiCfg { sns: true };
    let sns_cfg = "route:\n  receiver: r\nreceivers:\n- name: r\n  sns_configs:\n  - topic_arn: arn:aws:sns:us-east-2:111111111111:My-Topic\n";
    let resp = set_user_config(&store, Some("testing"), &config(sns_cfg), &limits, &sns).await;
    assert_eq!(resp.status, 400);
    assert!(String::from_utf8_lossy(&resp.body).contains(ERR_SNS_CREDENTIALS_REQUIRED));

    let limits = Limits {
        config_size: 10,
        templates: 0,
        template_size: 0,
    };
    let resp = set_user_config(&store, Some("testing"), &config(VALID), &limits, &cfg).await;
    assert_eq!(resp.status, 400);
    assert!(String::from_utf8_lossy(&resp.body).contains("too big"));
}

// Upstream: pkg/alertmanager/api_test.go::TestMultitenantAlertmanager_DeleteUserConfig
#[tokio::test]
async fn test_multitenant_alertmanager_delete_user_config() {
    let store = MemoryStore::default();
    store
        .set_alert_config(&AlertConfigDesc {
            user: "test_user".into(),
            raw_config: "config".into(),
            templates: vec![],
        })
        .await
        .unwrap();
    let resp = delete_user_config(&store, None).await;
    assert_eq!(resp.status, 401);
    assert_eq!(store.list_all_users().await.unwrap().len(), 1);
    let resp = delete_user_config(&store, Some("test_user")).await;
    assert_eq!(resp.status, 200);
    assert!(store.list_all_users().await.unwrap().is_empty());
    let resp = delete_user_config(&store, Some("test_user")).await;
    assert_eq!(resp.status, 200);
}

// Upstream: pkg/alertmanager/api_test.go::TestAMConfigListUserConfig
#[tokio::test]
async fn test_am_config_list_user_config() {
    let store = MemoryStore::default();
    for user in ["user1", "user2"] {
        store
            .set_alert_config(&AlertConfigDesc {
                user: user.into(),
                raw_config: SIMPLE.into(),
                templates: vec![],
            })
            .await
            .unwrap();
    }
    let resp = list_all_configs(&store).await;
    assert_eq!(resp.status, 200);
    assert_eq!(resp.headers["Content-Type"], "application/yaml");
    let body = String::from_utf8(resp.body).unwrap();
    let parsed: BTreeMap<String, UserConfig> = serde_yaml::from_str(&body).unwrap();
    assert_eq!(parsed.len(), 2);
    assert_eq!(parsed["user1"].alertmanager_config, SIMPLE);
    assert!(parsed["user1"].template_files.is_empty());
}

#[tokio::test]
async fn list_all_configs_uses_yaml_v3_four_space_indent() {
    let store = MemoryStore::default();
    store
        .set_alert_config(&AlertConfigDesc {
            user: "tenant-a".into(),
            raw_config: "route:\n  receiver: default\nreceivers:\n  - name: default\n".into(),
            templates: vec![],
        })
        .await
        .unwrap();
    let resp = list_all_configs(&store).await;
    assert_eq!(
        String::from_utf8(resp.body).unwrap(),
        "tenant-a:\n    template_files: {}\n    alertmanager_config: |\n        route:\n          receiver: default\n        receivers:\n          - name: default\n"
    );
}

// Upstream: pkg/alertmanager/api_test.go::TestValidateAlertmanagerConfig
#[test]
fn test_validate_alertmanager_config() {
    let cfg = ApiCfg::default();
    let parse = |yaml: &str| {
        let value: serde_yaml::Value = serde_yaml::from_str(yaml).unwrap();
        validate_alertmanager_config(&value, &cfg)
    };
    assert_eq!(
        parse("basic_auth:\n  password_file: /secrets"),
        Err(ERR_FILE_NOT_ALLOWED.into())
    );
    assert_eq!(
        parse("http_headers:\n  Cache-Control:\n    files: [/secret]"),
        Err(ERR_HTTP_HEADER_FILE_NOT_ALLOWED.into())
    );
    assert_eq!(
        parse("oauth2:\n  proxy_url: http://example.com"),
        Err(ERR_PROXY_URL_NOT_ALLOWED.into())
    );
    assert_eq!(
        parse("oauth2:\n  proxy_from_environment: true"),
        Err(ERR_PROXY_FROM_ENVIRONMENT_URL_NOT_ALLOWED.into())
    );
    assert_eq!(
        parse("tls_config:\n  ca_file: /cert"),
        Err(ERR_FILE_NOT_ALLOWED.into())
    );
    assert_eq!(
        parse("tls_config:\n  cert: cert"),
        Err(ERR_TLS_CONFIG_NOT_ALLOWED.into())
    );
    let sns = ApiCfg { sns: true };
    let value: serde_yaml::Value =
        serde_yaml::from_str("sns_configs:\n- sigv4:\n    access_key: a\n    secret_key: b")
            .unwrap();
    assert!(validate_alertmanager_config(&value, &sns).is_ok());
    let value: serde_yaml::Value =
        serde_yaml::from_str("sns_configs:\n- sigv4:\n    secret_key: b").unwrap();
    assert_eq!(
            validate_alertmanager_config(&value, &sns),
            Err("must provide a AWS SigV4 Access key and Secret Key if credentials are specified in the SigV4 config".into())
        );
}

#[test]
fn test_validate_user_config_uses_unique_temp_dirs_concurrently() {
    let desc = AlertConfigDesc {
        user: "race".into(),
        raw_config: "route:\n  receiver: r\nreceivers:\n- name: r\n".into(),
        templates: vec![crate::alertspb::TemplateDesc {
            filename: "a.tmpl".into(),
            body: "{{ define \"a\" }}ok{{ end }}".into(),
        }],
    };
    let handles: Vec<_> = (0..16)
        .map(|_| {
            let desc = desc.clone();
            std::thread::spawn(move || {
                let limits = Limits {
                    config_size: 0,
                    templates: 0,
                    template_size: 0,
                };
                (0..20)
                    .map(|_| validate_user_config(&desc, &limits, &ApiCfg::default()))
                    .collect::<Vec<_>>()
            })
        })
        .collect();
    for h in handles {
        for r in h.join().unwrap() {
            assert_eq!(r, Ok(()));
        }
    }
}

#[test]
fn test_safe_template_filepath() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let file = dir.join("test.tmpl");
    std::fs::write(&file, "x").unwrap();
    assert_eq!(safe_template_filepath(dir, "test.tmpl").unwrap(), file);
    assert!(safe_template_filepath(dir, "../test.tmpl").is_err());
    assert!(safe_template_filepath(dir, ".").is_err());
    assert!(safe_template_filepath(dir, "").is_err());
}

#[test]
fn test_store_template_file() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("templates").join("some-template");
    assert!(store_template_file(&path, "content").unwrap());
    assert!(store_template_file(&path, "new content").unwrap());
    assert!(!store_template_file(&path, "new content").unwrap());
}

#[test]
fn test_validate_config_edge_cases() {
    let cfg = ApiCfg::default();
    let sns = ApiCfg { sns: true };
    let cases = [
            ("route:\n  receiver: r\nreceivers:\n- name: r\n  webhook_configs:\n  - url: http://localhost\n    http_config:\n      oauth2:\n        proxy_url: http://localhost\n", ERR_PROXY_URL_NOT_ALLOWED),
            ("route:\n  receiver: r\nreceivers:\n- name: r\n  webhook_configs:\n  - url: http://localhost\n    http_config:\n      oauth2:\n        proxy_from_environment: true\n", ERR_PROXY_FROM_ENVIRONMENT_URL_NOT_ALLOWED),
            ("route:\n  receiver: r\nreceivers:\n- name: r\n  sns_configs:\n  - topic_arn: arn\n    use_aws_http_client: true\n    sigv4:\n      access_key: a\n      secret_key: b\n", ERR_SNS_USE_AWS_HTTP_CLIENT_NOT_ALLOWED),
            ("route:\n  receiver: r\nreceivers:\n- name: r\n  sns_configs:\n  - topic_arn: arn\n    sigv4:\n      access_key: a\n", "must provide a AWS SigV4 Access key and Secret Key if credentials are specified in the SigV4 config"),
        ];
    for (yaml, expected) in cases {
        let value: serde_yaml::Value = serde_yaml::from_str(yaml).unwrap();
        assert_eq!(
            validate_alertmanager_config(&value, &sns),
            Err(expected.into())
        );
    }
    let value: serde_yaml::Value = serde_yaml::from_str("route:\n  receiver: r\nreceivers:\n- name: r\n  webhook_configs:\n  - url: http://localhost\n    http_config:\n      proxy_url: http://localhost\n      proxy_from_environment: true\n").unwrap();
    assert!(validate_alertmanager_config(&value, &cfg).is_ok());
}

#[test]
fn test_validate_user_config_templates_and_limits() {
    let limits = Limits {
        config_size: 0,
        templates: 1,
        template_size: 5,
    };
    let cfg = ApiCfg::default();
    let desc = AlertConfigDesc {
        user: "u".into(),
        raw_config:
            "route:\n  receiver: r\nreceivers:\n- name: r\ntemplates:\n- 'a.tmpl'\n- '../b.tmpl'\n"
                .into(),
        templates: vec![],
    };
    assert!(validate_user_config(&desc, &limits, &cfg).is_err());
    let desc = AlertConfigDesc {
        user: "u".into(),
        raw_config: "route:\n  receiver: r\nreceivers:\n- name: r\n".into(),
        templates: vec![
            crate::alertspb::TemplateDesc {
                filename: "a".into(),
                body: "123456".into(),
            },
            crate::alertspb::TemplateDesc {
                filename: "b".into(),
                body: "x".into(),
            },
        ],
    };
    assert!(validate_user_config(&desc, &limits, &cfg)
        .unwrap_err()
        .contains("too many templates"));
    let desc = AlertConfigDesc {
        user: "u".into(),
        raw_config: "route:\n  receiver: r\nreceivers:\n- name: r\n".into(),
        templates: vec![crate::alertspb::TemplateDesc {
            filename: "a".into(),
            body: "123456".into(),
        }],
    };
    assert!(validate_user_config(&desc, &limits, &cfg)
        .unwrap_err()
        .contains("too big"));
}

#[tokio::test]
async fn test_get_user_config_states() {
    let store = MemoryStore::default();
    assert_eq!(get_user_config(&store, None).await.status, 401);
    assert_eq!(get_user_config(&store, Some("missing")).await.status, 404);
    store
        .set_alert_config(&AlertConfigDesc {
            user: "u".into(),
            raw_config: "x".into(),
            templates: vec![crate::alertspb::TemplateDesc {
                filename: "t".into(),
                body: "b".into(),
            }],
        })
        .await
        .unwrap();
    let resp = get_user_config(&store, Some("u")).await;
    assert_eq!(resp.status, 200);
    let parsed: UserConfig = serde_yaml::from_slice(&resp.body).unwrap();
    assert_eq!(parsed.alertmanager_config, "x");
    assert_eq!(parsed.template_files["t"], "b");
    assert_eq!(
        set_user_config(
            &store,
            Some("u"),
            b"not: [valid",
            &Limits {
                config_size: 0,
                templates: 0,
                template_size: 0
            },
            &ApiCfg::default()
        )
        .await
        .status,
        400
    );
    assert_eq!(
        set_user_config(
            &store,
            None,
            b"",
            &Limits {
                config_size: 0,
                templates: 0,
                template_size: 0
            },
            &ApiCfg::default()
        )
        .await
        .status,
        401
    );
}

#[test]
fn test_validate_alertmanager_config_http_config_extensions() {
    let cfg = ApiCfg::default();
    let parse = |yaml: &str| {
        let value: serde_yaml::Value = serde_yaml::from_str(yaml).unwrap();
        validate_alertmanager_config(&value, &cfg)
    };
    assert_eq!(
        parse("basic_auth:\n  username: u\n  password: p\nproxy_url: http://p\nproxy_connect_header:\n  X-File_file:\n    - v\nhttp_headers:\n  X_file:\n    values: [a]\n    secrets: [b]\n"),
        Ok(())
    );
    assert_eq!(
        parse("basic_auth:\n  username_file: /secrets"),
        Err(ERR_FILE_NOT_ALLOWED.into())
    );
    assert_eq!(
        parse("authorization:\n  credentials_file: /secrets"),
        Err(ERR_FILE_NOT_ALLOWED.into())
    );
    assert_eq!(
        parse("http_headers:\n  X-A:\n    values: [a]\n  X-B:\n    files: [/secret]"),
        Err(ERR_HTTP_HEADER_FILE_NOT_ALLOWED.into())
    );
    assert_eq!(
        parse("oauth2:\n  tls_config:\n    key: k"),
        Err(ERR_TLS_CONFIG_NOT_ALLOWED.into())
    );
}

#[test]
fn test_validate_http_config_public_covers_new_fields() {
    let parse = |yaml: &str| -> HttpConfig { serde_yaml::from_str(yaml).unwrap() };
    assert_eq!(
        validate_http_config_public(&parse(
            "basic_auth:\n  username: u\n  password: p\nhttp_headers:\n  X-A:\n    values: [a]\nproxy_url: http://p\nproxy_connect_header:\n  X-P: [v]\n"
        )),
        Ok(())
    );
    assert_eq!(
        validate_http_config_public(&parse("basic_auth:\n  password_file: /p")),
        Err(ERR_FILE_NOT_ALLOWED.into())
    );
    assert_eq!(
        validate_http_config_public(&parse("basic_auth:\n  username_file: /u")),
        Err(ERR_FILE_NOT_ALLOWED.into())
    );
    assert_eq!(
        validate_http_config_public(&parse("http_headers:\n  X-A:\n    files: [/f]")),
        Err(ERR_HTTP_HEADER_FILE_NOT_ALLOWED.into())
    );
    assert_eq!(
        validate_http_config_public(&parse("tls_config:\n  key: k\n  cert: c")),
        Err(ERR_TLS_CONFIG_NOT_ALLOWED.into())
    );
    let oauth = "oauth2:\n  client_id: i\n  token_url: http://t\n";
    assert_eq!(
        validate_http_config_public(&parse(&format!("{oauth}  proxy_url: http://p\n"))),
        Err(ERR_PROXY_URL_NOT_ALLOWED.into())
    );
    assert_eq!(
        validate_http_config_public(&parse(&format!("{oauth}  proxy_from_environment: true\n"))),
        Err(ERR_PROXY_FROM_ENVIRONMENT_URL_NOT_ALLOWED.into())
    );
    assert_eq!(
        validate_http_config_public(&parse(&format!("{oauth}  tls_config:\n    ca: pem\n"))),
        Err(ERR_TLS_CONFIG_NOT_ALLOWED.into())
    );
    assert_eq!(
        validate_http_config_public(&parse(&format!("{oauth}  client_certificate_key_file: /k\n"))),
        Err(ERR_FILE_NOT_ALLOWED.into())
    );
}
