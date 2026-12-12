//! Ported upstream tests for `pkg/alertmanager/alertspb/compat.go`.

use std::collections::HashMap;

use mimir_proto::alertspb::{parse_templates, to_proto, ERR_NOT_FOUND};

// Upstream: pkg/alertmanager/alertspb/compat.go::ErrNotFound (custom helper coverage)
#[test]
fn upstream_alertspb_custom_err_not_found() {
    assert_eq!(ERR_NOT_FOUND, "alertmanager storage object not found");
}

// Upstream: pkg/alertmanager/alertspb/compat.go::ToProto and ParseTemplates (custom helper coverage)
#[test]
fn upstream_alertspb_custom_to_proto_and_parse_templates() {
    let mut templates = HashMap::new();
    templates.insert(
        "a.tmpl".to_string(),
        "{{ define \"a\" }}a{{ end }}".to_string(),
    );
    templates.insert(
        "b.tmpl".to_string(),
        "{{ define \"b\" }}b{{ end }}".to_string(),
    );

    let desc = to_proto("alertmanager config", &templates, "user-1");
    assert_eq!(desc.user, "user-1");
    assert_eq!(desc.raw_config, "alertmanager config");
    assert_eq!(desc.templates.len(), 2);
    assert_eq!(desc.templates[0].filename, "a.tmpl");
    assert_eq!(desc.templates[1].filename, "b.tmpl");
    assert_eq!(parse_templates(&desc), templates);

    let empty = to_proto("", &HashMap::new(), "");
    assert!(empty.templates.is_empty());
    assert!(parse_templates(&empty).is_empty());
}
