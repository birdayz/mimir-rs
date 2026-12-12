//! Effective YAML for non-core Mimir config sections, with secrets left unmasked.
//!
//! Ported from github.com/grafana/mimir/pkg/mimir/mimir.go (schema defaults + YAML + CLI
//! flag precedence) and crates/mimir-cmd/src/cli.rs build_block_yaml's flag-to-YAML mapping.

use serde::de::DeserializeOwned;
use serde_yaml::{Mapping, Value};

use crate::duration::{format_go_duration, GoDuration};
use crate::error::ConfigError;
use crate::schema::{FieldKind, SchemaBlock, SchemaField, HIDDEN_TOP_BLOCKS};
use crate::MimirConfig;

impl MimirConfig {
    /// Returns the effective YAML value of a non-core top-level section.
    ///
    /// This is the unmasked counterpart of `mimir_cmd::cli::effective_config_yaml` for one
    /// section: schema defaults are overlaid with `extra_sections[section]`, then with CLI
    /// flag values recorded in `extra_cli_flag_values`. Secret fields keep their real values.
    pub fn effective_section_value_unmasked(
        &self,
        section: &str,
    ) -> Result<serde_yaml::Value, ConfigError> {
        if section.is_empty() {
            return Err(ConfigError::Validation(
                "config section name must not be empty".to_string(),
            ));
        }

        let block = find_extra_or_hidden_block(section);
        let existing = self.extra_sections.get(section);

        match block {
            Some(block) => Ok(Value::Mapping(build_section_mapping(block, existing, self))),
            None => match existing {
                Some(value) => Ok(value.clone()),
                None => Err(ConfigError::Validation(format!(
                    "unknown config section {section:?}"
                ))),
            },
        }
    }

    /// Deserializes the effective unmasked YAML of a non-core top-level section into `T`.
    pub fn deserialize_extra_section<T: DeserializeOwned>(
        &self,
        section: &str,
    ) -> Result<T, ConfigError> {
        let value = self.effective_section_value_unmasked(section)?;
        serde_yaml::from_value(value)
            .map_err(|e| ConfigError::Yaml(format!("can't unmarshal {section} config: {e}")))
    }
}

fn find_extra_or_hidden_block(name: &str) -> Option<&'static SchemaBlock> {
    crate::schema::find_top_block(name)
        .or_else(|| HIDDEN_TOP_BLOCKS.iter().find(|b| b.name == name))
}

fn build_section_mapping(
    block: &SchemaBlock,
    yaml_val: Option<&Value>,
    cfg: &MimirConfig,
) -> Mapping {
    let mut out = Mapping::new();
    let yaml_map = yaml_val.and_then(Value::as_mapping);

    for field in block.fields {
        let yaml_key = Value::String(field.name.to_string());
        let val = if !field.flag.is_empty() {
            if let Some(cli_val) = cfg.extra_cli_flag_value(field.flag) {
                parse_cli_value_for_yaml(field.kind, cli_val)
            } else if let Some(explicit) = yaml_map.and_then(|m| m.get(&yaml_key)) {
                explicit_or_default(field, explicit)
            } else {
                field_default_yaml_value(field)
            }
        } else if let Some(explicit) = yaml_map.and_then(|m| m.get(&yaml_key)) {
            explicit_or_default(field, explicit)
        } else {
            field_default_yaml_value(field)
        };
        let val = match field.kind {
            FieldKind::Bytes => match &val {
                Value::String(s) => bytes_yaml_value(s),
                Value::Number(n) => n
                    .as_u64()
                    .map(|n| Value::String(crate::types::HumanBytes(n).to_string()))
                    .unwrap_or(val),
                _ => val,
            },
            FieldKind::SecretOmitEmpty if secret_yaml_value_is_empty(&val) => continue,
            _ => val,
        };
        out.insert(yaml_key, val);
    }

    for sub in block.blocks {
        let sub_key = Value::String(sub.name.to_string());
        let sub_yaml = yaml_map.and_then(|m| m.get(&sub_key));
        let sub_map = build_section_mapping(sub, sub_yaml, cfg);
        out.insert(sub_key, Value::Mapping(sub_map));
    }

    out
}

fn explicit_or_default(field: &SchemaField, explicit: &Value) -> Value {
    if explicit.is_null() {
        match field.kind {
            FieldKind::StringList => Value::Sequence(Vec::new()),
            FieldKind::Other if field.default_str == "{}" => Value::Mapping(Mapping::new()),
            _ => field_default_yaml_value(field),
        }
    } else {
        explicit.clone()
    }
}

/// A secret is empty when its YAML value unmarshals into an empty string (`""`, `null`, `~`).
fn secret_yaml_value_is_empty(v: &Value) -> bool {
    match v {
        Value::Null => true,
        Value::String(s) => s.is_empty(),
        _ => false,
    }
}

fn field_default_yaml_value(field: &SchemaField) -> Value {
    if field.name == "instance_interface_names" && field.kind == FieldKind::StringList {
        return Value::Sequence(
            mimir_common::netutil::default_instance_interface_names()
                .into_iter()
                .map(Value::String)
                .collect(),
        );
    }
    if field.default_str == "<hostname>" && field.kind == FieldKind::String {
        return Value::String(crate::ingester::default_hostname());
    }
    default_yaml_value(field.kind, field.default_str)
}

/// `flagext.Bytes.MarshalYAML`: the parsed size in `units.Base2Bytes.String()` form.
fn bytes_yaml_value(raw: &str) -> Value {
    match crate::types::HumanBytes::parse(raw) {
        Ok(n) => Value::String(crate::types::HumanBytes(n).to_string()),
        Err(_) => Value::String(raw.to_string()),
    }
}

fn default_yaml_value(kind: FieldKind, default_str: &str) -> Value {
    match kind {
        FieldKind::Bool => Value::Bool(default_str == "true"),
        FieldKind::Int => default_str
            .parse::<i64>()
            .map(|n| Value::Number(n.into()))
            .unwrap_or_else(|_| Value::Number(0.into())),
        FieldKind::Float => default_str
            .parse::<f64>()
            .ok()
            .and_then(|n| serde_yaml::to_value(n).ok())
            .unwrap_or_else(|| Value::Number(0.into())),
        FieldKind::Duration => {
            if let Ok(ns) = default_str.parse::<i64>() {
                Value::String(format_go_duration(ns))
            } else if default_str.is_empty() {
                Value::String("0s".to_string())
            } else {
                Value::String(default_str.to_string())
            }
        }
        FieldKind::String => Value::String(default_str.to_string()),
        FieldKind::Bytes => bytes_yaml_value(default_str),
        FieldKind::StringList => {
            if default_str.is_empty() || default_str == "[]" {
                Value::Sequence(Vec::new())
            } else {
                Value::Sequence(
                    default_str
                        .split(',')
                        .map(|s| Value::String(s.to_string()))
                        .collect(),
                )
            }
        }
        FieldKind::Other if default_str == "{}" => Value::Mapping(Mapping::new()),
        FieldKind::Other | FieldKind::Secret | FieldKind::SecretOmitEmpty => {
            Value::String(default_str.to_string())
        }
    }
}

fn parse_cli_value_for_yaml(kind: FieldKind, raw: &str) -> Value {
    match kind {
        FieldKind::Bool => Value::Bool(crate::types::parse_go_bool(raw).unwrap_or(false)),
        FieldKind::Int => crate::flags::go_parse_int(raw)
            .map(|n| Value::Number(n.into()))
            .unwrap_or_else(|_| Value::String(raw.to_string())),
        FieldKind::Float => raw
            .parse::<f64>()
            .ok()
            .and_then(|n| serde_yaml::to_value(n).ok())
            .unwrap_or_else(|| Value::String(raw.to_string())),
        FieldKind::Duration => {
            if let Ok(d) = raw.parse::<GoDuration>() {
                Value::String(d.to_string())
            } else {
                Value::String(raw.to_string())
            }
        }
        FieldKind::String => Value::String(raw.to_string()),
        FieldKind::Bytes => bytes_yaml_value(raw),
        FieldKind::StringList => {
            if raw.is_empty() {
                Value::Sequence(Vec::new())
            } else {
                Value::Sequence(
                    raw.split(',')
                        .map(|s| Value::String(s.to_string()))
                        .collect(),
                )
            }
        }
        FieldKind::Other | FieldKind::Secret | FieldKind::SecretOmitEmpty => {
            Value::String(raw.to_string())
        }
    }
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    use super::*;
    use crate::flags::FlagSet;
    use crate::types::StringSliceCSV;

    #[derive(Debug, Deserialize)]
    struct VaultSection {
        enabled: bool,
        url: String,
        mount_path: String,
        auth: VaultAuth,
    }

    #[derive(Debug, Deserialize)]
    struct VaultAuth {
        #[serde(rename = "type")]
        auth_type: String,
        approle: VaultAppRole,
    }

    #[derive(Debug, Deserialize)]
    struct VaultAppRole {
        role_id: String,
        secret_id: String,
        wrapping_token: bool,
        mount_path: String,
    }

    const VAULT_YAML: &str = r#"
vault:
  enabled: true
  url: http://vault.example:8200
  mount_path: secret
  auth:
    type: approle
    approle:
      role_id: yaml-role
      secret_id: yaml-secret
      wrapping_token: true
"#;

    fn load(yaml: &str) -> MimirConfig {
        let mut cfg = MimirConfig::default();
        cfg.load_config_from_bytes(yaml.as_bytes(), false)
            .expect("load test config");
        cfg
    }

    struct Target {
        cfg: MimirConfig,
    }

    fn parse_flags(cfg: MimirConfig, args: &[&str]) -> MimirConfig {
        let mut target = Target { cfg };
        let mut fs = FlagSet::new();
        target
            .cfg
            .register_flags_into(&mut fs, |t: &Target| &t.cfg, |t: &mut Target| &mut t.cfg);
        let owned: Vec<String> = args.iter().map(|s| s.to_string()).collect();
        fs.parse(&mut target, &owned).expect("parse flags");
        target.cfg
    }

    #[test]
    fn effective_section_value_unmasked_merges_schema_yaml_and_cli_without_masking() {
        let cfg = load(VAULT_YAML);
        let cfg = parse_flags(
            cfg,
            &[
                "-vault.auth.approle.role-id=cli-role",
                "-vault.auth.approle.secret-id=cli-secret",
                "-vault.auth.approle.wrapping-token=false",
            ],
        );

        let value = cfg
            .effective_section_value_unmasked("vault")
            .expect("vault section");
        let approle = &value["auth"]["approle"];
        assert_eq!(approle["role_id"], Value::String("cli-role".to_string()));
        assert_eq!(
            approle["secret_id"],
            Value::String("cli-secret".to_string())
        );
        assert_eq!(approle["wrapping_token"], Value::Bool(false));
        assert_eq!(approle["mount_path"], Value::String(String::new()));
        assert_eq!(value["enabled"], Value::Bool(true));
        assert_eq!(
            value["url"],
            Value::String("http://vault.example:8200".to_string())
        );
        assert_eq!(value["mount_path"], Value::String("secret".to_string()));
        // The stored YAML keeps the YAML value; only the effective value applies CLI overrides.
        assert_eq!(
            cfg.extra_sections["vault"]["auth"]["approle"]["secret_id"],
            Value::String("yaml-secret".to_string())
        );
    }

    #[test]
    fn deserialize_extra_section_reads_real_secret_values() {
        let cfg = parse_flags(
            load(VAULT_YAML),
            &["-vault.auth.approle.secret-id=cli-secret"],
        );
        let vault: VaultSection = cfg
            .deserialize_extra_section("vault")
            .expect("deserialize vault");
        assert!(vault.enabled);
        assert_eq!(vault.url, "http://vault.example:8200");
        assert_eq!(vault.mount_path, "secret");
        assert_eq!(vault.auth.auth_type, "approle");
        assert_eq!(vault.auth.approle.role_id, "yaml-role");
        assert_eq!(vault.auth.approle.secret_id, "cli-secret");
        assert!(vault.auth.approle.wrapping_token);
        assert!(vault.auth.approle.mount_path.is_empty());
    }

    #[test]
    fn effective_section_value_unmasked_uses_schema_defaults_when_section_is_absent() {
        let cfg = MimirConfig::default();
        let value = cfg
            .effective_section_value_unmasked("vault")
            .expect("vault defaults");
        assert_eq!(value["enabled"], Value::Bool(false));
        assert_eq!(value["url"], Value::String(String::new()));
        assert_eq!(value["auth"]["type"], Value::String(String::new()));
        assert_eq!(
            value["auth"]["approle"]["secret_id"],
            Value::String(String::new())
        );
    }

    #[test]
    fn effective_section_value_unmasked_rejects_unknown_section() {
        let cfg = MimirConfig::default();
        assert!(cfg
            .effective_section_value_unmasked("not_a_section")
            .is_err());
    }

    #[test]
    fn deserialize_extra_section_rejects_type_mismatch() {
        let cfg = load(VAULT_YAML);
        let result: Result<StringSliceCSV, _> = cfg.deserialize_extra_section("vault");
        assert!(result.is_err());
    }
}
