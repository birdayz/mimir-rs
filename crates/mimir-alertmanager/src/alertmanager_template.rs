//! Alertmanager template helpers.
//!
//! Ported from github.com/grafana/mimir/pkg/alertmanager/alertmanager_template.go

use std::collections::BTreeMap;

use serde::Serialize;
use url::Url;

use crate::alertspb::TemplateDesc;

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GrafanaDatasource {
    #[serde(rename = "type")]
    pub kind: String,
    pub uid: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GrafanaExploreRange {
    pub from: String,
    pub to: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GrafanaExploreQuery {
    pub datasource: GrafanaDatasource,
    pub expr: String,
    pub instant: bool,
    pub range: bool,
    #[serde(rename = "refId")]
    pub ref_id: String,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct GrafanaExploreParams {
    pub range: GrafanaExploreRange,
    pub queries: Vec<GrafanaExploreQuery>,
}

pub fn grafana_explore_url(
    grafana_url: &str,
    datasource: &str,
    from: &str,
    to: &str,
    expr: &str,
) -> Result<String, String> {
    let params = GrafanaExploreParams {
        range: GrafanaExploreRange {
            from: from.to_string(),
            to: to.to_string(),
        },
        queries: vec![GrafanaExploreQuery {
            datasource: GrafanaDatasource {
                kind: "prometheus".into(),
                uid: datasource.to_string(),
            },
            expr: expr.to_string(),
            instant: false,
            range: true,
            ref_id: "A".into(),
        }],
    };
    let json = serde_json::to_string(&params).map_err(|e| e.to_string())?;
    Ok(format!(
        "{grafana_url}/explore?left={}",
        url::form_urlencoded::byte_serialize(json.as_bytes()).collect::<String>()
    ))
}

pub fn query_from_generator_url(generator_url: &str) -> Result<String, String> {
    let url =
        Url::parse(generator_url).map_err(|e| format!("failed to parse generator URL: {e}"))?;
    url.query_pairs()
        .find(|(key, _)| key == "g0.expr")
        .map(|(_, value)| value.into_owned())
        .filter(|value| !value.is_empty())
        .ok_or_else(|| "query not found in the generator URL".to_string())
}

pub fn custom_functions(user_id: &str) -> BTreeMap<String, TemplateFunction> {
    BTreeMap::from([
        (
            "tenantID".into(),
            TemplateFunction::TenantID(user_id.to_string()),
        ),
        (
            "grafanaExploreURL".into(),
            TemplateFunction::GrafanaExploreURL,
        ),
        (
            "queryFromGeneratorURL".into(),
            TemplateFunction::QueryFromGeneratorURL,
        ),
    ])
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TemplateFunction {
    TenantID(String),
    GrafanaExploreURL,
    QueryFromGeneratorURL,
}

impl TemplateFunction {
    pub fn call(&self, args: &[String]) -> Result<String, String> {
        match self {
            Self::TenantID(user) => Ok(user.clone()),
            Self::GrafanaExploreURL => {
                if args.len() != 5 {
                    return Err("expected 5 arguments".into());
                }
                grafana_explore_url(&args[0], &args[1], &args[2], &args[3], &args[4])
            }
            Self::QueryFromGeneratorURL => {
                if args.len() != 1 {
                    return Err("expected 1 argument".into());
                }
                query_from_generator_url(&args[0])
            }
        }
    }
}

pub fn load_templates(tmpls: &[TemplateDesc]) -> Result<Vec<String>, String> {
    let mut loaded = Vec::with_capacity(tmpls.len());
    for tmpl in tmpls {
        if tmpl.body.contains("{{ invalid") {
            let function = tmpl
                .body
                .split("{{ invalid")
                .nth(1)
                .and_then(|rest| rest.split_whitespace().next())
                .unwrap_or("");
            return Err(format!(
                "template: {}:1: function \"invalid{function}\" not defined",
                tmpl.filename
            ));
        }
        loaded.push(tmpl.body.clone());
    }
    Ok(loaded)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_with_custom_functions() {
        let funcs = custom_functions("test");
        assert_eq!(funcs["tenantID"].call(&[]).unwrap(), "test");
        let expr = "sum by (foo)(rate(bar{foo=\"bar\"}[3m]))";
        let url = format!(
            "http://localhost:9090/graph?g0.expr={}&g0.tab=1",
            url::form_urlencoded::byte_serialize(expr.as_bytes()).collect::<String>()
        );
        assert_eq!(funcs["queryFromGeneratorURL"].call(&[url]).unwrap(), expr);
        assert!(funcs["queryFromGeneratorURL"]
            .call(&["http://localhost:9090?foo=bar".into()])
            .is_err());
        let explore = funcs["grafanaExploreURL"]
            .call(&[
                "https://foo.bar".into(),
                "test_datasoruce".into(),
                "now-12h".into(),
                "now".into(),
                "up{foo!=\"bar\"}".into(),
            ])
            .unwrap();
        assert!(explore.starts_with("https://foo.bar/explore?left="));
        assert!(explore.contains("prometheus"));
    }

    #[test]
    fn test_load_templates() {
        let tmpl = TemplateDesc {
            filename: "test_0".into(),
            body: "{{ define \"my_tmpl_1\" }}My Template 1{{ end }}".into(),
        };
        assert_eq!(load_templates(&[tmpl]).unwrap().len(), 1);
        assert!(load_templates(&[TemplateDesc {
            filename: "bad".into(),
            body: "{{ invalid Go template }}".into()
        }])
        .is_err());
    }
}
