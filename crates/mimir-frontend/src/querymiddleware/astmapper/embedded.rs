//! Ported from github.com/grafana/mimir/pkg/frontend/querymiddleware/astmapper/embedded.go.

use serde::{Deserialize, Serialize};

use mimir_promql::promqlext;
use mimir_promql::promqlext::parse_expr;
use mimir_promql::{Expr, Parser, VectorSelector};
use mimir_tsdb::labels::METRIC_NAME;
use mimir_tsdb::matcher::{LabelMatcher, MatchType};

use crate::querymiddleware::astmapper::astmapper::matcher;

pub const EMBEDDED_QUERIES_LABEL_NAME: &str = "__queries__";
pub const EMBEDDED_QUERIES_METRIC_NAME: &str = "__embedded_queries__";

#[derive(Clone, Debug, Default)]
pub struct EmbeddedQueries {
    pub concat: Vec<EmbeddedQuery>,
}

#[derive(Clone, Debug)]
pub struct EmbeddedQuery {
    pub expr: Expr,
    pub params: Option<std::collections::BTreeMap<String, String>>,
}

impl EmbeddedQuery {
    pub fn new(expr: Expr, params: Option<std::collections::BTreeMap<String, String>>) -> Self {
        Self { expr, params }
    }
}

#[derive(Serialize, Deserialize)]
struct JsonEmbeddedQuery {
    #[serde(rename = "Expr")]
    expr: String,
    #[serde(rename = "Params", skip_serializing_if = "Option::is_none")]
    params: Option<std::collections::BTreeMap<String, String>>,
}

#[derive(Serialize, Deserialize)]
struct JsonEmbeddedQueries {
    #[serde(rename = "Concat")]
    concat: Vec<JsonEmbeddedQuery>,
}

/// JSONCodec is a codec using JSON representations of EmbeddedQueries.
#[derive(Clone, Copy, Debug, Default)]
pub struct JsonCodec;

impl JsonCodec {
    pub fn encode(queries: &[EmbeddedQuery]) -> Result<String, String> {
        let payload = JsonEmbeddedQueries {
            concat: queries
                .iter()
                .map(|q| JsonEmbeddedQuery {
                    expr: q.expr.to_string(),
                    params: q.params.clone(),
                })
                .collect(),
        };
        serde_json::to_string(&payload)
            .map(|json| escape_like_go(&json))
            .map_err(|e| e.to_string())
    }

    pub fn decode(encoded: &str) -> Result<Vec<EmbeddedQuery>, String> {
        let payload: JsonEmbeddedQueries =
            serde_json::from_str(encoded).map_err(|e| e.to_string())?;
        let parser = promqlext::new_promql_parser();
        let mut out = Vec::with_capacity(payload.concat.len());
        for q in payload.concat {
            let (expr, err) = parser.parse_expr(&q.expr);
            err.map_err(|e| e.to_string())?;
            let expr = expr.ok_or_else(|| "embedded expression is empty".to_string())?;
            out.push(EmbeddedQuery {
                expr,
                params: q.params,
            });
        }
        Ok(out)
    }
}

/// Go's `json.Marshal` also escapes these characters. JSON only has them inside of strings.
pub(crate) fn escape_like_go(json: &str) -> String {
    let mut out = String::with_capacity(json.len());
    for c in json.chars() {
        match c {
            '<' | '>' | '&' | '\u{2028}' | '\u{2029}' => {
                out.push_str(&format!("\\u{:04x}", u32::from(c)));
            }
            c => out.push(c),
        }
    }
    out
}

pub static JSON_CODEC: JsonCodec = JsonCodec;

pub trait Squasher {
    fn squash(&self, exprs: &[EmbeddedQuery]) -> Result<Expr, String>;
    fn wrap_avg_result(&self, expr: Expr) -> Result<Expr, String>;
}

#[derive(Clone, Copy, Debug, Default)]
pub struct EmbeddedQueriesSquasher;

pub static EMBEDDED_QUERIES_SQUASHER: EmbeddedQueriesSquasher = EmbeddedQueriesSquasher;

impl Squasher for EmbeddedQueriesSquasher {
    fn squash(&self, exprs: &[EmbeddedQuery]) -> Result<Expr, String> {
        let encoded = JsonCodec::encode(exprs)?;
        let name_matcher = matcher(METRIC_NAME, EMBEDDED_QUERIES_METRIC_NAME)?;
        let query_matcher =
            LabelMatcher::new(MatchType::Equal, EMBEDDED_QUERIES_LABEL_NAME, encoded)
                .map_err(|e| e.to_string())?;
        Ok(Expr::VectorSelector(Box::new(VectorSelector {
            name: EMBEDDED_QUERIES_METRIC_NAME.to_string(),
            label_matchers: vec![name_matcher, query_matcher],
            ..vector_selector_default()
        })))
    }

    fn wrap_avg_result(&self, expr: Expr) -> Result<Expr, String> {
        Ok(expr)
    }
}

pub fn parse_expr_checked(expr: &str) -> Result<Expr, String> {
    let (expr, err) = parse_expr(expr);
    err.map_err(|e| e.to_string())?;
    expr.ok_or_else(|| "expression is empty".to_string())
}

fn vector_selector_default() -> mimir_promql::VectorSelector {
    mimir_promql::VectorSelector {
        unquoted_utf8_names: false,
        name: String::new(),
        original_offset_ns: 0,
        original_offset_expr: None,
        offset_ns: 0,
        timestamp: None,
        skip_histogram_buckets: false,
        start_or_end: mimir_promql::ItemType::Invalid,
        label_matchers: Vec::new(),
        bypass_empty_matcher_check: false,
        anchored: false,
        smoothed: false,
        pos_range: mimir_promql::PositionRange::new(0, 0),
    }
}
