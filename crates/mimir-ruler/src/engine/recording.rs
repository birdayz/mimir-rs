//! Recording rule evaluation.
//!
//! Ported from github.com/prometheus/prometheus/rules/recording.go.

use std::collections::HashSet;

use async_trait::async_trait;
use mimir_tsdb::labels::{Labels, LabelsBuilder, METRIC_NAME};

use super::{EvalContext, EvaluationResult, Rule, RuleHealth, RuleState};

pub const ERR_DUPLICATE_RECORDING_LABEL_SET: &str =
    "vector contains metrics with the same labelset after applying rule labels";

#[derive(Clone, Debug)]
pub struct RecordingRule {
    name: String,
    vector_string: String,
    labels: Labels,
    health: RuleHealth,
    last_error: Option<String>,
    evaluation_timestamp_ns: i64,
    evaluation_duration_ns: i64,
}

impl RecordingRule {
    pub fn new(name: String, query: String, labels: Labels) -> Self {
        let vector_string = match mimir_promql::promqlext::parse_expr(&query) {
            (Some(expr), Ok(())) => expr.to_string(),
            _ => query.clone(),
        };
        Self {
            name,
            vector_string,
            labels,
            health: RuleHealth::Unknown,
            last_error: None,
            evaluation_timestamp_ns: 0,
            evaluation_duration_ns: 0,
        }
    }

    fn fail(&mut self, start: std::time::Instant, error: String) -> EvaluationResult {
        self.health = RuleHealth::Bad;
        self.last_error = Some(error.clone());
        self.evaluation_duration_ns = start.elapsed().as_nanos() as i64;
        EvaluationResult {
            error: Some(error),
            ..Default::default()
        }
    }
}

#[async_trait]
impl Rule for RecordingRule {
    fn name(&self) -> &str {
        &self.name
    }
    fn query(&self) -> &str {
        &self.vector_string
    }
    fn labels(&self) -> &Labels {
        &self.labels
    }
    fn state(&self) -> RuleState {
        RuleState::Inactive
    }
    fn health(&self) -> RuleHealth {
        self.health
    }
    fn set_health(&mut self, health: RuleHealth, last_error: Option<String>) {
        self.health = health;
        self.last_error = last_error;
    }
    fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }
    fn evaluation_timestamp_ns(&self) -> i64 {
        self.evaluation_timestamp_ns
    }
    fn evaluation_duration_ns(&self) -> i64 {
        self.evaluation_duration_ns
    }
    fn active_alerts(&self) -> Vec<super::Alert> {
        Vec::new()
    }
    fn is_alerting(&self) -> bool {
        false
    }
    fn box_clone(&self) -> Box<dyn Rule> {
        Box::new(self.clone())
    }

    async fn eval(&mut self, ctx: &EvalContext<'_>) -> EvaluationResult {
        let start = std::time::Instant::now();
        self.evaluation_timestamp_ns = if ctx.evaluation_time_ns != 0 {
            ctx.evaluation_time_ns
        } else {
            ctx.timestamp_ms.saturating_mul(1_000_000)
        };
        let result = match ctx
            .queryable
            .instant_query_with_context(
                &ctx.query_context,
                &self.vector_string,
                ctx.timestamp_ms - ctx.query_offset_ms,
            )
            .await
        {
            Ok(result) => result,
            Err(error) => return self.fail(start, error),
        };
        let mut seen = HashSet::new();
        let mut samples = Vec::with_capacity(result.samples.len());
        for mut sample in result.samples {
            let mut builder = LabelsBuilder::new(sample.labels.clone());
            self.labels.range(|name, value| {
                builder.set(name, value);
            });
            builder.del(&["__type__", "__unit__"]);
            builder.set(METRIC_NAME, &self.name);
            sample.labels = builder.labels();
            if !seen.insert(sample.labels.clone()) {
                return self.fail(start, ERR_DUPLICATE_RECORDING_LABEL_SET.into());
            }
            samples.push(sample);
        }
        if ctx.limit > 0 && samples.len() > ctx.limit {
            return self.fail(
                start,
                format!(
                    "exceeded limit of {} with {} series",
                    ctx.limit,
                    samples.len()
                ),
            );
        }
        self.health = RuleHealth::Good;
        self.last_error = None;
        self.evaluation_duration_ns = start.elapsed().as_nanos() as i64;
        EvaluationResult {
            samples,
            ..Default::default()
        }
    }
}
