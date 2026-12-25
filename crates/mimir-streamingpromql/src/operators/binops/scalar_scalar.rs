//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/binops/scalar_scalar_binary_operation.go.

use std::sync::Arc;

use mimir_promql::lex::ItemType;
use mimir_promql::posrange::PositionRange;

use super::binary_operation::{
    arithmetic_and_comparison_operation_func, bool_comparison_operation_func, not_supported,
};
use crate::types::annotations::{Annotations, Error};
use crate::types::data::ScalarData;
use crate::types::operator::{Operator, PrepareParams, ScalarOperator};

pub struct ScalarScalarBinaryOperation {
    left: Box<dyn ScalarOperator>,
    right: Box<dyn ScalarOperator>,
    op: ItemType,
    tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    expression_position: PositionRange,
    annotations: Annotations,
}

impl ScalarScalarBinaryOperation {
    pub fn new(
        left: Box<dyn ScalarOperator>,
        right: Box<dyn ScalarOperator>,
        op: ItemType,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
        expression_position: PositionRange,
    ) -> Result<Self, Error> {
        let supported = if op.is_comparison_operator() {
            bool_comparison_operation_func(op).is_some()
        } else {
            arithmetic_and_comparison_operation_func(op).is_some()
        };
        if !supported {
            return Err(not_supported(op));
        }
        Ok(Self {
            left,
            right,
            op,
            tracker,
            expression_position,
            annotations: Annotations::new(),
        })
    }
}

impl Operator for ScalarScalarBinaryOperation {
    fn expression_position(&self) -> PositionRange {
        self.expression_position
    }

    fn close(&mut self) {
        self.left.close();
        self.right.close();
    }

    fn prepare(
        &mut self,
        params: &PrepareParams,
        tracker: Arc<mimir_proto::client::streaming::MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        self.left.prepare(params, tracker.clone())?;
        self.right.prepare(params, tracker)
    }

    fn after_prepare(&mut self) -> Result<(), Error> {
        self.left.after_prepare()?;
        self.right.after_prepare()
    }

    fn finished_reading(&mut self) -> Result<(), Error> {
        self.left.finished_reading()?;
        self.right.finished_reading()
    }

    fn finalize(
        &mut self,
    ) -> Result<(crate::types::stats::OperatorEvaluationStats, Annotations), Error> {
        let (mut stats, mut annotations) = self.left.finalize()?;
        let (right_stats, right_annotations) = self.right.finalize()?;
        stats.add(&right_stats)?;
        annotations.merge(&right_annotations);
        self.annotations.merge(&annotations);
        Ok((stats, self.annotations.clone()))
    }
}

impl ScalarOperator for ScalarScalarBinaryOperation {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        let mut left = self.left.get_values()?;
        let right = self.right.get_values()?;
        let op_func = if self.op.is_comparison_operator() {
            bool_comparison_operation_func(self.op)
        } else {
            arithmetic_and_comparison_operation_func(self.op)
        }
        .ok_or_else(|| not_supported(self.op))?;
        let mut emit = |generator: crate::types::AnnotationGenerator| {
            self.annotations
                .add(generator("", PositionRange::default()));
        };
        for (idx, left_point) in left.samples.iter_mut().enumerate() {
            let right_point = right.samples.get(idx).copied().unwrap_or_default();
            let (f, h, keep, valid, err) = op_func(
                left_point.f,
                right_point.f,
                None,
                None,
                true,
                true,
                &mut emit,
            );
            if let Some(err) = err {
                return Err(err);
            }
            if !valid {
                return Err(format!(
                    "operator {:?} not allowed between two scalars",
                    self.op.as_str()
                )
                .into());
            }
            if !keep || h.is_some() {
                return Err(format!(
                    "{} binary operation between two scalars ({} and {}) did not produce a result, this should never happen",
                    self.op.as_str(),
                    left_point.f,
                    right_point.f
                )
                .into());
            }
            left_point.f = f;
        }
        drop(emit);
        let mut right_samples = right.samples;
        crate::types::pool::put_fpoint_slice(&mut right_samples, &self.tracker);
        Ok(left)
    }
}
