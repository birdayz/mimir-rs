//! Evaluates materialized MQE operators.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/evaluator.go.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Instant;

use mimir_promql::posrange::PositionRange;
use mimir_proto::client::streaming::MemoryConsumptionTracker;

use crate::materialize::MaterializedOperator;
use crate::planning::Node;
use crate::types::{
    Annotations, Error, InstantVectorSeriesData, NodeQueryCost, OperatorEvaluationStats,
    PrepareParams, QuerySamples, QueryTimeRange, RangeVectorStepData, ScalarData, SeriesMetadata,
};

/// Cooperative cancellation for synchronous operator loops. Operators have no handle on the
/// query context, so the thread evaluating a query installs a check that long-running loops poll.
pub mod cancellation {
    use std::cell::RefCell;
    use std::sync::Arc;

    use crate::types::Error;

    pub type CancelCheck = Arc<dyn Fn() -> Option<Error> + Send + Sync>;

    const CHECK_INTERVAL_MASK: usize = 0x3ff;

    thread_local! {
        static CURRENT: RefCell<Option<CancelCheck>> = const { RefCell::new(None) };
    }

    pub struct CancellationScope {
        previous: Option<CancelCheck>,
    }

    impl Drop for CancellationScope {
        fn drop(&mut self) {
            let previous = self.previous.take();
            CURRENT.with(|current| *current.borrow_mut() = previous);
        }
    }

    /// Installs `check` for the current thread until the returned guard is dropped.
    pub fn enter(check: CancelCheck) -> CancellationScope {
        let previous = CURRENT.with(|current| current.borrow_mut().replace(check));
        CancellationScope { previous }
    }

    pub fn check() -> Result<(), Error> {
        let check = CURRENT.with(|current| current.borrow().clone());
        match check.and_then(|check| check()) {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }

    /// Polls once every 1024 iterations so hot loops pay almost nothing.
    pub fn check_every(iteration: usize) -> Result<(), Error> {
        if iteration & CHECK_INTERVAL_MASK == 0 {
            check()
        } else {
            Ok(())
        }
    }
}

pub struct NodeEvaluationRequest {
    pub node: Box<dyn Node>,
    pub time_range: QueryTimeRange,
    pub operator: MaterializedOperator,
    pub tracker: Arc<MemoryConsumptionTracker>,
}

impl NodeEvaluationRequest {
    pub fn new(
        node: Box<dyn Node>,
        time_range: QueryTimeRange,
        operator: MaterializedOperator,
        tracker: Arc<MemoryConsumptionTracker>,
    ) -> Self {
        Self {
            node,
            time_range,
            operator,
            tracker,
        }
    }
}

#[derive(Clone, Debug)]
pub struct NodeCompletionInfo {
    pub annotations: Annotations,
    pub stats: OperatorEvaluationStats,
}

#[derive(Clone, Debug, Default)]
pub struct EvaluationSummary {
    pub completed_nodes: BTreeMap<usize, NodeCompletionInfo>,
}

pub trait EvaluationObserver {
    fn series_metadata_evaluated(
        &mut self,
        _node: &dyn Node,
        _series: Vec<SeriesMetadata>,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn instant_vector_series_data_evaluated(
        &mut self,
        _node: &dyn Node,
        _series_index: usize,
        _series_count: usize,
        _data: InstantVectorSeriesData,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn range_vector_step_samples_evaluated(
        &mut self,
        _node: &dyn Node,
        _series_index: usize,
        _step_index: usize,
        _step: &RangeVectorStepData,
    ) -> Result<(), Error> {
        Ok(())
    }

    fn scalar_evaluated(&mut self, _node: &dyn Node, _data: ScalarData) -> Result<(), Error> {
        Ok(())
    }

    fn string_evaluated(&mut self, _node: &dyn Node, _value: &str) -> Result<(), Error> {
        Ok(())
    }

    fn evaluation_completed(&mut self, _summary: &mut EvaluationSummary) -> Result<(), Error> {
        Ok(())
    }
}

pub struct Evaluator {
    pub node_requests: Vec<NodeEvaluationRequest>,
    pub original_expression: String,
    cancelled: Arc<AtomicBool>,
    deadline: Option<Instant>,
    closed: bool,
    pub summary: Option<EvaluationSummary>,
}

impl Evaluator {
    pub fn new(
        node_requests: Vec<NodeEvaluationRequest>,
        original_expression: impl Into<String>,
    ) -> Result<Self, Error> {
        if node_requests.is_empty() {
            return Err(Error::Message("no node requests provided".into()));
        }
        Ok(Self {
            node_requests,
            original_expression: original_expression.into(),
            cancelled: Arc::new(AtomicBool::new(false)),
            deadline: None,
            closed: false,
            summary: None,
        })
    }

    pub fn set_deadline(&mut self, deadline: Option<Instant>) {
        self.deadline = deadline;
    }

    pub fn cancellation_token(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.cancelled)
    }

    pub fn cancel(&self) {
        self.cancelled.store(true, Ordering::Release);
    }

    pub fn evaluate(&mut self, observer: &mut dyn EvaluationObserver) -> Result<(), Error> {
        if self.closed {
            return Err(Error::Message("query has been closed".into()));
        }
        let cancelled = Arc::clone(&self.cancelled);
        let deadline = self.deadline;
        let _scope = cancellation::enter(Arc::new(move || {
            check_cancelled(&cancelled, deadline).err()
        }));
        self.check_cancelled()?;
        let params = PrepareParams::default();
        for request in &mut self.node_requests {
            let tracker = Arc::clone(&request.tracker);
            request
                .operator
                .as_operator()
                .prepare(&params, tracker)
                .map_err(|err| match err {
                    Error::Limit(_) => Error::Wrapped {
                        prefix: "failed to prepare query".to_string(),
                        source: Box::new(err),
                    },
                    other => other,
                })?;
        }
        self.check_cancelled()?;
        for request in &mut self.node_requests {
            request.operator.as_operator().after_prepare()?;
        }

        let mut summary = EvaluationSummary::default();
        for node_index in 0..self.node_requests.len() {
            if let Err(error) = self.evaluate_request(node_index, observer) {
                self.close_operators();
                return Err(error);
            }
        }

        let mut completed_nodes = BTreeMap::new();
        for (idx, request) in self.node_requests.iter_mut().enumerate() {
            match request.operator.as_operator().finalize() {
                Ok((stats, annotations)) => {
                    completed_nodes.insert(idx, NodeCompletionInfo { annotations, stats });
                }
                Err(error) => {
                    for info in completed_nodes.values_mut() {
                        info.stats.close();
                    }
                    self.close_operators();
                    return Err(error);
                }
            }
        }
        summary.completed_nodes = completed_nodes;
        if let Err(error) = observer.evaluation_completed(&mut summary) {
            for info in summary.completed_nodes.values_mut() {
                info.stats.close();
            }
            return Err(error);
        }
        self.summary = Some(summary);
        Ok(())
    }

    fn check_cancelled(&self) -> Result<(), Error> {
        check_cancelled(&self.cancelled, self.deadline)
    }

    fn evaluate_request(
        &mut self,
        node_index: usize,
        observer: &mut dyn EvaluationObserver,
    ) -> Result<(), Error> {
        let cancelled = Arc::clone(&self.cancelled);
        let deadline = self.deadline;
        let request = &mut self.node_requests[node_index];
        let node = request.node.as_ref();
        let tracker = Arc::clone(&request.tracker);
        match &mut request.operator {
            MaterializedOperator::Instant(operator) => {
                let metadata = operator.series_metadata(&[], Arc::clone(&tracker))?;
                check_cancelled(&cancelled, deadline)?;
                let series_count = metadata.len();
                observer.series_metadata_evaluated(node, metadata)?;
                for series_index in 0..series_count {
                    check_cancelled(&cancelled, deadline)?;
                    match operator.next_series() {
                        Ok(data) => {
                            check_cancelled(&cancelled, deadline)?;
                            observer.instant_vector_series_data_evaluated(
                                node,
                                series_index,
                                series_count,
                                data,
                            )?
                        }
                        Err(error) if error.is_eos() => {
                            return Err(Error::Message(format!(
                                "expected {series_count} series, but only received {series_index}"
                            )));
                        }
                        Err(error) => return Err(error),
                    }
                }
                operator.finished_reading()?;
            }
            MaterializedOperator::Range(operator) => {
                let metadata = operator.series_metadata(&[], Arc::clone(&tracker))?;
                let series_count = metadata.len();
                observer.series_metadata_evaluated(node, metadata)?;
                for series_index in 0..series_count {
                    check_cancelled(&cancelled, deadline)?;
                    match operator.next_series() {
                        Ok(()) => {}
                        Err(error) if error.is_eos() => {
                            return Err(Error::Message(format!(
                                "expected {series_count} series, but only received {series_index}"
                            )));
                        }
                        Err(error) => return Err(error),
                    }
                    let mut step_index = 0;
                    loop {
                        check_cancelled(&cancelled, deadline)?;
                        std::thread::yield_now();
                        match operator.next_step_samples() {
                            Ok(step) => {
                                observer.range_vector_step_samples_evaluated(
                                    node,
                                    series_index,
                                    step_index,
                                    &step,
                                )?;
                                step_index += 1;
                            }
                            Err(error) if error.is_eos() => break,
                            Err(error) => return Err(error),
                        }
                    }
                }
                operator.finished_reading()?;
            }
            MaterializedOperator::Scalar(operator) => {
                let data = operator.get_values()?;
                observer.scalar_evaluated(node, data)?;
                operator.finished_reading()?;
            }
            MaterializedOperator::String(operator) => {
                let value = operator.get_value();
                observer.string_evaluated(node, &value)?;
                operator.finished_reading()?;
            }
            MaterializedOperator::Info(_) => {
                return Err(Error::Message(
                    "data label selector cannot be evaluated as a top-level result".into(),
                ));
            }
        }
        Ok(())
    }

    fn close_operators(&mut self) {
        for request in &mut self.node_requests {
            request.operator.as_operator().close();
        }
    }

    pub fn release_resources(&mut self) {
        self.close_operators();
        self.node_requests.clear();
        if let Some(mut summary) = self.summary.take() {
            for info in summary.completed_nodes.values_mut() {
                info.stats.close();
            }
        }
    }

    pub fn close(&mut self) {
        if self.closed {
            return;
        }
        self.closed = true;
        self.cancelled.store(true, Ordering::Release);
        self.close_operators();
        self.node_requests.clear();
    }
}

fn check_cancelled(cancelled: &AtomicBool, deadline: Option<Instant>) -> Result<(), Error> {
    if deadline.is_some_and(|deadline| Instant::now() > deadline) {
        return Err(Error::Timeout(
            "context deadline exceeded: query timed out".into(),
        ));
    }
    if cancelled.load(Ordering::Acquire) {
        return Err(Error::Canceled("query execution cancelled".into()));
    }
    Ok(())
}

impl Drop for Evaluator {
    fn drop(&mut self) {
        self.close();
    }
}

pub fn finalize_query_stats(
    stats: &mut OperatorEvaluationStats,
) -> (QuerySamples, Vec<NodeQueryCost>) {
    stats.finalize_and_compute_prometheus_stats()
}

pub type EvaluatorPosition = PositionRange;
