//! Function registry for MQE.
//!
//! Ported from github.com/grafana/mimir/pkg/streamingpromql/operators/functions/functions.go
//! and factories.go.

use std::collections::HashMap;
use std::sync::{Arc, LazyLock, Mutex};

use mimir_promql::features::PROMQL_FUNCTIONS;
use mimir_promql::posrange::PositionRange;
use mimir_promql::{FeatureRegistry, Function as PromFunction, ValueType, FUNCTIONS};
use mimir_proto::client::streaming::MemoryConsumptionTracker;
use mimir_tsdb::labels::Labels;

use crate::types::annotations::{Annotations, Error};
use crate::types::data::{InstantVectorSeriesData, QueryTimeRange, ScalarData, SeriesMetadata};
use crate::types::operator::{
    InstantVectorOperator, Matcher, Operator, PrepareParams, RangeVectorOperator, ScalarOperator,
    SeriesOperator, StringOperator, EOS,
};
use crate::types::stats::{finalize_and_combine, OperatorEvaluationStats};

use super::common::{
    drop_series_name_definition, passthrough_data, FunctionOverInstantVectorDefinition,
    FunctionOverRangeVectorDefinition, InstantVectorSeriesFunction,
    SeriesMetadataFunctionDefinition,
};
use super::{
    absent, absent_over_time, histogram_function, info, label, math, min_of_max_of,
    native_histograms, range_vectors, rate_increase, sort, sort_by_label,
    sort_in_range_query_warning, times, timestamp,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[repr(i32)]
pub enum Function {
    Unknown = 0,
    Abs = 1,
    Absent = 2,
    AbsentOverTime = 3,
    Acos = 4,
    Acosh = 5,
    Asin = 6,
    Asinh = 7,
    Atan = 8,
    Atanh = 9,
    AvgOverTime = 10,
    Ceil = 11,
    Changes = 12,
    Clamp = 13,
    ClampMax = 14,
    ClampMin = 15,
    Cos = 16,
    Cosh = 17,
    CountOverTime = 18,
    DayOfMonth = 19,
    DayOfWeek = 20,
    DayOfYear = 21,
    DaysInMonth = 22,
    Deg = 23,
    Delta = 24,
    Deriv = 25,
    DoubleExponentialSmoothing = 26,
    Exp = 27,
    Floor = 28,
    HistogramAvg = 29,
    HistogramCount = 30,
    HistogramFraction = 31,
    HistogramQuantile = 32,
    HistogramStddev = 33,
    HistogramStdvar = 34,
    HistogramSum = 35,
    Hour = 36,
    Idelta = 37,
    Increase = 38,
    Irate = 39,
    LabelJoin = 40,
    LabelReplace = 41,
    LastOverTime = 42,
    Ln = 43,
    Log10 = 44,
    Log2 = 45,
    MaxOverTime = 46,
    MinOverTime = 47,
    Minute = 48,
    Month = 49,
    PredictLinear = 50,
    PresentOverTime = 51,
    QuantileOverTime = 52,
    Rad = 53,
    Rate = 54,
    Resets = 55,
    Round = 56,
    Sgn = 57,
    Sin = 58,
    Sinh = 59,
    Sort = 60,
    SortDesc = 61,
    Sqrt = 62,
    StddevOverTime = 63,
    StdvarOverTime = 64,
    SumOverTime = 65,
    Tan = 66,
    Tanh = 67,
    Timestamp = 68,
    Vector = 69,
    Year = 70,
    Pi = 71,
    Scalar = 72,
    Time = 73,
    SortByLabel = 76,
    SortByLabelDesc = 77,
    TsOfFirstOverTime = 78,
    TsOfLastOverTime = 79,
    MadOverTime = 80,
    Info = 83,
    TsOfMinOverTime = 84,
    TsOfMaxOverTime = 85,
    FirstOverTime = 86,
    ShardingConcat = 87,
    ShardingAvg = 88,
    MaxOf = 89,
    MinOf = 90,
    HistogramQuantiles = 91,
}

impl Function {
    pub fn from_i32(value: i32) -> Option<Self> {
        if value == Self::ShardingConcat as i32 {
            return Some(Self::ShardingConcat);
        }
        if value == Self::ShardingAvg as i32 {
            return Some(Self::ShardingAvg);
        }
        ALL_FUNCTIONS.iter().copied().find(|f| *f as i32 == value)
    }

    pub fn promql_name(self) -> String {
        registered_functions()
            .get(&self)
            .map(|m| m.name.clone())
            .unwrap_or_else(|| format!("{self:?}"))
    }

    pub fn from_promql_name(name: &str) -> Option<Self> {
        FUNCTION_BY_NAME
            .lock()
            .ok()
            .and_then(|map| map.get(name).copied())
    }
}

/// A function argument after planning, before materialization into an operator.
pub enum FunctionOperator {
    Instant(Box<dyn InstantVectorOperator>),
    Range(Box<dyn RangeVectorOperator>),
    Scalar(Box<dyn ScalarOperator>),
    String(Box<dyn StringOperator>),
    Info(info::DataLabelSelector),
}

impl From<Box<dyn InstantVectorOperator>> for FunctionOperator {
    fn from(value: Box<dyn InstantVectorOperator>) -> Self {
        Self::Instant(value)
    }
}
impl From<Box<dyn RangeVectorOperator>> for FunctionOperator {
    fn from(value: Box<dyn RangeVectorOperator>) -> Self {
        Self::Range(value)
    }
}
impl From<Box<dyn ScalarOperator>> for FunctionOperator {
    fn from(value: Box<dyn ScalarOperator>) -> Self {
        Self::Scalar(value)
    }
}
impl From<Box<dyn StringOperator>> for FunctionOperator {
    fn from(value: Box<dyn StringOperator>) -> Self {
        Self::String(value)
    }
}

#[derive(Clone)]
pub struct FactoryContext {
    pub memory_consumption_tracker: Arc<MemoryConsumptionTracker>,
    pub enable_delayed_name_removal: bool,
    pub time_range: QueryTimeRange,
    pub expression_position: PositionRange,
    /// Labels computed by the planner for absent() / absent_over_time().
    pub absent_labels: Labels,
    /// Whether the function argument is a direct vector selector (used by timestamp()).
    pub direct_vector_selector: bool,
}

impl Default for FactoryContext {
    fn default() -> Self {
        Self {
            memory_consumption_tracker: Arc::new(MemoryConsumptionTracker::unlimited()),
            enable_delayed_name_removal: false,
            time_range: QueryTimeRange::new_instant(0),
            expression_position: PositionRange::default(),
            absent_labels: Labels::empty(),
            direct_vector_selector: false,
        }
    }
}

pub type FactoryFn =
    dyn Fn(Vec<FunctionOperator>, FactoryContext) -> Result<FunctionOperator, Error> + Send + Sync;

#[derive(Clone)]
pub enum FunctionOperatorFactory {
    Instant(Arc<FactoryFn>),
    Range(Arc<FactoryFn>),
    Scalar(Arc<FactoryFn>),
    Raw(Arc<FactoryFn>),
}

impl std::fmt::Debug for FunctionOperatorFactory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Instant(_) => "instant",
            Self::Range(_) => "range",
            Self::Scalar(_) => "scalar",
            Self::Raw(_) => "raw",
        })
    }
}

impl FunctionOperatorFactory {
    pub fn create(
        &self,
        args: Vec<FunctionOperator>,
        ctx: FactoryContext,
    ) -> Result<FunctionOperator, Error> {
        match self {
            Self::Instant(f) | Self::Range(f) | Self::Scalar(f) | Self::Raw(f) => f(args, ctx),
        }
    }
}

pub struct FunctionMetadata {
    pub name: String,
    pub return_type: ValueType,
    pub operator_factory: FunctionOperatorFactory,
}

impl std::fmt::Debug for FunctionMetadata {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("FunctionMetadata")
            .field("name", &self.name)
            .field("return_type", &self.return_type)
            .field("factory", &self.operator_factory)
            .finish()
    }
}

pub static REGISTERED_FUNCTIONS: LazyLock<HashMap<Function, FunctionMetadata>> =
    LazyLock::new(build_registry);
static FUNCTION_BY_NAME: LazyLock<Mutex<HashMap<String, Function>>> = LazyLock::new(|| {
    let mut map = HashMap::new();
    for (function, metadata) in REGISTERED_FUNCTIONS.iter() {
        map.insert(metadata.name.clone(), *function);
    }
    // promqlext.ExtendPromQL aliases holt_winters to double_exponential_smoothing.
    if let Some(function) = map.get("double_exponential_smoothing").copied() {
        map.insert("holt_winters".to_string(), function);
    }
    Mutex::new(map)
});
static REGISTRY_OVERLAY: LazyLock<Mutex<HashMap<Function, FunctionMetadata>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

pub fn registered_functions() -> &'static HashMap<Function, FunctionMetadata> {
    &REGISTERED_FUNCTIONS
}

pub fn function_from_promql_name(name: &str) -> Option<Function> {
    Function::from_promql_name(name)
}

pub fn register_function(
    function: Function,
    name: &str,
    return_type: ValueType,
    factory: FunctionOperatorFactory,
) -> Result<(), Error> {
    if function != Function::Unknown && registered_functions().contains_key(&function) {
        return Err(format!(
            "function with ID {} has already been registered",
            function as i32
        )
        .into());
    }
    let mut names = FUNCTION_BY_NAME
        .lock()
        .map_err(|_| Error::Message("function registry poisoned".into()))?;
    if let Some(existing) = names.get(name) {
        return Err(format!(
            "function with name '{name}' has already been registered with a different ID: {}",
            *existing as i32
        )
        .into());
    }
    let mut registry = REGISTRY_OVERLAY
        .lock()
        .map_err(|_| Error::Message("function registry poisoned".into()))?;
    registry.insert(
        function,
        FunctionMetadata {
            name: name.to_string(),
            return_type,
            operator_factory: factory,
        },
    );
    names.insert(name.to_string(), function);
    Ok(())
}

pub fn register_functions_with_feature_registry(registry: &mut FeatureRegistry) {
    for (name, function) in FUNCTIONS.clone() {
        registry.set(PROMQL_FUNCTIONS, name, !function.experimental);
    }
}

pub fn functions_from_registry() -> HashMap<&'static str, PromFunction> {
    FUNCTIONS.clone()
}

pub fn all_functions() -> &'static [Function] {
    ALL_FUNCTIONS
}

const ALL_FUNCTIONS: &[Function] = &[
    Function::Abs,
    Function::Absent,
    Function::AbsentOverTime,
    Function::Acos,
    Function::Acosh,
    Function::Asin,
    Function::Asinh,
    Function::Atan,
    Function::Atanh,
    Function::AvgOverTime,
    Function::Ceil,
    Function::Changes,
    Function::Clamp,
    Function::ClampMax,
    Function::ClampMin,
    Function::Cos,
    Function::Cosh,
    Function::CountOverTime,
    Function::DayOfMonth,
    Function::DayOfWeek,
    Function::DayOfYear,
    Function::DaysInMonth,
    Function::Deg,
    Function::Delta,
    Function::Deriv,
    Function::DoubleExponentialSmoothing,
    Function::Exp,
    Function::FirstOverTime,
    Function::Floor,
    Function::HistogramAvg,
    Function::HistogramCount,
    Function::HistogramFraction,
    Function::HistogramQuantile,
    Function::HistogramQuantiles,
    Function::HistogramStddev,
    Function::HistogramStdvar,
    Function::HistogramSum,
    Function::Hour,
    Function::Idelta,
    Function::Increase,
    Function::Info,
    Function::Irate,
    Function::LabelJoin,
    Function::LabelReplace,
    Function::LastOverTime,
    Function::Ln,
    Function::Log10,
    Function::Log2,
    Function::MadOverTime,
    Function::MaxOf,
    Function::MaxOverTime,
    Function::MinOf,
    Function::MinOverTime,
    Function::Minute,
    Function::Month,
    Function::Pi,
    Function::PredictLinear,
    Function::PresentOverTime,
    Function::QuantileOverTime,
    Function::Rad,
    Function::Rate,
    Function::Resets,
    Function::Round,
    Function::Scalar,
    Function::Sgn,
    Function::Sin,
    Function::Sinh,
    Function::Sort,
    Function::SortByLabel,
    Function::SortByLabelDesc,
    Function::SortDesc,
    Function::Sqrt,
    Function::StddevOverTime,
    Function::StdvarOverTime,
    Function::SumOverTime,
    Function::Tan,
    Function::Tanh,
    Function::Time,
    Function::Timestamp,
    Function::TsOfFirstOverTime,
    Function::TsOfLastOverTime,
    Function::TsOfMaxOverTime,
    Function::TsOfMinOverTime,
    Function::Vector,
    Function::Year,
    Function::Unknown,
];

fn expect_instant(
    arg: FunctionOperator,
    name: &str,
) -> Result<Box<dyn InstantVectorOperator>, Error> {
    match arg {
        FunctionOperator::Instant(op) => Ok(op),
        _ => Err(format!("expected an instant vector argument for {name}").into()),
    }
}

fn expect_range(arg: FunctionOperator, name: &str) -> Result<Box<dyn RangeVectorOperator>, Error> {
    match arg {
        FunctionOperator::Range(op) => Ok(op),
        _ => Err(format!("expected a range vector argument for {name}").into()),
    }
}

fn expect_scalar(arg: FunctionOperator, name: &str) -> Result<Box<dyn ScalarOperator>, Error> {
    match arg {
        FunctionOperator::Scalar(op) => Ok(op),
        _ => Err(format!("expected a scalar argument for {name}").into()),
    }
}

fn expect_string(arg: FunctionOperator, name: &str) -> Result<Box<dyn StringOperator>, Error> {
    match arg {
        FunctionOperator::String(op) => Ok(op),
        _ => Err(format!("expected a string argument for {name}").into()),
    }
}

fn take_one(mut args: Vec<FunctionOperator>, name: &str) -> Result<FunctionOperator, Error> {
    if args.len() != 1 {
        return Err(format!("expected exactly 1 argument for {name}, got {}", args.len()).into());
    }
    Ok(args
        .pop()
        .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))))
}

fn instant_factory(
    name: &'static str,
    def: FunctionOverInstantVectorDefinition,
) -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(move |args, ctx| {
        let inner = expect_instant(take_one(args, name)?, name)?;
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_instant_vector::FunctionOverInstantVector::new(
                inner,
                Vec::new(),
                ctx.memory_consumption_tracker,
                def.clone(),
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn timestamp_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(|args, ctx| {
        let inner = expect_instant(take_one(args, "timestamp")?, "timestamp")?;
        let mut def = timestamp::timestamp_definition();
        if ctx.direct_vector_selector {
            def.series_data_func = Arc::new(super::common::passthrough_data);
        }
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_instant_vector::FunctionOverInstantVector::new(
                inner,
                Vec::new(),
                ctx.memory_consumption_tracker,
                def,
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn range_factory(
    name: &'static str,
    def: FunctionOverRangeVectorDefinition,
) -> FunctionOperatorFactory {
    FunctionOperatorFactory::Range(Arc::new(move |args, ctx| {
        let inner = expect_range(take_one(args, name)?, name)?;
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_range_vector::FunctionOverRangeVector::new(
                inner,
                Vec::new(),
                ctx.memory_consumption_tracker,
                def.clone(),
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn time_factory(func: Arc<InstantVectorSeriesFunction>) -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(move |mut args, ctx| {
        if args.len() > 1 {
            return Err(format!("expected 0 or 1 argument, got {}", args.len()).into());
        }
        let inner = if args.is_empty() {
            let scalar: Box<dyn ScalarOperator> = Box::new(TimeScalar::new(
                ctx.time_range,
                ctx.memory_consumption_tracker.clone(),
            ));
            Box::new(super::super::scalars::ScalarToInstantVector::new(
                scalar,
                ctx.expression_position,
                ctx.memory_consumption_tracker.clone(),
            ))
        } else {
            expect_instant(
                args.pop()
                    .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
                "time",
            )?
        };
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_instant_vector::FunctionOverInstantVector::new(
                inner,
                Vec::new(),
                ctx.memory_consumption_tracker,
                times::time_definition(func.clone()),
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn build_registry() -> HashMap<Function, FunctionMetadata> {
    let mut registry = HashMap::new();
    let mut add = |function, name: &str, return_type, factory: FunctionOperatorFactory| {
        registry.insert(
            function,
            FunctionMetadata {
                name: name.to_string(),
                return_type,
                operator_factory: factory,
            },
        );
    };
    let v = ValueType::Vector;
    let s = ValueType::Scalar;

    let simple = |f: Arc<InstantVectorSeriesFunction>| {
        instant_factory(
            "math",
            FunctionOverInstantVectorDefinition {
                series_data_func: f,
                series_metadata_function: drop_series_name_definition(),
            },
        )
    };
    add(Function::Abs, "abs", v, simple(math::abs()));
    add(Function::Acos, "acos", v, simple(math::acos()));
    add(Function::Acosh, "acosh", v, simple(math::acosh()));
    add(Function::Asin, "asin", v, simple(math::asin()));
    add(Function::Asinh, "asinh", v, simple(math::asinh()));
    add(Function::Atan, "atan", v, simple(math::atan()));
    add(Function::Atanh, "atanh", v, simple(math::atanh()));
    add(Function::Ceil, "ceil", v, simple(math::ceil()));
    add(Function::Cos, "cos", v, simple(math::cos()));
    add(Function::Cosh, "cosh", v, simple(math::cosh()));
    add(Function::Deg, "deg", v, simple(math::deg()));
    add(Function::Exp, "exp", v, simple(math::exp()));
    add(Function::Floor, "floor", v, simple(math::floor()));
    add(Function::Ln, "ln", v, simple(math::ln()));
    add(Function::Log10, "log10", v, simple(math::log10()));
    add(Function::Log2, "log2", v, simple(math::log2()));
    add(Function::Rad, "rad", v, simple(math::rad()));
    add(Function::Sgn, "sgn", v, simple(math::sgn()));
    add(Function::Sin, "sin", v, simple(math::sin()));
    add(Function::Sinh, "sinh", v, simple(math::sinh()));
    add(Function::Sqrt, "sqrt", v, simple(math::sqrt()));
    add(Function::Tan, "tan", v, simple(math::tan()));
    add(Function::Tanh, "tanh", v, simple(math::tanh()));
    add(
        Function::HistogramAvg,
        "histogram_avg",
        v,
        instant_factory(
            "histogram_avg",
            FunctionOverInstantVectorDefinition {
                series_data_func: Arc::new(native_histograms::histogram_avg),
                series_metadata_function: drop_series_name_definition(),
            },
        ),
    );
    add(
        Function::HistogramCount,
        "histogram_count",
        v,
        instant_factory(
            "histogram_count",
            FunctionOverInstantVectorDefinition {
                series_data_func: Arc::new(native_histograms::histogram_count),
                series_metadata_function: drop_series_name_definition(),
            },
        ),
    );
    add(
        Function::HistogramSum,
        "histogram_sum",
        v,
        instant_factory(
            "histogram_sum",
            FunctionOverInstantVectorDefinition {
                series_data_func: Arc::new(native_histograms::histogram_sum),
                series_metadata_function: drop_series_name_definition(),
            },
        ),
    );
    add(
        Function::HistogramStddev,
        "histogram_stddev",
        v,
        instant_factory(
            "histogram_stddev",
            FunctionOverInstantVectorDefinition {
                series_data_func: native_histograms::histogram_stddev_stdvar(true),
                series_metadata_function: drop_series_name_definition(),
            },
        ),
    );
    add(
        Function::HistogramStdvar,
        "histogram_stdvar",
        v,
        instant_factory(
            "histogram_stdvar",
            FunctionOverInstantVectorDefinition {
                series_data_func: native_histograms::histogram_stddev_stdvar(false),
                series_metadata_function: drop_series_name_definition(),
            },
        ),
    );
    add(Function::Timestamp, "timestamp", v, timestamp_factory());
    add(
        Function::DayOfMonth,
        "day_of_month",
        v,
        time_factory(times::day_of_month()),
    );
    add(
        Function::DayOfWeek,
        "day_of_week",
        v,
        time_factory(times::day_of_week()),
    );
    add(
        Function::DayOfYear,
        "day_of_year",
        v,
        time_factory(times::day_of_year()),
    );
    add(
        Function::DaysInMonth,
        "days_in_month",
        v,
        time_factory(times::days_in_month()),
    );
    add(Function::Hour, "hour", v, time_factory(times::hour()));
    add(Function::Minute, "minute", v, time_factory(times::minute()));
    add(Function::Month, "month", v, time_factory(times::month()));
    add(Function::Year, "year", v, time_factory(times::year()));

    add(
        Function::AvgOverTime,
        "avg_over_time",
        v,
        range_factory("avg_over_time", range_vectors::avg_over_time_definition()),
    );
    add(
        Function::Changes,
        "changes",
        v,
        range_factory("changes", range_vectors::changes_definition()),
    );
    add(
        Function::CountOverTime,
        "count_over_time",
        v,
        range_factory(
            "count_over_time",
            range_vectors::count_over_time_definition(),
        ),
    );
    add(
        Function::Delta,
        "delta",
        v,
        range_factory("delta", rate_increase::delta_definition()),
    );
    add(
        Function::Deriv,
        "deriv",
        v,
        range_factory("deriv", range_vectors::deriv_definition()),
    );
    add(
        Function::FirstOverTime,
        "first_over_time",
        v,
        range_factory(
            "first_over_time",
            range_vectors::first_over_time_definition(),
        ),
    );
    add(
        Function::Idelta,
        "idelta",
        v,
        range_factory("idelta", range_vectors::idelta_definition()),
    );
    add(
        Function::Increase,
        "increase",
        v,
        range_factory("increase", rate_increase::rate_definition(false)),
    );
    add(
        Function::Irate,
        "irate",
        v,
        range_factory("irate", range_vectors::irate_definition()),
    );
    add(
        Function::LastOverTime,
        "last_over_time",
        v,
        range_factory("last_over_time", range_vectors::last_over_time_definition()),
    );
    add(
        Function::MadOverTime,
        "mad_over_time",
        v,
        range_factory("mad_over_time", range_vectors::mad_over_time_definition()),
    );
    add(
        Function::MaxOverTime,
        "max_over_time",
        v,
        range_factory("max_over_time", range_vectors::max_over_time_definition()),
    );
    add(
        Function::MinOverTime,
        "min_over_time",
        v,
        range_factory("min_over_time", range_vectors::min_over_time_definition()),
    );
    add(
        Function::PresentOverTime,
        "present_over_time",
        v,
        range_factory(
            "present_over_time",
            range_vectors::present_over_time_definition(),
        ),
    );
    add(
        Function::QuantileOverTime,
        "quantile_over_time",
        v,
        quantile_over_time_factory(),
    );
    add(
        Function::Rate,
        "rate",
        v,
        range_factory("rate", rate_increase::rate_definition(true)),
    );
    add(
        Function::Resets,
        "resets",
        v,
        range_factory("resets", range_vectors::resets_definition()),
    );
    add(
        Function::StddevOverTime,
        "stddev_over_time",
        v,
        range_factory(
            "stddev_over_time",
            range_vectors::stddev_over_time_definition(),
        ),
    );
    add(
        Function::StdvarOverTime,
        "stdvar_over_time",
        v,
        range_factory(
            "stdvar_over_time",
            range_vectors::stdvar_over_time_definition(),
        ),
    );
    add(
        Function::SumOverTime,
        "sum_over_time",
        v,
        range_factory("sum_over_time", range_vectors::sum_over_time_definition()),
    );
    add(
        Function::TsOfFirstOverTime,
        "ts_of_first_over_time",
        v,
        range_factory(
            "ts_of_first_over_time",
            range_vectors::ts_of_first_over_time_definition(),
        ),
    );
    add(
        Function::TsOfLastOverTime,
        "ts_of_last_over_time",
        v,
        range_factory(
            "ts_of_last_over_time",
            range_vectors::ts_of_last_over_time_definition(),
        ),
    );
    add(
        Function::TsOfMaxOverTime,
        "ts_of_max_over_time",
        v,
        range_factory(
            "ts_of_max_over_time",
            range_vectors::ts_of_max_over_time_definition(),
        ),
    );
    add(
        Function::TsOfMinOverTime,
        "ts_of_min_over_time",
        v,
        range_factory(
            "ts_of_min_over_time",
            range_vectors::ts_of_min_over_time_definition(),
        ),
    );
    add(
        Function::PredictLinear,
        "predict_linear",
        v,
        predict_linear_factory(),
    );
    add(
        Function::DoubleExponentialSmoothing,
        "double_exponential_smoothing",
        v,
        double_exponential_smoothing_factory(),
    );

    add(Function::Absent, "absent", v, absent_factory(false));
    add(
        Function::AbsentOverTime,
        "absent_over_time",
        v,
        absent_factory(true),
    );
    add(Function::Clamp, "clamp", v, clamp_factory());
    add(
        Function::ClampMax,
        "clamp_max",
        v,
        clamp_min_max_factory(false),
    );
    add(
        Function::ClampMin,
        "clamp_min",
        v,
        clamp_min_max_factory(true),
    );
    add(Function::Round, "round", v, round_factory());
    add(Function::LabelJoin, "label_join", v, label_join_factory());
    add(
        Function::LabelReplace,
        "label_replace",
        v,
        label_replace_factory(),
    );
    add(Function::Sort, "sort", v, sort_factory(false));
    add(Function::SortDesc, "sort_desc", v, sort_factory(true));
    add(
        Function::SortByLabel,
        "sort_by_label",
        v,
        sort_by_label_factory(false),
    );
    add(
        Function::SortByLabelDesc,
        "sort_by_label_desc",
        v,
        sort_by_label_factory(true),
    );
    add(
        Function::HistogramQuantile,
        "histogram_quantile",
        v,
        histogram_quantile_factory(),
    );
    add(
        Function::HistogramFraction,
        "histogram_fraction",
        v,
        histogram_fraction_factory(),
    );
    add(
        Function::HistogramQuantiles,
        "histogram_quantiles",
        v,
        histogram_quantiles_factory(),
    );
    add(Function::Info, "info", v, info_factory());
    add(Function::MaxOf, "max_of", s, min_max_of_factory(false));
    add(Function::MinOf, "min_of", s, min_max_of_factory(true));
    add(Function::Vector, "vector", v, vector_factory());
    add(Function::Scalar, "scalar", s, scalar_factory());
    add(Function::Time, "time", s, scalar_factory_with(|_| 0.0));
    add(
        Function::Pi,
        "pi",
        s,
        scalar_factory_with(|_| std::f64::consts::PI),
    );
    add(
        Function::ShardingConcat,
        crate::optimize::ast::sharding::CONCAT_FUNCTION_NAME,
        v,
        sharding_concat_factory(),
    );
    add(
        Function::ShardingAvg,
        crate::optimize::ast::sharding::AVG_FUNCTION_NAME,
        v,
        sharding_avg_factory(),
    );
    registry
}

fn function_operator_go_type(op: &FunctionOperator) -> &'static str {
    match op {
        FunctionOperator::Instant(_) => "types.InstantVectorOperator",
        FunctionOperator::Range(_) => "types.RangeVectorOperator",
        FunctionOperator::Scalar(_) => "types.ScalarOperator",
        FunctionOperator::String(_) => "types.StringOperator",
        FunctionOperator::Info(_) => "*functions.DataLabelSelector",
    }
}

/// Go sharding/concat.go `concatFactory`.
fn sharding_concat_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Raw(Arc::new(|args, ctx| {
        let name = crate::optimize::ast::sharding::CONCAT_FUNCTION_NAME;
        let mut operators = Vec::with_capacity(args.len());
        for arg in args {
            match arg {
                FunctionOperator::Instant(op) => operators.push(op),
                other => {
                    return Err(format!(
                        "expected InstantVectorOperator for {name}, but got {}",
                        function_operator_go_type(&other)
                    )
                    .into())
                }
            }
        }
        let concat =
            crate::optimize::ast::sharding::Concat::new(operators, ctx.memory_consumption_tracker)?;
        Ok(FunctionOperator::Instant(Box::new(concat)))
    }))
}

/// Go sharding/avg.go `shardedAvgFactory`.
fn sharding_avg_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Raw(Arc::new(|args, _ctx| {
        let name = crate::optimize::ast::sharding::AVG_FUNCTION_NAME;
        if args.len() != 1 {
            return Err(format!(
                "expected exactly 1 argument for {name}, but got {}",
                args.len()
            )
            .into());
        }
        match args.into_iter().next() {
            Some(FunctionOperator::Instant(inner)) => Ok(FunctionOperator::Instant(Box::new(
                crate::optimize::ast::sharding::ShardedAvg::new(inner)?,
            ))),
            Some(other) => Err(format!(
                "expected InstantVectorOperator for {name}, but got {}",
                function_operator_go_type(&other)
            )
            .into()),
            None => Err(format!("expected exactly 1 argument for {name}, but got 0").into()),
        }
    }))
}

fn quantile_over_time_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Range(Arc::new(|mut args, ctx| {
        if args.len() != 2 {
            return Err(format!(
                "expected exactly 2 arguments for quantile_over_time, got {}",
                args.len()
            )
            .into());
        }
        let range = expect_range(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "quantile_over_time",
        )?;
        let scalar = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "quantile_over_time",
        )?;
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_range_vector::FunctionOverRangeVector::new(
                range,
                vec![scalar],
                ctx.memory_consumption_tracker,
                range_vectors::quantile_over_time_definition(),
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn predict_linear_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Range(Arc::new(|mut args, ctx| {
        if args.len() != 2 {
            return Err(format!(
                "expected exactly 2 arguments for predict_linear, got {}",
                args.len()
            )
            .into());
        }
        let scalar = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "predict_linear",
        )?;
        let range = expect_range(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "predict_linear",
        )?;
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_range_vector::FunctionOverRangeVector::new(
                range,
                vec![scalar],
                ctx.memory_consumption_tracker,
                range_vectors::predict_linear_definition(),
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn double_exponential_smoothing_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Range(Arc::new(|mut args, ctx| {
        if args.len() != 3 {
            return Err(format!(
                "expected exactly 3 arguments for double_exponential_smoothing, got {}",
                args.len()
            )
            .into());
        }
        let trend = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "double_exponential_smoothing",
        )?;
        let smoothing = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "double_exponential_smoothing",
        )?;
        let range = expect_range(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "double_exponential_smoothing",
        )?;
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_range_vector::FunctionOverRangeVector::new(
                range,
                vec![smoothing, trend],
                ctx.memory_consumption_tracker,
                range_vectors::double_exponential_smoothing_definition(),
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn absent_factory(over_time: bool) -> FunctionOperatorFactory {
    FunctionOperatorFactory::Raw(Arc::new(move |mut args, ctx| {
        if args.len() != 1 {
            return Err(format!("expected exactly 1 parameter, got {}", args.len()).into());
        }
        let arg = args
            .pop()
            .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported)));
        if over_time {
            Ok(FunctionOperator::Instant(Box::new(
                absent_over_time::AbsentOverTime::new(
                    expect_range(arg, "absent_over_time")?,
                    ctx.absent_labels,
                    ctx.time_range,
                    ctx.memory_consumption_tracker,
                    ctx.expression_position,
                ),
            )))
        } else {
            Ok(FunctionOperator::Instant(Box::new(absent::Absent::new(
                expect_instant(arg, "absent")?,
                ctx.absent_labels,
                ctx.time_range,
                ctx.memory_consumption_tracker,
                ctx.expression_position,
            ))))
        }
    }))
}

fn clamp_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(|mut args, ctx| {
        if args.len() != 3 {
            return Err(
                format!("expected exactly 3 arguments for clamp, got {}", args.len()).into(),
            );
        }
        let max = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "clamp",
        )?;
        let min = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "clamp",
        )?;
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "clamp",
        )?;
        let def = FunctionOverInstantVectorDefinition {
            series_data_func: Arc::new(math::clamp),
            series_metadata_function: drop_series_name_definition(),
        };
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_instant_vector::FunctionOverInstantVector::new(
                inner,
                vec![min, max],
                ctx.memory_consumption_tracker,
                def,
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn clamp_min_max_factory(is_min: bool) -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(move |mut args, ctx| {
        if args.len() != 2 {
            return Err(format!("expected exactly 2 arguments, got {}", args.len()).into());
        }
        let scalar = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "clamp",
        )?;
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "clamp",
        )?;
        let def = FunctionOverInstantVectorDefinition {
            series_data_func: math::clamp_min_max(is_min),
            series_metadata_function: drop_series_name_definition(),
        };
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_instant_vector::FunctionOverInstantVector::new(
                inner,
                vec![scalar],
                ctx.memory_consumption_tracker,
                def,
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn round_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(|mut args, ctx| {
        if !(1..=2).contains(&args.len()) {
            return Err(format!("expected 1 or 2 arguments for round, got {}", args.len()).into());
        }
        let scalar = if args.len() == 2 {
            expect_scalar(
                args.pop()
                    .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
                "round",
            )?
        } else {
            Box::new(super::super::scalars::ScalarConstant::new(
                1.0,
                ctx.time_range,
                ctx.memory_consumption_tracker.clone(),
                ctx.expression_position,
            ))
        };
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "round",
        )?;
        let def = FunctionOverInstantVectorDefinition {
            series_data_func: Arc::new(math::round),
            series_metadata_function: drop_series_name_definition(),
        };
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_instant_vector::FunctionOverInstantVector::new(
                inner,
                vec![scalar],
                ctx.memory_consumption_tracker,
                def,
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn label_join_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(|mut args, ctx| {
        if args.len() < 3 {
            return Err(format!(
                "expected 3 or more arguments for label_join, got {}",
                args.len()
            )
            .into());
        }
        let mut string_args = Vec::new();
        while args.len() > 1 {
            string_args.push(
                args.pop()
                    .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            );
        }
        string_args.reverse();
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "label_join",
        )?;
        let mut values = Vec::new();
        for arg in string_args {
            values.push(expect_string(arg, "label_join")?.get_value());
        }
        let mut values = values.into_iter();
        let dst = values.next().unwrap_or_default();
        let separator = values.next().unwrap_or_default();
        let src = values.collect();
        let metadata_func = label::label_join_factory(dst, separator, src);
        let def = FunctionOverInstantVectorDefinition {
            series_data_func: Arc::new(passthrough_data),
            series_metadata_function: SeriesMetadataFunctionDefinition {
                func: Some(metadata_func),
            },
        };
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_instant_vector::FunctionOverInstantVector::new(
                inner,
                Vec::new(),
                ctx.memory_consumption_tracker,
                def,
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn label_replace_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(|mut args, ctx| {
        if args.len() != 5 {
            return Err(format!(
                "expected exactly 5 arguments for label_replace, got {}",
                args.len()
            )
            .into());
        }
        let mut string_args = Vec::new();
        for _ in 0..4 {
            string_args.push(
                args.pop()
                    .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            );
        }
        string_args.reverse();
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "label_replace",
        )?;
        let mut values = Vec::new();
        for arg in string_args {
            values.push(expect_string(arg, "label_replace")?.get_value());
        }
        let mut values = values.into_iter();
        let dst = values.next().unwrap_or_default();
        let replacement = values.next().unwrap_or_default();
        let src = values.next().unwrap_or_default();
        let regex = values.next().unwrap_or_default();
        let metadata_func = label::label_replace_factory(dst, replacement, src, regex);
        let def = FunctionOverInstantVectorDefinition {
            series_data_func: Arc::new(passthrough_data),
            series_metadata_function: SeriesMetadataFunctionDefinition {
                func: Some(metadata_func),
            },
        };
        Ok(FunctionOperator::Instant(Box::new(
            super::function_over_instant_vector::FunctionOverInstantVector::new(
                inner,
                Vec::new(),
                ctx.memory_consumption_tracker,
                def,
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn sort_factory(descending: bool) -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(move |args, ctx| {
        let inner = expect_instant(take_one(args, "sort")?, "sort")?;
        if !ctx.time_range.is_instant {
            let def = FunctionOverInstantVectorDefinition {
                series_data_func: Arc::new(super::common::drop_histograms),
                series_metadata_function: SeriesMetadataFunctionDefinition::default(),
            };
            let op = super::function_over_instant_vector::FunctionOverInstantVector::new(
                inner,
                Vec::new(),
                ctx.memory_consumption_tracker,
                def,
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            );
            if ctx.time_range.start_t < ctx.time_range.end_t {
                return Ok(FunctionOperator::Instant(Box::new(
                    sort_in_range_query_warning::SortInRangeQueryWarning::new(
                        Box::new(op),
                        ctx.expression_position,
                    ),
                )));
            }
            return Ok(FunctionOperator::Instant(Box::new(op)));
        }
        Ok(FunctionOperator::Instant(Box::new(sort::Sort::new(
            inner,
            descending,
            ctx.memory_consumption_tracker,
            ctx.expression_position,
        ))))
    }))
}

fn sort_by_label_factory(descending: bool) -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(move |mut args, ctx| {
        if args.is_empty() {
            return Err("expected at least 1 argument, got 0".into());
        }
        let mut labels = Vec::new();
        while args.len() > 1 {
            let op = args
                .pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported)));
            labels.push(expect_string(op, "sort_by_label")?.get_value());
        }
        labels.reverse();
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "sort_by_label",
        )?;
        if !ctx.time_range.is_instant {
            if ctx.time_range.start_t < ctx.time_range.end_t {
                return Ok(FunctionOperator::Instant(Box::new(
                    sort_in_range_query_warning::SortInRangeQueryWarning::new(
                        inner,
                        ctx.expression_position,
                    ),
                )));
            }
            return Ok(FunctionOperator::Instant(inner));
        }
        Ok(FunctionOperator::Instant(Box::new(
            sort_by_label::SortByLabel::new(
                inner,
                descending,
                labels,
                ctx.memory_consumption_tracker,
                ctx.expression_position,
            ),
        )))
    }))
}

fn histogram_quantile_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(|mut args, ctx| {
        if args.len() != 2 {
            return Err(format!(
                "expected exactly 2 arguments for histogram_quantile, got {}",
                args.len()
            )
            .into());
        }
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "histogram_quantile",
        )?;
        let ph = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "histogram_quantile",
        )?;
        Ok(FunctionOperator::Instant(Box::new(
            histogram_function::HistogramFunction::new_quantile(
                ph,
                inner,
                ctx.memory_consumption_tracker,
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn histogram_fraction_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(|mut args, ctx| {
        if args.len() != 3 {
            return Err(format!(
                "expected exactly 3 arguments for histogram_fraction, got {}",
                args.len()
            )
            .into());
        }
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "histogram_fraction",
        )?;
        let upper = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "histogram_fraction",
        )?;
        let lower = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "histogram_fraction",
        )?;
        Ok(FunctionOperator::Instant(Box::new(
            histogram_function::HistogramFunction::new_fraction(
                lower,
                upper,
                inner,
                ctx.memory_consumption_tracker,
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn histogram_quantiles_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(|mut args, ctx| {
        if args.len() < 3 {
            return Err(format!(
                "expected at least 3 arguments for histogram_quantiles, got {}",
                args.len()
            )
            .into());
        }
        let mut quantiles = Vec::new();
        while args.len() > 2 {
            quantiles.push(expect_scalar(
                args.pop()
                    .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
                "histogram_quantiles",
            )?);
        }
        quantiles.reverse();
        let label = expect_string(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "histogram_quantiles",
        )?;
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "histogram_quantiles",
        )?;
        Ok(FunctionOperator::Instant(Box::new(
            histogram_function::HistogramQuantilesFunction::new(
                quantiles,
                label,
                inner,
                ctx.memory_consumption_tracker,
                ctx.expression_position,
                ctx.time_range,
                ctx.enable_delayed_name_removal,
            ),
        )))
    }))
}

fn info_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(|mut args, ctx| {
        if args.len() != 2 {
            return Err(
                format!("expected exactly 2 arguments for info, got {}", args.len()).into(),
            );
        }
        let info = args
            .pop()
            .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported)));
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "info",
        )?;
        let FunctionOperator::Info(info) = info else {
            return Err("expected an instant vector selector for 2nd argument for info".into());
        };
        Ok(FunctionOperator::Instant(Box::new(
            info::InfoFunction::new(
                inner,
                info,
                ctx.memory_consumption_tracker,
                ctx.time_range,
                ctx.expression_position,
            ),
        )))
    }))
}

fn min_max_of_factory(is_min: bool) -> FunctionOperatorFactory {
    FunctionOperatorFactory::Scalar(Arc::new(move |mut args, ctx| {
        if args.len() != 2 {
            return Err(format!("expected exactly 2 arguments, got {}", args.len()).into());
        }
        let b = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "min_of/max_of",
        )?;
        let a = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "min_of/max_of",
        )?;
        if is_min {
            Ok(FunctionOperator::Scalar(Box::new(
                min_of_max_of::new_min_of(
                    a,
                    b,
                    ctx.time_range,
                    ctx.memory_consumption_tracker,
                    ctx.expression_position,
                ),
            )))
        } else {
            Ok(FunctionOperator::Scalar(Box::new(
                min_of_max_of::new_max_of(
                    a,
                    b,
                    ctx.time_range,
                    ctx.memory_consumption_tracker,
                    ctx.expression_position,
                ),
            )))
        }
    }))
}

fn vector_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Instant(Arc::new(|mut args, ctx| {
        if args.len() != 1 {
            return Err(
                format!("expected exactly 1 argument for vector, got {}", args.len()).into(),
            );
        }
        let scalar = expect_scalar(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "vector",
        )?;
        Ok(FunctionOperator::Instant(Box::new(
            super::super::scalars::ScalarToInstantVector::new(
                scalar,
                ctx.expression_position,
                ctx.memory_consumption_tracker,
            ),
        )))
    }))
}

fn scalar_factory() -> FunctionOperatorFactory {
    FunctionOperatorFactory::Scalar(Arc::new(|mut args, ctx| {
        if args.len() != 1 {
            return Err(
                format!("expected exactly 1 argument for scalar, got {}", args.len()).into(),
            );
        }
        let inner = expect_instant(
            args.pop()
                .unwrap_or(FunctionOperator::Instant(Box::new(Unsupported))),
            "scalar",
        )?;
        Ok(FunctionOperator::Scalar(Box::new(
            super::super::scalars::InstantVectorToScalar::new(
                inner,
                ctx.time_range,
                ctx.memory_consumption_tracker,
                ctx.expression_position,
            ),
        )))
    }))
}

fn scalar_factory_with(
    value: impl Fn(QueryTimeRange) -> f64 + Send + Sync + 'static,
) -> FunctionOperatorFactory {
    FunctionOperatorFactory::Scalar(Arc::new(move |args, ctx| {
        if !args.is_empty() {
            return Err(format!("expected exactly 0 arguments, got {}", args.len()).into());
        }
        Ok(FunctionOperator::Scalar(Box::new(
            super::super::scalars::ScalarConstant::new(
                value(ctx.time_range),
                ctx.time_range,
                ctx.memory_consumption_tracker,
                ctx.expression_position,
            ),
        )))
    }))
}

struct TimeScalar {
    time_range: QueryTimeRange,
    tracker: Arc<MemoryConsumptionTracker>,
}

impl TimeScalar {
    fn new(time_range: QueryTimeRange, tracker: Arc<MemoryConsumptionTracker>) -> Self {
        Self {
            time_range,
            tracker,
        }
    }
}

impl Operator for TimeScalar {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }
    fn close(&mut self) {}
    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        Ok((
            OperatorEvaluationStats::new(
                self.time_range,
                0,
                mimir_proto::statspb::SafeStats::new(),
            ),
            Annotations::new(),
        ))
    }
}

impl ScalarOperator for TimeScalar {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        let mut samples =
            crate::types::pool::get_fpoint_slice(self.time_range.step_count, &self.tracker)?;
        for step in 0..self.time_range.step_count {
            samples.push(crate::types::data::FPoint::new(
                self.time_range.index_time(step as i64),
                self.time_range.index_time(step as i64) as f64 / 1000.0,
            ));
        }
        Ok(ScalarData { samples })
    }
}

struct Unsupported;
impl Operator for Unsupported {
    fn expression_position(&self) -> PositionRange {
        PositionRange::default()
    }
    fn close(&mut self) {}
    fn prepare(
        &mut self,
        _: &PrepareParams,
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<(), Error> {
        Ok(())
    }
    fn after_prepare(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finished_reading(&mut self) -> Result<(), Error> {
        Ok(())
    }
    fn finalize(&mut self) -> Result<(OperatorEvaluationStats, Annotations), Error> {
        finalize_and_combine(Vec::new())
    }
}
impl SeriesOperator for Unsupported {
    fn series_metadata(
        &mut self,
        _: &[Matcher],
        _: Arc<MemoryConsumptionTracker>,
    ) -> Result<Vec<SeriesMetadata>, Error> {
        Err(Error::NotSupported("unsupported placeholder".into()))
    }
}
impl InstantVectorOperator for Unsupported {
    fn next_series(&mut self) -> Result<InstantVectorSeriesData, Error> {
        Err(EOS)
    }
}
impl ScalarOperator for Unsupported {
    fn get_values(&mut self) -> Result<ScalarData, Error> {
        Err(Error::NotSupported("unsupported placeholder".into()))
    }
}
impl StringOperator for Unsupported {
    fn get_value(&self) -> String {
        String::new()
    }
}
