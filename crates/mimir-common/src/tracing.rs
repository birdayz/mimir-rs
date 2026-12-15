//! Distributed tracing context extraction, propagation, sampling, and OTel/Jaeger env setup.
//!
//! Ported from:
//! - github.com/grafana/dskit/tracing/tracing.go
//! - github.com/grafana/dskit/tracing/otel.go
//! - github.com/grafana/dskit/tracing/otel_jaeger.go
//! - go.opentelemetry.io/contrib/propagators/jaeger/jaeger_propagator.go

use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rand::RngCore;

use crate::logging::{LogLevel, Logger};

/// Internal bit stored in `TraceContext.trace_flags` for the Jaeger wire debug flag
/// (`uber-trace-id` flags bit `0x02`), kept strictly separate from W3C `trace_flags` (`0x03`)
/// and from `dskit`'s `Jaeger-Debug-Id` header (`jaeger_debug_id`).
pub const TRACE_FLAG_JAEGER_DEBUG: u8 = 0x80;

tokio::task_local! {
    static CURRENT_TRACE: TraceContext;
}

thread_local! {
    static SYNC_TRACE: RefCell<Option<TraceContext>> = const { RefCell::new(None) };
}

struct SyncTraceGuard(Option<TraceContext>);

impl Drop for SyncTraceGuard {
    fn drop(&mut self) {
        SYNC_TRACE.with(|cell| {
            *cell.borrow_mut() = self.0.take();
        });
    }
}

/// Extracted or active OpenTelemetry / Jaeger span context.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TraceContext {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub sampled: bool,
    pub trace_flags: u8,
    pub remote: bool,
    pub jaeger_debug_id: Option<String>,
    pub tracestate: Option<String>,
    pub baggage: Option<String>,
}

impl TraceContext {
    pub fn is_valid(&self) -> bool {
        self.trace_id != [0u8; 16] && self.span_id != [0u8; 8]
    }

    pub fn has_propagation_data(&self) -> bool {
        self.is_valid() || self.baggage.as_deref().is_some_and(|b| !b.is_empty())
    }

    pub fn is_sampled(&self) -> bool {
        self.is_valid() && self.sampled
    }

    pub fn trace_id_hex(&self) -> String {
        hex_encode(&self.trace_id)
    }

    pub fn span_id_hex(&self) -> String {
        hex_encode(&self.span_id)
    }

    pub fn jaeger_debug_flag(&self) -> bool {
        (self.trace_flags & TRACE_FLAG_JAEGER_DEBUG) != 0
    }

    pub fn set_jaeger_debug_flag(&mut self, debug: bool) {
        if debug {
            self.trace_flags |= TRACE_FLAG_JAEGER_DEBUG;
        } else {
            self.trace_flags &= !TRACE_FLAG_JAEGER_DEBUG;
        }
    }

    pub fn to_traceparent(&self) -> String {
        let mut flags = self.trace_flags & 0x03;
        if self.sampled {
            flags |= 0x01;
        } else {
            flags &= !0x01;
        }
        format!("00-{}-{}-{flags:02x}", self.trace_id_hex(), self.span_id_hex())
    }

    /// Formats `uber-trace-id` matching `go.opentelemetry.io/contrib/propagators/jaeger`:
    /// `debugFromContext(ctx)` emits flags `3` even when `sampled == false`, whereas
    /// `Jaeger-Debug-Id` (`jaeger_debug_id`) never sets flags `3`.
    pub fn to_uber_trace_id(&self) -> String {
        let flags = if self.jaeger_debug_flag() {
            "3"
        } else if self.sampled {
            "1"
        } else {
            "0"
        };
        format!("{}:{}:0:{flags}", self.trace_id_hex(), self.span_id_hex())
    }

    /// Returns outbound propagation header pairs in configured `PropagatorSet` order,
    /// matching Go's `propagation.NewCompositeTextMapPropagator`.
    pub fn inject_headers(&self, propagators: &PropagatorSet) -> Vec<(&'static str, String)> {
        let mut headers = Vec::with_capacity(4);
        for kind in propagators.ordered() {
            match kind {
                PropagatorKind::TraceContext => {
                    if self.is_valid() {
                        if let Some(ts) = self.tracestate.as_deref().filter(|s| !s.is_empty()) {
                            headers.push(("tracestate", ts.to_string()));
                        }
                        headers.push(("traceparent", self.to_traceparent()));
                    }
                }
                PropagatorKind::Baggage => {
                    if let Some(bag) = self.baggage.as_deref().filter(|s| !s.is_empty()) {
                        headers.push(("baggage", bag.to_string()));
                    }
                }
                PropagatorKind::Jaeger => {
                    if self.is_valid() {
                        headers.push(("uber-trace-id", self.to_uber_trace_id()));
                    }
                }
            }
        }
        headers
    }

    /// dskit/tracing.ExtractTraceID.
    pub fn extract_trace_id(&self) -> Option<String> {
        self.is_valid().then(|| self.trace_id_hex())
    }

    /// dskit/tracing.ExtractSampledTraceID.
    pub fn extract_sampled_trace_id(&self) -> (String, bool) {
        if self.is_valid() {
            (self.trace_id_hex(), self.sampled)
        } else {
            (String::new(), false)
        }
    }
}

/// Runs fut with ctx bound as the task-local current TraceContext.
pub async fn with_trace_context<F: Future>(ctx: TraceContext, fut: F) -> F::Output {
    CURRENT_TRACE.scope(ctx, fut).await
}

/// Runs `f` synchronously with `ctx` bound as a thread-local fallback TraceContext
/// (used across `spawn_blocking` / worker-thread boundaries where Tokio task-locals do not cross).
pub fn with_sync_trace_context<R>(ctx: TraceContext, f: impl FnOnce() -> R) -> R {
    let prev = SYNC_TRACE.with(|cell| cell.borrow_mut().replace(ctx));
    let _guard = SyncTraceGuard(prev);
    f()
}

fn current_raw_trace_context() -> Option<TraceContext> {
    CURRENT_TRACE
        .try_with(|c| c.clone())
        .ok()
        .or_else(|| SYNC_TRACE.with(|cell| cell.borrow().clone()))
}

/// Returns the current TraceContext if it carries a valid trace/span ID.
pub fn current_trace_context() -> Option<TraceContext> {
    current_raw_trace_context().filter(TraceContext::is_valid)
}

/// Returns the current TraceContext if it carries any propagation data (valid span or baggage).
pub fn current_propagation_context() -> Option<TraceContext> {
    current_raw_trace_context().filter(TraceContext::has_propagation_data)
}

/// Returns the current valid trace ID if any (tracing.ExtractTraceID).
pub fn current_trace_id() -> Option<String> {
    current_trace_context().and_then(|c| c.extract_trace_id())
}

/// Returns (trace_id, sampled) for the current task-local context (tracing.ExtractSampledTraceID).
pub fn current_sampled_trace_id() -> (String, bool) {
    current_trace_context()
        .map(|c| c.extract_sampled_trace_id())
        .unwrap_or_default()
}

#[derive(Clone, Debug)]
pub struct SpanAttribute {
    pub key: String,
    pub value: SpanAttrValue,
}

pub const INTERNAL_SPAN_LINKS_KEY: &str = "__mimir_span_links";
pub const INTERNAL_SPAN_EVENTS_KEY: &str = "__mimir_span_events";
pub const INTERNAL_SPAN_TRACE_STATE_KEY: &str = "__mimir_span_trace_state";

#[derive(Clone, Debug, PartialEq)]
pub struct SpanLink {
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub trace_state: Option<String>,
    pub attributes: Vec<SpanAttribute>,
}

#[derive(Clone, Debug, PartialEq)]
pub struct SpanEvent {
    pub name: String,
    pub time_unix_nano: u64,
    pub attributes: Vec<SpanAttribute>,
}

#[derive(Clone, Debug, PartialEq)]
pub enum SpanAttrValue {
    String(String),
    StringArray(Vec<String>),
    Bool(bool),
    Int(i64),
    Float(f64),
    Links(Vec<SpanLink>),
    Events(Vec<SpanEvent>),
}

impl PartialEq for SpanAttribute {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.value == other.value
    }
}

#[derive(Clone, Debug)]
pub struct ExportedSpan {
    pub service_name: String,
    pub trace_id: [u8; 16],
    pub span_id: [u8; 8],
    pub parent_span_id: Option<[u8; 8]>,
    pub name: String,
    pub kind: u8, // 2 = SERVER, 5 = CONSUMER
    pub start_time_unix_nano: u64,
    pub end_time_unix_nano: u64,
    pub attributes: Vec<SpanAttribute>,
    pub status_error: bool,
}

impl ExportedSpan {
    pub fn push_link(&mut self, link: SpanLink) {
        if let Some(attr) = self
            .attributes
            .iter_mut()
            .find(|a| matches!(a.value, SpanAttrValue::Links(_)))
        {
            if let SpanAttrValue::Links(ref mut links) = attr.value {
                links.push(link);
            }
        } else {
            self.attributes.push(SpanAttribute {
                key: INTERNAL_SPAN_LINKS_KEY.to_string(),
                value: SpanAttrValue::Links(vec![link]),
            });
        }
    }

    pub fn links(&self) -> &[SpanLink] {
        for attr in &self.attributes {
            if let SpanAttrValue::Links(ref links) = attr.value {
                return links.as_slice();
            }
        }
        &[]
    }

    pub fn push_event(&mut self, event: SpanEvent) {
        if let Some(attr) = self
            .attributes
            .iter_mut()
            .find(|a| matches!(a.value, SpanAttrValue::Events(_)))
        {
            if let SpanAttrValue::Events(ref mut events) = attr.value {
                events.push(event);
            }
        } else {
            self.attributes.push(SpanAttribute {
                key: INTERNAL_SPAN_EVENTS_KEY.to_string(),
                value: SpanAttrValue::Events(vec![event]),
            });
        }
    }

    pub fn events(&self) -> &[SpanEvent] {
        for attr in &self.attributes {
            if let SpanAttrValue::Events(ref events) = attr.value {
                return events.as_slice();
            }
        }
        &[]
    }

    pub fn set_trace_state(&mut self, trace_state: impl Into<String>) {
        let trace_state = trace_state.into();
        if trace_state.is_empty() {
            return;
        }
        if let Some(attr) = self
            .attributes
            .iter_mut()
            .find(|a| a.key == INTERNAL_SPAN_TRACE_STATE_KEY)
        {
            attr.value = SpanAttrValue::String(trace_state);
        } else {
            self.attributes.push(SpanAttribute {
                key: INTERNAL_SPAN_TRACE_STATE_KEY.to_string(),
                value: SpanAttrValue::String(trace_state),
            });
        }
    }

    pub fn trace_state(&self) -> Option<&str> {
        for attr in &self.attributes {
            if attr.key == INTERNAL_SPAN_TRACE_STATE_KEY {
                if let SpanAttrValue::String(ref s) = attr.value {
                    if !s.is_empty() {
                        return Some(s.as_str());
                    }
                }
            }
        }
        None
    }

    pub fn regular_attributes(&self) -> impl Iterator<Item = &SpanAttribute> {
        self.attributes.iter().filter(|a| {
            a.key != INTERNAL_SPAN_TRACE_STATE_KEY
                && !matches!(
                    a.value,
                    SpanAttrValue::Links(_) | SpanAttrValue::Events(_)
                )
        })
    }

    #[allow(clippy::too_many_arguments)]
    pub fn from_context(
        service_name: String,
        ctx: &TraceContext,
        parent_span_id: Option<[u8; 8]>,
        name: String,
        kind: u8,
        start_time_unix_nano: u64,
        end_time_unix_nano: u64,
        attributes: Vec<SpanAttribute>,
        status_error: bool,
    ) -> Self {
        let mut span = Self {
            service_name,
            trace_id: ctx.trace_id,
            span_id: ctx.span_id,
            parent_span_id,
            name,
            kind,
            start_time_unix_nano,
            end_time_unix_nano,
            attributes,
            status_error,
        };
        if let Some(ref ts) = ctx.tracestate {
            span.set_trace_state(ts.clone());
        }
        span
    }
}

pub type SpanExporterFn = Arc<dyn Fn(ExportedSpan) + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub enum SamplerKind {
    AlwaysOn,
    AlwaysOff,
    TraceIdRatio(u64),
    #[default]
    ParentBasedAlwaysOn,
    ParentBasedAlwaysOff,
    ParentBasedTraceIdRatio(u64),
    /// Legacy `JAEGER_ENDPOINT` / `JAEGER_AGENT_HOST` samplers: match Go
    /// `dskit/tracing/otel_jaeger.go:253-293` (no `JaegerDebuggingSampler` wrapper).
    JaegerLegacyAlwaysOn,
    JaegerLegacyAlwaysOff,
    JaegerLegacyTraceIdRatio(u64),
    JaegerLegacyParentBasedAlwaysOn,
    JaegerLegacyParentBasedAlwaysOff,
    JaegerLegacyParentBasedTraceIdRatio(u64),
}

impl SamplerKind {
    pub fn jaeger_debugging_enabled(self) -> bool {
        !matches!(
            self,
            SamplerKind::JaegerLegacyAlwaysOn
                | SamplerKind::JaegerLegacyAlwaysOff
                | SamplerKind::JaegerLegacyTraceIdRatio(_)
                | SamplerKind::JaegerLegacyParentBasedAlwaysOn
                | SamplerKind::JaegerLegacyParentBasedAlwaysOff
                | SamplerKind::JaegerLegacyParentBasedTraceIdRatio(_)
        )
    }

    fn ratio_from_f64(r: f64) -> u64 {
        if !(r.is_finite()) || r <= 0.0 {
            0
        } else if r >= 1.0 {
            u64::MAX
        } else {
            (r * (u64::MAX as f64)) as u64
        }
    }

    fn should_sample(self, parent: &TraceContext, trace_id: &[u8; 16]) -> bool {
        if self.jaeger_debugging_enabled() && parent.jaeger_debug_id.is_some() {
            return true;
        }
        let ratio_sample = |threshold: u64| -> bool {
            if threshold == 0 {
                return false;
            }
            if threshold == u64::MAX {
                return true;
            }
            let val = u64::from_be_bytes(trace_id[8..16].try_into().unwrap_or([0; 8]));
            val <= threshold
        };
        match self {
            SamplerKind::AlwaysOn | SamplerKind::JaegerLegacyAlwaysOn => true,
            SamplerKind::AlwaysOff | SamplerKind::JaegerLegacyAlwaysOff => false,
            SamplerKind::TraceIdRatio(t) | SamplerKind::JaegerLegacyTraceIdRatio(t) => {
                ratio_sample(t)
            }
            SamplerKind::ParentBasedAlwaysOn | SamplerKind::JaegerLegacyParentBasedAlwaysOn => {
                if parent.is_valid() {
                    parent.sampled
                } else {
                    true
                }
            }
            SamplerKind::ParentBasedAlwaysOff | SamplerKind::JaegerLegacyParentBasedAlwaysOff => {
                if parent.is_valid() {
                    parent.sampled
                } else {
                    false
                }
            }
            SamplerKind::ParentBasedTraceIdRatio(t)
            | SamplerKind::JaegerLegacyParentBasedTraceIdRatio(t) => {
                if parent.is_valid() {
                    parent.sampled
                } else {
                    ratio_sample(t)
                }
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PropagatorKind {
    TraceContext,
    Baggage,
    Jaeger,
}

#[derive(Clone, Debug, Eq)]
pub struct PropagatorSet {
    pub tracecontext: bool,
    pub baggage: bool,
    pub jaeger: bool,
    order: Vec<PropagatorKind>,
}

impl PartialEq for PropagatorSet {
    fn eq(&self, other: &Self) -> bool {
        self.ordered() == other.ordered()
    }
}

impl Default for PropagatorSet {
    fn default() -> Self {
        Self {
            tracecontext: true,
            baggage: true,
            jaeger: true,
            order: vec![
                PropagatorKind::TraceContext,
                PropagatorKind::Baggage,
                PropagatorKind::Jaeger,
            ],
        }
    }
}

impl PropagatorSet {
    pub const fn none() -> Self {
        Self {
            tracecontext: false,
            baggage: false,
            jaeger: false,
            order: Vec::new(),
        }
    }

    pub const fn tracecontext_only() -> Self {
        Self {
            tracecontext: true,
            baggage: false,
            jaeger: false,
            order: Vec::new(),
        }
    }

    /// Parses a comma-separated `OTEL_PROPAGATORS` specification preserving configured order,
    /// matching Go `dskit/tracing.OTelPropagatorsFromEnv()`.
    pub fn from_spec(raw: &str) -> Self {
        if raw.is_empty() {
            return Self::default();
        }
        let mut set = Self::none();
        for p in raw.split(',') {
            match p.trim() {
                "tracecontext" => {
                    set.tracecontext = true;
                    set.order.push(PropagatorKind::TraceContext);
                }
                "baggage" => {
                    set.baggage = true;
                    set.order.push(PropagatorKind::Baggage);
                }
                "jaeger" => {
                    set.jaeger = true;
                    set.order.push(PropagatorKind::Jaeger);
                }
                "none" => {
                    return Self::none();
                }
                _ => {}
            }
        }
        set
    }

    pub fn from_env() -> Self {
        let Ok(raw) = std::env::var("OTEL_PROPAGATORS") else {
            return Self::default();
        };
        Self::from_spec(&raw)
    }

    /// Returns enabled propagators in their configured composite execution order.
    pub fn ordered(&self) -> Vec<PropagatorKind> {
        let is_enabled = |kind: PropagatorKind| match kind {
            PropagatorKind::TraceContext => self.tracecontext,
            PropagatorKind::Baggage => self.baggage,
            PropagatorKind::Jaeger => self.jaeger,
        };
        if !self.order.is_empty() {
            let mut out: Vec<PropagatorKind> = self
                .order
                .iter()
                .copied()
                .filter(|k| is_enabled(*k))
                .collect();
            for kind in [
                PropagatorKind::TraceContext,
                PropagatorKind::Baggage,
                PropagatorKind::Jaeger,
            ] {
                if is_enabled(kind) && !out.contains(&kind) {
                    out.push(kind);
                }
            }
            return out;
        }
        let mut out = Vec::with_capacity(3);
        if self.tracecontext {
            out.push(PropagatorKind::TraceContext);
        }
        if self.baggage {
            out.push(PropagatorKind::Baggage);
        }
        if self.jaeger {
            out.push(PropagatorKind::Jaeger);
        }
        out
    }
}

#[derive(Clone)]
pub struct TracingRuntime {
    pub enabled: bool,
    pub service_name: String,
    pub propagators: PropagatorSet,
    pub sampler: SamplerKind,
    pub resource_attributes: Vec<SpanAttribute>,
    pub exporter: Option<SpanExporterFn>,
}

impl Default for TracingRuntime {
    fn default() -> Self {
        Self {
            enabled: false,
            service_name: "mimir".to_string(),
            propagators: PropagatorSet::none(),
            sampler: SamplerKind::ParentBasedAlwaysOn,
            resource_attributes: Vec::new(),
            exporter: None,
        }
    }
}

static GLOBAL_TRACING: OnceLock<TracingRuntime> = OnceLock::new();

pub fn global_tracing() -> Option<&'static TracingRuntime> {
    GLOBAL_TRACING.get()
}

pub fn is_tracing_enabled() -> bool {
    GLOBAL_TRACING.get().is_some_and(|t| t.enabled)
}

/// Initializes process-wide tracing from OTEL_* / JAEGER_* environment variables, matching
/// dskit/tracing.NewOTelOrJaegerFromEnv.
pub fn init_otel_or_jaeger_from_env(
    service_name: &str,
    logger: &dyn Logger,
    exporter: Option<SpanExporterFn>,
) -> Result<&'static TracingRuntime, String> {
    if let Some(rt) = GLOBAL_TRACING.get() {
        return Ok(rt);
    }

    let rt = build_tracing_runtime_from_env(service_name, logger, exporter)?;
    let _ = GLOBAL_TRACING.set(rt);
    GLOBAL_TRACING
        .get()
        .ok_or_else(|| "tracing initialization failed".to_string())
}

pub fn build_tracing_runtime_from_env(
    service_name: &str,
    logger: &dyn Logger,
    exporter: Option<SpanExporterFn>,
) -> Result<TracingRuntime, String> {
    let find_env = |keys: &[&'static str]| -> Option<(&'static str, String)> {
        for &k in keys {
            if let Ok(v) = std::env::var(k) {
                if !v.is_empty() {
                    return Some((k, v));
                }
            }
        }
        None
    };

    if let Some((env_key, _)) = find_env(&[
        "JAEGER_AGENT_HOST",
        "JAEGER_ENDPOINT",
        "JAEGER_SAMPLER_MANAGER_HOST_PORT",
    ]) {
        logger.log(
            LogLevel::Info,
            &[
                ("msg", "Configuring tracing with Jaeger exporter"),
                ("detected_env_var", env_key),
            ],
        );
        let (sampler, mut jaeger_attrs) = parse_jaeger_config_from_env()?;
        let tags = parse_jaeger_tags(&std::env::var("JAEGER_TAGS").unwrap_or_default())?;
        let mut resource_attributes = otel_resource_attributes_from_env();
        resource_attributes.extend(tags);
        resource_attributes.append(&mut jaeger_attrs);
        let propagators = PropagatorSet::from_env();
        logger.log(
            LogLevel::Debug,
            &[(
                "msg",
                "OpenTelemetry tracer provider initialized from Jaeger env vars",
            )],
        );
        return Ok(TracingRuntime {
            enabled: true,
            service_name: service_name.to_string(),
            propagators,
            sampler,
            resource_attributes,
            exporter,
        });
    }

    if let Some((env_key, _)) = find_env(&[
        "OTEL_TRACES_EXPORTER",
        "OTEL_EXPORTER_OTLP_ENDPOINT",
        "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
    ]) {
        logger.log(
            LogLevel::Info,
            &[
                ("msg", "Configuring OpenTelemetry tracing"),
                ("detected_env_var", env_key),
            ],
        );
        logger.log(LogLevel::Info, &[("msg", "initialising OpenTelemetry tracer")]);
        validate_otel_exporter_env()?;
        let sampler = parse_otel_sampler_from_env()?;
        let resource_attributes = otel_resource_attributes_from_env();
        let propagators = PropagatorSet::from_env();
        logger.log(
            LogLevel::Debug,
            &[(
                "msg",
                "OpenTelemetry tracer provider initialized from OTel environment variables",
            )],
        );
        return Ok(TracingRuntime {
            enabled: true,
            service_name: service_name.to_string(),
            propagators,
            sampler,
            resource_attributes,
            exporter,
        });
    }

    Ok(TracingRuntime {
        enabled: false,
        service_name: service_name.to_string(),
        propagators: PropagatorSet::none(),
        sampler: SamplerKind::ParentBasedAlwaysOn,
        resource_attributes: Vec::new(),
        exporter: None,
    })
}

fn validate_otel_exporter_env() -> Result<(), String> {
    let raw_exp = std::env::var("OTEL_TRACES_EXPORTER").unwrap_or_default();
    let exp = raw_exp.trim();
    match exp.to_ascii_lowercase().as_str() {
        "" | "otlp" => {
            let _ = otlp_protocol_from_env()?;
            Ok(())
        }
        "none" | "console" | "jaeger" => Ok(()),
        _ => Err(format!("unknown exporter or metrics producer {exp:?}")),
    }
}

fn parse_otel_sampler_from_env() -> Result<SamplerKind, String> {
    let name = std::env::var("OTEL_TRACES_SAMPLER")
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase();
    if name == "jaeger_remote" || name == "parentbased_jaeger_remote" {
        let parent_based = name == "parentbased_jaeger_remote";
        let args = std::env::var("OTEL_TRACES_SAMPLER_ARG").unwrap_or_default();
        if args.is_empty() {
            return Err(format!(
                "OTEL_TRACES_SAMPLER_ARG is not set for Jaeger remote sampler {name}"
            ));
        }
        let mut endpoint_set = false;
        let mut initial_rate = 0.001_f64;
        for part in args.split(',') {
            let part = part.trim();
            if let Some(ep) = part.strip_prefix("endpoint=") {
                if ep.is_empty() {
                    return Err(format!(
                        "endpoint is not set in OTEL_TRACES_SAMPLER_ARG for Jaeger remote sampler {name}"
                    ));
                }
                endpoint_set = true;
            } else if let Some(ms_str) = part.strip_prefix("pollingIntervalMs=") {
                ms_str.parse::<i64>().map_err(|e| {
                    format!("invalid pollingIntervalMs value in OTEL_TRACES_SAMPLER_ARG: {e}")
                })?;
            } else if let Some(rate_str) = part.strip_prefix("initialSamplingRate=") {
                let r = rate_str.parse::<f64>().map_err(|e| {
                    format!("invalid initialSamplingRate value in OTEL_TRACES_SAMPLER_ARG: {e}")
                })?;
                if !(0.0..=1.0).contains(&r) {
                    return Err(format!(
                        "initialSamplingRate value set in OTEL_TRACES_SAMPLER_ARG must be between 0 and 1, got {r}"
                    ));
                }
                initial_rate = r;
            }
        }
        if !endpoint_set {
            return Err(format!(
                "endpoint is not set in OTEL_TRACES_SAMPLER_ARG for Jaeger remote sampler {name}"
            ));
        }
        let ratio = SamplerKind::ratio_from_f64(initial_rate);
        return Ok(if parent_based {
            SamplerKind::ParentBasedTraceIdRatio(ratio)
        } else {
            SamplerKind::TraceIdRatio(ratio)
        });
    }
    let arg = std::env::var("OTEL_TRACES_SAMPLER_ARG")
        .unwrap_or_default()
        .trim()
        .parse::<f64>()
        .ok()
        .filter(|v| (0.0..=1.0).contains(v))
        .unwrap_or(1.0);
    Ok(match name.as_str() {
        "always_on" => SamplerKind::AlwaysOn,
        "always_off" => SamplerKind::AlwaysOff,
        "traceidratio" => SamplerKind::TraceIdRatio(SamplerKind::ratio_from_f64(arg)),
        "parentbased_always_off" => SamplerKind::ParentBasedAlwaysOff,
        "parentbased_traceidratio" => {
            SamplerKind::ParentBasedTraceIdRatio(SamplerKind::ratio_from_f64(arg))
        }
        "" | "parentbased_always_on" => SamplerKind::ParentBasedAlwaysOn,
        _ => SamplerKind::ParentBasedAlwaysOn,
    })
}

fn parse_jaeger_config_from_env() -> Result<(SamplerKind, Vec<SpanAttribute>), String> {
    if let Ok(ep) = std::env::var("JAEGER_ENDPOINT") {
        if !ep.is_empty() && !ep.contains("://") {
            return Err(format!("cannot parse env var JAEGER_ENDPOINT={ep}: invalid URI"));
        }
    }
    if let Ok(port_s) = std::env::var("JAEGER_AGENT_PORT") {
        if !port_s.is_empty() && port_s.trim().parse::<u16>().is_err() {
            return Err(format!("invalid JAEGER_AGENT_PORT={port_s:?}"));
        }
    }
    let mut stype = std::env::var("JAEGER_SAMPLER_TYPE").unwrap_or_default();
    let param_set = std::env::var("JAEGER_SAMPLER_PARAM").ok().filter(|s| !s.is_empty());
    let param = match param_set {
        Some(ref s) => s
            .parse::<f64>()
            .map_err(|e| format!("cannot parse env var JAEGER_SAMPLER_PARAM={s}: {e}"))?,
        None => 0.0,
    };
    let sampling_server_url = if let Some(e) = non_empty_env("JAEGER_SAMPLING_ENDPOINT") {
        e
    } else if let Some(e) = non_empty_env("JAEGER_SAMPLER_MANAGER_HOST_PORT") {
        e
    } else if let Some(host) = non_empty_env("JAEGER_AGENT_HOST") {
        format!("http://{host}:5778/sampling")
    } else {
        String::new()
    };
    if !sampling_server_url.is_empty() && stype.is_empty() {
        stype = "remote".to_string();
    }
    let not_parent_based = match std::env::var("JAEGER_SAMPLER_NOT_PARENT_BASED") {
        Ok(s) if !s.is_empty() => matches!(s.as_str(), "1" | "t" | "T" | "true" | "TRUE" | "True"),
        _ => false,
    };
    let base = match stype.as_str() {
        "" => SamplerKind::JaegerLegacyAlwaysOn,
        "const" => {
            if param == 0.0 {
                SamplerKind::JaegerLegacyAlwaysOff
            } else {
                SamplerKind::JaegerLegacyAlwaysOn
            }
        }
        "probabilistic" | "remote" => {
            SamplerKind::JaegerLegacyTraceIdRatio(SamplerKind::ratio_from_f64(param))
        }
        other => return Err(format!("unknown sampler type {other:?}")),
    };
    let sampler = if not_parent_based {
        base
    } else {
        match base {
            SamplerKind::JaegerLegacyAlwaysOn => SamplerKind::JaegerLegacyParentBasedAlwaysOn,
            SamplerKind::JaegerLegacyAlwaysOff => SamplerKind::JaegerLegacyParentBasedAlwaysOff,
            SamplerKind::JaegerLegacyTraceIdRatio(t) => {
                SamplerKind::JaegerLegacyParentBasedTraceIdRatio(t)
            }
            other => other,
        }
    };
    // Exact resource attributes emitted by dskit/tracing/otel_jaeger.go:268-276.
    let mut attrs = vec![
        SpanAttribute {
            key: "samplerType".to_string(),
            value: SpanAttrValue::String(stype),
        },
        SpanAttribute {
            key: "samplerParam".to_string(),
            value: SpanAttrValue::Float(param),
        },
        SpanAttribute {
            key: "samplingServerURL".to_string(),
            value: SpanAttrValue::String(sampling_server_url),
        },
    ];
    if not_parent_based {
        attrs.push(SpanAttribute {
            key: "samplerNotParentBased".to_string(),
            value: SpanAttrValue::Bool(true),
        });
    }
    Ok((sampler, attrs))
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

fn parse_jaeger_tags(raw: &str) -> Result<Vec<SpanAttribute>, String> {
    let mut out = Vec::new();
    for p in raw.split(',') {
        if let Some((k, v)) = p.split_once('=') {
            let k = k.trim();
            let mut v = v.trim().to_string();
            if v.starts_with("${") && v.ends_with('}') {
                let inner = &v[2..v.len() - 1];
                let (env_k, def) = inner.split_once(':').unwrap_or((inner, ""));
                let resolved = std::env::var(env_k).unwrap_or_default();
                v = if resolved.is_empty() && !def.is_empty() {
                    def.to_string()
                } else {
                    resolved
                };
            }
            if v.is_empty() {
                return Err(format!("invalid tag {p:?}, expected key=value"));
            }
            out.push(SpanAttribute {
                key: k.to_string(),
                value: SpanAttrValue::String(v),
            });
        } else if !p.is_empty() {
            return Err(format!("invalid tag {p:?}, expected key=value"));
        }
    }
    Ok(out)
}

/// Parses W3C traceparent (`00-<32hex>-<16hex>-<2hex>`), matching
/// `go.opentelemetry.io/otel/propagation/trace_context.go` (`TraceContext.extract` + `extractPart`).
pub fn parse_traceparent(header: &str) -> Option<TraceContext> {
    if header.is_empty() {
        return None;
    }
    fn extract_part<'a>(h: &mut &'a str, expected_len: usize) -> Option<&'a str> {
        let (part, left) = match h.split_once('-') {
            Some((p, l)) => (p, l),
            None => (*h, ""),
        };
        *h = left;
        if part.len() != expected_len {
            return None;
        }
        if !part
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return None;
        }
        Some(part)
    }

    let mut rest = header;
    let ver_s = extract_part(&mut rest, 2)?;
    let version = u8::from_str_radix(ver_s, 16).ok()?;
    if version > 0xfe {
        return None;
    }
    let tid_s = extract_part(&mut rest, 32)?;
    let trace_id = decode_lower_hex_16(tid_s)?;
    let sid_s = extract_part(&mut rest, 16)?;
    let span_id = decode_lower_hex_8(sid_s)?;
    let opts_s = extract_part(&mut rest, 2)?;
    let raw_flags = u8::from_str_radix(opts_s, 16).ok()?;
    // Exact Go go.opentelemetry.io/otel/propagation/trace_context.go:108-114 parity:
    // version 00 rejects extra non-empty trailing fields and reserved flag bits (> 0x03);
    // future versions (01..=fe) mask to FlagsSampled (0x01) | FlagsRandom (0x02).
    if version == 0 && (!rest.is_empty() || raw_flags > 0x03) {
        return None;
    }
    let trace_flags = raw_flags & 0x03;
    let sc = TraceContext {
        trace_id,
        span_id,
        sampled: (trace_flags & 0x01) != 0,
        trace_flags,
        remote: true,
        jaeger_debug_id: None,
        tracestate: None,
        baggage: None,
    };
    sc.is_valid().then_some(sc)
}

/// Parses Jaeger uber-trace-id ({trace-id}:{span-id}:{parent-span-id}:{flags}),
/// left-padding 64-bit trace IDs to 32 hex chars per Go Jaeger propagator.
pub fn parse_uber_trace_id(header: &str) -> Option<TraceContext> {
    let parts: Vec<&str> = header.trim().split(':').collect();
    if parts.len() != 4 {
        return None;
    }
    let tid_raw = parts[0];
    if tid_raw.is_empty() || tid_raw.len() > 32 || !tid_raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let tid_padded = if tid_raw.len() < 32 {
        format!("{}{}", "0".repeat(32 - tid_raw.len()), tid_raw)
    } else {
        tid_raw.to_string()
    };
    let trace_id = decode_hex_16(&tid_padded)?;

    let sid_raw = parts[1];
    if sid_raw.is_empty() || sid_raw.len() > 16 || !sid_raw.bytes().all(|b| b.is_ascii_hexdigit()) {
        return None;
    }
    let sid_padded = if sid_raw.len() < 16 {
        format!("{}{}", "0".repeat(16 - sid_raw.len()), sid_raw)
    } else {
        sid_raw.to_string()
    };
    let span_id = decode_hex_8(&sid_padded)?;

    if parts[3].is_empty() {
        return None;
    }
    let flags = i64::from_str_radix(parts[3], 16).ok()?;
    let sampled = (flags & 0x01) == 0x01;
    let debug = sampled && (flags & 0x02) == 0x02;

    let mut trace_flags = if sampled { 0x01 } else { 0x00 };
    if debug {
        trace_flags |= TRACE_FLAG_JAEGER_DEBUG;
    }
    let sc = TraceContext {
        trace_id,
        span_id,
        sampled,
        trace_flags,
        remote: true,
        jaeger_debug_id: None,
        tracestate: None,
        baggage: None,
    };
    sc.is_valid().then_some(sc)
}

/// Parses and validates a W3C TraceState header matching Go
/// `go.opentelemetry.io/otel/trace/tracestate.go:ParseTraceState`.
/// Returns `None` if empty or invalid.
pub fn parse_tracestate(raw: &str) -> Option<String> {
    if raw.is_empty() {
        return None;
    }
    const MAX_LIST_MEMBERS: usize = 32;
    let is_lcalpha_digit = |b: u8| b.is_ascii_lowercase() || b.is_ascii_digit();
    let check_key_remain = |s: &str| {
        s.bytes()
            .all(|b| b.is_ascii() && (is_lcalpha_digit(b) || matches!(b, b'_' | b'-' | b'*' | b'/')))
    };
    let check_key_part = |key: &str, max_remain: usize| -> bool {
        let bytes = key.as_bytes();
        !bytes.is_empty()
            && bytes[0].is_ascii_lowercase()
            && bytes.len() - 1 <= max_remain
            && check_key_remain(&key[1..])
    };
    let check_key_tenant = |key: &str, max_remain: usize| -> bool {
        let bytes = key.as_bytes();
        !bytes.is_empty()
            && is_lcalpha_digit(bytes[0])
            && bytes.len() - 1 <= max_remain
            && check_key_remain(&key[1..])
    };
    let check_key = |key: &str| -> bool {
        match key.split_once('@') {
            None => check_key_part(key, 255),
            Some((tenant, system)) => check_key_tenant(tenant, 240) && check_key_part(system, 13),
        }
    };
    let check_value_char = |b: u8| (0x20..=0x7e).contains(&b) && b != b',' && b != b'=';
    let check_value_last = |b: u8| (0x21..=0x7e).contains(&b) && b != b',' && b != b'=';
    let check_value = |val: &str| -> bool {
        let bytes = val.as_bytes();
        let n = bytes.len();
        if n == 0 || n > 256 {
            return false;
        }
        bytes[..n - 1].iter().copied().all(check_value_char) && check_value_last(bytes[n - 1])
    };

    let mut members: Vec<(&str, &str)> = Vec::new();
    let mut found = std::collections::HashSet::new();
    for segment in raw.split(',') {
        if segment.is_empty() {
            continue;
        }
        let (k, v) = segment.split_once('=')?;
        let key = k.trim_start_matches([' ', '\t']);
        let val = v.trim_end_matches([' ', '\t']);
        if !check_key(key) || !check_value(val) {
            return None;
        }
        if !found.insert(key) {
            return None;
        }
        members.push((key, val));
        if members.len() > MAX_LIST_MEMBERS {
            return None;
        }
    }
    if members.is_empty() {
        return None;
    }
    let mut out = String::with_capacity(raw.len());
    for (i, (k, v)) in members.into_iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        out.push_str(k);
        out.push('=');
        out.push_str(v);
    }
    Some(out)
}

/// Parses, validates, and canonically serializes a W3C Baggage header matching Go
const BAGGAGE_MAX_MEMBERS: usize = 64;
const BAGGAGE_MAX_BYTES: usize = 8192;

fn parse_baggage_entries(raw: &str) -> Vec<(String, String)> {
    if raw.is_empty() || raw.len() > BAGGAGE_MAX_BYTES {
        return Vec::new();
    }

    fn is_safe_key_byte(b: u8) -> bool {
        b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*' | b'+' | b'-' | b'.' | b'^'
                    | b'_' | b'`' | b'|' | b'~'
            )
    }

    fn is_safe_value_byte(b: u8) -> bool {
        b == 0x21
            || (0x23..=0x2b).contains(&b)
            || (0x2d..=0x3a).contains(&b)
            || (0x3c..=0x5b).contains(&b)
            || (0x5d..=0x7e).contains(&b)
    }

    fn validate_key(s: &str) -> bool {
        !s.is_empty() && s.bytes().all(is_safe_key_byte)
    }

    fn validate_value(s: &str) -> bool {
        s.bytes().all(is_safe_value_byte)
    }

    fn hex_val(b: u8) -> Option<u8> {
        match b {
            b'0'..=b'9' => Some(b - b'0'),
            b'a'..=b'f' => Some(b - b'a' + 10),
            b'A'..=b'F' => Some(b - b'A' + 10),
            _ => None,
        }
    }

    fn replace_invalid_utf8_per_byte(bytes: &[u8]) -> String {
        if let Ok(valid) = std::str::from_utf8(bytes) {
            return valid.to_string();
        }
        let mut out = String::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            match std::str::from_utf8(&bytes[i..]) {
                Ok(valid) => {
                    out.push_str(valid);
                    break;
                }
                Err(err) => {
                    let valid_len = err.valid_up_to();
                    if valid_len > 0 {
                        out.push_str(
                            std::str::from_utf8(&bytes[i..i + valid_len]).unwrap_or_default(),
                        );
                        i += valid_len;
                    }
                    // Match Go utf8.DecodeRuneInString: each invalid byte advances by 1 and emits U+FFFD.
                    out.push('\u{FFFD}');
                    i += 1;
                }
            }
        }
        out
    }

    fn path_unescape(s: &str) -> Option<String> {
        let bytes = s.as_bytes();
        let mut decoded = Vec::with_capacity(bytes.len());
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' {
                if i + 2 >= bytes.len() {
                    return None;
                }
                let hi = hex_val(bytes[i + 1])?;
                let lo = hex_val(bytes[i + 2])?;
                decoded.push((hi << 4) | lo);
                i += 3;
            } else {
                decoded.push(bytes[i]);
                i += 1;
            }
        }
        Some(replace_invalid_utf8_per_byte(&decoded))
    }

    fn value_escape(s: &str) -> String {
        const HEX: &[u8; 16] = b"0123456789ABCDEF";
        let mut out = String::with_capacity(s.len());
        for &b in s.as_bytes() {
            if b == b'%' || !is_safe_value_byte(b) {
                out.push('%');
                out.push(HEX[(b >> 4) as usize] as char);
                out.push(HEX[(b & 0x0f) as usize] as char);
            } else {
                out.push(b as char);
            }
        }
        out
    }

    fn valid_percent_encoding(s: &str) -> bool {
        let bytes = s.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == b'%' {
                if i + 2 >= bytes.len()
                    || hex_val(bytes[i + 1]).is_none()
                    || hex_val(bytes[i + 2]).is_none()
                {
                    return false;
                }
                i += 3;
            } else {
                i += 1;
            }
        }
        true
    }

    fn parse_property_fields(s: &str) -> bool {
        let bytes = s.as_bytes();
        let skip_ws = |mut idx: usize| {
            while idx < bytes.len() && matches!(bytes[idx], b' ' | b'\t') {
                idx += 1;
            }
            idx
        };
        let key_start = skip_ws(0);
        let mut key_end = key_start;
        while key_end < bytes.len() && is_safe_key_byte(bytes[key_end]) {
            key_end += 1;
        }
        if key_start == key_end {
            return false;
        }
        let idx = skip_ws(key_end);
        if idx == bytes.len() {
            return true;
        }
        if bytes[idx] != b'=' {
            return false;
        }
        let val_start = skip_ws(idx + 1);
        let mut val_end = val_start;
        while val_end < bytes.len() && is_safe_value_byte(bytes[val_end]) {
            val_end += 1;
        }
        let end = skip_ws(val_end);
        if end != bytes.len() {
            return false;
        }
        valid_percent_encoding(&s[val_start..val_end])
    }

    fn validate_and_normalize_metadata(raw_meta: &str) -> Option<String> {
        let mut parts = Vec::new();
        for seg in raw_meta.split(';') {
            if seg.is_empty() {
                continue;
            }
            if !parse_property_fields(seg) {
                return None;
            }
            parts.push(seg);
        }
        Some(parts.join(";"))
    }

    let mut order: Vec<String> = Vec::new();
    let mut entries: std::collections::HashMap<String, (String, usize)> =
        std::collections::HashMap::new();
    let mut total_bytes: usize = 0;

    for member_str in raw.split(',') {
        if entries.len() >= BAGGAGE_MAX_MEMBERS {
            break;
        }
        let (key_value, metadata) = match member_str.split_once(';') {
            Some((kv, raw_meta)) => {
                let Some(norm) = validate_and_normalize_metadata(raw_meta) else {
                    continue;
                };
                (kv, norm)
            }
            None => (member_str, String::new()),
        };
        let Some((k, v)) = key_value.split_once('=') else {
            continue;
        };
        let key = k.trim();
        if !validate_key(key) {
            continue;
        }
        let raw_val = v.trim();
        if !validate_value(raw_val) {
            continue;
        }
        let Some(unescaped) = path_unescape(raw_val) else {
            continue;
        };
        let mut serialized = format!("{key}={}", value_escape(&unescaped));
        if !metadata.is_empty() {
            serialized.push(';');
            serialized.push_str(&metadata);
        }

        let existing = entries.contains_key(key);
        let mut member_bytes = serialized.len();
        if !existing && !entries.is_empty() {
            member_bytes += 1;
        }
        let new_total = if let Some((_, old_size)) = entries.get(key) {
            total_bytes - *old_size + member_bytes
        } else {
            total_bytes + member_bytes
        };
        if new_total > BAGGAGE_MAX_BYTES {
            break;
        }
        if !existing {
            order.push(key.to_string());
        }
        entries.insert(key.to_string(), (serialized, member_bytes));
        total_bytes = new_total;
    }

    order
        .into_iter()
        .filter_map(|k| entries.remove(&k).map(|(s, _)| (k, s)))
        .collect()
}

/// `go.opentelemetry.io/otel/baggage/baggage.go:Parse` + `Baggage.String`.
/// Skips invalid members while retaining valid ones; returns `None` if empty or >8192 bytes.
pub fn parse_baggage(raw: &str) -> Option<String> {
    let parsed = parse_baggage_entries(raw);
    if parsed.is_empty() {
        return None;
    }
    let out: Vec<&str> = parsed.iter().map(|(_, s)| s.as_str()).collect();
    Some(out.join(","))
}

/// `go.opentelemetry.io/otel/propagation/baggage.go:extractMultiBaggage` + `baggage.New`.
fn extract_multi_baggage(values: &[&str]) -> Option<String> {
    if values.is_empty() {
        return None;
    }
    let mut total_raw_bytes: usize = 0;
    let mut members: Vec<(String, String)> = Vec::new();
    for (i, b_str) in values.iter().enumerate() {
        if i > 0 {
            total_raw_bytes += 1; // comma separator between combined header values
        }
        total_raw_bytes += b_str.len();
        if total_raw_bytes > BAGGAGE_MAX_BYTES {
            return None;
        }
        if members.len() <= BAGGAGE_MAX_MEMBERS {
            members.extend(parse_baggage_entries(b_str));
        }
    }
    if members.is_empty() {
        return None;
    }
    // Resolve duplicates last-one-wins across all parsed headers (Go baggage.New),
    // then enforce member count (64) and total byte (8192) limits.
    let mut order: Vec<String> = Vec::new();
    let mut merged: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    for (k, serialized) in members {
        if !merged.contains_key(&k) {
            order.push(k.clone());
        }
        merged.insert(k, serialized);
    }
    while order.len() > BAGGAGE_MAX_MEMBERS {
        if let Some(k) = order.pop() {
            merged.remove(&k);
        }
    }
    let mut total_bytes: usize = 0;
    let mut kept: Vec<String> = Vec::with_capacity(order.len());
    for k in order {
        let Some(serialized) = merged.remove(&k) else {
            continue;
        };
        let add = serialized.len() + usize::from(!kept.is_empty());
        if total_bytes + add > BAGGAGE_MAX_BYTES {
            continue;
        }
        total_bytes += add;
        kept.push(serialized);
    }
    (!kept.is_empty()).then(|| kept.join(","))
}

fn apply_propagators(
    traceparent: Option<&str>,
    tracestate: Option<&str>,
    parsed_baggage: Option<String>,
    uber_trace_id: Option<&str>,
    jaeger_debug_id: Option<&str>,
    propagators: &PropagatorSet,
) -> TraceContext {
    let mut ctx = TraceContext::default();

    for kind in propagators.ordered() {
        match kind {
            PropagatorKind::TraceContext => {
                if let Some(tp) = traceparent {
                    if let Some(mut parsed) = parse_traceparent(tp) {
                        parsed.tracestate = tracestate.and_then(parse_tracestate);
                        parsed.baggage = ctx.baggage.take();
                        parsed.jaeger_debug_id = ctx.jaeger_debug_id.take();
                        parsed.trace_flags |= ctx.trace_flags & TRACE_FLAG_JAEGER_DEBUG;
                        ctx = parsed;
                    }
                }
            }
            PropagatorKind::Baggage => {
                if let Some(ref b) = parsed_baggage {
                    ctx.baggage = Some(b.clone());
                }
            }
            PropagatorKind::Jaeger => {
                if let Some(utid) = uber_trace_id {
                    if let Some(parsed) = parse_uber_trace_id(utid) {
                        if ctx.is_valid()
                            && ctx.remote
                            && ctx.trace_id == parsed.trace_id
                            && ctx.span_id == parsed.span_id
                        {
                            ctx.trace_flags |= parsed.trace_flags & TRACE_FLAG_JAEGER_DEBUG;
                        } else {
                            let preserved_baggage = ctx.baggage.take();
                            let preserved_debug_id = ctx.jaeger_debug_id.take();
                            let preserved_debug_flag = ctx.trace_flags & TRACE_FLAG_JAEGER_DEBUG;
                            ctx = parsed;
                            ctx.trace_flags |= preserved_debug_flag;
                            ctx.baggage = preserved_baggage;
                            ctx.jaeger_debug_id = preserved_debug_id;
                        }
                    }
                }
                if let Some(dbg) = jaeger_debug_id.filter(|s| !s.is_empty()) {
                    ctx.jaeger_debug_id = Some(dbg.to_string());
                }
            }
        }
    }

    ctx
}

/// Extracts TraceContext from case-insensitive HTTP header pairs in configured composite
/// propagator order (default: tracecontext, baggage, jaeger + Jaeger-Debug-Id).
pub fn extract_from_headers<'a>(
    headers: impl Iterator<Item = (&'a str, &'a str)>,
    propagators: &PropagatorSet,
) -> TraceContext {
    let mut traceparent: Option<&str> = None;
    let mut tracestate: Option<&str> = None;
    let mut baggage_values: Vec<&str> = Vec::new();
    let mut uber_trace_id: Option<&str> = None;
    let mut jaeger_debug_id: Option<&str> = None;

    for (k, v) in headers {
        if k.eq_ignore_ascii_case("traceparent") && traceparent.is_none() {
            traceparent = Some(v);
        } else if k.eq_ignore_ascii_case("tracestate") && tracestate.is_none() {
            tracestate = Some(v);
        } else if k.eq_ignore_ascii_case("baggage") {
            baggage_values.push(v);
        } else if k.eq_ignore_ascii_case("uber-trace-id") && uber_trace_id.is_none() {
            uber_trace_id = Some(v);
        } else if k.eq_ignore_ascii_case("jaeger-debug-id") && jaeger_debug_id.is_none() {
            jaeger_debug_id = Some(v);
        }
    }

    let parsed_baggage = extract_multi_baggage(&baggage_values);
    let jaeger_debug_id = jaeger_debug_id.filter(|s| !s.is_empty());
    apply_propagators(
        traceparent,
        tracestate,
        parsed_baggage,
        uber_trace_id,
        jaeger_debug_id,
        propagators,
    )
}

/// Extracts TraceContext using exact case-sensitive key matching and first-value semantics,
/// matching Go's `HttpgrpcHeadersCarrier.Get` and `MetadataMapTracingCarrier.Get`
/// (which do not implement `ValuesGetter` and do not fold canonical HTTP header casing).
pub fn extract_from_exact_headers<'a>(
    headers: impl Iterator<Item = (&'a str, &'a str)>,
    propagators: &PropagatorSet,
) -> TraceContext {
    let mut traceparent: Option<&str> = None;
    let mut tracestate: Option<&str> = None;
    let mut baggage: Option<&str> = None;
    let mut uber_trace_id: Option<&str> = None;
    let mut jaeger_debug_id: Option<&str> = None;

    for (k, v) in headers {
        match k {
            "traceparent" if traceparent.is_none() => traceparent = Some(v),
            "tracestate" if tracestate.is_none() => tracestate = Some(v),
            "baggage" if baggage.is_none() => baggage = Some(v),
            "uber-trace-id" if uber_trace_id.is_none() => uber_trace_id = Some(v),
            "Jaeger-Debug-Id" if jaeger_debug_id.is_none() => jaeger_debug_id = Some(v),
            _ => {}
        }
    }

    let parsed_baggage = baggage.and_then(parse_baggage);
    let jaeger_debug_id = jaeger_debug_id.filter(|s| !s.is_empty());
    apply_propagators(
        traceparent,
        tracestate,
        parsed_baggage,
        uber_trace_id,
        jaeger_debug_id,
        propagators,
    )
}

/// Extracts W3C TraceContext from raw headers regardless of global tracing state
/// (used by Kafka ingest_storage `recordsPropagator()`).
pub fn extract_w3c_trace_context<'a>(
    headers: impl Iterator<Item = (&'a str, &'a str)>,
) -> TraceContext {
    let w3c_only = PropagatorSet::tracecontext_only();
    extract_from_headers(headers, &w3c_only)
}

/// Extracts TraceContext from an http::HeaderMap using an explicit PropagatorSet.
pub fn extract_from_http_headers_with_propagators(
    headers: &hyper::http::HeaderMap,
    propagators: &PropagatorSet,
) -> TraceContext {
    let iter = headers
        .iter()
        .filter_map(|(k, v)| v.to_str().ok().map(|vs| (k.as_str(), vs)));
    extract_from_headers(iter, propagators)
}

/// Extracts TraceContext from an http::HeaderMap using the global propagator.
/// When global tracing is unset or disabled, returns an empty no-op TraceContext
/// matching Go dskit/tracing (no-op global TextMapPropagator).
pub fn extract_from_http_headers(headers: &hyper::http::HeaderMap) -> TraceContext {
    let Some(rt) = global_tracing().filter(|t| t.enabled) else {
        return TraceContext::default();
    };
    extract_from_http_headers_with_propagators(headers, &rt.propagators)
}

/// Starts a server/consumer span context from an extracted parent context using an explicit
/// `TracingRuntime`. When `!rt.enabled`, returns an empty no-op context.
pub fn start_server_span_context_with_runtime(
    rt: &TracingRuntime,
    extracted: &TraceContext,
    create_new_trace: bool,
) -> (TraceContext, Option<[u8; 8]>) {
    if !rt.enabled {
        return (TraceContext::default(), None);
    }

    let sampler = rt.sampler;
    let effective_parent = if create_new_trace {
        TraceContext {
            trace_flags: extracted.trace_flags & TRACE_FLAG_JAEGER_DEBUG,
            jaeger_debug_id: extracted.jaeger_debug_id.clone(),
            baggage: extracted.baggage.clone(),
            ..TraceContext::default()
        }
    } else {
        extracted.clone()
    };

    let (trace_id, parent_span_id) = if effective_parent.is_valid() {
        (effective_parent.trace_id, Some(effective_parent.span_id))
    } else {
        (random_trace_id(), None)
    };
    let span_id = random_span_id();
    let sampled = sampler.should_sample(&effective_parent, &trace_id);
    if sampled && rt.exporter.is_some() {
        let jaeger_debug_id = sampler
            .jaeger_debugging_enabled()
            .then(|| effective_parent.jaeger_debug_id.clone())
            .flatten();
        let tracestate = effective_parent.tracestate.clone().filter(|s| !s.is_empty());
        if tracestate.is_some() || jaeger_debug_id.is_some() {
            record_started_span_meta(trace_id, span_id, tracestate, jaeger_debug_id);
        }
    }

    (
        TraceContext {
            trace_id,
            span_id,
            sampled,
            // OTel SDK `tracer.newSpan`: `psc.TraceFlags() | FlagsSampled` / `&^ FlagsSampled`
            // (the parent's W3C random bit 0x02 and Jaeger debug flag 0x80 are inherited).
            trace_flags: (effective_parent.trace_flags & (0x02 | TRACE_FLAG_JAEGER_DEBUG))
                | u8::from(sampled),
            remote: false,
            jaeger_debug_id: effective_parent.jaeger_debug_id,
            tracestate: effective_parent.tracestate,
            baggage: effective_parent.baggage,
        },
        parent_span_id,
    )
}

/// Starts a server/consumer span context from an extracted parent context.
/// When global tracing is unset or disabled, returns `(TraceContext::default(), None)`.
pub fn start_server_span_context(
    extracted: &TraceContext,
    create_new_trace: bool,
) -> (TraceContext, Option<[u8; 8]>) {
    let Some(rt) = global_tracing().filter(|t| t.enabled) else {
        return (TraceContext::default(), None);
    };
    start_server_span_context_with_runtime(rt, extracted, create_new_trace)
}

/// Starts an outgoing client/internal span context from an active parent context using `rt`.
pub fn start_client_span_context_with_runtime(
    rt: &TracingRuntime,
    parent: &TraceContext,
) -> (TraceContext, Option<[u8; 8]>) {
    start_server_span_context_with_runtime(rt, parent, false)
}

/// Starts an outgoing client/internal span context using global tracing.
pub fn start_client_span_context(parent: &TraceContext) -> (TraceContext, Option<[u8; 8]>) {
    start_server_span_context(parent, false)
}

/// Mints a sampled child `TraceContext` from an already-sampled `parent` without
/// re-evaluating the root sampler (used by Kafka `sampledOnlyTracer` on produce/consume).
pub fn mint_sampled_child_context(parent: &TraceContext) -> (TraceContext, Option<[u8; 8]>) {
    let span_id = random_span_id();
    let child = TraceContext {
        trace_id: parent.trace_id,
        span_id,
        sampled: true,
        trace_flags: parent.trace_flags | 0x01,
        remote: false,
        jaeger_debug_id: parent.jaeger_debug_id.clone(),
        tracestate: parent.tracestate.clone(),
        baggage: parent.baggage.clone(),
    };
    (child, Some(parent.span_id))
}

/// Resolves the span context for a sampled Kafka produce/consume record given `rt`:
/// - When `rt` is enabled, mints a sampled child `TraceContext` (preserving `sampled = true`
///   regardless of the root sampler) and returns `(child, Some(parent.span_id), true)`.
/// - When `rt` is unset or disabled, propagates `parent` unchanged without creating/exporting
///   a span, returning `(parent.clone(), None, false)` (matching Go `sampledOnlyTracer` +
///   `recordsPropagator()`).
pub fn start_kafka_sampled_span_context_with_runtime(
    rt: Option<&TracingRuntime>,
    parent: &TraceContext,
) -> (TraceContext, Option<[u8; 8]>, bool) {
    if let Some(r) = rt.filter(|r| r.enabled) {
        let (child, parent_span_id) = mint_sampled_child_context(parent);
        if r.exporter.is_some() {
            let tracestate = child.tracestate.clone().filter(|s| !s.is_empty());
            if tracestate.is_some() {
                record_started_span_meta(child.trace_id, child.span_id, tracestate, None);
            }
        }
        (child, parent_span_id, true)
    } else {
        (parent.clone(), None, false)
    }
}

/// Process-global variant of [`start_kafka_sampled_span_context_with_runtime`].
pub fn start_kafka_sampled_span_context(
    parent: &TraceContext,
) -> (TraceContext, Option<[u8; 8]>, bool) {
    start_kafka_sampled_span_context_with_runtime(global_tracing(), parent)
}

pub fn now_unix_nanos() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

pub fn random_trace_id() -> [u8; 16] {
    let mut id = [0u8; 16];
    let mut rng = rand::thread_rng();
    loop {
        rng.fill_bytes(&mut id);
        if id != [0u8; 16] {
            return id;
        }
    }
}

pub fn random_span_id() -> [u8; 8] {
    let mut id = [0u8; 8];
    let mut rng = rand::thread_rng();
    loop {
        rng.fill_bytes(&mut id);
        if id != [0u8; 8] {
            return id;
        }
    }
}

fn hex_encode(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn decode_lower_hex_16(s: &str) -> Option<[u8; 16]> {
    if s.len() != 32 || s.bytes().any(|b| b.is_ascii_uppercase()) {
        return None;
    }
    decode_hex_16(s)
}

fn decode_lower_hex_8(s: &str) -> Option<[u8; 8]> {
    if s.len() != 16 || s.bytes().any(|b| b.is_ascii_uppercase()) {
        return None;
    }
    decode_hex_8(s)
}

fn decode_hex_16(s: &str) -> Option<[u8; 16]> {
    if s.len() != 32 {
        return None;
    }
    let b = s.as_bytes();
    let mut out = [0u8; 16];
    for i in 0..16 {
        out[i] = (hex_nibble(b[i * 2])? << 4) | hex_nibble(b[i * 2 + 1])?;
    }
    Some(out)
}

fn decode_hex_8(s: &str) -> Option<[u8; 8]> {
    if s.len() != 16 {
        return None;
    }
    let b = s.as_bytes();
    let mut out = [0u8; 8];
    for i in 0..8 {
        out[i] = (hex_nibble(b[i * 2])? << 4) | hex_nibble(b[i * 2 + 1])?;
    }
    Some(out)
}

/// Computes the service name for tracing (cmd/mimir/main.go).
pub fn resolve_service_name(targets: &[String]) -> String {
    if let Ok(name) = std::env::var("OTEL_SERVICE_NAME") {
        if !name.is_empty() {
            return name;
        }
    }
    if let Ok(name) = std::env::var("JAEGER_SERVICE_NAME") {
        if !name.is_empty() {
            return name;
        }
    }
    if targets.len() == 1 {
        format!("mimir-{}", targets[0])
    } else {
        "mimir".to_string()
    }
}

pub fn detected_exporter_kind() -> Option<String> {
    for k in [
        "JAEGER_AGENT_HOST",
        "JAEGER_ENDPOINT",
        "JAEGER_SAMPLER_MANAGER_HOST_PORT",
    ] {
        if std::env::var(k).ok().is_some_and(|v| !v.is_empty()) {
            return Some("jaeger".to_string());
        }
    }
    if let Ok(exp) = std::env::var("OTEL_TRACES_EXPORTER") {
        if !exp.is_empty() {
            return Some(exp);
        }
    }
    if std::env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
        .ok()
        .is_some_and(|v| !v.is_empty())
        || std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT")
            .ok()
            .is_some_and(|v| !v.is_empty())
    {
        return Some("otlp".to_string());
    }
    None
}

/// Resolves the Jaeger HTTP collector endpoint from env vars (`JAEGER_ENDPOINT`,
/// `OTEL_EXPORTER_JAEGER_ENDPOINT`, or default `http://localhost:14268/api/traces` when
/// `OTEL_TRACES_EXPORTER=jaeger`).
pub fn jaeger_endpoint_from_env() -> Option<String> {
    for k in ["JAEGER_ENDPOINT", "OTEL_EXPORTER_JAEGER_ENDPOINT"] {
        if let Ok(ep) = std::env::var(k) {
            let trimmed = ep.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    if std::env::var("OTEL_TRACES_EXPORTER")
        .ok()
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("jaeger"))
    {
        return Some("http://localhost:14268/api/traces".to_string());
    }
    None
}

/// Returns `(user, password)` for Jaeger collector Basic Auth when both
/// `OTEL_EXPORTER_JAEGER_USER` and `OTEL_EXPORTER_JAEGER_PASSWORD` are non-empty.
pub fn jaeger_basic_auth_from_env() -> Option<(String, String)> {
    let user = std::env::var("OTEL_EXPORTER_JAEGER_USER").ok()?;
    let pass = std::env::var("OTEL_EXPORTER_JAEGER_PASSWORD").ok()?;
    if user.is_empty() || pass.is_empty() {
        return None;
    }
    Some((user, pass))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OtlpProtocol {
    HttpProtobuf,
    HttpJson,
    Grpc,
}

/// Resolves the OTLP transport protocol from `OTEL_EXPORTER_OTLP_TRACES_PROTOCOL` or
/// `OTEL_EXPORTER_OTLP_PROTOCOL`, defaulting to `http/protobuf` per OTel `autoexport`.
pub fn otlp_protocol_from_env() -> Result<OtlpProtocol, String> {
    let raw = non_empty_trimmed_env("OTEL_EXPORTER_OTLP_TRACES_PROTOCOL")
        .or_else(|| non_empty_trimmed_env("OTEL_EXPORTER_OTLP_PROTOCOL"));
    match raw.as_deref() {
        None => Ok(OtlpProtocol::HttpProtobuf),
        Some("http/protobuf") => Ok(OtlpProtocol::HttpProtobuf),
        Some("http/json") => Ok(OtlpProtocol::HttpJson),
        Some("grpc") => Ok(OtlpProtocol::Grpc),
        Some(other) => Err(format!(
            "invalid OTLP protocol {other:?} - should be one of ['grpc', 'http/protobuf', 'http/json']"
        )),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum JaegerTarget {
    HttpCollector(String),
    UdpAgent { host: String, port: String },
}

/// Resolves the Jaeger target (HTTP Thrift collector or UDP Compact Thrift agent) from env vars,
/// matching `dskit/tracing/otel_jaeger.go`: explicit `JAEGER_ENDPOINT` /
/// `OTEL_EXPORTER_JAEGER_ENDPOINT` takes precedence, then UDP agent env vars
/// (`JAEGER_AGENT_HOST` / `JAEGER_SAMPLER_MANAGER_HOST_PORT` / `JAEGER_AGENT_PORT`),
/// and only falls back to `http://localhost:14268/api/traces` when `OTEL_TRACES_EXPORTER=jaeger`
/// is set with none of those.
pub fn jaeger_target_from_env() -> Result<Option<JaegerTarget>, String> {
    for k in ["JAEGER_ENDPOINT", "OTEL_EXPORTER_JAEGER_ENDPOINT"] {
        if let Some(ep) = non_empty_trimmed_env(k) {
            if !ep.starts_with("http://") && !ep.starts_with("https://") {
                return Err(format!("cannot parse env var {k}={ep}: invalid URI"));
            }
            return Ok(Some(JaegerTarget::HttpCollector(ep)));
        }
    }
    let has_agent_env = non_empty_trimmed_env("JAEGER_AGENT_HOST").is_some()
        || non_empty_trimmed_env("JAEGER_SAMPLER_MANAGER_HOST_PORT").is_some()
        || non_empty_trimmed_env("JAEGER_AGENT_PORT").is_some();
    if has_agent_env {
        let host =
            non_empty_trimmed_env("JAEGER_AGENT_HOST").unwrap_or_else(|| "localhost".to_string());
        let port =
            non_empty_trimmed_env("JAEGER_AGENT_PORT").unwrap_or_else(|| "6831".to_string());
        if port.parse::<u16>().is_err() {
            return Err(format!("invalid JAEGER_AGENT_PORT={port:?}"));
        }
        return Ok(Some(JaegerTarget::UdpAgent { host, port }));
    }
    if std::env::var("OTEL_TRACES_EXPORTER")
        .ok()
        .is_some_and(|v| v.trim().eq_ignore_ascii_case("jaeger"))
    {
        return Ok(Some(JaegerTarget::HttpCollector(
            "http://localhost:14268/api/traces".to_string(),
        )));
    }
    Ok(None)
}

/// Parses `OTEL_RESOURCE_ATTRIBUTES` (`k1=v1,k2=v2` with `%XX` URL-unescaping per OTel spec).
pub fn parse_otel_resource_attributes(raw: &str) -> Vec<SpanAttribute> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let mut order: Vec<String> = Vec::new();
    let mut vals: BTreeMap<String, String> = BTreeMap::new();
    for pair in trimmed.split(',') {
        let Some((k, v)) = pair.split_once('=') else {
            continue;
        };
        let key = k.trim();
        if key.is_empty() {
            continue;
        }
        let val_trimmed = v.trim();
        let val = path_unescape_percent(val_trimmed).unwrap_or_else(|| val_trimmed.to_string());
        if !vals.contains_key(key) {
            order.push(key.to_string());
        }
        vals.insert(key.to_string(), val);
    }
    order
        .into_iter()
        .filter_map(|k| {
            vals.remove(&k).map(|v| SpanAttribute {
                key: k,
                value: SpanAttrValue::String(v),
            })
        })
        .collect()
}

pub fn otel_resource_attributes_from_env() -> Vec<SpanAttribute> {
    non_empty_trimmed_env("OTEL_RESOURCE_ATTRIBUTES")
        .map(|raw| parse_otel_resource_attributes(&raw))
        .unwrap_or_default()
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OtlpTlsEnvConfig {
    pub ca_cert_path: Option<String>,
    pub client_cert_path: Option<String>,
    pub client_key_path: Option<String>,
}

fn non_empty_trimmed_env(key: &str) -> Option<String> {
    std::env::var(key)
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// Resolves OTLP TLS CA & mTLS certificate paths from `OTEL_EXPORTER_OTLP_[TRACES_]*` env vars,
/// matching `otlptracehttp/internal/otlpconfig/envconfig.go`.
pub fn otlp_tls_paths_from_env() -> OtlpTlsEnvConfig {
    let ca_cert_path = non_empty_trimmed_env("OTEL_EXPORTER_OTLP_TRACES_CERTIFICATE")
        .or_else(|| non_empty_trimmed_env("OTEL_EXPORTER_OTLP_CERTIFICATE"));
    let (client_cert_path, client_key_path) = match (
        non_empty_trimmed_env("OTEL_EXPORTER_OTLP_TRACES_CLIENT_CERTIFICATE"),
        non_empty_trimmed_env("OTEL_EXPORTER_OTLP_TRACES_CLIENT_KEY"),
    ) {
        (Some(c), Some(k)) => (Some(c), Some(k)),
        _ => match (
            non_empty_trimmed_env("OTEL_EXPORTER_OTLP_CLIENT_CERTIFICATE"),
            non_empty_trimmed_env("OTEL_EXPORTER_OTLP_CLIENT_KEY"),
        ) {
            (Some(c), Some(k)) => (Some(c), Some(k)),
            _ => (None, None),
        },
    };
    OtlpTlsEnvConfig {
        ca_cert_path,
        client_cert_path,
        client_key_path,
    }
}

/// Resolves OTLP HTTP exporter timeout (milliseconds) from `OTEL_EXPORTER_OTLP_TRACES_TIMEOUT`
/// or `OTEL_EXPORTER_OTLP_TIMEOUT`.
pub fn otlp_timeout_from_env() -> Option<Duration> {
    for key in [
        "OTEL_EXPORTER_OTLP_TRACES_TIMEOUT",
        "OTEL_EXPORTER_OTLP_TIMEOUT",
    ] {
        if let Some(raw) = non_empty_trimmed_env(key) {
            if let Ok(ms) = raw.parse::<u64>() {
                if ms > 0 {
                    return Some(Duration::from_millis(ms));
                }
            }
        }
    }
    None
}

fn is_http_token_char(b: u8) -> bool {
    b.is_ascii_alphanumeric()
        || matches!(
            b,
            b'!' | b'#' | b'$' | b'%' | b'&' | b'\'' | b'*' | b'+' | b'-' | b'.' | b'^' | b'_' | b'`' | b'|' | b'~'
        )
}

fn path_unescape_percent(raw: &str) -> Option<String> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return None;
            }
            let hi = hex_nibble(bytes[i + 1])?;
            let lo = hex_nibble(bytes[i + 2])?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).ok()
}

/// Parses comma-separated `key=value` pairs per OTel OTLP header spec (`url.PathUnescape` on
/// values, trimmed names and values).
pub fn parse_otlp_headers_str(raw: &str) -> Vec<(String, String)> {
    let mut map: BTreeMap<String, String> = BTreeMap::new();
    for pair in raw.split(',') {
        let Some((n, v)) = pair.split_once('=') else {
            continue;
        };
        let name = n.trim();
        if name.is_empty() || !name.bytes().all(is_http_token_char) {
            continue;
        }
        let Some(decoded) = path_unescape_percent(v) else {
            continue;
        };
        map.insert(name.to_string(), decoded.trim().to_string());
    }
    map.into_iter().collect()
}

/// Reads `OTEL_EXPORTER_OTLP_HEADERS` and `OTEL_EXPORTER_OTLP_TRACES_HEADERS` (with
/// `TRACES_HEADERS` taking precedence).
pub fn otlp_headers_from_env() -> Vec<(String, String)> {
    let mut map: BTreeMap<String, String> = BTreeMap::new();
    for key in [
        "OTEL_EXPORTER_OTLP_HEADERS",
        "OTEL_EXPORTER_OTLP_TRACES_HEADERS",
    ] {
        if let Some(raw) = non_empty_trimmed_env(key) {
            for (k, v) in parse_otlp_headers_str(&raw) {
                map.insert(k, v);
            }
        }
    }
    map.into_iter().collect()
}

struct StartedSpanMeta {
    tracestate: Option<String>,
    jaeger_debug_id: Option<String>,
    started_at: std::time::Instant,
}

type StartedSpanMetaMap = Mutex<HashMap<([u8; 16], [u8; 8]), StartedSpanMeta>>;
static STARTED_SPAN_META: OnceLock<StartedSpanMetaMap> = OnceLock::new();

fn record_started_span_meta(
    trace_id: [u8; 16],
    span_id: [u8; 8],
    tracestate: Option<String>,
    jaeger_debug_id: Option<String>,
) {
    let map = STARTED_SPAN_META.get_or_init(|| Mutex::new(HashMap::new()));
    if let Ok(mut g) = map.lock() {
        // Reap only genuinely abandoned entries (older than 1h) if map grows very large;
        // never evict active concurrent spans on a small fixed queue cap.
        if g.len() >= 65_536 {
            let cutoff = std::time::Duration::from_secs(3600);
            g.retain(|_, v| v.started_at.elapsed() < cutoff);
        }
        g.insert(
            (trace_id, span_id),
            StartedSpanMeta {
                tracestate,
                jaeger_debug_id,
                started_at: std::time::Instant::now(),
            },
        );
    }
}

fn take_started_span_meta(trace_id: [u8; 16], span_id: [u8; 8]) -> Option<StartedSpanMeta> {
    let map = STARTED_SPAN_META.get()?;
    let mut g = map.lock().ok()?;
    g.remove(&(trace_id, span_id))
}

pub fn otlp_traces_endpoint_from_env() -> Option<String> {
    otlp_traces_endpoint_for_protocol(OtlpProtocol::HttpProtobuf)
}

fn otlp_insecure_from_env() -> Option<bool> {
    for key in [
        "OTEL_EXPORTER_OTLP_TRACES_INSECURE",
        "OTEL_EXPORTER_OTLP_INSECURE",
    ] {
        if let Some(raw) = non_empty_trimmed_env(key) {
            if raw.eq_ignore_ascii_case("true") || raw == "1" {
                return Some(true);
            }
            if raw.eq_ignore_ascii_case("false") || raw == "0" {
                return Some(false);
            }
        }
    }
    None
}

pub fn otlp_traces_endpoint_for_protocol(proto: OtlpProtocol) -> Option<String> {
    match proto {
        OtlpProtocol::HttpProtobuf | OtlpProtocol::HttpJson => {
            if let Ok(ep) = std::env::var("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT") {
                if !ep.is_empty() {
                    return Some(ep);
                }
            }
            if let Ok(ep) = std::env::var("OTEL_EXPORTER_OTLP_ENDPOINT") {
                if !ep.is_empty() {
                    let trimmed = ep.trim_end_matches('/');
                    return Some(format!("{trimmed}/v1/traces"));
                }
            }
            if std::env::var("OTEL_TRACES_EXPORTER")
                .ok()
                .is_some_and(|v| v.trim().eq_ignore_ascii_case("otlp"))
            {
                return Some("http://localhost:4318/v1/traces".to_string());
            }
            None
        }
        OtlpProtocol::Grpc => {
            let raw = non_empty_trimmed_env("OTEL_EXPORTER_OTLP_TRACES_ENDPOINT")
                .or_else(|| non_empty_trimmed_env("OTEL_EXPORTER_OTLP_ENDPOINT"))
                .or_else(|| {
                    std::env::var("OTEL_TRACES_EXPORTER")
                        .ok()
                        .is_some_and(|v| v.trim().eq_ignore_ascii_case("otlp"))
                        .then(|| "http://localhost:4317".to_string())
                })?;
            if raw.contains("://") {
                Some(raw)
            } else {
                let tls = otlp_tls_paths_from_env();
                let use_https = match otlp_insecure_from_env() {
                    Some(true) => false,
                    Some(false) => true,
                    None => tls.ca_cert_path.is_some() || tls.client_cert_path.is_some(),
                };
                let scheme = if use_https { "https://" } else { "http://" };
                Some(format!("{scheme}{raw}"))
            }
        }
    }
}

pub fn export_span_with_runtime(rt: &TracingRuntime, mut span: ExportedSpan) {
    if let Some(ref exp) = rt.exporter {
        let meta = take_started_span_meta(span.trace_id, span.span_id);
        if let Some(meta) = meta {
            if span.trace_state().is_none() {
                if let Some(ts) = meta.tracestate {
                    span.set_trace_state(ts);
                }
            }
            if rt.sampler.jaeger_debugging_enabled()
                && !span.attributes.iter().any(|a| a.key == "jaeger-debug-id")
            {
                if let Some(dbg) = meta.jaeger_debug_id {
                    span.attributes.push(SpanAttribute {
                        key: "jaeger-debug-id".to_string(),
                        value: SpanAttrValue::String(dbg),
                    });
                }
            }
        }
        exp(span);
    }
}

/// Canonical gRPC status code string matching `otelgrpc` v0.72 `canonicalString`.
pub fn grpc_canonical_status_code(code: i32) -> String {
    match code {
        0 => "OK".to_string(),
        1 => "CANCELLED".to_string(),
        2 => "UNKNOWN".to_string(),
        3 => "INVALID_ARGUMENT".to_string(),
        4 => "DEADLINE_EXCEEDED".to_string(),
        5 => "NOT_FOUND".to_string(),
        6 => "ALREADY_EXISTS".to_string(),
        7 => "PERMISSION_DENIED".to_string(),
        8 => "RESOURCE_EXHAUSTED".to_string(),
        9 => "FAILED_PRECONDITION".to_string(),
        10 => "ABORTED".to_string(),
        11 => "OUT_OF_RANGE".to_string(),
        12 => "UNIMPLEMENTED".to_string(),
        13 => "INTERNAL".to_string(),
        14 => "UNAVAILABLE".to_string(),
        15 => "DATA_LOSS".to_string(),
        16 => "UNAUTHENTICATED".to_string(),
        other => format!("CODE({other})"),
    }
}

/// Parses `host:port` into OTel semconv v1.43 `server.address` and `server.port` attributes,
/// matching `otelgrpc/interceptor.go:serverAddrAttrs`.
pub fn grpc_server_addr_attrs(hostport: &str) -> Vec<SpanAttribute> {
    let trimmed = hostport.trim();
    if trimmed.is_empty() {
        return Vec::new();
    }
    let stripped = trimmed
        .strip_prefix("http://")
        .or_else(|| trimmed.strip_prefix("https://"))
        .unwrap_or(trimmed);
    let (host, port) = if let Some(rest) = stripped.strip_prefix('[') {
        if let Some((h, tail)) = rest.split_once(']') {
            let port = tail.strip_prefix(':').and_then(|p| p.parse::<i64>().ok());
            (h, port)
        } else {
            (stripped, None)
        }
    } else if let Some((h, p_str)) = stripped.rsplit_once(':') {
        if let Ok(p) = p_str.parse::<i64>() {
            (h, Some(p))
        } else {
            (stripped, None)
        }
    } else {
        (stripped, None)
    };
    let mut attrs = vec![SpanAttribute {
        key: "server.address".to_string(),
        value: SpanAttrValue::String(host.to_string()),
    }];
    if let Some(port) = port {
        attrs.push(SpanAttribute {
            key: "server.port".to_string(),
            value: SpanAttrValue::Int(port),
        });
    }
    attrs
}

/// Builds OTel semconv v1.43 gRPC span attributes matching Go v3.2.5 `otelgrpc` v0.72:
/// `rpc.method` (full `service/Method`), `rpc.system.name="grpc"`,
/// `rpc.response.status_code` (canonical string), and optional `server.address`/`server.port`.
pub fn grpc_span_attributes(
    full_method: &str,
    code: i32,
    server_addr: Option<&str>,
) -> Vec<SpanAttribute> {
    let trimmed = full_method.trim_start_matches('/');
    let mut attrs = Vec::with_capacity(5);
    if !trimmed.is_empty() {
        attrs.push(SpanAttribute {
            key: "rpc.method".to_string(),
            value: SpanAttrValue::String(trimmed.to_string()),
        });
    }
    attrs.push(SpanAttribute {
        key: "rpc.system.name".to_string(),
        value: SpanAttrValue::String("grpc".to_string()),
    });
    if let Some(addr) = server_addr {
        attrs.extend(grpc_server_addr_attrs(addr));
    }
    attrs.push(SpanAttribute {
        key: "rpc.response.status_code".to_string(),
        value: SpanAttrValue::String(grpc_canonical_status_code(code)),
    });
    attrs
}

pub fn export_span(span: ExportedSpan) {
    if let Some(rt) = global_tracing() {
        export_span_with_runtime(rt, span);
    }
}

// ---------------------------------------------------------------------------
// OTLP Protobuf & gRPC wire encoders (zero extra crate deps)
// ---------------------------------------------------------------------------

fn pb_write_varint(buf: &mut Vec<u8>, mut v: u64) {
    loop {
        let byte = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            buf.push(byte);
            break;
        }
        buf.push(byte | 0x80);
    }
}

fn pb_write_tag(buf: &mut Vec<u8>, field_num: u32, wire_type: u8) {
    pb_write_varint(buf, ((field_num as u64) << 3) | (wire_type as u64));
}

fn pb_write_bytes(buf: &mut Vec<u8>, field_num: u32, data: &[u8]) {
    pb_write_tag(buf, field_num, 2);
    pb_write_varint(buf, data.len() as u64);
    buf.extend_from_slice(data);
}

fn pb_write_string(buf: &mut Vec<u8>, field_num: u32, s: &str) {
    pb_write_bytes(buf, field_num, s.as_bytes());
}

fn pb_write_fixed64(buf: &mut Vec<u8>, field_num: u32, v: u64) {
    pb_write_tag(buf, field_num, 1);
    buf.extend_from_slice(&v.to_le_bytes());
}

fn pb_encode_any_value(val: &SpanAttrValue) -> Option<Vec<u8>> {
    let mut out = Vec::new();
    match val {
        SpanAttrValue::String(s) => pb_write_string(&mut out, 1, s),
        SpanAttrValue::Bool(b) => {
            pb_write_tag(&mut out, 2, 0);
            pb_write_varint(&mut out, u64::from(*b));
        }
        SpanAttrValue::Int(i) => {
            pb_write_tag(&mut out, 3, 0);
            pb_write_varint(&mut out, *i as u64);
        }
        SpanAttrValue::Float(f) => {
            pb_write_fixed64(&mut out, 4, f.to_bits());
        }
        SpanAttrValue::StringArray(arr) => {
            let mut arr_buf = Vec::new();
            for s in arr {
                let mut elem = Vec::new();
                pb_write_string(&mut elem, 1, s);
                pb_write_bytes(&mut arr_buf, 1, &elem);
            }
            pb_write_bytes(&mut out, 5, &arr_buf);
        }
        SpanAttrValue::Links(_) | SpanAttrValue::Events(_) => return None,
    }
    Some(out)
}

fn pb_encode_key_value(attr: &SpanAttribute) -> Option<Vec<u8>> {
    let val_bytes = pb_encode_any_value(&attr.value)?;
    let mut out = Vec::new();
    pb_write_string(&mut out, 1, &attr.key);
    pb_write_bytes(&mut out, 2, &val_bytes);
    Some(out)
}

/// Encodes an `ExportedSpan` as an OTLP `opentelemetry.proto.collector.trace.v1.ExportTraceServiceRequest`
/// protobuf message.
pub fn encode_otlp_trace_request_protobuf(
    span: &ExportedSpan,
    extra_resource_attrs: &[SpanAttribute],
) -> Vec<u8> {
    // 1. Resource
    let mut resource_buf = Vec::new();
    let svc_attr = SpanAttribute {
        key: "service.name".to_string(),
        value: SpanAttrValue::String(span.service_name.clone()),
    };
    if let Some(kv) = pb_encode_key_value(&svc_attr) {
        pb_write_bytes(&mut resource_buf, 1, &kv);
    }
    for attr in extra_resource_attrs {
        if attr.key != "service.name" {
            if let Some(kv) = pb_encode_key_value(attr) {
                pb_write_bytes(&mut resource_buf, 1, &kv);
            }
        }
    }

    // 2. Span
    let mut span_buf = Vec::new();
    pb_write_bytes(&mut span_buf, 1, &span.trace_id);
    pb_write_bytes(&mut span_buf, 2, &span.span_id);
    if let Some(ts) = span.trace_state() {
        if !ts.is_empty() {
            pb_write_string(&mut span_buf, 3, ts);
        }
    }
    if let Some(pid) = span.parent_span_id {
        pb_write_bytes(&mut span_buf, 4, &pid);
    }
    pb_write_string(&mut span_buf, 5, &span.name);
    pb_write_tag(&mut span_buf, 6, 0);
    pb_write_varint(&mut span_buf, u64::from(span.kind));
    pb_write_fixed64(&mut span_buf, 7, span.start_time_unix_nano);
    pb_write_fixed64(&mut span_buf, 8, span.end_time_unix_nano);
    for attr in span.regular_attributes() {
        if let Some(kv) = pb_encode_key_value(attr) {
            pb_write_bytes(&mut span_buf, 9, &kv);
        }
    }
    for ev in span.events() {
        let mut ev_buf = Vec::new();
        pb_write_fixed64(&mut ev_buf, 1, ev.time_unix_nano);
        pb_write_string(&mut ev_buf, 2, &ev.name);
        for attr in &ev.attributes {
            if let Some(kv) = pb_encode_key_value(attr) {
                pb_write_bytes(&mut ev_buf, 3, &kv);
            }
        }
        pb_write_bytes(&mut span_buf, 11, &ev_buf);
    }
    for link in span.links() {
        let mut link_buf = Vec::new();
        pb_write_bytes(&mut link_buf, 1, &link.trace_id);
        pb_write_bytes(&mut link_buf, 2, &link.span_id);
        if let Some(ref ts) = link.trace_state {
            if !ts.is_empty() {
                pb_write_string(&mut link_buf, 3, ts);
            }
        }
        for attr in &link.attributes {
            if let Some(kv) = pb_encode_key_value(attr) {
                pb_write_bytes(&mut link_buf, 4, &kv);
            }
        }
        pb_write_bytes(&mut span_buf, 13, &link_buf);
    }
    let mut status_buf = Vec::new();
    pb_write_tag(&mut status_buf, 3, 0);
    pb_write_varint(&mut status_buf, if span.status_error { 2 } else { 0 });
    pb_write_bytes(&mut span_buf, 15, &status_buf);

    // 3. InstrumentationScope & ScopeSpans
    let mut scope_buf = Vec::new();
    pb_write_string(&mut scope_buf, 1, "mimir-rs");
    let mut scope_spans_buf = Vec::new();
    pb_write_bytes(&mut scope_spans_buf, 1, &scope_buf);
    pb_write_bytes(&mut scope_spans_buf, 2, &span_buf);

    // 4. ResourceSpans
    let mut resource_spans_buf = Vec::new();
    pb_write_bytes(&mut resource_spans_buf, 1, &resource_buf);
    pb_write_bytes(&mut resource_spans_buf, 2, &scope_spans_buf);

    // 5. ExportTraceServiceRequest
    let mut req_buf = Vec::new();
    pb_write_bytes(&mut req_buf, 1, &resource_spans_buf);
    req_buf
}

/// Wraps a protobuf payload in a 5-byte gRPC length-prefixed frame.
pub fn encode_otlp_grpc_frame(protobuf_payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + protobuf_payload.len());
    out.push(0);
    out.extend_from_slice(&(protobuf_payload.len() as u32).to_be_bytes());
    out.extend_from_slice(protobuf_payload);
    out
}

// ---------------------------------------------------------------------------
// Jaeger Thrift encoders (Binary for HTTP collector, Compact for UDP agent)
// ---------------------------------------------------------------------------

#[derive(Clone, Copy)]
#[repr(u8)]
enum ThriftType {
    Stop = 0,
    Bool = 2,
    Double = 4,
    I32 = 8,
    I64 = 10,
    String = 11,
    Struct = 12,
    List = 15,
}

enum JaegerTagVal<'a> {
    String(String),
    Double(f64),
    Bool(bool),
    Long(i64),
    StrRef(&'a str),
}

struct JaegerTag<'a> {
    key: &'a str,
    val: JaegerTagVal<'a>,
}

fn attr_to_jaeger_tag<'a>(attr: &'a SpanAttribute) -> Option<JaegerTag<'a>> {
    let val = match &attr.value {
        SpanAttrValue::String(s) => JaegerTagVal::StrRef(s.as_str()),
        SpanAttrValue::Float(f) => JaegerTagVal::Double(*f),
        SpanAttrValue::Bool(b) => JaegerTagVal::Bool(*b),
        SpanAttrValue::Int(i) => JaegerTagVal::Long(*i),
        SpanAttrValue::StringArray(arr) => {
            let json = serde_json::to_string(arr).unwrap_or_else(|_| "[]".to_string());
            JaegerTagVal::String(json)
        }
        SpanAttrValue::Links(_) | SpanAttrValue::Events(_) => return None,
    };
    Some(JaegerTag {
        key: attr.key.as_str(),
        val,
    })
}

trait ThriftProtoWriter {
    fn write_struct_begin(&mut self);
    fn write_struct_end(&mut self);
    fn write_field_stop(&mut self);
    fn write_field_begin(&mut self, ttype: ThriftType, id: i16);
    fn write_bool_field(&mut self, id: i16, v: bool);
    fn write_i32(&mut self, v: i32);
    fn write_i64(&mut self, v: i64);
    fn write_double(&mut self, v: f64);
    fn write_string(&mut self, s: &str);
    fn write_list_begin(&mut self, elem_type: ThriftType, len: usize);
}

struct ThriftBinaryWriter {
    buf: Vec<u8>,
}

impl ThriftBinaryWriter {
    fn new() -> Self {
        Self {
            buf: Vec::with_capacity(256),
        }
    }
}

impl ThriftProtoWriter for ThriftBinaryWriter {
    fn write_struct_begin(&mut self) {}
    fn write_struct_end(&mut self) {}
    fn write_field_stop(&mut self) {
        self.buf.push(ThriftType::Stop as u8);
    }
    fn write_field_begin(&mut self, ttype: ThriftType, id: i16) {
        self.buf.push(ttype as u8);
        self.buf.extend_from_slice(&id.to_be_bytes());
    }
    fn write_bool_field(&mut self, id: i16, v: bool) {
        self.write_field_begin(ThriftType::Bool, id);
        self.buf.push(u8::from(v));
    }
    fn write_i32(&mut self, v: i32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }
    fn write_i64(&mut self, v: i64) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }
    fn write_double(&mut self, v: f64) {
        self.buf.extend_from_slice(&v.to_bits().to_be_bytes());
    }
    fn write_string(&mut self, s: &str) {
        self.write_i32(s.len() as i32);
        self.buf.extend_from_slice(s.as_bytes());
    }
    fn write_list_begin(&mut self, elem_type: ThriftType, len: usize) {
        self.buf.push(elem_type as u8);
        self.write_i32(len as i32);
    }
}

struct ThriftCompactWriter {
    buf: Vec<u8>,
    last_field_stack: Vec<i16>,
    last_field_id: i16,
}

impl ThriftCompactWriter {
    fn new() -> Self {
        Self {
            buf: Vec::with_capacity(256),
            last_field_stack: Vec::new(),
            last_field_id: 0,
        }
    }

    fn compact_type(t: ThriftType) -> u8 {
        match t {
            ThriftType::Stop => 0x00,
            ThriftType::Bool => 0x01,
            ThriftType::I32 => 0x05,
            ThriftType::I64 => 0x06,
            ThriftType::Double => 0x07,
            ThriftType::String => 0x08,
            ThriftType::List => 0x09,
            ThriftType::Struct => 0x0c,
        }
    }

    fn write_varint_u32(&mut self, mut v: u32) {
        loop {
            if (v & !0x7f) == 0 {
                self.buf.push(v as u8);
                break;
            }
            self.buf.push(((v & 0x7f) as u8) | 0x80);
            v >>= 7;
        }
    }

    fn write_varint_u64(&mut self, mut v: u64) {
        loop {
            if (v & !0x7f) == 0 {
                self.buf.push(v as u8);
                break;
            }
            self.buf.push(((v & 0x7f) as u8) | 0x80);
            v >>= 7;
        }
    }

    fn write_zigzag_i16(&mut self, n: i16) {
        let zz = (((n as i32) << 1) ^ ((n as i32) >> 31)) as u32;
        self.write_varint_u32(zz);
    }

    fn write_field_header_internal(&mut self, compact_t: u8, id: i16) {
        let delta = id - self.last_field_id;
        if delta > 0 && delta <= 15 {
            self.buf.push((((delta as u8) << 4) & 0xf0) | (compact_t & 0x0f));
        } else {
            self.buf.push(compact_t & 0x0f);
            self.write_zigzag_i16(id);
        }
        self.last_field_id = id;
    }

    fn write_message_begin(&mut self, method: &str, msg_type: u8, seq_id: i32) {
        self.buf.push(0x82); // COMPACT_PROTOCOL_ID
        self.buf.push((0x01 & 0x1f) | ((msg_type << 5) & 0xe0));
        self.write_varint_u32(seq_id as u32);
        self.write_string(method);
    }
}

impl ThriftProtoWriter for ThriftCompactWriter {
    fn write_struct_begin(&mut self) {
        self.last_field_stack.push(self.last_field_id);
        self.last_field_id = 0;
    }
    fn write_struct_end(&mut self) {
        self.last_field_id = self.last_field_stack.pop().unwrap_or(0);
    }
    fn write_field_stop(&mut self) {
        self.buf.push(0x00);
    }
    fn write_field_begin(&mut self, ttype: ThriftType, id: i16) {
        self.write_field_header_internal(Self::compact_type(ttype), id);
    }
    fn write_bool_field(&mut self, id: i16, v: bool) {
        self.write_field_header_internal(if v { 0x01 } else { 0x02 }, id);
    }
    fn write_i32(&mut self, v: i32) {
        let zz = ((v << 1) ^ (v >> 31)) as u32;
        self.write_varint_u32(zz);
    }
    fn write_i64(&mut self, v: i64) {
        let zz = ((v << 1) ^ (v >> 63)) as u64;
        self.write_varint_u64(zz);
    }
    fn write_double(&mut self, v: f64) {
        self.buf.extend_from_slice(&v.to_bits().to_le_bytes());
    }
    fn write_string(&mut self, s: &str) {
        self.write_varint_u32(s.len() as u32);
        self.buf.extend_from_slice(s.as_bytes());
    }
    fn write_list_begin(&mut self, elem_type: ThriftType, len: usize) {
        let ct = Self::compact_type(elem_type);
        if len <= 14 {
            self.buf.push((((len as u8) << 4) & 0xf0) | (ct & 0x0f));
        } else {
            self.buf.push(0xf0 | (ct & 0x0f));
            self.write_varint_u32(len as u32);
        }
    }
}

fn write_jaeger_tag<W: ThriftProtoWriter>(w: &mut W, tag: &JaegerTag<'_>) {
    w.write_struct_begin();
    w.write_field_begin(ThriftType::String, 1);
    w.write_string(tag.key);
    let vtype = match &tag.val {
        JaegerTagVal::String(_) | JaegerTagVal::StrRef(_) => 0,
        JaegerTagVal::Double(_) => 1,
        JaegerTagVal::Bool(_) => 2,
        JaegerTagVal::Long(_) => 3,
    };
    w.write_field_begin(ThriftType::I32, 2);
    w.write_i32(vtype);
    match &tag.val {
        JaegerTagVal::String(s) => {
            w.write_field_begin(ThriftType::String, 3);
            w.write_string(s);
        }
        JaegerTagVal::StrRef(s) => {
            w.write_field_begin(ThriftType::String, 3);
            w.write_string(s);
        }
        JaegerTagVal::Double(d) => {
            w.write_field_begin(ThriftType::Double, 4);
            w.write_double(*d);
        }
        JaegerTagVal::Bool(b) => {
            w.write_bool_field(5, *b);
        }
        JaegerTagVal::Long(l) => {
            w.write_field_begin(ThriftType::I64, 6);
            w.write_i64(*l);
        }
    }
    w.write_field_stop();
    w.write_struct_end();
}

fn write_jaeger_batch<W: ThriftProtoWriter>(
    w: &mut W,
    span: &ExportedSpan,
    extra_resource_attrs: &[SpanAttribute],
) {
    w.write_struct_begin();

    // field 1: Process
    w.write_field_begin(ThriftType::Struct, 1);
    w.write_struct_begin();
    w.write_field_begin(ThriftType::String, 1);
    w.write_string(&span.service_name);
    let proc_tags: Vec<JaegerTag<'_>> = extra_resource_attrs
        .iter()
        .filter(|a| a.key != "service.name")
        .filter_map(attr_to_jaeger_tag)
        .collect();
    if !proc_tags.is_empty() {
        w.write_field_begin(ThriftType::List, 2);
        w.write_list_begin(ThriftType::Struct, proc_tags.len());
        for t in &proc_tags {
            write_jaeger_tag(w, t);
        }
    }
    w.write_field_stop();
    w.write_struct_end();

    // field 2: Spans
    w.write_field_begin(ThriftType::List, 2);
    w.write_list_begin(ThriftType::Struct, 1);
    {
        w.write_struct_begin();
        let tid_hi = i64::from_be_bytes(span.trace_id[0..8].try_into().unwrap_or([0; 8]));
        let tid_lo = i64::from_be_bytes(span.trace_id[8..16].try_into().unwrap_or([0; 8]));
        let sid = i64::from_be_bytes(span.span_id);
        let psid = span.parent_span_id.map(i64::from_be_bytes).unwrap_or(0);

        w.write_field_begin(ThriftType::I64, 1);
        w.write_i64(tid_lo);
        w.write_field_begin(ThriftType::I64, 2);
        w.write_i64(tid_hi);
        w.write_field_begin(ThriftType::I64, 3);
        w.write_i64(sid);
        w.write_field_begin(ThriftType::I64, 4);
        w.write_i64(psid);
        w.write_field_begin(ThriftType::String, 5);
        w.write_string(&span.name);

        let links = span.links();
        if !links.is_empty() {
            w.write_field_begin(ThriftType::List, 6);
            w.write_list_begin(ThriftType::Struct, links.len());
            for link in links {
                let l_hi = i64::from_be_bytes(link.trace_id[0..8].try_into().unwrap_or([0; 8]));
                let l_lo = i64::from_be_bytes(link.trace_id[8..16].try_into().unwrap_or([0; 8]));
                let l_sid = i64::from_be_bytes(link.span_id);
                w.write_struct_begin();
                w.write_field_begin(ThriftType::I32, 1);
                w.write_i32(1); // SpanRefType_FOLLOWS_FROM
                w.write_field_begin(ThriftType::I64, 2);
                w.write_i64(l_lo);
                w.write_field_begin(ThriftType::I64, 3);
                w.write_i64(l_hi);
                w.write_field_begin(ThriftType::I64, 4);
                w.write_i64(l_sid);
                w.write_field_stop();
                w.write_struct_end();
            }
        }

        let flags = if span.attributes.iter().any(|a| a.key == "jaeger-debug-id") {
            3
        } else {
            1
        };
        w.write_field_begin(ThriftType::I32, 7);
        w.write_i32(flags);

        let start_us = (span.start_time_unix_nano / 1000) as i64;
        let dur_us = (span.end_time_unix_nano.saturating_sub(span.start_time_unix_nano) / 1000) as i64;
        w.write_field_begin(ThriftType::I64, 8);
        w.write_i64(start_us);
        w.write_field_begin(ThriftType::I64, 9);
        w.write_i64(dur_us);

        let mut tags: Vec<JaegerTag<'_>> = span
            .regular_attributes()
            .filter_map(attr_to_jaeger_tag)
            .collect();
        tags.push(JaegerTag {
            key: "otel.library.name",
            val: JaegerTagVal::StrRef("mimir-rs"),
        });
        match span.kind {
            2 => tags.push(JaegerTag {
                key: "span.kind",
                val: JaegerTagVal::StrRef("server"),
            }),
            3 => tags.push(JaegerTag {
                key: "span.kind",
                val: JaegerTagVal::StrRef("client"),
            }),
            4 => tags.push(JaegerTag {
                key: "span.kind",
                val: JaegerTagVal::StrRef("producer"),
            }),
            5 => tags.push(JaegerTag {
                key: "span.kind",
                val: JaegerTagVal::StrRef("consumer"),
            }),
            _ => {}
        }
        if span.status_error {
            tags.push(JaegerTag {
                key: "error",
                val: JaegerTagVal::Bool(true),
            });
            tags.push(JaegerTag {
                key: "otel.status_code",
                val: JaegerTagVal::StrRef("ERROR"),
            });
        }
        if !tags.is_empty() {
            w.write_field_begin(ThriftType::List, 10);
            w.write_list_begin(ThriftType::Struct, tags.len());
            for t in &tags {
                write_jaeger_tag(w, t);
            }
        }

        let events = span.events();
        if !events.is_empty() {
            w.write_field_begin(ThriftType::List, 11);
            w.write_list_begin(ThriftType::Struct, events.len());
            for ev in events {
                w.write_struct_begin();
                w.write_field_begin(ThriftType::I64, 1);
                w.write_i64((ev.time_unix_nano / 1000) as i64);
                let mut fields = Vec::with_capacity(1 + ev.attributes.len());
                if !ev.name.is_empty() {
                    fields.push(JaegerTag {
                        key: "event",
                        val: JaegerTagVal::StrRef(ev.name.as_str()),
                    });
                }
                for a in &ev.attributes {
                    if let Some(t) = attr_to_jaeger_tag(a) {
                        fields.push(t);
                    }
                }
                w.write_field_begin(ThriftType::List, 2);
                w.write_list_begin(ThriftType::Struct, fields.len());
                for f in &fields {
                    write_jaeger_tag(w, f);
                }
                w.write_field_stop();
                w.write_struct_end();
            }
        }

        w.write_field_stop();
        w.write_struct_end();
    }

    w.write_field_stop();
    w.write_struct_end();
}

/// Encodes a `jaeger.thrift` `Batch` using Thrift Binary Protocol (`Content-Type: application/x-thrift`)
/// matching `go.opentelemetry.io/otel/exporters/jaeger/uploader.go`.
pub fn encode_jaeger_thrift_batch_binary(
    span: &ExportedSpan,
    extra_resource_attrs: &[SpanAttribute],
) -> Vec<u8> {
    let mut w = ThriftBinaryWriter::new();
    write_jaeger_batch(&mut w, span, extra_resource_attrs);
    w.buf
}

/// Encodes a Jaeger UDP `agent.thrift` `emitBatch` message using Thrift Compact Protocol
/// matching `go.opentelemetry.io/otel/exporters/jaeger/agent.go`.
pub fn encode_jaeger_agent_emit_batch_compact(
    span: &ExportedSpan,
    extra_resource_attrs: &[SpanAttribute],
) -> Vec<u8> {
    let mut w = ThriftCompactWriter::new();
    w.write_message_begin("emitBatch", 1 /* CALL */, 0);
    w.write_struct_begin(); // AgentEmitBatchArgs
    w.write_field_begin(ThriftType::Struct, 1);
    write_jaeger_batch(&mut w, span, extra_resource_attrs);
    w.write_field_stop();
    w.write_struct_end();
    w.buf
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_traceparent_and_uber_trace_id() {
        let tp = parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01").unwrap();
        assert_eq!(tp.trace_id_hex(), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(tp.span_id_hex(), "00f067aa0ba902b7");
        assert!(tp.is_sampled());

        let tp_unsampled = parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00").unwrap();
        assert!(!tp_unsampled.is_sampled());
        assert_eq!(
            tp_unsampled.extract_sampled_trace_id(),
            ("4bf92f3577b34da6a3ce929d0e0e4736".to_string(), false)
        );

        let j = parse_uber_trace_id("48475050943e8e05:70e8b02d28e4337b:0:1").unwrap();
        assert_eq!(j.trace_id_hex(), "000000000000000048475050943e8e05");
        assert_eq!(j.span_id_hex(), "70e8b02d28e4337b");
        assert!(j.is_sampled());

        let j_dbg = parse_uber_trace_id("48475050943e8e05:70e8b02d28e4337b:0:3").unwrap();
        assert!(j_dbg.is_sampled());
        assert!(j_dbg.jaeger_debug_flag());
        assert!(j_dbg.jaeger_debug_id.is_none());
        assert_eq!(
            j_dbg.to_uber_trace_id(),
            "000000000000000048475050943e8e05:70e8b02d28e4337b:0:3"
        );
        assert_eq!(
            j_dbg.to_traceparent(),
            "00-000000000000000048475050943e8e05-70e8b02d28e4337b-01"
        );

        assert!(parse_traceparent("00-00000000000000000000000000000000-00f067aa0ba902b7-01").is_none());
        // Go OTel trace_context.go:108-114: version 00 rejects reserved flag bits (> 0x03),
        // while future versions (01..=fe) accept 00..=ff and mask to sampled|random (0x03).
        assert!(parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-ff").is_none());
        assert!(parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-04").is_none());
        let tp_v1_ff = parse_traceparent("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-ff").unwrap();
        assert!(tp_v1_ff.is_sampled());
        assert_eq!(tp_v1_ff.trace_flags, 0x03);
        let tp_v1_04 = parse_traceparent("01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-04").unwrap();
        assert!(!tp_v1_04.is_sampled());
        assert_eq!(tp_v1_04.trace_flags, 0x00);
        assert!(parse_uber_trace_id("0:70e8b02d28e4337b:0:1").is_none());

        let tp_random_sampled = parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-03").unwrap();
        assert!(tp_random_sampled.is_sampled());
        assert_eq!(tp_random_sampled.trace_flags, 0x03);
        assert_eq!(tp_random_sampled.to_traceparent(), "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-03");

        let tp_random_unsampled = parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-02").unwrap();
        assert!(!tp_random_unsampled.is_sampled());
        assert_eq!(tp_random_unsampled.trace_flags, 0x02);
        assert_eq!(tp_random_unsampled.to_traceparent(), "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-02");
    }

    #[test]
    fn extract_preserves_tracestate_when_both_headers_match() {
        let headers = [
            ("traceparent", "00-000000000000000048475050943e8e05-70e8b02d28e4337b-01"),
            ("tracestate", "congo=t61rcWkgMzE"),
            ("uber-trace-id", "48475050943e8e05:70e8b02d28e4337b:0:3"),
        ];
        let ctx = extract_from_headers(headers.into_iter(), &PropagatorSet::default());
        assert_eq!(ctx.tracestate.as_deref(), Some("congo=t61rcWkgMzE"));
        assert!(ctx.jaeger_debug_flag());
        assert!(ctx.jaeger_debug_id.is_none());
    }

    #[test]
    fn jaeger_debug_id_forces_sampling_on_unsampled_parent() {
        let headers = [
            ("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"),
            ("Jaeger-Debug-Id", "debug-123"),
        ];
        let extracted = extract_from_headers(headers.into_iter(), &PropagatorSet::default());
        assert!(!extracted.is_sampled());
        assert_eq!(extracted.jaeger_debug_id.as_deref(), Some("debug-123"));

        // When tracing is disabled, start_server_span_context_with_runtime is a no-op.
        let disabled_rt = TracingRuntime::default();
        let (disabled_started, disabled_parent) =
            start_server_span_context_with_runtime(&disabled_rt, &extracted, false);
        assert!(!disabled_started.is_valid());
        assert!(disabled_parent.is_none());

        // When tracing is enabled, Jaeger-Debug-Id forces sampling on an unsampled parent.
        let enabled_rt = TracingRuntime {
            enabled: true,
            propagators: PropagatorSet::default(),
            ..TracingRuntime::default()
        };
        let (started, _) = start_server_span_context_with_runtime(&enabled_rt, &extracted, false);
        assert!(started.is_sampled());
        assert_eq!(started.trace_id_hex(), "4bf92f3577b34da6a3ce929d0e0e4736");
    }

    #[test]
    fn jaeger_target_agent_beats_otel_exporter_default_and_jaeger_span_kinds_encode() {
        static TEST_ENV_LOCK: Mutex<()> = Mutex::new(());
        let _g = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let clear = || {
            for k in [
                "JAEGER_ENDPOINT",
                "OTEL_EXPORTER_JAEGER_ENDPOINT",
                "JAEGER_AGENT_HOST",
                "JAEGER_AGENT_PORT",
                "JAEGER_SAMPLER_MANAGER_HOST_PORT",
                "OTEL_TRACES_EXPORTER",
            ] {
                std::env::remove_var(k);
            }
        };
        clear();
        std::env::set_var("OTEL_TRACES_EXPORTER", "JAEGER");
        std::env::set_var("JAEGER_AGENT_HOST", "127.0.0.1");
        assert_eq!(
            jaeger_target_from_env().unwrap(),
            Some(JaegerTarget::UdpAgent {
                host: "127.0.0.1".to_string(),
                port: "6831".to_string(),
            })
        );
        std::env::remove_var("JAEGER_AGENT_HOST");
        assert_eq!(
            jaeger_target_from_env().unwrap(),
            Some(JaegerTarget::HttpCollector(
                "http://localhost:14268/api/traces".to_string()
            ))
        );
        assert!(validate_otel_exporter_env().is_ok());
        std::env::set_var("OTEL_TRACES_EXPORTER", "OTLP");
        assert!(validate_otel_exporter_env().is_ok());
        assert_eq!(
            otlp_traces_endpoint_for_protocol(OtlpProtocol::HttpProtobuf).as_deref(),
            Some("http://localhost:4318/v1/traces")
        );
        clear();

        let mk_span = |kind: u8| ExportedSpan {
            service_name: "svc".to_string(),
            trace_id: [0x11; 16],
            span_id: [0x22; 8],
            parent_span_id: None,
            name: "op".to_string(),
            kind,
            start_time_unix_nano: 1_000_000,
            end_time_unix_nano: 2_000_000,
            attributes: Vec::new(),
            status_error: false,
        };
        let client_bytes = encode_jaeger_thrift_batch_binary(&mk_span(3), &[]);
        assert!(client_bytes.windows(6).any(|w| w == b"client"));
        let producer_bytes = encode_jaeger_thrift_batch_binary(&mk_span(4), &[]);
        assert!(producer_bytes.windows(8).any(|w| w == b"producer"));
    }

    #[test]
    fn propagator_set_from_spec_preserves_order_and_handles_none() {
        assert_eq!(
            PropagatorSet::from_spec("").ordered(),
            vec![
                PropagatorKind::TraceContext,
                PropagatorKind::Baggage,
                PropagatorKind::Jaeger,
            ]
        );
        assert_eq!(
            PropagatorSet::from_spec("jaeger,tracecontext").ordered(),
            vec![PropagatorKind::Jaeger, PropagatorKind::TraceContext]
        );
        assert_eq!(
            PropagatorSet::from_spec("tracecontext, jaeger").ordered(),
            vec![PropagatorKind::TraceContext, PropagatorKind::Jaeger]
        );
        assert_eq!(PropagatorSet::from_spec("none").ordered(), Vec::new());
        assert_eq!(
            PropagatorSet::from_spec("tracecontext,none,jaeger").ordered(),
            Vec::new()
        );
        assert_ne!(
            PropagatorSet::from_spec("jaeger,tracecontext"),
            PropagatorSet::from_spec("tracecontext,jaeger")
        );
        assert_eq!(
            PropagatorSet::tracecontext_only(),
            PropagatorSet::from_spec("tracecontext")
        );
    }

    #[test]
    fn extract_respects_configured_propagator_order_on_conflicting_parents() {
        let headers = [
            (
                "traceparent",
                "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-1111111111111111-01",
            ),
            ("tracestate", "vendor=w3c"),
            (
                "uber-trace-id",
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb:2222222222222222:0:1",
            ),
            ("baggage", "k=v"),
            ("Jaeger-Debug-Id", "dbg-9"),
        ];

        let jaeger_then_w3c = PropagatorSet::from_spec("jaeger,tracecontext,baggage");
        for ctx in [
            extract_from_headers(headers.into_iter(), &jaeger_then_w3c),
            extract_from_exact_headers(headers.into_iter(), &jaeger_then_w3c),
        ] {
            assert_eq!(ctx.trace_id_hex(), "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
            assert_eq!(ctx.span_id_hex(), "1111111111111111");
            assert_eq!(ctx.tracestate.as_deref(), Some("vendor=w3c"));
            assert_eq!(ctx.baggage.as_deref(), Some("k=v"));
            assert_eq!(ctx.jaeger_debug_id.as_deref(), Some("dbg-9"));
        }

        let w3c_then_jaeger = PropagatorSet::from_spec("tracecontext,jaeger,baggage");
        for ctx in [
            extract_from_headers(headers.into_iter(), &w3c_then_jaeger),
            extract_from_exact_headers(headers.into_iter(), &w3c_then_jaeger),
        ] {
            assert_eq!(ctx.trace_id_hex(), "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
            assert_eq!(ctx.span_id_hex(), "2222222222222222");
            assert_eq!(ctx.tracestate, None);
            assert_eq!(ctx.baggage.as_deref(), Some("k=v"));
            assert_eq!(ctx.jaeger_debug_id.as_deref(), Some("dbg-9"));
        }
    }

    #[test]
    fn extract_from_exact_headers_uses_exact_keys_and_first_value_only() {
        let headers = [
            (
                "Traceparent",
                "00-11111111111111111111111111111111-9999999999999999-01",
            ),
            ("Baggage", "caller=old"),
            (
                "traceparent",
                "00-11111111111111111111111111111111-2222222222222222-01",
            ),
            (
                "traceparent",
                "00-11111111111111111111111111111111-3333333333333333-01",
            ),
            ("baggage", "frontend=new"),
            ("baggage", "second=ignored"),
            ("jaeger-debug-id", "lowercase-ignored"),
            ("Jaeger-Debug-Id", "exact-debug-id"),
            ("Jaeger-Debug-Id", "second-debug-ignored"),
        ];
        let ctx = extract_from_exact_headers(headers.into_iter(), &PropagatorSet::default());
        assert_eq!(ctx.span_id_hex(), "2222222222222222");
        assert_eq!(ctx.baggage.as_deref(), Some("frontend=new"));
        assert_eq!(ctx.jaeger_debug_id.as_deref(), Some("exact-debug-id"));

        let lowercase_only = [("jaeger-debug-id", "lowercase-ignored")];
        let ctx_lower =
            extract_from_exact_headers(lowercase_only.into_iter(), &PropagatorSet::default());
        assert_eq!(ctx_lower.jaeger_debug_id, None);

        // First exact value of "" stops lookup (matches Go carrier.Get returning "").
        let empty_first = [
            ("traceparent", ""),
            (
                "traceparent",
                "00-11111111111111111111111111111111-2222222222222222-01",
            ),
        ];
        let ctx_empty =
            extract_from_exact_headers(empty_first.into_iter(), &PropagatorSet::default());
        assert!(!ctx_empty.is_valid());

        // Case-insensitive extract_from_headers accepts lowercase jaeger-debug-id,
        // and empty-first ("Jaeger-Debug-Id", "") followed by ("Jaeger-Debug-Id", "later")
        // stops at the first empty value on both extractors (matching Go http.Header.Get).
        let lower_http = [("jaeger-debug-id", "lower-http-id")];
        let ctx_lower_http =
            extract_from_headers(lower_http.into_iter(), &PropagatorSet::default());
        assert_eq!(ctx_lower_http.jaeger_debug_id.as_deref(), Some("lower-http-id"));

        let empty_first_dbg = [("Jaeger-Debug-Id", ""), ("Jaeger-Debug-Id", "later")];
        assert_eq!(
            extract_from_headers(empty_first_dbg.into_iter(), &PropagatorSet::default())
                .jaeger_debug_id,
            None
        );
        assert_eq!(
            extract_from_exact_headers(empty_first_dbg.into_iter(), &PropagatorSet::default())
                .jaeger_debug_id,
            None
        );
    }

    #[test]
    fn jaeger_wire_debug_flag_is_distinct_from_jaeger_debug_id_and_legacy_sampler() {
        // 1. uber-trace-id flags=3 sets jaeger_debug_flag, NOT jaeger_debug_id.
        // Under OTEL always_off, child span is NOT sampled, traceparent has -00,
        // uber-trace-id still carries :0:3, and no jaeger-debug-id attribute is stamped.
        let extracted_f3 = extract_from_headers(
            [("uber-trace-id", "000000000000100100000000000000cd:1122334455667788:0:3")].into_iter(),
            &PropagatorSet::default(),
        );
        assert!(extracted_f3.jaeger_debug_flag());
        assert_eq!(extracted_f3.jaeger_debug_id, None);

        let exported_f3 = Arc::new(Mutex::new(Vec::<ExportedSpan>::new()));
        let cap = Arc::clone(&exported_f3);
        let otel_always_off = TracingRuntime {
            enabled: true,
            service_name: "svc".to_string(),
            propagators: PropagatorSet::default(),
            sampler: SamplerKind::AlwaysOff,
            resource_attributes: Vec::new(),
            exporter: Some(Arc::new(move |s| cap.lock().unwrap().push(s))),
        };
        let (child_f3, _) =
            start_server_span_context_with_runtime(&otel_always_off, &extracted_f3, false);
        assert!(!child_f3.is_sampled(), "uber-trace-id flags=3 must not force sampling under always_off");
        assert!(child_f3.to_traceparent().ends_with("-00"));
        assert!(child_f3.to_uber_trace_id().ends_with(":0:3"));

        // 2. Literal Jaeger-Debug-Id forces sampling under OTel always_off, emits flags=1
        // (NEVER flags=3!), and stamps jaeger-debug-id on exported spans.
        let extracted_dbg = extract_from_headers(
            [
                ("traceparent", "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00"),
                ("tracestate", "vendor=p1"),
                ("Jaeger-Debug-Id", "dbg-live-1"),
            ]
            .into_iter(),
            &PropagatorSet::default(),
        );
        assert!(!extracted_dbg.jaeger_debug_flag());
        assert_eq!(extracted_dbg.jaeger_debug_id.as_deref(), Some("dbg-live-1"));

        let (child_dbg, pid) =
            start_server_span_context_with_runtime(&otel_always_off, &extracted_dbg, false);
        assert!(child_dbg.is_sampled());
        assert!(child_dbg.to_traceparent().ends_with("-01"));
        assert!(
            child_dbg.to_uber_trace_id().ends_with(":0:1"),
            "Jaeger-Debug-Id must emit uber-trace-id flags=1, got {}",
            child_dbg.to_uber_trace_id()
        );
        let mut span_dbg = ExportedSpan {
            service_name: "svc".to_string(),
            trace_id: child_dbg.trace_id,
            span_id: child_dbg.span_id,
            parent_span_id: pid,
            name: "test".to_string(),
            kind: 2,
            start_time_unix_nano: 1,
            end_time_unix_nano: 2,
            attributes: Vec::new(),
            status_error: false,
        };
        if let Some(ref ts) = child_dbg.tracestate {
            span_dbg.set_trace_state(ts.clone());
        }
        export_span_with_runtime(&otel_always_off, span_dbg);
        let spans = exported_f3.lock().unwrap();
        assert_eq!(spans.len(), 1);
        assert_eq!(spans[0].trace_state(), Some("vendor=p1"));
        assert!(spans[0]
            .regular_attributes()
            .any(|a| a.key == "jaeger-debug-id" && a.value == SpanAttrValue::String("dbg-live-1".to_string())));

        // Verify OTLP protobuf encodes trace_state at field 3 (tag 0x1a = (3<<3)|2).
        let pb = encode_otlp_trace_request_protobuf(&spans[0], &[]);
        let mut needle = vec![0x1a, "vendor=p1".len() as u8];
        needle.extend_from_slice(b"vendor=p1");
        assert!(
            pb.windows(needle.len()).any(|w| w == needle.as_slice()),
            "OTLP protobuf must encode Span.trace_state at field 3"
        );

        // 3. Legacy JAEGER_ENDPOINT const=0 (JaegerLegacyParentBasedAlwaysOff) must NOT
        // force sampling or stamp jaeger-debug-id for Jaeger-Debug-Id.
        let legacy_rt = TracingRuntime {
            enabled: true,
            service_name: "svc".to_string(),
            propagators: PropagatorSet::default(),
            sampler: SamplerKind::JaegerLegacyParentBasedAlwaysOff,
            resource_attributes: Vec::new(),
            exporter: None,
        };
        let (legacy_child, _) =
            start_server_span_context_with_runtime(&legacy_rt, &extracted_dbg, false);
        assert!(
            !legacy_child.is_sampled(),
            "legacy JAEGER_ENDPOINT const=0 must not force sample on Jaeger-Debug-Id"
        );
    }

    #[test]
    fn sync_trace_context_fallback_restores_previous_value() {
        assert!(current_trace_context().is_none());
        let tc = TraceContext {
            trace_id: [0xaa; 16],
            span_id: [0xbb; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: None,
            tracestate: Some("k=v".to_string()),
            baggage: Some("region=west".to_string()),
        };
        with_sync_trace_context(tc.clone(), || {
            assert_eq!(current_trace_context(), Some(tc.clone()));
            assert_eq!(current_propagation_context(), Some(tc.clone()));
        });
        assert!(current_trace_context().is_none());
    }

    #[test]
    fn malformed_tracestate_and_baggage_are_rejected_or_filtered() {
        let props = PropagatorSet::default();
        let tp = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let extracted = extract_from_headers(
            [
                ("traceparent", tp),
                ("tracestate", "not-a-member"),
                ("baggage", "missing-equals"),
            ]
            .into_iter(),
            &props,
        );
        assert!(extracted.is_valid());
        assert_eq!(extracted.tracestate, None);
        assert_eq!(extracted.baggage, None);
        let injected = extracted.inject_headers(&props);
        assert!(!injected.iter().any(|(k, _)| *k == "tracestate"));
        assert!(!injected.iter().any(|(k, _)| *k == "baggage"));

        // Partial baggage: invalid members skipped while valid members are retained, last-one-wins.
        let partial = extract_from_headers(
            [
                ("traceparent", tp),
                ("tracestate", "vendor=ok,BadKey=nope"),
                ("baggage", "missing-equals,a=1,a=2,b=hello%20world;prop=1"),
            ]
            .into_iter(),
            &props,
        );
        assert!(partial.is_valid());
        assert_eq!(partial.tracestate, None, "any invalid tracestate member invalidates whole tracestate");
        assert_eq!(
            partial.baggage.as_deref(),
            Some("a=2,b=hello%20world;prop=1")
        );
    }

    #[tokio::test]
    async fn overlapping_spans_and_new_roots_preserve_own_tracestate_without_ambient_bleed() {
        let exported = Arc::new(Mutex::new(Vec::<ExportedSpan>::new()));
        let cap = Arc::clone(&exported);
        let rt = TracingRuntime {
            enabled: true,
            service_name: "svc".to_string(),
            propagators: PropagatorSet::default(),
            sampler: SamplerKind::ParentBasedAlwaysOn,
            resource_attributes: Vec::new(),
            exporter: Some(Arc::new(move |s| cap.lock().unwrap().push(s))),
        };
        let mut started = Vec::with_capacity(2100);
        for i in 0..2100u32 {
            let parent = TraceContext {
                trace_id: [0x11; 16],
                span_id: [0x22; 8],
                sampled: true,
                trace_flags: 0x01,
                remote: true,
                jaeger_debug_id: None,
                tracestate: Some(format!("vendor=s{i}")),
                baggage: None,
            };
            let (child, pid) = start_server_span_context_with_runtime(&rt, &parent, false);
            started.push((i, child, pid));
        }

        // Verify Kafka sampled span export and >2048 concurrent Jaeger debug spans
        // preserve their exact per-span tracestate and jaeger-debug-id WITHOUT callers
        // manually setting them AND WITHOUT borrowing ambient context!
        let kafka_parent = TraceContext {
            trace_id: [0xaa; 16],
            span_id: [0xbb; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: true,
            jaeger_debug_id: None,
            tracestate: Some("vendor=kafka".to_string()),
            baggage: None,
        };
        let (kafka_child, kafka_pid, kafka_enabled) =
            start_kafka_sampled_span_context_with_runtime(Some(&rt), &kafka_parent);
        assert!(kafka_enabled);

        let mut debug_started = Vec::with_capacity(2100);
        for i in 0..2100usize {
            let p = TraceContext {
                trace_id: [0x33; 16],
                span_id: (i as u64 + 1000).to_be_bytes(),
                sampled: true,
                trace_flags: 0x01,
                remote: true,
                jaeger_debug_id: Some(format!("dbg-{i}")),
                tracestate: Some(format!("vendor=d{i}")),
                baggage: None,
            };
            let (child, pid) = start_server_span_context_with_runtime(&rt, &p, false);
            debug_started.push((child, pid));
        }

        let ambient_dbg = TraceContext {
            trace_id: [0x99; 16],
            span_id: [0x88; 8],
            sampled: true,
            trace_flags: 0x01,
            remote: false,
            jaeger_debug_id: Some("dbg-ambient-wrong".to_string()),
            tracestate: Some("vendor=ambient".to_string()),
            baggage: None,
        };
        with_trace_context(ambient_dbg, async {
            // Export without calling set_trace_state (exact scheduler_request / query-tee pattern).
            let (_, first_child, first_pid) = &started[0];
            export_span_with_runtime(
                &rt,
                ExportedSpan {
                    service_name: "svc".to_string(),
                    trace_id: first_child.trace_id,
                    span_id: first_child.span_id,
                    parent_span_id: *first_pid,
                    name: "first".to_string(),
                    kind: 2,
                    start_time_unix_nano: 1,
                    end_time_unix_nano: 2,
                    attributes: Vec::new(),
                    status_error: false,
                },
            );

            // Kafka span exported without calling set_trace_state (exact writer/ingester pattern).
            export_span_with_runtime(
                &rt,
                ExportedSpan {
                    service_name: "svc".to_string(),
                    trace_id: kafka_child.trace_id,
                    span_id: kafka_child.span_id,
                    parent_span_id: kafka_pid,
                    name: "topic publish".to_string(),
                    kind: 4,
                    start_time_unix_nano: 1,
                    end_time_unix_nano: 2,
                    attributes: Vec::new(),
                    status_error: false,
                },
            );

            // First of 2100 concurrent debug spans must NOT be evicted or borrow ambient dbg!
            let (dbg0, dbg0_pid) = &debug_started[0];
            export_span_with_runtime(
                &rt,
                ExportedSpan {
                    service_name: "svc".to_string(),
                    trace_id: dbg0.trace_id,
                    span_id: dbg0.span_id,
                    parent_span_id: *dbg0_pid,
                    name: "dbg0".to_string(),
                    kind: 2,
                    start_time_unix_nano: 1,
                    end_time_unix_nano: 2,
                    attributes: Vec::new(),
                    status_error: false,
                },
            );

            // Brand-new root span while ambient debug+tracestate is active must borrow NEITHER!
            let (root_child, root_pid) =
                start_server_span_context_with_runtime(&rt, &TraceContext::default(), true);
            export_span_with_runtime(
                &rt,
                ExportedSpan {
                    service_name: "svc".to_string(),
                    trace_id: root_child.trace_id,
                    span_id: root_child.span_id,
                    parent_span_id: root_pid,
                    name: "root".to_string(),
                    kind: 2,
                    start_time_unix_nano: 3,
                    end_time_unix_nano: 4,
                    attributes: Vec::new(),
                    status_error: false,
                },
            );
        })
        .await;

        let spans = exported.lock().unwrap();
        assert_eq!(spans.len(), 4);
        assert_eq!(spans[0].trace_state(), Some("vendor=s0"));
        assert_eq!(spans[1].trace_state(), Some("vendor=kafka"));
        assert_eq!(spans[2].trace_state(), Some("vendor=d0"));
        assert!(spans[2].attributes.iter().any(|a| {
            a.key == "jaeger-debug-id" && a.value == SpanAttrValue::String("dbg-0".to_string())
        }));
        assert_eq!(spans[3].trace_state(), None);
        assert!(!spans[3].attributes.iter().any(|a| a.key == "jaeger-debug-id"));
    }

    #[test]
    fn baggage_matches_go_invalid_utf8_and_multi_header_semantics() {
        // Truncated 3-byte UTF-8 sequence %E2%82 -> two U+FFFD replacement chars (Go DecodeRuneInString).
        assert_eq!(
            parse_baggage("x=%E2%82").as_deref(),
            Some("x=%EF%BF%BD%EF%BF%BD")
        );

        // Exact carrier must reject >8192 raw bytes even if whitespace-padded.
        let padded_oversize = format!("{}a=1", " ".repeat(8190));
        assert!(padded_oversize.len() > 8192);
        let exact = extract_from_exact_headers(
            [("baggage", padded_oversize.as_str())].into_iter(),
            &PropagatorSet::default(),
        );
        assert_eq!(exact.baggage, None);

        // Multi-value HTTP carrier: 64 distinct members in header 1 (including a=old) + a=new in header 2
        // must parse header 2 (since len(members) == 64 <= 64) and overwrite a=new!
        let mut h1_parts = vec!["a=old".to_string()];
        for i in 1..64 {
            h1_parts.push(format!("k{i}=v{i}"));
        }
        let h1 = h1_parts.join(",");
        let multi = extract_from_headers(
            [("baggage", h1.as_str()), ("baggage", "a=new")].into_iter(),
            &PropagatorSet::default(),
        );
        let bag = multi.baggage.expect("multi baggage");
        assert!(bag.split(',').any(|m| m == "a=new"), "expected a=new override, got {bag}");
        assert!(!bag.split(',').any(|m| m == "a=old"), "a=old must be overwritten, got {bag}");

        // Aggregate raw byte budget includes empty baggage fields + comma separators.
        let empty_pad = " ".repeat(4100);
        let overflow = extract_from_headers(
            [
                ("baggage", "a=1"),
                ("baggage", empty_pad.as_str()),
                ("baggage", empty_pad.as_str()),
            ]
            .into_iter(),
            &PropagatorSet::default(),
        );
        assert_eq!(overflow.baggage, None);
    }
}
