//! Transport-independent W3C Trace Context (`traceparent` / `tracestate`),
//! [`GatewayTracer`], [`ActiveSpan`], and `tokio::task_local!` span propagation.

use std::borrow::Cow;
use std::fmt;
use std::future::Future;
use std::sync::Arc;

use opentelemetry::global::{BoxedSpan, BoxedTracer};
use opentelemetry::trace::{
    Span as _, SpanContext, SpanId, SpanKind, Status, TraceContextExt as _, TraceFlags, TraceId,
    TraceState, Tracer as _, TracerProvider,
};
use opentelemetry::{Context, KeyValue};
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

pub const TRACEPARENT_HEADER: &str = "traceparent";
pub const TRACESTATE_HEADER: &str = "tracestate";
pub const X_TRACE_ID_HEADER: &str = "x-trace-id";

const MAX_TRACESTATE_BYTES: usize = 512;

/// W3C Trace Context fields carried across inbound and outbound HTTP boundaries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct W3cTraceContext {
    pub trace_id: TraceId,
    pub span_id: SpanId,
    pub trace_flags: TraceFlags,
    pub tracestate: Option<String>,
}

#[inline]
fn trim_ows(raw: &str) -> &str {
    raw.trim_matches(|c| c == ' ' || c == '\t')
}

#[inline]
fn decode_lower_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        _ => None,
    }
}

#[inline]
fn decode_lower_hex_byte(hi: u8, lo: u8) -> Option<u8> {
    Some((decode_lower_hex_nibble(hi)? << 4) | decode_lower_hex_nibble(lo)?)
}

fn decode_lower_hex_16(raw: &str) -> Option<[u8; 16]> {
    let bytes = raw.as_bytes();
    if bytes.len() != 32 {
        return None;
    }
    let mut out = [0u8; 16];
    let mut i = 0;
    while i < 16 {
        out[i] = decode_lower_hex_byte(bytes[i * 2], bytes[i * 2 + 1])?;
        i += 1;
    }
    Some(out)
}

fn decode_lower_hex_8(raw: &str) -> Option<[u8; 8]> {
    let bytes = raw.as_bytes();
    if bytes.len() != 16 {
        return None;
    }
    let mut out = [0u8; 8];
    let mut i = 0;
    while i < 8 {
        out[i] = decode_lower_hex_byte(bytes[i * 2], bytes[i * 2 + 1])?;
        i += 1;
    }
    Some(out)
}

/// Parse a W3C `traceparent` header value strictly per the W3C Trace Context
/// specification:
/// - Optional leading/trailing OWS (`' '` / `'\t'`) is trimmed.
/// - Lowercase ASCII hex (`0-9`, `a-f`) ONLY; uppercase `A-F` returns `None`.
/// - Version `00` requires exact 4 `-`-separated fields (length 55); versions
///   `01..=fe` allow `>= 4` `-`-separated fields; version `ff` is invalid.
/// - All-zero `trace-id` or all-zero `parent-id` is rejected (`None`).
pub fn parse_traceparent(raw: &str) -> Option<(TraceId, SpanId, TraceFlags)> {
    let trimmed = trim_ows(raw);
    let mut parts = trimmed.split('-');

    let ver_raw = parts.next()?;
    let trace_raw = parts.next()?;
    let span_raw = parts.next()?;
    let flags_raw = parts.next()?;

    let ver_bytes = ver_raw.as_bytes();
    if ver_bytes.len() != 2 {
        return None;
    }
    let version = decode_lower_hex_byte(ver_bytes[0], ver_bytes[1])?;
    if version == 0xff {
        return None;
    }

    if version == 0x00 {
        if parts.next().is_some() {
            return None;
        }
    } else {
        for extra in parts {
            if extra.is_empty() || !extra.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
                return None;
            }
        }
    }

    let trace_id = TraceId::from_bytes(decode_lower_hex_16(trace_raw)?);
    if trace_id == TraceId::INVALID {
        return None;
    }

    let span_id = SpanId::from_bytes(decode_lower_hex_8(span_raw)?);
    if span_id == SpanId::INVALID {
        return None;
    }

    let flags_bytes = flags_raw.as_bytes();
    if flags_bytes.len() != 2 {
        return None;
    }
    let flags = TraceFlags::new(decode_lower_hex_byte(flags_bytes[0], flags_bytes[1])?);

    Some((trace_id, span_id, flags))
}

/// Sanitize a W3C `tracestate` header value: trims optional OWS (`' '` / `'\t'`)
/// and rejects empty strings, values `> 512` bytes, or any byte outside
/// printable ASCII (`0x20..=0x7e`).
pub fn sanitize_tracestate(raw: &str) -> Option<String> {
    let trimmed = trim_ows(raw);
    if trimmed.is_empty() || trimmed.len() > MAX_TRACESTATE_BYTES {
        return None;
    }
    if !trimmed.bytes().all(|b| (0x20..=0x7e).contains(&b)) {
        return None;
    }
    Some(trimmed.to_string())
}

/// Generate a fresh non-zero 8-byte W3C `SpanId` using UUIDv4 (byte 6 carries
/// version nibble `0x40..=0x4f`, guaranteeing a non-zero 64-bit value).
pub fn child_span_id() -> SpanId {
    let b = *uuid::Uuid::new_v4().as_bytes();
    SpanId::from_bytes([b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7]])
}

/// Generate a fresh non-zero 16-byte W3C `TraceId` using UUIDv4.
pub fn new_random_trace_id() -> TraceId {
    TraceId::from_bytes(*uuid::Uuid::new_v4().as_bytes())
}

impl W3cTraceContext {
    /// Start a brand-new root W3C trace context with non-zero `trace_id` and `span_id`.
    pub fn new_root(sampled: bool) -> Self {
        Self {
            trace_id: new_random_trace_id(),
            span_id: child_span_id(),
            trace_flags: if sampled {
                TraceFlags::SAMPLED
            } else {
                TraceFlags::NOT_SAMPLED
            },
            tracestate: None,
        }
    }

    /// Generate a fresh non-zero child `SpanId`.
    pub fn child_span_id() -> SpanId {
        child_span_id()
    }

    /// Derive a child `W3cTraceContext` sharing `trace_id`, `trace_flags`, and
    /// `tracestate` with a freshly generated `span_id`.
    pub fn child(&self) -> Self {
        Self {
            trace_id: self.trace_id,
            span_id: child_span_id(),
            trace_flags: self.trace_flags,
            tracestate: self.tracestate.clone(),
        }
    }

    /// Extract inbound `traceparent` and optional `tracestate` from `headers`.
    ///
    /// Per the W3C Trace Context specification:
    /// - Missing, duplicate, or malformed `traceparent` headers return `None` so
    ///   the caller starts a fresh root trace without failing the HTTP request.
    /// - `tracestate` is only preserved when `traceparent` is valid; multiple
    ///   `tracestate` headers are joined with `,` and sanitized.
    pub fn extract_from_headers(headers: &HeaderMap) -> Option<Self> {
        let mut tp_iter = headers.get_all(TRACEPARENT_HEADER).iter();
        let tp_val = tp_iter.next()?;
        if tp_iter.next().is_some() {
            return None;
        }
        let tp_str = tp_val.to_str().ok()?;
        let (trace_id, span_id, trace_flags) = parse_traceparent(tp_str)?;

        let tracestate = extract_tracestate(headers);
        Some(Self {
            trace_id,
            span_id,
            trace_flags,
            tracestate,
        })
    }

    /// Format as canonical version-`00` W3C `traceparent` (`55` lowercase ASCII chars).
    pub fn format_traceparent(&self) -> String {
        format!(
            "00-{:032x}-{:016x}-{:02x}",
            self.trace_id,
            self.span_id,
            self.trace_flags.to_u8()
        )
    }

    /// Lowercase 32-hex-character `trace_id`.
    pub fn trace_id_hex(&self) -> String {
        format!("{:032x}", self.trace_id)
    }

    /// Lowercase 16-hex-character `span_id`.
    pub fn span_id_hex(&self) -> String {
        format!("{:016x}", self.span_id)
    }

    /// Write `traceparent` and (if present) `tracestate` into outbound `headers`.
    pub fn inject_into_headers(&self, headers: &mut HeaderMap) {
        if let Ok(tp) = HeaderValue::from_str(&self.format_traceparent()) {
            headers.insert(HeaderName::from_static(TRACEPARENT_HEADER), tp);
        }
        match self.tracestate.as_deref().and_then(sanitize_tracestate) {
            Some(ts) => {
                if let Ok(val) = HeaderValue::from_str(&ts) {
                    headers.insert(HeaderName::from_static(TRACESTATE_HEADER), val);
                }
            }
            None => {
                headers.remove(HeaderName::from_static(TRACESTATE_HEADER));
            }
        }
    }
}

fn extract_tracestate(headers: &HeaderMap) -> Option<String> {
    let values = headers.get_all(TRACESTATE_HEADER);
    let mut parts = Vec::new();
    for val in &values {
        let s = val.to_str().ok()?;
        let trimmed = trim_ows(s);
        if !trimmed.is_empty() {
            parts.push(trimmed);
        }
    }
    if parts.is_empty() {
        return None;
    }
    sanitize_tracestate(&parts.join(","))
}

/// Cheaply cloneable tracer handle passed explicitly on [`crate::gateway::Gateway`].
///
/// Defaults to [`GatewayTracer::noop`], which records no SDK spans while still
/// generating valid W3C `TraceId` / `SpanId` values for `traceparent` header
/// propagation and `x-trace-id` log correlation.
#[derive(Clone, Default)]
pub struct GatewayTracer {
    inner: Option<Arc<BoxedTracer>>,
}

impl fmt::Debug for GatewayTracer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GatewayTracer")
            .field("active", &self.inner.is_some())
            .finish()
    }
}

impl GatewayTracer {
    /// Tracer that exports no spans (used by library embedders and tests that do
    /// not install an OTel `SdkTracerProvider`).
    pub fn noop() -> Self {
        Self { inner: None }
    }

    /// Whether this tracer is the no-op variant.
    pub fn is_noop(&self) -> bool {
        self.inner.is_none()
    }

    /// Wrap any OpenTelemetry [`TracerProvider`] (such as `SdkTracerProvider`).
    pub fn from_provider<P>(provider: &P) -> Self
    where
        P: TracerProvider,
        P::Tracer: Send + Sync + 'static,
        <P::Tracer as opentelemetry::trace::Tracer>::Span: Send + Sync + 'static,
    {
        let tracer = provider.tracer("synapse-gateway");
        Self {
            inner: Some(Arc::new(BoxedTracer::new(Box::new(tracer)))),
        }
    }

    /// Wrap an already-boxed [`BoxedTracer`].
    pub fn from_boxed(tracer: BoxedTracer) -> Self {
        Self {
            inner: Some(Arc::new(tracer)),
        }
    }
}

/// An in-flight OpenTelemetry span paired with its resolved [`W3cTraceContext`].
///
/// Holds sole ownership of the underlying `BoxedSpan` so streaming guards
/// (`TracedBody`, SSE stream wrappers) can keep a span open across the full
/// response body lifetime and end it idempotently on completion or drop.
#[derive(Debug)]
pub struct ActiveSpan {
    span: Option<BoxedSpan>,
    w3c: W3cTraceContext,
}

impl ActiveSpan {
    pub fn trace_context(&self) -> &W3cTraceContext {
        &self.w3c
    }

    pub fn trace_id_hex(&self) -> String {
        self.w3c.trace_id_hex()
    }

    pub fn span_id_hex(&self) -> String {
        self.w3c.span_id_hex()
    }

    pub fn set_attribute(&mut self, kv: KeyValue) {
        if let Some(ref mut span) = self.span {
            span.set_attribute(kv);
        }
    }

    pub fn set_attributes(&mut self, kvs: impl IntoIterator<Item = KeyValue>) {
        if let Some(ref mut span) = self.span {
            span.set_attributes(kvs);
        }
    }

    pub fn update_name(&mut self, name: impl Into<Cow<'static, str>>) {
        if let Some(ref mut span) = self.span {
            span.update_name(name);
        }
    }

    /// Mark the span `Status::Ok` and end it idempotently.
    pub fn finish_ok(&mut self) {
        if let Some(mut span) = self.span.take() {
            span.set_status(Status::Ok);
            span.end();
        }
    }

    /// Mark the span `Status::error(msg)` and end it idempotently.
    pub fn finish_err(&mut self, msg: impl Into<String>) {
        if let Some(mut span) = self.span.take() {
            span.set_status(Status::error(msg.into()));
            span.end();
        }
    }
}

impl Drop for ActiveSpan {
    fn drop(&mut self) {
        if let Some(mut span) = self.span.take() {
            span.end();
        }
    }
}

/// Task-local trace scope propagated across nested async calls within a request.
#[derive(Clone, Debug)]
pub struct TaskTraceScope {
    tracer: GatewayTracer,
    parent_otel_ctx: Context,
    w3c: W3cTraceContext,
}

impl TaskTraceScope {
    pub fn trace_context(&self) -> &W3cTraceContext {
        &self.w3c
    }

    pub fn tracer(&self) -> &GatewayTracer {
        &self.tracer
    }

    pub fn trace_id_hex(&self) -> String {
        self.w3c.trace_id_hex()
    }

    pub fn span_id_hex(&self) -> String {
        self.w3c.span_id_hex()
    }
}

tokio::task_local! {
    static TASK_TRACE_SCOPE: TaskTraceScope;
}

/// Execute `fut` with `scope` installed as the current task-local trace scope.
pub async fn with_trace_scope<F: Future>(scope: TaskTraceScope, fut: F) -> F::Output {
    TASK_TRACE_SCOPE.scope(scope, fut).await
}

/// Ensure a [`TaskTraceScope`] is installed for `fut` even when `Gateway`
/// methods are called directly in-process without HTTP tracing middleware.
///
/// When a task-local scope is already active, `fut` runs unchanged under that
/// scope; otherwise a root-capable scope backed by `tracer` is installed so
/// nested [`start_child_span`] calls emit root `Client` spans and inject W3C
/// `traceparent` headers.
pub async fn with_tracer_fallback<F: Future>(tracer: &GatewayTracer, fut: F) -> F::Output {
    if current_trace_scope().is_some() {
        fut.await
    } else {
        let fallback_scope = TaskTraceScope {
            tracer: tracer.clone(),
            parent_otel_ctx: Context::new(),
            w3c: W3cTraceContext::new_root(false),
        };
        TASK_TRACE_SCOPE.scope(fallback_scope, fut).await
    }
}

/// Return a clone of the active [`TaskTraceScope`] on the current Tokio task, if any.
pub fn current_trace_scope() -> Option<TaskTraceScope> {
    TASK_TRACE_SCOPE.try_with(Clone::clone).ok()
}

/// Return the active [`W3cTraceContext`] on the current Tokio task, if any.
pub fn current_trace_context() -> Option<W3cTraceContext> {
    TASK_TRACE_SCOPE.try_with(|scope| scope.w3c.clone()).ok()
}

/// Return the 32-hex-character `trace_id` of the current Tokio task's trace scope, if any.
pub fn current_trace_id_hex() -> Option<String> {
    TASK_TRACE_SCOPE
        .try_with(|scope| scope.w3c.trace_id_hex())
        .ok()
}

/// If a [`TaskTraceScope`] is active on the current task, inject its W3C
/// `traceparent` and optional `tracestate` headers into `headers`.
pub fn inject_current_trace_headers(headers: &mut HeaderMap) {
    let _ = TASK_TRACE_SCOPE.try_with(|scope| {
        scope.w3c.inject_into_headers(headers);
    });
}

/// Start an inbound `SpanKind::Server` root/child span from `inbound_headers`,
/// returning the owned [`ActiveSpan`] plus the [`TaskTraceScope`] to install
/// across the request future.
pub fn start_server_span(
    tracer: &GatewayTracer,
    name: impl Into<Cow<'static, str>>,
    inbound_headers: &HeaderMap,
    attrs: Vec<KeyValue>,
) -> (ActiveSpan, TaskTraceScope) {
    let inbound = W3cTraceContext::extract_from_headers(inbound_headers);
    let tracestate = inbound.as_ref().and_then(|w| w.tracestate.clone());

    let remote_parent_cx = match inbound {
        Some(ref remote) => Context::new().with_remote_span_context(SpanContext::new(
            remote.trace_id,
            remote.span_id,
            remote.trace_flags,
            true,
            TraceState::NONE,
        )),
        None => Context::new(),
    };

    if let Some(ref boxed_tracer) = tracer.inner {
        let builder = boxed_tracer
            .span_builder(name)
            .with_kind(SpanKind::Server)
            .with_attributes(attrs);
        let span = boxed_tracer.build_with_context(builder, &remote_parent_cx);
        let sc = span.span_context().clone();
        if sc.is_valid() {
            let w3c = W3cTraceContext {
                trace_id: sc.trace_id(),
                span_id: sc.span_id(),
                trace_flags: sc.trace_flags(),
                tracestate,
            };
            let local_parent_ctx = Context::new().with_remote_span_context(sc);
            return (
                ActiveSpan {
                    span: Some(span),
                    w3c: w3c.clone(),
                },
                TaskTraceScope {
                    tracer: tracer.clone(),
                    parent_otel_ctx: local_parent_ctx,
                    w3c,
                },
            );
        }
    }

    let w3c = match inbound {
        Some(remote) => W3cTraceContext {
            trace_id: remote.trace_id,
            span_id: child_span_id(),
            trace_flags: remote.trace_flags,
            tracestate: remote.tracestate,
        },
        None => W3cTraceContext::new_root(false),
    };
    let local_sc = SpanContext::new(
        w3c.trace_id,
        w3c.span_id,
        w3c.trace_flags,
        false,
        TraceState::NONE,
    );
    let local_parent_ctx = Context::new().with_remote_span_context(local_sc);
    (
        ActiveSpan {
            span: None,
            w3c: w3c.clone(),
        },
        TaskTraceScope {
            tracer: tracer.clone(),
            parent_otel_ctx: local_parent_ctx,
            w3c,
        },
    )
}

/// Start a child span (for example `SpanKind::Client`) under the current task's
/// [`TaskTraceScope`], returning `(child_span, child_scope)` whose `w3c.span_id`
/// is the child's newly generated `SpanId`. Returns `None` if no task-local
/// trace scope is active.
pub fn start_child_span(
    name: impl Into<Cow<'static, str>>,
    kind: SpanKind,
    attrs: Vec<KeyValue>,
) -> Option<(ActiveSpan, TaskTraceScope)> {
    let scope = current_trace_scope()?;
    Some(start_child_span_in_scope(&scope, name, kind, attrs))
}

/// Start a child span under the current task's [`TaskTraceScope`], or start a
/// fresh root span on `fallback_tracer` when no task-local scope is active
/// (for example when `Gateway` methods are called directly in-process).
pub fn start_span_or_child(
    fallback_tracer: &GatewayTracer,
    name: impl Into<Cow<'static, str>>,
    kind: SpanKind,
    attrs: Vec<KeyValue>,
) -> (ActiveSpan, TaskTraceScope) {
    if let Some(scope) = current_trace_scope() {
        return start_child_span_in_scope(&scope, name, kind, attrs);
    }

    if let Some(ref boxed_tracer) = fallback_tracer.inner {
        let builder = boxed_tracer
            .span_builder(name)
            .with_kind(kind)
            .with_attributes(attrs);
        let span = boxed_tracer.build_with_context(builder, &Context::new());
        let sc = span.span_context().clone();
        if sc.is_valid() {
            let w3c = W3cTraceContext {
                trace_id: sc.trace_id(),
                span_id: sc.span_id(),
                trace_flags: sc.trace_flags(),
                tracestate: None,
            };
            let local_parent_ctx = Context::new().with_remote_span_context(sc);
            return (
                ActiveSpan {
                    span: Some(span),
                    w3c: w3c.clone(),
                },
                TaskTraceScope {
                    tracer: fallback_tracer.clone(),
                    parent_otel_ctx: local_parent_ctx,
                    w3c,
                },
            );
        }
    }

    let w3c = W3cTraceContext::new_root(false);
    let local_sc = SpanContext::new(
        w3c.trace_id,
        w3c.span_id,
        w3c.trace_flags,
        false,
        TraceState::NONE,
    );
    let local_parent_ctx = Context::new().with_remote_span_context(local_sc);
    (
        ActiveSpan {
            span: None,
            w3c: w3c.clone(),
        },
        TaskTraceScope {
            tracer: fallback_tracer.clone(),
            parent_otel_ctx: local_parent_ctx,
            w3c,
        },
    )
}

/// Start a child span explicitly parented under `scope`.
pub fn start_child_span_in_scope(
    scope: &TaskTraceScope,
    name: impl Into<Cow<'static, str>>,
    kind: SpanKind,
    attrs: Vec<KeyValue>,
) -> (ActiveSpan, TaskTraceScope) {
    if let Some(ref boxed_tracer) = scope.tracer.inner {
        let builder = boxed_tracer
            .span_builder(name)
            .with_kind(kind)
            .with_attributes(attrs);
        let span = boxed_tracer.build_with_context(builder, &scope.parent_otel_ctx);
        let sc = span.span_context().clone();
        if sc.is_valid() {
            let child_w3c = W3cTraceContext {
                trace_id: sc.trace_id(),
                span_id: sc.span_id(),
                trace_flags: sc.trace_flags(),
                tracestate: scope.w3c.tracestate.clone(),
            };
            let child_parent_ctx = Context::new().with_remote_span_context(sc);
            return (
                ActiveSpan {
                    span: Some(span),
                    w3c: child_w3c.clone(),
                },
                TaskTraceScope {
                    tracer: scope.tracer.clone(),
                    parent_otel_ctx: child_parent_ctx,
                    w3c: child_w3c,
                },
            );
        }
    }

    let child_w3c = scope.w3c.child();
    let child_sc = SpanContext::new(
        child_w3c.trace_id,
        child_w3c.span_id,
        child_w3c.trace_flags,
        false,
        TraceState::NONE,
    );
    let child_parent_ctx = Context::new().with_remote_span_context(child_sc);
    (
        ActiveSpan {
            span: None,
            w3c: child_w3c.clone(),
        },
        TaskTraceScope {
            tracer: scope.tracer.clone(),
            parent_otel_ctx: child_parent_ctx,
            w3c: child_w3c,
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_traceparent_accepts_canonical_v00_and_future_versions() {
        let (tid, sid, flags) =
            parse_traceparent(" \t00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01\t ")
                .expect("canonical traceparent should parse");
        assert_eq!(format!("{tid:032x}"), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(format!("{sid:016x}"), "00f067aa0ba902b7");
        assert_eq!(flags, TraceFlags::SAMPLED);
        assert!(flags.is_sampled());

        let (_, _, unsampled) =
            parse_traceparent("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-00")
                .expect("unsampled traceparent should parse");
        assert!(!unsampled.is_sampled());

        // Future W3C version `01..=fe` permits trailing `-`-delimited fields.
        let (ftid, fsid, fflags) = parse_traceparent(
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra-field",
        )
        .expect("future version with extra fields should parse");
        assert_eq!(ftid, tid);
        assert_eq!(fsid, sid);
        assert_eq!(fflags, TraceFlags::SAMPLED);
    }

    #[test]
    fn parse_traceparent_rejects_invalid_variants_per_w3c_spec() {
        for bad in [
            "",
            "00",
            // All-zero trace-id
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            // All-zero parent-id
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            // Uppercase hex in trace-id, parent-id, version, or flags
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00F067AA0BA902B7-01",
            "0A-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-0A",
            // Forbidden version `ff`
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            // Version `00` with extra fields or trailing dash
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-",
            // Future version with empty trailing segment
            "01-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-",
            // Wrong field lengths
            "0-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e473-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-1",
            // Non-hex characters & embedded CRLF
            "00-zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01\r\n",
        ] {
            assert!(
                parse_traceparent(bad).is_none(),
                "expected `{bad:?}` to be rejected"
            );
        }
    }

    #[test]
    fn sanitize_tracestate_accepts_printable_ascii_and_rejects_control_or_oversize() {
        assert_eq!(
            sanitize_tracestate("  vendor=acme,congo=t61rcWkgMzE \t").as_deref(),
            Some("vendor=acme,congo=t61rcWkgMzE")
        );
        let max_len = "a".repeat(512);
        assert_eq!(
            sanitize_tracestate(&max_len).as_deref(),
            Some(max_len.as_str())
        );

        assert!(sanitize_tracestate("").is_none());
        assert!(sanitize_tracestate("   \t  ").is_none());
        assert!(sanitize_tracestate(&"a".repeat(513)).is_none());
        assert!(sanitize_tracestate("vendor=acme\r\ninjected: 1").is_none());
        assert!(sanitize_tracestate("vendor=acme\ninjected").is_none());
        assert!(sanitize_tracestate("vendor=acme\tinjected").is_none());
        assert!(sanitize_tracestate("vendor=\x7facme").is_none());
        assert!(sanitize_tracestate("vendor=café").is_none());
    }

    #[test]
    fn extract_and_inject_headers_follow_w3c_rules() {
        let mut headers = HeaderMap::new();
        headers.insert(
            TRACEPARENT_HEADER,
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        headers.append(TRACESTATE_HEADER, HeaderValue::from_static("vendor=acme"));
        headers.append(
            TRACESTATE_HEADER,
            HeaderValue::from_static("congo=t61rcWkgMzE"),
        );

        let extracted = W3cTraceContext::extract_from_headers(&headers).unwrap();
        assert_eq!(extracted.trace_id_hex(), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(extracted.span_id_hex(), "00f067aa0ba902b7");
        assert_eq!(extracted.trace_flags, TraceFlags::SAMPLED);
        assert_eq!(
            extracted.tracestate.as_deref(),
            Some("vendor=acme,congo=t61rcWkgMzE")
        );
        assert_eq!(
            extracted.format_traceparent(),
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        );

        let mut out = HeaderMap::new();
        extracted.inject_into_headers(&mut out);
        assert_eq!(
            out[TRACEPARENT_HEADER],
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
        );
        assert_eq!(out[TRACESTATE_HEADER], "vendor=acme,congo=t61rcWkgMzE");

        // Duplicate `traceparent` headers MUST be ignored (returns `None`).
        let mut dup = headers.clone();
        dup.append(
            TRACEPARENT_HEADER,
            HeaderValue::from_static("00-11111111111111111111111111111111-2222222222222222-01"),
        );
        assert!(W3cTraceContext::extract_from_headers(&dup).is_none());

        // Orphaned `tracestate` without valid `traceparent` returns `None`.
        let mut orphan = HeaderMap::new();
        orphan.insert(TRACESTATE_HEADER, HeaderValue::from_static("vendor=acme"));
        assert!(W3cTraceContext::extract_from_headers(&orphan).is_none());

        // Oversized `tracestate` is dropped cleanly without invalidating `traceparent`.
        let mut oversize_ts = HeaderMap::new();
        oversize_ts.insert(
            TRACEPARENT_HEADER,
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        oversize_ts.insert(
            TRACESTATE_HEADER,
            HeaderValue::from_str(&"x".repeat(600)).unwrap(),
        );
        let ctx_no_ts = W3cTraceContext::extract_from_headers(&oversize_ts).unwrap();
        assert_eq!(ctx_no_ts.trace_id_hex(), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert!(ctx_no_ts.tracestate.is_none());
    }

    #[tokio::test]
    async fn noop_tracer_task_local_scope_propagates_trace_id_and_child_span_ids() {
        let tracer = GatewayTracer::noop();
        assert!(tracer.is_noop());

        let mut inbound = HeaderMap::new();
        inbound.insert(
            TRACEPARENT_HEADER,
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        inbound.insert(TRACESTATE_HEADER, HeaderValue::from_static("vendor=acme"));

        // Outside any scope, helpers return `None` and inject nothing.
        assert!(current_trace_context().is_none());
        assert!(current_trace_id_hex().is_none());
        assert!(start_child_span("orphan", SpanKind::Client, vec![]).is_none());
        let mut untouched = HeaderMap::new();
        inject_current_trace_headers(&mut untouched);
        assert!(untouched.is_empty());

        let (mut server_span, server_scope) = start_server_span(
            &tracer,
            "HTTP POST /v1/chat/completions",
            &inbound,
            vec![KeyValue::new("http.request.method", "POST")],
        );
        let server_span_id = server_span.span_id_hex();
        assert_eq!(
            server_span.trace_id_hex(),
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );
        assert_ne!(server_span_id, "00f067aa0ba902b7");
        assert_ne!(server_span_id, "0000000000000000");

        with_trace_scope(server_scope, async {
            assert_eq!(
                current_trace_id_hex().as_deref(),
                Some("4bf92f3577b34da6a3ce929d0e0e4736")
            );
            assert_eq!(
                current_trace_context().unwrap().span_id_hex(),
                server_span_id
            );

            let (mut child_span, child_scope) = start_child_span(
                "gen_ai.chat",
                SpanKind::Client,
                vec![KeyValue::new("gen_ai.system", "openai")],
            )
            .expect("active server scope must yield child span");
            let child_span_id = child_span.span_id_hex();
            assert_eq!(
                child_span.trace_id_hex(),
                "4bf92f3577b34da6a3ce929d0e0e4736"
            );
            assert_ne!(child_span_id, server_span_id);
            assert_ne!(child_span_id, "00f067aa0ba902b7");

            let mut outbound = HeaderMap::new();
            with_trace_scope(child_scope, async {
                inject_current_trace_headers(&mut outbound);
            })
            .await;

            assert_eq!(
                outbound[TRACEPARENT_HEADER],
                format!("00-4bf92f3577b34da6a3ce929d0e0e4736-{child_span_id}-01")
            );
            assert_eq!(outbound[TRACESTATE_HEADER], "vendor=acme");
            child_span.finish_ok();
        })
        .await;

        server_span.finish_ok();
        // Idempotent second finish_ok / finish_err does not panic.
        server_span.finish_ok();
        server_span.finish_err("ignored");
    }

    #[tokio::test]
    async fn noop_tracer_without_inbound_headers_generates_fresh_valid_root_trace() {
        let tracer = GatewayTracer::noop();
        let (server_span, server_scope) =
            start_server_span(&tracer, "HTTP GET /v1/models", &HeaderMap::new(), vec![]);
        let root_tid = server_span.trace_id_hex();
        let root_sid = server_span.span_id_hex();
        assert_ne!(root_tid, "00000000000000000000000000000000");
        assert_ne!(root_sid, "0000000000000000");

        let mut outbound = HeaderMap::new();
        with_trace_scope(server_scope, async {
            let (_child, child_scope) =
                start_child_span("downstream", SpanKind::Client, vec![]).unwrap();
            with_trace_scope(child_scope, async {
                inject_current_trace_headers(&mut outbound);
            })
            .await;
        })
        .await;

        let extracted = W3cTraceContext::extract_from_headers(&outbound).unwrap();
        assert_eq!(extracted.trace_id_hex(), root_tid);
        assert_ne!(extracted.span_id_hex(), root_sid);
        assert!(extracted.tracestate.is_none());
    }
}
