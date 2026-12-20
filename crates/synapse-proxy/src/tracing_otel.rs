//! W3C Trace Context (`traceparent` / `tracestate`) parser & injector,
//! OpenTelemetry `SdkTracerProvider` (`ProxyTracer`, `ProxyTracerHandle`),
//! `tokio::task_local!` span scope, and structured JSON / text logging setup.

use std::borrow::Cow;
use std::fmt;
use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;

use opentelemetry::global::{BoxedSpan, BoxedTracer};
use opentelemetry::trace::{
    Span as _, SpanContext, SpanId, SpanKind, Status, TraceContextExt as _, TraceFlags, TraceId,
    TraceState, Tracer as _, TracerProvider,
};
use opentelemetry::{Context, KeyValue};
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::trace::{Sampler, SdkTracerProvider, SpanData, SpanExporter};
use opentelemetry_sdk::Resource;
use reqwest::header::{HeaderMap, HeaderName, HeaderValue};

use crate::config::{ProxyLogFormat, ProxyOtelTracesSampler};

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

/// Strictly parse a W3C `traceparent` header value per the W3C Trace Context spec:
/// - Optional leading/trailing OWS (`' '` / `'\t'`) is trimmed.
/// - Lowercase ASCII hex (`0-9`, `a-f`) ONLY; uppercase `A-F` returns `None`.
/// - Version `00` requires exact 4 `-`-separated fields; versions `01..=fe`
///   allow non-empty printable ASCII trailing fields; version `ff` is rejected.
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

/// Generate a fresh non-zero 16-byte W3C `TraceId` via `aws_lc_rs::rand::fill`
/// with fallback bit-masking so the returned `TraceId` is guaranteed non-zero.
pub fn new_random_trace_id() -> TraceId {
    static FALLBACK_TRACE_SEQ: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0u8; 16];
    if aws_lc_rs::rand::fill(&mut bytes).is_err() || bytes == [0u8; 16] {
        let seq = FALLBACK_TRACE_SEQ.fetch_add(1, Ordering::Relaxed);
        bytes[8..16].copy_from_slice(&seq.to_be_bytes());
        bytes[0] |= 0x01;
    }
    TraceId::from_bytes(bytes)
}

/// Generate a fresh non-zero 8-byte W3C `SpanId` via `aws_lc_rs::rand::fill`
/// with fallback bit-masking so the returned `SpanId` is guaranteed non-zero.
pub fn new_random_span_id() -> SpanId {
    static FALLBACK_SPAN_SEQ: AtomicU64 = AtomicU64::new(1);
    let mut bytes = [0u8; 8];
    if aws_lc_rs::rand::fill(&mut bytes).is_err() || bytes == [0u8; 8] {
        let seq = FALLBACK_SPAN_SEQ.fetch_add(1, Ordering::Relaxed);
        bytes = seq.to_be_bytes();
        bytes[0] |= 0x01;
    }
    SpanId::from_bytes(bytes)
}

impl W3cTraceContext {
    /// Start a fresh root W3C trace context with non-zero `trace_id` and `span_id`.
    pub fn new_root(sampled: bool) -> Self {
        Self {
            trace_id: new_random_trace_id(),
            span_id: new_random_span_id(),
            trace_flags: if sampled {
                TraceFlags::SAMPLED
            } else {
                TraceFlags::NOT_SAMPLED
            },
            tracestate: None,
        }
    }

    /// Derive a child `W3cTraceContext` sharing `trace_id`, `trace_flags`, and
    /// `tracestate` with a freshly generated non-zero `span_id`.
    pub fn child(&self) -> Self {
        Self {
            trace_id: self.trace_id,
            span_id: new_random_span_id(),
            trace_flags: self.trace_flags,
            tracestate: self.tracestate.clone(),
        }
    }

    /// Extract inbound `traceparent` and optional `tracestate` from `headers`.
    /// Missing, duplicate, or malformed `traceparent` headers return `None`.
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

    /// Write `traceparent` and (if present and valid) `tracestate` into `headers`.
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

/// Cloneable tracer handle stored on [`crate::proxy::AppState`].
///
/// Defaults to [`ProxyTracer::noop`], which exports no SDK spans while still
/// minting non-zero W3C `TraceId` / `SpanId` values for `traceparent`
/// propagation and `x-trace-id` log correlation.
#[derive(Clone, Default)]
pub struct ProxyTracer {
    inner: Option<Arc<BoxedTracer>>,
}

impl fmt::Debug for ProxyTracer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyTracer")
            .field("active", &self.inner.is_some())
            .finish()
    }
}

impl ProxyTracer {
    pub fn noop() -> Self {
        Self { inner: None }
    }

    pub fn is_noop(&self) -> bool {
        self.inner.is_none()
    }

    pub fn from_provider<P>(provider: &P) -> Self
    where
        P: TracerProvider,
        P::Tracer: Send + Sync + 'static,
        <P::Tracer as opentelemetry::trace::Tracer>::Span: Send + Sync + 'static,
    {
        let tracer = provider.tracer("synapse-proxy");
        Self {
            inner: Some(Arc::new(BoxedTracer::new(Box::new(tracer)))),
        }
    }

    pub fn from_boxed(tracer: BoxedTracer) -> Self {
        Self {
            inner: Some(Arc::new(tracer)),
        }
    }
}

/// Owned in-flight OpenTelemetry span paired with its resolved [`W3cTraceContext`].
#[derive(Debug)]
pub struct ActiveProxySpan {
    span: Option<BoxedSpan>,
    w3c: W3cTraceContext,
}

impl ActiveProxySpan {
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

    pub fn finish_ok(&mut self) {
        if let Some(mut span) = self.span.take() {
            span.set_status(Status::Ok);
            span.end();
        }
    }

    pub fn finish_err(&mut self, msg: impl Into<String>) {
        if let Some(mut span) = self.span.take() {
            span.set_status(Status::error(msg.into()));
            span.end();
        }
    }
}

impl Drop for ActiveProxySpan {
    fn drop(&mut self) {
        if let Some(mut span) = self.span.take() {
            span.end();
        }
    }
}

/// Task-local trace scope propagated across nested async calls in `synapse-proxy`.
#[derive(Clone, Debug)]
pub struct ProxyTraceScope {
    tracer: ProxyTracer,
    parent_otel_ctx: Context,
    w3c: W3cTraceContext,
}

impl ProxyTraceScope {
    pub fn trace_context(&self) -> &W3cTraceContext {
        &self.w3c
    }

    pub fn trace_id_hex(&self) -> String {
        self.w3c.trace_id_hex()
    }

    pub fn span_id_hex(&self) -> String {
        self.w3c.span_id_hex()
    }
}

tokio::task_local! {
    static PROXY_TRACE_SCOPE: ProxyTraceScope;
}

/// Run `fut` with `scope` installed as the active task-local proxy trace scope.
pub async fn with_proxy_trace_scope<F: Future>(scope: ProxyTraceScope, fut: F) -> F::Output {
    PROXY_TRACE_SCOPE.scope(scope, fut).await
}

/// Return a clone of the current task's [`ProxyTraceScope`], if active.
pub fn current_proxy_trace_scope() -> Option<ProxyTraceScope> {
    PROXY_TRACE_SCOPE.try_with(Clone::clone).ok()
}

/// Inject the active task-local `traceparent` and `tracestate` headers into `headers`.
pub fn inject_current_trace_headers(headers: &mut HeaderMap) {
    let _ = PROXY_TRACE_SCOPE.try_with(|scope| {
        scope.w3c.inject_into_headers(headers);
    });
}

/// Start an inbound `SpanKind::Server` span from `inbound_headers`, returning
/// the owned [`ActiveProxySpan`] and the [`ProxyTraceScope`] for child spans.
pub fn start_server_span(
    tracer: &ProxyTracer,
    name: impl Into<Cow<'static, str>>,
    inbound_headers: &HeaderMap,
    attrs: Vec<KeyValue>,
) -> (ActiveProxySpan, ProxyTraceScope) {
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
                ActiveProxySpan {
                    span: Some(span),
                    w3c: w3c.clone(),
                },
                ProxyTraceScope {
                    tracer: tracer.clone(),
                    parent_otel_ctx: local_parent_ctx,
                    w3c,
                },
            );
        }
    }

    // `ProxyTracer::noop()` fallback: preserve inbound `trace_id`/`flags`/`tracestate`
    // (or mint a fresh sampled root trace for W3C header forwarding!).
    let w3c = match inbound {
        Some(remote) => W3cTraceContext {
            trace_id: remote.trace_id,
            span_id: new_random_span_id(),
            trace_flags: remote.trace_flags,
            tracestate: remote.tracestate,
        },
        None => W3cTraceContext::new_root(true),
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
        ActiveProxySpan {
            span: None,
            w3c: w3c.clone(),
        },
        ProxyTraceScope {
            tracer: tracer.clone(),
            parent_otel_ctx: local_parent_ctx,
            w3c,
        },
    )
}

/// Start a child `SpanKind::Client` span under the active [`ProxyTraceScope`],
/// returning `None` when no proxy trace scope is installed on the current task.
pub fn start_client_span(
    name: impl Into<Cow<'static, str>>,
    attrs: Vec<KeyValue>,
) -> Option<(ActiveProxySpan, ProxyTraceScope)> {
    let scope = current_proxy_trace_scope()?;
    Some(start_client_span_in_scope(&scope, name, attrs))
}

/// Start a child `SpanKind::Client` span explicitly parented under `scope`.
pub fn start_client_span_in_scope(
    scope: &ProxyTraceScope,
    name: impl Into<Cow<'static, str>>,
    attrs: Vec<KeyValue>,
) -> (ActiveProxySpan, ProxyTraceScope) {
    if let Some(ref boxed_tracer) = scope.tracer.inner {
        let builder = boxed_tracer
            .span_builder(name)
            .with_kind(SpanKind::Client)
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
                ActiveProxySpan {
                    span: Some(span),
                    w3c: child_w3c.clone(),
                },
                ProxyTraceScope {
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
        ActiveProxySpan {
            span: None,
            w3c: child_w3c.clone(),
        },
        ProxyTraceScope {
            tracer: scope.tracer.clone(),
            parent_otel_ctx: child_parent_ctx,
            w3c: child_w3c,
        },
    )
}

/// Owns the [`SdkTracerProvider`] and exposes a cloneable [`ProxyTracer`].
#[derive(Clone, Debug)]
pub struct ProxyTracerHandle {
    provider: SdkTracerProvider,
    tracer: ProxyTracer,
}

impl ProxyTracerHandle {
    pub fn tracer(&self) -> ProxyTracer {
        self.tracer.clone()
    }

    pub fn force_flush(&self) -> bool {
        self.provider.force_flush().is_ok()
    }

    pub fn shutdown(&self) -> bool {
        self.provider.shutdown().is_ok()
    }

    /// Flush and shut down the underlying `SdkTracerProvider` on a blocking pool
    /// thread so Tokio worker threads never block during OTLP drain.
    pub async fn shutdown_async(&self) -> bool {
        let provider = self.provider.clone();
        tokio::task::spawn_blocking(move || provider.shutdown().is_ok())
            .await
            .unwrap_or(false)
    }
}

fn map_sampler(sampler: ProxyOtelTracesSampler) -> Sampler {
    match sampler {
        ProxyOtelTracesSampler::AlwaysOn => Sampler::AlwaysOn,
        ProxyOtelTracesSampler::AlwaysOff => Sampler::AlwaysOff,
        ProxyOtelTracesSampler::TraceIdRatio(r) => Sampler::TraceIdRatioBased(r),
        ProxyOtelTracesSampler::ParentBasedAlwaysOn => {
            Sampler::ParentBased(Box::new(Sampler::AlwaysOn))
        }
        ProxyOtelTracesSampler::ParentBasedAlwaysOff => {
            Sampler::ParentBased(Box::new(Sampler::AlwaysOff))
        }
        ProxyOtelTracesSampler::ParentBasedTraceIdRatio(r) => {
            Sampler::ParentBased(Box::new(Sampler::TraceIdRatioBased(r)))
        }
    }
}

/// Install the OpenTelemetry `SdkTracerProvider` for `synapse-proxy`.
///
/// When `traces_endpoint` is `Some` (a full `/v1/traces` OTLP/HTTP URL),
/// attaches a `BatchSpanProcessor` exporting protobuf spans over HTTP.
pub fn install_tracer(
    traces_endpoint: Option<&str>,
    service_name: &str,
    sampler: ProxyOtelTracesSampler,
) -> anyhow::Result<ProxyTracerHandle> {
    let otlp = traces_endpoint
        .map(str::trim)
        .filter(|ep| !ep.is_empty())
        .map(|ep| {
            opentelemetry_otlp::SpanExporter::builder()
                .with_http()
                .with_endpoint(ep.to_string())
                .build()
        })
        .transpose()?;

    let mut builder = SdkTracerProvider::builder()
        .with_sampler(map_sampler(sampler))
        .with_resource(
            Resource::builder()
                .with_service_name(service_name.to_string())
                .build(),
        );
    if let Some(exporter) = otlp {
        builder = builder.with_batch_exporter(exporter);
    }
    let provider = builder.build();
    let tracer = ProxyTracer::from_provider(&provider);
    Ok(ProxyTracerHandle { provider, tracer })
}

/// Synchronous in-memory [`SpanExporter`] for deterministic proxy tests.
#[derive(Clone, Debug, Default)]
pub struct InMemoryProxySpanCollector {
    spans: Arc<parking_lot::Mutex<Vec<SpanData>>>,
}

impl InMemoryProxySpanCollector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn exported_spans(&self) -> Vec<SpanData> {
        self.spans.lock().clone()
    }

    pub fn clear(&self) {
        self.spans.lock().clear();
    }
}

impl SpanExporter for InMemoryProxySpanCollector {
    async fn export(&self, batch: Vec<SpanData>) -> opentelemetry_sdk::error::OTelSdkResult {
        self.spans.lock().extend(batch);
        Ok(())
    }
}

/// Build an in-memory [`ProxyTracer`] + [`InMemoryProxySpanCollector`] backed by
/// `SimpleSpanProcessor` so completed spans appear synchronously upon end/drop.
pub fn test_tracer() -> (ProxyTracer, InMemoryProxySpanCollector) {
    let collector = InMemoryProxySpanCollector::new();
    let provider = SdkTracerProvider::builder()
        .with_sampler(Sampler::AlwaysOn)
        .with_simple_exporter(collector.clone())
        .build();
    let tracer = ProxyTracer::from_provider(&provider);
    (tracer, collector)
}

/// Initialize the process-global `tracing` subscriber in plain-text or JSON format,
/// respecting `RUST_LOG` (default `"info"`). Safe to call multiple times (`try_init`).
pub fn init_logging(format: ProxyLogFormat) {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    match format {
        ProxyLogFormat::Text => {
            let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
        }
        ProxyLogFormat::Json => {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(filter)
                .json()
                .flatten_event(true)
                .with_current_span(true)
                .with_span_list(false)
                .try_init();
        }
    }
}

/// Build an isolated single-line JSON `tracing` subscriber writing to `writer`
/// without modifying the process-global subscriber.
pub fn build_json_subscriber_with_writer<W>(
    writer: W,
    filter_directives: &str,
) -> impl tracing::Subscriber + Send + Sync + 'static
where
    W: for<'writer> tracing_subscriber::fmt::MakeWriter<'writer> + Send + Sync + 'static,
{
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::new(filter_directives))
        .json()
        .flatten_event(true)
        .with_current_span(true)
        .with_span_list(false)
        .with_writer(writer)
        .finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_traceparent_and_tracestate_strictly_enforce_w3c_rules() {
        let (tid, sid, flags) =
            parse_traceparent(" \t00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01\t ")
                .expect("valid traceparent");
        assert_eq!(format!("{tid:032x}"), "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(format!("{sid:016x}"), "00f067aa0ba902b7");
        assert!(flags.is_sampled());

        for bad in [
            "",
            "00-00000000000000000000000000000000-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-0000000000000000-01",
            "00-4BF92F3577B34DA6A3CE929D0E0E4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00F067AA0BA902B7-01",
            "ff-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01-extra",
            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01\r\n",
        ] {
            assert!(
                parse_traceparent(bad).is_none(),
                "expected `{bad:?}` to be rejected"
            );
        }

        // Duplicate `traceparent` headers must be rejected
        let mut dup = HeaderMap::new();
        dup.append(
            TRACEPARENT_HEADER,
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        dup.append(
            TRACEPARENT_HEADER,
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-1111111111111111-01"),
        );
        assert!(W3cTraceContext::extract_from_headers(&dup).is_none());

        assert_eq!(
            sanitize_tracestate(" vendor=acme,congo=1 ").as_deref(),
            Some("vendor=acme,congo=1")
        );
        assert!(sanitize_tracestate(&"x".repeat(513)).is_none());
        assert!(sanitize_tracestate("vendor=acme\x07").is_none());
    }

    #[tokio::test]
    async fn noop_and_test_tracer_generate_nonzero_ids_and_propagate_child_headers() {
        let noop = ProxyTracer::noop();
        let (srv_noop, scope_noop) =
            start_server_span(&noop, "HTTP POST llm", &HeaderMap::new(), vec![]);
        assert_ne!(srv_noop.trace_context().trace_id, TraceId::INVALID);
        assert_ne!(srv_noop.trace_context().span_id, SpanId::INVALID);

        let mut noop_out = HeaderMap::new();
        with_proxy_trace_scope(scope_noop, async {
            let (cli_noop, cli_scope) = start_client_span("HTTP POST llm", vec![]).unwrap();
            assert_eq!(cli_noop.trace_id_hex(), srv_noop.trace_id_hex());
            assert_ne!(cli_noop.span_id_hex(), srv_noop.span_id_hex());
            with_proxy_trace_scope(cli_scope, async {
                inject_current_trace_headers(&mut noop_out);
            })
            .await;
        })
        .await;
        assert!(noop_out.contains_key(TRACEPARENT_HEADER));
    }
}
