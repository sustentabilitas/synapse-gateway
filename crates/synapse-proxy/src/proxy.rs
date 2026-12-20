//! Reverse-proxy pipeline: match (path_prefix + methods) → resolve context
//! (gate require_context) → request transforms → forward (stream/hop-by-hop/cap)
//! → response transforms → stream/replace.

use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::task::{Context as TaskContext, Poll};
use std::time::Instant;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::http::{header, HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures::Stream;
use opentelemetry::KeyValue;
use tracing::Instrument as _;

use crate::builder::{CompiledRoute, SpiffeWatcherGuard};
use crate::config::RouteAuth;
use crate::context::ContextStore;
use crate::dpop_client::DpopTokenManager;
use crate::tracing_otel::{
    inject_current_trace_headers, start_client_span, start_server_span, with_proxy_trace_scope,
    ActiveProxySpan, ProxyTracer, TRACEPARENT_HEADER, TRACESTATE_HEADER, X_TRACE_ID_HEADER,
};
use crate::transform::{ProxyRequest, ProxyResponse, TransformError};

const MAX_BODY_BYTES: usize = 64 * 1024 * 1024;
pub(crate) const MAX_LOG_FIELD_CHARS: usize = 2048;

pub const HOP_BY_HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-connection",
    "transfer-encoding",
    "upgrade",
    "te",
    "trailer",
    "host",
];

pub fn is_hop_by_hop(name: &str) -> bool {
    HOP_BY_HOP.contains(&name.to_ascii_lowercase().as_str())
}

pub(crate) fn is_probe_or_metrics_path(path: &str) -> bool {
    matches!(
        path,
        "/healthz" | "/healthz/liveness" | "/healthz/readiness" | "/readyz" | "/metrics"
    )
}

pub(crate) fn sanitize_log_field(raw: &str) -> String {
    raw.chars()
        .take(MAX_LOG_FIELD_CHARS)
        .map(|c| if c.is_control() { '?' } else { c })
        .collect()
}

#[derive(Clone)]
pub struct AppState {
    pub routes: Arc<Vec<CompiledRoute>>,
    pub context: Arc<ContextStore>,
    pub client: reqwest::Client,
    pub shutting_down: Arc<AtomicBool>,
    pub metrics: Arc<crate::metrics::Metrics>,
    pub dpop: Option<Arc<DpopTokenManager>>,
    pub spiffe_watcher: Option<Arc<SpiffeWatcherGuard>>,
    pub tracer: ProxyTracer,
    pub access_log: bool,
}

/// Longest `path_prefix` match, then narrow by `methods` (empty = any).
pub fn match_route<'a>(
    routes: &'a [CompiledRoute],
    path: &str,
    method: &str,
) -> Option<&'a CompiledRoute> {
    routes
        .iter()
        .filter(|r| path.starts_with(&r.path_prefix))
        .filter(|r| r.methods.is_empty() || r.methods.iter().any(|m| m == method))
        .max_by_key(|r| r.path_prefix.len())
}

fn err(status: StatusCode, error: &str, detail: String) -> Response {
    (
        status,
        Json(serde_json::json!({ "error": error, "detail": detail })),
    )
        .into_response()
}

fn reject_response(e: TransformError) -> Response {
    match e {
        TransformError::Reject {
            status,
            error,
            detail,
        } => err(status, &error, detail),
        TransformError::Internal(m) => err(StatusCode::INTERNAL_SERVER_ERROR, "transform_error", m),
    }
}

fn reject_status(e: &TransformError) -> u16 {
    match e {
        TransformError::Reject { status, .. } => status.as_u16(),
        TransformError::Internal(_) => 500,
    }
}

fn env_u64(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(default)
}

fn method_is_idempotent(m: &axum::http::Method) -> bool {
    matches!(
        *m,
        axum::http::Method::GET
            | axum::http::Method::HEAD
            | axum::http::Method::OPTIONS
            | axum::http::Method::TRACE
            | axum::http::Method::PUT
            | axum::http::Method::DELETE
    )
}

/// A connect error never put the request on the wire, so it is safe to retry
/// for any method (this is the common failure when an MCS/clusterset endpoint
/// churns under the upstream). Any other send error may have reached the
/// upstream, so only idempotent methods are retried.
fn send_error_is_retryable(e: &reqwest::Error, method: &axum::http::Method) -> bool {
    e.is_connect() || method_is_idempotent(method)
}

struct ProxyRequestFinalizer {
    server_span: ActiveProxySpan,
    upstream_span: Option<ActiveProxySpan>,
    req_log_span: tracing::Span,
    started: Instant,
    access_log: bool,
    method: String,
    sanitized_path: String,
    route_label: String,
    status: u16,
    trace_id_hex: String,
    finalized: bool,
}

impl ProxyRequestFinalizer {
    fn finalize(&mut self, body_error: bool) {
        if self.finalized {
            return;
        }
        self.finalized = true;
        let _enter = self.req_log_span.enter();

        if let Some(ref mut up_span) = self.upstream_span {
            if body_error {
                up_span.finish_err("upstream response stream error");
            } else if self.status >= 500 {
                up_span.finish_err(format!("HTTP {}", self.status));
            } else {
                up_span.finish_ok();
            }
        }

        self.server_span.set_attributes([
            KeyValue::new("http.response.status_code", i64::from(self.status)),
            KeyValue::new("synapse.route", self.route_label.clone()),
        ]);
        if body_error {
            self.server_span.finish_err("response body stream error");
        } else if self.status >= 500 {
            self.server_span.finish_err(format!("HTTP {}", self.status));
        } else {
            self.server_span.finish_ok();
        }

        if self.access_log {
            tracing::info!(
                target: "synapse_proxy::access",
                method = %self.method,
                path = %self.sanitized_path,
                route = %self.route_label,
                status = self.status,
                duration_ms = self.started.elapsed().as_millis() as u64,
                trace_id = %self.trace_id_hex,
                "http access"
            );
        }
    }

    fn finish_buffered(mut self, mut resp: Response) -> Response {
        self.status = resp.status().as_u16();
        if let Ok(hv) = HeaderValue::from_str(&self.trace_id_hex) {
            resp.headers_mut()
                .insert(HeaderName::from_static(X_TRACE_ID_HEADER), hv);
        }
        self.finalize(false);
        resp
    }
}

/// Streaming response body wrapper keeping the proxy's `Client` + `Server`
/// spans open until the upstream byte stream finishes or drops, then emitting
/// the metadata-only `synapse_proxy::access` log idempotently.
pub struct TracedProxyBody<S> {
    inner: S,
    finalizer: ProxyRequestFinalizer,
}

impl<S, E> Stream for TracedProxyBody<S>
where
    S: Stream<Item = Result<bytes::Bytes, E>> + Unpin,
{
    type Item = Result<bytes::Bytes, E>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let polled = {
            let _enter = this.finalizer.req_log_span.enter();
            Pin::new(&mut this.inner).poll_next(cx)
        };
        match polled {
            Poll::Ready(Some(Ok(chunk))) => Poll::Ready(Some(Ok(chunk))),
            Poll::Ready(Some(Err(e))) => {
                this.finalizer.finalize(true);
                Poll::Ready(Some(Err(e)))
            }
            Poll::Ready(None) => {
                this.finalizer.finalize(false);
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<S> Drop for TracedProxyBody<S> {
    fn drop(&mut self) {
        self.finalizer.finalize(false);
    }
}

enum ForwardResult {
    Buffered(Response),
    Streaming {
        status: StatusCode,
        headers: HeaderMap,
        upstream_resp: reqwest::Response,
        upstream_span: Option<ActiveProxySpan>,
    },
}

pub async fn handler(State(state): State<AppState>, req: Request) -> Response {
    let started = Instant::now();
    let (parts, body) = req.into_parts();
    let path = parts.uri.path().to_string();
    let method = parts.method.as_str().to_string();

    if is_probe_or_metrics_path(&path) {
        return err(
            StatusCode::NOT_FOUND,
            "no_route",
            format!("no route matches '{method} {path}'"),
        );
    }

    let sanitized_path = sanitize_log_field(&path);
    let matched_idx = state
        .routes
        .iter()
        .enumerate()
        .filter(|(_, r)| path.starts_with(&r.path_prefix))
        .filter(|(_, r)| r.methods.is_empty() || r.methods.iter().any(|m| m == &method))
        .max_by_key(|(_, r)| r.path_prefix.len())
        .map(|(idx, _)| idx);

    let (span_name, route_label) = match matched_idx {
        Some(idx) => {
            let safe_route = sanitize_log_field(&state.routes[idx].name);
            (format!("HTTP {method} {safe_route}"), safe_route)
        }
        None => (format!("HTTP {method}"), "none".to_string()),
    };

    let (server_span, server_scope) = start_server_span(
        &state.tracer,
        span_name,
        &parts.headers,
        vec![
            KeyValue::new("http.request.method", method.clone()),
            KeyValue::new("url.path", sanitized_path.clone()),
        ],
    );
    let trace_id_hex = server_span.trace_id_hex();
    let span_id_hex = server_span.span_id_hex();
    let req_log_span = tracing::info_span!(
        "proxy_request",
        trace_id = %trace_id_hex,
        span_id = %span_id_hex,
    );

    let mut finalizer = ProxyRequestFinalizer {
        server_span,
        upstream_span: None,
        req_log_span: req_log_span.clone(),
        started,
        access_log: state.access_log,
        method: method.clone(),
        sanitized_path,
        route_label: route_label.clone(),
        status: 500,
        trace_id_hex: trace_id_hex.clone(),
        finalized: false,
    };

    let Some(route_idx) = matched_idx else {
        let secs = started.elapsed().as_secs_f64();
        state.metrics.record("none", &method, 404, "no_route", secs);
        let not_found = err(
            StatusCode::NOT_FOUND,
            "no_route",
            format!("no route matches '{method} {path}'"),
        );
        return finalizer.finish_buffered(not_found);
    };

    let forward_res = with_proxy_trace_scope(
        server_scope,
        forward_matched_route(
            &state,
            route_idx,
            parts,
            body,
            started,
            &method,
            &route_label,
        )
        .instrument(req_log_span),
    )
    .await;

    match forward_res {
        ForwardResult::Buffered(resp) => finalizer.finish_buffered(resp),
        ForwardResult::Streaming {
            status,
            mut headers,
            upstream_resp,
            upstream_span,
        } => {
            finalizer.status = status.as_u16();
            finalizer.upstream_span = upstream_span;
            if let Ok(hv) = HeaderValue::from_str(&trace_id_hex) {
                headers.insert(HeaderName::from_static(X_TRACE_ID_HEADER), hv);
            }
            let mut builder = Response::builder().status(status);
            for (n, v) in headers.iter() {
                builder = builder.header(n, v);
            }
            let traced_stream = TracedProxyBody {
                inner: upstream_resp.bytes_stream(),
                finalizer,
            };
            match builder.body(Body::from_stream(traced_stream)) {
                Ok(resp) => resp,
                Err(e) => err(StatusCode::BAD_GATEWAY, "request_failed", e.to_string()),
            }
        }
    }
}

async fn forward_matched_route(
    state: &AppState,
    route_idx: usize,
    parts: axum::http::request::Parts,
    body: Body,
    started: Instant,
    method: &str,
    route_label: &str,
) -> ForwardResult {
    let route = &state.routes[route_idx];
    let path = parts.uri.path().to_string();

    let ctx = state.context.resolve();
    for key in &route.require_context {
        if !ctx.contains(key) {
            let secs = started.elapsed().as_secs_f64();
            state
                .metrics
                .record(route_label, method, 503, "context_unbound", secs);
            return ForwardResult::Buffered(err(
                StatusCode::SERVICE_UNAVAILABLE,
                "request_failed",
                "context not bound".into(),
            ));
        }
    }

    let bytes = match axum::body::to_bytes(body, MAX_BODY_BYTES).await {
        Ok(b) => b.to_vec(),
        Err(e) => {
            return ForwardResult::Buffered(err(
                StatusCode::PAYLOAD_TOO_LARGE,
                "body_too_large",
                e.to_string(),
            ))
        }
    };

    // Inbound headers minus hop-by-hop become the transform-visible header set.
    let mut headers = HeaderMap::new();
    for (n, v) in parts.headers.iter() {
        if !is_hop_by_hop(n.as_str()) {
            headers.insert(n.clone(), v.clone());
        }
    }
    let query = parts.uri.query().map(str::to_string);
    let mut preq = ProxyRequest::from_parts(parts.method.clone(), path, query, headers, bytes);

    for t in &route.request {
        if let Err(e) = t.apply(&ctx, &mut preq).await {
            let secs = started.elapsed().as_secs_f64();
            state.metrics.record(
                route_label,
                method,
                reject_status(&e),
                "transform_rejected",
                secs,
            );
            state.metrics.transform_error(route_label, "request");
            return ForwardResult::Buffered(reject_response(e));
        }
    }

    // Build the upstream URL (prefix strip + query).
    let rest = if route.strip_prefix {
        preq.path
            .strip_prefix(&route.path_prefix)
            .unwrap_or(&preq.path)
    } else {
        &preq.path
    };
    let base = route.upstream.trim_end_matches('/');
    let mut url = format!("{base}{rest}");
    if let Some(q) = preq.query.as_deref().filter(|q| !q.is_empty()) {
        url.push('?');
        url.push_str(q);
    }

    let method_val = preq.method.clone();
    let (mut out_headers, out_body) = preq.into_forward_parts();

    let dpop_auth = if route.auth == RouteAuth::Dpop {
        // Strip any untrusted caller-supplied or accidental static auth headers
        // before attaching the proxy's sender-constrained DPoP credentials.
        out_headers.remove(header::AUTHORIZATION);
        out_headers.remove("dpop");

        let Some(ref dpop_mgr) = state.dpop else {
            let secs = started.elapsed().as_secs_f64();
            state
                .metrics
                .record(route_label, method, 502, "token_exchange_failed", secs);
            state.metrics.upstream_error(route_label, "token_exchange");
            return ForwardResult::Buffered(err(
                StatusCode::BAD_GATEWAY,
                "request_failed",
                "DPoP manager is not configured".into(),
            ));
        };

        match dpop_mgr
            .get_or_exchange_token(&state.client, &ctx, &state.metrics)
            .await
        {
            Ok(token) => Some((Arc::clone(dpop_mgr), token)),
            Err(e) => {
                let secs = started.elapsed().as_secs_f64();
                state
                    .metrics
                    .record(route_label, method, 502, "token_exchange_failed", secs);
                state.metrics.upstream_error(route_label, "token_exchange");
                tracing::warn!(route = %route_label, error = %e, "DPoP token exchange failed");
                return ForwardResult::Buffered(err(
                    StatusCode::BAD_GATEWAY,
                    "request_failed",
                    e.to_string(),
                ));
            }
        }
    } else {
        None
    };

    // Transient send failures are retried with exponential backoff before
    // answering 502 request_failed; see send_error_is_retryable for what
    // qualifies. Tune via SYNAPSE_PROXY_UPSTREAM_SEND_RETRIES (default 2,
    // 0 disables) and SYNAPSE_PROXY_UPSTREAM_RETRY_BACKOFF_MS (default 200).
    let max_retries = env_u64("SYNAPSE_PROXY_UPSTREAM_SEND_RETRIES", 2);
    let backoff_ms = env_u64("SYNAPSE_PROXY_UPSTREAM_RETRY_BACKOFF_MS", 200);
    let mut retries: u64 = 0;
    let (resp, mut winning_upstream_span) = loop {
        let mut attempt_headers = out_headers.clone();
        // Strip any inbound `traceparent` / `tracestate` before injecting the
        // child `SpanKind::Client` span's W3C trace headers.
        attempt_headers.remove(TRACEPARENT_HEADER);
        attempt_headers.remove(TRACESTATE_HEADER);

        if let Some((ref dpop_mgr, ref access_token)) = dpop_auth {
            let proof = match dpop_mgr.sign_request_proof(method_val.as_str(), &url, access_token) {
                Ok(p) => p,
                Err(e) => {
                    let secs = started.elapsed().as_secs_f64();
                    state
                        .metrics
                        .record(route_label, method, 502, "token_exchange_failed", secs);
                    state.metrics.upstream_error(route_label, "dpop_proof");
                    tracing::warn!(route = %route_label, %url, error = %e, "DPoP proof signing failed");
                    return ForwardResult::Buffered(err(
                        StatusCode::BAD_GATEWAY,
                        "request_failed",
                        "DPoP proof signing failed".into(),
                    ));
                }
            };
            let auth_val = match HeaderValue::from_str(&format!("DPoP {access_token}")) {
                Ok(v) => v,
                Err(_) => {
                    let secs = started.elapsed().as_secs_f64();
                    state
                        .metrics
                        .record(route_label, method, 502, "token_exchange_failed", secs);
                    state.metrics.upstream_error(route_label, "dpop_proof");
                    return ForwardResult::Buffered(err(
                        StatusCode::BAD_GATEWAY,
                        "request_failed",
                        "invalid DPoP access token header value".into(),
                    ));
                }
            };
            let proof_val = match HeaderValue::from_str(&proof) {
                Ok(v) => v,
                Err(_) => {
                    let secs = started.elapsed().as_secs_f64();
                    state
                        .metrics
                        .record(route_label, method, 502, "token_exchange_failed", secs);
                    state.metrics.upstream_error(route_label, "dpop_proof");
                    return ForwardResult::Buffered(err(
                        StatusCode::BAD_GATEWAY,
                        "request_failed",
                        "invalid DPoP proof header value".into(),
                    ));
                }
            };
            attempt_headers.insert(header::AUTHORIZATION, auth_val);
            attempt_headers.insert(HeaderName::from_static("dpop"), proof_val);
        }

        let mut client_span_and_scope = start_client_span(
            format!("HTTP {} {}", method_val.as_str(), route_label),
            vec![
                KeyValue::new("http.request.method", method_val.as_str().to_string()),
                KeyValue::new("synapse.route", route_label.to_string()),
            ],
        );

        let upstream = match client_span_and_scope.as_ref().map(|(_, s)| s.clone()) {
            Some(client_scope) => {
                with_proxy_trace_scope(client_scope, async {
                    inject_current_trace_headers(&mut attempt_headers);
                    state
                        .client
                        .request(method_val.clone(), &url)
                        .headers(attempt_headers)
                        .body(out_body.clone())
                        .send()
                        .await
                })
                .await
            }
            None => {
                state
                    .client
                    .request(method_val.clone(), &url)
                    .headers(attempt_headers)
                    .body(out_body.clone())
                    .send()
                    .await
            }
        };

        match upstream {
            Ok(r) => {
                let mut winning_span = client_span_and_scope.map(|(s, _)| s);
                if let Some(ref mut cs) = winning_span {
                    cs.set_attribute(KeyValue::new(
                        "http.response.status_code",
                        i64::from(r.status().as_u16()),
                    ));
                }
                break (r, winning_span);
            }
            Err(e) if retries < max_retries && send_error_is_retryable(&e, &method_val) => {
                if let Some((ref mut cs, _)) = client_span_and_scope {
                    cs.finish_err(e.to_string());
                }
                retries += 1;
                let reason = if e.is_connect() { "connect" } else { "send" };
                state.metrics.upstream_retry(route_label, reason);
                tracing::warn!(route = %route_label, %url, retry = retries, error = %e, "retrying upstream send");
                tokio::time::sleep(std::time::Duration::from_millis(
                    backoff_ms.saturating_mul(1 << (retries - 1).min(8)),
                ))
                .await;
            }
            Err(e) => {
                if let Some((ref mut cs, _)) = client_span_and_scope {
                    cs.finish_err(e.to_string());
                }
                let secs = started.elapsed().as_secs_f64();
                state
                    .metrics
                    .record(route_label, method, 502, "upstream_error", secs);
                state.metrics.upstream_error(route_label, "send");
                tracing::warn!(route = %route_label, %url, attempts = retries + 1, error = %e, "upstream send failed");
                return ForwardResult::Buffered(err(
                    StatusCode::BAD_GATEWAY,
                    "request_failed",
                    e.to_string(),
                ));
            }
        }
    };

    if resp.status() == StatusCode::UNAUTHORIZED {
        if let Some((ref dpop_mgr, ref access_token)) = dpop_auth {
            dpop_mgr.invalidate_token(&ctx, access_token).await;
        }
    }

    // Response transforms (status/headers/replacement only in v1).
    let status = StatusCode::from_u16(resp.status().as_u16()).unwrap_or(StatusCode::BAD_GATEWAY);
    let mut resp_headers = HeaderMap::new();
    for (n, v) in resp.headers().iter() {
        if !is_hop_by_hop(n.as_str()) {
            resp_headers.insert(n.clone(), v.clone());
        }
    }
    let mut presp = ProxyResponse::new(status, resp_headers);
    for t in &route.response {
        if let Err(e) = t.apply(&ctx, &mut presp).await {
            if let Some(ref mut cs) = winning_upstream_span {
                cs.finish_err("response transform rejected");
            }
            let secs = started.elapsed().as_secs_f64();
            state.metrics.record(
                route_label,
                method,
                reject_status(&e),
                "transform_rejected",
                secs,
            );
            state.metrics.transform_error(route_label, "response");
            return ForwardResult::Buffered(reject_response(e));
        }
    }

    let final_status = presp.status.as_u16();
    let secs = started.elapsed().as_secs_f64();
    state
        .metrics
        .record(route_label, method, final_status, "forwarded", secs);

    if let Some(replacement) = presp.replacement() {
        if let Some(ref mut cs) = winning_upstream_span {
            if final_status >= 500 {
                cs.finish_err(format!("HTTP {final_status}"));
            } else {
                cs.finish_ok();
            }
        }
        return ForwardResult::Buffered((presp.status, Json(replacement.clone())).into_response());
    }

    ForwardResult::Streaming {
        status: presp.status,
        headers: presp.headers,
        upstream_resp: resp,
        upstream_span: winning_upstream_span,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::CompiledRoute;

    fn route(prefix: &str, methods: &[&str]) -> CompiledRoute {
        CompiledRoute {
            name: prefix.into(),
            path_prefix: prefix.into(),
            upstream: "http://u".into(),
            strip_prefix: false,
            methods: methods.iter().map(|s| s.to_string()).collect(),
            auth: RouteAuth::None,
            require_context: vec![],
            request: vec![],
            response: vec![],
        }
    }

    #[test]
    fn idempotent_methods_qualify_for_non_connect_retry() {
        use axum::http::Method;
        for m in [
            Method::GET,
            Method::HEAD,
            Method::OPTIONS,
            Method::TRACE,
            Method::PUT,
            Method::DELETE,
        ] {
            assert!(method_is_idempotent(&m), "{m} should be idempotent");
        }
        for m in [Method::POST, Method::PATCH] {
            assert!(!method_is_idempotent(&m), "{m} should not be idempotent");
        }
    }

    #[test]
    fn matches_longest_prefix_and_method() {
        let routes = vec![route("/v1", &[]), route("/v1/llm", &["POST"])];
        assert_eq!(
            match_route(&routes, "/v1/llm/x", "POST")
                .unwrap()
                .path_prefix,
            "/v1/llm"
        );
        // method mismatch on the longer route → falls back to the any-method route
        assert_eq!(
            match_route(&routes, "/v1/llm/x", "GET")
                .unwrap()
                .path_prefix,
            "/v1"
        );
        assert!(match_route(&routes, "/nope", "GET").is_none());
    }

    #[test]
    fn sanitize_log_field_replaces_control_and_ansi_escape_characters() {
        assert_eq!(
            sanitize_log_field("/v1/chat\r\n\t\x1b[31mforged"),
            "/v1/chat????[31mforged"
        );
        assert_eq!(
            sanitize_log_field("route\r\n\t\x1b[31mname"),
            "route????[31mname"
        );

        #[derive(Clone, Default)]
        struct Buf(Arc<parking_lot::Mutex<Vec<u8>>>);
        struct Guard(Arc<parking_lot::Mutex<Vec<u8>>>);
        impl std::io::Write for Guard {
            fn write(&mut self, d: &[u8]) -> std::io::Result<usize> {
                self.0.lock().extend_from_slice(d);
                Ok(d.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for Buf {
            type Writer = Guard;
            fn make_writer(&'a self) -> Self::Writer {
                Guard(Arc::clone(&self.0))
            }
        }

        let buf = Buf::default();
        let sub = crate::tracing_otel::build_json_subscriber_with_writer(buf.clone(), "info");
        tracing::subscriber::with_default(sub, || {
            let (server_span, _) =
                start_server_span(&ProxyTracer::noop(), "HTTP POST", &HeaderMap::new(), vec![]);
            let trace_id_hex = server_span.trace_id_hex();
            let span_id_hex = server_span.span_id_hex();
            let req_log_span = tracing::info_span!(
                "proxy_request",
                trace_id = %trace_id_hex,
                span_id = %span_id_hex,
            );
            let mut fin = ProxyRequestFinalizer {
                server_span,
                upstream_span: None,
                req_log_span,
                started: Instant::now(),
                access_log: true,
                method: "POST".into(),
                sanitized_path: sanitize_log_field("/v1/chat\r\n\t\x1b[31mforged"),
                route_label: sanitize_log_field("evil\r\n\t\x1b[31mroute"),
                status: 200,
                trace_id_hex,
                finalized: false,
            };
            fin.finalize(false);
        });

        let raw = String::from_utf8(buf.0.lock().clone()).unwrap();
        let v: serde_json::Value = serde_json::from_str(raw.trim()).unwrap();
        assert_eq!(v["target"], "synapse_proxy::access");
        assert_eq!(v["path"], "/v1/chat????[31mforged");
        assert_eq!(v["route"], "evil????[31mroute");
    }
}
