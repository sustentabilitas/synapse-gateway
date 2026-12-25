//! axum surface: a thin HTTP layer that delegates to the in-process `Gateway`.

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue};
use axum::response::sse::{Event, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde_json::json;
use tap::Tap;

use crate::auth::{
    auth_middleware, jwks_handler, oauth_token_handler, AuthenticatedCtx, GatewayAuth,
};
use crate::error::GatewayError;
use crate::gateway::{Gateway, GatewaySnapshot, GuardedStream, RequestCtx};
use crate::harness_planner::UhpCreateRequest;
use crate::routing::harness_jev::HarnessRoutingReport;
use crate::routing::jev_router::RoutingReport;
use crate::routing::request::ChatRequest;
use crate::routing::stream::{stream_item_to_sse_json, Accumulator, StreamItem};

#[derive(Clone)]
pub struct AppState {
    pub gateway: Arc<Gateway>,
}

pub fn router(gateway: Arc<Gateway>) -> Router {
    router_with_auth(gateway, GatewayAuth::disabled())
}

const OAUTH_TOKEN_MAX_BODY_BYTES: usize = 64 * 1024;
const MAX_MESSAGE_REQUEST_ID_BYTES: usize = 256;
const MAX_TRACE_IDENTITY_BYTES: usize = 512;

fn is_valid_request_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_MESSAGE_REQUEST_ID_BYTES
        && s.bytes().all(|b| (0x20..=0x7e).contains(&b))
}

fn sanitize_trace_identity_field(raw: Option<&str>) -> Option<&str> {
    raw.map(str::trim).filter(|s| {
        !s.is_empty() && s.len() <= MAX_TRACE_IDENTITY_BYTES && !s.chars().any(char::is_control)
    })
}

/// Request ID pre-resolved once in the outer HTTP tracing middleware so the
/// root `Server` span, `tracing` request log span, access log, and downstream
/// ledger rows all share the exact same correlation ID.
#[derive(Clone, Debug)]
pub(crate) struct PreResolvedRequestId(pub(crate) String);

/// Mutable per-request identity & route metadata populated by downstream
/// middleware/handlers and read when [`TracedResponseBody`] finalizes.
#[derive(Clone, Debug, Default)]
pub(crate) struct RequestTraceMeta {
    pub(crate) matched_path: Option<String>,
    pub(crate) tenant: Option<String>,
    pub(crate) workspace: Option<String>,
    pub(crate) agent_id: Option<String>,
}

/// Shared handle inserted into `Request::extensions` by `http_tracing_middleware`.
#[derive(Clone, Debug, Default)]
pub(crate) struct SharedRequestTraceMeta(pub(crate) Arc<parking_lot::Mutex<RequestTraceMeta>>);

impl SharedRequestTraceMeta {
    pub(crate) fn record_ctx(&self, ctx: &RequestCtx, default_tenant: &str) {
        let mut guard = self.0.lock();
        let resolved_tenant =
            sanitize_trace_identity_field(ctx.tenant.as_deref()).unwrap_or(default_tenant);
        guard.tenant = Some(resolved_tenant.to_string());
        guard.workspace =
            sanitize_trace_identity_field(ctx.workspace.as_deref()).map(str::to_string);
        guard.agent_id = sanitize_trace_identity_field(ctx.agent_id.as_deref()).map(str::to_string);
    }

    pub(crate) fn record_partial_ctx(&self, ctx: &RequestCtx) {
        let mut guard = self.0.lock();
        if let Some(t) = sanitize_trace_identity_field(ctx.tenant.as_deref()) {
            guard.tenant = Some(t.to_string());
        }
        if let Some(ws) = sanitize_trace_identity_field(ctx.workspace.as_deref()) {
            guard.workspace = Some(ws.to_string());
        }
        if let Some(aid) = sanitize_trace_identity_field(ctx.agent_id.as_deref()) {
            guard.agent_id = Some(aid.to_string());
        }
    }
}

fn pre_resolve_request_id(headers: &HeaderMap) -> String {
    headers
        .get("x-synapse-message")
        .and_then(|v| v.to_str().ok())
        .filter(|s| is_valid_request_id(s))
        .map(str::to_string)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
}

fn wrap_with_http_tracing(router: Router, gateway: Arc<Gateway>) -> Router {
    router
        .route_layer(axum::middleware::from_fn(capture_matched_path_middleware))
        .layer(axum::middleware::from_fn_with_state(
            gateway,
            http_tracing_middleware,
        ))
}

async fn capture_matched_path_middleware(
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    if let (Some(matched), Some(meta)) = (
        req.extensions().get::<axum::extract::MatchedPath>(),
        req.extensions().get::<SharedRequestTraceMeta>(),
    ) {
        meta.0.lock().matched_path = Some(matched.as_str().to_string());
    }
    next.run(req).await
}

async fn http_tracing_middleware(
    State(gateway): State<Arc<Gateway>>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    use tracing::Instrument as _;

    let raw_path = req.uri().path();
    if raw_path == "/health" || raw_path == "/metrics" {
        return next.run(req).await;
    }

    let started = std::time::Instant::now();
    let method = req.method().as_str().to_string();
    let path = raw_path.to_string();
    let request_id = pre_resolve_request_id(req.headers());
    let trace_meta = SharedRequestTraceMeta::default();

    let initial_span_name = match req.extensions().get::<axum::extract::MatchedPath>() {
        Some(matched) => format!("HTTP {} {}", method, matched.as_str()),
        None => format!("HTTP {}", method),
    };
    let initial_attrs = vec![
        opentelemetry::KeyValue::new("http.request.method", method.clone()),
        opentelemetry::KeyValue::new("url.path", path.clone()),
        opentelemetry::KeyValue::new("synapse.request_id", request_id.clone()),
    ];
    let (mut server_span, server_scope) = crate::trace_ctx::start_server_span(
        gateway.tracer(),
        initial_span_name,
        req.headers(),
        initial_attrs,
    );
    let trace_id_hex = server_span.trace_id_hex();
    let span_id_hex = server_span.span_id_hex();

    req.extensions_mut()
        .insert(PreResolvedRequestId(request_id.clone()));
    req.extensions_mut().insert(trace_meta.clone());

    let req_log_span = tracing::info_span!(
        "request",
        trace_id = %trace_id_hex,
        span_id = %span_id_hex,
        request_id = %request_id,
    );
    let response = crate::trace_ctx::with_trace_scope(
        server_scope,
        next.run(req).instrument(req_log_span.clone()),
    )
    .await;

    if let Some(ref matched) = trace_meta.0.lock().matched_path {
        server_span.update_name(format!("HTTP {} {}", method, matched));
    }

    let status = response.status().as_u16();
    let (mut parts, inner_body) = response.into_parts();
    if let Ok(hv) = HeaderValue::from_str(&trace_id_hex) {
        parts
            .headers
            .insert(crate::trace_ctx::X_TRACE_ID_HEADER, hv);
    }

    let traced_body = TracedResponseBody {
        inner: inner_body,
        span: server_span,
        req_log_span,
        started,
        access_log: gateway.access_log(),
        method,
        path,
        status,
        request_id,
        trace_id_hex,
        default_tenant: gateway.default_tenant.clone(),
        trace_meta,
        finalized: false,
    };
    Response::from_parts(parts, axum::body::Body::new(traced_body))
}

struct TracedResponseBody {
    inner: axum::body::Body,
    span: crate::trace_ctx::ActiveSpan,
    req_log_span: tracing::Span,
    started: std::time::Instant,
    access_log: bool,
    method: String,
    path: String,
    status: u16,
    request_id: String,
    trace_id_hex: String,
    default_tenant: String,
    trace_meta: SharedRequestTraceMeta,
    finalized: bool,
}

impl TracedResponseBody {
    fn finalize(&mut self, body_error: bool) {
        if self.finalized {
            return;
        }
        self.finalized = true;
        let _enter = self.req_log_span.enter();

        let meta = self.trace_meta.0.lock().clone();
        self.span.set_attribute(opentelemetry::KeyValue::new(
            "http.response.status_code",
            i64::from(self.status),
        ));
        if let Some(ref tenant) = meta.tenant {
            self.span.set_attribute(opentelemetry::KeyValue::new(
                "synapse.tenant",
                tenant.clone(),
            ));
        }
        if let Some(ref ws) = meta.workspace {
            self.span.set_attribute(opentelemetry::KeyValue::new(
                "synapse.workspace",
                ws.clone(),
            ));
        }
        if let Some(ref agent_id) = meta.agent_id {
            self.span.set_attribute(opentelemetry::KeyValue::new(
                "synapse.agent_id",
                agent_id.clone(),
            ));
        }

        if body_error {
            self.span.finish_err("response body stream error");
        } else if self.status >= 500 {
            self.span.finish_err(format!("HTTP {}", self.status));
        } else {
            self.span.finish_ok();
        }

        if self.access_log {
            let tenant = meta.tenant.as_deref().unwrap_or(&self.default_tenant);
            let agent_id = meta.agent_id.as_deref().unwrap_or("");
            tracing::info!(
                target: "synapse::access",
                method = %self.method,
                path = %self.path,
                status = self.status,
                duration_ms = self.started.elapsed().as_millis() as u64,
                request_id = %self.request_id,
                trace_id = %self.trace_id_hex,
                tenant = %tenant,
                agent_id = %agent_id,
                "http access"
            );
        }
    }
}

impl axum::body::HttpBody for TracedResponseBody {
    type Data = axum::body::Bytes;
    type Error = axum::Error;

    fn poll_frame(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<hyper::body::Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let poll = {
            let _enter = this.req_log_span.enter();
            std::pin::Pin::new(&mut this.inner).poll_frame(cx)
        };
        match poll {
            std::task::Poll::Ready(Some(Ok(frame))) => std::task::Poll::Ready(Some(Ok(frame))),
            std::task::Poll::Ready(Some(Err(err))) => {
                this.finalize(true);
                std::task::Poll::Ready(Some(Err(err)))
            }
            std::task::Poll::Ready(None) => {
                this.finalize(false);
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.inner.size_hint()
    }
}

impl Drop for TracedResponseBody {
    fn drop(&mut self) {
        self.finalize(false);
    }
}

pub fn router_with_auth(gateway: Arc<Gateway>, auth: GatewayAuth) -> Router {
    wrap_with_http_tracing(router_with_auth_inner(gateway.clone(), auth), gateway)
}

fn router_with_auth_inner(gateway: Arc<Gateway>, auth: GatewayAuth) -> Router {
    let public_and_sts = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/.well-known/jwks.json", get(jwks_handler))
        .route(
            "/oauth/token",
            post(oauth_token_handler).layer(axum::extract::DefaultBodyLimit::max(
                OAUTH_TOKEN_MAX_BODY_BYTES,
            )),
        )
        .with_state(auth.clone());

    let openai_surface = Router::new()
        .route("/v1/models", get(list_models))
        .route("/v1/harnesses", get(list_harnesses))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/responses", post(create_uhp_response))
        .route("/v1/responses/{id}", get(get_uhp_response))
        .route("/v1/embeddings", post(embeddings))
        // TypeSafe System One (Jev) passthrough: forwards `{state, questions}`
        // bodies verbatim — Jev has no OpenAI-shaped equivalent.
        .route("/typesafe/v1/systemone", post(jev_passthrough))
        .with_state(AppState {
            gateway: gateway.clone(),
        })
        .layer(axum::middleware::from_fn_with_state(
            auth.clone(),
            auth_middleware,
        ));

    // Gemini-native passthrough: `@google/generative-ai` / `@google/genai`
    // clients pointed at the gateway via GOOGLE_VERTEX_BASE_URL. The three
    // prefixes cover the SDK `apiVersion` values in use (default v1beta,
    // Vertex-style `google`, and v1).
    let gemini_surface = Router::new()
        .route("/v1beta/models/{model_action}", post(gemini_passthrough))
        .route("/v1/models/{model_action}", post(gemini_passthrough))
        .route("/google/models/{model_action}", post(gemini_passthrough))
        .with_state(AppState { gateway })
        .layer(axum::middleware::from_fn_with_state(
            auth,
            gemini_auth_middleware,
        ));

    public_and_sts.merge(openai_surface).merge(gemini_surface)
}

async fn gemini_auth_middleware(
    State(auth): State<GatewayAuth>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    match auth
        .resolve_authenticated_ctx(req.method(), req.uri(), req.headers(), req.extensions())
        .await
    {
        Ok(ctx) => {
            if let Some(meta) = req.extensions().get::<SharedRequestTraceMeta>() {
                meta.record_partial_ctx(&ctx);
            }
            req.extensions_mut().insert(AuthenticatedCtx(ctx));
            next.run(req).await
        }
        Err(err) => gemini_error(err),
    }
}

/// The API app (gateway plus public A2A routes) and, unless `shared_admin`
/// merges them into it, a separate app for the A2A admin routes.
pub fn apps(
    gateway: Arc<Gateway>,
    registry: Arc<synapse_a2a::A2aRegistry>,
    shared_admin: bool,
) -> (Router, Option<Router>) {
    apps_with_auth(gateway, registry, shared_admin, GatewayAuth::disabled())
}

/// Like [`apps`], but enforces the supplied [`GatewayAuth`] policy and mounts
/// `/oauth/token` + `/.well-known/jwks.json`.
pub fn apps_with_auth(
    gateway: Arc<Gateway>,
    registry: Arc<synapse_a2a::A2aRegistry>,
    shared_admin: bool,
    auth: GatewayAuth,
) -> (Router, Option<Router>) {
    apps_with_registries(
        gateway,
        registry,
        Arc::new(synapse_mcp::McpRegistry::new()),
        shared_admin,
        auth,
    )
}

/// Like [`apps_with_auth`], mounting governed A2A discovery + proxy routes,
/// governed MCP catalog (`GET /mcp/servers`) + `/mcp/{server}` routes, and
/// both `/internal/a2a/agents` and `/internal/mcp/servers` admin routes.
pub fn apps_with_registries(
    gateway: Arc<Gateway>,
    a2a_registry: Arc<synapse_a2a::A2aRegistry>,
    mcp_registry: Arc<synapse_mcp::McpRegistry>,
    shared_admin: bool,
    auth: GatewayAuth,
) -> (Router, Option<Router>) {
    apps_with_reload(
        gateway,
        a2a_registry,
        mcp_registry,
        None,
        shared_admin,
        auth,
    )
}

/// Like [`apps_with_registries`], additionally mounting `/internal/reload` and
/// `/internal/reload/status` on the admin surface when `reload` is `Some`.
pub fn apps_with_reload(
    gateway: Arc<Gateway>,
    a2a_registry: Arc<synapse_a2a::A2aRegistry>,
    mcp_registry: Arc<synapse_mcp::McpRegistry>,
    reload: Option<Arc<crate::reload::ReloadCoordinator>>,
    shared_admin: bool,
    auth: GatewayAuth,
) -> (Router, Option<Router>) {
    // Task 12 (spec §5.2/§5.14): the served card's push-notification and
    // state-transition-history capabilities are declared `true` only under
    // `TasksMode::Broker`, where the gateway itself is the endpoint the
    // card describes and genuinely provides both — never under `Mirror` or
    // `Disabled`, where Synapse provides neither and the upstream card's
    // own declaration passes through untouched.
    let declare_task_capabilities = gateway
        .task_broker
        .as_ref()
        .is_some_and(|broker| broker.mode() == crate::tasks::TasksMode::Broker);
    let a2a_discovery = synapse_a2a::a2a_public_router_with_options(
        a2a_registry.clone(),
        synapse_a2a::A2aPublicOptions {
            rewrite_urls: true,
            public_base_url: auth.public_url().map(str::to_string),
            default_https: false,
            declare_task_capabilities,
        },
    )
    .layer(axum::middleware::from_fn_with_state(
        gateway.clone(),
        crate::a2a_proxy::a2a_discovery_rbac_middleware,
    ));

    let agent_and_mcp_surface = a2a_discovery
        .merge(crate::a2a_proxy::a2a_proxy_router(
            gateway.clone(),
            a2a_registry.clone(),
        ))
        .merge(crate::mcp_gateway::mcp_public_and_proxy_router(
            gateway.clone(),
            mcp_registry.clone(),
            auth.public_url().map(str::to_string),
        ))
        .layer(axum::middleware::from_fn_with_state(
            auth.clone(),
            auth_middleware,
        ));

    let base_api =
        router_with_auth_inner(gateway.clone(), auth.clone()).merge(agent_and_mcp_surface);
    let mut admin = synapse_a2a::a2a_admin_router(a2a_registry)
        .merge(synapse_mcp::mcp_admin_router(mcp_registry));
    if let Some(coordinator) = reload {
        admin = admin.merge(crate::reload::reload_admin_router(coordinator));
    }
    // Task 15 (spec §5.5): the approve/reject admin routes, mounted only
    // when a task broker exists — under `TasksMode::Disabled` (no store,
    // no broker) these routes do not exist at all, the same zero-change
    // guarantee every other task-aware surface in this crate keeps.
    // Reachable at all, with any approval gate configured, only through
    // `shared_admin` (`SYNAPSE_ADMIN_ADDR=shared`) — enforced at boot by
    // `guard::validate::validate_approval_gate_requires_shared_admin`, not
    // by anything here.
    if let Some(broker) = gateway.task_broker.clone() {
        admin = admin.merge(crate::tasks::admin::tasks_admin_router(
            broker,
            gateway.clone(),
        ));
    }
    if shared_admin {
        let protected_admin =
            admin.layer(axum::middleware::from_fn_with_state(auth, auth_middleware));
        (
            wrap_with_http_tracing(base_api.merge(protected_admin), gateway),
            None,
        )
    } else {
        let traced_api = wrap_with_http_tracing(base_api, gateway.clone());
        let traced_admin = wrap_with_http_tracing(admin, gateway);
        (traced_api, Some(traced_admin))
    }
}

/// Resolve `RequestCtx` + `request_id` from `extensions` and `headers`, reusing
/// [`PreResolvedRequestId`] when present and recording `(tenant, workspace, agent_id)`
/// into [`SharedRequestTraceMeta`] for the root `Server` span and access log.
pub(crate) fn stamped_ctx_from_extensions(
    extensions: &axum::http::Extensions,
    headers: &HeaderMap,
    default_tenant: &str,
) -> (RequestCtx, String) {
    let ctx = match extensions.get::<AuthenticatedCtx>() {
        Some(AuthenticatedCtx(ctx)) => ctx.clone(),
        None => crate::auth::legacy_request_ctx(headers),
    };
    let request_id = ctx
        .request_id
        .as_deref()
        .filter(|s| is_valid_request_id(s))
        .map(str::to_string)
        .or_else(|| {
            extensions
                .get::<PreResolvedRequestId>()
                .map(|p| p.0.clone())
        })
        .or_else(|| {
            ctx.message
                .as_deref()
                .filter(|s| is_valid_request_id(s))
                .map(str::to_string)
        })
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
    let stamped = RequestCtx {
        request_id: Some(request_id.clone()),
        ..ctx
    };
    if let Some(meta) = extensions.get::<SharedRequestTraceMeta>() {
        meta.record_ctx(&stamped, default_tenant);
    }
    (stamped, request_id)
}

async fn list_models(
    State(st): State<AppState>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
) -> impl IntoResponse {
    let _ = stamped_ctx_from_extensions(&extensions, &headers, &st.gateway.default_tenant);
    let data = st
        .gateway
        .model_aliases()
        .into_iter()
        .map(|id| json!({ "id": id, "object": "model", "owned_by": "synapse" }))
        .collect::<Vec<_>>();
    Json(json!({ "object": "list", "data": data }))
}

async fn list_harnesses(
    State(st): State<AppState>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
) -> impl IntoResponse {
    let _ = stamped_ctx_from_extensions(&extensions, &headers, &st.gateway.default_tenant);
    let snap = st.gateway.snapshot();
    let data = snap
        .harnesses
        .harnesses()
        .iter()
        .map(|(id, cfg)| {
            json!({
                "id": id,
                "object": "harness",
                "name": cfg.name,
                "base": cfg.base,
                "route": cfg.route,
            })
        })
        .collect::<Vec<_>>();
    Json(json!({ "object": "list", "data": data }))
}

#[allow(clippy::too_many_arguments)]
async fn evaluate_model_extension(
    gateway: &Gateway,
    snap: &GatewaySnapshot,
    ctx: RequestCtx,
    request_id: &str,
    operation: &str,
    path: &str,
    route: Option<String>,
    headers: &HeaderMap,
    extensions: &axum::http::Extensions,
) -> Result<RequestCtx, GatewayError> {
    use crate::extensions::{
        ExtensionRequest, ExtensionSurface, ExtensionTarget, ExtensionVerdict,
    };
    if !snap.extensions.is_active_for(ExtensionSurface::Model) {
        return Ok(ctx);
    }
    let ext_req = ExtensionRequest {
        request_id,
        surface: ExtensionSurface::Model,
        operation,
        method: "POST",
        path,
        default_tenant: &gateway.default_tenant,
        target: ExtensionTarget {
            route,
            ..Default::default()
        },
        inbound_headers: headers,
    };
    match snap
        .extensions
        .evaluate(ctx, &ext_req, &gateway.metrics)
        .await
    {
        ExtensionVerdict::Allow(mut updated) => {
            updated.request_id = Some(request_id.to_string());
            if let Some(meta) = extensions.get::<SharedRequestTraceMeta>() {
                meta.record_ctx(&updated, &gateway.default_tenant);
            }
            Ok(updated)
        }
        ExtensionVerdict::Deny { reason, .. } => Err(GatewayError::Forbidden(reason)),
        ExtensionVerdict::Unavailable { extension } => {
            Err(GatewayError::ExtensionUnavailable { extension })
        }
    }
}

async fn create_uhp_response(
    State(st): State<AppState>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
    Json(req): Json<UhpCreateRequest>,
) -> Result<Response, GatewayError> {
    let snap = st.gateway.snapshot();
    let (ctx, request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &st.gateway.default_tenant);
    let target_route = req
        .harness_id()
        .map(str::to_string)
        .or_else(|| req.model.clone());
    let ctx = evaluate_model_extension(
        &st.gateway,
        &snap,
        ctx,
        &request_id,
        "uhp_responses",
        "/v1/responses",
        target_route,
        &headers,
        &extensions,
    )
    .await?;
    let (body, routing) = st
        .gateway
        .uhp_response_with_snapshot(&snap, req, &ctx)
        .await?;
    Ok(with_harness_routing_headers(
        Json(body).into_response(),
        &routing,
    ))
}

async fn get_uhp_response(
    State(st): State<AppState>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> Result<Response, GatewayError> {
    st.gateway
        .get_uhp_response(&id)
        .map(|body| Json(body).into_response())
        .ok_or(GatewayError::UnknownModel(id))
}

fn with_harness_routing_headers(response: Response, routing: &HarnessRoutingReport) -> Response {
    routing
        .headers()
        .into_iter()
        .filter_map(|(name, value)| HeaderValue::from_str(&value).ok().map(|v| (name, v)))
        .fold(response, |r, (name, v)| {
            r.tap_mut(|r| {
                r.headers_mut().insert(name, v);
            })
        })
}

async fn chat_completions(
    State(st): State<AppState>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
    Json(req): Json<ChatRequest>,
) -> Result<Response, GatewayError> {
    // Prefer an explicit message id for correlation when the client stamps
    // x-synapse-message; otherwise mint a UUID shared by ledger + response body.
    let snap = st.gateway.snapshot();
    let (ctx, request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &st.gateway.default_tenant);
    let ctx = evaluate_model_extension(
        &st.gateway,
        &snap,
        ctx,
        &request_id,
        "chat_completions",
        "/v1/chat/completions",
        Some(req.model.clone()),
        &headers,
        &extensions,
    )
    .await?;

    if req.stream == Some(true) {
        let stream = st
            .gateway
            .chat_stream_with_snapshot(&snap, req, &ctx)
            .await?;
        let routing = stream.routing().clone();
        return Ok(with_routing_headers(
            Sse::new(sse_body(stream, request_id)).into_response(),
            &routing,
        ));
    }

    let (outcome, routing) = st
        .gateway
        .chat_routed_with_snapshot(&snap, req, &ctx)
        .await?;
    let response = match outcome {
        crate::gateway::ChatOutcome::Plain(completion) => {
            Json(openai_json(&completion, &request_id)).into_response()
        }
        crate::gateway::ChatOutcome::Hybrid(h) => {
            Json(hybrid_json(&h, &request_id)).into_response()
        }
    };
    Ok(with_routing_headers(response, &routing))
}

/// Values that are not valid header text (e.g. non-ASCII tier names) are
/// skipped rather than failing the response.
fn with_routing_headers(response: Response, routing: &RoutingReport) -> Response {
    routing
        .headers()
        .into_iter()
        .filter_map(|(name, value)| HeaderValue::from_str(&value).ok().map(|v| (name, v)))
        .fold(response, |r, (name, v)| {
            r.tap_mut(|r| {
                r.headers_mut().insert(name, v);
            })
        })
}

async fn embeddings(
    State(st): State<AppState>,
    extensions: axum::http::Extensions,
    headers: HeaderMap,
    Json(req): Json<crate::embeddings::EmbeddingRequest>,
) -> Result<Response, GatewayError> {
    let snap = st.gateway.snapshot();
    let (ctx, request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &st.gateway.default_tenant);
    let ctx = evaluate_model_extension(
        &st.gateway,
        &snap,
        ctx,
        &request_id,
        "embeddings",
        "/v1/embeddings",
        Some(req.model.clone()),
        &headers,
        &extensions,
    )
    .await?;
    let (resp, decision) = st
        .gateway
        .embed_routed_with_snapshot(&snap, req, ctx)
        .await?;
    Ok(with_guard_header(Json(resp).into_response(), &decision))
}

/// Adds `x-synapse-guard: masked` when the screen rewrote the request.
fn with_guard_header(mut resp: Response, d: &crate::guard::GuardDecision) -> Response {
    if d.masked {
        resp.headers_mut()
            .insert("x-synapse-guard", HeaderValue::from_static("masked"));
    }
    resp
}

/// Gemini-native passthrough (`POST .../models/{model}:{action}`). The
/// gateway's own errors use Google's error shape; upstream responses pass
/// through unchanged.
async fn gemini_passthrough(
    state: State<AppState>,
    extensions: axum::http::Extensions,
    uri: axum::http::Uri,
    model_action: axum::extract::Path<String>,
    query: axum::extract::RawQuery,
    headers: HeaderMap,
    body: Result<Json<serde_json::Value>, axum::extract::rejection::JsonRejection>,
) -> Response {
    let body = match body {
        Ok(body) => body,
        Err(rejection) => return gemini_error(GatewayError::BadRequest(rejection.body_text())),
    };
    forward_gemini(state, extensions, uri, model_action, query, headers, body)
        .await
        .unwrap_or_else(gemini_error)
}

fn gemini_error(e: GatewayError) -> Response {
    let status = e.status();
    let www_authenticate = match &e {
        GatewayError::Unauthorized {
            www_authenticate, ..
        } if !www_authenticate.is_empty() => Some(*www_authenticate),
        _ => None,
    };
    let rate_limit_headers = match &e {
        GatewayError::RateLimited {
            policy,
            retry_after_secs,
            ..
        } => Some((policy.clone(), (*retry_after_secs).max(1))),
        _ => None,
    };
    let (reason, metadata, message) = match &e {
        GatewayError::ContentBlocked {
            policy,
            scanners,
            patterns,
        } => (
            "CONTENT_BLOCKED".to_string(),
            json!({
                "policy": policy,
                "scanners": scanners.join(","),
                "patterns": patterns.join(","),
            }),
            format!(
                "Request blocked by content policy '{policy}' (scanners: {})",
                scanners.join(", ")
            ),
        ),
        GatewayError::UnknownModel(model) => (
            "UNKNOWN_MODEL".to_string(),
            json!({ "model": model }),
            e.to_string(),
        ),
        GatewayError::AllLegsFailed { route, failures } => (
            "ALL_LEGS_FAILED".to_string(),
            json!({
                "route": route,
                "legs_attempted": failures.len().to_string(),
            }),
            e.to_string(),
        ),
        GatewayError::RateLimited {
            policy,
            dimension,
            retry_after_secs,
            ..
        } => (
            e.code().to_ascii_uppercase(),
            json!({
                "policy": policy,
                "dimension": dimension,
                "retry_after_secs": (*retry_after_secs).max(1).to_string(),
            }),
            e.to_string(),
        ),
        other => (
            other.code().to_ascii_uppercase(),
            json!({}),
            other.to_string(),
        ),
    };
    let body = json!({ "error": {
        "code": status.as_u16(),
        "status": google_status(status),
        "message": message,
        "details": [{
            "@type": "type.googleapis.com/google.rpc.ErrorInfo",
            "reason": reason,
            "domain": "synapse-gateway",
            "metadata": metadata,
        }],
    }});
    let mut resp = (status, Json(body)).into_response();
    if let Some(www) = www_authenticate {
        resp.headers_mut().insert(
            axum::http::header::WWW_AUTHENTICATE,
            HeaderValue::from_static(www),
        );
    }
    if let Some((policy, retry_after)) = rate_limit_headers {
        if let Ok(val) = HeaderValue::from_str(&retry_after.to_string()) {
            resp.headers_mut()
                .insert(axum::http::header::RETRY_AFTER, val);
        }
        if let Ok(val) = HeaderValue::from_str(&policy) {
            resp.headers_mut().insert("x-synapse-quota-policy", val);
        }
    }
    resp
}

fn google_status(status: axum::http::StatusCode) -> &'static str {
    match status.as_u16() {
        400 => "INVALID_ARGUMENT",
        401 => "UNAUTHENTICATED",
        403 => "PERMISSION_DENIED",
        404 => "NOT_FOUND",
        429 => "RESOURCE_EXHAUSTED",
        503 => "UNAVAILABLE",
        504 => "DEADLINE_EXCEEDED",
        _ => "INTERNAL",
    }
}

/// Passthrough actions that send no content upstream to a model and are
/// forwarded unscanned. Every other action is guarded.
const NON_CONTENT_ACTIONS: &[&str] = &["countTokens", "computeTokens"];

/// Passthrough actions whose body is a Gemini request read by
/// `gemini_leaves`. Any other guarded action scans every string in its body.
const GEMINI_BODY_ACTIONS: &[&str] = &[
    "generateContent",
    "streamGenerateContent",
    "embedContent",
    "batchEmbedContents",
];

/// Rejects a path model outside `[A-Za-z0-9._-]+` or an action outside
/// `[A-Za-z]+`, so neither can change the upstream URL's path or query.
fn check_model_action(model: &str, action: &str) -> Result<(), GatewayError> {
    let model_ok = !model.is_empty()
        && model
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'));
    let action_ok = !action.is_empty() && action.chars().all(|c| c.is_ascii_alphabetic());
    if model_ok && action_ok {
        Ok(())
    } else {
        Err(GatewayError::BadRequest(format!(
            "invalid model or action in models/{model}:{action}"
        )))
    }
}

/// Forwards the request to Vertex via the native provider and meters usage
/// from the response's `usageMetadata`. Generation actions walk consecutive
/// Vertex legs from `routes.toml` on 429/5xx (see
/// `RouteTable::vertex_fallback_chain`); other actions are a single forward.
async fn forward_gemini(
    State(st): State<AppState>,
    extensions: axum::http::Extensions,
    uri: axum::http::Uri,
    axum::extract::Path(model_action): axum::extract::Path<String>,
    axum::extract::RawQuery(query): axum::extract::RawQuery,
    headers: HeaderMap,
    Json(mut body): Json<serde_json::Value>,
) -> Result<Response, GatewayError> {
    let (model, action) = model_action.rsplit_once(':').ok_or_else(|| {
        GatewayError::BadRequest(format!(
            "expected models/{{model}}:{{action}}, got '{model_action}'"
        ))
    })?;
    check_model_action(model, action)?;
    let alt_sse = query.as_deref().is_some_and(|q| q.contains("alt=sse"));
    let streaming = action == "streamGenerateContent";
    let metered = action == "generateContent" || streaming;

    let snap = st.gateway.snapshot();
    let chain = snap.routes.vertex_fallback_chain(model);
    let (ctx, request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &st.gateway.default_tenant);
    let route_name = chain.route.as_deref().unwrap_or(model);
    let ctx = evaluate_model_extension(
        &st.gateway,
        &snap,
        ctx,
        &request_id,
        action,
        uri.path(),
        Some(route_name.to_string()),
        &headers,
        &extensions,
    )
    .await?;

    let provider = st
        .gateway
        .vertex_native
        .as_ref()
        .ok_or_else(|| {
            GatewayError::BadRequest("gemini passthrough requires the native vertex lane".into())
        })?
        .clone();

    if chain.route.is_none()
        && st.gateway.passthrough_models == crate::config::PassthroughModels::Routed
    {
        return Err(GatewayError::UnknownModel(model.to_string()));
    }
    let Some(first_leg) = chain.legs.first().cloned() else {
        return Err(GatewayError::BadRequest(format!(
            "route '{model}' has no leading vertex legs for the gemini passthrough"
        )));
    };

    let estimated_input_tokens = estimate_json_body_tokens(&body);
    let mut quota_lease = st.gateway.quota_tracker.acquire_observed(
        &snap.quota_policy,
        &crate::quotas::QuotaCheck {
            surface: crate::quotas::QuotaSurface::Model,
            default_tenant: &st.gateway.default_tenant,
            ctx: &ctx,
            target: crate::quotas::QuotaTarget {
                route: Some(model),
                ..Default::default()
            },
            estimated_input_tokens,
        },
        &st.gateway.metrics,
    )?;

    let decision = if NON_CONTENT_ACTIONS.contains(&action) {
        crate::guard::GuardDecision::default()
    } else {
        screen_gemini(
            &st,
            &snap,
            model,
            route_name,
            action,
            &mut body,
            &ctx,
            &request_id,
            &mut quota_lease,
        )
        .await?
    };

    // Non-generation actions: pure single forward, no chain / metering.
    if !metered {
        let resp = provider
            .passthrough_request(
                &first_leg.model,
                action,
                false,
                body,
                first_leg.region.as_deref(),
            )
            .await?;
        let status = resp.status();
        st.gateway
            .metrics
            .passthrough("vertex", &first_leg.model, action, status.is_success());
        let bytes = resp.bytes().await.map_err(|e| GatewayError::Upstream {
            status: 502,
            body: e.to_string(),
        })?;
        if status.is_success() {
            quota_lease.record_usage(0, 0.0);
        }
        return passthrough_response(status.as_u16(), "application/json", bytes)
            .map(|r| with_guard_header(r, &decision));
    }

    forward_gemini_legs(
        &st,
        &snap,
        &ctx,
        provider,
        chain,
        action,
        streaming,
        alt_sse,
        body,
        quota_lease,
    )
    .await
    .map(|r| with_guard_header(r, &decision))
}

/// Screens a Gemini passthrough body under every policy of the routes that
/// list `model` (see `RouteTable::passthrough_policies`), in place. The
/// request is masked when any policy masked it.
#[allow(clippy::too_many_arguments)]
async fn screen_gemini(
    st: &AppState,
    snap: &GatewaySnapshot,
    model: &str,
    route: &str,
    action: &str,
    body: &mut serde_json::Value,
    ctx: &RequestCtx,
    request_id: &str,
    quota_lease: &mut crate::quotas::QuotaLease,
) -> Result<crate::guard::GuardDecision, GatewayError> {
    let mut decision = crate::guard::GuardDecision::default();
    for policy in snap.routes.passthrough_policies(model) {
        let leaves = if GEMINI_BODY_ACTIONS.contains(&action) {
            crate::guard::leaves::gemini_leaves(body)
        } else {
            crate::guard::leaves::body_leaves(body)
        };
        let d = st
            .gateway
            .guard_lane(
                snap,
                route,
                Some(policy),
                crate::guard::GuardLane::Passthrough,
                leaves,
                ctx,
                request_id,
                Some(&mut *quota_lease),
            )
            .await?;
        decision.masked |= d.masked;
    }
    Ok(decision)
}

#[allow(clippy::too_many_arguments)]
async fn forward_gemini_legs(
    st: &AppState,
    snap: &GatewaySnapshot,
    ctx: &RequestCtx,
    provider: Arc<crate::vertex_native::VertexNativeProvider>,
    chain: crate::routing::table::VertexPassthroughChain,
    action: &str,
    streaming: bool,
    alt_sse: bool,
    body: serde_json::Value,
    quota_lease: crate::quotas::QuotaLease,
) -> Result<Response, GatewayError> {
    use axum::body::Body;
    use axum::http::{header, StatusCode};

    let route_alias = chain.route.as_deref();
    let req_model_attr = route_alias
        .or_else(|| chain.legs.first().map(|l| l.model.as_str()))
        .unwrap_or("unknown")
        .to_string();
    let (mut chat_span, chat_scope) = crate::trace_ctx::start_span_or_child(
        st.gateway.tracer(),
        "gen_ai.chat",
        opentelemetry::trace::SpanKind::Client,
        vec![
            opentelemetry::KeyValue::new("gen_ai.operation.name", "chat"),
            opentelemetry::KeyValue::new("gen_ai.system", "vertexai"),
            opentelemetry::KeyValue::new("gen_ai.request.model", req_model_attr.clone()),
            opentelemetry::KeyValue::new("synapse.route", req_model_attr),
            opentelemetry::KeyValue::new("synapse.lane", "passthrough"),
            opentelemetry::KeyValue::new("synapse.tenant", st.gateway.tenant_of(ctx).to_string()),
            opentelemetry::KeyValue::new("synapse.stream", streaming && alt_sse),
        ],
    );
    let mut prev_model: Option<String> = None;
    let mut last_failure: Option<(u16, axum::body::Bytes)> = None;

    for (i, leg) in chain.legs.iter().enumerate() {
        if let Some(from) = prev_model.take() {
            st.gateway.metrics.passthrough_fallback(&from, &leg.model);
        }

        let attempt = crate::trace_ctx::with_trace_scope(
            chat_scope.clone(),
            provider.passthrough_request(
                &leg.model,
                action,
                alt_sse && streaming,
                body.clone(),
                leg.region.as_deref(),
            ),
        )
        .await;

        let resp = match attempt {
            Ok(r) => r,
            Err(e) => {
                meter_passthrough_error(&st.gateway, snap, ctx, &leg.model, route_alias);
                st.gateway
                    .metrics
                    .passthrough("vertex", &leg.model, action, false);
                if i + 1 < chain.legs.len() {
                    let next = &chain.legs[i + 1];
                    tracing::warn!(
                        target: "synapse::routing",
                        lane = "passthrough",
                        route = route_alias.unwrap_or(&leg.model),
                        from_provider = "vertex",
                        from_model = %leg.model,
                        to_provider = "vertex",
                        to_model = %next.model,
                        reason = "error",
                        "leg failed; falling back to next leg"
                    );
                    prev_model = Some(leg.model.clone());
                    continue;
                }
                chat_span.set_attribute(opentelemetry::KeyValue::new(
                    "synapse.legs_attempted",
                    i64::try_from(i + 1).unwrap_or(1),
                ));
                chat_span.finish_err(e.to_string());
                return Err(e);
            }
        };

        let status = resp.status();
        st.gateway
            .metrics
            .passthrough("vertex", &leg.model, action, status.is_success());

        if status.is_success() {
            chat_span.set_attributes([
                opentelemetry::KeyValue::new("gen_ai.response.model", leg.model.clone()),
                opentelemetry::KeyValue::new(
                    "synapse.legs_attempted",
                    i64::try_from(i + 1).unwrap_or(1),
                ),
            ]);
            let mut guard = PassthroughUsageGuard::new(
                &st.gateway,
                snap,
                ctx,
                &leg.model,
                route_alias,
                "vertex",
                "chat",
            )
            .with_quota_lease(quota_lease)
            .with_span(chat_span);
            if streaming && alt_sse {
                let content_type = resp
                    .headers()
                    .get(header::CONTENT_TYPE)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("text/event-stream")
                    .to_string();
                let metered_stream = MeteredSseStream {
                    inner: resp.bytes_stream(),
                    guard,
                    line_buf: String::new(),
                };
                let response = Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, content_type)
                    .body(Body::from_stream(metered_stream))
                    .map_err(|e| GatewayError::Upstream {
                        status: 502,
                        body: e.to_string(),
                    })?;
                return Ok(with_passthrough_leg_headers(response, i + 1, true));
            }

            let bytes = resp.bytes().await.map_err(|e| {
                guard.status = "error";
                GatewayError::Upstream {
                    status: 502,
                    body: e.to_string(),
                }
            })?;
            guard.completed = true;
            if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) {
                guard.observe_usage_metadata(&value);
            }
            guard.finish();
            return passthrough_response(status.as_u16(), "application/json", bytes)
                .map(|r| with_passthrough_leg_headers(r, i + 1, true));
        }

        let bytes = resp.bytes().await.unwrap_or_default();
        meter_passthrough_error(&st.gateway, snap, ctx, &leg.model, route_alias);

        if passthrough_status_retryable(status) && i + 1 < chain.legs.len() {
            let next = &chain.legs[i + 1];
            tracing::warn!(
                target: "synapse::routing",
                lane = "passthrough",
                route = route_alias.unwrap_or(&leg.model),
                from_provider = "vertex",
                from_model = %leg.model,
                to_provider = "vertex",
                to_model = %next.model,
                status = status.as_u16(),
                "leg failed; falling back to next leg"
            );
            prev_model = Some(leg.model.clone());
            last_failure = Some((status.as_u16(), bytes));
            continue;
        }
        chat_span.set_attributes([
            opentelemetry::KeyValue::new("gen_ai.response.model", leg.model.clone()),
            opentelemetry::KeyValue::new(
                "synapse.legs_attempted",
                i64::try_from(i + 1).unwrap_or(1),
            ),
        ]);
        chat_span.finish_err(format!("upstream HTTP {}", status.as_u16()));
        return passthrough_response(status.as_u16(), "application/json", bytes)
            .map(|r| with_passthrough_leg_headers(r, i + 1, false));
    }

    if let Some((code, bytes)) = last_failure {
        chat_span.set_attribute(opentelemetry::KeyValue::new(
            "synapse.legs_attempted",
            i64::try_from(chain.legs.len()).unwrap_or(0),
        ));
        chat_span.finish_err(format!("upstream HTTP {code}"));
        return passthrough_response(code, "application/json", bytes)
            .map(|r| with_passthrough_leg_headers(r, chain.legs.len(), false));
    }
    chat_span.finish_err("empty vertex fallback chain");
    Err(GatewayError::Upstream {
        status: 502,
        body: "gemini passthrough: empty vertex fallback chain".into(),
    })
}

/// Stamps `x-synapse-legs-attempted` and `x-synapse-routing-degraded` when a
/// multi-leg passthrough chain advanced past the primary leg.
fn with_passthrough_leg_headers(
    mut resp: Response,
    legs_attempted: usize,
    succeeded: bool,
) -> Response {
    if legs_attempted > 1 {
        if let Ok(val) = HeaderValue::from_str(&legs_attempted.to_string()) {
            resp.headers_mut().insert("x-synapse-legs-attempted", val);
        }
        let degraded = if succeeded {
            "leg_escalation"
        } else {
            "all_legs_failed"
        };
        resp.headers_mut().insert(
            "x-synapse-routing-degraded",
            HeaderValue::from_static(degraded),
        );
    }
    resp
}

/// TypeSafe System One (Jev) passthrough (`POST /typesafe/v1/systemone`):
/// forwards the `{state, questions}` body verbatim to TypeSafe's API,
/// re-authenticated with the gateway's own key, and meters from the response's
/// `usage`. Jev answers typed questions with structured decisions and has no
/// chat surface, so — unlike the Gemini passthrough — there is no fallback
/// chain and no SSE variant; upstream statuses and error bodies pass through
/// untranslated.
async fn jev_passthrough(
    State(st): State<AppState>,
    extensions: axum::http::Extensions,
    mut headers: HeaderMap,
    Json(mut body): Json<serde_json::Value>,
) -> Result<Response, GatewayError> {
    if !body.is_object() {
        return Err(GatewayError::BadRequest(
            "expected a JSON object body".into(),
        ));
    }
    if body.get("model").is_none() {
        body["model"] = serde_json::Value::from(crate::jev_native::DEFAULT_MODEL);
    }
    let model = body["model"]
        .as_str()
        .unwrap_or(crate::jev_native::DEFAULT_MODEL)
        .to_string();
    let snap = st.gateway.snapshot();
    let (ctx, request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &st.gateway.default_tenant);
    let ctx = evaluate_model_extension(
        &st.gateway,
        &snap,
        ctx,
        &request_id,
        "jev_passthrough",
        "/typesafe/v1/systemone",
        Some(model.clone()),
        &headers,
        &extensions,
    )
    .await?;
    // Strip any inbound W3C trace headers so downstream passthrough injection
    // always uses the gateway's active child span context.
    headers.remove(crate::trace_ctx::TRACEPARENT_HEADER);
    headers.remove(crate::trace_ctx::TRACESTATE_HEADER);
    let provider = st
        .gateway
        .jev_native
        .as_ref()
        .ok_or_else(|| {
            GatewayError::BadRequest(
                "jev passthrough requires TYPESAFE_API_KEY to be configured".into(),
            )
        })?
        .clone();
    let mut quota_lease = st.gateway.quota_tracker.acquire_observed(
        &snap.quota_policy,
        &crate::quotas::QuotaCheck {
            surface: crate::quotas::QuotaSurface::Model,
            default_tenant: &st.gateway.default_tenant,
            ctx: &ctx,
            target: crate::quotas::QuotaTarget {
                route: Some("typesafe"),
                ..Default::default()
            },
            estimated_input_tokens: 0,
        },
        &st.gateway.metrics,
    )?;
    let decision = st
        .gateway
        .guard_lane(
            &snap,
            &model,
            None,
            crate::guard::GuardLane::Jev,
            crate::guard::leaves::jev_leaves(&mut body),
            &ctx,
            &request_id,
            Some(&mut quota_lease),
        )
        .await?;
    forward_jev(&st, &snap, &ctx, provider, &model, body, quota_lease)
        .await
        .map(|r| with_guard_header(r, &decision))
}

async fn forward_jev(
    st: &AppState,
    snap: &GatewaySnapshot,
    ctx: &RequestCtx,
    provider: Arc<crate::jev_native::JevNativeProvider>,
    model: &str,
    body: serde_json::Value,
    quota_lease: crate::quotas::QuotaLease,
) -> Result<Response, GatewayError> {
    let (jev_span, jev_scope) = crate::trace_ctx::start_span_or_child(
        st.gateway.tracer(),
        "synapse.router.jev",
        opentelemetry::trace::SpanKind::Client,
        vec![
            opentelemetry::KeyValue::new("synapse.route", model.to_string()),
            opentelemetry::KeyValue::new("synapse.tenant", st.gateway.tenant_of(ctx).to_string()),
        ],
    );
    let mut guard =
        PassthroughUsageGuard::new(&st.gateway, snap, ctx, model, None, "typesafe", "systemone")
            .with_quota_lease(quota_lease)
            .with_span(jev_span);

    let resp = match crate::trace_ctx::with_trace_scope(jev_scope, provider.evaluate(body)).await {
        Ok(r) => r,
        Err(e) => {
            guard.status = "error";
            guard.finish();
            return Err(e);
        }
    };

    let status = resp.status();
    st.gateway
        .metrics
        .passthrough("typesafe", model, "systemone", status.is_success());

    if status.is_success() {
        let bytes = resp.bytes().await.map_err(|e| {
            guard.status = "error";
            guard.finish();
            GatewayError::Upstream {
                status: 502,
                body: e.to_string(),
            }
        })?;
        guard.completed = true;
        if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&bytes) {
            guard.observe_usage_metadata(&value);
        }
        guard.finish();
        return passthrough_response(status.as_u16(), "application/json", bytes);
    }

    let bytes = resp.bytes().await.unwrap_or_default();
    guard.status = "error";
    guard.finish();
    passthrough_response(status.as_u16(), "application/json", bytes)
}

fn passthrough_status_retryable(status: reqwest::StatusCode) -> bool {
    status.is_server_error()
        || status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || status == reqwest::StatusCode::REQUEST_TIMEOUT
}

fn meter_passthrough_error(
    gateway: &Gateway,
    snap: &GatewaySnapshot,
    ctx: &RequestCtx,
    model: &str,
    route: Option<&str>,
) {
    let mut guard = PassthroughUsageGuard::new(gateway, snap, ctx, model, route, "vertex", "chat");
    guard.status = "error";
    drop(guard);
}

fn passthrough_response(
    status: u16,
    content_type: &str,
    body: axum::body::Bytes,
) -> Result<Response, GatewayError> {
    Response::builder()
        .status(status)
        .header(axum::http::header::CONTENT_TYPE, content_type)
        .body(axum::body::Body::from(body))
        .map_err(|e| GatewayError::Upstream {
            status: 502,
            body: e.to_string(),
        })
}

fn estimate_json_body_tokens(body: &serde_json::Value) -> u64 {
    (crate::quotas::json_byte_len(body) / 4).max(1) as u64
}

/// Accumulates response usage counts and fires exactly one ledger row on
/// drop — every termination path (completion, error, client disconnect) meters.
struct PassthroughUsageGuard {
    ledger: crate::ledger::LedgerHandle,
    pricing: std::sync::Arc<crate::pricing::PricingTable>,
    provider: &'static str,
    tenant: String,
    attribution: crate::gateway::Attribution,
    route: String,
    model: String,
    request_id: String,
    input_tokens: u64,
    output_tokens: u64,
    completed: bool,
    status: &'static str,
    op: &'static str,
    quota_lease: Option<crate::quotas::QuotaLease>,
    span: Option<crate::trace_ctx::ActiveSpan>,
    fired: bool,
}

impl PassthroughUsageGuard {
    fn new(
        gateway: &Gateway,
        snap: &GatewaySnapshot,
        ctx: &RequestCtx,
        model: &str,
        route: Option<&str>,
        provider: &'static str,
        op: &'static str,
    ) -> Self {
        Self {
            ledger: gateway.ledger.clone(),
            pricing: snap.pricing.clone(),
            provider,
            tenant: ctx
                .tenant
                .clone()
                .unwrap_or_else(|| gateway.default_tenant.clone()),
            attribution: Gateway::attribution_of_snap(snap, ctx, route.unwrap_or(model)),
            route: route.unwrap_or(model).to_string(),
            model: model.to_string(),
            request_id: ctx
                .resolved_request_id()
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
            input_tokens: 0,
            output_tokens: 0,
            completed: false,
            status: "ok",
            op,
            quota_lease: None,
            span: None,
            fired: false,
        }
    }

    fn with_quota_lease(mut self, lease: crate::quotas::QuotaLease) -> Self {
        self.quota_lease = Some(lease);
        self
    }

    fn with_span(mut self, span: crate::trace_ctx::ActiveSpan) -> Self {
        self.span = Some(span);
        self
    }

    fn finish(&mut self) {
        if self.fired {
            return;
        }
        self.fired = true;

        if let Some(mut span) = self.span.take() {
            span.set_attributes([
                opentelemetry::KeyValue::new(
                    "gen_ai.usage.input_tokens",
                    i64::try_from(self.input_tokens).unwrap_or(i64::MAX),
                ),
                opentelemetry::KeyValue::new(
                    "gen_ai.usage.output_tokens",
                    i64::try_from(self.output_tokens).unwrap_or(i64::MAX),
                ),
            ]);
            if self.op == "systemone" {
                span.set_attribute(opentelemetry::KeyValue::new("synapse.outcome", self.status));
            }
            if self.status == "error" {
                span.finish_err("passthrough error");
            } else {
                span.finish_ok();
            }
        }

        let cost = self.pricing.cost_usd(
            self.provider,
            &self.model,
            self.input_tokens,
            self.output_tokens,
        );
        if let Some(mut lease) = self.quota_lease.take() {
            let total_tokens = self.input_tokens.saturating_add(self.output_tokens);
            if self.completed || total_tokens > 0 || cost > 0.0 {
                lease.record_usage(total_tokens, cost);
            }
        }
        self.ledger.enqueue(crate::ledger::UsageEntry {
            ts: chrono::Utc::now(),
            tenant: self.tenant.clone(),
            workspace: self.attribution.workspace.clone(),
            user: self.attribution.user.clone(),
            agent_id: self.attribution.agent_id.clone(),
            thread: self.attribution.thread.clone(),
            message: self.attribution.message.clone(),
            route: self.route.clone(),
            provider: self.provider.into(),
            model: self.model.clone(),
            lane: "passthrough".into(),
            input_tokens: self.input_tokens,
            output_tokens: self.output_tokens,
            cost_usd: cost,
            request_id: self.request_id.clone(),
            status: self.status.to_string(),
            op: self.op.into(),
            user_task_type: self.attribution.user_task_type.clone(),
            ai_task_type: self.attribution.ai_task_type.clone(),
            score: None,
            confidence: None,
            tier: None,
            outcome: None,
            task_id: None,
            approval_digest: None,
            approval_event_seq: None,
        });
    }

    /// Fold a response's usage into the running totals, overwriting earlier
    /// counts. Both metered shapes are understood: Vertex `usageMetadata`
    /// (counts are cumulative per chunk) and TypeSafe `usage` (single shot).
    fn observe_usage_metadata(&mut self, value: &serde_json::Value) {
        if let Some(n) = value["usage"]["input_tokens"].as_u64() {
            self.input_tokens = n;
        }
        if let Some(n) = value["usage"]["output_tokens"].as_u64() {
            self.output_tokens = n;
        }
        if let Some(n) = value["usageMetadata"]["promptTokenCount"].as_u64() {
            self.input_tokens = n;
        }
        if let Some(n) = value["usageMetadata"]["candidatesTokenCount"].as_u64() {
            self.output_tokens = n;
        }
    }

    fn observe_sse_line(&mut self, line: &str) {
        if let Some(data) = line.strip_prefix("data:") {
            if let Ok(value) = serde_json::from_str::<serde_json::Value>(data.trim()) {
                self.observe_usage_metadata(&value);
            }
        }
    }
}

impl Drop for PassthroughUsageGuard {
    fn drop(&mut self) {
        self.finish();
    }
}

/// Tee a Vertex SSE byte stream to the client while scanning complete
/// `data:` lines for `usageMetadata` (metered by the owned guard on drop).
struct MeteredSseStream<S> {
    inner: S,
    guard: PassthroughUsageGuard,
    line_buf: String,
}

impl<S> futures::Stream for MeteredSseStream<S>
where
    S: futures::Stream<Item = Result<axum::body::Bytes, reqwest::Error>> + Unpin,
{
    type Item = Result<axum::body::Bytes, std::io::Error>;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        use futures::StreamExt;
        let this = self.get_mut();
        match this.inner.poll_next_unpin(cx) {
            std::task::Poll::Ready(Some(Ok(bytes))) => {
                this.line_buf.push_str(&String::from_utf8_lossy(&bytes));
                while let Some(pos) = this.line_buf.find('\n') {
                    let line: String = this.line_buf.drain(..=pos).collect();
                    this.guard.observe_sse_line(line.trim_end());
                }
                std::task::Poll::Ready(Some(Ok(bytes)))
            }
            std::task::Poll::Ready(Some(Err(e))) => {
                this.guard.status = "error";
                std::task::Poll::Ready(Some(Err(std::io::Error::other(e.to_string()))))
            }
            std::task::Poll::Ready(None) => {
                // Flush a final unterminated data line before the guard finishes.
                let rest = std::mem::take(&mut this.line_buf);
                this.guard.observe_sse_line(rest.trim_end());
                this.guard.completed = true;
                this.guard.finish();
                std::task::Poll::Ready(None)
            }
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

/// Build the OpenAI `chat.completion` JSON from a buffered `Completion`
/// (content OR tool_calls) via an `Accumulator`.
fn openai_json(c: &crate::routing::executor::Completion, request_id: &str) -> serde_json::Value {
    let mut acc = Accumulator::default();
    if c.tool_calls.is_empty() {
        acc.push(StreamItem::Delta(c.content.clone()));
    } else {
        for (i, tc) in c.tool_calls.iter().enumerate() {
            acc.push(StreamItem::ToolCallDelta {
                index: i as u32,
                id: Some(tc.id.clone()),
                name: Some(tc.name.clone()),
                signature: tc.signature.clone(),
                args_fragment: tc.arguments.clone(),
            });
        }
    }
    if let Some(reasoning) = &c.reasoning {
        acc.push(StreamItem::Reasoning(reasoning.clone()));
    }
    acc.push(StreamItem::Done {
        input_tokens: c.input_tokens,
        output_tokens: c.output_tokens,
        finish_reason: c.finish_reason,
    });
    acc.to_openai_response(request_id, &c.model)
}

/// Render a Jev hybrid-extraction outcome as the stable envelope from the
/// spec: a `jev` block beside the OpenAI-shaped choices/usage, `content` a
/// JSON map of candidate key → extraction result (absent when no survivor
/// was attempted).
fn hybrid_json(h: &crate::gateway::HybridOutcome, request_id: &str) -> serde_json::Value {
    let content = h
        .extraction_ran
        .then(|| serde_json::to_string(&h.extractions).unwrap());
    let mut message = json!({ "role": "assistant" });
    if let Some(content) = content {
        message["content"] = json!(content);
    }
    json!({
        "id": format!("chatcmpl-{request_id}"),
        "object": "chat.completion",
        "created": chrono::Utc::now().timestamp(),
        "model": h.model,
        "jev": {
            "answers": h.answers,
            "survivors": h.survivors,
            "degraded": h.degraded,
        },
        "choices": [{
            "index": 0,
            "message": message,
            "finish_reason": "stop",
        }],
        "usage": {
            "prompt_tokens": h.input_tokens,
            "completion_tokens": h.output_tokens,
            "total_tokens": h.input_tokens + h.output_tokens,
        },
    })
}

/// Render a `GuardedStream` as OpenAI SSE (`chat.completion.chunk` … `[DONE]`).
fn sse_body(
    stream: GuardedStream,
    request_id: String,
) -> impl futures::Stream<Item = Result<Event, std::convert::Infallible>> {
    use futures::StreamExt;
    let model = stream.model().to_string();
    stream
        .map(move |item| match item {
            Ok(it) => {
                let json = stream_item_to_sse_json(&it, &request_id, &model);
                Ok(Event::default().data(json.to_string()))
            }
            Err(crate::routing::executor::LegError::GuardUnavailable { policy }) => {
                let err = json!({
                    "error": {
                        "type": "guard_unavailable",
                        "message": format!("Guardrail policy '{policy}' is unavailable"),
                        "code": "guard_unavailable"
                    }
                });
                Ok(Event::default().data(err.to_string()))
            }
            Err(e) => {
                let err = json!({
                    "error": { "type": "upstream_error", "message": e.to_string(), "code": "upstream_error" }
                });
                Ok(Event::default().data(err.to_string()))
            }
        })
        .chain(futures::stream::once(async { Ok(Event::default().data("[DONE]")) }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    #[test]
    fn openai_json_renders_reasoning_content_on_the_message() {
        // Pins the buffered path end to end: a `Completion` carrying
        // `reasoning: Some(...)` must surface `reasoning_content` on the
        // message, exercising the `Accumulator` wiring in `openai_json`
        // rather than stopping at the `Completion` boundary.
        let c = crate::routing::executor::Completion {
            provider: "vertex".into(),
            model: "gemini-3-pro".into(),
            content: "answer".into(),
            reasoning: Some("thinking".into()),
            tool_calls: Vec::new(),
            finish_reason: crate::routing::stream::FinishReason::Stop,
            input_tokens: 1,
            output_tokens: 1,
        };
        let v = openai_json(&c, "req-1");
        assert_eq!(v["choices"][0]["message"]["reasoning_content"], "thinking");
        assert_eq!(v["choices"][0]["message"]["content"], "answer");
    }

    #[test]
    fn openai_json_without_reasoning_omits_reasoning_content() {
        let c = crate::routing::executor::Completion {
            provider: "vertex".into(),
            model: "gemini-3-pro".into(),
            content: "answer".into(),
            reasoning: None,
            tool_calls: Vec::new(),
            finish_reason: crate::routing::stream::FinishReason::Stop,
            input_tokens: 1,
            output_tokens: 1,
        };
        let v = openai_json(&c, "req-1");
        assert!(v["choices"][0]["message"]
            .get("reasoning_content")
            .is_none());
    }

    #[test]
    fn openai_json_carries_a_tool_call_signature_from_a_completion() {
        // Pins the one path where a signature already on a `Completion`
        // (the shape Task 2's Vertex reader will populate) reaches a
        // client through the buffered shaper, rather than being dropped
        // when `openai_json` rebuilds an `Accumulator` from it.
        let c = crate::routing::executor::Completion {
            provider: "vertex".into(),
            model: "gemini-3-pro".into(),
            content: String::new(),
            reasoning: None,
            tool_calls: vec![crate::routing::stream::ToolCallOut {
                id: "call_0".into(),
                name: "f".into(),
                arguments: "{}".into(),
                signature: Some("sig-xyz".into()),
            }],
            finish_reason: crate::routing::stream::FinishReason::ToolCalls,
            input_tokens: 1,
            output_tokens: 1,
        };
        let v = openai_json(&c, "req-1");
        assert_eq!(
            v["choices"][0]["message"]["tool_calls"][0]["thought_signature"],
            "sig-xyz"
        );
    }

    #[test]
    fn openai_json_without_a_signature_emits_no_key() {
        let c = crate::routing::executor::Completion {
            provider: "vertex".into(),
            model: "gemini-3-pro".into(),
            content: String::new(),
            reasoning: None,
            tool_calls: vec![crate::routing::stream::ToolCallOut {
                id: "call_0".into(),
                name: "f".into(),
                arguments: "{}".into(),
                signature: None,
            }],
            finish_reason: crate::routing::stream::FinishReason::ToolCalls,
            input_tokens: 1,
            output_tokens: 1,
        };
        let v = openai_json(&c, "req-1");
        assert!(v["choices"][0]["message"]["tool_calls"][0]
            .get("thought_signature")
            .is_none());
    }

    #[tokio::test]
    async fn gemini_block_metadata_names_the_patterns() {
        let resp = gemini_error(GatewayError::ContentBlocked {
            policy: "strict".into(),
            scanners: vec!["secrets".into()],
            patterns: vec!["aws_access_key".into(), "github_token".into()],
        });
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body["error"]["details"][0]["metadata"]["patterns"],
            "aws_access_key,github_token"
        );
    }

    #[tokio::test]
    async fn gemini_rate_limited_returns_429_resource_exhausted_and_headers() {
        let resp = gemini_error(GatewayError::RateLimited {
            policy: "vertex-cap".into(),
            dimension: "tpm",
            retry_after_secs: 12,
            is_budget: false,
            message: "rate limit exceeded on quota policy 'vertex-cap'".into(),
        });
        assert_eq!(resp.status(), axum::http::StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(resp.headers()[axum::http::header::RETRY_AFTER], "12");
        assert_eq!(resp.headers()["x-synapse-quota-policy"], "vertex-cap");
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body["error"]["code"], 429);
        assert_eq!(body["error"]["status"], "RESOURCE_EXHAUSTED");
        assert_eq!(body["error"]["details"][0]["reason"], "RATE_LIMIT_EXCEEDED");
        assert_eq!(
            body["error"]["details"][0]["metadata"]["policy"],
            "vertex-cap"
        );
        assert_eq!(
            body["error"]["details"][0]["metadata"]["retry_after_secs"],
            "12"
        );

        let zero_retry = gemini_error(GatewayError::RateLimited {
            policy: "vertex-cap".into(),
            dimension: "rpm",
            retry_after_secs: 0,
            is_budget: false,
            message: "rate limit exceeded".into(),
        });
        assert_eq!(zero_retry.headers()[axum::http::header::RETRY_AFTER], "1");
        let z_bytes = zero_retry.into_body().collect().await.unwrap().to_bytes();
        let z_body: serde_json::Value = serde_json::from_slice(&z_bytes).unwrap();
        assert_eq!(
            z_body["error"]["details"][0]["metadata"]["retry_after_secs"],
            "1"
        );
    }

    #[tokio::test]
    async fn gemini_and_jev_passthrough_enforce_quotas_and_meter_usd() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use std::collections::HashMap;
        use std::time::Duration;
        use tower::ServiceExt as _;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/p/locations/global/publishers/google/models/gemini-2.5-flash:generateContent",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "candidates": [{"content": {"parts": [{"text": "ok"}]}}],
                "usageMetadata": {
                    "promptTokenCount": 500,
                    "candidatesTokenCount": 500
                }
            })))
            .mount(&mock)
            .await;

        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/p/locations/global/publishers/google/models/gemini-2.5-flash:streamGenerateContent",
            ))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(
                        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"hi\"}]}}],\"usageMetadata\":{\"promptTokenCount\":500,\"candidatesTokenCount\":500}}\n\n",
                    ),
            )
            .mount(&mock)
            .await;

        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "model": "jev-latest",
                "answers": {"q": {"value": 0.9}},
                "usage": {"input_tokens": 100, "output_tokens": 100}
            })))
            .mount(&mock)
            .await;

        let routes = crate::routing::table::RouteTable::from_toml_str(
            r#"[routes."fast"]
               legs = [{ provider = "vertex", model = "gemini-2.5-flash" }]"#,
        )
        .unwrap();
        let catalog = crate::providers::Catalog::build(
            &HashMap::from([("VERTEX_PROJECT_ID".to_string(), "p".to_string())]),
            &routes.referenced_providers(),
            Duration::from_secs(5),
        )
        .unwrap();
        let vertex_auth = Arc::new(crate::providers::vertex_auth::VertexAuth::with_fetcher(
            || Box::pin(async { Ok(("tok".into(), Duration::from_secs(3600))) }),
        ));
        let vertex_native = crate::vertex_native::VertexNativeProvider::new(
            vertex_auth,
            "p".into(),
            "global".into(),
            Duration::from_secs(5),
            Some(mock.uri()),
        );
        let jev_native = crate::jev_native::JevNativeProvider::new(
            "sk-jev".into(),
            Some(mock.uri()),
            Duration::from_secs(5),
        );
        let pricing = crate::pricing::PricingTable::from_toml_str(
            "[\"vertex:gemini-2.5-flash\"]\ninput = 1000.0\noutput = 1000.0\n",
        )
        .unwrap();
        let quota_policy = crate::quotas::QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "gemini-budget"
            scope_by = "tenant"
            routes = ["gemini-*"]
            daily_usd = 1.50

            [[quotas]]
            name = "jev-rpm"
            scope_by = "tenant"
            routes = ["typesafe"]
            requests_per_minute = 1
            burst_requests = 1
            "#,
        )
        .unwrap();
        let store = Arc::new(crate::ledger::InMemoryLedger::default());
        let ledger =
            crate::ledger::LedgerHandle::spawn(store as Arc<dyn crate::ledger::LedgerStore>, 32);
        let gw = Arc::new(
            Gateway::builder()
                .routes(routes)
                .catalog(catalog)
                .pricing(pricing)
                .ledger(ledger)
                .vertex_native(Some(vertex_native))
                .jev_native(Some(jev_native))
                .quota_policy(quota_policy)
                .build()
                .unwrap(),
        );
        let app = router(gw);

        // 1. Unrouted Gemini model returns 404 NOT_FOUND without touching quota.
        let unrouted = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1beta/models/gemini-unrouted:generateContent")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "acme")
                    .body(Body::from(r#"{"contents":[{"parts":[{"text":"hi"}]}]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(unrouted.status(), StatusCode::NOT_FOUND);

        // 2. Unary Gemini call spends $1.00 (500+500 @ $1000/1M); SSE Gemini call spends $1.00 -> $2.00 >= $1.50!
        let gem_unary = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1beta/models/gemini-2.5-flash:generateContent")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "acme")
                    .body(Body::from(r#"{"contents":[{"parts":[{"text":"hi"}]}]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(gem_unary.status(), StatusCode::OK);
        let _ = gem_unary.into_body().collect().await.unwrap();

        let gem_sse = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "acme")
                    .body(Body::from(r#"{"contents":[{"parts":[{"text":"hi"}]}]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(gem_sse.status(), StatusCode::OK);
        let _ = gem_sse.into_body().collect().await.unwrap();

        // 3. Third Gemini call hits `gemini-budget` -> 429 RESOURCE_EXHAUSTED + Retry-After!
        let gem_blocked = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1beta/models/gemini-2.5-flash:generateContent")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "acme")
                    .body(Body::from(r#"{"contents":[{"parts":[{"text":"hi"}]}]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(gem_blocked.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(gem_blocked
            .headers()
            .contains_key(axum::http::header::RETRY_AFTER));
        assert_eq!(
            gem_blocked.headers()["x-synapse-quota-policy"],
            "gemini-budget"
        );
        let gem_err_bytes = gem_blocked.into_body().collect().await.unwrap().to_bytes();
        let gem_err_json: serde_json::Value = serde_json::from_slice(&gem_err_bytes).unwrap();
        assert_eq!(gem_err_json["error"]["status"], "RESOURCE_EXHAUSTED");

        // 4. Jev passthrough enforces `jev-rpm` (`routes = ["typesafe"]`): 1st 200 OK, 2nd 429!
        let jev_ok = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/typesafe/v1/systemone")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "acme")
                    .body(Body::from(
                        r#"{"state":"s","questions":{"q":{"type":"noul","instructions":"i"}}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(jev_ok.status(), StatusCode::OK);

        let jev_blocked = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/typesafe/v1/systemone")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "acme")
                    .body(Body::from(
                        r#"{"state":"s","questions":{"q":{"type":"noul","instructions":"i"}}}"#,
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(jev_blocked.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(jev_blocked.headers()["x-synapse-quota-policy"], "jev-rpm");
    }

    #[tokio::test]
    async fn passthrough_early_sse_disconnect_refunds_reserved_tpm_and_releases_concurrency() {
        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use axum::routing::post as axum_post;
        use std::collections::HashMap;
        use std::time::Duration;
        use tower::ServiceExt as _;

        // Upstream Vertex mock holding SSE stream open after sending one chunk without usageMetadata.
        let (sse_tx, sse_rx) =
            tokio::sync::mpsc::channel::<Result<axum::body::Bytes, std::convert::Infallible>>(4);
        let sse_rx_slot = Arc::new(parking_lot::Mutex::new(Some(sse_rx)));
        let slot_clone = Arc::clone(&sse_rx_slot);
        let vertex_app = Router::new().route(
            "/v1/projects/p/locations/global/publishers/google/models/{model_action}",
            axum_post(move || {
                let slot = Arc::clone(&slot_clone);
                async move {
                    let maybe_rx = slot.lock().take();
                    if let Some(rx) = maybe_rx {
                        let stream = futures::stream::unfold(rx, |mut rx| async move {
                            rx.recv().await.map(|item| (item, rx))
                        });
                        let mut resp = (StatusCode::OK, Body::from_stream(stream)).into_response();
                        resp.headers_mut().insert(
                            axum::http::header::CONTENT_TYPE,
                            HeaderValue::from_static("text/event-stream"),
                        );
                        resp
                    } else {
                        let mut resp = (
                            StatusCode::OK,
                            Body::from(
                                "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"done\"}]}}],\"usageMetadata\":{\"promptTokenCount\":10,\"candidatesTokenCount\":10}}\n\n",
                            ),
                        )
                            .into_response();
                        resp.headers_mut().insert(
                            axum::http::header::CONTENT_TYPE,
                            HeaderValue::from_static("text/event-stream"),
                        );
                        resp
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, vertex_app).await;
        });

        let routes = crate::routing::table::RouteTable::from_toml_str(
            r#"[routes."fast"]
               legs = [{ provider = "vertex", model = "gemini-2.5-flash" }]"#,
        )
        .unwrap();
        let catalog = crate::providers::Catalog::build(
            &HashMap::from([("VERTEX_PROJECT_ID".to_string(), "p".to_string())]),
            &routes.referenced_providers(),
            Duration::from_secs(5),
        )
        .unwrap();
        let vertex_auth = Arc::new(crate::providers::vertex_auth::VertexAuth::with_fetcher(
            || Box::pin(async { Ok(("tok".into(), Duration::from_secs(3600))) }),
        ));
        let vertex_native = crate::vertex_native::VertexNativeProvider::new(
            vertex_auth,
            "p".into(),
            "global".into(),
            Duration::from_secs(5),
            Some(format!("http://{addr}")),
        );
        // `burst_tokens = 200`, `tokens_per_minute = 1` (virtually zero refill), `max_concurrent = 1`.
        let quota_policy = crate::quotas::QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "gem-sse-cap"
            scope_by = "tenant"
            max_concurrent = 1
            tokens_per_minute = 1
            burst_tokens = 200
            "#,
        )
        .unwrap();
        let store = Arc::new(crate::ledger::InMemoryLedger::default());
        let ledger =
            crate::ledger::LedgerHandle::spawn(store as Arc<dyn crate::ledger::LedgerStore>, 32);
        let gw = Arc::new(
            Gateway::builder()
                .routes(routes)
                .catalog(catalog)
                .pricing(crate::pricing::PricingTable::default())
                .ledger(ledger)
                .vertex_native(Some(vertex_native))
                .quota_policy(quota_policy)
                .build()
                .unwrap(),
        );
        let app = router(gw);

        // ~600-byte body -> ~150 estimated input tokens (of 200 burst_tokens).
        let big_body = json!({
            "contents": [{"parts": [{"text": "x".repeat(560)}]}]
        })
        .to_string();

        let mut sse1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "acme")
                    .body(Body::from(big_body.clone()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sse1.status(), StatusCode::OK);
        sse_tx
            .send(Ok(axum::body::Bytes::from(
                "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"partial\"}]}}]}\n\n",
            )))
            .await
            .unwrap();
        let _ = sse1.body_mut().frame().await.unwrap().unwrap();

        // Parallel SSE while `sse1` is open hits `max_concurrent = 1` -> 429 RESOURCE_EXHAUSTED!
        let conc = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "acme")
                    .body(Body::from(r#"{"contents":[{"parts":[{"text":"hi"}]}]}"#))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(conc.status(), StatusCode::TOO_MANY_REQUESTS);

        // Client disconnects `sse1` early (before EOF and with 0 usageMetadata tokens):
        // `PassthroughUsageGuard` drops `QuotaLease` with `completed == false`, refunding the ~150
        // reserved TPM tokens AND releasing `max_concurrent = 1` so another 150-token body succeeds!
        drop(sse1);
        drop(sse_tx);

        let sse2 = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "acme")
                    .body(Body::from(big_body))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sse2.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn http_tracing_propagates_w3c_headers_and_keeps_sse_chat_spans_open_until_done() {
        use std::collections::HashMap;
        use std::time::Duration;

        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use opentelemetry::trace::{SpanKind, Status};
        use opentelemetry::{KeyValue, Value};
        use tower::ServiceExt as _;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        use crate::extensions::ExtensionChain;
        use crate::guard::GuardrailsConfig;
        use crate::telemetry::test_tracer;
        use crate::trace_ctx::{TRACEPARENT_HEADER, TRACESTATE_HEADER, X_TRACE_ID_HEADER};

        let ext_mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/authz"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "allow": true })))
            .mount(&ext_mock)
            .await;

        let ma_mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/p/locations/us-central1/templates/tmpl:sanitizeUserPrompt",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "sanitizationResult": {
                    "filterMatchState": "NO_MATCH_FOUND",
                    "invocationResult": "SUCCESS"
                }
            })))
            .mount(&ma_mock)
            .await;

        let captured_llm_headers: Arc<parking_lot::Mutex<Vec<HeaderMap>>> =
            Arc::new(parking_lot::Mutex::new(Vec::new()));
        let (sse_tx, sse_rx) =
            tokio::sync::mpsc::channel::<Result<axum::body::Bytes, std::io::Error>>(4);
        let rx_slot = Arc::new(parking_lot::Mutex::new(Some(sse_rx)));
        let cap_llm = Arc::clone(&captured_llm_headers);
        let slot = Arc::clone(&rx_slot);
        let vertex_app = Router::new().route(
            "/v1/projects/p/locations/global/publishers/google/models/gemini-2.5-flash:streamGenerateContent",
            post(move |headers: HeaderMap| {
                let cap_llm = Arc::clone(&cap_llm);
                let slot = Arc::clone(&slot);
                async move {
                    cap_llm.lock().push(headers);
                    let rx = slot.lock().take().unwrap();
                    let stream = futures::stream::unfold(rx, |mut rx| async move {
                        rx.recv().await.map(|item| (item, rx))
                    });
                    let mut resp = (StatusCode::OK, Body::from_stream(stream)).into_response();
                    resp.headers_mut().insert(
                        axum::http::header::CONTENT_TYPE,
                        HeaderValue::from_static("text/event-stream"),
                    );
                    resp
                }
            }),
        );
        let v_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let v_addr = v_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(v_listener, vertex_app).await;
        });

        let routes = crate::routing::table::RouteTable::from_toml_str(
            r#"
            [routes."fast"]
            policy = "ma-pol"
            legs = [{ provider = "vertex", model = "gemini-2.5-flash" }]
            "#,
        )
        .unwrap();
        let guardrails = GuardrailsConfig::from_toml_str(&format!(
            r#"
            [guardrails."ma-pol"]
            scanners = []
            [guardrails."ma-pol".model_armor]
            template = "tmpl"
            project = "p"
            location = "us-central1"
            endpoint = "{}"
            direction = "input"
            "#,
            ma_mock.uri()
        ))
        .unwrap();
        let extensions = ExtensionChain::from_toml_str_with_env(
            &format!(
                r#"
                [[extensions]]
                name = "opa"
                mode = "webhook"
                url = "{}/authz"
                surfaces = ["model"]
                "#,
                ext_mock.uri()
            ),
            &HashMap::new(),
        )
        .unwrap();

        let catalog =
            crate::providers::Catalog::for_test(vec![("vertex", format!("http://{v_addr}"))]);
        let vertex_auth = Arc::new(crate::providers::vertex_auth::VertexAuth::with_fetcher(
            || Box::pin(async { Ok(("tok".into(), Duration::from_secs(3600))) }),
        ));
        let vertex_native = crate::vertex_native::VertexNativeProvider::new(
            vertex_auth,
            "p".into(),
            "global".into(),
            Duration::from_secs(5),
            Some(format!("http://{v_addr}")),
        );
        let store = Arc::new(crate::ledger::InMemoryLedger::default());
        let ledger =
            crate::ledger::LedgerHandle::spawn(store as Arc<dyn crate::ledger::LedgerStore>, 32);
        let (tracer, collector) = test_tracer();

        let gw = Arc::new(
            Gateway::builder()
                .routes(routes)
                .catalog(catalog)
                .pricing(crate::pricing::PricingTable::default())
                .ledger(ledger)
                .vertex_native(Some(vertex_native))
                .guardrails(guardrails)
                .extensions(extensions)
                .tracer(tracer)
                .default_tenant("acme")
                .build()
                .unwrap(),
        );
        // Exercise `apps` (which wraps `apps_with_reload`) to ensure zero double-wrapping!
        let (app, _) = apps(gw, Arc::new(synapse_a2a::A2aRegistry::new()), true);

        // 1. `/health` skips tracing spans completely.
        let health = app
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(health.status(), StatusCode::OK);
        let _ = health.into_body().collect().await.unwrap();
        assert!(collector.exported_spans().is_empty());

        // 2. Unmatched 404 uses bounded span name `HTTP GET` (never leaking raw arbitrary path).
        let not_found = app
            .clone()
            .oneshot(
                Request::get("/unmatched/high/cardinality/12345")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(not_found.status(), StatusCode::NOT_FOUND);
        let _ = not_found.into_body().collect().await.unwrap();
        let nf_spans = collector.exported_spans();
        assert_eq!(nf_spans.len(), 1, "must wrap once, not twice: {nf_spans:?}");
        assert_eq!(nf_spans[0].name, "HTTP GET");
        collector.clear();

        // 3. Streaming SSE chat with inbound W3C `traceparent` + `tracestate`
        let mut sse_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions")
                    .header("content-type", "application/json")
                    .header("x-synapse-tenant", "tenant-sse")
                    .header("x-synapse-workspace", "ws-1")
                    .header("x-synapse-message", "msg-corr-1")
                    .header(
                        TRACEPARENT_HEADER,
                        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                    )
                    .header(TRACESTATE_HEADER, "vendor=acme")
                    .body(Body::from(
                        json!({
                            "model": "fast",
                            "stream": true,
                            "messages": [{ "role": "user", "content": "hello world" }],
                            "vertex": { "cached_content": "cachedContents/1" }
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(sse_resp.status(), StatusCode::OK);
        assert_eq!(
            sse_resp.headers()[X_TRACE_ID_HEADER],
            "4bf92f3577b34da6a3ce929d0e0e4736"
        );

        sse_tx
            .send(Ok(axum::body::Bytes::from(
                "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"part-1\"}]}}]}\n\n",
            )))
            .await
            .unwrap();
        let first_frame = sse_resp.body_mut().frame().await.unwrap().unwrap();
        assert!(first_frame.is_data());

        // Mid-stream: `synapse.extension` and `synapse.guard.model_armor` have finished,
        // while `gen_ai.chat` and `HTTP POST /v1/chat/completions` MUST still be open!
        let mid_spans = collector.exported_spans();
        assert_eq!(mid_spans.len(), 2, "mid-stream spans: {mid_spans:?}");
        assert!(mid_spans.iter().all(|s| s.name != "gen_ai.chat"));
        assert!(mid_spans
            .iter()
            .all(|s| s.name != "HTTP POST /v1/chat/completions"));

        // Send terminal chunk with usage + close stream -> `[DONE]`
        sse_tx
            .send(Ok(axum::body::Bytes::from(
                "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"!\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":21,\"candidatesTokenCount\":14}}\n\n",
            )))
            .await
            .unwrap();
        drop(sse_tx);
        let full_body = sse_resp.into_body().collect().await.unwrap().to_bytes();
        assert!(String::from_utf8_lossy(&full_body).contains("[DONE]"));

        let all_spans = collector.exported_spans();
        assert_eq!(all_spans.len(), 4, "expected 4 total spans: {all_spans:?}");
        let srv = all_spans
            .iter()
            .find(|s| s.name == "HTTP POST /v1/chat/completions")
            .expect("missing Server span");
        let ext = all_spans
            .iter()
            .find(|s| s.name == "synapse.extension")
            .expect("missing extension span");
        let ma = all_spans
            .iter()
            .find(|s| s.name == "synapse.guard.model_armor")
            .expect("missing model_armor span");
        let chat = all_spans
            .iter()
            .find(|s| s.name == "gen_ai.chat")
            .expect("missing gen_ai.chat span");

        assert_eq!(srv.span_kind, SpanKind::Server);
        assert_eq!(srv.status, Status::Ok);
        assert_eq!(format!("{:016x}", srv.parent_span_id), "00f067aa0ba902b7");
        assert!(srv
            .attributes
            .contains(&KeyValue::new("synapse.tenant", Value::from("tenant-sse"))));
        assert!(srv
            .attributes
            .contains(&KeyValue::new("synapse.workspace", Value::from("ws-1"))));
        assert!(srv.attributes.contains(&KeyValue::new(
            "synapse.request_id",
            Value::from("msg-corr-1")
        )));

        for child in [ext, ma, chat] {
            assert_eq!(child.parent_span_id, srv.span_context.span_id());
            assert_eq!(child.span_kind, SpanKind::Client);
        }
        assert!(chat
            .attributes
            .contains(&KeyValue::new("gen_ai.usage.input_tokens", Value::I64(21))));
        assert!(chat
            .attributes
            .contains(&KeyValue::new("gen_ai.usage.output_tokens", Value::I64(14))));
        assert!(chat
            .attributes
            .contains(&KeyValue::new("synapse.stream", Value::Bool(true))));

        let llm_hdrs = &captured_llm_headers.lock()[0];
        assert_eq!(
            llm_hdrs[TRACEPARENT_HEADER],
            format!(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-{:016x}-01",
                chat.span_context.span_id()
            )
        );
        assert_eq!(llm_hdrs[TRACESTATE_HEADER], "vendor=acme");
    }

    #[tokio::test]
    async fn access_log_emits_metadata_only_json_skips_health_and_omits_bodies() {
        use std::time::Duration;

        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use tower::ServiceExt as _;
        use tracing::instrument::WithSubscriber as _;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        use crate::telemetry::{build_json_subscriber_with_writer, test_tracer};
        use crate::trace_ctx::TRACEPARENT_HEADER;

        #[derive(Clone, Default)]
        struct BufWriter(Arc<parking_lot::Mutex<Vec<u8>>>);
        struct BufGuard(Arc<parking_lot::Mutex<Vec<u8>>>);
        impl std::io::Write for BufGuard {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                self.0.lock().extend_from_slice(data);
                Ok(data.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
            type Writer = BufGuard;
            fn make_writer(&'a self) -> Self::Writer {
                BufGuard(Arc::clone(&self.0))
            }
        }

        let vertex_mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path(
                "/v1/projects/p/locations/global/publishers/google/models/gemini-2.5-flash:streamGenerateContent",
            ))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_string(
                        "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"TOP_SECRET_COMPLETION_BODY\"}]},\"finishReason\":\"STOP\"}],\"usageMetadata\":{\"promptTokenCount\":5,\"candidatesTokenCount\":5}}\n\n",
                    ),
            )
            .mount(&vertex_mock)
            .await;

        let routes = crate::routing::table::RouteTable::from_toml_str(
            r#"[routes."fast"]
               legs = [{ provider = "vertex", model = "gemini-2.5-flash" }]"#,
        )
        .unwrap();
        let catalog = crate::providers::Catalog::for_test(vec![("vertex", vertex_mock.uri())]);
        let vertex_auth = Arc::new(crate::providers::vertex_auth::VertexAuth::with_fetcher(
            || Box::pin(async { Ok(("tok".into(), Duration::from_secs(3600))) }),
        ));
        let vertex_native = crate::vertex_native::VertexNativeProvider::new(
            vertex_auth,
            "p".into(),
            "global".into(),
            Duration::from_secs(5),
            Some(vertex_mock.uri()),
        );
        let store = Arc::new(crate::ledger::InMemoryLedger::default());
        let ledger =
            crate::ledger::LedgerHandle::spawn(store as Arc<dyn crate::ledger::LedgerStore>, 32);
        let (tracer, _collector) = test_tracer();

        let gw = Arc::new(
            Gateway::builder()
                .routes(routes)
                .catalog(catalog)
                .pricing(crate::pricing::PricingTable::default())
                .ledger(ledger)
                .vertex_native(Some(vertex_native))
                .tracer(tracer)
                .access_log(true)
                .default_tenant("default-t")
                .build()
                .unwrap(),
        );
        let app = router(gw);

        let writer = BufWriter::default();
        let subscriber = build_json_subscriber_with_writer(writer.clone(), "synapse::access=info");
        let dispatch = tracing::Dispatch::new(subscriber);

        async {
            let h = app
                .clone()
                .oneshot(Request::get("/health").body(Body::empty()).unwrap())
                .await
                .unwrap();
            let _ = h.into_body().collect().await.unwrap();

            let resp = app
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/v1/chat/completions?api_key=SECRET_QUERY_CREDENTIAL")
                        .header("content-type", "application/json")
                        .header("authorization", "Bearer SECRET_AUTH_HEADER")
                        .header("x-synapse-tenant", "acme-corp")
                        .header("x-synapse-message", "req-json-1")
                        .header(
                            TRACEPARENT_HEADER,
                            "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                        )
                        .body(Body::from(
                            json!({
                                "model": "fast",
                                "messages": [{ "role": "user", "content": "TOP_SECRET_USER_PROMPT" }],
                                "vertex": { "cached_content": "cachedContents/1" }
                            })
                            .to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let _ = resp.into_body().collect().await.unwrap();
        }
        .with_subscriber(dispatch)
        .await;

        let raw = String::from_utf8(writer.0.lock().clone()).unwrap();
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(lines.len(), 1, "expected exactly 1 access log line:\n{raw}");
        for forbidden in [
            "TOP_SECRET_USER_PROMPT",
            "TOP_SECRET_COMPLETION_BODY",
            "SECRET_QUERY_CREDENTIAL",
            "SECRET_AUTH_HEADER",
            "/health",
        ] {
            assert!(
                !raw.contains(forbidden),
                "access log leaked `{forbidden}`:\n{raw}"
            );
        }

        let parsed: serde_json::Value = serde_json::from_str(lines[0]).unwrap();
        assert_eq!(parsed["target"], "synapse::access");
        assert_eq!(parsed["message"], "http access");
        assert_eq!(parsed["method"], "POST");
        assert_eq!(parsed["path"], "/v1/chat/completions");
        assert_eq!(parsed["status"], 200);
        assert!(parsed["duration_ms"].as_u64().is_some());
        assert_eq!(parsed["request_id"], "req-json-1");
        assert_eq!(parsed["trace_id"], "4bf92f3577b34da6a3ce929d0e0e4736");
        assert_eq!(parsed["tenant"], "acme-corp");
        assert_eq!(parsed["agent_id"], "");
    }

    #[tokio::test]
    async fn stamped_ctx_correlates_invalid_message_id_sanitizes_control_chars_and_sets_systemone_outcome(
    ) {
        use std::time::Duration;

        use axum::body::Body;
        use axum::http::{Request, StatusCode};
        use http_body_util::BodyExt as _;
        use opentelemetry::{KeyValue, Value as OtelValue};
        use tower::ServiceExt as _;
        use tracing::instrument::WithSubscriber as _;
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        use crate::telemetry::{build_json_subscriber_with_writer, test_tracer};

        #[derive(Clone, Default)]
        struct BufWriter(Arc<parking_lot::Mutex<Vec<u8>>>);
        struct BufGuard(Arc<parking_lot::Mutex<Vec<u8>>>);
        impl std::io::Write for BufGuard {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                self.0.lock().extend_from_slice(data);
                Ok(data.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for BufWriter {
            type Writer = BufGuard;
            fn make_writer(&'a self) -> Self::Writer {
                BufGuard(Arc::clone(&self.0))
            }
        }

        // Direct unit check on SharedRequestTraceMeta control-character sanitization:
        let meta = SharedRequestTraceMeta::default();
        meta.record_ctx(
            &RequestCtx {
                tenant: Some("evil\nforge-line".into()),
                workspace: Some("ws\x1b[31mred".into()),
                agent_id: Some("bot\r\ninjected".into()),
                ..Default::default()
            },
            "safe-default",
        );
        {
            let snap = meta.0.lock().clone();
            assert_eq!(snap.tenant.as_deref(), Some("safe-default"));
            assert_eq!(snap.workspace, None);
            assert_eq!(snap.agent_id, None);
        }

        let jev_mock = MockServer::start().await;
        Mock::given(method("POST"))
            .and(path("/v1/systemone"))
            .respond_with(ResponseTemplate::new(200).set_body_json(json!({
                "model": "jev-latest",
                "answers": { "q1": { "score": 0.5, "confidence": 0.9 } },
                "usage": { "input_tokens": 6, "output_tokens": 2 }
            })))
            .mount(&jev_mock)
            .await;

        let routes = crate::routing::table::RouteTable::from_toml_str(
            r#"[routes."jev-direct"]
               legs = [{ provider = "typesafe", model = "jev-latest" }]"#,
        )
        .unwrap();
        let catalog = crate::providers::Catalog::for_test(vec![]);
        let jev_native = crate::jev_native::JevNativeProvider::new(
            "jtok".into(),
            Some(jev_mock.uri()),
            Duration::from_secs(5),
        );
        let store = Arc::new(crate::ledger::InMemoryLedger::default());
        let ledger = crate::ledger::LedgerHandle::spawn(
            Arc::clone(&store) as Arc<dyn crate::ledger::LedgerStore>,
            32,
        );
        let (tracer, collector) = test_tracer();

        let gw = Arc::new(
            Gateway::builder()
                .routes(routes)
                .catalog(catalog)
                .pricing(crate::pricing::PricingTable::default())
                .ledger(ledger.clone())
                .jev_native(Some(jev_native))
                .tracer(tracer)
                .access_log(true)
                .default_tenant("safe-default")
                .build()
                .unwrap(),
        );
        let stream_app = wrap_with_http_tracing(
            Router::new().route(
                "/stream-warn",
                get(|| async {
                    let s = futures::stream::once(async {
                        tracing::warn!("mid-stream body poll warning");
                        Ok::<_, std::convert::Infallible>(axum::body::Bytes::from_static(b"chunk"))
                    });
                    Body::from_stream(s)
                }),
            ),
            gw.clone(),
        );
        let app = router(gw);

        let writer = BufWriter::default();
        let subscriber = build_json_subscriber_with_writer(writer.clone(), "info");
        let dispatch = tracing::Dispatch::new(subscriber);

        let oversized_message = "m".repeat(300);
        async {
            let resp = app
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/typesafe/v1/systemone")
                        .header("content-type", "application/json")
                        .header("x-synapse-message", &oversized_message)
                        .header("x-synapse-tenant", "bad\ttenant")
                        .header("x-synapse-agent-id", "bad\tagent")
                        .body(Body::from(
                            json!({
                                "model": "jev-direct",
                                "state": { "prompt": "hi" },
                                "questions": { "q1": { "instructions": "check" } }
                            })
                            .to_string(),
                        ))
                        .unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let _ = resp.into_body().collect().await.unwrap();

            let sresp = stream_app
                .oneshot(
                    Request::builder()
                        .method("GET")
                        .uri("/stream-warn")
                        .header("x-synapse-message", "stream-req-42")
                        .header(
                            crate::trace_ctx::TRACEPARENT_HEADER,
                            "00-aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa-bbbbbbbbbbbbbbbb-01",
                        )
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap();
            let _ = sresp.into_body().collect().await.unwrap();
        }
        .with_subscriber(dispatch)
        .await;

        let _ = ledger.shutdown(Duration::from_secs(2)).await;
        let entries = store.entries();
        assert_eq!(entries.len(), 1);
        let resp_req_id = entries[0].request_id.clone();
        assert!(uuid::Uuid::parse_str(&resp_req_id).is_ok(), "{resp_req_id}");

        let spans = collector.exported_spans();
        let srv_span = spans
            .iter()
            .find(|s| s.name == "HTTP POST /typesafe/v1/systemone")
            .expect("missing Server span");
        let jev_span = spans
            .iter()
            .find(|s| s.name == "synapse.router.jev")
            .expect("missing synapse.router.jev span");

        assert!(srv_span.attributes.contains(&KeyValue::new(
            "synapse.request_id",
            OtelValue::from(resp_req_id.clone())
        )));
        assert!(srv_span.attributes.contains(&KeyValue::new(
            "synapse.tenant",
            OtelValue::from("safe-default")
        )));
        assert!(jev_span
            .attributes
            .contains(&KeyValue::new("synapse.outcome", OtelValue::from("ok"))));

        let raw = String::from_utf8(writer.0.lock().clone()).unwrap();
        let parsed_lines: Vec<serde_json::Value> = raw
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        let access_line = parsed_lines
            .iter()
            .find(|v| v["path"] == "/typesafe/v1/systemone")
            .expect("missing systemone access log line");
        assert_eq!(access_line["request_id"], resp_req_id);
        assert_eq!(access_line["tenant"], "safe-default");
        assert_eq!(access_line["agent_id"], "");

        let warn_line = parsed_lines
            .iter()
            .find(|v| v["message"] == "mid-stream body poll warning")
            .expect("missing mid-stream warning log line");
        assert_eq!(
            warn_line["span"]["trace_id"],
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
        assert!(warn_line["span"]["span_id"].as_str().is_some());
        assert_eq!(warn_line["span"]["request_id"], "stream-req-42");
    }
}
