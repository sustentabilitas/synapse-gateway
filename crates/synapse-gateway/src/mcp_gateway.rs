//! Governed multi-tenant MCP data plane (`GET /mcp/servers` and `ANY /mcp/{server}`).
//!
//! Terminates Streamable HTTP MCP sessions behind `GatewayAuth`, enforces
//! default-deny RBAC (`AccessPolicy`) at the HTTP boundary and per tool on
//! discovery, `tools/list`, and `tools/call`, binds `Mcp-Session-Id` ownership
//! to `(server, principal)` in a bounded LRU table, injects server-scoped
//! outbound credentials + verified `x-synapse-*` attribution headers via a
//! bounded LRU upstream `rmcp` client pool, screens tool arguments and results
//! via `GuardLane::Mcp`, and records `synapse_mcp_*` / `synapse_rbac_*` metrics
//! and `mcp_call` ledger rows.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, Request, State};
use axum::http::header::{CONTENT_LENGTH, HOST};
use axum::http::uri::Authority;
use axum::http::{Extensions, HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri};
use axum::response::{IntoResponse, Response};
use axum::routing::{any, get};
use axum::{Json, Router};
use bytes::BytesMut;
use futures::StreamExt;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientCapabilities, ClientInfo, ErrorCode,
    Implementation, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerInfo,
};
use rmcp::service::{RequestContext, RoleServer, RunningService, ServiceError};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::session::{SessionId, SessionManager};
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{ErrorData as McpError, RoleClient, ServerHandler, ServiceExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use synapse_identity::PeerSpiffeId;
use synapse_mcp::{is_valid_server_name, McpRegistry, RegisteredUpstream};
use tower::Service;

use crate::auth::TlsConnectionMarker;
use crate::error::GatewayError;
use crate::extensions::{ExtensionRequest, ExtensionSurface, ExtensionTarget, ExtensionVerdict};
use crate::gateway::{Gateway, GatewaySnapshot, RequestCtx};
use crate::guard::leaves::{mcp_argument_leaves, mcp_call_result_leaves};
use crate::guard::GuardLane;
use crate::ledger::UsageEntry;
use crate::quotas::{QuotaCheck, QuotaSurface, QuotaTarget};
use crate::server::{stamped_ctx_from_extensions, SharedRequestTraceMeta};

/// Maximum inbound MCP HTTP request body size (`16 MiB`).
const MAX_MCP_BODY_BYTES: usize = 16 * 1024 * 1024;
/// Maximum pooled upstream `rmcp` client connections across `(server, url, identity)`.
const MAX_POOLED_CLIENTS: usize = 256;
/// Maximum active inbound `Mcp-Session-Id` bindings tracked across all tenants/servers.
const MAX_MCP_SESSIONS: usize = 1024;
/// Maximum MCP tool name length in bytes.
const MAX_TOOL_NAME_LEN: usize = 128;
/// Maximum `Mcp-Session-Id` header value length in bytes.
const MAX_SESSION_ID_LEN: usize = 256;

const UPSTREAM_UNAVAILABLE_MESSAGE: &str = "upstream MCP server unavailable";
const MCP_QUOTA_EXCEEDED_CODE: ErrorCode = ErrorCode(-32004);

type UpstreamClient = RunningService<RoleClient, ClientInfo>;

/// Canonical server name validated at the HTTP boundary and forwarded into
/// [`GatewayMcpHandler`] via HTTP request extensions.
#[derive(Clone, Debug)]
struct ResolvedMcpServer(String);

/// Per-request [`GatewaySnapshot`] pinned at the HTTP boundary and forwarded
/// into [`GatewayMcpHandler`] via HTTP request extensions so HTTP-boundary RBAC
/// and inner MCP `list_tools` / `call_tool` evaluate the exact same snapshot.
#[derive(Clone)]
struct PinnedSnapshot(Arc<GatewaySnapshot>);

/// Public `GET /mcp/servers` catalog response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServerCatalog {
    pub version: String,
    pub servers: Vec<McpServerCatalogEntry>,
}

/// Single server entry in [`McpServerCatalog`] pointing to the governed gateway proxy URL.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct McpServerCatalogEntry {
    pub name: String,
    pub endpoint_url: String,
}

#[derive(Clone)]
struct CatalogState {
    gateway: Arc<Gateway>,
    registry: Arc<McpRegistry>,
    public_base_url: Option<String>,
}

#[derive(Clone)]
struct McpProxyState {
    gateway: Arc<Gateway>,
    session_manager: Arc<LocalSessionManager>,
    session_tracker: Arc<McpSessionTracker>,
    service: StreamableHttpService<GatewayMcpHandler, LocalSessionManager>,
}

/// Build the public MCP catalog (`GET /mcp/servers`) and Streamable HTTP proxy
/// (`ANY /mcp/{server}`) router. Callers wrap this router in `auth_middleware`.
pub fn mcp_public_and_proxy_router(
    gateway: Arc<Gateway>,
    registry: Arc<McpRegistry>,
    public_base_url: Option<String>,
) -> Router {
    mcp_public_and_proxy_router_with_limits(
        gateway,
        registry,
        public_base_url,
        MAX_POOLED_CLIENTS,
        MAX_MCP_SESSIONS,
    )
}

fn mcp_public_and_proxy_router_with_limits(
    gateway: Arc<Gateway>,
    registry: Arc<McpRegistry>,
    public_base_url: Option<String>,
    max_pooled_clients: usize,
    max_sessions: usize,
) -> Router {
    let catalog_router = Router::new()
        .route("/mcp/servers", get(list_mcp_servers))
        .with_state(CatalogState {
            gateway: gateway.clone(),
            registry: registry.clone(),
            public_base_url,
        });

    let handler = GatewayMcpHandler {
        gateway: gateway.clone(),
        registry,
        pool: Arc::new(McpClientPool::new(max_pooled_clients)),
    };
    let session_manager = Arc::new(LocalSessionManager::default());
    let session_tracker = Arc::new(McpSessionTracker::new(max_sessions));
    let service = StreamableHttpService::new(
        move || Ok(handler.clone()),
        session_manager.clone(),
        // `GatewayAuth` validates inbound `Host` / DPoP `htu`; cluster and ingress
        // deployments send non-loopback `Host` headers.
        StreamableHttpServerConfig::default().disable_allowed_hosts(),
    );

    let proxy_router = Router::new()
        .route(
            "/mcp/{server}",
            any(handle_mcp_http_request).layer(DefaultBodyLimit::max(MAX_MCP_BODY_BYTES)),
        )
        .with_state(McpProxyState {
            gateway,
            session_manager,
            session_tracker,
            service,
        });

    catalog_router.merge(proxy_router)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SessionPrincipal {
    tenant: String,
    workspace: Option<String>,
    user: Option<String>,
    agent_id: Option<String>,
    scopes: Vec<String>,
}

impl SessionPrincipal {
    fn from_ctx(ctx: &RequestCtx, tenant: &str) -> Self {
        let mut scopes: Vec<String> = ctx
            .scopes
            .iter()
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .collect();
        scopes.sort_unstable();
        scopes.dedup();
        Self {
            tenant: tenant.to_owned(),
            workspace: ctx
                .workspace
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            user: ctx
                .user
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            agent_id: ctx
                .agent_id
                .as_deref()
                .filter(|s| !s.is_empty())
                .map(str::to_owned),
            scopes,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SessionBinding {
    server: String,
    principal: SessionPrincipal,
}

struct TrackedSession {
    binding: SessionBinding,
    last_used: u64,
}

struct SessionTrackerInner {
    sessions: HashMap<String, TrackedSession>,
    clock: u64,
}

pub(crate) struct McpSessionTracker {
    inner: parking_lot::Mutex<SessionTrackerInner>,
    max_sessions: usize,
}

impl McpSessionTracker {
    pub(crate) fn new(max_sessions: usize) -> Self {
        Self {
            inner: parking_lot::Mutex::new(SessionTrackerInner {
                sessions: HashMap::new(),
                clock: 0,
            }),
            max_sessions: max_sessions.max(1),
        }
    }

    fn verify_and_touch(
        &self,
        session_id: &str,
        expected: &SessionBinding,
    ) -> Result<(), StatusCode> {
        let mut inner = self.inner.lock();
        let next_tick = inner.clock.saturating_add(1);
        if let Some(entry) = inner.sessions.get_mut(session_id) {
            if &entry.binding != expected {
                return Err(StatusCode::FORBIDDEN);
            }
            entry.last_used = next_tick;
            inner.clock = next_tick;
        }
        Ok(())
    }

    fn record_if_absent(&self, session_id: String, binding: SessionBinding) -> Vec<String> {
        let mut inner = self.inner.lock();
        inner.clock = inner.clock.saturating_add(1);
        let tick = inner.clock;

        if let Some(existing) = inner.sessions.get_mut(&session_id) {
            existing.last_used = tick;
            return Vec::new();
        }

        inner.sessions.insert(
            session_id.clone(),
            TrackedSession {
                binding,
                last_used: tick,
            },
        );

        let mut evicted = Vec::new();
        while inner.sessions.len() > self.max_sessions {
            let Some(lru_id) = inner
                .sessions
                .iter()
                .filter(|(k, _)| *k != &session_id)
                .min_by_key(|(_, v)| v.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            inner.sessions.remove(&lru_id);
            evicted.push(lru_id);
        }
        evicted
    }

    fn remove(&self, session_id: &str) {
        self.inner.lock().sessions.remove(session_id);
    }
}

fn validate_content_length(headers: &HeaderMap) -> Result<(), StatusCode> {
    let mut vals = headers.get_all(CONTENT_LENGTH).iter();
    let Some(first) = vals.next() else {
        return Ok(());
    };
    if vals.next().is_some() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let raw = first.to_str().map_err(|_| StatusCode::BAD_REQUEST)?.trim();
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return Err(StatusCode::BAD_REQUEST);
    }
    let parsed: usize = raw.parse().map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?;
    if parsed > MAX_MCP_BODY_BYTES {
        return Err(StatusCode::PAYLOAD_TOO_LARGE);
    }
    Ok(())
}

fn extract_single_session_id(headers: &HeaderMap) -> Result<Option<String>, StatusCode> {
    let mut vals = headers.get_all("mcp-session-id").iter();
    let Some(first) = vals.next() else {
        return Ok(None);
    };
    if vals.next().is_some() {
        return Err(StatusCode::BAD_REQUEST);
    }
    let raw = first.to_str().map_err(|_| StatusCode::BAD_REQUEST)?.trim();
    if raw.is_empty()
        || raw.len() > MAX_SESSION_ID_LEN
        || !raw.bytes().all(|b| b.is_ascii_graphic())
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    Ok(Some(raw.to_owned()))
}

enum BodyReadError {
    TooLarge,
    Malformed,
}

async fn read_bounded_body(body: Body, limit: usize) -> Result<Bytes, BodyReadError> {
    let mut out = BytesMut::new();
    let mut stream = body.into_data_stream();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res.map_err(|_| BodyReadError::Malformed)?;
        if out.len().saturating_add(chunk.len()) > limit {
            return Err(BodyReadError::TooLarge);
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out.freeze())
}

async fn handle_mcp_http_request(
    State(state): State<McpProxyState>,
    Path(server): Path<String>,
    req: Request,
) -> Response {
    let started = Instant::now();

    // Reject percent-encoded / non-canonical `/mcp/{server}` paths and invalid server names.
    if req.uri().path().strip_prefix("/mcp/") != Some(server.as_str())
        || !is_valid_server_name(&server)
    {
        return StatusCode::BAD_REQUEST.into_response();
    }

    if let Err(status) = validate_content_length(req.headers()) {
        return status.into_response();
    }

    let req_session_id = match extract_single_session_id(req.headers()) {
        Ok(sid) => sid,
        Err(status) => return status.into_response(),
    };

    let (mut parts, body) = req.into_parts();
    parts.extensions.insert(ResolvedMcpServer(server.clone()));

    let body_bytes = match read_bounded_body(body, MAX_MCP_BODY_BYTES).await {
        Ok(b) => b,
        Err(BodyReadError::TooLarge) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
        Err(BodyReadError::Malformed) => return StatusCode::BAD_REQUEST.into_response(),
    };

    let (mut ctx, request_id) = stamped_ctx_from_extensions(
        &parts.extensions,
        &parts.headers,
        &state.gateway.default_tenant,
    );
    ctx.tenant = ctx.tenant.filter(|s| !s.is_empty());
    let tenant = ctx
        .tenant
        .as_deref()
        .unwrap_or(&state.gateway.default_tenant)
        .to_string();

    // Gate server-level RBAC BEFORE touching `StreamableHttpService` / `LocalSessionManager`
    // so unauthorized callers cannot allocate sessions, open SSE streams, or enumerate servers.
    let snap = state.gateway.snapshot();
    let access_policy = &snap.access_policy;
    if access_policy.is_enforcing() && !access_policy.allows_mcp_server(&ctx, &tenant, &server) {
        state.gateway.metrics.rbac_decision("mcp", "deny");
        if parts.method == Method::POST {
            if let Ok(Value::Object(rpc_obj)) = serde_json::from_slice::<Value>(&body_bytes) {
                if let Some(raw_id) = rpc_obj.get("id") {
                    let rpc_id = match raw_id {
                        Value::String(_) | Value::Number(_) | Value::Null => raw_id.clone(),
                        _ => Value::Null,
                    };
                    let elapsed = started.elapsed().as_secs_f64();
                    match rpc_obj.get("method").and_then(Value::as_str) {
                        Some("tools/list") => {
                            if let Some((mut span, _)) = crate::trace_ctx::start_child_span(
                                "mcp.tools/list",
                                opentelemetry::trace::SpanKind::Client,
                                vec![
                                    opentelemetry::KeyValue::new("mcp.server", server.clone()),
                                    opentelemetry::KeyValue::new("synapse.tenant", tenant.clone()),
                                    opentelemetry::KeyValue::new("synapse.outcome", "denied"),
                                ],
                            ) {
                                span.finish_err("denied");
                            }
                            state
                                .gateway
                                .metrics
                                .mcp_request(&server, "_list", "denied", elapsed);
                        }
                        Some("tools/call") => {
                            if let Some(tool) = rpc_obj
                                .get("params")
                                .and_then(|p| p.get("name"))
                                .and_then(Value::as_str)
                                .filter(|t| {
                                    !t.trim().is_empty()
                                        && t.len() <= MAX_TOOL_NAME_LEN
                                        && !t.chars().any(char::is_control)
                                })
                            {
                                if let Some((mut span, _)) = crate::trace_ctx::start_child_span(
                                    "mcp.tools/call",
                                    opentelemetry::trace::SpanKind::Client,
                                    vec![
                                        opentelemetry::KeyValue::new("mcp.server", server.clone()),
                                        opentelemetry::KeyValue::new("mcp.tool", tool.to_string()),
                                        opentelemetry::KeyValue::new(
                                            "synapse.tenant",
                                            tenant.clone(),
                                        ),
                                        opentelemetry::KeyValue::new("synapse.outcome", "denied"),
                                    ],
                                ) {
                                    span.finish_err("denied");
                                }
                                state
                                    .gateway
                                    .metrics
                                    .mcp_request(&server, tool, "denied", elapsed);
                                enqueue_mcp_usage(
                                    &state.gateway,
                                    &snap,
                                    &ctx,
                                    &tenant,
                                    &server,
                                    tool,
                                    &request_id,
                                    "denied",
                                );
                            }
                        }
                        _ => {}
                    }
                    let err_payload = json!({
                        "jsonrpc": "2.0",
                        "id": rpc_id,
                        "error": {
                            "code": -32003,
                            "message": format!("Access denied to MCP server '{server}'"),
                        }
                    });
                    return (StatusCode::OK, Json(err_payload)).into_response();
                }
            }
        }
        return StatusCode::FORBIDDEN.into_response();
    }

    // Verify `(server, principal)` ownership on any incoming `Mcp-Session-Id` before
    // `StreamableHttpService` can access, stream, notify, or delete the session.
    let expected_binding = SessionBinding {
        server: server.clone(),
        principal: SessionPrincipal::from_ctx(&ctx, &tenant),
    };
    if let Some(ref sid) = req_session_id {
        if let Err(status) = state
            .session_tracker
            .verify_and_touch(sid, &expected_binding)
        {
            return status.into_response();
        }
    }

    let is_delete = parts.method == Method::DELETE;
    parts.extensions.insert(PinnedSnapshot(Arc::clone(&snap)));
    if let Some(scope) = crate::trace_ctx::current_trace_scope() {
        parts.extensions.insert(scope);
    }
    let rebuilt_req = Request::from_parts(parts, Body::from(body_bytes));
    let mut svc = state.service.clone();
    let response = match Service::call(&mut svc, rebuilt_req).await {
        Ok(r) => r.map(Body::new).into_response(),
        Err(never) => match never {},
    };

    if is_delete || response.status() == StatusCode::NOT_FOUND {
        if let Some(ref sid) = req_session_id {
            state.session_tracker.remove(sid);
        }
    } else if let Some(resp_sid) = response
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let evicted = state
            .session_tracker
            .record_if_absent(resp_sid.to_owned(), expected_binding);
        for evicted_id in evicted {
            let sid: SessionId = evicted_id.into();
            let _ = state.session_manager.close_session(&sid).await;
        }
    }

    response
}

async fn list_mcp_servers(
    State(state): State<CatalogState>,
    headers: HeaderMap,
    uri: Uri,
    extensions: Extensions,
) -> Response {
    let (mut ctx, request_id) =
        stamped_ctx_from_extensions(&extensions, &headers, &state.gateway.default_tenant);
    ctx.tenant = ctx.tenant.filter(|s| !s.is_empty());
    let mut tenant = ctx
        .tenant
        .as_deref()
        .unwrap_or(&state.gateway.default_tenant)
        .to_string();

    let gateway_base = match resolve_gateway_base_url(
        state.public_base_url.as_deref(),
        &headers,
        &uri,
        &extensions,
    ) {
        Ok(base) => base,
        Err(status) => return status.into_response(),
    };

    let snap = state.gateway.snapshot();
    if snap.extensions.is_active_for(ExtensionSurface::Mcp) {
        let ext_req = ExtensionRequest {
            request_id: &request_id,
            surface: ExtensionSurface::Mcp,
            operation: "list_servers",
            method: "GET",
            path: "/mcp/servers",
            default_tenant: &state.gateway.default_tenant,
            target: ExtensionTarget::default(),
            inbound_headers: &headers,
        };
        match snap
            .extensions
            .evaluate(ctx, &ext_req, &state.gateway.metrics)
            .await
        {
            ExtensionVerdict::Allow(mut updated_ctx) => {
                updated_ctx.tenant = updated_ctx.tenant.filter(|s| !s.is_empty());
                if let Some(tm) = extensions.get::<SharedRequestTraceMeta>() {
                    tm.record_ctx(&updated_ctx, &state.gateway.default_tenant);
                }
                tenant = updated_ctx
                    .tenant
                    .as_deref()
                    .unwrap_or(&state.gateway.default_tenant)
                    .to_string();
                ctx = updated_ctx;
            }
            ExtensionVerdict::Deny { .. } => return StatusCode::FORBIDDEN.into_response(),
            ExtensionVerdict::Unavailable { .. } => {
                return StatusCode::SERVICE_UNAVAILABLE.into_response()
            }
        }
    }

    let mut quota_lease = match state.gateway.quota_tracker.acquire_observed(
        &snap.quota_policy,
        &QuotaCheck {
            surface: QuotaSurface::Mcp,
            default_tenant: &state.gateway.default_tenant,
            ctx: &ctx,
            target: QuotaTarget::default(),
            estimated_input_tokens: 0,
        },
        &state.gateway.metrics,
    ) {
        Ok(lease) => lease,
        Err(rej) => return GatewayError::from(rej).into_response(),
    };

    let policy = &snap.access_policy;
    let servers = state
        .registry
        .list()
        .into_iter()
        .filter(|s| policy.allows_mcp_server(&ctx, &tenant, &s.name))
        .map(|s| McpServerCatalogEntry {
            endpoint_url: format!("{gateway_base}/mcp/{}", s.name),
            name: s.name,
        })
        .collect();

    quota_lease.record_usage(0, 0.0);

    Json(McpServerCatalog {
        version: "1.0".into(),
        servers,
    })
    .into_response()
}

fn resolve_gateway_base_url(
    public_base_url: Option<&str>,
    headers: &HeaderMap,
    uri: &Uri,
    extensions: &Extensions,
) -> Result<String, StatusCode> {
    if let Some(raw) = public_base_url {
        return synapse_a2a::validate_public_base_url(raw)
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR);
    }

    let uri_https = match uri.scheme_str() {
        Some(s) if s.eq_ignore_ascii_case("https") => true,
        Some(s) if s.eq_ignore_ascii_case("http") => false,
        Some(_) => return Err(StatusCode::BAD_REQUEST),
        None => false,
    };

    let is_https = extensions.get::<TlsConnectionMarker>().is_some()
        || extensions
            .get::<PeerSpiffeId>()
            .is_some_and(|p| p.0.is_some())
        || extensions.get::<synapse_a2a::A2aHttpsExtension>().is_some()
        || uri_https;
    let scheme = if is_https { "https" } else { "http" };

    let mut host_values = headers.get_all(HOST).iter();
    let host_authority = match (host_values.next(), host_values.next()) {
        (None, _) => None,
        (Some(_), Some(_)) => return Err(StatusCode::BAD_REQUEST),
        (Some(val), None) => {
            let raw = val.to_str().map_err(|_| StatusCode::BAD_REQUEST)?;
            Some(validate_authority(raw)?)
        }
    };

    let uri_authority = match uri.authority() {
        Some(auth) => Some(validate_authority(auth.as_str())?),
        None => None,
    };

    let authority = match (host_authority, uri_authority) {
        (Some(h), Some(u)) => {
            if !h.eq_ignore_ascii_case(&u) {
                return Err(StatusCode::BAD_REQUEST);
            }
            h
        }
        (Some(h), None) => h,
        (None, Some(u)) => u,
        (None, None) => "localhost".to_owned(),
    };

    Ok(format!("{scheme}://{authority}"))
}

fn validate_authority(raw: &str) -> Result<String, StatusCode> {
    if raw.is_empty()
        || raw.ends_with(':')
        || raw.bytes().any(|b| {
            b <= 0x20 || b >= 0x7f || matches!(b, b'/' | b'?' | b'#' | b'@' | b'\\' | b'%')
        })
    {
        return Err(StatusCode::BAD_REQUEST);
    }

    let auth = raw
        .parse::<Authority>()
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    if auth.host().is_empty() || !auth.as_str().eq_ignore_ascii_case(raw) {
        return Err(StatusCode::BAD_REQUEST);
    }

    let parsed =
        reqwest::Url::parse(&format!("http://{raw}")).map_err(|_| StatusCode::BAD_REQUEST)?;
    if parsed.host_str().is_none_or(str::is_empty)
        || !parsed.username().is_empty()
        || parsed.password().is_some()
        || parsed.path() != "/"
        || parsed.query().is_some()
        || parsed.fragment().is_some()
    {
        return Err(StatusCode::BAD_REQUEST);
    }

    Ok(auth.as_str().to_ascii_lowercase())
}

/// Cache key for a pooled upstream `rmcp` client.
///
/// Header values may hold server-scoped credentials, so [`std::fmt::Debug`]
/// always redacts every header value.
#[derive(Clone, PartialEq, Eq, Hash)]
pub(crate) struct PoolKey {
    pub(crate) server_name: String,
    pub(crate) upstream_url: String,
    pub(crate) headers: Vec<(String, String)>,
}

struct RedactedPairList<'a>(&'a [(String, String)]);

impl std::fmt::Debug for RedactedPairList<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut map = f.debug_map();
        for (name, _) in self.0 {
            map.entry(name, &"[REDACTED]");
        }
        map.finish()
    }
}

impl std::fmt::Debug for PoolKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PoolKey")
            .field("server_name", &self.server_name)
            .field("upstream_url", &self.upstream_url)
            .field("headers", &RedactedPairList(&self.headers))
            .finish()
    }
}

fn is_filtered_static_header(lower_name: &str) -> bool {
    lower_name.starts_with("x-synapse-")
        || lower_name == "x-request-id"
        || matches!(
            lower_name,
            "accept" | "mcp-session-id" | "mcp-protocol-version" | "last-event-id"
        )
}

fn build_upstream_headers(
    upstream: &RegisteredUpstream,
    ctx: &RequestCtx,
    tenant: &str,
) -> Result<(PoolKey, HashMap<HeaderName, HeaderValue>), ()> {
    let mut merged: BTreeMap<String, String> = BTreeMap::new();

    for (raw_name, raw_val) in &upstream.headers {
        let lower = raw_name.trim().to_ascii_lowercase();
        if lower.is_empty() || is_filtered_static_header(&lower) {
            continue;
        }
        merged.insert(lower, raw_val.clone());
    }

    let mut stamp_synapse = |name: &'static str, val: Option<&str>| {
        if let Some(v) = val.filter(|s| !s.is_empty()) {
            if HeaderValue::from_str(v).is_ok() {
                merged.insert(name.to_string(), v.to_string());
            }
        }
    };
    stamp_synapse("x-synapse-tenant", Some(tenant));
    stamp_synapse("x-synapse-workspace", ctx.workspace.as_deref());
    stamp_synapse("x-synapse-user", ctx.user.as_deref());
    stamp_synapse("x-synapse-agent-id", ctx.agent_id.as_deref());

    let mut header_map = HashMap::with_capacity(merged.len());
    let mut sorted_pairs = Vec::with_capacity(merged.len());
    for (name, val) in merged {
        let hn = HeaderName::from_bytes(name.as_bytes()).map_err(|_| ())?;
        let hv = HeaderValue::from_str(&val).map_err(|_| ())?;
        header_map.insert(hn, hv);
        sorted_pairs.push((name, val));
    }

    let key = PoolKey {
        server_name: upstream.name.clone(),
        upstream_url: upstream.url.clone(),
        headers: sorted_pairs,
    };
    Ok((key, header_map))
}

struct PooledEntry {
    client: Arc<UpstreamClient>,
    last_used: u64,
}

struct PoolInner {
    entries: HashMap<PoolKey, PooledEntry>,
    clock: u64,
}

pub(crate) struct McpClientPool {
    inner: parking_lot::Mutex<PoolInner>,
    max_entries: usize,
}

impl McpClientPool {
    pub(crate) fn new(max_entries: usize) -> Self {
        Self {
            inner: parking_lot::Mutex::new(PoolInner {
                entries: HashMap::new(),
                clock: 0,
            }),
            max_entries: max_entries.max(1),
        }
    }

    fn sweep_stale(entries: &mut HashMap<PoolKey, PooledEntry>, registry: &McpRegistry) {
        entries.retain(|k, _| {
            registry
                .get(&k.server_name)
                .is_some_and(|u| u.url == k.upstream_url)
        });
    }

    fn lookup_cached(&self, registry: &McpRegistry, key: &PoolKey) -> Option<Arc<UpstreamClient>> {
        let mut inner = self.inner.lock();
        Self::sweep_stale(&mut inner.entries, registry);
        inner.clock = inner.clock.saturating_add(1);
        let tick = inner.clock;
        if let Some(entry) = inner.entries.get_mut(key) {
            entry.last_used = tick;
            return Some(entry.client.clone());
        }
        None
    }

    fn insert_connected(
        &self,
        registry: &McpRegistry,
        key: PoolKey,
        client: Arc<UpstreamClient>,
    ) -> Arc<UpstreamClient> {
        let mut inner = self.inner.lock();
        Self::sweep_stale(&mut inner.entries, registry);
        inner.clock = inner.clock.saturating_add(1);
        let tick = inner.clock;

        if let Some(existing) = inner.entries.get_mut(&key) {
            existing.last_used = tick;
            return existing.client.clone();
        }

        let still_valid = registry
            .get(&key.server_name)
            .is_some_and(|u| u.url == key.upstream_url);
        if !still_valid {
            return client;
        }

        while inner.entries.len() >= self.max_entries {
            let Some(lru_key) = inner
                .entries
                .iter()
                .min_by_key(|(_, v)| v.last_used)
                .map(|(k, _)| k.clone())
            else {
                break;
            };
            inner.entries.remove(&lru_key);
        }

        inner.entries.insert(
            key,
            PooledEntry {
                client: client.clone(),
                last_used: tick,
            },
        );
        client
    }

    pub(crate) fn evict(&self, key: &PoolKey) {
        self.inner.lock().entries.remove(key);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.inner.lock().entries.len()
    }

    async fn get_or_connect_with_key(
        &self,
        registry: &McpRegistry,
        upstream: &RegisteredUpstream,
        key: &PoolKey,
        header_map: HashMap<HeaderName, HeaderValue>,
    ) -> Result<Arc<UpstreamClient>, ()> {
        if let Some(cached) = self.lookup_cached(registry, key) {
            return Ok(cached);
        }

        let config = StreamableHttpClientTransportConfig::with_uri(upstream.url.clone())
            .custom_headers(header_map);
        let transport = StreamableHttpClientTransport::from_config(config);
        let client_info = ClientInfo::new(
            ClientCapabilities::default(),
            Implementation::new("synapse-gateway-mcp", env!("CARGO_PKG_VERSION")),
        );
        let connected = client_info.serve(transport).await.map_err(|err| {
            tracing::warn!(
                target: "synapse::mcp",
                server = %upstream.name,
                error = %err,
                "failed to connect to upstream MCP server"
            );
        })?;

        Ok(self.insert_connected(registry, key.clone(), Arc::new(connected)))
    }

    #[cfg(test)]
    async fn get_or_connect(
        &self,
        registry: &McpRegistry,
        upstream: &RegisteredUpstream,
        ctx: &RequestCtx,
        tenant: &str,
    ) -> Result<(PoolKey, Arc<UpstreamClient>), ()> {
        let (key, header_map) = build_upstream_headers(upstream, ctx, tenant)?;
        let client = self
            .get_or_connect_with_key(registry, upstream, &key, header_map)
            .await?;
        Ok((key, client))
    }
}

struct McpRequestMeta {
    snap: Arc<GatewaySnapshot>,
    server: String,
    ctx: RequestCtx,
    tenant: String,
    request_id: String,
    headers: HeaderMap,
    trace_scope: Option<crate::trace_ctx::TaskTraceScope>,
    trace_meta: Option<SharedRequestTraceMeta>,
}

fn extract_request_meta(
    gateway: &Gateway,
    context: &RequestContext<RoleServer>,
) -> Result<McpRequestMeta, McpError> {
    let parts = context
        .extensions
        .get::<axum::http::request::Parts>()
        .ok_or_else(|| McpError::internal_error("missing HTTP request context", None))?;
    extract_request_meta_from_parts(gateway, parts)
}

fn extract_request_meta_from_parts(
    gateway: &Gateway,
    parts: &axum::http::request::Parts,
) -> Result<McpRequestMeta, McpError> {
    let server = match parts.extensions.get::<ResolvedMcpServer>() {
        Some(ResolvedMcpServer(s)) => s.as_str(),
        None => parts
            .uri
            .path()
            .strip_prefix("/mcp/")
            .filter(|rest| !rest.is_empty() && !rest.contains('/'))
            .ok_or_else(|| McpError::invalid_request("Invalid MCP server path", None))?,
    };

    if !is_valid_server_name(server) {
        return Err(McpError::invalid_request(
            "Invalid Request: malformed MCP server name",
            None,
        ));
    }

    let snap = parts
        .extensions
        .get::<PinnedSnapshot>()
        .map(|p| Arc::clone(&p.0))
        .unwrap_or_else(|| gateway.snapshot());

    let (mut ctx, request_id) =
        stamped_ctx_from_extensions(&parts.extensions, &parts.headers, &gateway.default_tenant);
    ctx.tenant = ctx.tenant.filter(|s| !s.is_empty());
    let tenant = ctx
        .tenant
        .as_deref()
        .unwrap_or(&gateway.default_tenant)
        .to_string();

    Ok(McpRequestMeta {
        snap,
        server: server.to_string(),
        ctx,
        tenant,
        request_id,
        headers: parts.headers.clone(),
        trace_scope: parts
            .extensions
            .get::<crate::trace_ctx::TaskTraceScope>()
            .cloned(),
        trace_meta: parts.extensions.get::<SharedRequestTraceMeta>().cloned(),
    })
}

#[allow(clippy::too_many_arguments)]
fn enqueue_mcp_usage(
    gateway: &Gateway,
    snap: &GatewaySnapshot,
    ctx: &RequestCtx,
    tenant: &str,
    server: &str,
    tool: &str,
    request_id: &str,
    status: &'static str,
) {
    let route = format!("mcp:{server}");
    let attr = Gateway::attribution_of_snap(snap, ctx, &route);
    gateway.ledger.enqueue(UsageEntry {
        ts: chrono::Utc::now(),
        tenant: tenant.to_string(),
        workspace: attr.workspace,
        user: attr.user,
        agent_id: attr.agent_id,
        thread: attr.thread,
        message: attr.message,
        route,
        provider: "mcp".into(),
        model: format!("{server}/{tool}"),
        lane: "mcp".into(),
        input_tokens: 0,
        output_tokens: 0,
        cost_usd: 0.0,
        request_id: request_id.to_string(),
        status: status.into(),
        op: "mcp_call".into(),
        user_task_type: attr.user_task_type,
        ai_task_type: attr.ai_task_type,
        score: None,
        confidence: None,
        tier: None,
        outcome: None,
        task_id: None,
        approval_digest: None,
        approval_event_seq: None,
    });
}

enum UpstreamCallFailure {
    Rpc(McpError),
    Transport,
}

#[derive(Clone)]
struct GatewayMcpHandler {
    gateway: Arc<Gateway>,
    registry: Arc<McpRegistry>,
    pool: Arc<McpClientPool>,
}

fn finish_mcp_span(span: &mut crate::trace_ctx::ActiveSpan, tenant: &str, outcome: &'static str) {
    span.set_attributes([
        opentelemetry::KeyValue::new("synapse.tenant", tenant.to_string()),
        opentelemetry::KeyValue::new("synapse.outcome", outcome),
    ]);
    if outcome == "ok" {
        span.finish_ok();
    } else {
        span.finish_err(outcome);
    }
}

impl GatewayMcpHandler {
    fn timeout_duration(&self) -> Duration {
        self.gateway.timeouts.first_chunk
    }

    async fn run_in_request_scope<F, T>(&self, meta: &McpRequestMeta, fut: F) -> T
    where
        F: std::future::Future<Output = T>,
    {
        use tracing::Instrument as _;

        match meta.trace_scope.clone() {
            Some(parent_scope) => {
                let trace_id = parent_scope.trace_id_hex();
                let span_id = parent_scope.span_id_hex();
                let req_span = tracing::info_span!(
                    "request",
                    trace_id = %trace_id,
                    span_id = %span_id,
                    request_id = %meta.request_id,
                );
                crate::trace_ctx::with_trace_scope(parent_scope, fut.instrument(req_span)).await
            }
            None => fut.await,
        }
    }

    async fn list_tools_scoped(
        &self,
        request: Option<PaginatedRequestParams>,
        mut meta: McpRequestMeta,
    ) -> Result<ListToolsResult, McpError> {
        let started = Instant::now();
        let snap = Arc::clone(&meta.snap);
        let access_policy = &snap.access_policy;

        let (mut mcp_span, mcp_scope) = crate::trace_ctx::start_span_or_child(
            self.gateway.tracer(),
            "mcp.tools/list",
            opentelemetry::trace::SpanKind::Client,
            vec![
                opentelemetry::KeyValue::new("mcp.server", meta.server.clone()),
                opentelemetry::KeyValue::new("synapse.tenant", meta.tenant.clone()),
            ],
        );

        let outcome_res: Result<ListToolsResult, (&'static str, McpError)> =
            crate::trace_ctx::with_trace_scope(mcp_scope, async {
                if access_policy.is_enforcing() {
                    if !access_policy.allows_mcp_server(&meta.ctx, &meta.tenant, &meta.server) {
                        self.gateway.metrics.rbac_decision("mcp", "deny");
                        self.gateway.metrics.mcp_request(
                            &meta.server,
                            "_list",
                            "denied",
                            started.elapsed().as_secs_f64(),
                        );
                        return Err((
                            "denied",
                            McpError::new(
                                ErrorCode(-32003),
                                format!("Access denied to MCP server '{}'", meta.server),
                                None,
                            ),
                        ));
                    }
                    self.gateway.metrics.rbac_decision("mcp", "allow");
                }

                if snap.extensions.is_active_for(ExtensionSurface::Mcp) {
                    let req_path = format!("/mcp/{}", meta.server);
                    let ext_req = ExtensionRequest {
                        request_id: &meta.request_id,
                        surface: ExtensionSurface::Mcp,
                        operation: "tools/list",
                        method: "POST",
                        path: &req_path,
                        default_tenant: &self.gateway.default_tenant,
                        target: ExtensionTarget {
                            server: Some(meta.server.clone()),
                            ..Default::default()
                        },
                        inbound_headers: &meta.headers,
                    };
                    match snap
                        .extensions
                        .evaluate(meta.ctx.clone(), &ext_req, &self.gateway.metrics)
                        .await
                    {
                        ExtensionVerdict::Allow(mut updated_ctx) => {
                            updated_ctx.tenant = updated_ctx.tenant.filter(|s| !s.is_empty());
                            if let Some(ref tm) = meta.trace_meta {
                                tm.record_ctx(&updated_ctx, &self.gateway.default_tenant);
                            }
                            meta.tenant = updated_ctx
                                .tenant
                                .as_deref()
                                .unwrap_or(&self.gateway.default_tenant)
                                .to_string();
                            meta.ctx = updated_ctx;
                        }
                        ExtensionVerdict::Deny { reason, .. } => {
                            self.gateway.metrics.mcp_request(
                                &meta.server,
                                "_list",
                                "denied",
                                started.elapsed().as_secs_f64(),
                            );
                            return Err(("denied", McpError::new(ErrorCode(-32003), reason, None)));
                        }
                        ExtensionVerdict::Unavailable { extension } => {
                            self.gateway.metrics.mcp_request(
                                &meta.server,
                                "_list",
                                "upstream_error",
                                started.elapsed().as_secs_f64(),
                            );
                            return Err((
                                "upstream_error",
                                McpError::new(
                                    ErrorCode(-32002),
                                    format!("Service extension '{extension}' unavailable"),
                                    None,
                                ),
                            ));
                        }
                    }
                }

                let Some(upstream) = self.registry.get(&meta.server) else {
                    return Err((
                        "not_found",
                        McpError::new(
                            ErrorCode(-32004),
                            format!("Unknown or expired MCP server '{}'", meta.server),
                            None,
                        ),
                    ));
                };

                let mut quota_lease = match self.gateway.quota_tracker.acquire_observed(
                    &snap.quota_policy,
                    &QuotaCheck {
                        surface: QuotaSurface::Mcp,
                        default_tenant: &self.gateway.default_tenant,
                        ctx: &meta.ctx,
                        target: QuotaTarget {
                            mcp_server: Some(&meta.server),
                            ..Default::default()
                        },
                        estimated_input_tokens: 0,
                    },
                    &self.gateway.metrics,
                ) {
                    Ok(lease) => lease,
                    Err(rej) => {
                        self.gateway.metrics.mcp_request(
                            &meta.server,
                            "_list",
                            "rate_limited",
                            started.elapsed().as_secs_f64(),
                        );
                        return Err((
                            "rate_limited",
                            McpError::new(
                                MCP_QUOTA_EXCEEDED_CODE,
                                format!("quota exceeded: {}", rej.message),
                                None,
                            ),
                        ));
                    }
                };

                let Ok((key, header_map)) =
                    build_upstream_headers(&upstream, &meta.ctx, &meta.tenant)
                else {
                    self.gateway.metrics.mcp_request(
                        &meta.server,
                        "_list",
                        "upstream_error",
                        started.elapsed().as_secs_f64(),
                    );
                    return Err((
                        "upstream_error",
                        McpError::internal_error(UPSTREAM_UNAVAILABLE_MESSAGE, None),
                    ));
                };

                let timeout = self.timeout_duration();
                let rpc_res = tokio::time::timeout(timeout, async {
                    let client = self
                        .pool
                        .get_or_connect_with_key(&self.registry, &upstream, &key, header_map)
                        .await
                        .map_err(|()| UpstreamCallFailure::Transport)?;
                    match client.list_tools(request).await {
                        Ok(res) => Ok(res),
                        Err(ServiceError::McpError(mcp_err)) => {
                            Err(UpstreamCallFailure::Rpc(mcp_err))
                        }
                        Err(err) => {
                            tracing::warn!(
                                target: "synapse::mcp",
                                server = %meta.server,
                                error = %err,
                                "upstream MCP list_tools transport error"
                            );
                            Err(UpstreamCallFailure::Transport)
                        }
                    }
                })
                .await;

                let mut result = match rpc_res {
                    Ok(Ok(r)) => r,
                    Ok(Err(UpstreamCallFailure::Rpc(_))) => {
                        self.gateway.metrics.mcp_request(
                            &meta.server,
                            "_list",
                            "upstream_error",
                            started.elapsed().as_secs_f64(),
                        );
                        return Err((
                            "upstream_error",
                            McpError::internal_error(UPSTREAM_UNAVAILABLE_MESSAGE, None),
                        ));
                    }
                    Ok(Err(UpstreamCallFailure::Transport)) | Err(_) => {
                        self.pool.evict(&key);
                        if rpc_res.is_err() {
                            tracing::warn!(
                                target: "synapse::mcp",
                                server = %meta.server,
                                ?timeout,
                                "upstream MCP list_tools timed out"
                            );
                        }
                        self.gateway.metrics.mcp_request(
                            &meta.server,
                            "_list",
                            "upstream_error",
                            started.elapsed().as_secs_f64(),
                        );
                        return Err((
                            "upstream_error",
                            McpError::internal_error(UPSTREAM_UNAVAILABLE_MESSAGE, None),
                        ));
                    }
                };

                if access_policy.is_enforcing() {
                    result.tools.retain(|t| {
                        access_policy.allows_mcp_tool(
                            &meta.ctx,
                            &meta.tenant,
                            &meta.server,
                            t.name.as_ref(),
                        )
                    });
                }

                quota_lease.record_usage(0, 0.0);
                self.gateway.metrics.mcp_request(
                    &meta.server,
                    "_list",
                    "ok",
                    started.elapsed().as_secs_f64(),
                );
                Ok(result)
            })
            .await;

        match outcome_res {
            Ok(result) => {
                finish_mcp_span(&mut mcp_span, &meta.tenant, "ok");
                Ok(result)
            }
            Err((outcome, err)) => {
                finish_mcp_span(&mut mcp_span, &meta.tenant, outcome);
                Err(err)
            }
        }
    }

    async fn call_tool_scoped(
        &self,
        mut request: CallToolRequestParams,
        mut meta: McpRequestMeta,
    ) -> Result<CallToolResult, McpError> {
        let started = Instant::now();
        let snap = Arc::clone(&meta.snap);
        let tool = request.name.to_string();

        if tool.trim().is_empty()
            || tool.len() > MAX_TOOL_NAME_LEN
            || tool.chars().any(char::is_control)
        {
            return Err(McpError::invalid_params(
                "Invalid params: malformed tool name",
                None,
            ));
        }

        let (mut mcp_span, mcp_scope) = crate::trace_ctx::start_span_or_child(
            self.gateway.tracer(),
            "mcp.tools/call",
            opentelemetry::trace::SpanKind::Client,
            vec![
                opentelemetry::KeyValue::new("mcp.server", meta.server.clone()),
                opentelemetry::KeyValue::new("mcp.tool", tool.clone()),
                opentelemetry::KeyValue::new("synapse.tenant", meta.tenant.clone()),
            ],
        );

        let outcome_res: Result<(CallToolResult, &'static str), (&'static str, McpError)> =
            crate::trace_ctx::with_trace_scope(mcp_scope, async {
                // Step 1 — RBAC check (before `registry.get` when enforcing so unauthorized
                // callers cannot enumerate registered vs unregistered MCP servers).
                let access_policy = &snap.access_policy;
                if access_policy.is_enforcing() {
                    if !access_policy.allows_mcp_tool(&meta.ctx, &meta.tenant, &meta.server, &tool)
                    {
                        self.gateway.metrics.rbac_decision("mcp", "deny");
                        self.gateway.metrics.mcp_request(
                            &meta.server,
                            &tool,
                            "denied",
                            started.elapsed().as_secs_f64(),
                        );
                        enqueue_mcp_usage(
                            &self.gateway,
                            &snap,
                            &meta.ctx,
                            &meta.tenant,
                            &meta.server,
                            &tool,
                            &meta.request_id,
                            "denied",
                        );
                        return Err((
                            "denied",
                            McpError::new(
                                ErrorCode(-32003),
                                format!(
                                    "Access denied for tool '{tool}' on MCP server '{}'",
                                    meta.server
                                ),
                                None,
                            ),
                        ));
                    }
                    self.gateway.metrics.rbac_decision("mcp", "allow");
                }

                if snap.extensions.is_active_for(ExtensionSurface::Mcp) {
                    let req_path = format!("/mcp/{}", meta.server);
                    let ext_req = ExtensionRequest {
                        request_id: &meta.request_id,
                        surface: ExtensionSurface::Mcp,
                        operation: "tools/call",
                        method: "POST",
                        path: &req_path,
                        default_tenant: &self.gateway.default_tenant,
                        target: ExtensionTarget {
                            server: Some(meta.server.clone()),
                            tool: Some(tool.clone()),
                            ..Default::default()
                        },
                        inbound_headers: &meta.headers,
                    };
                    match snap
                        .extensions
                        .evaluate(meta.ctx.clone(), &ext_req, &self.gateway.metrics)
                        .await
                    {
                        ExtensionVerdict::Allow(mut updated_ctx) => {
                            updated_ctx.tenant = updated_ctx.tenant.filter(|s| !s.is_empty());
                            if let Some(ref tm) = meta.trace_meta {
                                tm.record_ctx(&updated_ctx, &self.gateway.default_tenant);
                            }
                            meta.tenant = updated_ctx
                                .tenant
                                .as_deref()
                                .unwrap_or(&self.gateway.default_tenant)
                                .to_string();
                            meta.ctx = updated_ctx;
                        }
                        ExtensionVerdict::Deny { reason, .. } => {
                            self.gateway.metrics.mcp_request(
                                &meta.server,
                                &tool,
                                "denied",
                                started.elapsed().as_secs_f64(),
                            );
                            enqueue_mcp_usage(
                                &self.gateway,
                                &snap,
                                &meta.ctx,
                                &meta.tenant,
                                &meta.server,
                                &tool,
                                &meta.request_id,
                                "denied",
                            );
                            return Err(("denied", McpError::new(ErrorCode(-32003), reason, None)));
                        }
                        ExtensionVerdict::Unavailable { extension } => {
                            self.gateway.metrics.mcp_request(
                                &meta.server,
                                &tool,
                                "upstream_error",
                                started.elapsed().as_secs_f64(),
                            );
                            enqueue_mcp_usage(
                                &self.gateway,
                                &snap,
                                &meta.ctx,
                                &meta.tenant,
                                &meta.server,
                                &tool,
                                &meta.request_id,
                                "error",
                            );
                            return Err((
                                "upstream_error",
                                McpError::new(
                                    ErrorCode(-32002),
                                    format!("Service extension '{extension}' unavailable"),
                                    None,
                                ),
                            ));
                        }
                    }
                }

                // Step 2 — Resolve server, enforce quotas, & run Input Guardrails (`GuardLane::Mcp`).
                let Some(upstream) = self.registry.get(&meta.server) else {
                    return Err((
                        "not_found",
                        McpError::new(
                            ErrorCode(-32004),
                            format!("Unknown or expired MCP server '{}'", meta.server),
                            None,
                        ),
                    ));
                };

                let mut quota_lease = match self.gateway.quota_tracker.acquire_observed(
                    &snap.quota_policy,
                    &QuotaCheck {
                        surface: QuotaSurface::Mcp,
                        default_tenant: &self.gateway.default_tenant,
                        ctx: &meta.ctx,
                        target: QuotaTarget {
                            mcp_server: Some(&meta.server),
                            ..Default::default()
                        },
                        estimated_input_tokens: 0,
                    },
                    &self.gateway.metrics,
                ) {
                    Ok(lease) => lease,
                    Err(rej) => {
                        self.gateway.metrics.mcp_request(
                            &meta.server,
                            &tool,
                            "rate_limited",
                            started.elapsed().as_secs_f64(),
                        );
                        enqueue_mcp_usage(
                            &self.gateway,
                            &snap,
                            &meta.ctx,
                            &meta.tenant,
                            &meta.server,
                            &tool,
                            &meta.request_id,
                            "rate_limited",
                        );
                        return Err((
                            "rate_limited",
                            McpError::new(
                                MCP_QUOTA_EXCEEDED_CODE,
                                format!("quota exceeded: {}", rej.message),
                                None,
                            ),
                        ));
                    }
                };

                let policy = upstream.policy.as_deref().unwrap_or("default");
                let route = format!("mcp:{}", meta.server);

                if let Err(err) = self
                    .gateway
                    .guard_lane(
                        &snap,
                        &route,
                        Some(policy),
                        GuardLane::Mcp,
                        mcp_argument_leaves(&mut request.arguments),
                        &meta.ctx,
                        &meta.request_id,
                        Some(&mut quota_lease),
                    )
                    .await
                {
                    match err {
                        GatewayError::ContentBlocked {
                            policy,
                            scanners,
                            patterns,
                        } => {
                            self.gateway.metrics.mcp_request(
                                &meta.server,
                                &tool,
                                "blocked",
                                started.elapsed().as_secs_f64(),
                            );
                            enqueue_mcp_usage(
                                &self.gateway,
                                &snap,
                                &meta.ctx,
                                &meta.tenant,
                                &meta.server,
                                &tool,
                                &meta.request_id,
                                "blocked",
                            );
                            return Err((
                                "blocked",
                                McpError::new(
                                    ErrorCode(-32001),
                                    format!("Tool call blocked by content policy '{policy}'"),
                                    Some(json!({
                                        "type": "content_policy_violation",
                                        "policy": policy,
                                        "scanners": scanners,
                                        "patterns": patterns,
                                    })),
                                ),
                            ));
                        }
                        GatewayError::GuardUnavailable { policy } => {
                            self.gateway.metrics.mcp_request(
                                &meta.server,
                                &tool,
                                "blocked",
                                started.elapsed().as_secs_f64(),
                            );
                            enqueue_mcp_usage(
                                &self.gateway,
                                &snap,
                                &meta.ctx,
                                &meta.tenant,
                                &meta.server,
                                &tool,
                                &meta.request_id,
                                "error",
                            );
                            return Err((
                                "blocked",
                                McpError::new(
                                    ErrorCode(-32002),
                                    format!("Guardrail policy '{policy}' unavailable"),
                                    None,
                                ),
                            ));
                        }
                        _ => {
                            self.gateway.metrics.mcp_request(
                                &meta.server,
                                &tool,
                                "blocked",
                                started.elapsed().as_secs_f64(),
                            );
                            enqueue_mcp_usage(
                                &self.gateway,
                                &snap,
                                &meta.ctx,
                                &meta.tenant,
                                &meta.server,
                                &tool,
                                &meta.request_id,
                                "error",
                            );
                            return Err((
                                "blocked",
                                McpError::internal_error("Internal guardrail error", None),
                            ));
                        }
                    }
                }

                // Step 3 — Upstream `call_tool` execution.
                let Ok((key, header_map)) =
                    build_upstream_headers(&upstream, &meta.ctx, &meta.tenant)
                else {
                    self.gateway.metrics.mcp_request(
                        &meta.server,
                        &tool,
                        "upstream_error",
                        started.elapsed().as_secs_f64(),
                    );
                    enqueue_mcp_usage(
                        &self.gateway,
                        &snap,
                        &meta.ctx,
                        &meta.tenant,
                        &meta.server,
                        &tool,
                        &meta.request_id,
                        "error",
                    );
                    return Err((
                        "upstream_error",
                        McpError::internal_error(UPSTREAM_UNAVAILABLE_MESSAGE, None),
                    ));
                };

                let timeout = self.timeout_duration();
                let upstream_res = tokio::time::timeout(timeout, async {
                    let client = self
                        .pool
                        .get_or_connect_with_key(&self.registry, &upstream, &key, header_map)
                        .await
                        .map_err(|()| UpstreamCallFailure::Transport)?;
                    match client.call_tool(request).await {
                        Ok(res) => Ok(res),
                        Err(ServiceError::McpError(mcp_err)) => {
                            Err(UpstreamCallFailure::Rpc(mcp_err))
                        }
                        Err(err) => {
                            tracing::warn!(
                                target: "synapse::mcp",
                                server = %meta.server,
                                tool = %tool,
                                error = %err,
                                "upstream MCP call_tool transport error"
                            );
                            Err(UpstreamCallFailure::Transport)
                        }
                    }
                })
                .await;

                let mut result = match upstream_res {
                    Ok(Ok(r)) => r,
                    Ok(Err(UpstreamCallFailure::Rpc(mcp_err))) => {
                        self.gateway.metrics.mcp_request(
                            &meta.server,
                            &tool,
                            "rpc_error",
                            started.elapsed().as_secs_f64(),
                        );
                        enqueue_mcp_usage(
                            &self.gateway,
                            &snap,
                            &meta.ctx,
                            &meta.tenant,
                            &meta.server,
                            &tool,
                            &meta.request_id,
                            "error",
                        );
                        return Err(("rpc_error", mcp_err));
                    }
                    Ok(Err(UpstreamCallFailure::Transport)) | Err(_) => {
                        self.pool.evict(&key);
                        if upstream_res.is_err() {
                            tracing::warn!(
                                target: "synapse::mcp",
                                server = %meta.server,
                                tool = %tool,
                                ?timeout,
                                "upstream MCP call_tool timed out"
                            );
                        }
                        self.gateway.metrics.mcp_request(
                            &meta.server,
                            &tool,
                            "upstream_error",
                            started.elapsed().as_secs_f64(),
                        );
                        enqueue_mcp_usage(
                            &self.gateway,
                            &snap,
                            &meta.ctx,
                            &meta.tenant,
                            &meta.server,
                            &tool,
                            &meta.request_id,
                            "error",
                        );
                        return Err((
                            "upstream_error",
                            McpError::internal_error(UPSTREAM_UNAVAILABLE_MESSAGE, None),
                        ));
                    }
                };

                // Step 4 — Output Guardrails (`GuardLane::Mcp`).
                if snap.guard.has_output(policy) {
                    let scan_started = Instant::now();
                    let scan = match snap
                        .guard
                        .screen_output_segments_async(
                            policy,
                            GuardLane::Mcp,
                            mcp_call_result_leaves(&mut result),
                        )
                        .await
                    {
                        Ok(scan) => scan,
                        Err(GatewayError::GuardUnavailable { policy }) => {
                            snap.guard.record_lane_output_scan(
                                &policy,
                                GuardLane::Mcp,
                                "model_armor_error",
                                scan_started.elapsed().as_secs_f64(),
                                &[],
                            );
                            self.gateway.metrics.mcp_request(
                                &meta.server,
                                &tool,
                                "blocked",
                                started.elapsed().as_secs_f64(),
                            );
                            enqueue_mcp_usage(
                                &self.gateway,
                                &snap,
                                &meta.ctx,
                                &meta.tenant,
                                &meta.server,
                                &tool,
                                &meta.request_id,
                                "error",
                            );
                            return Err((
                                "blocked",
                                McpError::new(
                                    ErrorCode(-32002),
                                    format!("Guardrail policy '{policy}' unavailable"),
                                    None,
                                ),
                            ));
                        }
                        Err(_) => {
                            self.gateway.metrics.mcp_request(
                                &meta.server,
                                &tool,
                                "blocked",
                                started.elapsed().as_secs_f64(),
                            );
                            enqueue_mcp_usage(
                                &self.gateway,
                                &snap,
                                &meta.ctx,
                                &meta.tenant,
                                &meta.server,
                                &tool,
                                &meta.request_id,
                                "error",
                            );
                            return Err((
                                "blocked",
                                McpError::internal_error("Internal guardrail error", None),
                            ));
                        }
                    };
                    snap.guard.record_lane_output_scan(
                        policy,
                        GuardLane::Mcp,
                        scan.outcome,
                        scan_started.elapsed().as_secs_f64(),
                        &scan.matched,
                    );
                    if !scan.blockers.is_empty() {
                        self.gateway.metrics.mcp_request(
                            &meta.server,
                            &tool,
                            "blocked",
                            started.elapsed().as_secs_f64(),
                        );
                        enqueue_mcp_usage(
                            &self.gateway,
                            &snap,
                            &meta.ctx,
                            &meta.tenant,
                            &meta.server,
                            &tool,
                            &meta.request_id,
                            "blocked",
                        );
                        return Err((
                            "blocked",
                            McpError::new(
                                ErrorCode(-32001),
                                format!("Tool output blocked by content policy '{policy}'"),
                                Some(json!({
                                    "type": "content_policy_violation",
                                    "policy": policy,
                                    "scanners": scan.blockers,
                                })),
                            ),
                        ));
                    }
                }

                // Step 5 — Finalize Metrics & Ledger.
                quota_lease.record_usage(0, 0.0);
                let (outcome, status) = if result.is_error == Some(true) {
                    ("rpc_error", "error")
                } else {
                    ("ok", "ok")
                };
                self.gateway.metrics.mcp_request(
                    &meta.server,
                    &tool,
                    outcome,
                    started.elapsed().as_secs_f64(),
                );
                enqueue_mcp_usage(
                    &self.gateway,
                    &snap,
                    &meta.ctx,
                    &meta.tenant,
                    &meta.server,
                    &tool,
                    &meta.request_id,
                    status,
                );
                Ok((result, outcome))
            })
            .await;

        match outcome_res {
            Ok((result, outcome)) => {
                finish_mcp_span(&mut mcp_span, &meta.tenant, outcome);
                Ok(result)
            }
            Err((outcome, err)) => {
                finish_mcp_span(&mut mcp_span, &meta.tenant, outcome);
                Err(err)
            }
        }
    }
}

impl ServerHandler for GatewayMcpHandler {
    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        request: Option<PaginatedRequestParams>,
        context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        let meta = extract_request_meta(&self.gateway, &context)?;
        let run_meta = McpRequestMeta {
            snap: Arc::clone(&meta.snap),
            server: meta.server.clone(),
            ctx: meta.ctx.clone(),
            tenant: meta.tenant.clone(),
            request_id: meta.request_id.clone(),
            headers: meta.headers.clone(),
            trace_scope: meta.trace_scope.clone(),
            trace_meta: meta.trace_meta.clone(),
        };
        self.run_in_request_scope(&meta, self.list_tools_scoped(request, run_meta))
            .await
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let meta = extract_request_meta(&self.gateway, &context)?;
        let run_meta = McpRequestMeta {
            snap: Arc::clone(&meta.snap),
            server: meta.server.clone(),
            ctx: meta.ctx.clone(),
            tenant: meta.tenant.clone(),
            request_id: meta.request_id.clone(),
            headers: meta.headers.clone(),
            trace_scope: meta.trace_scope.clone(),
            trace_meta: meta.trace_meta.clone(),
        };
        self.run_in_request_scope(&meta, self.call_tool_scoped(request, run_meta))
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rmcp::model::{ContentBlock, Tool};
    use synapse_mcp::McpRegistration;
    use tower::ServiceExt as _;

    fn test_gateway_with_timeout(first_chunk: Duration) -> Arc<Gateway> {
        let routes =
            crate::routing::table::RouteTable::from_toml_str("[routes.\"d\"]\nlegs = []").unwrap();
        let catalog = crate::providers::Catalog::build(
            &HashMap::new(),
            &routes.referenced_providers(),
            Duration::from_secs(2),
        )
        .unwrap();
        let store = Arc::new(crate::ledger::InMemoryLedger::default());
        let ledger = crate::ledger::LedgerHandle::spawn(store, 16);
        Arc::new(
            Gateway::builder()
                .routes(routes)
                .catalog(catalog)
                .pricing(crate::pricing::PricingTable::default())
                .ledger(ledger)
                .timeouts(crate::routing::executor::StreamTimeouts {
                    first_chunk,
                    idle: Duration::from_secs(5),
                })
                .build()
                .unwrap(),
        )
    }

    #[test]
    fn pool_key_debug_redacts_secret_header_values_and_strips_spoofed_synapse_headers() {
        let reg = McpRegistry::new();
        assert!(reg.register_with_options(McpRegistration {
            name: "erp".into(),
            url: "https://erp.internal/mcp".into(),
            ttl: None,
            policy: None,
            headers: HashMap::from([
                (
                    "Authorization".into(),
                    "Bearer super-secret-erp-token".into(),
                ),
                ("X-Synapse-Tenant".into(), "spoofed-tenant".into()),
                ("X-Request-Id".into(), "spoofed-req-id".into()),
            ]),
        }));
        let upstream = reg.get("erp").unwrap();
        let ctx = RequestCtx {
            workspace: Some("ws-1".into()),
            user: Some("alice".into()),
            agent_id: Some("spiffe://prod.acme/ns/fin/sa/bot".into()),
            request_id: Some("per-call-req-999".into()),
            ..Default::default()
        };
        let (key, hdrs) = build_upstream_headers(&upstream, &ctx, "acme").unwrap();

        let dbg = format!("{key:?}");
        assert!(
            !dbg.contains("super-secret-erp-token"),
            "PoolKey Debug leaked secret: {dbg}"
        );
        assert!(dbg.contains("[REDACTED]"), "{dbg}");

        assert_eq!(
            hdrs.get(&HeaderName::from_static("authorization")).unwrap(),
            "Bearer super-secret-erp-token"
        );
        assert_eq!(
            hdrs.get(&HeaderName::from_static("x-synapse-tenant"))
                .unwrap(),
            "acme"
        );
        assert_eq!(
            hdrs.get(&HeaderName::from_static("x-synapse-workspace"))
                .unwrap(),
            "ws-1"
        );
        assert_eq!(
            hdrs.get(&HeaderName::from_static("x-synapse-user"))
                .unwrap(),
            "alice"
        );
        assert_eq!(
            hdrs.get(&HeaderName::from_static("x-synapse-agent-id"))
                .unwrap(),
            "spiffe://prod.acme/ns/fin/sa/bot"
        );
        assert!(
            !hdrs.contains_key(&HeaderName::from_static("x-request-id")),
            "per-call x-request-id must not be baked into pooled connection headers"
        );
    }

    #[tokio::test]
    async fn pool_enforces_lru_bound_and_sweeps_deregistered_servers() {
        #[derive(Clone, Default)]
        struct NoopServer;
        impl ServerHandler for NoopServer {
            fn get_info(&self) -> ServerInfo {
                ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
            }
        }

        let svc = StreamableHttpService::new(
            || Ok(NoopServer),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, Router::new().nest_service("/mcp", svc)).await;
        });

        let registry = McpRegistry::new();
        registry.register("s1".into(), format!("http://{addr}/mcp"), None);
        registry.register("s2".into(), format!("http://{addr}/mcp"), None);
        let u1 = registry.get("s1").unwrap();
        let u2 = registry.get("s2").unwrap();

        let pool = McpClientPool::new(2);
        let ctx_a = RequestCtx {
            user: Some("u-a".into()),
            ..Default::default()
        };
        let ctx_b = RequestCtx {
            user: Some("u-b".into()),
            ..Default::default()
        };
        let ctx_c = RequestCtx {
            user: Some("u-c".into()),
            ..Default::default()
        };

        let (key_a, _) = pool
            .get_or_connect(&registry, &u1, &ctx_a, "t1")
            .await
            .unwrap();
        let (key_b, _) = pool
            .get_or_connect(&registry, &u1, &ctx_b, "t2")
            .await
            .unwrap();
        assert_eq!(pool.len(), 2);

        // Touch key_a so key_b becomes LRU, then insert key_c -> key_b evicted, key_a retained.
        let _ = pool
            .get_or_connect(&registry, &u1, &ctx_a, "t1")
            .await
            .unwrap();
        let _ = pool
            .get_or_connect(&registry, &u2, &ctx_c, "t3")
            .await
            .unwrap();
        assert_eq!(pool.len(), 2);
        assert!(pool.lookup_cached(&registry, &key_a).is_some());
        assert!(pool.lookup_cached(&registry, &key_b).is_none());

        // Deregistering s2 sweeps its pooled entry on next lookup.
        registry.deregister("s2");
        assert!(pool.lookup_cached(&registry, &key_a).is_some());
        assert_eq!(pool.len(), 1);
    }

    #[tokio::test]
    async fn pool_evicts_wedged_upstream_client_on_call_timeout() {
        #[derive(Clone, Default)]
        struct HangingServer;
        impl ServerHandler for HangingServer {
            fn get_info(&self) -> ServerInfo {
                ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
            }
            async fn list_tools(
                &self,
                _req: Option<PaginatedRequestParams>,
                _ctx: RequestContext<RoleServer>,
            ) -> Result<ListToolsResult, McpError> {
                Ok(ListToolsResult::with_all_items(vec![Tool::new(
                    "hang",
                    "hangs",
                    serde_json::Map::new(),
                )]))
            }
            async fn call_tool(
                &self,
                _req: CallToolRequestParams,
                _ctx: RequestContext<RoleServer>,
            ) -> Result<CallToolResult, McpError> {
                tokio::time::sleep(Duration::from_secs(10)).await;
                Ok(CallToolResult::success(vec![ContentBlock::text("late")]))
            }
        }

        let svc = StreamableHttpService::new(
            || Ok(HangingServer),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default(),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, Router::new().nest_service("/mcp", svc)).await;
        });

        let gw = test_gateway_with_timeout(Duration::from_millis(400));
        let registry = Arc::new(McpRegistry::new());
        registry.register("slow".into(), format!("http://{addr}/mcp"), None);
        let pool = Arc::new(McpClientPool::new(8));
        let handler = GatewayMcpHandler {
            gateway: gw,
            registry,
            pool: pool.clone(),
        };
        let gw_svc = StreamableHttpService::new(
            move || Ok(handler.clone()),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default().disable_allowed_hosts(),
        );
        let gw_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gw_addr = gw_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let router = Router::new().route(
                "/mcp/{server}",
                any(move |req: Request| {
                    let mut s = gw_svc.clone();
                    async move {
                        match Service::call(&mut s, req).await {
                            Ok(r) => r.map(Body::new).into_response(),
                            Err(never) => match never {},
                        }
                    }
                }),
            );
            let _ = axum::serve(gw_listener, router).await;
        });

        let transport = StreamableHttpClientTransport::from_config(
            StreamableHttpClientTransportConfig::with_uri(format!("http://{gw_addr}/mcp/slow")),
        );
        let client = ClientInfo::new(
            ClientCapabilities::default(),
            Implementation::new("timeout-test", "1.0"),
        )
        .serve(transport)
        .await
        .unwrap();

        // Warm the pool via fast list_tools -> 1 pooled upstream client
        let _ = client.list_tools(None).await.unwrap();
        assert_eq!(pool.len(), 1);

        // Hanging call_tool hits 400ms timeout and MUST evict the wedged client from pool
        let err = client
            .call_tool(CallToolRequestParams::new("hang"))
            .await
            .expect_err("must fail with timeout internal error");
        assert!(err.to_string().contains(UPSTREAM_UNAVAILABLE_MESSAGE));
        assert_eq!(
            pool.len(),
            0,
            "timed-out upstream client must be evicted from McpClientPool"
        );
        let _ = client.cancel().await;
    }

    #[tokio::test]
    async fn session_tracker_evicts_lru_and_closes_evicted_local_session() {
        let gw = test_gateway_with_timeout(Duration::from_secs(2));
        let reg = Arc::new(McpRegistry::new());
        let app = mcp_public_and_proxy_router_with_limits(gw, reg, None, 8, 2);

        let init_for_user = |user: &'static str| {
            let app = app.clone();
            async move {
                let resp = app
                    .oneshot(
                        Request::builder()
                            .method("POST")
                            .uri("/mcp/erp")
                            .header(HOST, "localhost")
                            .header(axum::http::header::CONTENT_TYPE, "application/json")
                            .header(
                                axum::http::header::ACCEPT,
                                "application/json, text/event-stream",
                            )
                            .header("x-synapse-user", user)
                            .body(Body::from(
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": 1,
                                    "method": "initialize",
                                    "params": {
                                        "protocolVersion": "2025-03-26",
                                        "capabilities": {},
                                        "clientInfo": { "name": "s", "version": "1" }
                                    }
                                })
                                .to_string(),
                            ))
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                assert_eq!(resp.status(), StatusCode::OK);
                resp.headers()
                    .get("mcp-session-id")
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .to_owned()
            }
        };

        let s1 = init_for_user("u1").await;
        let s2 = init_for_user("u2").await;
        let _s3 = init_for_user("u3").await; // Evicts & closes s1

        // s1 was closed in LocalSessionManager -> 404 Not Found
        let stale = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/mcp/erp")
                    .header(HOST, "localhost")
                    .header(axum::http::header::ACCEPT, "text/event-stream")
                    .header("mcp-session-id", &s1)
                    .header("x-synapse-user", "u1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(stale.status(), StatusCode::NOT_FOUND);

        // s2 is still active for u2, and 403 Forbidden for u1
        let hijack = app
            .oneshot(
                Request::builder()
                    .method("GET")
                    .uri("/mcp/erp")
                    .header(HOST, "localhost")
                    .header(axum::http::header::ACCEPT, "text/event-stream")
                    .header("mcp-session-id", &s2)
                    .header("x-synapse-user", "u1")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(hijack.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn catalog_url_resolution_handles_fallback_public_base_and_bad_hosts() {
        let gw = test_gateway_with_timeout(Duration::from_secs(2));
        let reg = Arc::new(McpRegistry::new());
        reg.register("erp".into(), "http://127.0.0.1:9999/mcp".into(), None);

        // 1. Missing Host and authority falls back to http://localhost
        let app = mcp_public_and_proxy_router(gw.clone(), reg.clone(), None);
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/mcp/servers")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let bytes = http_body_util::BodyExt::collect(resp.into_body())
            .await
            .unwrap()
            .to_bytes();
        let parsed: McpServerCatalog = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(parsed.servers[0].endpoint_url, "http://localhost/mcp/erp");

        // 2. Malformed Host returns 400 Bad Request
        let bad = app
            .oneshot(
                Request::builder()
                    .uri("/mcp/servers")
                    .header(HOST, "evil.com/injected")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad.status(), StatusCode::BAD_REQUEST);

        // 3. Misconfigured public_base_url returns 500 Internal Server Error
        let misconfig_app =
            mcp_public_and_proxy_router(gw, reg, Some("ftp://invalid.scheme.example".into()));
        let err_resp = misconfig_app
            .oneshot(
                Request::builder()
                    .uri("/mcp/servers")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(err_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    }

    #[tokio::test]
    async fn extract_request_meta_reuses_http_boundary_pinned_snapshot_across_reload() {
        let gw = test_gateway_with_timeout(Duration::from_secs(2));
        let pinned_v1 = gw.snapshot();
        assert_eq!(pinned_v1.revision, 1);

        // Swap gateway to revision 2 with an enforcing RBAC policy.
        let enforcing_v2 = Arc::new(
            crate::rbac::AccessPolicy::from_toml_str(
                r#"
                [[rules]]
                tenants = ["acme"]
                mcp = [{ server = "erp", tools = ["read_*"] }]
                "#,
            )
            .unwrap(),
        );
        let swapped_v2 = gw.swap_snapshot(crate::gateway::GatewaySnapshot::new(
            crate::gateway::GatewaySnapshotParts {
                routes: Arc::clone(pinned_v1.routes()),
                catalog: Arc::clone(pinned_v1.catalog()),
                pricing: Arc::clone(pinned_v1.pricing()),
                embed_routes: Arc::clone(pinned_v1.embed_routes()),
                embedders: pinned_v1.embedders().clone(),
                guard: Arc::clone(pinned_v1.guard()),
                ai_task_types: Arc::clone(pinned_v1.ai_task_types()),
                harnesses: Arc::clone(pinned_v1.harnesses()),
                access_policy: enforcing_v2,
                extensions: Arc::clone(pinned_v1.extensions()),
                quota_policy: Arc::clone(pinned_v1.quota_policy()),
            },
        ));
        assert_eq!(swapped_v2.revision, 2);
        assert_eq!(gw.revision(), 2);

        // 1. With `PinnedSnapshot` on `http::request::Parts`, `extract_request_meta_from_parts`
        // reuses the HTTP-boundary v1 snapshot instead of re-reading v2 from `gateway`.
        let (mut parts_pinned, _) = Request::builder()
            .method("POST")
            .uri("/mcp/erp")
            .body(Body::empty())
            .unwrap()
            .into_parts();
        parts_pinned
            .extensions
            .insert(ResolvedMcpServer("erp".into()));
        parts_pinned
            .extensions
            .insert(PinnedSnapshot(Arc::clone(&pinned_v1)));

        let meta_pinned = extract_request_meta_from_parts(&gw, &parts_pinned).unwrap();
        assert!(Arc::ptr_eq(&meta_pinned.snap, &pinned_v1));
        assert_eq!(meta_pinned.snap.revision, 1);
        assert!(!meta_pinned.snap.access_policy().is_enforcing());

        // 2. Without `PinnedSnapshot` extension, falls back to `gateway.snapshot()` (v2).
        let (parts_unpinned, _) = Request::builder()
            .method("POST")
            .uri("/mcp/erp")
            .body(Body::empty())
            .unwrap()
            .into_parts();
        let meta_unpinned = extract_request_meta_from_parts(&gw, &parts_unpinned).unwrap();
        assert!(Arc::ptr_eq(&meta_unpinned.snap, &swapped_v2));
        assert_eq!(meta_unpinned.snap.revision, 2);
        assert!(meta_unpinned.snap.access_policy().is_enforcing());
    }

    #[tokio::test]
    async fn mcp_surface_enforces_quotas_on_catalog_list_tools_and_call_tool() {
        #[derive(Clone, Default)]
        struct EchoMcpServer;
        impl ServerHandler for EchoMcpServer {
            fn get_info(&self) -> ServerInfo {
                ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
            }
            async fn list_tools(
                &self,
                _req: Option<PaginatedRequestParams>,
                _ctx: RequestContext<RoleServer>,
            ) -> Result<ListToolsResult, McpError> {
                Ok(ListToolsResult::with_all_items(vec![Tool::new(
                    "ping",
                    "ping tool",
                    serde_json::Map::new(),
                )]))
            }
            async fn call_tool(
                &self,
                _req: CallToolRequestParams,
                _ctx: RequestContext<RoleServer>,
            ) -> Result<CallToolResult, McpError> {
                Ok(CallToolResult::success(vec![ContentBlock::text("pong")]))
            }
        }

        let upstream_svc = StreamableHttpService::new(
            || Ok(EchoMcpServer),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default(),
        );
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(
                upstream_listener,
                Router::new().nest_service("/mcp", upstream_svc),
            )
            .await;
        });

        let (metrics, exporter) = crate::telemetry::test_metrics();
        let routes =
            crate::routing::table::RouteTable::from_toml_str("[routes.\"d\"]\nlegs = []").unwrap();
        let catalog = crate::providers::Catalog::build(
            &HashMap::new(),
            &routes.referenced_providers(),
            Duration::from_secs(2),
        )
        .unwrap();
        let store = Arc::new(crate::ledger::InMemoryLedger::default());
        let ledger = crate::ledger::LedgerHandle::spawn_with_metrics(
            store.clone() as Arc<dyn crate::ledger::LedgerStore>,
            32,
            metrics.clone(),
        );
        let quota_policy = crate::quotas::QuotaPolicy::from_toml_str(
            r#"
            [[quotas]]
            name = "mcp-catalog-cap"
            scope_by = "tenant"
            surfaces = ["mcp"]
            tenants = ["cat-tenant"]
            requests_per_minute = 1
            burst_requests = 1

            [[quotas]]
            name = "mcp-erp-cap"
            scope_by = "tenant"
            surfaces = ["mcp"]
            tenants = ["rpc-tenant"]
            requests_per_minute = 2
            burst_requests = 2
            "#,
        )
        .unwrap();

        let gw = Arc::new(
            Gateway::builder()
                .routes(routes)
                .catalog(catalog)
                .pricing(crate::pricing::PricingTable::default())
                .ledger(ledger)
                .quota_policy(quota_policy)
                .metrics(metrics)
                .build()
                .unwrap(),
        );
        let reg = Arc::new(McpRegistry::new());
        reg.register("erp".into(), format!("http://{upstream_addr}/mcp"), None);

        let app = mcp_public_and_proxy_router(gw.clone(), reg, None);

        // 1. GET /mcp/servers enforces `mcp-catalog-cap`: 1st 200 OK, 2nd 429 + Retry-After!
        let c1 = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/mcp/servers")
                    .header("x-synapse-tenant", "cat-tenant")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(c1.status(), StatusCode::OK);

        let c2 = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/mcp/servers")
                    .header("x-synapse-tenant", "cat-tenant")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(c2.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(c2.headers().contains_key(axum::http::header::RETRY_AFTER));
        assert_eq!(c2.headers()["x-synapse-quota-policy"], "mcp-catalog-cap");

        // 2. Serve `app` for `rmcp` client to test `tools/list` + `tools/call` `-32004`.
        let gw_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gw_addr = gw_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(gw_listener, app).await;
        });

        // Calling `tools/list` on an unknown MCP server returns -32004 BEFORE debiting `mcp-erp-cap`!
        let mut missing_headers = HashMap::new();
        missing_headers.insert(
            HeaderName::from_static("x-synapse-tenant"),
            HeaderValue::from_static("rpc-tenant"),
        );
        let missing_transport = StreamableHttpClientTransport::from_config(
            StreamableHttpClientTransportConfig::with_uri(format!(
                "http://{gw_addr}/mcp/nonexistent"
            ))
            .custom_headers(missing_headers),
        );
        let missing_client = ClientInfo::new(
            ClientCapabilities::default(),
            Implementation::new("quota-mcp-missing", "1.0"),
        )
        .serve(missing_transport)
        .await
        .unwrap();
        let missing_err = missing_client
            .list_tools(None)
            .await
            .expect_err("unknown server must fail");
        assert!(missing_err
            .to_string()
            .contains("Unknown or expired MCP server"));
        let _ = missing_client.cancel().await;

        let mut custom_headers = HashMap::new();
        custom_headers.insert(
            HeaderName::from_static("x-synapse-tenant"),
            HeaderValue::from_static("rpc-tenant"),
        );
        let transport = StreamableHttpClientTransport::from_config(
            StreamableHttpClientTransportConfig::with_uri(format!("http://{gw_addr}/mcp/erp"))
                .custom_headers(custom_headers),
        );
        let client = ClientInfo::new(
            ClientCapabilities::default(),
            Implementation::new("quota-mcp-client", "1.0"),
        )
        .serve(transport)
        .await
        .unwrap();

        // Burst = 2: 1st `list_tools` OK, 2nd `call_tool` OK, 3rd `list_tools` -> -32004, 4th `call_tool` -> -32004 + ledger `rate_limited`!
        let listed = client.list_tools(None).await.unwrap();
        assert_eq!(listed.tools.len(), 1);
        let called = client
            .call_tool(CallToolRequestParams::new("ping"))
            .await
            .unwrap();
        assert_eq!(called.is_error, Some(false));

        let list_err = client
            .list_tools(None)
            .await
            .expect_err("3rd MCP call should exceed burst=2");
        match list_err {
            ServiceError::McpError(err) => {
                assert_eq!(err.code, ErrorCode(-32004));
                assert!(
                    err.message.contains("quota exceeded:"),
                    "unexpected message: {}",
                    err.message
                );
            }
            other => panic!("expected McpError(-32004), got {other:?}"),
        }

        let call_err = client
            .call_tool(CallToolRequestParams::new("ping"))
            .await
            .expect_err("4th MCP call should exceed burst=2");
        match call_err {
            ServiceError::McpError(err) => {
                assert_eq!(err.code, ErrorCode(-32004));
                assert!(
                    err.message.contains("quota exceeded:"),
                    "unexpected message: {}",
                    err.message
                );
            }
            other => panic!("expected McpError(-32004), got {other:?}"),
        }

        let _ = client.cancel().await;

        for _ in 0..100 {
            if store.entries().len() >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let rows = store.entries();
        assert_eq!(rows.len(), 2, "{rows:?}");
        assert_eq!(rows[0].op, "mcp_call");
        assert_eq!(rows[0].status, "ok");
        assert_eq!(rows[1].op, "mcp_call");
        assert_eq!(rows[1].status, "rate_limited");
        assert_eq!(rows[1].input_tokens, 0);
        assert_eq!(rows[1].cost_usd, 0.0);

        let prom = crate::telemetry::scrape(&exporter);
        assert!(
            prom.contains(
                r#"synapse_mcp_requests_total{outcome="rate_limited",server="erp",tool="_list"} 1"#
            ),
            "{prom}"
        );
        assert!(
            prom.contains(
                r#"synapse_mcp_requests_total{outcome="rate_limited",server="erp",tool="ping"} 1"#
            ),
            "{prom}"
        );
    }

    #[tokio::test]
    async fn mcp_gateway_bridges_server_span_across_rmcp_session_for_list_and_call_tool() {
        use opentelemetry::trace::{SpanKind, Status};
        use opentelemetry::{KeyValue, Value};

        use crate::auth::GatewayAuth;
        use crate::telemetry::test_tracer;
        use crate::trace_ctx::{TRACEPARENT_HEADER, TRACESTATE_HEADER};

        #[derive(Clone, Default)]
        struct EchoMcpServer;
        impl ServerHandler for EchoMcpServer {
            fn get_info(&self) -> ServerInfo {
                ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
            }
            async fn list_tools(
                &self,
                _req: Option<PaginatedRequestParams>,
                _ctx: RequestContext<RoleServer>,
            ) -> Result<ListToolsResult, McpError> {
                Ok(ListToolsResult::with_all_items(vec![Tool::new(
                    "ping",
                    "ping tool",
                    serde_json::Map::new(),
                )]))
            }
            async fn call_tool(
                &self,
                _req: CallToolRequestParams,
                _ctx: RequestContext<RoleServer>,
            ) -> Result<CallToolResult, McpError> {
                Ok(CallToolResult::success(vec![ContentBlock::text("pong")]))
            }
        }

        let upstream_svc = StreamableHttpService::new(
            || Ok(EchoMcpServer),
            Arc::new(LocalSessionManager::default()),
            StreamableHttpServerConfig::default(),
        );
        let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let upstream_addr = upstream_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(
                upstream_listener,
                Router::new().nest_service("/mcp", upstream_svc),
            )
            .await;
        });

        let (tracer, collector) = test_tracer();
        let routes =
            crate::routing::table::RouteTable::from_toml_str("[routes.\"d\"]\nlegs = []").unwrap();
        let catalog = crate::providers::Catalog::build(
            &HashMap::new(),
            &routes.referenced_providers(),
            Duration::from_secs(2),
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
                .tracer(tracer)
                .build()
                .unwrap(),
        );
        let mcp_reg = Arc::new(McpRegistry::new());
        mcp_reg.register("erp".into(), format!("http://{upstream_addr}/mcp"), None);
        let a2a_reg = Arc::new(synapse_a2a::A2aRegistry::new());

        let (app, _) = crate::server::apps_with_registries(
            gw,
            a2a_reg,
            mcp_reg,
            false,
            GatewayAuth::disabled(),
        );
        let gw_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let gw_addr = gw_listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(gw_listener, app).await;
        });

        let mut custom_headers = HashMap::new();
        custom_headers.insert(
            HeaderName::from_static("x-synapse-tenant"),
            HeaderValue::from_static("mcp-tenant"),
        );
        custom_headers.insert(
            HeaderName::from_static(TRACEPARENT_HEADER),
            HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
        );
        custom_headers.insert(
            HeaderName::from_static(TRACESTATE_HEADER),
            HeaderValue::from_static("vendor=acme"),
        );
        let transport = StreamableHttpClientTransport::from_config(
            StreamableHttpClientTransportConfig::with_uri(format!("http://{gw_addr}/mcp/erp"))
                .custom_headers(custom_headers),
        );
        let client = ClientInfo::new(
            ClientCapabilities::default(),
            Implementation::new("trace-mcp-client", "1.0"),
        )
        .serve(transport)
        .await
        .unwrap();

        let listed = client.list_tools(None).await.unwrap();
        assert_eq!(listed.tools.len(), 1);
        let called = client
            .call_tool(CallToolRequestParams::new("ping"))
            .await
            .unwrap();
        assert_eq!(called.is_error, Some(false));
        let _ = client.cancel().await;
        tokio::time::sleep(Duration::from_millis(25)).await;

        let spans = collector.exported_spans();
        let server_spans: Vec<_> = spans
            .iter()
            .filter(|s| s.name == "HTTP POST /mcp/{server}" && s.span_kind == SpanKind::Server)
            .collect();
        assert!(
            server_spans.len() >= 2,
            "expected HTTP Server spans for MCP requests: {spans:?}"
        );

        let list_span = spans
            .iter()
            .find(|s| s.name == "mcp.tools/list")
            .expect("missing mcp.tools/list span");
        let call_span = spans
            .iter()
            .find(|s| s.name == "mcp.tools/call")
            .expect("missing mcp.tools/call span");

        for s in [list_span, call_span] {
            assert_eq!(
                format!("{:032x}", s.span_context.trace_id()),
                "4bf92f3577b34da6a3ce929d0e0e4736"
            );
            assert_eq!(s.span_kind, SpanKind::Client);
            assert_eq!(s.status, Status::Ok);
            assert!(
                server_spans
                    .iter()
                    .any(|srv| srv.span_context.span_id() == s.parent_span_id),
                "expected MCP child span {:?} to parent under an HTTP POST /mcp/{{server}} span",
                s.name
            );
            assert!(s
                .attributes
                .contains(&KeyValue::new("mcp.server", Value::from("erp"))));
            assert!(s
                .attributes
                .contains(&KeyValue::new("synapse.tenant", Value::from("mcp-tenant"))));
            assert!(s
                .attributes
                .contains(&KeyValue::new("synapse.outcome", Value::from("ok"))));
        }
        assert!(call_span
            .attributes
            .contains(&KeyValue::new("mcp.tool", Value::from("ping"))));
    }
}
