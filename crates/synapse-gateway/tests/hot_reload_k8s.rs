#![cfg(feature = "server")]

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures::StreamExt;
use http_body_util::BodyExt;
use parking_lot::{Mutex, RwLock};
use rcgen::{
    BasicConstraints, CertificateParams, DistinguishedName, ExtendedKeyUsagePurpose, Ia5String,
    IsCa, KeyPair, KeyUsagePurpose, SanType,
};
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ContentBlock, ListToolsResult, PaginatedRequestParams,
    ServerCapabilities, ServerInfo, Tool,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData as McpError, ServerHandler};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use serde::Deserialize;
use serde_json::{json, Value};
use synapse::auth::{serve_tls_with_drain, serve_tls_with_shutdown, GatewayAuth};
use synapse::config::Config;
use synapse::k8s::{CrdKind, K8sClient, K8sController, K8sControllerOptions, K8sResourceStore};
use synapse::ledger::{InMemoryLedger, LedgerError, LedgerHandle, LedgerStore, UsageEntry};
use synapse::reload::{spawn_file_watcher, OverlaySource, ReloadCoordinator};
use synapse::server::apps_with_reload;
use synapse::telemetry::{scrape, test_metrics, GatewayMetrics};
use tempfile::TempDir;
use tokio::sync::{mpsc, Notify};
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn init_crypto() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

fn sse_chat_response(text: &str, prompt_tokens: u64, completion_tokens: u64) -> String {
    let escaped = serde_json::to_string(text).unwrap();
    let total = prompt_tokens + completion_tokens;
    format!(
        "data: {{\"choices\":[{{\"delta\":{{\"content\":{escaped}}}}}]}}\n\n\
         data: {{\"choices\":[{{\"delta\":{{}},\"finish_reason\":\"stop\"}}],\"usage\":{{\"prompt_tokens\":{prompt_tokens},\"completion_tokens\":{completion_tokens},\"total_tokens\":{total}}}}}\n\n\
         data: [DONE]\n\n"
    )
}

fn agent_card(name: &str, url: &str) -> Value {
    json!({
        "name": name,
        "description": "Governed A2A peer agent",
        "url": url,
        "version": "1.0.0",
        "skills": []
    })
}

fn test_config_in_dir(dir: &Path, openai_base_url: &str, extra_env: &[(&str, &str)]) -> Config {
    let mut env = HashMap::from([
        ("OPENAI_API_KEY".to_string(), "sk-openai-test".to_string()),
        ("OPENAI_BASE_URL".to_string(), openai_base_url.to_string()),
        (
            "DASHSCOPE_API_KEY".to_string(),
            "sk-dashscope-test".to_string(),
        ),
        (
            "DASHSCOPE_BASE_URL".to_string(),
            openai_base_url.to_string(),
        ),
        ("ERP_MCP_TOKEN".to_string(), "erp-tok-v1".to_string()),
        ("SYNAPSE_DEFAULT_TENANT".to_string(), "acme".to_string()),
        (
            "SYNAPSE_ROUTES_PATH".to_string(),
            dir.join("routes.toml").display().to_string(),
        ),
        (
            "SYNAPSE_PRICING_PATH".to_string(),
            dir.join("pricing.toml").display().to_string(),
        ),
        (
            "SYNAPSE_HARNESSES_PATH".to_string(),
            dir.join("harnesses.toml").display().to_string(),
        ),
        (
            "SYNAPSE_AI_TASK_TYPES_PATH".to_string(),
            dir.join("ai_task_types.toml").display().to_string(),
        ),
        (
            "SYNAPSE_GUARDRAILS_PATH".to_string(),
            dir.join("guardrails.toml").display().to_string(),
        ),
        (
            "SYNAPSE_A2A_PATH".to_string(),
            dir.join("a2a.toml").display().to_string(),
        ),
        (
            "SYNAPSE_MCP_PATH".to_string(),
            dir.join("mcp.toml").display().to_string(),
        ),
        (
            "SYNAPSE_ACCESS_POLICY_PATH".to_string(),
            dir.join("access_policy.toml").display().to_string(),
        ),
        (
            "SYNAPSE_EXTENSIONS_PATH".to_string(),
            dir.join("extensions.toml").display().to_string(),
        ),
        (
            "SYNAPSE_QUOTAS_PATH".to_string(),
            dir.join("quotas.toml").display().to_string(),
        ),
    ]);
    for (k, v) in extra_env {
        env.insert((*k).to_string(), (*v).to_string());
    }
    Config::from_env_map(&env).unwrap()
}

async fn send_oneshot(
    app: &Router,
    method_str: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method_str)
        .uri(uri)
        .header(header::HOST, "gateway.acme.internal");
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let req_body = match body {
        Some(val) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            Body::from(val.to_string())
        }
        None => Body::empty(),
    };
    let resp = app
        .clone()
        .oneshot(builder.body(req_body).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let parsed = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, parsed)
}

async fn wait_until<F, Fut>(desc: &str, timeout: Duration, mut cond: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if cond().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out after {timeout:?} waiting for: {desc}"
        );
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
}

#[derive(Clone, Default)]
struct MockMcpState {
    auth_headers: Arc<Mutex<Vec<Option<String>>>>,
}

#[derive(Clone)]
struct MockErpMcpServer {
    state: MockMcpState,
}

impl ServerHandler for MockErpMcpServer {
    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "get_invoice",
            "Fetch invoice by ID",
            serde_json::Map::new(),
        )]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let auth = context
            .extensions
            .get::<axum::http::request::Parts>()
            .and_then(|p| p.headers.get("authorization"))
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        self.state.auth_headers.lock().push(auth);
        let id = request
            .arguments
            .as_ref()
            .and_then(|m| m.get("id"))
            .and_then(Value::as_str)
            .unwrap_or("unknown");
        Ok(CallToolResult::success(vec![ContentBlock::text(format!(
            "invoice:{id}"
        ))]))
    }
}

async fn spawn_mcp_upstream() -> (SocketAddr, MockMcpState) {
    let state = MockMcpState::default();
    let handler = MockErpMcpServer {
        state: state.clone(),
    };
    let service = StreamableHttpService::new(
        move || Ok(handler.clone()),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default().disable_allowed_hosts(),
    );
    let router = Router::new().nest_service("/mcp", service);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    (addr, state)
}

fn parse_mcp_payload(headers: &HeaderMap, body: &[u8]) -> Value {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let raw = String::from_utf8_lossy(body);
    if ct.contains("text/event-stream") {
        for block in raw.split("\n\n") {
            let mut lines = Vec::new();
            for line in block.lines() {
                let line = line.trim_end_matches('\r');
                if let Some(rest) = line.strip_prefix("data:") {
                    lines.push(rest.strip_prefix(' ').unwrap_or(rest));
                }
            }
            let joined = lines.join("\n");
            if let Ok(val) = serde_json::from_str::<Value>(&joined) {
                if val.get("result").is_some() || val.get("error").is_some() {
                    return val;
                }
            }
        }
        panic!("no JSON-RPC payload in SSE body: {raw}");
    }
    serde_json::from_slice(body).unwrap_or_else(|e| panic!("invalid MCP JSON ({e}): {raw}"))
}

async fn mcp_call_tool_oneshot(app: &Router, server: &str, tool: &str, args: Value) -> Value {
    let path_str = format!("/mcp/{server}");
    let init_req = Request::builder()
        .method("POST")
        .uri(&path_str)
        .header(header::HOST, "gateway.acme.internal")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header("x-synapse-tenant", "acme")
        .body(Body::from(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {},
                    "clientInfo": { "name": "hot-reload-test", "version": "1.0.0" }
                }
            })
            .to_string(),
        ))
        .unwrap();
    let init_resp = app.clone().oneshot(init_req).await.unwrap();
    assert_eq!(init_resp.status(), StatusCode::OK);
    let session_id = init_resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .unwrap()
        .to_string();
    let _ = init_resp.into_body().collect().await.unwrap();

    let notif_req = Request::builder()
        .method("POST")
        .uri(&path_str)
        .header(header::HOST, "gateway.acme.internal")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header("x-synapse-tenant", "acme")
        .header("mcp-session-id", &session_id)
        .body(Body::from(
            json!({
                "jsonrpc": "2.0",
                "method": "notifications/initialized"
            })
            .to_string(),
        ))
        .unwrap();
    let notif_resp = app.clone().oneshot(notif_req).await.unwrap();
    assert!(notif_resp.status().is_success());

    let call_req = Request::builder()
        .method("POST")
        .uri(&path_str)
        .header(header::HOST, "gateway.acme.internal")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header("x-synapse-tenant", "acme")
        .header("mcp-session-id", &session_id)
        .body(Body::from(
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": {
                    "name": tool,
                    "arguments": args
                }
            })
            .to_string(),
        ))
        .unwrap();
    let call_resp = app.clone().oneshot(call_req).await.unwrap();
    assert_eq!(call_resp.status(), StatusCode::OK);
    let headers = call_resp.headers().clone();
    let bytes = call_resp.into_body().collect().await.unwrap().to_bytes();
    parse_mcp_payload(&headers, &bytes)
}

fn generate_tls_cert_pair() -> (Arc<rustls::ServerConfig>, Arc<rustls::ClientConfig>, String) {
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(rcgen::DnType::CommonName, "synapse-hot-reload-test-ca");
    ca_params.distinguished_name = ca_dn;
    let ca_key = KeyPair::generate().unwrap();
    let ca_cert = ca_params.self_signed(&ca_key).unwrap();
    let ca_pem = ca_cert.pem();

    let mut srv_params = CertificateParams::default();
    srv_params.subject_alt_names = vec![
        SanType::IpAddress(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        SanType::DnsName(Ia5String::try_from("localhost").unwrap()),
    ];
    srv_params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    srv_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
    let srv_key = KeyPair::generate().unwrap();
    let srv_cert = srv_params.signed_by(&srv_key, &ca_cert, &ca_key).unwrap();

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut srv_cfg = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(srv_cert.der().to_vec())],
            PrivateKeyDer::try_from(srv_key.serialize_der()).unwrap(),
        )
        .unwrap();
    srv_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from(ca_cert.der().to_vec()))
        .unwrap();
    let mut client_cfg = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    client_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];

    (Arc::new(srv_cfg), Arc::new(client_cfg), ca_pem)
}

#[tokio::test]
async fn post_internal_reload_updates_all_surfaces_and_preserves_runtime_registrations() {
    init_crypto();
    let dir = TempDir::new().unwrap();

    let llm_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_response("hello from reloaded gateway", 1_000, 500)),
        )
        .mount(&llm_mock)
        .await;

    let ext_calls = Arc::new(AtomicUsize::new(0));
    let ext_calls_handler = Arc::clone(&ext_calls);
    let ext_router = Router::new().route(
        "/ext-v2",
        post(move || {
            let calls = Arc::clone(&ext_calls_handler);
            async move {
                calls.fetch_add(1, Ordering::SeqCst);
                Json(json!({ "allow": true }))
            }
        }),
    );
    let ext_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let ext_addr = ext_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(ext_listener, ext_router).await;
    });

    let card_mock = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/decl/v1-card.json"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(agent_card("Declarative v1", "http://decl-v1/a2a")),
        )
        .mount(&card_mock)
        .await;
    Mock::given(method("GET"))
        .and(path("/decl/v2-card.json"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(agent_card("Declarative v2", "http://decl-v2/a2a")),
        )
        .mount(&card_mock)
        .await;

    let (erp_addr, erp_state) = spawn_mcp_upstream().await;

    std::fs::write(
        dir.path().join("routes.toml"),
        r#"
[routes."v1-chat"]
policy = "default"
legs = [{ provider = "openai", model = "gpt-4o-mini" }]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pricing.toml"),
        r#"
["openai:gpt-4o-mini"]
input = 1.0
output = 2.0
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("guardrails.toml"),
        r#"
[guardrails.default]
scanners = ["secrets"]
"#,
    )
    .unwrap();
    // Initial RBAC allows `crm` and `decl-agent` + `runtime-a2a`, but DENIES `erp`!
    std::fs::write(
        dir.path().join("access_policy.toml"),
        r#"
[[rules]]
name = "v1-policy"
effect = "allow"
tenants = ["acme"]
mcp = [{ server = "crm", tools = ["*"] }]
a2a_agents = ["decl-agent", "runtime-a2a"]
"#,
    )
    .unwrap();
    std::fs::write(dir.path().join("extensions.toml"), "extensions = []\n").unwrap();
    std::fs::write(
        dir.path().join("mcp.toml"),
        format!(
            r#"
[[mcp_servers]]
name = "erp"
url = "http://{erp_addr}/mcp"
policy = "default"
headers = {{ Authorization = "Bearer ${{ERP_MCP_TOKEN}}" }}

[[mcp_servers]]
name = "crm"
url = "http://crm.internal/mcp"
"#
        ),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("a2a.toml"),
        format!(
            r#"
[[a2a_agents]]
id = "decl-agent"
name = "Declarative v1"
description = "v1"
endpoint_url = "http://decl-v1/a2a"
card_url = "{}/decl/v1-card.json"
policy = "default"
"#,
            card_mock.uri()
        ),
    )
    .unwrap();

    let (metrics, exporter) = test_metrics();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn_with_metrics(
        ledger_store.clone() as Arc<dyn LedgerStore>,
        256,
        metrics.clone(),
    );
    let config = test_config_in_dir(dir.path(), &format!("{}/v1", llm_mock.uri()), &[]);
    let coordinator = ReloadCoordinator::bootstrap(config, ledger.clone(), metrics, None)
        .await
        .unwrap();

    let (api_app, admin_opt) = apps_with_reload(
        Arc::clone(coordinator.gateway()),
        Arc::clone(coordinator.a2a_registry()),
        Arc::clone(coordinator.mcp_registry()),
        Some(Arc::clone(&coordinator)),
        false,
        GatewayAuth::disabled(),
    );
    let admin_app = admin_opt.unwrap();

    // Register 1 runtime MCP server and 1 runtime A2A agent via admin HTTP routes.
    let (mcp_reg_status, _) = send_oneshot(
        &admin_app,
        "POST",
        "/internal/mcp/servers",
        &[],
        Some(json!({
            "name": "runtime-mcp",
            "url": "http://runtime-mcp.internal/mcp"
        })),
    )
    .await;
    assert_eq!(mcp_reg_status, StatusCode::NO_CONTENT);

    let (a2a_reg_status, _) = send_oneshot(
        &admin_app,
        "POST",
        "/internal/a2a/agents",
        &[],
        Some(json!({
            "id": "runtime-a2a",
            "name": "Runtime Agent",
            "description": "Registered dynamically",
            "endpoint_url": "http://runtime-a2a.internal/a2a",
            "card_url": "http://runtime-a2a.internal/.well-known/agent-card.json",
            "tags": ["runtime"],
            "card": agent_card("Runtime Agent", "http://runtime-a2a.internal/a2a")
        })),
    )
    .await;
    assert_eq!(a2a_reg_status, StatusCode::NO_CONTENT);

    // Before reload: `erp` is hidden/denied by RBAC; `v2-chat` does not exist.
    let (models_v1_code, models_v1) = send_oneshot(&api_app, "GET", "/v1/models", &[], None).await;
    assert_eq!(models_v1_code, StatusCode::OK);
    let ids_v1: Vec<&str> = models_v1["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    assert_eq!(ids_v1, vec!["v1-chat"]);

    let (mcp_v1_code, mcp_v1) = send_oneshot(
        &api_app,
        "GET",
        "/mcp/servers",
        &[("x-synapse-tenant", "acme")],
        None,
    )
    .await;
    assert_eq!(mcp_v1_code, StatusCode::OK);
    let mcp_names_v1: Vec<&str> = mcp_v1["servers"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["name"].as_str())
        .collect();
    assert_eq!(mcp_names_v1, vec!["crm"]);

    // Update all TOML files on disk for revision 2.
    std::fs::write(
        dir.path().join("routes.toml"),
        r#"
[routes."v1-chat"]
policy = "default"
legs = [{ provider = "openai", model = "gpt-4o-mini" }]

[routes."v2-chat"]
policy = "default"
legs = [{ provider = "openai", model = "gpt-4o-mini" }]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pricing.toml"),
        r#"
["openai:gpt-4o-mini"]
input = 10.0
output = 20.0
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("guardrails.toml"),
        r#"
[guardrails.default]
scanners = [
    "secrets",
    { type = "ban_substrings", substrings = ["TOP_SECRET_TOKEN"], action = "block" },
]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("access_policy.toml"),
        r#"
[[rules]]
name = "v2-policy"
effect = "allow"
tenants = ["acme"]
mcp = [
    { server = "erp", tools = ["get_*"] },
    { server = "runtime-mcp", tools = ["*"] },
]
a2a_agents = ["decl-agent", "runtime-a2a"]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("extensions.toml"),
        format!(
            r#"
[[extensions]]
name = "model-gate"
url = "http://{ext_addr}/ext-v2"
surfaces = ["model"]
"#
        ),
    )
    .unwrap();
    // Prune `crm`, keep `erp`.
    std::fs::write(
        dir.path().join("mcp.toml"),
        format!(
            r#"
[[mcp_servers]]
name = "erp"
url = "http://{erp_addr}/mcp"
policy = "default"
headers = {{ Authorization = "Bearer ${{ERP_MCP_TOKEN}}" }}
"#
        ),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("a2a.toml"),
        format!(
            r#"
[[a2a_agents]]
id = "decl-agent"
name = "Declarative v2"
description = "v2"
endpoint_url = "http://decl-v2/a2a"
card_url = "{}/decl/v2-card.json"
policy = "default"
"#,
            card_mock.uri()
        ),
    )
    .unwrap();

    // Trigger POST /internal/reload -> 200 OK, revision == 2, status == "reloaded".
    let (reload_code, reload_body) =
        send_oneshot(&admin_app, "POST", "/internal/reload", &[], None).await;
    assert_eq!(reload_code, StatusCode::OK);
    assert_eq!(reload_body["status"], "reloaded");
    assert_eq!(reload_body["revision"], 2);
    assert_eq!(reload_body["routes"], 2);
    assert_eq!(reload_body["extensions"], 1);
    assert_eq!(reload_body["mcp_servers"], 2); // erp + runtime-mcp (crm pruned)
    assert_eq!(reload_body["a2a_agents"], 2); // decl-agent + runtime-a2a

    // 1. /v1/models lists `v2-chat`.
    let (models_v2_code, models_v2) = send_oneshot(&api_app, "GET", "/v1/models", &[], None).await;
    assert_eq!(models_v2_code, StatusCode::OK);
    let mut ids_v2: Vec<&str> = models_v2["data"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["id"].as_str())
        .collect();
    ids_v2.sort_unstable();
    assert_eq!(ids_v2, vec!["v1-chat", "v2-chat"]);

    // 2. Chat on `v2-chat` invokes new extension, succeeds, and records v2 pricing:
    //    (1000 * 10.0 + 500 * 20.0) / 1_000_000 = 0.02 USD!
    let (chat_ok_code, chat_ok_body) = send_oneshot(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "v2-chat",
            "messages": [{ "role": "user", "content": "hello world" }]
        })),
    )
    .await;
    assert_eq!(chat_ok_code, StatusCode::OK);
    assert_eq!(
        chat_ok_body["choices"][0]["message"]["content"],
        "hello from reloaded gateway"
    );
    assert!(ext_calls.load(Ordering::SeqCst) >= 1);

    assert!(ledger.shutdown(Duration::from_secs(5)).await);
    let chat_rows: Vec<UsageEntry> = ledger_store
        .entries
        .lock()
        .iter()
        .filter(|e| e.op == "chat" && e.route == "v2-chat")
        .cloned()
        .collect();
    assert_eq!(chat_rows.len(), 1);
    assert!(
        (chat_rows[0].cost_usd - 0.02).abs() < 1e-9,
        "expected cost_usd == 0.02, got {}",
        chat_rows[0].cost_usd
    );

    // 3. Guardrail policy updated: `TOP_SECRET_TOKEN` is blocked with 400.
    let (blocked_code, blocked_body) = send_oneshot(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "v2-chat",
            "messages": [{ "role": "user", "content": "leak TOP_SECRET_TOKEN now" }]
        })),
    )
    .await;
    assert_eq!(blocked_code, StatusCode::BAD_REQUEST);
    assert_eq!(blocked_body["error"]["code"], "content_blocked");

    // 4. MCP discovery & live tool call: lists both `erp` and `runtime-mcp` (and NOT pruned `crm`).
    let (mcp_v2_code, mcp_v2) = send_oneshot(
        &api_app,
        "GET",
        "/mcp/servers",
        &[("x-synapse-tenant", "acme")],
        None,
    )
    .await;
    assert_eq!(mcp_v2_code, StatusCode::OK);
    let mut mcp_names_v2: Vec<&str> = mcp_v2["servers"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|s| s["name"].as_str())
        .collect();
    mcp_names_v2.sort_unstable();
    assert_eq!(mcp_names_v2, vec!["erp", "runtime-mcp"]);

    let tool_res =
        mcp_call_tool_oneshot(&api_app, "erp", "get_invoice", json!({ "id": "42" })).await;
    assert_eq!(tool_res["result"]["content"][0]["text"], "invoice:42");
    assert_eq!(
        erp_state
            .auth_headers
            .lock()
            .last()
            .cloned()
            .flatten()
            .as_deref(),
        Some("Bearer erp-tok-v1")
    );

    // 5. A2A discovery lists updated `Declarative v2` AND preserved `Runtime Agent`.
    let (a2a_code, a2a_cat) = send_oneshot(
        &api_app,
        "GET",
        "/.well-known/a2a-agent-catalog.json",
        &[("x-synapse-tenant", "acme")],
        None,
    )
    .await;
    assert_eq!(a2a_code, StatusCode::OK);
    let agents = a2a_cat["agents"].as_array().unwrap();
    assert_eq!(agents.len(), 2);
    let decl = agents.iter().find(|a| a["id"] == "decl-agent").unwrap();
    assert_eq!(decl["name"], "Declarative v2");
    assert!(agents.iter().any(|a| a["id"] == "runtime-a2a"));

    let metrics_text = scrape(&exporter);
    assert!(
        metrics_text.contains(r#"synapse_config_reloads_total{outcome="ok",trigger="http"} 1"#),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains("synapse_config_revision 2"),
        "{metrics_text}"
    );
}

#[tokio::test]
async fn invalid_reload_returns_422_and_rolls_back_all_or_nothing() {
    init_crypto();
    let dir = TempDir::new().unwrap();

    let llm_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_response("still serving v2-chat", 10, 5)),
        )
        .mount(&llm_mock)
        .await;

    std::fs::write(
        dir.path().join("routes.toml"),
        r#"
[routes."v1-chat"]
policy = "default"
legs = [{ provider = "openai", model = "gpt-4o-mini" }]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pricing.toml"),
        r#"
["openai:gpt-4o-mini"]
input = 1.0
output = 2.0
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("guardrails.toml"),
        r#"
[guardrails.default]
scanners = ["secrets"]
"#,
    )
    .unwrap();

    let config = test_config_in_dir(dir.path(), &format!("{}/v1", llm_mock.uri()), &[]);
    let ledger = LedgerHandle::spawn(Arc::new(InMemoryLedger::default()), 64);
    let coordinator = ReloadCoordinator::bootstrap(config, ledger, GatewayMetrics::noop(), None)
        .await
        .unwrap();

    let (api_app, admin_opt) = apps_with_reload(
        Arc::clone(coordinator.gateway()),
        Arc::clone(coordinator.a2a_registry()),
        Arc::clone(coordinator.mcp_registry()),
        Some(Arc::clone(&coordinator)),
        false,
        GatewayAuth::disabled(),
    );
    let admin_app = admin_opt.unwrap();

    // Advance cleanly to revision 2 with `v2-chat`.
    std::fs::write(
        dir.path().join("routes.toml"),
        r#"
[routes."v2-chat"]
policy = "default"
legs = [{ provider = "openai", model = "gpt-4o-mini" }]
"#,
    )
    .unwrap();
    let (r2_code, r2_body) = send_oneshot(&admin_app, "POST", "/internal/reload", &[], None).await;
    assert_eq!(r2_code, StatusCode::OK);
    assert_eq!(r2_body["revision"], 2);

    // Write broken `routes.toml` referencing nonexistent guardrail policy `missing-guard`.
    std::fs::write(
        dir.path().join("routes.toml"),
        r#"
[routes."v2-chat"]
policy = "missing-guard"
legs = [{ provider = "openai", model = "gpt-4o-mini" }]
"#,
    )
    .unwrap();

    let (bad_code, bad_body) =
        send_oneshot(&admin_app, "POST", "/internal/reload", &[], None).await;
    assert_eq!(bad_code, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(bad_body["error"]["type"], "invalid_config");
    assert_eq!(bad_body["error"]["revision"], 2);
    assert!(
        bad_body["error"]["message"]
            .as_str()
            .unwrap_or_default()
            .contains("missing-guard"),
        "unexpected 422 payload: {bad_body}"
    );

    let (st_code, st_body) =
        send_oneshot(&admin_app, "GET", "/internal/reload/status", &[], None).await;
    assert_eq!(st_code, StatusCode::OK);
    assert_eq!(st_body["status"], "ok");
    assert_eq!(st_body["revision"], 2);
    assert!(st_body["last_error"]
        .as_str()
        .unwrap_or_default()
        .contains("missing-guard"));

    // Live traffic on `v2-chat` continues serving uninterrupted on revision 2!
    let (chat_code, chat_body) = send_oneshot(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[],
        Some(json!({
            "model": "v2-chat",
            "messages": [{ "role": "user", "content": "ping" }]
        })),
    )
    .await;
    assert_eq!(chat_code, StatusCode::OK);
    assert_eq!(
        chat_body["choices"][0]["message"]["content"],
        "still serving v2-chat"
    );
}

#[tokio::test]
async fn inflight_sse_stream_completes_on_pinned_snapshot_across_hot_reload() {
    init_crypto();
    let dir = TempDir::new().unwrap();

    let release_chunk2 = Arc::new(Notify::new());
    let release_for_upstream = Arc::clone(&release_chunk2);
    let upstream_router = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let gate = Arc::clone(&release_for_upstream);
            async move {
                let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(8);
                tokio::spawn(async move {
                    let chunk1 =
                        "data: {\"choices\":[{\"delta\":{\"content\":\"chunk-one \"}}]}\n\n";
                    if tx.send(Ok(Bytes::from(chunk1))).await.is_err() {
                        return;
                    }
                    gate.notified().await;
                    let chunk2 = "data: {\"choices\":[{\"delta\":{\"content\":\"chunk-two\"}}]}\n\n\
                                  data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1000,\"completion_tokens\":500,\"total_tokens\":1500}}\n\n\
                                  data: [DONE]\n\n";
                    let _ = tx.send(Ok(Bytes::from(chunk2))).await;
                });
                let stream = futures::stream::unfold(rx, |mut rx| async move {
                    rx.recv().await.map(|item| (item, rx))
                });
                (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    Body::from_stream(stream),
                )
            }
        }),
    );
    let upstream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream_addr = upstream_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(upstream_listener, upstream_router).await;
    });

    // No `output_scanners` on `stream-alias` so chunk 1 flushes immediately without holdback.
    std::fs::write(
        dir.path().join("routes.toml"),
        r#"
[routes."stream-alias"]
legs = [{ provider = "openai", model = "gpt-4o-mini" }]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pricing.toml"),
        r#"
["openai:gpt-4o-mini"]
input = 2.0
output = 4.0
"#,
    )
    .unwrap();

    let ledger_store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn(ledger_store.clone() as Arc<dyn LedgerStore>, 64);
    let config = test_config_in_dir(
        dir.path(),
        &format!("http://{upstream_addr}/v1"),
        &[("SYNAPSE_GUARDRAILS", "optional")],
    );
    let coordinator =
        ReloadCoordinator::bootstrap(config, ledger.clone(), GatewayMetrics::noop(), None)
            .await
            .unwrap();

    let (api_app, admin_opt) = apps_with_reload(
        Arc::clone(coordinator.gateway()),
        Arc::clone(coordinator.a2a_registry()),
        Arc::clone(coordinator.mcp_registry()),
        Some(Arc::clone(&coordinator)),
        false,
        GatewayAuth::disabled(),
    );
    let admin_app = admin_opt.unwrap();

    let gw_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = gw_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(gw_listener, api_app).await;
    });

    let client = reqwest::Client::new();
    let stream_resp = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .header("x-synapse-tenant", "acme")
        .json(&json!({
            "model": "stream-alias",
            "stream": true,
            "messages": [{ "role": "user", "content": "stream across reload" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(stream_resp.status(), reqwest::StatusCode::OK);

    let mut byte_stream = stream_resp.bytes_stream();
    let mut accumulated_sse = String::new();
    while !accumulated_sse.contains("chunk-one ") {
        let next = tokio::time::timeout(Duration::from_secs(5), byte_stream.next())
            .await
            .expect("timed out waiting for SSE chunk 1")
            .expect("stream ended before chunk 1")
            .unwrap();
        accumulated_sse.push_str(&String::from_utf8_lossy(&next));
    }
    assert!(!accumulated_sse.contains("[DONE]"));

    // Remove `stream-alias` and dramatically change pricing in revision 2 while SSE is in flight!
    std::fs::write(
        dir.path().join("routes.toml"),
        r#"
[routes."new-only-alias"]
legs = [{ provider = "openai", model = "gpt-4o-mini" }]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pricing.toml"),
        r#"
["openai:gpt-4o-mini"]
input = 99.0
output = 199.0
"#,
    )
    .unwrap();

    let (reload_code, reload_body) =
        send_oneshot(&admin_app, "POST", "/internal/reload", &[], None).await;
    assert_eq!(reload_code, StatusCode::OK);
    assert_eq!(reload_body["revision"], 2);

    // New request to removed `stream-alias` immediately returns 404!
    let removed_resp = client
        .post(format!("http://{gw_addr}/v1/chat/completions"))
        .json(&json!({
            "model": "stream-alias",
            "messages": [{ "role": "user", "content": "should 404" }]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(removed_resp.status(), reqwest::StatusCode::NOT_FOUND);

    // Release chunk 2 + [DONE] on the pinned revision-1 SSE stream.
    release_chunk2.notify_waiters();
    while let Some(chunk_res) = tokio::time::timeout(Duration::from_secs(5), byte_stream.next())
        .await
        .expect("timed out reading remaining SSE chunks")
    {
        let chunk = chunk_res.unwrap();
        accumulated_sse.push_str(&String::from_utf8_lossy(&chunk));
    }

    assert!(
        accumulated_sse.contains("chunk-two"),
        "missing chunk-two in SSE output:\n{accumulated_sse}"
    );
    assert!(
        accumulated_sse.contains("data: [DONE]"),
        "missing [DONE] in SSE output:\n{accumulated_sse}"
    );

    assert!(ledger.shutdown(Duration::from_secs(5)).await);
    let rows: Vec<UsageEntry> = ledger_store
        .entries
        .lock()
        .iter()
        .filter(|e| e.route == "stream-alias")
        .cloned()
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, "ok");
    // Revision-1 pricing: (1000 * 2.0 + 500 * 4.0) / 1_000_000 = 0.004 USD!
    assert!(
        (rows[0].cost_usd - 0.004).abs() < 1e-9,
        "expected pinned rev-1 cost 0.004, got {}",
        rows[0].cost_usd
    );
}

#[cfg(unix)]
#[tokio::test]
async fn configmap_symlink_swap_triggers_automatic_watch_reload() {
    init_crypto();
    let dir = TempDir::new().unwrap();
    let v1_dir = dir.path().join("..v1");
    let v2_dir = dir.path().join("..v2");
    std::fs::create_dir_all(&v1_dir).unwrap();
    std::fs::create_dir_all(&v2_dir).unwrap();

    std::fs::write(
        v1_dir.join("routes.toml"),
        r#"
[routes."cm-v1"]
legs = [{ provider = "openai", model = "gpt-4o-mini" }]
"#,
    )
    .unwrap();
    std::fs::write(
        v1_dir.join("pricing.toml"),
        r#"
["openai:gpt-4o-mini"]
input = 1.0
output = 2.0
"#,
    )
    .unwrap();

    std::fs::write(
        v2_dir.join("routes.toml"),
        r#"
[routes."cm-v1"]
legs = [{ provider = "openai", model = "gpt-4o-mini" }]

[routes."cm-v2"]
legs = [{ provider = "openai", model = "gpt-4o-mini" }]
"#,
    )
    .unwrap();
    std::fs::write(
        v2_dir.join("pricing.toml"),
        r#"
["openai:gpt-4o-mini"]
input = 1.0
output = 2.0
"#,
    )
    .unwrap();

    std::os::unix::fs::symlink("..v1", dir.path().join("..data")).unwrap();
    std::os::unix::fs::symlink("..data/routes.toml", dir.path().join("routes.toml")).unwrap();
    std::os::unix::fs::symlink("..data/pricing.toml", dir.path().join("pricing.toml")).unwrap();

    let config = test_config_in_dir(
        dir.path(),
        "http://127.0.0.1:9/v1",
        &[("SYNAPSE_GUARDRAILS", "optional")],
    );
    let ledger = LedgerHandle::spawn(Arc::new(InMemoryLedger::default()), 32);
    let coordinator = ReloadCoordinator::bootstrap(config, ledger, GatewayMetrics::noop(), None)
        .await
        .unwrap();

    let (api_app, _) = apps_with_reload(
        Arc::clone(coordinator.gateway()),
        Arc::clone(coordinator.a2a_registry()),
        Arc::clone(coordinator.mcp_registry()),
        Some(Arc::clone(&coordinator)),
        false,
        GatewayAuth::disabled(),
    );

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let watcher_handle = spawn_file_watcher(
        Arc::clone(&coordinator),
        Duration::from_millis(50),
        shutdown_rx,
    );

    // Perform Kubernetes kubelet atomic directory symlink swap: `..data_new -> ..v2`, `rename(..data_new, ..data)`.
    std::os::unix::fs::symlink("..v2", dir.path().join("..data_new")).unwrap();
    std::fs::rename(dir.path().join("..data_new"), dir.path().join("..data")).unwrap();

    wait_until(
        "GET /v1/models reflects ..v2",
        Duration::from_secs(2),
        || {
            let app = api_app.clone();
            async move {
                let (code, body) = send_oneshot(&app, "GET", "/v1/models", &[], None).await;
                code == StatusCode::OK
                    && body["data"]
                        .as_array()
                        .is_some_and(|arr| arr.iter().any(|m| m["id"] == "cm-v2"))
            }
        },
    )
    .await;
    assert_eq!(coordinator.gateway().revision(), 2);

    let _ = shutdown_tx.send(true);
    tokio::time::timeout(Duration::from_secs(2), watcher_handle)
        .await
        .expect("file watcher stopped cleanly")
        .unwrap();
}

type MockWatchTx = mpsc::UnboundedSender<Result<Bytes, std::io::Error>>;

struct MockK8sApiState {
    expected_token: RwLock<String>,
    lists: RwLock<HashMap<String, (String, Vec<Value>)>>,
    watch_streams: RwLock<HashMap<String, Vec<MockWatchTx>>>,
}

impl MockK8sApiState {
    fn new(token: &str) -> Arc<Self> {
        Arc::new(Self {
            expected_token: RwLock::new(token.to_string()),
            lists: RwLock::new(HashMap::new()),
            watch_streams: RwLock::new(HashMap::new()),
        })
    }

    fn set_list(&self, plural: &str, rv: &str, items: Vec<Value>) {
        self.lists
            .write()
            .insert(plural.to_string(), (rv.to_string(), items));
    }

    fn rotate_expected_token(&self, new_token: &str) {
        *self.expected_token.write() = new_token.to_string();
    }

    fn active_watchers(&self, plural: &str) -> usize {
        self.watch_streams
            .read()
            .get(plural)
            .map_or(0, |v| v.iter().filter(|tx| !tx.is_closed()).count())
    }

    fn push_watch_event(&self, plural: &str, ev: &Value) {
        let mut bytes = serde_json::to_vec(ev).unwrap();
        bytes.push(b'\n');
        let payload = Bytes::from(bytes);
        if let Some(senders) = self.watch_streams.write().get_mut(plural) {
            senders.retain(|tx| tx.send(Ok(payload.clone())).is_ok());
        }
    }
}

#[derive(Deserialize, Default)]
struct K8sWatchQuery {
    #[serde(default)]
    watch: Option<String>,
}

async fn mock_k8s_handler(
    State(state): State<Arc<MockK8sApiState>>,
    AxumPath((ns, plural)): AxumPath<(String, String)>,
    Query(q): Query<K8sWatchQuery>,
    headers: HeaderMap,
) -> Response {
    assert_eq!(ns, "ai-prod");
    let expected = format!("Bearer {}", state.expected_token.read().as_str());
    let actual = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if actual != expected {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "kind": "Status", "status": "Failure", "code": 401 })),
        )
            .into_response();
    }

    if q.watch.as_deref() == Some("true") {
        let (tx, rx) = mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
        state
            .watch_streams
            .write()
            .entry(plural)
            .or_default()
            .push(tx);
        let stream = futures::stream::unfold(rx, |mut rx| async move {
            rx.recv().await.map(|item| (item, rx))
        });
        return (
            StatusCode::OK,
            [("content-type", "application/json")],
            Body::from_stream(stream),
        )
            .into_response();
    }

    match state.lists.read().get(&plural).cloned() {
        Some((rv, items)) => (
            StatusCode::OK,
            Json(json!({
                "apiVersion": "synapse.sustentabilitas.io/v1alpha1",
                "metadata": { "resourceVersion": rv },
                "items": items
            })),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

#[tokio::test]
async fn k8s_crd_watch_controller_reconciles_all_five_crds_over_tls_with_token_rotation_and_410_recovery(
) {
    init_crypto();
    let dir = TempDir::new().unwrap();
    let ca_path = dir.path().join("ca.crt");
    let token_path = dir.path().join("sa-token");
    std::fs::write(&token_path, "sa-jwt-v1\n").unwrap();

    let (k8s_srv_tls, _client_tls, ca_pem) = generate_tls_cert_pair();
    std::fs::write(&ca_path, ca_pem).unwrap();

    let llm_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_response("answered via k8s crd", 20, 10)),
        )
        .mount(&llm_mock)
        .await;

    let (erp_addr, erp_state) = spawn_mcp_upstream().await;

    let k8s_state = MockK8sApiState::new("sa-jwt-v1");
    let initial_route = json!({
        "metadata": { "name": "k8s-fast", "namespace": "ai-prod", "resourceVersion": "1" },
        "spec": {
            "policy": "k8s-guard",
            "aiTaskType": "summarize",
            "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
        }
    });
    k8s_state.set_list("synapseroutes", "1", vec![initial_route.clone()]);
    k8s_state.set_list(
        "synapseguardrailpolicies",
        "1",
        vec![json!({
            "metadata": { "name": "k8s-guard", "namespace": "ai-prod", "resourceVersion": "1" },
            "spec": {
                "scanners": [
                    { "type": "ban_substrings", "substrings": ["K8S_BLOCK_WORD"], "action": "block" }
                ]
            }
        })],
    );
    k8s_state.set_list(
        "synapseaccesspolicies",
        "1",
        vec![json!({
            "metadata": { "name": "rbac-v1", "namespace": "ai-prod", "resourceVersion": "1" },
            "spec": {
                "rules": [{
                    "name": "allow-acme",
                    "effect": "allow",
                    "tenants": ["acme"],
                    "mcp": [{ "server": "erp", "tools": ["get_*"] }],
                    "a2aAgents": ["billing-bot"]
                }]
            }
        })],
    );
    k8s_state.set_list(
        "synapsemcpservers",
        "1",
        vec![json!({
            "metadata": { "name": "erp", "namespace": "ai-prod", "resourceVersion": "1" },
            "spec": {
                "url": format!("http://{erp_addr}/mcp"),
                "policy": "k8s-guard",
                "headers": { "Authorization": "Bearer ${ERP_MCP_TOKEN}" }
            }
        })],
    );
    k8s_state.set_list(
        "synapsea2aagents",
        "1",
        vec![json!({
            "metadata": { "name": "billing-bot", "namespace": "ai-prod", "resourceVersion": "1" },
            "spec": {
                "name": "Billing Bot v1",
                "description": "Inline card CRD agent",
                "endpointUrl": "http://billing.internal/a2a",
                "tags": ["finance"],
                "policy": "k8s-guard",
                "card": agent_card("Billing Bot v1", "http://billing.internal/a2a")
            }
        })],
    );
    k8s_state.set_list("synapsequotapolicies", "1", vec![]);

    let k8s_router = Router::new()
        .route(
            "/apis/synapse.sustentabilitas.io/v1alpha1/namespaces/{ns}/{plural}",
            get(mock_k8s_handler),
        )
        .with_state(Arc::clone(&k8s_state));
    let k8s_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let k8s_addr = k8s_listener.local_addr().unwrap();
    let (k8s_srv_stop_tx, k8s_srv_stop_rx) = tokio::sync::watch::channel(false);
    let k8s_srv_task = tokio::spawn(async move {
        serve_tls_with_drain(
            k8s_listener,
            k8s_srv_tls,
            k8s_router,
            k8s_srv_stop_rx,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    });

    // Note: NO `routes.toml` or `pricing.toml` written to `dir`!
    let k8s_api_url = format!("https://127.0.0.1:{}", k8s_addr.port());
    let ca_str = ca_path.display().to_string();
    let tok_str = token_path.display().to_string();
    let config = test_config_in_dir(
        dir.path(),
        &format!("{}/v1", llm_mock.uri()),
        &[
            ("SYNAPSE_K8S_WATCH", "true"),
            ("SYNAPSE_K8S_API_URL", &k8s_api_url),
            ("SYNAPSE_K8S_NAMESPACE", "ai-prod"),
            ("SYNAPSE_K8S_CA_PATH", &ca_str),
            ("SYNAPSE_K8S_TOKEN_PATH", &tok_str),
            ("SYNAPSE_GUARDRAILS", "optional"),
        ],
    );

    let client = K8sClient::from_config(&config).unwrap();
    let store = Arc::new(K8sResourceStore::new());
    let controller = K8sController::with_options(
        client,
        Arc::clone(&store),
        K8sControllerOptions {
            debounce_window: Duration::from_millis(20),
            initial_backoff: Duration::from_millis(25),
            max_backoff: Duration::from_millis(100),
            watch_timeout_secs: 290,
        },
    );
    controller.sync_all().await.unwrap();

    let ledger = LedgerHandle::spawn(Arc::new(InMemoryLedger::default()), 64);
    let coordinator = ReloadCoordinator::bootstrap(
        config,
        ledger,
        GatewayMetrics::noop(),
        Some(controller.store() as Arc<dyn OverlaySource>),
    )
    .await
    .unwrap();

    let (api_app, _) = apps_with_reload(
        Arc::clone(coordinator.gateway()),
        Arc::clone(coordinator.a2a_registry()),
        Arc::clone(coordinator.mcp_registry()),
        Some(Arc::clone(&coordinator)),
        false,
        GatewayAuth::disabled(),
    );

    // Verify initial CRD-only bootstrap across chat, guardrail, MCP, and A2A!
    let (chat_code, chat_body) = send_oneshot(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "k8s-fast",
            "messages": [{ "role": "user", "content": "hello k8s" }]
        })),
    )
    .await;
    assert_eq!(chat_code, StatusCode::OK);
    assert_eq!(
        chat_body["choices"][0]["message"]["content"],
        "answered via k8s crd"
    );

    let (guard_code, _) = send_oneshot(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "k8s-fast",
            "messages": [{ "role": "user", "content": "contains K8S_BLOCK_WORD" }]
        })),
    )
    .await;
    assert_eq!(guard_code, StatusCode::BAD_REQUEST);

    let tool_res =
        mcp_call_tool_oneshot(&api_app, "erp", "get_invoice", json!({ "id": "99" })).await;
    assert_eq!(tool_res["result"]["content"][0]["text"], "invoice:99");
    assert_eq!(erp_state.auth_headers.lock().len(), 1);

    let (cat_code, cat_body) = send_oneshot(
        &api_app,
        "GET",
        "/.well-known/a2a-agent-catalog.json",
        &[("x-synapse-tenant", "acme")],
        None,
    )
    .await;
    assert_eq!(cat_code, StatusCode::OK);
    assert_eq!(cat_body["agents"][0]["name"], "Billing Bot v1");

    // Start live K8s watch loops across all 5 CRD kinds.
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let watcher_handles = controller.spawn_watchers(Arc::clone(&coordinator), shutdown_rx);

    wait_until(
        "all 5 CRD watch streams connected",
        Duration::from_secs(5),
        || {
            let st = Arc::clone(&k8s_state);
            async move {
                CrdKind::ALL
                    .iter()
                    .all(|k| st.active_watchers(k.plural()) >= 1)
            }
        },
    )
    .await;

    // Push live ADDED route `k8s-v2` + MODIFIED A2A agent `Billing Bot v2`!
    k8s_state.push_watch_event(
        "synapseroutes",
        &json!({
            "type": "ADDED",
            "object": {
                "metadata": { "name": "k8s-v2", "namespace": "ai-prod", "resourceVersion": "2" },
                "spec": {
                    "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
                }
            }
        }),
    );
    k8s_state.push_watch_event(
        "synapsea2aagents",
        &json!({
            "type": "MODIFIED",
            "object": {
                "metadata": { "name": "billing-bot", "namespace": "ai-prod", "resourceVersion": "2" },
                "spec": {
                    "name": "Billing Bot v2",
                    "description": "Updated inline card",
                    "endpointUrl": "http://billing.internal/a2a",
                    "tags": ["finance"],
                    "policy": "k8s-guard",
                    "card": agent_card("Billing Bot v2", "http://billing.internal/a2a")
                }
            }
        }),
    );

    wait_until(
        "ADDED k8s-v2 and MODIFIED billing-bot live",
        Duration::from_secs(5),
        || {
            let app = api_app.clone();
            async move {
                let (_, models) = send_oneshot(&app, "GET", "/v1/models", &[], None).await;
                let (_, cat) = send_oneshot(
                    &app,
                    "GET",
                    "/.well-known/a2a-agent-catalog.json",
                    &[("x-synapse-tenant", "acme")],
                    None,
                )
                .await;
                let has_v2 = models["data"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|m| m["id"] == "k8s-v2"));
                let has_bot_v2 = cat["agents"]
                    .as_array()
                    .and_then(|a| a.first())
                    .is_some_and(|ag| ag["name"] == "Billing Bot v2");
                has_v2 && has_bot_v2
            }
        },
    )
    .await;

    // Rotate ServiceAccount Bearer token file AND mock K8s server's expected token,
    // update `synapseroutes` list to prune `k8s-v2` and add `k8s-relisted` at rv "50",
    // then push `410 Gone` watch event to force relist + watch reconnect with rotated token!
    std::fs::write(&token_path, "sa-jwt-rotated-v2\n").unwrap();
    k8s_state.rotate_expected_token("sa-jwt-rotated-v2");
    k8s_state.set_list(
        "synapseroutes",
        "50",
        vec![
            initial_route,
            json!({
                "metadata": { "name": "k8s-relisted", "namespace": "ai-prod", "resourceVersion": "50" },
                "spec": {
                    "legs": [{ "provider": "openai", "model": "gpt-4o-mini" }]
                }
            }),
        ],
    );
    k8s_state.push_watch_event(
        "synapseroutes",
        &json!({
            "type": "ERROR",
            "object": {
                "kind": "Status",
                "apiVersion": "v1",
                "status": "Failure",
                "reason": "Expired",
                "code": 410
            }
        }),
    );

    wait_until(
        "410 Gone relists with rotated Bearer token and activates k8s-relisted",
        Duration::from_secs(5),
        || {
            let app = api_app.clone();
            let ctrl = Arc::clone(&controller);
            async move {
                let (_, models) = send_oneshot(&app, "GET", "/v1/models", &[], None).await;
                let ids: Vec<String> = models["data"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|m| m["id"].as_str().map(str::to_string))
                            .collect()
                    })
                    .unwrap_or_default();
                ctrl.resource_version_of(CrdKind::Route).as_deref() == Some("50")
                    && ids.iter().any(|i| i == "k8s-relisted")
                    && !ids.iter().any(|i| i == "k8s-v2")
            }
        },
    )
    .await;

    // Also push DELETED on `synapsemcpservers` to verify live removal.
    k8s_state.push_watch_event(
        "synapsemcpservers",
        &json!({
            "type": "DELETED",
            "object": {
                "metadata": { "name": "erp", "namespace": "ai-prod", "resourceVersion": "3" }
            }
        }),
    );
    wait_until(
        "DELETED erp removes MCP server",
        Duration::from_secs(5),
        || {
            let app = api_app.clone();
            async move {
                let (_, mcp) = send_oneshot(
                    &app,
                    "GET",
                    "/mcp/servers",
                    &[("x-synapse-tenant", "acme")],
                    None,
                )
                .await;
                mcp["servers"].as_array().is_some_and(Vec::is_empty)
            }
        },
    )
    .await;

    let _ = shutdown_tx.send(true);
    for h in watcher_handles {
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .expect("k8s watcher exited cleanly")
            .unwrap();
    }
    let _ = k8s_srv_stop_tx.send(true);
    tokio::time::timeout(Duration::from_secs(3), k8s_srv_task)
        .await
        .expect("mock k8s TLS server drained cleanly")
        .unwrap();
}

#[tokio::test]
async fn serve_tls_with_shutdown_drains_inflight_request_and_flushes_ledger() {
    init_crypto();
    let dir = TempDir::new().unwrap();

    struct SlowLedger {
        entries: Mutex<Vec<UsageEntry>>,
    }

    #[async_trait]
    impl LedgerStore for SlowLedger {
        async fn record(&self, entry: &UsageEntry) -> Result<(), LedgerError> {
            tokio::time::sleep(Duration::from_millis(20)).await;
            self.entries.lock().push(entry.clone());
            Ok(())
        }
    }

    let upstream_entered = Arc::new(Notify::new());
    let allow_finish = Arc::new(Notify::new());
    let entered_bg = Arc::clone(&upstream_entered);
    let finish_bg = Arc::clone(&allow_finish);

    let slow_upstream = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let entered = Arc::clone(&entered_bg);
            let finish = Arc::clone(&finish_bg);
            async move {
                entered.notify_one();
                finish.notified().await;
                (
                    StatusCode::OK,
                    [("content-type", "text/event-stream")],
                    sse_chat_response("drained cleanly over tls", 12, 8),
                )
            }
        }),
    );
    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(up_listener, slow_upstream).await;
    });

    std::fs::write(
        dir.path().join("routes.toml"),
        r#"
[routes."drain-route"]
legs = [{ provider = "openai", model = "gpt-4o-mini" }]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pricing.toml"),
        r#"
["openai:gpt-4o-mini"]
input = 1.0
output = 2.0
"#,
    )
    .unwrap();

    let slow_store = Arc::new(SlowLedger {
        entries: Mutex::new(Vec::new()),
    });
    let ledger = LedgerHandle::spawn(slow_store.clone() as Arc<dyn LedgerStore>, 64);
    let config = test_config_in_dir(
        dir.path(),
        &format!("http://{up_addr}/v1"),
        &[("SYNAPSE_GUARDRAILS", "optional")],
    );
    let coordinator =
        ReloadCoordinator::bootstrap(config, ledger.clone(), GatewayMetrics::noop(), None)
            .await
            .unwrap();

    let (api_app, _) = apps_with_reload(
        Arc::clone(coordinator.gateway()),
        Arc::clone(coordinator.a2a_registry()),
        Arc::clone(coordinator.mcp_registry()),
        Some(Arc::clone(&coordinator)),
        false,
        GatewayAuth::disabled(),
    );

    let (srv_tls, client_tls, _ca_pem) = generate_tls_cert_pair();
    let tls_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let tls_addr = tls_listener.local_addr().unwrap();

    let (shutdown_tx, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let srv_task = tokio::spawn(async move {
        serve_tls_with_shutdown(tls_listener, srv_tls, api_app, async move {
            let _ = shutdown_rx.changed().await;
        })
        .await
    });

    let https_client = reqwest::Client::builder()
        .use_preconfigured_tls((*client_tls).clone())
        .build()
        .unwrap();

    let url = format!("https://localhost:{}/v1/chat/completions", tls_addr.port());
    let req_client = https_client.clone();
    let inflight_req = tokio::spawn(async move {
        req_client
            .post(&url)
            .header("x-synapse-tenant", "acme")
            .json(&json!({
                "model": "drain-route",
                "messages": [{ "role": "user", "content": "hold open during drain" }]
            }))
            .send()
            .await
    });

    // Wait until the request is genuinely inside the slow upstream handler.
    tokio::time::timeout(Duration::from_secs(5), upstream_entered.notified())
        .await
        .expect("in-flight TLS request entered upstream");

    // Fire shutdown signal while request is in flight!
    shutdown_tx.send(true).unwrap();

    // Give the accept loop a moment to break and drop the TCP listener, then verify
    // new connection attempts are immediately refused while the in-flight request drains.
    wait_until(
        "TLS listener stops accepting new connections",
        Duration::from_secs(2),
        || async move { tokio::net::TcpStream::connect(tls_addr).await.is_err() },
    )
    .await;
    assert!(
        !srv_task.is_finished(),
        "server task must wait for in-flight request before returning"
    );

    // Release the slow upstream response and verify both client + server complete cleanly!
    allow_finish.notify_waiters();

    let resp = tokio::time::timeout(Duration::from_secs(5), inflight_req)
        .await
        .expect("in-flight HTTPS request completed")
        .unwrap()
        .unwrap();
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let body: Value = resp.json().await.unwrap();
    assert_eq!(
        body["choices"][0]["message"]["content"],
        "drained cleanly over tls"
    );

    // Drop the client pool so any idle H2 connection closes promptly, and await server drain.
    drop(https_client);

    let srv_result = tokio::time::timeout(Duration::from_secs(5), srv_task)
        .await
        .expect("serve_tls_with_shutdown returned within drain window")
        .unwrap();
    assert!(srv_result.is_ok(), "expected Ok(()), got {srv_result:?}");

    // Deterministic FIFO flush guarantees the slow ledger write completed!
    assert!(ledger.shutdown(Duration::from_secs(5)).await);
    let entries = slow_store.entries.lock().clone();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].route, "drain-route");
    assert_eq!(entries[0].tenant, "acme");
    assert_eq!(entries[0].status, "ok");

    // Also verify `serve_tls_with_drain` bounds hung connections by `drain_timeout` and aborts cleanly.
    let (srv_tls_2, client_tls_2, _) = generate_tls_cert_pair();
    let hung_entered = Arc::new(Notify::new());
    let hung_entered_bg = Arc::clone(&hung_entered);
    let hung_app = Router::new().route(
        "/hang",
        get(move || {
            let n = Arc::clone(&hung_entered_bg);
            async move {
                n.notify_one();
                std::future::pending::<&'static str>().await
            }
        }),
    );
    let hung_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let hung_addr = hung_listener.local_addr().unwrap();
    let (hung_stop_tx, hung_stop_rx) = tokio::sync::watch::channel(false);
    let hung_srv = tokio::spawn(async move {
        serve_tls_with_drain(
            hung_listener,
            srv_tls_2,
            hung_app,
            hung_stop_rx,
            Duration::from_millis(50),
        )
        .await
    });
    let hung_client = reqwest::Client::builder()
        .use_preconfigured_tls((*client_tls_2).clone())
        .build()
        .unwrap();
    let hung_req = tokio::spawn(async move {
        hung_client
            .get(format!("https://localhost:{}/hang", hung_addr.port()))
            .send()
            .await
    });
    tokio::time::timeout(Duration::from_secs(2), hung_entered.notified())
        .await
        .expect("hung request entered handler");
    hung_stop_tx.send(true).unwrap();
    let hung_srv_res = tokio::time::timeout(Duration::from_secs(2), hung_srv)
        .await
        .expect("serve_tls_with_drain enforced drain_timeout")
        .unwrap();
    assert!(hung_srv_res.is_ok());
    let _ = hung_req.await;
}
