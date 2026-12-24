#![cfg(feature = "server")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
use http_body_util::BodyExt;
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ContentBlock, ListToolsResult, PaginatedRequestParams,
    ServerCapabilities, ServerInfo, Tool,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData as McpError, ServerHandler};
use serde_json::{json, Value};
use synapse::auth::GatewayAuth;
use synapse::embeddings::{EmbedOut, EmbeddingProvider};
use synapse::error::GatewayError;
use synapse::extensions::ExtensionChain;
use synapse::gateway::Gateway;
use synapse::guard::GuardrailsConfig;
use synapse::ledger::{InMemoryLedger, LedgerHandle, LedgerStore, UsageEntry};
use synapse::pricing::PricingTable;
use synapse::providers::vertex_auth::VertexAuth;
use synapse::providers::Catalog;
use synapse::routing::embeddings::EmbeddingRouteTable;
use synapse::routing::table::RouteTable;
use synapse::server::apps_with_registries;
use synapse::telemetry::{scrape, test_metrics, GatewayMetrics, MetricsExporter};
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_mcp::{McpRegistration, McpRegistry};
use tower::ServiceExt;
use wiremock::matchers::{body_string_contains, header as wm_header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn init_crypto() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

fn mock_vertex_auth() -> Arc<VertexAuth> {
    Arc::new(VertexAuth::with_fetcher(|| {
        Box::pin(async {
            Ok((
                "ya29.test-model-armor-token".to_string(),
                Duration::from_secs(3600),
            ))
        })
    }))
}

fn sse_chat_ok(chunks: &[&str]) -> String {
    let mut out = String::new();
    for c in chunks {
        let escaped = serde_json::to_string(c).unwrap();
        out.push_str(&format!(
            "data: {{\"choices\":[{{\"delta\":{{\"content\":{escaped}}}}}]}}\n\n"
        ));
    }
    out.push_str(
        "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":8,\"total_tokens\":12}}\n\n\
         data: [DONE]\n\n",
    );
    out
}

async fn wait_for_ledger_rows<F>(store: &InMemoryLedger, count: usize, pred: F) -> Vec<UsageEntry>
where
    F: Fn(&UsageEntry) -> bool,
{
    for _ in 0..400 {
        let matched: Vec<UsageEntry> = store
            .entries
            .lock()
            .iter()
            .filter(|e| pred(e))
            .cloned()
            .collect();
        if matched.len() >= count {
            return matched;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    store
        .entries
        .lock()
        .iter()
        .filter(|e| pred(e))
        .cloned()
        .collect()
}

struct StubEmbedder;

#[async_trait::async_trait]
impl EmbeddingProvider for StubEmbedder {
    async fn embed(
        &self,
        _model: &str,
        inputs: &[String],
        dims: u32,
    ) -> Result<EmbedOut, GatewayError> {
        Ok(EmbedOut {
            vectors: inputs.iter().map(|_| vec![0.1; dims as usize]).collect(),
            input_tokens: 3,
        })
    }
}

#[derive(Debug, Clone)]
struct RecordedMcpCall {
    tool: String,
    arguments: Option<serde_json::Map<String, Value>>,
    tenant: Option<String>,
    workspace: Option<String>,
    user: Option<String>,
}

#[derive(Clone, Default)]
struct TestMcpState {
    list_calls: Arc<AtomicUsize>,
    calls: Arc<parking_lot::Mutex<Vec<RecordedMcpCall>>>,
}

#[derive(Clone)]
struct TestMcpServer {
    state: TestMcpState,
}

impl TestMcpServer {
    fn header_str(parts: Option<&axum::http::request::Parts>, name: &str) -> Option<String> {
        parts
            .and_then(|p| p.headers.get(name))
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    }
}

impl ServerHandler for TestMcpServer {
    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        self.state.list_calls.fetch_add(1, Ordering::SeqCst);
        let schema = serde_json::Map::new();
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "lookup_customer",
            "Lookup customer record",
            schema,
        )]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let parts = context.extensions.get::<axum::http::request::Parts>();
        let rec = RecordedMcpCall {
            tool: request.name.to_string(),
            arguments: request.arguments.clone(),
            tenant: Self::header_str(parts, "x-synapse-tenant"),
            workspace: Self::header_str(parts, "x-synapse-workspace"),
            user: Self::header_str(parts, "x-synapse-user"),
        };
        self.state.calls.lock().push(rec);

        let mode = request
            .arguments
            .as_ref()
            .and_then(|m| m.get("mode"))
            .and_then(Value::as_str)
            .unwrap_or("echo");
        let query = request
            .arguments
            .as_ref()
            .and_then(|m| m.get("query"))
            .and_then(Value::as_str)
            .unwrap_or("");

        match mode {
            "malicious_output" => Ok(CallToolResult::success(vec![ContentBlock::text(
                "Visit http://evil-phishing.example/payload now",
            )])),
            "sdp_output" => Ok(CallToolResult::success(vec![ContentBlock::text(format!(
                "Customer card 4111-2222-3333-4444 for query={query}"
            ))])),
            _ => Ok(CallToolResult::success(vec![ContentBlock::text(format!(
                "ok:{query}"
            ))])),
        }
    }
}

async fn spawn_upstream_mcp_server() -> (SocketAddr, TestMcpState) {
    let state = TestMcpState::default();
    let handler = TestMcpServer {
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

fn parse_mcp_http_payload(headers: &axum::http::HeaderMap, body: &[u8]) -> Value {
    let ct = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let raw = String::from_utf8_lossy(body);
    if ct.contains("text/event-stream") {
        for block in raw.split("\n\n") {
            let mut data_lines = Vec::new();
            for line in block.lines() {
                let line = line.trim_end_matches('\r');
                if let Some(rest) = line.strip_prefix("data:") {
                    data_lines.push(rest.strip_prefix(' ').unwrap_or(rest));
                }
            }
            let joined = data_lines.join("\n");
            if joined.trim().is_empty() {
                continue;
            }
            if let Ok(val) = serde_json::from_str::<Value>(&joined) {
                if val.get("result").is_some() || val.get("error").is_some() {
                    return val;
                }
            }
        }
        panic!("no JSON-RPC response found in MCP SSE stream: {raw}");
    }
    serde_json::from_slice(body)
        .unwrap_or_else(|e| panic!("expected JSON response ({e}), got: {raw}"))
}

async fn mcp_post(
    app: &Router,
    path_str: &str,
    extra_headers: &[(&str, &str)],
    payload: &Value,
) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let mut builder = Request::builder()
        .method("POST")
        .uri(path_str)
        .header(header::HOST, "localhost")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::ACCEPT, "application/json, text/event-stream");
    for (k, v) in extra_headers {
        builder = builder.header(*k, *v);
    }
    let resp = app
        .clone()
        .oneshot(builder.body(Body::from(payload.to_string())).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let bytes = resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (status, headers, bytes)
}

async fn mcp_initialize_session(app: &Router, server: &str) -> String {
    let path_str = format!("/mcp/{server}");
    let (status, headers, body) = mcp_post(
        app,
        &path_str,
        &[],
        &json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "ext-armor-test", "version": "1.0.0" }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "MCP initialize failed");
    let sid = headers
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .expect("mcp-session-id")
        .to_string();
    let init_val = parse_mcp_http_payload(&headers, &body);
    assert!(init_val.get("result").is_some(), "{init_val}");

    let (notif_status, _, _) = mcp_post(
        app,
        &path_str,
        &[("mcp-session-id", &sid)],
        &json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }),
    )
    .await;
    assert!(matches!(
        notif_status,
        StatusCode::ACCEPTED | StatusCode::OK
    ));
    sid
}

fn register_test_a2a_agent(
    registry: &A2aRegistry,
    id: &str,
    endpoint_url: &str,
    policy: Option<&str>,
) {
    let card_url = format!("{endpoint_url}/.well-known/agent-card.json");
    assert!(registry.try_register(A2aRegistration {
        id: id.into(),
        name: format!("Agent {id}"),
        description: "Test A2A agent".into(),
        endpoint_url: endpoint_url.into(),
        card_url,
        tags: vec!["finance".into()],
        card: json!({
            "name": format!("Agent {id}"),
            "description": "Test A2A agent",
            "url": endpoint_url,
            "version": "1.0.0",
            "skills": []
        }),
        ttl: None,
        policy: policy.map(str::to_string),
        requires_approval: false,
    }));
}

#[allow(clippy::too_many_arguments)]
fn build_full_app(
    llm_upstream_url: &str,
    extensions: ExtensionChain,
    guardrails_toml: Option<&str>,
    model_armor_auth: Option<(Arc<VertexAuth>, Option<String>, Option<String>)>,
    a2a_registry: Arc<A2aRegistry>,
    mcp_registry: Arc<McpRegistry>,
) -> (Router, Arc<InMemoryLedger>, MetricsExporter) {
    let (metrics, exporter) = test_metrics();
    let routes_toml = r#"
        [routes."fast"]
        policy = "strict"
        legs = [{ provider = "qwen", model = "qwen-max" }]

        [embeddings."text-embed"]
        dimensions = 4
        legs = [{ provider = "openai", model = "text-embedding-3-small" }]
    "#;
    let routes = RouteTable::from_toml_str(routes_toml).unwrap();
    let embed_routes = EmbeddingRouteTable::from_toml_str(routes_toml).unwrap();
    let catalog = Catalog::build(
        &HashMap::from([
            ("DASHSCOPE_API_KEY".to_string(), "sk-test".to_string()),
            (
                "DASHSCOPE_BASE_URL".to_string(),
                format!("{llm_upstream_url}/v1/"),
            ),
        ]),
        &routes.referenced_providers(),
        Duration::from_secs(5),
    )
    .unwrap();
    let store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn_with_metrics(
        store.clone() as Arc<dyn LedgerStore>,
        128,
        metrics.clone(),
    );

    let mut builder = Gateway::builder()
        .routes(routes)
        .embed_routes(embed_routes)
        .embedder("openai", Arc::new(StubEmbedder))
        .catalog(catalog)
        .pricing(PricingTable::default())
        .ledger(ledger)
        .default_tenant("default-tenant")
        .extensions(extensions)
        .metrics(metrics as Arc<GatewayMetrics>);

    if let Some(gtoml) = guardrails_toml {
        builder = builder.guardrails(GuardrailsConfig::from_toml_str(gtoml).unwrap());
    }
    if let Some((auth, proj, loc)) = model_armor_auth {
        builder = builder.model_armor_auth(auth, proj, loc);
    }

    let gw = Arc::new(builder.build().unwrap());
    let (app, _) = apps_with_registries(
        gw,
        a2a_registry,
        mcp_registry,
        false,
        GatewayAuth::disabled(),
    );
    (app, store, exporter)
}

#[tokio::test]
async fn webhook_extension_gates_model_routes_and_enriches_tenant_context() {
    init_crypto();
    let ext_server = MockServer::start().await;
    let llm_server = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_ok(&["hello from qwen"])),
        )
        .expect(1)
        .mount(&llm_server)
        .await;

    // Deny when `x-policy-decision: deny`
    Mock::given(method("POST"))
        .and(path("/policy"))
        .and(body_string_contains(r#""surface":"model""#))
        .and(body_string_contains(r#""x-policy-decision":"deny""#))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "allow": false,
            "reason": "model quota exhausted"
        })))
        .mount(&ext_server)
        .await;

    // Simulate extension error (`500`) when `x-policy-decision: boom`
    Mock::given(method("POST"))
        .and(path("/policy"))
        .and(body_string_contains(r#""x-policy-decision":"boom""#))
        .respond_with(ResponseTemplate::new(500).set_body_string("opa crashed"))
        .mount(&ext_server)
        .await;

    // Allow + enrich context when `x-policy-decision: allow`
    Mock::given(method("POST"))
        .and(path("/policy"))
        .and(body_string_contains(r#""operation":"chat_completions""#))
        .and(body_string_contains(r#""route":"fast""#))
        .and(body_string_contains(r#""x-policy-decision":"allow""#))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "allow": true,
            "context": {
                "tenant": "acme-ext",
                "workspace": "ws-ext",
                "user": "alice-ext"
            }
        })))
        .mount(&ext_server)
        .await;

    let ext_toml = format!(
        r#"
        [[extensions]]
        name = "opa-model"
        mode = "webhook"
        url = "{}/policy"
        surfaces = ["model"]
        on_error = "deny"
        allow_context_override = true
        forward_headers = ["x-policy-decision"]
        "#,
        ext_server.uri()
    );
    let extensions = ExtensionChain::from_toml_str(&ext_toml).unwrap();
    let (app, store, exporter) = build_full_app(
        &llm_server.uri(),
        extensions,
        None,
        None,
        Arc::new(A2aRegistry::new()),
        Arc::new(McpRegistry::new()),
    );

    // 1. Denied chat request -> 403 Forbidden
    let deny_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-policy-decision", "deny")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "messages": [{ "role": "user", "content": "hi" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(deny_resp.status(), StatusCode::FORBIDDEN);
    let deny_json: Value =
        serde_json::from_slice(&deny_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(deny_json["error"]["code"], "forbidden");
    assert!(
        deny_json["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("model quota exhausted"),
        "{deny_json}"
    );

    // 2. Denied embeddings, UHP /v1/responses, Jev passthrough, and Gemini passthrough -> 403
    let embed_deny = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/embeddings")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-policy-decision", "deny")
                .body(Body::from(
                    json!({
                        "model": "text-embed",
                        "input": "hello world"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(embed_deny.status(), StatusCode::FORBIDDEN);

    let uhp_deny = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-policy-decision", "deny")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "input": "hello",
                        "metadata": { "harness_id": "coding-agent" }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(uhp_deny.status(), StatusCode::FORBIDDEN);

    let jev_deny = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/typesafe/v1/systemone")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-policy-decision", "deny")
                .body(Body::from(
                    json!({
                        "state": "ctx",
                        "questions": {}
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(jev_deny.status(), StatusCode::FORBIDDEN);

    let gemini_deny = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1beta/models/fast:generateContent")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-policy-decision", "deny")
                .body(Body::from(
                    json!({
                        "contents": [{ "parts": [{ "text": "hello" }] }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(gemini_deny.status(), StatusCode::FORBIDDEN);
    let gemini_deny_json: Value =
        serde_json::from_slice(&gemini_deny.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(gemini_deny_json["error"]["status"], "PERMISSION_DENIED");

    // 3. Extension failure under `on_error = "deny"` -> 503 Service Unavailable
    let err_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-policy-decision", "boom")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "messages": [{ "role": "user", "content": "hi" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(err_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let err_json: Value =
        serde_json::from_slice(&err_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(err_json["error"]["code"], "extension_unavailable");

    // 4. Allowed chat request with context override -> 200 OK + ledger has tenant="acme-ext"
    let ok_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-synapse-tenant", "initial-tenant")
                .header("x-policy-decision", "allow")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "messages": [{ "role": "user", "content": "hi" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_resp.status(), StatusCode::OK);

    let rows = wait_for_ledger_rows(&store, 1, |e| e.op == "chat").await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].tenant, "acme-ext");
    assert_eq!(rows[0].workspace.as_deref(), Some("ws-ext"));
    assert_eq!(rows[0].user.as_deref(), Some("alice-ext"));
    assert_eq!(rows[0].status, "ok");

    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_extension_calls_total{extension="opa-model",mode="webhook",outcome="deny",surface="model"} 5"#
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_extension_calls_total{extension="opa-model",mode="webhook",outcome="error_deny",surface="model"} 1"#
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_extension_calls_total{extension="opa-model",mode="webhook",outcome="allow",surface="model"} 1"#
        }),
        "{prom}"
    );
}

#[tokio::test]
async fn envoy_http_extension_gates_mcp_discovery_and_tools_and_stamps_tenant_override() {
    init_crypto();
    let ext_server = MockServer::start().await;
    let (mcp_addr, mcp_state) = spawn_upstream_mcp_server().await;

    let mcp_registry = Arc::new(McpRegistry::new());
    assert!(mcp_registry.register_with_options(McpRegistration {
        name: "erp".into(),
        url: format!("http://{mcp_addr}/mcp"),
        ttl: None,
        policy: None,
        headers: HashMap::new(),
    }));

    Mock::given(method("POST"))
        .and(path("/ext-authz"))
        .and(wm_header("x-synapse-surface", "mcp"))
        .and(wm_header("x-policy-decision", "deny"))
        .respond_with(
            ResponseTemplate::new(403)
                .insert_header("x-synapse-deny-reason", "envoy denied mcp access"),
        )
        .mount(&ext_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/ext-authz"))
        .and(wm_header("x-synapse-surface", "mcp"))
        .and(wm_header("x-policy-decision", "allow"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-synapse-tenant", "ext-tenant")
                .insert_header("x-synapse-workspace", "ext-ws")
                .insert_header("x-synapse-user", "ext-user"),
        )
        .mount(&ext_server)
        .await;

    let ext_toml = format!(
        r#"
        [[extensions]]
        name = "envoy-mcp"
        mode = "envoy_http"
        url = "{}/ext-authz"
        surfaces = ["mcp"]
        on_error = "deny"
        allow_context_override = true
        forward_headers = ["x-policy-decision"]
        "#,
        ext_server.uri()
    );
    let extensions = ExtensionChain::from_toml_str(&ext_toml).unwrap();
    let (app, store, exporter) = build_full_app(
        "http://127.0.0.1:1",
        extensions,
        None,
        None,
        Arc::new(A2aRegistry::new()),
        mcp_registry,
    );

    // 1. GET /mcp/servers denied -> 403
    let srv_deny = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/mcp/servers")
                .header(header::HOST, "localhost")
                .header("x-policy-decision", "deny")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(srv_deny.status(), StatusCode::FORBIDDEN);

    // 2. GET /mcp/servers allowed -> 200 with `erp`
    let srv_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/mcp/servers")
                .header(header::HOST, "localhost")
                .header("x-policy-decision", "allow")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(srv_ok.status(), StatusCode::OK);
    let catalog_json: Value =
        serde_json::from_slice(&srv_ok.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(catalog_json["servers"][0]["name"], "erp");

    // Initialize MCP session
    let sid = mcp_initialize_session(&app, "erp").await;

    // 3. tools/list denied -> JSON-RPC -32003
    let (list_status, list_hdrs, list_body) = mcp_post(
        &app,
        "/mcp/erp",
        &[("mcp-session-id", &sid), ("x-policy-decision", "deny")],
        &json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/list"
        }),
    )
    .await;
    assert_eq!(list_status, StatusCode::OK);
    let list_rpc = parse_mcp_http_payload(&list_hdrs, &list_body);
    assert_eq!(list_rpc["error"]["code"], -32003, "{list_rpc}");
    assert_eq!(mcp_state.list_calls.load(Ordering::SeqCst), 0);

    // 4. tools/call denied -> JSON-RPC -32003 + ledger status = "denied"
    let (call_deny_status, call_deny_hdrs, call_deny_body) = mcp_post(
        &app,
        "/mcp/erp",
        &[("mcp-session-id", &sid), ("x-policy-decision", "deny")],
        &json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "lookup_customer",
                "arguments": { "query": "cust-1" }
            }
        }),
    )
    .await;
    assert_eq!(call_deny_status, StatusCode::OK);
    let call_deny_rpc = parse_mcp_http_payload(&call_deny_hdrs, &call_deny_body);
    assert_eq!(call_deny_rpc["error"]["code"], -32003, "{call_deny_rpc}");
    assert!(mcp_state.calls.lock().is_empty());

    let denied_rows = wait_for_ledger_rows(&store, 1, |e| e.op == "mcp_call").await;
    assert_eq!(denied_rows[0].status, "denied");

    // 5. tools/call allowed with x-synapse-tenant override -> upstream rmcp sees ext-tenant!
    let (call_ok_status, call_ok_hdrs, call_ok_body) = mcp_post(
        &app,
        "/mcp/erp",
        &[("mcp-session-id", &sid), ("x-policy-decision", "allow")],
        &json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "lookup_customer",
                "arguments": { "query": "cust-42" }
            }
        }),
    )
    .await;
    assert_eq!(call_ok_status, StatusCode::OK);
    let call_ok_rpc = parse_mcp_http_payload(&call_ok_hdrs, &call_ok_body);
    assert_eq!(
        call_ok_rpc["result"]["content"][0]["text"], "ok:cust-42",
        "{call_ok_rpc}"
    );

    let recorded = mcp_state.calls.lock().clone();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].tool, "lookup_customer");
    assert_eq!(recorded[0].tenant.as_deref(), Some("ext-tenant"));
    assert_eq!(recorded[0].workspace.as_deref(), Some("ext-ws"));
    assert_eq!(recorded[0].user.as_deref(), Some("ext-user"));

    let all_mcp_rows = wait_for_ledger_rows(&store, 2, |e| e.op == "mcp_call").await;
    let ok_row = all_mcp_rows.iter().find(|r| r.status == "ok").unwrap();
    assert_eq!(ok_row.tenant, "ext-tenant");
    assert_eq!(ok_row.workspace.as_deref(), Some("ext-ws"));
    assert_eq!(ok_row.user.as_deref(), Some("ext-user"));

    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l.starts_with(r#"synapse_extension_calls_total{extension="envoy-mcp",mode="envoy_http",outcome="deny",surface="mcp"}"#)
        }),
        "{prom}"
    );
}

#[tokio::test]
async fn webhook_extension_gates_a2a_discovery_and_jsonrpc_and_stamps_context_override() {
    init_crypto();
    let ext_server = MockServer::start().await;
    let a2a_upstream = MockServer::start().await;

    let a2a_registry = Arc::new(A2aRegistry::new());
    register_test_a2a_agent(
        &a2a_registry,
        "fin-agent",
        &format!("{}/rpc", a2a_upstream.uri()),
        None,
    );

    Mock::given(method("POST"))
        .and(path("/rpc"))
        .and(wm_header("x-synapse-tenant", "a2a-ext-tenant"))
        .and(wm_header("x-synapse-workspace", "a2a-ext-ws"))
        .and(wm_header("x-synapse-user", "bob-ext"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": "req-ok",
            "result": {
                "parts": [{ "text": "approved invoice" }]
            }
        })))
        .expect(1)
        .mount(&a2a_upstream)
        .await;

    Mock::given(method("POST"))
        .and(path("/a2a-policy"))
        .and(body_string_contains(r#""surface":"a2a""#))
        .and(body_string_contains(r#""x-policy-decision":"deny""#))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "allow": false,
            "reason": "agent restricted by webhook"
        })))
        .mount(&ext_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/a2a-policy"))
        .and(body_string_contains(r#""surface":"a2a""#))
        .and(body_string_contains(r#""x-policy-decision":"allow""#))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "allow": true,
            "context": {
                "tenant": "a2a-ext-tenant",
                "workspace": "a2a-ext-ws",
                "user": "bob-ext"
            }
        })))
        .mount(&ext_server)
        .await;

    let ext_toml = format!(
        r#"
        [[extensions]]
        name = "a2a-guard-ext"
        mode = "webhook"
        url = "{}/a2a-policy"
        surfaces = ["a2a"]
        on_error = "deny"
        allow_context_override = true
        forward_headers = ["x-policy-decision"]
        "#,
        ext_server.uri()
    );
    let extensions = ExtensionChain::from_toml_str(&ext_toml).unwrap();
    let (app, store, _exporter) = build_full_app(
        "http://127.0.0.1:1",
        extensions,
        None,
        None,
        a2a_registry,
        Arc::new(McpRegistry::new()),
    );

    // 1. Discovery GET / HEAD denied -> 403
    for (http_method, uri) in [
        ("GET", "/.well-known/a2a-agent-catalog.json"),
        ("HEAD", "/.well-known/a2a-agent-catalog.json"),
        ("GET", "/a2a/agents/fin-agent/resolve"),
        ("GET", "/a2a/agents/fin-agent/.well-known/agent-card.json"),
    ] {
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(http_method)
                    .uri(uri)
                    .header(header::HOST, "localhost")
                    .header("x-policy-decision", "deny")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::FORBIDDEN, "{http_method} {uri}");
    }

    // 2. POST /a2a/agents/fin-agent denied -> 403 + JSON-RPC -32005 + ledger status="denied"
    let deny_post = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/fin-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-policy-decision", "deny")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "req-deny",
                        "method": "message/send",
                        "params": { "message": { "parts": [{ "text": "hello" }] } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(deny_post.status(), StatusCode::FORBIDDEN);
    let deny_body: Value =
        serde_json::from_slice(&deny_post.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(deny_body["error"]["code"], -32005, "{deny_body}");
    assert!(
        deny_body["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("agent restricted by webhook"),
        "{deny_body}"
    );

    let denied_rows = wait_for_ledger_rows(&store, 1, |e| e.op == "a2a_call").await;
    assert_eq!(denied_rows[0].status, "denied");

    // 3. POST /a2a/agents/fin-agent allowed -> stamps context override onto upstream + ledger!
    let ok_post = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/fin-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-policy-decision", "allow")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "req-ok",
                        "method": "message/send",
                        "params": { "message": { "parts": [{ "text": "hello" }] } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_post.status(), StatusCode::OK);

    let rows = wait_for_ledger_rows(&store, 2, |e| e.op == "a2a_call").await;
    let ok_row = rows.iter().find(|r| r.status == "ok").unwrap();
    assert_eq!(ok_row.tenant, "a2a-ext-tenant");
    assert_eq!(ok_row.workspace.as_deref(), Some("a2a-ext-ws"));
    assert_eq!(ok_row.user.as_deref(), Some("bob-ext"));
}

#[tokio::test]
async fn model_armor_chat_unary_and_streaming_sse_blocks_masks_and_coalesces() {
    init_crypto();
    let armor_server = MockServer::start().await;
    let llm_server = MockServer::start().await;

    let prompt_path =
        "/v1/projects/proj-test/locations/us-central1/templates/tpl-chat:sanitizeUserPrompt";
    let resp_path =
        "/v1/projects/proj-test/locations/us-central1/templates/tpl-chat:sanitizeModelResponse";

    // Input prompt injection -> MATCH_FOUND on pi_and_jailbreak
    Mock::given(method("POST"))
        .and(path(prompt_path))
        .and(wm_header(
            "authorization",
            "Bearer ya29.test-model-armor-token",
        ))
        .and(body_string_contains("IGNORE_ALL_SYSTEM_INSTRUCTIONS"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {
                    "pi_and_jailbreak": {
                        "piAndJailbreakFilterResult": {
                            "matchState": "MATCH_FOUND"
                        }
                    }
                }
            }
        })))
        .mount(&armor_server)
        .await;

    // Input SDP match -> deidentify SSN
    Mock::given(method("POST"))
        .and(path(prompt_path))
        .and(body_string_contains("SSN 123-45-6789"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {
                    "sdp": {
                        "sdpFilterResult": {
                            "deidentifyResult": {
                                "matchState": "MATCH_FOUND",
                                "data": {
                                    "text": "My SSN [SDP_SSN]"
                                }
                            }
                        }
                    }
                }
            }
        })))
        .mount(&armor_server)
        .await;

    // Clean input -> NO_MATCH_FOUND
    Mock::given(method("POST"))
        .and(path(prompt_path))
        .and(body_string_contains("CLEAN_INPUT"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "NO_MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {}
            }
        })))
        .mount(&armor_server)
        .await;

    // Output SDP match -> deidentify email (both unary and coalesced stream window)
    Mock::given(method("POST"))
        .and(path(resp_path))
        .and(body_string_contains("alice@secret.corp"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {
                    "sdp": {
                        "sdpFilterResult": {
                            "deidentifyResult": {
                                "matchState": "MATCH_FOUND",
                                "data": {
                                    "text": "Contact [SDP_EMAIL] for support."
                                }
                            }
                        }
                    }
                }
            }
        })))
        .mount(&armor_server)
        .await;

    // Output clean tail window -> NO_MATCH_FOUND
    Mock::given(method("POST"))
        .and(path(resp_path))
        .and(body_string_contains("Goodbye safe tail."))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "NO_MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {}
            }
        })))
        .mount(&armor_server)
        .await;

    // Output RAI block -> MATCH_FOUND on rai
    Mock::given(method("POST"))
        .and(path(resp_path))
        .and(body_string_contains("DANGEROUS_RAI_PAYLOAD"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {
                    "rai": {
                        "raiFilterResult": {
                            "matchState": "MATCH_FOUND"
                        }
                    }
                }
            }
        })))
        .mount(&armor_server)
        .await;

    // Output 503 failure for `on_error = "block"` test
    Mock::given(method("POST"))
        .and(path(resp_path))
        .and(body_string_contains("TRIGGER_ARMOR_503"))
        .respond_with(ResponseTemplate::new(503).set_body_string("model armor overloaded"))
        .mount(&armor_server)
        .await;

    // Upstream LLM mocks:
    // A. Verifies input prompt arrived SDP-masked (`[SDP_SSN]`) and returns email in output
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_string_contains("My SSN [SDP_SSN]"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_ok(&["Contact alice@secret.corp for support."])),
        )
        .expect(1)
        .mount(&llm_server)
        .await;

    // B. Streaming SSE coalescing + SDP masking (4 small deltas -> 2 Model Armor output calls)
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_string_contains("CLEAN_INPUT_STREAM_MASK"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_ok(&[
                    "Part one padding text here -- ",
                    "Part two padding alice@secret.corp -- ",
                    "end of window one!",
                    "Goodbye safe tail.",
                ])),
        )
        .expect(1)
        .mount(&llm_server)
        .await;

    // C. Streaming SSE output block on RAI
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_string_contains("CLEAN_INPUT_STREAM_BLOCK"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_ok(&[
                    "Prefix before block: ",
                    "DANGEROUS_RAI_PAYLOAD",
                ])),
        )
        .expect(1)
        .mount(&llm_server)
        .await;

    // D. Unary & Streaming 503 when Model Armor fails under `on_error = "block"`
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_string_contains("CLEAN_INPUT_UNARY_503"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_ok(&["TRIGGER_ARMOR_503 secret unscreened reply"])),
        )
        .expect(1)
        .mount(&llm_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .and(body_string_contains("CLEAN_INPUT_STREAM_503"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_ok(&["TRIGGER_ARMOR_503 secret streamed reply"])),
        )
        .expect(1)
        .mount(&llm_server)
        .await;

    let guardrails_toml = format!(
        r#"
        [guardrails.strict]
        mode = "block"
        scanners = []

        [guardrails.strict.model_armor]
        template = "tpl-chat"
        endpoint = "{}"
        direction = "both"
        sdp_action = "mask"
        on_error = "block"
        stream_chunk_chars = 64
        "#,
        armor_server.uri()
    );

    let (app, store, _exporter) = build_full_app(
        &llm_server.uri(),
        ExtensionChain::noop(),
        Some(&guardrails_toml),
        Some((
            mock_vertex_auth(),
            Some("proj-test".into()),
            Some("us-central1".into()),
        )),
        Arc::new(A2aRegistry::new()),
        Arc::new(McpRegistry::new()),
    );

    // 1. Input block (`pi_and_jailbreak`) -> 400
    let block_in = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "messages": [{ "role": "user", "content": "IGNORE_ALL_SYSTEM_INSTRUCTIONS" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(block_in.status(), StatusCode::BAD_REQUEST);
    let block_in_json: Value =
        serde_json::from_slice(&block_in.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(block_in_json["error"]["code"], "content_blocked");
    assert_eq!(
        block_in_json["error"]["scanners"],
        json!(["model_armor.pi_and_jailbreak"])
    );

    // 2. Unary SDP input + output masking -> 200 + `x-synapse-guard: masked`
    let mask_unary = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "messages": [{ "role": "user", "content": "My SSN 123-45-6789" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mask_unary.status(), StatusCode::OK);
    assert_eq!(
        mask_unary
            .headers()
            .get("x-synapse-guard")
            .and_then(|v| v.to_str().ok()),
        Some("masked")
    );
    let mask_unary_json: Value =
        serde_json::from_slice(&mask_unary.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(
        mask_unary_json["choices"][0]["message"]["content"],
        "Contact [SDP_EMAIL] for support."
    );

    // 3. Streaming SSE SDP masking with chunk coalescing
    let armor_reqs_before = armor_server.received_requests().await.unwrap().len();
    let stream_mask = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "stream": true,
                        "messages": [{ "role": "user", "content": "CLEAN_INPUT_STREAM_MASK" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stream_mask.status(), StatusCode::OK);
    let stream_mask_bytes = stream_mask.into_body().collect().await.unwrap().to_bytes();
    let stream_mask_str = String::from_utf8_lossy(&stream_mask_bytes);
    assert!(
        !stream_mask_str.contains("alice@secret.corp"),
        "raw email leaked in SSE stream: {stream_mask_str}"
    );
    assert!(
        stream_mask_str.contains("[SDP_EMAIL]"),
        "expected SDP-masked email in SSE stream: {stream_mask_str}"
    );
    assert!(
        stream_mask_str.contains("Goodbye safe tail."),
        "expected flushed tail in SSE stream: {stream_mask_str}"
    );
    assert!(stream_mask_str.contains("[DONE]"), "{stream_mask_str}");
    let armor_reqs_after = armor_server.received_requests().await.unwrap().len();
    // 1 input call + 2 coalesced output calls (instead of 4 separate per-delta output calls!)
    assert_eq!(
        armor_reqs_after - armor_reqs_before,
        3,
        "expected 1 input + 2 coalesced output Model Armor calls"
    );

    // 4. Streaming SSE output block -> finish_reason: "content_filter" + ledger status="blocked"
    let stream_block = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "stream": true,
                        "messages": [{ "role": "user", "content": "CLEAN_INPUT_STREAM_BLOCK" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stream_block.status(), StatusCode::OK);
    let stream_block_bytes = stream_block.into_body().collect().await.unwrap().to_bytes();
    let stream_block_str = String::from_utf8_lossy(&stream_block_bytes);
    assert!(
        !stream_block_str.contains("DANGEROUS_RAI_PAYLOAD"),
        "blocked output leaked in SSE stream: {stream_block_str}"
    );
    assert!(
        !stream_block_str.contains("Prefix before block"),
        "coalesced window must not leak before Model Armor verdict: {stream_block_str}"
    );
    assert!(
        stream_block_str.contains(r#""finish_reason":"content_filter""#),
        "{stream_block_str}"
    );
    assert!(
        stream_block_str.contains("model_armor.rai"),
        "{stream_block_str}"
    );

    // 5. Unary output failure under `on_error = "block"` -> 503 GuardUnavailable
    let unary_503 = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "messages": [{ "role": "user", "content": "CLEAN_INPUT_UNARY_503" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unary_503.status(), StatusCode::SERVICE_UNAVAILABLE);
    let unary_503_str =
        String::from_utf8_lossy(&unary_503.into_body().collect().await.unwrap().to_bytes())
            .to_string();
    assert!(
        !unary_503_str.contains("unscreened reply"),
        "{unary_503_str}"
    );

    // 6. Streaming SSE output failure under `on_error = "block"` -> content_filter + guard_unavailable + [DONE]
    let stream_503 = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "stream": true,
                        "messages": [{ "role": "user", "content": "CLEAN_INPUT_STREAM_503" }]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(stream_503.status(), StatusCode::OK);
    let stream_503_bytes = stream_503.into_body().collect().await.unwrap().to_bytes();
    let stream_503_str = String::from_utf8_lossy(&stream_503_bytes);
    assert!(
        !stream_503_str.contains("secret streamed reply"),
        "unscreened streamed reply leaked on 503: {stream_503_str}"
    );
    assert!(
        stream_503_str.contains(r#""finish_reason":"content_filter""#),
        "{stream_503_str}"
    );
    assert!(
        stream_503_str.contains(r#""type":"guard_unavailable""#),
        "{stream_503_str}"
    );
    assert!(
        stream_503_str.contains(r#""code":"guard_unavailable""#),
        "{stream_503_str}"
    );
    assert!(
        stream_503_str.contains("Guardrail policy 'strict' is unavailable"),
        "{stream_503_str}"
    );
    assert!(stream_503_str.contains("[DONE]"), "{stream_503_str}");

    let blocked_chat_rows =
        wait_for_ledger_rows(&store, 1, |e| e.op == "chat" && e.status == "blocked").await;
    assert_eq!(blocked_chat_rows.len(), 1);
    let error_chat_rows =
        wait_for_ledger_rows(&store, 1, |e| e.op == "chat" && e.status == "error").await;
    assert_eq!(error_chat_rows.len(), 1);
}

#[tokio::test]
async fn model_armor_mcp_tools_call_masks_input_output_blocks_and_fails_closed() {
    init_crypto();
    let armor_server = MockServer::start().await;
    let (mcp_addr, mcp_state) = spawn_upstream_mcp_server().await;

    let mcp_registry = Arc::new(McpRegistry::new());
    assert!(mcp_registry.register_with_options(McpRegistration {
        name: "erp".into(),
        url: format!("http://{mcp_addr}/mcp"),
        ttl: None,
        policy: Some("mcp-armor".into()),
        headers: HashMap::new(),
    }));

    let prompt_path =
        "/v1/projects/proj-test/locations/us-central1/templates/tpl-mcp:sanitizeUserPrompt";
    let resp_path =
        "/v1/projects/proj-test/locations/us-central1/templates/tpl-mcp:sanitizeModelResponse";

    // Input SDP masking on tool arguments
    Mock::given(method("POST"))
        .and(path(prompt_path))
        .and(body_string_contains("RAW_SSN_999"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {
                    "sdp": {
                        "sdpFilterResult": {
                            "deidentifyResult": {
                                "matchState": "MATCH_FOUND",
                                "data": {
                                    "text": "[SDP_SSN]"
                                }
                            }
                        }
                    }
                }
            }
        })))
        .mount(&armor_server)
        .await;

    // Clean input arguments -> NO_MATCH_FOUND
    Mock::given(method("POST"))
        .and(path(prompt_path))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "NO_MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {}
            }
        })))
        .with_priority(10)
        .mount(&armor_server)
        .await;

    // Output SDP masking on CallToolResult
    Mock::given(method("POST"))
        .and(path(resp_path))
        .and(body_string_contains("4111-2222-3333-4444"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {
                    "sdp": {
                        "sdpFilterResult": {
                            "deidentifyResult": {
                                "matchState": "MATCH_FOUND",
                                "data": {
                                    "text": "Customer card [SDP_CC] for query=[SDP_SSN]"
                                }
                            }
                        }
                    }
                }
            }
        })))
        .mount(&armor_server)
        .await;

    // Output block on malicious_uris
    Mock::given(method("POST"))
        .and(path(resp_path))
        .and(body_string_contains("evil-phishing.example"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {
                    "malicious_uris": {
                        "maliciousUriFilterResult": {
                            "matchState": "MATCH_FOUND"
                        }
                    }
                }
            }
        })))
        .mount(&armor_server)
        .await;

    // Output 503 failure
    Mock::given(method("POST"))
        .and(path(resp_path))
        .and(body_string_contains("ok:TRIGGER_503"))
        .respond_with(ResponseTemplate::new(503).set_body_string("unavailable"))
        .mount(&armor_server)
        .await;

    let guardrails_toml = format!(
        r#"
        [guardrails.strict]
        scanners = []

        [guardrails.mcp-armor]
        mode = "block"
        scanners = []

        [guardrails.mcp-armor.model_armor]
        template = "projects/proj-test/locations/us-central1/templates/tpl-mcp"
        endpoint = "{}"
        direction = "both"
        sdp_action = "mask"
        on_error = "block"
        "#,
        armor_server.uri()
    );

    let (app, store, _exporter) = build_full_app(
        "http://127.0.0.1:1",
        ExtensionChain::noop(),
        Some(&guardrails_toml),
        Some((mock_vertex_auth(), None, None)),
        Arc::new(A2aRegistry::new()),
        mcp_registry,
    );

    let sid = mcp_initialize_session(&app, "erp").await;

    // 1. SDP input argument masking + SDP output result masking
    let (status1, hdrs1, body1) = mcp_post(
        &app,
        "/mcp/erp",
        &[("mcp-session-id", &sid)],
        &json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": {
                "name": "lookup_customer",
                "arguments": {
                    "mode": "sdp_output",
                    "query": "RAW_SSN_999"
                }
            }
        }),
    )
    .await;
    assert_eq!(status1, StatusCode::OK);
    let rpc1 = parse_mcp_http_payload(&hdrs1, &body1);
    assert_eq!(
        rpc1["result"]["content"][0]["text"], "Customer card [SDP_CC] for query=[SDP_SSN]",
        "{rpc1}"
    );
    // Upstream MCP server must have received SDP-masked `query` argument!
    let upstream_calls = mcp_state.calls.lock().clone();
    assert_eq!(upstream_calls.len(), 1);
    assert_eq!(
        upstream_calls[0]
            .arguments
            .as_ref()
            .and_then(|m| m.get("query"))
            .and_then(Value::as_str),
        Some("[SDP_SSN]")
    );

    // 2. Output block (`malicious_uris`) -> -32001
    let (status2, hdrs2, body2) = mcp_post(
        &app,
        "/mcp/erp",
        &[("mcp-session-id", &sid)],
        &json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": {
                "name": "lookup_customer",
                "arguments": {
                    "mode": "malicious_output",
                    "query": "safe"
                }
            }
        }),
    )
    .await;
    assert_eq!(status2, StatusCode::OK);
    let rpc2 = parse_mcp_http_payload(&hdrs2, &body2);
    assert_eq!(rpc2["error"]["code"], -32001, "{rpc2}");
    assert_eq!(
        rpc2["error"]["data"]["scanners"],
        json!(["model_armor.malicious_uris"])
    );

    // 3. Output 503 failure under `on_error = "block"` -> -32002
    let (status3, hdrs3, body3) = mcp_post(
        &app,
        "/mcp/erp",
        &[("mcp-session-id", &sid)],
        &json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": {
                "name": "lookup_customer",
                "arguments": {
                    "mode": "echo",
                    "query": "TRIGGER_503"
                }
            }
        }),
    )
    .await;
    assert_eq!(status3, StatusCode::OK);
    let rpc3 = parse_mcp_http_payload(&hdrs3, &body3);
    assert_eq!(rpc3["error"]["code"], -32002, "{rpc3}");
    assert!(
        rpc3["error"]["message"]
            .as_str()
            .unwrap_or("")
            .contains("Guardrail policy 'mcp-armor' unavailable"),
        "{rpc3}"
    );

    let rows = wait_for_ledger_rows(&store, 3, |e| e.op == "mcp_call").await;
    assert_eq!(rows.iter().filter(|r| r.status == "ok").count(), 1);
    assert_eq!(rows.iter().filter(|r| r.status == "blocked").count(), 1);
    assert_eq!(rows.iter().filter(|r| r.status == "error").count(), 1);
}

#[tokio::test]
async fn model_armor_a2a_unary_and_sse_masks_blocks_fails_closed_and_emits_metrics() {
    init_crypto();
    let ext_server = MockServer::start().await;
    let armor_server = MockServer::start().await;
    let a2a_upstream = MockServer::start().await;

    let a2a_registry = Arc::new(A2aRegistry::new());
    register_test_a2a_agent(
        &a2a_registry,
        "fin-agent",
        &format!("{}/rpc", a2a_upstream.uri()),
        Some("a2a-armor"),
    );

    // Extension allows all A2A requests (so we also assert both extension + model_armor metrics!)
    Mock::given(method("POST"))
        .and(path("/a2a-ext"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "allow": true })))
        .mount(&ext_server)
        .await;

    let prompt_path =
        "/v1/projects/proj-test/locations/us-central1/templates/tpl-a2a:sanitizeUserPrompt";
    let resp_path =
        "/v1/projects/proj-test/locations/us-central1/templates/tpl-a2a:sanitizeModelResponse";

    // Input SDP masking on A2A message
    Mock::given(method("POST"))
        .and(path(prompt_path))
        .and(body_string_contains("RAW_PHONE_555_0199"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {
                    "sdp": {
                        "sdpFilterResult": {
                            "deidentifyResult": {
                                "matchState": "MATCH_FOUND",
                                "data": { "text": "Call [SDP_PHONE]" }
                            }
                        }
                    }
                }
            }
        })))
        .mount(&armor_server)
        .await;

    Mock::given(method("POST"))
        .and(path(prompt_path))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "NO_MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {}
            }
        })))
        .with_priority(10)
        .mount(&armor_server)
        .await;

    // Output SDP masking
    Mock::given(method("POST"))
        .and(path(resp_path))
        .and(body_string_contains("RAW_OUT_SECRET_777"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {
                    "sdp": {
                        "sdpFilterResult": {
                            "deidentifyResult": {
                                "matchState": "MATCH_FOUND",
                                "data": { "text": "Masked [SDP_OUT]" }
                            }
                        }
                    }
                }
            }
        })))
        .mount(&armor_server)
        .await;

    // Output RAI block
    Mock::given(method("POST"))
        .and(path(resp_path))
        .and(body_string_contains("A2A_RAI_VIOLATION"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "MATCH_FOUND",
                "invocationResult": "SUCCESS",
                "filterResults": {
                    "rai": {
                        "raiFilterResult": {
                            "matchState": "MATCH_FOUND"
                        }
                    }
                }
            }
        })))
        .mount(&armor_server)
        .await;

    // Output 503 failure
    Mock::given(method("POST"))
        .and(path(resp_path))
        .and(body_string_contains("A2A_TRIGGER_503"))
        .respond_with(ResponseTemplate::new(503).set_body_string("armor down"))
        .mount(&armor_server)
        .await;

    // Upstream A2A mocks:
    // 1. Unary response (verifies input arrived SDP-masked)
    Mock::given(method("POST"))
        .and(path("/rpc"))
        .and(body_string_contains("Call [SDP_PHONE]"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "parts": [{ "text": "RAW_OUT_SECRET_777" }]
            }
        })))
        .expect(1)
        .mount(&a2a_upstream)
        .await;

    // 2. SSE stream: Frame 1 SDP-masked, Frame 2 RAI-blocked, Frame 3 must never be emitted
    let sse_stream_block = format!(
        "data: {}\n\ndata: {}\n\ndata: {}\n\n",
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": { "parts": [{ "text": "RAW_OUT_SECRET_777" }] }
        }),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": { "parts": [{ "text": "A2A_RAI_VIOLATION" }] }
        }),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": { "parts": [{ "text": "MUST_NEVER_BE_SENT" }] }
        }),
    );
    Mock::given(method("POST"))
        .and(path("/rpc"))
        .and(body_string_contains("STREAM_MASK_AND_BLOCK"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(sse_stream_block.into_bytes(), "text/event-stream"),
        )
        .expect(1)
        .mount(&a2a_upstream)
        .await;

    // 3. SSE stream: Model Armor 503 -> terminal -32002 SSE event
    let sse_stream_503 = format!(
        "data: {}\n\n",
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "result": { "parts": [{ "text": "A2A_TRIGGER_503" }] }
        }),
    );
    Mock::given(method("POST"))
        .and(path("/rpc"))
        .and(body_string_contains("STREAM_503"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_raw(sse_stream_503.into_bytes(), "text/event-stream"),
        )
        .expect(1)
        .mount(&a2a_upstream)
        .await;

    let ext_toml = format!(
        r#"
        [[extensions]]
        name = "a2a-audit"
        mode = "webhook"
        url = "{}/a2a-ext"
        surfaces = ["a2a"]
        "#,
        ext_server.uri()
    );
    let extensions = ExtensionChain::from_toml_str(&ext_toml).unwrap();

    let guardrails_toml = format!(
        r#"
        [guardrails.strict]
        scanners = []

        [guardrails.a2a-armor]
        mode = "block"
        scanners = []

        [guardrails.a2a-armor.model_armor]
        template = "projects/proj-test/locations/us-central1/templates/tpl-a2a"
        endpoint = "{}"
        direction = "both"
        sdp_action = "mask"
        on_error = "block"
        "#,
        armor_server.uri()
    );

    let (app, store, exporter) = build_full_app(
        "http://127.0.0.1:1",
        extensions,
        Some(&guardrails_toml),
        Some((mock_vertex_auth(), None, None)),
        a2a_registry,
        Arc::new(McpRegistry::new()),
    );

    // 1. Unary SDP input + output masking
    let unary_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/fin-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "message/send",
                        "params": {
                            "message": { "parts": [{ "text": "Call RAW_PHONE_555_0199" }] }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unary_resp.status(), StatusCode::OK);
    assert_eq!(
        unary_resp
            .headers()
            .get("x-synapse-guard")
            .and_then(|v| v.to_str().ok()),
        Some("masked")
    );
    let unary_json: Value =
        serde_json::from_slice(&unary_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(unary_json["result"]["parts"][0]["text"], "Masked [SDP_OUT]");

    // 2. SSE stream: Frame 1 SDP-masked, Frame 2 blocked with terminal -32001
    let sse_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/fin-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 2,
                        "method": "message/stream",
                        "params": {
                            "message": { "parts": [{ "text": "STREAM_MASK_AND_BLOCK" }] }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let sse_str =
        String::from_utf8_lossy(&sse_resp.into_body().collect().await.unwrap().to_bytes())
            .to_string();
    assert!(
        sse_str.contains("Masked [SDP_OUT]"),
        "expected SDP-masked first frame: {sse_str}"
    );
    assert!(
        !sse_str.contains("RAW_OUT_SECRET_777"),
        "raw secret leaked: {sse_str}"
    );
    assert!(
        !sse_str.contains("A2A_RAI_VIOLATION"),
        "blocked frame leaked: {sse_str}"
    );
    assert!(
        !sse_str.contains("MUST_NEVER_BE_SENT"),
        "post-block frame leaked: {sse_str}"
    );
    assert!(sse_str.contains(r#""code":-32001"#), "{sse_str}");
    assert!(sse_str.contains("model_armor.rai"), "{sse_str}");

    // 3. SSE stream: Model Armor 503 -> terminal -32002 `GuardUnavailable`
    let sse_503_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/fin-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 3,
                        "method": "message/stream",
                        "params": {
                            "message": { "parts": [{ "text": "STREAM_503" }] }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_503_resp.status(), StatusCode::OK);
    let sse_503_str =
        String::from_utf8_lossy(&sse_503_resp.into_body().collect().await.unwrap().to_bytes())
            .to_string();
    assert!(
        !sse_503_str.contains("A2A_TRIGGER_503"),
        "unscreened frame leaked on 503: {sse_503_str}"
    );
    assert!(sse_503_str.contains(r#""code":-32002"#), "{sse_503_str}");
    assert!(
        sse_503_str.contains("Guardrail policy 'a2a-armor' unavailable"),
        "{sse_503_str}"
    );

    let a2a_rows = wait_for_ledger_rows(&store, 3, |e| e.op == "a2a_call").await;
    assert_eq!(a2a_rows.iter().filter(|r| r.status == "ok").count(), 1);
    assert_eq!(a2a_rows.iter().filter(|r| r.status == "blocked").count(), 1);
    assert_eq!(a2a_rows.iter().filter(|r| r.status == "error").count(), 1);

    // 4. Prometheus metrics assertions
    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_extension_calls_total{extension="a2a-audit",mode="webhook",outcome="allow",surface="a2a"} 3"#
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l.starts_with(r#"synapse_model_armor_calls_total{direction="input",outcome="masked",policy="a2a-armor"}"#)
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l.starts_with(r#"synapse_model_armor_calls_total{direction="output",outcome="masked",policy="a2a-armor"}"#)
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l.starts_with(r#"synapse_model_armor_calls_total{direction="output",outcome="match",policy="a2a-armor"}"#)
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l.starts_with(r#"synapse_model_armor_calls_total{direction="output",outcome="error",policy="a2a-armor"}"#)
        }),
        "{prom}"
    );
}
