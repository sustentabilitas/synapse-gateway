#![cfg(feature = "server")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{header, HeaderName, HeaderValue, Request, StatusCode};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::Router;
use http_body_util::BodyExt;
use opentelemetry::trace::{SpanKind, Status};
use opentelemetry::{KeyValue, Value as OtelValue};
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ClientCapabilities, ClientInfo, ContentBlock,
    Implementation, ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerInfo, Tool,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::{ErrorData as McpError, ServerHandler, ServiceExt as RmcpServiceExt};
use serde_json::{json, Value};
use synapse::auth::GatewayAuth;
use synapse::config::OtelTracesSampler;
use synapse::embeddings::openai::OpenAiEmbedder;
use synapse::embeddings::EmbeddingProvider;
use synapse::gateway::Gateway;
use synapse::ledger::{InMemoryLedger, LedgerHandle, LedgerStore};
use synapse::pricing::PricingTable;
use synapse::providers::Catalog;
use synapse::routing::embeddings::EmbeddingRouteTable;
use synapse::routing::table::RouteTable;
use synapse::server::{apps_with_registries, router};
use synapse::telemetry::{build_json_subscriber_with_writer, install_tracer, test_tracer};
use synapse::trace_ctx::{TRACEPARENT_HEADER, TRACESTATE_HEADER, X_TRACE_ID_HEADER};
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_mcp::McpRegistry;
use tower::ServiceExt;
use tracing::instrument::WithSubscriber as _;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn init_crypto() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let _ = tracing::subscriber::set_global_default(build_json_subscriber_with_writer(
        std::io::sink,
        "info",
    ));
}

#[derive(Clone, Default)]
struct SharedLogBuffer(Arc<parking_lot::Mutex<Vec<u8>>>);

struct SharedLogGuard(Arc<parking_lot::Mutex<Vec<u8>>>);

impl std::io::Write for SharedLogGuard {
    fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
        self.0.lock().extend_from_slice(data);
        Ok(data.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for SharedLogBuffer {
    type Writer = SharedLogGuard;

    fn make_writer(&'a self) -> Self::Writer {
        SharedLogGuard(Arc::clone(&self.0))
    }
}

#[derive(Clone)]
struct SimpleMcpServer;

impl ServerHandler for SimpleMcpServer {
    fn get_info(&self) -> ServerInfo {
        ServerInfo::new(ServerCapabilities::builder().enable_tools().build())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(vec![Tool::new(
            "lookup_invoice",
            "Lookup invoice by ID",
            serde_json::Map::new(),
        )]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        Ok(CallToolResult::success(vec![ContentBlock::text(format!(
            "invoice-ok:{}",
            request.name
        ))]))
    }
}

async fn spawn_mcp_upstream() -> SocketAddr {
    let svc = StreamableHttpService::new(
        || Ok(SimpleMcpServer),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default().disable_allowed_hosts(),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, Router::new().nest_service("/mcp", svc)).await;
    });
    addr
}

#[tokio::test]
async fn span_hierarchy_and_openllmetry_attributes_across_unary_and_barrier_sse_chat_embeddings_mcp_and_a2a(
) {
    init_crypto();

    // 1. Barrier-capable OpenAI-compat LLM upstream (`/v1/chat/completions`) serving
    //    both unary-buffered (`stream: false` in client request, SSE from DashScope) and
    //    barrier-gated streaming SSE (`stream: true` in client request).
    let (chat_sse_tx, chat_sse_rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(8);
    let chat_rx_slot = Arc::new(parking_lot::Mutex::new(Some(chat_sse_rx)));
    let chat_call_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let chat_slot_bg = Arc::clone(&chat_rx_slot);
    let chat_count_bg = Arc::clone(&chat_call_count);

    let llm_app = Router::new().route(
        "/v1/chat/completions",
        post(move || {
            let slot = Arc::clone(&chat_slot_bg);
            let count = Arc::clone(&chat_count_bg);
            async move {
                let n = count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n == 0 {
                    // First call: unary chat request
                    let sse = "data: {\"choices\":[{\"delta\":{\"content\":\"unary-answer\"}}],\"model\":\"qwen-max-2026\"}\n\n\
                               data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"model\":\"qwen-max-2026\",\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":5,\"total_tokens\":17}}\n\n\
                               data: [DONE]\n\n";
                    let mut resp = (StatusCode::OK, sse).into_response();
                    resp.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("text/event-stream"),
                    );
                    resp
                } else {
                    // Second call: barrier-gated streaming SSE
                    let rx = slot.lock().take().expect("chat SSE rx");
                    let stream = futures::stream::unfold(rx, |mut rx| async move {
                        rx.recv().await.map(|item| (item, rx))
                    });
                    let mut resp = (StatusCode::OK, Body::from_stream(stream)).into_response();
                    resp.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("text/event-stream"),
                    );
                    resp
                }
            }
        }),
    );
    let llm_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let llm_addr = llm_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(llm_listener, llm_app).await;
    });

    // 2. Embeddings upstream (`wiremock` at `/embeddings`)
    let embed_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/embeddings"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "data": [{ "index": 0, "embedding": [0.25, 0.5, 0.75, 1.0] }],
            "usage": { "total_tokens": 9 }
        })))
        .mount(&embed_mock)
        .await;

    // 3. MCP Streamable HTTP upstream (`/mcp`)
    let mcp_upstream_addr = spawn_mcp_upstream().await;

    // 4. Barrier-gated A2A SSE upstream (`/a2a`)
    let (a2a_sse_tx, a2a_sse_rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(8);
    let a2a_rx_slot = Arc::new(parking_lot::Mutex::new(Some(a2a_sse_rx)));
    let a2a_slot_bg = Arc::clone(&a2a_rx_slot);
    let a2a_app = Router::new().route(
        "/a2a",
        post(move || {
            let slot = Arc::clone(&a2a_slot_bg);
            async move {
                let rx = slot.lock().take().expect("a2a SSE rx");
                let stream = futures::stream::unfold(rx, |mut rx| async move {
                    rx.recv().await.map(|item| (item, rx))
                });
                let mut resp = (StatusCode::OK, Body::from_stream(stream)).into_response();
                resp.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream"),
                );
                resp
            }
        }),
    );
    let a2a_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a2a_addr = a2a_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(a2a_listener, a2a_app).await;
    });

    // Build Gateway + registries with `test_tracer()`
    let routes = RouteTable::from_toml_str(
        r#"[routes."fast"]
           legs = [{ provider = "qwen", model = "qwen-max" }]"#,
    )
    .unwrap();
    let env = HashMap::from([
        ("DASHSCOPE_API_KEY".to_string(), "sk-test".to_string()),
        (
            "DASHSCOPE_BASE_URL".to_string(),
            format!("http://{llm_addr}/v1"),
        ),
    ]);
    let catalog =
        Catalog::build(&env, &routes.referenced_providers(), Duration::from_secs(5)).unwrap();
    let embed_routes = EmbeddingRouteTable::from_toml_str(
        r#"
        [embeddings."text-embed"]
        dimensions = 4
        legs = [{ provider = "openai", model = "text-embedding-3-small" }]
        "#,
    )
    .unwrap();

    let store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn(store as Arc<dyn LedgerStore>, 64);
    let (tracer, collector) = test_tracer();

    let gw = Arc::new(
        Gateway::builder()
            .routes(routes)
            .catalog(catalog)
            .pricing(PricingTable::default())
            .ledger(ledger)
            .embed_routes(embed_routes)
            .embedder(
                "openai",
                Arc::new(OpenAiEmbedder::new(
                    embed_mock.uri(),
                    "sk-embed".into(),
                    Duration::from_secs(5),
                )) as Arc<dyn EmbeddingProvider>,
            )
            .tracer(tracer)
            .default_tenant("acme")
            .build()
            .unwrap(),
    );

    let mcp_reg = Arc::new(McpRegistry::new());
    mcp_reg.register(
        "erp".into(),
        format!("http://{mcp_upstream_addr}/mcp"),
        None,
    );

    let a2a_reg = Arc::new(A2aRegistry::new());
    let a2a_url = format!("http://{a2a_addr}/a2a");
    assert!(a2a_reg.try_register(A2aRegistration {
        id: "climate-agent".into(),
        name: "Climate Agent".into(),
        description: "A2A streaming test agent".into(),
        endpoint_url: a2a_url.clone(),
        card_url: format!("{a2a_url}/.well-known/agent-card.json"),
        tags: Vec::new(),
        card: json!({
            "name": "Climate Agent",
            "description": "A2A streaming test agent",
            "url": a2a_url,
            "version": "1.0.0",
            "skills": []
        }),
        ttl: None,
        policy: None,
        requires_approval: false,
    }));

    let (app, _) = apps_with_registries(gw, a2a_reg, mcp_reg, false, GatewayAuth::disabled());

    // --- Phase A: Unary `/v1/chat/completions` ---
    let unary_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-synapse-tenant", "acme")
                .header(
                    TRACEPARENT_HEADER,
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                )
                .header(TRACESTATE_HEADER, "vendor=acme")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "messages": [{"role": "user", "content": "hello unary"}]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unary_resp.status(), StatusCode::OK);
    assert_eq!(
        unary_resp.headers()[X_TRACE_ID_HEADER],
        "4bf92f3577b34da6a3ce929d0e0e4736"
    );
    let _ = unary_resp.into_body().collect().await.unwrap();

    {
        let spans = collector.exported_spans();
        let srv = spans
            .iter()
            .find(|s| s.name == "HTTP POST /v1/chat/completions")
            .expect("missing unary HTTP Server span");
        let chat = spans
            .iter()
            .find(|s| s.name == "gen_ai.chat")
            .expect("missing unary gen_ai.chat span");
        assert_eq!(srv.span_kind, SpanKind::Server);
        assert_eq!(chat.span_kind, SpanKind::Client);
        assert_eq!(chat.parent_span_id, srv.span_context.span_id());
        assert_eq!(chat.status, Status::Ok);
        assert!(chat.attributes.contains(&KeyValue::new(
            "gen_ai.system",
            OtelValue::from("dashscope")
        )));
        assert!(chat.attributes.contains(&KeyValue::new(
            "gen_ai.request.model",
            OtelValue::from("fast")
        )));
        assert!(chat.attributes.contains(&KeyValue::new(
            "gen_ai.response.model",
            OtelValue::from("qwen-max")
        )));
        assert!(chat.attributes.contains(&KeyValue::new(
            "gen_ai.usage.input_tokens",
            OtelValue::I64(12)
        )));
        assert!(chat.attributes.contains(&KeyValue::new(
            "gen_ai.usage.output_tokens",
            OtelValue::I64(5)
        )));
    }
    collector.clear();

    // --- Phase B: Barrier-gated streaming SSE `/v1/chat/completions` ---
    // Enqueue chunk 1 before starting the request so `genai`'s first-chunk
    // readiness gate resolves immediately while the SSE stream remains paused
    // mid-response until we release chunk 2 + `[DONE]`.
    chat_sse_tx
        .send(Ok(Bytes::from(
            "data: {\"choices\":[{\"delta\":{\"content\":\"chunk-1\"}}]}\n\n",
        )))
        .await
        .unwrap();

    let mut sse_chat_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-synapse-tenant", "acme")
                .header(
                    TRACEPARENT_HEADER,
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                )
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "stream": true,
                        "messages": [{"role": "user", "content": "hello stream"}]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_chat_resp.status(), StatusCode::OK);

    // Read first SSE frame from gateway while stream is still open
    let frame1 = sse_chat_resp.body_mut().frame().await.unwrap().unwrap();
    assert!(frame1.is_data());

    // Barrier assertion: while paused mid-response, neither `gen_ai.chat` nor
    // `HTTP POST /v1/chat/completions` has closed yet!
    let mid_chat_spans = collector.exported_spans();
    assert!(
        mid_chat_spans.iter().all(|s| s.name != "gen_ai.chat"),
        "gen_ai.chat closed prematurely mid-stream: {mid_chat_spans:?}"
    );
    assert!(
        mid_chat_spans
            .iter()
            .all(|s| s.name != "HTTP POST /v1/chat/completions"),
        "HTTP Server span closed prematurely mid-stream: {mid_chat_spans:?}"
    );

    // Release chunk 2 (with usage) + `[DONE]` and drain body to EOF
    chat_sse_tx
        .send(Ok(Bytes::from(
            "data: {\"choices\":[{\"delta\":{\"content\":\"-chunk-2\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":19,\"completion_tokens\":11,\"total_tokens\":30}}\n\ndata: [DONE]\n\n",
        )))
        .await
        .unwrap();
    drop(chat_sse_tx);
    let sse_chat_bytes = sse_chat_resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    assert!(String::from_utf8_lossy(&sse_chat_bytes).contains("[DONE]"));

    {
        let spans = collector.exported_spans();
        let srv = spans
            .iter()
            .find(|s| s.name == "HTTP POST /v1/chat/completions")
            .expect("missing streaming HTTP Server span");
        let chat = spans
            .iter()
            .find(|s| s.name == "gen_ai.chat")
            .expect("missing streaming gen_ai.chat span");
        assert_eq!(chat.parent_span_id, srv.span_context.span_id());
        assert_eq!(chat.status, Status::Ok);
        assert_eq!(srv.status, Status::Ok);
        assert!(chat.attributes.contains(&KeyValue::new(
            "gen_ai.system",
            OtelValue::from("dashscope")
        )));
        assert!(chat.attributes.contains(&KeyValue::new(
            "gen_ai.request.model",
            OtelValue::from("fast")
        )));
        assert!(chat.attributes.contains(&KeyValue::new(
            "gen_ai.response.model",
            OtelValue::from("qwen-max")
        )));
        assert!(chat.attributes.contains(&KeyValue::new(
            "gen_ai.usage.input_tokens",
            OtelValue::I64(19)
        )));
        assert!(chat.attributes.contains(&KeyValue::new(
            "gen_ai.usage.output_tokens",
            OtelValue::I64(11)
        )));
    }
    collector.clear();

    // --- Phase C: `/v1/embeddings` ---
    let emb_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/embeddings")
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-synapse-tenant", "acme")
                .header(
                    TRACEPARENT_HEADER,
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                )
                .header(TRACESTATE_HEADER, "vendor=acme")
                .body(Body::from(
                    json!({
                        "model": "text-embed",
                        "input": ["carbon footprint"]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(emb_resp.status(), StatusCode::OK);
    let _ = emb_resp.into_body().collect().await.unwrap();

    {
        let spans = collector.exported_spans();
        let srv = spans
            .iter()
            .find(|s| s.name == "HTTP POST /v1/embeddings")
            .expect("missing HTTP POST /v1/embeddings span");
        let emb = spans
            .iter()
            .find(|s| s.name == "gen_ai.embeddings")
            .expect("missing gen_ai.embeddings span");
        assert_eq!(emb.parent_span_id, srv.span_context.span_id());
        assert_eq!(emb.span_kind, SpanKind::Client);
        assert!(emb.attributes.contains(&KeyValue::new(
            "gen_ai.usage.input_tokens",
            OtelValue::I64(9)
        )));
        let emb_reqs = embed_mock.received_requests().await.unwrap();
        assert_eq!(
            emb_reqs[0].headers[TRACEPARENT_HEADER],
            format!(
                "00-4bf92f3577b34da6a3ce929d0e0e4736-{:016x}-01",
                emb.span_context.span_id()
            )
        );
        assert_eq!(emb_reqs[0].headers[TRACESTATE_HEADER], "vendor=acme");
    }
    collector.clear();

    // --- Phase D: MCP `tools/call` over Streamable HTTP ---
    let gw_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr = gw_listener.local_addr().unwrap();
    let app_for_mcp = app.clone();
    let (mcp_stop_tx, mcp_stop_rx) = tokio::sync::oneshot::channel::<()>();
    let gw_mcp_task = tokio::spawn(async move {
        let _ = axum::serve(gw_listener, app_for_mcp)
            .with_graceful_shutdown(async {
                let _ = mcp_stop_rx.await;
            })
            .await;
    });

    let mut mcp_headers = HashMap::new();
    mcp_headers.insert(
        HeaderName::from_static("x-synapse-tenant"),
        HeaderValue::from_static("acme"),
    );
    mcp_headers.insert(
        HeaderName::from_static(TRACEPARENT_HEADER),
        HeaderValue::from_static("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"),
    );
    let transport = StreamableHttpClientTransport::from_config(
        StreamableHttpClientTransportConfig::with_uri(format!("http://{gw_addr}/mcp/erp"))
            .custom_headers(mcp_headers),
    );
    let mcp_client = ClientInfo::new(
        ClientCapabilities::default(),
        Implementation::new("otel-e2e-mcp", "1.0.0"),
    )
    .serve(transport)
    .await
    .unwrap();
    let tool_res = mcp_client
        .call_tool(CallToolRequestParams::new("lookup_invoice"))
        .await
        .unwrap();
    assert_eq!(tool_res.is_error, Some(false));
    let _ = mcp_client.cancel().await;
    let _ = mcp_stop_tx.send(());
    gw_mcp_task.await.unwrap();

    {
        let spans = collector.exported_spans();
        let mcp_servers: Vec<_> = spans
            .iter()
            .filter(|s| {
                (s.name == "HTTP POST /mcp/{server}" || s.name == "HTTP ANY /mcp/{server}")
                    && s.span_kind == SpanKind::Server
            })
            .collect();
        assert!(
            !mcp_servers.is_empty(),
            "missing MCP HTTP Server spans: {spans:?}"
        );
        let mcp_call = spans
            .iter()
            .find(|s| s.name == "mcp.tools/call")
            .expect("missing mcp.tools/call span");
        assert!(mcp_servers
            .iter()
            .any(|srv| srv.span_context.span_id() == mcp_call.parent_span_id));
        assert!(mcp_call
            .attributes
            .contains(&KeyValue::new("mcp.server", OtelValue::from("erp"))));
        assert!(mcp_call.attributes.contains(&KeyValue::new(
            "mcp.tool",
            OtelValue::from("lookup_invoice")
        )));
    }
    collector.clear();

    // --- Phase E: Barrier-gated streaming A2A `POST /a2a/agents/{id}` ---
    let mut a2a_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/climate-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .header("x-synapse-tenant", "acme")
                .header(
                    TRACEPARENT_HEADER,
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                )
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 99,
                        "method": "message/stream",
                        "params": { "message": "forecast" }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(a2a_resp.status(), StatusCode::OK);

    a2a_sse_tx
        .send(Ok(Bytes::from(
            "data: {\"jsonrpc\":\"2.0\",\"id\":99,\"result\":{\"step\":1}}\n\n",
        )))
        .await
        .unwrap();
    let a2a_frame = a2a_resp.body_mut().frame().await.unwrap().unwrap();
    assert!(a2a_frame.is_data());

    // Barrier check: `a2a.invoke` and `HTTP POST /a2a/agents/{id}` stay open until SSE EOF!
    assert!(
        collector.exported_spans().is_empty(),
        "A2A SSE spans must stay open mid-stream: {:?}",
        collector.exported_spans()
    );

    drop(a2a_sse_tx);
    let _ = a2a_resp.into_body().collect().await.unwrap();

    let a2a_spans = collector.exported_spans();
    let a2a_srv = a2a_spans
        .iter()
        .find(|s| s.name == "HTTP POST /a2a/agents/{id}")
        .expect("missing A2A HTTP Server span");
    let a2a_inv = a2a_spans
        .iter()
        .find(|s| s.name == "a2a.invoke")
        .expect("missing a2a.invoke span");
    assert_eq!(a2a_inv.parent_span_id, a2a_srv.span_context.span_id());
    assert_eq!(a2a_inv.status, Status::Ok);
    assert!(a2a_inv.attributes.contains(&KeyValue::new(
        "a2a.agent_id",
        OtelValue::from("climate-agent")
    )));
    assert!(a2a_inv.attributes.contains(&KeyValue::new(
        "a2a.method",
        OtelValue::from("message/stream")
    )));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn otlp_http_span_exporter_posts_protobuf_traces_to_collector_on_shutdown() {
    init_crypto();

    let otlp_srv = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/traces"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1..)
        .mount(&otlp_srv)
        .await;

    let llm_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"otlp-ok\"}}]}\n\n\
                     data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":2,\"total_tokens\":5}}\n\n\
                     data: [DONE]\n\n",
                ),
        )
        .mount(&llm_mock)
        .await;

    let otlp_traces_url = format!("{}/v1/traces", otlp_srv.uri());
    let tracer_handle = tokio::task::spawn_blocking(move || {
        install_tracer(
            Some(&otlp_traces_url),
            "synapse-e2e-test",
            OtelTracesSampler::AlwaysOn,
        )
    })
    .await
    .unwrap()
    .unwrap();

    let routes = RouteTable::from_toml_str(
        r#"[routes."fast"]
           legs = [{ provider = "qwen", model = "qwen-max" }]"#,
    )
    .unwrap();
    let env = HashMap::from([
        ("DASHSCOPE_API_KEY".to_string(), "sk-test".to_string()),
        (
            "DASHSCOPE_BASE_URL".to_string(),
            format!("{}/v1", llm_mock.uri()),
        ),
    ]);
    let catalog =
        Catalog::build(&env, &routes.referenced_providers(), Duration::from_secs(5)).unwrap();
    let store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn(store as Arc<dyn LedgerStore>, 32);

    let gw = Arc::new(
        Gateway::builder()
            .routes(routes)
            .catalog(catalog)
            .pricing(PricingTable::default())
            .ledger(ledger)
            .tracer(tracer_handle.tracer())
            .default_tenant("acme")
            .build()
            .unwrap(),
    );
    let app = router(gw);

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/chat/completions")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "model": "fast",
                        "messages": [{"role": "user", "content": "export me"}]
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let _ = resp.into_body().collect().await.unwrap();

    assert!(tracer_handle.shutdown_async().await);
    // Drop `tracer_handle` on a blocking thread so `reqwest::blocking::Client`
    // tears down cleanly outside async worker context.
    let _ = tokio::task::spawn_blocking(move || drop(tracer_handle)).await;

    let received = otlp_srv.received_requests().await.unwrap();
    assert!(
        !received.is_empty(),
        "expected OTLP /v1/traces collector to receive at least one export"
    );
    let ct = received[0]
        .headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    assert!(
        ct.starts_with("application/x-protobuf"),
        "expected protobuf content-type, got `{ct}`"
    );

    let combined_payload: Vec<u8> = received
        .iter()
        .flat_map(|r| r.body.iter().copied())
        .collect();
    let lossy = String::from_utf8_lossy(&combined_payload);
    assert!(
        lossy.contains("synapse-e2e-test"),
        "expected OTLP protobuf payload to contain service.name `synapse-e2e-test`"
    );
    assert!(
        lossy.contains("gen_ai.chat"),
        "expected OTLP protobuf payload to contain span name `gen_ai.chat`"
    );
}

#[tokio::test]
async fn json_logs_and_access_logs_correlate_trace_id_and_request_id_without_leaking_content() {
    init_crypto();

    let llm_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"ULTRA_SENSITIVE_COMPLETION_TEXT\"}}]}\n\n\
                     data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":6,\"completion_tokens\":4,\"total_tokens\":10}}\n\n\
                     data: [DONE]\n\n",
                ),
        )
        .mount(&llm_mock)
        .await;

    let routes = RouteTable::from_toml_str(
        r#"[routes."fast"]
           legs = [{ provider = "qwen", model = "qwen-max" }]"#,
    )
    .unwrap();
    let env = HashMap::from([
        ("DASHSCOPE_API_KEY".to_string(), "sk-test".to_string()),
        (
            "DASHSCOPE_BASE_URL".to_string(),
            format!("{}/v1", llm_mock.uri()),
        ),
    ]);
    let catalog =
        Catalog::build(&env, &routes.referenced_providers(), Duration::from_secs(5)).unwrap();
    let store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn(store as Arc<dyn LedgerStore>, 32);
    let (tracer, _collector) = test_tracer();

    let gw = Arc::new(
        Gateway::builder()
            .routes(routes)
            .catalog(catalog)
            .pricing(PricingTable::default())
            .ledger(ledger)
            .tracer(tracer)
            .access_log(true)
            .default_tenant("unattributed")
            .build()
            .unwrap(),
    );
    let app = router(gw);

    let buf = SharedLogBuffer::default();
    let subscriber = build_json_subscriber_with_writer(buf.clone(), "info");
    let dispatch = tracing::Dispatch::new(subscriber);

    let returned_trace_id = async {
        // `/health` must not emit any access log
        let h = app
            .clone()
            .oneshot(Request::get("/health").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(h.status(), StatusCode::OK);
        let _ = h.into_body().collect().await.unwrap();

        tracing::callsite::rebuild_interest_cache();

        let resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat/completions?secret=ULTRA_SENSITIVE_QUERY")
                    .header(header::CONTENT_TYPE, "application/json")
                    .header("x-synapse-message", "msg-corr-42")
                    .header("x-synapse-tenant", "acme")
                    .body(Body::from(
                        json!({
                            "model": "fast",
                            "messages": [{"role": "user", "content": "ULTRA_SENSITIVE_PROMPT_TEXT"}]
                        })
                        .to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let tid = resp.headers()[X_TRACE_ID_HEADER]
            .to_str()
            .unwrap()
            .to_string();
        let _ = resp.into_body().collect().await.unwrap();
        tid
    }
    .with_subscriber(dispatch)
    .await;

    assert_eq!(returned_trace_id.len(), 32);
    assert_ne!(returned_trace_id, "00000000000000000000000000000000");

    let raw = String::from_utf8(buf.0.lock().clone()).unwrap();
    for forbidden in [
        "ULTRA_SENSITIVE_PROMPT_TEXT",
        "ULTRA_SENSITIVE_COMPLETION_TEXT",
        "ULTRA_SENSITIVE_QUERY",
        "/health",
    ] {
        assert!(
            !raw.contains(forbidden),
            "JSON log leaked `{forbidden}`:\n{raw}"
        );
    }

    let parsed_lines: Vec<Value> = raw
        .lines()
        .map(|line| {
            serde_json::from_str(line)
                .unwrap_or_else(|e| panic!("invalid single-line JSON `{line}`: {e}"))
        })
        .collect();
    assert!(!parsed_lines.is_empty(), "expected JSON log lines");

    let access_event = parsed_lines
        .iter()
        .find(|v| v["target"] == "synapse::access")
        .expect("missing synapse::access JSON event");
    assert_eq!(access_event["method"], "POST");
    assert_eq!(access_event["path"], "/v1/chat/completions");
    assert_eq!(access_event["status"], 200);
    assert_eq!(access_event["trace_id"], returned_trace_id);
    assert_eq!(access_event["request_id"], "msg-corr-42");
    assert_eq!(access_event["tenant"], "acme");
    assert_eq!(access_event["span"]["trace_id"], returned_trace_id);
    assert_eq!(access_event["span"]["request_id"], "msg-corr-42");
}
