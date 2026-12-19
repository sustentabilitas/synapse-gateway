#![cfg(feature = "server")]

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::{Body, Bytes};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{header, HeaderMap, Request, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use http_body_util::BodyExt;
use hyper_util::rt::TokioIo;
use parking_lot::RwLock;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, ExtendedKeyUsagePurpose,
    Ia5String, IsCa, KeyPair, KeyUsagePurpose, SanType,
};
use rmcp::model::{
    CallToolRequestParams, CallToolResult, ContentBlock, ListToolsResult, PaginatedRequestParams,
    ServerCapabilities, ServerInfo, Tool,
};
use rmcp::service::{RequestContext, RoleServer};
use rmcp::transport::streamable_http_server::session::local::LocalSessionManager;
use rmcp::transport::streamable_http_server::{StreamableHttpServerConfig, StreamableHttpService};
use rmcp::{ErrorData as McpError, ServerHandler};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use serde::Deserialize;
use serde_json::{json, Value};
use synapse::auth::{
    build_tls_server_config, serve_tls_with_drain, serve_tls_with_shutdown, GatewayAuth,
};
use synapse::config::{AuthMode, Config, IdentitySettings};
use synapse::gateway::Gateway;
use synapse::k8s::{CrdKind, K8sClient, K8sController, K8sControllerOptions, K8sResourceStore};
use synapse::ledger::{InMemoryLedger, LedgerError, LedgerHandle, LedgerStore, UsageEntry};
use synapse::pricing::PricingTable;
use synapse::providers::vertex_auth::VertexAuth;
use synapse::providers::Catalog;
use synapse::quotas::{
    spawn_quota_sync, FleetSpendSnapshot, QuotaPolicy, SpendSource, WindowSpend,
};
use synapse::reload::{OverlaySource, ReloadCoordinator};
use synapse::routing::table::RouteTable;
use synapse::server::{apps_with_reload, router};
use synapse::telemetry::{scrape, test_metrics};
use synapse::vertex_native::VertexNativeProvider;
use synapse_identity::{
    DpopSigner, SpiffeCredentials, TokenExchangeResponse, GRANT_TYPE_TOKEN_EXCHANGE,
};
use tempfile::TempDir;
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio_rustls::TlsConnector;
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

fn vertex_auth() -> Arc<VertexAuth> {
    Arc::new(VertexAuth::with_fetcher(|| {
        Box::pin(async { Ok(("test-vertex-token".into(), Duration::from_secs(3600))) })
    }))
}

fn test_config_in_dir(dir: &Path, openai_base_url: &str, extra_env: &[(&str, &str)]) -> Config {
    let mut env = HashMap::from([
        ("OPENAI_API_KEY".to_string(), "sk-openai-test".to_string()),
        ("OPENAI_BASE_URL".to_string(), openai_base_url.to_string()),
        ("SYNAPSE_DEFAULT_TENANT".to_string(), "acme".to_string()),
        ("SYNAPSE_GUARDRAILS".to_string(), "optional".to_string()),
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

async fn send_oneshot_raw(
    app: &Router,
    method_str: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, HeaderMap, Bytes) {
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
    let resp_headers = resp.headers().clone();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, resp_headers, bytes)
}

async fn send_oneshot_json(
    app: &Router,
    method_str: &str,
    uri: &str,
    headers: &[(&str, &str)],
    body: Option<Value>,
) -> (StatusCode, HeaderMap, Value) {
    let (status, hdrs, bytes) = send_oneshot_raw(app, method_str, uri, headers, body).await;
    let parsed = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, hdrs, parsed)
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

#[tokio::test]
async fn per_tenant_rpm_enforced_across_openai_and_gemini_passthrough_with_tenant_isolation() {
    init_crypto();
    let mock = MockServer::start().await;

    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_response("openai ok", 10, 5)),
        )
        .mount(&mock)
        .await;

    Mock::given(method("POST"))
        .and(path(
            "/v1/projects/p/locations/global/publishers/google/models/gemini-2.5-flash:generateContent",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "candidates": [{
                "content": { "role": "model", "parts": [{ "text": "gemini ok" }] },
                "finishReason": "STOP"
            }],
            "usageMetadata": {
                "promptTokenCount": 8,
                "candidatesTokenCount": 4,
                "totalTokenCount": 12
            }
        })))
        .mount(&mock)
        .await;

    let routes = RouteTable::from_toml_str(
        r#"
[routes."fast"]
legs = [
    { provider = "openai", model = "gpt-4o-mini" },
    { provider = "vertex", model = "gemini-2.5-flash" },
]
"#,
    )
    .unwrap();
    let catalog = Catalog::build(
        &HashMap::from([
            ("OPENAI_API_KEY".into(), "sk-test".into()),
            ("OPENAI_BASE_URL".into(), format!("{}/v1", mock.uri())),
            ("VERTEX_PROJECT_ID".into(), "p".into()),
        ]),
        &routes.referenced_providers(),
        Duration::from_secs(5),
    )
    .unwrap();
    let vertex_native = VertexNativeProvider::new(
        vertex_auth(),
        "p".into(),
        "global".into(),
        Duration::from_secs(5),
        Some(mock.uri()),
    );
    let quota_policy = QuotaPolicy::from_toml_str(
        r#"
[[quotas]]
name = "tenant-rpm"
scope_by = "tenant"
requests_per_minute = 1
burst_requests = 2
"#,
    )
    .unwrap();

    let (metrics, exporter) = test_metrics();
    let store = Arc::new(InMemoryLedger::default());
    let gw = Gateway::builder()
        .routes(routes)
        .catalog(catalog)
        .pricing(PricingTable::default())
        .ledger(LedgerHandle::spawn(
            store.clone() as Arc<dyn LedgerStore>,
            64,
        ))
        .vertex_native(Some(vertex_native))
        .quota_policy(quota_policy)
        .default_tenant("acme")
        .metrics(metrics)
        .build()
        .unwrap();
    let app = router(Arc::new(gw));

    // Tenant "acme" consumes its 2 burst requests on OpenAI /v1/chat/completions.
    for _ in 0..2 {
        let (code, _, body) = send_oneshot_json(
            &app,
            "POST",
            "/v1/chat/completions",
            &[("x-synapse-tenant", "acme")],
            Some(json!({
                "model": "fast",
                "messages": [{ "role": "user", "content": "hi" }]
            })),
        )
        .await;
        assert_eq!(code, StatusCode::OK, "{body}");
        assert_eq!(body["choices"][0]["message"]["content"], "openai ok");
    }

    // 3rd call for "acme" on /v1/chat/completions -> 429 OpenAI rate_limit_exceeded!
    let (oa_code, oa_hdrs, oa_err) = send_oneshot_json(
        &app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "fast",
            "messages": [{ "role": "user", "content": "hi again" }]
        })),
    )
    .await;
    assert_eq!(oa_code, StatusCode::TOO_MANY_REQUESTS, "{oa_err}");
    assert_eq!(oa_err["error"]["type"], "rate_limit_exceeded");
    assert_eq!(oa_err["error"]["code"], "rate_limit_exceeded");
    let oa_retry: u64 = oa_hdrs[header::RETRY_AFTER]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(oa_retry >= 1);
    assert_eq!(oa_hdrs["x-synapse-quota-policy"], "tenant-rpm");

    // Gemini passthrough for "acme" shares the same tenant bucket -> 429 RESOURCE_EXHAUSTED!
    let (gem_code, gem_hdrs, gem_err) = send_oneshot_json(
        &app,
        "POST",
        "/v1beta/models/gemini-2.5-flash:generateContent",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "contents": [{ "role": "user", "parts": [{ "text": "hi gemini" }] }]
        })),
    )
    .await;
    assert_eq!(gem_code, StatusCode::TOO_MANY_REQUESTS, "{gem_err}");
    assert_eq!(gem_err["error"]["code"], 429);
    assert_eq!(gem_err["error"]["status"], "RESOURCE_EXHAUSTED");
    let gem_retry: u64 = gem_hdrs[header::RETRY_AFTER]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(gem_retry >= 1);
    assert_eq!(gem_hdrs["x-synapse-quota-policy"], "tenant-rpm");

    // Tenant "globex" is isolated and succeeds 200 OK on both OpenAI and Gemini passthrough!
    let (globex_oa_code, _, globex_oa_body) = send_oneshot_json(
        &app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "globex")],
        Some(json!({
            "model": "fast",
            "messages": [{ "role": "user", "content": "hi from globex" }]
        })),
    )
    .await;
    assert_eq!(globex_oa_code, StatusCode::OK, "{globex_oa_body}");
    assert_eq!(
        globex_oa_body["choices"][0]["message"]["content"],
        "openai ok"
    );

    let (globex_gem_code, _, globex_gem_body) = send_oneshot_json(
        &app,
        "POST",
        "/v1beta/models/gemini-2.5-flash:generateContent",
        &[("x-synapse-tenant", "globex")],
        Some(json!({
            "contents": [{ "role": "user", "parts": [{ "text": "hi gemini from globex" }] }]
        })),
    )
    .await;
    assert_eq!(globex_gem_code, StatusCode::OK, "{globex_gem_body}");
    assert_eq!(
        globex_gem_body["candidates"][0]["content"]["parts"][0]["text"],
        "gemini ok"
    );

    let scraped = scrape(&exporter);
    assert!(
        scraped.contains(
            r#"synapse_quota_decisions_total{dimension="rpm",outcome="rejected",policy="tenant-rpm",surface="model"} 2"#
        ),
        "unexpected quota metrics:\n{scraped}"
    );
}

#[tokio::test]
async fn tpm_and_daily_usd_budget_across_unary_and_sse_preserved_across_hot_reload() {
    init_crypto();
    let dir = TempDir::new().unwrap();
    let llm_mock = MockServer::start().await;

    // Each completion uses 1,000 input + 1,000 output = 2,000 tokens.
    // At input = $10/Mtok, output = $20/Mtok, each call costs exactly $0.03!
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_response("metered reply", 1_000, 1_000)),
        )
        .mount(&llm_mock)
        .await;

    std::fs::write(
        dir.path().join("routes.toml"),
        r#"
[routes."gpt-test"]
legs = [{ provider = "openai", model = "gpt-test" }]
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pricing.toml"),
        r#"
["openai:gpt-test"]
input = 10.0
output = 20.0
"#,
    )
    .unwrap();
    std::fs::write(
        dir.path().join("quotas.toml"),
        r#"
[[quotas]]
name = "tenant-budget"
scope_by = "tenant"
tokens_per_minute = 60
burst_tokens = 6500
daily_usd = 0.05
"#,
    )
    .unwrap();

    let (metrics, _exporter) = test_metrics();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn(ledger_store.clone() as Arc<dyn LedgerStore>, 64);
    let config = test_config_in_dir(dir.path(), &format!("{}/v1", llm_mock.uri()), &[]);
    let coordinator = ReloadCoordinator::bootstrap(config, ledger, metrics, None)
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

    // 1. Unary completion for "acme" -> $0.03 spent (< $0.05).
    let (u1_code, _, u1_body) = send_oneshot_json(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "gpt-test",
            "messages": [{ "role": "user", "content": "unary 1" }]
        })),
    )
    .await;
    assert_eq!(u1_code, StatusCode::OK, "{u1_body}");

    // 2. Streaming SSE completion for "acme" -> +$0.03 => $0.06 spent (> $0.05)!
    let (s1_code, _, s1_bytes) = send_oneshot_raw(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "gpt-test",
            "stream": true,
            "messages": [{ "role": "user", "content": "stream 1" }]
        })),
    )
    .await;
    assert_eq!(s1_code, StatusCode::OK);
    let s1_text = String::from_utf8_lossy(&s1_bytes);
    assert!(s1_text.contains("metered reply"), "{s1_text}");
    assert!(s1_text.contains("data: [DONE]"), "{s1_text}");

    // 3. Next call for "acme" hits 429 "insufficient_quota"!
    let (b1_code, b1_hdrs, b1_body) = send_oneshot_json(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "gpt-test",
            "messages": [{ "role": "user", "content": "blocked by $0.05 cap" }]
        })),
    )
    .await;
    assert_eq!(b1_code, StatusCode::TOO_MANY_REQUESTS, "{b1_body}");
    assert_eq!(b1_body["error"]["type"], "insufficient_quota");
    assert_eq!(b1_body["error"]["code"], "insufficient_quota");
    assert_eq!(b1_hdrs["x-synapse-quota-policy"], "tenant-budget");

    // 4. Edit quotas.toml raising daily_usd = 0.08 and trigger POST /internal/reload!
    std::fs::write(
        dir.path().join("quotas.toml"),
        r#"
[[quotas]]
name = "tenant-budget"
scope_by = "tenant"
tokens_per_minute = 60
burst_tokens = 6500
daily_usd = 0.08
"#,
    )
    .unwrap();

    let (rel_code, _, rel_body) =
        send_oneshot_json(&admin_app, "POST", "/internal/reload", &[], None).await;
    assert_eq!(rel_code, StatusCode::OK, "{rel_body}");
    assert_eq!(rel_body["status"], "reloaded");
    assert_eq!(rel_body["revision"], 2);
    assert_eq!(rel_body["quota_rules"], 1);

    // 5. "acme" is unblocked for 1 more call ($0.06 + $0.03 = $0.09 > $0.08 because prior $0.06
    //    spend was preserved across hot-reload, NOT reset to $0!).
    let (u2_code, _, u2_body) = send_oneshot_json(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "gpt-test",
            "messages": [{ "role": "user", "content": "unblocked once" }]
        })),
    )
    .await;
    assert_eq!(u2_code, StatusCode::OK, "{u2_body}");

    // 6. Very next call for "acme" hits 429 "insufficient_quota" again ($0.09 > $0.08)!
    let (b2_code, _, b2_body) = send_oneshot_json(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "gpt-test",
            "messages": [{ "role": "user", "content": "blocked by $0.08 cap" }]
        })),
    )
    .await;
    assert_eq!(b2_code, StatusCode::TOO_MANY_REQUESTS, "{b2_body}");
    assert_eq!(b2_body["error"]["type"], "insufficient_quota");

    // 7. Verify TPM enforcement on tenant "globex": 2 calls consume 4,000 tokens ($0.06 < $0.08),
    //    leaving ~2,500 tokens in burst_tokens (6,500); a 3rd call with ~3,000 estimated input
    //    tokens (12,000 chars) is rejected with 429 "rate_limit_exceeded" (TPM)!
    for _ in 0..2 {
        let (g_code, _, _) = send_oneshot_json(
            &api_app,
            "POST",
            "/v1/chat/completions",
            &[("x-synapse-tenant", "globex")],
            Some(json!({
                "model": "gpt-test",
                "messages": [{ "role": "user", "content": "short" }]
            })),
        )
        .await;
        assert_eq!(g_code, StatusCode::OK);
    }
    let large_prompt = "x".repeat(12_000);
    let (tpm_code, tpm_hdrs, tpm_body) = send_oneshot_json(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "globex")],
        Some(json!({
            "model": "gpt-test",
            "messages": [{ "role": "user", "content": large_prompt }]
        })),
    )
    .await;
    assert_eq!(tpm_code, StatusCode::TOO_MANY_REQUESTS, "{tpm_body}");
    assert_eq!(tpm_body["error"]["type"], "rate_limit_exceeded");
    assert_eq!(tpm_hdrs["x-synapse-quota-policy"], "tenant-budget");
    assert!(tpm_body["error"]["message"]
        .as_str()
        .unwrap_or_default()
        .contains("tokens_per_minute"));
}

#[tokio::test]
async fn max_concurrent_blocks_parallel_sse_streams_and_releases_on_client_disconnect() {
    init_crypto();
    let dir = TempDir::new().unwrap();

    let hold_acme_stream = Arc::new(Notify::new());
    let hold_for_handler = Arc::clone(&hold_acme_stream);

    // Barrier upstream: if prompt contains "HOLD_OPEN", flushes chunk 1 and holds stream open;
    // otherwise returns immediate SSE completion.
    let upstream_router = Router::new().route(
        "/v1/chat/completions",
        post(move |body: Bytes| {
            let gate = Arc::clone(&hold_for_handler);
            async move {
                let raw = String::from_utf8_lossy(&body);
                if raw.contains("HOLD_OPEN") {
                    let (tx, rx) = mpsc::channel::<Result<Bytes, std::io::Error>>(8);
                    tokio::spawn(async move {
                        let first =
                            "data: {\"choices\":[{\"delta\":{\"content\":\"chunk-one \"}}]}\n\n";
                        if tx.send(Ok(Bytes::from(first))).await.is_err() {
                            return;
                        }
                        gate.notified().await;
                        let tail = sse_chat_response("chunk-two", 10, 5);
                        let _ = tx.send(Ok(Bytes::from(tail))).await;
                    });
                    let stream = futures::stream::unfold(rx, |mut rx| async move {
                        rx.recv().await.map(|item| (item, rx))
                    });
                    (
                        StatusCode::OK,
                        [("content-type", "text/event-stream")],
                        Body::from_stream(stream),
                    )
                        .into_response()
                } else {
                    (
                        StatusCode::OK,
                        [("content-type", "text/event-stream")],
                        sse_chat_response("immediate ok", 10, 5),
                    )
                        .into_response()
                }
            }
        }),
    );
    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(up_listener, upstream_router).await;
    });

    std::fs::write(
        dir.path().join("routes.toml"),
        r#"
[routes."chat-conc"]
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
        dir.path().join("quotas.toml"),
        r#"
[[quotas]]
name = "tenant-conc"
scope_by = "tenant"
max_concurrent = 1
"#,
    )
    .unwrap();

    let (metrics, _) = test_metrics();
    let ledger = LedgerHandle::spawn(Arc::new(InMemoryLedger::default()), 64);
    let config = test_config_in_dir(dir.path(), &format!("http://{up_addr}/v1"), &[]);
    let coordinator = ReloadCoordinator::bootstrap(config, ledger, metrics, None)
        .await
        .unwrap();
    let app = router(Arc::clone(coordinator.gateway()));

    // 1. Open streaming SSE request for "acme" and read the first chunk while stream stays open!
    let open_req = Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header(header::HOST, "gateway.acme.internal")
        .header(header::CONTENT_TYPE, "application/json")
        .header("x-synapse-tenant", "acme")
        .body(Body::from(
            json!({
                "model": "chat-conc",
                "stream": true,
                "messages": [{ "role": "user", "content": "HOLD_OPEN" }]
            })
            .to_string(),
        ))
        .unwrap();
    let open_resp = app.clone().oneshot(open_req).await.unwrap();
    assert_eq!(open_resp.status(), StatusCode::OK);
    let mut client_stream = open_resp.into_body().into_data_stream();

    let mut seen = String::new();
    while !seen.contains("chunk-one ") {
        let chunk = tokio::time::timeout(Duration::from_secs(5), client_stream.next())
            .await
            .expect("timed out waiting for first SSE chunk")
            .expect("SSE stream ended prematurely")
            .unwrap();
        seen.push_str(&String::from_utf8_lossy(&chunk));
    }

    // 2. Parallel request from the same tenant ("acme") immediately gets 429 rate_limit_exceeded!
    let (par_code, par_hdrs, par_body) = send_oneshot_json(
        &app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "chat-conc",
            "messages": [{ "role": "user", "content": "parallel call" }]
        })),
    )
    .await;
    assert_eq!(par_code, StatusCode::TOO_MANY_REQUESTS, "{par_body}");
    assert_eq!(par_body["error"]["type"], "rate_limit_exceeded");
    assert_eq!(par_hdrs["x-synapse-quota-policy"], "tenant-conc");
    assert!(par_body["error"]["message"]
        .as_str()
        .unwrap_or_default()
        .contains("max_concurrent"));

    // 3. Another tenant ("globex") is unaffected and succeeds 200 OK!
    let (other_code, _, other_body) = send_oneshot_json(
        &app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "globex")],
        Some(json!({
            "model": "chat-conc",
            "messages": [{ "role": "user", "content": "globex parallel" }]
        })),
    )
    .await;
    assert_eq!(other_code, StatusCode::OK, "{other_body}");
    assert_eq!(
        other_body["choices"][0]["message"]["content"],
        "immediate ok"
    );

    // 4. Drop the client response stream mid-stream (client disconnect!) -> RAII QuotaLease drops!
    drop(client_stream);

    // 5. Next request from "acme" immediately succeeds 200 OK!
    let (next_code, _, next_body) = send_oneshot_json(
        &app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "chat-conc",
            "messages": [{ "role": "user", "content": "after disconnect" }]
        })),
    )
    .await;
    assert_eq!(next_code, StatusCode::OK, "{next_body}");
    assert_eq!(
        next_body["choices"][0]["message"]["content"],
        "immediate ok"
    );

    hold_acme_stream.notify_waiters();
}

struct TestSpiffePki {
    ca_cert: Certificate,
    ca_key: KeyPair,
}

impl TestSpiffePki {
    fn generate() -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let mut dn = DistinguishedName::new();
        dn.push(rcgen::DnType::CommonName, "synapse-quotas-spiffe-ca");
        params.distinguished_name = dn;
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = params.self_signed(&ca_key).unwrap();
        Self { ca_cert, ca_key }
    }

    fn write_spire_bundle_dir(&self, dir: &Path, spiffe_uri: &str) {
        std::fs::create_dir_all(dir).unwrap();
        let mut params = CertificateParams::default();
        params.subject_alt_names = vec![SanType::URI(Ia5String::try_from(spiffe_uri).unwrap())];
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![
            ExtendedKeyUsagePurpose::ServerAuth,
            ExtendedKeyUsagePurpose::ClientAuth,
        ];
        let key = KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &self.ca_cert, &self.ca_key).unwrap();

        std::fs::write(dir.join("svid.pem"), cert.pem()).unwrap();
        std::fs::write(dir.join("key.pem"), key.serialize_pem()).unwrap();
        std::fs::write(dir.join("bundle.pem"), self.ca_cert.pem()).unwrap();
    }
}

#[derive(Clone, Default)]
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
            "get_invoice",
            "Fetch invoice",
            serde_json::Map::new(),
        )]))
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResult, McpError> {
        let id = request
            .arguments
            .as_ref()
            .and_then(|m| m.get("id"))
            .and_then(Value::as_str)
            .unwrap_or("0");
        Ok(CallToolResult::success(vec![ContentBlock::text(format!(
            "inv:{id}"
        ))]))
    }
}

async fn spawn_simple_mcp_upstream() -> SocketAddr {
    let service = StreamableHttpService::new(
        || Ok(SimpleMcpServer),
        Arc::new(LocalSessionManager::default()),
        StreamableHttpServerConfig::default().disable_allowed_hosts(),
    );
    let router = Router::new().nest_service("/mcp", service);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    addr
}

fn parse_mcp_sse_or_json(headers: &HeaderMap, body: &[u8]) -> Value {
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
        panic!("no JSON-RPC payload in MCP SSE response: {raw}");
    }
    serde_json::from_slice(body).unwrap_or_else(|e| panic!("invalid MCP JSON ({e}): {raw}"))
}

struct SpiffeStsAgentClient {
    addr: SocketAddr,
    host_header: String,
    tls: Arc<rustls::ClientConfig>,
    dpop: DpopSigner,
    access_token: String,
}

impl SpiffeStsAgentClient {
    async fn exchange(
        addr: SocketAddr,
        spiffe_dir: &Path,
        trust_domain: &str,
        tenant: &str,
        subject: &str,
        scope: &str,
    ) -> Self {
        let creds = SpiffeCredentials::from_dir(spiffe_dir).unwrap();
        let tls = Arc::new(creds.client_tls_config(vec![trust_domain.into()]).unwrap());
        let host_header = format!("localhost:{}", addr.port());
        let dpop = DpopSigner::generate().unwrap();
        let token_url = format!("https://{host_header}/oauth/token");
        let proof = dpop.sign_proof("POST", &token_url, None).unwrap();

        let (status, _, body) = Self::raw_mtls(
            addr,
            Arc::clone(&tls),
            Request::builder()
                .method("POST")
                .uri("/oauth/token")
                .header(header::HOST, &host_header)
                .header(header::CONTENT_TYPE, "application/json")
                .header("DPoP", proof)
                .body(Body::from(
                    json!({
                        "grant_type": GRANT_TYPE_TOKEN_EXCHANGE,
                        "tenant": tenant,
                        "subject": subject,
                        "scope": scope,
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "STS token exchange failed: {}",
            String::from_utf8_lossy(&body)
        );
        let tok: TokenExchangeResponse = serde_json::from_slice(&body).unwrap();
        Self {
            addr,
            host_header,
            tls,
            dpop,
            access_token: tok.access_token,
        }
    }

    async fn raw_mtls(
        addr: SocketAddr,
        tls: Arc<rustls::ClientConfig>,
        req: Request<Body>,
    ) -> (StatusCode, HeaderMap, Vec<u8>) {
        let tcp = TcpStream::connect(addr).await.unwrap();
        let connector = TlsConnector::from(tls);
        let server_name = ServerName::try_from("localhost").unwrap();
        let tls_stream = connector.connect(server_name, tcp).await.unwrap();
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls_stream))
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let resp = sender.send_request(req).await.unwrap();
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

    async fn post_dpop(
        &self,
        path_str: &str,
        extra_headers: &[(&str, &str)],
        payload: Value,
    ) -> (StatusCode, HeaderMap, Vec<u8>) {
        let htu = format!("https://{}{path_str}", self.host_header);
        let proof = self
            .dpop
            .sign_proof("POST", &htu, Some(&self.access_token))
            .unwrap();
        let mut builder = Request::builder()
            .method("POST")
            .uri(path_str)
            .header(header::HOST, &self.host_header)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::AUTHORIZATION, format!("DPoP {}", self.access_token))
            .header("DPoP", proof);
        for (k, v) in extra_headers {
            builder = builder.header(*k, *v);
        }
        Self::raw_mtls(
            self.addr,
            Arc::clone(&self.tls),
            builder.body(Body::from(payload.to_string())).unwrap(),
        )
        .await
    }

    async fn mcp_init_session(&self, server: &str) -> String {
        let path_str = format!("/mcp/{server}");
        let (status, hdrs, _) = self
            .post_dpop(
                &path_str,
                &[("accept", "application/json, text/event-stream")],
                json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "initialize",
                    "params": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {},
                        "clientInfo": { "name": "spiffe-quota-test", "version": "1.0" }
                    }
                }),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        let session_id = hdrs["mcp-session-id"].to_str().unwrap().to_string();

        let (n_status, _, _) = self
            .post_dpop(
                &path_str,
                &[
                    ("accept", "application/json, text/event-stream"),
                    ("mcp-session-id", &session_id),
                ],
                json!({
                    "jsonrpc": "2.0",
                    "method": "notifications/initialized"
                }),
            )
            .await;
        assert!(n_status.is_success());
        session_id
    }

    async fn mcp_call_tool(
        &self,
        server: &str,
        session_id: &str,
        tool: &str,
        args: Value,
    ) -> Value {
        let path_str = format!("/mcp/{server}");
        let (status, hdrs, body) = self
            .post_dpop(
                &path_str,
                &[
                    ("accept", "application/json, text/event-stream"),
                    ("mcp-session-id", session_id),
                ],
                json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "method": "tools/call",
                    "params": {
                        "name": tool,
                        "arguments": args
                    }
                }),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        parse_mcp_sse_or_json(&hdrs, &body)
    }

    async fn a2a_send(&self, agent_id: &str, text: &str) -> (StatusCode, HeaderMap, Value) {
        let path_str = format!("/a2a/agents/{agent_id}");
        let (status, hdrs, body) = self
            .post_dpop(
                &path_str,
                &[],
                json!({
                    "jsonrpc": "2.0",
                    "id": "a2a-req-1",
                    "method": "message/send",
                    "params": {
                        "message": {
                            "role": "user",
                            "parts": [{ "kind": "text", "text": text }]
                        }
                    }
                }),
            )
            .await;
        let val: Value = serde_json::from_slice(&body).unwrap();
        (status, hdrs, val)
    }
}

#[tokio::test]
async fn per_spiffe_agent_quotas_enforced_across_mcp_and_a2a_surfaces() {
    init_crypto();
    let pki = TestSpiffePki::generate();
    let dir = TempDir::new().unwrap();
    let gw_spiffe = dir.path().join("spiffe-gw");
    let fin_bot_dir = dir.path().join("spiffe-fin-bot");
    let eng_coder_dir = dir.path().join("spiffe-eng-coder");

    pki.write_spire_bundle_dir(&gw_spiffe, "spiffe://prod.acme/ns/synapse/sa/gateway");
    pki.write_spire_bundle_dir(&fin_bot_dir, "spiffe://prod.acme/ns/fin/sa/bot");
    pki.write_spire_bundle_dir(&eng_coder_dir, "spiffe://prod.acme/ns/eng/sa/coder");

    let mcp_addr = spawn_simple_mcp_upstream().await;
    let a2a_upstream = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/.well-known/agent.json"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "name": "Ledger Auditor",
            "description": "Audits financial ledgers",
            "url": format!("{}/a2a", a2a_upstream.uri()),
            "version": "1.0.0",
            "skills": []
        })))
        .mount(&a2a_upstream)
        .await;
    Mock::given(method("POST"))
        .and(path("/a2a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": "a2a-req-1",
            "result": {
                "kind": "message",
                "role": "agent",
                "parts": [{ "kind": "text", "text": "audit complete" }]
            }
        })))
        .mount(&a2a_upstream)
        .await;

    std::fs::write(
        dir.path().join("routes.toml"),
        "[routes.\"dummy\"]\nlegs = [{ provider = \"openai\", model = \"gpt-4o-mini\" }]\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("pricing.toml"),
        "[\"openai:gpt-4o-mini\"]\ninput = 1.0\noutput = 2.0\n",
    )
    .unwrap();
    std::fs::write(
        dir.path().join("mcp.toml"),
        format!(
            r#"
[[mcp_servers]]
name = "erp"
url = "http://{mcp_addr}/mcp"
"#
        ),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("a2a.toml"),
        format!(
            r#"
[[a2a_agents]]
id = "auditor"
name = "Ledger Auditor"
description = "Audits ledgers"
endpoint_url = "{}/a2a"
card_url = "{}/.well-known/agent.json"
"#,
            a2a_upstream.uri(),
            a2a_upstream.uri()
        ),
    )
    .unwrap();
    std::fs::write(
        dir.path().join("quotas.toml"),
        r#"
[[quotas]]
name = "spiffe-agent-rpm"
scope_by = "agent"
agents = ["spiffe://prod.acme/*"]
surfaces = ["mcp", "a2a"]
requests_per_minute = 1
burst_requests = 2
"#,
    )
    .unwrap();

    let (metrics, exporter) = test_metrics();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn_with_metrics(
        ledger_store.clone() as Arc<dyn LedgerStore>,
        256,
        metrics.clone(),
    );
    let config = test_config_in_dir(dir.path(), "http://127.0.0.1:9/v1", &[]);
    let coordinator = ReloadCoordinator::bootstrap(config, ledger.clone(), metrics.clone(), None)
        .await
        .unwrap();

    let id_settings = IdentitySettings {
        mode: AuthMode::Strict,
        spiffe_dir: Some(gw_spiffe.to_string_lossy().into_owned()),
        spiffe_trust_domains: vec!["prod.acme".into()],
        sts_ephemeral_key: true,
        sts_issuer: "https://sts.acme.internal".into(),
        sts_trusted_agents: vec!["spiffe://prod.acme/*".into()],
        ..IdentitySettings::default()
    };
    let auth = GatewayAuth::from_settings(&id_settings, metrics).unwrap();
    let server_tls = build_tls_server_config(&id_settings).unwrap().unwrap();
    let (app, _) = apps_with_reload(
        Arc::clone(coordinator.gateway()),
        Arc::clone(coordinator.a2a_registry()),
        Arc::clone(coordinator.mcp_registry()),
        Some(Arc::clone(&coordinator)),
        false,
        auth,
    );

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let srv_task = tokio::spawn(async move {
        serve_tls_with_shutdown(listener, server_tls, app, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .unwrap();
    });

    let fin_bot = SpiffeStsAgentClient::exchange(
        addr,
        &fin_bot_dir,
        "prod.acme",
        "acme",
        "alice",
        "mcp:read a2a:invoke",
    )
    .await;
    let eng_coder = SpiffeStsAgentClient::exchange(
        addr,
        &eng_coder_dir,
        "prod.acme",
        "acme",
        "bob",
        "mcp:read a2a:invoke",
    )
    .await;

    let fin_mcp_session = fin_bot.mcp_init_session("erp").await;
    let eng_mcp_session = eng_coder.mcp_init_session("erp").await;

    // 1. fin_bot consumes token 1 via MCP tools/call -> succeeds!
    let mcp_ok = fin_bot
        .mcp_call_tool("erp", &fin_mcp_session, "get_invoice", json!({ "id": "1" }))
        .await;
    assert_eq!(mcp_ok["result"]["content"][0]["text"], "inv:1");

    // 2. fin_bot consumes token 2 via A2A POST /a2a/agents/auditor -> succeeds!
    let (a2a_ok_code, _, a2a_ok_body) = fin_bot.a2a_send("auditor", "audit Q1").await;
    assert_eq!(a2a_ok_code, StatusCode::OK, "{a2a_ok_body}");
    assert_eq!(a2a_ok_body["result"]["parts"][0]["text"], "audit complete");

    // 3. 3rd call from fin_bot on MCP tools/call fails with JSON-RPC -32004!
    let mcp_rl = fin_bot
        .mcp_call_tool("erp", &fin_mcp_session, "get_invoice", json!({ "id": "2" }))
        .await;
    assert_eq!(mcp_rl["error"]["code"], -32004, "{mcp_rl}");
    assert!(mcp_rl["error"]["message"]
        .as_str()
        .unwrap_or_default()
        .contains("quota exceeded"));

    // 4. Next call from fin_bot on A2A fails with HTTP 429 + Retry-After + JSON-RPC -32004!
    let (a2a_rl_code, a2a_rl_hdrs, a2a_rl_body) = fin_bot.a2a_send("auditor", "audit Q2").await;
    assert_eq!(a2a_rl_code, StatusCode::TOO_MANY_REQUESTS, "{a2a_rl_body}");
    let retry_secs: u64 = a2a_rl_hdrs[header::RETRY_AFTER]
        .to_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(retry_secs >= 1);
    assert_eq!(a2a_rl_hdrs["x-synapse-quota-policy"], "spiffe-agent-rpm");
    assert_eq!(a2a_rl_body["error"]["code"], -32004);

    // 5. Second SPIFFE agent (spiffe://prod.acme/ns/eng/sa/coder) has its own fresh bucket and succeeds!
    let eng_mcp_ok = eng_coder
        .mcp_call_tool(
            "erp",
            &eng_mcp_session,
            "get_invoice",
            json!({ "id": "99" }),
        )
        .await;
    assert_eq!(eng_mcp_ok["result"]["content"][0]["text"], "inv:99");

    let (eng_a2a_code, _, eng_a2a_body) = eng_coder.a2a_send("auditor", "eng check").await;
    assert_eq!(eng_a2a_code, StatusCode::OK, "{eng_a2a_body}");

    let _ = shutdown_tx.send(());
    let _ = srv_task.await;

    // Flush ledger and verify rate_limited mcp_call + a2a_call rows carry attested SPIFFE agent_id!
    assert!(ledger.shutdown(Duration::from_secs(5)).await);
    let entries: Vec<UsageEntry> = ledger_store.entries.lock().clone();

    let mcp_rl_row = entries
        .iter()
        .find(|e| e.op == "mcp_call" && e.status == "rate_limited")
        .expect("expected rate_limited mcp_call ledger row");
    assert_eq!(
        mcp_rl_row.agent_id.as_deref(),
        Some("spiffe://prod.acme/ns/fin/sa/bot")
    );
    assert_eq!(mcp_rl_row.tenant, "acme");

    let a2a_rl_row = entries
        .iter()
        .find(|e| e.op == "a2a_call" && e.status == "rate_limited")
        .expect("expected rate_limited a2a_call ledger row");
    assert_eq!(
        a2a_rl_row.agent_id.as_deref(),
        Some("spiffe://prod.acme/ns/fin/sa/bot")
    );
    assert_eq!(a2a_rl_row.tenant, "acme");

    let scraped = scrape(&exporter);
    assert!(scraped.contains(
        r#"synapse_quota_decisions_total{dimension="rpm",outcome="rejected",policy="spiffe-agent-rpm",surface="mcp"} 1"#
    ));
    assert!(scraped.contains(
        r#"synapse_quota_decisions_total{dimension="rpm",outcome="rejected",policy="spiffe-agent-rpm",surface="a2a"} 1"#
    ));
}

type MockWatchTx = mpsc::UnboundedSender<Result<Bytes, std::io::Error>>;

struct MockK8sApiState {
    expected_token: String,
    lists: RwLock<HashMap<String, (String, Vec<Value>)>>,
    watch_streams: RwLock<HashMap<String, Vec<MockWatchTx>>>,
}

impl MockK8sApiState {
    fn new(token: &str) -> Arc<Self> {
        Arc::new(Self {
            expected_token: token.to_string(),
            lists: RwLock::new(HashMap::new()),
            watch_streams: RwLock::new(HashMap::new()),
        })
    }

    fn set_list(&self, plural: &str, rv: &str, items: Vec<Value>) {
        self.lists
            .write()
            .insert(plural.to_string(), (rv.to_string(), items));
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
    let expected = format!("Bearer {}", state.expected_token);
    let actual = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    if actual != expected {
        return StatusCode::UNAUTHORIZED.into_response();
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

fn generate_k8s_tls_server_and_ca() -> (Arc<rustls::ServerConfig>, String) {
    let mut ca_params = CertificateParams::default();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    let mut ca_dn = DistinguishedName::new();
    ca_dn.push(rcgen::DnType::CommonName, "synapse-k8s-quota-ca");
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
    let mut srv_cfg = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(srv_cert.der().to_vec())],
            PrivateKeyDer::try_from(srv_key.serialize_der()).unwrap(),
        )
        .unwrap();
    srv_cfg.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    (Arc::new(srv_cfg), ca_pem)
}

struct MockFleetSpendSource {
    base_acme_usd: f64,
    ledger_store: Arc<InMemoryLedger>,
}

#[async_trait]
impl SpendSource for MockFleetSpendSource {
    async fn fetch_window_spend(
        &self,
        _now: DateTime<Utc>,
    ) -> Result<FleetSpendSnapshot, LedgerError> {
        let recorded_acme: f64 = self
            .ledger_store
            .entries
            .lock()
            .iter()
            .filter(|e| e.tenant == "acme")
            .map(|e| e.cost_usd)
            .sum();
        let total_acme = self.base_acme_usd + recorded_acme;
        let mut by_tenant = HashMap::new();
        by_tenant.insert(
            "acme".to_string(),
            WindowSpend {
                hourly_usd: total_acme,
                daily_usd: total_acme,
                monthly_usd: total_acme,
            },
        );
        Ok(FleetSpendSnapshot {
            global: WindowSpend {
                hourly_usd: total_acme,
                daily_usd: total_acme,
                monthly_usd: total_acme,
            },
            by_tenant,
            by_agent: HashMap::new(),
            by_user: HashMap::new(),
        })
    }
}

#[tokio::test]
async fn synapse_quota_policy_k8s_crd_watch_and_fleet_spend_sync_enforce_live_caps() {
    init_crypto();
    let dir = TempDir::new().unwrap();
    let ca_path = dir.path().join("ca.crt");
    let token_path = dir.path().join("sa-token");
    std::fs::write(&token_path, "k8s-quota-jwt\n").unwrap();

    let (k8s_srv_tls, ca_pem) = generate_k8s_tls_server_and_ca();
    std::fs::write(&ca_path, ca_pem).unwrap();

    // Upstream returns 1,000 prompt_tokens + 0 completion_tokens.
    // With pricing.toml input = 600.0 ($600 / 1M tokens), each completion costs $0.60!
    let llm_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse_chat_response("fleet synced reply", 1_000, 0)),
        )
        .mount(&llm_mock)
        .await;

    std::fs::write(
        dir.path().join("pricing.toml"),
        r#"
["openai:gpt-fleet"]
input = 600.0
output = 600.0
"#,
    )
    .unwrap();

    let k8s_state = MockK8sApiState::new("k8s-quota-jwt");
    for kind in CrdKind::ALL {
        k8s_state.set_list(kind.plural(), "1", vec![]);
    }
    k8s_state.set_list(
        "synapseroutes",
        "1",
        vec![json!({
            "metadata": { "name": "fleet-chat", "namespace": "ai-prod", "resourceVersion": "1" },
            "spec": {
                "legs": [{ "provider": "openai", "model": "gpt-fleet" }]
            }
        })],
    );

    let k8s_router = Router::new()
        .route(
            "/apis/synapse.sustentabilitas.io/v1alpha1/namespaces/{ns}/{plural}",
            get(mock_k8s_handler),
        )
        .with_state(Arc::clone(&k8s_state));
    let k8s_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let k8s_addr = k8s_listener.local_addr().unwrap();
    let (k8s_stop_tx, k8s_stop_rx) = tokio::sync::watch::channel(false);
    let k8s_srv_task = tokio::spawn(async move {
        serve_tls_with_drain(
            k8s_listener,
            k8s_srv_tls,
            k8s_router,
            k8s_stop_rx,
            Duration::from_secs(2),
        )
        .await
        .unwrap();
    });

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

    let (metrics, exporter) = test_metrics();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn(ledger_store.clone() as Arc<dyn LedgerStore>, 64);
    let coordinator = ReloadCoordinator::bootstrap(
        config,
        ledger,
        metrics.clone(),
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

    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let mut bg_handles = controller.spawn_watchers(Arc::clone(&coordinator), shutdown_rx.clone());

    let spend_source: Arc<dyn SpendSource> = Arc::new(MockFleetSpendSource {
        base_acme_usd: 9.50,
        ledger_store: Arc::clone(&ledger_store),
    });
    bg_handles.push(spawn_quota_sync(
        Arc::clone(coordinator.gateway().quota_tracker()),
        spend_source,
        Duration::from_secs(10),
        metrics,
        shutdown_rx,
    ));

    wait_until(
        "all 6 CRD watch streams connected and initial fleet spend synced",
        Duration::from_secs(5),
        || {
            let st = Arc::clone(&k8s_state);
            let exp = exporter.clone();
            async move {
                let watches_ready = CrdKind::ALL
                    .iter()
                    .all(|k| st.active_watchers(k.plural()) >= 1);
                let sync_ready = scrape(&exp).contains(r#"synapse_quota_sync_total{outcome="ok"}"#);
                watches_ready && sync_ready
            }
        },
    )
    .await;

    // 1. Push ADDED SynapseQuotaPolicy (`daily_usd = 10.0` for tenant scope) over K8s watch!
    k8s_state.push_watch_event(
        "synapsequotapolicies",
        &json!({
            "type": "ADDED",
            "object": {
                "metadata": {
                    "name": "fleet-budget",
                    "namespace": "ai-prod",
                    "resourceVersion": "2"
                },
                "spec": {
                    "rules": [{
                        "name": "tenant-fleet-daily",
                        "scope_by": "tenant",
                        "daily_usd": 10.0
                    }]
                }
            }
        }),
    );

    wait_until(
        "ADDED SynapseQuotaPolicy committed",
        Duration::from_secs(5),
        || {
            let coord = Arc::clone(&coordinator);
            async move { coord.status().await.quota_rules == 1 }
        },
    )
    .await;

    // 2. First call for "acme": fleet spend is $9.50 (< $10.00) -> 200 OK, adds $0.60 local spend
    //    so effective spend becomes $9.50 + $0.60 = $10.10 > $10.00!
    let (c1_code, _, c1_body) = send_oneshot_json(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "fleet-chat",
            "messages": [{ "role": "user", "content": "spend $0.60" }]
        })),
    )
    .await;
    assert_eq!(c1_code, StatusCode::OK, "{c1_body}");

    // 3. Second call for "acme" immediately hits 429 "insufficient_quota" ($10.10 > $10.00)!
    let (c2_code, c2_hdrs, c2_body) = send_oneshot_json(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "fleet-chat",
            "messages": [{ "role": "user", "content": "over $10 fleet budget" }]
        })),
    )
    .await;
    assert_eq!(c2_code, StatusCode::TOO_MANY_REQUESTS, "{c2_body}");
    assert_eq!(c2_body["error"]["type"], "insufficient_quota");
    assert_eq!(c2_hdrs["x-synapse-quota-policy"], "tenant-fleet-daily");

    // 4. Push MODIFIED SynapseQuotaPolicy raising `dailyUsd: 20.0` (camelCase!) -> unblocks "acme" live!
    let rev_before_mod = coordinator.gateway().revision();
    k8s_state.push_watch_event(
        "synapsequotapolicies",
        &json!({
            "type": "MODIFIED",
            "object": {
                "metadata": {
                    "name": "fleet-budget",
                    "namespace": "ai-prod",
                    "resourceVersion": "3"
                },
                "spec": {
                    "rules": [{
                        "name": "tenant-fleet-daily",
                        "scopeBy": "tenant",
                        "dailyUsd": 20.0
                    }]
                }
            }
        }),
    );

    wait_until(
        "MODIFIED SynapseQuotaPolicy raises dailyUsd to 20.0",
        Duration::from_secs(5),
        || {
            let gw = Arc::clone(coordinator.gateway());
            async move { gw.revision() > rev_before_mod }
        },
    )
    .await;

    let (c3_code, _, c3_body) = send_oneshot_json(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "fleet-chat",
            "messages": [{ "role": "user", "content": "unblocked under $20 cap" }]
        })),
    )
    .await;
    assert_eq!(c3_code, StatusCode::OK, "{c3_body}");

    // 5. Lower dailyUsd to 10.50 via MODIFIED ($9.50 + $1.20 = $10.70 > $10.50) to block again,
    //    then push DELETED to remove policy completely!
    let rev_before_tight = coordinator.gateway().revision();
    k8s_state.push_watch_event(
        "synapsequotapolicies",
        &json!({
            "type": "MODIFIED",
            "object": {
                "metadata": {
                    "name": "fleet-budget",
                    "namespace": "ai-prod",
                    "resourceVersion": "4"
                },
                "spec": {
                    "rules": [{
                        "name": "tenant-fleet-daily",
                        "scopeBy": "tenant",
                        "dailyUsd": 10.50
                    }]
                }
            }
        }),
    );
    wait_until(
        "MODIFIED lowers dailyUsd to 10.50",
        Duration::from_secs(5),
        || {
            let gw = Arc::clone(coordinator.gateway());
            async move { gw.revision() > rev_before_tight }
        },
    )
    .await;
    let (tight_code, _, _) = send_oneshot_json(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "fleet-chat",
            "messages": [{ "role": "user", "content": "blocked again" }]
        })),
    )
    .await;
    assert_eq!(tight_code, StatusCode::TOO_MANY_REQUESTS);

    k8s_state.push_watch_event(
        "synapsequotapolicies",
        &json!({
            "type": "DELETED",
            "object": {
                "metadata": {
                    "name": "fleet-budget",
                    "namespace": "ai-prod",
                    "resourceVersion": "5"
                }
            }
        }),
    );
    wait_until(
        "DELETED SynapseQuotaPolicy relaxes enforcement",
        Duration::from_secs(5),
        || {
            let coord = Arc::clone(&coordinator);
            async move {
                coord.status().await.quota_rules == 0
                    && !coord.gateway().quota_policy().is_enforcing()
            }
        },
    )
    .await;

    let (c4_code, _, c4_body) = send_oneshot_json(
        &api_app,
        "POST",
        "/v1/chat/completions",
        &[("x-synapse-tenant", "acme")],
        Some(json!({
            "model": "fleet-chat",
            "messages": [{ "role": "user", "content": "allowed after CRD deletion" }]
        })),
    )
    .await;
    assert_eq!(c4_code, StatusCode::OK, "{c4_body}");

    let _ = shutdown_tx.send(true);
    for h in bg_handles {
        tokio::time::timeout(Duration::from_secs(2), h)
            .await
            .expect("background task exited cleanly")
            .unwrap();
    }
    let _ = k8s_stop_tx.send(true);
    tokio::time::timeout(Duration::from_secs(3), k8s_srv_task)
        .await
        .expect("mock k8s TLS server drained cleanly")
        .unwrap();
}
