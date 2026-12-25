//! End-to-end W3C Trace Context (`traceparent` / `tracestate`) propagation,
//! OpenTelemetry span hierarchy, and structured JSON / metadata-only access log
//! integration tests across `synapse-proxy` -> `synapse-gateway` -> upstreams.

use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use opentelemetry::trace::SpanKind;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, ExtendedKeyUsagePurpose,
    Ia5String, IsCa, KeyPair, KeyUsagePurpose, SanType,
};
use serde_json::{json, Value};
use synapse::auth::{build_tls_server_config, serve_tls_with_shutdown, GatewayAuth};
use synapse::config::{AuthMode, IdentitySettings};
use synapse::extensions::ExtensionChain;
use synapse::gateway::Gateway;
use synapse::guard::GuardrailsConfig;
use synapse::ledger::{InMemoryLedger, LedgerHandle, LedgerStore};
use synapse::pricing::PricingTable;
use synapse::providers::vertex_auth::VertexAuth;
use synapse::providers::Catalog;
use synapse::routing::table::RouteTable;
use synapse::server::apps_with_auth;
use synapse::telemetry::GatewayMetrics;
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_proxy::config::Config;
use synapse_proxy::http_client::build_http_client_with_tls;
use synapse_proxy::metrics::Metrics;
use synapse_proxy::proxy::AppState;
use synapse_proxy::tracing_otel::{
    build_json_subscriber_with_writer, parse_traceparent, test_tracer, TRACEPARENT_HEADER,
    TRACESTATE_HEADER, X_TRACE_ID_HEADER,
};
use synapse_proxy::{build_router, ProxyBuilder, SpiffeWatcherGuard};
use tempfile::TempDir;
use tokio::sync::oneshot;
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

struct TestSpiffeCa {
    ca_cert: Certificate,
    ca_key: KeyPair,
}

impl TestSpiffeCa {
    fn generate(trust_domain: &str) -> Self {
        let mut params = CertificateParams::default();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let mut dn = DistinguishedName::new();
        dn.push(rcgen::DnType::CommonName, format!("{trust_domain}-ca"));
        params.distinguished_name = dn;
        let ca_key = KeyPair::generate().unwrap();
        let ca_cert = params.self_signed(&ca_key).unwrap();
        Self { ca_cert, ca_key }
    }

    fn write_svid_dir(&self, dir: &Path, spiffe_id: &str) {
        std::fs::create_dir_all(dir).unwrap();
        let mut params = CertificateParams::default();
        params.subject_alt_names = vec![SanType::URI(Ia5String::try_from(spiffe_id).unwrap())];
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

#[tokio::test]
async fn end_to_end_w3c_trace_chain_across_proxy_dpop_sts_gateway_extensions_armor_and_upstreams() {
    init_crypto();

    const INBOUND_TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    const INBOUND_SPAN_ID: &str = "00f067aa0ba902b7";
    const INBOUND_TRACEPARENT: &str = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
    const INBOUND_TRACESTATE: &str = "vendor=acme";

    // 1. Mint SPIFFE mTLS PKI (`acme.internal`)
    let tmp = TempDir::new().unwrap();
    let pki = TestSpiffeCa::generate("acme.internal");
    let gw_svid_dir = tmp.path().join("gw-svid");
    let proxy_svid_dir = tmp.path().join("proxy-svid");
    pki.write_svid_dir(&gw_svid_dir, "spiffe://acme.internal/ns/synapse/sa/gateway");
    pki.write_svid_dir(&proxy_svid_dir, "spiffe://acme.internal/ns/agents/sa/codex");

    // 2. Start ExtensionChain webhook, ModelArmor, LLM, and A2A wiremock servers
    let ext_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/authz"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({ "allow": true })))
        .mount(&ext_mock)
        .await;

    let armor_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(
            "/v1/projects/test-proj/locations/us-central1/templates/safety-v1:sanitizeUserPrompt",
        ))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "sanitizationResult": {
                "filterMatchState": "NO_MATCH_FOUND",
                "invocationResult": "SUCCESS"
            }
        })))
        .mount(&armor_mock)
        .await;

    let llm_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(
                    "data: {\"choices\":[{\"delta\":{\"content\":\"e2e-trace-ok\"}}]}\n\n\
                     data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":8,\"completion_tokens\":4,\"total_tokens\":12}}\n\n\
                     data: [DONE]\n\n",
                ),
        )
        .mount(&llm_mock)
        .await;

    let a2a_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/a2a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "status": "completed", "answer": "a2a-trace-ok" }
        })))
        .mount(&a2a_mock)
        .await;

    // 3. Build Strict-mode synapse-gateway with ExtensionChain + ModelArmor + A2A + test_tracer
    let routes = RouteTable::from_toml_str(
        r#"
        [routes."fast"]
        policy = "strict"
        legs = [{ provider = "qwen", model = "qwen-max" }]
        "#,
    )
    .unwrap();
    let env = HashMap::from([
        ("DASHSCOPE_API_KEY".to_string(), "sk-upstream".to_string()),
        (
            "DASHSCOPE_BASE_URL".to_string(),
            format!("{}/v1", llm_mock.uri()),
        ),
    ]);
    let catalog =
        Catalog::build(&env, &routes.referenced_providers(), Duration::from_secs(5)).unwrap();

    let guardrails = GuardrailsConfig::from_toml_str(&format!(
        r#"
        [guardrails."strict"]
        scanners = []
        [guardrails."strict".model_armor]
        template = "safety-v1"
        project = "test-proj"
        location = "us-central1"
        endpoint = "{}"
        direction = "input"
        "#,
        armor_mock.uri()
    ))
    .unwrap();

    let extensions = ExtensionChain::from_toml_str_with_env(
        &format!(
            r#"
            [[extensions]]
            name = "opa"
            mode = "webhook"
            url = "{}/authz"
            surfaces = ["model", "a2a"]
            "#,
            ext_mock.uri()
        ),
        &HashMap::new(),
    )
    .unwrap();

    let ma_auth = Arc::new(VertexAuth::with_fetcher(|| {
        Box::pin(async { Ok(("ya29.armor-tok".into(), Duration::from_secs(3600))) })
    }));
    let store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn(store as Arc<dyn LedgerStore>, 64);
    let (gw_tracer, gw_collector) = synapse::telemetry::test_tracer();

    let gw = Arc::new(
        Gateway::builder()
            .routes(routes)
            .catalog(catalog)
            .pricing(PricingTable::default())
            .ledger(ledger)
            .guardrails(guardrails)
            .model_armor_auth(
                ma_auth,
                Some("test-proj".into()),
                Some("us-central1".into()),
            )
            .extensions(extensions)
            .tracer(gw_tracer)
            .default_tenant("unattributed")
            .build()
            .unwrap(),
    );

    let a2a_reg = Arc::new(A2aRegistry::new());
    let a2a_endpoint = format!("{}/a2a", a2a_mock.uri());
    assert!(a2a_reg.try_register(A2aRegistration {
        id: "ghg".into(),
        name: "GHG Agent".into(),
        description: "GHG Agent".into(),
        endpoint_url: a2a_endpoint.clone(),
        card_url: format!("{a2a_endpoint}/.well-known/agent-card.json"),
        tags: Vec::new(),
        card: json!({
            "name": "GHG Agent",
            "description": "GHG Agent",
            "url": a2a_endpoint,
            "version": "1.0.0",
            "skills": []
        }),
        ttl: None,
        policy: Some("strict".into()),
        requires_approval: false,
    }));

    let id_settings = IdentitySettings {
        mode: AuthMode::Strict,
        spiffe_dir: Some(gw_svid_dir.display().to_string()),
        spiffe_trust_domains: vec!["acme.internal".to_string()],
        sts_ephemeral_key: true,
        sts_issuer: "https://sts.acme.internal".to_string(),
        sts_trusted_agents: vec!["spiffe://acme.internal/ns/agents/sa/codex".to_string()],
        ..IdentitySettings::default()
    };
    let gw_tls = build_tls_server_config(&id_settings)
        .unwrap()
        .expect("SPIFFE TLS material");
    let gw_auth = GatewayAuth::from_settings(&id_settings, GatewayMetrics::noop()).unwrap();
    let (gw_router, _) = apps_with_auth(gw, a2a_reg, true, gw_auth);

    // Record raw wire headers arriving at `synapse-gateway` (including `/oauth/token` STS!)
    let gw_inbound_wire: Arc<parking_lot::Mutex<Vec<(String, axum::http::HeaderMap)>>> =
        Arc::new(parking_lot::Mutex::new(Vec::new()));
    let gw_wire_bg = Arc::clone(&gw_inbound_wire);
    let gw_app = gw_router.layer(axum::middleware::from_fn(
        move |req: axum::extract::Request, next: axum::middleware::Next| {
            let gw_wire_bg = Arc::clone(&gw_wire_bg);
            async move {
                gw_wire_bg
                    .lock()
                    .push((req.uri().path().to_string(), req.headers().clone()));
                next.run(req).await
            }
        },
    ));

    let gw_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_port = gw_listener.local_addr().unwrap().port();
    let (gw_stop_tx, gw_stop_rx) = oneshot::channel::<()>();
    let gw_task = tokio::spawn(async move {
        serve_tls_with_shutdown(gw_listener, gw_tls, gw_app, async {
            let _ = gw_stop_rx.await;
        })
        .await
        .unwrap();
    });

    // 4. Boot `synapse-proxy` with SPIFFE mTLS + DPoP + `test_tracer()`
    let proxy_toml = format!(
        r#"
        [context]
        static = {{ tenant = "acme", user = "alice" }}

        [identity.spiffe]
        dir = "{proxy_dir}"
        server_trust_domains = ["acme.internal"]

        [identity.dpop]
        token_url = "https://localhost:{gw_port}/oauth/token"
        tenant_context_key = "tenant"
        user_context_key = "user"

        [[routes]]
        name = "llm"
        path_prefix = "/v1"
        upstream = "https://localhost:{gw_port}"
        auth = "dpop"
        require_context = ["tenant"]

        [[routes]]
        name = "a2a"
        path_prefix = "/a2a"
        upstream = "https://localhost:{gw_port}"
        auth = "dpop"
        require_context = ["tenant"]
        "#,
        proxy_dir = proxy_svid_dir.display(),
    );
    let proxy_cfg = Config::from_toml_str(&proxy_toml).unwrap();
    let built = ProxyBuilder::from_config(proxy_cfg).build().unwrap();
    let spiffe_watcher = SpiffeWatcherGuard::spawn(built.spiffe.as_ref());
    let (metrics, _registry) = Metrics::new().unwrap();
    let outbound_client = build_http_client_with_tls(built.client_tls).unwrap();
    let (proxy_tracer, proxy_collector) = test_tracer();

    let proxy_state = AppState {
        routes: Arc::new(built.routes),
        context: built.context,
        client: outbound_client,
        shutting_down: Arc::new(AtomicBool::new(false)),
        metrics: Arc::new(metrics),
        dpop: built.dpop,
        spiffe_watcher,
        tracer: proxy_tracer,
        access_log: false,
    };
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let proxy_task = tokio::spawn(async move {
        let _ = axum::serve(proxy_listener, build_router(proxy_state)).await;
    });

    // 5. Send Chat + A2A requests through `synapse-proxy` with W3C `traceparent` + `tracestate`
    let http = reqwest::Client::new();

    let chat_resp = http
        .post(format!("http://{proxy_addr}/v1/chat/completions"))
        .header(TRACEPARENT_HEADER, INBOUND_TRACEPARENT)
        .header(TRACESTATE_HEADER, INBOUND_TRACESTATE)
        .json(&json!({
            "model": "fast",
            "messages": [{"role": "user", "content": "hello trace chain"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(chat_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        chat_resp
            .headers()
            .get_all(X_TRACE_ID_HEADER)
            .iter()
            .count(),
        1,
        "proxy must overwrite rather than duplicate upstream x-trace-id"
    );
    assert_eq!(chat_resp.headers()[X_TRACE_ID_HEADER], INBOUND_TRACE_ID);
    let chat_json: Value = chat_resp.json().await.unwrap();
    assert_eq!(
        chat_json["choices"][0]["message"]["content"],
        "e2e-trace-ok"
    );

    let a2a_resp = http
        .post(format!("http://{proxy_addr}/a2a/agents/ghg"))
        .header(TRACEPARENT_HEADER, INBOUND_TRACEPARENT)
        .header(TRACESTATE_HEADER, INBOUND_TRACESTATE)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "message/send",
            "params": { "message": { "parts": [{ "text": "compute scope 1" }] } }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(a2a_resp.status(), reqwest::StatusCode::OK);
    assert_eq!(
        a2a_resp.headers().get_all(X_TRACE_ID_HEADER).iter().count(),
        1,
        "proxy must overwrite rather than duplicate upstream x-trace-id"
    );
    assert_eq!(a2a_resp.headers()[X_TRACE_ID_HEADER], INBOUND_TRACE_ID);
    let a2a_json: Value = a2a_resp.json().await.unwrap();
    assert_eq!(a2a_json["result"]["answer"], "a2a-trace-ok");

    // 6. Verify EVERY hop received valid W3C `traceparent` + `tracestate: vendor=acme`
    //    with `trace_id == INBOUND_TRACE_ID` and distinct child `span_id`s != INBOUND_SPAN_ID!
    let mut seen_hop_span_ids = HashSet::new();
    let mut assert_hop_headers = |hop_name: &str, tp_raw: &str, ts_raw: Option<&str>| {
        let (tid, sid, flags) = parse_traceparent(tp_raw)
            .unwrap_or_else(|| panic!("{hop_name}: invalid traceparent `{tp_raw}`"));
        assert_eq!(
            format!("{tid:032x}"),
            INBOUND_TRACE_ID,
            "{hop_name}: trace_id mismatch"
        );
        assert!(flags.is_sampled(), "{hop_name}: expected sampled flag");
        let sid_hex = format!("{sid:016x}");
        assert_ne!(
            sid_hex, INBOUND_SPAN_ID,
            "{hop_name}: forwarded inbound span_id unchanged instead of child span_id"
        );
        assert!(
            seen_hop_span_ids.insert(sid_hex.clone()),
            "{hop_name}: duplicate span_id `{sid_hex}` across distinct outbound hops"
        );
        assert_eq!(
            ts_raw,
            Some(INBOUND_TRACESTATE),
            "{hop_name}: tracestate not preserved"
        );
    };

    // Gateway `/oauth/token`, `/v1/chat/completions`, `/a2a/agents/ghg` inbound headers:
    {
        let gw_reqs = gw_inbound_wire.lock().clone();
        assert_eq!(
            gw_reqs.len(),
            3,
            "expected STS + chat + A2A requests at gateway: {gw_reqs:?}"
        );
        for expected_path in ["/oauth/token", "/v1/chat/completions", "/a2a/agents/ghg"] {
            let (_, hdrs) = gw_reqs
                .iter()
                .find(|(p, _)| p == expected_path)
                .unwrap_or_else(|| panic!("gateway did not receive {expected_path}"));
            let tp = hdrs
                .get(TRACEPARENT_HEADER)
                .and_then(|v| v.to_str().ok())
                .unwrap_or_else(|| panic!("{expected_path}: missing traceparent"));
            let ts = hdrs.get(TRACESTATE_HEADER).and_then(|v| v.to_str().ok());
            assert_hop_headers(&format!("gateway:{expected_path}"), tp, ts);
        }
    }

    // ExtensionChain webhook (`ext_mock` received 2 calls: model + a2a)
    let ext_reqs = ext_mock.received_requests().await.unwrap();
    assert_eq!(ext_reqs.len(), 2);
    for (idx, r) in ext_reqs.iter().enumerate() {
        let tp = r.headers[TRACEPARENT_HEADER].to_str().unwrap();
        let ts = r
            .headers
            .get(TRACESTATE_HEADER)
            .and_then(|v| v.to_str().ok());
        assert_hop_headers(&format!("extension[{idx}]"), tp, ts);
    }

    // ModelArmor (`armor_mock` received 2 calls: model + a2a input)
    let armor_reqs = armor_mock.received_requests().await.unwrap();
    assert_eq!(armor_reqs.len(), 2);
    for (idx, r) in armor_reqs.iter().enumerate() {
        let tp = r.headers[TRACEPARENT_HEADER].to_str().unwrap();
        let ts = r
            .headers
            .get(TRACESTATE_HEADER)
            .and_then(|v| v.to_str().ok());
        assert_hop_headers(&format!("model_armor[{idx}]"), tp, ts);
    }

    // Upstream LLM (`llm_mock`)
    let llm_reqs = llm_mock.received_requests().await.unwrap();
    assert_eq!(llm_reqs.len(), 1);
    assert_hop_headers(
        "llm_upstream",
        llm_reqs[0].headers[TRACEPARENT_HEADER].to_str().unwrap(),
        llm_reqs[0]
            .headers
            .get(TRACESTATE_HEADER)
            .and_then(|v| v.to_str().ok()),
    );

    // Upstream A2A (`a2a_mock`)
    let a2a_reqs = a2a_mock.received_requests().await.unwrap();
    assert_eq!(a2a_reqs.len(), 1);
    assert_hop_headers(
        "a2a_upstream",
        a2a_reqs[0].headers[TRACEPARENT_HEADER].to_str().unwrap(),
        a2a_reqs[0]
            .headers
            .get(TRACESTATE_HEADER)
            .and_then(|v| v.to_str().ok()),
    );

    // 7. Verify cross-process parent-child OTel spans in `proxy_collector` and `gw_collector`!
    let proxy_spans = proxy_collector.exported_spans();
    let gw_spans = gw_collector.exported_spans();

    for s in proxy_spans.iter().chain(gw_spans.iter()) {
        assert_eq!(
            format!("{:032x}", s.span_context.trace_id()),
            INBOUND_TRACE_ID,
            "span {:?} had wrong trace_id",
            s.name
        );
    }

    let proxy_llm_srv = proxy_spans
        .iter()
        .find(|s| s.name == "HTTP POST llm" && s.span_kind == SpanKind::Server)
        .expect("missing proxy Server span `HTTP POST llm`");
    assert_eq!(
        format!("{:016x}", proxy_llm_srv.parent_span_id),
        INBOUND_SPAN_ID
    );
    assert!(proxy_llm_srv.parent_span_is_remote);

    let proxy_oauth_cli = proxy_spans
        .iter()
        .find(|s| s.name == "oauth.token_exchange" && s.span_kind == SpanKind::Client)
        .expect("missing proxy Client span `oauth.token_exchange`");
    assert_eq!(
        proxy_oauth_cli.parent_span_id,
        proxy_llm_srv.span_context.span_id()
    );

    let proxy_llm_cli = proxy_spans
        .iter()
        .find(|s| s.name == "HTTP POST llm" && s.span_kind == SpanKind::Client)
        .expect("missing proxy Client span `HTTP POST llm`");
    assert_eq!(
        proxy_llm_cli.parent_span_id,
        proxy_llm_srv.span_context.span_id()
    );

    let gw_oauth_srv = gw_spans
        .iter()
        .find(|s| s.name == "HTTP POST /oauth/token" && s.span_kind == SpanKind::Server)
        .expect("missing gateway Server span `HTTP POST /oauth/token`");
    assert_eq!(
        gw_oauth_srv.parent_span_id,
        proxy_oauth_cli.span_context.span_id()
    );
    assert!(gw_oauth_srv.parent_span_is_remote);

    let gw_chat_srv = gw_spans
        .iter()
        .find(|s| s.name == "HTTP POST /v1/chat/completions" && s.span_kind == SpanKind::Server)
        .expect("missing gateway Server span `HTTP POST /v1/chat/completions`");
    assert_eq!(
        gw_chat_srv.parent_span_id,
        proxy_llm_cli.span_context.span_id()
    );
    assert!(gw_chat_srv.parent_span_is_remote);

    let gw_chat_span = gw_spans
        .iter()
        .find(|s| s.name == "gen_ai.chat")
        .expect("missing gateway `gen_ai.chat` span");
    assert_eq!(
        gw_chat_span.parent_span_id,
        gw_chat_srv.span_context.span_id()
    );

    let proxy_a2a_cli = proxy_spans
        .iter()
        .find(|s| s.name == "HTTP POST a2a" && s.span_kind == SpanKind::Client)
        .expect("missing proxy Client span `HTTP POST a2a`");
    let gw_a2a_srv = gw_spans
        .iter()
        .find(|s| s.name == "HTTP POST /a2a/agents/{id}" && s.span_kind == SpanKind::Server)
        .expect("missing gateway Server span `HTTP POST /a2a/agents/{id}`");
    assert_eq!(
        gw_a2a_srv.parent_span_id,
        proxy_a2a_cli.span_context.span_id()
    );

    let gw_a2a_inv = gw_spans
        .iter()
        .find(|s| s.name == "a2a.invoke")
        .expect("missing gateway `a2a.invoke` span");
    assert_eq!(gw_a2a_inv.parent_span_id, gw_a2a_srv.span_context.span_id());

    proxy_task.abort();
    let _ = gw_stop_tx.send(());
    gw_task.await.unwrap();
}

#[tokio::test]
async fn proxy_generates_fresh_root_trace_when_inbound_traceparent_absent_and_emits_json_access_log(
) {
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;

    init_crypto();

    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/chat"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("x-trace-id", "spoofed-upstream-trace-id")
                .set_body_string("SENSITIVE_UPSTREAM_RESPONSE_BODY"),
        )
        .mount(&upstream)
        .await;

    let cfg = Config::from_toml_str(&format!(
        r#"
        access_log = true
        [[routes]]
        name = "llm"
        path_prefix = "/v1"
        upstream = "{up}"
        strip_prefix = true
        [[routes]]
        name = "evil\r\n\t\u001b[31mroute"
        path_prefix = "/forged"
        upstream = "{up}"
        strip_prefix = true
        "#,
        up = upstream.uri()
    ))
    .unwrap();
    let built = ProxyBuilder::from_config(cfg).build().unwrap();
    let (metrics, _reg) = Metrics::new().unwrap();
    let (tracer, collector) = test_tracer();

    let state = AppState {
        routes: Arc::new(built.routes),
        context: built.context,
        client: synapse_proxy::http_client::build_http_client().unwrap(),
        shutting_down: Arc::new(AtomicBool::new(false)),
        metrics: Arc::new(metrics),
        dpop: None,
        spiffe_watcher: None,
        tracer,
        access_log: built.access_log,
    };
    let app = build_router(state);

    let log_buf = SharedLogBuffer::default();
    let subscriber = build_json_subscriber_with_writer(log_buf.clone(), "info");
    let dispatch = tracing::Dispatch::new(subscriber);

    let x_trace_id = async {
        // Probe paths (`/healthz`, `/readyz`, `/healthz/liveness`, `/healthz/readiness`)
        // must NOT create OTel spans or access logs!
        for probe in [
            "/healthz",
            "/readyz",
            "/healthz/liveness",
            "/healthz/readiness",
        ] {
            let r = app
                .clone()
                .oneshot(Request::get(probe).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK, "probe {probe} failed");
            let _ = r.into_body().collect().await.unwrap();
        }
        assert!(
            collector.exported_spans().is_empty(),
            "probes must not record OTel spans"
        );

        tracing::callsite::rebuild_interest_cache();

        // Request with NO `traceparent`
        let resp = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/v1/chat?api_key=SENSITIVE_QUERY_SECRET")
                    .header("authorization", "Bearer SENSITIVE_AUTH_TOKEN")
                    .body(Body::from("SENSITIVE_REQUEST_PROMPT_BODY"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            resp.headers().get_all(X_TRACE_ID_HEADER).iter().count(),
            1,
            "expected single x-trace-id header overwriting spoofed upstream header"
        );
        let tid = resp.headers()[X_TRACE_ID_HEADER]
            .to_str()
            .unwrap()
            .to_string();
        assert_ne!(tid, "spoofed-upstream-trace-id");
        let body = resp.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&body[..], b"SENSITIVE_UPSTREAM_RESPONSE_BODY");

        // Route with control characters (`\r`, `\n`, `\t`, `\x1b[31m`) in `name`
        let forged_resp = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/forged/chat")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(forged_resp.status(), StatusCode::OK);
        let _ = forged_resp.into_body().collect().await.unwrap();
        tid
    }
    .with_subscriber(dispatch)
    .await;

    assert_eq!(x_trace_id.len(), 32);
    assert!(x_trace_id
        .bytes()
        .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')));
    assert_ne!(x_trace_id, "00000000000000000000000000000000");

    // Verify upstream received matching W3C `traceparent`
    let up_reqs = upstream.received_requests().await.unwrap();
    assert_eq!(up_reqs.len(), 2);
    let up_tp = up_reqs[0].headers[TRACEPARENT_HEADER].to_str().unwrap();
    let (up_tid, up_sid, up_flags) = parse_traceparent(up_tp).expect("valid upstream traceparent");
    assert_eq!(format!("{up_tid:032x}"), x_trace_id);
    assert!(up_flags.is_sampled());

    let spans = collector.exported_spans();
    assert_eq!(
        spans.len(),
        4,
        "expected 2 Client + 2 Server spans: {spans:?}"
    );
    let cli_span = spans
        .iter()
        .find(|s| s.span_kind == SpanKind::Client && s.name == "HTTP POST llm")
        .unwrap();
    let srv_span = spans
        .iter()
        .find(|s| s.span_kind == SpanKind::Server && s.name == "HTTP POST llm")
        .unwrap();
    assert_eq!(cli_span.span_context.span_id(), up_sid);
    assert_eq!(cli_span.parent_span_id, srv_span.span_context.span_id());
    assert!(
        spans
            .iter()
            .any(|s| s.span_kind == SpanKind::Server && s.name == "HTTP POST evil????[31mroute"),
        "expected sanitized route name in Server span: {spans:?}"
    );

    // Verify metadata-only `synapse_proxy::access` JSON log lines
    let raw_logs = String::from_utf8(log_buf.0.lock().clone()).unwrap();
    assert!(
        !raw_logs.contains('\x1b') && !raw_logs.contains('\r'),
        "raw control/ANSI escape bytes leaked into JSON logs:\n{raw_logs:?}"
    );
    for forbidden in [
        "SENSITIVE_REQUEST_PROMPT_BODY",
        "SENSITIVE_UPSTREAM_RESPONSE_BODY",
        "SENSITIVE_QUERY_SECRET",
        "SENSITIVE_AUTH_TOKEN",
        "/healthz",
        "/readyz",
    ] {
        assert!(
            !raw_logs.contains(forbidden),
            "proxy JSON log leaked `{forbidden}`:\n{raw_logs}"
        );
    }

    let lines: Vec<Value> = raw_logs
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).expect("valid JSON log line"))
        .filter(|v| v["target"] == "synapse_proxy::access")
        .collect();
    assert_eq!(lines.len(), 2, "expected 2 access log lines:\n{raw_logs}");
    let entry = &lines[0];
    assert_eq!(entry["target"], "synapse_proxy::access");
    assert_eq!(entry["message"], "http access");
    assert_eq!(entry["method"], "POST");
    assert_eq!(entry["path"], "/v1/chat");
    assert_eq!(entry["route"], "llm");
    assert_eq!(entry["status"], 200);
    assert!(entry["duration_ms"].as_u64().is_some());
    assert_eq!(entry["trace_id"], x_trace_id);
    assert_eq!(entry["span"]["trace_id"], x_trace_id);

    let forged_entry = &lines[1];
    assert_eq!(forged_entry["path"], "/forged/chat");
    assert_eq!(forged_entry["route"], "evil????[31mroute");
}

#[tokio::test]
async fn proxy_retry_records_error_client_span_on_failed_attempt_and_distinct_ok_span_on_recovery()
{
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use http_body_util::BodyExt as _;
    use opentelemetry::trace::Status;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    use tower::ServiceExt as _;

    init_crypto();

    async fn read_http_head_traceparent(sock: &mut tokio::net::TcpStream) -> String {
        let mut buf = Vec::with_capacity(1024);
        let mut chunk = [0u8; 256];
        while !buf.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = sock.read(&mut chunk).await.unwrap();
            if n == 0 {
                break;
            }
            buf.extend_from_slice(&chunk[..n]);
        }
        let head = String::from_utf8_lossy(&buf);
        head.lines()
            .find_map(|line| {
                let (name, val) = line.split_once(':')?;
                name.trim()
                    .eq_ignore_ascii_case(TRACEPARENT_HEADER)
                    .then(|| val.trim().to_string())
            })
            .expect("traceparent header in raw HTTP request")
    }

    // Single listener kept open across both attempts (zero port-rebind TOCTOU or sleep).
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = listener.local_addr().unwrap();
    let up_task = tokio::spawn(async move {
        // Attempt 1: read request headers, then drop socket immediately (premature EOF).
        let (mut sock1, _) = listener.accept().await.unwrap();
        let tp1 = read_http_head_traceparent(&mut sock1).await;
        drop(sock1);

        // Attempt 2: read request headers and answer 200 OK.
        let (mut sock2, _) = listener.accept().await.unwrap();
        let tp2 = read_http_head_traceparent(&mut sock2).await;
        sock2
            .write_all(
                b"HTTP/1.1 200 OK\r\ncontent-length: 12\r\nconnection: close\r\n\r\nrecovered-ok",
            )
            .await
            .unwrap();
        let _ = sock2.shutdown().await;
        (tp1, tp2)
    });

    let cfg = Config::from_toml_str(&format!(
        r#"
        [[routes]]
        name = "retry-llm"
        path_prefix = "/v1"
        upstream = "http://{up_addr}"
        strip_prefix = true
        "#
    ))
    .unwrap();
    let built = ProxyBuilder::from_config(cfg).build().unwrap();
    let (metrics, _reg) = Metrics::new().unwrap();
    let (tracer, collector) = test_tracer();

    let app = build_router(AppState {
        routes: Arc::new(built.routes),
        context: built.context,
        client: synapse_proxy::http_client::build_http_client().unwrap(),
        shutting_down: Arc::new(AtomicBool::new(false)),
        metrics: Arc::new(metrics),
        dpop: None,
        spiffe_watcher: None,
        tracer,
        access_log: false,
    });

    const TRACE_ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
    let resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/v1/echo")
                .header(
                    TRACEPARENT_HEADER,
                    "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.headers().get_all(X_TRACE_ID_HEADER).iter().count(), 1);
    assert_eq!(resp.headers()[X_TRACE_ID_HEADER], TRACE_ID);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(&body[..], b"recovered-ok");

    let (tp1, tp2) = up_task.await.unwrap();

    let spans = collector.exported_spans();
    assert_eq!(
        spans.len(),
        3,
        "expected 1 failed Client + 1 succeeded Client + 1 Server span: {spans:?}"
    );
    let srv_span = spans
        .iter()
        .find(|s| s.span_kind == SpanKind::Server)
        .expect("missing Server span");
    let client_spans: Vec<_> = spans
        .iter()
        .filter(|s| s.span_kind == SpanKind::Client)
        .collect();
    assert_eq!(client_spans.len(), 2);

    let err_span = client_spans
        .iter()
        .find(|s| matches!(s.status, Status::Error { .. }))
        .expect("missing failed first-attempt Client span with Status::Error");
    let ok_span = client_spans
        .iter()
        .find(|s| s.status == Status::Ok)
        .expect("missing recovered second-attempt Client span with Status::Ok");

    assert_ne!(
        err_span.span_context.span_id(),
        ok_span.span_context.span_id(),
        "retry attempts must mint distinct Client span_ids"
    );
    for cs in [err_span, ok_span] {
        assert_eq!(format!("{:032x}", cs.span_context.trace_id()), TRACE_ID);
        assert_eq!(cs.parent_span_id, srv_span.span_context.span_id());
    }

    let (tid1, sid1, _) = parse_traceparent(&tp1).unwrap();
    let (tid2, sid2, _) = parse_traceparent(&tp2).unwrap();
    assert_eq!(format!("{tid1:032x}"), TRACE_ID);
    assert_eq!(format!("{tid2:032x}"), TRACE_ID);
    assert_eq!(sid1, err_span.span_context.span_id());
    assert_eq!(sid2, ok_span.span_context.span_id());
}

#[tokio::test]
async fn proxy_strips_malformed_traceparent_bounds_404_span_and_defers_streaming_span_close() {
    use axum::body::{Body, Bytes};
    use axum::http::{HeaderMap, HeaderValue, Request, StatusCode};
    use axum::response::IntoResponse;
    use axum::routing::post;
    use axum::Router;
    use http_body_util::BodyExt as _;
    use tower::ServiceExt as _;

    init_crypto();

    let (sse_tx, sse_rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(4);
    let rx_slot = Arc::new(parking_lot::Mutex::new(Some(sse_rx)));
    let captured_up_headers: Arc<parking_lot::Mutex<Vec<HeaderMap>>> =
        Arc::new(parking_lot::Mutex::new(Vec::new()));
    let slot_bg = Arc::clone(&rx_slot);
    let cap_bg = Arc::clone(&captured_up_headers);

    let up_app = Router::new().route(
        "/stream",
        post(move |hdrs: HeaderMap| {
            let slot_bg = Arc::clone(&slot_bg);
            let cap_bg = Arc::clone(&cap_bg);
            async move {
                cap_bg.lock().push(hdrs);
                let rx = slot_bg.lock().take().expect("sse rx");
                let s = futures::stream::unfold(rx, |mut rx| async move {
                    rx.recv().await.map(|item| (item, rx))
                });
                let mut resp = (StatusCode::OK, Body::from_stream(s)).into_response();
                resp.headers_mut().insert(
                    axum::http::header::CONTENT_TYPE,
                    HeaderValue::from_static("text/event-stream"),
                );
                resp
            }
        }),
    );
    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(up_listener, up_app).await;
    });

    let cfg = Config::from_toml_str(&format!(
        r#"
        [[routes]]
        name = "llm"
        path_prefix = "/v1"
        upstream = "http://{up_addr}"
        strip_prefix = true
        "#
    ))
    .unwrap();
    let built = ProxyBuilder::from_config(cfg).build().unwrap();
    let (metrics, _reg) = Metrics::new().unwrap();
    let (tracer, collector) = test_tracer();

    let app = build_router(AppState {
        routes: Arc::new(built.routes),
        context: built.context,
        client: synapse_proxy::http_client::build_http_client().unwrap(),
        shutting_down: Arc::new(AtomicBool::new(false)),
        metrics: Arc::new(metrics),
        dpop: None,
        spiffe_watcher: None,
        tracer,
        access_log: false,
    });

    // 1. Unmatched 404 uses bounded span name `HTTP GET` and stamps `x-trace-id`
    let nf = app
        .clone()
        .oneshot(
            Request::get("/unmatched/arbitrary/high/cardinality/999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(nf.status(), StatusCode::NOT_FOUND);
    assert_eq!(nf.headers()[X_TRACE_ID_HEADER].len(), 32);
    let _ = nf.into_body().collect().await.unwrap();
    let nf_spans = collector.exported_spans();
    assert_eq!(nf_spans.len(), 1);
    assert_eq!(nf_spans[0].name, "HTTP GET");
    collector.clear();

    // 2. Malformed inbound `traceparent` + `tracestate` on a streaming request:
    //    - untrusted `tracestate` is stripped when `traceparent` is invalid
    //    - fresh root `traceparent` is minted and forwarded
    //    - `TracedProxyBody` holds `Client` and `Server` spans open until SSE stream EOF!
    let mut sse_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/stream")
                .header(TRACEPARENT_HEADER, "00-INVALID_UPPERCASE_HEX-0000-01")
                .header(TRACESTATE_HEADER, "stale_vendor=should_be_stripped")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let minted_tid = sse_resp.headers()[X_TRACE_ID_HEADER]
        .to_str()
        .unwrap()
        .to_string();

    sse_tx
        .send(Ok(Bytes::from("data: chunk-1\n\n")))
        .await
        .unwrap();
    let frame = sse_resp.body_mut().frame().await.unwrap().unwrap();
    assert!(frame.is_data());

    // Mid-stream: spans MUST still be open!
    assert!(
        collector.exported_spans().is_empty(),
        "proxy streaming spans closed prematurely mid-stream: {:?}",
        collector.exported_spans()
    );

    drop(sse_tx);
    let _ = sse_resp.into_body().collect().await.unwrap();

    let closed_spans = collector.exported_spans();
    assert_eq!(closed_spans.len(), 2);
    assert!(closed_spans.iter().any(|s| s.span_kind == SpanKind::Client));
    assert!(closed_spans.iter().any(|s| s.span_kind == SpanKind::Server));

    let up_hdrs = &captured_up_headers.lock()[0];
    let (up_tid, _, _) = parse_traceparent(up_hdrs[TRACEPARENT_HEADER].to_str().unwrap()).unwrap();
    assert_eq!(format!("{up_tid:032x}"), minted_tid);
    assert!(
        !up_hdrs.contains_key(TRACESTATE_HEADER),
        "tracestate from malformed traceparent must be stripped"
    );
}
