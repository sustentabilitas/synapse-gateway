#![cfg(feature = "server")]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{header, Request, StatusCode};
use axum::routing::post;
use axum::Router;
use http_body_util::BodyExt;
use hyper_util::rt::TokioIo;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, ExtendedKeyUsagePurpose,
    Ia5String, IsCa, KeyPair, KeyUsagePurpose, SanType,
};
use rustls::pki_types::ServerName;
use serde_json::{json, Value};
use synapse::auth::{build_tls_server_config, serve_tls_with_shutdown, GatewayAuth};
use synapse::config::{AuthMode, IdentitySettings};
use synapse::gateway::Gateway;
use synapse::guard::GuardrailsConfig;
use synapse::ledger::{InMemoryLedger, LedgerHandle, LedgerStore, UsageEntry};
use synapse::pricing::PricingTable;
use synapse::providers::Catalog;
use synapse::routing::table::RouteTable;
use synapse::server::apps_with_auth;
use synapse::telemetry::{scrape, test_metrics, GatewayMetrics};
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_identity::{
    DpopSigner, PeerSpiffeId, SpiffeCredentials, SpiffeId, TokenExchangeResponse,
    GRANT_TYPE_TOKEN_EXCHANGE,
};
use tempfile::TempDir;
use tokio::net::TcpStream;
use tokio::sync::oneshot;
use tokio_rustls::TlsConnector;
use tower::ServiceExt;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

const GITHUB_PAT: &str = "ghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789";

fn init_crypto() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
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
        dn.push(rcgen::DnType::CommonName, "synapse-a2a-test-ca");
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

fn build_gateway(
    guardrails_toml: Option<&str>,
    metrics: Arc<GatewayMetrics>,
) -> (Arc<Gateway>, Arc<InMemoryLedger>) {
    let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
    let catalog = Catalog::build(
        &HashMap::new(),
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
        .catalog(catalog)
        .pricing(PricingTable::default())
        .ledger(ledger)
        .default_tenant("default-org")
        .metrics(metrics);
    if let Some(toml_str) = guardrails_toml {
        builder = builder.guardrails(GuardrailsConfig::from_toml_str(toml_str).unwrap());
    }
    (Arc::new(builder.build().unwrap()), store)
}

fn register_test_agent(registry: &A2aRegistry, id: &str, endpoint_url: &str, policy: Option<&str>) {
    let card_url = format!("{endpoint_url}/.well-known/agent-card.json");
    assert!(registry.try_register(A2aRegistration {
        id: id.into(),
        name: format!("Agent {id}"),
        description: "Test A2A agent".into(),
        endpoint_url: endpoint_url.into(),
        card_url,
        tags: vec!["climate".into()],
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

async fn wait_for_a2a_ledger_rows(store: &InMemoryLedger, count: usize) -> Vec<UsageEntry> {
    for _ in 0..1_000 {
        {
            let entries: Vec<UsageEntry> = store
                .entries
                .lock()
                .iter()
                .filter(|e| e.lane == "a2a")
                .cloned()
                .collect();
            if entries.len() >= count {
                return entries;
            }
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    store
        .entries
        .lock()
        .iter()
        .filter(|e| e.lane == "a2a")
        .cloned()
        .collect()
}

async fn send_mtls_http1(
    addr: SocketAddr,
    client_tls: Arc<rustls::ClientConfig>,
    req: Request<Body>,
) -> (StatusCode, axum::http::HeaderMap, Vec<u8>) {
    let tcp = TcpStream::connect(addr).await.unwrap();
    let connector = TlsConnector::from(client_tls);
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
    let body = resp
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec();
    (status, headers, body)
}

#[tokio::test]
async fn discovery_rewrites_urls_via_apps_with_auth_for_host_tls_and_public_url() {
    init_crypto();
    let upstream = MockServer::start().await;
    let private_endpoint = format!("{}/private/internal/ghg", upstream.uri());

    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "ghg-emissions",
        &private_endpoint,
        Some("strict"),
    );

    let (gw, _) = build_gateway(None, GatewayMetrics::noop());
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), false, GatewayAuth::disabled());

    // 1. Dynamic Host header over HTTP -> http://gateway.acme.internal:8080/a2a/agents/ghg-emissions
    let catalog_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/.well-known/a2a-agent-catalog.json")
                .header(header::HOST, "gateway.acme.internal:8080")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(catalog_resp.status(), StatusCode::OK);
    let catalog_bytes = catalog_resp.into_body().collect().await.unwrap().to_bytes();
    let catalog_str = String::from_utf8_lossy(&catalog_bytes);
    assert!(
        !catalog_str.contains(&upstream.uri()),
        "private upstream URL leaked in catalog: {catalog_str}"
    );
    assert!(
        !catalog_str.contains("strict"),
        "internal policy leaked in catalog: {catalog_str}"
    );
    let catalog: Value = serde_json::from_slice(&catalog_bytes).unwrap();
    assert_eq!(
        catalog["agents"][0]["endpoint_url"],
        "http://gateway.acme.internal:8080/a2a/agents/ghg-emissions"
    );
    assert_eq!(
        catalog["agents"][0]["card_url"],
        "http://gateway.acme.internal:8080/a2a/agents/ghg-emissions/.well-known/agent-card.json"
    );

    let card_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/a2a/agents/ghg-emissions/.well-known/agent-card.json")
                .header(header::HOST, "gateway.acme.internal:8080")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(card_resp.status(), StatusCode::OK);
    let card_bytes = card_resp.into_body().collect().await.unwrap().to_bytes();
    let card: Value = serde_json::from_slice(&card_bytes).unwrap();
    assert_eq!(
        card["url"],
        "http://gateway.acme.internal:8080/a2a/agents/ghg-emissions"
    );

    let resolve_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/a2a/agents/ghg-emissions/resolve")
                .header(header::HOST, "gateway.acme.internal:8080")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resolve_resp.status(), StatusCode::OK);
    let resolve_bytes = resolve_resp.into_body().collect().await.unwrap().to_bytes();
    let resolved: Value = serde_json::from_slice(&resolve_bytes).unwrap();
    assert_eq!(
        resolved["endpoint_url"],
        "http://gateway.acme.internal:8080/a2a/agents/ghg-emissions"
    );
    assert_eq!(
        resolved["card_url"],
        "http://gateway.acme.internal:8080/a2a/agents/ghg-emissions/.well-known/agent-card.json"
    );
    assert_eq!(
        resolved["card"]["url"],
        "http://gateway.acme.internal:8080/a2a/agents/ghg-emissions"
    );

    // 2. Oneshot request carrying PeerSpiffeId(Some(_)) derives https:// automatically.
    let mut tls_req = Request::builder()
        .method("GET")
        .uri("/a2a/agents/ghg-emissions/resolve")
        .header(header::HOST, "gateway.acme.internal:8443")
        .body(Body::empty())
        .unwrap();
    tls_req.extensions_mut().insert(PeerSpiffeId(Some(
        SpiffeId::parse("spiffe://prod.synapse.local/ns/agents/sa/caller").unwrap(),
    )));
    let tls_resolve = app.oneshot(tls_req).await.unwrap();
    assert_eq!(tls_resolve.status(), StatusCode::OK);
    let tls_resolved: Value =
        serde_json::from_slice(&tls_resolve.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(
        tls_resolved["endpoint_url"],
        "https://gateway.acme.internal:8443/a2a/agents/ghg-emissions"
    );

    // 3. Explicit IdentitySettings::public_url overrides dynamic Host header.
    let auth_with_pub = GatewayAuth::from_settings(
        &IdentitySettings {
            mode: AuthMode::Disabled,
            public_url: Some("https://gw.acme.example/".into()),
            ..IdentitySettings::default()
        },
        GatewayMetrics::noop(),
    )
    .unwrap();
    let (pub_app, _) = apps_with_auth(gw, registry.clone(), false, auth_with_pub);
    let pub_resolve = pub_app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/a2a/agents/ghg-emissions/resolve")
                .header(header::HOST, "internal-pod:8080")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(pub_resolve.status(), StatusCode::OK);
    let pub_resolved: Value =
        serde_json::from_slice(&pub_resolve.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(
        pub_resolved["endpoint_url"],
        "https://gw.acme.example/a2a/agents/ghg-emissions"
    );

    // Internal registry retains the raw upstream endpoint URL for proxy dispatch.
    assert_eq!(
        registry.resolve("ghg-emissions").unwrap().endpoint_url,
        private_endpoint
    );
}

#[tokio::test]
async fn strict_mtls_dpop_unary_proxy_strips_spoofed_headers_stamps_identity_and_records_telemetry()
{
    init_crypto();
    let pki = TestSpiffePki::generate();
    let tmp = TempDir::new().unwrap();
    let gw_spiffe_dir = tmp.path().join("gateway");
    let caller_dir = tmp.path().join("caller");

    pki.write_spire_bundle_dir(
        &gw_spiffe_dir,
        "spiffe://prod.synapse.local/ns/synapse/sa/gateway",
    );
    pki.write_spire_bundle_dir(
        &caller_dir,
        "spiffe://prod.synapse.local/ns/agents/sa/caller",
    );

    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/private/a2a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": "rpc-1",
            "result": {
                "kind": "message",
                "role": "agent",
                "parts": [{ "kind": "text", "text": "Scope 1 emissions: 42.5 tCO2e" }]
            }
        })))
        .mount(&upstream)
        .await;

    let (metrics, exporter) = test_metrics();
    let (gw, store) = build_gateway(None, metrics.clone());
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "ghg-emissions",
        &format!("{}/private/a2a", upstream.uri()),
        None,
    );

    let settings = IdentitySettings {
        mode: AuthMode::Strict,
        spiffe_dir: Some(gw_spiffe_dir.to_string_lossy().into_owned()),
        spiffe_trust_domains: vec!["prod.synapse.local".into()],
        sts_ephemeral_key: true,
        sts_issuer: "https://sts.synapse.local".into(),
        sts_trusted_agents: vec!["spiffe://prod.synapse.local/*".into()],
        ..IdentitySettings::default()
    };
    let auth = GatewayAuth::from_settings(&settings, metrics).unwrap();
    let server_tls = build_tls_server_config(&settings).unwrap().unwrap();
    let (app, _) = apps_with_auth(gw, registry, false, auth);

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
    let server_task = tokio::spawn(async move {
        serve_tls_with_shutdown(listener, server_tls, app, async move {
            let _ = shutdown_rx.await;
        })
        .await
        .unwrap();
    });

    let caller_creds = SpiffeCredentials::from_dir(&caller_dir).unwrap();
    let caller_tls = Arc::new(
        caller_creds
            .client_tls_config(vec!["prod.synapse.local".into()])
            .unwrap(),
    );

    let host_header = format!("localhost:{}", addr.port());
    let rpc_body = json!({
        "jsonrpc": "2.0",
        "id": "rpc-1",
        "method": "message/send",
        "params": {
            "message": {
                "role": "user",
                "parts": [{ "kind": "text", "text": "Calculate Q1 Scope 1 emissions" }]
            }
        }
    })
    .to_string();

    // 1. Unauthenticated POST under Strict mode -> 401 with WWW-Authenticate: DPoP ...
    let (unauth_status, unauth_headers, _) = send_mtls_http1(
        addr,
        caller_tls.clone(),
        Request::builder()
            .method("POST")
            .uri("/a2a/agents/ghg-emissions")
            .header(header::HOST, &host_header)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(rpc_body.clone()))
            .unwrap(),
    )
    .await;
    assert_eq!(unauth_status, StatusCode::UNAUTHORIZED);
    let www = unauth_headers[header::WWW_AUTHENTICATE].to_str().unwrap();
    assert!(www.contains("DPoP"), "expected DPoP challenge, got: {www}");
    assert_eq!(upstream.received_requests().await.unwrap().len(), 0);

    // 2. Exchange mTLS SPIFFE SVID + DPoP proof at POST /oauth/token.
    let token_url = format!("https://{host_header}/oauth/token");
    let dpop_signer = DpopSigner::generate().unwrap();
    let token_proof = dpop_signer.sign_proof("POST", &token_url, None).unwrap();
    let (tok_status, _, tok_body) = send_mtls_http1(
        addr,
        caller_tls.clone(),
        Request::builder()
            .method("POST")
            .uri("/oauth/token")
            .header(header::HOST, &host_header)
            .header(header::CONTENT_TYPE, "application/json")
            .header("DPoP", token_proof)
            .body(Body::from(
                json!({
                    "grant_type": GRANT_TYPE_TOKEN_EXCHANGE,
                    "tenant": "acme",
                    "subject": "alice",
                    "scope": "a2a:invoke"
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await;
    assert_eq!(tok_status, StatusCode::OK);
    let tok_resp: TokenExchangeResponse = serde_json::from_slice(&tok_body).unwrap();
    let access_token = tok_resp.access_token;

    // Also verify real TLS socket discovery derives https:// URL!
    let resolve_url = format!("https://{host_header}/a2a/agents/ghg-emissions/resolve");
    let resolve_proof = dpop_signer
        .sign_proof("GET", &resolve_url, Some(&access_token))
        .unwrap();
    let (res_status, _, res_body) = send_mtls_http1(
        addr,
        caller_tls.clone(),
        Request::builder()
            .method("GET")
            .uri("/a2a/agents/ghg-emissions/resolve")
            .header(header::HOST, &host_header)
            .header(header::AUTHORIZATION, format!("DPoP {access_token}"))
            .header("DPoP", resolve_proof)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(res_status, StatusCode::OK);
    let res_json: Value = serde_json::from_slice(&res_body).unwrap();
    let proxied_url = format!("https://{host_header}/a2a/agents/ghg-emissions");
    assert_eq!(res_json["endpoint_url"], proxied_url);

    // 3. Invoke POST /a2a/agents/ghg-emissions with spoofed headers + DPoP credentials.
    let invoke_proof = dpop_signer
        .sign_proof("POST", &proxied_url, Some(&access_token))
        .unwrap();
    let (status, resp_headers, resp_body) = send_mtls_http1(
        addr,
        caller_tls,
        Request::builder()
            .method("POST")
            .uri("/a2a/agents/ghg-emissions")
            .header(header::HOST, &host_header)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "application/json")
            .header(header::AUTHORIZATION, format!("DPoP {access_token}"))
            .header("DPoP", invoke_proof)
            .header(header::COOKIE, "session=top-secret")
            .header("x-synapse-tenant", "attacker")
            .header("x-synapse-user", "spoof")
            .header("x-synapse-agent-id", "spiffe://evil/agent")
            .header("x-synapse-workspace", "ws-climate")
            .header("x-synapse-message", "msg-corr-42")
            .body(Body::from(rpc_body))
            .unwrap(),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(resp_headers["x-request-id"], "msg-corr-42");
    let parsed_resp: Value = serde_json::from_slice(&resp_body).unwrap();
    assert_eq!(
        parsed_resp["result"]["parts"][0]["text"],
        "Scope 1 emissions: 42.5 tCO2e"
    );

    // Inspect upstream wiremock request headers.
    let received = upstream.received_requests().await.unwrap();
    assert_eq!(received.len(), 1);
    let up_req = &received[0];
    assert!(up_req.headers.get("authorization").is_none());
    assert!(up_req.headers.get("dpop").is_none());
    assert!(up_req.headers.get("cookie").is_none());
    assert_eq!(up_req.headers["x-synapse-tenant"], "acme");
    assert_eq!(up_req.headers["x-synapse-user"], "alice");
    assert_eq!(
        up_req.headers["x-synapse-agent-id"],
        "spiffe://prod.synapse.local/ns/agents/sa/caller"
    );
    assert_eq!(up_req.headers["x-synapse-workspace"], "ws-climate");
    assert_eq!(up_req.headers["x-request-id"], "msg-corr-42");
    assert_eq!(up_req.headers["accept"], "application/json");

    // Verify Prometheus metrics and Ledger entry.
    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_a2a_requests_total{agent="ghg-emissions",method="message/send",mode="unary",outcome="ok"} 1"#
        }),
        "missing a2a_requests_total in:\n{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_a2a_request_duration_seconds_count{agent="ghg-emissions",method="message/send"} 1"#
        }),
        "missing a2a_request_duration_seconds_count in:\n{prom}"
    );

    let rows = wait_for_a2a_ledger_rows(&store, 1).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].provider, "a2a");
    assert_eq!(rows[0].model, "ghg-emissions");
    assert_eq!(rows[0].route, "a2a:ghg-emissions");
    assert_eq!(rows[0].lane, "a2a");
    assert_eq!(rows[0].op, "a2a_call");
    assert_eq!(rows[0].status, "ok");
    assert_eq!(rows[0].tenant, "acme");
    assert_eq!(rows[0].user.as_deref(), Some("alice"));
    assert_eq!(rows[0].workspace.as_deref(), Some("ws-climate"));
    assert_eq!(rows[0].request_id, "msg-corr-42");

    let _ = shutdown_tx.send(());
    let _ = server_task.await;
}

#[tokio::test]
async fn input_guardrails_mask_secrets_block_before_upstream_and_skip_tasks_get() {
    init_crypto();
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/a2a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "task-1", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

    let guardrails_toml = r#"
        [guardrails.a2a_in]
        scanners = [
            { type = "secrets", action = "mask" },
            { type = "ban_substrings", substrings = ["DROP DATABASE"] }
        ]
    "#;
    let (metrics, exporter) = test_metrics();
    let (gw, store) = build_gateway(Some(guardrails_toml), metrics);
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "sql-helper",
        &format!("{}/a2a", upstream.uri()),
        Some("a2a_in"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    // 1. Secret mask rewrites params.message.parts[0].text before reaching upstream.
    let mask_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/sql-helper")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "mask-1",
                        "method": "message/send",
                        "params": {
                            "message": {
                                "role": "user",
                                "parts": [{ "kind": "text", "text": format!("Use token {GITHUB_PAT} please") }]
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mask_resp.status(), StatusCode::OK);
    assert_eq!(mask_resp.headers()["x-synapse-guard"], "masked");

    let received = upstream.received_requests().await.unwrap();
    assert_eq!(received.len(), 1);
    let forwarded: Value = serde_json::from_slice(&received[0].body).unwrap();
    assert_eq!(
        forwarded["params"]["message"]["parts"][0]["text"],
        "Use token [REDACTED:secrets] please"
    );

    // 2. Blocking input stops BEFORE touching upstream and returns 400 JSON-RPC -32001.
    let block_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/sql-helper")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "req-block-99",
                        "method": "message/send",
                        "params": {
                            "message": {
                                "role": "user",
                                "parts": [{ "kind": "text", "text": "Now DROP DATABASE production" }]
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(block_resp.status(), StatusCode::BAD_REQUEST);
    assert_eq!(block_resp.headers()["x-synapse-guard"], "blocked");
    assert!(block_resp.headers().contains_key("x-request-id"));
    let block_json: Value =
        serde_json::from_slice(&block_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(block_json["jsonrpc"], "2.0");
    assert_eq!(block_json["id"], "req-block-99");
    assert_eq!(block_json["error"]["code"], -32001);
    assert_eq!(
        block_json["error"]["message"],
        "Request blocked by content policy 'a2a_in'"
    );
    assert_eq!(
        block_json["error"]["data"]["type"],
        "content_policy_violation"
    );
    assert_eq!(block_json["error"]["data"]["policy"], "a2a_in");
    assert_eq!(
        block_json["error"]["data"]["scanners"],
        json!(["ban_substrings"])
    );
    // Upstream must NOT have received the blocked request!
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);

    // 3. tasks/get skips input scanning even when params contain a banned substring.
    let get_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/sql-helper")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "get-1",
                        "method": "tasks/get",
                        "params": {
                            "id": "task-1",
                            "filter": "DROP DATABASE"
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    assert_eq!(upstream.received_requests().await.unwrap().len(), 2);

    let rows = wait_for_a2a_ledger_rows(&store, 3).await;
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].status, "ok");
    assert_eq!(rows[1].status, "blocked");
    assert_eq!(rows[2].status, "ok");

    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_a2a_requests_total{agent="sql-helper",method="message/send",mode="unary",outcome="blocked"} 1"#
        }),
        "{prom}"
    );
}

#[tokio::test]
async fn output_guardrails_unary_masks_and_blocks_artifacts() {
    init_crypto();
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/mask-agent"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 7,
            "result": {
                "id": "task-7",
                "artifacts": [{
                    "parts": [{ "kind": "text", "text": format!("Generated credential: {GITHUB_PAT}") }]
                }]
            }
        })))
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(path("/block-agent"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": "out-blk-1",
            "result": {
                "id": "task-8",
                "artifacts": [{
                    "parts": [{ "kind": "text", "text": "CONFIDENTIAL_EXFIL_PAYLOAD" }]
                }]
            }
        })))
        .mount(&upstream)
        .await;

    let guardrails_toml = r#"
        [guardrails.out_mask]
        scanners = []
        output_scanners = [{ type = "secrets", action = "mask" }]

        [guardrails.out_block]
        scanners = []
        output_scanners = [{ type = "ban_substrings", substrings = ["CONFIDENTIAL_EXFIL_PAYLOAD"] }]
    "#;
    let (metrics, exporter) = test_metrics();
    let (gw, store) = build_gateway(Some(guardrails_toml), metrics);
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "mask-agent",
        &format!("{}/mask-agent", upstream.uri()),
        Some("out_mask"),
    );
    register_test_agent(
        &registry,
        "block-agent",
        &format!("{}/block-agent", upstream.uri()),
        Some("out_block"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    // 1. Unary output mask
    let mask_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/mask-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 7,
                        "method": "message/send",
                        "params": { "message": { "role": "user", "parts": [{ "text": "go" }] } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mask_resp.status(), StatusCode::OK);
    assert_eq!(mask_resp.headers()["x-synapse-guard"], "masked");
    let mask_json: Value =
        serde_json::from_slice(&mask_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(
        mask_json["result"]["artifacts"][0]["parts"][0]["text"],
        "Generated credential: [REDACTED:secrets]"
    );

    // 2. Unary output block -> HTTP 200 OK with x-synapse-guard: blocked and JSON-RPC -32001
    let block_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/block-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "out-blk-1",
                        "method": "message/send",
                        "params": { "message": { "role": "user", "parts": [{ "text": "go" }] } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(block_resp.status(), StatusCode::OK);
    assert_eq!(block_resp.headers()["x-synapse-guard"], "blocked");
    let block_json: Value =
        serde_json::from_slice(&block_resp.into_body().collect().await.unwrap().to_bytes())
            .unwrap();
    assert_eq!(block_json["id"], "out-blk-1");
    assert_eq!(block_json["error"]["code"], -32001);
    assert_eq!(
        block_json["error"]["message"],
        "Response blocked by content policy 'out_block'"
    );

    let rows = wait_for_a2a_ledger_rows(&store, 2).await;
    assert_eq!(rows[0].status, "ok");
    assert_eq!(rows[1].status, "blocked");

    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_guard_scans_total{direction="output",lane="a2a",outcome="masked",policy="out_mask"} 1"#
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_guard_scans_total{direction="output",lane="a2a",outcome="block",policy="out_block"} 1"#
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_a2a_requests_total{agent="block-agent",method="message/send",mode="unary",outcome="blocked"} 1"#
        }),
        "{prom}"
    );
}

#[tokio::test]
async fn output_guardrails_sse_masks_mixed_crlf_lf_split_utf8_and_terminates_on_block() {
    init_crypto();

    // Custom upstream Axum server so we can stream multi-chunk SSE splitting multi-byte UTF-8
    // across TCP chunks and exercising both \r\n\r\n and \n\n frame delimiters!
    let sse_router = Router::new()
        .route(
            "/sse-mask",
            post(|| async {
                let frame1 = format!(
                    "event: status\r\nid: 1\r\ndata: {}\r\n\r\n",
                    json!({
                        "jsonrpc": "2.0",
                        "id": 99,
                        "result": {
                            "status": {
                                "state": "working",
                                "message": {
                                    "role": "agent",
                                    "parts": [{ "text": "Calculando 🌍 emisiones" }]
                                }
                            }
                        }
                    })
                );
                let frame2 = format!(
                    "event: artifact\nid: 2\ndata: {}\n\n",
                    json!({
                        "jsonrpc": "2.0",
                        "id": 99,
                        "result": {
                            "artifact": {
                                "parts": [{ "text": format!("key={GITHUB_PAT} ok") }]
                            }
                        }
                    })
                );
                let mut combined = Vec::new();
                combined.extend_from_slice(frame1.as_bytes());
                combined.extend_from_slice(frame2.as_bytes());

                // Split right in the middle of the 4-byte UTF-8 '🌍' (0xF0 0x9F 0x8C 0x8D)!
                let globe_pos = combined
                    .windows(4)
                    .position(|w| w == "🌍".as_bytes())
                    .expect("globe emoji in frame1");
                let chunk1 = Bytes::copy_from_slice(&combined[..globe_pos + 2]);
                let chunk2 = Bytes::copy_from_slice(&combined[globe_pos + 2..]);
                let stream =
                    futures::stream::iter(vec![Ok::<_, std::convert::Infallible>(chunk1), Ok(chunk2)]);
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream; charset=utf-8")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }),
        )
        .route(
            "/sse-block",
            post(|| async {
                let f1 = format!(
                    "data: {}\n\n",
                    json!({
                        "jsonrpc": "2.0",
                        "id": 101,
                        "result": { "artifact": { "parts": [{ "text": "safe chunk 1" }] } }
                    })
                );
                let f2 = format!(
                    "data: {}\r\n\r\n",
                    json!({
                        "jsonrpc": "2.0",
                        "id": 101,
                        "result": { "artifact": { "parts": [{ "text": "FORBIDDEN_SSE_LEAK" }] } }
                    })
                );
                let f3 = format!(
                    "data: {}\n\n",
                    json!({
                        "jsonrpc": "2.0",
                        "id": 101,
                        "result": { "artifact": { "parts": [{ "text": "AFTER_BLOCK_NEVER_SEEN" }] } }
                    })
                );
                let stream = futures::stream::iter(vec![
                    Ok::<_, std::convert::Infallible>(Bytes::from(f1)),
                    Ok(Bytes::from(f2)),
                    Ok(Bytes::from(f3)),
                ]);
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }),
        );

    let up_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = up_listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(up_listener, sse_router).await.unwrap();
    });

    let guardrails_toml = r#"
        [guardrails.sse_policy]
        scanners = []
        output_scanners = [
            { type = "secrets", action = "mask" },
            { type = "ban_substrings", substrings = ["FORBIDDEN_SSE_LEAK"] }
        ]
    "#;
    let (metrics, exporter) = test_metrics();
    let (gw, store) = build_gateway(Some(guardrails_toml), metrics);
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "sse-mask-agent",
        &format!("http://{up_addr}/sse-mask"),
        Some("sse_policy"),
    );
    register_test_agent(
        &registry,
        "sse-block-agent",
        &format!("http://{up_addr}/sse-block"),
        Some("sse_policy"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    // 1. Stream with split UTF-8 + \r\n\r\n + \n\n + masked secret
    let mask_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/sse-mask-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 99,
                        "method": "message/stream",
                        "params": { "message": { "role": "user", "parts": [{ "text": "stream it" }] } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mask_resp.status(), StatusCode::OK);
    assert_eq!(
        mask_resp.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    assert_eq!(mask_resp.headers()[header::CACHE_CONTROL], "no-cache");
    let mask_stream_bytes = mask_resp.into_body().collect().await.unwrap().to_bytes();
    let mask_stream_text = std::str::from_utf8(&mask_stream_bytes).unwrap();
    assert!(
        mask_stream_text.contains("Calculando 🌍 emisiones"),
        "{mask_stream_text}"
    );
    assert!(
        mask_stream_text.contains("event: artifact\nid: 2\n"),
        "{mask_stream_text}"
    );
    assert!(
        mask_stream_text.contains("key=[REDACTED:secrets] ok"),
        "{mask_stream_text}"
    );
    assert!(!mask_stream_text.contains(GITHUB_PAT), "{mask_stream_text}");

    // 2. Stream with blocking frame emits terminal -32001 SSE event and closes immediately!
    let block_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/sse-block-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 101,
                        "method": "message/stream",
                        "params": { "message": { "role": "user", "parts": [{ "text": "stream it" }] } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(block_resp.status(), StatusCode::OK);
    let block_stream_bytes = block_resp.into_body().collect().await.unwrap().to_bytes();
    let block_stream_text = std::str::from_utf8(&block_stream_bytes).unwrap();
    assert!(
        block_stream_text.contains("safe chunk 1"),
        "{block_stream_text}"
    );
    assert!(
        !block_stream_text.contains("FORBIDDEN_SSE_LEAK"),
        "{block_stream_text}"
    );
    assert!(
        !block_stream_text.contains("AFTER_BLOCK_NEVER_SEEN"),
        "{block_stream_text}"
    );
    assert!(
        block_stream_text.contains(r#""code":-32001"#),
        "{block_stream_text}"
    );
    assert!(
        block_stream_text.contains("Response blocked by content policy 'sse_policy'"),
        "{block_stream_text}"
    );

    let rows = wait_for_a2a_ledger_rows(&store, 2).await;
    assert_eq!(rows[0].status, "ok");
    assert_eq!(rows[1].status, "blocked");

    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_guard_scans_total{direction="output",lane="a2a",outcome="masked",policy="sse_policy"} 1"#
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_guard_scans_total{direction="output",lane="a2a",outcome="block",policy="sse_policy"} 1"#
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_a2a_requests_total{agent="sse-mask-agent",method="message/stream",mode="stream",outcome="ok"} 1"#
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_a2a_requests_total{agent="sse-block-agent",method="message/stream",mode="stream",outcome="blocked"} 1"#
        }),
        "{prom}"
    );
}

#[tokio::test]
async fn jsonrpc_envelope_validation_unknown_agent_rpc_error_and_upstream_failures() {
    init_crypto();
    let upstream = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/rpc-err"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 5,
            "error": { "code": -32601, "message": "Method not found" }
        })))
        .mount(&upstream)
        .await;
    Mock::given(method("POST"))
        .and(path("/http-500"))
        .respond_with(ResponseTemplate::new(500).set_body_string("internal boom"))
        .mount(&upstream)
        .await;

    let (metrics, exporter) = test_metrics();
    let (gw, store) = build_gateway(None, metrics);
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "rpc-err-agent",
        &format!("{}/rpc-err", upstream.uri()),
        None,
    );
    register_test_agent(
        &registry,
        "http-500-agent",
        &format!("{}/http-500", upstream.uri()),
        None,
    );
    // Reserve a closed ephemeral port so connecting is guaranteed ECONNREFUSED.
    let dead_port = {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    register_test_agent(
        &registry,
        "dead-agent",
        &format!("http://127.0.0.1:{dead_port}/a2a"),
        None,
    );

    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    // 1. Invalid agent ID -> 400 -32600
    let bad_id = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/bad%20id")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"message/send"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_id.status(), StatusCode::BAD_REQUEST);
    let bad_id_json: Value =
        serde_json::from_slice(&bad_id.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(bad_id_json["error"]["code"], -32600);

    // 2. Unknown agent -> 404 -32004
    let missing = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/unknown-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":1,"method":"message/send"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let missing_json: Value =
        serde_json::from_slice(&missing.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(missing_json["error"]["code"], -32004);

    // 3. Malformed JSON -> 400 -32700
    let malformed = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/rpc-err-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from("{not-valid-json"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);
    let malformed_json: Value =
        serde_json::from_slice(&malformed.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(malformed_json["error"]["code"], -32700);

    // 4. Batch JSON-RPC array -> 400 -32600
    let batch = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/rpc-err-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"[{"jsonrpc":"2.0","id":1,"method":"message/send"}]"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(batch.status(), StatusCode::BAD_REQUEST);
    let batch_json: Value =
        serde_json::from_slice(&batch.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(batch_json["error"]["code"], -32600);

    // 5. Unknown top-level key -> 400 -32600 preserving id
    let extra_key = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/rpc-err-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":"keep-me","method":"message/send","smuggled":"payload"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(extra_key.status(), StatusCode::BAD_REQUEST);
    let extra_json: Value =
        serde_json::from_slice(&extra_key.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(extra_json["id"], "keep-me");
    assert_eq!(extra_json["error"]["code"], -32600);

    // 5b. Invalid id (bool) and invalid params (primitive string) -> 400 -32600; >16 MiB -> 413 -32600
    for bad_payload in [
        r#"{"jsonrpc":"2.0","id":true,"method":"message/send"}"#,
        r#"{"jsonrpc":"2.0","id":1,"method":"message/send","params":"not-an-object"}"#,
    ] {
        let bad_env = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/a2a/agents/rpc-err-agent")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(bad_payload))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(bad_env.status(), StatusCode::BAD_REQUEST);
        let bad_env_json: Value =
            serde_json::from_slice(&bad_env.into_body().collect().await.unwrap().to_bytes())
                .unwrap();
        assert_eq!(bad_env_json["error"]["code"], -32600);
    }

    let oversized = vec![b' '; 16 * 1024 * 1024 + 64];
    let too_large = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/rpc-err-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(oversized))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(too_large.status(), StatusCode::PAYLOAD_TOO_LARGE);
    let too_large_json: Value =
        serde_json::from_slice(&too_large.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(too_large_json["error"]["code"], -32600);

    // 6. Upstream JSON-RPC error -> 200 OK, outcome="rpc_error", ledger status="error"
    let rpc_err_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/rpc-err-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":5,"method":"custom/unknown"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rpc_err_resp.status(), StatusCode::OK);

    // 7. Upstream HTTP 500 -> 500 preserved, outcome="upstream_error", ledger status="error"
    let http_500_resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/http-500-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":6,"method":"message/send"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http_500_resp.status(), StatusCode::INTERNAL_SERVER_ERROR);

    // 8. Unreachable upstream -> 502 -32003, outcome="upstream_error", ledger status="error"
    let dead_resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/dead-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    r#"{"jsonrpc":"2.0","id":7,"method":"message/send"}"#,
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dead_resp.status(), StatusCode::BAD_GATEWAY);
    let dead_json: Value =
        serde_json::from_slice(&dead_resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(dead_json["error"]["code"], -32003);

    let rows = wait_for_a2a_ledger_rows(&store, 3).await;
    assert_eq!(rows.len(), 3);
    assert!(rows.iter().all(|r| r.status == "error"));

    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_a2a_requests_total{agent="rpc-err-agent",method="custom/unknown",mode="unary",outcome="rpc_error"} 1"#
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_a2a_requests_total{agent="http-500-agent",method="message/send",mode="unary",outcome="upstream_error"} 1"#
        }),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_a2a_requests_total{agent="dead-agent",method="message/send",mode="unary",outcome="upstream_error"} 1"#
        }),
        "{prom}"
    );
}

#[tokio::test]
async fn guard_unavailable_returns_503_jsonrpc_32002() {
    init_crypto();
    let jev_mock = MockServer::start().await;
    Mock::given(method("POST"))
        .respond_with(ResponseTemplate::new(503).set_body_string("jev down"))
        .mount(&jev_mock)
        .await;
    let upstream = MockServer::start().await;

    let routes = RouteTable::from_toml_str(
        r#"[routes."guard-classifier"]
           legs = [{ provider = "typesafe", model = "jev-latest" }]"#,
    )
    .unwrap();
    let env = HashMap::from([("TYPESAFE_API_KEY".to_string(), "sk-test".to_string())]);
    let catalog =
        Catalog::build(&env, &routes.referenced_providers(), Duration::from_secs(5)).unwrap();
    let (metrics, exporter) = test_metrics();
    let store = Arc::new(InMemoryLedger::default());
    let ledger = LedgerHandle::spawn_with_metrics(
        store.clone() as Arc<dyn LedgerStore>,
        64,
        metrics.clone(),
    );
    let guardrails = GuardrailsConfig::from_toml_str(
        r#"
        [guardrails.strict_clf]
        scanners = []
        [guardrails.strict_clf.classifier]
        route = "guard-classifier"
        on_error = "block"
        [guardrails.strict_clf.classifier.questions.q]
        instructions = "Is this unsafe?"
        threshold = 0.8
        "#,
    )
    .unwrap();
    let gw = Arc::new(
        Gateway::builder()
            .routes(routes)
            .catalog(catalog)
            .pricing(PricingTable::default())
            .ledger(ledger)
            .jev_native(Some(synapse::jev_native::JevNativeProvider::new(
                "sk-test".into(),
                Some(jev_mock.uri()),
                Duration::from_secs(2),
            )))
            .guardrails(guardrails)
            .metrics(metrics)
            .build()
            .unwrap(),
    );

    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "clf-agent",
        &format!("{}/a2a", upstream.uri()),
        Some("strict_clf"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/clf-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "clf-req-1",
                        "method": "message/send",
                        "params": { "message": { "role": "user", "parts": [{ "text": "hello" }] } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body_json: Value =
        serde_json::from_slice(&resp.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body_json["id"], "clf-req-1");
    assert_eq!(body_json["error"]["code"], -32002);
    assert_eq!(
        body_json["error"]["message"],
        "Guardrail policy 'strict_clf' unavailable"
    );
    assert_eq!(upstream.received_requests().await.unwrap().len(), 0);

    let rows = wait_for_a2a_ledger_rows(&store, 1).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].status, "error");

    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l == r#"synapse_a2a_requests_total{agent="clf-agent",method="message/send",mode="unary",outcome="blocked"} 1"#
        }),
        "{prom}"
    );
}
