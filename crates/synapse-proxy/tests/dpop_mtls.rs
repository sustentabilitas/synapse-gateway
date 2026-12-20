//! End-to-end integration tests for outbound SPIFFE X.509-SVID mTLS +
//! automatic RFC 8693 OAuth 2.0 Token Exchange + RFC 9449 DPoP proof signing
//! against a real in-process `synapse-gateway` running in `AuthMode::Strict`.

use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::AtomicBool;
use std::sync::Arc;
use std::time::Duration;

use prometheus::{Encoder, Registry, TextEncoder};
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, ExtendedKeyUsagePurpose,
    Ia5String, IsCa, KeyPair, KeyUsagePurpose, SanType,
};
use serde_json::{json, Value};
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use sqlx::Row;
use synapse::auth::{build_tls_server_config, serve_tls_with_shutdown, GatewayAuth};
use synapse::config::{AuthMode, IdentitySettings};
use synapse::gateway::Gateway;
use synapse::ledger::sqlite::SqliteLedger;
use synapse::ledger::{LedgerHandle, LedgerStore};
use synapse::pricing::PricingTable;
use synapse::providers::Catalog;
use synapse::routing::table::RouteTable;
use synapse::server::router_with_auth;
use synapse::telemetry::GatewayMetrics;
use synapse_proxy::admin::admin_router;
use synapse_proxy::config::Config;
use synapse_proxy::http_client::build_http_client_with_tls;
use synapse_proxy::metrics::{metrics_router, Metrics};
use synapse_proxy::proxy::AppState;
use synapse_proxy::{build_router, build_router_from_config, ProxyBuilder, SpiffeWatcherGuard};
use tempfile::TempDir;
use tokio::sync::oneshot;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

fn init_crypto() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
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

    /// Mint a pure URI-SAN X.509-SVID (no DNS SANs) in SPIRE layout (`svid.pem`, `key.pem`, `bundle.pem`).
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

async fn start_mock_llm(assistant_text: &str) -> MockServer {
    let mock = MockServer::start().await;
    let sse = format!(
        "data: {{\"choices\":[{{\"delta\":{{\"content\":\"{assistant_text}\"}}}}]}}\n\n\
         data: {{\"choices\":[{{\"delta\":{{}},\"finish_reason\":\"stop\"}}],\"usage\":{{\"prompt_tokens\":4,\"completion_tokens\":3,\"total_tokens\":7}}}}\n\n\
         data: [DONE]\n\n"
    );
    Mock::given(method("POST"))
        .and(path("/v1/chat/completions"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_string(sse),
        )
        .mount(&mock)
        .await;
    mock
}

async fn build_strict_gateway_with_sqlite(
    mock_uri: &str,
    sqlite_dsn: &str,
    gw_svid_dir: &Path,
    trust_domain: &str,
    trusted_agents: Vec<String>,
) -> (
    axum::Router,
    synapse::auth::TlsServerMaterial,
    Arc<GatewayAuth>,
) {
    let routes = RouteTable::from_toml_str(
        r#"[routes."fast"]
           legs = [{ provider = "qwen", model = "qwen-max" }]"#,
    )
    .unwrap();
    let env = HashMap::from([
        (
            "DASHSCOPE_API_KEY".to_string(),
            "sk-upstream-test".to_string(),
        ),
        ("DASHSCOPE_BASE_URL".to_string(), format!("{mock_uri}/v1")),
    ]);
    let catalog =
        Catalog::build(&env, &routes.referenced_providers(), Duration::from_secs(5)).unwrap();

    let sqlite_store = Arc::new(SqliteLedger::connect(sqlite_dsn).await.unwrap());
    let ledger = LedgerHandle::spawn(sqlite_store as Arc<dyn LedgerStore>, 64);
    let gw = Arc::new(
        Gateway::builder()
            .routes(routes)
            .catalog(catalog)
            .pricing(PricingTable::default())
            .ledger(ledger)
            .default_tenant("unattributed")
            .metrics(GatewayMetrics::noop())
            .build()
            .unwrap(),
    );

    let settings = IdentitySettings {
        mode: AuthMode::Strict,
        spiffe_dir: Some(gw_svid_dir.display().to_string()),
        spiffe_trust_domains: vec![trust_domain.to_string()],
        sts_ephemeral_key: true,
        sts_issuer: "https://sts.acme.internal".to_string(),
        sts_trusted_agents: trusted_agents,
        ..IdentitySettings::default()
    };
    let tls_material = build_tls_server_config(&settings)
        .unwrap()
        .expect("SPIFFE TLS material");
    let auth = GatewayAuth::from_settings(&settings, GatewayMetrics::noop()).unwrap();
    let app = router_with_auth(gw, auth.clone());
    (app, tls_material, Arc::new(auth))
}

async fn wait_for_sqlite_rows(
    sqlite_dsn: &str,
    expected_count: usize,
) -> Vec<(String, Option<String>)> {
    let opts: SqliteConnectOptions = sqlite_dsn.parse().unwrap();
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect_with(opts)
        .await
        .unwrap();

    for _ in 0..400 {
        let rows = sqlx::query("SELECT tenant, user_id FROM usage_events ORDER BY id ASC")
            .fetch_all(&pool)
            .await
            .unwrap();
        if rows.len() >= expected_count {
            let mapped = rows
                .into_iter()
                .map(|r| {
                    (
                        r.get::<String, _>("tenant"),
                        r.get::<Option<String>, _>("user_id"),
                    )
                })
                .collect();
            pool.close().await;
            return mapped;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let rows = sqlx::query("SELECT tenant, user_id FROM usage_events ORDER BY id ASC")
        .fetch_all(&pool)
        .await
        .unwrap();
    pool.close().await;
    rows.into_iter()
        .map(|r| {
            (
                r.get::<String, _>("tenant"),
                r.get::<Option<String>, _>("user_id"),
            )
        })
        .collect()
}

fn scrape_registry(registry: &Registry) -> String {
    let mut buf = Vec::new();
    TextEncoder::new()
        .encode(&registry.gather(), &mut buf)
        .unwrap();
    String::from_utf8(buf).unwrap()
}

fn token_exchange_count(metrics_text: &str, outcome: &str) -> u64 {
    let outcome_label = format!(r#"outcome="{outcome}""#);
    metrics_text
        .lines()
        .filter(|line| {
            line.starts_with("synapse_proxy_token_exchanges_total") && line.contains(&outcome_label)
        })
        .find_map(|line| line.split_whitespace().last()?.parse().ok())
        .unwrap_or(0)
}

#[tokio::test]
async fn proxy_spiffe_mtls_dpop_token_exchange_and_context_rebind_e2e() {
    init_crypto();

    // 1. Mint SPIFFE CA (`acme.internal`), gateway server SVID, and proxy client SVID (pure URI SANs).
    let tmp = TempDir::new().unwrap();
    let pki = TestSpiffeCa::generate("acme.internal");
    let gw_svid_dir = tmp.path().join("gw-svid");
    let proxy_svid_dir = tmp.path().join("proxy-svid");
    pki.write_svid_dir(&gw_svid_dir, "spiffe://acme.internal/ns/synapse/sa/gateway");
    pki.write_svid_dir(&proxy_svid_dir, "spiffe://acme.internal/ns/agents/sa/codex");

    // 2. Start upstream mock LLM + real Strict-mode synapse-gateway over SPIFFE mTLS.
    let upstream_llm = start_mock_llm("hello from strict gateway").await;
    let db_path = tmp.path().join("gateway-ledger.db");
    let sqlite_dsn = format!("sqlite://{}?mode=rwc", db_path.display());

    let (gw_app, gw_tls, _gw_auth) = build_strict_gateway_with_sqlite(
        &upstream_llm.uri(),
        &sqlite_dsn,
        &gw_svid_dir,
        "acme.internal",
        vec!["spiffe://acme.internal/ns/agents/sa/codex".to_string()],
    )
    .await;

    let gw_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_port = gw_listener.local_addr().unwrap().port();
    let (gw_shutdown_tx, gw_shutdown_rx) = oneshot::channel::<()>();
    let gw_task = tokio::spawn(async move {
        serve_tls_with_shutdown(gw_listener, gw_tls, gw_app, async {
            let _ = gw_shutdown_rx.await;
        })
        .await
        .unwrap();
    });

    // 3. Configure and start synapse-proxy (plain HTTP data + admin + metrics listeners).
    let proxy_toml = format!(
        r#"
        [context]
        static = {{ tenant = "acme", user = "alice" }}

        [identity.spiffe]
        dir = "{proxy_dir}"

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
        "#,
        proxy_dir = proxy_svid_dir.display(),
    );
    let proxy_cfg = Config::from_toml_str(&proxy_toml).unwrap();
    let built = ProxyBuilder::from_config(proxy_cfg).build().unwrap();
    let spiffe_watcher = SpiffeWatcherGuard::spawn(built.spiffe.as_ref());
    assert!(spiffe_watcher.is_some());
    let (metrics, registry) = Metrics::new().unwrap();
    let outbound_client = build_http_client_with_tls(built.client_tls).unwrap();

    let state = AppState {
        routes: Arc::new(built.routes),
        context: built.context.clone(),
        client: outbound_client,
        shutting_down: Arc::new(AtomicBool::new(false)),
        metrics: Arc::new(metrics),
        dpop: built.dpop,
        spiffe_watcher,
        tracer: synapse_proxy::tracing_otel::ProxyTracer::noop(),
        access_log: built.access_log,
    };

    let data_app = build_router(state);
    let admin_app = admin_router(built.context.clone());
    let metrics_app = metrics_router(registry.clone());

    let data_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let admin_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let metrics_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();

    let proxy_addr = data_listener.local_addr().unwrap();
    let admin_addr = admin_listener.local_addr().unwrap();
    let metrics_addr = metrics_listener.local_addr().unwrap();

    let data_task = tokio::spawn(async move {
        let _ = axum::serve(data_listener, data_app).await;
    });
    let admin_task = tokio::spawn(async move {
        let _ = axum::serve(admin_listener, admin_app).await;
    });
    let metrics_task = tokio::spawn(async move {
        let _ = axum::serve(metrics_listener, metrics_app).await;
    });

    // 4. Plain HTTP client simulating an unmodified OpenAI SDK inside an untrusted sandbox.
    let sandbox_http = reqwest::Client::new();
    let chat_body = json!({
        "model": "fast",
        "messages": [{"role": "user", "content": "ping"}]
    });

    for attempt in 1..=2 {
        let resp = sandbox_http
            .post(format!("http://{proxy_addr}/v1/chat/completions"))
            .header("authorization", "Bearer sk-untrusted-sandbox-key")
            .header("dpop", "garbage")
            .header("x-synapse-tenant", "victim-corp")
            .header("x-synapse-user", "spoofed-eve")
            .json(&chat_body)
            .send()
            .await
            .unwrap();

        assert_eq!(
            resp.status(),
            reqwest::StatusCode::OK,
            "request {attempt} failed"
        );
        let body_json: Value = resp.json().await.unwrap();
        assert_eq!(
            body_json["choices"][0]["message"]["content"],
            "hello from strict gateway"
        );
    }

    // Verify SQLite ledger recorded 2 rows attributed to ("acme", "alice") — never "victim-corp".
    let rows = wait_for_sqlite_rows(&sqlite_dsn, 2).await;
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0], ("acme".to_string(), Some("alice".to_string())));
    assert_eq!(rows[1], ("acme".to_string(), Some("alice".to_string())));

    // Verify token cache reuse: 2 chat requests used 1 token exchange while minting fresh DPoP proofs.
    let metrics_text = sandbox_http
        .get(format!("http://{metrics_addr}/metrics"))
        .send()
        .await
        .unwrap()
        .text()
        .await
        .unwrap();
    assert_eq!(
        token_exchange_count(&metrics_text, "ok"),
        1,
        "expected exactly 1 token exchange across 2 requests:\n{metrics_text}"
    );
    assert_eq!(token_exchange_count(&metrics_text, "error"), 0);

    // 5. Push a dynamic context overlay via POST /internal/bind for ("beta", "bob").
    let bind_resp = sandbox_http
        .post(format!("http://{admin_addr}/internal/bind"))
        .json(&json!({
            "values": {
                "tenant": "beta",
                "user": "bob"
            }
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(bind_resp.status(), reqwest::StatusCode::NO_CONTENT);

    let rebound_resp = sandbox_http
        .post(format!("http://{proxy_addr}/v1/chat/completions"))
        .header("authorization", "Bearer sk-untrusted-sandbox-key")
        .header("dpop", "garbage")
        .header("x-synapse-tenant", "victim-corp")
        .json(&chat_body)
        .send()
        .await
        .unwrap();
    assert_eq!(rebound_resp.status(), reqwest::StatusCode::OK);
    let rebound_json: Value = rebound_resp.json().await.unwrap();
    assert_eq!(
        rebound_json["choices"][0]["message"]["content"],
        "hello from strict gateway"
    );

    // Verify a second distinct token was exchanged for ("beta", "bob") and recorded in SQLite.
    let metrics_after = scrape_registry(&registry);
    assert_eq!(
        token_exchange_count(&metrics_after, "ok"),
        2,
        "expected 2 token exchanges after context rebind:\n{metrics_after}"
    );

    let rows_after = wait_for_sqlite_rows(&sqlite_dsn, 3).await;
    assert_eq!(rows_after.len(), 3);
    assert_eq!(rows_after[2], ("beta".to_string(), Some("bob".to_string())));

    data_task.abort();
    admin_task.abort();
    metrics_task.abort();
    let _ = gw_shutdown_tx.send(());
    gw_task.await.unwrap();
}

#[tokio::test]
async fn build_router_from_config_works_with_spiffe_and_dpop_and_recovers_after_gateway_key_rotation(
) {
    init_crypto();

    let tmp = TempDir::new().unwrap();
    let pki = TestSpiffeCa::generate("acme.internal");
    let gw_svid_dir = tmp.path().join("gw-svid");
    let proxy_svid_dir = tmp.path().join("proxy-svid");
    pki.write_svid_dir(&gw_svid_dir, "spiffe://acme.internal/ns/synapse/sa/gateway");
    pki.write_svid_dir(&proxy_svid_dir, "spiffe://acme.internal/ns/agents/sa/codex");

    let upstream_llm = start_mock_llm("rotated-ok").await;
    let db_path = tmp.path().join("rotation-ledger.db");
    let sqlite_dsn = format!("sqlite://{}?mode=rwc", db_path.display());

    // Boot gateway 1 using HTTP/1.1 ALPN so closed idle sockets are deterministically
    // discarded on checkout with zero pooled-H2 race window.
    let (gw_app_1, mut gw_tls_1, _) = build_strict_gateway_with_sqlite(
        &upstream_llm.uri(),
        &sqlite_dsn,
        &gw_svid_dir,
        "acme.internal",
        vec!["spiffe://acme.internal/*".to_string()],
    )
    .await;
    {
        let mut sc1 = (*gw_tls_1.tls_config).clone();
        sc1.alpn_protocols = vec![b"http/1.1".to_vec()];
        gw_tls_1.tls_config = Arc::new(sc1);
    }
    let gw_listener_1 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr_1 = gw_listener_1.local_addr().unwrap();
    let (gw_stop_tx_1, gw_stop_rx_1) = oneshot::channel::<()>();
    let gw_task_1 = tokio::spawn(async move {
        serve_tls_with_shutdown(gw_listener_1, gw_tls_1, gw_app_1, async {
            let _ = gw_stop_rx_1.await;
        })
        .await
        .unwrap();
    });

    let (gw_app_2, gw_tls_2, _) = build_strict_gateway_with_sqlite(
        &upstream_llm.uri(),
        &sqlite_dsn,
        &gw_svid_dir,
        "acme.internal",
        vec!["spiffe://acme.internal/*".to_string()],
    )
    .await;
    let gw_listener_2 = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let gw_addr_2 = gw_listener_2.local_addr().unwrap();

    // Raw TCP L4 switchable relay (preserves end-to-end SPIFFE mTLS while allowing clean
    // connection teardown when switching from gateway 1 to gateway 2).
    let relay_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let relay_port = relay_listener.local_addr().unwrap().port();
    let active_backend = Arc::new(std::sync::atomic::AtomicU16::new(gw_addr_1.port()));
    let conn_handles: Arc<std::sync::Mutex<Vec<tokio::task::JoinHandle<()>>>> =
        Arc::new(std::sync::Mutex::new(Vec::new()));
    let active_backend_bg = active_backend.clone();
    let conn_handles_bg = conn_handles.clone();
    let relay_task = tokio::spawn(async move {
        while let Ok((mut inbound, _)) = relay_listener.accept().await {
            let port = active_backend_bg.load(std::sync::atomic::Ordering::SeqCst);
            let h = tokio::spawn(async move {
                if let Ok(mut outbound) = tokio::net::TcpStream::connect(("127.0.0.1", port)).await
                {
                    let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
                }
            });
            conn_handles_bg.lock().unwrap().push(h);
        }
    });

    // Exercise `build_router_from_config` directly.
    let proxy_cfg = Config::from_toml_str(&format!(
        r#"
        [context]
        static = {{ tenant = "acme", user = "alice" }}

        [identity.spiffe]
        dir = "{proxy_dir}"
        server_trust_domains = ["acme.internal"]

        [identity.dpop]
        token_url = "https://localhost:{relay_port}/oauth/token"
        tenant_context_key = "tenant"
        user_context_key = "user"

        [[routes]]
        name = "llm"
        path_prefix = "/v1"
        upstream = "https://localhost:{relay_port}"
        auth = "dpop"
        "#,
        proxy_dir = proxy_svid_dir.display(),
    ))
    .unwrap();
    let proxy_router = build_router_from_config(ProxyBuilder::from_config(proxy_cfg)).unwrap();
    let proxy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = proxy_listener.local_addr().unwrap();
    let proxy_task = tokio::spawn(async move {
        let _ = axum::serve(proxy_listener, proxy_router).await;
    });

    let client = reqwest::Client::new();
    let body = json!({
        "model": "fast",
        "messages": [{"role": "user", "content": "hi"}]
    });

    // First request populates token cache with gateway instance 1's STS key.
    let r1 = client
        .post(format!("http://{proxy_addr}/v1/chat/completions"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status(), reqwest::StatusCode::OK);

    // Shut down gateway 1 cleanly, drain and await all aborted relay handles so EOF is
    // delivered, then start gateway 2 and switch the L4 target before sending `r2`.
    let _ = gw_stop_tx_1.send(());
    gw_task_1.await.unwrap();

    let old_handles: Vec<_> = conn_handles.lock().unwrap().drain(..).collect();
    for h in old_handles {
        h.abort();
        let _ = h.await;
    }

    let (gw_stop_tx_2, gw_stop_rx_2) = oneshot::channel::<()>();
    let gw_task_2 = tokio::spawn(async move {
        serve_tls_with_shutdown(gw_listener_2, gw_tls_2, gw_app_2, async {
            let _ = gw_stop_rx_2.await;
        })
        .await
        .unwrap();
    });
    active_backend.store(gw_addr_2.port(), std::sync::atomic::Ordering::SeqCst);
    tokio::task::yield_now().await;

    // Cached token from gateway 1 gets 401 from gateway 2 -> proxy invalidates cached token.
    let r2 = client
        .post(format!("http://{proxy_addr}/v1/chat/completions"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status(), reqwest::StatusCode::UNAUTHORIZED);

    // Next request transparently exchanges a fresh token against gateway 2 and succeeds!
    let r3 = client
        .post(format!("http://{proxy_addr}/v1/chat/completions"))
        .json(&body)
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status(), reqwest::StatusCode::OK);

    proxy_task.abort();
    let _ = proxy_task.await;
    relay_task.abort();
    let _ = relay_task.await;
    let remaining_handles: Vec<_> = conn_handles.lock().unwrap().drain(..).collect();
    for h in remaining_handles {
        h.abort();
        let _ = h.await;
    }
    let _ = gw_stop_tx_2.send(());
    gw_task_2.await.unwrap();
}

#[test]
fn fail_fast_config_validation_for_dpop_and_spiffe() {
    init_crypto();

    // 1. Route with auth = "dpop" without [identity.dpop] fails fast.
    let missing_dpop = Config::from_toml_str(
        r#"
        [[routes]]
        name = "llm"
        path_prefix = "/v1"
        upstream = "https://localhost:8443"
        auth = "dpop"
        "#,
    )
    .unwrap();
    let err = ProxyBuilder::from_config(missing_dpop).build().unwrap_err();
    assert_eq!(
        err.to_string(),
        "route 'llm' sets auth = \"dpop\" but [identity.dpop] is not configured"
    );

    // 2. Malformed token_url in [identity.dpop] fails fast at boot.
    let bad_token_url = Config::from_toml_str(
        r#"
        [identity.dpop]
        token_url = "not-a-valid-url"

        [[routes]]
        name = "llm"
        path_prefix = "/v1"
        upstream = "https://localhost:8443"
        auth = "dpop"
        "#,
    )
    .unwrap();
    let err_url = ProxyBuilder::from_config(bad_token_url)
        .build()
        .unwrap_err();
    assert!(err_url.to_string().contains("initializing [identity.dpop]"));

    // 3. [identity.spiffe] without dir or cert/key/bundle paths fails fast.
    let incomplete_spiffe = Config::from_toml_str(
        r#"
        [identity.spiffe]
        server_trust_domains = ["acme.internal"]
        "#,
    )
    .unwrap();
    let err_spiffe = ProxyBuilder::from_config(incomplete_spiffe)
        .build()
        .unwrap_err();
    assert!(err_spiffe.to_string().contains("[identity.spiffe]"));

    // 4. Calling `build_router_from_config` with SPIFFE enabled outside a Tokio runtime
    // succeeds cleanly without panicking.
    let tmp = TempDir::new().unwrap();
    let pki = TestSpiffeCa::generate("acme.internal");
    let svid_dir = tmp.path().join("sync-svid");
    pki.write_svid_dir(&svid_dir, "spiffe://acme.internal/ns/agents/sa/sync-test");

    let sync_cfg = Config::from_toml_str(&format!(
        r#"
        [identity.spiffe]
        dir = "{}"
        "#,
        svid_dir.display()
    ))
    .unwrap();
    let _router = build_router_from_config(ProxyBuilder::from_config(sync_cfg))
        .expect("sync build_router_from_config with SPIFFE should not panic");
}
