//! Task 8: `tasks/pushNotificationConfig/*` methods. Task 9: signed push
//! delivery, SSRF address checking (including per-attempt re-resolution,
//! the point of this plan's review focus), and bounded retry.
//!
//! Gated on both `server` (the proxy itself) and `tasks-sqlite` (this file's
//! own store backend), matching `a2a_tasks_mirror.rs`'s convention, so
//! `cargo test --workspace` under default features (which do not include
//! `tasks-sqlite`) compiles this file as an empty, trivially-passing crate
//! rather than failing to resolve `synapse::tasks::sqlite`.
#![cfg(all(feature = "server", feature = "tasks-sqlite"))]

use std::collections::HashMap;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr};
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{json, Value};
use synapse::auth::GatewayAuth;
use synapse::gateway::Gateway;
use synapse::ledger::{InMemoryLedger, LedgerHandle, LedgerStore};
use synapse::pricing::PricingTable;
use synapse::providers::Catalog;
use synapse::routing::executor::StreamTimeouts;
use synapse::routing::table::RouteTable;
use synapse::server::apps_with_auth;
use synapse::tasks::machine::{NewTask, TaskBroker, UpstreamEvent};
use synapse::tasks::push::{HostResolver, PushAllowlist, PushDispatcher, PushEvent};
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse::telemetry::{scrape, test_metrics, MetricsExporter};
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_identity::{JwksVerifier, JwksVerifierConfig, StsSigner};
use synapse_task_store::{EventFilter, PushConfig, TaskState, TaskStore};
use tower::ServiceExt;
use wiremock::{Match, Mock, MockServer, Request as WireRequest, ResponseTemplate};

/// Matches a mocked upstream call whose JSON-RPC `method` field (anywhere in
/// the raw body) equals `needle` — same helper as `a2a_tasks_mirror.rs`.
struct MethodIs(&'static str);

impl Match for MethodIs {
    fn matches(&self, request: &WireRequest) -> bool {
        std::str::from_utf8(&request.body)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .and_then(|v| v.get("method").and_then(Value::as_str).map(str::to_string))
            .is_some_and(|m| m == self.0)
    }
}

/// Builds a `Gateway` wired for the A2A proxy with a Mirror-mode task broker
/// backed by an in-memory SQLite store. All four `pushNotificationConfig`
/// methods are gateway-owned state, not Disabled-vs-Mirror behavior, so
/// every test in this file uses Mirror mode.
async fn build_gateway() -> Arc<Gateway> {
    build_gateway_with_push_allowlist(Vec::new()).await
}

/// Same as `build_gateway`, with the broker's `SYNAPSE_TASKS_PUSH_ALLOWLIST`
/// (`TaskBroker::with_push_allowlist`) set to `allowlist` — the seam
/// `registration_refuses_private_address_targets`'s sibling test
/// (`registration_allows_an_allowlisted_private_address_target`) uses to
/// prove `set`'s registration-time check actually honors the same list the
/// delivery-time check does.
async fn build_gateway_with_push_allowlist(allowlist: Vec<String>) -> Arc<Gateway> {
    let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
    let catalog = Catalog::build(
        &HashMap::new(),
        &routes.referenced_providers(),
        Duration::from_secs(5),
    )
    .unwrap();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let (metrics, _exporter) = test_metrics();
    let ledger = LedgerHandle::spawn_with_metrics(
        ledger_store as Arc<dyn LedgerStore>,
        128,
        metrics.clone(),
    );

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let broker = Arc::new(
        TaskBroker::new(store, TasksMode::Mirror, TaskLimits::default())
            .with_push_allowlist(allowlist),
    );

    let gateway = Gateway::builder()
        .routes(routes)
        .catalog(catalog)
        .pricing(PricingTable::default())
        .ledger(ledger)
        .default_tenant("default-org")
        .timeouts(StreamTimeouts {
            first_chunk: Duration::from_secs(5),
            idle: Duration::from_secs(5),
        })
        .metrics(metrics)
        .task_broker(broker)
        .build()
        .unwrap();

    Arc::new(gateway)
}

fn register_test_agent(registry: &A2aRegistry, id: &str, endpoint_url: &str) {
    let card_url = format!("{endpoint_url}/.well-known/agent-card.json");
    assert!(registry.try_register(A2aRegistration {
        id: id.into(),
        name: format!("Agent {id}"),
        description: "Test A2A agent".into(),
        endpoint_url: endpoint_url.into(),
        card_url,
        tags: vec![],
        card: json!({
            "name": format!("Agent {id}"),
            "description": "Test A2A agent",
            "url": endpoint_url,
            "version": "1.0.0",
            "skills": []
        }),
        ttl: None,
        policy: None,
    }));
}

async fn post_a2a(app: axum::Router, agent: &str, body: Value) -> (StatusCode, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/a2a/agents/{agent}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

/// Creates a task by sending `message/send` through the proxy against a
/// mocked upstream that immediately completes it, and returns the
/// Synapse-minted task id. Shared by every test below that needs a task
/// `pushNotificationConfig` calls can actually be keyed against.
async fn create_task(app: axum::Router, agent: &str) -> String {
    let (_status, body) = post_a2a(
        app,
        agent,
        json!({
            "jsonrpc": "2.0",
            "id": "create-task",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    body["result"]["id"]
        .as_str()
        .expect("message/send must return a task id")
        .to_string()
}

#[tokio::test]
async fn set_get_list_delete_round_trip() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;

    let gw = build_gateway().await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;

    // set: no explicit config id, so the gateway mints one.
    let (status, set_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "set-1",
            "method": "tasks/pushNotificationConfig/set",
            "params": {
                "taskId": task_id,
                "pushNotificationConfig": { "url": "https://example.com/hook", "token": "secret" }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        set_body.get("error").is_none(),
        "set must succeed: {set_body:?}"
    );
    let config_id = set_body["result"]["pushNotificationConfig"]["id"]
        .as_str()
        .expect("set must return a minted config id")
        .to_string();
    assert_eq!(
        set_body["result"]["pushNotificationConfig"]["url"],
        "https://example.com/hook"
    );
    assert_eq!(
        set_body["result"]["pushNotificationConfig"]["token"],
        "secret"
    );

    // get: by the id the set call minted.
    let (status, get_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "get-1",
            "method": "tasks/pushNotificationConfig/get",
            "params": { "id": task_id, "pushNotificationConfigId": config_id }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        get_body["result"]["pushNotificationConfig"]["url"],
        "https://example.com/hook"
    );
    assert_eq!(
        get_body["result"]["pushNotificationConfig"]["token"],
        "secret"
    );

    // list: exactly the one config just set.
    let (status, list_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "list-1",
            "method": "tasks/pushNotificationConfig/list",
            "params": { "id": task_id }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    // A2A §3.1.9/§9.4.7: the result is an object carrying a `configs` array,
    // not a bare array — a conformant SDK deserializing a bare array fails
    // outright. Assert the object shape explicitly (not just reach for
    // `["configs"]`, which would silently tolerate a bare array too, since
    // indexing a `Value::Array` with a string key just yields `Value::Null`).
    assert!(
        list_body["result"].is_object(),
        "list result must be an object with a 'configs' field, not a bare array: {list_body:?}"
    );
    let list = list_body["result"]["configs"]
        .as_array()
        .expect("list result must carry a 'configs' array");
    assert_eq!(list.len(), 1, "exactly one config must be listed: {list:?}");
    assert_eq!(list[0]["pushNotificationConfig"]["id"], config_id);
    // Verify `events` round-trip through the store: the list response reads from
    // the real SQLite backend, not echoing the locally constructed config like `set`
    // does, so this asserts that the column was stored and retrieved correctly.
    let list_events = list[0]["pushNotificationConfig"]["events"]
        .as_array()
        .expect("list must include the events field");
    assert!(
        list_events.iter().any(|v| v.as_str() == Some("terminal")),
        "default event filter must include terminal: {list_events:?}"
    );
    assert!(
        list_events
            .iter()
            .any(|v| v.as_str() == Some("input-required")),
        "default event filter must include input-required: {list_events:?}"
    );
    assert!(
        !list_events.iter().any(|v| v.as_str() == Some("notify")),
        "default event filter must exclude notify: {list_events:?}"
    );

    // delete: A2A §3.1.10/§9.4.8 treats the result as an implementation-
    // specific confirmation; this gateway returns `null`.
    let (status, delete_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "delete-1",
            "method": "tasks/pushNotificationConfig/delete",
            "params": { "id": task_id, "pushNotificationConfigId": config_id }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        delete_body["result"].is_null(),
        "deleting an existing config must succeed with a null result: {delete_body:?}"
    );

    // confirm it is actually gone, not just reported gone.
    let (status, list_after) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "list-2",
            "method": "tasks/pushNotificationConfig/list",
            "params": { "id": task_id }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(list_after["result"].is_object());
    assert_eq!(
        list_after["result"]["configs"].as_array().unwrap().len(),
        0,
        "the deleted config must no longer be listed: {list_after:?}"
    );
}

#[tokio::test]
async fn default_event_filter_excludes_notify() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;

    let gw = build_gateway().await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;

    // Deliberately no `events` field at all.
    let (status, set_body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "set-1",
            "method": "tasks/pushNotificationConfig/set",
            "params": {
                "taskId": task_id,
                "pushNotificationConfig": { "url": "https://example.com/hook" }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let events = set_body["result"]["pushNotificationConfig"]["events"]
        .as_array()
        .expect("events must be present with the default filter applied")
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect::<Vec<_>>();

    assert!(
        events.contains(&"terminal".to_string()),
        "default must include terminal, got {events:?}"
    );
    assert!(
        events.contains(&"input-required".to_string()),
        "default must include input-required, got {events:?}"
    );
    assert!(
        !events.contains(&"notify".to_string()),
        "default must exclude notify (an unfiltered subscription floods the receiver), got {events:?}"
    );
}

#[tokio::test]
async fn push_config_methods_are_handled_locally_not_forwarded() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;
    // Deliberately no mock for any `tasks/pushNotificationConfig/*` method:
    // if the proxy ever forwarded one of these calls, wiremock would 404 it
    // (no matching mock), which `post_a2a` would still return as a JSON-RPC
    // body — the `received_requests` count below is what actually proves
    // nothing left the gateway, not the absence of a 404.

    let gw = build_gateway().await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;

    // Exactly one upstream request so far: the `message/send` that created
    // the task.
    let before = upstream
        .received_requests()
        .await
        .expect("wiremock must record received requests")
        .len();
    assert_eq!(before, 1);

    let (_status, set_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "set-1",
            "method": "tasks/pushNotificationConfig/set",
            "params": {
                "taskId": task_id,
                "pushNotificationConfig": { "url": "https://example.com/hook" }
            }
        }),
    )
    .await;
    let config_id = set_body["result"]["pushNotificationConfig"]["id"]
        .as_str()
        .unwrap()
        .to_string();

    post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "get-1",
            "method": "tasks/pushNotificationConfig/get",
            "params": { "id": task_id, "pushNotificationConfigId": config_id }
        }),
    )
    .await;
    post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "list-1",
            "method": "tasks/pushNotificationConfig/list",
            "params": { "id": task_id }
        }),
    )
    .await;
    post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "delete-1",
            "method": "tasks/pushNotificationConfig/delete",
            "params": { "id": task_id, "pushNotificationConfigId": config_id }
        }),
    )
    .await;

    let after = upstream
        .received_requests()
        .await
        .expect("wiremock must record received requests")
        .len();
    assert_eq!(
        after, before,
        "none of the four pushNotificationConfig calls may reach the upstream mock"
    );
}

#[tokio::test]
async fn push_config_for_unknown_task_returns_task_not_found() {
    let gw = build_gateway().await;
    let registry = Arc::new(A2aRegistry::new());
    // The endpoint is never dialed: a config call for an unknown task must
    // be answered locally before any upstream call is even considered.
    register_test_agent(&registry, "worker", "http://127.0.0.1:1/a2a");
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "list-1",
            "method": "tasks/pushNotificationConfig/list",
            "params": { "id": "no-such-task" }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"]["code"], -32001);
    assert!(
        body["result"].is_null(),
        "an error response must carry no result: {body:?}"
    );
}

// ===========================================================================
// Task 9: signed push delivery, SSRF address checking, and bounded retry.
// ===========================================================================

/// A bare `TaskStore` + `TaskBroker` pair, independent of `build_gateway`'s
/// full HTTP/A2A stack — delivery is tested as a Rust API
/// (`PushDispatcher`/`PushHandle`) driven directly against the broker and
/// store, not through the JSON-RPC surface. Mirror mode, matching every
/// other test in this file.
async fn build_store_and_broker() -> (Arc<dyn TaskStore>, Arc<TaskBroker>) {
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let broker = Arc::new(TaskBroker::new(
        store.clone(),
        TasksMode::Mirror,
        TaskLimits::default(),
    ));
    (store, broker)
}

/// Creates a task directly through the broker's core API (spec §5.2),
/// without needing an upstream agent or any HTTP at all.
async fn create_bare_task(broker: &TaskBroker) -> String {
    broker
        .create(NewTask {
            agent_id: "worker".into(),
            tenant: "default-org".into(),
            workspace: None,
            user: None,
            context_id: None,
        })
        .await
        .unwrap()
        .task_id
}

/// Polls `server.received_requests()` until it holds at least `n`, or panics
/// after 15s. Delivery runs on a detached background task, so this is the
/// only reliable way to observe it finishing without an arbitrary sleep.
async fn wait_for_requests(server: &MockServer, n: usize) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if server.received_requests().await.unwrap().len() >= n {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for mock server requests");
}

/// Polls the Prometheus text exposition until it contains `needle`, or
/// panics after 15s. Same rationale as `wait_for_requests`: delivery's
/// terminal outcome is recorded from a detached background task.
async fn wait_for_metric(exporter: &MetricsExporter, needle: &str) {
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            if scrape(exporter).contains(needle) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        panic!(
            "timed out waiting for metric containing: {needle}\ngot:\n{}",
            scrape(exporter)
        )
    });
}

fn push_config(url: String) -> PushConfig {
    PushConfig {
        config_id: "cfg-1".into(),
        url,
        auth_token: None,
        events: EventFilter::default(),
    }
}

/// A `HostResolver` that always answers with the same fixed set of
/// addresses, regardless of what host is asked about — used to simulate a
/// host that resolves privately at delivery time without depending on real
/// (and in CI, often unreachable) DNS.
struct FixedResolver(Vec<IpAddr>);

impl HostResolver for FixedResolver {
    fn resolve<'a>(
        &'a self,
        _host: &'a str,
    ) -> Pin<Box<dyn Future<Output = std::io::Result<Vec<IpAddr>>> + Send + 'a>> {
        let addrs = self.0.clone();
        Box::pin(async move { Ok(addrs) })
    }
}

#[tokio::test]
async fn delivery_carries_a_jwt_verifiable_against_gateway_jwks() {
    let (store, broker) = build_store_and_broker().await;
    let task_id = create_bare_task(&broker).await;

    let receiver = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(200))
        .mount(&receiver)
        .await;

    broker
        .set_push_config(&task_id, &push_config(format!("{}/hook", receiver.uri())))
        .await
        .unwrap();

    let signer = Arc::new(StsSigner::ephemeral("https://push-test.synapse.internal").unwrap());
    let (metrics, _exporter) = test_metrics();
    // The receiver is a loopback MockServer: allowlisted, since the point of
    // this test is the JWT, not the SSRF guard (that has its own tests below).
    let allowlist = PushAllowlist::new(vec!["127.0.0.1".to_string()]);
    let handle = PushDispatcher::spawn(store, signer.clone(), allowlist, metrics);

    handle.notify(&task_id, PushEvent::Terminal(TaskState::Completed));
    wait_for_requests(&receiver, 1).await;

    let requests = receiver.received_requests().await.unwrap();
    assert_eq!(
        requests.len(),
        1,
        "exactly one delivery must reach the receiver"
    );
    let auth_header = requests[0]
        .headers
        .get("authorization")
        .expect("delivery must carry an Authorization header")
        .to_str()
        .unwrap()
        .to_string();
    let token = auth_header
        .strip_prefix("Bearer ")
        .expect("Authorization must be a bearer token")
        .to_string();

    // Stand up a JWKS endpoint fed by the *same* signer the dispatcher used
    // (standing in for the real `/.well-known/jwks.json`, which `auth.rs`'s
    // `jwks_handler` serves from this exact signer in a running gateway) and
    // verify the delivered token against it, independent of the dispatcher.
    let jwks_srv = MockServer::start().await;
    Mock::given(wiremock::matchers::method("GET"))
        .and(wiremock::matchers::path("/.well-known/jwks.json"))
        .respond_with(ResponseTemplate::new(200).set_body_json(signer.jwks_json()))
        .mount(&jwks_srv)
        .await;

    let verifier = JwksVerifier::new(JwksVerifierConfig {
        local_jwks: None,
        remote_jwks_url: Some(format!("{}/.well-known/jwks.json", jwks_srv.uri())),
        allowed_issuers: vec![signer.issuer().to_string()],
        ..JwksVerifierConfig::default()
    })
    .unwrap();

    let verified = verifier
        .verify(&token)
        .await
        .expect("the delivered JWT must verify against the gateway's own JWKS");
    assert_eq!(verified.iss, signer.issuer());
}

#[tokio::test]
async fn delivery_retries_with_backoff_then_records_exhausted() {
    let (store, broker) = build_store_and_broker().await;
    let task_id = create_bare_task(&broker).await;

    let receiver = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(500))
        .mount(&receiver)
        .await;

    broker
        .set_push_config(&task_id, &push_config(format!("{}/hook", receiver.uri())))
        .await
        .unwrap();

    let signer = Arc::new(StsSigner::ephemeral("https://push-test.synapse.internal").unwrap());
    let (metrics, exporter) = test_metrics();
    let allowlist = PushAllowlist::new(vec!["127.0.0.1".to_string()]);
    let handle = PushDispatcher::spawn(store, signer, allowlist, metrics);

    handle.notify(&task_id, PushEvent::Terminal(TaskState::Completed));

    wait_for_metric(
        &exporter,
        r#"synapse_a2a_push_attempts_total{outcome="exhausted"} 1"#,
    )
    .await;

    let requests = receiver.received_requests().await.unwrap();
    assert_eq!(
        requests.len(),
        5,
        "must retry up to the bounded attempt budget (5), not fewer and not unboundedly more"
    );
}

#[tokio::test]
async fn delivery_failure_does_not_block_the_state_transition() {
    let (store, broker) = build_store_and_broker().await;
    let task_id = create_bare_task(&broker).await;

    let receiver = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(500))
        .mount(&receiver)
        .await;

    broker
        .set_push_config(&task_id, &push_config(format!("{}/hook", receiver.uri())))
        .await
        .unwrap();

    let signer = Arc::new(StsSigner::ephemeral("https://push-test.synapse.internal").unwrap());
    let (metrics, exporter) = test_metrics();
    let allowlist = PushAllowlist::new(vec!["127.0.0.1".to_string()]);
    let handle = PushDispatcher::spawn(store, signer, allowlist, metrics);

    // Drive the task to its terminal state and fire the notification. Both
    // calls must return immediately — neither waits on a network round trip,
    // let alone the ~1.5s this delivery's full backoff schedule will take in
    // the background — which is what proves a failing receiver can never
    // block a state transition.
    let before = std::time::Instant::now();
    broker
        .apply(&task_id, UpstreamEvent::Frame(TaskState::Completed))
        .await
        .unwrap();
    handle.notify(&task_id, PushEvent::Terminal(TaskState::Completed));
    let elapsed = before.elapsed();
    assert!(
        elapsed < Duration::from_millis(200),
        "transition + notify must return immediately rather than wait on delivery; took {elapsed:?}"
    );

    let record = broker
        .get(&task_id)
        .await
        .unwrap()
        .expect("task must exist");
    assert_eq!(record.state, TaskState::Completed);

    // Let every delivery attempt actually exhaust in the background, then
    // confirm the task's own state was never touched by that failure.
    wait_for_metric(
        &exporter,
        r#"synapse_a2a_push_attempts_total{outcome="exhausted"} 1"#,
    )
    .await;
    let record_after = broker
        .get(&task_id)
        .await
        .unwrap()
        .expect("task must exist");
    assert_eq!(
        record_after.state,
        TaskState::Completed,
        "a fully-failed delivery must never affect the task's own recorded state"
    );
}

#[tokio::test]
async fn registration_refuses_private_address_targets() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;

    let gw = build_gateway().await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;

    for target in [
        "http://127.0.0.1:9/hook",
        "http://10.0.0.1/hook",
        "http://169.254.169.254/latest/meta-data/",
    ] {
        let (status, body) = post_a2a(
            app.clone(),
            "worker",
            json!({
                "jsonrpc": "2.0",
                "id": "set-1",
                "method": "tasks/pushNotificationConfig/set",
                "params": {
                    "taskId": task_id,
                    "pushNotificationConfig": { "url": target }
                }
            }),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "target {target} must be refused: {body:?}"
        );
        assert!(
            body.get("error").is_some(),
            "target {target} must return a JSON-RPC error: {body:?}"
        );
        assert!(
            body["result"].is_null(),
            "an error response for {target} must carry no result: {body:?}"
        );
    }
}

/// The allowlist's one job is letting a deployment that genuinely needs an
/// internal push target actually use one — which requires the
/// registration-time check to honor it too, not just the delivery-time
/// check. Without this, `SYNAPSE_TASKS_PUSH_ALLOWLIST` would be a knob that
/// only ever matters after a `set` call has already been refused, i.e.
/// never reachable at all.
#[tokio::test]
async fn registration_allows_an_allowlisted_private_address_target() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;

    let gw = build_gateway_with_push_allowlist(vec!["10.0.0.1".to_string()]).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;

    // Same literal private address `registration_refuses_private_address_targets`
    // proves is refused by default — but this time the host is allowlisted.
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "set-1",
            "method": "tasks/pushNotificationConfig/set",
            "params": {
                "taskId": task_id,
                "pushNotificationConfig": { "url": "http://10.0.0.1/hook" }
            }
        }),
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "an allowlisted private target must be registrable: {body:?}"
    );
    assert!(
        body.get("error").is_none(),
        "set must succeed for an allowlisted target: {body:?}"
    );
    assert_eq!(
        body["result"]["pushNotificationConfig"]["url"],
        "http://10.0.0.1/hook"
    );
}

/// Review Focus #4: a host that resolves publicly (or simply isn't a
/// literal IP, so the registration-time check in `set` never had anything
/// to refuse) can resolve to a private/loopback/link-local/unique-local
/// address by the time delivery happens — ordinary DNS TTL expiry, or
/// deliberate rebinding. The delivery-time check must catch this itself,
/// every single attempt, not rely on whatever registration-time check ran
/// (or didn't) once. This is the test that would still pass if the SSRF
/// guard were never re-checked at delivery at all *unless* it specifically
/// proves the decoy never received a request — which is exactly what it
/// asserts below, not merely that the metric moved.
#[tokio::test]
async fn host_resolving_to_private_address_at_delivery_is_refused() {
    let (store, broker) = build_store_and_broker().await;
    let task_id = create_bare_task(&broker).await;

    // Stands in for the attacker's rebind target: if the SSRF guard ever let
    // a request through, this is what would receive it.
    let decoy = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(200))
        .mount(&decoy)
        .await;
    let decoy_port = decoy.address().port();

    // A hostname, not a literal IP: `set`'s registration-time check only
    // ever looks at literal IPs (see `push.rs`'s module docs for why), so it
    // has nothing to refuse here. Only the delivery-time re-resolution below
    // stands between this config and the decoy.
    broker
        .set_push_config(
            &task_id,
            &push_config(format!("http://rebind.invalid.test:{decoy_port}/hook")),
        )
        .await
        .unwrap();

    // Resolution for this host answers with a loopback address at delivery
    // time, exactly as DNS rebinding (or TTL expiry onto a since-repurposed
    // internal address) would.
    let resolver: Arc<dyn HostResolver> =
        Arc::new(FixedResolver(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)]));

    let signer = Arc::new(StsSigner::ephemeral("https://push-test.synapse.internal").unwrap());
    let (metrics, exporter) = test_metrics();
    // Deliberately no allowlist entry for this host: the default-deny path
    // is what's under test.
    let handle = PushDispatcher::spawn_with_resolver(
        store,
        signer,
        PushAllowlist::default(),
        metrics,
        resolver,
    );

    handle.notify(&task_id, PushEvent::Terminal(TaskState::Completed));

    wait_for_metric(
        &exporter,
        r#"synapse_a2a_push_attempts_total{outcome="blocked"} 1"#,
    )
    .await;

    assert_eq!(
        decoy.received_requests().await.unwrap().len(),
        0,
        "no request may ever reach a target whose host resolves privately at delivery time"
    );
}
