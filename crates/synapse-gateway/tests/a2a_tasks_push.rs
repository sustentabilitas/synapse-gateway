//! Task 8: `tasks/pushNotificationConfig/*` methods.
//!
//! Gated on both `server` (the proxy itself) and `tasks-sqlite` (this file's
//! own store backend), matching `a2a_tasks_mirror.rs`'s convention, so
//! `cargo test --workspace` under default features (which do not include
//! `tasks-sqlite`) compiles this file as an empty, trivially-passing crate
//! rather than failing to resolve `synapse::tasks::sqlite`.
#![cfg(all(feature = "server", feature = "tasks-sqlite"))]

use std::collections::HashMap;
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
use synapse::tasks::machine::TaskBroker;
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse::telemetry::test_metrics;
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_task_store::TaskStore;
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
    let broker = Arc::new(TaskBroker::new(
        store,
        TasksMode::Mirror,
        TaskLimits::default(),
    ));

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
