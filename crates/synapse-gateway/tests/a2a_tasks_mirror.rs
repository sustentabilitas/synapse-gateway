//! Task 7: Mirror-mode integration in the A2A proxy.
//!
//! Gated on both `server` (the proxy itself) and `tasks-sqlite` (this file's
//! own store backend), so `cargo test --workspace` under default features
//! (which do not include `tasks-sqlite`) compiles this file as an empty,
//! trivially-passing crate rather than failing to resolve `synapse::tasks::sqlite`.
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
use synapse::ledger::{InMemoryLedger, LedgerHandle, LedgerStore, UsageEntry};
use synapse::pricing::PricingTable;
use synapse::providers::Catalog;
use synapse::quotas::QuotaPolicy;
use synapse::routing::executor::StreamTimeouts;
use synapse::routing::table::RouteTable;
use synapse::server::apps_with_auth;
use synapse::tasks::machine::TaskBroker;
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse::telemetry::{scrape, test_metrics};
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_task_store::{TaskState, TaskStore};
use tower::ServiceExt;
use wiremock::{Match, Mock, MockServer, Request as WireRequest, ResponseTemplate};

/// Matches a mocked upstream call whose JSON-RPC `method` field (anywhere in
/// the raw body) contains `needle` — the cheapest way to give `message/send`,
/// `tasks/get` and `tasks/cancel` their own canned responses on the same
/// mocked endpoint, since `wiremock::matchers` ships no body-substring helper.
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

/// Matches a `message/send` whose `params.message` carries no `taskId` —
/// a brand-new message, as opposed to one continuing an existing task.
struct NewMessageSend;

impl Match for NewMessageSend {
    fn matches(&self, request: &WireRequest) -> bool {
        std::str::from_utf8(&request.body)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .is_some_and(|v| {
                v["method"] == "message/send" && v["params"]["message"]["taskId"].is_null()
            })
    }
}

/// Matches a `message/send` whose `params.message.taskId` is set — one
/// continuing an existing task.
struct ContinuationMessageSend;

impl Match for ContinuationMessageSend {
    fn matches(&self, request: &WireRequest) -> bool {
        std::str::from_utf8(&request.body)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .is_some_and(|v| {
                v["method"] == "message/send" && v["params"]["message"]["taskId"].is_string()
            })
    }
}

/// Builds a `Gateway` wired for the A2A proxy, optionally with a Mirror-mode
/// task broker backed by an in-memory SQLite store. Returns the gateway, the
/// in-memory ledger it writes to, and (when `with_tasks`) the task store
/// itself for direct assertions.
async fn build_gateway(
    with_tasks: bool,
    unary_timeout: Duration,
) -> (
    Arc<Gateway>,
    Arc<InMemoryLedger>,
    Option<Arc<dyn TaskStore>>,
) {
    let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
    let catalog = Catalog::build(
        &HashMap::new(),
        &routes.referenced_providers(),
        unary_timeout,
    )
    .unwrap();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let (metrics, _exporter) = test_metrics();
    let ledger = LedgerHandle::spawn_with_metrics(
        ledger_store.clone() as Arc<dyn LedgerStore>,
        128,
        metrics.clone(),
    );

    let mut builder = Gateway::builder()
        .routes(routes)
        .catalog(catalog)
        .pricing(PricingTable::default())
        .ledger(ledger)
        .default_tenant("default-org")
        .timeouts(StreamTimeouts {
            first_chunk: unary_timeout,
            idle: unary_timeout,
        })
        .metrics(metrics);

    let task_store: Option<Arc<dyn TaskStore>> = if with_tasks {
        let store: Arc<dyn TaskStore> =
            Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Mirror,
            TaskLimits::default(),
        ));
        builder = builder.task_broker(broker);
        Some(store)
    } else {
        None
    };

    (Arc::new(builder.build().unwrap()), ledger_store, task_store)
}

/// Same as [`build_gateway`], but returns the live `MetricsExporter` for
/// Prometheus-text assertions instead of discarding it.
async fn build_gateway_with_exporter(
    with_tasks: bool,
) -> (
    Arc<Gateway>,
    Arc<InMemoryLedger>,
    Option<Arc<dyn TaskStore>>,
    synapse::telemetry::MetricsExporter,
) {
    let routes = RouteTable::from_toml_str("[routes.\"dummy\"]\nlegs = []").unwrap();
    let catalog = Catalog::build(
        &HashMap::new(),
        &routes.referenced_providers(),
        Duration::from_secs(5),
    )
    .unwrap();
    let ledger_store = Arc::new(InMemoryLedger::default());
    let (metrics, exporter) = test_metrics();
    let ledger = LedgerHandle::spawn_with_metrics(
        ledger_store.clone() as Arc<dyn LedgerStore>,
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

    let task_store: Option<Arc<dyn TaskStore>> = if with_tasks {
        let store: Arc<dyn TaskStore> =
            Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Mirror,
            TaskLimits::default(),
        ));
        builder = builder.task_broker(broker);
        Some(store)
    } else {
        None
    };

    (
        Arc::new(builder.build().unwrap()),
        ledger_store,
        task_store,
        exporter,
    )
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

#[tokio::test]
async fn disabled_mode_is_byte_identical_to_today() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-task-1", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, ledger, task_store) = build_gateway(false, Duration::from_secs(5)).await;
    assert!(task_store.is_none());
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "echo", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "echo",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    // Byte-identical to today: the upstream's own id passes straight through
    // untouched — no Synapse id is ever minted under `TasksMode::Disabled`.
    assert_eq!(body["result"]["id"], "upstream-task-1");

    let rows = wait_for_a2a_ledger_rows(&ledger, 1).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].task_id, None);
}

#[tokio::test]
async fn mirror_records_state_from_upstream_task_result() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-abc", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, ledger, task_store) = build_gateway(true, Duration::from_secs(5)).await;
    let task_store = task_store.unwrap();
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    let synapse_id = body["result"]["id"].as_str().unwrap().to_string();
    assert_ne!(
        synapse_id, "upstream-abc",
        "client must never see the upstream id"
    );

    let record = task_store.get(&synapse_id).await.unwrap().unwrap();
    assert_eq!(record.state, TaskState::Completed);
    assert_eq!(record.upstream_task_id, Some("upstream-abc".to_string()));

    let rows = wait_for_a2a_ledger_rows(&ledger, 1).await;
    assert_eq!(rows[0].task_id, Some(synapse_id));
}

#[tokio::test]
async fn mirror_forwards_tasks_get_and_translates_ids() {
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
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/get"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": {
                "id": "upstream-1",
                "status": { "state": "working" },
                "artifacts": [],
                "history": []
            }
        })))
        .mount(&upstream)
        .await;

    let (gw, _ledger, task_store) = build_gateway(true, Duration::from_secs(5)).await;
    let _task_store = task_store.unwrap();
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (_status, send_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    let synapse_id = send_body["result"]["id"].as_str().unwrap().to_string();

    // A2A v0.3 shape: `tasks/get` params carry the task id at `params.id`,
    // matching this repo's own fixture (tests/a2a_proxy.rs).
    let (status, get_body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "tasks/get",
            "params": { "id": synapse_id }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    // The response carries the Synapse id back, never the upstream one —
    // never answered locally: the `artifacts`/`history` it carries came
    // from the upstream frame, not a locally-reconstructed one.
    assert_eq!(get_body["result"]["id"], synapse_id);

    let received = upstream.received_requests().await.unwrap();
    let get_req: Value = received
        .iter()
        .find_map(|r| {
            let v: Value = serde_json::from_slice(&r.body).ok()?;
            (v["method"] == "tasks/get").then_some(v)
        })
        .expect("tasks/get reached upstream");
    // Upstream receives ITS OWN id, never Synapse's.
    assert_eq!(get_req["params"]["id"], "upstream-1");
}

#[tokio::test]
async fn mirror_passes_through_unknown_task_id_untranslated() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/get"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "agent-minted-id", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, _ledger, task_store) = build_gateway(true, Duration::from_secs(5)).await;
    let task_store = task_store.unwrap();
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    // An id Synapse never brokered (minted by the agent, or predating tasks
    // being enabled) must pass through unchanged in both directions.
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "tasks/get",
            "params": { "id": "agent-minted-id" }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["result"]["id"], "agent-minted-id");

    let received = upstream.received_requests().await.unwrap();
    assert_eq!(received.len(), 1);
    let forwarded: Value = serde_json::from_slice(&received[0].body).unwrap();
    assert_eq!(forwarded["params"]["id"], "agent-minted-id");

    assert!(task_store.get("agent-minted-id").await.unwrap().is_none());
}

#[tokio::test]
async fn ledger_row_carries_task_id() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-xyz", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, ledger, _task_store) = build_gateway(true, Duration::from_secs(5)).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (_status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    let synapse_id = body["result"]["id"].as_str().unwrap().to_string();

    let rows = wait_for_a2a_ledger_rows(&ledger, 1).await;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].op, "a2a_call");
    assert_eq!(rows[0].task_id, Some(synapse_id));
}

#[tokio::test]
async fn task_metrics_are_exported() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-m1", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, _ledger, _task_store, exporter) = build_gateway_with_exporter(true).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, _body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let prom = scrape(&exporter);
    assert!(
        prom.lines()
            .any(|l| l == r#"synapse_a2a_tasks_total{agent="worker",state="completed"} 1"#),
        "{prom}"
    );
    assert!(
        prom.lines()
            .any(|l| l == r#"synapse_a2a_tasks_total{agent="worker",state="submitted"} 1"#),
        "{prom}"
    );
    assert!(
        prom.lines().any(|l| l.starts_with(
            r#"synapse_a2a_task_duration_seconds_count{agent="worker",state="completed"}"#
        )),
        "{prom}"
    );
}

#[tokio::test]
async fn cancel_transitions_only_after_upstream_confirms() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-c1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/cancel"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": { "id": "upstream-c1", "status": { "state": "canceled" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, _ledger, task_store) = build_gateway(true, Duration::from_secs(5)).await;
    let task_store = task_store.unwrap();
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (_status, send_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    let synapse_id = send_body["result"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        task_store.get(&synapse_id).await.unwrap().unwrap().state,
        TaskState::Working
    );

    let (status, cancel_body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "tasks/cancel",
            "params": { "id": synapse_id }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(cancel_body["result"]["status"]["state"], "canceled");
    assert_eq!(
        task_store.get(&synapse_id).await.unwrap().unwrap().state,
        TaskState::Canceled
    );
}

#[tokio::test]
async fn unconfirmed_cancel_records_the_uncertainty_and_keeps_accounting() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-u1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;
    // `tasks/cancel` never answers within the unary timeout below.
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/cancel"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": 2,
                    "result": { "id": "upstream-u1", "status": { "state": "canceled" } }
                }))
                .set_delay(Duration::from_secs(2)),
        )
        .mount(&upstream)
        .await;
    // A later frame for the same task (upstream still working, having
    // never received — or at least never confirmed — the cancellation)
    // must still be billed.
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/get"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "result": { "id": "upstream-u1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, ledger, task_store) = build_gateway(true, Duration::from_millis(300)).await;
    let task_store = task_store.unwrap();
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (_status, send_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    let synapse_id = send_body["result"]["id"].as_str().unwrap().to_string();

    let (status, cancel_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "tasks/cancel",
            "params": { "id": synapse_id }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert_eq!(cancel_body["result"]["status"]["state"], "canceled");
    assert_eq!(
        cancel_body["result"]["metadata"]["upstream_cancel_unconfirmed"],
        true
    );
    let record = task_store.get(&synapse_id).await.unwrap().unwrap();
    assert_eq!(record.state, TaskState::Canceled);
    // Finding 4 (review follow-up): the uncertainty must reach the durable
    // record, not just the synthesized HTTP response — `mark_degraded` is
    // the spec §5.13 diagnostic-metadata channel for exactly this, and is
    // never refused on a terminal task. A later `tasks/get` or an operator
    // inspecting the store must be able to see that this cancellation was
    // never actually confirmed by the agent.
    assert!(
        record.degraded,
        "an unconfirmed cancel must mark the record degraded, not just the HTTP response"
    );

    let rows_after_cancel = wait_for_a2a_ledger_rows(&ledger, 2).await;
    assert_eq!(
        rows_after_cancel.len(),
        2,
        "the cancel call itself is billed"
    );

    // The agent is still working and still costing money: a later frame for
    // the same (already-terminal) task must still append a ledger row.
    // Marking a task terminal while it keeps billing is the failure mode to
    // avoid.
    let (status, _get_body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-3",
            "method": "tasks/get",
            "params": { "id": synapse_id }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let rows_after_late_frame = wait_for_a2a_ledger_rows(&ledger, 3).await;
    assert_eq!(rows_after_late_frame.len(), 3);
    assert_eq!(rows_after_late_frame[2].task_id, Some(synapse_id.clone()));

    // Still Canceled — the late frame was absorbed, not resurrected into a
    // new state.
    assert_eq!(
        task_store.get(&synapse_id).await.unwrap().unwrap().state,
        TaskState::Canceled
    );
}

#[tokio::test]
async fn record_cost_rollup_is_derived_from_ledger_rows_only() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-r1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, ledger, task_store) = build_gateway(true, Duration::from_secs(5)).await;
    let task_store = task_store.unwrap();
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (_status, send_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    let synapse_id = send_body["result"]["id"].as_str().unwrap().to_string();

    // A second call against the same task, to prove the rollup sums *all*
    // ledger rows for the task, not just the first.
    let (_status, send_body_2) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": synapse_id,
                    "parts": [{ "kind": "text", "text": "continuing" }]
                }
            }
        }),
    )
    .await;
    assert_eq!(send_body_2["result"]["id"], synapse_id);

    wait_for_a2a_ledger_rows(&ledger, 2).await;

    // A2A calls through the live proxy always cost `0.0` today (no per-call
    // pricing model exists yet), so the two real rows above alone cannot
    // distinguish "the record derives its cost from the ledger" from "the
    // record was never written to at all" — both read as `0.0 == 0.0`.
    // Write a ledger row with a *non-zero* cost directly, bypassing the
    // live request flow, to make the rollup assertion actually falsifiable:
    // if some usage/cost accumulator on `TaskRecord` were ever wired up
    // alongside the ledger write, this row's cost would need to show up on
    // the record too, and it must not.
    let synthetic_cost = UsageEntry {
        cost_usd: 0.05,
        task_id: Some(synapse_id.clone()),
        request_id: "req-synthetic".into(),
        ..entry_template()
    };
    ledger.record(&synthetic_cost).await.unwrap();

    let ledger_sum: f64 = ledger
        .entries
        .lock()
        .iter()
        .filter(|e| e.task_id.as_deref() == Some(synapse_id.as_str()))
        .map(|e| e.cost_usd)
        .sum();
    assert_eq!(
        ledger_sum, 0.05,
        "the rollup must sum every ledger row for the task, including this one"
    );

    // `record.cost_usd` is never independently accumulated by this
    // integration — `TaskStore::add_usage` (the one trait method that
    // could have done so) was dropped as dead surface (Minor 12,
    // whole-branch review: implemented by all three backends, called by
    // nothing in `src/`) rather than wired up, precisely so no such
    // accumulator can quietly start existing here — there is exactly one
    // place A2A call cost lives, the ledger, so it must NOT pick up the
    // synthetic row's cost, even though that row is attributed to the same
    // task id.
    let record = task_store.get(&synapse_id).await.unwrap().unwrap();
    assert_eq!(
        record.cost_usd, 0.0,
        "the task record must never shadow the ledger's own cost accounting"
    );
    assert_eq!(record.input_tokens, 0);
    assert_eq!(record.output_tokens, 0);
}

/// A minimal `UsageEntry` for tests that only care about a couple of
/// fields — spread the rest from here via `..entry_template()`.
fn entry_template() -> UsageEntry {
    UsageEntry {
        ts: chrono::Utc::now(),
        tenant: "default-org".into(),
        workspace: None,
        user: None,
        agent_id: None,
        thread: None,
        message: None,
        route: "a2a:worker".into(),
        provider: "a2a".into(),
        model: "worker".into(),
        lane: "a2a".into(),
        input_tokens: 0,
        output_tokens: 0,
        cost_usd: 0.0,
        request_id: "req".into(),
        status: "ok".into(),
        op: "a2a_call".into(),
        user_task_type: None,
        ai_task_type: "simple".into(),
        score: None,
        confidence: None,
        tier: None,
        outcome: None,
        task_id: None,
        approval_digest: None,
        approval_event_seq: None,
    }
}

/// Item 2 of the review follow-up: a read-only method must never mutate the
/// lifecycle of the task it reads. `tasks/get` is a pure query (spec §5.6:
/// forwarded and id-translated, never answered locally, never drives the
/// state machine) — a quota-denied poll must still be rejected at the HTTP
/// layer, but the healthy, running task it was only asking about must be
/// left exactly as it was. An earlier version of this integration got this
/// wrong: it applied `UpstreamEvent::QuotaDenied` to *any* task in scope,
/// which would have silently rejected a healthy task just because a status
/// poll against it got rate-limited.
#[tokio::test]
async fn quota_denied_tasks_get_does_not_transition_the_queried_task() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-q1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;
    // Must never be reached: the quota denial happens before any upstream
    // call, same as every other quota rejection in this proxy.
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/get"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": { "id": "upstream-q1", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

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
        ledger_store.clone() as Arc<dyn LedgerStore>,
        128,
        metrics.clone(),
    );
    // Exactly one A2A call per minute for this tenant/agent — the
    // `message/send` consumes it, so the following `tasks/get` is denied.
    let quota_policy = QuotaPolicy::from_toml_str(
        r#"
        [[quotas]]
        name = "worker-unary-rpm"
        scope_by = "tenant"
        surfaces = ["a2a"]
        tenants = ["default-org"]
        a2a_agents = ["worker"]
        requests_per_minute = 1
        burst_requests = 1
        "#,
    )
    .unwrap();

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let broker = Arc::new(TaskBroker::new(
        store.clone(),
        TasksMode::Mirror,
        TaskLimits::default(),
    ));
    let gw = Arc::new(
        Gateway::builder()
            .routes(routes)
            .catalog(catalog)
            .pricing(PricingTable::default())
            .ledger(ledger)
            .default_tenant("default-org")
            .quota_policy(quota_policy)
            .task_broker(broker)
            .metrics(metrics)
            .build()
            .unwrap(),
    );
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, send_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let synapse_id = send_body["result"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        store.get(&synapse_id).await.unwrap().unwrap().state,
        TaskState::Working
    );

    let (status, get_body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "tasks/get",
            "params": { "id": synapse_id }
        }),
    )
    .await;

    // The poll itself is rejected...
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(get_body["error"]["code"], -32004);
    // ...the healthy task it was only asking about must be untouched: still
    // `Working`, never `Rejected`.
    assert_eq!(
        store.get(&synapse_id).await.unwrap().unwrap().state,
        TaskState::Working,
        "a quota-denied tasks/get must never transition the task it queried"
    );
    assert_eq!(upstream.received_requests().await.unwrap().len(), 1);
}

/// Item 3 of the review follow-up: A2A permits `message/send` to answer with
/// a bare `Message` instead of a `Task`. Mirror mints the task record before
/// any upstream call exists (spec §5.2), so if the response never carries a
/// task id, the record must still be terminalized — Task 18's reaper only
/// reclaims *leased* tasks whose lease expired, and an unleased `Submitted`
/// record left behind by a bare-`Message` answer is never touched, so it
/// would otherwise accumulate forever and leak `synapse_a2a_tasks_active`.
#[tokio::test]
async fn bare_message_response_completes_the_task_instead_of_orphaning_it() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "role": "agent",
                "kind": "message",
                "parts": [{ "kind": "text", "text": "the answer is 42" }]
            }
        })))
        .mount(&upstream)
        .await;

    let (gw, ledger, task_store) = build_gateway(true, Duration::from_secs(5)).await;
    let task_store = task_store.unwrap();
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "what is 6*7?" }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    // A bare `Message` carries no task id anywhere — the client-facing body
    // is unchanged (nothing to translate).
    assert_eq!(body["result"]["kind"], "message");
    assert!(body["result"].get("id").is_none());

    // The ledger row still carries the task id Synapse minted at creation
    // time, independent of the response shape — that's how we recover it
    // here, since the client-facing body never carries one for a bare
    // `Message`.
    let rows = wait_for_a2a_ledger_rows(&ledger, 1).await;
    let synapse_id = rows[0]
        .task_id
        .clone()
        .expect("message/send always attributes its ledger row to the task it created");

    // Synapse still minted a task record for this `message/send` at
    // creation time (before the response shape was known); it must now be
    // `Completed`, not stuck at `Submitted` forever.
    let record = task_store.get(&synapse_id).await.unwrap().unwrap();
    assert_eq!(
        record.state,
        TaskState::Completed,
        "a bare Message response must terminalize the task, not orphan it"
    );
}

/// Finding 1 of the review follow-up: a quota-denied (or guard-blocked)
/// brand-new `message/send` must leave no task record at all, because
/// nothing was ever brokered. Creation now happens only *after* quota and
/// guard admission both succeed — moving it earlier (as a prior version of
/// this integration did, citing spec §5.3) meant every rejected call
/// performed a durable INSERT into `a2a_tasks` before the rate limiter had
/// refused it: a cheap denial-of-service, since neither `TaskLimits` nor
/// `TaskBroker::create` caps the table's size.
#[tokio::test]
async fn quota_denied_new_message_send_creates_no_task_record() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-f1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;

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
        ledger_store.clone() as Arc<dyn LedgerStore>,
        128,
        metrics.clone(),
    );
    // Exactly one A2A call per minute for this tenant/agent — the first
    // `message/send` consumes it, so the second is denied.
    let quota_policy = QuotaPolicy::from_toml_str(
        r#"
        [[quotas]]
        name = "worker-unary-rpm"
        scope_by = "tenant"
        surfaces = ["a2a"]
        tenants = ["default-org"]
        a2a_agents = ["worker"]
        requests_per_minute = 1
        burst_requests = 1
        "#,
    )
    .unwrap();

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let broker = Arc::new(TaskBroker::new(
        store.clone(),
        TasksMode::Mirror,
        TaskLimits::default(),
    ));
    let gw = Arc::new(
        Gateway::builder()
            .routes(routes)
            .catalog(catalog)
            .pricing(PricingTable::default())
            .ledger(ledger)
            .default_tenant("default-org")
            .quota_policy(quota_policy)
            .task_broker(broker)
            .metrics(metrics)
            .build()
            .unwrap(),
    );
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    // First call is admitted and creates a task.
    let (status, _body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "first" }] }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    // Second call is a BRAND NEW message/send (no existing id in params) —
    // it must be denied by quota before any record is created.
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "second" }] }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["error"]["code"], -32004);

    let rows = wait_for_a2a_ledger_rows(&ledger_store, 2).await;
    assert_eq!(rows[0].status, "ok");
    assert!(
        rows[0].task_id.is_some(),
        "the first (admitted) call must have created a task"
    );
    assert_eq!(rows[1].status, "rate_limited");
    assert_eq!(
        rows[1].task_id, None,
        "a brand-new message/send denied by quota must create no record at all"
    );
}

/// Finding 2 of the review follow-up: a `tasks/cancel` unary timeout on an
/// id Synapse never brokered must not fabricate a `Canceled` answer. The
/// bug: `resolve_existing_task_context`'s predecessor returned a
/// `TaskCallCtx` even when the store had no record for the id, so an
/// unknown id looked exactly like a real cancel-in-flight — on a timeout,
/// Synapse would answer `200`/`"canceled"` about a task that was never
/// recorded anywhere, violating both the unknown-id pass-through guarantee
/// and Mirror's never-answer-locally rule.
#[tokio::test]
async fn cancel_timeout_on_an_unbrokered_id_does_not_fabricate_a_canceled_answer() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/cancel"))
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": { "id": "upstream-never-brokered", "status": { "state": "canceled" } }
                }))
                .set_delay(Duration::from_secs(2)),
        )
        .mount(&upstream)
        .await;

    let (gw, _ledger, task_store) = build_gateway(true, Duration::from_millis(300)).await;
    let task_store = task_store.unwrap();
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "tasks/cancel",
            "params": { "id": "never-brokered-xyz" }
        }),
    )
    .await;

    // Must fall straight through to the ordinary upstream-unreachable
    // reply — never the synthesized "Canceled" answer, which is reserved
    // for a task Synapse actually brokered.
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body["error"]["code"], -32003);
    assert!(body.get("result").is_none());

    assert!(task_store
        .get("never-brokered-xyz")
        .await
        .unwrap()
        .is_none());
}

/// Finding 5 of the review follow-up: a non-2xx upstream status (far more
/// common in practice than a transport-level timeout) must transition the
/// task it was driving to `Failed`, not leave it orphaned at `Working`
/// forever. `A2aTelemetryCtx::record` now applies
/// `UpstreamEvent::UpstreamUnavailable` for every terminating `"error"`
/// ledger status generically, rather than at only the one transport-level
/// `send()` failure site.
#[tokio::test]
async fn upstream_http_error_fails_the_task_instead_of_orphaning_it() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(NewMessageSend)
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-h1", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(ContinuationMessageSend)
        .respond_with(ResponseTemplate::new(500).set_body_json(json!({ "error": "boom" })))
        .mount(&upstream)
        .await;

    let (gw, _ledger, task_store) = build_gateway(true, Duration::from_secs(5)).await;
    let task_store = task_store.unwrap();
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (_status, send_body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    let synapse_id = send_body["result"]["id"].as_str().unwrap().to_string();
    assert_eq!(
        task_store.get(&synapse_id).await.unwrap().unwrap().state,
        TaskState::Working
    );

    let (status, _body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": synapse_id,
                    "parts": [{ "kind": "text", "text": "continuing" }]
                }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);

    assert_eq!(
        task_store.get(&synapse_id).await.unwrap().unwrap().state,
        TaskState::Failed,
        "an upstream HTTP error on a continuation turn must fail the task, not orphan it"
    );
}

/// The `message/send` counterpart to
/// `mirror_passes_through_unknown_task_id_untranslated`, covering the
/// regression introduced while fixing Finding 1: a `message/send` carrying
/// a `taskId` the store has no record of (stale, evicted, TTL'd, or an id
/// Synapse never brokered to begin with) is a *different* case from
/// carrying no id at all, and the creation fallback must not conflate
/// them. Collapsing both into "no existing task found" made the fallback
/// mint an unrelated new task and hand the client back a task id it never
/// sent — Synapse must not claim authority over a task it never brokered,
/// and must certainly not substitute a different one.
#[tokio::test]
async fn mirror_passes_through_unknown_message_send_task_id_and_creates_no_task() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "agent-minted-id", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, ledger, task_store) = build_gateway(true, Duration::from_secs(5)).await;
    let task_store = task_store.unwrap();
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    // `params.message.taskId` is present but Synapse has no record of it —
    // never looked up by `resolve_existing_task_context` as `Found`, and
    // must not be treated as `NoIdPresent` either.
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": "agent-minted-id",
                    "parts": [{ "kind": "text", "text": "hi" }]
                }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    // The client gets back its own id, verbatim — never a minted one.
    assert_eq!(body["result"]["id"], "agent-minted-id");

    let received = upstream.received_requests().await.unwrap();
    assert_eq!(received.len(), 1);
    let forwarded: Value = serde_json::from_slice(&received[0].body).unwrap();
    // The id reaches upstream untranslated — Synapse never had a mapping
    // to translate it with.
    assert_eq!(forwarded["params"]["message"]["taskId"], "agent-minted-id");

    // No task record was created for this call at all.
    assert!(task_store.get("agent-minted-id").await.unwrap().is_none());

    // The ledger row for this call carries no task_id: nothing was ever
    // brokered for it to be attributed to.
    let rows = wait_for_a2a_ledger_rows(&ledger, 1).await;
    assert_eq!(rows[0].task_id, None);
}
