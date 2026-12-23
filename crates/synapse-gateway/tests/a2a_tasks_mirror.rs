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
    assert_eq!(
        task_store.get(&synapse_id).await.unwrap().unwrap().state,
        TaskState::Canceled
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
    let ledger_sum: f64 = ledger
        .entries
        .lock()
        .iter()
        .filter(|e| e.task_id.as_deref() == Some(synapse_id.as_str()))
        .map(|e| e.cost_usd)
        .sum();

    let record = task_store.get(&synapse_id).await.unwrap().unwrap();
    // `record.cost_usd` is never independently accumulated by this
    // integration (no `TaskStore::add_usage` call anywhere in the A2A
    // proxy) — there is exactly one place A2A call cost lives, the ledger,
    // so the two numbers cannot disagree.
    assert_eq!(record.cost_usd, ledger_sum);
    assert_eq!(record.input_tokens, 0);
    assert_eq!(record.output_tokens, 0);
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
