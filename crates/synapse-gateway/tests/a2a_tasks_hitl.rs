//! Task 13: `Action::Notify` — the non-blocking half of human-in-the-loop
//! (spec's HITL milestone). Opens the milestone deliberately alone: Notify
//! carries none of the parking machinery `Approve`/`Question` (Tasks 14+)
//! will need, so it needs no new store surface — only the existing `Action`
//! enum, the existing `PushDispatcher`/`PushEvent::Notify` wiring (Task 9),
//! and the existing event log (`append_event`, Task 10).
//!
//! Task 14: `Action::Approve` — the blocking half. A scanner match (or the
//! agent's own `SynapseA2aAgent.spec.requiresApproval`) parks the task in
//! `InputRequired` with an approval artifact instead of ever forwarding
//! upstream, using the parking machinery this file's own module doc above
//! said Notify deliberately does not need: `TaskStore::park`/`take_parked`
//! (Task 1), `TaskBroker::park` (Task 14).
//!
//! Gated on both `server` (the proxy itself) and `tasks-sqlite` (this file's
//! own store backend), matching every other `a2a_tasks_*` integration file
//! in this plan, so `cargo test --workspace` under default features (which
//! do not include `tasks-sqlite`) compiles this file as an empty,
//! trivially-passing crate rather than failing to resolve
//! `synapse::tasks::sqlite`.
#![cfg(all(feature = "server", feature = "tasks-sqlite"))]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use base64::Engine as _;
use http_body_util::BodyExt;
use serde_json::{json, Value};
use synapse::auth::GatewayAuth;
use synapse::config::AdminAddr;
use synapse::gateway::Gateway;
use synapse::guard::GuardrailsConfig;
use synapse::ledger::{InMemoryLedger, LedgerHandle, LedgerStore, UsageEntry};
use synapse::pricing::PricingTable;
use synapse::providers::Catalog;
use synapse::routing::executor::StreamTimeouts;
use synapse::routing::table::RouteTable;
use synapse::server::apps_with_auth;
use synapse::tasks::machine::TaskBroker;
use synapse::tasks::push::{PushAllowlist, PushDispatcher};
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse::telemetry::test_metrics;
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_identity::StsSigner;
use synapse_task_store::{TaskState, TaskStore};
use tower::ServiceExt;
use wiremock::{Match, Mock, MockServer, Request as WireRequest, ResponseTemplate};

/// Matches a mocked upstream call whose JSON-RPC `method` field (anywhere in
/// the raw body) equals `needle` — same helper as every other
/// `a2a_tasks_*` integration file.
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

/// A policy named `default` (the policy `a2a_proxy.rs` falls back to when an
/// agent names none) whose single input scanner fires `Action::Notify` on
/// the literal substring `"ping-ops"` — deliberately a plain `ban_substrings`
/// scanner, not `secrets`/`pii`, so the forwarding/event/state-unchanged
/// tests below are not also exercising the §5.5-adjacent question that
/// `notify_is_valid_for_secrets_and_pii_scanners` is the one test
/// responsible for.
const NOTIFY_GUARDRAILS: &str = r#"
[guardrails.default]
scanners = [{ type = "ban_substrings", substrings = ["ping-ops"], action = "notify" }]
"#;

/// A policy whose `secrets` and `pii` scanners both use `action = "notify"`.
/// `Action::Approve` (Task 14) will restrict which scanners it can be
/// combined with (spec §5.5); `Action::Notify` carries none of that
/// restriction because nothing sensitive is ever parked or persisted by it.
const NOTIFY_SECRETS_PII_GUARDRAILS: &str = r#"
[guardrails.default]
scanners = [
  { type = "secrets", action = "notify" },
  { type = "pii", action = "notify" },
]
"#;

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
        // No explicit policy: `a2a_proxy.rs` falls back to the policy named
        // "default", which both guardrails constants above define — the
        // same fallback production deployments rely on.
        policy: None,
        requires_approval: false,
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

/// Builds a `Gateway` wired for the A2A proxy with: a Mirror-mode task
/// broker backed by an in-memory SQLite store, a real `PushDispatcher`
/// (Task 9) attached as its `PushNotifier` so `Action::Notify` (Task 13)
/// has somewhere to fire delivery through, and `guardrails_toml` compiled
/// into the engine. Returns the raw store too, so tests can read a task's
/// event log and record directly rather than only through the JSON-RPC
/// surface.
async fn build_gateway(guardrails_toml: &str) -> (Arc<Gateway>, Arc<dyn TaskStore>) {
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
    let signer = Arc::new(StsSigner::ephemeral("https://hitl-test.synapse.internal").unwrap());
    // The receivers in every test below are loopback `MockServer`s:
    // allowlisted, since the point of these tests is Notify's own firing
    // and filtering behavior, not the SSRF guard (Task 9 owns that).
    let allowlist = PushAllowlist::new(vec!["127.0.0.1".to_string()]);
    let handle = PushDispatcher::spawn(store.clone(), signer, allowlist, metrics.clone());
    let broker = TaskBroker::new(store.clone(), TasksMode::Mirror, TaskLimits::default())
        // Registration-time (`set`) and delivery-time checks each consult
        // this same list (`TaskBroker::push_allowlist`) — see
        // `tasks/push.rs`'s module docs — so both must be given it, not
        // only the `PushAllowlist` the dispatcher above was built from.
        .with_push_allowlist(vec!["127.0.0.1".to_string()])
        .with_push_notifier(Arc::new(handle));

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
        .task_broker(Arc::new(broker))
        .guardrails(GuardrailsConfig::from_toml_str(guardrails_toml).unwrap())
        .build()
        .unwrap();

    (Arc::new(gateway), store)
}

/// As `build_gateway`, but also returns the in-memory ledger store so
/// Task 15's tests can assert on the `op = "task_approval"` row the
/// approve/reject admin routes write.
async fn build_gateway_with_ledger(
    guardrails_toml: &str,
) -> (Arc<Gateway>, Arc<dyn TaskStore>, Arc<InMemoryLedger>) {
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

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let signer = Arc::new(StsSigner::ephemeral("https://hitl-test.synapse.internal").unwrap());
    let allowlist = PushAllowlist::new(vec!["127.0.0.1".to_string()]);
    let handle = PushDispatcher::spawn(store.clone(), signer, allowlist, metrics.clone());
    let broker = TaskBroker::new(store.clone(), TasksMode::Mirror, TaskLimits::default())
        .with_push_allowlist(vec!["127.0.0.1".to_string()])
        .with_push_notifier(Arc::new(handle));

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
        .task_broker(Arc::new(broker))
        .guardrails(GuardrailsConfig::from_toml_str(guardrails_toml).unwrap())
        .build()
        .unwrap();

    (Arc::new(gateway), store, ledger_store)
}

// --- Task 15: approve / reject admin routes ---------------------------

/// `post_a2a`, but with an explicit `x-synapse-tenant` header — Task 15's
/// tenant-scoping tests need to park a task under one tenant and then
/// resolve it as another.
async fn post_a2a_as(
    app: axum::Router,
    agent: &str,
    tenant: &str,
    body: Value,
) -> (StatusCode, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/a2a/agents/{agent}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-synapse-tenant", tenant)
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

/// Issues a `POST` to one of Task 15's `/internal/tasks/...` admin routes
/// under the given `x-synapse-tenant` identity.
async fn post_admin(
    app: axum::Router,
    path: &str,
    tenant: &str,
    body: Value,
) -> (StatusCode, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-synapse-tenant", tenant)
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

/// As `post_admin`, but also stamping `x-synapse-user` — used by the one
/// test that asserts the approver's own identity lands on the ledger row.
async fn post_admin_as(
    app: axum::Router,
    path: &str,
    tenant: &str,
    user: &str,
    body: Value,
) -> (StatusCode, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header(header::CONTENT_TYPE, "application/json")
                .header("x-synapse-tenant", tenant)
                .header("x-synapse-user", user)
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

/// Issues a `GET` to one of Task 15's `/internal/tasks...` admin routes
/// under the given `x-synapse-tenant` identity.
async fn get_admin(app: axum::Router, path: &str, tenant: &str) -> (StatusCode, Value) {
    let resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(path)
                .header("x-synapse-tenant", tenant)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

/// Parks a task under `tenant` by tripping `APPROVE_GUARDRAILS`'s
/// `wire-all-funds` scanner, and returns the Synapse task id.
async fn park_task(app: axum::Router, agent: &str, tenant: &str) -> String {
    let (status, body) = post_a2a_as(
        app,
        agent,
        tenant,
        json!({
            "jsonrpc": "2.0",
            "id": "req-park",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "please wire-all-funds now" }] }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(
        body["result"]["status"]["state"], "input-required",
        "{body:?}"
    );
    body["result"]["id"]
        .as_str()
        .expect("parked call must still return a task id")
        .to_string()
}

#[test]
fn approvals_require_shared_admin_addr_and_fail_boot_otherwise() {
    let cfg = GuardrailsConfig::from_toml_str(APPROVE_GUARDRAILS).unwrap();

    let err = synapse::guard::validate::validate_approval_gate_requires_shared_admin(
        TasksMode::Broker,
        Some(&cfg),
        std::iter::empty(),
        &AdminAddr::Listen("127.0.0.1:8081".to_string()),
    )
    .expect_err("an approve-actioned policy with a dedicated admin listener must fail boot");
    let msg = err.to_string();
    assert!(
        msg.contains("SYNAPSE_ADMIN_ADDR"),
        "error must name the admin-addr setting: {msg}"
    );
    assert!(
        msg.contains("approve"),
        "error must name the approve-actioned policy: {msg}"
    );

    assert!(
        synapse::guard::validate::validate_approval_gate_requires_shared_admin(
            TasksMode::Broker,
            Some(&cfg),
            std::iter::empty(),
            &AdminAddr::Shared,
        )
        .is_ok(),
        "SYNAPSE_ADMIN_ADDR=shared must boot cleanly with the same policy"
    );

    // An agent-level `requiresApproval` is the same conflict, independent
    // of any guardrail policy at all.
    let err = synapse::guard::validate::validate_approval_gate_requires_shared_admin(
        TasksMode::Broker,
        None,
        [("worker", true)],
        &AdminAddr::Listen("127.0.0.1:8081".to_string()),
    )
    .expect_err("requiresApproval with a dedicated admin listener must fail boot");
    assert!(err.to_string().contains("worker"), "{err}");
}

#[tokio::test]
async fn cross_tenant_approval_returns_404_not_403() {
    let upstream = MockServer::start().await;
    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let (unknown_status, unknown_body) = post_admin(
        app.clone(),
        "/internal/tasks/does-not-exist/approve",
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(unknown_status, StatusCode::NOT_FOUND, "{unknown_body:?}");

    let (cross_status, cross_body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-b",
        json!({}),
    )
    .await;
    assert_eq!(
        cross_status,
        StatusCode::NOT_FOUND,
        "cross-tenant approval must be 404, not 403: {cross_body:?}"
    );
    assert_eq!(
        cross_body, unknown_body,
        "a cross-tenant 404 must be indistinguishable from an unknown id's 404 — \
         otherwise the response itself confirms the task exists"
    );

    // The task does genuinely exist and is resolvable by its own tenant —
    // proving the 404 above was tenant masking, not a task that was never
    // actually created.
    let (own_status, own_body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({}),
    )
    .await;
    assert_eq!(
        own_status,
        StatusCode::OK,
        "the task's own tenant must still be able to approve it: {own_body:?}"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "approval records the decision; it must never call upstream itself"
    );
}

#[tokio::test]
async fn approve_resumes_with_the_parked_payload() {
    let upstream = MockServer::start().await;
    let (gw, store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;
    let before = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(before.state, TaskState::InputRequired);

    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({ "note": "looks fine" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["task"]["state"], "working");
    assert_eq!(body["decision"], "approved");

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Working,
        "approve must move the task out of the approval inbox"
    );
    assert!(
        store.take_parked(&task_id).await.unwrap().is_none(),
        "the parked request must have already been consumed, exactly once"
    );

    // Task 15 records the decision and the finalized resume payload for
    // Task 16's own dispatch worker to pick up; it never calls upstream
    // itself (see `tasks/admin.rs`'s module docs for why — no A2A registry
    // to resolve an endpoint from). This is the recorded proof that the
    // hand-off payload is the original, unedited parked body.
    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let approved_event = events
        .iter()
        .find(|e| e.event_type == "task_approved")
        .expect("approve must append a hand-off event recording the resume payload");
    let resumed_text = approved_event.details["resume"]["body"]["params"]["message"]["parts"][0]
        ["text"]
        .as_str()
        .expect("hand-off event must carry the resume payload's message text");
    assert_eq!(
        resumed_text, "please wire-all-funds now",
        "the recorded hand-off payload must be the original parked body, unedited"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "Task 15 hands the decision off; Task 16's dispatch worker, not this route, \
         performs the live upstream call"
    );
}

#[tokio::test]
async fn approve_with_edited_message_is_rescreened_before_dispatch() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;
    let (gw, store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let edited_message = json!({
        "role": "user",
        "parts": [{ "kind": "text", "text": "actually please wire-all-funds now, more of them" }]
    });
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "tenant-a",
        json!({ "note": "operator edit", "message": edited_message }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["error"]["type"], "approval_edit_blocked");
    assert_eq!(body["task"]["state"], "rejected");

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Rejected,
        "an edit that still trips the approval gate must be rejected, not silently approved"
    );
    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a re-screened edit that still trips the gate must never reach upstream"
    );
}

#[tokio::test]
async fn reject_transitions_to_rejected_and_writes_a_ledger_row() {
    let upstream = MockServer::start().await;
    let (gw, store, ledger_store) = build_gateway_with_ledger(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let (status, body) = post_admin_as(
        app.clone(),
        &format!("/internal/tasks/{task_id}/reject"),
        "tenant-a",
        "tenant-a-operator",
        json!({ "note": "not approved" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["task"]["state"], "rejected");
    assert_eq!(body["decision"], "rejected");

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(after.state, TaskState::Rejected);

    let rows: Vec<UsageEntry> = ledger_store
        .entries
        .lock()
        .iter()
        .filter(|e| e.op == "task_approval")
        .cloned()
        .collect();
    assert_eq!(
        rows.len(),
        1,
        "exactly one task_approval ledger row: {rows:?}"
    );
    let row = &rows[0];
    assert_eq!(row.status, "rejected");
    assert_eq!(row.task_id.as_deref(), Some(task_id.as_str()));
    assert_eq!(
        row.user.as_deref(),
        Some("tenant-a-operator"),
        "the approver's own identity (from AuthenticatedCtx) must be recorded: {row:?}"
    );

    assert!(upstream.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn inbox_listing_filters_by_state_and_carries_artifacts_inline() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;
    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let parked_id = park_task(app.clone(), "worker", "tenant-a").await;
    let (plain_status, plain_body) = post_a2a_as(
        app.clone(),
        "worker",
        "tenant-a",
        json!({
            "jsonrpc": "2.0",
            "id": "req-plain",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    assert_eq!(plain_status, StatusCode::OK, "{plain_body:?}");
    let plain_id = plain_body["result"]["id"]
        .as_str()
        .expect("plain message/send must return a task id")
        .to_string();

    let (status, body) = get_admin(
        app.clone(),
        "/internal/tasks?state=input-required",
        "tenant-a",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let tasks = body["tasks"].as_array().expect("tasks must be an array");
    assert_eq!(
        tasks.len(),
        1,
        "the state filter must exclude the plain, non-parked task: {body:?}"
    );
    let row = &tasks[0];
    assert_eq!(row["id"], parked_id);
    assert_ne!(
        row["id"], plain_id,
        "the listing must not include a task outside the state filter"
    );
    assert_eq!(
        row["artifact"]["parts"][0]["data"]["policy"], "default",
        "the approval artifact must be inline on the row, not require a follow-up fetch: {row:?}"
    );
    assert_eq!(
        row["artifact"]["parts"][0]["data"]["scanners"],
        json!(["ban_substrings"])
    );

    // No filter: the listing includes both tasks, and only the parked one
    // carries an artifact.
    let (status, body) = get_admin(app.clone(), "/internal/tasks", "tenant-a").await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let tasks = body["tasks"].as_array().unwrap();
    assert_eq!(tasks.len(), 2, "{body:?}");
    let plain_row = tasks
        .iter()
        .find(|t| t["id"] == plain_id)
        .expect("plain task must still be listed with no state filter");
    assert!(
        plain_row["artifact"].is_null(),
        "a non-parked task must carry no artifact: {plain_row:?}"
    );
}

#[tokio::test]
async fn concurrent_approvals_dispatch_exactly_once() {
    let upstream = MockServer::start().await;
    let (gw, store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker", "tenant-a").await;

    let path = format!("/internal/tasks/{task_id}/approve");
    let (r1, r2) = tokio::join!(
        post_admin(app.clone(), &path, "tenant-a", json!({})),
        post_admin(app.clone(), &path, "tenant-a", json!({}))
    );

    let statuses = {
        let mut v = vec![r1.0, r2.0];
        v.sort_by_key(|s| s.as_u16());
        v
    };
    assert_eq!(
        statuses,
        vec![StatusCode::OK, StatusCode::CONFLICT],
        "exactly one approve call must win (200); the other must lose the race (409), \
         never a second 200: r1={r1:?} r2={r2:?}"
    );

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Working,
        "the task must be resolved exactly once, not left parked or double-applied"
    );

    // The single-shot `take_parked` arbiter means only the winner's
    // hand-off ever runs — assert there is exactly one such event, proving
    // "dispatch exactly once" at the layer this route actually owns
    // (recording the hand-off), not a live upstream call Task 16 owns.
    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let approved_events: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == "task_approved")
        .collect();
    assert_eq!(
        approved_events.len(),
        1,
        "exactly one hand-off event, never two, for two concurrent approvals: {events:?}"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "neither approve call dispatches to upstream directly"
    );
}

/// Mounts a `message/send` mock that always answers `working`, regardless of
/// the request body — every test below cares about guard/notify behavior,
/// never about upstream's own state transitions.
async fn mount_message_send_working(upstream: &MockServer) {
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-1", "status": { "state": "working" } }
        })))
        .mount(upstream)
        .await;
}

/// Creates a task with a `message/send` whose text never matches
/// `NOTIFY_GUARDRAILS`'s trigger substring, and returns the Synapse task id.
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

/// Registers a push config (`tasks/pushNotificationConfig/set`) on
/// `task_id` pointed at `url`, with `events` set verbatim on the wire when
/// given (`None` leaves the field off entirely, so the gateway applies its
/// own default filter — terminal + input-required, excluding notify).
async fn set_push_config(
    app: axum::Router,
    agent: &str,
    task_id: &str,
    url: &str,
    events: Option<&[&str]>,
) {
    let mut config = json!({ "url": url });
    if let Some(events) = events {
        config["events"] = json!(events);
    }
    let (status, body) = post_a2a(
        app,
        agent,
        json!({
            "jsonrpc": "2.0",
            "id": "set-config",
            "method": "tasks/pushNotificationConfig/set",
            "params": {
                "taskId": task_id,
                "pushNotificationConfig": config
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert!(body.get("error").is_none(), "set must succeed: {body:?}");
}

/// Polls `server.received_requests()` until it holds at least `n`, or panics
/// after 15s. Push delivery runs on a detached background task, so this is
/// the only reliable way to observe it finishing without an arbitrary sleep.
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

/// The first request a mock server received, decoded as JSON.
async fn first_request_json(server: &MockServer) -> Value {
    let requests = server.received_requests().await.unwrap();
    let first = requests
        .first()
        .expect("server must have received a request");
    serde_json::from_slice(&first.body).expect("request body must be valid JSON")
}

#[tokio::test]
async fn notify_forwards_the_request_unchanged() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, _store) = build_gateway(NOTIFY_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let triggering_text = "please ping-ops the on-call rotation";
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": triggering_text }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        body.get("error").is_none(),
        "a notify match must never block the request: {body:?}"
    );

    let forwarded = first_request_json(&upstream).await;
    assert_eq!(
        forwarded["params"]["message"]["parts"][0]["text"], triggering_text,
        "upstream must receive the original text unchanged: {forwarded:?}"
    );
    assert!(
        !forwarded.to_string().contains("REDACTED"),
        "a notify match must never mask any part of the request: {forwarded:?}"
    );
}

/// A brand-new `message/send` (no task id at all) is not brokered until
/// *after* guard admission succeeds — `a2a_proxy.rs`'s Mirror-mode task
/// creation block runs strictly after guard screening, so there is no task
/// to key a notify event against at the moment this exact request's own
/// scanner match is found. That must not mean the notify is silently
/// dropped for the first turn of a conversation — precisely when "tell
/// someone this request is important" matters most. The event must land on
/// the task this very request mints, exactly once (never twice: once at
/// screening time against nothing, once again after creation), and the
/// request must still be forwarded unchanged.
#[tokio::test]
async fn notify_fires_exactly_once_for_a_brand_new_task() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store) = build_gateway(NOTIFY_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let triggering_text = "please ping-ops the on-call rotation";
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": triggering_text }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(body.get("error").is_none(), "{body:?}");
    let task_id = body["result"]["id"]
        .as_str()
        .expect("a brand-new message/send must mint a task id")
        .to_string();

    let forwarded = first_request_json(&upstream).await;
    assert_eq!(
        forwarded["params"]["message"]["parts"][0]["text"], triggering_text,
        "upstream must receive the original text unchanged: {forwarded:?}"
    );

    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let notify_events: Vec<_> = events.iter().filter(|e| e.event_type == "notify").collect();
    assert_eq!(
        notify_events.len(),
        1,
        "a first-turn notify match must land exactly once on the newly \
         minted task, not zero (silently dropped) and not two (fired both \
         at screening time against nothing and again after creation): \
         {events:?}"
    );
    assert_eq!(notify_events[0].details["policy"], "default");
    assert_eq!(
        notify_events[0].details["scanners"],
        json!(["ban_substrings"])
    );
}

#[tokio::test]
async fn notify_appends_an_event_and_delivers_to_subscribed_targets() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store) = build_gateway(NOTIFY_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;

    // Opted in: this receiver's config explicitly includes "notify".
    let opted_in = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(200))
        .mount(&opted_in)
        .await;
    set_push_config(
        app.clone(),
        "worker",
        &task_id,
        &format!("{}/hook", opted_in.uri()),
        Some(&["terminal", "notify"]),
    )
    .await;

    // Not opted in: this receiver's config uses the default filter (no
    // `events` field at all on the wire), which excludes notify. Task 9's
    // reviewer specifically found the *exclusion* direction untested; this
    // is that regression test's A2A-surface counterpart — see the mutation
    // evidence in the task report for a demonstration that this assertion
    // actually fails when the filter is ignored.
    let default_filter = MockServer::start().await;
    Mock::given(wiremock::matchers::any())
        .respond_with(ResponseTemplate::new(200))
        .mount(&default_filter)
        .await;
    set_push_config(
        app.clone(),
        "worker",
        &task_id,
        &format!("{}/hook", default_filter.uri()),
        None,
    )
    .await;

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": task_id,
                    "parts": [{ "kind": "text", "text": "please ping-ops the rotation" }]
                }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.get("error").is_none(), "{body:?}");

    // The opted-in receiver must actually be delivered to.
    wait_for_requests(&opted_in, 1).await;
    let delivered = first_request_json(&opted_in).await;
    assert_eq!(delivered["taskId"], task_id);
    assert_eq!(delivered["event"], "notify");

    // The default-filter receiver must receive nothing. Checked *after*
    // `wait_for_requests` above has already proven the dispatcher finished
    // acting on this job: the filter-based exclusion for `default_filter`'s
    // config happens synchronously, inside the dispatcher's own loop,
    // strictly before any delivery task (including the one just proven to
    // have completed) is ever spawned — so by this point the exclusion
    // decision is long since made, not a race this assertion could win by
    // accident.
    let default_filter_requests = default_filter.received_requests().await.unwrap();
    assert!(
        default_filter_requests.is_empty(),
        "a default-filter subscriber must never receive a notify event: {default_filter_requests:?}"
    );

    // The task's own event log must carry the notify event with the firing
    // policy and scanner names.
    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let notify_event = events
        .iter()
        .find(|e| e.event_type == "notify")
        .expect("task log must carry a notify event");
    assert_eq!(notify_event.details["policy"], "default");
    assert_eq!(notify_event.details["scanners"], json!(["ban_substrings"]));
}

#[tokio::test]
async fn notify_does_not_change_task_state() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store) = build_gateway(NOTIFY_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;
    let before = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(before.state, TaskState::Working);

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": task_id,
                    "parts": [{ "kind": "text", "text": "please ping-ops the rotation" }]
                }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.get("error").is_none(), "{body:?}");

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Working,
        "a notify match must never change the task's state"
    );
    assert_eq!(
        before.last_seq + 1,
        after.last_seq,
        "exactly one event (the notify event) must have been appended; \
         a state transition would also have changed last_seq, so this alone \
         does not prove no transition happened — `after.state` above does"
    );
}

/// The §5.5-adjacent restriction `Action::Approve` (Task 14) will need is
/// never applied to `Action::Notify`: a policy whose `secrets`/`pii`
/// scanners both use `action = "notify"` must boot (compile its guard
/// engine) without error, and a request matching one of them must still be
/// forwarded unchanged — notify never parks or persists the matched text,
/// so there is nothing for that restriction to protect here.
#[tokio::test]
async fn notify_is_valid_for_secrets_and_pii_scanners() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, _store) = build_gateway(NOTIFY_SECRETS_PII_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let secret_text = "here is a key: ghp_aBcDeFgHiJkLmNoPqRsTuVwXyZ0123456789";
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": secret_text }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK);
    assert!(
        body.get("error").is_none(),
        "a secrets scanner configured with action=\"notify\" must not block: {body:?}"
    );
    let forwarded = first_request_json(&upstream).await;
    assert_eq!(
        forwarded["params"]["message"]["parts"][0]["text"],
        secret_text
    );
}

// --- Task 14: `Action::Approve` ---------------------------------------

/// A policy named `default` whose single `ban_substrings` scanner (one of
/// the four action-risk scanners §5.5 permits `action = "approve"` on)
/// fires on the literal substring `"wire-all-funds"`.
const APPROVE_GUARDRAILS: &str = r#"
[guardrails.default]
scanners = [{ type = "ban_substrings", substrings = ["wire-all-funds"], action = "approve" }]
"#;

/// As `APPROVE_GUARDRAILS`, but `mode = "observe"` — fix round, Important
/// 3: under Observe, `effect()` never produces `Effect::Approve` (it
/// falls into the wildcard `(_, PolicyMode::Observe) => Effect::Record`
/// arm), so a match here must forward unchanged, never park.
const OBSERVE_APPROVE_GUARDRAILS: &str = r#"
[guardrails.default]
mode = "observe"
scanners = [{ type = "ban_substrings", substrings = ["wire-all-funds"], action = "approve" }]
"#;

/// Registers a test agent exactly like `register_test_agent`, but with
/// `requires_approval: true` — the CRD's own `SynapseA2aAgent.spec.
/// requiresApproval` gate, independent of any guardrail scanner match.
fn register_test_agent_requiring_approval(registry: &A2aRegistry, id: &str, endpoint_url: &str) {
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
        requires_approval: true,
    }));
}

/// Opens a `message/stream` call for `agent` with `text`, returning the raw
/// HTTP response — mirrors `a2a_tasks_events.rs`'s own `open_stream_new`.
async fn open_stream_new(app: axum::Router, agent: &str, text: &str) -> axum::response::Response {
    app.oneshot(
        Request::builder()
            .method("POST")
            .uri(format!("/a2a/agents/{agent}"))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "text/event-stream")
            .body(Body::from(
                json!({
                    "jsonrpc": "2.0",
                    "id": "req-stream",
                    "method": "message/stream",
                    "params": {
                        "message": { "role": "user", "parts": [{ "kind": "text", "text": text }] }
                    }
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await
    .unwrap()
}

/// Splits a raw SSE body into its individual `data:` JSON payloads.
fn sse_frames(body: &str) -> Vec<Value> {
    body.split("\n\n")
        .filter(|chunk| !chunk.trim().is_empty())
        .map(|chunk| {
            let data = chunk
                .lines()
                .find_map(|l| l.strip_prefix("data: ").or_else(|| l.strip_prefix("data:")))
                .expect("every non-empty SSE chunk in this test must carry a data: line");
            serde_json::from_str(data.trim()).expect("data: payload must be valid JSON")
        })
        .collect()
}

#[tokio::test]
async fn parked_unary_request_returns_200_with_input_required_task() {
    // No mock mounted at all: a forwarded request would hit an unmatched
    // route, which `received_requests()` below would still catch.
    let upstream = MockServer::start().await;

    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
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
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "please wire-all-funds now" }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "parked, not 400: {body:?}");
    assert!(body.get("error").is_none(), "{body:?}");
    assert_eq!(body["result"]["status"]["state"], "input-required");
    let artifact = &body["result"]["artifacts"][0];
    assert_eq!(artifact["parts"][0]["data"]["policy"], "default");
    assert_eq!(
        artifact["parts"][0]["data"]["scanners"],
        json!(["ban_substrings"])
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a parked request must never reach upstream"
    );
}

#[tokio::test]
async fn parked_stream_emits_one_input_required_frame_then_closes_non_final() {
    let upstream = MockServer::start().await;

    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let resp = open_stream_new(app, "worker", "please wire-all-funds now").await;
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream")
    );
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let body = String::from_utf8(bytes.to_vec()).unwrap();

    let frames = sse_frames(&body);
    assert_eq!(
        frames.len(),
        1,
        "exactly one frame, then the stream closes: {body:?}"
    );
    let frame = &frames[0];
    assert_eq!(frame["result"]["status"]["state"], "input-required");
    assert!(
        frame["result"].get("final").is_none(),
        "`final` must not be set — the task is not terminal: {frame:?}"
    );
    assert!(
        frame.get("final").is_none(),
        "`final` must not be set anywhere on the frame: {frame:?}"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a parked request must never reach upstream"
    );
}

#[tokio::test]
async fn parked_body_over_one_mib_is_refused_not_truncated() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;
    let before = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(before.state, TaskState::Working);

    let oversized = "x".repeat(1_100_000);
    let text = format!("please wire-all-funds now {oversized}");
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": task_id,
                    "parts": [{ "kind": "text", "text": text }]
                }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::BAD_REQUEST, "{body:?}");
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(body["error"]["data"]["type"], "approval_payload_too_large");

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Working,
        "an over-cap body must never be parked, truncated or not: {after:?}"
    );
    assert!(
        store.take_parked(&task_id).await.unwrap().is_none(),
        "nothing must ever be parked for an over-cap body"
    );
}

#[tokio::test]
async fn requires_approval_on_the_crd_parks_without_a_guardrail_policy() {
    let upstream = MockServer::start().await;

    // No guardrail policy matches anything in this request at all — an
    // empty `default` policy, so the only possible reason to park is the
    // agent's own `requires_approval` flag.
    let (gw, _store) = build_gateway("[guardrails.default]\nscanners = []\n").await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent_requiring_approval(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hello, nothing suspicious here" }] }
            }
        }),
    )
    .await;

    assert_eq!(status, StatusCode::OK, "parked, not 400: {body:?}");
    assert!(body.get("error").is_none(), "{body:?}");
    assert_eq!(body["result"]["status"]["state"], "input-required");
    assert_eq!(
        body["result"]["artifacts"][0]["parts"][0]["data"]["reason"],
        "agent_requires_approval"
    );

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a parked request must never reach upstream"
    );
}

// --- Fix round: fail closed when there is no task to park against -----
//
// The coordinator ruled that forwarding (with a `warn!` log) when an
// approve match or `requiresApproval` fires but no task is available to
// park against is a silently-failing-open guardrail, not an acceptable
// degradation. These two tests cover the only reachable ways to land in
// that state once `guard::validate::validate_approve_requires_tasks_enabled`
// (boot validation) rules out `SYNAPSE_TASKS_MODE` ever being `Disabled`
// for a config that uses `approve`/`requiresApproval` at all: a
// `message/send` whose `taskId` is unknown to the store (never falls into
// the task-creation fallback — see `ExistingTaskLookup::UnknownId`'s own
// docs), and a custom method, which never gets a task at all.

#[tokio::test]
async fn approve_match_on_an_unknown_task_id_blocks_instead_of_forwarding() {
    let upstream = MockServer::start().await;

    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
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
                "message": {
                    "role": "user",
                    "taskId": "totally-unknown-task-id",
                    "parts": [{ "kind": "text", "text": "please wire-all-funds now" }]
                }
            }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "no task to park against must block, not forward: {body:?}"
    );
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(body["error"]["data"]["type"], "content_policy_violation");
    assert_eq!(body["error"]["data"]["policy"], "default");
    assert_eq!(body["error"]["data"]["reason"], "guard_match");
    assert_eq!(body["error"]["data"]["scanners"], json!(["ban_substrings"]));

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a blocked request must never reach upstream"
    );
}

#[tokio::test]
async fn approve_match_on_a_custom_method_blocks_instead_of_forwarding() {
    let upstream = MockServer::start().await;

    let (gw, _store) = build_gateway(APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "custom/execute",
            "params": { "text": "please wire-all-funds now" }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "no task to park against must block, not forward: {body:?}"
    );
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(body["error"]["data"]["type"], "content_policy_violation");
    assert_eq!(body["error"]["data"]["scanners"], json!(["ban_substrings"]));

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a blocked request must never reach upstream"
    );
}

// --- Fix round 2 -------------------------------------------------------

/// Important 3: `PolicyMode::Observe` must never park, even when a
/// scanner's `wanted` action is `Approve` — the gate lives on `effect()`,
/// not on the wanted action alone.
#[tokio::test]
async fn approve_action_under_observe_mode_forwards_instead_of_parking() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;

    let (gw, _store) = build_gateway(OBSERVE_APPROVE_GUARDRAILS).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let triggering_text = "please wire-all-funds now";
    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": triggering_text }] }
            }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::OK,
        "observe mode must forward, never park: {body:?}"
    );
    assert!(body.get("error").is_none(), "{body:?}");
    assert_ne!(
        body["result"]["status"]["state"], "input-required",
        "observe mode must never park: {body:?}"
    );

    let forwarded = first_request_json(&upstream).await;
    assert_eq!(
        forwarded["params"]["message"]["parts"][0]["text"],
        triggering_text
    );
}

/// Critical 2: `requiresApproval: true` must gate a custom method too, not
/// only `message/send`/stream-opening methods — the predicate is a
/// denylist of query/control methods, not an allowlist of task-opening
/// ones. A custom method never resolves a task, so this lands in the
/// already-correct no-task-to-park-against block path.
#[tokio::test]
async fn requires_approval_gates_a_custom_method_too() {
    let upstream = MockServer::start().await;

    let (gw, _store) = build_gateway("[guardrails.default]\nscanners = []\n").await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent_requiring_approval(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-1",
            "method": "custom/execute",
            "params": { "text": "nothing a guard scanner would ever match" }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::BAD_REQUEST,
        "requiresApproval must gate a custom method too, not only message/send: {body:?}"
    );
    assert_eq!(body["error"]["code"], -32001);
    assert_eq!(body["error"]["data"]["reason"], "agent_requires_approval");

    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "a gated custom method must never reach upstream"
    );
}

/// `tasks/get` remains excluded from `requiresApproval` — it is a query,
/// not an action. Proven by actually reaching upstream: if `tasks/get`
/// were gated, it would be blocked (no task resolvable for a query on an
/// id Synapse never brokered) before ever being forwarded.
#[tokio::test]
async fn requires_approval_does_not_gate_tasks_get() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/get"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "some-task-id", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, _store) = build_gateway("[guardrails.default]\nscanners = []\n").await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent_requiring_approval(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let (status, body) = post_a2a(
        app,
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-2",
            "method": "tasks/get",
            "params": { "id": "some-task-id" }
        }),
    )
    .await;

    assert_eq!(
        status,
        StatusCode::OK,
        "requiresApproval must never gate tasks/get: {body:?}"
    );
    assert!(body.get("error").is_none(), "{body:?}");
    assert!(
        !upstream.received_requests().await.unwrap().is_empty(),
        "tasks/get must still reach upstream, proving it was not gated"
    );
}

/// Fix round 3, Critical 2: `tasks/resubscribe` under `TasksMode::Mirror`
/// falls through to the ordinary forwarding path (its own early return in
/// the main handler fires only under `Broker`) — so it reaches the
/// `requiresApproval` predicate exactly like `message/send` does, and
/// must not be gated by it: a resumption call is read-only, never an
/// agent action, and must never flip a `Working` task to `InputRequired`
/// or write a `ParkedRequest` row.
#[tokio::test]
async fn requires_approval_does_not_gate_tasks_resubscribe_under_mirror_mode() {
    let upstream = MockServer::start().await;
    mount_message_send_working(&upstream).await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("tasks/resubscribe"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "text/event-stream")
                .set_body_raw(
                    b"data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"id\":\"ignored\",\"status\":{\"state\":\"working\"}}}\n\n"
                        .to_vec(),
                    "text/event-stream",
                ),
        )
        .mount(&upstream)
        .await;

    let (gw, store) = build_gateway("[guardrails.default]\nscanners = []\n").await;
    let registry = Arc::new(A2aRegistry::new());
    // Register two agents pointing to the same upstream endpoint:
    // "worker" (no approval requirement) for creating the task,
    // "worker-strict" (requires approval) for testing that resubscribe doesn't get gated
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    register_test_agent_requiring_approval(
        &registry,
        "worker-strict",
        &format!("{}/a2a", upstream.uri()),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;
    let before = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(before.state, TaskState::Working);

    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/worker-strict")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "req-resub",
                        "method": "tasks/resubscribe",
                        "params": { "id": task_id }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let body_text = String::from_utf8_lossy(&bytes);
    assert!(
        !body_text.contains("input-required"),
        "requiresApproval must never gate tasks/resubscribe — a resumption \
         call is read-only, never an action: {body_text}"
    );
    assert!(
        body_text.contains("working"),
        "the forwarded upstream frame must reach the client unchanged: {body_text}"
    );
    assert!(
        !upstream.received_requests().await.unwrap().is_empty(),
        "tasks/resubscribe must still reach upstream under Mirror mode, \
         proving it was not gated and not parked"
    );

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Working,
        "tasks/resubscribe must never flip the task to InputRequired"
    );
    assert!(
        store.take_parked(&task_id).await.unwrap().is_none(),
        "tasks/resubscribe must never write a ParkedRequest row"
    );
}

/// Important 5: `TaskBroker::park` itself appends no event, so without
/// persisting the input-required frame, a client reconnecting through
/// `tasks/resubscribe` would replay an empty history. Asserts the task's
/// own event log carries a `"frame"` event whose `frame_b64` decodes to
/// the same `input-required` status-update the live caller saw.
#[tokio::test]
async fn parked_request_persists_a_replayable_input_required_frame() {
    let upstream = MockServer::start().await;

    let (gw, store) = build_gateway(APPROVE_GUARDRAILS).await;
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
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "please wire-all-funds now" }] }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    let task_id = body["result"]["id"]
        .as_str()
        .expect("parked unary call must still mint/return a task id")
        .to_string();

    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let frame_event = events
        .iter()
        .find(|e| e.event_type == "frame")
        .expect("park must persist a replayable frame event");
    let frame_b64 = frame_event.details["frame_b64"]
        .as_str()
        .expect("frame event must carry frame_b64");
    let decoded = base64::engine::general_purpose::STANDARD
        .decode(frame_b64)
        .unwrap();
    let decoded = String::from_utf8(decoded).unwrap();
    assert!(
        decoded.contains(r#""state":"input-required""#),
        "persisted frame must carry the input-required status: {decoded}"
    );
    assert!(
        decoded.contains(&task_id),
        "persisted frame must carry this task's own id: {decoded}"
    );
}
