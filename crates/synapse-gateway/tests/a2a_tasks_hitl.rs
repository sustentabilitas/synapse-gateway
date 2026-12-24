//! Task 13: `Action::Notify` — the non-blocking half of human-in-the-loop
//! (spec's HITL milestone). Opens the milestone deliberately alone: Notify
//! carries none of the parking machinery `Approve`/`Question` (Tasks 14+)
//! will need, so it needs no new store surface — only the existing `Action`
//! enum, the existing `PushDispatcher`/`PushEvent::Notify` wiring (Task 9),
//! and the existing event log (`append_event`, Task 10).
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
use http_body_util::BodyExt;
use serde_json::{json, Value};
use synapse::auth::GatewayAuth;
use synapse::gateway::Gateway;
use synapse::guard::GuardrailsConfig;
use synapse::ledger::{InMemoryLedger, LedgerHandle, LedgerStore};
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
