//! Task 17 (spec §5.7, live-path gap): the replica brokering a *live*
//! upstream call — a `message/send`/`message/stream` continuation, or a
//! `tasks/cancel` — claims the task's lease exactly like `tasks::dispatch`'s
//! background worker already does, under owner `live-{replica_id()}`.
//!
//! Three behaviors, each with its own test below:
//! - Two replicas (here: two concurrent requests against one in-process
//!   gateway, which is all a `LeaseGuard::acquire` CAS can tell apart from
//!   two different pods) racing the *same* task's continuation both still
//!   broker upstream — Ruling G: the lease is advisory on the live path,
//!   never a reason to fail a legitimate client call — and the loser is
//!   counted via `synapse_a2a_task_lease_contention_total`.
//! - A streaming continuation's lease is held for the stream's own
//!   lifetime (not just the request handler's), and is actually released
//!   once the stream ends, freeing the row for a later `expected: None`
//!   claim.
//! - A live claim on one task does not perturb the dispatcher's own
//!   exactly-once guarantee on a *different* task — the two lease claims
//!   never share a row, so neither can starve or preempt the other.
//!
//! Gated on both `server` (the proxy itself) and `tasks-sqlite` (this
//! file's own store backend), matching every other `a2a_tasks_*`
//! integration file in this plan, so `cargo test --workspace` under default
//! features (which do not include `tasks-sqlite`) compiles this file as an
//! empty, trivially-passing crate rather than failing to resolve
//! `synapse::tasks::sqlite`.
#![cfg(all(feature = "server", feature = "tasks-sqlite"))]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{header, Request, StatusCode};
use axum::Router;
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
use synapse::tasks::dispatch::{DispatchClients, DispatchWorker};
use synapse::tasks::machine::TaskBroker;
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse::telemetry::{scrape, test_metrics, MetricsExporter};
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_task_store::{LeaseClaim, TaskState, TaskStore};
use tower::ServiceExt;
use wiremock::{Match, Mock, MockServer, Request as WireRequest, ResponseTemplate};

/// Matches a mocked upstream call whose JSON-RPC `method` field (anywhere in
/// the raw body) equals `needle` — mirrors `a2a_tasks_mirror.rs`'s own
/// `MethodIs`, duplicated here because integration test files are separate
/// crates and cannot share helpers.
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

/// Matches a `message/send` whose `params.message` carries no `taskId` — a
/// brand-new message, as opposed to one continuing an existing task.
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

/// Builds a `Gateway` wired for the A2A proxy under `mode`'s task broker
/// (backed by its own in-memory `SqliteTaskStore`) and `limits`, optionally
/// with `guardrails_toml` (Task 14's approval gate, needed only by the
/// cross-task test below). Returns the gateway, the store, the broker
/// itself (`Gateway::task_broker` is `pub(crate)`), the in-memory ledger,
/// and the live `MetricsExporter` for Prometheus-text assertions.
async fn build_gateway(
    mode: TasksMode,
    limits: TaskLimits,
    guardrails_toml: Option<&str>,
) -> (
    Arc<Gateway>,
    Arc<dyn TaskStore>,
    Arc<TaskBroker>,
    Arc<InMemoryLedger>,
    MetricsExporter,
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
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let broker = Arc::new(TaskBroker::new(store.clone(), mode, limits));

    let mut builder = Gateway::builder()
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
        .task_broker(broker.clone());
    if let Some(toml) = guardrails_toml {
        builder = builder.guardrails(GuardrailsConfig::from_toml_str(toml).unwrap());
    }

    (
        Arc::new(builder.build().unwrap()),
        store,
        broker,
        ledger_store,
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

/// Creates a task via an ordinary `message/send` and returns its
/// Synapse-minted id.
async fn create_task(app: axum::Router, agent: &str) -> String {
    let (status, body) = post_a2a(
        app,
        agent,
        json!({
            "jsonrpc": "2.0",
            "id": "create",
            "method": "message/send",
            "params": {
                "message": { "role": "user", "parts": [{ "kind": "text", "text": "hi" }] }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    body["result"]["id"]
        .as_str()
        .expect("message/send must mint a task id")
        .to_string()
}

async fn wait_for_task_state(
    store: &Arc<dyn TaskStore>,
    task_id: &str,
    predicate: impl Fn(TaskState) -> bool,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(Some(record)) = store.get(task_id).await {
                if predicate(record.state) {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for task state");
}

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

/// RED evidence: before this task's change, the live path never called
/// `LeaseGuard::acquire` at all, so `synapse_a2a_task_lease_contention_total`
/// never existed and no CAS was ever contended — both continuations below
/// would simply reach upstream with neither claiming anything, and the
/// `prom.lines().any(...)` assertion for the contention counter would fail
/// outright (the metric line would not exist in the scrape at all).
///
/// Races genuinely: both continuation calls are launched together via
/// `tokio::join!` against the same running gateway, so which one's
/// `claim_lease(expected: None)` CAS actually lands first is decided by the
/// real async scheduler and the real store, not by this test's own
/// ordering. The upstream's continuation response carries a short
/// `set_delay` purely to widen the window the winner's lease is held
/// across — long enough that the loser's CAS (reached after its own, much
/// cheaper, admission checks) reliably overlaps it — without changing what
/// is being raced: the real CAS, under real concurrent access.
#[tokio::test]
async fn two_concurrent_continuations_on_the_same_task_both_broker_and_the_loser_is_counted() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(NewMessageSend)
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 0,
            "result": { "id": "upstream-race-create", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(ContinuationMessageSend)
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": { "id": "upstream-race-continue", "status": { "state": "working" } }
                }))
                .set_delay(Duration::from_millis(250)),
        )
        .mount(&upstream)
        .await;

    let (gw, _store, _broker, _ledger, exporter) =
        build_gateway(TasksMode::Mirror, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;

    async fn continue_task(app: axum::Router, task_id: String) -> (StatusCode, Value) {
        post_a2a(
            app,
            "worker",
            json!({
                "jsonrpc": "2.0",
                "id": "req-continue",
                "method": "message/send",
                "params": {
                    "message": {
                        "role": "user",
                        "taskId": task_id,
                        "parts": [{ "kind": "text", "text": "continuing" }]
                    }
                }
            }),
        )
        .await
    }

    let ((status1, body1), (status2, body2)) = tokio::join!(
        continue_task(app.clone(), task_id.clone()),
        continue_task(app.clone(), task_id.clone())
    );

    // Ruling G: lease contention is advisory on the live path — neither
    // concurrent caller is ever failed over it.
    assert_eq!(status1, StatusCode::OK, "{body1:?}");
    assert_eq!(status2, StatusCode::OK, "{body2:?}");
    assert_eq!(
        upstream.received_requests().await.unwrap().len(),
        3,
        "the create call plus both continuations must all reach upstream — a lease \
         conflict must never block brokering"
    );

    let prom = scrape(&exporter);
    assert!(
        prom.lines()
            .any(|l| l == "synapse_a2a_task_lease_contention_total 1"),
        "exactly one of the two genuinely concurrent claims on the same task must \
         have lost the CAS and been counted: {prom}"
    );
}

/// Spawns a tiny real upstream A2A agent (not a wiremock canned body — this
/// test needs a genuine streaming body, which wiremock cannot produce) that
/// answers `message/send` with a non-terminal `Task` and `message/stream`
/// with a couple of SSE frames before closing cleanly.
async fn spawn_streaming_upstream() -> std::net::SocketAddr {
    use axum::body::Bytes;
    use axum::routing::post;

    let router = Router::new().route(
        "/a2a",
        post(|body: Bytes| async move {
            let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let method = parsed["method"].as_str().unwrap_or_default();
            let rpc_id = parsed["id"].clone();

            if method == "message/stream" {
                let frames: Vec<Result<Bytes, std::convert::Infallible>> = (0..2)
                    .map(|i| {
                        let payload = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_id,
                            "result": { "id": "upstream-stream-1", "frame_index": i,
                                        "status": { "state": "working" } },
                        });
                        Ok(Bytes::from(format!("data: {payload}\n\n")))
                    })
                    .collect();
                return axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from_stream(futures::stream::iter(frames)))
                    .unwrap();
            }

            let payload = json!({
                "jsonrpc": "2.0",
                "id": rpc_id,
                "result": { "id": "upstream-create-1", "status": { "state": "working" } },
            });
            axum::response::Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(payload.to_string()))
                .unwrap()
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
}

async fn open_stream(app: axum::Router, agent: &str, task_id: &str) -> axum::response::Response {
    let resp = app
        .oneshot(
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
                            "message": {
                                "role": "user",
                                "parts": [{ "kind": "text", "text": "continue" }],
                                "taskId": task_id,
                            }
                        }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    resp
}

/// RED evidence: before this task's change, the live path never claimed
/// anything for a stream either, so `lease_owner` would stay `None`
/// throughout — the first assertion below (taken while the stream is still
/// open) would fail immediately. Tying the claim to the request handler
/// instead of the stream (the bug this test also guards against) would
/// make the *second* assertion fail instead: `oneshot` returning a
/// `Response` already means the handler itself has returned, so if the
/// guard were dropped there rather than with the stream, the lease would
/// already be gone even before the body is drained.
#[tokio::test]
async fn live_streams_lease_is_held_during_the_stream_and_released_when_it_ends() {
    let up_addr = spawn_streaming_upstream().await;
    let (gw, store, _broker, _ledger, _exporter) =
        build_gateway(TasksMode::Mirror, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;

    let resp = open_stream(app, "worker", &task_id).await;

    // The handler has already returned a `Response` at this point, but the
    // body stream has not been touched yet — the lease must already be
    // claimed, proving it is taken before any frame is forwarded, not
    // merely "eventually".
    let mid_stream = store.get(&task_id).await.unwrap().unwrap();
    assert!(
        mid_stream
            .lease_owner
            .as_deref()
            .is_some_and(|o| o.starts_with("live-")),
        "the stream must have already claimed a `live-`-owned lease before \
         any frame is forwarded: {mid_stream:?}"
    );

    // Draining the body to completion drops the `A2aSseStream` (and the
    // `A2aStreamFinalizer`/`LeaseGuard` embedded in it), which must release
    // the lease — not merely let it decay over `lease_ttl`.
    let _ = resp.into_body().collect().await.unwrap().to_bytes();

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if store
                .get(&task_id)
                .await
                .unwrap()
                .unwrap()
                .lease_owner
                .is_none()
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("lease was never released after the stream ended");

    // Not merely "looks released" — a fresh, unrelated claimant's ordinary
    // `expected: None` CAS must actually succeed against the row now.
    let reclaim = store
        .claim_lease(
            &task_id,
            "post-release-claimant",
            None,
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    assert!(
        matches!(reclaim, LeaseClaim::Acquired { .. }),
        "the row must be genuinely free, not just appear so: {reclaim:?}"
    );
}

const APPROVE_GUARDRAILS: &str = r#"
[guardrails.default]
scanners = [{ type = "ban_substrings", substrings = ["wire-all-funds"], action = "approve" }]
"#;

/// Parks a task under `tenant` by tripping `APPROVE_GUARDRAILS`'s
/// `wire-all-funds` scanner, and returns the Synapse task id.
async fn park_task(app: axum::Router, agent: &str) -> String {
    let (status, body) = post_a2a(
        app,
        agent,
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

/// RED evidence: this is a non-regression guard for the cross-task
/// interaction a naive implementation could get wrong — e.g. sharing one
/// lease-owner identity (or any other bit of state) between the live path
/// and the dispatcher such that a live claim on one task's row could be
/// mistaken, by the dispatcher's own exactly-once CAS, for a claim on a
/// *different* task's row. Both `LeaseGuard`s here are acquired against
/// different `task_id`s on the same broker/store at the same time; if a
/// future change ever keyed a lease by owner instead of by task id, this
/// test would start failing (the dispatcher's CAS on the parked task would
/// observe the live path's claim as a conflict, and `dispatched` would stay
/// empty) even though today, with per-task-id CAS, it reliably passes.
#[tokio::test]
async fn a_live_claim_on_one_task_does_not_block_the_dispatchers_exactly_once_on_another() {
    let upstream_x = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-x-1", "status": { "state": "working" } }
        })))
        .mount(&upstream_x)
        .await;

    let upstream_y = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(NewMessageSend)
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 0,
            "result": { "id": "upstream-y-create", "status": { "state": "working" } }
        })))
        .mount(&upstream_y)
        .await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(ContinuationMessageSend)
        .respond_with(
            ResponseTemplate::new(200)
                .set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": { "id": "upstream-y-continue", "status": { "state": "working" } }
                }))
                .set_delay(Duration::from_millis(300)),
        )
        .mount(&upstream_y)
        .await;

    let (gw, store, broker, _ledger, exporter) = build_gateway(
        TasksMode::Mirror,
        TaskLimits::default(),
        Some(APPROVE_GUARDRAILS),
    )
    .await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker-x", &format!("{}/a2a", upstream_x.uri()));
    register_test_agent(&registry, "worker-y", &format!("{}/a2a", upstream_y.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    // Task X: parked, then approved — ready for the dispatcher alone to
    // pick up (no live request holds it).
    let task_x = park_task(app.clone(), "worker-x").await;
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_x}/approve"),
        "default-org",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // Task Y: a live continuation in flight for ~300ms, holding its own
    // `live-`-owned lease, concurrently with the dispatcher's sweep below.
    let task_y = create_task(app.clone(), "worker-y").await;
    let y_app = app.clone();
    let y_task_id = task_y.clone();
    let y_call = tokio::spawn(async move {
        post_a2a(
            y_app,
            "worker-y",
            json!({
                "jsonrpc": "2.0",
                "id": "req-continue-y",
                "method": "message/send",
                "params": {
                    "message": {
                        "role": "user",
                        "taskId": y_task_id,
                        "parts": [{ "kind": "text", "text": "continuing y" }]
                    }
                }
            }),
        )
        .await
    });

    // Started immediately after Y's call, while it is still in flight
    // (the 300ms delay above comfortably outlasts this worker's own 20ms
    // sweep interval) — genuine overlap, not a contrived ordering.
    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(20));

    wait_for_requests(&upstream_x, 1).await;
    wait_for_task_state(&store, &task_x, |s| s == TaskState::Working).await;

    let (y_status, y_body) = y_call.await.unwrap();
    assert_eq!(y_status, StatusCode::OK, "{y_body:?}");

    assert_eq!(
        upstream_x.received_requests().await.unwrap().len(),
        1,
        "the dispatcher must still dispatch the approved task exactly once, \
         undisturbed by a concurrent live claim on an unrelated task"
    );

    let prom = scrape(&exporter);
    assert!(
        !prom
            .lines()
            .any(|l| l.starts_with("synapse_a2a_task_lease_contention_total")),
        "two leases on two different tasks must never collide: {prom}"
    );
}
