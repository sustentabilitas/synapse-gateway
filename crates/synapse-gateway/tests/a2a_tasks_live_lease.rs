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

/// Polls `task_id`'s `lease_owner` until `predicate` is satisfied — the
/// lease-owner counterpart to [`wait_for_task_state`], used by Important 5's
/// fix to observe each side of the cross-task test's own premise (a `live-`-
/// owned row and a `dispatch-`-owned row, each read while genuinely
/// in flight) without racing the exact instant either claim lands.
async fn wait_for_lease_owner(
    store: &Arc<dyn TaskStore>,
    task_id: &str,
    predicate: impl Fn(Option<&str>) -> bool,
) {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Ok(Some(record)) = store.get(task_id).await {
                if predicate(record.lease_owner.as_deref()) {
                    return;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for the expected lease owner");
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

/// Matches a `message/send` whose message text contains `needle` — lets the
/// mock upstream tell the dispatcher's own resumed call (replaying the
/// original parked body verbatim) apart from an unrelated live
/// continuation's own call to the same registered agent.
struct MessageTextContains(&'static str);

impl Match for MessageTextContains {
    fn matches(&self, request: &WireRequest) -> bool {
        std::str::from_utf8(&request.body)
            .ok()
            .and_then(|s| serde_json::from_str::<Value>(s).ok())
            .is_some_and(|v| {
                v["method"] == "message/send"
                    && v["params"]["message"]["parts"][0]["text"]
                        .as_str()
                        .is_some_and(|t| t.contains(self.0))
            })
    }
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
// Minor 2 (Task 17 fix round 1): a genuine race needs real parallelism, not
// cooperative interleaving on one OS thread plus an engineered delay.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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

            if method == "message/stream" || method == "tasks/resubscribe" {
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

/// Spawns a real upstream agent (not wiremock — a genuine SSE body is
/// needed, same reason as [`spawn_streaming_upstream`]) whose `message/
/// stream`/`tasks/resubscribe` response is a **single** SSE frame reporting
/// `completed` directly — no intervening `working` frame at all. This is
/// the exact shape the final fix wave completion brief calls out: `a2a_
/// proxy.rs`'s `promote_working` (`!self.promoted_to_working`) is `true`
/// for the first frame of *every* stream, so `LifecycleWork::apply` still
/// applies `Frame(Working)` before `Frame(Completed)` even when the
/// upstream only ever sent one frame — two `TaskBroker::apply` calls from
/// one upstream frame, the second starting from `before.state == Working`,
/// never `InputRequired`.
async fn spawn_single_frame_completed_upstream() -> std::net::SocketAddr {
    use axum::body::Bytes;
    use axum::routing::post;

    let router = Router::new().route(
        "/a2a",
        post(|body: Bytes| async move {
            let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let method = parsed["method"].as_str().unwrap_or_default();
            let rpc_id = parsed["id"].clone();

            if method == "message/stream" || method == "tasks/resubscribe" {
                let payload = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": { "id": "upstream-single-frame", "status": { "state": "completed" } },
                });
                let frame: Result<Bytes, std::convert::Infallible> =
                    Ok(Bytes::from(format!("data: {payload}\n\n")));
                return axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from_stream(futures::stream::iter(vec![frame])))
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
/// open) would fail immediately.
///
/// Important 4 (Task 17 fix round 1): the *second* half of this test's own
/// claim — that tying the claim to the request handler instead of the
/// stream would also be caught here — did not actually hold. `LeaseGuard::
/// drop` only sends a stop signal; the `release_lease` write happens
/// afterwards, in the detached heartbeat task (`lease.rs`). A
/// handler-scoped counterfactual would have already sent that stop signal
/// by the time `oneshot` returns this `Response` (the handler itself has
/// returned), but reading the store with no real await in between gives
/// the detached task no genuine chance to run first — on a current-thread
/// runtime this prior round's assertion would, per the review, "almost
/// certainly" still read `live-...` and pass regardless. A real await —
/// here, `tokio::time::sleep` for comfortably longer than a release call
/// takes — gives the scheduler an actual opportunity to run that detached
/// task to completion before this assertion reads the store, so a
/// handler-scoped guard's lease really would be gone by the time this
/// checks it. (Verified against the counterfactual itself: temporarily
/// dropping `live_lease` immediately after it is acquired in
/// `a2a_proxy.rs`, rather than moving it into `A2aStreamFinalizer`, makes
/// this exact assertion fail with `lease_owner: None` — see the report.)
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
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
    // body stream has not been touched yet. Hold here across a real await
    // — comfortably longer than a `release_lease` call could possibly take
    // — before asserting: see the doc comment above for why this, and not
    // merely reading the store immediately, is what actually distinguishes
    // a stream-scoped guard from a handler-scoped one.
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mid_stream = store.get(&task_id).await.unwrap().unwrap();
    assert!(
        mid_stream
            .lease_owner
            .as_deref()
            .is_some_and(|o| o.starts_with("live-")),
        "the stream must still hold its `live-`-owned lease well after the \
         handler returned, not merely at the instant it did: {mid_stream:?}"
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
/// interaction a naive implementation could get wrong — e.g. sharing any
/// bit of state (not necessarily the owner string itself) between the
/// live path and the dispatcher such that a live claim on one task's row
/// is somehow able to interfere with the dispatcher's own exactly-once
/// CAS on a *different* task's row. Both `LeaseGuard`s here are acquired
/// against different `task_id`s on the same broker/store at the same
/// time, and genuinely overlap — not merely close in time.
///
/// Important 5 (Task 17 fix round 1) / Minor 5 (fix round 2): the two
/// assertions this test used to end on both pass by construction and are
/// anti-correlated with the mechanism — `upstream_x` getting exactly 1
/// request holds even with the live-path change entirely absent (nothing
/// but the dispatcher ever touches task X), and the contention counter
/// never appearing is *guaranteed* once the mechanism is removed (a
/// counter never incremented is never emitted in a scrape). Neither
/// assertion below is new — they are kept as the dispatch-still-works
/// half of this test — but `wait_for_lease_owner`'s two calls above them
/// (one per task) are what actually make the two-distinct-rows premise
/// observable: task Y's row genuinely `live-`-owned and task X's
/// genuinely `dispatch-`-owned, both read while in flight.
///
/// Minor 5 (fix round 2) also corrects this doc's own prior claim: an
/// earlier version asserted that an owner-*keyed* store (rather than
/// today's per-task-id one) would make this test fail. It would not —
/// `live-{replica_id}` and `dispatch-{replica_id}` are two distinct
/// owner strings regardless of what a lease is keyed on, so no scheme
/// could make this specific pair of claims collide with each other. What
/// this test actually pins is narrower than that: two distinct rows, two
/// distinct owner prefixes, both genuinely held at the same instant.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_live_claim_on_one_task_does_not_block_the_dispatchers_exactly_once_on_another() {
    let upstream_x = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MethodIs("message/send"))
        .respond_with(
            // Important 5: a short delay so the dispatcher's own
            // `LeaseGuard` on X (held across this very call, inside
            // `perform_dispatch`) is still demonstrably in flight by the
            // time the assertions below read the store — without this, a
            // same-process, no-network mock response can return fast
            // enough that the whole dispatch (and the lease release that
            // follows it) is already done before this test ever checks.
            ResponseTemplate::new(200)
                .set_body_json(json!({
                    "jsonrpc": "2.0",
                    "id": 1,
                    "result": { "id": "upstream-x-1", "status": { "state": "working" } }
                }))
                .set_delay(Duration::from_millis(150)),
        )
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

    // Important 5: task Y's row is genuinely `live-`-owned before task X's
    // dispatch is ever observed — the two-distinct-rows premise this test's
    // doc already claimed, now actually read from the store.
    wait_for_lease_owner(&store, &task_y, |o| {
        o.is_some_and(|o| o.starts_with("live-"))
    })
    .await;

    wait_for_requests(&upstream_x, 1).await;
    wait_for_task_state(&store, &task_x, |s| s == TaskState::Working).await;

    // Both claims genuinely overlap: Y's continuation is still in flight
    // (the mock's 300ms delay has not elapsed) while the dispatcher's own
    // `LeaseGuard` on X is held for the whole of `dispatch_approved`,
    // including the upstream call `wait_for_requests` above just
    // observed.
    assert!(
        !y_call.is_finished(),
        "Y's continuation must still be in flight here"
    );
    // Minor 6 (fix round 2): polls with the same 5s budget
    // `wait_for_lease_owner` gives the Y side above, rather than
    // asserting on an immediate `store.get` that was only valid inside
    // the mock's 150ms response delay (measured from `wait_for_requests`
    // returning) — a stall between the two reads would otherwise flake
    // this on a loaded runner, with nothing non-vacuous gained over the
    // wait.
    wait_for_lease_owner(&store, &task_x, |o| {
        o.is_some_and(|o| o.starts_with("dispatch-"))
    })
    .await;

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

/// Critical (Task 17 fix round 1, Ruling I/J): a task approved but not yet
/// dispatched sits at `InputRequired` with `parked == None` — and
/// `input-required` is exactly the A2A signal that invites a client
/// continuation on the same id. If that continuation wins the lease first
/// (Ruling G: never a reason to fail it) and its own response drives the
/// task to `Working` before the dispatcher's sweep ever claims it, the old
/// `state: Some(TaskState::InputRequired)`-only filter in `sweep_once`
/// would never list this row again: `task_approved` stands with no
/// `task_dispatched` marker, forever.
///
/// This test builds exactly that interleaving, deterministically rather
/// than as a race: approve, then run the live continuation to completion
/// (driving `InputRequired -> Working`) *before* any `DispatchWorker` is
/// even spawned, then spawn the dispatcher afterwards and prove it still
/// performs the originally-approved action.
///
/// RED evidence: reverting `sweep_once` to list only `TaskState::
/// InputRequired` (this task's prior behavior) makes
/// `wait_for_requests(&upstream, 2)` below time out — the resume POST
/// (matched by `MessageTextContains("wire-all-funds")`) never reaches
/// upstream, and the task is stranded at `Working` forever, exactly the
/// Critical this round closes. Confirmed by actually reverting `sweep_once`
/// to the single `InputRequired`-only `TaskListFilter` and observing this
/// test fail with that timeout (see the report) before restoring the fix.
#[tokio::test]
async fn an_approved_task_driven_to_working_by_a_live_continuation_is_still_dispatched() {
    let upstream = MockServer::start().await;
    // The dispatcher's own resumed call: the original parked body
    // ("wire-all-funds"), replayed verbatim once the widened sweep finds
    // the row, the lease is won, and the approval is confirmed
    // undispatched.
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MessageTextContains("wire-all-funds"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-resumed", "status": { "state": "completed" } }
        })))
        .mount(&upstream)
        .await;
    // The live continuation that drives InputRequired -> Working before
    // any dispatcher sweep ever runs.
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MessageTextContains("continuing"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": { "id": "upstream-continue", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;

    let (gw, store, broker, _ledger, _exporter) = build_gateway(
        TasksMode::Mirror,
        TaskLimits::default(),
        Some(APPROVE_GUARDRAILS),
    )
    .await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker").await;
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "default-org",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // Deliberately no `DispatchWorker` running yet: this continuation must
    // be the only thing touching this task's lease and state before the
    // dispatcher ever gets a chance to see the approval.
    let (status, body) = post_a2a(
        app.clone(),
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
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["result"]["status"]["state"], "working", "{body:?}");

    // The continuation's own response drove the task to `Working` — the
    // approval is still undispatched (no `task_dispatched` marker, see
    // `pending_approval`), but the pre-fix `sweep_once` would never list
    // this row again.
    let mid = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(mid.state, TaskState::Working, "{mid:?}");

    // The continuation's own lease is released shortly after the request
    // handler returns, not synchronously with it (`LeaseGuard::drop` only
    // sends a stop signal; the detached heartbeat task does the actual
    // `release_lease` write — see Important 4's own doc comment above).
    // Waited for explicitly, rather than asserted immediately, for exactly
    // that reason.
    wait_for_lease_owner(&store, &task_id, |o| o.is_none()).await;

    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));

    wait_for_requests(&upstream, 2).await;
    wait_for_task_state(&store, &task_id, |s| s == TaskState::Completed).await;

    let reqs = upstream.received_requests().await.unwrap();
    let resumed = reqs
        .iter()
        .filter(|r| {
            std::str::from_utf8(&r.body)
                .unwrap()
                .contains("wire-all-funds")
        })
        .count();
    assert_eq!(
        resumed, 1,
        "the dispatcher must still dispatch the approved action exactly \
         once after a live continuation moved the task to Working: {reqs:?}"
    );
}

/// Critical 1 (whole-branch review), **rebuilt** for the final fix wave
/// completion. The test this replaced
/// (`approved_task_completed_by_a_live_continuation_records_the_
/// abandonment`) drove its continuation through plain `message/send` and
/// got a single upstream response that resolved straight to `completed` —
/// one `TaskBroker::apply` call, `before.state == InputRequired` by
/// construction. That shape happened to satisfy the pre-fix guard's
/// `before.state == TaskState::InputRequired` half, so the test passed
/// *because of* the very condition the residual Critical says is wrong,
/// not despite it: real RED evidence (the test failed with that call
/// removed), but no coverage of the actual escape, which is the
/// **streaming** route. On that route, `a2a_proxy.rs`'s `promote_working`
/// (`!self.promoted_to_working`, latched on the first frame of every
/// stream) makes `LifecycleWork::apply` call `TaskBroker::apply` with
/// `Frame(Working)` *before* `Frame(terminal)` even for a stream whose one
/// and only frame is `completed` — so the call that actually loses the
/// approval starts from `before.state == Working`, which the old guard's
/// state check silently let through.
///
/// This test builds exactly that: approve, then open a `message/stream`
/// continuation against a real upstream agent
/// ([`spawn_single_frame_completed_upstream`]) whose entire response is one
/// SSE frame reporting `completed` directly — never `working` — so no
/// `task_dispatched` marker is ever appended and the dispatcher sweep never
/// becomes relevant at all. No `DispatchWorker` runs anywhere in this test:
/// once the task is terminal there is nothing left for one to do, which is
/// exactly the point — the only question this test asks is whether the
/// lost approval is recorded.
///
/// RED evidence: against the guard as it stood before this fix
/// (`before.state != TaskState::InputRequired || !to.is_terminal()`), this
/// test fails — the stream's first `apply` call (`Frame(Working)`) finds
/// `to` non-terminal and returns `false`; its second call (`Frame(
/// Completed)`) finds `before.state == Working`, not `InputRequired`, and
/// also returns `false`. No `task_approval_abandoned` event is appended and
/// the metric never appears in the scrape, even though the task reaches
/// `Completed` and the approval is genuinely lost. Confirmed by reverting
/// `record_abandoned_approval_if_any`'s guard to that exact condition and
/// observing all three assertions below fail, before restoring the fix
/// (`to.is_terminal()` alone).
#[tokio::test]
async fn a_single_frame_stream_resolving_straight_to_completed_records_the_abandonment() {
    let up_addr = spawn_single_frame_completed_upstream().await;

    let (gw, store, _broker, _ledger, exporter) = build_gateway(
        TasksMode::Mirror,
        TaskLimits::default(),
        Some(APPROVE_GUARDRAILS),
    )
    .await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    // `park_task`'s own `message/send` trips the guard before any upstream
    // call is made, so this never reaches `up_addr` — the mock only ever
    // sees the streaming continuation below.
    let task_id = park_task(app.clone(), "worker").await;
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "default-org",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // Deliberately no `DispatchWorker` anywhere in this test: this
    // streaming continuation is the only actor that ever touches this task
    // again, and the row is unleased between the approval above and here —
    // a clean lease acquisition, not a contention case.
    let resp = open_stream(app.clone(), "worker", &task_id).await;
    let _ = resp.into_body().collect().await.unwrap().to_bytes();

    wait_for_task_state(&store, &task_id, |s| s == TaskState::Completed).await;

    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    assert!(
        events.iter().any(|e| e.event_type == "task_approved"),
        "the original approval event must still stand, undispatched: {events:?}"
    );
    assert!(
        !events.iter().any(|e| e.event_type == "task_dispatched"),
        "no task_dispatched marker must ever have been appended — the approval was never \
         honoured, only recorded as lost: {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| e.event_type == "task_approval_abandoned"),
        "the loss of the approval must be recorded as an auditable event, not left silent: \
         {events:?}"
    );

    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l.starts_with("synapse_a2a_task_approval_abandoned_total") && !l.starts_with('#')
        }),
        "the abandonment must also be observable as a metric, not only an event: {prom}"
    );
}

/// Important (final fix wave completion): the event and `warn!` inside
/// `TaskBroker::record_abandoned_approval_if_any` fire unconditionally from
/// the choke point (`apply`), but `synapse_a2a_task_approval_abandoned_
/// total` is a per-call flag (`ApplyOutcome::approval_abandoned`) each
/// caller must read itself — `a2a_proxy.rs`, `tasks::dispatch`, and
/// `tasks::reaper` all do; `admin.rs`'s `cancel_task` did not. `cancel_task`
/// only requires non-terminal (not specifically `InputRequired`), so an
/// approved-but-undispatched row at `InputRequired`, cancelled by an
/// operator or client, is a genuine abandonment whose event and warn fire
/// but whose counter did not — an operator alerting on the metric alone
/// would miss it.
///
/// Builds exactly that: park, approve, and — deliberately with no
/// `DispatchWorker` ever spawned in this test, so the approval stays
/// genuinely undispatched (no `task_dispatched` marker) — cancel via the
/// admin route.
///
/// RED evidence: with the `if outcome.approval_abandoned { state.gateway.
/// metrics.task_approval_abandoned(); }` line removed from `cancel_task`,
/// this test's `task_approval_abandoned` *event* assertion still passes
/// (that fires from the unconditional choke point inside `apply`, which
/// this fix never touched), but the metric assertion fails — the counter
/// never appears in the scrape even though the event says the approval was
/// lost. Confirmed by commenting out that line and observing only the
/// metric assertion fail, before restoring the fix.
#[tokio::test]
async fn cancelling_an_approved_undispatched_task_counts_the_abandoned_approval() {
    let upstream = MockServer::start().await;
    let (gw, store, _broker, _ledger, exporter) = build_gateway(
        TasksMode::Mirror,
        TaskLimits::default(),
        Some(APPROVE_GUARDRAILS),
    )
    .await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    let task_id = park_task(app.clone(), "worker").await;
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/approve"),
        "default-org",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");

    // Deliberately no `DispatchWorker` anywhere in this test: the approval
    // must still be genuinely undispatched when cancel runs below, and
    // cancel itself never calls upstream (see `admin.rs`'s module docs).
    let (status, body) = post_admin(
        app.clone(),
        &format!("/internal/tasks/{task_id}/cancel"),
        "default-org",
        json!({}),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert!(
        upstream.received_requests().await.unwrap().is_empty(),
        "cancel records the decision; it must never call upstream itself"
    );

    let record = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(record.state, TaskState::Canceled, "{record:?}");

    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    assert!(
        events.iter().any(|e| e.event_type == "task_approved"),
        "the original approval event must still stand, undispatched: {events:?}"
    );
    assert!(
        !events.iter().any(|e| e.event_type == "task_dispatched"),
        "no task_dispatched marker must ever have been appended: {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|e| e.event_type == "task_approval_abandoned"),
        "the loss of the approval must be recorded as an auditable event: {events:?}"
    );

    let prom = scrape(&exporter);
    assert!(
        prom.lines().any(|l| {
            l.starts_with("synapse_a2a_task_approval_abandoned_total") && !l.starts_with('#')
        }),
        "cancelling an approved-but-undispatched task must also count the abandonment \
         metric, not only append the event: {prom}"
    );
}

/// Important 1 (Task 17 fix round 1): `apply_on_response` alone is not,
/// contrary to a prior round's report, "the exact 'does this call drive
/// the state machine' predicate" — it governs only the *unary* apply. On
/// the SSE path, state is driven by `LifecycleWork::apply`, gated solely on
/// whether a task is resolved for the stream, independent of `apply_on_
/// response`. `tasks/resubscribe` under `TasksMode::Mirror` resolves
/// `Found` with `apply_on_response: false` (it never answers locally) and
/// falls through to ordinary forwarding, opening a live upstream stream
/// that mutates the task's state — precisely the "replica brokering a live
/// upstream stream" spec §5.7 names first, and the old predicate
/// (`apply_on_response` alone) would never claim a lease for it.
///
/// RED evidence: reverting the predicate in `a2a_proxy.rs` back to bare
/// `task.apply_on_response` (dropping `|| wants_stream`) makes the
/// assertion below fail with `lease_owner: None` — confirmed by actually
/// making that revert and observing the failure before restoring the fix
/// (see the report).
#[tokio::test]
async fn tasks_resubscribe_under_mirror_mode_still_claims_the_live_lease() {
    let up_addr = spawn_streaming_upstream().await;
    let (gw, store, _broker, _ledger, _exporter) =
        build_gateway(TasksMode::Mirror, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "worker").await;

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/worker")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "req-resub",
                        "method": "tasks/resubscribe",
                        "params": { "id": task_id },
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);

    // A real await, same reasoning as Important 4 above: give the SSE
    // forwarding loop (and the lease claim gated on it) genuine scheduler
    // time before reading the store.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let mid = store.get(&task_id).await.unwrap().unwrap();
    assert!(
        mid.lease_owner
            .as_deref()
            .is_some_and(|o| o.starts_with("live-")),
        "a `tasks/resubscribe` call under Mirror mode must still claim the \
         live lease once it falls through to ordinary forwarding and opens \
         a live upstream stream: {mid:?}"
    );

    let _ = resp.into_body().collect().await.unwrap().to_bytes();
}

/// Important 2 (Task 17 fix round 1): "no other caller can yet know an id
/// that does not exist until this request creates it" is true at claim
/// time for an ordinary unary `message/send` creation, but a
/// `message/stream` creation publishes the brand-new Synapse id to the
/// client in its **first frame** and then keeps driving state for as long
/// as the stream stays open. A continuation on that id can acquire the
/// lease cleanly (`lease_owner` is still `NULL`) and broker concurrently
/// with the still-open creating stream the moment that first frame lands —
/// the old code never claimed anything for the creating stream itself, so
/// nothing would ever have detected that.
///
/// RED evidence: reverting the creation block in `a2a_proxy.rs` to leave
/// `wants_live_lease` at its default `false` (dropping the `wants_
/// live_lease = STREAM_OPENING_METHODS.contains(...)` assignment) makes
/// the assertion below fail with `lease_owner: None` — confirmed by
/// actually making that revert and observing the failure before restoring
/// the fix (see the report).
#[tokio::test]
async fn a_stream_opening_creation_call_claims_the_live_lease_for_its_own_stream() {
    let up_addr = spawn_streaming_upstream().await;
    let (gw, store, _broker, _ledger, _exporter) =
        build_gateway(TasksMode::Mirror, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/worker")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "req-create-stream",
                        "method": "message/stream",
                        "params": {
                            "message": {
                                "role": "user",
                                "parts": [{ "kind": "text", "text": "hi" }]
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

    // There is exactly one task in the store at this point — this call
    // minted it — so its id can be recovered without parsing the SSE body.
    let rows = store
        .list(&synapse_task_store::TaskListFilter::default())
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    let task_id = rows[0].record.task_id.clone();

    tokio::time::sleep(Duration::from_millis(50)).await;
    let mid = store.get(&task_id).await.unwrap().unwrap();
    assert!(
        mid.lease_owner
            .as_deref()
            .is_some_and(|o| o.starts_with("live-")),
        "a stream-opening creation call must claim the live lease for its \
         own just-minted task, not leave it unleased for the stream's \
         whole life: {mid:?}"
    );

    let _ = resp.into_body().collect().await.unwrap().to_bytes();
}

/// Spawns an upstream that answers *any* method with an SSE body — unlike
/// [`spawn_streaming_upstream`], which only treats `message/stream`/
/// `tasks/resubscribe` as stream-opening. Important 3's own test below
/// needs a plain `message/send` to come back as `text/event-stream`,
/// which no other helper in this file produces.
async fn spawn_sse_for_any_method_upstream() -> std::net::SocketAddr {
    use axum::body::Bytes;
    use axum::routing::post;

    let router = Router::new().route(
        "/a2a",
        post(|body: Bytes| async move {
            let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let rpc_id = parsed["id"].clone();
            let payload = json!({
                "jsonrpc": "2.0",
                "id": rpc_id,
                "result": { "id": "upstream-sse-any-1", "status": { "state": "working" } },
            });
            let frames: Vec<Result<Bytes, std::convert::Infallible>> =
                vec![Ok(Bytes::from(format!("data: {payload}\n\n")))];
            axum::response::Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "text/event-stream")
                .body(Body::from_stream(futures::stream::iter(frames)))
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

/// Important 3 (fix round 2): the creation path's predicate used to be
/// `STREAM_OPENING_METHODS.contains(&method)`, narrower than the
/// resolved path's own `task.apply_on_response || wants_stream`. A
/// `message/send` carrying `Accept: text/event-stream` is admitted by the
/// creation block (`method == "message/send"` alone qualifies there),
/// forwarded on the stream client (`wants_stream` is true from the
/// `Accept` header, independent of the method name), and — if the
/// upstream answers `text/event-stream`, as this test's own mock does —
/// takes the SSE response branch, which applies no method check at all
/// before driving state via `LifecycleWork::apply` for the whole life of
/// the stream. The old predicate never claimed a lease for exactly this
/// call.
///
/// RED evidence: reverting `wants_live_lease = wants_stream;` in the
/// creation block of `a2a_proxy.rs` back to `STREAM_OPENING_METHODS.
/// contains(&method.as_str())` makes the assertion below fail with
/// `lease_owner: None` — confirmed by actually making that revert and
/// observing the failure before restoring the fix (see the report).
#[tokio::test]
async fn message_send_creation_with_accept_sse_claims_the_live_lease_too() {
    let up_addr = spawn_sse_for_any_method_upstream().await;
    let (gw, store, _broker, _ledger, _exporter) =
        build_gateway(TasksMode::Mirror, TaskLimits::default(), None).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/worker")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": "req-create-send-sse",
                        "method": "message/send",
                        "params": {
                            "message": {
                                "role": "user",
                                "parts": [{ "kind": "text", "text": "hi" }]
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
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream"),
        "the mocked upstream's SSE body must have taken the streaming \
         response branch for this to be a meaningful test"
    );

    // There is exactly one task in the store at this point — this call
    // minted it.
    let rows = store
        .list(&synapse_task_store::TaskListFilter::default())
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    let task_id = rows[0].record.task_id.clone();

    tokio::time::sleep(Duration::from_millis(50)).await;
    let mid = store.get(&task_id).await.unwrap().unwrap();
    assert!(
        mid.lease_owner
            .as_deref()
            .is_some_and(|o| o.starts_with("live-")),
        "a `message/send` creation call carrying `Accept: text/event-\
         stream` must claim the live lease exactly like a `STREAM_\
         OPENING_METHODS` creation does, once it actually opens a \
         stream: {mid:?}"
    );

    let _ = resp.into_body().collect().await.unwrap().to_bytes();
}

/// Important 1 (fix round 2): `TaskListRow::parked` is cleared only by
/// `take_parked`, and no state transition clears it as a side effect — so
/// `parked == Some` can coexist with `TaskState::Working` whenever some
/// other actor drives state while a request still sits parked (approval
/// parks are content-triggered per request, not per-task, so a
/// continuation whose own text does not match the scanner is never
/// parked at all). Before this fix, `sweep_state` routed purely on
/// `row.parked`, so such a row reached `maybe_expire` — the one call in
/// `dispatch.rs` that claims **no lease at all** — the moment it was
/// listed under the widened `TaskState::Working` sweep, rejecting a task
/// a live request had just finished driving.
///
/// Builds exactly that state: park a task (the guard match on
/// `"wire-all-funds"`), then continue it with unrelated text that does
/// *not* match the scanner — forwarded normally, driving `InputRequired
/// -> Working` via the live path's own `apply_on_response`. The original
/// parked request is never consumed (no `/approve` or `/reject` call is
/// ever made), so the row now sits at `Working` with `parked == Some` —
/// a combination that could not previously reach the dispatcher's sweep
/// at all, before Task 17 widened it to include `Working`.
///
/// RED evidence: reverting `sweep_state`'s routing back to a bare `match
/// row.parked { Some(parked) => maybe_expire(...), None => ... }`
/// (dropping the `state == TaskState::InputRequired` gate on the first
/// arm) makes this task reach `maybe_expire` once `approval_ttl` elapses
/// while swept under `TaskState::Working`: `take_parked` succeeds (the
/// row is still parked), `apply_and_record(ApprovalExpired)` fires, and
/// `next_state(Working, ApprovalExpired) = Rejected` drives the task to
/// `Rejected` out from under the live request that had just finished
/// driving it to `Working` — confirmed by actually reverting that gate
/// and observing `after.state == Rejected` with the parked request
/// consumed (see the report) before restoring the fix.
#[tokio::test]
async fn a_working_task_with_a_stale_parked_request_is_never_expired_by_the_dispatcher() {
    let upstream = MockServer::start().await;
    Mock::given(wiremock::matchers::method("POST"))
        .and(wiremock::matchers::path("/a2a"))
        .and(MessageTextContains("continuing-unrelated"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": "upstream-continue", "status": { "state": "working" } }
        })))
        .mount(&upstream)
        .await;

    let limits = TaskLimits {
        approval_ttl: Duration::from_millis(20),
        ..TaskLimits::default()
    };
    let (gw, store, broker, _ledger, _exporter) =
        build_gateway(TasksMode::Mirror, limits, Some(APPROVE_GUARDRAILS)).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "worker", &format!("{}/a2a", upstream.uri()));
    let (app, _) = apps_with_auth(gw.clone(), registry.clone(), true, GatewayAuth::disabled());

    // Parks the task (state InputRequired, parked == Some) and leaves it
    // there: no `/approve` or `/reject` is ever called in this test.
    let task_id = park_task(app.clone(), "worker").await;

    // A different request on the same task id, whose text does not match
    // the scanner: forwarded normally, driving InputRequired -> Working
    // via the live path's own `apply_on_response` — only `take_parked`
    // (approve/reject) ever consumes the parked request, and neither
    // runs here.
    let (status, body) = post_a2a(
        app.clone(),
        "worker",
        json!({
            "jsonrpc": "2.0",
            "id": "req-continue",
            "method": "message/send",
            "params": {
                "message": {
                    "role": "user",
                    "taskId": task_id,
                    "parts": [{ "kind": "text", "text": "continuing-unrelated" }]
                }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body:?}");
    assert_eq!(body["result"]["status"]["state"], "working", "{body:?}");

    let mid = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(mid.state, TaskState::Working, "{mid:?}");
    let rows = store
        .list(&synapse_task_store::TaskListFilter {
            task_id: Some(task_id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert!(
        rows[0].parked.is_some(),
        "the original parked request must still be present before the \
         dispatcher ever sweeps — nothing has consumed it: {rows:?}"
    );

    // The live continuation's own lease is released shortly after the
    // handler returns, not synchronously with it.
    wait_for_lease_owner(&store, &task_id, |o| o.is_none()).await;

    // `approval_ttl` (20ms) has already elapsed by the time this spawns;
    // a 10ms sweep interval run for 300ms comfortably exercises the
    // hazard many times over if the gate on `maybe_expire` is missing.
    let clients = DispatchClients {
        gateway: gw.clone(),
        registry: registry.clone(),
        http: reqwest::Client::new(),
    };
    let _handle = DispatchWorker::spawn(broker.clone(), clients, Duration::from_millis(10));
    tokio::time::sleep(Duration::from_millis(300)).await;

    let after = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        after.state,
        TaskState::Working,
        "a live-driven Working task with a stale parked request must \
         never be expired by the dispatcher's own approval-TTL sweep: \
         {after:?}"
    );
    let rows_after = store
        .list(&synapse_task_store::TaskListFilter {
            task_id: Some(task_id.clone()),
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(
        rows_after[0].parked.is_some(),
        "the stale parked request must still be present, not consumed by \
         `maybe_expire`: {rows_after:?}"
    );
}
