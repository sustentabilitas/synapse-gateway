//! Task 10: the event log — persist-then-forward, caps, degradation.
//!
//! Gated on both `server` (the proxy itself) and `tasks-sqlite` (this
//! file's own store backend), matching `a2a_tasks_mirror.rs`'s convention,
//! so `cargo test --workspace` under default features (which do not
//! include `tasks-sqlite`) compiles this file as an empty,
//! trivially-passing crate rather than failing to resolve
//! `synapse::tasks::sqlite`.
#![cfg(all(feature = "server", feature = "tasks-sqlite"))]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{header, Request, StatusCode};
use axum::routing::post;
use axum::Router;
use base64::engine::general_purpose::STANDARD as B64;
use base64::Engine as _;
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
use synapse::tasks::events::{EventLog, FRAME_EVENT_TYPE, TRUNCATED_EVENT_TYPE};
use synapse::tasks::machine::{TaskBroker, UpstreamEvent};
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse::telemetry::{scrape, test_metrics, GatewayMetrics, MetricsExporter};
use synapse_a2a::{A2aRegistration, A2aRegistry};
use synapse_task_store::{
    LeaseClaim, NewTaskEvent, ParkedRequest, PushConfig, TaskEvent, TaskRecord, TaskState,
    TaskStore, TaskStoreError,
};
use tower::ServiceExt;

/// Wraps a real `TaskStore` but fails every `append_event` call — for
/// proving the `Broker`/`Mirror` divergence in Task 10's failure handling
/// without needing a real backend's own fault-injection hooks. Everything
/// else (task creation, lookups, `mark_degraded`) passes straight through
/// to `inner`, so the rest of the request pipeline behaves exactly as it
/// would against the real store.
struct FailAppendStore {
    inner: Arc<dyn TaskStore>,
}

#[async_trait::async_trait]
impl TaskStore for FailAppendStore {
    async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
        self.inner.create(record).await
    }
    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        self.inner.get(task_id).await
    }
    async fn transition(
        &self,
        task_id: &str,
        to: TaskState,
        reason: Option<&str>,
    ) -> Result<TaskRecord, TaskStoreError> {
        self.inner.transition(task_id, to, reason).await
    }
    async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError> {
        self.inner.mark_degraded(task_id).await
    }
    async fn append_event(
        &self,
        _task_id: &str,
        _event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        Err(TaskStoreError::Backend("injected append failure".into()))
    }
    async fn read_events(
        &self,
        task_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TaskEvent>, TaskStoreError> {
        self.inner.read_events(task_id, after_seq, limit).await
    }
    async fn claim_lease(
        &self,
        task_id: &str,
        owner: &str,
        expected: Option<&str>,
        ttl: Duration,
    ) -> Result<LeaseClaim, TaskStoreError> {
        self.inner.claim_lease(task_id, owner, expected, ttl).await
    }
    async fn heartbeat(
        &self,
        task_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<(), TaskStoreError> {
        self.inner.heartbeat(task_id, owner, ttl).await
    }
    async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError> {
        self.inner.release_lease(task_id, owner).await
    }
    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        self.inner.expired_leases(limit).await
    }
    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        self.inner.park(task_id, request).await
    }
    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError> {
        self.inner.take_parked(task_id).await
    }
    async fn list(
        &self,
        filter: &synapse_task_store::TaskListFilter,
    ) -> Result<Vec<synapse_task_store::TaskListRow>, TaskStoreError> {
        self.inner.list(filter).await
    }
    async fn set_push_config(&self, task_id: &str, cfg: &PushConfig) -> Result<(), TaskStoreError> {
        self.inner.set_push_config(task_id, cfg).await
    }
    async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError> {
        self.inner.push_configs(task_id).await
    }
    async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError> {
        self.inner.delete_push_config(task_id, config_id).await
    }
    async fn add_usage(
        &self,
        task_id: &str,
        input: u64,
        output: u64,
        cost_usd: f64,
    ) -> Result<(), TaskStoreError> {
        self.inner.add_usage(task_id, input, output, cost_usd).await
    }
    async fn set_upstream_task_id(
        &self,
        task_id: &str,
        upstream_task_id: &str,
    ) -> Result<(), TaskStoreError> {
        self.inner
            .set_upstream_task_id(task_id, upstream_task_id)
            .await
    }
    fn supports_broker_mode(&self) -> bool {
        self.inner.supports_broker_mode()
    }
    fn backend_name(&self) -> &'static str {
        "fail-append-test-double"
    }
}

/// Builds a `Gateway` wired for the A2A proxy with `mode`'s task broker
/// (backed by `store`) and `limits`. Returns the gateway, the broker itself
/// (`Gateway::task_broker` is `pub(crate)`, so a test crate outside this one
/// needs its own handle to call `TaskBroker::get`/`apply` directly), the
/// in-memory ledger the gateway writes to, and the live `MetricsExporter`
/// for Prometheus-text assertions.
async fn build_gateway_with_broker(
    store: Arc<dyn TaskStore>,
    mode: TasksMode,
    limits: TaskLimits,
) -> (
    Arc<Gateway>,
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
    let broker = Arc::new(TaskBroker::new(store, mode, limits));

    let builder = Gateway::builder()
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

    (
        Arc::new(builder.build().unwrap()),
        broker,
        ledger_store,
        exporter,
    )
}

/// As [`build_gateway_with_broker`], for the (majority of) existing tests
/// that never need their own handle to the broker.
async fn build_gateway(
    store: Arc<dyn TaskStore>,
    mode: TasksMode,
    limits: TaskLimits,
) -> (Arc<Gateway>, Arc<InMemoryLedger>, MetricsExporter) {
    let (gw, _broker, ledger_store, exporter) =
        build_gateway_with_broker(store, mode, limits).await;
    (gw, ledger_store, exporter)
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
            "skills": [],
            // Deliberately `false` for both: Task 12's card tests below
            // assert the served card says `true` under `TasksMode::Broker`
            // specifically *because* the upstream agent itself declares
            // neither — proving the gateway's own override fired, not
            // merely echoing an upstream card that already said `true`.
            "capabilities": {
                "pushNotifications": false,
                "stateTransitionHistory": false
            }
        }),
        ttl: None,
        policy: None,
        requires_approval: false,
    }));
}

/// Fetches `agent`'s served agent card through the public discovery router
/// (not the upstream's own card — `register_test_agent`'s fixture, with
/// `capabilities.pushNotifications`/`stateTransitionHistory` both `false`)
/// and returns it as parsed JSON.
async fn fetch_served_card(app: axum::Router, agent: &str) -> Value {
    let resp = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/a2a/agents/{agent}/.well-known/agent-card.json"))
                .header(header::HOST, "gateway.acme.internal:8080")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

/// Task 12 (spec §5.2/§5.14): under `TasksMode::Broker`, the served card
/// must declare both `capabilities.pushNotifications` and
/// `capabilities.stateTransitionHistory` as `true` — even though
/// `register_test_agent`'s own upstream fixture says `false` for both —
/// because a conformant A2A SDK will not call
/// `tasks/pushNotificationConfig/set` or `tasks/resubscribe` against a
/// card that says `false`, and the gateway itself (not the upstream agent)
/// is what actually serves both under `Broker`.
#[tokio::test]
async fn broker_mode_card_declares_push_notifications_and_history() {
    let up_addr = spawn_upstream(1).await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let (gw, _ledger, _exporter) =
        build_gateway(store, TasksMode::Broker, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "capability-agent",
        &format!("http://{up_addr}/a2a"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let card = fetch_served_card(app, "capability-agent").await;
    assert_eq!(card["capabilities"]["pushNotifications"], true);
    assert_eq!(card["capabilities"]["stateTransitionHistory"], true);
}

/// Task 12: under `TasksMode::Mirror` and `TasksMode::Disabled`, Synapse
/// provides neither push notifications nor `tasks/resubscribe`, so the
/// served card must leave the upstream's own (here, `false`) declaration
/// untouched — the override from `broker_mode_card_declares_push_
/// notifications_and_history` above is specific to `Broker`.
#[tokio::test]
async fn mirror_and_disabled_modes_leave_card_capabilities_untouched() {
    for mode in [TasksMode::Mirror, TasksMode::Disabled] {
        let up_addr = spawn_upstream(1).await;
        let store: Arc<dyn TaskStore> =
            Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
        let (gw, _ledger, _exporter) = build_gateway(store, mode, TaskLimits::default()).await;
        let registry = Arc::new(A2aRegistry::new());
        register_test_agent(
            &registry,
            "capability-agent",
            &format!("http://{up_addr}/a2a"),
        );
        let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

        let card = fetch_served_card(app, "capability-agent").await;
        assert_eq!(
            card["capabilities"]["pushNotifications"], false,
            "mode {mode:?} must leave pushNotifications untouched"
        );
        assert_eq!(
            card["capabilities"]["stateTransitionHistory"], false,
            "mode {mode:?} must leave stateTransitionHistory untouched"
        );
    }
}

/// Spawns a tiny upstream A2A agent (a real axum server, not a wiremock
/// canned body) that answers `message/send` with a simple non-terminal
/// `Task` result and `message/stream` with `frame_count` distinct SSE
/// frames in one response — reusing the same "real streaming server"
/// pattern `tests/a2a_proxy.rs`'s own SSE tests already use, since wiremock
/// has no true streaming body.
async fn spawn_upstream(frame_count: usize) -> SocketAddr {
    let router = Router::new().route(
        "/a2a",
        post(move |body: Bytes| async move {
            let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let method = parsed["method"].as_str().unwrap_or_default();
            let rpc_id = parsed["id"].clone();

            if method == "message/stream" {
                let frames: Vec<Result<Bytes, std::convert::Infallible>> = (0..frame_count)
                    .map(|i| {
                        let payload = json!({
                            "jsonrpc": "2.0",
                            "id": rpc_id,
                            "result": { "frame_index": i },
                        });
                        Ok(Bytes::from(format!("data: {payload}\n\n")))
                    })
                    .collect();
                let stream = futures::stream::iter(frames);
                return axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from_stream(stream))
                    .unwrap();
            }

            let payload = json!({
                "jsonrpc": "2.0",
                "id": rpc_id,
                "result": { "id": "upstream-task-1", "status": { "state": "working" } },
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

/// Spawns an upstream whose `message/stream` response carries a genuine
/// `status.state` lifecycle (`working` then `completed`) and its own
/// upstream task id, unlike `spawn_upstream`'s plain `frame_index` frames —
/// for exercising Finding 3's bounded state-progression fix (`Working`
/// promotion, terminal transition, upstream-id capture, all without a
/// store write per frame).
async fn spawn_upstream_with_lifecycle() -> SocketAddr {
    let router = Router::new().route(
        "/a2a",
        post(|body: Bytes| async move {
            let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let method = parsed["method"].as_str().unwrap_or_default();
            let rpc_id = parsed["id"].clone();

            if method == "message/stream" {
                let frame1 = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": { "id": "upstream-lifecycle-1", "status": { "state": "working" } },
                });
                let frame2 = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": { "id": "upstream-lifecycle-1", "status": { "state": "completed" } },
                });
                let frames = vec![
                    Ok::<_, std::convert::Infallible>(Bytes::from(format!("data: {frame1}\n\n"))),
                    Ok(Bytes::from(format!("data: {frame2}\n\n"))),
                ];
                return axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from_stream(futures::stream::iter(frames)))
                    .unwrap();
            }

            axum::response::Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": rpc_id, "result": { "id": "upstream-x" } })
                        .to_string(),
                ))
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

/// Spawns an upstream whose `message/stream` response carries a genuine
/// `working` -> `input-required` -> `completed` lifecycle and its own
/// upstream task id — for Task 14's closure of Task 10's gap 1
/// (`lifecycle_work_for` previously dropped every non-terminal signal but
/// the initial `Submitted -> Working` promotion, so an `input-required`
/// frame on a stream-minted task never transitioned the record). The
/// trailing `completed` frame proves the fix is bounded-once, not a
/// per-frame change: the task must still reach its real terminal state
/// afterward, exactly as `spawn_upstream_with_lifecycle`'s two-frame
/// sequence already proves for `working` -> `completed` alone.
async fn spawn_upstream_with_input_required_then_completion() -> SocketAddr {
    let router = Router::new().route(
        "/a2a",
        post(|body: Bytes| async move {
            let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
            let method = parsed["method"].as_str().unwrap_or_default();
            let rpc_id = parsed["id"].clone();

            if method == "message/stream" {
                let frame1 = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": { "id": "upstream-ir-1", "status": { "state": "working" } },
                });
                let frame2 = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": { "id": "upstream-ir-1", "status": { "state": "input-required" } },
                });
                let frame3 = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": { "id": "upstream-ir-1", "status": { "state": "completed" } },
                });
                let frames = vec![
                    Ok::<_, std::convert::Infallible>(Bytes::from(format!("data: {frame1}\n\n"))),
                    Ok(Bytes::from(format!("data: {frame2}\n\n"))),
                    Ok(Bytes::from(format!("data: {frame3}\n\n"))),
                ];
                return axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "text/event-stream")
                    .body(Body::from_stream(futures::stream::iter(frames)))
                    .unwrap();
            }

            axum::response::Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({ "jsonrpc": "2.0", "id": rpc_id, "result": { "id": "upstream-x" } })
                        .to_string(),
                ))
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

/// Sums the *values* of every Prometheus-text line whose metric name is
/// `name`, across every label combination — review round 1, Finding 3: a
/// line-count (`metrics_text.matches(name).count()`) counts `# HELP`/`#
/// TYPE` lines and one line per label set, but is blind to a counter's
/// *value* changing on an already-existing line (e.g. a `tasks/get`
/// deliberately denied earlier in the same test bumps the same
/// `outcome="rejected"` series a quota-gated replay would also land on);
/// summing values is what actually proves "no new decision was recorded."
fn sum_counter_values(metrics_text: &str, name: &str) -> f64 {
    metrics_text
        .lines()
        .filter(|line| line.starts_with(name))
        .filter_map(|line| line.rsplit(' ').next())
        .filter_map(|value| value.parse::<f64>().ok())
        .sum()
}

/// Waits (polling) for at least `count` `"a2a"`-lane ledger rows — the
/// ledger is written asynchronously (`LedgerHandle`'s own bounded
/// channel), so a row enqueued by `finalize()` is not guaranteed visible
/// in `store.entries` the instant the HTTP response finishes draining.
/// Same pattern as `a2a_tasks_mirror.rs`'s own helper of the same name.
async fn wait_for_a2a_ledger_rows(
    store: &InMemoryLedger,
    count: usize,
) -> Vec<synapse::ledger::UsageEntry> {
    for _ in 0..1_000 {
        {
            let entries: Vec<_> = store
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

/// Creates a task via an ordinary `message/send` unary call and returns the
/// Synapse-minted id, so later tests can continue it via `message/stream`
/// (the `resolve_existing_task_context` continuation path) rather than
/// needing to learn a stream-opened task's id some other way.
async fn create_task(app: axum::Router, agent: &str) -> String {
    let resp = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/a2a/agents/{agent}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "method": "message/send",
                        "params": { "message": { "role": "user", "parts": [{ "text": "hi" }] } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    body["result"]["id"]
        .as_str()
        .expect("message/send minted a task id")
        .to_string()
}

/// Opens a `message/stream` continuation for `task_id` and returns the raw
/// HTTP response (headers already available; body not yet drained) — the
/// caller decides whether to read it frame-by-frame or all at once.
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
                        "id": 2,
                        "method": "message/stream",
                        "params": {
                            "message": {
                                "role": "user",
                                "parts": [{ "text": "continue" }],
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

/// Opens a `message/stream` call carrying no task id at all — the *create*
/// arm (Finding 5, review round 1), as opposed to `open_stream`'s
/// continuation arm, which every other test in this file exercises.
async fn open_stream_new(app: axum::Router, agent: &str) -> axum::response::Response {
    app.oneshot(
        Request::builder()
            .method("POST")
            .uri(format!("/a2a/agents/{agent}"))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "text/event-stream")
            .body(Body::from(
                json!({
                    "jsonrpc": "2.0",
                    "id": 3,
                    "method": "message/stream",
                    "params": { "message": { "role": "user", "parts": [{ "text": "fresh" }] } }
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn frames_are_persisted_before_they_reach_the_client() {
    let up_addr = spawn_upstream(4).await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let (gw, _ledger, _exporter) =
        build_gateway(store.clone(), TasksMode::Broker, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "events-agent", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "events-agent").await;
    let resp = open_stream(app, "events-agent", &task_id).await;
    let mut body = resp.into_body();

    let mut observed_frames: Vec<Bytes> = Vec::new();
    loop {
        let Some(frame) = body.frame().await else {
            break;
        };
        let Some(data) = frame.unwrap().into_data().ok() else {
            continue;
        };
        if data.is_empty() {
            continue;
        }
        observed_frames.push(data);
        let frames_seen = observed_frames.len();

        // By the time this chunk reached the client, the store must
        // already have at least `frames_seen` frame events durably
        // recorded for this task — persist-then-forward, proven at every
        // step rather than only at the end of the stream.
        let events = store.read_events(&task_id, 0, 100).await.unwrap();
        let stored_frames = events
            .iter()
            .filter(|e| e.event_type == FRAME_EVENT_TYPE)
            .count();
        assert!(
            stored_frames >= frames_seen,
            "client observed frame {frames_seen} but store only has {stored_frames} frame events"
        );
    }
    assert_eq!(observed_frames.len(), 4);

    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    let frame_events: Vec<_> = events
        .iter()
        .filter(|e| e.event_type == FRAME_EVENT_TYPE)
        .collect();
    assert_eq!(frame_events.len(), 4);

    // Finding 6 (review round 1): `details.frame_b64` must decode back to
    // *exactly* the bytes the client observed, in order — not merely be
    // present. An implementation that persisted an empty string, a
    // truncated prefix, or the wrong frame would otherwise still pass
    // every other assertion in this file.
    for (observed, stored) in observed_frames.iter().zip(frame_events.iter()) {
        let encoded = stored.details["frame_b64"]
            .as_str()
            .expect("frame_b64 must be a string");
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .expect("frame_b64 must be valid base64");
        assert_eq!(
            decoded.as_slice(),
            observed.as_ref(),
            "the persisted frame must byte-for-byte match what the client observed"
        );
    }
}

#[tokio::test]
async fn broker_mode_append_failure_fails_the_stream_and_marks_degraded() {
    let up_addr = spawn_upstream(2).await;
    let inner: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let failing: Arc<dyn TaskStore> = Arc::new(FailAppendStore {
        inner: inner.clone(),
    });
    let (gw, _ledger, _exporter) =
        build_gateway(failing, TasksMode::Broker, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "events-agent", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "events-agent").await;
    let resp = open_stream(app, "events-agent", &task_id).await;
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(
        text.contains("-32002"),
        "stream must terminate with -32002 on a Broker append failure: {text}"
    );

    let record = inner.get(&task_id).await.unwrap().unwrap();
    assert!(
        record.degraded,
        "Broker mode must mark the task degraded on a failed append"
    );
}

#[tokio::test]
async fn mirror_mode_append_failure_drops_and_counts() {
    let up_addr = spawn_upstream(1).await;
    let inner: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let failing: Arc<dyn TaskStore> = Arc::new(FailAppendStore {
        inner: inner.clone(),
    });
    let (gw, _ledger, exporter) =
        build_gateway(failing, TasksMode::Mirror, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "events-agent", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "events-agent").await;
    let resp = open_stream(app, "events-agent", &task_id).await;
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(
        text.contains("frame_index"),
        "Mirror mode must still forward the frame despite the dropped append: {text}"
    );
    assert!(!text.contains("-32002"));

    let record = inner.get(&task_id).await.unwrap().unwrap();
    assert!(
        !record.degraded,
        "Mirror mode must never mark degraded on a dropped write"
    );

    let metrics_text = scrape(&exporter);
    assert!(
        metrics_text.contains("synapse_a2a_task_writes_dropped_total 1"),
        "{metrics_text}"
    );
}

#[tokio::test]
async fn event_cap_truncates_without_interrupting_the_client_stream() {
    let up_addr = spawn_upstream(6).await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let limits = TaskLimits {
        max_events_per_task: 3,
        ..TaskLimits::default()
    };
    let (gw, _ledger, _exporter) = build_gateway(store.clone(), TasksMode::Broker, limits).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "events-agent", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "events-agent").await;
    let resp = open_stream(app, "events-agent", &task_id).await;
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    let observed_frames = (0..6)
        .filter(|i| text.contains(&format!("\"frame_index\":{i}")))
        .count();
    assert_eq!(
        observed_frames, 6,
        "the client must receive all 6 frames uninterrupted, even past the cap: {text}"
    );

    let events = store.read_events(&task_id, 0, 100).await.unwrap();
    assert_eq!(
        events.len(),
        4,
        "3 stored frames + exactly one truncation marker"
    );
    let stored_frames = events
        .iter()
        .filter(|e| e.event_type == FRAME_EVENT_TYPE)
        .count();
    let truncation_markers = events
        .iter()
        .filter(|e| e.event_type == TRUNCATED_EVENT_TYPE)
        .count();
    assert_eq!(stored_frames, 3);
    assert_eq!(truncation_markers, 1);

    let record = store.get(&task_id).await.unwrap().unwrap();
    assert!(
        !record.degraded,
        "truncation is an expected limit being reached, not a fault"
    );
}

#[tokio::test]
async fn replay_after_truncation_reports_the_gap() {
    let up_addr = spawn_upstream(6).await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let limits = TaskLimits {
        max_events_per_task: 3,
        ..TaskLimits::default()
    };
    let (gw, _ledger, _exporter) = build_gateway(store.clone(), TasksMode::Broker, limits).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "events-agent", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "events-agent").await;
    let resp = open_stream(app, "events-agent", &task_id).await;
    let _ = resp.into_body().collect().await.unwrap().to_bytes();

    // A later replay (today, a direct `read_events` call; Task 11's
    // `tasks/resubscribe` serves exactly this same read over the wire)
    // must carry an explicit marker naming the gap, never silently stop
    // short of the 6 frames the client actually saw.
    let replay = store.read_events(&task_id, 0, 100).await.unwrap();
    let marker = replay
        .iter()
        .find(|e| e.event_type == TRUNCATED_EVENT_TYPE)
        .expect("replay must carry an explicit truncation/gap marker");
    assert!(
        marker.details.get("reason").is_some(),
        "the gap marker must explain itself: {:?}",
        marker.details
    );
    assert_eq!(
        replay.last().map(|e| e.event_type.as_str()),
        Some(TRUNCATED_EVENT_TYPE),
        "the gap marker is the last thing a replay sees, never a silently partial history"
    );
}

/// Finding 3 + Finding 4 (review round 1): a `message/stream` call
/// carrying no existing task id mints a task (the *create* arm — see
/// Finding 5 below for why this specific arm needed its own test), and
/// that task must actually progress: `Submitted` on creation, `Working`
/// on the first frame, `Completed` once a frame says so, and the
/// `tasks_active` gauge must come back down rather than leak. The ledger
/// row for the streaming call itself must also carry the task id, the
/// same way the unary path already does.
#[tokio::test]
async fn stream_opened_without_existing_task_id_mints_a_task_that_reaches_its_terminal_state() {
    let up_addr = spawn_upstream_with_lifecycle().await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let (gw, ledger, exporter) =
        build_gateway(store, TasksMode::Broker, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "lifecycle-agent",
        &format!("http://{up_addr}/a2a"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let resp = open_stream_new(app, "lifecycle-agent").await;
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.contains(r#""state":"working""#), "{text}");
    assert!(text.contains(r#""state":"completed""#), "{text}");

    // By the time the HTTP body has fully drained, every frame's
    // lifecycle work (awaited inline, never fire-and-forget) has already
    // resolved — no polling wait needed for these metrics, unlike the
    // ledger row below.
    let metrics_text = scrape(&exporter);
    assert!(
        metrics_text
            .contains(r#"synapse_a2a_tasks_total{agent="lifecycle-agent",state="submitted"} 1"#),
        "{metrics_text}"
    );
    assert!(
        metrics_text
            .contains(r#"synapse_a2a_tasks_total{agent="lifecycle-agent",state="working"} 1"#),
        "{metrics_text}"
    );
    assert!(
        metrics_text
            .contains(r#"synapse_a2a_tasks_total{agent="lifecycle-agent",state="completed"} 1"#),
        "{metrics_text}"
    );
    assert!(
        metrics_text.contains(r#"synapse_a2a_tasks_active{agent="lifecycle-agent"} 0"#),
        "a stream-minted task reaching a terminal state must not leak the active-tasks gauge: {metrics_text}"
    );

    let rows = wait_for_a2a_ledger_rows(&ledger, 1).await;
    assert_eq!(rows.len(), 1);
    assert!(
        rows[0].task_id.is_some(),
        "the streaming call's own ledger row must carry the task id: {:?}",
        rows[0]
    );
}

/// Task 14's closure of Task 10's gap 1: before this fix,
/// `lifecycle_work_for` dropped every non-terminal signal but the initial
/// `Submitted -> Working` promotion, so an `input-required` frame on a
/// stream-minted task never transitioned the record — the human-in-the-loop
/// path was unary-only. [`spawn_upstream_with_input_required_then_completion`]'s
/// three-frame `working` -> `input-required` -> `completed` sequence proves
/// both halves at once: the middle frame actually transitions the task (the
/// `synapse_a2a_tasks_total{state="input-required"}` counter), and the
/// bounded-once latch does not swallow the real terminal transition that
/// follows it — the task must still reach `Completed`, not get stuck.
#[tokio::test]
async fn live_input_required_frame_transitions_a_stream_minted_task() {
    let up_addr = spawn_upstream_with_input_required_then_completion().await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let (gw, broker, _ledger, exporter) =
        build_gateway_with_broker(store, TasksMode::Broker, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "input-required-agent",
        &format!("http://{up_addr}/a2a"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let resp = open_stream_new(app, "input-required-agent").await;
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.contains(r#""state":"working""#), "{text}");
    assert!(text.contains(r#""state":"input-required""#), "{text}");
    assert!(text.contains(r#""state":"completed""#), "{text}");

    let task_id = text
        .split("\"id\":\"")
        .nth(1)
        .and_then(|rest| rest.split('"').next())
        .expect("the first frame must carry a translated Synapse task id");
    let record = broker
        .get(task_id)
        .await
        .unwrap()
        .expect("the translated id must be a task Synapse itself brokered");
    assert_eq!(
        record.state,
        TaskState::Completed,
        "the bounded-once input-required latch must not swallow the later \
         real terminal transition"
    );

    let metrics_text = scrape(&exporter);
    assert!(
        metrics_text.contains(
            r#"synapse_a2a_tasks_total{agent="input-required-agent",state="input-required"} 1"#
        ),
        "the input-required frame must have actually transitioned the task \
         (not been silently dropped, Task 10's gap 1): {metrics_text}"
    );
    assert!(
        metrics_text.contains(
            r#"synapse_a2a_tasks_total{agent="input-required-agent",state="completed"} 1"#
        ),
        "{metrics_text}"
    );
}

/// Task 12, gap 2 (spec §5.6): the *live* `message/stream` path must
/// translate every frame's task id from the upstream agent's own id
/// (`"upstream-lifecycle-1"`, from [`spawn_upstream_with_lifecycle`]) to
/// the Synapse id — Task 6 closed this for the unary path and Task 11 for
/// the replay path (`tasks/resubscribe`), but until this fix the live
/// path never called `rewrite_outbound` at all, so every live frame
/// leaked the upstream agent's own id verbatim. This call mints its task
/// from the stream itself (`open_stream_new`, no prior `message/send`),
/// so the upstream id is learned only from the first frame — exactly the
/// case the live path previously never translated.
#[tokio::test]
async fn live_stream_frames_are_translated_to_the_synapse_task_id() {
    let up_addr = spawn_upstream_with_lifecycle().await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let (gw, broker, _ledger, _exporter) =
        build_gateway_with_broker(store, TasksMode::Broker, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "live-translate-agent",
        &format!("http://{up_addr}/a2a"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let resp = open_stream_new(app, "live-translate-agent").await;
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();

    assert!(
        !text.contains("upstream-lifecycle-1"),
        "the client must never see the upstream agent's own task id: {text}"
    );

    // Both the `working` and `completed` frames must carry the same
    // (quoted-string) `id` value — the Synapse id this stream minted —
    // and that id must resolve in the broker to a record whose
    // `upstream_task_id` is exactly the one the client must never see.
    let ids: Vec<&str> = text
        .split("\"id\":\"")
        .skip(1)
        .filter_map(|rest| rest.split('"').next())
        .collect();
    assert_eq!(
        ids.len(),
        2,
        "expected both frames to carry a string id: {text}"
    );
    assert_eq!(
        ids[0], ids[1],
        "both frames must carry the same translated id: {text}"
    );

    let record = broker
        .get(ids[0])
        .await
        .unwrap()
        .expect("the translated id must be a task Synapse itself brokered");
    assert_eq!(
        record.upstream_task_id.as_deref(),
        Some("upstream-lifecycle-1")
    );
}

/// Finding 5 (review round 1): every other test in this file drives
/// `message/stream` through `open_stream`'s *continuation* arm (an
/// existing `taskId` in `params`), which never exercises
/// `create_task_after_admission`'s post-admission creation gate — the half
/// of Task 10's `STREAM_OPENING_METHODS` wiring that is ordering-sensitive
/// and that leaked the gauge before this round's fix. This proves the
/// create arm does NOT fire when admission itself is denied: a quota
/// rejection must leave no task record at all, same as the existing
/// `quota_denied_new_message_send_creates_no_task_record` proves for
/// `message/send`.
#[tokio::test]
async fn quota_denied_message_stream_with_no_task_id_creates_no_task_record() {
    let up_addr = spawn_upstream_with_lifecycle().await;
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
    // Exactly one A2A call per minute for this tenant/agent — the first
    // `message/stream` consumes it, so the second is denied before
    // `create_task_after_admission` ever runs.
    let quota_policy = synapse::quotas::QuotaPolicy::from_toml_str(
        r#"
        [[quotas]]
        name = "lifecycle-agent-rpm"
        scope_by = "tenant"
        surfaces = ["a2a"]
        tenants = ["default-org"]
        a2a_agents = ["lifecycle-agent"]
        requests_per_minute = 1
        burst_requests = 1
        "#,
    )
    .unwrap();

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let broker = Arc::new(TaskBroker::new(
        store.clone(),
        TasksMode::Broker,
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
    register_test_agent(
        &registry,
        "lifecycle-agent",
        &format!("http://{up_addr}/a2a"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    // First call consumes the one-per-minute allowance and mints a task.
    let first = open_stream_new(app.clone(), "lifecycle-agent").await;
    let _ = first.into_body().collect().await.unwrap().to_bytes();

    // Second call is quota-denied before admission — no second task.
    let second = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/lifecycle-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "text/event-stream")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0",
                        "id": 4,
                        "method": "message/stream",
                        "params": { "message": { "role": "user", "parts": [{ "text": "denied" }] } }
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(second.status(), StatusCode::TOO_MANY_REQUESTS);

    let metrics_text = scrape(&exporter);
    assert!(
        metrics_text
            .contains(r#"synapse_a2a_tasks_total{agent="lifecycle-agent",state="submitted"} 1"#),
        "exactly one task minted (the first call), none for the denied second: {metrics_text}"
    );
}

// ---------------------------------------------------------------------
// Task 11: `tasks/resubscribe` — replay then live tail.
// ---------------------------------------------------------------------

/// Appends a `FRAME_EVENT_TYPE` event straight to the store, bypassing the
/// live SSE pipeline entirely — the direct-store-write shape a *different*
/// gateway replica's own `EventLog::append_then_forward` call would have
/// produced (`details.frame_b64` encoding the exact raw SSE bytes a client
/// would have been forwarded). Used to build up a task's event log without
/// driving it through a real upstream stream, and to simulate a live frame
/// landing from elsewhere while a `tasks/resubscribe` tail is polling.
async fn append_frame(store: &dyn TaskStore, task_id: &str, payload: &Value) -> u64 {
    let frame = format!("data: {payload}\n\n");
    store
        .append_event(
            task_id,
            &NewTaskEvent {
                timestamp: chrono::Utc::now(),
                event_type: FRAME_EVENT_TYPE.to_string(),
                details: json!({ "frame_b64": B64.encode(frame.as_bytes()) }),
            },
        )
        .await
        .unwrap()
}

/// Calls `tasks/resubscribe` for `task_id`, optionally carrying an
/// `afterSeq` cursor — Synapse's own (non-standard-A2A) resumption
/// parameter for "replay everything after this seq, then tail".
async fn call_resubscribe(
    app: axum::Router,
    agent: &str,
    task_id: &str,
    after_seq: Option<u64>,
) -> axum::response::Response {
    let mut params = json!({ "id": task_id });
    if let Some(seq) = after_seq {
        params["afterSeq"] = json!(seq);
    }
    app.oneshot(
        Request::builder()
            .method("POST")
            .uri(format!("/a2a/agents/{agent}"))
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::ACCEPT, "text/event-stream")
            .body(Body::from(
                json!({
                    "jsonrpc": "2.0",
                    "id": 99,
                    "method": "tasks/resubscribe",
                    "params": params,
                })
                .to_string(),
            ))
            .unwrap(),
    )
    .await
    .unwrap()
}

/// Spawns an upstream that counts every request it receives (regardless of
/// method) and answers everything with a minimal successful `Task` result —
/// enough for `create_task` to mint a task via `message/send`. Used to prove
/// a Broker-mode `tasks/resubscribe` never reaches the upstream agent at
/// all.
async fn spawn_counting_upstream() -> (SocketAddr, Arc<AtomicUsize>) {
    let count = Arc::new(AtomicUsize::new(0));
    let count_clone = count.clone();
    let router = Router::new().route(
        "/a2a",
        post(move |body: Bytes| {
            let count = count_clone.clone();
            async move {
                count.fetch_add(1, Ordering::SeqCst);
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let rpc_id = parsed["id"].clone();
                let payload = json!({
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "result": { "id": "upstream-task-1", "status": { "state": "working" } },
                });
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    (addr, count)
}

/// Resumes from a seq the client already observed (2 of what will
/// eventually be 5 frames) and must receive exactly the remainder (3..=5)
/// as they land live — simulating another gateway replica persisting them
/// directly to the store while this resubscribe's tail is polling — never
/// re-observing 1 or 2, and must see them carrying the Synapse task id, not
/// the upstream agent's own id (gap 1 from the task brief: replay must be
/// id-translated).
#[tokio::test]
async fn resubscribe_replays_from_requested_seq_then_follows_live_frames() {
    let up_addr = spawn_upstream(1).await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let limits = TaskLimits {
        tail_poll_interval: Duration::from_millis(20),
        ..TaskLimits::default()
    };
    let (gw, broker, _ledger, _exporter) =
        build_gateway_with_broker(store.clone(), TasksMode::Broker, limits).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "resub-agent", &format!("http://{up_addr}/a2a"));
    let (app, _) = apps_with_auth(gw.clone(), registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "resub-agent").await;
    let upstream_id = broker
        .get(&task_id)
        .await
        .unwrap()
        .unwrap()
        .upstream_task_id
        .expect("create_task's own unary response must have learned the upstream id");

    for n in 1..=2u32 {
        append_frame(
            store.as_ref(),
            &task_id,
            &json!({
                "jsonrpc": "2.0", "id": 2,
                "result": { "id": upstream_id, "status": { "state": "working" }, "n": n },
            }),
        )
        .await;
    }

    let store_bg = store.clone();
    let task_id_bg = task_id.clone();
    let upstream_id_bg = upstream_id.clone();
    let broker_bg = broker.clone();
    let producer = tokio::spawn(async move {
        for n in 3..=4u32 {
            tokio::time::sleep(Duration::from_millis(40)).await;
            append_frame(
                store_bg.as_ref(),
                &task_id_bg,
                &json!({
                    "jsonrpc": "2.0", "id": 2,
                    "result": { "id": upstream_id_bg, "status": { "state": "working" }, "n": n },
                }),
            )
            .await;
        }
        tokio::time::sleep(Duration::from_millis(40)).await;
        append_frame(
            store_bg.as_ref(),
            &task_id_bg,
            &json!({
                "jsonrpc": "2.0", "id": 2,
                "result": { "id": upstream_id_bg, "status": { "state": "completed" }, "n": 5 },
            }),
        )
        .await;
        broker_bg
            .apply(&task_id_bg, UpstreamEvent::Frame(TaskState::Completed))
            .await
            .unwrap();
    });

    let resp = call_resubscribe(app, "resub-agent", &task_id, Some(2)).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = tokio::time::timeout(Duration::from_secs(5), resp.into_body().collect())
        .await
        .expect("resubscribe stream must close once the task reaches a terminal state")
        .unwrap()
        .to_bytes();
    producer.await.unwrap();
    let text = std::str::from_utf8(&bytes).unwrap();

    assert!(
        !text.contains(r#""n":1"#),
        "already-observed frame 1 must not be replayed: {text}"
    );
    assert!(
        !text.contains(r#""n":2"#),
        "already-observed frame 2 must not be replayed: {text}"
    );
    for n in 3..=5u32 {
        let marker = format!(r#""n":{n}"#);
        assert_eq!(
            text.matches(&marker).count(),
            1,
            "live frame {n} must appear exactly once (review round 1, Finding 4: a \
             cursor bug that duplicates only the tailed frames would still pass a \
             bare `contains` check): {text}"
        );
    }
    assert!(
        !text.contains(upstream_id.as_str()),
        "replayed/tailed frames must never carry the upstream agent's own id: {text}"
    );
    assert!(
        text.contains(&task_id),
        "replayed/tailed frames must carry the Synapse task id: {text}"
    );
}

/// A task that is already terminal before `tasks/resubscribe` is even
/// called must still serve its full history, then close — not hang waiting
/// for a live frame that will never come.
#[tokio::test]
async fn resubscribe_on_terminal_task_replays_and_closes() {
    let up_addr = spawn_upstream(1).await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let (gw, broker, _ledger, _exporter) =
        build_gateway_with_broker(store.clone(), TasksMode::Broker, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "resub-term-agent",
        &format!("http://{up_addr}/a2a"),
    );
    let (app, _) = apps_with_auth(gw.clone(), registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "resub-term-agent").await;
    let upstream_id = broker
        .get(&task_id)
        .await
        .unwrap()
        .unwrap()
        .upstream_task_id
        .unwrap();

    for n in 1..=2u32 {
        append_frame(
            store.as_ref(),
            &task_id,
            &json!({
                "jsonrpc": "2.0", "id": 2,
                "result": { "id": upstream_id, "status": { "state": "working" }, "n": n },
            }),
        )
        .await;
    }
    append_frame(
        store.as_ref(),
        &task_id,
        &json!({
            "jsonrpc": "2.0", "id": 2,
            "result": { "id": upstream_id, "status": { "state": "completed" }, "n": 3 },
        }),
    )
    .await;
    broker
        .apply(&task_id, UpstreamEvent::Frame(TaskState::Completed))
        .await
        .unwrap();

    let started = std::time::Instant::now();
    let resp = call_resubscribe(app, "resub-term-agent", &task_id, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes = tokio::time::timeout(Duration::from_secs(5), resp.into_body().collect())
        .await
        .expect("resubscribe on an already-terminal task must still close")
        .unwrap()
        .to_bytes();
    let elapsed = started.elapsed();
    let text = std::str::from_utf8(&bytes).unwrap();

    for n in 1..=3u32 {
        assert!(
            text.contains(&format!(r#""n":{n}"#)),
            "full history frame {n} missing: {text}"
        );
    }
    assert!(
        elapsed < Duration::from_millis(200),
        "an already-terminal task's full history must close without waiting out a poll \
         interval (default 250ms): {elapsed:?}"
    );
}

/// `tasks/resubscribe` in `Broker` mode must be answered entirely from
/// Synapse's own event log — the upstream agent must never see the call.
#[tokio::test]
async fn resubscribe_is_served_by_synapse_not_forwarded_upstream() {
    let (up_addr, call_count) = spawn_counting_upstream().await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let (gw, broker, _ledger, _exporter) =
        build_gateway_with_broker(store.clone(), TasksMode::Broker, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "resub-count-agent",
        &format!("http://{up_addr}/a2a"),
    );
    let (app, _) = apps_with_auth(gw.clone(), registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "resub-count-agent").await;
    assert_eq!(
        call_count.load(Ordering::SeqCst),
        1,
        "only create_task's own message/send should have reached upstream so far"
    );

    append_frame(
        store.as_ref(),
        &task_id,
        &json!({
            "jsonrpc": "2.0", "id": 2,
            "result": { "id": "upstream-task-1", "status": { "state": "completed" } },
        }),
    )
    .await;
    broker
        .apply(&task_id, UpstreamEvent::Frame(TaskState::Completed))
        .await
        .unwrap();

    let resp = call_resubscribe(app, "resub-count-agent", &task_id, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let _ = resp.into_body().collect().await.unwrap().to_bytes();

    assert_eq!(
        call_count.load(Ordering::SeqCst),
        1,
        "tasks/resubscribe in Broker mode must never reach the upstream agent"
    );
}

/// Mirror mode keeps no replay log, so `tasks/resubscribe` must be
/// forwarded upstream, with its *request* id-translated exactly like
/// `tasks/get`'s own inbound leg — never answered locally.
///
/// Does not assert anything about the *response* frame's id: that leg
/// depends on gap 1 from the Task 11 brief (SSE frames are never
/// id-translated on the live streaming path, for any mode — only
/// `EventLog::replay_then_tail`'s own replay path does this, per this same
/// file's `resubscribe_replays_from_requested_seq_then_follows_live_frames`),
/// which the brief explicitly carves out of this task unless it "falls out
/// cheaply" from the replay path's own machinery. It does not: translating
/// a live SSE frame needs the stream's current upstream id available
/// synchronously inside `A2aSseStream::queue_forward` (today a plain,
/// non-async method with no such field), not a fresh async store read per
/// frame — a change to `A2aSseStream`'s own fields and constructor, not
/// something this task's replay-path helpers hand it for free. Reported in
/// the task 11 report rather than silently asserted here or silently
/// worked around by widening this task's scope.
#[tokio::test]
async fn resubscribe_in_mirror_mode_is_forwarded_upstream() {
    let resubscribe_count = Arc::new(AtomicUsize::new(0));
    let last_resubscribe_params = Arc::new(parking_lot::Mutex::new(None::<Value>));
    let resub_clone = resubscribe_count.clone();
    let params_clone = last_resubscribe_params.clone();
    let router = Router::new().route(
        "/a2a",
        post(move |body: Bytes| {
            let resub = resub_clone.clone();
            let params_slot = params_clone.clone();
            async move {
                let parsed: Value = serde_json::from_slice(&body).unwrap_or(Value::Null);
                let method = parsed["method"].as_str().unwrap_or_default();
                let rpc_id = parsed["id"].clone();
                if method == "tasks/resubscribe" {
                    resub.fetch_add(1, Ordering::SeqCst);
                    *params_slot.lock() = Some(parsed["params"].clone());
                    let payload = json!({
                        "jsonrpc": "2.0", "id": rpc_id,
                        "result": { "id": "upstream-task-1", "status": { "state": "working" } },
                    });
                    return axum::response::Response::builder()
                        .status(StatusCode::OK)
                        .header(header::CONTENT_TYPE, "text/event-stream")
                        .body(Body::from(format!("data: {payload}\n\n")))
                        .unwrap();
                }
                let payload = json!({
                    "jsonrpc": "2.0", "id": rpc_id,
                    "result": { "id": "upstream-task-1", "status": { "state": "working" } },
                });
                axum::response::Response::builder()
                    .status(StatusCode::OK)
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(payload.to_string()))
                    .unwrap()
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let up_addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let (gw, _ledger, _exporter) =
        build_gateway(store.clone(), TasksMode::Mirror, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "resub-mirror-agent",
        &format!("http://{up_addr}/a2a"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "resub-mirror-agent").await;

    let resp = call_resubscribe(app, "resub-mirror-agent", &task_id, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let _ = resp.into_body().collect().await.unwrap().to_bytes();

    assert_eq!(
        resubscribe_count.load(Ordering::SeqCst),
        1,
        "Mirror mode has no replay log; tasks/resubscribe must be forwarded upstream"
    );
    let sent_params = last_resubscribe_params
        .lock()
        .clone()
        .expect("upstream must have received the forwarded tasks/resubscribe call");
    assert_eq!(
        sent_params["id"], "upstream-task-1",
        "the forwarded request must carry the upstream id, not the Synapse id: {sent_params}"
    );
}

/// Spec §5.14: a replay is not billable. Even with the tenant's quota fully
/// exhausted, `tasks/resubscribe` in `Broker` mode must still serve the
/// stored history, acquiring no quota lease and writing no new ledger row.
#[tokio::test]
async fn replay_acquires_no_quota_lease_and_writes_no_ledger_row() {
    let up_addr = spawn_upstream(1).await;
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
    let quota_policy = synapse::quotas::QuotaPolicy::from_toml_str(
        r#"
        [[quotas]]
        name = "resub-quota-agent-rpm"
        scope_by = "tenant"
        surfaces = ["a2a"]
        tenants = ["default-org"]
        a2a_agents = ["resub-quota-agent"]
        requests_per_minute = 1
        burst_requests = 1
        "#,
    )
    .unwrap();

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let broker = Arc::new(TaskBroker::new(
        store.clone(),
        TasksMode::Broker,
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
            .task_broker(broker.clone())
            .metrics(metrics)
            .build()
            .unwrap(),
    );
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "resub-quota-agent",
        &format!("http://{up_addr}/a2a"),
    );
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    // Consumes the one-per-minute allowance.
    let task_id = create_task(app.clone(), "resub-quota-agent").await;

    // Prove the quota really is exhausted: an ordinary call is denied.
    let denied = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/a2a/agents/resub-quota-agent")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "jsonrpc": "2.0", "id": 5, "method": "tasks/get",
                        "params": { "id": task_id },
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(denied.status(), StatusCode::TOO_MANY_REQUESTS);

    append_frame(
        store.as_ref(),
        &task_id,
        &json!({
            "jsonrpc": "2.0", "id": 2,
            "result": { "id": "upstream-task-1", "status": { "state": "completed" } },
        }),
    )
    .await;
    broker
        .apply(&task_id, UpstreamEvent::Frame(TaskState::Completed))
        .await
        .unwrap();

    let ledger_rows_before = ledger_store.entries.lock().len();
    let metrics_before = scrape(&exporter);
    let quota_decisions_before =
        sum_counter_values(&metrics_before, "synapse_quota_decisions_total");

    let resp = call_resubscribe(app, "resub-quota-agent", &task_id, None).await;
    assert_eq!(
        resp.status(),
        StatusCode::OK,
        "replay must succeed even though the tenant's quota is exhausted"
    );
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(text.contains("completed"), "{text}");

    tokio::time::sleep(Duration::from_millis(50)).await;
    let ledger_rows_after = ledger_store.entries.lock().len();
    let metrics_after = scrape(&exporter);
    let quota_decisions_after = sum_counter_values(&metrics_after, "synapse_quota_decisions_total");

    assert_eq!(
        ledger_rows_before, ledger_rows_after,
        "a replay must write no new ledger row"
    );
    assert_eq!(
        quota_decisions_before, quota_decisions_after,
        "a replay must acquire no quota lease: {metrics_before}\n---\n{metrics_after}"
    );
}

/// The behaviour easy to get subtly wrong (task brief): a replay across a
/// truncated log must say so explicitly, never silently serve the
/// surviving frames as though they were the whole history.
#[tokio::test]
async fn resubscribe_reports_truncation_gap_instead_of_silent_partial_history() {
    let up_addr = spawn_upstream(1).await;
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let limits = TaskLimits {
        max_events_per_task: 2,
        ..TaskLimits::default()
    };
    let (gw, broker, _ledger, _exporter) =
        build_gateway_with_broker(store.clone(), TasksMode::Broker, limits).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(
        &registry,
        "resub-trunc-agent",
        &format!("http://{up_addr}/a2a"),
    );
    let (app, _) = apps_with_auth(gw.clone(), registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "resub-trunc-agent").await;

    // Drive the cap through `EventLog` itself — the same machinery Task 10
    // wires into the live SSE path — rather than hand-rolling a marker.
    let log = EventLog::new(broker.clone(), Arc::new(GatewayMetrics::default()));
    for i in 0..4u32 {
        log.append_then_forward(&task_id, &Bytes::from(format!("data: {{\"n\":{i}}}\n\n")))
            .await
            .unwrap();
    }

    let resp = call_resubscribe(app, "resub-trunc-agent", &task_id, None).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let bytes_out = resp.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes_out).unwrap();

    // Review round 2, Critical: this used to assert only `contains("truncat")`,
    // which could not tell "survivors, then the gap" apart from "the gap
    // alone, with the two surviving frames silently dropped" — exactly the
    // bug the round found. Assert both survivors are present, the gap
    // frame names its own code, and the gap comes *after* the survivors.
    assert!(
        text.contains(r#""n":0"#),
        "the surviving frame before the cap must still be delivered: {text}"
    );
    assert!(
        text.contains(r#""n":1"#),
        "the surviving frame before the cap must still be delivered: {text}"
    );
    assert!(
        text.contains("-32011"),
        "the gap frame must carry its own JSON-RPC error code: {text}"
    );
    assert!(
        text.contains("truncat"),
        "a replay across a truncated log must say so explicitly, not silently stop short: {text}"
    );
    let last_survivor_pos = text
        .find(r#""n":1"#)
        .expect("already asserted present above");
    let gap_pos = text.find("-32011").expect("already asserted present above");
    assert!(
        last_survivor_pos < gap_pos,
        "the gap frame must be last, after the surviving frames, never before them: {text}"
    );
}

/// Review round 1, Finding 7: a task is looked up by id *and* scoped to
/// the requesting agent — never found by id alone. Registers two agents
/// under the same tenant, creates a task through the first, then attempts
/// `tasks/resubscribe` for that exact task id through the *second*
/// agent's endpoint: it must 404 exactly like a genuinely unknown id
/// (never a distinct error that would confirm the task exists elsewhere),
/// leak no frame content, and never even reach the (wrong) upstream
/// agent.
#[tokio::test]
async fn resubscribe_is_scoped_to_the_requesting_agent_not_looked_up_by_id_alone() {
    let up_addr_a = spawn_upstream(1).await;
    let (up_addr_b, agent_b_calls) = spawn_counting_upstream().await;

    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let (gw, _ledger, _exporter) =
        build_gateway(store.clone(), TasksMode::Broker, TaskLimits::default()).await;
    let registry = Arc::new(A2aRegistry::new());
    register_test_agent(&registry, "agent-a", &format!("http://{up_addr_a}/a2a"));
    register_test_agent(&registry, "agent-b", &format!("http://{up_addr_b}/a2a"));
    let (app, _) = apps_with_auth(gw, registry, false, GatewayAuth::disabled());

    let task_id = create_task(app.clone(), "agent-a").await;
    append_frame(
        store.as_ref(),
        &task_id,
        &json!({
            "jsonrpc": "2.0", "id": 2,
            "result": {
                "id": "upstream-task-1",
                "status": { "state": "working" },
                "secret": "agent-a-only",
            },
        }),
    )
    .await;

    // Attempt to resubscribe to agent-a's task through agent-b's endpoint.
    let resp = call_resubscribe(app, "agent-b", &task_id, None).await;
    assert_eq!(
        resp.status(),
        StatusCode::NOT_FOUND,
        "a task must never be resolvable through an agent endpoint it wasn't brokered under"
    );
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let text = std::str::from_utf8(&bytes).unwrap();
    assert!(
        !text.contains("agent-a-only"),
        "no frame content may leak across the agent boundary: {text}"
    );
    assert_eq!(
        agent_b_calls.load(Ordering::SeqCst),
        0,
        "a cross-agent resubscribe attempt must not even reach the (wrong) upstream agent"
    );
}
