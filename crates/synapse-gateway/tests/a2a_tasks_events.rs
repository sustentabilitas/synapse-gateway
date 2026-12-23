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
use std::sync::Arc;
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{header, Request, StatusCode};
use axum::routing::post;
use axum::Router;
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
use synapse::tasks::events::{FRAME_EVENT_TYPE, TRUNCATED_EVENT_TYPE};
use synapse::tasks::machine::TaskBroker;
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse::telemetry::{scrape, test_metrics, MetricsExporter};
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
    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError> {
        self.inner.expired_leases(limit).await
    }
    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError> {
        self.inner.park(task_id, request).await
    }
    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError> {
        self.inner.take_parked(task_id).await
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
/// (backed by `store`) and `limits`. Returns the gateway, the in-memory
/// ledger it writes to, and the live `MetricsExporter` for Prometheus-text
/// assertions.
async fn build_gateway(
    store: Arc<dyn TaskStore>,
    mode: TasksMode,
    limits: TaskLimits,
) -> (Arc<Gateway>, Arc<InMemoryLedger>, MetricsExporter) {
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
        .task_broker(broker);

    (Arc::new(builder.build().unwrap()), ledger_store, exporter)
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
