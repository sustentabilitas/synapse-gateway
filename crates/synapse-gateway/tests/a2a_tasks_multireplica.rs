//! Task 17: the multi-replica lease lifecycle — `LeaseGuard::acquire`,
//! its background heartbeat, release on `Drop`, and `replica_id`.
//!
//! Gated on `tasks-sqlite` alone, deliberately not `server`: everything
//! under test (`synapse::tasks::lease`) depends only on
//! `synapse-task-store`, `tokio`, `chrono`, and `uuid`, and this file
//! exercises it directly against a real backend (`SqliteTaskStore`) rather
//! than through any HTTP surface, so no `axum`/`Gateway`/`A2aRegistry`
//! wiring is needed to prove the guard's own mechanics. `tasks::dispatch`
//! (`server`-gated) is covered separately, in
//! `tests/a2a_tasks_hitl.rs::failed_transition_does_not_burn_the_
//! dispatched_marker_so_recovery_still_dispatches`, which exercises the
//! same `LeaseGuard` through the real dispatch worker.
//!
//! Task 18 adds two things to this file:
//! - `client_on_a_second_replica_tails_frames_written_by_the_owner`, right
//!   below the Task 17 tests: `tasks::events::EventLog` is also
//!   unconditional (not `server`-gated — see `tasks/mod.rs`'s own module
//!   docs), so the cross-replica tailing proof belongs here, against two
//!   real `SqliteTaskStore` connections over one file-backed DSN, same as
//!   every other test in this file.
//! - a `reaper_tests` submodule at the end, gated on `feature = "server"`
//!   (the reaper needs `synapse_a2a::A2aRegistry` and a streaming-capable
//!   `reqwest::Client`, both `server`-feature-reachable surfaces) — kept
//!   separate so this file's own top-level `tasks-sqlite`-only guarantee
//!   stays true for everything above it.
#![cfg(feature = "tasks-sqlite")]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use futures::StreamExt;
use synapse::tasks::events::EventLog;
use synapse::tasks::lease::{replica_id_from, LeaseGuard};
use synapse::tasks::machine::{NewTask, TaskBroker, UpstreamEvent};
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse::telemetry::GatewayMetrics;
use synapse_task_store::{LeaseClaim, TaskRecord, TaskState, TaskStore, TaskStoreError};

fn sample_record(task_id: &str) -> TaskRecord {
    let now = Utc::now();
    TaskRecord {
        task_id: task_id.to_string(),
        agent_id: "multireplica-agent".to_string(),
        tenant: "multireplica-tenant".to_string(),
        workspace: None,
        user: None,
        context_id: None,
        state: TaskState::Submitted,
        upstream_task_id: None,
        created_at: now,
        updated_at: now,
        traceparent: None,
        lease_owner: None,
        lease_expires_at: None,
        last_seq: 0,
        input_tokens: 0,
        output_tokens: 0,
        cost_usd: 0.0,
        degraded: false,
        failure_reason: None,
    }
}

async fn fresh_store() -> Arc<dyn TaskStore> {
    Arc::new(
        SqliteTaskStore::connect("sqlite::memory:")
            .await
            .expect("connect in-memory sqlite store"),
    )
}

/// RED evidence: a `replica_id_from` that ignored `HOSTNAME` entirely (or
/// one that fell back to a fixed literal rather than a fresh UUID) would
/// fail one of these three assertions.
#[test]
fn replica_id_prefers_hostname_then_falls_back_to_uuid() {
    let with_hostname: HashMap<String, String> =
        HashMap::from([("HOSTNAME".to_string(), "pod-a2a-7f9c2".to_string())]);
    assert_eq!(replica_id_from(&with_hostname), "pod-a2a-7f9c2");

    let without_hostname: HashMap<String, String> = HashMap::new();
    let first = replica_id_from(&without_hostname);
    let second = replica_id_from(&without_hostname);
    assert!(
        uuid::Uuid::parse_str(&first).is_ok(),
        "unset HOSTNAME must fall back to a UUID, got {first:?}"
    );
    assert_ne!(
        first, second,
        "each fallback call must mint its own UUID rather than reusing one"
    );

    // Whitespace-only is treated as unset, not as a literal empty/blank
    // owner identity.
    let blank_hostname: HashMap<String, String> =
        HashMap::from([("HOSTNAME".to_string(), "   ".to_string())]);
    assert!(uuid::Uuid::parse_str(&replica_id_from(&blank_hostname)).is_ok());
}

/// RED evidence: without the background heartbeat loop actually renewing
/// the lease, `lease_expires_at` read back after the sleep below would be
/// identical to the value `acquire` set, not later than it.
#[tokio::test]
async fn brokering_replica_holds_and_heartbeats_the_lease() {
    let store = fresh_store().await;
    let task_id = "multireplica-heartbeat";
    store.create(&sample_record(task_id)).await.unwrap();

    // Short enough ttl that this test observes real renewals quickly
    // without waiting out a production-sized lease. The configured
    // heartbeat interval (the production default, 10s) is far longer than
    // this ttl, so it is clamped to ttl/3 = 50ms — see
    // `configured_heartbeat_interval_is_honoured_when_under_the_ttl_floor`
    // and `overlong_configured_heartbeat_interval_is_clamped_to_the_ttl_
    // floor` below for tests that pin the clamp itself.
    let ttl = Duration::from_millis(150);
    let guard = LeaseGuard::acquire(
        Arc::clone(&store),
        task_id,
        "replica-a",
        ttl,
        Duration::from_secs(10),
    )
    .await
    .expect("acquire must succeed on an unleased task");
    assert_eq!(guard.owner(), "replica-a");
    assert_eq!(guard.task_id(), task_id);

    let initial_expires_at = store
        .get(task_id)
        .await
        .unwrap()
        .unwrap()
        .lease_expires_at
        .expect("lease_expires_at must be set once acquired");

    // Simulates "while streaming": the guard is held open across a
    // duration spanning multiple heartbeat intervals, exactly as it would
    // be while a brokering replica's upstream call (unary or SSE) is in
    // flight.
    tokio::time::sleep(Duration::from_millis(260)).await;

    let renewed_expires_at = store
        .get(task_id)
        .await
        .unwrap()
        .unwrap()
        .lease_expires_at
        .expect("lease must still be held while the guard is alive");
    assert!(
        renewed_expires_at > initial_expires_at,
        "lease_expires_at must advance via at least one heartbeat while the guard is held: \
         initial={initial_expires_at:?}, renewed={renewed_expires_at:?}"
    );
}

/// Important 3 (fix round 1): a configured heartbeat interval well under
/// the `ttl / 3` safety floor must be honoured as-is, not silently
/// replaced by the floor.
///
/// RED evidence: with `ttl = 900ms` (floor = 300ms) and a configured
/// interval of 50ms, a fix that ignored the configured interval and
/// always used `ttl / 3` would see no tick fire within the 260ms sleep
/// below (the first — and only — floor-cadence tick lands at 300ms), so
/// `renewed_expires_at` would equal `initial_expires_at` and the
/// assertion would fail.
#[tokio::test]
async fn configured_heartbeat_interval_is_honoured_when_under_the_ttl_floor() {
    let store = fresh_store().await;
    let task_id = "multireplica-heartbeat-honoured";
    store.create(&sample_record(task_id)).await.unwrap();

    let ttl = Duration::from_millis(900);
    let guard = LeaseGuard::acquire(
        Arc::clone(&store),
        task_id,
        "replica-a",
        ttl,
        Duration::from_millis(50),
    )
    .await
    .expect("acquire must succeed on an unleased task");

    let initial_expires_at = store
        .get(task_id)
        .await
        .unwrap()
        .unwrap()
        .lease_expires_at
        .expect("lease_expires_at must be set once acquired");

    tokio::time::sleep(Duration::from_millis(260)).await;

    let renewed_expires_at = store
        .get(task_id)
        .await
        .unwrap()
        .unwrap()
        .lease_expires_at
        .expect("lease must still be held while the guard is alive");
    assert!(
        renewed_expires_at > initial_expires_at,
        "a 50ms configured heartbeat interval must fire well within a 260ms window even though \
         ttl/3 (300ms) has not yet elapsed: initial={initial_expires_at:?}, \
         renewed={renewed_expires_at:?}"
    );
    drop(guard);
}

/// Important 3 (fix round 1): a configured heartbeat interval *longer*
/// than `ttl / 3` must be clamped down to the floor, not obeyed literally
/// — the safety property that keeps a misconfigured operator setting from
/// letting a live holder's lease expire.
///
/// RED evidence: with `ttl = 150ms` (floor = 50ms) and a configured
/// interval of 10s, a fix that obeyed the configured interval literally
/// (no clamp) would see no tick fire within the 260ms sleep below (the
/// first tick would land at 10s), so `renewed_expires_at` would equal
/// `initial_expires_at` and the assertion would fail.
#[tokio::test]
async fn overlong_configured_heartbeat_interval_is_clamped_to_the_ttl_floor() {
    let store = fresh_store().await;
    let task_id = "multireplica-heartbeat-clamped";
    store.create(&sample_record(task_id)).await.unwrap();

    let ttl = Duration::from_millis(150);
    let guard = LeaseGuard::acquire(
        Arc::clone(&store),
        task_id,
        "replica-a",
        ttl,
        Duration::from_secs(10),
    )
    .await
    .expect("acquire must succeed on an unleased task");

    let initial_expires_at = store
        .get(task_id)
        .await
        .unwrap()
        .unwrap()
        .lease_expires_at
        .expect("lease_expires_at must be set once acquired");

    tokio::time::sleep(Duration::from_millis(260)).await;

    let renewed_expires_at = store
        .get(task_id)
        .await
        .unwrap()
        .unwrap()
        .lease_expires_at
        .expect("lease must still be held while the guard is alive");
    assert!(
        renewed_expires_at > initial_expires_at,
        "a 10s configured heartbeat interval must be clamped to ttl/3 (50ms) rather than obeyed \
         literally, so it must still fire within a 260ms window: \
         initial={initial_expires_at:?}, renewed={renewed_expires_at:?}"
    );
    drop(guard);
}

/// RED evidence: an `acquire` that claimed the lease unconditionally
/// (bypassing the store's CAS, or treating `expected: None` as a
/// force-claim) would let this second acquire also return `Ok`, instead of
/// `Err(LeaseConflict)` naming the first replica.
#[tokio::test]
async fn second_replica_cannot_claim_a_live_lease() {
    let store = fresh_store().await;
    let task_id = "multireplica-conflict";
    store.create(&sample_record(task_id)).await.unwrap();

    let ttl = Duration::from_secs(30);
    let _held_by_replica_a = LeaseGuard::acquire(
        Arc::clone(&store),
        task_id,
        "replica-a",
        ttl,
        Duration::from_secs(10),
    )
    .await
    .expect("the first replica's acquire must succeed");

    match LeaseGuard::acquire(
        Arc::clone(&store),
        task_id,
        "replica-b",
        ttl,
        Duration::from_secs(10),
    )
    .await
    {
        Err(TaskStoreError::LeaseConflict { held_by }) => {
            assert_eq!(
                held_by,
                Some("replica-a".to_string()),
                "the conflict must name the real current holder"
            );
        }
        other => panic!(
            "expected the second replica's acquire to be Err(LeaseConflict) while replica-a's \
             lease is live, got {other:?}"
        ),
    }
}

/// RED evidence: if `LeaseGuard`'s `Drop` did not signal (or the
/// background task did not honor) a release, `lease_owner` would remain
/// `Some("replica-a")` after the drop below, the polling loop would
/// exhaust without ever observing it clear, and the final `claim_lease`
/// would come back `Conflict` rather than `Acquired`.
#[tokio::test]
async fn lease_is_released_when_the_stream_ends() {
    let store = fresh_store().await;
    let task_id = "multireplica-release-on-drop";
    store.create(&sample_record(task_id)).await.unwrap();

    let ttl = Duration::from_secs(30);
    let guard = LeaseGuard::acquire(
        Arc::clone(&store),
        task_id,
        "replica-a",
        ttl,
        Duration::from_secs(10),
    )
    .await
    .expect("acquire must succeed");

    drop(guard); // "the stream ends"

    let mut cleared = false;
    for _ in 0..50 {
        if store
            .get(task_id)
            .await
            .unwrap()
            .unwrap()
            .lease_owner
            .is_none()
        {
            cleared = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(
        cleared,
        "dropping the guard must release the lease (lease_owner must clear)"
    );

    match store
        .claim_lease(task_id, "replica-b", None, ttl)
        .await
        .unwrap()
    {
        LeaseClaim::Acquired { owner, .. } => assert_eq!(owner, "replica-b"),
        LeaseClaim::Conflict { held_by } => {
            panic!(
                "expected the released lease to be immediately claimable, got Conflict({held_by})"
            )
        }
    }
}

/// Task 18: `EventLog::replay_then_tail` polls the shared store rather than
/// subscribing to anything in-process (`events.rs`'s own module docs), so a
/// client resubscribing on a *different* replica than the one actually
/// brokering a live stream must still observe every frame that replica
/// writes, discovered purely by polling the store the two replicas share —
/// a real file-backed SQLite DSN, not an in-memory one (`sqlite.rs`'s own
/// module docs: "every `sqlite::memory:` connection is otherwise its own
/// isolated database").
///
/// Genuinely races rather than serializes: `store_a`/`store_b` are two
/// separate `SqliteTaskStore::connect` calls — two distinct connection
/// pools — against the same file, and replica B's tail is spawned and
/// already polling *before* replica A writes its first frame, with a
/// second frame landing after a deliberate pause long enough that B must
/// have already completed at least one empty poll in between. A test that
/// wrote every frame first and only then started the tail would not
/// distinguish this from a trivial read-after-write and would pass even if
/// the two replicas were never actually racing.
///
/// RED evidence: pointing `store_b` at `sqlite::memory:` (or at a second,
/// distinct file) instead of `store_a`'s own DSN makes replica B's tail
/// time out waiting for frames it can never observe, since nothing would
/// connect the two stores at all — there is no shared state for a broken
/// cross-replica wiring to accidentally get right.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_on_a_second_replica_tails_frames_written_by_the_owner() {
    let dir = tempfile::tempdir().expect("tempdir");
    let dsn = format!(
        "sqlite://{}",
        dir.path().join("multireplica-tail.db").display()
    );

    let store_a: Arc<dyn TaskStore> = Arc::new(
        SqliteTaskStore::connect(&dsn)
            .await
            .expect("replica A connect"),
    );
    let store_b: Arc<dyn TaskStore> = Arc::new(
        SqliteTaskStore::connect(&dsn)
            .await
            .expect("replica B connect"),
    );

    let limits = TaskLimits {
        tail_poll_interval: Duration::from_millis(30),
        ..TaskLimits::default()
    };
    let broker_a = Arc::new(TaskBroker::new(store_a.clone(), TasksMode::Broker, limits));
    let broker_b = Arc::new(TaskBroker::new(store_b.clone(), TasksMode::Broker, limits));
    let metrics = Arc::new(GatewayMetrics::default());
    let event_log_a = EventLog::new(broker_a.clone(), metrics.clone());
    let event_log_b = EventLog::new(broker_b.clone(), metrics.clone());

    let task_id = broker_a
        .create(NewTask {
            agent_id: "multireplica-tail-agent".into(),
            tenant: "multireplica-tail-tenant".into(),
            workspace: None,
            user: None,
            context_id: None,
        })
        .await
        .expect("create task")
        .task_id;
    broker_a
        .apply(&task_id, UpstreamEvent::Frame(TaskState::Working))
        .await
        .expect("move to working");

    // Replica B starts tailing before replica A has written any frames —
    // it must discover them purely by polling the shared file.
    let tail_task_id = task_id.clone();
    let tail_handle = tokio::spawn(async move {
        event_log_b
            .replay_then_tail(&tail_task_id, 0)
            .collect::<Vec<_>>()
            .await
    });

    // Give B's tail task a chance to actually start running (and complete
    // its first, empty poll) before A writes anything.
    tokio::time::sleep(Duration::from_millis(15)).await;

    event_log_a
        .append_then_forward(&task_id, &Bytes::from_static(b"data: {\"n\":1}\n\n"))
        .await
        .expect("replica A append frame 1");

    // Long enough that B's tail must have already completed at least one
    // more poll tick (30ms) and found nothing new before this second frame
    // lands — proving it kept polling rather than being handed a finished
    // history.
    tokio::time::sleep(Duration::from_millis(90)).await;
    event_log_a
        .append_then_forward(&task_id, &Bytes::from_static(b"data: {\"n\":2}\n\n"))
        .await
        .expect("replica A append frame 2");

    broker_a
        .apply(&task_id, UpstreamEvent::Frame(TaskState::Completed))
        .await
        .expect("move to completed");

    let frames = tokio::time::timeout(Duration::from_secs(5), tail_handle)
        .await
        .expect("replica B's tail timed out")
        .expect("tail task join");
    let texts: Vec<String> = frames
        .into_iter()
        .map(|item| String::from_utf8_lossy(&item.unwrap()).to_string())
        .collect();

    assert!(
        texts.iter().any(|t| t.contains(r#""n":1"#)),
        "replica B must observe frame 1, written by replica A, purely through the shared \
         store: {texts:?}"
    );
    assert!(
        texts.iter().any(|t| t.contains(r#""n":2"#)),
        "replica B must observe frame 2 too, written after B had already polled and found \
         nothing: {texts:?}"
    );
}

/// Task 18's own tests: the reaper and its re-attach decision. Gated on
/// `feature = "server"` in addition to this file's own `tasks-sqlite` —
/// `Reaper` needs `synapse_a2a::A2aRegistry` and a streaming-capable
/// `reqwest::Client`, both `server`-feature-reachable surfaces.
#[cfg(feature = "server")]
mod reaper_tests {
    use super::*;

    use parking_lot::Mutex;
    use serde_json::json;
    use synapse::tasks::machine::PushNotifier;
    use synapse::tasks::reaper::{Reaper, ReaperClients};
    use synapse::telemetry::{scrape, test_metrics};
    use synapse_a2a::{A2aRegistration, A2aRegistry};
    use wiremock::{Match, Mock, MockServer, Request as WireRequest, ResponseTemplate};

    /// Matches a mocked upstream call whose JSON-RPC `method` field equals
    /// `needle` — duplicated here from `a2a_tasks_hitl.rs`'s own helper of
    /// the same shape, since integration test files are separate crates and
    /// cannot share helpers.
    struct MethodIs(&'static str);

    impl Match for MethodIs {
        fn matches(&self, request: &WireRequest) -> bool {
            std::str::from_utf8(&request.body)
                .ok()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(s).ok())
                .and_then(|v| {
                    v.get("method")
                        .and_then(serde_json::Value::as_str)
                        .map(str::to_string)
                })
                .is_some_and(|m| m == self.0)
        }
    }

    /// Captures every `PushNotifier` call — proves the reaper's own
    /// terminal transitions (both the re-attach-succeeds and the
    /// lease-expired-failure path) fire push through the broker's one
    /// choke point, exactly like every other terminal transition, with no
    /// separate push plumbing of the reaper's own.
    #[derive(Default)]
    struct SpyNotifier {
        terminal: Mutex<Vec<(String, TaskState)>>,
    }

    impl PushNotifier for SpyNotifier {
        fn notify_terminal(&self, task_id: &str, state: TaskState) {
            self.terminal.lock().push((task_id.to_string(), state));
        }
        fn notify_input_required(&self, _task_id: &str) {}
        fn notify_ambient(&self, _task_id: &str) {}
    }

    fn register_test_agent(registry: &A2aRegistry, id: &str, endpoint_url: &str, streaming: bool) {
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
                "capabilities": { "streaming": streaming },
            }),
            ttl: None,
            policy: None,
            requires_approval: false,
        }));
    }

    /// Builds a leased-and-expired `Working` task directly against the
    /// store — simulating a replica that claimed the lease and then died
    /// before ever releasing it (the condition the reaper exists to
    /// recover from), without needing a real dispatcher or live request to
    /// produce one. A zero ttl expires the instant it is claimed, so no
    /// sleep is needed before the reaper's own `expired_leases` read sees
    /// it as expired.
    async fn seed_abandoned_task(
        broker: &TaskBroker,
        store: &Arc<dyn TaskStore>,
        agent_id: &str,
        upstream_task_id: Option<&str>,
    ) -> String {
        let task_id = broker
            .create(NewTask {
                agent_id: agent_id.to_string(),
                tenant: "reaper-tenant".into(),
                workspace: None,
                user: None,
                context_id: None,
            })
            .await
            .expect("create task")
            .task_id;
        broker
            .apply(&task_id, UpstreamEvent::Frame(TaskState::Working))
            .await
            .expect("move to working");
        if let Some(upstream_id) = upstream_task_id {
            store
                .set_upstream_task_id(&task_id, upstream_id)
                .await
                .expect("set upstream task id");
        }
        store
            .claim_lease(&task_id, "dead-owner", None, Duration::ZERO)
            .await
            .expect("claim an instantly-expired lease, simulating a dead claimant");
        task_id
    }

    async fn wait_for_task_state(
        store: &Arc<dyn TaskStore>,
        task_id: &str,
        predicate: impl Fn(TaskState) -> bool,
    ) -> TaskRecord {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Ok(Some(record)) = store.get(task_id).await {
                    if predicate(record.state) {
                        return record;
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timed out waiting for task state")
    }

    /// Card declares streaming: the reaper makes one `tasks/resubscribe`
    /// call upstream and, on receiving a completed frame, resumes
    /// brokering it to a genuine terminal state rather than failing it —
    /// spec §5.13's first outcome.
    ///
    /// RED evidence: before `Reaper` existed, nothing ever read
    /// `expired_leases` at all — this task would sit at `Working`, leased
    /// to `dead-owner`, forever (bounded only by a human noticing), and
    /// `wait_for_task_state` below would time out.
    #[tokio::test]
    async fn expired_lease_on_a_streaming_agent_is_resubscribed_upstream() {
        let upstream = MockServer::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/a2a"))
            .and(MethodIs("tasks/resubscribe"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_raw(
                        b"data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"id\":\"upstream-reattach-1\",\"status\":{\"state\":\"completed\"}}}\n\n"
                            .to_vec(),
                        "text/event-stream",
                    ),
            )
            .mount(&upstream)
            .await;

        let store: Arc<dyn TaskStore> = Arc::new(
            SqliteTaskStore::connect("sqlite::memory:")
                .await
                .expect("connect"),
        );
        let spy = Arc::new(SpyNotifier::default());
        let broker = Arc::new(
            TaskBroker::new(store.clone(), TasksMode::Broker, TaskLimits::default())
                .with_push_notifier(spy.clone()),
        );
        let registry = Arc::new(A2aRegistry::new());
        register_test_agent(
            &registry,
            "worker",
            &format!("{}/a2a", upstream.uri()),
            true,
        );

        let task_id =
            seed_abandoned_task(&broker, &store, "worker", Some("upstream-reattach-1")).await;

        let clients = ReaperClients {
            registry: registry.clone(),
            http: reqwest::Client::new(),
            metrics: Arc::new(GatewayMetrics::default()),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(20));

        let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
        assert_eq!(
            after.state,
            TaskState::Completed,
            "a streaming agent's resumed stream reaching a terminal frame must complete the \
             task, not fail it: {after:?}"
        );
        assert!(
            spy.terminal
                .lock()
                .contains(&(task_id.clone(), TaskState::Completed)),
            "the resumed transition must fire push through the broker's ordinary wiring"
        );

        let requests = upstream.received_requests().await.unwrap();
        assert_eq!(
            requests.len(),
            1,
            "exactly one re-attach attempt must be made: {requests:?}"
        );
    }

    /// Card does not declare streaming: there is no method list on an A2A
    /// card and therefore no basis to resume the stream at all, so the
    /// reaper fails the task directly — spec §5.13's second outcome — with
    /// `failure_reason = "lease_expired"`, and push still fires.
    ///
    /// RED evidence: before `UpstreamEvent::LeaseExpired` existed, there was
    /// no transition this module could even apply for this case; before
    /// `Reaper` existed, nothing would ever apply anything and this test
    /// would time out exactly like the streaming test's own RED evidence.
    #[tokio::test]
    async fn expired_lease_without_streaming_support_fails_with_lease_expired() {
        let upstream = MockServer::start().await;
        // Deliberately no mock mounted: a non-streaming agent must never be
        // asked to resume anything.

        let store: Arc<dyn TaskStore> = Arc::new(
            SqliteTaskStore::connect("sqlite::memory:")
                .await
                .expect("connect"),
        );
        let spy = Arc::new(SpyNotifier::default());
        let broker = Arc::new(
            TaskBroker::new(store.clone(), TasksMode::Broker, TaskLimits::default())
                .with_push_notifier(spy.clone()),
        );
        let registry = Arc::new(A2aRegistry::new());
        register_test_agent(
            &registry,
            "worker",
            &format!("{}/a2a", upstream.uri()),
            false,
        );

        let task_id =
            seed_abandoned_task(&broker, &store, "worker", Some("upstream-no-stream-1")).await;

        let clients = ReaperClients {
            registry: registry.clone(),
            http: reqwest::Client::new(),
            metrics: Arc::new(GatewayMetrics::default()),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(20));

        let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
        assert_eq!(after.state, TaskState::Failed, "{after:?}");
        assert_eq!(after.failure_reason.as_deref(), Some("lease_expired"));
        assert!(
            spy.terminal
                .lock()
                .contains(&(task_id.clone(), TaskState::Failed)),
            "lease_expired must fire push through the broker's ordinary wiring"
        );
        assert!(
            upstream.received_requests().await.unwrap().is_empty(),
            "a non-streaming agent must never be asked to resume a stream"
        );
    }

    /// `synapse_a2a_lease_expirations_total` counts exactly the
    /// lease-expired-failure outcome, not every reaper recovery.
    ///
    /// RED evidence: before `GatewayMetrics::lease_expiration` existed, this
    /// metric name would not appear in the scrape at all regardless of what
    /// the reaper did.
    #[tokio::test]
    async fn reaper_increments_lease_expirations_metric() {
        let upstream = MockServer::start().await;
        let store: Arc<dyn TaskStore> = Arc::new(
            SqliteTaskStore::connect("sqlite::memory:")
                .await
                .expect("connect"),
        );
        let broker = Arc::new(TaskBroker::new(
            store.clone(),
            TasksMode::Broker,
            TaskLimits::default(),
        ));
        let registry = Arc::new(A2aRegistry::new());
        register_test_agent(
            &registry,
            "worker",
            &format!("{}/a2a", upstream.uri()),
            false,
        );

        let task_id = seed_abandoned_task(&broker, &store, "worker", None).await;

        let (metrics, exporter) = test_metrics();
        let clients = ReaperClients {
            registry: registry.clone(),
            http: reqwest::Client::new(),
            metrics: metrics.clone(),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(20));

        let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
        assert_eq!(after.failure_reason.as_deref(), Some("lease_expired"));

        let prom = scrape(&exporter);
        assert!(
            prom.lines()
                .any(|l| l == "synapse_a2a_lease_expirations_total 1"),
            "exactly one lease-expired failure must be counted: {prom}"
        );
    }
}
