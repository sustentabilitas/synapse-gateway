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
use synapse_task_store::{
    LeaseClaim, NewTaskEvent, TaskRecord, TaskState, TaskStore, TaskStoreError,
};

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
    use serde_json::{json, Value};
    use synapse::tasks::machine::PushNotifier;
    use synapse::tasks::reaper::{Reaper, ReaperClients};
    use synapse::telemetry::{scrape, test_metrics};
    use synapse_a2a::{A2aRegistration, A2aRegistry};
    use synapse_task_store::{ParkedRequest, TaskListFilter};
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

    /// Appends a `task_approved` event shaped like `admin.rs`'s
    /// `approve_task` writes (`details.resume` carrying the finalized
    /// payload), without ever appending the `task_dispatched` marker
    /// `dispatch::pending_approval` looks for. This is the exact row shape
    /// Critical 1 (Task 18 fix round 1) describes: a human-approved action
    /// still waiting for `tasks::dispatch`'s own sweep, on a row whose
    /// lease has (for this fixture) already expired.
    async fn append_undispatched_approval(broker: &TaskBroker, task_id: &str) {
        broker
            .append_event(
                task_id,
                &NewTaskEvent {
                    timestamp: Utc::now(),
                    event_type: "task_approved".to_string(),
                    details: json!({
                        "resume": { "body": { "jsonrpc": "2.0", "method": "message/send" } },
                    }),
                },
            )
            .await
            .expect("append task_approved event");
    }

    /// Builds a leased-and-expired task sitting at `InputRequired` with
    /// `parked == None` — path 1 of Critical 1's three reachable sequences:
    /// a dispatcher killed after `LeaseGuard::acquire` but before the
    /// `InputRequired -> Working` transition. Distinct from
    /// `seed_abandoned_task`, which always leaves the task `Working`.
    async fn seed_abandoned_input_required_task(
        broker: &TaskBroker,
        store: &Arc<dyn TaskStore>,
        agent_id: &str,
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
            .apply(&task_id, UpstreamEvent::Frame(TaskState::InputRequired))
            .await
            .expect("move to input-required");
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

    /// Waits for a terminal push to land in the spy.
    ///
    /// `TaskBroker::apply` calls `notify_push` synchronously, but only
    /// *after* `store.transition` has committed (`machine.rs:681`), so a
    /// `wait_for_task_state` that polls the store can observe the terminal
    /// state inside the window before the notifier is invoked. Asserting on
    /// the spy immediately therefore races the actor that applied the frame
    /// — rarely on an idle machine, reproducibly on a loaded CI runner,
    /// which is where this first surfaced.
    async fn wait_for_terminal_push(
        spy: &Arc<SpyNotifier>,
        task_id: &str,
        state: TaskState,
    ) -> bool {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if spy.terminal.lock().contains(&(task_id.to_string(), state)) {
                    return true;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or(false)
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
    ///
    /// Also closes two of the three test Minors from Task 18 fix round 1:
    /// the mocked response is delayed just long enough to give a reliable
    /// window to observe the lease owner mid-flight, asserting the
    /// `reap-` prefix is actually what gets stamped (previously asserted
    /// only in a doc comment, never in a test); and the metric assertion
    /// at the end proves `synapse_a2a_lease_expirations_total` does *not*
    /// count this successful reattach, closing the gap the doc on
    /// `reaper_increments_lease_expirations_metric` named but never
    /// itself verified.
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
                    )
                    // Long enough to give the polling loop below a
                    // reliable window to observe the lease mid-flight,
                    // short enough to stay well inside the 150ms
                    // `reattach_budget` this test's 300ms sweep interval
                    // grants.
                    .set_delay(Duration::from_millis(40)),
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

        let (metrics, exporter) = test_metrics();
        let clients = ReaperClients {
            registry: registry.clone(),
            http: reqwest::Client::new(),
            metrics,
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(300));

        // Minor (fix round 1): poll for the lease mid-flight and assert
        // the owner carries the `reap-` prefix `tasks::lease::replica_id`
        // is combined with — distinct from `dispatch-` and `live-` — not
        // merely the module docs' claim about it.
        let saw_reap_owner = tokio::time::timeout(Duration::from_millis(200), async {
            loop {
                if let Ok(Some(record)) = store.get(&task_id).await {
                    if let Some(owner) = record.lease_owner.as_deref() {
                        if owner.starts_with("reap-") {
                            return true;
                        }
                    }
                    if record.state.is_terminal() {
                        return false;
                    }
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap_or(false);
        assert!(
            saw_reap_owner,
            "the reaper's own claim must carry a `reap-`-prefixed owner, distinct from \
             `dispatch-` and `live-`"
        );

        let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
        assert_eq!(
            after.state,
            TaskState::Completed,
            "a streaming agent's resumed stream reaching a terminal frame must complete the \
             task, not fail it: {after:?}"
        );
        assert!(
            wait_for_terminal_push(&spy, &task_id, TaskState::Completed).await,
            "the resumed transition must fire push through the broker's ordinary wiring"
        );

        let requests = upstream.received_requests().await.unwrap();
        assert_eq!(
            requests.len(),
            1,
            "exactly one re-attach attempt must be made: {requests:?}"
        );

        // Minor (fix round 1): a successful reattach must not be counted
        // as a lease expiration — the metric's own doc says it counts the
        // `lease_expired` failure outcome only, "not every reaper
        // recovery", but nothing previously scraped after a success to
        // prove it.
        let prom = scrape(&exporter);
        assert!(
            !prom
                .lines()
                .any(|l| l.starts_with("synapse_a2a_lease_expirations_total")
                    && !l.ends_with(" 0")),
            "a successful reattach must not increment synapse_a2a_lease_expirations_total: \
             {prom}"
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
            wait_for_terminal_push(&spy, &task_id, TaskState::Failed).await,
            "lease_expired must fire push through the broker's ordinary wiring"
        );
        assert!(
            upstream.received_requests().await.unwrap().is_empty(),
            "a non-streaming agent must never be asked to resume a stream"
        );
    }

    /// Minor (Task 18 fix round 1): the third of the three test Minors.
    /// "Exactly one re-attach attempt" was previously proven only through
    /// an attempt that *succeeded* — this is the failed-attempt half: a
    /// streaming-capable agent whose `tasks/resubscribe` call itself fails
    /// (a plain 500, no `text/event-stream` body at all) must still be
    /// tried exactly once, not retried by this reaper once the task has
    /// already been resolved to `Failed`.
    ///
    /// RED evidence: this assertion is the one the brief singles out as
    /// missing before this round — there was no test distinguishing "one
    /// attempt, period" from "one attempt that happened to succeed". It is
    /// not a regression guard against a behavioural bug (nothing in
    /// `reap_one`/`attempt_reattach` ever looped), so there is no code
    /// change to revert-and-confirm-red against; what is new is that the
    /// claim is now asserted rather than merely true by the control flow's
    /// shape.
    #[tokio::test]
    async fn reaper_does_not_retry_a_failed_reattach() {
        let upstream = MockServer::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/a2a"))
            .and(MethodIs("tasks/resubscribe"))
            .respond_with(ResponseTemplate::new(500))
            .mount(&upstream)
            .await;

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
            true,
        );

        let task_id = seed_abandoned_task(&broker, &store, "worker", Some("upstream-fail-1")).await;

        let clients = ReaperClients {
            registry: registry.clone(),
            http: reqwest::Client::new(),
            metrics: Arc::new(GatewayMetrics::default()),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(20));

        let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
        assert_eq!(after.state, TaskState::Failed, "{after:?}");
        assert_eq!(after.failure_reason.as_deref(), Some("lease_expired"));

        // Several further sweep ticks: the task is already terminal, so
        // `expired_leases` must never list it again regardless of how long
        // this reaper keeps running.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            upstream.received_requests().await.unwrap().len(),
            1,
            "a failed re-attach must be tried exactly once, never retried"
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

    /// Critical 1 (Task 18 fix round 1): a `Working` row whose lease has
    /// expired is not necessarily abandoned — it may be a human-approved
    /// action the dispatcher has not yet dispatched (a dispatcher died
    /// after the `InputRequired -> Working` transition but before the
    /// `task_dispatched` marker landed, or a live continuation drove it
    /// under a now-dead `live-` lease). This is path 2/3 of the brief's
    /// three reachable sequences.
    ///
    /// RED evidence: with the `pending_approval` guard in `reap_one`
    /// removed, this test fails — the row reaches `Failed`/`lease_expired`
    /// well within the wait below, exactly like
    /// `expired_lease_without_streaming_support_fails_with_lease_expired`
    /// above (confirmed live by temporarily deleting the guard and
    /// re-running; reverted immediately after).
    #[tokio::test]
    async fn reaper_defers_a_working_task_with_an_undispatched_approval() {
        let upstream = MockServer::start().await;
        // Deliberately no mock mounted: a deferred row must never reach the
        // upstream agent at all, streaming-capable or not.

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
            true,
        );

        let task_id = seed_abandoned_task(&broker, &store, "worker", None).await;
        append_undispatched_approval(&broker, &task_id).await;

        let clients = ReaperClients {
            registry: registry.clone(),
            http: reqwest::Client::new(),
            metrics: Arc::new(GatewayMetrics::default()),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(20));

        // Several sweep ticks' worth of time, then assert the row is
        // untouched — same pattern `a2a_tasks_hitl.rs` uses to prove a
        // negative against a racing background worker.
        tokio::time::sleep(Duration::from_millis(200)).await;

        let after = store
            .get(&task_id)
            .await
            .unwrap()
            .expect("task must still exist");
        assert_eq!(
            after.state,
            TaskState::Working,
            "a pending approval must leave the row non-terminal: {after:?}"
        );
        assert!(after.failure_reason.is_none(), "{after:?}");

        let events = broker.read_events(&task_id, 0, 100).await.unwrap();
        assert!(
            events.iter().any(|e| e.event_type == "task_approved"),
            "the approval itself must survive untouched: {events:?}"
        );
        assert!(
            upstream.received_requests().await.unwrap().is_empty(),
            "a deferred row must never reach the upstream agent"
        );
    }

    /// Same guard, the other reachable shape (path 1 of the brief's three):
    /// `InputRequired` with `parked == None` and an expired lease, from a
    /// dispatcher killed after claiming but before the `InputRequired ->
    /// Working` transition. `pending_approval` is a predicate over the event
    /// log, not `TaskRecord::state`, so this is the same guard as the
    /// `Working` case above, not a second one — this test exists to prove
    /// that claim rather than merely assert it in a doc comment.
    #[tokio::test]
    async fn reaper_defers_an_input_required_task_with_an_undispatched_approval() {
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

        let task_id = seed_abandoned_input_required_task(&broker, &store, "worker").await;
        append_undispatched_approval(&broker, &task_id).await;

        let clients = ReaperClients {
            registry: registry.clone(),
            http: reqwest::Client::new(),
            metrics: Arc::new(GatewayMetrics::default()),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(20));

        tokio::time::sleep(Duration::from_millis(200)).await;

        let after = store
            .get(&task_id)
            .await
            .unwrap()
            .expect("task must still exist");
        assert_eq!(
            after.state,
            TaskState::InputRequired,
            "a pending approval must leave the row non-terminal: {after:?}"
        );
        assert!(after.failure_reason.is_none(), "{after:?}");
        assert!(
            upstream.received_requests().await.unwrap().is_empty(),
            "a deferred row must never reach the upstream agent"
        );
    }

    /// Builds a leased-and-expired task sitting at `InputRequired` with a
    /// genuinely **parked**, still-undecided request (`parked == Some`) —
    /// Important 6's own shape (whole-branch review), reachable whenever a
    /// concurrent stream held the `live-` lease for the request it was
    /// about to park (or had just parked) and that replica died before
    /// releasing it. `TaskBroker::park` itself needs no lease — the park
    /// call is a plain store write — so this fixture claims one separately,
    /// exactly like `seed_abandoned_input_required_task` does, to simulate
    /// the stream's own now-dead claim. No `upstream_task_id` is ever set:
    /// a request parked before dispatch never reached upstream.
    async fn seed_abandoned_parked_task(
        broker: &TaskBroker,
        store: &Arc<dyn TaskStore>,
        agent_id: &str,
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
            .park(
                &task_id,
                &ParkedRequest {
                    request_id: "req-parked".into(),
                    data: json!({ "body": { "jsonrpc": "2.0", "method": "message/send" } }),
                },
            )
            .await
            .expect("park");
        store
            .claim_lease(&task_id, "dead-owner", None, Duration::ZERO)
            .await
            .expect("claim an instantly-expired lease, simulating a dead claimant");
        task_id
    }

    /// Important 6 (whole-branch review): `reaper.rs`'s `pending_approval`
    /// guard answers "was this *already approved* and not yet dispatched?"
    /// — it says nothing about a row still **awaiting** that decision in
    /// the first place. Before this fix, a parked, still-undecided row
    /// with an expired lease fell straight through to `fail_with_lease_
    /// expired` (`streaming_agent` is always `None` here: no
    /// `upstream_task_id` was ever learned), transitioning it to `Failed`
    /// with `failure_reason = "lease_expired"` — and `admin::approve_task`/
    /// `reject_task` both refuse anything but `InputRequired`, so the
    /// operator's still-pending decision became permanently
    /// un-actionable. The correct action is the same one `pending_approval`
    /// already takes for an approved-but-undispatched row: release the
    /// lease and leave the row exactly as it was for a human to decide.
    ///
    /// RED evidence: with the `still_parked` check in `reap_one` removed,
    /// this test's row is reaped — `after.state` reads `Failed` with
    /// `failure_reason: Some("lease_expired")`, and a later `take_parked`
    /// on it would return `None` — rather than staying `InputRequired`
    /// with the parked request intact. Confirmed by commenting out that
    /// check and observing exactly that failure before restoring the fix.
    #[tokio::test]
    async fn reaper_defers_a_parked_task_still_awaiting_a_decision() {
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

        let task_id = seed_abandoned_parked_task(&broker, &store, "worker").await;

        let clients = ReaperClients {
            registry: registry.clone(),
            http: reqwest::Client::new(),
            metrics: Arc::new(GatewayMetrics::default()),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(20));

        tokio::time::sleep(Duration::from_millis(200)).await;

        let after = store
            .get(&task_id)
            .await
            .unwrap()
            .expect("task must still exist");
        assert_eq!(
            after.state,
            TaskState::InputRequired,
            "a row still awaiting a human decision must be left exactly as it was, not reaped: \
             {after:?}"
        );
        assert!(after.failure_reason.is_none(), "{after:?}");
        assert!(
            upstream.received_requests().await.unwrap().is_empty(),
            "a parked, undecided row has nothing in flight to re-attach to and must never reach \
             the upstream agent"
        );

        let rows = broker
            .list(&TaskListFilter {
                task_id: Some(task_id.clone()),
                ..Default::default()
            })
            .await
            .expect("list");
        let parked = rows
            .into_iter()
            .next()
            .and_then(|row| row.parked)
            .expect("the parked request must survive the reaper untouched");
        assert_eq!(parked.request_id, "req-parked", "{parked:?}");
    }

    /// Important 3 (Task 18 fix round 1): pins the accepted-duplication
    /// decision documented at `reaper.rs`'s module docs and at
    /// `apply_one_frame`'s `append_then_forward` call site.
    /// A frame identical to one already in the log before the re-attach is
    /// persisted a second time rather than suppressed — proving the
    /// documented behaviour is the actual behaviour, not merely asserted.
    ///
    /// No RED evidence in the usual sense: no implementation changed for
    /// this item (the brief's own escape hatch — "document the duplication
    /// as accepted ... rather than implementing a dedup you do not believe
    /// in" — was taken), so there is no prior behaviour this test could
    /// fail against before a fix landed. What this test pins did not exist
    /// as a named, asserted fact before this round; it is not a regression
    /// guard against a code change that has not happened.
    #[tokio::test]
    async fn reaper_reattach_does_not_dedup_against_the_existing_tail() {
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
        let task_id = seed_abandoned_task(&broker, &store, "worker", Some("upstream-dup-1")).await;

        // The "working" frame's `result.id` is the *local* (Synapse) task
        // id, not `upstream-dup-1` — so `events::translate_frame` (which
        // only rewrites an `id` matching the upstream id it is told about)
        // has nothing to substitute, and its mandatory reserialization of
        // an already-canonical `serde_json::Value::to_string()` is
        // idempotent. This makes the frame this test pre-seeds below
        // byte-for-byte identical to what the reaper will itself append
        // after resubscribing — a deliberate choice to make the dedup
        // question decidable by exact equality without depending on
        // `translate_frame`'s own (non-`pub`) internals from this
        // external test crate.
        let working_envelope = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": { "id": task_id, "status": { "state": "working" } },
        });
        let working_frame_text = format!("data: {working_envelope}\n\n");
        let completed_envelope = json!({
            "jsonrpc": "2.0",
            "id": 2,
            "result": { "id": task_id, "status": { "state": "completed" } },
        });
        let completed_frame_text = format!("data: {completed_envelope}\n\n");

        let upstream = MockServer::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/a2a"))
            .and(MethodIs("tasks/resubscribe"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_raw(
                        format!("{working_frame_text}{completed_frame_text}").into_bytes(),
                        "text/event-stream",
                    ),
            )
            .mount(&upstream)
            .await;

        let registry = Arc::new(A2aRegistry::new());
        register_test_agent(
            &registry,
            "worker",
            &format!("{}/a2a", upstream.uri()),
            true,
        );

        // Simulate the dead replica having already persisted the "working"
        // frame above before its lease expired — the exact condition
        // Important 3 describes: the row this reaper re-attaches to is not
        // starting its event log from empty.
        broker
            .append_event(
                &task_id,
                &NewTaskEvent {
                    timestamp: Utc::now(),
                    event_type: "frame".to_string(),
                    details: json!({
                        "frame_b64": base64_encode(working_frame_text.as_bytes()),
                    }),
                },
            )
            .await
            .expect("seed the dead replica's own already-persisted frame");

        let clients = ReaperClients {
            registry: registry.clone(),
            http: reqwest::Client::new(),
            metrics: Arc::new(GatewayMetrics::default()),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(20));

        let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
        assert_eq!(after.state, TaskState::Completed, "{after:?}");

        let events = broker.read_events(&task_id, 0, 100).await.unwrap();
        let working_frame_b64 = base64_encode(working_frame_text.as_bytes());
        let working_frame_count = events
            .iter()
            .filter(|e| {
                e.event_type == "frame"
                    && e.details.get("frame_b64").and_then(Value::as_str)
                        == Some(&working_frame_b64)
            })
            .count();
        assert_eq!(
            working_frame_count, 2,
            "the re-attach must not dedup against the dead replica's own already-persisted \
             frame — both copies must be present: {events:?}"
        );
    }

    /// Minimal standalone base64 encode, matching `events.rs`'s own
    /// `FRAME_EVENT_TYPE` encoding, so
    /// `reaper_reattach_does_not_dedup_against_the_existing_tail` can seed a
    /// pre-existing frame in exactly the shape `translate_frame` produces
    /// without depending on that function's own (non-`pub`) internals.
    fn base64_encode(bytes: &[u8]) -> String {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(bytes)
    }

    /// Important 2 (Task 18 fix round 1): a still-working upstream agent —
    /// one whose `tasks/resubscribe` response never finishes arriving, the
    /// normal shape of "still working", not a failure — must not pin this
    /// reaper's sweep behind the outbound `reqwest::Client`'s own (much
    /// longer) timeout. `Reaper::spawn`'s `sweep_interval` here is 200ms, so
    /// `reattach_budget` grants `attempt_reattach` 100ms; the mocked
    /// response is delayed 10s, far longer than both that budget and this
    /// test's own 5s `wait_for_task_state` ceiling.
    ///
    /// RED evidence: before this round, `attempt_reattach` read `resp.
    /// bytes()` with no timeout of its own, bounded only by the outbound
    /// client's 120s (here, this test's `reqwest::Client::new()` has no
    /// timeout at all, so it would wait for the full 10s delay plus
    /// whatever `wiremock` adds). Verified live: temporarily replacing
    /// `tokio::time::timeout(ctx.budget, ...)` in `attempt_reattach` with a
    /// bare `.await` on the inner future made this test hang well past its
    /// own 5s `wait_for_task_state` timeout (reverted immediately after).
    #[tokio::test]
    async fn expired_lease_reattach_times_out_within_its_budget_not_the_full_client_timeout() {
        let upstream = MockServer::start().await;
        Mock::given(wiremock::matchers::method("POST"))
            .and(wiremock::matchers::path("/a2a"))
            .and(MethodIs("tasks/resubscribe"))
            .respond_with(
                ResponseTemplate::new(200)
                    .insert_header("content-type", "text/event-stream")
                    .set_body_raw(
                        b"data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"id\":\"ignored\",\
                          \"status\":{\"state\":\"completed\"}}}\n\n"
                            .to_vec(),
                        "text/event-stream",
                    )
                    // Longer than this test's own `wait_for_task_state`
                    // ceiling (5s) and far longer than `reattach_budget`
                    // (100ms) — if the per-attempt timeout were missing,
                    // this test would hang until this delay elapses, not
                    // merely run slowly.
                    .set_delay(Duration::from_secs(10)),
            )
            .mount(&upstream)
            .await;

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
            true,
        );

        let task_id = seed_abandoned_task(&broker, &store, "worker", Some("upstream-slow-1")).await;

        let clients = ReaperClients {
            registry: registry.clone(),
            // No client-level timeout at all: the only thing that can cut
            // this short is `attempt_reattach`'s own per-attempt budget.
            http: reqwest::Client::new(),
            metrics: Arc::new(GatewayMetrics::default()),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(200));

        let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
        assert_eq!(
            after.state,
            TaskState::Failed,
            "a re-attach that never finishes inside its budget must be treated as failed, not \
             awaited indefinitely: {after:?}"
        );
        assert_eq!(after.failure_reason.as_deref(), Some("lease_expired"));
    }

    /// Important 1 (Task 18 fix round 2) — the brief's own correction to
    /// fix round 1's per-attempt budget: "a re-attach attempt that is
    /// making progress must not terminate the task." This upstream is
    /// healthy, not stuck — it keeps sending frames throughout — but it is
    /// slower than one `reattach_budget` window: four gaps of 120ms each
    /// between frames, 480ms of total elapsed time against a 300ms budget
    /// (`sweep_interval` here is 600ms, so `reattach_budget` grants 300ms).
    /// No individual gap exceeds the budget, so this reaper must not
    /// conclude the upstream is dead.
    ///
    /// A real TCP + axum upstream is used here, not `wiremock`: the mocked
    /// response needs to deliver distinct chunks spaced out over real
    /// time (each chunk's own send gated behind its own `sleep` inside the
    /// response body's stream), which `wiremock`'s `set_delay` cannot do —
    /// it only delays the response as a whole, not individual chunks
    /// within it.
    ///
    /// RED evidence (demonstrated live): temporarily wrapped
    /// `drain_and_apply`'s whole call in `attempt_reattach` with
    /// `tokio::time::timeout(ctx.budget, drain_and_apply(ctx,
    /// resp)).await.unwrap_or(false)` — reproducing fix round 1's
    /// whole-attempt-budget shape exactly. This test then failed:
    /// `left: Failed, right: Completed` (the task was reaped as
    /// `lease_expired` partway through the frame sequence, well before the
    /// terminal frame at ~480ms ever arrived, because the 300ms budget
    /// covered the whole attempt rather than resetting on each chunk).
    /// Reverted immediately after confirming; the test passes again with
    /// the per-chunk-reset budget restored.
    #[tokio::test]
    async fn reaper_slow_but_progressing_reattach_is_not_reaped() {
        use axum::body::Body;
        use axum::http::{header, HeaderValue, StatusCode};
        use axum::response::IntoResponse;
        use axum::routing::post;
        use axum::Router;

        let upstream_task_id = "upstream-slow-progress-1";
        let frame = |seq: u64, state: &str| -> Vec<u8> {
            let envelope = json!({
                "jsonrpc": "2.0",
                "id": seq,
                "result": { "id": upstream_task_id, "status": { "state": state } },
            });
            format!("data: {envelope}\n\n").into_bytes()
        };
        let gap = Duration::from_millis(120);
        let steps: Vec<(Duration, Vec<u8>)> = vec![
            (Duration::ZERO, frame(1, "working")),
            (gap, frame(2, "working")),
            (gap, frame(3, "working")),
            (gap, frame(4, "working")),
            (gap, frame(5, "completed")),
        ];

        let router = Router::new().route(
            "/a2a",
            post(move || {
                let steps = steps.clone();
                async move {
                    let body_stream = futures::stream::unfold(0usize, move |i| {
                        let steps = steps.clone();
                        async move {
                            if i >= steps.len() {
                                return None;
                            }
                            let (delay, bytes) = steps[i].clone();
                            tokio::time::sleep(delay).await;
                            Some((Ok::<_, std::io::Error>(Bytes::from(bytes)), i + 1))
                        }
                    });
                    let mut resp = (StatusCode::OK, Body::from_stream(body_stream)).into_response();
                    resp.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("text/event-stream"),
                    );
                    resp
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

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
        register_test_agent(&registry, "worker", &format!("http://{addr}/a2a"), true);

        let task_id = seed_abandoned_task(&broker, &store, "worker", Some(upstream_task_id)).await;

        let clients = ReaperClients {
            registry: registry.clone(),
            // No client-level timeout: only `reattach_budget` (300ms,
            // derived from the 600ms sweep interval below) can cut this
            // attempt short, and it must not, since no single gap between
            // frames exceeds it.
            http: reqwest::Client::new(),
            metrics: Arc::new(GatewayMetrics::default()),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(600));

        let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
        assert_eq!(
            after.state,
            TaskState::Completed,
            "a re-attach that keeps making progress — no single gap between frames exceeds the \
             per-attempt budget — must reach the upstream's real terminal state, not be reaped \
             as lease_expired merely for running longer than one budget window: {after:?}"
        );
        assert!(after.failure_reason.is_none(), "{after:?}");
    }

    /// Task 18 fix round 3, item 1: `drain_and_apply`'s own idle-timeout
    /// branch (the `Err(_)` arm of the `tokio::time::timeout(ctx.budget,
    /// byte_stream.next())` call inside its loop) had no test in any
    /// flavour. The two tests that come closest each exercise one half of
    /// a different pair of branches:
    /// `expired_lease_reattach_times_out_within_its_budget_not_the_full_client_timeout`
    /// uses `wiremock`'s `set_delay`, which delays the *entire* response —
    /// headers included — so it never reaches `drain_and_apply` at all; it
    /// fails inside `attempt_reattach`'s separate connect-phase `timeout`
    /// call, on a different future.
    /// `reaper_slow_but_progressing_reattach_is_not_reaped` reaches
    /// `drain_and_apply` but only ever exercises the success path — no gap
    /// in that test exceeds the budget.
    ///
    /// This test is the one that actually drives `drain_and_apply`'s idle
    /// branch: headers arrive immediately, two ordinary (non-terminal)
    /// frames arrive promptly — well inside the budget, so real progress is
    /// made and persisted first — and then the connection goes silent, held
    /// open (not closed) for far longer than one budget window, with no
    /// terminal frame ever sent. A real axum upstream is used, not
    /// `wiremock`, for the same reason the progressing test uses one:
    /// `wiremock::set_delay` cannot gate individual chunks within one
    /// response, only the response as a whole.
    ///
    /// RED evidence (demonstrated live): temporarily replaced
    /// `tokio::time::timeout(ctx.budget, byte_stream.next()).await` inside
    /// `drain_and_apply` with a bare `byte_stream.next().await` (removing
    /// the idle-timeout branch entirely). The upstream in this test never
    /// closes the connection or sends a terminal frame on its own — it
    /// holds the connection open indefinitely after the second frame — so
    /// with the timeout removed, `drain_and_apply` blocked forever waiting
    /// on that same `.next()` call, and this test's own 5s
    /// `wait_for_task_state` ceiling fired: "timed out waiting for task
    /// state", a definite failure distinct from the expected `Failed`/
    /// `lease_expired` outcome. Reverted immediately after confirming; the
    /// test passes again with the per-chunk timeout restored.
    #[tokio::test]
    async fn reaper_reattach_stalls_after_progress_is_reaped() {
        use axum::body::Body;
        use axum::http::{header, HeaderValue, StatusCode};
        use axum::response::IntoResponse;
        use axum::routing::post;
        use axum::Router;

        let upstream_task_id = "upstream-stalls-after-progress-1";
        let frame = |seq: u64, state: &str| -> Vec<u8> {
            let envelope = json!({
                "jsonrpc": "2.0",
                "id": seq,
                "result": { "id": upstream_task_id, "status": { "state": state } },
            });
            format!("data: {envelope}\n\n").into_bytes()
        };
        // Two frames, both well inside the 300ms budget below (sweep
        // interval 600ms — Important 11, whole-branch review: widened from
        // a 100ms budget/200ms interval so the 20ms gap between frames
        // leaves comfortable margin against CI scheduling jitter, matching
        // this file's sibling test `reaper_slow_but_progressing_reattach_
        // is_not_reaped`'s own 120ms-gaps-against-300ms-budget ratio
        // instead of a tighter one; a frame arriving late enough to blow
        // through too tight a budget would still land this test on
        // `Failed`/`lease_expired`, but for the wrong reason — the
        // idle-timeout firing on CI slowness, not on the 3600s silence
        // this test means to exercise), followed by silence held open far
        // longer than any budget this test configures — long enough that,
        // absent the idle-timeout fix, this test would hang rather than
        // merely run slowly; see the RED-evidence note above.
        let steps: Vec<(Duration, Vec<u8>)> = vec![
            (Duration::ZERO, frame(1, "working")),
            (Duration::from_millis(20), frame(2, "working")),
        ];

        let router = Router::new().route(
            "/a2a",
            post(move || {
                let steps = steps.clone();
                async move {
                    let body_stream = futures::stream::unfold(0usize, move |i| {
                        let steps = steps.clone();
                        async move {
                            match steps.get(i) {
                                Some((delay, bytes)) => {
                                    tokio::time::sleep(*delay).await;
                                    Some((
                                        Ok::<_, std::io::Error>(Bytes::from(bytes.clone())),
                                        i + 1,
                                    ))
                                }
                                // Gone silent: hold the connection open with
                                // no further bytes for far longer than any
                                // budget configured below — `drain_and_apply`'s
                                // own per-chunk timeout must fire long before
                                // this elapses.
                                None => {
                                    tokio::time::sleep(Duration::from_secs(3600)).await;
                                    None
                                }
                            }
                        }
                    });
                    let mut resp = (StatusCode::OK, Body::from_stream(body_stream)).into_response();
                    resp.headers_mut().insert(
                        header::CONTENT_TYPE,
                        HeaderValue::from_static("text/event-stream"),
                    );
                    resp
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });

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
        register_test_agent(&registry, "worker", &format!("http://{addr}/a2a"), true);

        let task_id = seed_abandoned_task(&broker, &store, "worker", Some(upstream_task_id)).await;

        let clients = ReaperClients {
            registry: registry.clone(),
            // No client-level timeout: only `reattach_budget` (300ms,
            // derived from the 600ms sweep interval below) can cut this
            // attempt short, and here it must — the silence after the
            // second frame is held open for 3600s, far past the budget.
            http: reqwest::Client::new(),
            metrics: Arc::new(GatewayMetrics::default()),
        };
        let _handle = Reaper::spawn(broker.clone(), clients, Duration::from_millis(600));

        let after = wait_for_task_state(&store, &task_id, TaskState::is_terminal).await;
        assert_eq!(
            after.state,
            TaskState::Failed,
            "a re-attach that makes real progress and then goes idle for a full budget window, \
             with no terminal frame ever arriving, must be reaped as lease_expired — not \
             awaited indefinitely and not left Working: {after:?}"
        );
        assert_eq!(after.failure_reason.as_deref(), Some("lease_expired"));
    }
}
