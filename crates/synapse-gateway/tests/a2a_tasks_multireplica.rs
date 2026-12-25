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
#![cfg(feature = "tasks-sqlite")]

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use synapse::tasks::lease::{replica_id_from, LeaseGuard};
use synapse::tasks::sqlite::SqliteTaskStore;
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
