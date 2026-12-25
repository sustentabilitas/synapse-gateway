//! The `TaskStore` conformance suite.
//!
//! This is the single most load-bearing artifact for pluggable persistence in this
//! project: a trait lets someone write a backend, this suite lets them know it
//! works. Every backend — in-tree or third-party — is expected to run it against a
//! fresh store and have it pass.
//!
//! Each guarantee below gets its own `pub async fn`, named exactly as pinned by the
//! task brief (later tasks refer to these names). `run_conformance_suite` runs
//! every case — the ten originally pinned, plus `mark_degraded_is_independent_of_
//! terminal_state`, added when Task 5 made `mark_degraded` a load-bearing trait
//! method (spec §5.13's `degraded` flag), plus `set_upstream_task_id_persists_
//! and_leaves_state_untouched`, added when Task 7 made `set_upstream_task_id` a
//! load-bearing trait method (spec §5.6: the upstream id learned on first
//! contact must be persisted across requests for Mirror-mode id translation to
//! work at all), plus `push_configs_set_list_delete_round_trip`, added when
//! Task 8 made `set_push_config`/`push_configs`/`delete_push_config` load-bearing
//! trait methods (spec §5.8: push-notification subscriptions are gateway-owned
//! state with nothing upstream to fall back to, so a backend that no-ops these
//! three would silently lose every webhook registration), plus
//! `release_lease_by_holder_unblocks_reclaim`, added when Task 17 made
//! `release_lease` a load-bearing trait method (the means `LeaseGuard`'s `Drop`
//! uses to make a task reclaimable the instant a claimant finishes rather than
//! waiting out `ttl`), plus `expired_leases_lists_only_non_terminal_expired_
//! leases_respecting_limit`, added when Task 18's reaper made `expired_leases`
//! a load-bearing trait method (it is the reaper's sole read path for finding
//! abandoned work — a backend that ships it as a no-op, or that forgets the
//! terminal-state exclusion, would starve the reaper or hand it rows it must
//! never touch), plus `heartbeat_extends_expiry_for_the_holder_and_fails_for_
//! others`, added for the whole-branch review's Important 3 — `heartbeat` was
//! load-bearing (every `LeaseGuard` spawns a background loop that calls it)
//! from the moment Task 17 introduced it, but had carried no conformance case
//! of its own since, plus `read_events_cursor_is_exclusive_and_limit_returns_
//! earliest`, added for that same review's Important 4 — `read_events`'s
//! cursor (`after_seq` exclusive) and `limit` (earliest N, not latest N)
//! semantics were pinned only at `(task_id, 0, 10)`, never exercising
//! either one, though both decide whether `events.rs`'s replay pagination
//! terminates and whether `dispatch::pending_approval`'s exactly-once
//! admission reads what it claims to. Per the standing ruling from Task 2: any task that makes
//! a trait method load-bearing extends this suite with a case for it — a backend
//! that ships a method as a silent no-op must fail the suite, not pass it.
//!
//! The two concurrency-proving cases (`concurrent_appends_allocate_distinct_seqs`,
//! `concurrent_reapers_yield_exactly_one_winner`) and the terminal-state race case
//! (`cancel_racing_terminal_frame_leaves_one_terminal_state`) use a `tokio::sync::
//! Barrier` to line every racer up at the same starting line and `tokio::spawn` to
//! put them on the runtime's task scheduler. They only prove what they claim to
//! prove when the calling runtime is genuinely multi-threaded (`#[tokio::test(flavor
//! = "multi_thread", worker_threads = N)]` with `N` at least as large as the racer
//! count) — on a single-threaded runtime the racers merely interleave cooperatively
//! at await points, and `MemoryTaskStore`'s `parking_lot` guards have no await point
//! inside their critical section, so a single-threaded run would not exercise real
//! contention and could pass against a broken, non-atomic backend.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use tokio::sync::Barrier;

use crate::error::TaskStoreError;
use crate::types::{
    EventFilter, LeaseClaim, NewTaskEvent, ParkedRequest, PushConfig, TaskListFilter, TaskRecord,
    TaskState, MAX_TASK_LIST_LIMIT,
};
use crate::TaskStore;

fn sample_record(task_id: &str) -> TaskRecord {
    let now = Utc::now();
    TaskRecord {
        task_id: task_id.to_string(),
        agent_id: "conformance-agent".to_string(),
        tenant: "conformance-tenant".to_string(),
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

fn sample_event(event_type: &str) -> NewTaskEvent {
    NewTaskEvent {
        timestamp: Utc::now(),
        event_type: event_type.to_string(),
        details: serde_json::json!({}),
    }
}

// --- Guarantee 1: seq is monotonic, gapless, and never reused, even under
// concurrent appends. The store is the sole allocator. ---

/// Sequential appends to one task get consecutive seqs starting at 1, and
/// `read_events` reflects them in that same gapless order.
pub async fn seq_is_monotonic_and_gapless(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-seq-monotonic-and-gapless";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");

    let mut appended_seqs = Vec::with_capacity(5);
    for i in 0..5 {
        let seq = store
            .append_event(task_id, &sample_event(&format!("event-{i}")))
            .await
            .expect("append event");
        appended_seqs.push(seq);
    }

    assert_eq!(
        appended_seqs,
        vec![1, 2, 3, 4, 5],
        "seqs must be strictly increasing, gapless, and start at 1"
    );

    let events = store
        .read_events(task_id, 0, 10)
        .await
        .expect("read events");
    let read_seqs: Vec<u64> = events.iter().map(|event| event.seq).collect();
    assert_eq!(
        read_seqs, appended_seqs,
        "read_events must return the same gapless seqs"
    );
}

/// 32 callers append to the *same* task concurrently, all released from a barrier at
/// once. The returned seqs must be exactly `1..=32` with no duplicate and no gap — a
/// read-modify-write that is not under one lock acquisition can allocate the same
/// seq to two callers or skip one, which this would catch.
pub async fn concurrent_appends_allocate_distinct_seqs(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-concurrent-appends-distinct-seqs";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");

    let concurrency: usize = 32;
    let barrier = Arc::new(Barrier::new(concurrency));

    let handles: Vec<_> = (0..concurrency)
        .map(|i| {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                barrier.wait().await;
                store
                    .append_event(task_id, &sample_event(&format!("concurrent-{i}")))
                    .await
                    .expect("append event")
            })
        })
        .collect();

    let mut seqs = Vec::with_capacity(concurrency);
    for handle in handles {
        seqs.push(handle.await.expect("task join"));
    }
    seqs.sort_unstable();

    let expected: Vec<u64> = (1..=concurrency as u64).collect();
    assert_eq!(
        seqs, expected,
        "32 concurrent appends must allocate exactly 1..=32 with no duplicates or gaps"
    );
}

// --- Guarantee 2: lease claim is a compare-and-swap; a lost race is `Conflict`,
// not an error. ---

/// Claiming with a matching `expected` (including the initial `None` on an unleased
/// task) succeeds and returns the new owner and expiry.
pub async fn claim_lease_succeeds_on_matching_owner(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-claim-lease-succeeds-on-matching-owner";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");
    let ttl = Duration::from_secs(30);

    match store
        .claim_lease(task_id, "worker-a", None, ttl)
        .await
        .expect("claim lease")
    {
        LeaseClaim::Acquired { owner, .. } => assert_eq!(owner, "worker-a"),
        LeaseClaim::Conflict { held_by } => {
            panic!("expected Acquired on an unleased task, got Conflict({held_by})")
        }
    }

    // Re-claiming with the now-correct expected owner (a renewal) also succeeds.
    match store
        .claim_lease(task_id, "worker-a", Some("worker-a"), ttl)
        .await
        .expect("claim lease")
    {
        LeaseClaim::Acquired { owner, .. } => assert_eq!(owner, "worker-a"),
        LeaseClaim::Conflict { held_by } => {
            panic!("expected Acquired on a matching renewal, got Conflict({held_by})")
        }
    }
}

/// Claiming with a stale `expected` (one that does not match the current holder)
/// loses the race and returns `LeaseClaim::Conflict` naming the real holder — this is
/// an ordinary outcome, not a `TaskStoreError`.
pub async fn claim_lease_fails_on_stale_expectation(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-claim-lease-fails-on-stale-expectation";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");
    let ttl = Duration::from_secs(30);

    match store
        .claim_lease(task_id, "worker-a", None, ttl)
        .await
        .expect("claim lease")
    {
        LeaseClaim::Acquired { owner, .. } => assert_eq!(owner, "worker-a"),
        LeaseClaim::Conflict { held_by } => {
            panic!("expected the first claim to succeed, got Conflict({held_by})")
        }
    }

    // worker-b expects no owner, but worker-a already holds it: stale, so Conflict.
    match store
        .claim_lease(task_id, "worker-b", None, ttl)
        .await
        .expect("claim_lease call itself must still succeed")
    {
        LeaseClaim::Conflict { held_by } => assert_eq!(held_by, "worker-a"),
        LeaseClaim::Acquired { owner, .. } => {
            panic!("expected Conflict on a stale expectation, got Acquired({owner})")
        }
    }

    // worker-b expects the wrong current owner: still stale, still Conflict.
    match store
        .claim_lease(task_id, "worker-b", Some("worker-c"), ttl)
        .await
        .expect("claim_lease call itself must still succeed")
    {
        LeaseClaim::Conflict { held_by } => assert_eq!(held_by, "worker-a"),
        LeaseClaim::Acquired { owner, .. } => {
            panic!("expected Conflict on a stale expectation, got Acquired({owner})")
        }
    }
}

/// Important 3 (whole-branch review): `heartbeat` is load-bearing — every
/// `LeaseGuard` spawns a background loop that calls it on an interval
/// (`tasks::lease`), and the reaper's entire "an expired lease really means
/// the holder died" argument rests on a holder's own heartbeat actually
/// renewing `lease_expires_at`. A backend that shipped `heartbeat` as
/// `Ok(())` with no write would pass every other case in this suite and
/// then let a second reaper double-act on every long-running re-attach —
/// third instance of this class of gap on this branch. Pins the trait doc's
/// three guarantees directly: a heartbeat by the holder extends
/// `lease_expires_at`; a heartbeat by a non-holder fails (`LeaseConflict`);
/// a heartbeat never changes `lease_owner`.
pub async fn heartbeat_extends_expiry_for_the_holder_and_fails_for_others(
    store: Arc<dyn TaskStore>,
) {
    let task_id = "conformance-heartbeat-extends-expiry-for-the-holder-and-fails-for-others";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");

    let short_ttl = Duration::from_secs(30);
    let first_expiry = match store
        .claim_lease(task_id, "worker-a", None, short_ttl)
        .await
        .expect("claim lease")
    {
        LeaseClaim::Acquired { expires_at, .. } => expires_at,
        LeaseClaim::Conflict { held_by } => {
            panic!("expected the first claim to succeed, got Conflict({held_by})")
        }
    };

    // A non-holder's heartbeat must fail outright, not silently extend the
    // real holder's lease nor silently no-op.
    let err = store
        .heartbeat(task_id, "worker-b", short_ttl)
        .await
        .expect_err("heartbeat from a non-holder must fail");
    assert!(
        matches!(err, TaskStoreError::LeaseConflict { .. }),
        "expected LeaseConflict from a non-holder's heartbeat, got {err:?}"
    );
    let after_foreign_heartbeat = store
        .get(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(
        after_foreign_heartbeat.lease_owner.as_deref(),
        Some("worker-a"),
        "a non-holder's failed heartbeat must not change lease_owner"
    );

    // The holder's own heartbeat, with a strictly longer TTL, must extend
    // lease_expires_at — and must not change lease_owner.
    let longer_ttl = Duration::from_secs(600);
    store
        .heartbeat(task_id, "worker-a", longer_ttl)
        .await
        .expect("heartbeat by the holder must succeed");
    let after_own_heartbeat = store
        .get(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(
        after_own_heartbeat.lease_owner.as_deref(),
        Some("worker-a"),
        "a heartbeat must never change lease_owner"
    );
    assert!(
        after_own_heartbeat.lease_expires_at.expect("still leased") > first_expiry,
        "a heartbeat by the holder must extend lease_expires_at, not leave it unchanged"
    );
}

/// 8 reapers race to claim an unleased task's lease with `expected: None`, all
/// released from a barrier at once. Exactly one must observe `Acquired`; the other 7
/// must observe `Conflict`. A CAS that is not a single atomic read-and-write can let
/// more than one racer see "unleased" before any of them writes, which this would
/// catch.
pub async fn concurrent_reapers_yield_exactly_one_winner(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-concurrent-reapers-yield-exactly-one-winner";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");

    let reapers: usize = 8;
    let barrier = Arc::new(Barrier::new(reapers));
    let ttl = Duration::from_secs(30);

    let handles: Vec<_> = (0..reapers)
        .map(|i| {
            let store = Arc::clone(&store);
            let barrier = Arc::clone(&barrier);
            tokio::spawn(async move {
                let owner = format!("reaper-{i}");
                barrier.wait().await;
                store
                    .claim_lease(task_id, &owner, None, ttl)
                    .await
                    .expect("claim lease")
            })
        })
        .collect();

    let mut results = Vec::with_capacity(reapers);
    for handle in handles {
        results.push(handle.await.expect("task join"));
    }

    let acquired = results
        .iter()
        .filter(|claim| matches!(claim, LeaseClaim::Acquired { .. }))
        .count();
    let conflicts = results
        .iter()
        .filter(|claim| matches!(claim, LeaseClaim::Conflict { .. }))
        .count();

    assert_eq!(
        acquired, 1,
        "exactly one of 8 concurrent reapers must win the lease"
    );
    assert_eq!(
        conflicts,
        reapers - 1,
        "the other 7 reapers must observe Conflict"
    );
}

/// `release_lease` is the means Task 17's `LeaseGuard` relies on (via its
/// `Drop`) to make a completed claim's task reclaimable the instant a
/// claimant finishes, rather than waiting for `ttl` to elapse. Pins the
/// three guarantees the Task 17 carry file calls for in one case: release by
/// the holder succeeds and leaves the row claimable again with `expected:
/// None`; release by a non-holder is a no-op that does not disturb the real
/// holder's lease; and releasing an already-released lease is not an error.
pub async fn release_lease_by_holder_unblocks_reclaim(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-release-lease-by-holder-unblocks-reclaim";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");
    let ttl = Duration::from_secs(30);

    store
        .claim_lease(task_id, "worker-a", None, ttl)
        .await
        .expect("claim lease");

    // A non-holder's release must be a no-op: the lease is untouched.
    let released_by_non_holder = store
        .release_lease(task_id, "worker-b")
        .await
        .expect("release_lease call itself must not error");
    assert!(
        !released_by_non_holder,
        "a non-holder's release must not report true"
    );
    match store
        .claim_lease(task_id, "worker-b", None, ttl)
        .await
        .expect("claim lease")
    {
        LeaseClaim::Conflict { held_by } => assert_eq!(held_by, "worker-a"),
        LeaseClaim::Acquired { owner, .. } => {
            panic!("a non-holder's release must not have cleared the lease, got Acquired({owner})")
        }
    }

    let released = store
        .release_lease(task_id, "worker-a")
        .await
        .expect("release by the holder must succeed");
    assert!(released, "release by the holder must report true");

    // Important 4 (fix round 1): claimability via `expected: None` only
    // requires `lease_owner IS NULL` — it says nothing about
    // `lease_expires_at`. A backend that clears `lease_owner` but leaves
    // `lease_expires_at` set would still pass the claimability check below,
    // and then be returned by `expired_leases` forever: the exact
    // "reaper picking up tasks forever" bug Task 3's ruling fixed. Pin both
    // columns clear, per the trait doc at `lib.rs`'s `release_lease`.
    let after_release = store
        .get(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert!(
        after_release.lease_expires_at.is_none(),
        "release by the holder must also clear lease_expires_at, not just lease_owner"
    );

    // Now claimable again with expected: None, with no wait for `ttl`.
    match store
        .claim_lease(task_id, "worker-c", None, ttl)
        .await
        .expect("claim lease")
    {
        LeaseClaim::Acquired { owner, .. } => assert_eq!(owner, "worker-c"),
        LeaseClaim::Conflict { held_by } => panic!(
            "expected the released lease to be immediately claimable, got Conflict({held_by})"
        ),
    }

    // Releasing an already-released lease (by a prior holder who no longer
    // holds it) is not an error, and must not disturb worker-c's lease.
    let released_again = store
        .release_lease(task_id, "worker-a")
        .await
        .expect("release_lease on an already-released lease must not error");
    assert!(
        !released_again,
        "releasing an already-released lease must report false, not true"
    );
    let record = store
        .get(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(
        record.lease_owner.as_deref(),
        Some("worker-c"),
        "a stale release must not disturb the current holder's lease"
    );
}

/// `expired_leases` is the reaper's (Task 18, spec §5.7) sole read path: a
/// backend that returns the wrong rows here either starves it (a genuinely
/// abandoned task never recovers) or hands it work it must never touch —
/// the exact "reaper picking up tasks forever" failure mode Task 3's ruling
/// already fixed for `release_lease`. Pins every boundary the trait doc
/// requires in one case: a non-terminal task whose lease has actually
/// expired is returned; one whose lease is still live is not; one with no
/// lease at all is not; one whose lease is expired but whose state is
/// terminal is not (the trait doc's own "stale data, not reaper work"
/// rule); and `limit` caps how many rows come back even when more qualify.
pub async fn expired_leases_lists_only_non_terminal_expired_leases_respecting_limit(
    store: Arc<dyn TaskStore>,
) {
    // A zero ttl expires the instant it is claimed (`lease_expires_at =
    // Utc::now() + 0`), so by the time `expired_leases` below reads
    // `Utc::now()` again — even microseconds later, with no explicit sleep
    // — it is already in the past. Avoids depending on `tokio`'s `time`
    // feature, which this crate's minimal `conformance` feature set does
    // not pull in.
    let instantly_expired_ttl = Duration::ZERO;

    let expired_a = "conformance-expired-leases-expired-a";
    let expired_b = "conformance-expired-leases-expired-b";
    let live_id = "conformance-expired-leases-still-live";
    let unleased_id = "conformance-expired-leases-unleased";
    let terminal_id = "conformance-expired-leases-expired-but-terminal";

    for id in [expired_a, expired_b, live_id, unleased_id, terminal_id] {
        store.create(&sample_record(id)).await.expect("create task");
        store
            .transition(id, TaskState::Working, None)
            .await
            .expect("move to working");
    }

    store
        .claim_lease(expired_a, "dead-owner-a", None, instantly_expired_ttl)
        .await
        .expect("claim lease");
    store
        .claim_lease(expired_b, "dead-owner-b", None, instantly_expired_ttl)
        .await
        .expect("claim lease");
    store
        .claim_lease(live_id, "live-owner", None, Duration::from_secs(300))
        .await
        .expect("claim lease");
    store
        .claim_lease(terminal_id, "dead-owner-c", None, instantly_expired_ttl)
        .await
        .expect("claim lease");
    store
        .transition(terminal_id, TaskState::Completed, None)
        .await
        .expect("move to completed while leased");

    let expired = store
        .expired_leases(10)
        .await
        .expect("expired_leases must succeed");
    let expired_ids: std::collections::HashSet<&str> =
        expired.iter().map(|r| r.task_id.as_str()).collect();
    assert!(
        expired_ids.contains(expired_a) && expired_ids.contains(expired_b),
        "every non-terminal task whose lease has actually expired must be returned: {expired:?}"
    );
    assert!(
        !expired_ids.contains(live_id),
        "a task whose lease is still live must not be returned: {expired:?}"
    );
    assert!(
        !expired_ids.contains(unleased_id),
        "a task with no lease at all must not be returned: {expired:?}"
    );
    assert!(
        !expired_ids.contains(terminal_id),
        "an expired lease on an already-terminal task is stale data, not reaper work, and must \
         not be returned: {expired:?}"
    );

    let capped = store
        .expired_leases(1)
        .await
        .expect("expired_leases must respect limit");
    assert_eq!(
        capped.len(),
        1,
        "limit must cap the number of rows returned even though more qualify: {capped:?}"
    );
}

// --- Guarantee 3: terminal states are a sink; the backend enforces this, not the
// caller. ---

/// Once a task reaches a terminal state, a further `transition` is refused with
/// `TaskStoreError::TerminalState`, and the task's stored state is unchanged.
pub async fn transition_out_of_terminal_is_refused(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-transition-out-of-terminal-is-refused";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");
    store
        .transition(task_id, TaskState::Working, None)
        .await
        .expect("move to working");
    store
        .transition(task_id, TaskState::Completed, None)
        .await
        .expect("move to completed");

    match store.transition(task_id, TaskState::Working, None).await {
        Err(TaskStoreError::TerminalState { current }) => assert_eq!(current, TaskState::Completed),
        other => panic!("expected Err(TerminalState), got {other:?}"),
    }

    let record = store
        .get(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(
        record.state,
        TaskState::Completed,
        "refused transition must not change stored state"
    );
}

/// Two terminal transitions (cancel, fail) race on the same non-terminal task,
/// released from a barrier at once. Exactly one must succeed; the other must observe
/// `TerminalState` naming the winner's state; and the task's final stored state must
/// match whichever one won — never a mix, and never both succeeding. A transition
/// that checks terminality and writes without holding one lock across both steps can
/// let both racers see "not yet terminal" and both write, which this would catch.
pub async fn cancel_racing_terminal_frame_leaves_one_terminal_state(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-cancel-racing-terminal-frame-leaves-one-terminal-state";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");
    store
        .transition(task_id, TaskState::Working, None)
        .await
        .expect("move to working");

    let barrier = Arc::new(Barrier::new(2));

    let cancel_handle = {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            store
                .transition(task_id, TaskState::Canceled, Some("user requested cancel"))
                .await
        })
    };
    let fail_handle = {
        let store = Arc::clone(&store);
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            barrier.wait().await;
            store
                .transition(task_id, TaskState::Failed, Some("upstream error"))
                .await
        })
    };

    let cancel_result = cancel_handle.await.expect("task join");
    let fail_result = fail_handle.await.expect("task join");

    let successes = [cancel_result.is_ok(), fail_result.is_ok()]
        .into_iter()
        .filter(|ok| *ok)
        .count();
    assert_eq!(
        successes, 1,
        "exactly one of the two racing terminal transitions must win"
    );

    let record = store
        .get(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert!(record.state.is_terminal(), "final state must be terminal");

    match (cancel_result, fail_result) {
        (Ok(won), Err(TaskStoreError::TerminalState { current })) => {
            assert_eq!(won.state, TaskState::Canceled);
            assert_eq!(
                current,
                TaskState::Canceled,
                "loser must be told the winner's state"
            );
            assert_eq!(record.state, TaskState::Canceled);
        }
        (Err(TaskStoreError::TerminalState { current }), Ok(won)) => {
            assert_eq!(won.state, TaskState::Failed);
            assert_eq!(
                current,
                TaskState::Failed,
                "loser must be told the winner's state"
            );
            assert_eq!(record.state, TaskState::Failed);
        }
        other => panic!("expected exactly one Ok and one Err(TerminalState), got {other:?}"),
    }
}

// --- `mark_degraded`: diagnostic metadata, not a lifecycle move — must not be
// refused by the terminal-state gate that `transition` and `park` enforce. ---

/// `mark_degraded` sets `degraded` without touching `state`, and — unlike
/// `transition` — succeeds even once the task has reached a terminal state: a
/// late uninterpretable frame must still be recordable after the task is done.
pub async fn mark_degraded_is_independent_of_terminal_state(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-mark-degraded-independent-of-terminal-state";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");
    store
        .transition(task_id, TaskState::Working, None)
        .await
        .expect("move to working");
    store
        .transition(task_id, TaskState::Completed, None)
        .await
        .expect("move to completed");

    let updated = store
        .mark_degraded(task_id)
        .await
        .expect("mark_degraded must succeed on a terminal task");
    assert!(updated.degraded, "mark_degraded must set degraded = true");
    assert_eq!(
        updated.state,
        TaskState::Completed,
        "mark_degraded must not change state"
    );

    let record = store
        .get(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert!(record.degraded, "degraded must be persisted");
    assert_eq!(record.state, TaskState::Completed);
}

// --- `set_upstream_task_id`: the upstream id learned on first contact must be
// durably persisted and must never disturb `state`. ---

/// `set_upstream_task_id` persists the upstream agent's own id and leaves
/// `state` untouched. A backend that ships this method as a no-op would
/// still pass `create`/`get` on their own, but Mirror-mode id translation
/// (spec §5.6) would silently stop working on the very next request for the
/// task, because the mapping it needs was never actually written — this is
/// the case that catches that.
pub async fn set_upstream_task_id_persists_and_leaves_state_untouched(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-set-upstream-task-id-persists-and-leaves-state-untouched";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");
    store
        .transition(task_id, TaskState::Working, None)
        .await
        .expect("move to working");

    store
        .set_upstream_task_id(task_id, "upstream-123")
        .await
        .expect("set_upstream_task_id must succeed");

    let record = store
        .get(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(
        record.upstream_task_id,
        Some("upstream-123".to_string()),
        "the upstream id must be durably persisted and readable back"
    );
    assert_eq!(
        record.state,
        TaskState::Working,
        "set_upstream_task_id must not change state"
    );
}

// --- Guarantee 4: a successfully appended event is immediately visible to readers. ---

/// `read_events` sees an event as soon as `append_event` returns — there is no
/// window where the write has committed but a subsequent read misses it.
pub async fn appended_event_is_immediately_readable(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-appended-event-is-immediately-readable";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");

    let seq = store
        .append_event(task_id, &sample_event("task.started"))
        .await
        .expect("append event");

    let events = store
        .read_events(task_id, 0, 10)
        .await
        .expect("read events");
    match events.iter().find(|event| event.seq == seq) {
        Some(event) => assert_eq!(event.event_type, "task.started"),
        None => {
            panic!("event with seq {seq} must be immediately readable after append_event returns")
        }
    }
}

/// Important 4 (whole-branch review): `read_events`'s cursor and `limit`
/// semantics are load-bearing but were pinned only as `read_events(task_id,
/// 0, 10)` — never exercising a non-zero `after_seq` or a `limit` smaller
/// than the log. `events.rs`'s own `replay_then_tail` pagination advances
/// its cursor with `state.last_seq` — the seq of the event it *just*
/// delivered — which only terminates if `after_seq` is **exclusive**: an
/// inclusive cursor would re-deliver that same event forever, and combined
/// with a latest-N `limit` (rather than earliest-N) could make the loop
/// never converge. `dispatch::pending_approval`'s exactly-once admission
/// reads the **tail** of the log the same way, and only means what it
/// claims if `limit` returns the earliest N events *above* the cursor, not
/// the latest N overall. All three in-tree backends already agree on both;
/// this is a third-party-backend contract hole, which is exactly what this
/// suite exists to close.
pub async fn read_events_cursor_is_exclusive_and_limit_returns_earliest(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-read-events-cursor-is-exclusive-and-limit-returns-earliest";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");

    let mut seqs = Vec::new();
    for event_type in ["event-0", "event-1", "event-2", "event-3", "event-4"] {
        let seq = store
            .append_event(task_id, &sample_event(event_type))
            .await
            .expect("append event");
        seqs.push(seq);
    }

    // after_seq is exclusive: reading from the third event's own seq must
    // not return that event again, only the ones strictly after it.
    let after_third = store
        .read_events(task_id, seqs[2], 10)
        .await
        .expect("read events");
    assert_eq!(
        after_third.iter().map(|e| e.seq).collect::<Vec<_>>(),
        seqs[3..].to_vec(),
        "after_seq must be an exclusive cursor: the event at after_seq itself must not be \
         re-returned, and every later event must be, in order"
    );

    // limit returns the earliest N events above the cursor, not the latest N.
    let earliest_two = store.read_events(task_id, 0, 2).await.expect("read events");
    assert_eq!(
        earliest_two.iter().map(|e| e.seq).collect::<Vec<_>>(),
        seqs[0..2].to_vec(),
        "limit must return the earliest N events above the cursor, not the latest N"
    );
}

// --- Guarantee 5: parking a request and moving to InputRequired are one indivisible
// operation; taking a parked request consumes it exactly once. ---

/// `park` moves the task to `InputRequired` and stores the parked request as one
/// operation: after it returns, both effects are visible together.
pub async fn park_and_transition_are_atomic(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-park-and-transition-are-atomic";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");
    store
        .transition(task_id, TaskState::Working, None)
        .await
        .expect("move to working");

    let request = ParkedRequest {
        request_id: "req-1".to_string(),
        data: serde_json::json!({"prompt": "need more input"}),
    };
    store.park(task_id, &request).await.expect("park request");

    let record = store
        .get(task_id)
        .await
        .expect("get task")
        .expect("task exists");
    assert_eq!(
        record.state,
        TaskState::InputRequired,
        "park must atomically move the task to InputRequired"
    );

    let parked = store
        .take_parked(task_id)
        .await
        .expect("take parked")
        .expect("a parked request must be stored");
    assert_eq!(parked.request_id, "req-1");
}

/// `take_parked` consumes the parked request: a second call returns `Ok(None)`.
pub async fn take_parked_is_single_shot(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-take-parked-is-single-shot";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");
    store
        .transition(task_id, TaskState::Working, None)
        .await
        .expect("move to working");
    store
        .park(
            task_id,
            &ParkedRequest {
                request_id: "req-1".to_string(),
                data: serde_json::json!({}),
            },
        )
        .await
        .expect("park request");

    match store.take_parked(task_id).await.expect("take parked") {
        Some(parked) => assert_eq!(parked.request_id, "req-1"),
        None => panic!("first take_parked must return the parked request"),
    }

    match store.take_parked(task_id).await.expect("take parked") {
        None => {}
        Some(parked) => panic!("take_parked must be single-shot; second call returned {parked:?}"),
    }
}

// --- `list`: Task 15's admin inbox query. Load-bearing for an
// access-control decision (`GET /internal/tasks/{id}`'s tenant check goes
// through this same method, via an exact `task_id` filter), so its filter
// semantics, pagination, and peek-not-consume guarantee each get their own
// proof — the standing ruling from Task 2 applies here too. ---

/// `tenant`, `agent_id`, and `state` each isolate exactly the rows they
/// name: a task differing in any one of those three dimensions must never
/// leak into a filtered listing, even though every task here otherwise
/// looks alike.
pub async fn list_isolates_by_tenant_agent_and_state(store: Arc<dyn TaskStore>) {
    let matching_id = "conformance-list-isolation-matching";
    let other_tenant_id = "conformance-list-isolation-other-tenant";
    let other_agent_id = "conformance-list-isolation-other-agent";
    let other_state_id = "conformance-list-isolation-other-state";
    let tenant_a = "conformance-list-tenant-a";
    let tenant_b = "conformance-list-tenant-b";
    let agent_a = "conformance-list-agent-a";
    let agent_b = "conformance-list-agent-b";

    let mut matching = sample_record(matching_id);
    matching.tenant = tenant_a.to_string();
    matching.agent_id = agent_a.to_string();
    store.create(&matching).await.expect("create matching");
    store
        .transition(matching_id, TaskState::InputRequired, None)
        .await
        .expect("park matching");

    let mut other_tenant = sample_record(other_tenant_id);
    other_tenant.tenant = tenant_b.to_string();
    other_tenant.agent_id = agent_a.to_string();
    store
        .create(&other_tenant)
        .await
        .expect("create other tenant");
    store
        .transition(other_tenant_id, TaskState::InputRequired, None)
        .await
        .expect("park other tenant");

    let mut other_agent = sample_record(other_agent_id);
    other_agent.tenant = tenant_a.to_string();
    other_agent.agent_id = agent_b.to_string();
    store
        .create(&other_agent)
        .await
        .expect("create other agent");
    store
        .transition(other_agent_id, TaskState::InputRequired, None)
        .await
        .expect("park other agent");

    // Same tenant and agent as `matching`, but left at `Submitted` — the
    // state filter below must exclude it.
    let mut other_state = sample_record(other_state_id);
    other_state.tenant = tenant_a.to_string();
    other_state.agent_id = agent_a.to_string();
    store
        .create(&other_state)
        .await
        .expect("create other state");

    let rows = store
        .list(&TaskListFilter {
            tenant: Some(tenant_a.to_string()),
            agent_id: Some(agent_a.to_string()),
            state: Some(TaskState::InputRequired),
            ..Default::default()
        })
        .await
        .expect("list");
    let ids: Vec<&str> = rows.iter().map(|r| r.record.task_id.as_str()).collect();
    assert_eq!(
        ids,
        vec![matching_id],
        "tenant/agent/state filters must isolate exactly the matching row: {ids:?}"
    );
}

/// `after_task_id` is an exclusive cursor (the cursor row itself is never
/// re-returned on the next page), and `limit` is capped at
/// `MAX_TASK_LIST_LIMIT` regardless of what a caller asks for.
pub async fn list_paginates_exclusively_and_caps_the_limit(store: Arc<dyn TaskStore>) {
    let tenant = "conformance-list-pagination-tenant";
    let total = MAX_TASK_LIST_LIMIT + 5;
    let mut ids = Vec::with_capacity(total);
    for i in 0..total {
        let id = format!("conformance-list-page-{i:05}");
        let mut record = sample_record(&id);
        record.tenant = tenant.to_string();
        store.create(&record).await.expect("create page record");
        ids.push(id);
    }
    ids.sort();

    let capped = store
        .list(&TaskListFilter {
            tenant: Some(tenant.to_string()),
            limit: total * 10,
            ..Default::default()
        })
        .await
        .expect("list with an oversized limit");
    assert_eq!(
        capped.len(),
        MAX_TASK_LIST_LIMIT,
        "limit must be capped at MAX_TASK_LIST_LIMIT regardless of what the caller asked for"
    );
    let capped_ids: Vec<String> = capped.iter().map(|r| r.record.task_id.clone()).collect();
    assert_eq!(
        capped_ids,
        ids[..MAX_TASK_LIST_LIMIT],
        "the capped page must be the first MAX_TASK_LIST_LIMIT ids in task-id order"
    );

    let cursor = capped_ids.last().unwrap().clone();
    let next_page = store
        .list(&TaskListFilter {
            tenant: Some(tenant.to_string()),
            after_task_id: Some(cursor.clone()),
            limit: total,
            ..Default::default()
        })
        .await
        .expect("list the next page");
    assert!(
        next_page.iter().all(|r| r.record.task_id != cursor),
        "after_task_id must be an exclusive cursor; the cursor row itself must not reappear"
    );
    let next_ids: Vec<String> = next_page.iter().map(|r| r.record.task_id.clone()).collect();
    assert_eq!(
        next_ids,
        ids[MAX_TASK_LIST_LIMIT..],
        "the next page must continue exactly where the capped first page left off"
    );
}

/// `list` is a read-only peek at a parked request: unlike `take_parked`, it
/// must never consume it. A caller rendering an inbox listing (or checking
/// a single task via an exact `task_id` filter) must never itself resolve
/// what a human still needs to decide.
pub async fn list_does_not_consume_the_parked_request(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-list-does-not-consume-parked";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");
    store
        .transition(task_id, TaskState::Working, None)
        .await
        .expect("move to working");
    store
        .park(
            task_id,
            &ParkedRequest {
                request_id: "req-peek".to_string(),
                data: serde_json::json!({"prompt": "need more input"}),
            },
        )
        .await
        .expect("park request");

    for attempt in 0..2 {
        let rows = store
            .list(&TaskListFilter {
                task_id: Some(task_id.to_string()),
                ..Default::default()
            })
            .await
            .expect("list");
        let parked = rows.first().and_then(|r| r.parked.as_ref());
        assert_eq!(
            parked.map(|p| p.request_id.as_str()),
            Some("req-peek"),
            "list call #{attempt} must surface the parked request inline without consuming it"
        );
    }

    let taken = store
        .take_parked(task_id)
        .await
        .expect("take parked")
        .expect("take_parked must still find the parked request after two list() peeks at it");
    assert_eq!(taken.request_id, "req-peek");
}

// --- `set_push_config`/`push_configs`/`delete_push_config`: gateway-owned
// webhook-subscription state, keyed per `(task_id, config_id)`. ---

/// Exercises the full round trip: two configs set on the same task are both
/// listed back with their fields intact, deleting one leaves the other
/// untouched, and deleting a config that no longer exists reports `false`
/// rather than erroring. A backend that ships any of the three methods as a
/// no-op (storing nothing, or always reporting `deleted = true`) fails this,
/// not a suite that only ever calls `set_push_config` and never reads the
/// result back.
pub async fn push_configs_set_list_delete_round_trip(store: Arc<dyn TaskStore>) {
    let task_id = "conformance-push-configs-set-list-delete-round-trip";
    store
        .create(&sample_record(task_id))
        .await
        .expect("create task");

    let cfg_a = PushConfig {
        config_id: "cfg-a".to_string(),
        url: "https://example.com/hooks/a".to_string(),
        auth_token: Some("token-a".to_string()),
        events: EventFilter::default(),
    };
    let cfg_b = PushConfig {
        config_id: "cfg-b".to_string(),
        url: "https://example.com/hooks/b".to_string(),
        auth_token: None,
        events: EventFilter::TERMINAL,
    };
    store
        .set_push_config(task_id, &cfg_a)
        .await
        .expect("set cfg-a");
    store
        .set_push_config(task_id, &cfg_b)
        .await
        .expect("set cfg-b");

    let mut configs = store.push_configs(task_id).await.expect("list configs");
    configs.sort_by(|a, b| a.config_id.cmp(&b.config_id));
    assert_eq!(configs.len(), 2, "both configs must be listed back");
    assert_eq!(configs[0].config_id, "cfg-a");
    assert_eq!(configs[0].url, "https://example.com/hooks/a");
    assert_eq!(configs[0].auth_token, Some("token-a".to_string()));
    assert_eq!(
        configs[0].events,
        EventFilter::default(),
        "cfg-a must round-trip the default event filter"
    );
    assert_eq!(configs[1].config_id, "cfg-b");
    assert_eq!(
        configs[1].auth_token, None,
        "a config stored with no auth_token must read back as None, not an empty string"
    );
    assert_eq!(
        configs[1].events,
        EventFilter::TERMINAL,
        "cfg-b must round-trip the non-default TERMINAL filter"
    );

    let deleted = store
        .delete_push_config(task_id, "cfg-a")
        .await
        .expect("delete cfg-a");
    assert!(deleted, "deleting an existing config must report true");

    let remaining = store
        .push_configs(task_id)
        .await
        .expect("list configs after delete");
    assert_eq!(
        remaining.len(),
        1,
        "the config that was not deleted must survive"
    );
    assert_eq!(remaining[0].config_id, "cfg-b");

    let deleted_again = store
        .delete_push_config(task_id, "cfg-a")
        .await
        .expect("delete_push_config on a missing config must not error");
    assert!(
        !deleted_again,
        "deleting a config that no longer exists must report false, not true and not an error"
    );
}

/// Runs every conformance case against `store` in turn. Requires a multi-threaded
/// async runtime to call into (see the module docs above) for the concurrent cases
/// to actually prove what they claim.
pub async fn run_conformance_suite(store: Arc<dyn TaskStore>) {
    seq_is_monotonic_and_gapless(Arc::clone(&store)).await;
    concurrent_appends_allocate_distinct_seqs(Arc::clone(&store)).await;
    claim_lease_succeeds_on_matching_owner(Arc::clone(&store)).await;
    claim_lease_fails_on_stale_expectation(Arc::clone(&store)).await;
    heartbeat_extends_expiry_for_the_holder_and_fails_for_others(Arc::clone(&store)).await;
    concurrent_reapers_yield_exactly_one_winner(Arc::clone(&store)).await;
    release_lease_by_holder_unblocks_reclaim(Arc::clone(&store)).await;
    expired_leases_lists_only_non_terminal_expired_leases_respecting_limit(Arc::clone(&store))
        .await;
    transition_out_of_terminal_is_refused(Arc::clone(&store)).await;
    cancel_racing_terminal_frame_leaves_one_terminal_state(Arc::clone(&store)).await;
    mark_degraded_is_independent_of_terminal_state(Arc::clone(&store)).await;
    set_upstream_task_id_persists_and_leaves_state_untouched(Arc::clone(&store)).await;
    appended_event_is_immediately_readable(Arc::clone(&store)).await;
    read_events_cursor_is_exclusive_and_limit_returns_earliest(Arc::clone(&store)).await;
    park_and_transition_are_atomic(Arc::clone(&store)).await;
    take_parked_is_single_shot(Arc::clone(&store)).await;
    list_isolates_by_tenant_agent_and_state(Arc::clone(&store)).await;
    list_paginates_exclusively_and_caps_the_limit(Arc::clone(&store)).await;
    list_does_not_consume_the_parked_request(Arc::clone(&store)).await;
    push_configs_set_list_delete_round_trip(store).await;
}
