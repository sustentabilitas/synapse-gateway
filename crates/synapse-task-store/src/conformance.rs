//! The `TaskStore` conformance suite.
//!
//! This is the single most load-bearing artifact for pluggable persistence in this
//! project: a trait lets someone write a backend, this suite lets them know it
//! works. Every backend — in-tree or third-party — is expected to run it against a
//! fresh store and have it pass.
//!
//! Each guarantee below gets its own `pub async fn`, named exactly as pinned by the
//! task brief (later tasks refer to these names). `run_conformance_suite` runs all
//! thirteen — the ten originally pinned, plus `mark_degraded_is_independent_of_
//! terminal_state`, added when Task 5 made `mark_degraded` a load-bearing trait
//! method (spec §5.13's `degraded` flag), plus `set_upstream_task_id_persists_
//! and_leaves_state_untouched`, added when Task 7 made `set_upstream_task_id` a
//! load-bearing trait method (spec §5.6: the upstream id learned on first
//! contact must be persisted across requests for Mirror-mode id translation to
//! work at all), plus `push_configs_set_list_delete_round_trip`, added when
//! Task 8 made `set_push_config`/`push_configs`/`delete_push_config` load-bearing
//! trait methods (spec §5.8: push-notification subscriptions are gateway-owned
//! state with nothing upstream to fall back to, so a backend that no-ops these
//! three would silently lose every webhook registration). Per the standing
//! ruling from Task 2: any task that makes a trait method load-bearing extends
//! this suite with a case for it — a backend that ships a method as a silent
//! no-op must fail the suite, not pass it.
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
    EventFilter, LeaseClaim, NewTaskEvent, ParkedRequest, PushConfig, TaskRecord, TaskState,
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
    concurrent_reapers_yield_exactly_one_winner(Arc::clone(&store)).await;
    transition_out_of_terminal_is_refused(Arc::clone(&store)).await;
    cancel_racing_terminal_frame_leaves_one_terminal_state(Arc::clone(&store)).await;
    mark_degraded_is_independent_of_terminal_state(Arc::clone(&store)).await;
    set_upstream_task_id_persists_and_leaves_state_untouched(Arc::clone(&store)).await;
    appended_event_is_immediately_readable(Arc::clone(&store)).await;
    park_and_transition_are_atomic(Arc::clone(&store)).await;
    take_parked_is_single_shot(Arc::clone(&store)).await;
    push_configs_set_list_delete_round_trip(store).await;
}
