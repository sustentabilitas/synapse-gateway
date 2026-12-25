//! Store-backed `TaskBroker` behaviour: late-frame absorption after a terminal
//! state, UUIDv7 minting on `create`, and degraded-marking of an uninterpretable
//! upstream frame. The pure state-machine cases (`next_state` totality, the
//! four pinned `failure_reason` transitions, envelope derivation) are inline
//! unit tests in `src/tasks/machine.rs` — they need no store at all.
//!
//! Uses `SqliteTaskStore::connect("sqlite::memory:")`, fresh per test, the same
//! pattern as `tests/task_store_conformance.rs`.

#![cfg(feature = "tasks-sqlite")]

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use synapse::tasks::machine::{NewTask, TaskBroker, UpstreamEvent};
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse_task_store::{
    LeaseClaim, NewTaskEvent, ParkedRequest, PushConfig, TaskEvent, TaskRecord, TaskState,
    TaskStore, TaskStoreError,
};
use uuid::Uuid;

async fn new_broker() -> (TaskBroker, Arc<dyn TaskStore>) {
    let store: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let broker = TaskBroker::new(Arc::clone(&store), TasksMode::Broker, TaskLimits::default());
    (broker, store)
}

fn sample_new_task() -> NewTask {
    NewTask {
        agent_id: "agent-1".to_string(),
        tenant: "tenant-1".to_string(),
        workspace: None,
        user: None,
        context_id: None,
    }
}

#[tokio::test]
async fn create_mints_a_uuidv7_and_persists_submitted() {
    let (broker, store) = new_broker().await;

    let record = broker.create(sample_new_task()).await.unwrap();

    let id = Uuid::parse_str(&record.task_id).expect("task_id must be a valid UUID");
    assert_eq!(id.get_version_num(), 7, "task id must be a UUIDv7");
    assert_eq!(record.state, TaskState::Submitted);
    assert_eq!(record.upstream_task_id, None);

    let persisted = store
        .get(&record.task_id)
        .await
        .unwrap()
        .expect("task must be persisted");
    assert_eq!(persisted.state, TaskState::Submitted);
    assert_eq!(persisted.upstream_task_id, None);
}

#[tokio::test]
async fn frame_after_terminal_state_does_not_resurrect_the_task() {
    let (broker, store) = new_broker().await;
    let record = broker.create(sample_new_task()).await.unwrap();
    let task_id = record.task_id.clone();

    store
        .transition(&task_id, TaskState::Working, None)
        .await
        .unwrap();
    store
        .transition(&task_id, TaskState::Completed, None)
        .await
        .unwrap();

    let result = broker
        .apply(&task_id, UpstreamEvent::Frame(TaskState::Working))
        .await;

    match result {
        Ok(outcome) => {
            assert_eq!(outcome.record.state, TaskState::Completed);
            assert!(
                outcome.late_frame,
                "apply's own outcome must report this call's event as a late frame"
            );
        }
        Err(err) => panic!("a late frame must be absorbed, not errored: {err}"),
    }
    assert_eq!(broker.late_frame_count(), 1);

    let persisted = store.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        persisted.state,
        TaskState::Completed,
        "late frame must not resurrect the task"
    );
}

#[tokio::test]
async fn uninterpretable_frame_marks_degraded_and_never_blocks_the_dataplane() {
    let (broker, store) = new_broker().await;
    let record = broker.create(sample_new_task()).await.unwrap();
    let task_id = record.task_id.clone();

    store
        .transition(&task_id, TaskState::Working, None)
        .await
        .unwrap();

    let outcome = broker
        .apply(&task_id, UpstreamEvent::Unparseable)
        .await
        .expect("an uninterpretable frame must never error the call");

    assert!(outcome.record.degraded, "task must be marked degraded");
    assert_eq!(
        outcome.record.state,
        TaskState::Working,
        "state must be unchanged, not stuck reporting a state it cannot back"
    );
    assert!(
        !outcome.late_frame,
        "marking degraded is not a late frame, just a diagnostic"
    );
    assert_eq!(broker.unparseable_frame_count(), 1);

    let persisted = store.get(&task_id).await.unwrap().unwrap();
    assert!(persisted.degraded, "degraded must be durably persisted");
    assert_eq!(persisted.state, TaskState::Working);
}

/// A `TaskStore` decorator that deterministically simulates the race `apply`
/// must absorb: a concurrent terminal transition landing in the window
/// between `apply`'s own snapshot read and its `transition` call. Rather than
/// relying on real thread timing (non-deterministic, flake-prone), this
/// performs the racing transition itself, synchronously, inside the `get`
/// call that `apply` uses for its snapshot — so by the time `apply` computes
/// `next_state` from the (now-stale) snapshot and calls `transition`, the
/// store has already moved the task to a terminal state out from under it.
/// Fires exactly once (`fired`), on the first `get` for `target_task_id`.
struct RaceInjectingStore {
    inner: Arc<dyn TaskStore>,
    target_task_id: String,
    fired: AtomicBool,
}

#[async_trait]
impl TaskStore for RaceInjectingStore {
    async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError> {
        self.inner.create(record).await
    }

    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError> {
        let snapshot = self.inner.get(task_id).await?;
        if task_id == self.target_task_id
            && self
                .fired
                .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                .is_ok()
        {
            self.inner
                .transition(task_id, TaskState::Canceled, Some("raced cancel"))
                .await
                .expect("race setup: direct terminal transition must succeed");
        }
        Ok(snapshot)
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
        task_id: &str,
        event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError> {
        self.inner.append_event(task_id, event).await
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
        self.inner.backend_name()
    }
}

#[tokio::test]
async fn frame_raced_by_a_concurrent_terminal_transition_is_absorbed_not_errored() {
    let inner: Arc<dyn TaskStore> =
        Arc::new(SqliteTaskStore::connect("sqlite::memory:").await.unwrap());
    let broker_only_view =
        TaskBroker::new(Arc::clone(&inner), TasksMode::Broker, TaskLimits::default());
    let record = broker_only_view.create(sample_new_task()).await.unwrap();
    let task_id = record.task_id.clone();
    inner
        .transition(&task_id, TaskState::Working, None)
        .await
        .unwrap();

    let racing_store: Arc<dyn TaskStore> = Arc::new(RaceInjectingStore {
        inner: Arc::clone(&inner),
        target_task_id: task_id.clone(),
        fired: AtomicBool::new(false),
    });
    let broker = TaskBroker::new(racing_store, TasksMode::Broker, TaskLimits::default());

    // `apply`'s internal `get` sees Working (the race has not landed yet from
    // its point of view), so `next_state` returns `Ok(Completed)` — but the
    // `get` call itself, via `RaceInjectingStore`, has already moved the task
    // to `Canceled` directly through the inner store by the time `apply`
    // reaches its own `transition` call.
    let result = broker
        .apply(&task_id, UpstreamEvent::Frame(TaskState::Completed))
        .await;

    match result {
        Ok(outcome) => {
            assert_eq!(
                outcome.record.state,
                TaskState::Canceled,
                "must report the authoritative (raced) terminal state, not the stale snapshot"
            );
            assert!(
                outcome.late_frame,
                "a raced terminal transition must report itself as a late frame"
            );
        }
        Err(err) => panic!("a raced terminal transition must be absorbed, not errored: {err}"),
    }
    assert_eq!(
        broker.late_frame_count(),
        1,
        "the raced transition must still be counted as a late frame"
    );

    let persisted = inner.get(&task_id).await.unwrap().unwrap();
    assert_eq!(
        persisted.state,
        TaskState::Canceled,
        "the raced transition's own write must stand; apply must not have overwritten it"
    );
}
