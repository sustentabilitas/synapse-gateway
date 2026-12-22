//! Store-backed `TaskBroker` behaviour: late-frame absorption after a terminal
//! state, UUIDv7 minting on `create`, and degraded-marking of an uninterpretable
//! upstream frame. The pure state-machine cases (`next_state` totality, the
//! four pinned `failure_reason` transitions, envelope derivation) are inline
//! unit tests in `src/tasks/machine.rs` — they need no store at all.
//!
//! Uses `SqliteTaskStore::connect("sqlite::memory:")`, fresh per test, the same
//! pattern as `tests/task_store_conformance.rs`.

#![cfg(feature = "tasks-sqlite")]

use std::sync::Arc;

use synapse::tasks::machine::{NewTask, TaskBroker, UpstreamEvent};
use synapse::tasks::sqlite::SqliteTaskStore;
use synapse::tasks::{TaskLimits, TasksMode};
use synapse_task_store::{TaskState, TaskStore};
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
        Ok(current) => assert_eq!(current.state, TaskState::Completed),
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

    let updated = broker
        .apply(&task_id, UpstreamEvent::Unparseable)
        .await
        .expect("an uninterpretable frame must never error the call");

    assert!(updated.degraded, "task must be marked degraded");
    assert_eq!(
        updated.state,
        TaskState::Working,
        "state must be unchanged, not stuck reporting a state it cannot back"
    );
    assert_eq!(broker.unparseable_frame_count(), 1);

    let persisted = store.get(&task_id).await.unwrap().unwrap();
    assert!(persisted.degraded, "degraded must be durably persisted");
    assert_eq!(persisted.state, TaskState::Working);
}
