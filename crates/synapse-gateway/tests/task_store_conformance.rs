//! Proves the SQLite and Postgres `TaskStore` backends satisfy all ten
//! conformance cases from `synapse_task_store::conformance`, the same suite
//! `MemoryTaskStore` is proven against in `synapse-task-store`'s own tests.
//!
//! Every conformance invocation here uses a fresh database: the suite's cases use
//! hardcoded task ids, so a second run against a persisted database would fail at
//! `create` before testing anything. `sqlite::memory:` is fresh per connection
//! (each `connect` opens a brand-new in-memory database); the reconnect test below
//! uses its own fresh tempfile; and the Postgres case is gated behind
//! `SYNAPSE_TEST_POSTGRES_DSN` precisely because CI has no Postgres to run it
//! against, let alone a clean one.

#![cfg(any(feature = "tasks-sqlite", feature = "tasks-postgres"))]

use std::sync::Arc;

#[cfg(feature = "tasks-sqlite")]
use chrono::Utc;
use synapse_task_store::conformance::run_conformance_suite;
use synapse_task_store::TaskStore;
#[cfg(feature = "tasks-sqlite")]
use synapse_task_store::{TaskRecord, TaskState, TaskStoreError};

#[cfg(feature = "tasks-sqlite")]
fn sample_record(task_id: &str) -> TaskRecord {
    let now = Utc::now();
    TaskRecord {
        task_id: task_id.to_string(),
        agent_id: "reconnect-agent".to_string(),
        tenant: "reconnect-tenant".to_string(),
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

#[cfg(feature = "tasks-sqlite")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn sqlite_store_passes_conformance() {
    use synapse::tasks::sqlite::SqliteTaskStore;

    let store = SqliteTaskStore::connect("sqlite::memory:").await.unwrap();
    assert!(store.supports_broker_mode());
    run_conformance_suite(Arc::new(store)).await;
}

/// A task that reached a terminal state before the process restarted must stay
/// terminal after `connect` reopens the (file-backed) database: the migration's
/// `CREATE TABLE IF NOT EXISTS` must not resurrect or reset anything, and the
/// terminal-immutability check must be enforced by the stored `state` column, not
/// by in-process memory that a restart would lose.
#[cfg(feature = "tasks-sqlite")]
#[tokio::test]
async fn sqlite_rejects_transition_out_of_terminal_across_reconnect() {
    use synapse::tasks::sqlite::SqliteTaskStore;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a2a-tasks.db");
    let dsn = format!("sqlite://{}?mode=rwc", path.display());
    let task_id = "reconnect-terminal-task";

    {
        let store = SqliteTaskStore::connect(&dsn).await.unwrap();
        store.create(&sample_record(task_id)).await.unwrap();
        store
            .transition(task_id, TaskState::Working, None)
            .await
            .unwrap();
        store
            .transition(task_id, TaskState::Completed, None)
            .await
            .unwrap();
    }

    let store = SqliteTaskStore::connect(&dsn).await.unwrap();
    match store.transition(task_id, TaskState::Working, None).await {
        Err(TaskStoreError::TerminalState { current }) => {
            assert_eq!(current, TaskState::Completed)
        }
        other => panic!("expected Err(TerminalState) after reconnect, got {other:?}"),
    }
}

#[cfg(feature = "tasks-postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires SYNAPSE_TEST_POSTGRES_DSN"]
async fn postgres_store_passes_conformance() {
    use synapse::tasks::postgres::PostgresTaskStore;

    let dsn = match std::env::var("SYNAPSE_TEST_POSTGRES_DSN") {
        Ok(dsn) => dsn,
        Err(_) => return,
    };

    let store = PostgresTaskStore::connect(&dsn).await.unwrap();
    assert!(store.supports_broker_mode());
    run_conformance_suite(Arc::new(store)).await;
}
