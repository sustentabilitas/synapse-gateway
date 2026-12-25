//! Proves the SQLite and Postgres `TaskStore` backends satisfy every
//! conformance case from `synapse_task_store::conformance`, the same suite
//! `MemoryTaskStore` is proven against in `synapse-task-store`'s own tests.
//!
//! Every conformance invocation here uses a fresh database: the suite's cases use
//! hardcoded task ids, so a second run against a persisted database would fail at
//! `create` before testing anything. `sqlite::memory:` is fresh per connection
//! (each `connect` opens a brand-new in-memory database); the reconnect test below
//! uses its own fresh tempfile; and the Postgres case, gated behind
//! `SYNAPSE_TEST_POSTGRES_DSN` because CI has no Postgres to run it against, drops
//! its four tables before `connect` recreates them — `SYNAPSE_TEST_POSTGRES_DSN`
//! points at a database that (unlike a tempfile or `:memory:`) survives between
//! runs, so without this reset a developer gets exactly one green run and a
//! second that fails at `create`, looking like a backend bug on the one backend
//! with no other verification. The test also panics (rather than returning
//! quietly) when the env var is unset: reaching an `#[ignore]`d test's body means
//! `--ignored` was passed deliberately, so a silent no-op pass there would be
//! false confidence on exactly that backend.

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

/// Important 7 (whole-branch review): `tasks::dispatch::sweep_state` issues
/// `WHERE state = ? [AND task_id > ?] ORDER BY task_id ASC LIMIT 200` with
/// `tenant: None` every 5s, per replica — the only non-PK index before this
/// fix, `(tenant, state, updated_at)`, is shaped for the admin inbox and
/// cannot serve a query whose leading column is unconstrained, so the
/// planner fell back to a full scan of the PK index filtering on `state`.
/// Connects through `SqliteTaskStore::connect` (so the migration actually
/// runs), then opens a second raw connection to the same file and asks
/// SQLite's own query planner, via `EXPLAIN QUERY PLAN`, which index it
/// picked for exactly `sweep_state`'s query shape. RED without the fix: the
/// plan names `sqlite_autoindex_a2a_tasks_1` (the PK) or no index at all,
/// never `idx_a2a_tasks_state_task_id`.
#[cfg(feature = "tasks-sqlite")]
#[tokio::test]
async fn sweep_state_query_plan_uses_the_state_task_id_index() {
    use synapse::tasks::sqlite::SqliteTaskStore;

    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("a2a-tasks.db");
    let dsn = format!("sqlite://{}?mode=rwc", path.display());

    // Runs the migration this test is asking about.
    let _store = SqliteTaskStore::connect(&dsn).await.unwrap();

    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .connect(&dsn)
        .await
        .expect("open a second raw connection to the same file");
    let plan: Vec<(i64, i64, i64, String)> = sqlx::query_as(
        "EXPLAIN QUERY PLAN SELECT task_id FROM a2a_tasks \
         WHERE state = ? AND task_id > ? ORDER BY task_id ASC LIMIT 200",
    )
    .bind("input-required")
    .bind("")
    .fetch_all(&pool)
    .await
    .expect("EXPLAIN QUERY PLAN");
    let detail = plan
        .iter()
        .map(|(_, _, _, detail)| detail.as_str())
        .collect::<Vec<_>>()
        .join(" | ");
    assert!(
        detail.contains("idx_a2a_tasks_state_task_id"),
        "sweep_state's query must use idx_a2a_tasks_state_task_id; got plan: {detail}"
    );
}

#[cfg(feature = "tasks-postgres")]
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires SYNAPSE_TEST_POSTGRES_DSN"]
async fn postgres_store_passes_conformance() {
    use synapse::tasks::postgres::PostgresTaskStore;

    // Reaching this body at all means `--ignored` was passed deliberately, so a
    // missing DSN is a misconfigured invocation, not a reason to report a quiet
    // (false) pass on the one backend with no other verification.
    let dsn = std::env::var("SYNAPSE_TEST_POSTGRES_DSN").unwrap_or_else(|_| {
        panic!(
            "postgres_store_passes_conformance requires SYNAPSE_TEST_POSTGRES_DSN to be set \
             (you asked for it explicitly via --ignored)"
        )
    });

    reset_postgres_schema(&dsn).await;

    let store = PostgresTaskStore::connect(&dsn).await.unwrap();
    assert!(store.supports_broker_mode());
    run_conformance_suite(Arc::new(store)).await;
}

/// Drops the four `a2a_*` tables so `PostgresTaskStore::connect`'s `CREATE TABLE IF
/// NOT EXISTS` starts from a clean schema. `SYNAPSE_TEST_POSTGRES_DSN` points at a
/// database that persists between runs (unlike SQLite's tempfile or `:memory:`
/// DSNs), and the conformance suite's hardcoded task ids mean a second run against
/// leftover data fails at `create` before testing anything — see the module docs
/// above.
#[cfg(feature = "tasks-postgres")]
async fn reset_postgres_schema(dsn: &str) {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(dsn)
        .await
        .expect("connect to SYNAPSE_TEST_POSTGRES_DSN to reset schema");
    sqlx::query(
        "DROP TABLE IF EXISTS a2a_parked_requests, a2a_push_configs, a2a_task_events, a2a_tasks",
    )
    .execute(&pool)
    .await
    .expect("drop a2a_* tables before re-running conformance");
    pool.close().await;
}
