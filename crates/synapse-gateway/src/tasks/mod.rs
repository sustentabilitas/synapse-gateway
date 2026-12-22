//! A2A task-store backends.
//!
//! `SqliteTaskStore` (feature `tasks-sqlite`) and `PostgresTaskStore` (feature
//! `tasks-postgres`) both implement `synapse_task_store::TaskStore` against the
//! schema described by `migrations/0002_a2a_tasks.sql`. Neither feature is
//! default-on, and this module declares no unconditional dependency beyond
//! `synapse-task-store`'s trait and types, so `cargo build -p synapse-gateway
//! --no-default-features` still succeeds with this module compiled in (empty).
//!
//! Each backend is meant to be proven correct by running the shared conformance
//! suite from `synapse_task_store::conformance` against it — see
//! `tests/task_store_conformance.rs`. `SqliteTaskStore` actually is: its
//! conformance test runs in every CI build of this feature. `PostgresTaskStore`'s
//! conformance test is `#[ignore]`-gated on `SYNAPSE_TEST_POSTGRES_DSN` (CI has no
//! Postgres) and has never been run against a live database — its correctness
//! rests on the SQL being safe by construction (row-level locking), not on an
//! observed pass. `memory::MemoryTaskStore` (behind the `conformance` feature of
//! `synapse-task-store`) is the reference implementation both backends follow in
//! structure and naming.

#[cfg(feature = "tasks-sqlite")]
pub mod sqlite;

#[cfg(feature = "tasks-postgres")]
pub mod postgres;

#[cfg(any(feature = "tasks-sqlite", feature = "tasks-postgres"))]
use synapse_task_store::TaskState;

/// The four terminal `TaskState` sinks, as the string literals stored in the
/// `state` column. Used verbatim in the `WHERE state NOT IN (...)` clauses that
/// make terminal immutability a database-enforced guarantee rather than a
/// prior-read check.
#[cfg(any(feature = "tasks-sqlite", feature = "tasks-postgres"))]
pub(crate) const TERMINAL_STATES_SQL: &str = "'completed','canceled','failed','rejected'";

/// Maps a `TaskState` to its stored string representation (the same kebab-case
/// spelling as the type's A2A wire serialization, for readability in the DB).
#[cfg(any(feature = "tasks-sqlite", feature = "tasks-postgres"))]
pub(crate) fn state_to_str(state: TaskState) -> &'static str {
    match state {
        TaskState::Submitted => "submitted",
        TaskState::Working => "working",
        TaskState::InputRequired => "input-required",
        TaskState::AuthRequired => "auth-required",
        TaskState::Completed => "completed",
        TaskState::Canceled => "canceled",
        TaskState::Failed => "failed",
        TaskState::Rejected => "rejected",
    }
}

/// Parses a stored state string back into a `TaskState`. Fails (rather than
/// panicking) on a value that doesn't match any known state, since this is
/// parsing untrusted-by-construction data read back from the database.
#[cfg(any(feature = "tasks-sqlite", feature = "tasks-postgres"))]
pub(crate) fn state_from_str(s: &str) -> Option<TaskState> {
    match s {
        "submitted" => Some(TaskState::Submitted),
        "working" => Some(TaskState::Working),
        "input-required" => Some(TaskState::InputRequired),
        "auth-required" => Some(TaskState::AuthRequired),
        "completed" => Some(TaskState::Completed),
        "canceled" => Some(TaskState::Canceled),
        "failed" => Some(TaskState::Failed),
        "rejected" => Some(TaskState::Rejected),
        _ => None,
    }
}
