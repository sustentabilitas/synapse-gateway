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

// `server`-gated only, not backend-gated: Task 15's admin routes operate
// generically against `Arc<dyn TaskStore>` through `TaskBroker`, exactly
// like `machine` itself, but need `axum`, `Gateway`, and `AuthenticatedCtx`
// — all `server`-feature dependencies.
#[cfg(feature = "server")]
pub mod admin;

// `server`-gated only, for the same reason `admin` is: Task 16's resumption
// worker needs `Gateway` (quota tracker, metrics), `synapse_a2a::A2aRegistry`
// (resolving an agent id to its upstream endpoint), and `reqwest` — all
// `server`-feature-reachable surfaces, even though `reqwest` itself is an
// unconditional dependency of this crate.
#[cfg(feature = "server")]
pub mod dispatch;

// `server`-gated only, for the same reason `dispatch` is: Task 18's reaper
// needs `synapse_a2a::A2aRegistry` (resolving an agent id to its endpoint
// and card) and a `reqwest::Client` to make its own re-attach call with —
// both `server`-feature-reachable surfaces.
#[cfg(feature = "server")]
pub mod reaper;

// Unconditional: `TaskBroker::create` is the core API (spec §5.2) and must be
// available with `--no-default-features`. `machine` depends only on
// `synapse-task-store`, `uuid`, `chrono` and `crate::trace_ctx` — all
// unconditional dependencies of this crate — so it carries no feature gate.
pub mod machine;

// Unconditional, for the same reason: the id-rewriting pass (spec §5.6) runs
// on every brokered response regardless of which store backend (if any) is
// compiled in, and depends only on `serde_json`.
pub mod rewrite;

// Unconditional, for the same reason again: `tasks/pushNotificationConfig/*`
// (spec §5.8, Task 8) is gateway-owned state handled entirely through
// `TaskBroker`'s passthroughs, with no dependency on a `tasks-*` backend
// feature or on `axum`.
pub mod push;

// Unconditional, for the same reason the others above are: Task 17's lease
// lifecycle (`LeaseGuard::acquire`/`replica_id`) depends only on
// `synapse-task-store`, `tokio`, `chrono`, and `uuid` — all unconditional
// dependencies of this crate — so it carries no `tasks-*`/`server` gate
// either. `tasks::dispatch` (`server`-gated) is its first in-tree consumer;
// `tests/a2a_tasks_multireplica.rs` exercises it directly against
// `tasks-sqlite`, with no `server` feature required to do so.
pub mod lease;

// Unconditional, for the same reason again: `EventLog` (spec §5.4, Task 10)
// depends only on `TaskBroker`'s own passthroughs, `GatewayMetrics` (itself
// unconditional), `base64`, `chrono` and `serde_json` — none of them gated
// behind a `tasks-*` backend feature or `axum`. `a2a_proxy.rs`'s own call
// site is `server`-feature gated, so this is otherwise unused (but still
// compiled and unit-tested) under `--no-default-features`.
pub mod events;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use synapse_task_store::{TaskState, TaskStore};

/// Startup mode for the A2A durable task store (`SYNAPSE_TASKS_MODE`).
///
/// `Disabled` (the default) is today's behaviour exactly: no store is
/// constructed, no DSN is read, and no task record or id rewriting happens.
/// That is a zero-change guarantee kept true by construction — every
/// task-aware call site must sit behind a check of this mode, starting with
/// [`connect_store`] below, which returns `Ok(None)` before looking at
/// `tasks_backend` or `tasks_dsn` at all.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum TasksMode {
    #[default]
    Disabled,
    Mirror,
    Broker,
}

impl TasksMode {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Disabled => "disabled",
            Self::Mirror => "mirror",
            Self::Broker => "broker",
        }
    }

    /// Mirrors `QuotasMode::from_env` (`quotas.rs:40-70`): unset or empty
    /// defaults to `Disabled`; anything else must be one of the three names.
    pub fn from_env(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        let Some(raw) = env
            .get("SYNAPSE_TASKS_MODE")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        else {
            return Ok(Self::Disabled);
        };

        match raw.to_ascii_lowercase().as_str() {
            "disabled" => Ok(Self::Disabled),
            "mirror" => Ok(Self::Mirror),
            "broker" => Ok(Self::Broker),
            _ => anyhow::bail!("unknown SYNAPSE_TASKS_MODE '{raw}' (disabled|mirror|broker)"),
        }
    }
}

/// §5.6 duration/limit knobs the broker (Task 5's `TaskBroker::new(store, mode,
/// limits)`) is configured with. A struct rather than six positional
/// parameters, per ruling F3.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TaskLimits {
    /// `SYNAPSE_TASKS_LEASE_TTL_SECS` (default 30s) — lease validity.
    pub lease_ttl: Duration,
    /// `SYNAPSE_TASKS_HEARTBEAT_SECS` (default 10s) — heartbeat interval.
    pub heartbeat_interval: Duration,
    /// `SYNAPSE_TASKS_TAIL_POLL_MS` (default 250ms) — cross-replica tail poll.
    pub tail_poll_interval: Duration,
    /// `SYNAPSE_TASKS_MAX_EVENTS_PER_TASK` (default 10_000) — event-log cap.
    pub max_events_per_task: u32,
    /// `SYNAPSE_TASKS_EVENT_RETENTION_SECS` (default 604_800s). Minor 18 /
    /// Important 8 (whole-branch review): parsed since Task 4 but read by
    /// nothing until now — `tasks::dispatch::sweep_once` uses it to bound
    /// the `Working`-state sweep's population (`TaskListFilter::since`),
    /// excluding a `Working` task older than this from being re-listed
    /// forever. Not a retention sweeper: nothing here deletes or archives
    /// anything: a stale row simply stops being swept, it is not removed.
    pub event_retention: Duration,
    /// `SYNAPSE_TASKS_APPROVAL_TTL_SECS` (default 86_400s) — pending-approval deadline.
    pub approval_ttl: Duration,
}

impl Default for TaskLimits {
    fn default() -> Self {
        Self {
            lease_ttl: Duration::from_secs(30),
            heartbeat_interval: Duration::from_secs(10),
            tail_poll_interval: Duration::from_millis(250),
            max_events_per_task: 10_000,
            event_retention: Duration::from_secs(604_800),
            approval_ttl: Duration::from_secs(86_400),
        }
    }
}

/// Parses an env var as a non-negative integer, falling back to `default` when
/// unset or empty, and failing with a message naming `key` on a bad value.
fn env_u64(env: &HashMap<String, String>, key: &str, default: u64) -> anyhow::Result<u64> {
    env.get(key)
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(|s| s.parse::<u64>().map_err(|e| anyhow::anyhow!("{key}: {e}")))
        .transpose()
        .map(|parsed| parsed.unwrap_or(default))
}

impl TaskLimits {
    pub fn from_env(env: &HashMap<String, String>) -> anyhow::Result<Self> {
        let defaults = Self::default();
        let max_events_per_task: u32 = env_u64(
            env,
            "SYNAPSE_TASKS_MAX_EVENTS_PER_TASK",
            u64::from(defaults.max_events_per_task),
        )?
        .try_into()
        .map_err(|_| anyhow::anyhow!("SYNAPSE_TASKS_MAX_EVENTS_PER_TASK out of range for u32"))?;

        Ok(Self {
            lease_ttl: Duration::from_secs(env_u64(
                env,
                "SYNAPSE_TASKS_LEASE_TTL_SECS",
                defaults.lease_ttl.as_secs(),
            )?),
            heartbeat_interval: Duration::from_secs(env_u64(
                env,
                "SYNAPSE_TASKS_HEARTBEAT_SECS",
                defaults.heartbeat_interval.as_secs(),
            )?),
            tail_poll_interval: Duration::from_millis(env_u64(
                env,
                "SYNAPSE_TASKS_TAIL_POLL_MS",
                defaults.tail_poll_interval.as_millis() as u64,
            )?),
            max_events_per_task,
            event_retention: Duration::from_secs(env_u64(
                env,
                "SYNAPSE_TASKS_EVENT_RETENTION_SECS",
                defaults.event_retention.as_secs(),
            )?),
            approval_ttl: Duration::from_secs(env_u64(
                env,
                "SYNAPSE_TASKS_APPROVAL_TTL_SECS",
                defaults.approval_ttl.as_secs(),
            )?),
        })
    }
}

/// Connects the one backend named by `backend`, failing with a message naming
/// it when this binary was not compiled with the matching `tasks-*` feature.
///
/// Split out from [`connect_store`] so that a feature set compiling neither
/// backend in (both match arms below are `#[cfg(not(...))]` bails) leaves the
/// divergence contained in this function's own tail expression rather than
/// making `connect_store`'s subsequent broker-mode check look unreachable to
/// the compiler.
#[cfg_attr(
    not(any(feature = "tasks-sqlite", feature = "tasks-postgres")),
    allow(unused_variables)
)]
async fn connect_backend(
    backend: crate::config::TaskBackend,
    dsn: &str,
) -> anyhow::Result<Arc<dyn TaskStore>> {
    match backend {
        #[cfg(feature = "tasks-sqlite")]
        crate::config::TaskBackend::Sqlite => Ok(Arc::new(
            sqlite::SqliteTaskStore::connect(dsn)
                .await
                .map_err(|e| anyhow::anyhow!("connecting SYNAPSE_TASKS_BACKEND=sqlite: {e}"))?,
        )),
        #[cfg(not(feature = "tasks-sqlite"))]
        crate::config::TaskBackend::Sqlite => anyhow::bail!(
            "SYNAPSE_TASKS_BACKEND=sqlite but this binary was not compiled with the tasks-sqlite feature"
        ),
        #[cfg(feature = "tasks-postgres")]
        crate::config::TaskBackend::Postgres => Ok(Arc::new(
            postgres::PostgresTaskStore::connect(dsn)
                .await
                .map_err(|e| anyhow::anyhow!("connecting SYNAPSE_TASKS_BACKEND=postgres: {e}"))?,
        )),
        #[cfg(not(feature = "tasks-postgres"))]
        crate::config::TaskBackend::Postgres => anyhow::bail!(
            "SYNAPSE_TASKS_BACKEND=postgres but this binary was not compiled with the tasks-postgres feature"
        ),
    }
}

/// Connects the task store named by `config.tasks_backend` and, for
/// [`TasksMode::Broker`], validates that it declares `supports_broker_mode()`.
///
/// `TasksMode::Disabled` returns `Ok(None)` before anything else runs — no DSN
/// is read, no backend is matched on, no connection is attempted. This is the
/// single choke point every later task's store access sits behind.
///
/// Unlike `ledger::connect`'s resilient fan-out (log and fall back to a no-op
/// sink), a task-store connection failure or an unsupported backend under
/// `Broker` fails boot outright: a task store holds authoritative state, so
/// starting without one that meets the configured mode's guarantees would
/// silently misrepresent what the gateway can do.
pub async fn connect_store(
    config: &crate::config::Config,
) -> anyhow::Result<Option<Arc<dyn TaskStore>>> {
    if config.tasks_mode == TasksMode::Disabled {
        return Ok(None);
    }

    let backend = config.tasks_backend.ok_or_else(|| {
        anyhow::anyhow!(
            "SYNAPSE_TASKS_MODE={} requires SYNAPSE_TASKS_BACKEND",
            config.tasks_mode.as_str()
        )
    })?;
    let dsn = config.tasks_dsn.as_deref().unwrap_or_default();
    let store = connect_backend(backend, dsn).await?;

    anyhow::ensure!(
        config.tasks_mode != TasksMode::Broker || store.supports_broker_mode(),
        "SYNAPSE_TASKS_MODE=broker requires a backend that supports broker mode (spec \u{00a7}5.15 \
         guarantee 4: read-your-writes on replay); backend '{}' does not",
        store.backend_name()
    );

    Ok(Some(store))
}

/// The four terminal `TaskState` sinks, as the string literals stored in the
/// `state` column. Used verbatim in the `WHERE state NOT IN (...)` clauses that
/// make terminal immutability a database-enforced guarantee rather than a
/// prior-read check.
#[cfg(any(feature = "tasks-sqlite", feature = "tasks-postgres"))]
pub(crate) const TERMINAL_STATES_SQL: &str = "'completed','canceled','failed','rejected'";

/// Maps a `TaskState` to its stored string representation (the same kebab-case
/// spelling as the type's A2A wire serialization, for readability in the DB).
/// Unconditional (not gated behind a backend feature): `a2a_proxy.rs`'s
/// metric labels (spec §5.2's `TaskBroker` integration, Task 7) use this same
/// mapping regardless of which store backend, if any, is compiled in.
/// `a2a_proxy.rs`'s own call site is itself `server`-feature gated, so this
/// is otherwise unused under `--no-default-features`.
#[cfg_attr(not(feature = "server"), allow(dead_code))]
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
