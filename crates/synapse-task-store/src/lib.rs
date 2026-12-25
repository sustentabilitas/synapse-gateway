//! A2A task lifecycle storage contract.
//!
//! This crate defines the trait `TaskStore` and the types it manages: `TaskRecord`,
//! `TaskState`, `TaskEvent`, and others. Backend implementations (SQLite, Postgres,
//! and any third party's own) live in separate crates and must respect the
//! guarantees that `TaskStore` documents. The one exception is `MemoryTaskStore`,
//! behind the `conformance` feature: it is the reference backend the conformance
//! suite is proven against first.
//!
//! The `conformance` feature gates `conformance::run_conformance_suite` and
//! `memory::MemoryTaskStore`, along with the `tokio`/`parking_lot` dependencies they
//! need, so that depending on this crate for just the trait and types (the normal
//! case for a backend implementer) pulls in nothing beyond `async-trait`, `serde`,
//! `serde_json`, `chrono`, and `thiserror`.

use async_trait::async_trait;
use std::time::Duration;

#[cfg(feature = "conformance")]
pub mod conformance;
pub mod error;
#[cfg(feature = "conformance")]
pub mod memory;
pub mod types;

pub use error::TaskStoreError;
pub use types::{
    EventFilter, LeaseClaim, NewTaskEvent, ParkedRequest, PushConfig, TaskEvent, TaskListFilter,
    TaskListRow, TaskRecord, TaskState, DEFAULT_TASK_LIST_LIMIT, MAX_TASK_LIST_LIMIT,
};

/// Trait to persist and read task state.
///
/// Implementations must be `Send + Sync` so they can be wrapped in `Arc<dyn TaskStore>`
/// and passed across `tokio::spawn` boundaries.
///
/// A backend is chosen by callers at startup and held for the lifetime of the program;
/// the trait is not dynamically switchable at runtime.
#[async_trait]
pub trait TaskStore: Send + Sync {
    /// Create a new task record. Must fail if the task already exists.
    async fn create(&self, record: &TaskRecord) -> Result<(), TaskStoreError>;

    /// Fetch the current state of a task by id.
    async fn get(&self, task_id: &str) -> Result<Option<TaskRecord>, TaskStoreError>;

    /// Atomically transition a task to a new state.
    ///
    /// Returns the updated record so the caller never needs to re-read.
    /// Fails if the task is in a terminal state (checked by the backend).
    async fn transition(
        &self,
        task_id: &str,
        to: TaskState,
        reason: Option<&str>,
    ) -> Result<TaskRecord, TaskStoreError>;

    /// Mark a task `degraded` without changing its `state`.
    ///
    /// Unlike [`TaskStore::transition`], this is not a lifecycle move and is
    /// **not refused on a terminal task**: `degraded` is diagnostic metadata
    /// about frame handling (spec §5.13 — an upstream frame whose state could
    /// not be derived), not part of the state DAG, so a late uninterpretable
    /// frame on an already-terminal task must still be able to record that it
    /// happened. Returns the updated record, same contract as `transition`.
    async fn mark_degraded(&self, task_id: &str) -> Result<TaskRecord, TaskStoreError>;

    /// Append an event to a task's audit log.
    ///
    /// The store allocates the sequence number; this method is called with the event
    /// data only (without a pre-assigned seq). Returns the allocated sequence number.
    /// Guarantees: strictly increasing, gapless, no reuse, even under concurrent appends.
    async fn append_event(
        &self,
        task_id: &str,
        event: &NewTaskEvent,
    ) -> Result<u64, TaskStoreError>;

    /// Read events from a task's audit log after a given sequence number.
    async fn read_events(
        &self,
        task_id: &str,
        after_seq: u64,
        limit: usize,
    ) -> Result<Vec<TaskEvent>, TaskStoreError>;

    /// Claim a lease on a task (for a worker to claim ownership), as a
    /// compare-and-swap: the backend only grants the claim if the task's current
    /// lease owner matches `expected`.
    ///
    /// `expected: None` asserts "the task is currently unleased" — it is not a
    /// force-claim that bypasses the check. `expected: Some(owner)` asserts "the
    /// task is currently leased to `owner`" (used to renew or hand off a lease the
    /// caller already believes it holds).
    ///
    /// A lost race is an ordinary, expected outcome, not an error: it is returned as
    /// `Ok(LeaseClaim::Conflict { held_by })` naming the real current holder (or the
    /// backend's placeholder if the task is in fact unleased). `TaskStoreError::
    /// LeaseConflict` is reserved for a different case — a malformed or impossible
    /// claim that a backend cannot even evaluate as a CAS — and must not be
    /// conflated with a lost race.
    async fn claim_lease(
        &self,
        task_id: &str,
        owner: &str,
        expected: Option<&str>,
        ttl: Duration,
    ) -> Result<LeaseClaim, TaskStoreError>;

    /// Extend the TTL of an existing lease (heartbeat).
    ///
    /// Fails with `LeaseConflict` if the task is leased to a different owner.
    async fn heartbeat(
        &self,
        task_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<(), TaskStoreError>;

    /// Releases a lease held by `owner`, clearing `lease_owner` and
    /// `lease_expires_at` so the task becomes claimable again via
    /// `claim_lease(expected: None)` immediately — not only once `ttl`
    /// elapses.
    ///
    /// This is `LeaseGuard`'s (Task 17, `synapse_gateway::tasks::lease`)
    /// release-on-`Drop` means: a claimant that finishes normally releases
    /// here rather than leaving the lease to expire, which is what makes a
    /// task re-claimable the moment a dispatch completes instead of after a
    /// full `lease_ttl` wait. `claim_lease`'s own CAS is a disjoint
    /// mechanism (expiry-aware takeover for a claimant that crashed before
    /// releasing); this method must never be implemented as an
    /// unconditional overwrite the way an unchecked `UPDATE` would be.
    ///
    /// Returns `Ok(true)` if a lease held by `owner` was actually cleared;
    /// `Ok(false)` if the task was not currently leased to `owner` —
    /// including a lease already released, or one a different owner now
    /// holds. Both are ordinary, expected outcomes of a race, never an
    /// error: only a missing task itself is `Err(TaskStoreError::NotFound)`.
    async fn release_lease(&self, task_id: &str, owner: &str) -> Result<bool, TaskStoreError>;

    /// List non-terminal tasks whose leases have expired.
    ///
    /// Only tasks whose state is not terminal (`TaskState::is_terminal()` false) are
    /// eligible: a completed-while-leased task's lease is stale data, not reaper
    /// work, since nothing will ever renew or reclaim a lease on a task that cannot
    /// transition again. A backend that returns terminal tasks here would have the
    /// reaper picking up tasks forever.
    async fn expired_leases(&self, limit: usize) -> Result<Vec<TaskRecord>, TaskStoreError>;

    /// Park a request (waiting for human input, approval, or a decision)
    /// atomically with the transition to `InputRequired`.
    ///
    /// This is atomic guarantee 5: the move to `InputRequired` and the
    /// storage of the parked request are indivisible.
    ///
    /// Minor (whole-branch review, Important 5): this doc previously said
    /// "to `InputRequired` or `AuthRequired` state" — a destination no
    /// backend has ever implemented or could, since `ParkedRequest` carries
    /// no target-state field for a backend to read. All three in-tree
    /// backends hardcode the transition to `InputRequired`; this is the one
    /// document a third-party backend author reads as the contract, so it
    /// must say what the code actually does.
    async fn park(&self, task_id: &str, request: &ParkedRequest) -> Result<(), TaskStoreError>;

    /// Retrieve and consume a parked request (if any).
    async fn take_parked(&self, task_id: &str) -> Result<Option<ParkedRequest>, TaskStoreError>;

    /// Lists tasks matching `filter`, each paired with its parked request
    /// (if any), ordered ascending by task id — the admin inbox query (Task
    /// 15, spec §5.5): `GET /internal/tasks` renders this directly, so the
    /// join with the parked-request store (not a second, per-row read) is
    /// part of this method's own contract, not something a caller must
    /// assemble. Never consumes a parked request — unlike `take_parked`,
    /// this is a read-only peek.
    async fn list(&self, filter: &TaskListFilter) -> Result<Vec<TaskListRow>, TaskStoreError>;

    /// Store a push configuration for a task.
    async fn set_push_config(&self, task_id: &str, cfg: &PushConfig) -> Result<(), TaskStoreError>;

    /// Retrieve all push configurations for a task.
    async fn push_configs(&self, task_id: &str) -> Result<Vec<PushConfig>, TaskStoreError>;

    /// Delete a push configuration by id. Returns true if deleted, false if not found.
    async fn delete_push_config(
        &self,
        task_id: &str,
        config_id: &str,
    ) -> Result<bool, TaskStoreError>;

    /// Records the upstream agent's own task id, learned from its first
    /// response (spec §5.6: Synapse mints its own id at creation, with
    /// `upstream_task_id` unknown until the upstream agent's first reply names
    /// it). Callers are expected to call this only once per task, on first
    /// contact; a later call simply overwrites the column.
    async fn set_upstream_task_id(
        &self,
        task_id: &str,
        upstream_task_id: &str,
    ) -> Result<(), TaskStoreError>;

    /// Whether the backend supports broker mode (many readers, one writer).
    fn supports_broker_mode(&self) -> bool;

    /// The human-readable name of this backend (e.g. "in-memory", "sqlite", "postgres").
    fn backend_name(&self) -> &'static str;
}
