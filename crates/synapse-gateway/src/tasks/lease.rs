//! Task 17: the multi-replica lease lifecycle — claim, heartbeat, and
//! release, as one RAII value.
//!
//! `TaskStore::claim_lease` (Task 1) is a bare compare-and-swap: it says
//! nothing about *keeping* a lease alive past its `ttl`, and — until this
//! module — nothing in this crate ever released one. [`LeaseGuard`] is the
//! piece that turns the one-shot CAS into "hold this task for as long as
//! I'm actively working it": [`LeaseGuard::acquire`] claims the lease (with
//! expiry-aware takeover from a claimant that crashed before releasing —
//! see [`claim_or_reclaim`]), spawns a background task that renews it every
//! `ttl / 3` for as long as the guard lives, and — when the guard is
//! dropped, by any path: a clean return, an early `return`, or a panic
//! unwind — sends that background task a stop signal that makes it issue
//! one best-effort `release_lease` call before exiting.
//!
//! This is the same Drop-guard shape `a2a_proxy.rs`'s `A2aStreamFinalizer`
//! and `gateway.rs`'s `StreamSideEffects` already use for streaming side
//! effects: whatever code path holds the value relinquishes what it holds
//! without a dedicated cleanup call at every call site, success or failure
//! alike.
//!
//! **Closing Task 16's open Critical.** Task 16's review found a
//! deterministic path to a permanently stuck task: a worker claims a
//! lease, dispatches, the task returns to `InputRequired` (an upstream
//! `input-required` reply), a *second* approval lands, and every later
//! sweep's `claim_lease(expected: None)` loses to the first worker's
//! never-released `lease_owner` forever — the task can't expire either,
//! since it is no longer parked. Two changes close it, both here:
//! - [`LeaseGuard`]'s `Drop` releases the lease the moment a claimant's
//!   work (success or failure) is actually done, instead of leaving it to
//!   decay over `ttl` — `tasks::dispatch`'s `dispatch_approved` now holds
//!   one across its own `apply_and_record` call, see that module.
//! - [`claim_or_reclaim`] is the backstop for a claimant that crashes
//!   before its `Drop` ever runs (a killed pod, not a graceful exit):
//!   once the held lease's `lease_expires_at` is actually in the past, it
//!   retries the CAS against that exact holder (`expected: Some(held_by)`)
//!   — still a compare-and-swap, never an unconditional overwrite.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use synapse_task_store::{LeaseClaim, TaskStore, TaskStoreError};
use tokio::sync::oneshot;
use tokio::time::Instant;

/// Identifies this replica for lease ownership: `HOSTNAME` (the pod name
/// under Kubernetes — spec §5.7) when the process has one set, or a random
/// UUIDv4 for a bare process (local dev, a non-k8s deployment) that still
/// needs a stable-enough-for-its-lifetime identity rather than failing to
/// start. A thin wrapper over [`replica_id_from`], which takes the
/// environment as a plain map so it (and the behaviour it implements) can
/// be tested without mutating the real process environment — the same
/// split `TaskLimits::from_env`/`TasksMode::from_env` use (`tasks/mod.rs`).
pub fn replica_id() -> String {
    replica_id_from(&std::env::vars().collect())
}

/// See [`replica_id`]. Exposed (`pub`, not just `pub(crate)`) so the
/// `tests/a2a_tasks_multireplica.rs` integration test can exercise both
/// branches against a constructed environment map rather than mutating the
/// real process environment, which — being global, process-wide state —
/// would make a test asserting both the "set" and "unset" branches racy
/// against anything else running in the same test binary. Mirrors the split
/// `TaskLimits::from_env`/`TasksMode::from_env` already use (`tasks/mod.rs`).
pub fn replica_id_from(env: &std::collections::HashMap<String, String>) -> String {
    env.get("HOSTNAME")
        .map(|s| s.trim())
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .unwrap_or_else(|| uuid::Uuid::new_v4().to_string())
}

/// Attempts the ordinary CAS (`claim_lease(task_id, owner, None, ttl)`);
/// on `Conflict`, re-reads the task and, only when the held lease has
/// actually expired (`lease_expires_at <= now`), retries as a CAS against
/// the holder it just observed (`expected: Some(&held_by)`) — expiry-aware
/// takeover, never an unconditional overwrite. A lease that is merely
/// unreleased but still live is left alone: `Conflict` is returned as-is,
/// exactly like the bare CAS, so a live holder is never preempted.
async fn claim_or_reclaim(
    store: &Arc<dyn TaskStore>,
    task_id: &str,
    owner: &str,
    ttl: Duration,
) -> Result<LeaseClaim, TaskStoreError> {
    match store.claim_lease(task_id, owner, None, ttl).await? {
        acquired @ LeaseClaim::Acquired { .. } => Ok(acquired),
        LeaseClaim::Conflict { held_by } => {
            let held_lease_expired = store
                .get(task_id)
                .await?
                .and_then(|record| record.lease_expires_at)
                .is_some_and(|expires_at| expires_at <= Utc::now());
            match held_lease_expired {
                true => store.claim_lease(task_id, owner, Some(&held_by), ttl).await,
                false => Ok(LeaseClaim::Conflict { held_by }),
            }
        }
    }
}

/// RAII handle on one task's lease. See the module docs for the full
/// lifecycle; in short: acquire, heartbeat in the background, release on
/// `Drop`.
#[derive(Debug)]
pub struct LeaseGuard {
    task_id: String,
    owner: String,
    stop_tx: Option<oneshot::Sender<()>>,
}

impl LeaseGuard {
    /// Claims `task_id`'s lease for `owner` (via [`claim_or_reclaim`], so a
    /// genuinely expired lease is reclaimable even before this call) and,
    /// on success, starts the background heartbeat loop and returns a
    /// guard that releases the lease when dropped.
    ///
    /// Returns `Err(TaskStoreError::LeaseConflict { held_by: Some(_) })`
    /// when another, still-live owner holds the lease — an ordinary,
    /// expected outcome of racing another replica or worker for the same
    /// task, not a caller mistake.
    pub async fn acquire(
        store: Arc<dyn TaskStore>,
        task_id: &str,
        owner: &str,
        ttl: Duration,
    ) -> Result<Self, TaskStoreError> {
        match claim_or_reclaim(&store, task_id, owner, ttl).await? {
            LeaseClaim::Conflict { held_by } => Err(TaskStoreError::LeaseConflict {
                held_by: Some(held_by),
            }),
            LeaseClaim::Acquired { .. } => {
                let (stop_tx, stop_rx) = oneshot::channel();
                spawn_heartbeat_loop(store, task_id.to_string(), owner.to_string(), ttl, stop_rx);
                Ok(Self {
                    task_id: task_id.to_string(),
                    owner: owner.to_string(),
                    stop_tx: Some(stop_tx),
                })
            }
        }
    }

    pub fn task_id(&self) -> &str {
        &self.task_id
    }

    pub fn owner(&self) -> &str {
        &self.owner
    }
}

/// The heartbeat loop a successful [`LeaseGuard::acquire`] spawns: renews
/// the lease every `ttl / 3` (so a 30s `ttl` — the production default,
/// `TaskLimits::lease_ttl` — renews on the same 10s cadence
/// `TaskLimits::heartbeat_interval` already defaults to) until it is told
/// to stop, at which point it makes one best-effort `release_lease` call
/// and exits. A failed heartbeat or release is logged and swallowed —
/// there is no caller left to report it to by the time this runs detached
/// from whatever created the guard.
fn spawn_heartbeat_loop(
    store: Arc<dyn TaskStore>,
    task_id: String,
    owner: String,
    ttl: Duration,
    mut stop_rx: oneshot::Receiver<()>,
) {
    let heartbeat_interval = ttl.checked_div(3).filter(|d| !d.is_zero()).unwrap_or(ttl);
    tokio::spawn(async move {
        let mut ticker =
            tokio::time::interval_at(Instant::now() + heartbeat_interval, heartbeat_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    if let Err(e) = store.heartbeat(&task_id, &owner, ttl).await {
                        tracing::warn!(
                            target: "synapse::tasks",
                            task_id = %task_id,
                            owner = %owner,
                            error = %e,
                            "lease heartbeat failed"
                        );
                    }
                }
                _ = &mut stop_rx => {
                    if let Err(e) = store.release_lease(&task_id, &owner).await {
                        tracing::warn!(
                            target: "synapse::tasks",
                            task_id = %task_id,
                            owner = %owner,
                            error = %e,
                            "lease release failed"
                        );
                    }
                    break;
                }
            }
        }
    });
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if let Some(tx) = self.stop_tx.take() {
            // The receiver lives in the detached heartbeat task; a send
            // error here only means that task already exited (e.g. the
            // process is shutting down), which is not this Drop's problem
            // to report.
            let _ = tx.send(());
        }
    }
}
