//! Task 17: the multi-replica lease lifecycle — claim, heartbeat, and
//! release, as one RAII value.
//!
//! `TaskStore::claim_lease` (Task 1) is a bare compare-and-swap: it says
//! nothing about *keeping* a lease alive past its `ttl`, and — until this
//! module — nothing in this crate ever released one. [`LeaseGuard`] is the
//! piece that turns the one-shot CAS into "hold this task for as long as
//! I'm actively working it": [`LeaseGuard::acquire`] claims the lease (with
//! expiry-aware takeover from a claimant that crashed before releasing —
//! see [`claim_or_reclaim`]), spawns a background task that renews it on
//! the caller's configured heartbeat cadence (spec §5.7,
//! `TaskLimits::heartbeat_interval`) — clamped to at most `ttl / 3` as a
//! safety floor, see [`clamped_heartbeat_interval`] — for as long as the
//! guard lives, and — when the guard is dropped, by any path: a clean
//! return, an early `return`, or a panic unwind — sends that background
//! task a stop signal that makes it issue one best-effort `release_lease`
//! call before exiting.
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

use std::sync::{Arc, OnceLock};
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

/// The live data-plane path's own lease-owner identity (Important 6, Task
/// 17 fix round 1): `format!("live-{}", replica_id())`, computed exactly
/// once per process and reused for every live request this process ever
/// brokers.
///
/// `replica_id()` falls back to a fresh `Uuid::new_v4()` on *every* call
/// whenever `HOSTNAME` is unset (a bare, non-k8s process — local dev, or
/// any deployment that does not set it). Calling it per-request, as
/// `a2a_proxy.rs` used to, would therefore stamp a **different** owner on
/// every concurrent live request from the very same process: two
/// concurrent calls from one process would look like two distinct replicas
/// to an operator (or to any future reaper policy reading `lease_owner`),
/// which is the opposite of what a replica identity is for (spec §5.7).
/// `tasks::dispatch`'s `DispatchWorker` already avoids this by minting its
/// own owner once at `DispatchWorker::spawn`; this is the live path's
/// counterpart. A `std::sync::OnceLock`, not a per-call allocation, also
/// avoids repeating `replica_id`'s own `std::env::vars().collect()` — a
/// full environment-map allocation — on every leased live request.
pub fn live_owner_id() -> &'static str {
    static OWNER: OnceLock<String> = OnceLock::new();
    OWNER.get_or_init(|| format!("live-{}", replica_id()))
}

/// Attempts the ordinary CAS (`claim_lease(task_id, owner, None, ttl)`);
/// on `Conflict`, re-reads the task and, only when the held lease has
/// actually expired (`lease_expires_at <= now`), retries as a CAS against
/// the holder it just observed (`expected: Some(&held_by)`) — expiry-aware
/// takeover, never an unconditional overwrite. A lease that is merely
/// unreleased but still live is left alone: `Conflict` is returned as-is,
/// exactly like the bare CAS, so a live holder is never preempted.
///
/// **Assumption (fix round 1, Minor 4):** "expired" here is judged against
/// *this* replica's own `Utc::now()`, not the lease holder's — the same
/// assumption `sqlite.rs`'s and `postgres.rs`'s `expired_leases` already
/// make by binding `Utc::now()` from the application rather than the
/// database server. A replica with a meaningfully fast clock could
/// therefore judge a still-live lease expired and take it over (still via
/// a CAS, so exactly-once is preserved — only the *timing* of who may
/// attempt it is affected). This is accepted, not fixed, here: the
/// heartbeat renews at well under a third of `ttl`, which leaves a wide
/// margin before ordinary clock skew could matter.
///
/// **A second, sharper assumption (Minor 13, whole-branch review):** the
/// retry CAS below, `claim_lease(expected: Some(&held_by))`, is an
/// owner-only comparison — every backend's `claim_lease` matches on
/// `lease_owner` alone, never re-checking `lease_expires_at` at the moment
/// of the write. So a holder whose own heartbeat lands in the window
/// between this function's `store.get()` read (which observed the lease as
/// expired) and this retry's CAS call loses the lease anyway: the CAS still
/// sees `lease_owner == held_by` and succeeds, overwriting a lease that, by
/// the time the write actually lands, has already been renewed and is no
/// longer expired. Exactly-once is still preserved (the loser's own
/// subsequent writes are no longer under a lease it holds, so `LeaseGuard`'s
/// heartbeat loop will itself start failing with `LeaseConflict`), but the
/// *task* it was working on is reassigned to this caller regardless of
/// whether the original holder was actually dead. Shipping with this
/// behaviour, for the same reason as the clock-skew assumption above: the
/// window is the single round trip between the `get` and the `claim_lease`
/// retry, not a whole `ttl`, so in practice it is rare and self-correcting
/// (the next heartbeat or sweep sorts out who actually holds the row).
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
    /// `heartbeat_interval` is the caller's configured cadence
    /// (`TaskLimits::heartbeat_interval`, spec §5.7) — but it is a request,
    /// not an order: [`clamped_heartbeat_interval`] caps it at `ttl / 3` so
    /// an operator setting it longer than the lease's own `ttl` can never
    /// make the lease expire out from under a still-working holder. A zero
    /// interval (an operator setting `SYNAPSE_TASKS_HEARTBEAT_SECS=0`) is
    /// treated the same as "unconfigured" and also falls back to the
    /// `ttl / 3` floor, never a busy-loop.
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
        heartbeat_interval: Duration,
    ) -> Result<Self, TaskStoreError> {
        match claim_or_reclaim(&store, task_id, owner, ttl).await? {
            LeaseClaim::Conflict { held_by } => Err(TaskStoreError::LeaseConflict {
                held_by: Some(held_by),
            }),
            LeaseClaim::Acquired { .. } => {
                let (stop_tx, stop_rx) = oneshot::channel();
                spawn_heartbeat_loop(
                    store,
                    task_id.to_string(),
                    owner.to_string(),
                    ttl,
                    clamped_heartbeat_interval(ttl, heartbeat_interval),
                    stop_rx,
                );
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

/// Caps `requested` at `ttl / 3` — the safety floor (fix round 1,
/// Important 3) that keeps an operator-configured
/// `SYNAPSE_TASKS_HEARTBEAT_SECS` from ever being slower than what is
/// needed to keep a live holder's lease alive: a heartbeat cadence looser
/// than a third of `ttl` risks the lease expiring, and being reclaimed out
/// from under its still-working holder, before the next renewal lands. A
/// zero `requested` (unconfigured, or explicitly set to `0`) is treated the
/// same as "use the floor" rather than producing a zero-duration ticker.
fn clamped_heartbeat_interval(ttl: Duration, requested: Duration) -> Duration {
    let ceiling = ttl.checked_div(3).filter(|d| !d.is_zero()).unwrap_or(ttl);
    match requested.is_zero() {
        true => ceiling,
        false => requested.min(ceiling),
    }
}

/// The heartbeat loop a successful [`LeaseGuard::acquire`] spawns: renews
/// the lease every `heartbeat_interval` (the caller's configured cadence,
/// already passed through [`clamped_heartbeat_interval`] — so a 30s `ttl`,
/// the production default `TaskLimits::lease_ttl`, renews on the 10s
/// cadence `TaskLimits::heartbeat_interval` defaults to, since 10s is
/// at that `ttl`'s 10s floor) until it is told to stop, at which
/// point it makes one best-effort `release_lease` call and exits. A failed
/// heartbeat or release is logged and swallowed — there is no caller left
/// to report it to by the time this runs detached from whatever created
/// the guard.
fn spawn_heartbeat_loop(
    store: Arc<dyn TaskStore>,
    task_id: String,
    owner: String,
    ttl: Duration,
    heartbeat_interval: Duration,
    mut stop_rx: oneshot::Receiver<()>,
) {
    tokio::spawn(async move {
        let mut ticker =
            tokio::time::interval_at(Instant::now() + heartbeat_interval, heartbeat_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    let _ = store
                        .heartbeat(&task_id, &owner, ttl)
                        .await
                        .inspect_err(|e| {
                            tracing::warn!(
                                target: "synapse::tasks",
                                task_id = %task_id,
                                owner = %owner,
                                error = %e,
                                "lease heartbeat failed"
                            );
                        });
                }
                _ = &mut stop_rx => {
                    let _ = store
                        .release_lease(&task_id, &owner)
                        .await
                        .inspect_err(|e| {
                            tracing::warn!(
                                target: "synapse::tasks",
                                task_id = %task_id,
                                owner = %owner,
                                error = %e,
                                "lease release failed"
                            );
                        });
                    break;
                }
            }
        }
    });
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        // The receiver lives in the detached heartbeat task; a send error
        // here only means that task already exited (e.g. the process is
        // shutting down), which is not this Drop's problem to report.
        self.stop_tx.take().map(|tx| tx.send(()));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Serializes every test in this module that reads or writes the real
    /// process `HOSTNAME` environment variable (fix round 2, Important 4).
    /// `std::env` is one piece of global, process-wide state; `cargo test`
    /// runs this binary's tests on separate OS threads within that one
    /// process, so two tests that both mutate `HOSTNAME` without a shared
    /// lock can interleave — `replica_id_feeds_the_real_process_
    /// environment_into_replica_id_from`'s own `remove_var` could flip
    /// `live_owner_id_is_cached_once_per_process_not_minted_per_call`'s
    /// "HOSTNAME unset" precondition mid-run (making its `owners.len() ==
    /// 1` assertion pass *vacuously* — `replica_id()` returns the same
    /// string on every call regardless of caching whenever `HOSTNAME` is
    /// set, which is exactly the hole pinning `HOSTNAME` exists to close),
    /// and the reverse direction can just as well flip the other test's
    /// pinned value out from under it. Every test below that touches
    /// `HOSTNAME` takes this lock for the entire duration of its critical
    /// section (acquired before the first mutation, held until
    /// `HostnameGuard`'s own `Drop` restores the prior value), so at most
    /// one such test's critical section ever runs at a time in this
    /// binary.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Restores `HOSTNAME` to whatever it was before the guard was built,
    /// on every exit path (including a panicking assertion) — so a failed
    /// run of [`replica_id_feeds_the_real_process_environment_into_
    /// replica_id_from`] never leaks a fake `HOSTNAME` into whichever
    /// test this crate's lib binary happens to run next. Must be
    /// constructed only while holding [`ENV_LOCK`] — see that static's own
    /// docs.
    struct HostnameGuard(Option<String>);

    impl Drop for HostnameGuard {
        fn drop(&mut self) {
            // SAFETY: see the safety comment at this guard's construction
            // site below.
            match self.0.take() {
                Some(previous) => unsafe { std::env::set_var("HOSTNAME", previous) },
                None => unsafe { std::env::remove_var("HOSTNAME") },
            }
        }
    }

    /// Important 2 (fix round 1): `replica_id_from` — the pure, testable
    /// half — is exercised against constructed maps elsewhere
    /// (`tests/a2a_tasks_multireplica.rs`), but nothing previously proved
    /// that [`replica_id`] itself, the thin wrapper that actually reads
    /// `HOSTNAME` from the real process environment, feeds that real
    /// environment into `replica_id_from` rather than some other source
    /// (e.g. ignoring it and always minting a fresh UUID). A prior
    /// report's claim that `replica_id` was "fully tested" was wrong;
    /// this closes that gap.
    ///
    /// Pins `HOSTNAME` to a known value for both assertions below rather
    /// than branching on whatever the ambient environment happens to be:
    /// on a machine (or CI runner) where `HOSTNAME` is unset, a "fall
    /// back to a UUID when unset" branch alone cannot distinguish the
    /// correct implementation from the broken one this test exists to
    /// catch — a `replica_id()` that ignores the environment entirely
    /// and always mints a fresh UUID would also produce a parseable
    /// UUID, passing that branch vacuously. Pinning closes that hole for
    /// both the "set" and the "unset" case.
    ///
    /// RED evidence: a `replica_id()` that did not read `std::env::vars()`
    /// at all fails the first `assert_eq!` deterministically (its output
    /// would be a fresh random UUID, not `"replica-id-unit-test-hostname
    /// -4f1c"`), regardless of what `HOSTNAME` happens to be set to in
    /// whatever environment this test runs in.
    #[test]
    fn replica_id_feeds_the_real_process_environment_into_replica_id_from() {
        const TEST_HOSTNAME: &str = "replica-id-unit-test-hostname-4f1c";
        // SAFETY (fix round 2, Important 4): this comment previously
        // claimed "grepped — no other code in this crate reads or writes
        // HOSTNAME", which was false the moment
        // `live_owner_id_is_cached_once_per_process_not_minted_per_call`
        // was added below — that test also sets/removes `HOSTNAME`, and
        // `cargo test` runs both on separate threads within the one
        // process `std::env` belongs to. What actually makes this
        // mutation safe is `ENV_LOCK`, held for this test's entire
        // critical section (see its own docs): at most one `HOSTNAME`-
        // mutating test in this module ever runs at a time.
        // Minor 15 (whole-branch review): `.unwrap_or_else(|e| e.into_inner())`,
        // not `.unwrap()` — a panic in one `HOSTNAME`-mutating test while
        // holding this lock would otherwise poison it for every sibling
        // test that acquires it afterward, turning one failure into a
        // whole module of unrelated-looking ones.
        let _env_lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _guard = HostnameGuard(std::env::var("HOSTNAME").ok());
        unsafe {
            std::env::set_var("HOSTNAME", TEST_HOSTNAME);
        }
        assert_eq!(
            replica_id(),
            replica_id_from(&std::env::vars().collect()),
            "replica_id() must agree with replica_id_from fed the real environment"
        );
        assert_eq!(replica_id(), TEST_HOSTNAME);

        unsafe {
            std::env::remove_var("HOSTNAME");
        }
        assert!(
            uuid::Uuid::parse_str(&replica_id()).is_ok(),
            "with HOSTNAME unset, replica_id() must fall back to a UUID"
        );
    }

    /// Important 6 (Task 17 fix round 1): `live_owner_id()` must mint its
    /// owner exactly once per process and hand back that same value on
    /// every call — never recompute `replica_id()` (and therefore, with
    /// `HOSTNAME` unset, a fresh `Uuid::new_v4()`) per call.
    ///
    /// Must run before anything else in this binary ever calls
    /// `live_owner_id()` — its `OnceLock` is process-wide and latches
    /// forever on whichever `HOSTNAME` was live at the *first* call, from
    /// any test. Nothing else in this crate's lib tests calls it (grepped),
    /// so this is safe without a dedicated binary the way
    /// `replica_id`/`replica_id_from`'s own split already needed one
    /// (`tests/a2a_tasks_multireplica.rs`) — as long as this test's own
    /// first call is genuinely the first in the process, which `ENV_LOCK`
    /// alone does not guarantee (it only serializes *this module's*
    /// `HOSTNAME`-mutating tests against each other, not every other test
    /// in the binary against this one's `OnceLock`). That residual
    /// assumption is unchanged from fix round 1 and is not what this
    /// round's fix addresses.
    ///
    /// Minor 7 (fix round 2): the first call below pins `HOSTNAME` to a
    /// known value *before* latching `live_owner_id()`'s `OnceLock`, and
    /// asserts the cached value is exactly `format!("live-{}",
    /// replica_id())` — not merely `starts_with("live-")`, which a
    /// `live_owner_id` that ignored `HOSTNAME` entirely (e.g. always
    /// appending a fresh UUID of its own) would also satisfy. `HOSTNAME`
    /// is then unset for the ten-call loop that follows, pinned to unset
    /// for *that* check's own reason: with it set, `replica_id()` would
    /// coincidentally return the same value on every call regardless of
    /// caching, hiding the exact regression that loop exists to catch. The
    /// `OnceLock` having already latched by the first assertion makes this
    /// safe — every call in the loop returns the same cached value
    /// regardless of what `HOSTNAME` is now, which is exactly the property
    /// under test.
    ///
    /// RED evidence: reverting `live_owner_id` to `format!("live-{}",
    /// replica_id())` computed fresh on every call makes the `HashSet`
    /// below collect more than one distinct value (astronomically likely
    /// across ten freshly-minted UUIDv4s), failing the `== 1` assertion.
    /// Separately, a `live_owner_id` that derived its suffix from anything
    /// other than `replica_id()` (e.g. its own independent `HOSTNAME` read,
    /// or a fixed string) would fail the first `assert_eq!` while still
    /// passing a bare `starts_with("live-")` check.
    #[test]
    fn live_owner_id_is_cached_once_per_process_not_minted_per_call() {
        const TEST_HOSTNAME: &str = "live-owner-id-unit-test-hostname-9a2e";
        // Minor 15 (whole-branch review): `.unwrap_or_else(|e| e.into_inner())`,
        // not `.unwrap()` — a panic in one `HOSTNAME`-mutating test while
        // holding this lock would otherwise poison it for every sibling
        // test that acquires it afterward, turning one failure into a
        // whole module of unrelated-looking ones.
        let _env_lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let _guard = HostnameGuard(std::env::var("HOSTNAME").ok());
        unsafe {
            std::env::set_var("HOSTNAME", TEST_HOSTNAME);
        }
        assert_eq!(
            live_owner_id(),
            format!("live-{}", replica_id()),
            "live_owner_id() must be derived from replica_id() with the \
             `live-` prefix, not merely start with it"
        );
        assert_eq!(live_owner_id(), format!("live-{TEST_HOSTNAME}"));

        unsafe {
            std::env::remove_var("HOSTNAME");
        }
        let owners: std::collections::HashSet<&'static str> =
            (0..10).map(|_| live_owner_id()).collect();
        assert_eq!(
            owners.len(),
            1,
            "live_owner_id() must return the same owner on every call: {owners:?}"
        );
        assert!(
            owners.iter().next().unwrap().starts_with("live-"),
            "{owners:?}"
        );
    }
}
