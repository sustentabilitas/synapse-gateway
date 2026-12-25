//! Task 18: the reaper — recovers tasks whose owning replica died before
//! releasing its lease.
//!
//! **Why this exists at all.** `tasks::lease`'s `LeaseGuard` releases on
//! `Drop`, but `Drop` can only *signal* — the detached heartbeat task that
//! performs the real `release_lease` call may never be polled again if the
//! process is killed rather than shut down gracefully (spec §5.7; see that
//! module's own docs). A claimant that dies between claiming and releasing
//! leaves `lease_owner` stamped until `lease_expires_at` passes. This module
//! is the one thing that reads `TaskStore::expired_leases` (via
//! `TaskBroker::expired_leases`) and recovers what it finds (spec §5.7,
//! closing Task 16's carried gap).
//!
//! **Scope, precisely (Task 18 fix round 1, Important 4).** An earlier draft
//! of this module's docs, and `main.rs`'s wiring comment, both claimed this
//! reaper is "the thing that actually terminates" every stale row the
//! dispatcher's widened `InputRequired` + `Working` sweep keeps
//! re-examining, or more broadly "the recovery path for a stream that ends
//! without reaching a terminal state". Neither claim is true, and the code
//! never implemented either:
//! - `TaskStore::expired_leases` returns only rows that currently carry a
//!   lease, expired or not — the same four-boundary contract its own
//!   conformance case pins. A `Working` task that never carried a lease at
//!   all (a Mirror-mode task that went `working` and will never be
//!   continued) is invisible to it *by construction*, in every backend, so
//!   this reaper cannot reach it regardless of how it is written. See the
//!   Task 18 report for why widening the query itself is out of this task's
//!   scope.
//! - Worse than that first bullet alone suggests: a stream that ends
//!   *cleanly* — EOF, a client disconnect, or a panic unwind on the live
//!   request path — releases its lease on the way out
//!   (`a2a_proxy.rs`'s `A2aStreamFinalizer::live_lease`, `Drop`-released the
//!   instant the stream itself drops) rather than leaving it to expire. A
//!   task left non-terminal by a *cleanly*-ended stream whose replica
//!   survived therefore becomes unleased, not leased-and-expired, the
//!   moment that stream ends — and joins the same invisible population the
//!   bullet above describes, permanently, not merely until `lease_ttl`
//!   elapses.
//!
//!   So this reaper's actual reach is the **leased-and-expired** subset
//!   only: a replica that died (or was killed) while still holding the
//!   lease, before either finishing the task or releasing it. A stale row
//!   whose lease was ever cleanly released — by a finished stream, a
//!   cooperative shutdown, or this very reaper's own prior pass — is out of
//!   its reach the moment that release lands, by the same construction as
//!   the first bullet. `main.rs`'s wiring comment has been corrected to
//!   match.
//!
//! **The recovery decision (spec §5.13).** The A2A agent card carries no
//! method list, so `capabilities.streaming` is the only signal available for
//! deciding whether an upstream agent can be asked to resume a stream at
//! all:
//! - Streaming-capable, with a known upstream task id: [`attempt_reattach`]
//!   makes **one** `tasks/resubscribe` call to the upstream agent and drains
//!   whatever it returns, persisting every frame through the same
//!   [`EventLog`] every other brokered frame goes through and applying every
//!   frame's derived state exactly like the live path does. Reaching a
//!   terminal state during that one attempt is success; anything else
//!   (upstream unreachable, a non-streaming response, or a stream that ends
//!   without a terminal frame) falls through to the failure branch below —
//!   this is a *recovery* path, not a retry loop, so it resolves the row
//!   once rather than leaving it to decay back to a stale, non-terminal
//!   state with no lease at all once this reaper's own claim is released.
//! - Otherwise (no streaming capability, no registered agent, or no upstream
//!   task id was ever learned): [`UpstreamEvent::LeaseExpired`] transitions
//!   the task to `Failed` with `failure_reason = "lease_expired"` directly,
//!   through the broker's one choke point — which fires the attached
//!   `PushNotifier` exactly as every other terminal transition does, with no
//!   separate push plumbing needed here.
//!
//! **Re-attach duplication is accepted, not deduplicated (Task 18 fix
//! round 1, Important 3).** [`attempt_reattach_within_budget`] appends every
//! frame the resumed `tasks/resubscribe` stream returns through
//! [`EventLog::append_then_forward`], which enforces only `TaskLimits::
//! max_events_per_task` — nothing compares an incoming frame against what
//! the dead replica had already persisted before its lease expired. A
//! client tailing or later replaying this task's event log can therefore
//! see a frame twice: once from the dead replica, once from this reaper's
//! resumed stream.
//!
//! This is a deliberate decision, not an oversight, for three reasons:
//! 1. **The request this codebase sends upstream carries no resumption
//!    cursor.** `attempt_reattach_within_budget`'s JSON-RPC body is
//!    `{"id": upstream_task_id}` — the A2A `tasks/resubscribe` method as
//!    used here has no parameter for "replay after sequence N" or "after
//!    this point in time", so there is no way to *ask* the upstream agent
//!    to skip what it already sent before the dead replica's connection
//!    dropped.
//! 2. **Nothing in this codebase's A2A surface documents what an upstream
//!    agent replays on resubscribe**, and the public A2A protocol leaves it
//!    implementation-defined: an agent may resume with only new, live
//!    updates from the moment of reconnection, may resend its current
//!    `Task` snapshot as the first event before continuing live, or may
//!    replay some amount of history — this codebase has no control over,
//!    or prior knowledge of, which. A dedup rule tuned against one
//!    upstream's behaviour (e.g. "drop a frame whose `status.state` and
//!    `message` match the log's last entry") would silently misbehave
//!    against a different upstream that legitimately repeats a status
//!    frame as a heartbeat, or that interleaves artifacts in a different
//!    order on resume.
//! 3. **A false-positive dedup is strictly worse than an accepted
//!    duplicate.** The failure mode of under-deduping is a client seeing a
//!    repeated frame — annoying, but A2A's own `TaskStatusUpdateEvent`
//!    shape is already idempotent-*ish* (it carries the task's current
//!    authoritative status, not a delta), so a conformant client observing
//!    the same status twice in a row is not a correctness violation. The
//!    failure mode of over-deduping — mistaking a genuinely new frame for a
//!    repeat of an old one, based on content equality a differently-shaped
//!    upstream payload could satisfy by coincidence — is silently dropping
//!    real data. Given the real uncertainty in point 2, this reaper does
//!    not implement a dedup it does not have evidence to trust.
//!
//! `reaper_reattach_does_not_dedup_against_the_existing_tail` (this crate's
//! `tests/a2a_tasks_multireplica.rs`) pins the current, accepted behaviour
//! directly: a frame identical to one already in the log before the
//! re-attach is persisted again rather than suppressed. There is no RED
//! evidence for this item in the usual sense — no implementation changed,
//! so there is no prior behaviour for the test to distinguish itself from;
//! what changed is that the behaviour is now written down and pinned
//! rather than merely true by omission.
//!
//! **Lease discipline (carried from Task 17).** Every candidate is claimed
//! through [`LeaseGuard::acquire`] (itself [`claim_or_reclaim`]'s
//! expiry-aware CAS), never a bare `claim_lease` call — a `LeaseConflict` is
//! an ordinary, expected outcome of racing another replica's reaper, or the
//! original (not actually dead) owner's own heartbeat renewing the lease
//! between this sweep's snapshot and the claim attempt, and is treated as
//! "a later sweep's problem", never an error. Owner identity is
//! `reap-{replica_id()}` — a third prefix, distinct from `dispatch-` and
//! `live-`, so `lease_owner` alone tells an operator which subsystem is
//! holding (or, on an abandoned row, held) a task (spec §5.7's stated reason
//! for replica identity). The guard is held, as a named local binding,
//! across every path below — a successful reattach, a failed one, and the
//! direct failure branch alike — and released by its own `Drop` on every
//! return, exactly like `dispatch_approved`'s own use of the same type.
//!
//! **Deferring to the dispatcher (Task 18 fix round 1, Critical 1).** A
//! leased-and-expired row is not necessarily an abandoned one. Three
//! reachable sequences leave a row with a dispatchable, undispatched
//! `task_approved` event — the dispatcher's own exactly-once admission
//! condition, [`pending_approval`](super::dispatch::pending_approval) — and
//! an expired lease at the same time: a dispatcher killed after claiming
//! but before the `InputRequired -> Working` transition; one killed after
//! that transition but before the `task_dispatched` marker lands; or a live
//! continuation that drove an approved task to `Working` under a `live-`
//! lease whose replica then died. In every one of those, the row is not
//! abandoned — it is waiting for `tasks::dispatch`'s own sweep, which polls
//! on the same interval and claims through the same CAS, to finish the job.
//! Because this reaper claims the lease *before* reading the event log,
//! while `dispatch_approved` reads it *before* claiming, this reaper
//! structurally wins that race more often than not. [`reap_one`] therefore
//! re-checks [`pending_approval`](super::dispatch::pending_approval) itself,
//! under its own claim, immediately after the re-read below, and defers —
//! releasing the lease and returning without touching the row at all — the
//! moment it finds one. This check does not depend on which state the row
//! is in: `pending_approval` reads the event log, not `TaskRecord::state`,
//! so the same guard protects an `InputRequired` row (the dispatcher's
//! ordinary, always-swept case) exactly as it protects a `Working` row (the
//! case the widened sweep exists for) — see [`reap_one`]'s own doc comment
//! for why no state-specific branch is needed here.

use std::sync::Arc;
use std::time::Duration;

use futures::stream::{self, StreamExt};
use serde_json::Value;
use synapse_a2a::A2aRegistry;
use synapse_task_store::{TaskRecord, TaskStoreError};
use uuid::Uuid;

use crate::a2a_proxy::MAX_PARKED_BODY_BYTES;
use crate::telemetry::GatewayMetrics;

use super::dispatch::pending_approval;
use super::events::{parse_sse_envelope, translate_frame, EventLog};
use super::lease::{replica_id, LeaseGuard};
use super::machine::{derive_event_from_envelope, TaskBroker, UpstreamEvent};
use super::state_to_str;

/// How many expired-lease rows [`Reaper`] asks for per sweep tick. Unlike
/// `tasks::dispatch`'s keyset-paginated `sweep_state`, `TaskStore::
/// expired_leases` takes a flat `limit` with no cursor on the trait — a
/// sweep that finds more than this many simply leaves the rest for the next
/// tick, which arrives `sweep_interval` later, not unboundedly far off.
const REAP_PAGE_SIZE: usize = 100;

/// The outbound-call dependencies [`Reaper`] needs beyond the broker itself:
/// the [`A2aRegistry`] (resolving an agent id to its endpoint and card, to
/// read `capabilities.streaming` and to make the re-attach call) and a
/// dedicated HTTP client. Deliberately narrower than `tasks::dispatch`'s own
/// `DispatchClients`: the reaper never acquires quota (it is resuming a task
/// that was already admitted, not starting new work) and never needs the
/// full `Gateway`, only its metrics — so this carries `Arc<GatewayMetrics>`
/// directly rather than `Arc<Gateway>`.
#[derive(Clone)]
pub struct ReaperClients {
    pub registry: Arc<A2aRegistry>,
    pub http: reqwest::Client,
    pub metrics: Arc<GatewayMetrics>,
}

/// Handle to a running [`Reaper`]. Dropping it (or calling
/// [`ReaperHandle::stop`] explicitly) aborts the background sweep loop —
/// same shape as `tasks::dispatch::DispatchHandle`, for the same reason: the
/// longest a single sweep iteration holds anything is one bounded upstream
/// HTTP call plus however long draining its buffered response takes, and
/// there is nothing to gracefully drain on shutdown.
pub struct ReaperHandle {
    task: tokio::task::JoinHandle<()>,
}

impl ReaperHandle {
    pub fn stop(&self) {
        self.task.abort();
    }
}

impl Drop for ReaperHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Recovers tasks whose owning replica's lease expired (spec §5.7). See the
/// module docs for the full design.
pub struct Reaper;

impl Reaper {
    /// Spawns the background sweep loop, polling every `sweep_interval`.
    /// The lease-owner identity is `reap-{replica_id()}` — see the module
    /// docs on why this is a third, distinct prefix from `dispatch-` and
    /// `live-`.
    ///
    /// **Important 2 (fix round 1):** each candidate's re-attach attempt now
    /// gets its own budget — [`reattach_budget`] — derived from
    /// `sweep_interval` rather than the outbound HTTP client's own 120s
    /// timeout. A non-terminating upstream stream used to cost up to
    /// `REAP_PAGE_SIZE` × 120s before any other candidate in the same page
    /// was even looked at; it now costs at most one candidate's share of
    /// one tick, because candidates are also no longer processed strictly
    /// one at a time — see [`sweep_once`].
    pub fn spawn(
        broker: Arc<TaskBroker>,
        clients: ReaperClients,
        sweep_interval: Duration,
    ) -> ReaperHandle {
        let owner = format!("reap-{}", replica_id());
        let budget = reattach_budget(sweep_interval);
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(sweep_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                sweep_once(&broker, &clients, &owner, budget).await;
            }
        });
        ReaperHandle { task }
    }
}

/// How many candidates [`sweep_once`] will re-attach concurrently (Important
/// 2, fix round 1). Bounded, not unbounded: this worker still promises never
/// to fan a single sweep out into `REAP_PAGE_SIZE` simultaneous outbound
/// calls to possibly-the-same agent, even though candidates no longer block
/// each other in sequence.
const REAP_CONCURRENCY: usize = 8;

/// The floor every [`reattach_budget`] is clamped to, regardless of how
/// small `sweep_interval` is configured. Tests in this crate use intervals
/// far shorter than any real deployment (tens of milliseconds, to keep the
/// suite fast) — without a floor, deriving the budget as a plain fraction of
/// `sweep_interval` would hand `attempt_reattach` a window too small for
/// even a healthy, fast-responding mock upstream to answer inside, turning
/// every re-attach attempt in those tests into a guaranteed, spurious
/// timeout.
const MIN_REATTACH_BUDGET: Duration = Duration::from_millis(50);

/// The per-attempt timeout [`attempt_reattach`] is given, "well under the
/// sweep interval" (Important 2, fix round 1) so a non-terminating upstream
/// stream costs roughly one tick rather than blocking behind the full 120s
/// outbound-client timeout `main.rs` configures for this worker's
/// `reqwest::Client`. Half of `sweep_interval`, floored at
/// [`MIN_REATTACH_BUDGET`]: half leaves room for the rest of this
/// candidate's own bookkeeping (the claim, the re-read, the eventual
/// `fail_with_lease_expired` apply) to still land before the *next* tick
/// fires, rather than racing it.
fn reattach_budget(sweep_interval: Duration) -> Duration {
    (sweep_interval / 2).max(MIN_REATTACH_BUDGET)
}

/// One sweep: lists up to [`REAP_PAGE_SIZE`] expired-lease candidates and
/// recovers up to [`REAP_CONCURRENCY`] of them at a time (Important 2, fix
/// round 1 — this used to be a bare sequential `for` loop, so one candidate
/// whose upstream never answered blocked every other candidate in the same
/// page behind it). Each candidate is still a distinct task id, so nothing
/// here needs ordering between them — `buffer_unordered` rather than
/// anything ordered is deliberate.
async fn sweep_once(
    broker: &Arc<TaskBroker>,
    clients: &ReaperClients,
    owner: &str,
    budget: Duration,
) {
    let candidates = match broker.expired_leases(REAP_PAGE_SIZE).await {
        Ok(rows) => rows,
        Err(e) => {
            tracing::warn!(
                target: "synapse::tasks",
                error = %e,
                "reaper sweep: failed to list expired leases"
            );
            return;
        }
    };
    stream::iter(candidates)
        .map(|record| reap_one(broker, clients, owner, budget, record))
        .buffer_unordered(REAP_CONCURRENCY)
        .collect::<Vec<()>>()
        .await;
}

/// Recovers one candidate: claims its lease (expiry-aware takeover, never a
/// force-claim), re-reads the record under that claim, defers to the
/// dispatcher when a human-approved action is still undispatched, and
/// otherwise either re-attaches upstream (streaming-capable agents) or
/// fails the task directly with `lease_expired`. The claimed [`LeaseGuard`]
/// is held as `_guard` for the rest of this function and released by its
/// own `Drop` on every return path below.
///
/// **Critical 1 (Task 18 fix round 1): a pending approval always wins,
/// regardless of `current.state`.** [`pending_approval`] is a predicate
/// over the event log (an undispatched `task_approved` event), not over
/// `TaskRecord::state` — so the same check, in the same place, covers both
/// reachable shapes of "this row is not actually abandoned":
/// - `InputRequired` with `parked == None`: a dispatcher died after
///   claiming the lease but before the `InputRequired -> Working`
///   transition. This row is also the ordinary, always-swept case of
///   `tasks::dispatch::sweep_state` — the dispatcher would reach it on its
///   very next sweep even without Task 17's widened `Working` listing.
/// - `Working`: a dispatcher died after that transition but before the
///   `task_dispatched` marker landed, or a live continuation drove the
///   transition under a `live-` lease whose replica then died. This row
///   depends on the widened sweep (Task 17) to be reachable at all — the
///   unwidened, `InputRequired`-only sweep would never list it.
///
/// Those two shapes differ in *which dispatcher sweep arm* eventually picks
/// the row back up once this reaper releases its claim, but that
/// distinction belongs to `tasks::dispatch`, not here: nothing in this
/// function needs to know or branch on it, because deferring is the
/// correct response in both cases and `pending_approval` already reports
/// the same thing for both. A state-specific branch here would be
/// duplicating knowledge `tasks::dispatch` already owns, not adding safety.
async fn reap_one(
    broker: &Arc<TaskBroker>,
    clients: &ReaperClients,
    owner: &str,
    budget: Duration,
    record: TaskRecord,
) {
    let limits = broker.limits();
    let _guard = match LeaseGuard::acquire(
        broker.store_handle(),
        &record.task_id,
        owner,
        limits.lease_ttl,
        limits.heartbeat_interval,
    )
    .await
    {
        Ok(guard) => guard,
        Err(TaskStoreError::LeaseConflict { .. }) => {
            // Lost the race to another reaper, or the lease was not
            // actually abandoned — the original owner's heartbeat renewed
            // it between this sweep's snapshot and this claim. Either way,
            // not this reaper's problem right now: a later sweep will see
            // whichever state is current.
            return;
        }
        Err(e) => {
            tracing::warn!(
                target: "synapse::tasks",
                task_id = %record.task_id,
                error = %e,
                "reaper: failed to claim lease"
            );
            return;
        }
    };

    // Re-read under the lease: the sweep's own `list` snapshot may be
    // stale by the time this claim won (another actor could have driven
    // the task to a terminal state in the meantime).
    let current = match broker.get(&record.task_id).await {
        Ok(Some(r)) => r,
        _ => return,
    };
    if current.state.is_terminal() {
        return;
    }

    // Critical 1 (fix round 1): a human-approved action may still be
    // sitting undispatched on this exact row — see this function's own doc
    // comment above for why no branch on `current.state` is needed here.
    // Defer unconditionally: release the guard (via `Drop` on return) and
    // leave the row for `tasks::dispatch`'s own sweep, which polls the same
    // interval and will claim it the moment this reaper's release lands.
    if pending_approval(broker, &current.task_id, current.last_seq)
        .await
        .is_some()
    {
        tracing::info!(
            target: "synapse::tasks",
            task_id = %current.task_id,
            "reaper: deferring to the dispatcher — an undispatched approval is still pending"
        );
        return;
    }

    let agent = clients.registry.resolve(&current.agent_id);
    let streaming_agent = agent
        .as_ref()
        .filter(|a| declares_streaming(&a.card))
        .zip(current.upstream_task_id.as_deref());

    let reattached = match streaming_agent {
        Some((agent, upstream_task_id)) => {
            let event_log = Arc::new(EventLog::new(broker.clone(), clients.metrics.clone()));
            let ctx = ReattachCtx {
                http: &clients.http,
                endpoint_url: &agent.endpoint_url,
                upstream_task_id,
                broker,
                event_log: &event_log,
                metrics: &clients.metrics,
                task_id: &current.task_id,
                agent_id: &current.agent_id,
                budget,
            };
            attempt_reattach(&ctx).await
        }
        None => false,
    };

    if !reattached {
        fail_with_lease_expired(broker, &clients.metrics, &current).await;
    }
}

/// `capabilities.streaming` on an agent card (spec §5.13) — the only signal
/// available for the re-attach decision, since the A2A card carries no
/// method list. Missing or non-boolean is treated as `false`: an agent that
/// never declared the capability gets no benefit of the doubt.
fn declares_streaming(card: &Value) -> bool {
    card.get("capabilities")
        .and_then(|c| c.get("streaming"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// Bundles [`attempt_reattach`]'s dependencies (Minor, fix round 1 — this
/// used to be eight positional parameters behind `#[allow(clippy::
/// too_many_arguments)]`; naming them once here reads better at every call
/// site and the `allow` is no longer needed).
struct ReattachCtx<'a> {
    http: &'a reqwest::Client,
    endpoint_url: &'a str,
    upstream_task_id: &'a str,
    broker: &'a TaskBroker,
    event_log: &'a EventLog,
    metrics: &'a GatewayMetrics,
    task_id: &'a str,
    agent_id: &'a str,
    /// The per-attempt budget this call must finish inside — see
    /// [`reattach_budget`]'s own docs (Important 2, fix round 1).
    budget: Duration,
}

/// Makes one `tasks/resubscribe` call to `ctx.endpoint_url` for
/// `ctx.upstream_task_id` and, if it establishes an SSE stream, drains it —
/// but never for longer than `ctx.budget` (Important 2, fix round 1): the
/// whole attempt, request included, runs under [`tokio::time::timeout`], so
/// a non-terminating upstream stream — the normal shape of a still-working
/// agent, not a failure — costs this worker one bounded attempt rather than
/// blocking the sweep for however long the outbound `reqwest::Client`'s own
/// (much longer) timeout allows. A timed-out attempt is treated exactly like
/// any other failed one: `false`, which sends the caller to
/// `fail_with_lease_expired` — **a still-streaming upstream task is reaped
/// as `lease_expired` by this worker**, same as a genuinely dead one, which
/// is surprising enough to call out explicitly rather than leave implicit
/// in the control flow: this is a one-shot recovery attempt, not a retry
/// loop with backoff, so "still running past the budget" and "never coming
/// back" are indistinguishable from here and are handled identically.
async fn attempt_reattach(ctx: &ReattachCtx<'_>) -> bool {
    match tokio::time::timeout(ctx.budget, attempt_reattach_within_budget(ctx)).await {
        Ok(reattached) => reattached,
        Err(_) => {
            tracing::info!(
                target: "synapse::tasks",
                task_id = ctx.task_id,
                budget_ms = ctx.budget.as_millis() as u64,
                "reaper: re-attach attempt exceeded its budget; treating the upstream task as \
                 lease_expired rather than waiting further"
            );
            false
        }
    }
}

/// The unbounded-in-time half of [`attempt_reattach`], separated out only so
/// the timeout in that function wraps a single `.await`-able unit rather
/// than being threaded through every early return below. Returns `true`
/// only if one of the applied frames reaches a terminal state — the one
/// outcome that counts as "resumed brokering" rather than merely
/// "connected".
async fn attempt_reattach_within_budget(ctx: &ReattachCtx<'_>) -> bool {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": Uuid::new_v4().to_string(),
        "method": "tasks/resubscribe",
        "params": { "id": ctx.upstream_task_id },
    });

    let resp = match ctx
        .http
        .post(ctx.endpoint_url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .header(reqwest::header::ACCEPT, "text/event-stream")
        .json(&body)
        .send()
        .await
    {
        Ok(resp) => resp,
        Err(e) => {
            tracing::info!(
                target: "synapse::tasks",
                task_id = ctx.task_id,
                error = %e,
                "reaper: re-attach request failed"
            );
            return false;
        }
    };

    if !resp.status().is_success() || !is_event_stream(&resp) {
        tracing::info!(
            target: "synapse::tasks",
            task_id = ctx.task_id,
            status = resp.status().as_u16(),
            "reaper: upstream did not resume the stream on re-attach"
        );
        return false;
    }

    let Some(bytes) = read_capped_body(resp).await else {
        tracing::info!(
            target: "synapse::tasks",
            task_id = ctx.task_id,
            max_bytes = MAX_PARKED_BODY_BYTES,
            "reaper: re-attach response exceeded the buffered-body cap or failed mid-read; \
             abandoning this attempt"
        );
        return false;
    };

    for frame in split_sse_frames(&bytes) {
        let translated = translate_frame(&frame, ctx.task_id, Some(ctx.upstream_task_id));
        // Important 3 (fix round 1): appended with no dedup against
        // whatever `ctx.task_id`'s event log already holds from the dead
        // replica that persisted frames before this reaper ever claimed
        // the lease. This is a deliberate, documented acceptance of
        // duplication, not an oversight — see this module's own top-level
        // "Re-attach duplication" docs for the evidence and the reasoning;
        // `reaper_reattach_does_not_dedup_against_the_existing_tail`
        // (test module, this file) pins exactly this behaviour.
        if ctx
            .event_log
            .append_then_forward(ctx.task_id, &translated)
            .await
            .is_err()
        {
            return false;
        }
        let Some(event) = parse_sse_envelope(&translated)
            .as_ref()
            .and_then(|envelope| envelope.get("result"))
            .and_then(derive_event_from_envelope)
        else {
            continue;
        };
        if let Some(updated) =
            apply_and_record(ctx.broker, ctx.metrics, ctx.task_id, ctx.agent_id, event).await
        {
            if updated.state.is_terminal() {
                return true;
            }
        }
    }
    false
}

/// Reads `resp`'s body incrementally, giving up (`None`) the moment more
/// than [`MAX_PARKED_BODY_BYTES`] has been received, rather than buffering
/// an unbounded amount of a non-terminating upstream's reply in memory
/// (Important 2, fix round 1) — `tasks::dispatch`'s own
/// `record_dispatch_result` caps a buffered body at the same constant for
/// the same reason. `None` on any transport error partway through the body
/// too: a partially-received re-attach reply is treated the same as one
/// that never arrived, since this is a one-shot attempt with no resumption
/// cursor to retry from mid-stream.
async fn read_capped_body(resp: reqwest::Response) -> Option<bytes::Bytes> {
    let mut stream = resp.bytes_stream();
    let mut buf = bytes::BytesMut::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.ok()?;
        if buf.len() + chunk.len() > MAX_PARKED_BODY_BYTES {
            return None;
        }
        buf.extend_from_slice(&chunk);
    }
    Some(buf.freeze())
}

/// `resp`'s `Content-Type` names `text/event-stream` — the same check the
/// live path's own `proxy_a2a_agent` makes before treating an upstream reply
/// as a stream rather than a unary JSON-RPC response.
fn is_event_stream(resp: &reqwest::Response) -> bool {
    resp.headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|ct| ct.to_ascii_lowercase().contains("text/event-stream"))
}

/// Splits a fully-buffered SSE response into its delimited frames (`\n\n` or
/// `\r\n\r\n`-terminated, matching `a2a_proxy.rs`'s own `find_sse_frame_
/// boundary`), including each frame's own delimiter — the same byte-level
/// contract `EventLog::append_then_forward`'s callers already rely on
/// (`FRAME_EVENT_TYPE`'s doc: "the base64-encoded raw bytes, delimiter
/// included"). A trailing, non-delimited remainder (an upstream that closed
/// the connection without a final blank line) is still emitted as one last
/// frame with a synthesized `\n\n` appended, rather than silently dropped.
///
/// Minor (fix round 1): rebuilt as a pure iterator chain over
/// `std::iter::successors` rather than a `while let` loop with three
/// mutable loop variables, per this project's standing Rust FP constraint.
/// `search_from` no longer exists at all — the original always reset it to
/// `0` on every iteration (dead state restated each pass, never actually
/// threaded through), and every search here already begins at the start of
/// its own remaining slice, so there was never anything for it to carry.
fn split_sse_frames(raw: &bytes::Bytes) -> Vec<bytes::Bytes> {
    let frame_boundaries: Vec<usize> = std::iter::successors(Some(0usize), |&consumed| {
        crate::a2a_proxy::find_sse_frame_boundary(&raw[consumed..], 0)
            .map(|(frame_end, delim_len)| consumed + frame_end + delim_len)
    })
    .collect();

    let delimited_frames = frame_boundaries
        .windows(2)
        .map(|offsets| raw.slice(offsets[0]..offsets[1]));

    let consumed = frame_boundaries.last().copied().unwrap_or(0);
    let trailing = &raw[consumed..];
    let trimmed_len = trailing
        .iter()
        .rposition(|b| *b != b'\r' && *b != b'\n')
        .map_or(0, |idx| idx + 1);

    let trailing_frame = (trimmed_len > 0)
        .then(|| bytes::Bytes::from([&trailing[..trimmed_len], b"\n\n".as_slice()].concat()));

    delimited_frames.chain(trailing_frame).collect()
}

/// Transitions `record` to `Failed` with `failure_reason = "lease_expired"`
/// (spec §5.7/§5.13's "otherwise" branch) and counts it for
/// `synapse_a2a_lease_expirations_total` — but only once the transition
/// actually applied (never for a late frame absorbed because some other
/// actor already resolved the task first).
async fn fail_with_lease_expired(
    broker: &TaskBroker,
    metrics: &GatewayMetrics,
    record: &TaskRecord,
) {
    if apply_and_record(
        broker,
        metrics,
        &record.task_id,
        &record.agent_id,
        UpstreamEvent::LeaseExpired,
    )
    .await
    .is_some()
    {
        metrics.lease_expiration();
    }
}

/// Applies `event` to `task_id` and records the same `synapse_a2a_task_*`
/// metrics `tasks::dispatch`'s own `apply_and_record` does for an equivalent
/// transition — `task_transition`, and on entering a terminal state,
/// `task_active_dec`/`task_duration`. Returns `None` when `apply` itself
/// failed or the transition was absorbed as a late frame (some other actor
/// already resolved the task), in which case the caller must not treat this
/// as the transition it asked for having happened.
async fn apply_and_record(
    broker: &TaskBroker,
    metrics: &GatewayMetrics,
    task_id: &str,
    agent_id: &str,
    event: UpstreamEvent,
) -> Option<TaskRecord> {
    let before = broker.get(task_id).await.ok().flatten().map(|r| r.state);
    let outcome = broker.apply(task_id, event).await.ok()?;
    if outcome.late_frame {
        return None;
    }
    let updated = outcome.record;
    if before == Some(updated.state) {
        return Some(updated);
    }

    let state_label = state_to_str(updated.state);
    metrics.task_transition(agent_id, state_label);
    if updated.state.is_terminal() {
        metrics.task_active_dec(agent_id);
        let secs = chrono::Utc::now()
            .signed_duration_since(updated.created_at)
            .to_std()
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        metrics.task_duration(agent_id, state_label, secs);
    }
    Some(updated)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn declares_streaming_reads_capabilities_streaming_only() {
        assert!(declares_streaming(
            &serde_json::json!({ "capabilities": { "streaming": true } })
        ));
        assert!(!declares_streaming(
            &serde_json::json!({ "capabilities": { "streaming": false } })
        ));
        assert!(!declares_streaming(&serde_json::json!({})));
        assert!(!declares_streaming(
            &serde_json::json!({ "capabilities": {} })
        ));
    }

    /// RED evidence: a splitter that only recognized `\n\n` (never
    /// `\r\n\r\n`) would merge the two frames below into one.
    #[test]
    fn split_sse_frames_handles_lf_and_crlf_delimiters_and_a_trailing_remainder() {
        let raw = bytes::Bytes::from_static(b"data: 1\n\ndata: 2\r\n\r\ndata: 3");
        let frames = split_sse_frames(&raw);
        assert_eq!(frames.len(), 3, "{frames:?}");
        assert_eq!(&frames[0][..], b"data: 1\n\n");
        assert_eq!(&frames[1][..], b"data: 2\r\n\r\n");
        assert_eq!(&frames[2][..], b"data: 3\n\n");
    }

    #[test]
    fn split_sse_frames_on_empty_input_is_empty() {
        assert!(split_sse_frames(&bytes::Bytes::new()).is_empty());
    }
}
