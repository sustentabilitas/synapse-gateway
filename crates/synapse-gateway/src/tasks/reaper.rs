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
//!   lease that is both expired *and* non-terminal (`tasks/sqlite.rs`'s
//!   query: `lease_expires_at IS NOT NULL AND lease_expires_at <= ? AND
//!   state NOT IN (...)`) — the same four-boundary contract its own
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
//! **A still-streaming upstream must not be reaped merely for running long
//! (Task 18 fix round 2, Important 1).** Fix round 1 gave the one re-attach
//! attempt above a per-attempt budget ([`reattach_budget`]) wrapped around
//! the *whole* attempt, to stop a non-terminating stream from pinning a
//! sweep behind the outbound client's 120s timeout. That traded a slow
//! wrong answer for a fast one: a healthy-but-slow upstream — a cold start,
//! a slow TLS handshake, or simply a task whose real work takes longer than
//! one sweep tick — now lost its task at the budget (2.5s in production)
//! instead of the 120s the old client timeout gave it, making the same
//! wrong outcome strictly more frequent. [`drain_and_apply`] replaces that
//! whole-attempt budget with a budget that resets on every byte the
//! upstream sends: a connection that keeps delivering frames, however
//! slowly, is never reaped for duration alone; only a connection that goes
//! silent for a full budget window is. See [`drain_and_apply`]'s own doc
//! comment for the chosen mechanism, why the two alternatives the fix-
//! round-1 review named were weighed the way they were, and why the
//! obvious third option (release the lease without failing the task) is not
//! available at all. `reaper_slow_but_progressing_reattach_is_not_reaped`
//! (this crate's `tests/a2a_tasks_multireplica.rs`) pins the fixed
//! behaviour with RED evidence against the pre-fix, whole-attempt-budget
//! shape.
//!
//! **The real page-level worst case, stated rather than left implicit (Task
//! 18 fix round 3, Important 2).** Fixing the case above changed what the
//! worst case actually is, and it is worth doing the arithmetic rather than
//! waving at it. [`reattach_budget`] only bounds *idle* gaps now; a
//! candidate whose upstream never goes idle but also never reaches a
//! terminal frame is bounded solely by `main.rs`'s outbound `reqwest::
//! Client` timeout (120s) — see [`drain_and_apply`]'s doc comment. With
//! [`REAP_CONCURRENCY`] = 8 and [`REAP_PAGE_SIZE`] = 100, a page in which
//! every candidate behaves this way (every one dribbles forever, never
//! idle, never terminal — an adversarial or badly-broken upstream, not an
//! ordinary slow one) costs `ceil(100 / 8) × 120s ≈ 1560s`, about **26
//! minutes**, before that page's last candidate is even looked at.
//! `tokio::time::MissedTickBehavior::Delay` (set in [`Reaper::spawn`])
//! keeps ticks from piling up while this runs; it does not shrink the 26
//! minutes itself.
//!
//! **This is accepted as the documented worst case, not bounded further, by
//! deliberate choice.** The heartbeat renews each held lease for the full
//! duration of its own candidate's attempt (same as every other path
//! through [`reap_one`]), so nothing here is a correctness defect — no
//! lease is ever silently dropped or double-claimed while this runs, and
//! every other candidate in the store is still reachable by the *next*
//! sweep tick, which this worst case merely delays rather than starves
//! forever. It is a throughput degradation, bounded at ~26 minutes, under a
//! specific adversarial condition: every single candidate in one page
//! simultaneously exhibiting the one upstream behaviour (never idle, never
//! terminal) this module's own design deliberately chose not to bound by
//! duration alone (see the paragraph above). Two real levers exist to
//! shrink this number — lowering `main.rs`'s 120s client timeout, or
//! raising [`REAP_CONCURRENCY`] — and both were considered and rejected for
//! this round specifically: lowering the 120s timeout would reintroduce a
//! short, duration-based total ceiling on the *exact* case this module
//! spent two prior fix rounds learning not to bound that way (a real but
//! slow task, not an adversarial one, could legitimately run past a tighter
//! ceiling and be wrongly killed for it — precisely fix round 1's defect,
//! just moved from the per-chunk budget to the client timeout); raising
//! `REAP_CONCURRENCY` trades this latency bound for a *different* one this
//! module already documents as deliberately capped — how many simultaneous
//! outbound connections one sweep will open to possibly the same agent.
//! Neither lever has an evidence-backed value to set it to, and guessing
//! one under a "final, small fix" brief risks repeating exactly the mistake
//! named above: a plausible-sounding timeout change that quietly re-breaks
//! the progress case. Stating the true number is the fix this round makes;
//! changing it is left to whoever has the operational data (real upstream
//! task-duration distributions, real fleet concurrency limits) to choose a
//! value deliberately rather than by guess.
//!
//! **Re-attach duplication is accepted, not deduplicated (Task 18 fix
//! round 1, Important 3).** [`apply_one_frame`] appends every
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
//!    cursor.** `attempt_reattach`'s JSON-RPC body is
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
//! condition, [`pending_approval`](super::machine::pending_approval) — and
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
//! re-checks [`pending_approval`](super::machine::pending_approval) itself,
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
use synapse_task_store::{TaskListFilter, TaskRecord, TaskState, TaskStoreError};
use uuid::Uuid;

use crate::a2a_proxy::MAX_PARKED_BODY_BYTES;
use crate::telemetry::GatewayMetrics;

use super::events::{parse_sse_envelope, translate_frame, EventLog};
use super::lease::{replica_id, LeaseGuard};
use super::machine::{derive_event_from_envelope, pending_approval, TaskBroker, UpstreamEvent};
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
    /// was even looked at; candidates are also no longer processed strictly
    /// one at a time — see [`sweep_once`].
    ///
    /// **Important 1 (fix round 2) changed what that budget bounds.** A
    /// genuinely stalled candidate (no bytes at all within one budget
    /// window) still costs at most one candidate's share of one tick, as
    /// fix round 1 intended. A candidate whose upstream keeps sending —
    /// slowly, but never going idle for a full budget window — is no longer
    /// bounded by this budget at all; see [`drain_and_apply`]'s doc comment
    /// for what bounds that case instead (the 120s outbound client timeout,
    /// now a real backstop rather than a dead one), and the module docs'
    /// "real page-level worst case" paragraph (Task 18 fix round 3,
    /// Important 2) for what that backstop implies once every candidate in
    /// a page behaves this way at once — a stated, accepted ~26-minute
    /// worst case, not an unbounded one.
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

/// The idle budget [`attempt_reattach`] and [`drain_and_apply`] are given,
/// "well under the sweep interval" (Important 2, fix round 1) so a *stalled*
/// upstream stream costs roughly one tick rather than blocking behind the
/// full 120s outbound-client timeout `main.rs` configures for this worker's
/// `reqwest::Client`. Half of `sweep_interval`, floored at
/// [`MIN_REATTACH_BUDGET`]: half leaves room for the rest of this
/// candidate's own bookkeeping (the claim, the re-read, the eventual
/// `fail_with_lease_expired` apply) to still land before the *next* tick
/// fires, rather than racing it.
///
/// As of Important 1 (fix round 2), this is no longer a cap on one
/// attempt's total duration — see [`drain_and_apply`]'s doc comment — it is
/// the longest gap of silence from the upstream this worker will tolerate
/// before giving up on an attempt.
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

    // Important 6 (whole-branch review): `pending_approval` only answers
    // "was this *already approved* and not yet dispatched?" — it says
    // nothing about a row still *awaiting* that decision in the first
    // place. `InputRequired` with a parked request and an expired lease is
    // reachable whenever a concurrent stream held a `live-` lease for the
    // request it was about to park (or just parked) and that replica died
    // before releasing it — the park itself needs no lease (`TaskBroker::
    // park` is a plain store call), but the stream wrapping it does. Such a
    // row has nothing in flight to recover (no upstream call was ever made
    // — `streaming_agent` below would be `None` regardless of the agent's
    // capabilities, since `upstream_task_id` was never learned) and
    // `admin::approve_task`/`reject_task` both refuse anything but
    // `InputRequired` — failing this row to `lease_expired` would make the
    // operator's still-pending decision permanently un-actionable. The
    // correct action is exactly the one `pending_approval` already takes:
    // release the lease and leave the row parked for a human to decide.
    let still_parked = broker
        .list(&TaskListFilter {
            task_id: Some(current.task_id.clone()),
            ..Default::default()
        })
        .await
        .ok()
        .and_then(|rows| rows.into_iter().next())
        .is_some_and(|row| row.parked.is_some());
    if still_parked {
        tracing::info!(
            target: "synapse::tasks",
            task_id = %current.task_id,
            "reaper: deferring — task is parked awaiting a human decision"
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
    /// The idle budget every unit of progress below must land inside — see
    /// [`reattach_budget`]'s own docs. Renamed in meaning, not in field name,
    /// by Important 1 (fix round 2): this used to bound the *whole* attempt
    /// (Important 2, fix round 1); seeing even a single byte from the
    /// upstream now resets it, so it bounds silence, not duration — see
    /// [`drain_and_apply`]'s doc comment for why.
    budget: Duration,
}

/// Makes one `tasks/resubscribe` call to `ctx.endpoint_url` for
/// `ctx.upstream_task_id` and, if it establishes an SSE stream, hands it to
/// [`drain_and_apply`]. Only the connect-and-headers phase — before the
/// upstream has sent anything at all — is bounded by a flat `ctx.budget`
/// window here; once bytes start arriving, [`drain_and_apply`] takes over
/// and the budget means something different from this point on (an idle
/// gap, not a wall-clock cap — see that function's docs, Important 1, fix
/// round 2).
async fn attempt_reattach(ctx: &ReattachCtx<'_>) -> bool {
    let body = serde_json::json!({
        "jsonrpc": "2.0",
        "id": Uuid::new_v4().to_string(),
        "method": "tasks/resubscribe",
        "params": { "id": ctx.upstream_task_id },
    });

    let send = ctx
        .http
        .post(ctx.endpoint_url)
        .header(reqwest::header::CONTENT_TYPE, "application/json")
        .header(reqwest::header::ACCEPT, "text/event-stream")
        .json(&body)
        .send();

    let resp = match tokio::time::timeout(ctx.budget, send).await {
        Ok(Ok(resp)) => resp,
        Ok(Err(e)) => {
            tracing::info!(
                target: "synapse::tasks",
                task_id = ctx.task_id,
                error = %e,
                "reaper: re-attach request failed"
            );
            return false;
        }
        Err(_) => {
            tracing::info!(
                target: "synapse::tasks",
                task_id = ctx.task_id,
                budget_ms = ctx.budget.as_millis() as u64,
                "reaper: re-attach request did not even get a response within its budget; \
                 treating the upstream task as lease_expired"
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

    drain_and_apply(ctx, resp).await
}

/// **Important 1 (Task 18 fix round 2) — the chosen fix.** Drains `resp`'s
/// body incrementally and applies each complete SSE frame to the task log
/// as soon as it is available, rather than buffering the whole response
/// before any frame is applied (the previous round's shape — see below).
/// Each read of the underlying byte stream is wrapped in its own
/// `tokio::time::timeout(ctx.budget, ...)`, and that timeout is taken
/// freshly on every iteration — so it bounds the **gap since the last byte
/// arrived**, not the attempt's total duration. A still-streaming upstream
/// that keeps sending — however slowly, as long as no single gap exceeds
/// `ctx.budget` — is never reaped merely for running long; only an upstream
/// that goes silent for a full `ctx.budget` window is treated as dead. This
/// is the "incremental drain" shape the fix-round-1 review named, chosen
/// over "a bounded attempt count before `LeaseExpired`" (retrying the whole
/// `tasks/resubscribe` call some fixed number of times): a bounded retry
/// loop would still kill a slow-but-live stream on attempt 1 (nothing about
/// retrying *more* attempts helps a single attempt that is already
/// receiving data too slowly for a flat per-attempt budget), and this
/// module's own docs already commit to "a recovery path, not a retry loop"
/// (see the module header) — reopening that commitment to add retries would
/// undo a decision this round did not ask to revisit. The third, rejected
/// shape — releasing the lease without failing the task when the budget
/// runs out — is not available at all: per this module's own scope note, an
/// unleased non-terminal row is permanently invisible to
/// `TaskStore::expired_leases`, so "try again next sweep" is not a real
/// option here the way it is for `tasks::dispatch`'s `LeaseConflict` path.
///
/// **What still bounds this, and where the bound actually comes from.**
/// Nothing in this function imposes a ceiling on total elapsed time — by
/// design, since the whole point is that duration alone must not be reaped.
/// The bound instead falls out of two things neither of which is this
/// function's own budget:
/// 1. **A connection that goes idle for one `ctx.budget` window fails
///    here**, the ordinary case this round exists to fix elsewhere — ends
///    in a bounded number of budget windows because each one either ends in
///    progress or ends the attempt.
/// 2. **A connection that never goes idle but also never reaches a
///    terminal frame** — the pathological case neither shape the review
///    named actually closes — is bounded by `main.rs`'s outbound
///    `reqwest::Client` timeout (120s), which reqwest enforces as an
///    absolute, total-request ceiling covering the entire streamed body,
///    not merely the connect phase. That timeout used to be redundant (the
///    old whole-attempt `ctx.budget` always fired first); it is now this
///    attempt's actual outer bound for that one pathological case, and
///    `main.rs`'s comment at the client construction site is corrected to
///    say so (Important 2, fix round 2).
///
/// **This subsumes fix-round-1's Important 2 Minor about the per-frame
/// apply loop**, rather than doing both: that Minor observed that wrapping
/// the *whole* attempt in one timeout could cancel the future mid-apply,
/// after some frames were persisted but before a trailing terminal frame
/// was reached, recording a task `Failed` that had actually completed. That
/// failure mode required a timeout racing the synchronous apply step. Here,
/// no timeout ever wraps an apply: [`tokio::time::timeout`] only ever wraps
/// `byte_stream.next()`, and every complete frame already sitting in the
/// buffer is drained and applied synchronously, with no `.await` (let alone
/// a timeout) in between. A budget expiring can now only ever happen while
/// waiting on the network for more bytes, never in the middle of applying
/// bytes already received — so the race the Minor described cannot occur.
///
/// Returns `true` only if one of the applied frames reaches a terminal
/// state — the one outcome that counts as "resumed brokering" rather than
/// merely "connected".
///
/// **The buffer-and-boundary bookkeeping lives in [`FrameAccumulator`], not
/// here (Minor, fix round 1; reduced scope, fix round 3).** Fix round 1
/// asked for this whole function's imperative shape — a `mut` byte buffer,
/// a `loop`, in-place `split_to`/`extend_from_slice` — to become a pure
/// combinator chain. That full rewrite was tried for this round and
/// rejected: the async per-chunk timeout (each iteration must `.await` a
/// fresh `tokio::time::timeout` against live network I/O) and the
/// incremental parsing (a chunk boundary and a frame boundary are different
/// things — one read can complete zero, one, or several frames) both need a
/// genuine control-flow loop driving genuine `.await` points, which is
/// exactly what a `Stream`/`try_fold` combinator chain would have to
/// reimplement by hand to get back the same short-circuiting on `Terminal`/
/// `Aborted` this `loop` already gives for free — net *more* machinery, not
/// less, for the same behaviour. So the ask here is the reduced one: isolate
/// the mutable buffer and the frame-boundary scan into [`FrameAccumulator`],
/// a small struct with no `.await` of its own, so this function's own loop
/// only ever drives the two genuinely async things (reading the next chunk,
/// applying a complete frame) and never touches a byte buffer directly.
async fn drain_and_apply(ctx: &ReattachCtx<'_>, resp: reqwest::Response) -> bool {
    let mut byte_stream = resp.bytes_stream();
    let mut frames = FrameAccumulator::new();
    loop {
        let chunk = match tokio::time::timeout(ctx.budget, byte_stream.next()).await {
            Ok(Some(Ok(chunk))) => chunk,
            Ok(Some(Err(e))) => {
                tracing::info!(
                    target: "synapse::tasks",
                    task_id = ctx.task_id,
                    error = %e,
                    "reaper: re-attach stream failed mid-read"
                );
                return false;
            }
            Ok(None) => break,
            Err(_) => {
                tracing::info!(
                    target: "synapse::tasks",
                    task_id = ctx.task_id,
                    budget_ms = ctx.budget.as_millis() as u64,
                    "reaper: re-attach stream went idle for a full budget window; treating the \
                     upstream task as lease_expired"
                );
                return false;
            }
        };

        let ready = match frames.push(&chunk) {
            Ok(ready) => ready,
            Err(BufferOverflow) => {
                tracing::info!(
                    target: "synapse::tasks",
                    task_id = ctx.task_id,
                    max_bytes = MAX_PARKED_BODY_BYTES,
                    "reaper: re-attach response exceeded the buffered-body cap; abandoning this \
                     attempt"
                );
                return false;
            }
        };

        for frame in ready {
            match apply_one_frame(ctx, &frame).await {
                FrameOutcome::Terminal => return true,
                FrameOutcome::Aborted => return false,
                FrameOutcome::Continue => {}
            }
        }
    }

    match frames.finish() {
        Some(frame) => matches!(apply_one_frame(ctx, &frame).await, FrameOutcome::Terminal),
        None => false,
    }
}

/// `chunk` pushed onto a [`FrameAccumulator`] would have exceeded
/// `MAX_PARKED_BODY_BYTES` — the accumulator refuses the push rather than
/// buffering past the cap; the caller must abandon the attempt, not call
/// [`FrameAccumulator::push`] again.
struct BufferOverflow;

/// The mutable buffer-and-boundary bookkeeping [`drain_and_apply`]'s loop
/// used to do inline, isolated into its own small type (Minor, fix round 1;
/// reduced scope, fix round 3 — see [`drain_and_apply`]'s own doc comment
/// for why a fully pure combinator form was tried and rejected instead).
/// Holds the one piece of state that must survive across chunks — the tail
/// of a frame that has not finished arriving yet — and nothing else; no
/// `.await` appears anywhere on this type, so every method below is a plain
/// synchronous call from [`drain_and_apply`]'s perspective.
struct FrameAccumulator {
    buf: bytes::BytesMut,
}

impl FrameAccumulator {
    fn new() -> Self {
        Self {
            buf: bytes::BytesMut::new(),
        }
    }

    /// Appends `chunk` to the buffer, then drains and returns every
    /// complete SSE frame now sitting at its front, in arrival order.
    /// `Err(BufferOverflow)` when appending `chunk` would exceed
    /// `MAX_PARKED_BODY_BYTES`; the buffer is left untouched in that case,
    /// since the caller abandons the attempt rather than pushing again.
    fn push(&mut self, chunk: &[u8]) -> Result<Vec<bytes::Bytes>, BufferOverflow> {
        if self.buf.len() + chunk.len() > MAX_PARKED_BODY_BYTES {
            return Err(BufferOverflow);
        }
        self.buf.extend_from_slice(chunk);
        let frames = std::iter::from_fn(|| {
            crate::a2a_proxy::find_sse_frame_boundary(&self.buf, 0)
                .map(|(frame_end, delim_len)| self.buf.split_to(frame_end + delim_len).freeze())
        })
        .collect();
        Ok(frames)
    }

    /// Consumes the accumulator once the upstream stream has ended cleanly,
    /// returning whatever non-delimited remainder is left synthesized into
    /// one last frame — see [`trailing_frame`].
    fn finish(self) -> Option<bytes::Bytes> {
        trailing_frame(&self.buf)
    }
}

/// What applying one SSE frame to the task log concluded, distinguishing
/// "reached a terminal state" (stop draining, report success) from "an
/// ordinary intermediate frame" (keep going) from "the append itself
/// failed" (stop draining, report failure) — a plain `bool` cannot carry
/// three outcomes, and conflating the last two would make
/// [`drain_and_apply`]'s loop keep reading after a store failure it can
/// never recover from.
enum FrameOutcome {
    Terminal,
    Continue,
    Aborted,
}

/// Translates and persists one already-delimited SSE `frame`, then applies
/// whatever `UpstreamEvent` it derives to — see [`FrameOutcome`].
///
/// Important 3 (fix round 1): appended with no dedup against whatever
/// `ctx.task_id`'s event log already holds from the dead replica that
/// persisted frames before this reaper ever claimed the lease. This is a
/// deliberate, documented acceptance of duplication, not an oversight — see
/// this module's own top-level "Re-attach duplication" docs for the
/// evidence and the reasoning; `reaper_reattach_does_not_dedup_against_the_
/// existing_tail` (test module, this file) pins exactly this behaviour.
async fn apply_one_frame(ctx: &ReattachCtx<'_>, frame: &[u8]) -> FrameOutcome {
    let translated = translate_frame(frame, ctx.task_id, Some(ctx.upstream_task_id));
    if ctx
        .event_log
        .append_then_forward(ctx.task_id, &translated)
        .await
        .is_err()
    {
        return FrameOutcome::Aborted;
    }

    let event = parse_sse_envelope(&translated)
        .as_ref()
        .and_then(|envelope| envelope.get("result"))
        .and_then(derive_event_from_envelope);
    match event {
        Some(event) => {
            match apply_and_record(
                ctx.broker,
                ctx.metrics,
                ctx.task_id,
                ctx.agent_id,
                event,
                None,
            )
            .await
            {
                Some(updated) if updated.state.is_terminal() => FrameOutcome::Terminal,
                _ => FrameOutcome::Continue,
            }
        }
        None => FrameOutcome::Continue,
    }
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

/// The non-delimited remainder left in `buf` once [`drain_and_apply`]'s
/// stream ends cleanly (an upstream that closed the connection without a
/// final blank line) — synthesized into one last frame with a `\n\n`
/// delimiter appended, matching the byte-level contract `EventLog::
/// append_then_forward`'s callers rely on (`FRAME_EVENT_TYPE`'s doc: "the
/// base64-encoded raw bytes, delimiter included"), rather than silently
/// dropped. `None` when nothing but trailing `\r`/`\n` bytes (or nothing at
/// all) remains.
fn trailing_frame(buf: &[u8]) -> Option<bytes::Bytes> {
    let trimmed_len = buf
        .iter()
        .rposition(|b| *b != b'\r' && *b != b'\n')
        .map_or(0, |idx| idx + 1);
    (trimmed_len > 0)
        .then(|| bytes::Bytes::from([&buf[..trimmed_len], b"\n\n".as_slice()].concat()))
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
        Some(record.state),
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
    before_state: Option<TaskState>,
) -> Option<TaskRecord> {
    // Minor 16 (whole-branch review; corrected, Minor from the final fix
    // wave completion): `before_state`, when the caller already has a
    // fresh record in hand (`fail_with_lease_expired`, ~20 lines above
    // `reap_one`'s own read), skips a `broker.get` this function would
    // otherwise redo for no reason. Not because nothing can run between
    // that read and this call — `attempt_reattach` does run between them,
    // applying frames via this very function, so `current.state` can be
    // stale by the time `fail_with_lease_expired` passes `Some(record.
    // state)` — but because the staleness cannot change the outcome: the
    // event passed here is always `UpstreamEvent::LeaseExpired`, whose
    // `next_state` destination is always `Failed`, and the early `current.
    // state.is_terminal()` return in `reap_one` guarantees this is only
    // ever reached for a non-terminal `current.state`, so `before` can
    // never equal `Failed` regardless of which snapshot it came from —
    // `before == Some(updated.state)` below is `false` either way, and the
    // metrics this function records on that branch fire identically.
    // `apply_one_frame`'s per-frame call has no such record cached (the
    // state may have moved since the *previous* frame), so it passes
    // `None` and this still reads fresh, exactly as before.
    let before = match before_state {
        Some(state) => Some(state),
        None => broker.get(task_id).await.ok().flatten().map(|r| r.state),
    };
    let outcome = broker.apply(task_id, event).await.ok()?;
    if outcome.approval_abandoned {
        metrics.task_approval_abandoned();
    }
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

    /// RED evidence: a trailing-frame synthesizer that forgot to append a
    /// delimiter would hand `EventLog::append_then_forward` a frame that
    /// does not match `FRAME_EVENT_TYPE`'s own byte-level contract.
    #[test]
    fn trailing_frame_synthesizes_a_delimiter_and_trims_bare_newlines() {
        assert_eq!(&trailing_frame(b"data: 3").unwrap()[..], b"data: 3\n\n");
        assert_eq!(
            &trailing_frame(b"data: 3\r\n").unwrap()[..],
            b"data: 3\n\n",
            "a bare trailing CRLF with no payload after it must not become its own empty frame"
        );
    }

    #[test]
    fn trailing_frame_on_empty_or_delimiter_only_input_is_none() {
        assert!(trailing_frame(b"").is_none());
        assert!(trailing_frame(b"\r\n\r\n").is_none());
    }
}
