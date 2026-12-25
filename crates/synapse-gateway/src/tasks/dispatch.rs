//! Task 16: the resumption worker and approval expiry — closing Milestone 4.
//!
//! Task 14 parks a risky action for human approval; Task 15 records the
//! operator's decision (`task_approved`/`task_rejected`, Ruling A: the task
//! stays `InputRequired` after an approve — see `tasks/admin.rs`'s module
//! docs). Nobody is holding a live request by the time a decision lands, so
//! this module is the component that actually performs the approved
//! upstream call, and the component that owns the pending-approval
//! deadline (spec §5.5, `SYNAPSE_TASKS_APPROVAL_TTL_SECS`,
//! `TaskLimits::approval_ttl` — parsed since Task 4, with no consumer until
//! this module).
//!
//! **Distinguishing the two things that look alike at `InputRequired`.**
//! `GET /internal/tasks?state=input-required` (Task 15) can return two
//! different kinds of row, and state alone does not tell them apart:
//!
//! - **still awaiting a decision** — `TaskListRow::parked` is `Some`. The
//!   approval-TTL sweep ([`sweep_once`] → [`maybe_expire`]) owns this one:
//!   past `TaskLimits::approval_ttl` since the parked request was created
//!   (`ParkedRequest::data["created_at"]`, stamped once by
//!   `handle_approval_park` and never touched again), it is rejected with
//!   `failure_reason = "approval_expired"`. **Not** `TaskRecord::updated_at`
//!   (fix round 1, Important 4): that column is bumped by `append_event`
//!   and `mark_degraded` too, not only by `park` — a `push_delivery_
//!   exhausted`/`push_delivery_dropped` append on a parked task would
//!   otherwise restart this clock every time one fires. A parked row
//!   written before `created_at` existed falls back to `updated_at`, the
//!   best available approximation for data that predates the field.
//! - **approved, not yet dispatched** — `take_parked` already consumed the
//!   row (Task 15's `approve_task`), so `parked` is `None`. This is
//!   [`dispatch_approved`]'s job: claim the task's lease via the store's
//!   compare-and-swap (spec §5.7, `TaskStore::claim_lease`) and perform the
//!   `InputRequired -> Working` transition *itself* — never on approval,
//!   which may happen long before any worker picks the task up (Task 15's
//!   own Ruling A).
//!
//! The lease CAS is the exactly-once arbiter: `expected: None` only
//! succeeds while the task has never been leased, so of any number of
//! replicas racing the same sweep, at most one observes `Acquired` and the
//! rest observe `Conflict` and skip — proven at the store layer by
//! `synapse_task_store::conformance::concurrent_reapers_yield_exactly_one_winner`,
//! and exercised at this module's own level by
//! `dispatch_claims_exactly_once_under_concurrent_workers` (`a2a_tasks_hitl.rs`).
//!
//! **Quota is re-acquired, never bypassed.** A human approving a parked
//! action is not a route around the spend ceiling: [`perform_dispatch`]
//! acquires a *fresh* [`crate::quotas::QuotaLease`] against the task's own
//! `tenant` immediately before dispatching, exactly as the live data-plane
//! path (`a2a_proxy.rs::proxy_a2a_agent`) does for a first-time call. A
//! denial here is `Rejected` with `failure_reason = "quota_after_approval"`
//! — a dedicated `UpstreamEvent` variant (`machine.rs`), not the ordinary
//! pre-admission `QuotaDenied`/`"quota"` — so the record itself shows an
//! operator "this was approved, and still refused for spend", never reading
//! as though approval were silently honored around the ceiling. The
//! upstream HTTP call sits strictly after this check succeeds, so a denial
//! here never reaches the agent.
//!
//! **Replay vs. dispatch.** This module only ever runs for a task about to
//! make its one live upstream call; it is not in `tasks/resubscribe`'s
//! (Task 11) replay path at all, which serves already-stored frames back
//! from the event log with no quota check and no ledger row — there is no
//! upstream call in a replay, so there is nothing here to re-acquire quota
//! for.
//!
//! **The outcome reaches the caller by push.** With no live request or SSE
//! stream held open for an approved-then-resumed task, `TaskBroker::apply`'s
//! existing push wiring (the same `PushNotifier` hook `park`/`apply` already
//! fire through — see `machine.rs`) is the only channel a terminal outcome
//! can reach a subscriber through. This module never calls a push notifier
//! directly; it relies entirely on `TaskBroker::apply`'s own firing, which is
//! why every transition in this file goes through [`apply_and_record`]
//! (itself a thin wrapper around `TaskBroker::apply`) rather than writing to
//! the store directly.
//!
//! **Scope note (V1 of this worker).** The upstream call this module makes
//! is always unary: the resume payload carries no record of whether the
//! original request wanted an SSE stream (Task 14's `handle_approval_park`
//! never persisted that — only `body`/`ctx`/`identity`/`policy`/`reason`/
//! `scanners`/`created_at`), and there is no live client connection to
//! forward a stream to even if there were. A response derives at most one
//! state transition; it is recorded verbatim as a `"dispatch_result"`
//! diagnostic event (status code plus parsed body) for operator visibility,
//! deliberately **not** `events::FRAME_EVENT_TYPE` — that event type's
//! contract (`events.rs`) is base64-encoded raw SSE `data:` bytes forwarded
//! live to a connected client, which this call, by construction, never has.
//! Stamping a unary JSON-RPC response as though it were an SSE frame would
//! misrepresent the log to a later `tasks/resubscribe` reader.

use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as B64, Engine as _};
use chrono::Utc;
use serde_json::{json, Value};
use synapse_a2a::A2aRegistry;
use synapse_task_store::{
    NewTaskEvent, ParkedRequest, TaskListFilter, TaskRecord, TaskState, TaskStoreError,
};

use crate::a2a_proxy::MAX_PARKED_BODY_BYTES;
use crate::gateway::{Gateway, RequestCtx};
use crate::quotas::{QuotaCheck, QuotaSurface, QuotaTarget};

use super::admin::re_park;
use super::lease::{replica_id, LeaseGuard};
use super::machine::{derive_event_from_envelope, TaskBroker, UpstreamEvent};
use super::rewrite::extract_upstream_task_id;
use super::state_to_str;

/// `event_type` for the diagnostic record of one dispatch attempt's upstream
/// response — see the module docs on why this is distinct from
/// `events::FRAME_EVENT_TYPE`.
const DISPATCH_RESULT_EVENT_TYPE: &str = "dispatch_result";

/// `event_type` for the durable "this approval was acted on" marker (fix
/// round 1, Important 2 / Ruling D). Appended once the
/// `InputRequired -> Working` transition this worker owns has actually
/// committed — not merely attempted — and strictly before the live
/// upstream call (fix round 2, Important 1: appending it any earlier risks
/// burning the marker for a transition that then fails, which permanently
/// defeats `pending_approval`'s seq filter for that task) — see
/// [`dispatch_approved`] and [`pending_approval`].
const TASK_DISPATCHED_EVENT_TYPE: &str = "task_dispatched";

/// How many tasks [`sweep_once`] pages through per call to `TaskBroker::list`.
/// `synapse_task_store::MAX_TASK_LIST_LIMIT` — every backend caps a single
/// call to this regardless of what is requested, so asking for exactly this
/// many per page keeps the loop in [`sweep_once`] paging correctly without
/// silently under-requesting.
const LIST_PAGE_SIZE: usize = synapse_task_store::MAX_TASK_LIST_LIMIT;

/// The outbound-call dependencies a [`DispatchWorker`] needs beyond the
/// broker itself: the [`Gateway`] (for a fresh [`crate::quotas::QuotaLease`],
/// `GatewayMetrics`, and the default tenant), the [`A2aRegistry`] (resolving
/// an agent id to its upstream endpoint — the same registry
/// `a2a_proxy.rs::proxy_a2a_agent` resolves against), and a dedicated unary
/// HTTP client. A plain, cheaply-`Clone`-able bundle rather than four
/// separate constructor parameters, so [`DispatchWorker::spawn`]'s own
/// signature stays readable.
#[derive(Clone)]
pub struct DispatchClients {
    pub gateway: Arc<Gateway>,
    pub registry: Arc<A2aRegistry>,
    pub http: reqwest::Client,
}

/// Handle to a running [`DispatchWorker`]. Dropping it (or calling
/// [`DispatchHandle::stop`] explicitly) aborts the background sweep loop —
/// there is no in-flight state to drain: the longest a single sweep
/// iteration holds anything is one upstream HTTP call, already bounded by
/// `reqwest::Client`'s own timeout.
pub struct DispatchHandle {
    task: tokio::task::JoinHandle<()>,
}

impl DispatchHandle {
    /// Stops the background sweep loop. Idempotent — aborting an
    /// already-finished or already-aborted task is a no-op.
    pub fn stop(&self) {
        self.task.abort();
    }
}

impl Drop for DispatchHandle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// Resumes approved tasks and expires overdue pending approvals (spec
/// §5.5/§5.7). See the module docs for the full design.
pub struct DispatchWorker;

impl DispatchWorker {
    /// Spawns the background sweep loop, polling every `sweep_interval`.
    /// The lease-owner identity is `dispatch-{replica_id()}` (fix round 1,
    /// Important 1) — the `dispatch-` prefix distinguishes a worker's
    /// claims from the live-path claims a later round will add, and
    /// `replica_id()` (spec §5.7: `HOSTNAME`, falling back to a
    /// process-start UUID) is what makes an abandoned lease traceable to
    /// the pod that held it. Running more than one `DispatchWorker` in the
    /// same process would previously have minted distinct random owners
    /// per instance; it now shares one identity per replica, which is
    /// still exactly the scenario the lease CAS is designed to arbitrate
    /// (two claimants, same owner or not, racing the same task), never a
    /// configuration error.
    pub fn spawn(
        broker: Arc<TaskBroker>,
        clients: DispatchClients,
        sweep_interval: Duration,
    ) -> DispatchHandle {
        let owner = format!("dispatch-{}", replica_id());
        let task = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(sweep_interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                sweep_once(&broker, &clients, &owner).await;
            }
        });
        DispatchHandle { task }
    }
}

/// One sweep: pages through every `InputRequired` task across every tenant,
/// **and** (Task 17 fix round 1, Ruling J — closing the Critical below)
/// every `Working` task, since a live continuation can now drive an
/// approved task out of `InputRequired` before this worker's own sweep ever
/// claims it.
///
/// **Critical (Task 17 fix round 1, Ruling I/J): the dispatcher could
/// permanently lose an approved action.** A task approved but not yet dispatched sits at
/// `InputRequired` with `parked == None` — and `input-required` is exactly
/// the A2A signal that invites a client continuation on the same id. If
/// that continuation wins the lease first (Ruling G: the live path never
/// fails a request over lease contention) and its own response drives the
/// task to `Working` (`a2a_proxy.rs`'s `apply_on_response`/`LifecycleWork::
/// apply`) before this sweep gets to it, the old `state: Some(TaskState::
/// InputRequired)`-only filter would never list the row again:
/// `task_approved` stands with no `task_dispatched` marker, forever — never
/// performed, never expired, never terminal. This is the same condition
/// Task 16 carried and Task 17 closed, arriving by a new route, and by this
/// branch's calibration it is Critical even though at-most-once survives.
///
/// **Why widening is safe now.** An earlier ruling on this branch
/// deliberately kept approved tasks at `InputRequired` to avoid scanning
/// every `Working` task's event log, "where a mis-scan re-dispatches a
/// genuinely running request". That was correct when made — the
/// `task_dispatched` marker (Important 2, fix round 1) did not exist yet.
/// It exists now: [`dispatch_approved`]'s own [`pending_approval`] admission
/// filter already skips any `Working` row with no undispatched
/// `task_approved` event — which is every ordinary, never-approved `Working`
/// task — *before* claiming anything, so an ordinary in-flight request is
/// never touched. The lease CAS downstream remains the sole arbiter of
/// exactly-once; widening the listing widens only what gets *looked at*, not
/// what may dispatch. (`TaskListFilter::tenant: None` on both sweeps below —
/// a plain passthrough query, not tenant-scoped the way the admin routes
/// are, since this worker is not acting on behalf of any one caller.)
async fn sweep_once(broker: &TaskBroker, clients: &DispatchClients, owner: &str) {
    for state in [TaskState::InputRequired, TaskState::Working] {
        sweep_state(broker, clients, owner, state).await;
    }
}

/// One state's worth of [`sweep_once`]: keyset-paginated exactly like the
/// single sweep this replaced, so the scan grows with the number of states
/// swept but never becomes unbounded within a state.
///
/// **Important 1 (fix round 2):** routes each row by `(state, row.parked)`,
/// not by `row.parked` alone. `parked` is cleared only by `take_parked`, and
/// no transition clears it as a side effect — so `parked == Some` can
/// coexist with `Working` whenever some other actor drives state while a
/// request still sits parked (a continuation the guard does not park,
/// since approval parks are content-triggered per request rather than
/// per-task; or a still-open SSE stream from a prior turn). Before this
/// fix, such a row reached [`maybe_expire`] regardless of `state` — the
/// one call in this file that claims **no lease at all** before acting —
/// so a genuinely in-flight, live-leased `Working` task could be driven to
/// `Rejected` out from under its own live request the moment
/// `approval_ttl` elapsed, with nothing here ever having asked whether a
/// live stream was still using it. Gating the first arm on `state ==
/// TaskState::InputRequired` restores the pre-widening behaviour exactly:
/// [`maybe_expire`] only ever fires for the state it was written for, and
/// a `Working` row with a stale `parked` is left alone — not dispatched
/// (no `task_approved` event exists for it; [`dispatch_approved`]'s own
/// [`pending_approval`] filter would skip it even if reached) and not
/// expired, deferring entirely to whatever live actor is already driving
/// it.
async fn sweep_state(
    broker: &TaskBroker,
    clients: &DispatchClients,
    owner: &str,
    state: TaskState,
) {
    let mut after_task_id = None;
    loop {
        let filter = TaskListFilter {
            state: Some(state),
            after_task_id: after_task_id.clone(),
            limit: LIST_PAGE_SIZE,
            ..Default::default()
        };
        let rows = match broker.list(&filter).await {
            Ok(rows) => rows,
            Err(e) => {
                tracing::warn!(
                    target: "synapse::tasks",
                    error = %e,
                    ?state,
                    "dispatch sweep: failed to list tasks"
                );
                return;
            }
        };
        let page_len = rows.len();
        let next_cursor = rows.last().map(|r| r.record.task_id.clone());

        for row in rows {
            match (state, row.parked) {
                (TaskState::InputRequired, Some(parked)) => {
                    maybe_expire(broker, clients, &row.record, &parked).await;
                }
                // Scaling (Ruling K, fix round 2): a pre-filter ahead of
                // `dispatch_approved`, never ahead of `maybe_expire` above
                // (a leased *parked* row must keep expiring on schedule).
                // `is_lease_free` costs zero extra reads — a leased row
                // would only hit `LeaseConflict` inside `dispatch_approved`'s
                // own `LeaseGuard::acquire` and return immediately — so
                // skipping straight past it also skips `pending_approval`'s
                // two-round-trip admission read for every `Working` row a
                // live stream is still actively forwarding frames for.
                // Semantics-preserving: a stranded, unleased task still
                // qualifies; a mid-stream, leased one is merely deferred to
                // a later sweep, exactly as the CAS already deferred it.
                (_, None) if is_lease_free(&row.record) => {
                    dispatch_approved(broker, clients, owner, &row.record).await;
                }
                // Either a leased `None`-parked row (deferred to a later
                // sweep) or a `Working` row whose stale `parked` the first
                // arm above deliberately does not touch (Important 1).
                _ => {}
            }
        }

        if page_len < LIST_PAGE_SIZE {
            return;
        }
        match next_cursor {
            Some(cursor) => after_task_id = Some(cursor),
            None => return,
        }
    }
}

/// True when `record` currently holds no live lease — see the pre-filter's
/// own doc comment at its call site in [`sweep_state`] for why this is
/// semantics-preserving rather than a narrowing of what may dispatch.
fn is_lease_free(record: &TaskRecord) -> bool {
    record.lease_owner.is_none()
        || record
            .lease_expires_at
            .is_some_and(|expires_at| expires_at <= Utc::now())
}

/// The instant `TaskLimits::approval_ttl` counts down from — see the module
/// docs' "still awaiting a decision" bullet (fix round 1, Important 4) for
/// why this is `parked.data["created_at"]`, not `TaskRecord::updated_at`.
/// Falls back to `updated_at` only when `created_at` is absent or
/// unparseable (a parked row written before Task 14 started stamping it).
fn approval_started_at(record: &TaskRecord, parked: &ParkedRequest) -> chrono::DateTime<Utc> {
    parked
        .data
        .get("created_at")
        .and_then(Value::as_str)
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or(record.updated_at)
}

/// Rejects `record` with `failure_reason = "approval_expired"` once
/// `TaskLimits::approval_ttl` has elapsed since it was parked — but only if
/// it is genuinely still awaiting a decision. `take_parked` is the
/// single-shot arbiter (the same one Task 15's `approve`/`reject` routes
/// rely on): if an operator's decision landed in the window between this
/// sweep's `list` snapshot and this call, `take_parked` returns `Ok(None)`
/// and this is a no-op — the task is left exactly as the decision left it,
/// never double-resolved.
async fn maybe_expire(
    broker: &TaskBroker,
    clients: &DispatchClients,
    record: &TaskRecord,
    parked: &ParkedRequest,
) {
    let ttl = broker.limits().approval_ttl;
    let age = Utc::now()
        .signed_duration_since(approval_started_at(record, parked))
        .to_std()
        .unwrap_or_default();
    if age < ttl {
        return;
    }

    match broker.take_parked(&record.task_id).await {
        Ok(Some(taken)) => {
            let applied =
                apply_and_record(broker, clients, record, UpstreamEvent::ApprovalExpired).await;
            if applied.is_none() {
                // Important 3 (fix round 1): the third sibling of
                // `admin.rs`'s own re-park pattern — a failed `apply` must
                // not strand the task with its parked request already
                // consumed and gone (every later `approve`/`reject` would
                // then see `take_parked` return `Ok(None)` and 409
                // forever, while this sweep would find `parked == None`
                // with no `task_approved` event and leave it untouched).
                // Minor 6 (fix round 2): `apply_and_record` also returns
                // `None` for a late frame — the task raced to a terminal
                // state via some other path and resolved correctly — which
                // must not re-park and warn as though something failed.
                re_park_unless_already_resolved(broker, &record.task_id, taken).await;
            }
        }
        Ok(None) => {}
        Err(e) => tracing::warn!(
            target: "synapse::tasks",
            task_id = %record.task_id,
            error = %e,
            "approval-ttl sweep: failed to consume the parked request"
        ),
    }
}

/// Re-parks `taken` unless the task has already reached a terminal state by
/// some other path — the "late frame" half of `apply_and_record`'s `None`
/// (fix round 2, Minor 6). `TaskBroker::apply`'s `absorb_late_frame` only
/// ever fires once a task has *already* reached a terminal state (by the
/// snapshot `apply` read, or a race discovered at its own `transition`
/// call — see `ApplyOutcome`'s docs in `machine.rs`), so re-checking the
/// current state here reliably tells that case apart from a genuine apply
/// failure (a store error, which leaves the task's state column
/// unchanged) without threading `ApplyOutcome` through `apply_and_record`'s
/// many other call sites, which never need the distinction.
async fn re_park_unless_already_resolved(broker: &TaskBroker, task_id: &str, taken: ParkedRequest) {
    let already_resolved = broker
        .get(task_id)
        .await
        .ok()
        .flatten()
        .is_some_and(|r| r.state.is_terminal());
    if !already_resolved {
        re_park(broker, task_id, &taken).await;
    }
}

/// Claims `record`'s lease, performs the `InputRequired -> Working`
/// transition this module owns (Task 15's Ruling A), and dispatches the
/// finalized resume payload upstream.
///
/// **Critical 1 (fix round 1):** a lease is claimed only once a
/// dispatchable approval ([`pending_approval`]) is confirmed present —
/// never unconditionally for every `InputRequired` row with `parked ==
/// None`. Before this fix, *any* such row got a lease stamped on it,
/// including a task the upstream agent itself put into `input-required`
/// awaiting the client (no approval was ever given, or ever will be for
/// this episode) — and since (before Task 17) nothing released a lease, a
/// bogus claim on a never-approved task permanently blocked any *later*,
/// genuine approval on that same task from ever being claimed. The
/// pre-claim lookup is only an admission filter, though: the lease CAS
/// remains the sole arbiter of exactly-once, so the resume payload is
/// **re-read after the claim wins** rather than trusted from the pre-check
/// — see [`pending_approval`]'s own docs for why a second read (not a
/// cached one) is required once Important 2's `task_dispatched` marker
/// exists.
///
/// **Task 17: the claim is a [`LeaseGuard`], not a bare `claim_lease`
/// call.** Held as a local for the rest of this function, it is released
/// — via its `Drop` — the moment this call returns, on *every* path: a
/// clean dispatch, a quota denial, an unreachable agent, or (closing Task
/// 16's open Critical) a failed `InputRequired -> Working` transition that
/// leaves the task exactly where it started. Before Task 17, that last
/// case stranded the lease until `lease_ttl` decayed, during which any
/// further approval on the same task was unclaimable; now the very next
/// sweep's `claim_lease(expected: None)` succeeds as soon as this guard's
/// release lands.
async fn dispatch_approved(
    broker: &TaskBroker,
    clients: &DispatchClients,
    owner: &str,
    record: &TaskRecord,
) {
    // Admission filter, not the arbiter (see doc comment above): skip
    // entirely, claiming nothing, unless there is an approval newer than
    // the last time this task was dispatched.
    if pending_approval(broker, &record.task_id, record.last_seq)
        .await
        .is_none()
    {
        return;
    }

    let lease_ttl = broker.limits().lease_ttl;
    let heartbeat_interval = broker.limits().heartbeat_interval;
    let _lease = match LeaseGuard::acquire(
        broker.store_handle(),
        &record.task_id,
        owner,
        lease_ttl,
        heartbeat_interval,
    )
    .await
    {
        Ok(guard) => guard,
        Err(TaskStoreError::LeaseConflict { .. }) => {
            // Minor 1 (Task 17 fix round 1): the holder is not necessarily
            // another worker's own dispatch claim — it may just as well be
            // a `live-` request's lease (`a2a_proxy.rs`), which owns no
            // dispatch at all and will never perform one. Either way, not
            // an error: this is the exactly-once arbiter doing its job,
            // and a later sweep will see the row free once whichever
            // claimant holds it now releases it.
            return;
        }
        Err(e) => {
            tracing::warn!(
                target: "synapse::tasks",
                task_id = %record.task_id,
                error = %e,
                "dispatch: failed to claim lease"
            );
            return;
        }
    };

    // Re-read under the lease: the `list` snapshot that found this row may
    // be stale by now (an admin could have canceled it in the meantime, or
    // — Task 17 fix round 1, Ruling J — a live continuation could have
    // driven it from `InputRequired` to `Working` after the snapshot was
    // taken but before this claim won). Both `InputRequired` (the ordinary
    // case) and `Working` (the widened sweep's own case) are legitimate
    // states to dispatch from; anything else (every terminal state, or
    // `Submitted` — which can never carry a `task_approved` event in the
    // first place) is not, and bails here rather than at `pending_approval`
    // below so a canceled-away task never even reaches the transition
    // attempt.
    let current = match broker.get(&record.task_id).await {
        Ok(Some(r)) => r,
        _ => return,
    };
    if !matches!(current.state, TaskState::InputRequired | TaskState::Working) {
        return;
    }

    // Re-read, not reused from the admission filter above (Critical 1):
    // the CAS just won is what makes this call the single arbiter, so the
    // payload it is about to act on must reflect the task's state at that
    // moment, not an earlier snapshot. Anchored on `current.last_seq`, the
    // freshest seq this call has in hand, not the (possibly stale) one from
    // the admission filter's `record` — see [`pending_approval`]'s docs.
    let Some(resume) = pending_approval(broker, &record.task_id, current.last_seq).await else {
        tracing::warn!(
            target: "synapse::tasks",
            task_id = %record.task_id,
            "dispatch: approved task has no undispatched task_approved event to resume from; \
             leaving untouched"
        );
        return;
    };

    let Some(working) = apply_and_record(
        broker,
        clients,
        record,
        UpstreamEvent::Frame(TaskState::Working),
    )
    .await
    else {
        return;
    };
    if working.state != TaskState::Working {
        // Raced to a terminal state between the lease win and this call
        // (e.g. a concurrent cancel); `apply_and_record` already absorbed
        // it as a late frame and recorded nothing further.
        return;
    }

    // Important 1 (fix round 2): the marker is appended only now, after
    // the `InputRequired -> Working` transition has actually committed —
    // never before it is attempted. Appending it earlier (round 1's
    // placement) risked burning the marker for a transition whose own
    // `apply` then failed (a store error, the exact condition
    // `FailTransitionStore` injects): the task is left `InputRequired`
    // with `parked == None` and a `task_dispatched` seq that is now
    // greater than the latest `task_approved` seq, so `pending_approval`
    // returns `None` forever — the approved action is never performed,
    // never expires, and never reaches a terminal state, and unlike a
    // lease, nothing in this round or Task 17 ever makes it eligible again.
    // Moving the append here opens no duplicate-dispatch window: the
    // marker exists for a task that *returns* to `InputRequired` after a
    // dispatch, which can only happen once this transition has genuinely
    // succeeded. A crash *before* this append ever runs leaves the task at
    // `Working` with no marker and `perform_dispatch` never having been
    // reached — Task 17 fix round 1 (Ruling J) now revisits exactly that
    // row on a later sweep (the widened `Working` listing) and dispatches
    // it for the first time, closing what used to be a permanent stall
    // under the old `InputRequired`-only filter. A crash *after* this
    // append succeeds is the opposite case: the marker is already durable,
    // so `pending_approval` excludes the task from every later sweep
    // regardless of what `perform_dispatch` itself goes on to do (or never
    // gets to do) — exactly-once is decided here, by the marker, never by
    // which states a sweep happens to list.
    if let Err(e) = broker
        .append_event(
            &record.task_id,
            &NewTaskEvent {
                timestamp: Utc::now(),
                event_type: TASK_DISPATCHED_EVENT_TYPE.to_string(),
                details: json!({}),
            },
        )
        .await
    {
        tracing::warn!(
            target: "synapse::tasks",
            task_id = %record.task_id,
            error = %e,
            "dispatch: failed to record the task_dispatched marker after transitioning to \
             Working; the upstream call was never made, the approval is still undispatched, \
             and a later sweep will retry it automatically — no manual intervention needed \
             unless this keeps recurring"
        );
        return;
    }

    perform_dispatch(broker, clients, record, &resume).await;
}

/// Finds the most recently appended `task_approved` event's `details.resume`
/// payload — the finalized (possibly operator-edited) body Task 15's
/// `approve_task` recorded — but only when it has not already been acted on
/// (fix round 1, Important 2 / Ruling D): eligible only when that event's
/// own seq exceeds the latest [`TASK_DISPATCHED_EVENT_TYPE`] marker's seq,
/// or no such marker exists yet. Without this, once Task 17 makes leases
/// reclaimable, a task that returns to `InputRequired` after a dispatch
/// would still carry its old `task_approved` event and this function would
/// hand the same payload back, re-dispatching an already-performed action.
///
/// Reads the **tail** of the log — `read_events(task_id, last_seq.
/// saturating_sub(limit), limit)` — anchored on the caller's own
/// `last_seq`, rather than the head (fix round 2, Minor 3; `last_seq` is
/// the caller's responsibility to supply fresh, see the two call sites in
/// [`dispatch_approved`]). The log is not actually bounded by
/// `TaskLimits::max_events_per_task` the way this function used to claim:
/// that cap is enforced only at `EventLog::append_then_forward` (frame
/// appends) — broker-direct appends (`push.rs`'s `push_delivery_*`,
/// `admin.rs`'s `task_approved`, and this module's own `task_dispatched`/
/// `dispatch_result`) bypass it, so the log can exceed the cap. A
/// head-anchored window would then exclude the newest events, which now
/// matters for more than "which payload to resume": since this read also
/// decides exactly-once (the paragraph above), a boundary falling between
/// an adjacent `task_approved` and its marker would make a genuine,
/// already-acted-on-or-not approval misread. Reading the tail makes both
/// problems moot. [`dispatch_approved`] calls this twice — once as a
/// pre-claim admission filter, once as a post-claim re-read — each call
/// still costing exactly this one read, never an extra query beyond it.
///
/// `pub(super)` (Task 18 fix round 1, Critical): `tasks::reaper` re-reads
/// this same predicate under its own claim before deciding whether a
/// lease-expired row is actually abandoned, or is instead a human-approved
/// action still waiting for this module's own sweep to dispatch it. This is
/// the exact exactly-once admission test the dispatcher already trusts for
/// that question — exposing it is cheaper and safer than a second,
/// independently-maintained copy of "is there an undispatched approval"
/// living in `reaper.rs`.
pub(super) async fn pending_approval(
    broker: &TaskBroker,
    task_id: &str,
    last_seq: u64,
) -> Option<Value> {
    let limit = u64::from(broker.limits().max_events_per_task);
    let after_seq = last_seq.saturating_sub(limit);
    let events = broker
        .read_events(task_id, after_seq, limit as usize)
        .await
        .ok()?;
    let latest_dispatched_seq = events
        .iter()
        .rev()
        .find(|e| e.event_type == TASK_DISPATCHED_EVENT_TYPE)
        .map(|e| e.seq);
    events
        .into_iter()
        .rev()
        .find(|e| e.event_type == "task_approved")
        .filter(|e| latest_dispatched_seq.is_none_or(|dispatched| e.seq > dispatched))
        .and_then(|e| e.details.get("resume").cloned())
}

/// Resolves the agent, re-acquires quota, and makes the one live upstream
/// call — the heart of this module. Every early return below leaves the
/// task at `Working` only via an explicit [`apply_and_record`] call to a
/// terminal state; there is no path that silently abandons a task at
/// `Working` forever except the one documented on [`pending_approval`]'s
/// post-claim call site in [`dispatch_approved`] (fix round 2, Minor 4;
/// no resume payload found at all). That used to be purely a corruption
/// case — `task_approved` is written durably before a task can ever reach
/// this function — but since fix round 1's `task_dispatched` marker, the
/// ordinary Important 2 filter (an approval already acted on, with no
/// newer one since) is a routine reason for that same `None`, not only
/// corruption.
async fn perform_dispatch(
    broker: &TaskBroker,
    clients: &DispatchClients,
    record: &TaskRecord,
    resume: &Value,
) {
    let agent_id = resume
        .get("agent_id")
        .and_then(Value::as_str)
        .unwrap_or(record.agent_id.as_str());

    let Some(agent) = clients.registry.resolve(agent_id) else {
        tracing::warn!(
            target: "synapse::tasks",
            task_id = %record.task_id,
            agent_id,
            "dispatch: agent is no longer registered"
        );
        apply_and_record(broker, clients, record, UpstreamEvent::UpstreamUnavailable).await;
        return;
    };

    // Quota is re-acquired, never bypassed (module docs): a fresh lease
    // against the task's own tenant, immediately before this call —
    // exactly like a first-time dispatch, and strictly before any upstream
    // HTTP call is made below.
    let req_ctx = build_request_ctx(resume, record);
    let quota_policy = clients.gateway.quota_policy();
    let quota_check = QuotaCheck {
        surface: QuotaSurface::A2a,
        default_tenant: &clients.gateway.default_tenant,
        ctx: &req_ctx,
        target: QuotaTarget {
            a2a_agent: Some(&agent.id),
            ..Default::default()
        },
        estimated_input_tokens: 0,
    };
    let mut quota_lease = match clients.gateway.quota_tracker().acquire_observed(
        &quota_policy,
        &quota_check,
        clients.gateway.metrics(),
    ) {
        Ok(lease) => lease,
        Err(rej) => {
            tracing::info!(
                target: "synapse::tasks",
                task_id = %record.task_id,
                policy = %rej.policy,
                "dispatch: quota denied a human-approved action; rejecting (quota_after_approval)"
            );
            apply_and_record(
                broker,
                clients,
                record,
                UpstreamEvent::QuotaDeniedAfterApproval,
            )
            .await;
            return;
        }
    };

    let Some(body) = resume.get("body").cloned() else {
        apply_and_record(broker, clients, record, UpstreamEvent::UpstreamUnavailable).await;
        return;
    };
    let Ok(outbound_bytes) = serde_json::to_vec(&body) else {
        apply_and_record(broker, clients, record, UpstreamEvent::UpstreamUnavailable).await;
        return;
    };
    let Ok(url) = reqwest::Url::parse(&agent.endpoint_url) else {
        apply_and_record(broker, clients, record, UpstreamEvent::UpstreamUnavailable).await;
        return;
    };

    let mut req = clients
        .http
        .post(url)
        .header(reqwest::header::CONTENT_TYPE, "application/json");
    req = stamp_identity_headers(req, resume);

    let resp = match req.body(outbound_bytes).send().await {
        Ok(r) => r,
        Err(err) => {
            tracing::warn!(
                target: "synapse::tasks",
                task_id = %record.task_id,
                error = %err,
                "dispatch: upstream agent unreachable"
            );
            quota_lease.record_usage(0, 0.0);
            apply_and_record(broker, clients, record, UpstreamEvent::UpstreamUnavailable).await;
            return;
        }
    };
    let status = status_to_reason(resp.status());
    let bytes = match resp.bytes().await {
        Ok(b) => b,
        Err(_) => {
            quota_lease.record_usage(0, 0.0);
            apply_and_record(broker, clients, record, UpstreamEvent::UpstreamUnavailable).await;
            return;
        }
    };
    quota_lease.record_usage(0, 0.0);

    record_dispatch_result(broker, record, status, &bytes).await;

    if !status.is_success() {
        apply_and_record(broker, clients, record, UpstreamEvent::UpstreamUnavailable).await;
        return;
    }

    let parsed: Option<Value> = serde_json::from_slice(&bytes).ok();
    let result = parsed.as_ref().and_then(|v| v.get("result"));
    match result.map(derive_event_from_envelope) {
        Some(Some(event)) => {
            apply_and_record(broker, clients, record, event).await;
        }
        // A result with no derivable state: either an artifact-only frame
        // (still carries the upstream task's own id — a later frame, if one
        // ever arrives through the ordinary data-plane `apply` call sites
        // in `a2a_proxy.rs`, still reaches it) or a bare A2A `Message`
        // reply, which carries no task id at all. The latter means the
        // interaction genuinely completed — A2A permits `message/send` to
        // answer with a `Message` instead of a `Task` — and must not leave
        // this record stuck at `Working` forever: nothing in this crate
        // reclaims a *leased*, non-terminal task that no further frame will
        // ever arrive for (the lease reaper, a later milestone, only
        // reclaims lease-*expired* tasks, not every non-terminal one), so
        // an orphan here would accumulate without bound and leak
        // `synapse_a2a_task_active` upward — exactly the failure mode
        // `a2a_proxy.rs::apply_task_mirroring`'s own `carried_no_task_id`
        // branch exists to prevent on the live data-plane path, mirrored
        // here for the same reason.
        Some(None) => {
            if extract_upstream_task_id(result.expect("result is Some in this match arm")).is_none()
            {
                apply_and_record(
                    broker,
                    clients,
                    record,
                    UpstreamEvent::Frame(TaskState::Completed),
                )
                .await;
            }
        }
        // No JSON-RPC `result` object at all (an `error` envelope, or a
        // response this worker could not even parse as JSON).
        None => {
            apply_and_record(broker, clients, record, UpstreamEvent::UpstreamUnavailable).await;
        }
    }
}

/// A tiny, `Copy`-able stand-in for `reqwest::StatusCode` so the status can
/// be threaded past the `resp.bytes()` await (which consumes `resp`)
/// without holding onto the response itself.
#[derive(Clone, Copy)]
struct DispatchStatus {
    code: u16,
    success: bool,
}

impl DispatchStatus {
    fn is_success(self) -> bool {
        self.success
    }
}

fn status_to_reason(status: reqwest::StatusCode) -> DispatchStatus {
    DispatchStatus {
        code: status.as_u16(),
        success: status.is_success(),
    }
}

/// Stamps the identity headers Task 14's `handle_approval_park` captured at
/// park time (`resume.identity`) — the exact `x-synapse-*` headers the
/// original call would have sent upstream, not whatever happens to be live
/// now. Mirrors `a2a_proxy.rs::insert_verified_header`'s header set
/// (`x-request-id`, `x-synapse-tenant`, `x-synapse-workspace`,
/// `x-synapse-user`, `x-synapse-agent-id`); unlike that function, a missing
/// or invalid value is simply skipped rather than refused — this call has
/// no client-facing response to fail on a malformed header.
fn stamp_identity_headers(
    mut req: reqwest::RequestBuilder,
    resume: &Value,
) -> reqwest::RequestBuilder {
    let Some(identity) = resume.get("identity") else {
        return req;
    };
    const HEADERS: &[&str] = &[
        "x-request-id",
        "x-synapse-tenant",
        "x-synapse-workspace",
        "x-synapse-user",
        "x-synapse-agent-id",
    ];
    for name in HEADERS {
        if let Some(value) = identity
            .get(*name)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            if let Ok(hv) = reqwest::header::HeaderValue::from_str(value) {
                req = req.header(*name, hv);
            }
        }
    }
    req
}

/// Builds the `RequestCtx` a fresh quota check runs against: the task's own
/// `tenant` (the store's authoritative value, not whatever the resume
/// payload's `ctx.tenant` says — the module docs' "re-acquired against the
/// task's tenant"), with every other attribution field carried over from
/// the parked request's own captured `ctx` so the quota scope (agent/user
/// partitions) matches what the original call would have been scoped
/// against.
fn build_request_ctx(resume: &Value, record: &TaskRecord) -> RequestCtx {
    let ctx = resume.get("ctx");
    let str_field = |key: &str| -> Option<String> {
        ctx.and_then(|c| c.get(key))
            .and_then(Value::as_str)
            .map(str::to_string)
    };
    RequestCtx {
        tenant: Some(record.tenant.clone()),
        workspace: str_field("workspace").or_else(|| record.workspace.clone()),
        user: str_field("user").or_else(|| record.user.clone()),
        // Fix round 2, Minor 5 (Ruling F): deliberately `resume.ctx.
        // agent_id` alone, with **no** fallback to `record.agent_id` —
        // unlike `workspace`/`user` immediately above, which *are* the
        // same namespace as their `record` counterparts. `record.agent_id`
        // is the registered **target** A2A agent, a different namespace
        // from `resume.ctx.agent_id` (the caller's own
        // `x-synapse-agent-id`, `a2a_proxy.rs`'s `insert_verified_header`).
        // Round 1's Minor 9 added a fallback here "for consistency with its
        // neighbours"; that was wrong and was reverted: with it, a
        // header-less caller's post-approval re-check would bucket under
        // the target agent while the original admission — scoped in this
        // same ctx namespace — was charged to `"_anonymous"`, decoupling
        // admission and re-check under a `scope_by = "agent"` quota rule.
        // Quota pairing (the re-check must share the original admission's
        // bucket) matters more than surface symmetry with `workspace`/
        // `user`.
        agent_id: str_field("agent_id"),
        scopes: ctx
            .and_then(|c| c.get("scopes"))
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(Value::as_str)
                    .map(str::to_string)
                    .collect()
            })
            .unwrap_or_default(),
        thread: str_field("thread"),
        message: str_field("message"),
        user_task_type: str_field("user_task_type"),
        ai_task_type: str_field("ai_task_type"),
        request_id: str_field("request_id"),
    }
}

/// Appends a diagnostic `"dispatch_result"` event recording this dispatch
/// attempt's raw upstream response (status plus parsed body, or a base64
/// fallback when the body is not valid JSON) — operator visibility into
/// what the resumed call actually got back. Best-effort: a failure to
/// append is logged and swallowed, exactly like `fire_notify_event` in
/// `a2a_proxy.rs` — this is observational, never load-bearing for the
/// task's own state, which `apply_and_record`'s separate call already
/// durably recorded.
///
/// Capped at `MAX_PARKED_BODY_BYTES` (fix round 1, Important 6) — the same
/// constant and convention `a2a_proxy.rs`'s own parked-body cap uses. The
/// HTTP client this module dispatches through sets no response-size limit,
/// so an oversized upstream reply is recorded as status plus a truncated,
/// base64-encoded prefix rather than embedded whole: without this, one
/// large reply would write an arbitrarily large row that
/// `pending_approval`'s own log read then loads on every later sweep.
async fn record_dispatch_result(
    broker: &TaskBroker,
    record: &TaskRecord,
    status: DispatchStatus,
    body: &bytes::Bytes,
) {
    let details = if body.len() > MAX_PARKED_BODY_BYTES {
        json!({
            "status": status.code,
            "truncated": true,
            "original_len": body.len(),
            "body_prefix_base64": B64.encode(&body[..MAX_PARKED_BODY_BYTES]),
        })
    } else {
        let parsed_body = serde_json::from_slice::<Value>(body)
            .unwrap_or_else(|_| json!({ "raw_base64": B64.encode(body) }));
        json!({ "status": status.code, "body": parsed_body })
    };
    let event = NewTaskEvent {
        timestamp: Utc::now(),
        event_type: DISPATCH_RESULT_EVENT_TYPE.to_string(),
        details,
    };
    if let Err(e) = broker.append_event(&record.task_id, &event).await {
        tracing::warn!(
            target: "synapse::tasks",
            task_id = %record.task_id,
            error = %e,
            "failed to record dispatch_result event"
        );
    }
}

/// Applies `event` to `record.task_id` and records the same
/// `synapse_a2a_task_*` metrics the live data-plane path records for an
/// equivalent transition (`a2a_proxy.rs::apply_broker_event_and_record_metrics`):
/// `task_transition`, and — on entering a terminal state —
/// `task_active_dec`/`task_duration`. Decides "was this a late frame?" from
/// `apply`'s own per-call `ApplyOutcome::late_frame` (fix round 1,
/// Important 5) — never from a diff of `TaskBroker::late_frame_count()`,
/// which is one counter shared by every task this broker handles: a
/// concurrent late frame on some *other* task landing in the same window
/// would otherwise make this call wrongly report `None` for a transition
/// that, per `apply`'s own returned record, fully succeeded — silently
/// abandoning an approved dispatch at `Working` with no upstream call ever
/// made and no sweep that will ever revisit it (the sweep only lists
/// `InputRequired`). The before/after state comparison below still guards
/// the separate, legitimate no-op case: an `Unparseable` frame is absorbed
/// by a different counter and would otherwise look like a genuine
/// transition.
///
/// Returns `None` when `apply` itself failed, or when the transition was
/// absorbed as a late frame (the task raced to terminal via some other
/// path) — in both cases nothing was recorded, and the caller must not
/// treat this as the transition it asked for having happened.
async fn apply_and_record(
    broker: &TaskBroker,
    clients: &DispatchClients,
    record: &TaskRecord,
    event: UpstreamEvent,
) -> Option<synapse_task_store::TaskRecord> {
    let before = broker
        .get(&record.task_id)
        .await
        .ok()
        .flatten()
        .map(|r| r.state);
    let outcome = broker.apply(&record.task_id, event).await.ok()?;
    if outcome.late_frame {
        return None;
    }
    let updated = outcome.record;
    if before == Some(updated.state) {
        return Some(updated);
    }

    let state_label = state_to_str(updated.state);
    clients
        .gateway
        .metrics()
        .task_transition(&record.agent_id, state_label);
    if updated.state.is_terminal() {
        clients.gateway.metrics().task_active_dec(&record.agent_id);
        let secs = Utc::now()
            .signed_duration_since(updated.created_at)
            .to_std()
            .map(|d| d.as_secs_f64())
            .unwrap_or(0.0);
        clients
            .gateway
            .metrics()
            .task_duration(&record.agent_id, state_label, secs);
    }
    Some(updated)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration as ChronoDuration;

    /// A minimal, otherwise-irrelevant `TaskRecord` for exercising
    /// [`is_lease_free`] in isolation — every field but `lease_owner`/
    /// `lease_expires_at` is a placeholder [`is_lease_free`] never reads.
    fn record_with_lease(
        lease_owner: Option<&str>,
        lease_expires_at: Option<chrono::DateTime<Utc>>,
    ) -> TaskRecord {
        let now = Utc::now();
        TaskRecord {
            task_id: "t".into(),
            agent_id: "a".into(),
            tenant: "default".into(),
            workspace: None,
            user: None,
            context_id: None,
            state: TaskState::Working,
            upstream_task_id: None,
            created_at: now,
            updated_at: now,
            traceparent: None,
            lease_owner: lease_owner.map(str::to_string),
            lease_expires_at,
            last_seq: 0,
            input_tokens: 0,
            output_tokens: 0,
            cost_usd: 0.0,
            degraded: false,
            failure_reason: None,
        }
    }

    /// Scaling (Ruling K, fix round 2): `is_lease_free` is the pre-filter
    /// `sweep_state` applies ahead of [`dispatch_approved`]. No lease at
    /// all — the stranded-task case the Critical this whole task exists to
    /// close produces — must be free.
    ///
    /// RED evidence: a predicate that required `lease_owner.is_some()`
    /// instead (inverted sense) fails this immediately.
    #[test]
    fn is_lease_free_with_no_owner_at_all() {
        assert!(is_lease_free(&record_with_lease(None, None)));
    }

    /// A lease whose `lease_expires_at` is already in the past is free —
    /// the exact condition a row would hit `LeaseConflict` *and then
    /// immediately become claimable on the very next attempt* for, so
    /// treating it as held here would not change what eventually
    /// dispatches, only add a pointless extra sweep's delay.
    ///
    /// RED evidence: a predicate using `expires_at < Utc::now()` (strict)
    /// instead of `<=`, or comparing against a frozen "now" computed
    /// before this call rather than at it, could in principle leave an
    /// exactly-expired lease classified as held; using a timestamp
    /// comfortably in the past (not merely equal to `now()`) avoids ever
    /// depending on that distinction while still proving the general
    /// "expired lease is free" case a predicate with the comparison
    /// direction reversed (`>=`) fails outright.
    #[test]
    fn is_lease_free_with_an_expired_lease() {
        let expired = Utc::now() - ChronoDuration::seconds(60);
        assert!(is_lease_free(&record_with_lease(
            Some("dispatch-other"),
            Some(expired)
        )));
    }

    /// A lease still live (expiry in the future) is held — this is the
    /// entire point of the pre-filter: skip `dispatch_approved`'s
    /// `pending_approval` read for exactly this row, deferring to a later
    /// sweep, never claiming anything out from under a still-working
    /// holder.
    ///
    /// RED evidence: a predicate that ignored `lease_expires_at` and
    /// returned `lease_owner.is_none()` alone would wrongly call this
    /// row free.
    #[test]
    fn is_lease_free_with_a_live_lease_is_false() {
        let future = Utc::now() + ChronoDuration::seconds(60);
        assert!(!is_lease_free(&record_with_lease(
            Some("live-replica-a"),
            Some(future)
        )));
    }

    /// An owned lease with no recorded expiry at all (a malformed or
    /// pre-Task-17 row) is treated as held, not free — the conservative
    /// default: with no TTL to judge against, there is no safe basis for
    /// concluding it has lapsed.
    #[test]
    fn is_lease_free_with_an_owner_and_no_expiry_is_false() {
        assert!(!is_lease_free(&record_with_lease(Some("dispatch-x"), None)));
    }
}
